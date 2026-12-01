import {
  createAgentSession, DefaultResourceLoader, ModelRegistry, ModelRuntime, SessionManager, SettingsManager,
} from "@earendil-works/pi-coding-agent";
import type { AgentSession, ExtensionFactory } from "@earendil-works/pi-coding-agent";
import { InMemoryCredentialStore } from "@earendil-works/pi-ai";
import { join } from "node:path";
import type { StateDb } from "../store/db.ts";
import type { ToolRegistry } from "../tools/registry.ts";
import type { OodaConfig, TurnRequest, TurnResult, TurnRunner } from "../types.ts";
import { wireTools } from "./mcp-bridge.ts";

interface ActiveTurn {
  controller: AbortController;
  session?: AgentSession;
  done: Promise<TurnResult>;
}

export class PiRunner implements TurnRunner {
  readonly kind = "pi";
  private readonly active = new Map<string, ActiveTurn>();
  private runtime?: Promise<ModelRuntime>;
  private fleet?: { text: string; expires: number };
  private fleetFetch?: Promise<string>;
  private disposed = false;

  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly tools: ToolRegistry;

  constructor(cfg: OodaConfig, db: StateDb, tools: ToolRegistry) {
    this.cfg = cfg;
    this.db = db;
    this.tools = tools;
  }

  private async createRuntime(): Promise<ModelRuntime> {
    const runtime = await ModelRuntime.create({
      credentials: new InMemoryCredentialStore(), modelsPath: null, refreshOnCreate: false,
    });
    for (const [id, provider] of Object.entries(this.cfg.runtime.providers)) {
      runtime.registerProvider(id, {
        ...provider,
        // OpenAI-compatible local servers may not require authentication, but the client needs a key.
        apiKey: provider.apiKey || (!runtime.getProvider(id) && !provider.authHeader ? "unused" : undefined),
        models: provider.models.map((model) => ({
          id: model.id,
          name: model.name ?? model.id,
          reasoning: model.reasoning ?? false,
          input: model.input ?? ["text"],
          contextWindow: model.contextWindow ?? 128_000,
          maxTokens: model.maxTokens ?? 16_384,
          cost: model.cost ?? { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        })),
      });
    }
    return runtime;
  }

  private fleetPrompt(): Promise<string> | string {
    const url = this.cfg.agent.fleetPromptUrl;
    if (!url) return "";
    if (this.fleet && this.fleet.expires > Date.now()) return this.fleet.text;
    return this.fleetFetch ??= (async () => {
      try {
        const response = await fetch(url, { signal: AbortSignal.timeout(5_000) });
        if (!response.ok) {
          await response.body?.cancel();
          throw new Error(`Fleet prompt returned HTTP ${response.status}`);
        }
        this.fleet = { text: await response.text(), expires: Date.now() + 300_000 };
      } catch {
        this.fleet = { text: this.fleet?.text ?? "", expires: Date.now() + 30_000 };
      } finally {
        this.fleetFetch = undefined;
      }
      return this.fleet.text;
    })();
  }

  async runTurn(req: TurnRequest): Promise<TurnResult> {
    if (this.disposed) throw new Error("Pi runner is disposed");
    if (this.active.has(req.sessionId)) throw new Error(`Pi turn already active for ${req.sessionId}`);
    const controller = new AbortController();
    const signal = req.signal ? AbortSignal.any([req.signal, controller.signal]) : controller.signal;
    const done = this.execute(req, signal);
    this.active.set(req.sessionId, { controller, done });
    try {
      return await done;
    } finally {
      this.active.delete(req.sessionId);
    }
  }

  private async execute(req: TurnRequest, signal: AbortSignal): Promise<TurnResult> {
    const started = Date.now();
    const modelId = req.model ?? this.cfg.runtime.model;
    const result = (text: string): TurnResult => ({
      runId: req.runId, sessionId: req.sessionId, backend: this.kind, model: modelId,
      text, durationMs: Date.now() - started, ...(signal.aborted && { aborted: true }),
    });
    if (signal.aborted) return result("");
    const record = this.db.getSessionById(req.sessionId);
    if (!record) throw new Error(`Unknown session: ${req.sessionId}`);
    const runtime = await (this.runtime ??= this.createRuntime());
    let session: AgentSession | undefined;
    let unsubscribe: (() => void) | undefined;
    let aborting: Promise<void> | undefined;
    const abort = (): void => {
      if (session) aborting ??= session.abort().catch(() => undefined);
    };
    try {
      const provider = req.provider ?? this.cfg.runtime.provider;
      const model = new ModelRegistry(runtime).find(provider, modelId);
      if (!model) throw new Error(`Unknown Pi model: ${provider}/${modelId}`);
      const fleet = await this.fleetPrompt();
      if (signal.aborted) return result("");
      const systemPrompt = [req.systemPromptOverride ?? this.cfg.agent.systemPrompt, fleet].filter(Boolean).join("\n\n");
      const workspace = this.cfg.agent.workspace;
      const agentDir = join(this.cfg.agent.stateDir, "pi");
      const settingsManager = SettingsManager.inMemory();
      // Pi 1.6+ preserves an explicit path even if the file doesn't exist yet.
      const sessionManager = SessionManager.open(record.sessionFile, undefined, workspace);
      const turnExtension: ExtensionFactory = (pi) => {
        pi.on("before_agent_start", (event) => {
          event.systemPromptOptions.customPrompt = systemPrompt;
          return req.prependContext ? { message: { customType: "ooda-context", content: req.prependContext, display: false } } : undefined;
        });
      };
      const resourceLoader = new DefaultResourceLoader({
        cwd: workspace, agentDir, settingsManager, noExtensions: true,
        additionalSkillPaths: this.cfg.agent.skillsDirs,
        extensionFactories: [wireTools(this.tools).createPiExtension(() => ({
          sessionId: req.sessionId, conversationKey: req.conversationKey, runId: req.runId,
          principal: req.principal, workspace, signal,
        })), turnExtension],
      });
      await resourceLoader.reload();
      if (signal.aborted) return result("");
      ({ session } = await createAgentSession({
        cwd: workspace, agentDir, modelRuntime: runtime, model, settingsManager, sessionManager, resourceLoader,
        thinkingLevel: req.thinkingLevel ?? this.cfg.runtime.thinkingLevel,
        sessionStartEvent: { type: "session_start", reason: sessionManager.getEntries().length ? "resume" : "startup" },
      }));
      const turn = this.active.get(req.sessionId);
      if (turn) turn.session = session;
      if (signal.aborted) return result("");
      signal.addEventListener("abort", abort, { once: true });
      const toolStarts = new Map<string, number>();
      const usage = { inputTokens: 0, outputTokens: 0, cacheReadTokens: 0, cacheWriteTokens: 0 };
      const messages: string[] = [];
      let providerError: string | undefined;
      unsubscribe = session.subscribe((event) => {
        switch (event.type) {
          case "message_update": {
            const delta = event.assistantMessageEvent;
            if (delta.type === "text_delta") req.onEvent?.({ type: "delta", text: delta.delta });
            if (delta.type === "thinking_delta") req.onEvent?.({ type: "thinking", text: delta.delta });
            break;
          }
          case "message_end": {
            const message = event.message;
            if (message.role !== "assistant") break;
            providerError = message.stopReason === "error" ? message.errorMessage ?? "Pi model request failed" : undefined;
            const text = message.content.flatMap((part) => part.type === "text" ? [part.text] : []).join("");
            if (text && !providerError) messages.push(text);
            usage.inputTokens += message.usage.input;
            usage.outputTokens += message.usage.output;
            usage.cacheReadTokens += message.usage.cacheRead;
            usage.cacheWriteTokens += message.usage.cacheWrite;
            break;
          }
          case "tool_execution_start":
            toolStarts.set(event.toolCallId, Date.now());
            req.onEvent?.({ type: "tool_start", toolName: event.toolName, toolCallId: event.toolCallId, args: event.args });
            break;
          case "tool_execution_end":
            req.onEvent?.({
              type: "tool_end", toolName: event.toolName, toolCallId: event.toolCallId, isError: event.isError,
              durationMs: Date.now() - (toolStarts.get(event.toolCallId) ?? Date.now()),
            });
            toolStarts.delete(event.toolCallId);
            break;
        }
      });
      await session.prompt(req.prompt, {
        images: req.images?.map((image) => ({ type: "image", ...image })),
        expandPromptTemplates: false,
      });
      if (providerError && !signal.aborted) throw new Error(providerError);
      return { ...result(messages.join("\n\n")), usage };
    } catch (err) {
      if (signal.aborted) return result("");
      throw err;
    } finally {
      signal.removeEventListener("abort", abort);
      unsubscribe?.();
      try {
        await aborting;
        await session?.extensionRunner.emit({ type: "session_shutdown", reason: "quit" });
      } finally {
        try {
          session?.dispose();
        } finally {
          await runtime.settleCredentialWrites();
        }
      }
    }
  }

  async steer(sessionId: string, text: string): Promise<boolean> {
    const session = this.active.get(sessionId)?.session;
    if (!session || session.isIdle) return false;
    await session.steer(text);
    return true;
  }

  async abort(sessionId: string): Promise<boolean> {
    const turn = this.active.get(sessionId);
    if (!turn) return false;
    turn.controller.abort();
    return true;
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    const turns = [...this.active.values()];
    for (const turn of turns) turn.controller.abort();
    await Promise.allSettled(turns.map((turn) => turn.done));
  }
}
