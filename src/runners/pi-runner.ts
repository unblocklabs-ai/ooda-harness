import {
  createAgentSession, DefaultResourceLoader, ModelRegistry, ModelRuntime, SessionManager, SettingsManager,
} from "@earendil-works/pi-coding-agent";
import type { AgentSession, ExtensionFactory } from "@earendil-works/pi-coding-agent";
import { InMemoryCredentialStore } from "@earendil-works/pi-ai";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { buildSystemPrompt } from "../core/prompt.ts";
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
  private runtime?: { providers: OodaConfig["runtime"]["providers"]; value: Promise<ModelRuntime> };
  private fleet?: { url: string; text: string; expires: number; pending?: Promise<string> };
  private disposed = false;

  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly tools: ToolRegistry;

  constructor(cfg: OodaConfig, db: StateDb, tools: ToolRegistry) {
    this.cfg = cfg;
    this.db = db;
    this.tools = tools;
  }

  private async createRuntime(providers: OodaConfig["runtime"]["providers"]): Promise<ModelRuntime> {
    const runtime = await ModelRuntime.create({
      credentials: new InMemoryCredentialStore(), modelsPath: null, refreshOnCreate: false,
    });
    for (const [id, provider] of Object.entries(providers)) {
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

  private fleetPrompt(url: string | null): Promise<string> | string {
    if (!url) return "";
    const cache = this.fleet?.url === url ? this.fleet : (this.fleet = { url, text: "", expires: 0 });
    if (cache.expires > Date.now()) return cache.text;
    return cache.pending ??= (async () => {
      try {
        const response = await fetch(url, { signal: AbortSignal.timeout(5_000) });
        if (!response.ok) {
          await response.body?.cancel();
          throw new Error(`Fleet prompt returned HTTP ${response.status}`);
        }
        cache.text = await response.text();
        cache.expires = Date.now() + 300_000;
      } catch {
        cache.expires = Date.now() + 30_000;
      } finally {
        cache.pending = undefined;
      }
      return cache.text;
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
    const { agent, runtime: settings } = this.cfg;
    const modelId = req.model ?? settings.model;
    const result = (text: string): TurnResult => ({
      runId: req.runId, sessionId: req.sessionId, backend: this.kind, model: modelId,
      text, durationMs: Date.now() - started, ...(signal.aborted && { aborted: true }),
    });
    if (signal.aborted) return result("");
    const record = this.db.getSessionById(req.sessionId);
    if (!record) throw new Error(`Unknown session: ${req.sessionId}`);
    const basePrompt = await buildSystemPrompt(this.cfg, req.principal, req.systemPromptOverride);
    if (signal.aborted) return result("");
    if (!this.runtime || !isDeepStrictEqual(this.runtime.providers, settings.providers)) {
      this.runtime = { providers: settings.providers, value: this.createRuntime(settings.providers) };
    }
    const runtime = await this.runtime.value;
    let session: AgentSession | undefined;
    let unsubscribe: (() => void) | undefined;
    let aborting: Promise<void> | undefined;
    const abort = (): void => {
      if (session) aborting ??= session.abort().catch(() => undefined);
    };
    try {
      const provider = req.provider ?? settings.provider;
      const model = new ModelRegistry(runtime).find(provider, modelId);
      if (!model) throw new Error(`Unknown Pi model: ${provider}/${modelId}`);
      const fleet = await this.fleetPrompt(agent.fleetPromptUrl);
      if (signal.aborted) return result("");
      const systemPrompt = [basePrompt, fleet].filter(Boolean).join("\n\n");
      const workspace = agent.workspace;
      const agentDir = join(agent.stateDir, "pi");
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
        cwd: workspace, agentDir, settingsManager, noExtensions: true, noContextFiles: true,
        additionalSkillPaths: agent.skillsDirs,
        extensionFactories: [wireTools(this.tools).createPiExtension(() => ({
          sessionId: req.sessionId, conversationKey: req.conversationKey, runId: req.runId,
          principal: req.principal, workspace, signal,
        })), turnExtension],
      });
      await resourceLoader.reload();
      if (signal.aborted) return result("");
      ({ session } = await createAgentSession({
        cwd: workspace, agentDir, modelRuntime: runtime, model, settingsManager, sessionManager, resourceLoader,
        thinkingLevel: req.thinkingLevel ?? settings.thinkingLevel,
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
