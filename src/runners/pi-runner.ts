import {
  createAgentSession, DefaultResourceLoader, ModelRegistry, ModelRuntime, SessionManager, SettingsManager,
} from "@earendil-works/pi-coding-agent";
import type { AgentSession, ExtensionFactory, FileEntry, SessionEntry } from "@earendil-works/pi-coding-agent";
import { InMemoryCredentialStore } from "@earendil-works/pi-ai";
import type { OodaRunner, RunnerRecordedToolCall, RunnerTurnRequest, RunnerTurnResult } from "@unblocklabs/ooda-sdk";
import { Type } from "typebox";
import { createHash } from "node:crypto";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import type { CanonicalEventInput, StateDb, TurnCommitRequest } from "../store/db.ts";
import type { ToolRegistry } from "../tools/registry.ts";
import type { OodaConfig } from "../types.ts";

function contentText(parts: readonly { type: string }[]): string {
  return parts.flatMap((part) => part.type === "text" && "text" in part && typeof part.text === "string" ? [part.text] : []).join("");
}

const WAKE_CONTEXT = "ooda-context";

function mapPiEntriesToCanonicalEvents(entries: SessionEntry[], req: RunnerTurnRequest, noReply: boolean): CanonicalEventInput[] {
  const events: CanonicalEventInput[] = [];
  let seenPrompt = false;
  for (const entry of entries) {
    const changed = { runId: req.runId, occurredAt: Date.parse(entry.timestamp) };
    if (entry.type === "compaction") {
      events.push({ ...changed, kind: "compaction", role: "system", trustTier: "internal",
        visibility: { isSynthetic: true }, payload: { text: entry.summary, entry } });
      continue;
    }
    if (entry.type !== "message") continue;
    const { message } = entry;
    if (message.role === "user") {
      if (!seenPrompt) { seenPrompt = true; continue; } // Durable ingress already owns this message.
      const text = typeof message.content === "string" ? message.content : contentText(message.content);
      events.push({ ...changed, kind: "user", role: "user", trustTier: req.principal.trustTier ?? "external_untrusted",
        senderId: req.principal.userId, senderName: req.principal.userName, payload: { text, message } });
    } else if (message.role === "assistant") {
      const text = contentText(message.content);
      if (text || !message.content.some((part) => part.type === "toolCall")) {
        events.push({ ...changed, kind: "assistant", role: "assistant", trustTier: "internal",
          visibility: { display: text, isHidden: noReply || text.trim() === "NO_REPLY" || !text || message.stopReason === "error" },
          payload: { text, message } });
      }
      for (const part of message.content) if (part.type === "toolCall") {
        events.push({ ...changed, kind: "tool_call", role: "assistant", trustTier: "internal",
          visibility: { sourceTool: part.name }, searchableText: part.name,
          payload: { toolCallId: part.id, toolName: part.name, args: part.arguments } });
      }
    } else if (message.role === "toolResult") {
      events.push({ ...changed, kind: "tool_result", role: "tool", trustTier: "tool_output",
        visibility: { sourceTool: message.toolName },
        payload: { toolCallId: message.toolCallId, toolName: message.toolName, text: contentText(message.content), message } });
    }
  }
  return events;
}

interface ActiveTurn {
  controller: AbortController;
  session?: AgentSession;
  done: Promise<RunnerTurnResult>;
}

export class PiRunner implements OodaRunner {
  readonly id = "pi";
  readonly capabilities = {
    supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: true,
    enforcesHarnessToolList: true, supportsImages: true,
  };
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

  async runTurn(req: TurnCommitRequest): Promise<RunnerTurnResult> {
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

  private async execute(req: TurnCommitRequest, signal: AbortSignal): Promise<RunnerTurnResult> {
    const started = Date.now();
    const { agent, runtime: settings } = this.cfg;
    const modelId = req.model ?? settings.model;
    const result = (text: string): RunnerTurnResult => ({
      runId: req.runId, sessionId: req.sessionId, runner: this.id, model: modelId,
      text, durationMs: Date.now() - started, ...(signal.aborted && { aborted: true }),
    });
    if (signal.aborted) return result("");
    const record = this.db.getSessionById(req.sessionId);
    if (!record) throw new Error(`Unknown session: ${req.sessionId}`);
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
      const systemPrompt = [req.systemPrompt, fleet].filter(Boolean).join("\n\n");
      const workspace = agent.workspace;
      const agentDir = join(agent.stateDir, "pi");
      const settingsManager = SettingsManager.inMemory();
      const situated = req.contextStrategy === "situated";
      const saved = !situated && req.nativeHandleId ? this.db.loadPiSession(req.sessionId) : null;
      // SQLite owns these bytes; Pi's current SDK owns the native entry format.
      const files = saved ? ([saved.header, ...saved.entries] as FileEntry[]).map((entry): FileEntry => {
        if (entry.type !== "custom_message" || entry.customType !== WAKE_CONTEXT) return entry;
        // Keep graph and compaction anchors intact, without replaying old wake content.
        const { id, parentId, timestamp, customType } = entry;
        return { type: "custom", id, parentId, timestamp, customType };
      }) : undefined;
      const sessionManager = SessionManager.inMemory(workspace, { id: req.sessionId }, files);
      if (saved?.activeLeafId) sessionManager.branch(saved.activeLeafId);
      else if (saved) sessionManager.resetLeaf();
      const beforeCount = sessionManager.getEntryCount();
      const missedHistory = req.recentEvents?.flatMap((event) =>
        (!saved || event.seq > (req.coveredThroughSeq ?? 0)) && typeof event.payload.text === "string"
          ? [{ role: event.role, text: event.payload.text }] : []) ?? [];
      const context = [...req.wakeContextBlocks,
        ...(missedHistory.length ? [`Recent transcript (context only):\n${JSON.stringify(missedHistory)}`] : [])].filter(Boolean).join("\n\n");
      const turnExtension: ExtensionFactory = (pi) => {
        pi.on("before_agent_start", (event) => {
          event.systemPromptOptions.customPrompt = systemPrompt;
        });
        if (context) pi.on("context", ({ messages }) => {
          // This projection is used for the model call, not appended to the session.
          const afterPrompt = messages.findLastIndex(({ role }) => role === "user") + 1;
          return { messages: [...messages.slice(0, afterPrompt), {
            role: "custom", customType: WAKE_CONTEXT, content: context, display: false, timestamp: started,
          }, ...messages.slice(afterPrompt)] };
        });
        for (const tool of this.tools.list(req.allowedToolNames)) {
          const prefix = "ooda_tool_";
          const name = /^[A-Za-z0-9_-]{1,64}$/.test(tool.name) && !tool.name.startsWith(prefix) ? tool.name :
            `${prefix}${tool.name.replace(/[^A-Za-z0-9_-]/g, "_").slice(0, 29)}_${createHash("sha256").update(tool.name).digest("hex").slice(0, 24)}`;
          pi.registerTool({
            name, label: tool.label, description: tool.description,
            // Pi 1.7 validates arbitrary JSON Schema with pi-schema. Unsafe only supplies TypeBox's static type.
            parameters: Type.Unsafe<Record<string, unknown>>(tool.parameters),
            execute: async (toolCallId, args, toolSignal) => {
              const output = await this.tools.execute(tool.name, args, {
                agentId: req.agentId, sessionId: req.sessionId, sessionKey: req.sessionKey, conversationId: req.conversationId,
                runId: req.runId, toolCallId, lane: req.lane, principal: { ...req.principal }, workspace,
                signal: toolSignal ? AbortSignal.any([signal, toolSignal]) : signal,
              });
              if (output.isError) throw new Error(contentText(output.content) || `Tool ${tool.name} failed`);
              return { content: output.content, details: output.details ?? {} };
            },
          });
        }
      };
      const resourceLoader = new DefaultResourceLoader({
        cwd: workspace, agentDir, settingsManager, noExtensions: true, noContextFiles: true, noSkills: true,
        disabledBuiltinExtensions: ["mcp", "codemode", "tool_search"],
        extensionFactories: [turnExtension],
      });
      await resourceLoader.reload();
      if (signal.aborted) return result("");
      ({ session } = await createAgentSession({
        cwd: workspace, agentDir, modelRuntime: runtime, model, settingsManager, sessionManager, resourceLoader,
        noTools: "builtin",
        thinkingLevel: req.thinkingLevel ?? settings.thinkingLevel,
        sessionStartEvent: { type: "session_start", reason: sessionManager.getEntries().length ? "resume" : "startup" },
      }));
      if (situated) session.setAutoCompactionEnabled(false);
      const turn = this.active.get(req.sessionId);
      if (turn) turn.session = session;
      if (signal.aborted) return result("");
      signal.addEventListener("abort", abort, { once: true });
      const toolStarts = new Map<string, { time: number; args: Record<string, unknown> }>();
      const toolCalls: RunnerRecordedToolCall[] = [];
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
            const text = contentText(message.content);
            if (text && !providerError) messages.push(text);
            usage.inputTokens += message.usage.input;
            usage.outputTokens += message.usage.output;
            usage.cacheReadTokens += message.usage.cacheRead;
            usage.cacheWriteTokens += message.usage.cacheWrite;
            break;
          }
          case "tool_execution_start":
            toolStarts.set(event.toolCallId, { time: Date.now(), args: event.args });
            req.onEvent?.({ type: "tool_start", toolName: event.toolName, toolCallId: event.toolCallId, args: event.args });
            break;
          case "tool_execution_end": {
            const started = toolStarts.get(event.toolCallId);
            const durationMs = started ? Date.now() - started.time : 0;
            const summary = contentText(event.result.content);
            toolCalls.push({ toolCallId: event.toolCallId, toolName: event.toolName,
              args: started?.args ?? {}, resultText: summary, isError: event.isError, durationMs });
            req.onEvent?.({
              type: "tool_end", toolName: event.toolName, toolCallId: event.toolCallId, isError: event.isError,
              durationMs, summary,
            });
            toolStarts.delete(event.toolCallId);
            break;
          }
        }
      });
      await session.prompt(req.prompt, {
        images: req.images?.map((image) => ({ type: "image", ...image })),
        expandPromptTemplates: false,
      });
      const entries = sessionManager.getEntries().slice(beforeCount);
      const text = messages.join("\n\n");
      const noReply = text.trim() === "NO_REPLY";
      const final = { ...result(text), usage, noReply, toolCalls,
        nativeHandleId: situated || providerError ? null : sessionManager.getSessionId() };
      if (entries.length) this.db.finishTurn(req, final, {
        header: sessionManager.getHeader(), entries, activeLeafId: sessionManager.getLeafId(),
        events: mapPiEntriesToCanonicalEvents(entries, req, noReply),
      });
      if (providerError && !signal.aborted) throw new Error(providerError);
      return final;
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
