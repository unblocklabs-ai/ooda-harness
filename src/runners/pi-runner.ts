import {
  createAgentSession, DefaultResourceLoader, ModelRegistry, ModelRuntime, SessionManager, SettingsManager,
} from "@earendil-works/pi-coding-agent";
import type { AgentSession, AgentToolResult, ExtensionFactory, FileEntry } from "@earendil-works/pi-coding-agent";
import { InMemoryCredentialStore } from "@earendil-works/pi-ai";
import type { MailboxSteer, OodaRunner, RunnerRecordedToolCall, RunnerTurnResult } from "@unblocklabs/ooda-sdk";
import { Type } from "typebox";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { configurePiCodemodeWorkers } from "../config.ts";
import { isSilentReply } from "../core/sentinels.ts";
import type { StateDb, TurnCommitRequest } from "../store/db.ts";
import type { ToolRegistry } from "../tools/registry.ts";
import type { OodaConfig } from "../types.ts";
import { codemodeExtension, contentText, foreignToolContext, mapPiEntriesToCanonicalEvents, withoutNestedRecords } from "./pi-history.ts";
import { createStreamIdleWatchdog, type StreamIdleError } from "./stream-idle.ts";

const WAKE_CONTEXT = "ooda-context";
const codemodePrompt = "Prefer codemode for multi-step research, web fetches, parallel lookups, log filtering, and batch tool calls. Use Promise.allSettled for independent calls. Inside codemode, filter or project results before text()/return — never dump raw web_search arrays, full pages, or huge logs into the conversation; return only concise extracted fields, top relevant matches, or tools.extract/tools.decide outputs.";

function isProviderProgress(data: unknown): boolean {
  if (data === null || typeof data !== "object" || !("type" in data) || typeof data.type !== "string") return false;
  if (!/^(?:response\.(?:created$|in_progress$|completed$|output_item\.|content_part\.|output_text\.|reasoning[_.]|function_call[_.]|refusal\.)|content_block_(?:start|delta|stop)$|message_(?:start|delta|stop)$)/.test(data.type)) return false;
  if (!/(?:\.|_)delta$/.test(data.type)) return true;
  const delta = "delta" in data ? data.delta : undefined;
  return typeof delta === "string" ? delta.length > 0 : Boolean(delta && typeof delta === "object" &&
    Object.entries(delta).some(([key, value]) => key !== "type" && value !== ""));
}

interface ActiveTurn {
  controller: AbortController;
  signal: AbortSignal;
  session?: AgentSession;
  mailbox?: Pick<MailboxSteer, "peek" | "acknowledge">;
  closing: boolean;
  done: Promise<RunnerTurnResult>;
}

export class PiRunner implements OodaRunner {
  readonly id = "pi";
  readonly capabilities = {
    supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: true,
    enforcesHarnessToolList: true, supportsImages: true,
    commitsOwnTranscript: true, detectsSilentReply: true,
  };
  private readonly active = new Map<string, ActiveTurn>();
  private readonly codemodeScopes = new Map<string, { active: number; waiting: Set<() => void> }>();
  private runtime?: { providers: OodaConfig["runtime"]["providers"]; value: Promise<ModelRuntime> };
  private disposed = false;

  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly tools: ToolRegistry;

  constructor(cfg: OodaConfig, db: StateDb, tools: ToolRegistry) {
    this.cfg = cfg;
    this.db = db;
    this.tools = tools;
  }

  // Pi's workers are process-wide. An explicit profile limit is an independent
  // ceiling within that pool, not a write to a global knob from a child turn.
  private async reserveCodemodeSlot(scope: string, max: number, signal: AbortSignal): Promise<() => void> {
    signal.throwIfAborted();
    let pool = this.codemodeScopes.get(scope);
    if (!pool) this.codemodeScopes.set(scope, pool = { active: 0, waiting: new Set() });
    const { waiting } = pool;
    const slots = pool;
    if (slots.active < max && !waiting.size) slots.active++;
    else await new Promise<void>((resolve, reject) => {
      const cleanup = () => {
        waiting.delete(admit);
        signal.removeEventListener("abort", abort);
      };
      const abort = () => { cleanup(); reject(signal.reason); };
      const admit = () => {
        if (slots.active >= max) return;
        cleanup();
        slots.active++;
        resolve();
      };
      waiting.add(admit);
      signal.addEventListener("abort", abort, { once: true });
    });
    return () => {
      slots.active--;
      for (const admit of waiting) admit();
      if (!slots.active && !waiting.size) this.codemodeScopes.delete(scope);
    };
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

  async runTurn(req: TurnCommitRequest): Promise<RunnerTurnResult> {
    if (this.disposed) throw new Error("Pi runner is disposed");
    if (this.active.has(req.sessionId)) throw new Error(`Pi turn already active for ${req.sessionId}`);
    const controller = new AbortController();
    const signal = req.signal ? AbortSignal.any([req.signal, controller.signal]) : controller.signal;
    const turn: ActiveTurn = { controller, signal, mailbox: req.parentMailbox, closing: false,
      done: Promise.resolve().then(() => this.execute(req, turn)) };
    this.active.set(req.sessionId, turn);
    try {
      return await turn.done;
    } finally {
      this.active.delete(req.sessionId);
    }
  }

  private async execute(req: TurnCommitRequest, turn: ActiveTurn): Promise<RunnerTurnResult> {
    const { signal } = turn;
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
    let stall: StreamIdleError | undefined;
    let terminalCause: "stall" | "abort" | undefined;
    let idle: ReturnType<typeof createStreamIdleWatchdog> | undefined;
    let compacting = false;
    const stopSession = (current: AgentSession): void => {
      current.clearQueue();
      aborting ??= current.abort().catch(() => undefined);
    };
    const abort = (): void => {
      if (this.active.get(req.sessionId) !== turn || !signal.aborted || !session) return;
      if (terminalCause) return;
      terminalCause = "abort";
      idle?.stop();
      stopSession(session);
    };
    try {
      const provider = req.provider ?? settings.provider;
      const sessionHeader = settings.providers[provider]?.sessionHeader ?? (provider === "codex-lb" ? "session_id" : false);
      const model = new ModelRegistry(runtime).find(provider, modelId);
      if (!model) throw new Error(`Unknown Pi model: ${provider}/${modelId}`);
      const workspace = agent.workspace;
      const agentDir = join(agent.stateDir, "pi");
      const settingsManager = SettingsManager.inMemory();
      const codemode = { ...settings.codemode, ...req.codemodeOverride };
      const availableTools = this.tools.list(req.allowedToolNames);
      const profileWorkers = req.codemodeOverride?.maxWorkers;
      const codemodeFactory = codemode.mode === "off" ? undefined : codemodeExtension(codemode.mode, codemode,
        profileWorkers && profileWorkers > 0 ? (toolSignal) => this.reserveCodemodeSlot(
          req.codemodeScope ?? req.sessionId, profileWorkers, toolSignal ? AbortSignal.any([signal, toolSignal]) : signal,
        ) : undefined);
      if (codemodeFactory && availableTools.some(({ name }) => name === "codemode")) {
        throw new Error('The tool name "codemode" is reserved when Pi codemode is enabled');
      }
      const situated = req.contextStrategy === "situated";
      const saved = !situated && req.nativeHandleId ? this.db.loadPiSession(req.sessionId) : null;
      if (!situated && req.nativeHandleId && !saved) {
        throw Object.assign(new Error(`Missing Pi native session: ${req.nativeHandleId}`), { code: "MISSING_NATIVE_HANDLE" });
      }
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
      const persistedCount = sessionManager.getEntryCount();
      const catchUp = req.recentEvents?.filter((event) => event.seq > (saved ? req.coveredThroughSeq ?? 0 : 0)) ?? [];
      const missedHistory = catchUp.flatMap((event) =>
        (event.kind === "user" || event.kind === "assistant") && typeof event.payload.text === "string"
          ? [{ eventId: event.eventId, role: event.kind, text: event.payload.text, timestamp: event.occurredAt }] : []);
      if (!situated) {
        for (const { role, text, timestamp } of missedHistory) {
          if (role === "user") sessionManager.appendMessage({ role, content: text, timestamp });
          else sessionManager.appendMessage({
            role, content: [{ type: "text", text }], timestamp, api: model.api, provider: model.provider, model: model.id,
            stopReason: "stop", usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0,
              totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
          });
        }
      }
      const beforePrompt = sessionManager.getEntryCount();
      const context = [...req.wakeContextBlocks, ...foreignToolContext(catchUp, settings.foreignContext),
        ...(situated && missedHistory.length ? [`Recent transcript (context only):\n${JSON.stringify(
          missedHistory.map(({ role, text, timestamp }) => ({ role, text, timestamp })),
        )}`] : [])].filter(Boolean).join("\n\n");
      const toolStarts = new Map<string, { time: number; args: Record<string, unknown>; parentToolCallId?: string }>();
      const turnExtension: ExtensionFactory = (pi) => {
        if (settings.streamIdleTimeoutSec > 0) pi.on("provider_stream_event", ({ data }) => {
          if (!compacting && isProviderProgress(data)) idle?.touch();
        });
        pi.on("before_agent_start", (event) => {
          event.systemPromptOptions.customPrompt = codemodeFactory ? req.systemPrompt + "\n\n" + codemodePrompt : req.systemPrompt;
        });
        if (sessionHeader) pi.on("before_provider_headers", ({ headers }) => {
          if (!Object.keys(headers).some((key) => key.toLowerCase() === sessionHeader.toLowerCase())) headers[sessionHeader] = req.sessionId;
        });
        if (context) pi.on("context", ({ messages }) => {
          // This projection is used for the model call, not appended to the session.
          const afterPrompt = messages.findLastIndex(({ role }) => role === "user") + 1;
          return { messages: [...messages.slice(0, afterPrompt), {
            role: "custom", customType: WAKE_CONTEXT, content: context, display: false, timestamp: started,
          }, ...messages.slice(afterPrompt)] };
        });
        for (const tool of availableTools) {
          pi.registerTool({
            name: tool.name, label: tool.label, description: tool.description,
            parameters: Type.Unsafe<Record<string, unknown>>(tool.parameters),
            outputSchema: tool.outputSchema && Type.Unsafe(tool.outputSchema),
            execute: async (toolCallId, args, toolSignal) => {
              // NestedToolCallRunner emits start (including the exact caller id)
              // before invoking the same registered execute callback as a direct call.
              const parentToolCallId = toolStarts.get(toolCallId)?.parentToolCallId;
              const output = await this.tools.execute(tool.name, args, {
                agentId: req.agentId, sessionId: req.sessionId, sessionKey: req.sessionKey, conversationId: req.conversationId,
                runId: req.runId, toolCallId, lane: req.lane, principal: { ...req.principal }, workspace,
                ...(req.originPrincipal && { originPrincipal: { ...req.originPrincipal } }),
                ...(parentToolCallId !== undefined && { parentToolCallId, isCodemodeNested: true }),
                signal: toolSignal ? AbortSignal.any([signal, toolSignal]) : signal,
              });
              if (output.isError && output.structuredContent === undefined) {
                throw new Error(contentText(output.content) || `Tool ${tool.name} failed`);
              }
              return {
                content: output.content, details: output.details ?? {}, isError: output.isError,
                // The SDK contract requires JSON values; Pi serializes them into QuickJS.
                structuredContent: output.structuredContent as AgentToolResult["structuredContent"],
              };
            },
          });
        }
      };
      const resourceLoader = new DefaultResourceLoader({
        cwd: workspace, agentDir, settingsManager, noExtensions: true, noContextFiles: true, noSkills: true,
        disabledBuiltinExtensions: ["mcp", "codemode", "tool_search"],
        extensionFactories: codemodeFactory ? [turnExtension, codemodeFactory] : [turnExtension],
      });
      await resourceLoader.reload();
      if (signal.aborted) return result("");
      ({ session } = await createAgentSession({
        cwd: workspace, agentDir, modelRuntime: runtime, model, settingsManager, sessionManager, resourceLoader,
        noTools: "builtin",
        thinkingLevel: req.thinkingLevel ?? settings.thinkingLevel,
        sessionStartEvent: { type: "session_start", reason: sessionManager.getEntries().length ? "resume" : "startup" },
      }));
      if (codemodeFactory) {
        configurePiCodemodeWorkers(settings.codemode.maxWorkers);
        // Keep script tools active; prepareLoadout hides all but the configured direct declarations.
        session.setActiveToolsByName([...availableTools.map(({ name }) => name), "codemode"]);
      }
      if (situated) session.setAutoCompactionEnabled(false);
      turn.session = session;
      if (signal.aborted) return result("");
      signal.addEventListener("abort", abort, { once: true });
      const toolCalls: RunnerRecordedToolCall[] = [];
      const usage = { inputTokens: 0, outputTokens: 0, cacheReadTokens: 0, cacheWriteTokens: 0 };
      const messages: string[] = [];
      let terminalText = "";
      let providerError: string | undefined;
      const modelSession = session;
      const prepareRequest = modelSession.agent.prepareRequest;
      modelSession.agent.prepareRequest = (request, runSignal) => {
        runSignal?.throwIfAborted();
        return prepareRequest?.(request, runSignal);
      };
      let agentStarted = false;
      idle = createStreamIdleWatchdog(settings.streamIdleTimeoutSec, (err) => {
        if (terminalCause || signal.aborted) return;
        terminalCause = "stall";
        stall = err;
        stopSession(modelSession);
      });
      let mailboxDelivery: { message: object; acknowledge: () => void } | undefined;
      unsubscribe = session.subscribe((event) => {
        switch (event.type) {
          case "agent_start":
            agentStarted = true;
            // Prompt auth/input preflight can outlive an abort, before Pi has
            // a run controller. Forward the latched abort to the new run.
            if (terminalCause || signal.aborted) modelSession.agent.abort();
            else idle?.touch();
            break;
          case "compaction_start":
            compacting = true;
            if (terminalCause || signal.aborted) modelSession.abortCompaction();
            else idle?.compaction();
            break;
          case "compaction_end":
            compacting = false;
            if (agentStarted) idle?.touch();
            // Pre-prompt compaction can finish before image/input prep.
            else idle?.pause();
            break;
          case "summarization_retry_scheduled":
            if (compacting) idle?.compaction(event.delayMs);
            break;
          case "summarization_retry_attempt_start":
            if (compacting) idle?.compaction();
            break;
          case "tool_execution_start": idle?.hold(); break;
          case "tool_execution_end": idle?.release(); break;
          case "message_update": {
            const update = event.assistantMessageEvent;
            if (!("delta" in update) || update.delta) idle?.touch();
            break;
          }
          default:
            if (agentStarted && !compacting) idle?.touch(event.type === "auto_retry_start" ? event.delayMs : 0);
        }
        switch (event.type) {
          case "turn_end": {
            // Pi polls steering after the whole tool batch. A wait in that batch
            // gets first claim; otherwise project the remaining inbox in order.
            const mailbox = turn.mailbox;
            const pending = mailboxDelivery ? undefined : mailbox?.peek();
            if (mailbox && pending?.length && !signal.aborted) {
              const message = { role: "user" as const, content: pending.map(({ text }) => ({ type: "text" as const, text })),
                timestamp: Date.now() };
              mailboxDelivery = { message, acknowledge: () => mailbox.acknowledge(pending) };
              modelSession.agent.steer(message);
            }
            break;
          }
          case "message_start":
            if (mailboxDelivery?.message === event.message) {
              mailboxDelivery.acknowledge();
              mailboxDelivery = undefined;
            }
            break;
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
            terminalText = providerError || message.stopReason === "toolUse" ? "" : text;
            if (text && !providerError) messages.push(text);
            usage.inputTokens += message.usage.input;
            usage.outputTokens += message.usage.output;
            usage.cacheReadTokens += message.usage.cacheRead;
            usage.cacheWriteTokens += message.usage.cacheWrite;
            break;
          }
          case "tool_execution_start":
            toolStarts.set(event.toolCallId, { time: Date.now(), args: event.args, parentToolCallId: event.parentToolCallId });
            req.onEvent?.({ type: "tool_start", toolName: event.toolName, toolCallId: event.toolCallId, args: event.args,
              ...(event.parentToolCallId !== undefined && { parentToolCallId: event.parentToolCallId, nested: true }),
            });
            break;
          case "tool_execution_end": {
            const started = toolStarts.get(event.toolCallId);
            const durationMs = started ? Date.now() - started.time : 0;
            const parentToolCallId = event.parentToolCallId;
            const summary = parentToolCallId === undefined ? contentText(event.result.content) : undefined;
            if (summary !== undefined) toolCalls.push({ toolCallId: event.toolCallId, toolName: event.toolName,
              args: started?.args ?? {}, resultText: summary, isError: event.isError, durationMs });
            req.onEvent?.({
              type: "tool_end", toolName: event.toolName, toolCallId: event.toolCallId, isError: event.isError,
              durationMs, summary,
              ...(parentToolCallId !== undefined && { parentToolCallId, nested: true }),
            });
            toolStarts.delete(event.toolCallId);
            break;
          }
        }
      });
      const prompt = req.parentMailbox?.appendToPrompt(req.prompt) ?? req.prompt;
      const images = req.images?.map((image) => ({ type: "image" as const, ...image }));
      try {
        await session.prompt(prompt, { images, expandPromptTemplates: false });
      } catch (err) {
        // Preserve the watchdog error even if Pi throws during cancellation.
        if (terminalCause !== "stall") throw err;
      } finally {
        idle?.stop();
      }
      if (stall) providerError = stall.message;
      const entries = sessionManager.getEntries();
      const text = messages.join("\n\n");
      const noReply = isSilentReply(terminalText, req.lane);
      const final = { ...result(text), usage, noReply, toolCalls,
        nativeHandleId: situated || providerError ? null : sessionManager.getSessionId() };
      if (entries.length > beforePrompt || !signal.aborted || terminalCause === "stall") {
        const newEntries = entries.slice(beforePrompt);
        const turnEntries = codemodeFactory ? newEntries.map(withoutNestedRecords) : newEntries;
        const commitContext = req.commitContext && {
          ...req.commitContext, representedEventIds: situated ? [] : missedHistory.map(({ eventId }) => eventId),
        };
        this.db.finishTurn({ ...req, signal, commitContext }, providerError ? { ...final, aborted: true } : final, {
          header: sessionManager.getHeader(), entries: [...entries.slice(persistedCount, beforePrompt), ...turnEntries],
          activeLeafId: sessionManager.getLeafId(),
          events: mapPiEntriesToCanonicalEvents(turnEntries, req, noReply), reset: !saved,
        });
      }
      if (stall) throw stall;
      if (providerError && !signal.aborted) throw new Error(providerError);
      return final;
    } catch (err) {
      if (signal.aborted && terminalCause !== "stall") return result("");
      throw err;
    } finally {
      idle?.stop();
      turn.closing = true;
      signal.removeEventListener("abort", abort);
      unsubscribe?.();
      try {
        session?.clearQueue();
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
    const turn = this.active.get(sessionId);
    const session = turn?.session;
    if (!session || session.isIdle || turn.closing || turn.signal.aborted) return false;
    // Queue plain harness input synchronously. AgentSession.steer awaits input hooks before enqueueing.
    session.agent.steer({ role: "user", content: [{ type: "text", text }], timestamp: Date.now() });
    return true;
  }

  steerMailbox(sessionId: string, mailbox: MailboxSteer): boolean {
    const turn = this.active.get(sessionId);
    if (!turn?.session || turn.session.isIdle || turn.closing || turn.signal.aborted) return false;
    turn.mailbox = mailbox;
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
