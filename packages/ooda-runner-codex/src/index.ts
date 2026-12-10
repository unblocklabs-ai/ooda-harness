import { spawn } from "node:child_process";
import type { ChildProcessWithoutNullStreams } from "node:child_process";
import { createInterface } from "node:readline";
import { readFileSync } from "node:fs";
import { Check } from "typebox/value";
import { defineOodaPlugin, isRecord, isSilentReply, MAX_TIMER_MS, nonnegativeInteger, OodaRunnerError, startTimer } from "@unblocklabs/ooda-sdk";
import type {
  OodaHostContext, OodaPluginManifest, OodaRunner, OodaToolDescriptor, RunnerFailureKind, RunnerFailureScope, RunnerFailureStage,
  RunnerRecordedToolCall, RunnerTurnRequest, RunnerTurnResult, TypedRunnerFailure,
} from "@unblocklabs/ooda-sdk";
import {
  buildRunnerPrompt, createStderrTail, recordHostToolCall, RunnerTurnSlots, stopChild, toError, wireToolNames,
} from "@unblocklabs/ooda-sdk/runner";
import type { RunnerTurnSlot } from "@unblocklabs/ooda-sdk/runner";

type TurnRequest = RunnerTurnRequest;
type TurnResult = RunnerTurnResult;

function textSetting(value: unknown, fallback: string): string {
  return typeof value === "string" && value.length ? value : fallback;
}

const manifest: OodaPluginManifest = JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8"));

function nonnegativeNumber(value: unknown, max = Math.floor(Number.MAX_SAFE_INTEGER / 1_000)): number | undefined {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 && value <= max ? value : undefined;
}

/**
 * @deprecated The runner no longer formats schema diagnostics: the host authorizes, then validates, and
 * its redacted diagnostics are returned verbatim. Never echoes argument values, keys, or schema details.
 */
export function formatInvalidToolArguments(name: string, _schema: OodaToolDescriptor["parameters"], raw: unknown): string {
  return isRecord(raw) ? `Invalid arguments for ${name}` : `Invalid arguments for ${name}: arguments must be an object`;
}

function settings({ pluginConfig: config }: OodaHostContext) {
  return {
    command: textSetting(config.command, "codex"),
    codexHome: typeof config.codexHome === "string" ? config.codexHome : null,
    approvalPolicy: textSetting(config.approvalPolicy, "never"),
    sandboxMode: textSetting(config.sandboxMode, "danger-full-access"),
    configOverrides: object(config.configOverrides),
    allowAdditionalPermissions: config.allowAdditionalPermissions === true,
    killGraceMs: nonnegativeInteger(config.killGraceMs, 1_250, MAX_TIMER_MS),
    rpcTimeoutMs: nonnegativeInteger(config.rpcTimeoutMs, 30_000, MAX_TIMER_MS),
    idleTimeoutSec: nonnegativeNumber(config.idleTimeoutSec) ?? 600,
    stderrMaxChars: nonnegativeInteger(config.stderrMaxChars, 4096),
    toolSummaryMaxChars: nonnegativeInteger(config.toolSummaryMaxChars, 500),
    computerUseServers: Array.isArray(config.computerUseServers)
      ? config.computerUseServers.filter((server): server is string => typeof server === "string")
      : ["computer-use", "node_repl", "cua_repl"],
  };
}

function object(value: unknown): Record<string, unknown> {
  return isRecord(value) ? value : {};
}

function boundSummary(text: string, maxChars: number): string {
  if (maxChars === 0 || text.length <= maxChars) return text;
  return maxChars <= 1 ? text.slice(0, maxChars) : `${text.slice(0, maxChars - 1)}…`;
}

const inputText = (text: string) => ({ type: "text", text, text_elements: [] });
type RpcId = string | number;
type TurnEvent = { id?: RpcId; method: string; params: Record<string, unknown> };
type Turn =
  | { phase: "starting"; threadId: string; provisionalEvents: TurnEvent[] }
  | { phase: "running"; threadId: string; turnId: string }
  | { phase: "interrupting"; threadId: string; turnId?: string; provisionalEvents?: TurnEvent[] }
  | { phase: "terminal" };
const turnRequests = new Set([
  "item/tool/call", "item/commandExecution/requestApproval", "item/fileChange/requestApproval",
  "item/permissions/requestApproval", "mcpServer/elicitation/request",
]);
const turnNotifications = new Set([
  "turn/started", "turn/completed", "item/agentMessage/delta", "item/reasoning/textDelta",
  "item/reasoning/summaryTextDelta", "item/started", "item/completed", "thread/tokenUsage/updated", "error",
]);

const RPC_TIMEOUT = "CODEX_RPC_TIMEOUT";

class RpcError extends Error {
  readonly rpcCode?: number;
  readonly data?: unknown;

  constructor(message: string, error?: Record<string, unknown>) {
    super(message);
    if (typeof error?.code === "number") this.rpcCode = error.code;
    if (error?.data !== undefined) this.data = error.data;
  }
}

function typedFailure(kind: RunnerFailureKind, scope: RunnerFailureScope, retryable: boolean, stage: RunnerFailureStage,
  extra: { httpStatus?: number; code?: string } = {}): TypedRunnerFailure {
  const code = extra.code && /^[A-Za-z0-9_.:-]{1,64}$/.test(extra.code) ? extra.code : undefined;
  return {
    kind, scope, retryable, stage,
    message: `${kind}${extra.httpStatus ? ` (HTTP ${extra.httpStatus})` : ""}${code ? ` [${code}]` : ""}`,
    ...(extra.httpStatus !== undefined && { httpStatus: extra.httpStatus }), ...(code && { code }),
  };
}

/** Wraps a failure as an OodaRunnerError that keeps the original message for logs and callers. */
function runnerError(failure: TypedRunnerFailure, message: string, cause?: unknown): OodaRunnerError {
  const error = new OodaRunnerError(failure, cause === undefined ? undefined : { cause });
  error.message = message;
  return error;
}

/**
 * Classifies a Codex turn error from its structured `codexErrorInfo` (a bare variant name, or a single-key
 * object such as `{ responseStreamDisconnected: { httpStatusCode: 502 } }`). Undefined when unstructured.
 */
export function codexTurnFailure(error: unknown, stage: RunnerFailureStage): TypedRunnerFailure | undefined {
  const info = object(error).codexErrorInfo ?? object(error).codex_error_info;
  const variant = typeof info === "string" ? info : isRecord(info) ? Object.keys(info)[0] : undefined;
  if (!variant) return undefined;
  const details = isRecord(info) ? object(info[variant]) : {};
  const status = details.httpStatusCode ?? details.http_status_code;
  const httpStatus = typeof status === "number" && Number.isInteger(status) ? status : undefined;
  const extra = { httpStatus, code: variant };
  switch (variant.replace(/_([a-z])/g, (_, c: string) => c.toUpperCase())) {
    case "usageLimitExceeded": return typedFailure("rate_limit", "credential", true, stage, extra);
    case "contextWindowExceeded": return typedFailure("context_overflow", "turn", false, stage, extra);
    case "unauthorized": return typedFailure("auth_invalid", "credential", false, stage, extra);
    case "badRequest": return typedFailure("bad_request", "turn", false, stage, extra);
    case "internalServerError": return typedFailure("server_error", "endpoint", true, stage, extra);
    case "httpConnectionFailed": case "responseStreamConnectionFailed": case "responseStreamDisconnected":
    case "responseTooManyFailedAttempts":
      if (httpStatus === 429) return typedFailure("rate_limit", "endpoint", true, stage, extra);
      if (httpStatus === 401 || httpStatus === 403) return typedFailure("auth_invalid", "credential", false, stage, extra);
      if (httpStatus !== undefined && httpStatus >= 400 && httpStatus < 500) return typedFailure("bad_request", "turn", false, stage, extra);
      return typedFailure(httpStatus !== undefined ? "server_error" : "network", "endpoint", true, stage, extra);
    default: return undefined;
  }
}

class AppServer {
  private readonly child: ChildProcessWithoutNullStreams;
  private readonly lines: ReturnType<typeof createInterface>;
  private readonly closed: Promise<void>;
  private readonly pending = new Map<number, { resolve(value: unknown): void; reject(error: Error): void }>();
  private readonly config: ReturnType<typeof settings>;
  private childClosed = false;
  private closing = false;
  private nextId = 0;
  private failure?: Error;

  constructor(config: ReturnType<typeof settings>, cwd: string,
    receive: (message: Record<string, unknown>) => void, onFailure: (error: Error) => void) {
    this.config = config;
    this.child = spawn(config.command, ["app-server", "--listen", "stdio://"], {
      cwd, stdio: "pipe", detached: process.platform !== "win32",
      env: { ...process.env, ...(config.codexHome && { CODEX_HOME: config.codexHome }) },
    });
    this.closed = new Promise((resolve) => this.child.once("close", () => {
      this.childClosed = true;
      resolve();
    }));
    const stderr = createStderrTail(this.child.stderr, config.stderrMaxChars);
    const detail = () => {
      const tail = stderr();
      return tail ? `: ${tail.trim()}` : "";
    };
    const fail = (error: Error) => {
      if (this.failure) return;
      this.failure = error;
      for (const request of this.pending.values()) request.reject(error);
      this.pending.clear();
      onFailure(error);
    };
    this.child.on("error", (error: Error & { code?: unknown }) => {
      // A missing or non-executable CLI can never run this turn: skip the candidate.
      if (error.code === "ENOENT" || error.code === "EACCES") {
        fail(runnerError(typedFailure("candidate_unavailable", "runner", false, "preflight", { code: String(error.code) }),
          `Codex CLI is not available: ${error.message}`, error));
      } else fail(error);
    });
    this.child.stdin.on("error", fail);
    this.child.on("close", (code, sig) => fail(new Error(`Codex app-server exited (${sig ?? code})${detail()}`)));
    this.lines = createInterface({ input: this.child.stdout, crlfDelay: Infinity });
    this.lines.on("error", fail);
    this.lines.on("close", () => {
      if (!this.closing) fail(new Error(`Codex app-server stdout closed unexpectedly${detail()}`));
    });
    this.lines.on("line", (line) => {
      if (!line.trim() || this.failure) return;
      try {
        const message = object(JSON.parse(line));
        if (typeof message.method === "string") return receive(message);
        if (typeof message.id !== "number") return;
        const request = this.pending.get(message.id);
        if (!request) return;
        this.pending.delete(message.id);
        if (message.error) request.reject(new RpcError(String(object(message.error).message ?? "Codex RPC error"), object(message.error)));
        else try {
          request.resolve(message.result);
        } catch (err) {
          request.reject(toError(err));
          throw err;
        }
      } catch (err) {
        fail(toError(err));
      }
    });
  }

  allocateId(): number {
    return ++this.nextId;
  }

  write(message: Record<string, unknown>): void {
    if (this.failure) throw this.failure;
    if (this.closing || !this.child.stdin.writable) throw new Error("Codex stdin is closed");
    // Codex app-server's stdio dialect omits the jsonrpc version field.
    this.child.stdin.write(`${JSON.stringify(message)}\n`);
  }

  async request(method: string, params: Record<string, unknown>,
    onResult?: (value: Record<string, unknown>) => void): Promise<Record<string, unknown>> {
    const id = ++this.nextId;
    const { rpcTimeoutMs } = this.config;
    let cancel: (() => void) | undefined;
    try {
      const value = await new Promise<unknown>((resolve, reject) => {
        this.pending.set(id, {
          resolve(value) {
            // A response can establish authority for the very next line in the same stdout chunk.
            onResult?.(object(value));
            resolve(value);
          },
          reject,
        });
        if (rpcTimeoutMs) cancel = startTimer(rpcTimeoutMs, () => {
          this.pending.delete(id);
          reject(Object.assign(new Error(`Codex RPC timed out: ${method}`), { code: RPC_TIMEOUT }));
        });
        this.write({ id, method, params });
      });
      return object(value);
    } finally {
      cancel?.();
      this.pending.delete(id);
    }
  }

  async close(): Promise<void> {
    this.closing = true;
    const error = new Error("Codex app-server is closing");
    for (const request of this.pending.values()) request.reject(error);
    this.pending.clear();
    this.lines.close();
    this.child.stdin.end();
    if (!this.childClosed) await stopChild(this.child, this.closed, this.config.killGraceMs);
  }
}

const tokenKeys = { inputTokens: "inputTokens", outputTokens: "outputTokens", cachedInputTokens: "cacheReadTokens" } as const;

class TurnTracker {
  readonly toolCalls: RunnerRecordedToolCall[] = [];
  private readonly messages = new Map<string, string>();
  private readonly baseline: NonNullable<TurnResult["usage"]> = {};
  private readonly resumed: boolean;
  private readonly onEvent: TurnRequest["onEvent"];
  private usage?: TurnResult["usage"];

  constructor(resumed: boolean, onEvent: TurnRequest["onEvent"]) {
    this.resumed = resumed;
    this.onEvent = onEvent;
  }

  startMessage(id: string): void {
    if (!this.messages.has(id)) this.messages.set(id, "");
  }

  appendMessage(id: string, delta: string): void {
    this.messages.set(id, (this.messages.get(id) ?? "") + delta);
    this.onEvent?.({ type: "delta", text: delta });
  }

  completeMessage(id: string, text: string): void {
    const streamed = this.messages.get(id) ?? "";
    if (text.startsWith(streamed) && text.length > streamed.length) this.appendMessage(id, text.slice(streamed.length));
    this.messages.set(id, text);
  }

  updateUsage(tokenUsage: unknown): void {
    const { total, last } = object(tokenUsage);
    const totals = object(total);
    const latest = object(last);
    for (const [wireKey, key] of Object.entries(tokenKeys)) {
      const count = nonnegativeInteger(totals[wireKey], undefined);
      const step = nonnegativeInteger(latest[wireKey], undefined);
      if (count !== undefined) {
        if (this.baseline[key] === undefined) {
          // A resumed thread's total alone cannot distinguish this turn from earlier usage.
          if (!this.resumed) this.baseline[key] = 0;
          else if (step !== undefined && step <= count) this.baseline[key] = count - step;
          else continue;
        }
        const baseline = this.baseline[key];
        (this.usage ??= { cacheReadIncludedInInput: true })[key] = Math.max(0, count - baseline);
      } else if (step !== undefined && this.baseline[key] === undefined) {
        (this.usage ??= { cacheReadIncludedInInput: true })[key] = step;
      }
    }
  }

  result(lane: TurnRequest["lane"]): Pick<TurnResult, "text" | "noReply" | "usage" | "toolCalls"> {
    const messages = [...this.messages.values()];
    return {
      text: messages.filter(Boolean).join("\n\n"),
      ...(isSilentReply(messages.at(-1), lane) ? { noReply: true } : {}),
      ...(this.usage && { usage: this.usage }),
      toolCalls: this.toolCalls,
    };
  }
}

function toolName(item: Record<string, unknown>): string | undefined {
  switch (item.type) {
    case "commandExecution": return "shell";
    case "fileChange": return "apply_patch";
    case "mcpToolCall": return `${item.server}/${item.tool}`;
    case "webSearch": return "web_search";
    case "collabAgentToolCall": return String(item.tool ?? "agent");
    // Dynamic calls are emitted at the registry boundary so retransmissions cannot duplicate events.
    default: return undefined;
  }
}

class CodexCliRunner implements OodaRunner {
  readonly id = "codex-cli";
  readonly capabilities = {
    supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: true,
    enforcesHarnessToolList: false, supportsImages: true,
  };
  private readonly turns = new RunnerTurnSlots("Codex");
  private readonly activeThreads = new Set<string>();
  private readonly host: OodaHostContext;

  constructor(host: OodaHostContext) { this.host = host; }

  get defaultModel(): string { return textSetting(this.host.pluginConfig.model, "gpt-6.2-sol"); }

  runTurn(req: TurnRequest): Promise<TurnResult> {
    // The slot is reserved before listTools or any other synchronous host callback can re-enter dispose.
    return this.turns.run(req, (signal, active) => this.execute(req, signal, active));
  }

  private async execute(req: TurnRequest, signal: AbortSignal, active: RunnerTurnSlot): Promise<TurnResult> {
    const started = Date.now();
    const cfg = settings(this.host);
    const workspace = this.host.workspace;
    const model = req.model ?? this.defaultModel;
    const autoApprove = req.autoApproveRunnerPrompts ?? this.host.defaults.autoApproveRunnerPrompts;
    const situated = req.contextStrategy === "situated";
    let nativeHandleId = situated ? undefined : req.nativeHandleId ?? undefined;
    const tracker = new TurnTracker(Boolean(nativeHandleId), req.onEvent);
    const result = (aborted: boolean): TurnResult => ({
      runId: req.runId, sessionId: req.sessionId, runner: this.id, model, nativeHandleId: situated ? undefined : nativeHandleId,
      ...tracker.result(req.lane), durationMs: Date.now() - started,
      ...(aborted && { aborted: true }),
    });
    if (signal.aborted) return result(true);
    const registry = wireToolNames(this.host.listTools(req.allowedToolNames), { reservePrefix: false });
    if (signal.aborted) return result(true);
    const toolAbort = new AbortController();
    const { signal: toolSignal } = toolAbort;
    const tools = new Map<string, ReturnType<typeof callTool>>();
    const nativeTools = new Map<string, { time: number; args: Record<string, unknown> }>();
    const endedTools = new Set<string>();
    let turn: Turn | undefined;
    let cancelInterrupt: (() => void) | undefined;
    let cancelIdle: (() => void) | undefined;
    let activeHostTools = 0;
    let peerShutdown: Promise<void> | undefined;
    const stopPeer = (): Promise<void> => peerShutdown ??= peer.close();
    const clearIdleWatchdog = () => {
      cancelIdle?.();
      cancelIdle = undefined;
    };
    let settle!: (error?: Error, interrupted?: boolean) => void;
    const completion = new Promise<boolean>((resolve, reject) => {
      settle = (error, interrupted) => {
        if (turn?.phase === "terminal") return;
        turn = { phase: "terminal" };
        clearIdleWatchdog();
        stopPeer();
        toolAbort.abort();
        if (error && !signal.aborted) reject(error);
        else resolve(signal.aborted || interrupted === true);
      };
    });
    const fail = (err: unknown) => settle(toError(err));
    // Nothing reached the model before turn/start; no tool can have run before the first item.
    let submitted = false;
    const stage = (): RunnerFailureStage => !submitted ? "connect" : tracker.toolCalls.length || tools.size || nativeTools.size ? "tool" : "stream";
    const turnFailure = (error: unknown, message: string): Error => {
      const failure = codexTurnFailure(error, stage());
      return failure ? runnerError(failure, message) : new Error(message);
    };
    const hasActiveToolWork = () => activeHostTools > 0 || nativeTools.size > 0;
    const refreshIdleWatchdog = () => {
      clearIdleWatchdog();
      if (!(cfg.idleTimeoutSec > 0) || turn?.phase !== "running" || hasActiveToolWork() || signal.aborted) return;
      cancelIdle = startTimer(Math.min(cfg.idleTimeoutSec * 1_000, Number.MAX_SAFE_INTEGER), () => {
        const current = turn;
        if (current?.phase !== "running" || hasActiveToolWork() || signal.aborted) return;
        this.host.logger.warn("Codex CLI turn idle timeout", { runId: req.runId, idleTimeoutSec: cfg.idleTimeoutSec });
        try {
          peer.write({
            id: peer.allocateId(),
            method: "turn/interrupt",
            params: { threadId: current.threadId, turnId: current.turnId },
          });
        } catch { /* Peer may already be closing or broken. */ }
        settle(runnerError(typedFailure("timeout", "runner", true, stage(), { code: "idle_timeout" }),
          `Codex turn stalled for ${cfg.idleTimeoutSec}s`));
      });
    };

    const toolFailure = (text: string) => ({ success: false, contentItems: [{ type: "inputText", text }] });
    const callTool = async (callId: string, wireName: string, raw: unknown) => {
      const tool = registry.get(wireName);
      if (!tool) {
        refreshIdleWatchdog();
        return toolFailure(`Unknown tool: ${wireName}`);
      }
      const { name } = tool;
      // A non-object is a protocol error that names no part of the schema.
      if (!isRecord(raw)) {
        refreshIdleWatchdog();
        return toolFailure(`Invalid arguments for ${name}: arguments must be an object`);
      }
      const args = object(raw);
      // `registry` is a turn-start snapshot, and the run's grant can narrow mid-turn. Schema diagnostics
      // disclose the tool's schema, so they never come from the snapshot: an invalid call goes to the
      // host, which authorizes the run first (live policy, deny list, job scope) and only then validates.
      // Its refusal or redacted diagnostics become the call's failure, with no tool event.
      // If the host's live schema accepts what the snapshot rejected and the tool runs, it is recorded as usual.
      const invalid = !Check(tool.parameters, args);
      const outcome = await recordHostToolCall({
        toolCallId: callId, toolName: name, args, toolCalls: tracker.toolCalls, onEvent: req.onEvent, signal: toolSignal,
        execute: () => this.host.executeTool(name, args, { runId: req.runId, toolCallId: callId, signal: toolSignal }),
        onActive: (delta) => {
          activeHostTools += delta;
          refreshIdleWatchdog();
        },
        deferStartUntilAccepted: invalid,
      });
      if (!outcome.recorded) return toolFailure(outcome.resultText || `Invalid arguments for ${name}`);
      const contentItems = outcome.ok
        ? outcome.output.content.map((item) => item.type === "text"
          ? { type: "inputText", text: item.text }
          : { type: "inputImage", imageUrl: `data:${item.mimeType};base64,${item.data}` })
        : toolFailure(outcome.resultText).contentItems;
      return { success: !outcome.isError, contentItems };
    };

    const handleItem = (item: Record<string, unknown>, complete: boolean) => {
      if (typeof item.id !== "string") return;
      if (item.type === "agentMessage") {
        if (complete && typeof item.text === "string") tracker.completeMessage(item.id, item.text);
        else if (!complete) tracker.startMessage(item.id);
        return;
      }
      const name = toolName(item);
      if (!name || endedTools.has(item.id)) return;
      const args = item.type === "commandExecution" ? { command: item.command } : object(item.arguments);
      if (!complete && !nativeTools.has(item.id)) {
        nativeTools.set(item.id, { time: Date.now(), args });
        req.onEvent?.({ type: "tool_start", toolCallId: item.id, toolName: name, args });
      } else if (complete) {
        const start = nativeTools.get(item.id);
        nativeTools.delete(item.id);
        endedTools.add(item.id);
        const durationMs = start ? Date.now() - start.time : 0;
        const isError = ["failed", "declined", "interrupted"].includes(String(item.status)) ||
          Boolean(item.error) || (typeof item.exitCode === "number" && item.exitCode !== 0);
        const output = item.aggregatedOutput ?? item.result ?? item.error ?? "";
        const resultText = typeof output === "string" ? output : JSON.stringify(output);
        tracker.toolCalls.push({ toolCallId: item.id, toolName: name, args: start?.args ?? args, resultText, isError, durationMs });
        req.onEvent?.({ type: "tool_end", toolCallId: item.id, toolName: name,
          durationMs, isError, summary: boundSummary(resultText, cfg.toolSummaryMaxChars) });
      }
    };
    const completeTurn = (turn: Record<string, unknown>) => {
      if (Array.isArray(turn.items)) for (const item of turn.items) handleItem(object(item), true);
      if (turn.status === "interrupted") settle(undefined, true);
      else if (turn.status === "completed") settle();
      else settle(turnFailure(turn.error, String(object(turn.error).message ?? `Codex turn ended with status ${String(turn.status)}`)));
    };

    const sendInterrupt = (threadId: string, turnId: string) => {
      void peer.request("turn/interrupt", { threadId, turnId }).catch(fail);
    };
    const interrupt = () => {
      const current = turn;
      if (current?.phase === "terminal" || current?.phase === "interrupting") return;
      if (!current || cfg.killGraceMs === 0) return settle();
      const turnId = current.phase === "running" ? current.turnId : undefined;
      turn = current.phase === "starting"
        ? { phase: "interrupting", threadId: current.threadId, provisionalEvents: current.provisionalEvents }
        : { phase: "interrupting", threadId: current.threadId, turnId };
      clearIdleWatchdog();
      toolAbort.abort();
      cancelInterrupt = startTimer(1_500, () => settle());
      if (turnId) sendInterrupt(current.threadId, turnId);
    };
    const handleRequest = (id: RpcId, method: string, params: Record<string, unknown>) => {
      const current = turn;
      const inThread = current?.phase === "running" && !signal.aborted && params.threadId === current.threadId;
      const inTurn = inThread && params.turnId === current.turnId;
      const inTurnOrNullTurn = inThread && (params.turnId === null || inTurn);
      const canApprove = inTurn && autoApprove;
      if (method !== "item/tool/call") {
        if (method === "item/commandExecution/requestApproval" || method === "item/fileChange/requestApproval") {
          const command = method === "item/commandExecution/requestApproval";
          const allowed = canApprove && typeof params.itemId === "string" && (command
            ? (params.kind === undefined || params.kind === "command") && params.networkApprovalContext == null &&
              (params.additionalPermissions == null || cfg.allowAdditionalPermissions) &&
              (!Array.isArray(params.availableDecisions) || params.availableDecisions.includes("accept"))
            : params.grantRoot == null);
          peer.write({ id, result: { decision: allowed ? "accept" : "decline" } });
        } else if (method === "item/permissions/requestApproval") {
          const allowed = canApprove && cfg.allowAdditionalPermissions;
          peer.write({ id, result: { permissions: allowed ? object(params.permissions) : {}, scope: "turn" } });
        } else if (method === "mcpServer/elicitation/request") {
          const serverName = typeof params.serverName === "string" ? params.serverName : "";
          const serverAllowed = cfg.computerUseServers.includes("*") || cfg.computerUseServers.includes(serverName);
          const modeAllowed = params.mode === "form" || params.mode === "openai/form" || params.mode === "openaiForm";
          const schema = object(params.requestedSchema);
          const properties = object(schema.properties);
          const names = Object.keys(properties);
          const field = names[0];
          const validForm = schema.type === "object" && schema.properties !== null && typeof schema.properties === "object" &&
            !Array.isArray(schema.properties) && (names.length === 0 || (names.length === 1 &&
              ["accept", "allow", "approve", "approved", "confirm", "confirmed"].includes(field) && object(properties[field]).type === "boolean")) &&
            (!Array.isArray(schema.required) || schema.required.every((key) => names.includes(key)));
          const allowed = inTurnOrNullTurn && autoApprove && serverAllowed && modeAllowed && validForm;
          const content = allowed ? (field ? { [field]: true } : {}) : null;
          peer.write({ id, result: { action: allowed ? "accept" : "decline", content, _meta: null } });
        } else peer.write({ id, error: { code: -32601, message: "Unsupported request" } });
        if (inTurnOrNullTurn) refreshIdleWatchdog();
        return;
      }
      const { callId, tool, namespace } = params;
      if (!inTurn || typeof callId !== "string" || typeof tool !== "string" || namespace != null) {
        peer.write({ id, result: toolFailure("Tool call does not belong to the active Codex turn") });
        return;
      }
      let call = tools.get(callId);
      if (!call) {
        // Own this call before onEvent or executeTool can synchronously abort the turn.
        let attach!: (work: ReturnType<typeof callTool>) => void;
        call = new Promise((resolve) => { attach = resolve; });
        tools.set(callId, call);
        attach(callTool(callId, tool, params.arguments).catch((err: unknown) => toolFailure(String(err))));
      }
      void call.then((output) => { if (turn?.phase === "running") peer.write({ id, result: output }); }).catch(fail);
    };
    const notificationTurnId = (params: Record<string, unknown>) => {
      const nestedId = object(params.turn).id;
      if (params.turnId != null && nestedId != null && params.turnId !== nestedId) return undefined;
      return params.turnId ?? nestedId;
    };
    const isTerminalNotification = ({ method, params }: TurnEvent) =>
      method === "turn/completed" || (method === "error" && params.willRetry !== true);
    const handleNotification = (method: string, params: Record<string, unknown>) => {
      switch (method) {
        case "item/agentMessage/delta":
          if (typeof params.itemId === "string" && typeof params.delta === "string") tracker.appendMessage(params.itemId, params.delta);
          break;
        case "item/reasoning/textDelta": case "item/reasoning/summaryTextDelta":
          if (typeof params.delta === "string") req.onEvent?.({ type: "thinking", text: params.delta });
          break;
        case "item/started": case "item/completed":
          handleItem(object(params.item), method === "item/completed");
          break;
        case "turn/completed":
          completeTurn(object(params.turn));
          break;
        case "thread/tokenUsage/updated":
          tracker.updateUsage(params.tokenUsage);
          break;
        case "error":
          if (params.willRetry !== true) settle(turnFailure(params.error, String(object(params.error).message ?? "Codex turn failed")));
          break;
      }
    };
    const receiveTurnEvent = ({ id, method, params }: TurnEvent) => {
      const current = turn;
      if (current?.phase === "terminal") return;
      const notification = id === undefined && turnNotifications.has(method);
      const eventTurn = id === undefined ? notificationTurnId(params) : params.turnId;
      const provisionalEvents = current?.phase === "starting" || current?.phase === "interrupting" ? current.provisionalEvents : undefined;
      if (provisionalEvents && params.threadId === current?.threadId && typeof eventTurn === "string" &&
        (notification || (id !== undefined && turnRequests.has(method)))) {
        provisionalEvents.push({ id, method, params });
        return;
      }
      if (id !== undefined) return handleRequest(id, method, params);
      if ((current?.phase === "running" || current?.phase === "interrupting") &&
        params.threadId === current.threadId && typeof eventTurn === "string" && eventTurn === current.turnId) {
        if (notification) {
          handleNotification(method, params);
          if (turn?.phase === "running") refreshIdleWatchdog();
        } else if (current.phase === "running") {
          refreshIdleWatchdog();
        }
      }
    };
    const peer = new AppServer(cfg, workspace, (message) => {
      if (typeof message.method !== "string") return;
      const id = typeof message.id === "string" || typeof message.id === "number" ? message.id : undefined;
      receiveTurnEvent({ id, method: message.method, params: object(message.params) });
    }, fail);

    let lockedThreadId: string | undefined;
    const lockThread = (id: string) => {
      if (this.activeThreads.has(id)) throw new Error("Codex thread already has an active turn");
      this.activeThreads.add(id);
      lockedThreadId = id;
    };
    const isTerminal = () => turn?.phase === "terminal";
    const start = async (): Promise<boolean> => {
      await peer.request("initialize", {
        clientInfo: { name: manifest.id, version: manifest.version }, capabilities: { experimentalApi: true },
      });
      if (isTerminal()) return completion;
      peer.write({ method: "initialized", params: {} });
      const common = { cwd: workspace, model, approvalPolicy: cfg.approvalPolicy, sandbox: cfg.sandboxMode,
        // The harness owns project instructions, including private-file filtering.
        developerInstructions: req.systemPrompt, config: { ...cfg.configOverrides, project_doc_max_bytes: 0, "memories.use_memories": false } };
      if (nativeHandleId) lockThread(nativeHandleId);
      const thread = await (nativeHandleId
        ? peer.request("thread/resume", { ...common, threadId: nativeHandleId, excludeTurns: true }).catch((error: unknown) => {
          if (error instanceof RpcError && /^(?:thread not found\s*(?::|$)|no rollout found for thread id\s+)/i.test(error.message)) {
            Object.assign(error, { code: "MISSING_NATIVE_HANDLE" });
          }
          throw error;
        })
        : peer.request("thread/start", { ...common, ephemeral: situated, dynamicTools: [...registry].map(([name, tool]) => ({
          type: "function", name, description: tool.description, inputSchema: tool.parameters,
        })) }));
      if (isTerminal()) return completion;
      const id = object(thread.thread).id;
      if (typeof id !== "string") throw new Error("Codex did not return a thread ID");
      if (lockedThreadId && id !== lockedThreadId) throw new Error("Codex resumed an unexpected thread");
      if (!lockedThreadId) lockThread(id);
      nativeHandleId = id;
      const level = req.thinkingLevel;
      const input = [inputText(buildRunnerPrompt(req)),
        ...(req.images ?? []).map((image) => ({ type: "image", url: `data:${image.mimeType};base64,${image.data}` }))];
      if (isTerminal()) return completion;
      turn = { phase: "starting", threadId: id, provisionalEvents: [] };
      submitted = true;
      await peer.request("turn/start", {
        threadId: id, effort: level === "off" ? "none" : level === "max" ? "xhigh" : level, input,
      }, (response) => {
        const current = turn;
        if (current?.phase !== "starting" && current?.phase !== "interrupting") return;
        const startedTurn = object(response.turn);
        const turnId = startedTurn.id;
        if (typeof turnId !== "string" || !turnId) throw new Error("Codex did not return a turn ID");
        const provisional = current.provisionalEvents ?? [];
        const passive = provisional.filter((event) => event.id === undefined && notificationTurnId(event.params) === turnId);
        if (startedTurn.status !== "inProgress" || passive.some(isTerminalNotification)) {
          // No buffered request can acquire authority after the matching turn has already ended.
          for (const event of provisional) {
            if (event.id !== undefined) handleRequest(event.id, event.method, event.params);
          }
          for (const event of passive) {
            if (isTerminal()) break;
            handleNotification(event.method, event.params);
          }
          if (!isTerminal()) completeTurn(startedTurn);
          return;
        }
        if (current.phase === "interrupting") {
          turn = { phase: "interrupting", threadId: id, turnId };
        } else {
          turn = { phase: "running", threadId: id, turnId };
        }
        for (const event of provisional) receiveTurnEvent(event);
        if (current.phase === "interrupting" && !isTerminal()) sendInterrupt(id, turnId);
        else if (turn?.phase === "running") refreshIdleWatchdog();
      });
      return completion;
    };
    try {
      active.steer = async (text) => {
        const current = turn;
        if (current?.phase !== "running" || signal.aborted) return false;
        const { threadId, turnId } = current;
        try {
          await peer.request("turn/steer", { threadId, expectedTurnId: turnId, input: [inputText(text)] });
          return true;
        } catch { return false; }
      };
      let aborted: boolean;
      try {
        signal.addEventListener("abort", interrupt, { once: true });
        if (signal.aborted) interrupt();
        aborted = await Promise.race([completion, ...(isTerminal() ? [] : [start()])]);
      } finally {
        turn = { phase: "terminal" };
        clearIdleWatchdog();
        toolAbort.abort();
        signal.removeEventListener("abort", interrupt);
        cancelInterrupt?.();
        try {
          // A host tool can await a steer on this peer, even with RPC timeouts disabled.
          const [shutdown] = await Promise.allSettled([stopPeer(), Promise.allSettled(tools.values())]);
          if (shutdown.status === "rejected") throw shutdown.reason;
        } finally {
          if (lockedThreadId) this.activeThreads.delete(lockedThreadId);
        }
      }
      return result(aborted);
    } catch (caught) {
      if (signal.aborted) return result(true);
      let err = caught;
      // An RPC timeout (e.g. `initialize` / `thread/start` before the prompt was submitted) is a typed outage:
      // `connect` before turn/start (nothing reached the model; safe to route around), post-submit otherwise.
      if (!(err instanceof OodaRunnerError) && object(err).code === RPC_TIMEOUT) {
        err = runnerError(typedFailure("timeout", "runner", true, stage(), { code: "rpc_timeout" }),
          err instanceof Error ? err.message : "Codex RPC timed out", err);
      }
      if (err instanceof Error && tracker.toolCalls.length) Object.assign(err, { partialToolCalls: tracker.toolCalls });
      throw err;
    }
  }

  steer(sessionId: string, text: string): Promise<boolean> {
    return this.turns.steer(sessionId, text);
  }

  async abort(sessionId: string): Promise<boolean> {
    return this.turns.abort(sessionId);
  }

  dispose(): Promise<void> {
    return this.turns.dispose();
  }
}

export default defineOodaPlugin({
  manifest,
  register(api) { api.registerRunner(new CodexCliRunner(api.host)); },
});
