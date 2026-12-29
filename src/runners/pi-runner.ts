import {
  buildSessionProjection, createAgentSession, DefaultResourceLoader, ModelRegistry, ModelRuntime, SessionManager, SettingsManager,
} from "@earendil-works/pi-coding-agent";
import type { AgentSession, AgentToolResult, ExtensionFactory, FileEntry, SessionEntry, ToolNamespace } from "@earendil-works/pi-coding-agent";
import { getPromptCacheTtlMs, InMemoryCredentialStore } from "@earendil-works/pi-ai";
import type { CredentialStore, ImageContent, ThinkingLevelMap } from "@earendil-works/pi-ai";
import type { AgentMessage } from "@earendil-works/pi-agent-core";
import { OodaRunnerError, startTimer, typedRunnerFailure } from "@unblocklabs/ooda-sdk";
import type { MailboxSteer, OodaRunner, Principal, RunnerFailureStage, RunnerRecordedToolCall, RunnerTurnResult, SteerOptions,
  ToolCallContext, ToolExecutionResult, TurnCompletionGate, TurnLane, TypedRunnerFailure } from "@unblocklabs/ooda-sdk";
import { Type } from "typebox";
import { createHash } from "node:crypto";
import { chmodSync, statSync } from "node:fs";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { configurePiCodemodeWorkers, defaultInlineBase64MaxChars, isSharedAudience } from "../config.ts";
import { isInternalWake } from "../core/engine.ts";
import { hostedVideoTool } from "../tool-policy.ts";
import { classifyRunnerFailure } from "../core/failover.ts";
import { trackPending } from "../core/queue.ts";
import { errorMessage } from "../core/errors.ts";
import { logTelemetry } from "../core/logger.ts";
import { isSilentReply } from "../core/sentinels.ts";
import { redundantCronAliases } from "../cron/tools.ts";
import { presentTool } from "../objectives/tools.ts";
import { redundantLifecycleAliases } from "../subagents/tool-names.ts";
import type { CanonicalEventInput, PiSessionDelta, StateDb, TurnCommitRequest } from "../store/db.ts";
import { createFacts, harnessFacts, observeTool } from "../subagents/harness-facts.ts";
import type { ToolRegistry } from "../tools/registry.ts";
import type { CustomModelConfig, CustomProviderConfig, OodaConfig } from "../types.ts";
import { boundedErrorResult, codemodeExtension, collapseErrorText, collapseReplacedCodemodeCatalog, collapseToolErrors, contentText, foreignToolContext, messageText,
  cacheWarmUsage, lastCacheWarmAt, mapPiEntryToCanonicalEvents, mergeRecentImages, piNestedToolCallEvent, piToolResultEvent, projectImages, pruneColdToolResults, recoveredPiToolContext, terminalAssistantText, withBoundedToolErrors,
  shieldDetails, withOriginalImages, withoutNestedRecords } from "./pi-history.ts";
import { COMPLETION_GATE_BOUNCE, completionGateRun, settleChildrenCheck, type CompletionGateLogEntry } from "./completion-gate.ts";
import { createHostedVideoRead } from "./openai-video.ts";
import { createStreamWatchdog, type StreamIdleError, type StreamStallInfo, type StreamWatchdog } from "./stream-idle.ts";
import { ShadowNotebookManager, type NotebookSession } from "./shadow-notebook.ts";

const WAKE_CONTEXT = "ooda-context";
const RECOVERED_TOOLS = "ooda-recovered-tools";
const STALL_RETRY = "ooda-stall-retry";
const COMPACTION_PIN = "ooda-compaction-pin";

/** Appends a turn's next reply segment, skipping a silent one. */
const joinReply = (kept: string, next: string, lane: TurnLane): string =>
  [kept, isSilentReply(next, lane) ? "" : next.trim()].filter(Boolean).join("\n\n");

/** Mentions only tools the run declares, so the prompt never promises unavailable tools falsely. */
export const codemodePrompt = ({ extract, mouth = false }: { extract: boolean; mouth?: boolean }) => [
  !mouth && "For independent direct tool calls (read_file, edit_file, write_file, process), emit multiple tool calls in a single turn to execute in parallel.",
  "Use codemode (with Promise.allSettled) when you need JS filtering, loops, chaining, or hidden tools (such as web_search or web_fetch).",
  `Inside codemode, project structured data (such as raw web_search arrays or JSON records) down to the fields you need before text()/return, and return extracted fields${extract ? ", top matches, or tools.extract/tools.decide outputs" : " or top matches"} rather than whole pages.`,
  "Shell commands inside JS template literals interpret backslashes (\\n, \\(, \\d): use String.raw`...` to keep them literal (do not double-escape), or write multi-line scripts with write_file.",
].filter(Boolean).join(" ");

const defaultReasoningThinkingLevelMap: ThinkingLevelMap = { xhigh: "xhigh", max: "max" };
// pi-ai's Google adapter accepts only minimal..xhigh (no "max"); clamping max -> xhigh avoids a runtime throw.
const googleReasoningThinkingLevelMap: ThinkingLevelMap = { xhigh: "xhigh" };

function resolveThinkingLevelMap(
  api: CustomProviderConfig["api"],
  reasoning: boolean,
  configured?: CustomModelConfig["thinkingLevelMap"],
): ThinkingLevelMap | undefined {
  const overrides = configured
    ? Object.fromEntries(Object.entries(configured).filter(([, value]) => value !== undefined)) as ThinkingLevelMap
    : undefined;
  if (!reasoning) return overrides && Object.keys(overrides).length ? overrides : undefined;
  const defaults = api === "google-generative-ai" ? googleReasoningThinkingLevelMap : defaultReasoningThinkingLevelMap;
  return { ...defaults, ...overrides };
}

/** Pi's credential file (`ooda auth login`): stored API keys and OAuth subscriptions, refreshed in place. */
export const piAuthPath = (stateDir: string): string => join(stateDir, "pi", "auth.json");

/**
 * With `authPath`, credentials are read from (and refreshed OAuth tokens written to) that file; Pi serializes writers
 * across processes with a file lock. Without it, nothing touches disk: `credentials`, else an empty in-memory store.
 * Precedence per provider: `runtime.providers.*.apiKey`, then the stored credential, then environment variables.
 */
export async function createPiModelRuntime(providers: OodaConfig["runtime"]["providers"],
  { authPath, credentials = new InMemoryCredentialStore() }: { authPath?: string; credentials?: CredentialStore } = {}): Promise<ModelRuntime> {
  // Pi creates the file 0600 but keeps an existing file's mode.
  if (authPath && (statSync(authPath, { throwIfNoEntry: false })?.mode ?? 0) & 0o077) chmodSync(authPath, 0o600);
  const runtime = await ModelRuntime.create({ ...(authPath ? { authPath } : { credentials }), modelsPath: null, refreshOnCreate: false });
  // Pi lets a stored credential override a configured key. An explicit OODA key must win, so hide the stored one. Pi has
  // no public hook for this (setRuntimeApiKey would send `!command` and `$VAR` keys unresolved), hence the private store.
  const explicitKey = (value: string | undefined) => value?.trim() ? value : undefined;
  const { credentials: store } = runtime as unknown as { credentials: CredentialStore };
  const read = store.read.bind(store);
  store.read = async (id, options) => Object.hasOwn(providers, id) && explicitKey(providers[id].apiKey) ? undefined : read(id, options);
  for (const [id, provider] of Object.entries(providers)) {
    runtime.registerProvider(id, {
      ...provider,
      // OpenAI-compatible local servers may not require authentication, but the client needs a key.
      apiKey: explicitKey(provider.apiKey) || (!runtime.getProvider(id) && !provider.authHeader ? "unused" : undefined),
      models: provider.models.map((model) => {
        const contextWindow = model.contextWindow ?? 128_000;
        const reasoning = model.reasoning ?? false;
        const thinkingLevelMap = resolveThinkingLevelMap(provider.api, reasoning, model.thinkingLevelMap);
        return {
          id: model.id,
          name: model.name ?? model.id,
          reasoning,
          ...(thinkingLevelMap && { thinkingLevelMap }),
          input: model.input ?? ["text"],
          contextWindow,
          // Configured output limits are honored as-is; unspecified defaults to min(contextWindow, 32_000) so
          // providers with hard output ceilings below their context window do not 400.
          maxTokens: model.maxTokens !== undefined && model.maxTokens > 0 ? model.maxTokens : Math.min(contextWindow, 32_000),
          cost: model.cost ?? { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
          ...(model.promptCache && { promptCache: model.promptCache }),
        };
      }),
    });
  }
  return runtime;
}

const HEX = "0123456789abcdefABCDEF";
const ESCAPED_HEX_WHITESPACE = new Set(["0020", "0009", "000a", "000d"]);

/**
 * Counts consecutive whitespace units in one streamed content block: raw ` `, `\t`, `\r`, `\n`,
 * and their JSON escapes (`\t`, `\r`, `\n`, `\u0020`, `\u0009`, `\u000a`, `\u000d`), including
 * escapes split across chunks. Each push is O(chunk.length); earlier output is never rescanned.
 */
export class WhitespaceRunTracker {
  private run = 0;
  private escape = ""; // Pending escape: "", "\\", or "\\u" plus up to three hex digits.
  private readonly limit: number;

  constructor(limit: number) { this.limit = limit; }

  /** `meaningful`: the chunk completed a non-whitespace unit. `degenerate`: the run exceeded the limit. */
  push(chunk: string): { meaningful: boolean; degenerate: boolean } {
    let meaningful = false;
    let degenerate = false;
    const text = () => {
      meaningful = true;
      this.run = 0;
    };
    const space = () => {
      if (this.limit > 0 && ++this.run > this.limit) degenerate = true;
    };
    for (let i = 0; i < chunk.length; i++) {
      const char = chunk[i];
      if (this.escape === "\\") {
        this.escape = "";
        if (char === "t" || char === "r" || char === "n") { space(); continue; }
        if (char === "u") { this.escape = "\\u"; continue; }
        text();
        if (char === "\\") continue; // An escaped backslash.
      } else if (this.escape) {
        if (HEX.includes(char)) {
          this.escape += char;
          if (this.escape.length < 6) continue;
          const hex = this.escape.slice(2).toLowerCase();
          this.escape = "";
          if (ESCAPED_HEX_WHITESPACE.has(hex)) space();
          else text();
          continue;
        }
        this.escape = "";
        text();
      }
      if (char === " " || char === "\t" || char === "\r" || char === "\n") space();
      else if (char === "\\") this.escape = "\\";
      else text();
    }
    return { meaningful, degenerate };
  }
}

export class StreamDegeneracyError extends Error {
  readonly code = "STREAM_DEGENERATE_WHITESPACE";
  readonly retryable = true;

  constructor(maxWhitespaceChars: number) {
    super(`Provider stream emitted more than ${maxWhitespaceChars} consecutive whitespace characters`);
    this.name = "StreamDegeneracyError";
  }
}

export class StreamResponseLimitError extends Error {
  readonly code = "STREAM_RUNAWAY_OUTPUT";
  readonly retryable = true;
  readonly maxResponseChars: number;

  constructor(maxResponseChars: number) {
    super(`Provider stream exceeded ${maxResponseChars} response characters`);
    this.name = "StreamResponseLimitError";
    this.maxResponseChars = maxResponseChars;
  }
}

type StallCause = StreamIdleError | StreamDegeneracyError | StreamResponseLimitError;
/** Where the stream was when it stalled, for the retry log. */
type StallInfo = StreamStallInfo & { lastEvent: string | undefined };

// Raw provider events re-arm the idle watchdog only for lifecycle transitions that settle part of
// the response. Proxies such as codex-lb repeat `response.in_progress` as a keepalive while the
// upstream stream is hung; Pi surfaces it only through `provider_stream_event`, so it never counts.
// Nor does any `*_delta`: judged chunk by chunk, an escape split across chunks (`\u00` + `20`) reads
// as text. Content progress comes from Pi's merged `message_update` stream, where one stateful
// WhitespaceRunTracker per content block sees the whole escape.
export function isProviderProgress(data: unknown): boolean {
  if (data === null || typeof data !== "object" || !("type" in data) || typeof data.type !== "string") return false;
  return /^(?:response\.(?:created|completed|output_item\.(?:added|done)|content_part\.(?:added|done))|content_block_(?:start|stop)|message_(?:start|stop))$/
    .test(data.type);
}

/**
 * Identifies who may see a persisted wake context: the audience (including group membership,
 * sender verification, and person identity) and the tool grant it was retrieved under. A different principal, or a narrower grant, never replays it.
 */
export function wakeContextPrincipalKey(principal: Principal, allowedToolNames?: readonly string[], objectiveScope?: string): string {
  const { medium, accountId, workspaceId, userId, chatType, trustTier, senderVerified, personId } = principal;
  // Hosted video is attachment-scoped. Its presence can change every turn in the same private session.
  const grant = allowedToolNames ? [...new Set(allowedToolNames)].filter((name) => name !== hostedVideoTool).sort() : null;
  // Contributors gate on group membership, sender verification, person identity, and objective visibility policy too.
  const groups = [...new Set(principal.groups ?? [])].sort();
  return createHash("sha256").update(JSON.stringify([medium, accountId ?? null, workspaceId ?? null, userId ?? null, chatType,
    trustTier ?? null, grant, groups, senderVerified ?? null, personId ?? null, objectiveScope ?? null])).digest("hex");
}

function isWakeContext(message: AgentMessage): boolean {
  return message.role === "custom" && message.customType === WAKE_CONTEXT;
}

function wakePrincipalKey(details: unknown): unknown {
  return details && typeof details === "object" && "principalKey" in details ? details.principalKey : undefined;
}

// A short, secret-free cause for retry status lines. Raw provider errors can carry
// request IDs, URLs, or echoed headers, so only well-known classes are surfaced.
function retryReason(message: string): string {
  if (/overload/i.test(message)) return " (provider overloaded)";
  if (/rate.?limit|\b429\b|too many requests/i.test(message)) return " (rate limited)";
  if (/timed? ?out|timeout/i.test(message)) return " (request timed out)";
  const status = /(?:^|\b(?:http|status|code|error)\b[^\d]{0,4})(5\d\d)\b/i.exec(message)?.[1] ?? /\b(50[0234]|52\d)\b/.exec(message)?.[1];
  if (status) return ` (server error ${status})`;
  if (/network|socket|ECONN|fetch failed|terminated/i.test(message)) return " (connection error)";
  return "";
}

/**
 * Classifies a Pi provider failure. pi-ai flattens provider errors to a string (`<Provider> API error (503): <body>`,
 * `<code>: <message>` for a failed response event), so the status comes from the last provider response when
 * Pi saw one, and the code from the provider's own error envelope. Only provider-produced text is parsed.
 */
export function piProviderFailure(errorMessage: string, response?: { status: number; headers: Record<string, string> },
  stage: RunnerFailureStage = "stream"): TypedRunnerFailure {
  const text = errorMessage.trim();
  const textStatus = /\((\d{3})\):/.exec(text)?.[1] ?? /^(\d{3}):/.exec(text)?.[1];
  const status = response && response.status >= 400 ? response.status : textStatus ? Number(textStatus) : undefined;
  let body: unknown;
  const jsonStart = text.indexOf("{");
  if (jsonStart >= 0) {
    try { body = JSON.parse(text.slice(jsonStart)); } catch { /* Not a JSON envelope. */ }
  }
  const code = /^(?:Error Code\s+)?([A-Za-z][A-Za-z0-9_.-]{2,63}):\s/.exec(text)?.[1];
  const errno = /\b(E(?:CONN[A-Z]+|TIMEDOUT|NOTFOUND|AI_AGAIN|PIPE|HOSTUNREACH|NETUNREACH)|UND_ERR_[A-Z_]+)\b/.exec(text)?.[1]
    ?? (/\btimed? ?out\b|\btimeout\b/i.test(text) && status === undefined ? "ETIMEDOUT" : undefined);
  const transport = status === undefined && /fetch failed|connection error|socket hang up/i.test(text);
  const evidence = Object.assign(new Error(transport ? "fetch failed" : "Pi provider error"), {
    status, headers: response?.headers, body, ...(code && { code }), ...(errno && { cause: { code: errno } }),
  });
  return classifyRunnerFailure(evidence, { stage, runner: "pi" });
}

/** Resolves after `ms`, or as soon as `signal` aborts. Never leaves a timer behind. */
function abortableDelay(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) return resolve();
    let cancel: (() => void) | undefined;
    const done = () => {
      cancel?.();
      signal.removeEventListener("abort", done);
      resolve();
    };
    signal.addEventListener("abort", done, { once: true });
    cancel = startTimer(Math.min(ms, Number.MAX_SAFE_INTEGER), done);
  });
}

interface ActiveTurn {
  controller: AbortController;
  signal: AbortSignal;
  session?: AgentSession;
  mailbox?: Pick<MailboxSteer, "peek" | "acknowledge">;
  queuedSteers: Set<object>;
  authorizedSteers: { text: string; canDeliver: () => boolean }[];
  /** An urgent steer arrived: not-yet-started mutating tools of the current step are skipped until it is delivered. */
  interruptPending: boolean;
  /** Cuts off the in-flight model response so the turn resumes with the queued corrections right away. */
  interrupt?: () => void;
  closing: boolean;
  terminalCause?: { kind: "stall"; cause: StallCause; info: StallInfo } | { kind: "abort" | "persistence" };
  done: Promise<RunnerTurnResult>;
  forkPoint?: (toolCallId: string) => string | undefined;
}

type SteerMessage = Parameters<AgentSession["agent"]["steer"]>[0];
type Persistence = { kind: "uncommitted" } | { kind: "committed" } | { kind: "failed"; cause: unknown };

function admitsSteering(turn: ActiveTurn | undefined): turn is ActiveTurn & { session: AgentSession } {
  return !!turn?.session && !turn.session.isIdle && !turn.closing && !turn.terminalCause && !turn.signal.aborted;
}

function enqueueTextSteer(turn: ActiveTurn, session: AgentSession, text: string): void {
  // Queue synchronously; AgentSession.steer awaits input hooks before enqueueing.
  const message = { role: "user" as const, content: [{ type: "text" as const, text }], timestamp: Date.now() };
  turn.queuedSteers.add(message);
  session.agent.steer(message);
}

/** Use the earlier enabled compaction trigger, preserving Pi's minimum reserve. */
export function piSessionSettings(runtime: Pick<OodaConfig["runtime"], "compaction" | "cacheWarming">, contextWindow: number) {
  const { thresholdRatio = 0, thresholdTokens = 0, keepRecentTokens = 0 } = runtime.compaction ?? {};
  const relative = thresholdRatio > 0 ? Math.floor(contextWindow * thresholdRatio) : 0;
  const threshold = relative && thresholdTokens ? Math.min(relative, thresholdTokens) : relative || thresholdTokens;
  const compaction = {
    ...(threshold > 0 && contextWindow > threshold && { reserveTokens: Math.max(16_384, contextWindow - threshold) }),
    ...(keepRecentTokens > 0 && { keepRecentTokens }),
  };
  return { ...(Object.keys(compaction).length > 0 && { compaction }), cacheWarming: runtime.cacheWarming ?? "off" };
}

/** One ModelRuntime per provider config, shared by concurrent turns and disposed once replaced and idle. */
interface SharedRuntime {
  providers: OodaConfig["runtime"]["providers"];
  value: Promise<ModelRuntime>;
  users: number;
}

export class PiRunner implements OodaRunner {
  readonly id = "pi";
  readonly capabilities = {
    supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: true,
    enforcesHarnessToolList: true, supportsImages: true,
    commitsOwnTranscript: true, detectsSilentReply: true,
  };
  private readonly active = new Map<string, ActiveTurn>();
  private readonly videoCleanups = new Set<Promise<void>>();
  private readonly cleanupAbort = new AbortController();
  private readonly codemodeScopes = new Map<string, { active: number; waiting: Set<() => void> }>();
  private runtime?: SharedRuntime;
  /** Every runtime not yet disposed: the current one, and replaced ones still in use. */
  private readonly runtimes = new Set<SharedRuntime>();
  private disposed = false;
  /**
   * Called when a session's persisted wake context was stripped (compaction, or a principal/grant mismatch on
   * resume), so wake-block dedupe re-emits full blocks on the next turn instead of assuming they are still visible.
   */
  onWakeContextReset?: (sessionId: string) => void;
  /** Called after a session's native context was compacted (its cached prefix is rebuilt anyway). */
  onCompaction?: (sessionId: string) => void;
  /** Called once per model request of a session (harness turn counting); must be cheap and never throw into Pi. */
  onModelRequest?: (sessionId: string) => void;
  /** The registered `ooda.turnCompletionGate.v1`, read when a turn wants to end. */
  completionGate?: () => TurnCompletionGate | undefined;
  /** Director mode, opt-in: a reminder for a turn that left an open goal undecided, or undefined to let it end. */
  decisionGuard?: (runId: string) => string | undefined;
  /** Extra text pinned after compaction (director mode: the conversation's open goals). */
  compactionPin?: (sessionId: string, conversationId: string) => string[];
  /** The live goal a session's shadow notebook should record, or undefined when its recorded objective stands. */
  notebookObjective?: (sessionId: string, conversationId: string) => string | undefined;
  /** Tool calls whose old results were pruned on a cold cache, per session (sticky, so the new prefix stays cached). */
  private readonly prunedToolResults = new Map<string, Set<string>>();
  /** Image identities already omitted from the projection, per session (sticky, so the new prefix stays cached). */
  private readonly evictedImages = new Map<string, Set<string>>();

  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly tools: ToolRegistry;
  private readonly notebooks: ShadowNotebookManager;

  constructor(cfg: OodaConfig, db: StateDb, tools: ToolRegistry) {
    this.cfg = cfg;
    this.db = db;
    this.tools = tools;
    this.notebooks = new ShadowNotebookManager(db);
  }

  get defaultModel(): string { return this.cfg.runtime.model; }

  /** Drop per-session projection state when the session archives, ends, or compacts. */
  forgetSession(sessionId: string): void {
    this.notebooks.abortSession(sessionId);
    this.clearProjection(sessionId);
  }

  private clearProjection(sessionId: string): void {
    this.prunedToolResults.delete(sessionId);
    this.evictedImages.delete(sessionId);
  }

  private noteModelRequest(sessionId: string): void {
    try { this.onModelRequest?.(sessionId); }
    catch (err) { console.warn("[pi] model request hook failed", { sessionId, error: errorMessage(err) }); }
  }

  private resetWakeContext(sessionId: string): void {
    try { this.onWakeContextReset?.(sessionId); }
    catch (err) { console.warn("[pi] wake context reset failed", { sessionId, error: errorMessage(err) }); }
  }

  forkPoint(sessionId: string, toolCallId: string): string | undefined {
    return this.active.get(sessionId)?.forkPoint?.(toolCallId);
  }

  private acquireRuntime(): SharedRuntime {
    const { agent, runtime: { providers } } = this.cfg;
    const previous = this.runtime;
    if (!previous || !isDeepStrictEqual(previous.providers, providers)) {
      const created = { providers, users: 0, value: createPiModelRuntime(providers, { authPath: piAuthPath(agent.stateDir) }) };
      this.runtime = created;
      this.runtimes.add(created);
      // The next caller retries a failed creation.
      created.value.catch(() => { if (this.runtime === created) this.runtime = undefined; });
      if (previous && !previous.users) void this.disposeRuntime(previous);
    }
    const shared = this.runtime!;
    shared.users++;
    return shared;
  }

  private releaseRuntime(shared: SharedRuntime): void {
    if (--shared.users === 0 && shared !== this.runtime) void this.disposeRuntime(shared);
  }

  /** Waits for an OAuth refresh in flight, whose rotated token would otherwise be lost. Safe to repeat. */
  private async disposeRuntime(shared: SharedRuntime): Promise<void> {
    try { await (await shared.value).dispose(); }
    catch { /* It never started; its turn reported why. */ }
    this.runtimes.delete(shared);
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

  async runTurn(req: TurnCommitRequest): Promise<RunnerTurnResult> {
    if (this.disposed) throw new Error("Pi runner is disposed");
    if (this.active.has(req.sessionId)) throw new Error(`Pi turn already active for ${req.sessionId}`);
    const controller = new AbortController();
    const signal = req.signal ? AbortSignal.any([req.signal, controller.signal]) : controller.signal;
    const turn: ActiveTurn = { controller, signal, mailbox: req.parentMailbox, queuedSteers: new Set(), authorizedSteers: [], interruptPending: false, closing: false,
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
    const modelId = req.model ?? this.defaultModel;
    const result = (text: string): RunnerTurnResult => ({
      runId: req.runId, sessionId: req.sessionId, runner: this.id, model: modelId,
      text, durationMs: Date.now() - started, ...(signal.aborted && { aborted: true }),
    });
    if (signal.aborted) return result("");
    const record = this.db.getSessionById(req.sessionId);
    if (!record) throw new Error(`Unknown session: ${req.sessionId}`);
    const shared = this.acquireRuntime();
    let runtime: ModelRuntime;
    try {
      runtime = await shared.value;
    } catch (err) {
      this.releaseRuntime(shared);
      throw err;
    }
    let session: AgentSession | undefined;
    let unsubscribe: (() => void) | undefined;
    let aborting: Promise<void> | undefined;
    const persistence: { state: Persistence } = { state: { kind: "uncommitted" } };
    // Callbacks change this state across awaits, so check it through a call TS cannot narrow.
    const throwIfPersistenceFailed = (): void => {
      if (persistence.state.kind === "failed") throw persistence.state.cause;
    };
    const failPersistence = (cause: unknown): void => {
      persistence.state = { kind: "failed", cause };
      turn.terminalCause = { kind: "persistence" };
    };
    let idle: StreamWatchdog | undefined;
    let video: ReturnType<typeof createHostedVideoRead>;
    let compacting = false;
    const stopSession = (current: AgentSession): void => {
      current.clearQueue();
      aborting ??= current.abort().catch(() => undefined);
    };
    const closeSession = async (current: AgentSession): Promise<void> => {
      try {
        current.clearQueue();
        await aborting;
        await current.extensionRunner.emit({ type: "session_shutdown", reason: "quit" });
      } finally {
        current.dispose();
      }
    };
    const abort = (): void => {
      if (this.active.get(req.sessionId) !== turn || !signal.aborted || !session) return;
      if (turn.terminalCause) return;
      turn.terminalCause = { kind: "abort" };
      idle?.stop();
      stopSession(session);
    };
    try {
      const provider = req.provider ?? settings.provider;
      const affinityHeader = (id: string) => settings.providers[id]?.sessionHeader
        ?? (id === "codex-lb" || id.startsWith("codex-lb-") ? "session_id" : false);
      const sessionHeader = affinityHeader(provider);
      // A forked child replays its parent's exact prefix: route it to the upstream that holds that warm cache,
      // and inherit its sticky pruning/eviction decisions so the projected prefix stays byte-identical.
      const forkRoot = req.cacheAffinitySessionId ?? this.db.piForkRoot(req.sessionId);
      const cacheAffinity = sessionHeader ? forkRoot : req.sessionId;
      const registry = new ModelRegistry(runtime);
      const model = registry.find(provider, modelId);
      if (!model) {
        throw new OodaRunnerError(typedRunnerFailure("candidate_unavailable", "model", false, "preflight", { code: "unknown_pi_model" }),
          { message: `Unknown Pi model: ${provider}/${modelId}` });
      }
      const workspace = agent.workspace;
      const agentDir = join(agent.stateDir, "pi");
      if (req.videoScope && req.allowedToolNames?.includes(hostedVideoTool)) {
        video = createHostedVideoRead(settings.providers[provider], model, req.inboundAttachments, req.videoScope, signal,
          () => this.tools.runAllows(req.runId, hostedVideoTool, { unguardedOnly: true }),
          () => req.onEvent?.({ type: "status", text: "Native video reading unavailable; continuing with the local attachment." }));
      }
      // Cache-warmer requests must never trigger uploads or replay turn-local video references.
      const settingsManager = SettingsManager.inMemory(piSessionSettings(video ? { ...settings, cacheWarming: "off" } : settings, model.contextWindow));
      const codemode = { ...settings.codemode, ...req.codemodeOverride };
      // A forked worker declares (and lists in codemode) its parent's exact tools, so its prefix stays byte-identical.
      // A tool is callable iff the run allows it: parent-only tools are refused, and child-only ones (e.g.
      // report_progress) are registered deferred, callable from scripts without changing the declared surface.
      const declared = req.declaredToolNames;
      const allowed = req.allowedToolNames;
      const declares = (name: string) => declared ? declared.includes(name) : this.tools.runAllows(req.runId, name);
      const availableTools = this.tools.list(declared && allowed ? [...new Set([...declared, ...allowed])] : declared ?? allowed)
        .map((tool) => presentTool(tool, (name) => (declared ?? allowed)?.includes(name) ?? true, req.readOnlyObjectives));
      const callable = (name: string) => (!allowed || allowed.includes(name)) && this.tools.runAllows(req.runId, name);
      // Registered and callable, but never declared to the model or listed in codemode.
      const toolNames = availableTools.map(({ name }) => name);
      const deferredTools = new Set([...redundantCronAliases(toolNames), ...redundantLifecycleAliases(toolNames)]);
      if (declared) for (const { name } of availableTools) if (!declared.includes(name)) deferredTools.add(name);
      const hasCodemodeTools = () => availableTools.some(({ name }) => declares(name));
      const generation = req.commitContext?.rewriteGeneration ?? record.rewriteGeneration;
      // An ordinary steer never discards work the model already produced: it is delivered after the current step's
      // tools finish. Only an urgent (interrupt) steer skips a mutating call that has not started yet.
      const beforeTool = (wait = false, readOnly = false) => {
        throwIfPersistenceFailed();
        signal.throwIfAborted();
        if (this.db.getSessionById(req.sessionId)?.rewriteGeneration !== generation) throw new Error("Session branch changed during the turn");
        if (turn.interruptPending && !wait && !readOnly) {
          throw new Error("Tool skipped for an urgent correction. Reassess the action after reading the correction.");
        }
      };
      const turnObjective = req.objective === null ? undefined
        : req.objective?.trim() || (req.internalWake ? undefined : req.prompt.trim() || undefined);
      const callContext = (toolCallId: string, toolSignal?: AbortSignal): ToolCallContext => ({
        agentId: req.agentId, sessionId: req.sessionId, sessionKey: req.sessionKey, conversationId: req.conversationId,
        runId: req.runId, toolCallId, lane: req.lane, principal: { ...req.principal }, workspace,
        ...(req.originPrincipal && { originPrincipal: { ...req.originPrincipal } }),
        ...(turnObjective && { objective: turnObjective }),
        signal: toolSignal ? AbortSignal.any([signal, toolSignal]) : signal,
      });
      const profileWorkers = req.codemodeOverride?.maxWorkers;
      const codemodeFactory = codemode.mode === "off" || !hasCodemodeTools() ? undefined : codemodeExtension(codemode.mode, codemode,
        agent.stateDir, req.sessionId, () => {
          beforeTool();
          if (!hasCodemodeTools()) throw new Error("No tools are available in codemode for this run");
        },
        profileWorkers && profileWorkers > 0 ? (toolSignal) => this.reserveCodemodeSlot(
          req.codemodeScope ?? req.sessionId, profileWorkers, toolSignal ? AbortSignal.any([signal, toolSignal]) : signal,
        ) : undefined,
        (name) => declares(name) ? this.tools.source(name) : undefined, callable,
        (toolCallId) => originalToolImages.get(toolCallId)?.slice(),
        // The outer script result passes the same host transforms (e.g. an output shield) as a direct tool call.
        async (toolCallId, code, output) => {
          const result = await this.tools.applyResultTransforms("codemode", { code },
            output as ToolExecutionResult, { ...callContext(toolCallId), isCodemodeNested: false,
              ...(nestedToolCalls.has(toolCallId) && { nestedToolCalls: nestedToolCalls.get(toolCallId) }) });
          if (result === output) return output;
          // Pi's details (e.g. its own fullOutputPath spill) stay authoritative for compaction; the shield's own keys ride along.
          const shield = shieldDetails(result.details);
          const details = Object.keys(shield).length ? { ...output.details as object, ...shield } as typeof output.details : output.details;
          return { ...output, content: result.content, isError: result.isError, details };
        }, this.cfg.tools.inlineBase64MaxChars ?? defaultInlineBase64MaxChars);
      // Declared, not callable: a fork's prompt must match its parent's byte for byte.
      const lists = (name: string) => declares(name) && availableTools.some((tool) => tool.name === name);
      const codemodeText = codemodePrompt({ extract: lists("extract") || lists("decide"), mouth: req.mouth });
      if (codemodeFactory && availableTools.some(({ name }) => name === "codemode")) {
        throw new Error('The tool name "codemode" is reserved when Pi codemode is enabled');
      }
      const situated = req.contextStrategy === "situated";
      const resume = !situated && !!req.nativeHandleId;
      // `fork-base` and `resume-full` reserve prior entry IDs without reading detached image bytes;
      // default `resume` loads only the compaction tail (collisions are caught loudly in appendPiEntries).
      // Shadow-notebook compaction numbers turns from the start of the active branch, so keep full-branch resume for it.
      const resumeMode = this.cfg.runtime.compaction?.strategy === "shadow-notebook" ? "resume-full" : "resume";
      const saved = this.db.loadPiSession(req.sessionId, resume ? resumeMode : "fork-base");
      if (resume && !saved?.activeLeafId) {
        throw Object.assign(new Error(`Missing Pi native session: ${req.nativeHandleId}`), { code: "MISSING_NATIVE_HANDLE" });
      }
      // SQLite owns these bytes; Pi's current SDK owns the native entry format.
      // A resumed private branch keeps its own persisted wake context, so the cached prompt prefix stays
      // byte-identical. Shared audiences never persist it: one member's retrieval is not another's history.
      // A context stamped for another principal or tool grant (or not stamped at all) is never replayed.
      const sharedAudience = isSharedAudience(req.principal.chatType);
      const objectiveScope = this.cfg.objectives.enabled ? `on:${this.cfg.objectives.wake.crossThreadScope}` : "disabled";
      const principalKey = wakeContextPrincipalKey(req.principal, req.allowedToolNames, objectiveScope);
      const replayWakeContext = settings.persistWakeContext && !sharedAudience;
      const keepWakeContext = resume && replayWakeContext;
      let strippedWakeContext = false;
      const files = saved ? ([saved.header, ...saved.entries] as FileEntry[]).map((entry): FileEntry => {
        if (entry.type !== "custom_message" || (entry.customType === WAKE_CONTEXT
          ? keepWakeContext && wakePrincipalKey(entry.details) === principalKey : entry.customType !== STALL_RETRY)) {
          return entry;
        }
        if (entry.customType === WAKE_CONTEXT) strippedWakeContext = true;
        // Keep graph and compaction anchors intact, without replaying old wake content or retry triggers.
        const { id, parentId, timestamp, customType } = entry;
        return { type: "custom", id, parentId, timestamp, customType };
      }) : undefined;
      if (strippedWakeContext) this.resetWakeContext(req.sessionId);
      const sessionManager = SessionManager.inMemory(workspace, { id: req.sessionId }, files);
      if (resume && saved?.activeLeafId) sessionManager.branch(saved.activeLeafId);
      else if (saved?.forkBaseLeafId) sessionManager.branch(saved.forkBaseLeafId);
      else if (saved) sessionManager.resetLeaf(); // Keep old audit entries and their IDs, not their context.
      const persistedCount = sessionManager.getEntryCount();
      const coveredThrough = resume ? req.coveredThroughSeq ?? 0 : 0;
      const catchUp = req.recentEvents?.filter((event) => event.seq > coveredThrough) ?? [];
      const forkRecovery = !resume && !!saved?.forkBaseLeafId;
      const appendHistory = !situated || forkRecovery;
      const branchLeaf = req.commitContext ? req.commitContext.branchLeafEventId : record.activeLeafEventId;
      // The cloned request exists only in the fork base; replay the child-local branch on top of it.
      const childHistory = forkRecovery
        ? this.db.readForkRecoveryMessages(req.sessionId, branchLeaf, settings.recentEventLimit, req.commitContext?.ingressEventId) : undefined;
      const history = childHistory?.events ?? catchUp;
      const recoveryFromSeq = resume ? coveredThrough + 1 : forkRecovery ? 0 : catchUp[0]?.seq ?? req.replayFromSeq;
      const toolLimit = forkRecovery ? settings.recentEventLimit : 0;
      const recoveredTools = (appendHistory || req.replayFromSeq !== undefined) && recoveryFromSeq !== undefined
        ? this.db.readUncoveredPiTools(req.sessionId, branchLeaf, recoveryFromSeq, toolLimit) : [];
      const recoveredContext = recoveredPiToolContext(recoveredTools);
      const missedHistory = history.flatMap((event) => {
        if (event.kind !== "user" && event.kind !== "assistant") return [];
        const text = forkRecovery && event.kind === "user" ? event.payload.prompt ?? event.payload.text : event.payload.text;
        return typeof text === "string" ? [{ eventId: event.eventId, role: event.kind, text, timestamp: event.occurredAt,
          internalWake: isInternalWake(event.payload.internalWake) }] : [];
      });
      const wakeEntryIds = new Set<string>();
      if (appendHistory) {
        for (const { role, text, timestamp, internalWake } of missedHistory) {
          if (role === "user") {
            const id = sessionManager.appendMessage({ role, content: text, timestamp });
            if (internalWake) wakeEntryIds.add(id);
          } else sessionManager.appendMessage({
            role, content: [{ type: "text", text }], timestamp, api: model.api, provider: model.provider, model: model.id,
            stopReason: "stop", usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0,
              totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
          });
        }
      }
      const beforePrompt = sessionManager.getEntryCount();
      const context = [...req.wakeContextBlocks, ...foreignToolContext(catchUp, settings.foreignContext),
        ...(!appendHistory && missedHistory.length ? [`Recent transcript (context only):\n${JSON.stringify(
          missedHistory.map(({ role, text, timestamp }) => ({ role, text, timestamp })),
        )}`] : [])].filter(Boolean).join("\n\n");
      const toolStarts = new Map<string, { time: number; factsClock: number; args: Record<string, unknown>; parentToolCallId?: string }>();
      const originalToolImages = new Map<string, ImageContent[]>();
      /** Tool calls each running codemode script has made, by the script's own call ID; never their payloads. */
      const nestedToolCalls = new Map<string, { name: string; action?: string; command?: string }[]>();
      const images = req.images?.map((image) => ({ type: "image" as const, ...image }));
      let promptEntryId: string | undefined;
      // Identifies the turn's own prompt in cloned context projections, even after a stall retry rebuilt them.
      let promptAnchor: { timestamp: number; text: string } | undefined;
      let videoAnchor: typeof promptAnchor;
      const persistWakeContext = !!context && !situated && replayWakeContext;
      const maxToolErrorChars = settings.maxToolErrorChars;
      let assistantEntryId: string | undefined;
      const header = sessionManager.getHeader();
      const nestedJournalEvents: CanonicalEventInput[] = [];
      const journal = (delta: Pick<PiSessionDelta, "header" | "entries" | "events">, replaced?: string[]): boolean => {
        try {
          this.db.journalPiStep(req, generation, delta, replaced);
          return true;
        } catch (cause) {
          failPersistence(cause);
          session?.agent.abort();
          return false;
        }
      };
      // Bumped per session attempt, so a disposed session's late stream events cannot re-arm the
      // watchdog of the attempt that replaced it.
      let epoch = 0;
      // The last HTTP response Pi saw: the structured status and Retry-After behind a flattened provider error.
      let lastResponse: { status: number; headers: Record<string, string> } | undefined;
      let lastEvent: string | undefined;
      const turnExtension: ExtensionFactory = (pi) => {
        const own = epoch;
        pi.on("after_provider_response", ({ status, headers }) => {
          if (own === epoch) lastResponse = { status, headers };
        });
        pi.on("provider_stream_event", ({ data }) => {
          if (own !== epoch) return;
          const type = (data as { type?: unknown } | null | undefined)?.type;
          if (typeof type === "string") lastEvent = type;
          if (!compacting && isProviderProgress(data)) idle?.touch();
        });
        pi.on("before_agent_start", (event) => {
          // Keep the harness prompt as the shared prefix even when a fork uses a different codemode profile.
          event.systemPromptOptions.customPrompt = codemodeFactory ? req.systemPrompt + "\n\n" + codemodeText : req.systemPrompt;
          // A stall retry resumes after the prompt, which already carries the recovered tools.
          if (recoveredContext && promptEntryId === undefined) return { message: { customType: RECOVERED_TOOLS, content: recoveredContext, display: false } };
        });
        if (sessionHeader) pi.on("before_provider_headers", ({ headers }) => {
          if (!Object.keys(headers).some((key) => key.toLowerCase() === sessionHeader.toLowerCase())) headers[sessionHeader] = cacheAffinity;
        });
        // Pi keys the body's prompt_cache_key to this session; a fork must route by its root's key, like the header.
        if (forkRoot !== req.sessionId) pi.on("before_provider_request", ({ payload }) => {
          if (payload && typeof payload === "object" && typeof (payload as { prompt_cache_key?: unknown }).prompt_cache_key === "string") {
            return { ...payload, prompt_cache_key: forkRoot };
          }
        });
        pi.on("tool_result", ({ toolCallId, parentToolCallId, content, structuredContent, isError, details }) => {
          const originals = content.filter((part) => part.type === "image");
          if (originals.length) {
            const owner = parentToolCallId ?? toolCallId;
            // Last-occurrence order: a screenshot captured again (A, B, A) ranks as the newest.
            originalToolImages.set(owner, mergeRecentImages(originalToolImages.get(owner) ?? [], originals));
          }
          if (!isError) return;
          // Never echo megabytes of a malformed call back to the model, nested or not, nor keep them in details.
          const bounded = boundedErrorResult(content, details, maxToolErrorChars);
          if (bounded) return {
            ...bounded,
            ...(bounded.content && structuredContent !== undefined && { structuredContent }),
          };
        });
        const compaction = settings.compaction;
        const liveObjective = () => this.notebookObjective?.(req.sessionId, req.conversationId);
        const startedNotebook = this.db.notebookMeta(req.sessionId) !== undefined;
        const notebook: NotebookSession | undefined = !situated && compaction?.strategy === "shadow-notebook" ? {
          sessionId: req.sessionId, lane: req.lane, codemodeEnabled: !!codemodeFactory, compaction,
          // A later prompt ("yeah, send it") is a steer, not the objective: only a live goal replaces a recorded one.
          get turnObjective() { return liveObjective() ?? (startedNotebook ? undefined : turnObjective); },
          complete: async (context, options) => {
            const cfg = compaction.shadowNotebook;
            const targetModel = cfg?.model ?? "gpt-6.1-terra";
            const targetProvider = cfg?.provider ?? provider;
            let resolvedProvider = targetProvider;
            let target = registry.find(targetProvider, targetModel);
            if (!target && !cfg?.provider && settings.provider !== targetProvider) {
              target = registry.find(settings.provider, targetModel);
              if (target) resolvedProvider = settings.provider;
            }
            if (!target && settings.providers[resolvedProvider]) {
              const template = registry.getAll().find((m) => m.provider === resolvedProvider);
              if (template) target = { ...template, id: targetModel, name: targetModel, reasoning: (cfg?.reasoningEffort ?? "low") !== "none" };
            }
            if (!target) throw new Error(`unknown notebook model: ${resolvedProvider}/${targetModel}`);
            const header = affinityHeader(resolvedProvider);
            // The scribe outlives its turn, whose runtime a config reload may have disposed: use the current one.
            const current = this.acquireRuntime();
            try {
              return await (await current.value).completeSimple(target, context, header && options.sessionId
                ? { ...options, headers: { [header]: options.sessionId } } : options);
            } finally { this.releaseRuntime(current); }
          },
        } : undefined;
        if (notebook) {
          const schedule = () => {
            if (own !== epoch || signal.aborted) return;
            try {
              this.notebooks.schedule(notebook, sessionManager.getBranch(), session?.getContextUsage()?.tokens ?? 0);
            } catch { console.warn("[shadow-notebook] could not read branch", req.sessionId); }
          };
          pi.on("turn_end", schedule);
          pi.on("agent_end", schedule);
        }
        // Wake context is retrieval output for one turn's audience. Keep it out of compaction
        // summaries, which would otherwise carry it to other principals and into forks.
        pi.on("session_before_compact", (event) => {
          const { preparation } = event;
          for (const messages of [preparation.messagesToSummarize, preparation.turnPrefixMessages]) {
            for (let i = messages.length - 1; i >= 0; i--) if (isWakeContext(messages[i])) messages.splice(i, 1);
          }
          if (notebook) return this.notebooks.prepareCompactionSummary(notebook, event);
        });
        // A summary's "Next Steps" can go stale or paraphrase the ask: pin the verbatim request right after compaction
        // directly on the session tree so the very next LLM call (T+1) sees it, even during mid-run auto-compaction.
        pi.on("session_compact", () => {
          if (own !== epoch) return;
          const pin = [
            ...(turnObjective ? [`Original request (verbatim):\n${turnObjective}`] : []),
            ...(this.compactionPin?.(req.sessionId, req.conversationId) ?? []),
            "The recent transcript kept after the compaction summary overrides any stale 'Next Steps' or status claims in that summary.",
          ].join("\n\n");
          sessionManager.appendCustomMessageEntry(COMPACTION_PIN, pin, false);
          if (session) session.agent.state.messages = sessionManager.buildSessionProjection().messages;
        });
        // Argument validation fails before tool_result hooks run, and argumentsError lives on the assistant
        // message itself. Bound both (and always strip Pi's raw received-arguments dump, even when
        // unbounded) before Pi persists the message or sends it to the model again.
        pi.on("message_end", ({ message }) => {
          const bounded = collapseToolErrors(message, maxToolErrorChars);
          if (bounded) return { message: bounded };
        });
        pi.on("context", ({ messages }) => {
          // This projection is used for the model call, not appended to the session.
          // Stall-retry triggers only start a run; the model continues from the committed branch.
          // Error echoes already on the branch (e.g. from before maxToolErrorChars was set) are bounded too,
          // and a persisted wake context is replayed only to the principal and tool grant it was stamped for.
          const forkParent = forkRoot !== req.sessionId ? record.parentSessionId : undefined;
          let pruned = this.prunedToolResults.get(req.sessionId);
          if (!pruned) {
            const seed = forkRoot !== req.sessionId
              ? (forkParent && this.prunedToolResults.get(forkParent)) ?? this.prunedToolResults.get(forkRoot) : undefined;
            this.prunedToolResults.set(req.sessionId, pruned = new Set(seed));
          }
          let evicted = this.evictedImages.get(req.sessionId);
          if (!evicted) {
            const seed = forkRoot !== req.sessionId
              ? (forkParent && this.evictedImages.get(forkParent)) ?? this.evictedImages.get(forkRoot) : undefined;
            this.evictedImages.set(req.sessionId, evicted = new Set(seed));
          }
          // While warming is on, the prefix lives for the model's declared lifetime from the last reply or refresh.
          const pruning = settings.toolResultPruning;
          const cacheTtlSec = Math.max(pruning?.cacheTtlSec ?? 300,
            settingsManager.getCacheWarmingMode() === "off" ? 0 : (getPromptCacheTtlMs(model, undefined) ?? 0) / 1000);
          const now = Date.now();
          const warmedAt = lastCacheWarmAt(sessionManager.getBranch());
          const prunedMessages = pruneColdToolResults(messages.flatMap((message) => {
            if (message.role === "custom" && message.customType === STALL_RETRY &&
              !(message as { details?: { deliver?: boolean } }).details?.deliver) return [];
            if (isWakeContext(message) && (!replayWakeContext || wakePrincipalKey((message as { details?: unknown }).details) !== principalKey)) {
              return [];
            }
            return [collapseToolErrors(message, maxToolErrorChars) ?? message];
          }), pruning && { ...pruning, cacheTtlSec }, pruned, now, warmedAt);
          // Eviction can replace images with text. Match before projection and keep the original position across steers.
          const anchor = promptAnchor;
          const promptIndex = (video || context) && anchor ? prunedMessages.findIndex((message) => message.role === "user" &&
            message.timestamp === anchor.timestamp && messageText(message.content) === anchor.text) : -1;
          const projected = projectImages(prunedMessages, {
            maxRetainedImages: settings.maxRetainedImages, maxWarmImages: settings.maxWarmImages, cacheTtlSec,
          }, evicted, now, warmedAt);
          if (!pruned.size) this.prunedToolResults.delete(req.sessionId);
          if (!evicted.size) this.evictedImages.delete(req.sessionId);
          // Nothing ephemeral rides at the tail: subagent updates arrive as persisted steers, so every request is a
          // pure append to the cached prefix.
          this.noteModelRequest(req.sessionId);
          const initial = projected[promptIndex];
          videoAnchor = video && initial?.role === "user"
            ? { timestamp: initial.timestamp, text: messageText(initial.content) } : undefined;
          if (!context) return { messages: projected };
          const prompt = promptIndex >= 0 ? promptIndex : projected.findLastIndex(({ role }) => role === "user");
          const afterPrompt = prompt + 1;
          const next = projected[afterPrompt];
          if (next?.role === "custom" && next.customType === WAKE_CONTEXT) return { messages: projected }; // Already persisted.
          return { messages: [...projected.slice(0, afterPrompt), {
            role: "custom", customType: WAKE_CONTEXT, content: context, display: false, timestamp: started,
          }, ...projected.slice(afterPrompt)] };
        });
        pi.on("context_with_system", ({ messages }) => {
          const collapsed = collapseReplacedCodemodeCatalog(messages);
          if (collapsed) return { messages: collapsed };
        });
        // Provenance namespaces ("core", a plugin ID, or "mcp:<server>") back codemode's describeNamespace()
        // and searchTools({ namespace }), and let its inline catalog share the budget fairly across them.
        const namespaces = new Map<string, ToolNamespace>();
        for (const tool of availableTools) {
          const source = this.tools.source(tool.name);
          let namespace = namespaces.get(source);
          if (!namespace) namespaces.set(source, namespace = { name: source });
          pi.registerTool({
            name: tool.name, label: tool.label, description: tool.description,
            parameters: Type.Unsafe<Record<string, unknown>>(tool.parameters),
            outputSchema: tool.outputSchema && Type.Unsafe(tool.outputSchema),
            namespace,
            ...(deferredTools.has(tool.name) && { exposure: "deferred" as const }),
            execute: async (toolCallId, args, toolSignal) => {
              // NestedToolCallRunner emits start (including the exact caller id)
              // before invoking the same registered execute callback as a direct call.
              const parentToolCallId = toolStarts.get(toolCallId)?.parentToolCallId;
              // Declared for prefix parity (or narrowed mid-run) but outside this run's grant: refuse, direct or nested.
              if (req.allowedToolNames && !req.allowedToolNames.includes(tool.name)) {
                throw new Error(`Tool ${tool.name} is not available in this run. Do the work with your other tools.`);
              }
              const wait = parentToolCallId === undefined && tool.name === "subagents" && args.action === "wait";
              beforeTool(wait, tool.readOnly === true);
              const journalNestedMode = codemode.journalNested ?? "mutating";
              const journalNested = parentToolCallId !== undefined && (
                journalNestedMode === "all" || (journalNestedMode === "mutating" && tool.readOnly !== true)
              );
              const nestedKeyPrefix = journalNested
                ? `pi:${req.runId}:${assistantEntryId ?? "turn"}:nested` : undefined;
              if (journalNested && persistence.state.kind === "uncommitted") {
                const callEvent = piNestedToolCallEvent(
                  toolCallId, parentToolCallId, tool.name, args, req,
                  `${nestedKeyPrefix}:call:${parentToolCallId}:${toolCallId}`,
                  this.cfg.storage,
                );
                // Durable events-only receipt: never add nested calls to pi_entries so the cached prefix stays identical.
                if (journal({ header, entries: [], events: [callEvent] })) nestedJournalEvents.push(callEvent);
                throwIfPersistenceFailed();
              }
              let output: ToolExecutionResult;
              try {
                output = await this.tools.execute(tool.name, args, {
                  ...callContext(toolCallId, toolSignal),
                  ...(parentToolCallId !== undefined && { parentToolCallId, isCodemodeNested: true }),
                });
              } catch (err) {
                const cancelled = signal.aborted || Boolean(toolSignal?.aborted);
                if (journalNested && persistence.state.kind === "uncommitted" && !cancelled) {
                  const text = collapseErrorText(errorMessage(err), maxToolErrorChars);
                  const resultEvent = piToolResultEvent({
                    role: "toolResult", toolCallId, toolName: tool.name, isError: true, timestamp: Date.now(),
                    content: [{ type: "text", text }],
                  }, req, `${nestedKeyPrefix}:result:${parentToolCallId}:${toolCallId}`, this.cfg.storage, parentToolCallId);
                  if (journal({ header, entries: [], events: [resultEvent] })) nestedJournalEvents.push(resultEvent);
                }
                throw err;
              }
              // Leave an abort-interrupted error (turn abort or codemode deadline) without a receipt so recovery reports "outcome unknown".
              const cancelled = signal.aborted || Boolean(toolSignal?.aborted);
              if (journalNested && persistence.state.kind === "uncommitted" && !(output.isError && cancelled)) {
                const bounded = output.isError ? boundedErrorResult(output.content, output.details, maxToolErrorChars) : undefined;
                const resultEvent = piToolResultEvent({
                  role: "toolResult", toolCallId, toolName: tool.name, isError: !!output.isError, timestamp: Date.now(),
                  content: bounded?.content ?? output.content,
                  details: bounded?.details === undefined ? output.details : bounded.details,
                }, req, `${nestedKeyPrefix}:result:${parentToolCallId}:${toolCallId}`, this.cfg.storage, parentToolCallId);
                if (journal({ header, entries: [], events: [resultEvent] })) nestedJournalEvents.push(resultEvent);
                throwIfPersistenceFailed();
              }
              if (output.isError && output.structuredContent === undefined) {
                // A failed action may still return a recovery screenshot; the model needs to see it.
                if (output.content.some((part) => part.type === "image")) {
                  return { content: output.content, details: output.details ?? {}, isError: true };
                }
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
      // Each attempt gets its own loader and session. A stalled session is disposed, and the
      // next one resumes from the same SessionManager branch (see the stall loop below).
      const openSession = async (): Promise<AgentSession | undefined> => {
        epoch++;
        const resourceLoader = new DefaultResourceLoader({
          cwd: workspace, agentDir, settingsManager, noExtensions: true, noContextFiles: true, noSkills: true,
          noPromptTemplates: true, noThemes: true,
          disabledBuiltinExtensions: ["mcp", "codemode", "tool_search"],
          extensionFactories: codemodeFactory ? [turnExtension, codemodeFactory] : [turnExtension],
        });
        await resourceLoader.reload();
        if (signal.aborted) return;
        const { session: created } = await createAgentSession({
          cwd: workspace, agentDir, modelRuntime: runtime, model, settingsManager, sessionManager, resourceLoader,
          noTools: "builtin",
          thinkingLevel: req.thinkingLevel ?? settings.thinkingLevel,
          sessionStartEvent: { type: "session_start", reason: sessionManager.getEntryCount() ? "resume" : "startup" },
        });
        if (codemodeFactory) {
          configurePiCodemodeWorkers(settings.codemode.maxWorkers);
          // Keep script tools active; prepareLoadout hides all but the configured direct declarations.
          created.setActiveToolsByName([...availableTools.flatMap(({ name }) => deferredTools.has(name) ? [] : [name]), "codemode"]);
        }
        if (situated) created.setAutoCompactionEnabled(false);
        return created;
      };
      session = await openSession();
      if (!session) return result("");
      turn.session = session;
      if (signal.aborted) return result("");
      signal.addEventListener("abort", abort, { once: true });
      const toolCalls: RunnerRecordedToolCall[] = [];
      // Harness-counted facts for this turn (root or child), for the completion gate.
      const facts = createFacts(req.runId, this.cfg.subagents.evidence);
      const childrenRunning = () => this.db.listChildRuns(req.sessionId, 0).some(({ status }) => status === "running");
      const onCheck = (entry: CompletionGateLogEntry) => {
        const level = entry.verdict === "bounce" || entry.verdict === "unavailable" ? "warn" : "debug";
        logTelemetry(this.cfg, level, "completion_gate", { runId: req.runId, ...entry });
      };
      const unsettled = req.lane === "subagent" ? settleChildrenCheck({ config: () => this.cfg.completionGate, lane: req.lane, toolCalls, childrenRunning, onCheck }) : undefined;
      const gate = completionGateRun({ config: () => this.cfg.completionGate, gate: () => this.completionGate?.(), lane: req.lane,
        objective: req.objective === null ? null : req.objective?.trim() || req.prompt, toolCalls, facts: () => harnessFacts(facts, { shellEvidence: true }), signal,
        childrenRunning, onCheck });
      const usage = { inputTokens: 0, outputTokens: 0, cacheReadTokens: 0, cacheWriteTokens: 0, cost: 0 };
      let terminalText = "";
      // Reply text a decision reminder interrupted: unlike a completion bounce, the reminder does not replace it.
      let keptText = "";
      let providerError: string | undefined;
      let providerAborted = false;
      let journaledThrough = persistedCount;
      if (!situated) turn.forkPoint = (toolCallId) => {
        if (signal.aborted || persistence.state.kind === "failed" ||
            this.db.getSessionById(req.sessionId)?.rewriteGeneration !== generation) return;
        const tool = toolStarts.get(toolCallId);
        if (!tool || tool.parentToolCallId !== undefined || !assistantEntryId) return;
        const entry = sessionManager.getEntry(assistantEntryId);
        if (entry?.type !== "message" || entry.message.role !== "assistant" || !entry.parentId ||
            !entry.message.content.some((part) => part.type === "toolCall" && part.id === toolCallId)) return;
        // The enclosing native batch is excluded. Inspect only model-visible
        // messages, not audit entries hidden by recovery edits or compaction.
        const { messages } = buildSessionProjection(sessionManager.getBranch(entry.parentId), entry.parentId);
        const pending = new Set<string>();
        for (const message of messages) {
          if (message.role === "assistant") {
            if (pending.size) return;
            for (const part of message.content) if (part.type === "toolCall") pending.add(part.id);
          } else if (message.role === "toolResult" && !pending.delete(message.toolCallId)) return;
        }
        if (!pending.size) return entry.parentId;
      };
      const completedResultKeys = new Map<string, string>();
      const nativeResultKeys = new Map<string, string>();
      const nativeEntry = (entry: SessionEntry) => {
        const clean = withBoundedToolErrors(withoutNestedRecords(entry), maxToolErrorChars);
        const originals = clean.type === "message" && clean.message.role === "toolResult"
          ? originalToolImages.get(clean.message.toolCallId) : clean.id === promptEntryId ? images : undefined;
        const restored = withOriginalImages(clean, originals);
        return (clean.id === promptEntryId && req.internalWake) || wakeEntryIds.has(clean.id)
          ? { ...restored, oodaInternalWake: true } : restored;
      };
      const flushJournal = (holdTerminal = true) => {
        if (persistence.state.kind !== "uncommitted" || sessionManager.getEntryCount() === journaledThrough) return;
        const entries = sessionManager.getEntries();
        const leaf = entries.at(-1);
        // A terminal assistant reply belongs in the same transaction as ingress settlement and handle coverage.
        const end = holdTerminal && leaf?.type === "message" && leaf.message.role === "assistant" &&
          !leaf.message.content.some(({ type }) => type === "toolCall") ? entries.length - 1 : entries.length;
        if (end <= journaledThrough) return;
        const native = entries.slice(journaledThrough, end).map(nativeEntry);
        const events = native.slice(Math.max(0, beforePrompt - journaledThrough))
          .flatMap((entry) => mapPiEntryToCanonicalEvents(entry, req, promptEntryId, nativeResultKeys, this.cfg.storage));
        // Replace temporary result entries with Pi's own graph entries as it appends them.
        const replaced = native.flatMap(({ id }) => nativeResultKeys.get(id) ?? []);
        if (journal({ header, entries: native, events }, replaced)) journaledThrough = end;
      };
      const appendMessage = sessionManager.appendMessage.bind(sessionManager);
      sessionManager.appendMessage = (message) => {
        const id = appendMessage(message);
        if (message.role === "user" && promptEntryId === undefined) {
          promptEntryId = id;
          promptAnchor = { timestamp: message.timestamp,
            text: messageText(message.content) };
          // Persisted right after the prompt, the context keeps its position in later turns' cached prefix.
          if (persistWakeContext) sessionManager.appendCustomMessageEntry(WAKE_CONTEXT, context, false, { principalKey });
        }
        if (message.role === "assistant") assistantEntryId = id;
        if (message.role === "toolResult") {
          const key = completedResultKeys.get(message.toolCallId);
          if (key) nativeResultKeys.set(id, key);
        }
        flushJournal();
        if (message.role === "toolResult") originalToolImages.delete(message.toolCallId);
        return id;
      };
      let mailboxDelivery: { message: object; acknowledge: () => void } | undefined;
      // Hand every deliverable correction to Pi's steering queue: it reaches the model at the start of the next step.
      const queueSteers = (modelSession: AgentSession): void => {
        for (const { text, canDeliver } of turn.authorizedSteers.splice(0)) {
          if (!canDeliver()) continue;
          enqueueTextSteer(turn, modelSession, text);
        }
        // Direct waits get first claim; otherwise project the remaining inbox in order.
        const mailbox = turn.mailbox;
        if (!mailbox || mailboxDelivery) return;
        const pending = mailbox.peek();
        if (!pending.length) return;
        const message = { role: "user" as const, content: pending.map(({ text }) => ({ type: "text" as const, text })),
          timestamp: Date.now() };
        mailboxDelivery = { message, acknowledge: () => mailbox.acknowledge(pending) };
        modelSession.agent.steer(message);
      };
      // True while the model streams a response; an urgent steer cuts that response off. Pi drops the aborted partial
      // reply from later requests and, finding the correction queued, continues the run with it right away.
      let streaming = false;
      turn.interrupt = () => {
        if (!admitsSteering(turn)) return;
        const { session: current } = turn;
        turn.interruptPending = true;
        queueSteers(current);
        // Abort only with a correction queued, so Pi resumes the run instead of ending it.
        if (streaming && current.agent.hasQueuedMessages()) current.agent.abort();
      };
      // Consecutive stall retries. Any cleanly completed model step resets it, so a long run
      // can recover from separate stalls far apart.
      let stallAttempt = 0;
      const degeneracyLimit = settings.streamDegeneracyMaxWhitespaceChars;
      const maxResponseChars = settings.streamMaxResponseChars;
      // A fresh watchdog for another model run on the attached session (e.g. a completion-gate bounce).
      let rearmIdle = () => {};
      const attach = (modelSession: AgentSession): void => {
        if (video) modelSession.agent.streamFunction = video.wrap(modelSession.agent.streamFunction, () => videoAnchor);
        const prepareRequest = modelSession.agent.prepareRequest;
        modelSession.agent.prepareRequest = (request, runSignal) => {
          flushJournal(false); // A subsequent request means a previously held reply was intermediate.
          throwIfPersistenceFailed();
          runSignal?.throwIfAborted();
          return prepareRequest?.(request, runSignal);
        };
        let agentStarted = false;
        compacting = false;
        streaming = false;
        // Whitespace runs per content block of the current assistant message. A new map per attempt
        // (epoch), so a replaced session's partial output never counts toward the next one.
        const whitespaceRuns = new Map<number, WhitespaceRunTracker>();
        let responseChars = 0;
        const latchStall = (cause: StallCause): void => {
          if (turn.terminalCause || signal.aborted) return;
          turn.terminalCause = { kind: "stall", cause, info: { ...idle!.describe(), lastEvent } };
          idle?.stop(); // Idempotent once the watchdog itself fired.
          stopSession(modelSession);
        };
        rearmIdle = () => {
          lastEvent = undefined;
          idle = createStreamWatchdog({ firstTokenTimeoutSec: settings.streamFirstTokenTimeoutSec,
            idleTimeoutSec: settings.streamIdleTimeoutSec }, latchStall);
        };
        rearmIdle();
        unsubscribe = modelSession.subscribe((event) => {
          lastEvent = event.type === "message_update" ? event.assistantMessageEvent.type : event.type;
          // Compaction can start before the next turn_start. These model phases
          // cannot overlap top-level tools, even if Pi missed an end notification.
          if (event.type === "turn_start" || event.type === "compaction_start" ||
              (event.type === "message_start" && event.message.role === "assistant")) {
            idle?.resetTools();
          }
          if (event.type === "message_start" && event.message.role === "assistant") {
            whitespaceRuns.clear();
            responseChars = 0;
            streaming = true;
            // An urgent correction arrived between steps, after Pi polled its steering queue: cut this response off too.
            if (turn.interruptPending && modelSession.agent.hasQueuedMessages()) modelSession.agent.abort();
          }
          if (event.type === "message_end" && event.message.role === "assistant") streaming = false;
          switch (event.type) {
            case "agent_start":
              agentStarted = true;
              // Prompt auth/input preflight can outlive an abort, before Pi has
              // a run controller. Forward the latched abort to the new run.
              if (turn.terminalCause || signal.aborted) modelSession.agent.abort();
              else idle?.requestStarted();
              break;
            case "turn_start":
              if (agentStarted) idle?.requestStarted();
              break;
            case "auto_retry_start":
              if (agentStarted) idle?.requestStarted(event.delayMs);
              break;
            case "message_end":
              if (!agentStarted || compacting) break;
              if (event.message.role === "assistant") idle?.content();
              else idle?.touch();
              break;
            case "compaction_start":
              compacting = true;
              if (turn.terminalCause || signal.aborted) modelSession.abortCompaction();
              else idle?.compaction();
              break;
            case "compaction_end":
              compacting = false;
              // Compaction drops wake context from the summary: dedupe must re-emit full blocks next turn.
              this.resetWakeContext(req.sessionId);
              // The compacted prefix is new: sticky pruning/eviction state no longer protects any cached bytes.
              this.clearProjection(req.sessionId);
              try { this.onCompaction?.(req.sessionId); }
              catch (err) { console.warn("[pi] compaction callback failed", { sessionId: req.sessionId, error: errorMessage(err) }); }
              if (agentStarted) idle?.requestStarted();
              // Pre-prompt compaction can finish before image/input prep.
              else idle?.pause();
              break;
            case "summarization_retry_scheduled":
              if (compacting) idle?.compaction(event.delayMs);
              break;
            case "summarization_retry_attempt_start":
              if (compacting) idle?.compaction();
              break;
            case "tool_execution_start":
              if (event.parentToolCallId === undefined) idle?.toolStarted(event.toolCallId);
              break;
            case "tool_execution_end":
              if (event.parentToolCallId === undefined) idle?.toolEnded(event.toolCallId);
              break;
            case "message_update": {
              const update = event.assistantMessageEvent;
              let progress = !("delta" in update) || !!update.delta;
              // A block's start is only an announcement (a reasoning item opens long before its first token). A finished
              // block counts even when empty: its reasoning may be encrypted.
              let content = update.type.endsWith("_end");
              // Pi's merged delta stream is the one authoritative source; provider_stream_event repeats it.
              if (update.type === "text_delta" || update.type === "thinking_delta" || update.type === "toolcall_delta") {
                let runs = whitespaceRuns.get(update.contentIndex);
                if (!runs) whitespaceRuns.set(update.contentIndex, runs = new WhitespaceRunTracker(degeneracyLimit));
                const fed = runs.push(update.delta);
                if (fed.degenerate) {
                  latchStall(new StreamDegeneracyError(degeneracyLimit));
                  break;
                }
                if (maxResponseChars > 0 && (update.type === "text_delta" || update.type === "toolcall_delta")) {
                  responseChars += update.delta.length;
                  if (responseChars > maxResponseChars) {
                    latchStall(new StreamResponseLimitError(maxResponseChars));
                    break;
                  }
                }
                progress = content = fed.meaningful; // Whitespace alone never proves the stream is alive.
              }
              if (compacting) break;
              if (content) idle?.content();
              else if (progress) idle?.touch();
              break;
            }
            default:
              if (agentStarted && !compacting) idle?.touch();
          }
          switch (event.type) {
            case "turn_end": {
              completedResultKeys.clear();
              nestedToolCalls.clear();
              if (turn.terminalCause || signal.aborted) break;
              // Only a cleanly completed step resets the budget. A `length` stop or a malformed tool call is
              // how a degenerate stream ends when it slips past the guard; it is not progress.
              if (event.message.role === "assistant" && !["aborted", "error", "length"].includes(event.message.stopReason) &&
                  !event.message.content.some((part) => part.type === "toolCall" && part.argumentsError)) stallAttempt = 0;
              queueSteers(modelSession);
              // Every queued correction reaches the model at the start of the next step.
              turn.interruptPending = false;
              break;
            }
            case "auto_retry_start":
              req.onEvent?.({ type: "status", text: `Waiting on model provider${retryReason(event.errorMessage)} — retrying in ${
                Math.max(1, Math.round(event.delayMs / 1000))}s (attempt ${event.attempt}/${event.maxAttempts})...` });
              break;
            case "auto_retry_end":
              if (event.success) req.onEvent?.({ type: "status", text: "Model provider recovered — resuming..." });
              break;
            case "message_start":
              turn.queuedSteers.delete(event.message);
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
              providerError = message.stopReason === "error" ? message.errorMessage || "Pi model request failed" : undefined;
              providerAborted = message.stopReason === "aborted";
              terminalText = terminalAssistantText(message);
              facts.turns++;
              usage.inputTokens += message.usage.input;
              usage.outputTokens += message.usage.output;
              usage.cacheReadTokens += message.usage.cacheRead;
              usage.cacheWriteTokens += message.usage.cacheWrite;
              usage.cost += message.usage.cost.total;
              break;
            }
            case "tool_execution_start":
              toolStarts.set(event.toolCallId, { time: Date.now(), factsClock: facts.clock, args: event.args, parentToolCallId: event.parentToolCallId });
              // A call its script never awaited can start after that script ended: no one is left to read it.
              if (event.parentToolCallId !== undefined && toolStarts.has(event.parentToolCallId)) {
                const { action, command } = (event.args ?? {}) as Record<string, unknown>;
                const call = { name: event.toolName, ...(typeof action === "string" && { action }), ...(typeof command === "string" && { command }) };
                const calls = nestedToolCalls.get(event.parentToolCallId);
                if (calls) calls.push(call);
                else nestedToolCalls.set(event.parentToolCallId, [call]);
              }
              req.onEvent?.({ type: "tool_start", toolName: event.toolName, toolCallId: event.toolCallId, args: event.args,
                ...(event.parentToolCallId !== undefined && { parentToolCallId: event.parentToolCallId, nested: true }),
              });
              break;
            case "tool_execution_end": {
              const started = toolStarts.get(event.toolCallId);
              const durationMs = started ? Date.now() - started.time : 0;
              const parentToolCallId = event.parentToolCallId;
              const bounded = event.isError ? boundedErrorResult(event.result.content ?? [], event.result.details, maxToolErrorChars) : undefined;
              const resultContent = bounded?.content ?? event.result.content;
              const summary = parentToolCallId === undefined ? contentText(resultContent ?? []) : undefined;
              // Pi appends results to native history in request order after a parallel batch.
              // Publish each completed result to the canonical branch as soon as it is available.
              if (parentToolCallId === undefined && assistantEntryId && persistence.state.kind === "uncommitted") {
                const key = `pi:${req.runId}:${assistantEntryId}:result:${event.toolCallId}`;
                const { usage } = event.result;
                const details = bounded?.details === undefined ? event.result.details : bounded.details;
                const content = resultContent ?? [];
                const message = { role: "toolResult" as const, toolName: event.toolName, toolCallId: event.toolCallId,
                  timestamp: Date.now(), isError: event.isError, durationMs, content, usage, details,
                };
                // Keep the completed bytes even if the process dies before Pi assigns a native
                // ID. This detached result can never become the resumable leaf.
                const entry = withOriginalImages(
                  withoutNestedRecords({ type: "message", id: key, parentId: assistantEntryId,
                    timestamp: new Date(message.timestamp).toISOString(), message }),
                  originalToolImages.get(event.toolCallId),
                );
                if (journal({ header, entries: [entry], events: [piToolResultEvent(entry.message, req, key, this.cfg.storage)] })) {
                  completedResultKeys.set(event.toolCallId, key);
                }
              }
              // Codemode's own call is not a harness tool; its nested calls are counted one by one.
              if (event.toolName !== "codemode") observeTool(facts, event.toolName, started?.args ?? {},
                { ...event.result, isError: event.isError } as ToolExecutionResult, workspace, this.cfg.subagents.monitor, started?.factsClock);
              const exitCode = (event.result.details as { exitCode?: number | null } | undefined)?.exitCode;
              const exit = exitCode !== undefined && { exitCode };
              if (summary !== undefined) toolCalls.push({ toolCallId: event.toolCallId, toolName: event.toolName,
                args: started?.args ?? {}, resultText: summary, isError: event.isError, durationMs, ...exit });
              req.onEvent?.({
                type: "tool_end", toolName: event.toolName, toolCallId: event.toolCallId, isError: event.isError,
                durationMs, summary, ...exit,
                ...(parentToolCallId !== undefined && { parentToolCallId, nested: true }),
              });
              toolStarts.delete(event.toolCallId);
              nestedToolCalls.delete(event.toolCallId);
              break;
            }
          }
        });
      };
      // Hide the stalled attempt's partial reply from model projection, the way Pi's own
      // auto-retry does: raw history keeps it, but the next request ends at the last
      // completed tool result (or the prompt). Returns false when the turn cannot resume.
      const omitStalledAttempt = (): boolean => {
        // Nothing reached the model yet (e.g. a hung pre-prompt compaction): send the prompt again.
        if (promptEntryId === undefined) return true;
        const turnEntryIds = new Set(sessionManager.getEntries().slice(beforePrompt).map(({ id }) => id));
        const projected = sessionManager.buildSessionProjection().entries;
        for (let i = projected.length - 1; i >= 0; i--) {
          const { sourceEntry, messages } = projected[i];
          const message = messages.at(-1);
          if (!message || (message.role === "custom" && message.customType === STALL_RETRY)) continue;
          if (message.role !== "assistant") return true;
          if ((message.stopReason !== "aborted" && message.stopReason !== "error") || !turnEntryIds.has(sourceEntry.id)) return false;
          sessionManager.appendContextEdit(sourceEntry.id, null);
        }
        return false;
      };
      attach(session);
      const prompt = req.parentMailbox?.appendToPrompt(req.prompt) ?? req.prompt;
      let retryCause = "";
      let deliverRetryCause = false;
      let bounce: string | undefined;
      for (;;) {
        try {
          if (promptEntryId === undefined) await session.prompt(prompt, { images, expandPromptTemplates: false });
          // A completion-gate bounce stays in history, so the cached prefix is only ever appended to.
          else if (bounce !== undefined) {
            await session.sendCustomMessage({ customType: COMPLETION_GATE_BOUNCE, display: false, content: bounce }, { triggerTurn: true });
          }
          // Continue from the committed branch. Idle triggers are audit-only; whitespace and runaway output deliver a self-healing hint.
          else {
            await session.sendCustomMessage(
              { customType: STALL_RETRY, display: false, content: retryCause, ...(deliverRetryCause && { details: { deliver: true } }) },
              { triggerTurn: true },
            );
          }
        } catch (err) {
          // Preserve the watchdog error even if Pi throws during cancellation.
          if (turn.terminalCause?.kind !== "stall") throw err;
        } finally {
          bounce = undefined;
          idle?.stop();
        }
        throwIfPersistenceFailed();
        if (turn.terminalCause?.kind !== "stall") {
          // A cleanly finished run may still have unfinished work: the completion gate can continue the same session.
          if (turn.terminalCause || signal.aborted || providerError || providerAborted) break;
          bounce = unsettled?.() ?? await gate.check(terminalText);
          throwIfPersistenceFailed();
          if (bounce === undefined && !signal.aborted && (bounce = this.decisionGuard?.(req.runId)) !== undefined) {
            keptText = joinReply(keptText, terminalText, req.lane);
          }
          if (bounce === undefined || signal.aborted) break;
          req.onEvent?.({ type: "status", text: "Completion check: continuing unfinished work..." });
          rearmIdle();
          continue;
        }
        if (signal.aborted || stallAttempt >= settings.streamStallMaxRetries) break;
        const { cause, info } = turn.terminalCause;
        const degenerate = cause instanceof StreamDegeneracyError;
        const runaway = cause instanceof StreamResponseLimitError;
        await aborting;
        throwIfPersistenceFailed();
        if (signal.aborted || !omitStalledAttempt()) break;
        flushJournal(false); // Durably record the omission before the stalled transport is closed.
        throwIfPersistenceFailed();
        const attempt = ++stallAttempt;
        deliverRetryCause = degenerate || runaway;
        // Name degenerate whitespace or runaway output only when that guard actually tripped.
        retryCause = runaway
          ? `Your previous response exceeded ${cause.maxResponseChars} characters and was aborted as runaway output. Split large payloads across smaller tool calls or generate large files with a script instead of emitting them inline.`
          : `The model provider stream ${degenerate ? "emitted degenerate whitespace" : "ended unexpectedly"
          }; its incomplete response was discarded. Continue from the last completed step${
            degenerate ? " with compact output and tool arguments: no padding, blank runs, or alignment whitespace" : ""}.`;
        req.onEvent?.({ type: "status", text: `Model provider ${runaway ? `exceeded max response size (${cause.maxResponseChars} chars)`
          : degenerate ? "emitted degenerate whitespace"
          : `stalled (${info.phase === "first-token" ? settings.streamFirstTokenTimeoutSec : settings.streamIdleTimeoutSec}s)`} — reconnecting (retry ${attempt}/${settings.streamStallMaxRetries})...` });
        // `onEvent` may have no consumer (`--json`, daemon HTTP): stderr always records the retry.
        console.warn("[pi] stream stall retry", { sessionId: req.sessionId, runId: req.runId, attempt,
          maxRetries: settings.streamStallMaxRetries, reason: cause.code, ...info });
        const stalled = session;
        session = turn.session = undefined;
        unsubscribe?.();
        unsubscribe = undefined;
        await closeSession(stalled);
        aborting = undefined;
        const delayMs = settings.streamStallRetryDelayMs * attempt;
        if (delayMs > 0) await abortableDelay(delayMs, signal);
        if (!signal.aborted) {
          session = await openSession();
          if (session) {
            attach(session);
            turn.session = session;
            // Steering the stalled session never reached the model; hand it to the new one.
            for (const message of turn.queuedSteers) session.agent.steer(message as SteerMessage);
            if (mailboxDelivery) session.agent.steer(mailboxDelivery.message as SteerMessage);
            turn.terminalCause = undefined;
          }
        }
        // The abort listener ignored any abort while the stall was latched.
        if (signal.aborted || !session) {
          turn.terminalCause = { kind: "abort" };
          break;
        }
      }
      throwIfPersistenceFailed();
      const stall = turn.terminalCause?.kind === "stall" ? turn.terminalCause.cause : undefined;
      if (stall) providerError = stall.message;
      const entries = sessionManager.getEntries();
      // Only entries this turn appended: a resumed session still holds earlier turns' refreshes.
      const cacheWarm = cacheWarmUsage(entries.slice(beforePrompt));
      if (cacheWarm) for (const key of Object.keys(usage) as (keyof typeof usage)[]) usage[key] += cacheWarm[key];
      let deferredCommit: (() => void) | undefined;
      if (keptText) terminalText = joinReply(keptText, terminalText, req.lane);
      const noReply = isSilentReply(terminalText, req.lane);
      const final = { ...result(noReply ? "" : terminalText), usage: { ...usage, ...(cacheWarm && { cacheWarm }) }, noReply, toolCalls, ...(providerAborted ? { aborted: true } : {}),
        ...(gate.verdict && { completionGateVerdict: gate.verdict }),
        nativeHandleId: situated || providerError || providerAborted || signal.aborted ? null : sessionManager.getSessionId() };
      if (entries.length > beforePrompt || !signal.aborted || stall) {
        const turnEntries = entries.slice(beforePrompt).map((entry) => withBoundedToolErrors(withoutNestedRecords(entry), maxToolErrorChars));
        const representedRecovery = turnEntries.some((entry) => entry.type === "custom_message" && entry.customType === RECOVERED_TOOLS);
        const commitContext = req.commitContext && { ...req.commitContext, representedEventIds: !appendHistory ? []
          : [...missedHistory, ...(representedRecovery ? recoveredTools : [])].map(({ eventId }) => eventId) };
        const delta: PiSessionDelta = {
          header, entries: entries.slice(journaledThrough).map(nativeEntry), rewriteGeneration: generation,
          ...(childHistory && { forkRecoveryFloor: {
            messages: childHistory.messagesFromSeq, tools: toolLimit ? recoveredTools[0]?.seq : undefined,
          } }),
          activeLeafId: sessionManager.getLeafId(),
          events: [
            ...turnEntries.flatMap((entry) => mapPiEntryToCanonicalEvents(entry, req, promptEntryId, nativeResultKeys, this.cfg.storage)),
            ...nestedJournalEvents,
          ],
        };
        const finishTurn = (outcome: RunnerTurnResult) => {
          if (!req.preserveOnShutdown?.()) this.db.finishTurn({ ...req, signal, commitContext }, outcome, delta);
        };
        const commit = () => finishTurn(providerError ? { ...final, aborted: true } : final);
        if (req.deferTerminalCommit && providerError && !signal.aborted) {
          // A failed attempt the engine may fail over: leave the last good handle and leaf untouched. Its
          // journaled entries stay detached (quarantined); the engine commits it only if the turn ends here.
          // Even then it records the failure only: `nativeHandleId: undefined` keeps the last good handle and its
          // coverage watermark (null would delete them), and an aborted result never moves the active leaf.
          deferredCommit = () => finishTurn({ ...final, aborted: true, nativeHandleId: undefined });
        } else {
          try {
            commit();
          } catch (cause) {
            failPersistence(cause);
            throw cause;
          }
          persistence.state = { kind: "committed" };
        }
      }
      const failed = stall ?? (providerError && !signal.aborted ? new OodaRunnerError(piProviderFailure(providerError, lastResponse,
        toolCalls.length ? "tool" : lastResponse && lastResponse.status >= 400 ? "connect" : "stream"), { message: providerError }) : undefined);
      if (failed) {
        if (deferredCommit) Object.defineProperty(failed, "deferredCommit", { value: deferredCommit, configurable: true });
        // The provider billed this attempt even though it has no result to return.
        if (Object.values(usage).some(Boolean)) Object.defineProperty(failed, "failedAttempt", { value: final, configurable: true });
        throw failed;
      }
      return final;
    } catch (err) {
      throwIfPersistenceFailed();
      if (signal.aborted && turn.terminalCause?.kind !== "stall") return result("");
      throw err;
    } finally {
      idle?.stop();
      turn.closing = true;
      signal.removeEventListener("abort", abort);
      unsubscribe?.();
      try {
        if (session) await closeSession(session);
      } finally {
        try {
          // Files deletion is best effort and must not consume the answer deadline.
          if (video) trackPending(this.videoCleanups, video.close(this.cleanupAbort.signal));
          await runtime.settleCredentialWrites();
        } finally { this.releaseRuntime(shared); }
      }
    }
  }

  /** Delivers after the current step's tools finish; `interrupt` cuts off the in-flight response instead. */
  async steer(sessionId: string, text: string, canDeliver?: () => boolean, options?: SteerOptions): Promise<boolean> {
    const turn = this.active.get(sessionId);
    if (!admitsSteering(turn)) return false;
    if (canDeliver) {
      if (!canDeliver()) return false;
      turn.authorizedSteers.push({ text, canDeliver });
    } else enqueueTextSteer(turn, turn.session, text);
    if (options?.interrupt) turn.interrupt?.();
    return true;
  }

  steerMailbox(sessionId: string, mailbox: MailboxSteer, options?: SteerOptions): boolean {
    const turn = this.active.get(sessionId);
    if (!admitsSteering(turn)) return false;
    turn.mailbox = mailbox;
    if (options?.interrupt) turn.interrupt?.();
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
    this.notebooks.stop();
    const turns = [...this.active.values()];
    for (const turn of turns) turn.controller.abort();
    await Promise.allSettled(turns.map((turn) => turn.done));
    if (this.videoCleanups.size) {
      // Even a provider with deleteTimeoutMs=0 must not hold shutdown open indefinitely.
      const timer = setTimeout(() => this.cleanupAbort.abort(), 2500);
      try { await Promise.allSettled(this.videoCleanups); } finally { clearTimeout(timer); }
    }
    await Promise.all([...this.runtimes].map((shared) => this.disposeRuntime(shared)));
  }
}
