/**
 * @unblocklabs/ooda-sdk — Tiny, stable, compiled-JS contract between @unblocklabs/ooda-core
 * and independently released plugins (ooda-slack, unblock-memory, ooda-browser, runners, etc.).
 *
 * Design rules:
 * - Zero runtime dependencies.
 * - Plain JSON Schema for tool parameters (no TypeBox peer-version skew).
 * - Explicit runtime SDK_API_VERSION handshake on plugin load.
 * - 3 hook primitives: WakeContributor, ObservationSink, and committed EventLog cursors.
 */

export const OODA_PLUGIN_API_VERSION = 1;
export const OODA_PLUGIN_API_MINOR = 6;
export const SDK_API_VERSION = OODA_PLUGIN_API_VERSION;
export const SDK_MINOR_VERSION = OODA_PLUGIN_API_MINOR;

export const SILENT_SENTINELS = { NO_REPLY: "NO_REPLY", HEARTBEAT_OK: "HEARTBEAT_OK" } as const;

export function isSilentReply(text: string | null | undefined, lane?: string): boolean {
  const reply = (text?.trim() ?? "").replace(/^`([^`]*)`$/, "$1");
  return reply === SILENT_SENTINELS.NO_REPLY ||
    (reply === SILENT_SENTINELS.HEARTBEAT_OK && (lane === "cron" || lane === "heartbeat"));
}

export const MAX_TIMER_MS = 2_147_483_647;

export function startTimer(ms: number, fn: () => void): () => void {
  if (!(ms >= 0 && ms <= Number.MAX_SAFE_INTEGER)) throw new Error("Invalid timer duration");
  const start = performance.now();
  let timer: ReturnType<typeof setTimeout>;
  function arm(remaining: number): void {
    timer = setTimeout(() => {
      const left = ms - (performance.now() - start);
      if (left > 0) arm(left);
      else fn();
    }, Math.min(MAX_TIMER_MS, Math.ceil(remaining)));
  }
  arm(ms);
  return () => clearTimeout(timer);
}

export async function raceAbort<T>(
  promise: Promise<T>, signal?: AbortSignal, abortError: () => Error = () => new DOMException("Aborted", "AbortError"),
): Promise<T> {
  if (!signal) return promise;
  let abort!: () => void;
  const cancelled = new Promise<never>((_, reject) => {
    abort = () => {
      try { reject(abortError()); }
      catch (error) { reject(error); }
    };
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
  });
  try { return await Promise.race([cancelled, promise]); }
  finally { signal.removeEventListener("abort", abort); }
}

/** SDK 1.x may add enum and discriminator values. Consumers must tolerate unknown values. */

export type TurnLane = "user" | "cron" | "heartbeat" | "subagent" | "api" | "cli";
export type ContextStrategy = "append" | "situated";
export type ThinkingLevel = "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max";
/** Open in SDK 1.x; tolerate unknown values. */
export type ChatType = "channel" | "direct" | "group" | "internal";
/** Open in SDK 1.x; tolerate unknown values. */
export type TrustTier = "trusted_operator" | "internal" | "external_untrusted" | "tool_output";

// ---------------------------------------------------------------------------
// Plain JSON Schema (crosses package boundaries cleanly with zero peer skew)
// ---------------------------------------------------------------------------
export interface JsonSchemaObject {
  type?: "object" | "string" | "number" | "integer" | "boolean" | "array" | "null" | string[];
  description?: string;
  properties?: Record<string, JsonSchemaObject>;
  required?: string[];
  additionalProperties?: boolean | JsonSchemaObject;
  items?: JsonSchemaObject;
  enum?: unknown[];
  const?: unknown;
  anyOf?: JsonSchemaObject[];
  oneOf?: JsonSchemaObject[];
  default?: unknown;
  minimum?: number;
  maximum?: number;
  [key: string]: unknown;
}

// ---------------------------------------------------------------------------
// Principal & Audience Identity
// ---------------------------------------------------------------------------
export interface Principal {
  medium: string; // e.g. "slack", "imessage", "cron", "subagent", "api", "cli", "heartbeat"
  accountId?: string;
  userId?: string;
  userName?: string;
  channelId?: string;
  threadId?: string;
  messageId?: string;
  chatType: ChatType;
  /** Assigned by core: configured admins are trusted_operator, internal lanes are internal,
   * and other ingress is external_untrusted. Plugin-supplied ingress tiers are ignored. */
  trustTier?: TrustTier;
  isBot?: boolean;
  /** Sender's home workspace, not the plugin installation's workspace. */
  workspaceId?: string;
  isGuest?: boolean;
  /** Absent means unverified on external surfaces. */
  senderVerified?: boolean;
  /** Resolved by core at execution; ignored on ingress. */
  personId?: string;
  /** Resolved by core at execution; ignored on ingress. */
  groups?: string[];
}

// ---------------------------------------------------------------------------
// Tool Contract
// ---------------------------------------------------------------------------
export interface ToolTextContent {
  type: "text";
  text: string;
}

export interface ToolImageContent {
  type: "image";
  data: string; // base64
  mimeType: string;
}

/** Open in SDK 1.x; tolerate unknown values. */
export type ToolContentItem = ToolTextContent | ToolImageContent;

export interface ToolExecutionResult {
  content: ToolContentItem[];
  /** JSON object matching the tool's outputSchema, when declared. */
  structuredContent?: Record<string, unknown>;
  details?: Record<string, unknown>;
  isError?: boolean;
}

export type ToolResult = ToolExecutionResult;

export interface ToolCallContext {
  agentId: string;
  sessionId: string;
  sessionKey: string;
  conversationId: string;
  runId: string;
  readonly toolCallId?: string;
  readonly parentToolCallId?: string;
  readonly isCodemodeNested?: boolean;
  lane: TurnLane;
  principal: Principal;
  /** Attribution only; tool permissions use principal. */
  originPrincipal?: Principal;
  workspace: string;
  signal?: AbortSignal;
}

export interface ToolGuardDecision {
  allow: boolean;
  reason?: string;
}

export interface ToolGuardContext {
  toolName: string;
  pluginId: string;
  params: Record<string, unknown>;
  ctx: ToolCallContext;
  policyName?: string;
  guarded: boolean;
  isOwner: boolean;
  /** The current user request, when available; never the assembled system prompt. */
  userPrompt?: string;
}

export type ToolGuard = (input: ToolGuardContext) => ToolGuardDecision | void | Promise<ToolGuardDecision | void>;

export interface OodaTool {
  name: string;
  label: string;
  description: string;
  parameters: JsonSchemaObject;
  outputSchema?: JsonSchemaObject;
  execute(
    params: Record<string, unknown>,
    ctx: ToolCallContext,
  ): Promise<ToolExecutionResult>;
}

export type OodaToolDescriptor = Pick<OodaTool, "name" | "label" | "description" | "parameters" | "outputSchema">;

// ---------------------------------------------------------------------------
// Canonical SQLite Store Records (Read-Only View Exposed to Plugins)
// ---------------------------------------------------------------------------
export interface ConversationRecord {
  conversationId: string;
  medium: string;
  accountId: string | null;
  chatType: ChatType;
  nativeChannelId: string | null;
  nativePeerId: string | null;
  threadId: string | null;
  label: string | null;
  createdAt: number;
  updatedAt: number;
}

export interface SessionRecord {
  sessionId: string;
  sessionKey: string;
  conversationId: string;
  lane: TurnLane;
  parentSessionId: string | null;
  activeLeafEventId: string | null;
  rewriteGeneration: string;
  /** Open in SDK 1.x; tolerate unknown statuses. */
  status: "active" | "idle" | "archived";
  title: string | null;
  createdAt: number;
  updatedAt: number;
}

/** Open in SDK 1.x; tolerate unknown values. */
export type CanonicalEventKind =
  | "user"
  | "assistant"
  | "tool_call"
  | "tool_result"
  | "receipt"
  | "system"
  | "compaction";

export interface EventVisibility {
  display?: string | null;
  isHidden?: boolean;
  isSynthetic?: boolean;
  isBot?: boolean;
  taint?: string | null;
  provenanceKind?: string | null;
  sourceTool?: string | null;
  deliveryMirror?: boolean;
  attachments?: Array<{ name?: string; mimeType?: string; localPath?: string }>;
}

export interface CanonicalEvent {
  eventId: string;
  sessionId: string;
  seq: number;
  parentEventId: string | null;
  runId: string | null;
  kind: CanonicalEventKind;
  role: "user" | "assistant" | "tool" | "system";
  senderId: string | null;
  senderName: string | null;
  trustTier: TrustTier;
  visibility: EventVisibility;
  payload: Record<string, unknown>;
  occurredAt: number;
  observedAt: number;
  idempotencyKey: string | null;
}

export type TranscriptEventRecord = CanonicalEvent;

/** Read-only projection of the durable outbound intent and its receipt. */
export interface OutboundIntentRecord {
  readonly intentId: string;
  /** Empty when the intent was recorded without a run ID. */
  readonly runId: string;
  readonly sessionId: string;
  readonly medium: string;
  readonly target: string;
  readonly threadId?: string;
  readonly status: string;
  readonly action?: string;
  readonly externalId?: string;
  readonly error?: string;
  readonly createdAt: number;
  readonly updatedAt: number;
}

export interface ActiveBranchSnapshot {
  session: SessionRecord;
  conversation: ConversationRecord;
  rewriteGeneration: string;
  maxSeq: number;
  events: CanonicalEvent[];
}

export interface VisibleDeltaPage {
  /** Open in SDK 1.x; tolerate unknown statuses. */
  status: "ok" | "reset" | "missing" | "unavailable";
  rewriteGeneration?: string;
  cursor: string | null;
  hasMore: boolean;
  events: CanonicalEvent[];
  /** The cursor advanced past an event larger than maxBytes; readBranch can retrieve it in full. */
  truncated?: boolean;
  truncatedSeq?: number;
  truncatedEventId?: string;
}

export interface TranscriptCommitEvent {
  sessionId: string;
  conversationId: string;
  eventId: string;
  seq: number;
  rewriteGeneration: string;
  kind: CanonicalEventKind;
  role: CanonicalEvent["role"];
  principal?: Principal;
}

/**
 * Read-only, snapshot-consistent transcript cursor exposed by ooda-core to plugins
 * (primary consumer: @unblocklabs/unblock-memory OodaSqliteTranscriptAdapter).
 */
export interface OodaTranscriptReader {
  readonly agentId: string;
  readonly dbPath: string;
  readonly readerModuleUrl: string;
  listSessions(opts?: { limit?: number; lane?: TurnLane; medium?: string }): SessionRecord[];
  getSession(sessionId: string): SessionRecord | null;
  getSessionByKey(sessionKey: string): SessionRecord | null;
  getConversation(conversationId: string): ConversationRecord | null;
  readActiveBranch(sessionId: string, opts?: { fromSeq?: number; limit?: number }): ActiveBranchSnapshot | null;
  readVisibleDelta(opts: {
    sessionId: string;
    cursor?: string | null;
    maxMessages?: number;
    maxBytes?: number;
    /** Advance past a single event that cannot fit even on an empty page. Defaults to false. */
    skipOversized?: boolean;
  }): VisibleDeltaPage;
  eventsSince(opts: { sinceObservedAt?: number; limit?: number; sessionId?: string }): TranscriptEventRecord[];
  listOutboundIntents(opts?: { runId?: string; sessionId?: string; sinceMs?: number; limit?: number; order?: "asc" | "desc" }): OutboundIntentRecord[];
  /** Subscribe to a lossy post-commit wake hint. The cursor remains the source of truth. */
  onCommitted(listener: (ev: TranscriptCommitEvent) => void | Promise<void>): () => void;
}

/** Read-only connection opened by a plugin worker via readerModuleUrl. */
export interface PublicOodaTranscriptReader extends Pick<OodaTranscriptReader,
  "listSessions" | "getSession" | "getSessionByKey" | "readVisibleDelta" | "eventsSince" | "listOutboundIntents"> {
  readBranch: OodaTranscriptReader["readActiveBranch"];
  getSessionMeta(sessionId: string): { rewriteGeneration: string; maxSeq: number; archived: boolean } | null;
  close(): void;
}

// ---------------------------------------------------------------------------
// Turn & Runner Contracts
// ---------------------------------------------------------------------------
export interface InboundImage {
  data: string; // base64
  mimeType: string;
}

export interface InboundAttachment {
  name?: string;
  mimeType?: string;
  localPath: string;
}

/** Open in SDK 1.x; tolerate unknown values. */
export type TurnEvent =
  | { type: "delta"; text: string }
  | { type: "thinking"; text: string }
  | { type: "tool_start"; toolCallId: string; toolName: string; args: Record<string, unknown>; parentToolCallId?: string; nested?: boolean }
  | {
      type: "tool_end";
      toolCallId: string;
      toolName: string;
      isError: boolean;
      durationMs: number;
      summary?: string;
      parentToolCallId?: string;
      nested?: boolean;
    }
  | { type: "status"; text: string };

export interface RunnerTurnRequest {
  agentId: string;
  sessionId: string;
  sessionKey: string;
  conversationId: string;
  runId: string;
  lane: TurnLane;
  contextStrategy: ContextStrategy;
  prompt: string;
  images?: InboundImage[];
  principal: Principal;
  originPrincipal?: Principal;
  provider?: string;
  model?: string;
  thinkingLevel?: ThinkingLevel;
  autoApproveRunnerPrompts?: boolean;
  idleTimeoutSec?: number;
  systemPrompt: string;
  wakeContextBlocks: string[];
  recentEvents?: CanonicalEvent[];
  nativeHandleId?: string | null;
  coveredThroughSeq?: number;
  allowedToolNames?: string[];
  signal?: AbortSignal;
  onEvent?: (event: TurnEvent) => void;
}

export interface RunnerRecordedToolCall {
  toolCallId: string;
  toolName: string;
  args: Record<string, unknown>;
  resultText: string;
  isError: boolean;
  durationMs: number;
}

export interface RunnerTurnResult {
  runId: string;
  sessionId: string;
  text: string;
  runner: string;
  model: string;
  durationMs: number;
  aborted?: boolean;
  noReply?: boolean;
  nativeHandleId?: string | null;
  toolCalls?: RunnerRecordedToolCall[];
  usage?: {
    inputTokens?: number;
    outputTokens?: number;
    cacheReadTokens?: number;
    cacheWriteTokens?: number;
    cacheReadIncludedInInput?: boolean;
  };
}

export interface RunnerCapabilities {
  supportsFreshFrame: boolean;
  supportsNativeResume: boolean;
  supportsLiveSteer: boolean;
  enforcesHarnessToolList: boolean;
  supportsImages: boolean;
  commitsOwnTranscript?: boolean;
  detectsSilentReply?: boolean;
}

export interface MailboxSteer {
  peek(): readonly { text: string }[];
  acknowledge(messages: readonly { text: string }[]): void;
  legacy(steer: (text: string) => Promise<boolean>): Promise<boolean>;
}

export interface OodaRunner {
  readonly id: string; // e.g. "pi", "codex-cli", "claude-cli"
  readonly capabilities: RunnerCapabilities;
  /** Current model used when a turn does not select one, if known before dispatch. */
  readonly defaultModel?: string;
  runTurn(req: RunnerTurnRequest): Promise<RunnerTurnResult>;
  /** Recheck canDeliver immediately before consuming a queued correction. */
  steer(sessionId: string, text: string, canDeliver?: () => boolean): Promise<boolean>;
  steerMailbox?(sessionId: string, mailbox: MailboxSteer): boolean | Promise<boolean>;
  abort(sessionId: string): Promise<boolean>;
  dispose(): Promise<void>;
}

// ---------------------------------------------------------------------------
// Hook Primitive 1: WakeContributor (fires once at turn/task start on any configured lane)
// ---------------------------------------------------------------------------
export interface WakeContext {
  agentId: string;
  sessionId: string;
  sessionKey: string;
  conversationId: string;
  runId: string;
  lane: TurnLane;
  contextStrategy: ContextStrategy;
  prompt: string;
  principal: Principal;
  ingressEventId?: string;
  cleanUserText?: string;
  /** A harness wake, not fresh human ingress. */
  internalWake?: "child_completion" | "orchestrator_reminder";
  allowedToolNames?: string[];
  /** Root ancestor for attribution, not permission checks. */
  originPrincipal?: Principal;
  recentEvents: CanonicalEvent[];
  deadlineMs: number;
  signal?: AbortSignal;
}

export interface WakeContribution {
  contextBlocks?: string[];
  systemPromptAdditions?: string[];
}

export interface WakeContributor {
  readonly id: string;
  /** Optional retrieval is skipped for internal wakes. Unmarked contributors still run. */
  readonly kind?: "retrieval";
  /** Which lanes this contributor participates in (omit = all lanes). */
  readonly lanes?: TurnLane[];
  /** Soft deadline in ms (0 = unlimited). */
  readonly deadlineMs?: number;
  contribute(ctx: WakeContext): Promise<WakeContribution | null>;
}

// ---------------------------------------------------------------------------
// Hook Primitive 2: ObservationSink (non-blocking, fail-open, metadata-only telemetry)
// ---------------------------------------------------------------------------
/** Open in SDK 1.x; tolerate unknown values. */
export type ObservationSignal =
  | {
      kind: "turn";
      phase: "start" | "end";
      agentId: string;
      runId: string;
      sessionId: string;
      lane: TurnLane;
      runner?: string;
      model?: string;
      durationMs?: number;
      isError?: boolean;
      aborted?: boolean;
      timestampMs: number;
    }
  | {
      kind: "model";
      agentId: string;
      runId: string;
      sessionId: string;
      runner: string;
      model: string;
      inputTokens?: number;
      outputTokens?: number;
      cacheReadTokens?: number;
      cacheWriteTokens?: number;
      cacheReadIncludedInInput?: boolean;
      durationMs: number;
      timestampMs: number;
    }
  | {
      kind: "action";
      agentId: string;
      runId: string;
      sessionId: string;
      toolName: string;
      /** Present when needed for parent/child tool span correlation. */
      toolCallId?: string;
      parentToolCallId?: string;
      nested?: boolean;
      disposition: "executed" | "blocked" | "duplicate" | "reconciled";
      /** Whether policy required a guard for this action (SDK 1.6). */
      guarded?: boolean;
      personId?: string | null;
      senderHandle?: string | null;
      policyName?: string | null;
      medium?: string;
      channelId?: string | null;
      lane?: TurnLane;
      /** Host-assigned plugin or MCP provenance, when the tool is registered. */
      toolProvenance?: string;
      blockSource?: "policy" | "guard";
      /** Safe host-classified reason; never the guard's free-form response. */
      guardReason?: string;
      /** Short action summary without raw arguments or content. */
      targetSummary?: string;
      isError: boolean;
      durationMs: number;
      timestampMs: number;
    }
  | {
      kind: "child_run";
      phase: "spawned" | "progress" | "completed" | "failed" | "killed" | "interrupted";
      agentId: string;
      runId: string;
      childSessionId: string;
      parentSessionId: string;
      label: string;
      toolName?: string;
      isError?: boolean;
      durationMs?: number;
      timestampMs: number;
    };

export interface ObservationSink {
  readonly id: string;
  offer(signal: ObservationSignal): void;
  dispose?(): Promise<void>;
}

// ---------------------------------------------------------------------------
// Medium, Subagent, & Service Contracts
// ---------------------------------------------------------------------------
export interface MediumDeliveryTarget {
  channelId: string;
  threadId?: string | null;
  accountId?: string | null;
}

export interface OodaMedium {
  readonly id: string; // e.g. "slack", "imessage"
  start(): Promise<void>;
  stop(): Promise<void>;
  /** runId, when present, identifies the turn that produced this reply. */
  deliver(target: MediumDeliveryTarget, text: string, opts?: { native?: unknown; runId?: string; signal?: AbortSignal }): Promise<{ messageId?: string }>;
  /** Resolve delivery aliases without posting or creating outbound intents. */
  previewDelivery?(target: MediumDeliveryTarget, opts?: { signal?: AbortSignal }): Promise<MediumDeliveryTarget>;
  onConfigReload?(nextPluginConfig: Record<string, unknown>): Promise<void> | void;
}

export interface OodaService {
  readonly id: string;
  start(): Promise<void>;
  stop(): Promise<void>;
  onConfigReload?(nextPluginConfig: Record<string, unknown>): Promise<void> | void;
}

export interface IngestMessageInput {
  eventKey: string; // unique idempotency key for ingress dedupe
  sessionKey: string;
  lane?: TurnLane;
  prompt: string;
  displayText?: string;
  images?: InboundImage[];
  attachments?: InboundAttachment[];
  principal: Principal;
  occurredAt?: number;
  title?: string;
  /** Optional opaque medium-owned recovery metadata persisted with queued ingress (SDK 1.1). */
  recoveryMeta?: Record<string, unknown>;
}

export interface PendingIngressDispatch {
  eventId: string;
  sessionId: string;
  sessionKey: string;
  conversationId: string;
  seq: number;
  prompt: string;
  principal: Principal;
  attachments?: InboundAttachment[];
  recoveryMeta?: Record<string, unknown>;
  occurredAt: number;
}

export interface EphemeralSessionEndedEvent {
  sessionId: string;
  sessionKey: string;
  lane: TurnLane;
}

export interface IngestCommitReceipt {
  accepted: boolean; // false if duplicate eventKey
  sessionId: string;
  conversationId: string;
  eventId?: string;
  seq?: number;
}

export interface DispatchAcceptedTurnInput {
  sessionId: string;
  /** The accepted receipt's event ID, when available. */
  ingressEventId?: string;
  sessionKey: string;
  prompt: string;
  /** Human-visible user text before the medium hydrates history. */
  cleanUserText?: string;
  images?: InboundImage[];
  principal: Principal;
  lane?: TurnLane;
  runner?: string;
  model?: string;
  thinkingLevel?: ThinkingLevel;
  contextStrategy?: ContextStrategy;
  onEvent?: (event: TurnEvent) => void;
}

export interface ChildRunInfo {
  runId: string;
  childSessionId: string;
  parentSessionId: string;
  label: string;
  task: string;
  runner: string;
  model: string | null;
  /** Open in SDK 1.x; tolerate unknown statuses. */
  status: "running" | "completed" | "failed" | "killed" | "interrupted";
  medium: string | null;
  accountId?: string | null;
  channelId: string | null;
  threadId: string | null;
  cardMessageId: string | null;
  startedAt: number;
  endedAt: number | null;
  resultText: string | null;
  error: string | null;
}

/** Open in SDK 1.x; tolerate unknown event types. */
export type ChildLifecycleEvent =
  | { type: "spawned"; child: ChildRunInfo }
  | { type: "ended"; child: ChildRunInfo }
  | {
      type: "progress";
      runId: string;
      childSessionId: string;
      parentSessionId: string;
      label: string;
      /** Absent on older harnesses; consume by kind when present, rather than parsing statusText. */
      activityKind?: "tool_start" | "tool_end" | "routine" | "milestone";
      toolName?: string;
      isError?: boolean;
      durationMs?: number;
      statusText?: string;
    };

export interface ChildLifecycleEvents {
  onEvent(listener: (ev: ChildLifecycleEvent) => void | Promise<void>): () => void;
  setCardMessageId(runId: string, messageId: string): void;
}

export interface OodaLogger {
  debug(msg: string, meta?: Record<string, unknown>): void;
  info(msg: string, meta?: Record<string, unknown>): void;
  warn(msg: string, meta?: Record<string, unknown>): void;
  error(msg: string, meta?: Record<string, unknown>): void;
}

// ---------------------------------------------------------------------------
// Plugin Manifest & Host Registration API
// ---------------------------------------------------------------------------
export interface OodaPluginManifest {
  id: string;
  name: string;
  version: string;
  sdkApiVersion: number;
  minSdkMinor?: number;
  entry: string;
  skills?: string[];
}

export interface OodaHostContext {
  readonly sdkApiVersion: number;
  readonly sdkMinorVersion: number;
  readonly agentId: string;
  readonly agent: string;
  readonly configPath: string;
  readonly agentName: string;
  readonly workspace: string;
  readonly stateDir: string;
  readonly timezone: string;
  readonly defaults: {
    readonly provider?: string;
    readonly model?: string;
    readonly thinkingLevel: ThinkingLevel;
    readonly autoApproveRunnerPrompts: boolean;
    readonly claudeIdleTimeoutSec: number;
  };
  readonly pluginConfig: Record<string, unknown>;
  readonly logger: OodaLogger;
  readonly transcripts: OodaTranscriptReader;
  readonly children: ChildLifecycleEvents;

  registerCapability<T = unknown>(name: string, impl: T): void;
  capability<T = unknown>(name: string): T | undefined;
  /** Handlers may use the second argument to cancel their work on daemon shutdown. */
  registerRpc(method: string, handler: (params: unknown, ctx: { signal: AbortSignal }) => Promise<unknown> | unknown): void;

  /**
   * Atomically dedupe & commit an inbound message into canonical SQLite events
   * BEFORE acknowledging the upstream transport (e.g. Slack Socket Mode ACK).
   */
  commitIngress(input: IngestMessageInput): IngestCommitReceipt;

  /** Dispatch a turn for an already-committed session. */
  dispatchTurn(input: DispatchAcceptedTurnInput): Promise<RunnerTurnResult>;

  /** Check whether a session currently has an active in-flight turn. */
  isSessionRunning(sessionId: string): boolean;

  /** Live-steer an active turn if supported by its runner. */
  steerSession(sessionId: string, text: string): Promise<boolean>;

  /** Abort an active turn. */
  abortSession(sessionId: string): Promise<boolean>;

  /** Execute a registered tool in an active run. Core supplies session identity and permissions. */
  executeTool(
    name: string,
    params: Record<string, unknown>,
    call: { runId: string; toolCallId?: string; signal?: AbortSignal },
  ): Promise<ToolExecutionResult>;

  /** List tool descriptors without executable callbacks. */
  listTools(allowedNames?: string[]): OodaToolDescriptor[];

  /** Snapshot of live tool descriptors with host-assigned provenance (SDK 1.6). */
  listToolCatalog?(): Array<{ name: string; label: string; description: string; provenance: string }>;

  /** Re-read and validate the daemon's configuration and authority files (SDK 1.6). */
  requestReload?(): Promise<{ ok: boolean; error?: string }>;

  /** Record or update an outbound intent/receipt in SQLite for crash reconciliation. */
  recordOutboundIntent(intent: {
    operationId: string;
    sessionId: string;
    runId?: string | null;
    medium: string;
    target: MediumDeliveryTarget;
    /** Open in SDK 1.x; tolerate unknown statuses. */
    status: "in_flight" | "committed" | "failed" | "unknown";
    platformReceipt?: Record<string, unknown> | null;
  }): void;

  /** List queued, never-started ingress dispatches owned by a medium for crash recovery (SDK 1.1). */
  listPendingIngress?(mediumId: string, opts?: { accountId?: string }): PendingIngressDispatch[];

  /** Subscribe to terminal completion of ephemeral runs (subagents & isolated cron runs) for resource cleanup (SDK 1.1). */
  onEphemeralSessionEnded?(listener: (ev: EphemeralSessionEndedEvent) => void | Promise<void>): () => void;

  /** Register a pre-execution guard. Older hosts may not support this hook. */
  registerToolGuard?(guard: ToolGuard): () => void;

}

export type OodaHost = OodaHostContext;

export interface ToolResultTransformInput {
  toolName: string;
  params: Record<string, unknown>;
  result: ToolExecutionResult;
  ctx: ToolCallContext;
}

export type ToolResultTransform = (
  input: ToolResultTransformInput,
) => ToolExecutionResult | Promise<ToolExecutionResult>;

export interface OodaPluginApi {
  readonly host: OodaHostContext;
  registerTool(tool: OodaTool, provenance?: { mcpServer?: string }): void;
  registerToolResultTransform?(transform: ToolResultTransform): () => void;
  registerMedium(medium: OodaMedium): void;
  registerRunner(runner: OodaRunner): void;
  registerWakeContributor(contributor: WakeContributor): void;
  registerObservationSink(sink: ObservationSink): void;
  registerService(service: OodaService): void;
}

export interface OodaPluginDefinition {
  readonly manifest: OodaPluginManifest;
  register(api: OodaPluginApi): void | Promise<void>;
}

export function defineOodaPlugin(def: OodaPluginDefinition): OodaPluginDefinition {
  return def;
}

export function assertCompatibleSdkVersion(
  manifest: Pick<OodaPluginManifest, "id" | "version" | "sdkApiVersion">,
  hostApiVersion: number = SDK_API_VERSION,
): void {
  if (manifest.sdkApiVersion !== hostApiVersion) {
    throw new Error(
      `Plugin "${manifest.id}@${manifest.version}" targets OODA SDK API v${manifest.sdkApiVersion}, ` +
        `but host requires v${hostApiVersion}. Upgrade or pin a compatible plugin release.`,
    );
  }
}
