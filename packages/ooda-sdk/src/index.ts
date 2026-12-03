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

export const SDK_API_VERSION = 1 as const;

export type TurnLane = "user" | "cron" | "heartbeat" | "subagent" | "api" | "cli";
export type ContextStrategy = "append" | "situated";
export type ThinkingLevel = "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max";
export type ChatType = "channel" | "direct" | "group" | "internal";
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
  threadTs?: string;
  messageId?: string;
  chatType: ChatType;
  trustTier?: TrustTier;
  isBot?: boolean;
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

export type ToolContentItem = ToolTextContent | ToolImageContent;

export interface ToolExecutionResult {
  content: ToolContentItem[];
  details?: Record<string, unknown>;
  isError?: boolean;
}

export interface ToolCallContext {
  agentId: string;
  sessionId: string;
  sessionKey: string;
  conversationId: string;
  runId: string;
  lane: TurnLane;
  principal: Principal;
  workspace: string;
  signal?: AbortSignal;
}

export interface OodaTool {
  name: string;
  label: string;
  description: string;
  parameters: JsonSchemaObject;
  /** Optional: restrict visibility to specific internal job IDs (e.g. People Learning). */
  scopedJobId?: string;
  execute(
    params: Record<string, unknown>,
    ctx: ToolCallContext,
  ): Promise<ToolExecutionResult>;
}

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
  status: "active" | "idle" | "archived";
  title: string | null;
  createdAt: number;
  updatedAt: number;
}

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

export interface ActiveBranchSnapshot {
  session: SessionRecord;
  conversation: ConversationRecord;
  rewriteGeneration: string;
  maxSeq: number;
  events: CanonicalEvent[];
}

export interface VisibleDeltaPage {
  status: "ok" | "reset" | "missing" | "unavailable";
  rewriteGeneration?: string;
  cursor: string | null;
  hasMore: boolean;
  events: CanonicalEvent[];
}

/**
 * Read-only, snapshot-consistent transcript cursor exposed by ooda-core to plugins
 * (primary consumer: @unblocklabs/unblock-memory OodaSqliteTranscriptAdapter).
 */
export interface OodaTranscriptReader {
  readonly dbPath: string;
  readonly agentId: string;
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
  }): VisibleDeltaPage;
  eventsSince(opts: {
    afterObservedAt?: number;
    sessionId?: string;
    afterSeq?: number;
    limit?: number;
  }): CanonicalEvent[];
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

export type TurnEvent =
  | { type: "delta"; text: string }
  | { type: "thinking"; text: string }
  | { type: "tool_start"; toolCallId: string; toolName: string; args: Record<string, unknown> }
  | {
      type: "tool_end";
      toolCallId: string;
      toolName: string;
      isError: boolean;
      durationMs: number;
      summary?: string;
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
  provider?: string;
  model?: string;
  thinkingLevel?: ThinkingLevel;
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
  };
}

export interface RunnerCapabilities {
  supportsFreshFrame: boolean;
  supportsNativeResume: boolean;
  supportsLiveSteer: boolean;
  enforcesHarnessToolList: boolean;
  supportsImages: boolean;
}

export interface OodaRunner {
  readonly id: string; // e.g. "pi", "codex-cli", "claude-cli"
  readonly capabilities: RunnerCapabilities;
  runTurn(req: RunnerTurnRequest): Promise<RunnerTurnResult>;
  steer(sessionId: string, text: string): Promise<boolean>;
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
  recentEvents: CanonicalEvent[];
  deadlineMs: number;
  signal?: AbortSignal;
}

export interface WakeContribution {
  contextBlocks?: string[];
  systemPromptAdditions?: string[];
  noReplyHint?: boolean;
  pinnedSkills?: string[];
  metadata?: Record<string, unknown>;
}

export interface WakeContributor {
  readonly id: string;
  /** Which lanes this contributor participates in (omit = all lanes). */
  readonly lanes?: TurnLane[];
  /** Soft deadline in ms (0 = unlimited). */
  readonly deadlineMs?: number;
  contribute(ctx: WakeContext): Promise<WakeContribution | null>;
}

// ---------------------------------------------------------------------------
// Hook Primitive 2: ObservationSink (non-blocking, fail-open, metadata-only telemetry)
// ---------------------------------------------------------------------------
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
      durationMs: number;
      timestampMs: number;
    }
  | {
      kind: "action";
      agentId: string;
      runId: string;
      sessionId: string;
      toolName: string;
      disposition: "executed" | "blocked" | "duplicate" | "reconciled";
      isError: boolean;
      durationMs: number;
      timestampMs: number;
    }
  | {
      kind: "child_run";
      phase: "spawned" | "progress" | "completed" | "failed" | "killed";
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
// Medium, Cron, Subagent, & Service Contracts
// ---------------------------------------------------------------------------
export interface MediumDeliveryTarget {
  channelId: string;
  threadTs?: string | null;
  accountId?: string | null;
}

export interface OodaMedium {
  readonly id: string; // e.g. "slack", "imessage"
  start(): Promise<void>;
  stop(): Promise<void>;
  deliver(target: MediumDeliveryTarget, text: string, opts?: { blocks?: unknown[] }): Promise<{ messageId?: string }>;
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
  runner?: string;
  model?: string;
  thinkingLevel?: ThinkingLevel;
  contextStrategy?: ContextStrategy;
  title?: string;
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
  sessionKey: string;
  prompt: string;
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
  status: "running" | "completed" | "failed" | "killed";
  medium: string | null;
  channelId: string | null;
  threadTs: string | null;
  cardMessageId: string | null;
  startedAt: number;
  endedAt: number | null;
  resultText: string | null;
  error: string | null;
}

export interface ChildLifecycleEvents {
  onSpawned(listener: (child: ChildRunInfo) => void | Promise<void>): () => void;
  onProgress(
    listener: (ev: {
      runId: string;
      childSessionId: string;
      parentSessionId: string;
      toolName?: string;
      isError?: boolean;
      durationMs?: number;
      statusText?: string;
    }) => void | Promise<void>,
  ): () => void;
  onEnded(listener: (child: ChildRunInfo) => void | Promise<void>): () => void;
  setCardMessageId(runId: string, messageId: string): void;
}

export interface CronJobSpec {
  id?: string;
  name: string;
  enabled?: boolean;
  scheduleKind: "cron" | "every" | "at";
  scheduleExpr: string;
  timezone?: string;
  payloadKind: "agentTurn" | "command" | "heartbeat";
  payloadText: string;
  sessionTarget?: string;
  deliveryMode?: "none" | "announce";
  deliveryMedium?: string | null;
  deliveryChannel?: string | null;
  deliveryThreadTs?: string | null;
  runner?: string | null;
  model?: string | null;
  createdBy?: string | null;
  ownerPluginId?: string | null;
}

export interface CronJobRecord extends Required<Omit<CronJobSpec, "deliveryMedium" | "deliveryChannel" | "deliveryThreadTs" | "runner" | "model" | "createdBy" | "ownerPluginId">> {
  deliveryMedium: string | null;
  deliveryChannel: string | null;
  deliveryThreadTs: string | null;
  runner: string | null;
  model: string | null;
  createdBy: string | null;
  ownerPluginId: string | null;
  createdAt: number;
  updatedAt: number;
  lastRunAt: number | null;
  nextRunAt: number | null;
  lastStatus: string | null;
  lastError: string | null;
}

export interface OodaCronApi {
  list(includeDisabled?: boolean): CronJobRecord[];
  get(id: string): CronJobRecord | null;
  upsert(spec: CronJobSpec): CronJobRecord;
  remove(id: string): boolean;
  runNow(id: string): Promise<Record<string, unknown>>;
  onReconciled(listener: (jobs: CronJobRecord[]) => void): () => void;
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
  entry: string;
}

export interface OodaHostContext {
  readonly sdkApiVersion: number;
  readonly agentId: string;
  readonly agentName: string;
  readonly workspace: string;
  readonly stateDir: string;
  readonly timezone: string;
  readonly config: Record<string, unknown>;
  readonly pluginConfig: Record<string, unknown>;
  readonly logger: OodaLogger;
  readonly transcripts: OodaTranscriptReader;
  readonly cron: OodaCronApi;
  readonly children: ChildLifecycleEvents;

  /**
   * Atomically dedupe & commit an inbound message into canonical SQLite events
   * BEFORE acknowledging the upstream transport (e.g. Slack Socket Mode ACK).
   */
  commitIngress(input: IngestMessageInput): IngestCommitReceipt;

  /**
   * Ingest historical unseen messages (e.g. late Slack thread join) idempotently
   * with their original occurredAt timestamp without triggering a turn.
   */
  ingestHistoricalEvent(input: IngestMessageInput): IngestCommitReceipt;

  /** Dispatch a turn for an already-committed session. */
  dispatchTurn(input: DispatchAcceptedTurnInput): Promise<RunnerTurnResult>;

  /** Check whether a session currently has an active in-flight turn. */
  isSessionRunning(sessionId: string): boolean;

  /** Live-steer an active turn if supported by its runner. */
  steerSession(sessionId: string, text: string): Promise<boolean>;

  /** Abort an active turn. */
  abortSession(sessionId: string): Promise<boolean>;

  /** Execute a registered tool directly through core's tool executor. */
  executeTool(
    name: string,
    params: Record<string, unknown>,
    ctx: ToolCallContext,
  ): Promise<ToolExecutionResult>;

  /** List all currently registered tools (used by external runner bridges). */
  listTools(allowedNames?: string[]): OodaTool[];

  /** Deliver a message via any registered medium plugin. */
  deliverToMedium(
    mediumId: string,
    target: MediumDeliveryTarget,
    text: string,
    opts?: { blocks?: unknown[] },
  ): Promise<{ messageId?: string }>;

  /** Record or update an outbound intent/receipt in SQLite for crash reconciliation. */
  recordOutboundIntent(intent: {
    operationId: string;
    sessionId: string;
    runId?: string | null;
    medium: string;
    target: MediumDeliveryTarget;
    status: "in_flight" | "committed" | "failed" | "unknown";
    platformReceipt?: Record<string, unknown> | null;
  }): void;

  /** Subscribe to finalized turn completion (used by plugins like People hooks). */
  onTurnEnded(
    listener: (ev: {
      result: RunnerTurnResult;
      sessionKey: string;
      principal: Principal;
      error?: string;
    }) => void | Promise<void>,
  ): () => void;

  /** Subscribe to inbound messages right after durable commit (metadata + sender identity). */
  onMessageCommitted(
    listener: (ev: {
      sessionId: string;
      sessionKey: string;
      conversationId: string;
      eventId: string;
      seq: number;
      principal: Principal;
      text: string;
    }) => void | Promise<void>,
  ): () => void;

  /** Subscribe to daemon config reloads. */
  onConfigReload(
    listener: (nextConfig: Record<string, unknown>, nextPluginConfig: Record<string, unknown>) => void | Promise<void>,
  ): () => void;
}

export interface OodaPluginApi {
  readonly host: OodaHostContext;
  registerTool(tool: OodaTool): void;
  registerTools(tools: OodaTool[]): void;
  registerMedium(medium: OodaMedium): void;
  registerRunner(runner: OodaRunner): void;
  registerWakeContributor(contributor: WakeContributor): void;
  registerObserver(observer: ObservationSink): void;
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
