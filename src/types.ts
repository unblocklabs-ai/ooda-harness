import type { ChildProgressStep, ChildRunInfo, ContextStrategy, FallbackTarget, ObjectiveBlockerKind, ObjectiveJudgeOutcome, Principal, RunnerTurnRequest as SdkRunnerTurnRequest, SignalAudience, ThinkingLevel, TurnLane, WorkerAuditFlag, WorkerHarnessFacts } from "@unblocklabs/ooda-sdk";
import type { ControlBundleAccessRule, ControlBundleSurfaceCeiling, ControlBundleToolPolicy } from "@unblocklabs/ooda-sdk/control-bundle";
import type { ToolAuthority } from "./tool-policy.ts";
import type { Audience } from "./core/visibility.ts";
import type { ControlAuthoritySnapshot } from "./subagents/tool-authority.ts";
export type { FallbackTarget, RunnerFailureKind, RunnerFailureStage, RunnerFailureScope, TypedRunnerFailure } from "@unblocklabs/ooda-sdk";
export type { OodaTool as HarnessTool, Principal, SessionRecord, ThinkingLevel, ToolAvailabilityContext, ToolCallContext, ToolExecutionResult, ToolContentItem, InboundImage, TurnEvent, RunnerTurnResult as TurnResult } from "@unblocklabs/ooda-sdk";

export type BackendKind = string;

export interface CodemodeConfig {
  mode: "off" | "on" | "only";
  /**
   * Estimated tokens of script-only tool declarations inlined in the prompt; 0 = unlimited (all inlined). Tools that do
   * not fit are left for discovery, and only those are candidates for the Tool Whisperer, so 0 also silences it.
   */
  inlineBudget: number;
  maxWorkers: number; // 0 = Pi default
  maxOutputTokens: number; // 0 = unlimited
  maxResultChars?: number; // 0 = do not compact script output
  defaultTimeoutMs?: number; // 0 = no script deadline
  maxTimeoutMs?: number; // 0 = unlimited
  models: boolean;
  /** Durable canonical receipts for nested codemode tool calls (events-only, never added to Pi branch). */
  journalNested?: "mutating" | "all" | "off";
  directTools?: string[];
  /** Added to `directTools` (never replaces it), e.g. node-specific tools. */
  extraDirectTools?: string[];
}

export interface ToolWhispererConfig {
  enabled: boolean;
  minScore: number; // [0, 1]
  maxTools: number; // 0 = unlimited
  timeoutMs: number; // 0 = no extra deadline beyond turn signal
  maxDescriptionChars: number; // 0 = unlimited
  lanes?: TurnLane[]; // absent = all active lanes
  recentTurns?: number; // User turns before this one shown to the scorer with their replies (default 4); 0 = none
  recentTurnMaxChars?: number; // Per message in recentTurns (default 500); 0 = unlimited
  namedToolFastPath?: boolean; // absent/true = 0ms fast path when prompt explicitly names tools
  fallback?: "bm25" | "off"; // default "off"; when "bm25", falls back to local multi-field BM25 if scorer is unavailable/errors/times out
  bm25FallbackTopK?: number; // 0 = unlimited (inherits maxTools when maxTools > 0)
  bm25MinScore?: number; // 0 = any positive BM25 score (> 0)
}

export interface ShadowNotebookConfig {
  requireCodemode?: boolean;
  lanes?: TurnLane[];
  provider?: string;
  model?: string;
  reasoningEffort?: "none" | "low" | "medium" | "high" | "xhigh";
  minSessionTokens?: number;
  rollupThresholdTokens?: number;
  keepRecentTurns?: number;
  maxArgsChars?: number;
  maxResultChars?: number;
  maxVisibleChars?: number;
  maxOutputTokens?: number;
  maxRollupOutputTokens?: number;
  /**
   * Estimated size from which a compaction folds the whole notebook up to its cut into one digest first (0 = unlimited).
   * Default: twice maxRollupOutputTokens, at least 6000; unlimited when maxRollupOutputTokens is 0.
   */
  maxCompactionTokens?: number;
  requestTimeoutMs?: number; // Per turn entry (default 120000); 0 = unlimited
  rollupTimeoutMs?: number; // Per digest rollup, and all folding one compaction waits for (default 180000); 0 = unlimited
  rollupRetryBaseMs?: number; // First backoff after a failed rollup, doubling (default 60000); 0 = no backoff
  rollupRetryMaxMs?: number; // Backoff ceiling (default 1800000); 0 = uncapped
  catchupTimeoutMs?: number; // How long compaction waits for missing entries (default 45000); 0 = unlimited
}

export interface CompactionConfig {
  strategy?: "pi" | "shadow-notebook"; // Absent = Pi's built-in compaction.
  shadowNotebook?: ShadowNotebookConfig;
  thresholdRatio: number; // Fraction of the context window (0..1); 0 = off
  thresholdTokens: number; // Absolute ceiling; 0 = off. Both off use Pi's reserve.
  keepRecentTokens: number; // 0 = Pi default
}

export interface ToolResultPruningConfig {
  enabled: boolean;
  minAgeTurns: number; // Only results at least this many assistant turns old
  minChars: number; // 0 = off
  /**
   * Prune only once the provider prompt cache is cold (last assistant reply or cache-warming refresh older than this).
   * While `runtime.cacheWarming` is on, a longer lifetime declared by the model's `promptCache` wins.
   */
  cacheTtlSec: number;
}

export type RunnerTurnRequest = SdkRunnerTurnRequest & {
  codemodeOverride?: Partial<CodemodeConfig>;
  codemodeScope?: string;
  /** Upstream session-affinity id (e.g. a forked child's root), so a shared prefix routes to its warm cache. */
  cacheAffinitySessionId?: string;
  /**
   * A forked worker re-declares its parent's exact tools (and codemode menu) so `tools[]` stays byte-identical to the
   * cached prefix. Only `allowedToolNames` may actually run; the rest are refused at execution.
   */
  declaredToolNames?: string[];
  /** `objectives` is declared with its read-only schema: a child run, or a worker forked from one. */
  readOnlyObjectives?: true;
  /** Engine-computed wake replay stamp (actor + grant + readers + visibility mode). */
  wakeContextKey?: string;
  /** Whether the runner should persist and replay wake context blocks for this turn. */
  allowWakeReplay?: boolean;
};

/** The tool surface of a parent's last model request, re-declared by a forked worker for KV-cache parity. */
export interface ForkToolSurface {
  toolNames: string[];
  codemodeOverride?: Partial<CodemodeConfig>;
  /** The parent is Mouth (it delegates coding), so its codemode prompt omits the parallel file-edit guidance. */
  mouth?: true;
  /** The parent is itself a child run, so it declares the read-only `objectives` schema. */
  readOnlyObjectives?: true;
}

export type ProfileBootstrapFile = string | { path: string; privateOnly?: boolean };

export interface SubagentProfileConfig {
  runner?: BackendKind;
  provider?: string;
  model?: string;
  thinkingLevel?: ThinkingLevel;
  codemode?: Partial<CodemodeConfig>;
  toolsAllow?: string[];
  toolsDeny?: string[];
  toolsGuard?: string[];
  toolPolicy?: string;
  timeoutSec?: number; // 0 = unlimited
  systemPrompt?: string;
  bootstrapFiles?: ProfileBootstrapFile[];
  directTools?: string[];
  /** Ordered fallback routes for this profile. Absent inherits `runtime.fallbacks`; `[]` disables fallback. */
  fallbacks?: FallbackTarget[];
}

export interface FailoverConfig {
  cooldownBaseSec: number; // 0 = no route cooldown (Retry-After is still honored)
  cooldownMaxSec: number; // 0 = uncapped exponential cooldown
}

export interface TurnRetryConfig {
  enabled: boolean;
  baseDelaySec: number; // 0 = no automatic retry timer
  maxDelaySec: number; // 0 = uncapped
  maxRetries: number; // 0 = unlimited
  maxAgeSec: number; // 0 = unlimited
}

export interface HealthAlertsConfig {
  enabled: boolean;
  failureThreshold: number; // 0 = detector off
  observingExpirySec?: number; // Forget failures that never reached the threshold after this long without another (default 21600); 0 = never
  notifyRecovery: boolean;
}

export type RunMilestone = { ts: number; phase: string; summary: string };

export interface ChildRunTelemetry {
  depth: number;
  surface?: ChildRunInfo["surface"];
  profile: string | null;
  provider?: string;
  thinkingLevel?: ThinkingLevel;
  /** The spawner explicitly pinned runner/provider/model: without a profile chain, never widen to runtime.fallbacks. */
  explicitRoutePin?: boolean;
  forked?: boolean;
  isOrchestrator: boolean;
  phase: string | null;
  progressNote: string | null;
  /** The latest plan reported via report_progress `steps`. */
  steps?: ChildProgressStep[];
  planTitle?: string;
  /** Every progress report in order, newest last; `subagents.maxMilestonesPerRun` bounds how many are kept. */
  milestones?: RunMilestone[];
  lastActivityAt: number;
  lastTool: string | null;
  parentUserId?: string; // User on the spawning turn, not the conversation's peer.
  parentAccountId?: string | null;
  originPrincipal?: Principal;
  wakeOnComplete?: boolean;
  turnRunId?: string;
  unconsumedParentMessages?: string[];
  unconsumedParentMessageAuthors?: (ControlAuthoritySnapshot | null)[];
  toolCap?: string[];
  guardTools?: string[];
  policyName?: string;
  spawnerPrincipal?: Principal & { isOwner: boolean };
  spawnerLane?: TurnLane;
  assignedPolicyName?: string;
  toolConstraints?: ToolAuthority[];
  parentToolCap?: string[];
  parentGuardTools?: string[];
  parentToolConstraints?: ToolAuthority[];
  /** Canonical reader audiences inherited from the spawning parent turn. */
  parentReaders?: readonly Audience[];
  /** Deterministic facts counted by the harness while the run executed (the TrustedReceipt). */
  harnessFacts?: WorkerHarnessFacts;
  /** Completion auditor flags at or above its confidence floor. */
  auditFlags?: WorkerAuditFlag[];
}

export const orchestratorResolutions = ["resolved", "dismissed", "retried"] as const;
export type OrchestratorResolution = typeof orchestratorResolutions[number];

interface ChildRunLedgerFields {
  resolution: OrchestratorResolution | null;
  resolutionNote: string | null;
  resolvedAt: number | null;
  wakeDelivered: boolean;
  lastRemindedAt: number | null;
  remindCount: number;
}

export type ChildRunRecord = ChildRunInfo & {
  telemetry?: ChildRunTelemetry; objectiveId?: string | null;
  /** Parallel assignments started by one `objectives` call share a group. */
  assignmentGroupId?: string; assignmentJoinMode?: AssignmentJoinMode; structuredReport?: StructuredReport;
} & Partial<ChildRunLedgerFields>;
export type LedgerEntry = ChildRunRecord & ChildRunLedgerFields;

// --- Objectives (goal lifecycle, separate from child_runs process lifecycle) ---
export const objectiveStatuses = ["open", "blocked", "achieved", "cancelled"] as const;
export type ObjectiveStatus = typeof objectiveStatuses[number];
const objectiveSources = ["orchestrator", "manual", "cron"] as const;
export type ObjectiveSource = typeof objectiveSources[number];
export const objectiveBlockerKinds = [
  "needs_user", "needs_third_party", "external_state", "missing_tool", "failed_attempt",
] as const satisfies readonly ObjectiveBlockerKind[];
export const objectiveCrossThreadScopes = ["off", "thread_only", "private_same_principal", "same_principal_all"] as const;
export type ObjectiveCrossThreadScope = typeof objectiveCrossThreadScopes[number];
/** Objective modes (config default and per-job). The legacy "always" value never had distinct behavior and is not accepted. */
export const cronObjectiveModes = ["on_failure", "off"] as const;
export type CronObjectiveMode = typeof cronObjectiveModes[number];

/** How a goal ended; `concluded` is an honest wrap-up short of the target (stored with status `achieved`). */
export const objectiveTerminalOutcomes = ["achieved", "concluded", "cancelled"] as const;
export type ObjectiveTerminalOutcome = typeof objectiveTerminalOutcomes[number];
/** When a parallel pass wakes Mouth: `all` once every run ended, `all_or_error` also as soon as one is blocked or fails, `any` on each. */
export const assignmentJoinModes = ["all", "any", "all_or_error"] as const;
export type AssignmentJoinMode = typeof assignmentJoinModes[number];
export const reportOutcomes = ["satisfied", "partial", "blocked", "failed"] as const;
/** A child's `report({ kind: "result" })`: evidence for Mouth, never a goal transition. */
export interface StructuredReport {
  outcome: typeof reportOutcomes[number];
  summary: string;
  evidence?: string[];
  artifacts?: string[];
  remaining?: string[];
  recommendedNextStep?: string;
  blocker?: string;
}

export type InboxKind = "run_ended" | "timer" | "watch_fired" | "cron_result" | "alert" | "stall" | "check_in" | "checkpoint";
/** One durable event Mouth owes a decision on. */
export interface InboxItem {
  id: number;
  conversationId: string;
  kind: InboxKind;
  /** Idempotency key: the same event is queued once. */
  eventKey: string;
  objectiveId: string | null;
  runId: string | null;
  payload: Record<string, unknown>;
  dueAt: number;
  claimedAt: number | null;
  doneAt: number | null;
  createdAt: number;
}

/** Frozen spawn-time authority. Always intersected with live policy before use; never a grant on its own. */
export type ObjectiveAuthorityCeiling = Pick<ChildRunTelemetry,
  "spawnerPrincipal" | "spawnerLane" | "assignedPolicyName" | "policyName" | "toolCap" | "guardTools" | "toolConstraints">;

/** A child's structured `report_outcome` declaration. */
export interface ObjectiveOutcomeDeclaration {
  outcome: ObjectiveJudgeOutcome;
  blockerKind?: ObjectiveBlockerKind;
  blockerSummary?: string;
  waitingOn?: string;
  unblockHint?: string;
}

export interface ObjectiveRecord {
  objectiveId: string;
  source: ObjectiveSource;
  cronJobId: string | null;
  cronJobInstanceId: string | null;
  /** Caller-chosen identity of what this tracks; unique among a conversation's active objectives. */
  dedupeKey: string | null;
  version: number;
  episode: number;
  title: string;
  objective: string;
  status: ObjectiveStatus;
  parkedAt: number | null;
  blockerKind: ObjectiveBlockerKind | null;
  blockerSummary: string | null;
  unblockHint: string | null;
  waitingOn: string | null;
  originConversationId: string;
  originMedium: string | null;
  originAccountId: string | null;
  originChannelId: string | null;
  originThreadId: string | null;
  originChatType: string;
  originPrincipal: Principal;
  authorityCeiling: ObjectiveAuthorityCeiling;
  latestRunId: string | null;
  autoAttemptCount: number;
  lastProgressAt: number;
  nextCheckAt: number | null;
  lastCheckedAt: number | null;
  lastOutreachAt: number | null;
  outreachCount: number;
  finalCheckinSentAt: number | null;
  createdAt: number;
  updatedAt: number;
  closedAt: number | null;
  /** The user's verbatim request, captured at creation and never rewritten. */
  originalRequest: string | null;
  deliverables: string[];
  /** What the user will not trade away, and what is out of bounds. */
  mustKeep: string[];
  nonGoals: string[];
  /** How often Mouth looks at work that is still running; null = no repeating check-in. */
  checkInEveryMs: number | null;
  /** Minimum effort: finishing earlier is questioned once per pass. */
  continueUntil: number | null;
  deadlineAt: number | null;
  /** Passes after the first, however they were started; parallel assignments of one call are one pass. */
  iterationCount: number;
  terminalOutcome: ObjectiveTerminalOutcome | null;
}

export interface ObjectiveNoteRecord {
  noteId: number;
  objectiveId: string;
  kind: string;
  author: string;
  authorAuthority: unknown;
  conversationId: string | null;
  runId: string | null;
  summary: string;
  detail: unknown;
  createdAt: number;
}

export interface ObjectiveConversationLink {
  objectiveId: string;
  conversationId: string;
  role: string;
  linkedAt: number;
}

export interface ObjectivesConfig {
  enabled: boolean;
  cron: { mode: CronObjectiveMode };
  wake: {
    crossThreadScope: ObjectiveCrossThreadScope;
    maxThreadItems: number; // 0 = unlimited
    maxCrossThreadItems: number; // 0 = unlimited
    maxObjectiveChars?: number; // 0 = unlimited
  };
  director: {
    maxNotesPerObjective: number; // 0 = all
    thinkingLevel?: ThinkingLevel; // retired and ignored: a wake runs at its session's own level
    maxIterations: number; // passes per goal; 0 = unlimited
    maxDecisionReminders: number; // in-turn reminders about goals left open with nothing running; 0 = off
    maxWaitSec: number; // longest wait timer; 0 = unlimited
    minCheckInSec: number; // soonest and most frequent check-in on running work; 0 = no floor
    charterContextTurns: number; // earlier user messages kept with a short request that starts a goal; 0 = the triggering message only
    charterShortRequestChars: number; // a request shorter than this is short; 0 = always keep the earlier messages
    stallBackoffSec: number; // first re-ask about an undecided goal, doubling (up to maxWaitSec, if set); 0 = never re-ask
  };
}

/** Observe / delta(Env) (v0.0.24). Every limit uses 0 = unlimited/off. */
export interface SignalsConfig {
  enabled: boolean;
  /** Store human message text on `message.received` signals; otherwise they are pointer-only. */
  storeText: boolean;
  /** Jobs whose routine skips should also produce cron.run signals. */
  skippedCronJobIds?: string[];
  retentionDays: number; // 0 = keep forever
  maxPayloadBytes: number; // 0 = unlimited
}

export type BuiltinSensorType = "http" | "tcp" | "command" | "script";
/** A sensor probe spec: owner-configured (`sensors.builtin`) or attached to a watch. */
export interface SensorSpec {
  type: BuiltinSensorType;
  /** World-state key; defaults to a stable key derived from the target. */
  key?: string;
  url?: string;
  /** HTTP statuses that count as `ok` (default 2xx/3xx). */
  okStatus?: number[];
  host?: string;
  port?: number;
  command?: string;
  script?: string;
  cwd?: string;
  intervalSec?: number;
  maxBackoffSec?: number; // 0 = uncapped
  timeoutMs?: number; // 0 = unlimited
}

export interface BuiltinSensorConfig extends SensorSpec {
  id: string;
  demand?: "always" | "on_watch";
  audience?: SignalAudience;
}

export interface ObserveConfig {
  signals: SignalsConfig;
  watches: { enabled: boolean; maxPerObjective: number; defaultTtlSec: number }; // 0 = unlimited / no expiry
  sensors: {
    enabled: boolean;
    defaultIntervalSec: number;
    defaultMaxBackoffSec: number; // 0 = uncapped
    defaultTimeoutMs: number; // 0 = unlimited
    builtin: BuiltinSensorConfig[];
  };
  gate: {
    enabled: boolean;
    /** Default false: an `open` decision is clamped to `note`. */
    allowOpen: boolean;
    minConfidence: number;
    timeoutMs: number; // 0 = unlimited
    maxCandidates: number; // 0 = unlimited
    cooldownSec: number; // 0 = off
  };
  situation: { enabled: boolean; maxItems: number; maxChars: number; surpriseWindowSec: number; minSurprise?: number }; // 0 = unlimited; minSurprise in [0, 1], default 0.5
}

export interface CustomModelConfig {
  id: string;
  name?: string;
  reasoning?: boolean;
  /** Maps Pi thinking levels to provider wire values; `null` disables a level. */
  thinkingLevelMap?: Partial<Record<ThinkingLevel, string | null>>;
  input?: Array<"text" | "image">;
  contextWindow?: number;
  maxTokens?: number;
  /** USD per million tokens. Pi's cache warmer refreshes only when these rates predict a saving; omitted = all zero = never. */
  cost?: { input: number; output: number; cacheRead: number; cacheWrite: number };
  /** Prompt-cache lifetime in seconds (> 0) per retention tier. Omitted = unknown, so `runtime.cacheWarming` never warms this model. */
  promptCache?: { short?: number; long?: number };
}

export interface CustomProviderConfig {
  baseUrl: string;
  api: "openai-responses" | "openai-completions" | "anthropic-messages" | "google-generative-ai";
  apiKey?: string;
  authHeader?: boolean;
  headers?: Record<string, string>;
  sessionHeader?: string | false;
  /** Opt in to uploading current-turn MP4 attachments to this Astra Responses route. */
  videoRead?: "server";
  /** Per-turn hosted video limits; `0` = unlimited/off. Defaults: 4 videos, 25 MiB total, 1h expiry, 45s upload, 2.5s delete. */
  videoReadLimits?: { maxVideos?: number; maxTotalBytes?: number; expirySeconds?: number; uploadTimeoutMs?: number; deleteTimeoutMs?: number };
  models: CustomModelConfig[];
}

export interface ClaudeCliConfig {
  command: string;
  model: string;
  permissionMode: string | null;
  idleTimeoutSec: number;
  configDir: string | null;
  extraArgs?: string[];
}

export interface CodexCliConfig {
  command: string;
  model: string;
  codexHome: string | null;
  approvalPolicy: string;
  sandboxMode: string;
  idleTimeoutSec?: number; // 0 = off
  configOverrides?: Record<string, unknown>;
}

export interface AgyCliConfig {
  command: string;
  model: string;
  dangerouslySkipPermissions: boolean;
  mode: string | null;
  sandbox: boolean;
  agent: string | null;
  settings: string | null; // inline JSON object or a path to a JSON file
  idleTimeoutSec: number; // 0 = off
  extraArgs?: string[];
}

export type AudienceIsolationMode = "off" | "strict";

export interface PermissionsConfig {
  mode: "autonomous";
  autoApproveRunnerPrompts: boolean;
  /**
   * Audience disclosure policy: `"off"` (default) treats authorized internal channels and DMs as one trusted node;
   * `"strict"` isolates private bootstrap, DMs, notes, signals, and history across audiences (recommended for external client nodes).
   */
  audienceIsolation?: AudienceIsolationMode;
  deny: string[];
  cron: {
    allowFrom: string[];
    allowCommandPayload: string[];
    manageAll: string[];
  };
  admin: string[];
}

export interface CronConfig {
  enabled: boolean;
  policyName?: string;
  pollIntervalMs: number;
  triggerTimeoutSec: number; // 0 = unlimited
  commandMaxOutputChars: number; // 0 = unlimited
  /** `skipIfScratchEmpty`: a snapshot older than this runs the turn normally (0 = no age limit). */
  scratchMaxAgeSec: number;
  /** `skipIfScratchEmpty`: a larger snapshot runs the turn normally (0 = unlimited). */
  scratchMaxBytes: number;
  /**
   * A scheduled agent turn (or heartbeat) that fails on a retryable provider outage before any effect barrier is held
   * and re-run in the same slot (paced by `core/outage.ts`) instead of settling as an error.
   */
  outageRetry: {
    enabled: boolean;
    maxRetries: number; // 0 = unlimited
    maxHoldSec: number; // 0 = unlimited
  };
  heartbeat: {
    enabled: boolean;
    policyName?: string;
    everySec: number;
    file: string;
    targetChannel: string | null;
    targetMedium: string | null;
    /** Skip the model turn when HEARTBEAT.md, open work, and sensor world state are unchanged since the last successful heartbeat. */
    skipUnchanged?: boolean;
    /** With `skipUnchanged`: still run at least this often, so recurring checks of unobserved state never stop (0 = never force). */
    skipUnchangedMaxSec?: number;
  };
}

export interface SubagentsConfig {
  enabled: boolean;
  notifyOnRestartInterrupt: boolean;
  maxConcurrent: number; // 0 = unlimited
  defaultBackend: BackendKind | null;
  defaultModel: string | null;
  maxDepth: number; // 0 = unlimited
  /**
   * Non-orchestrator workers may spawn their own sub-workers (`sessions_spawn`/`subagents`). Default false:
   * a worker is a leaf unless its profile lists `sessions_spawn` in `toolsAllow`.
   */
  allowWorkerSpawns?: boolean;
  /** `sessions_spawn` forks the parent conversation when `fork` is omitted (default false: workers start fresh). */
  workerForkDefault?: boolean;
  defaultWaitCheckInSec: number; // 0 = no timer
  /** Batch sibling completions into one parent wake within this window; 0 = same event-loop burst. */
  completionDebounceMs?: number;
  maxStatusHistory: number; // 0 = all
  historyDefaultLimit?: number; // 0 = all
  /** `sessions_history` bounds each entry's payload strings to this many serialized chars; 0 = unlimited. */
  historyMaxEntryChars?: number;
  listLimit?: number; // 0 = all
  maxMilestonesPerRun: number; // Newest progress reports kept per run; 0 = unlimited
  recentMilestones: number; // Of those, shown in lists and director wakes (inspect and status show all); 0 = all
  statusPreviewChars: number; // Default 2000 (short results show in full; longer ones point to wait/status). 0 = full
  labelMaxWords: number; // 0 = unlimited
  labelMaxChars: number; // 0 = unlimited
  wakePrompt?: string;
  /** CLI main turns may delegate via spawn_orchestrator (Mouth → Orchestrator). Default false: act directly. */
  cliOrchestration?: boolean;
  /** Deterministic worker supervision shown in the parent's live status (0 = off / unlimited, per field). */
  monitor: {
    pollStreakThreshold: number; // Consecutive polling/sleep calls before a [STALL] badge; 0 = off
    consecErrThreshold: number; // Consecutive failed tool calls before an [ERROR_LOOP] badge; 0 = off
    excerptChars: number; // Chars kept per error excerpt; 0 = unlimited
    alertParent: boolean; // true: a new badge also interrupts (or wakes) the parent; false: shown on status and dashboards only
  };
  evidence: { maxShellCommands: number; shellCommandChars: number; maxClassifiedChars: number }; // 0 = unlimited
  profiles: Record<string, SubagentProfileConfig>;
}

export interface PluginConfig {
  id: string;
  package: string;
  enabled?: boolean;
  /** `false` hides all of this plugin's agent capabilities; a string replaces the summary of its default one (`id` = plugin id). */
  capability?: false | string;
  config?: Record<string, unknown>;
}

export interface ApiConfig {
  enabled: boolean;
  host: string;
  port: number;
  socketPath: string | null;
  token: string;
  policyName?: string;
}

export type ToolPolicyConfig = ControlBundleToolPolicy;
export type ToolAccessRule = ControlBundleAccessRule;

export interface OodaConfig {
  controlBundle?: { file: string; publicKeyPem?: string; requireSignature?: boolean; required?: boolean; workspaceId?: string; profileId?: string };
  identities?: { files?: string[]; owner?: string[] };
  /** Explicit owner delivery target (health alerts, owner notices, owner-routed objectives); else the verified owner DM. */
  ownerDelivery?: { medium: string; channelId: string; accountId?: string; threadId?: string };
  toolPolicies?: Record<string, ToolPolicyConfig>;
  toolAccess?: ToolAccessRule[];
  surfaceCeilings?: ControlBundleSurfaceCeiling[];
  config: {
    hotReload: boolean;
    reloadDebounceMs: number;
  };
  agent: {
    id: string;
    name: string;
    workspace: string;
    stateDir: string;
    skillsDirs: string[];
    systemPrompt: string;
    bootstrapFiles: Array<{ path: string; privateOnly?: boolean; lanes?: TurnLane[] }>;
    fleetPromptUrl: string | null;
    timezone: string;
  };
  runtime: {
    backend: BackendKind;
    provider: string;
    model: string;
    thinkingLevel: ThinkingLevel;
    responder: null;
    contextStrategy: ContextStrategy;
    contextStrategyByLane?: Partial<Record<TurnLane, ContextStrategy>>;
    recentEventLimit: number;
    maxRetainedImages: number; // Images kept after an eviction batch; 0 = unlimited
    maxWarmImages: number; // Live images tolerated while the prompt cache is warm before one batch eviction; 0 = unlimited
    /** Per-lane thinking override; unset heartbeat/cron lanes default to "low". */
    thinkingLevelByLane?: Partial<Record<TurnLane, ThinkingLevel>>;
    timeoutSec: number; // 0 = unlimited
    streamFirstTokenTimeoutSec: number; // Model request start to its first content; 0 = unlimited
    streamIdleTimeoutSec: number; // Silence once content is streaming; 0 = off
    streamStallMaxRetries: number; // Fresh-session retries after a stream idle stall; 0 = off
    streamStallRetryDelayMs: number; // Linear backoff base (delay * retry); 0 = immediate
    streamDegeneracyMaxWhitespaceChars: number; // Consecutive streamed whitespace units before a stall retry; 0 = off
    streamMaxResponseChars: number; // Streamed text+toolcall chars per assistant response before a stall retry; 0 = off
    maxToolErrorChars: number; // Collapse longer tool errors / argument errors to a head+tail preview; 0 = unlimited
    persistWakeContext: boolean; // Keep each turn's wake context in the native branch for a stable prompt-cache prefix
    shutdownTimeoutMs: number; // 0 = unlimited
    foreignContext: { maxChars: number; maxExcerptChars: number; maxLabelChars: number }; // 0 = unlimited
    codemode: CodemodeConfig & { spillRetentionSec?: number }; // 0 = keep indefinitely
    compaction?: CompactionConfig;
    /** Pi provider cache warming; "off" never spends a request just to keep a cache warm. */
    cacheWarming?: "off" | "streaming" | "idle";
    toolResultPruning?: ToolResultPruningConfig;
    toolWhisperer: ToolWhispererConfig;
    providers: Record<string, CustomProviderConfig>;
    /** Ordered global fallback routes tried after the primary; `[]` = no fallback. */
    fallbacks: FallbackTarget[];
    failover: FailoverConfig;
    turnRetry: TurnRetryConfig;
    deliveryRetry: { baseDelaySec: number; maxDelaySec: number; maxAttempts: number; maxAgeSec: number };
    interruptedTurns: { enabled: boolean; maxInterruptClaims: number; resumeEffectfulPi: boolean };
    mediumStart: { baseDelaySec: number; maxDelaySec: number };
    healthAlerts: HealthAlertsConfig;
    claudeCli: ClaudeCliConfig;
    codexCli: CodexCliConfig;
    agyCli: AgyCliConfig;
  };
  prompt: {
    style?: string;
    modelStyles?: Array<{ match: string; text: string }>;
    capabilities?: boolean; // default true; false omits <capabilities>
    fleetFetchTimeoutMs: number; // 0 = unlimited
    fleetCacheTtlMs: number; // 0 = no freshness window
    fleetErrorBackoffMs: number; // 0 = no backoff
  };
  tools: {
    processRetentionChars: number;
    processRunTimeoutSec: number;
    processLogTailChars: number;
    webFetchMaxChars: number;
    webFetchTimeoutSec: number;
    webFetchMaxDownloadBytes?: number; // 0 = unlimited
    killGraceMs: number;
    webSearchDefaultCount: number;
    webSearchMaxCount: number;
    webSearchTimeoutSec?: number; // 0 = unlimited
    readFileMaxChars?: number; // 0 = unlimited
    readFileMaxBytes?: number; // 0 = unlimited
    maxExitedProcesses?: number; // finished background processes kept for wait/log/list; 0 = unlimited
    readFileMaxImageBytes?: number; // 0 = unlimited
    /** Inline `data:<mime>;base64,` payloads at least this long are spilled out of tool text; 0 = unlimited. */
    inlineBase64MaxChars?: number;
    /** Env vars removed from every child shell (`process`, cron commands, sensors, probes); `[]` passes all through. */
    childEnvStrip: string[];
  };
  plugins: PluginConfig[];
  permissions: PermissionsConfig;
  cron: CronConfig;
  subagents: SubagentsConfig;
  api: ApiConfig;
  service: {
    label: string;
    logLevel?: "debug" | "info" | "warn" | "error";
    logMaxBytes: number; // 0 = off
  };
  update: {
    healthTimeoutSec: number; // 0 = unlimited
    keepReleases: number; // 0 = keep all
    /** Pre-update database backups to keep (`0` = follow `keepReleases`; unset = 1, or all when `keepReleases` is 0). */
    keepDbBackups?: number;
  };
  objectives: ObjectivesConfig;
  signals: ObserveConfig["signals"];
  watches: ObserveConfig["watches"];
  sensors: ObserveConfig["sensors"];
  gate: ObserveConfig["gate"];
  situation: ObserveConfig["situation"];
  completionGate: CompletionGateConfig;
  storage: StorageConfig;
}

/** Configurable SQLite retention/pruning (0 = keep forever / off / unlimited). Pruned sessions are archived; freed SQLite pages are reused in-place. */
export interface StorageConfig {
  /** Days to retain `pi_entries` and `events` for completed ephemeral (`subagent`, `cron`, `heartbeat`) sessions before archiving; `0` = keep forever. */
  ephemeralSessionRetentionDays: number;
  /** Days to retain `pi_entries` and `events` for interactive (`user`, `cli`, `api`) sessions before archiving (next message opens a fresh session); `0` = keep forever. */
  sessionRetentionDays: number;
  /** Days to retain terminal `cron_runs` rows and handled director `inbox` rows; `0` = keep forever. */
  cronRunsRetentionDays: number;
  /** Skipped runs only. Zero inherits cronRunsRetentionDays. */
  skippedCronRunsRetentionDays: number;
  /** Age and total size limits for web_fetch downloads. Zero disables each limit independently. */
  downloadsRetentionDays: number;
  downloadsMaxBytes: number;
  /** Protect recent downloads from size-based eviction. Zero disables the grace period. */
  downloadsMinAgeSec: number;
  /** Minimum seconds between automatic retention sweeps; `0` = disable automatic sweeping. */
  pruneIntervalSec: number;
  /** Maximum sessions pruned per sweep (`0` = unlimited). */
  maxSessionsPerSweep: number;
  /**
   * Characters of a Pi tool result's text kept in its `tool_result` event (`0` = unlimited). The full result
   * stays in `pi_entries`; the event keeps metadata plus this preview.
   */
  toolResultEventMaxChars: number;
  /** Characters of a `tool_result` event indexed for search (`searchable_text` / `events_fts`); `0` = unlimited. */
  toolResultSearchMaxChars: number;
  /** Free pages a retention sweep that deleted rows returns to the OS via `PRAGMA incremental_vacuum` (`0` = off). */
  incrementalVacuumPages: number;
}

/** Turn completion gate (`ooda.turnCompletionGate.v1`): one d1 check when a work turn wants to end. */
export interface CompletionGateConfig {
  enabled: boolean;
  /** Lanes whose turns are gated (any TurnLane may opt in). */
  lanes: TurnLane[];
  /** Turns with fewer top-level tool calls are plain chat and skip the gate (`0` = check every turn). */
  minToolCalls: number;
  /** Calibrated probability threshold for not-achieved, gave-up-early, unverified-claim, and external-blocker. */
  minConfidence: number;
  /** Continuations per turn (`0` = unlimited; a bounce that runs no new tool calls always releases). */
  maxBounces: number;
  /** Deadline for each gate call (`0` = unlimited). */
  timeoutMs: number;
}

export const cronScheduleKinds = ["cron", "every", "at"] as const;
export const cronPayloadKinds = ["agentTurn", "command", "heartbeat"] as const;
export const cronDeliveryModes = ["none", "announce"] as const;
export const cronTriggerErrorModes = ["fail_open", "fail_closed"] as const;
export type CronScheduleKind = typeof cronScheduleKinds[number];
export type CronPayloadKind = typeof cronPayloadKinds[number];
export type CronDeliveryMode = typeof cronDeliveryModes[number];
export type CronTriggerErrorMode = typeof cronTriggerErrorModes[number];

export interface CronJobSpec {
  id?: string;
  name: string;
  enabled?: boolean;
  scheduleKind: CronScheduleKind;
  scheduleExpr: string;
  timezone?: string;
  payloadKind: CronPayloadKind;
  payloadText: string;
  skipIfScratchEmpty?: boolean;
  triggerScript?: string | null;
  triggerOnError?: CronTriggerErrorMode;
  triggerState?: Record<string, unknown> | null;
  timeoutSec?: number | null; // 0 = unlimited.
  /** Command payloads only: stop a command that prints nothing for this long. 0 or absent = no limit. */
  noOutputTimeoutSec?: number | null;
  /** Command payloads only: keep this many trailing output bytes. 0 = unlimited; absent uses `cron.commandMaxOutputChars`. */
  outputMaxBytes?: number | null;
  sessionTarget?: string;
  deliveryMode?: CronDeliveryMode;
  deliveryMedium?: string | null;
  deliveryChannel?: string | null;
  deliveryThreadTs?: string | null;
  runner?: string | null;
  model?: string | null;
  /** Pi provider override for this job; null/absent uses the runtime provider. */
  provider?: string | null;
  /** Ordered fallback routes. Absent inherits `runtime.fallbacks`; `[]` disables fallback. */
  fallbacks?: FallbackTarget[];
  thinking?: ThinkingLevel | null;
  createdBy?: string | null;
  ownerPluginId?: string | null;
}

export interface CronJobRecord extends CronJobSpec {
  id: string;
  enabled: boolean;
  timezone: string;
  sessionTarget: string;
  deliveryMode: CronDeliveryMode;
  deliveryMedium: string | null;
  deliveryChannel: string | null;
  deliveryThreadTs: string | null;
  runner: string | null;
  model: string | null;
  thinking: ThinkingLevel | null;
  createdBy: string | null;
  ownerPluginId: string | null;
  /** Opt-in authority, bound to this job's incarnation. An empty cap is not legacy. */
  policyName?: string;
  toolCap?: string[];
  guardTools?: string[];
  creatorPrincipal?: ToolAuthority & { constraints?: ToolAuthority[] };
  createdAt: number;
  updatedAt: number;
  lastRunAt: number | null;
  nextRunAt: number | null;
  lastStatus: string | null;
  lastError: string | null;
  /** Per-job objective override; absent inherits `objectives.cron.mode`. */
  objectiveMode?: CronObjectiveMode;
  /** Computed (never stored): an enabled one-shot `at` job whose slot was consumed and that has run. */
  spent?: boolean;
}

export type CronJob = CronJobRecord;

export interface CronRunRecord {
  id: string;
  jobId: string;
  startedAt: number;
  endedAt: number | null;
  status: "running" | "ok" | "error" | "skipped" | "interrupted";
  summary: string | null;
  error: string | null;
  sessionId: string | null;
}
