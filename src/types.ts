import type { ChildRunInfo, ContextStrategy, Principal, RunnerTurnRequest as SdkRunnerTurnRequest, ThinkingLevel, TurnLane } from "@unblocklabs/ooda-sdk";
import type { ToolAuthority } from "./tool-policy.ts";
import type { ControlAuthoritySnapshot } from "./subagents/tool-authority.ts";
export type { OodaTool as HarnessTool, Principal, SessionRecord, ThinkingLevel, ToolCallContext, ToolExecutionResult, ToolContentItem, InboundImage, TurnEvent, RunnerTurnResult as TurnResult } from "@unblocklabs/ooda-sdk";

export type BackendKind = string;

export interface CodemodeConfig {
  mode: "off" | "on" | "only";
  inlineBudget: number; // 0 = unlimited
  maxWorkers: number; // 0 = Pi default
  maxOutputTokens: number; // 0 = unlimited
  maxResultChars?: number; // 0 = do not compact script output
  defaultTimeoutMs?: number; // 0 = no script deadline
  maxTimeoutMs?: number; // 0 = unlimited
  models: boolean;
  directTools?: string[];
}

export type RunnerTurnRequest = SdkRunnerTurnRequest & {
  codemodeOverride?: Partial<CodemodeConfig>;
  codemodeScope?: string;
};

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
}

export interface ChildRunTelemetry {
  depth: number;
  profile: string | null;
  provider?: string;
  thinkingLevel?: ThinkingLevel;
  forked?: boolean;
  isOrchestrator: boolean;
  phase: string | null;
  progressNote: string | null;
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

export type ChildRunRecord = ChildRunInfo & { telemetry?: ChildRunTelemetry } & Partial<ChildRunLedgerFields>;
export type LedgerEntry = ChildRunRecord & ChildRunLedgerFields;

export interface CustomModelConfig {
  id: string;
  name?: string;
  reasoning?: boolean;
  input?: Array<"text" | "image">;
  contextWindow?: number;
  maxTokens?: number;
  cost?: { input: number; output: number; cacheRead: number; cacheWrite: number };
}

export interface CustomProviderConfig {
  baseUrl: string;
  api: "openai-responses" | "openai-completions" | "anthropic-messages" | "google-generative-ai";
  apiKey?: string;
  authHeader?: boolean;
  headers?: Record<string, string>;
  sessionHeader?: string | false;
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

export interface PermissionsConfig {
  mode: "autonomous";
  autoApproveRunnerPrompts: boolean;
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
  heartbeat: {
    enabled: boolean;
    policyName?: string;
    everySec: number;
    file: string;
    targetChannel: string | null;
    targetMedium: string | null;
  };
}

export interface SubagentsConfig {
  enabled: boolean;
  notifyOnRestartInterrupt: boolean;
  maxConcurrent: number; // 0 = unlimited
  defaultBackend: BackendKind | null;
  defaultModel: string | null;
  maxDepth: number; // 0 = unlimited
  defaultWaitCheckInSec: number; // 0 = no timer
  maxStatusHistory: number; // 0 = all
  historyDefaultLimit?: number; // 0 = all
  listLimit?: number; // 0 = all
  statusPreviewChars: number; // 0 = full
  labelMaxWords: number; // 0 = unlimited
  labelMaxChars: number; // 0 = unlimited
  wakePrompt?: string;
  ledger: {
    enabled: boolean;
    sweepIntervalSec: number; // 0 = no periodic timer
    staleRunningSec: number; // 0 = no stale-running reminders
    remindCooldownSec: number; // 0 = remind once only
    maxRemindersPerRun: number; // 0 = unlimited
  };
  profiles: Record<string, SubagentProfileConfig>;
}

export interface PluginConfig {
  id: string;
  package: string;
  enabled?: boolean;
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

export interface ToolPolicyConfig {
  allow: string[];
  deny?: string[];
  guard?: string[];
  allowUnenforcedRunners?: boolean;
}

export interface ToolAccessRule {
  who?: string[];
  where?: string[];
  policy: string;
}

export interface OodaConfig {
  controlBundle?: { file: string; publicKeyPem?: string; requireSignature?: boolean; required?: boolean; workspaceId?: string; profileId?: string };
  identities?: { files?: string[]; owner?: string[] };
  toolPolicies?: Record<string, ToolPolicyConfig>;
  toolAccess?: ToolAccessRule[];
  surfaceCeilings?: Array<{ where: string[]; policy: string }>;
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
    maxRetainedImages: number; // 0 = unlimited
    timeoutSec: number; // 0 = unlimited
    streamIdleTimeoutSec: number; // 0 = off
    streamStallMaxRetries: number; // Fresh-session retries after a stream idle stall; 0 = off
    streamStallRetryDelayMs: number; // Linear backoff base (delay * retry); 0 = immediate
    streamDegeneracyMaxWhitespaceChars: number; // Consecutive streamed whitespace units before a stall retry; 0 = off
    maxToolErrorChars: number; // Collapse longer tool errors / argument errors to a head+tail preview; 0 = unlimited
    persistWakeContext: boolean; // Keep each turn's wake context in the native branch for a stable prompt-cache prefix
    shutdownTimeoutMs: number; // 0 = unlimited
    foreignContext: { maxChars: number; maxExcerptChars: number; maxLabelChars: number }; // 0 = unlimited
    codemode: CodemodeConfig & { spillRetentionSec?: number }; // 0 = keep indefinitely
    providers: Record<string, CustomProviderConfig>;
    claudeCli: ClaudeCliConfig;
    codexCli: CodexCliConfig;
  };
  prompt: {
    style?: string;
    modelStyles?: Array<{ match: string; text: string }>;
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
    readFileMaxImageBytes?: number; // 0 = unlimited
  };
  plugins: PluginConfig[];
  permissions: PermissionsConfig;
  cron: CronConfig;
  subagents: SubagentsConfig;
  api: ApiConfig;
  service: {
    label: string;
    logMaxBytes: number; // 0 = off
  };
  update: {
    healthTimeoutSec: number; // 0 = unlimited
    keepReleases: number; // 0 = keep all
  };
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
  triggerScript?: string | null;
  triggerOnError?: CronTriggerErrorMode;
  triggerState?: Record<string, unknown> | null;
  timeoutSec?: number | null; // 0 = unlimited.
  sessionTarget?: string;
  deliveryMode?: CronDeliveryMode;
  deliveryMedium?: string | null;
  deliveryChannel?: string | null;
  deliveryThreadTs?: string | null;
  runner?: string | null;
  model?: string | null;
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
