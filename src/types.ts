import type { ChildRunInfo, ContextStrategy, RunnerTurnRequest as SdkRunnerTurnRequest, TurnLane } from "@unblocklabs/ooda-sdk";
export type { OodaTool as HarnessTool, Principal, SessionRecord, ThinkingLevel, ToolCallContext, ToolExecutionResult, ToolContentItem, InboundImage, TurnEvent, RunnerTurnResult as TurnResult } from "@unblocklabs/ooda-sdk";
import type { ThinkingLevel } from "@unblocklabs/ooda-sdk";

export type BackendKind = string;

export interface CodemodeConfig {
  mode: "off" | "on" | "only";
  inlineBudget: number; // 0 = unlimited
  maxWorkers: number; // 0 = Pi default
  maxOutputTokens: number; // 0 = unlimited
  models: boolean;
  directTools?: string[];
}

export type RunnerTurnRequest = SdkRunnerTurnRequest & {
  codemodeOverride?: Partial<CodemodeConfig>;
  codemodeScope?: string;
};

export type MainRole = "full" | "mouth" | "mouth+recall";

export interface SubagentProfileConfig {
  runner?: BackendKind;
  provider?: string;
  model?: string;
  thinkingLevel?: ThinkingLevel;
  codemode?: Partial<CodemodeConfig>;
  toolsAllow?: string[];
  toolsDeny?: string[];
  timeoutSec?: number; // 0 = unlimited
  systemPrompt?: string;
  directTools?: string[];
}

export interface ChildRunTelemetry {
  depth: number;
  profile: string | null;
  isOrchestrator: boolean;
  phase: string | null;
  progressNote: string | null;
  lastActivityAt: number;
  lastTool: string | null;
}

export type ChildRunRecord = ChildRunInfo & { telemetry?: ChildRunTelemetry };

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
  pollIntervalMs: number;
  triggerTimeoutSec?: number; // Default 60; 0 = unlimited.
  heartbeat: {
    enabled: boolean;
    everySec: number;
    file: string;
    targetChannel: string | null;
    targetMedium: string | null;
  };
}

export interface SubagentsConfig {
  enabled: boolean;
  maxConcurrent: number; // 0 = unlimited
  defaultBackend: BackendKind | null;
  defaultModel: string | null;
  maxDepth: number; // 0 = unlimited
  defaultWaitCheckInSec: number; // 0 = no timer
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
}

export interface OodaConfig {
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
    mainRole: MainRole;
    mouthTools: string[];
    recallTools: string[];
    responder: null;
    contextStrategy: ContextStrategy;
    contextStrategyByLane?: Partial<Record<TurnLane, ContextStrategy>>;
    recentEventLimit: number;
    timeoutSec: number; // 0 = unlimited
    codemode: CodemodeConfig;
    providers: Record<string, CustomProviderConfig>;
    claudeCli: ClaudeCliConfig;
    codexCli: CodexCliConfig;
  };
  tools: {
    processRetentionChars: number;
    webSearchDefaultCount: number;
    webSearchMaxCount: number;
  };
  plugins: PluginConfig[];
  permissions: PermissionsConfig;
  cron: CronConfig;
  subagents: SubagentsConfig;
  api: ApiConfig;
}

export type CronScheduleKind = "cron" | "every" | "at";
export type CronPayloadKind = "agentTurn" | "command" | "heartbeat";
export type CronDeliveryMode = "none" | "announce";

export interface CronJobSpec {
  id?: string;
  name: string;
  enabled?: boolean;
  scheduleKind: "cron" | "every" | "at";
  scheduleExpr: string;
  timezone?: string;
  payloadKind: "agentTurn" | "command" | "heartbeat";
  payloadText: string;
  triggerScript?: string | null;
  triggerState?: Record<string, unknown> | null;
  timeoutSec?: number | null; // 0 = unlimited.
  sessionTarget?: string;
  deliveryMode?: "none" | "announce";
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
