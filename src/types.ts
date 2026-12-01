import type { TSchema } from "typebox";

export type BackendKind = "pi" | "claude-cli" | "codex-cli";

export type ThinkingLevel = "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max";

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
  permissionMode: string;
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

export type SlackReplyToMode = "all" | "first" | "off";
export type SlackChatType = "direct" | "channel" | "group";

export interface SlackChannelRule {
  enabled?: boolean;
  requireMention?: boolean;
  allowFrom?: string[];
  allowBots?: boolean;
  replyToMode?: SlackReplyToMode;
  /** Legacy opt-out when no more specific reply mode is configured. */
  replyInThreads?: boolean;
}

export interface SlackConfig {
  enabled: boolean;
  appToken: string;
  botToken: string;
  dmPolicy: "open" | "allowlist" | "disabled";
  groupPolicy: "open" | "allowlist" | "disabled";
  allowFrom: string[];
  channels: Record<string, SlackChannelRule>;
  replyToMode: SlackReplyToMode;
  replyToModeByChatType?: Partial<Record<SlackChatType, SlackReplyToMode>>;
  replyInThreads?: boolean;
  ackReaction: string | null;
  formatMrkdwn: boolean;
  queueMode: "steer" | "followup";
  allowBots: boolean;
  labelSenders: boolean;
  streamEdits: boolean;
  streamThrottleMs: number;
  progressCards: boolean;
  subagentCards: boolean;
  turnPresenceSec: number;
  downloadsDir: string;
}

export interface PermissionsConfig {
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
  heartbeat: {
    enabled: boolean;
    everySec: number;
    file: string;
    targetChannel: string | null;
  };
}

export interface SubagentsConfig {
  enabled: boolean;
  maxConcurrent: number; // 0 = unlimited
  defaultBackend: BackendKind | null;
  defaultModel: string | null;
}

export interface BrowserProfileConfig {
  userDataDir?: string | null;
  cdpPort?: number | null;
  cdpUrl?: string | null;
}

export interface BrowserConfig {
  enabled: boolean;
  mode: "managed-main" | "attach";
  defaultProfile: string;
  executablePath: string | null;
  headless: boolean;
  profiles: Record<string, BrowserProfileConfig>;
}

export interface MemoryConfig {
  enabled: boolean;
  autoRecall: boolean;
  autoRecallMaxResults: number;
  includeCorpora: string[];
  includeChannelScopes: string[];
  workspaceFiles: string[];
  indexSessions: boolean;
}

export interface McpServerConfig {
  enabled?: boolean;
  transport: "stdio" | "http";
  command?: string;
  args?: string[];
  env?: Record<string, string>;
  url?: string;
  headers?: Record<string, string>;
}

export interface McpConfig {
  servers: Record<string, McpServerConfig>;
}

export interface OtelConfig {
  enabled: boolean;
  endpoint: string;
  serviceName: string;
  headers: Record<string, string>;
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
    sessionsDir: string;
    skillsDirs: string[];
    systemPrompt: string;
    bootstrapFiles: Array<{ path: string; privateOnly?: boolean }>;
    fleetPromptUrl: string | null;
    timezone: string;
  };
  runtime: {
    backend: BackendKind;
    provider: string;
    model: string;
    thinkingLevel: ThinkingLevel;
    timeoutSec: number; // 0 = unlimited
    providers: Record<string, CustomProviderConfig>;
    claudeCli: ClaudeCliConfig;
    codexCli: CodexCliConfig;
  };
  slack: SlackConfig;
  permissions: PermissionsConfig;
  cron: CronConfig;
  subagents: SubagentsConfig;
  browser: BrowserConfig;
  memory: MemoryConfig;
  mcp: McpConfig;
  otel: OtelConfig;
  api: ApiConfig;
}

export interface Principal {
  channel: "slack" | "cron" | "subagent" | "api" | "cli" | "heartbeat";
  userId?: string;
  userName?: string;
  channelId?: string;
  threadTs?: string;
  chatType?: SlackChatType | "internal" | "cli";
}

export interface ToolCallContext {
  sessionId: string;
  conversationKey: string;
  runId: string;
  principal: Principal;
  workspace: string;
  signal?: AbortSignal;
}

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

export interface HarnessTool {
  name: string;
  label: string;
  description: string;
  parameters: TSchema;
  execute(
    params: Record<string, unknown>,
    ctx: ToolCallContext,
  ): Promise<ToolExecutionResult>;
}

export interface InboundImage {
  data: string; // base64
  mimeType: string;
}

export interface TurnRequest {
  sessionId: string;
  conversationKey: string;
  runId: string;
  prompt: string;
  images?: InboundImage[];
  principal: Principal;
  backend?: BackendKind;
  provider?: string;
  model?: string;
  thinkingLevel?: ThinkingLevel;
  systemPromptOverride?: string;
  prependContext?: string;
  signal?: AbortSignal;
  onEvent?: (event: TurnEvent) => void;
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

export interface TurnResult {
  runId: string;
  sessionId: string;
  text: string;
  backend: BackendKind;
  model: string;
  durationMs: number;
  aborted?: boolean;
  usage?: {
    inputTokens?: number;
    outputTokens?: number;
    cacheReadTokens?: number;
    cacheWriteTokens?: number;
  };
  nativeSessionId?: string;
}

export interface TurnRunner {
  readonly kind: BackendKind;
  runTurn(req: TurnRequest): Promise<TurnResult>;
  steer(sessionId: string, text: string): Promise<boolean>;
  abort(sessionId: string): Promise<boolean>;
  dispose(): Promise<void>;
}

export interface SessionRecord {
  sessionId: string;
  conversationKey: string;
  sessionFile: string;
  backend: BackendKind;
  nativeSessionId: string | null;
  parentSessionId: string | null;
  channel: string;
  channelId: string | null;
  threadTs: string | null;
  chatType: string;
  title: string | null;
  createdAt: number;
  updatedAt: number;
}

export type CronScheduleKind = "cron" | "every" | "at";
export type CronPayloadKind = "agentTurn" | "command" | "heartbeat";
export type CronDeliveryMode = "none" | "announce";

export interface CronJob {
  id: string;
  name: string;
  enabled: boolean;
  scheduleKind: CronScheduleKind;
  scheduleExpr: string; // cron expr | interval seconds | ISO timestamp
  timezone: string;
  payloadKind: CronPayloadKind;
  payloadText: string; // prompt for agentTurn, shell cmd for command
  sessionTarget: "isolated" | "main" | string;
  deliveryMode: CronDeliveryMode;
  deliveryChannel: string | null;
  deliveryThreadTs: string | null;
  backend: BackendKind | null;
  model: string | null;
  createdBy: string | null;
  createdAt: number;
  updatedAt: number;
  lastRunAt: number | null;
  nextRunAt: number | null;
  lastStatus: string | null;
  lastError: string | null;
}

export interface CronRunRecord {
  id: string;
  jobId: string;
  startedAt: number;
  endedAt: number | null;
  status: "running" | "ok" | "error" | "skipped";
  summary: string | null;
  error: string | null;
  sessionId: string | null;
}

export interface ChildRunRecord {
  runId: string;
  childSessionId: string;
  parentSessionId: string;
  label: string;
  task: string;
  backend: BackendKind;
  model: string | null;
  status: "running" | "completed" | "failed" | "killed";
  slackChannel: string | null;
  slackThreadTs: string | null;
  slackCardTs: string | null;
  startedAt: number;
  endedAt: number | null;
  resultText: string | null;
  error: string | null;
}
