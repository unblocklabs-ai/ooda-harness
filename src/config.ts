import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { Type } from "typebox";
import { Check } from "typebox/value";
import type { OodaConfig, Principal } from "./types.ts";

export function expandHome(input: string): string {
  if (!input) return input;
  if (input === "~") return os.homedir();
  if (input.startsWith("~/")) return path.join(os.homedir(), input.slice(2));
  return input;
}

function interpolateEnv(value: unknown): unknown {
  if (typeof value === "string") {
    return value.replace(/\$\{([A-Za-z0-9_]+)\}/g, (_m, key: string) => process.env[key] ?? "");
  }
  if (Array.isArray(value)) {
    return value.map((item) => interpolateEnv(item));
  }
  if (value && typeof value === "object") {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, interpolateEnv(item)]));
  }
  return value;
}

function deepMerge<T>(base: T, override: unknown): T {
  if (!override || typeof override !== "object" || Array.isArray(override)) {
    return (override === undefined ? base : override) as T;
  }
  if (!base || typeof base !== "object" || Array.isArray(base)) {
    return override as T;
  }
  const result: Record<string, unknown> = { ...(base as Record<string, unknown>) };
  for (const [k, v] of Object.entries(override as Record<string, unknown>)) {
    if (v === undefined || k === "__proto__") continue;
    const prev = Object.hasOwn(result, k) ? result[k] : undefined;
    if (
      prev &&
      typeof prev === "object" &&
      !Array.isArray(prev) &&
      v &&
      typeof v === "object" &&
      !Array.isArray(v)
    ) {
      result[k] = deepMerge(prev, v);
    } else {
      result[k] = v;
    }
  }
  return result as T;
}

export function defaultConfig(): OodaConfig {
  return {
    config: { hotReload: true, reloadDebounceMs: 250 },
    agent: {
      id: "ooda",
      name: "OODA",
      workspace: "~/.ooda/workspace",
      stateDir: "~/.ooda/state",
      sessionsDir: "~/.ooda/sessions",
      skillsDirs: ["~/.ooda/workspace/skills"],
      systemPrompt:
        "You are a capable, autonomous team agent running on ooda-harness. Be direct, thorough, and verify your work.",
      bootstrapFiles: [{ path: "SOUL.md" }, { path: "AGENTS.md" }, { path: "TOOLS.md" }, { path: "USER.md", privateOnly: true }],
      fleetPromptUrl: null,
      timezone: Intl.DateTimeFormat().resolvedOptions().timeZone || "America/New_York",
    },
    runtime: {
      backend: "pi",
      provider: "codex-lb",
      model: "gpt-6.2-sol",
      thinkingLevel: "high",
      timeoutSec: 0,
      providers: {
        "codex-lb": {
          baseUrl: process.env.CODEX_LB_BASE_URL || "http://192.168.1.27:2455/backend-api/codex",
          api: "openai-responses",
          apiKey: "${CODEX_LB_API_KEY}",
          authHeader: true,
          models: [
            {
              id: "gpt-6.2-sol",
              name: "GPT-6.2 Sol",
              reasoning: true,
              input: ["text", "image"],
              contextWindow: 500_000,
              maxTokens: 500_000,
            },
          ],
        },
      },
      claudeCli: {
        command: "claude",
        model: "claude-opus-5-5",
        permissionMode: "default",
        idleTimeoutSec: 600,
        configDir: null,
      },
      codexCli: {
        command: "codex",
        model: "gpt-6.2-sol",
        codexHome: null,
        approvalPolicy: "never",
        sandboxMode: "danger-full-access",
      },
    },
    slack: {
      enabled: false,
      appToken: "${SLACK_APP_TOKEN}",
      botToken: "${SLACK_BOT_TOKEN}",
      dmPolicy: "open",
      groupPolicy: "open",
      allowFrom: ["*"],
      channels: {},
      replyToMode: "all",
      ackReaction: "eyes",
      formatMrkdwn: true,
      queueMode: "steer",
      allowBots: false,
      labelSenders: true,
      streamEdits: true,
      streamThrottleMs: 800,
      progressCards: true,
      subagentCards: true,
      turnPresenceSec: 45,
      downloadsDir: "~/.ooda/downloads",
    },
    permissions: {
      cron: {
        allowFrom: ["*"],
        allowCommandPayload: ["*"],
        manageAll: ["*"],
      },
      admin: [],
    },
    cron: {
      enabled: true,
      pollIntervalMs: 5000,
      heartbeat: {
        enabled: true,
        everySec: 1800,
        file: "HEARTBEAT.md",
        targetChannel: null,
      },
    },
    subagents: {
      enabled: true,
      maxConcurrent: 0,
      defaultBackend: null,
      defaultModel: null,
    },
    browser: {
      enabled: true,
      mode: "managed-main",
      defaultProfile: "main",
      executablePath: null,
      headless: false,
      profiles: {
        main: {
          userDataDir: "~/.ooda/chrome-profile",
          cdpPort: 18800,
          cdpUrl: null,
        },
      },
    },
    memory: {
      enabled: true,
      autoRecall: true,
      autoRecallMaxResults: 5,
      includeCorpora: ["memory", "knowledge", "sessions"],
      includeChannelScopes: ["workspace", "channel", "direct", "group"],
      workspaceFiles: ["MEMORY.md", "memory/**/*.md"],
      indexSessions: true,
    },
    mcp: {
      servers: {},
    },
    otel: {
      enabled: false,
      endpoint: "http://192.168.1.27:4318",
      serviceName: "ooda-harness",
      headers: {},
    },
    api: {
      enabled: true,
      host: "127.0.0.1",
      port: 18900,
      socketPath: "~/.ooda/ooda.sock",
      token: "${OODA_API_TOKEN}",
    },
  };
}

export function resolveConfigPath(explicit?: string): string {
  if (explicit) return path.resolve(expandHome(explicit));
  if (process.env.OODA_CONFIG) return path.resolve(expandHome(process.env.OODA_CONFIG));
  const cwdCandidate = path.resolve(process.cwd(), "ooda.json");
  if (fs.existsSync(cwdCandidate)) return cwdCandidate;
  return expandHome("~/.ooda/ooda.json");
}

const strings = Type.Array(Type.String());
const nullableString = Type.Union([Type.String(), Type.Null()]);
const replyMode = Type.Union([Type.Literal("all"), Type.Literal("first"), Type.Literal("off")]);
const policy = Type.Union([Type.Literal("open"), Type.Literal("allowlist"), Type.Literal("disabled")]);
const reloadableSchemas = {
  config: Type.Object({
    hotReload: Type.Boolean(),
    reloadDebounceMs: Type.Integer({ minimum: 0, maximum: 2_147_483_647 }),
  }),
  agent: Type.Object({
    systemPrompt: Type.String(), fleetPromptUrl: nullableString, skillsDirs: strings,
    bootstrapFiles: Type.Array(Type.Object({ path: Type.String({ minLength: 1 }), privateOnly: Type.Optional(Type.Boolean()) })),
  }),
  runtime: Type.Object({
    backend: Type.Union([Type.Literal("pi"), Type.Literal("claude-cli"), Type.Literal("codex-cli")]),
    provider: Type.String(), model: Type.String(),
    thinkingLevel: Type.Union(["off", "minimal", "low", "medium", "high", "xhigh", "max"].map((level) => Type.Literal(level))),
    timeoutSec: Type.Number({ minimum: 0 }),
    providers: Type.Record(Type.String(), Type.Object({
      baseUrl: Type.String(),
      api: Type.Union(["openai-responses", "openai-completions", "anthropic-messages", "google-generative-ai"].map((api) => Type.Literal(api))),
      apiKey: Type.Optional(Type.String()), authHeader: Type.Optional(Type.Boolean()),
      headers: Type.Optional(Type.Record(Type.String(), Type.String())),
      models: Type.Array(Type.Object({
        id: Type.String(), name: Type.Optional(Type.String()), reasoning: Type.Optional(Type.Boolean()),
        input: Type.Optional(Type.Array(Type.Union([Type.Literal("text"), Type.Literal("image")]))),
        contextWindow: Type.Optional(Type.Number()), maxTokens: Type.Optional(Type.Number()),
        cost: Type.Optional(Type.Object({ input: Type.Number(), output: Type.Number(), cacheRead: Type.Number(), cacheWrite: Type.Number() })),
      })),
    })),
    claudeCli: Type.Object({
      command: Type.String(), model: Type.String(), permissionMode: Type.String(), idleTimeoutSec: Type.Number({ minimum: 0 }),
      configDir: nullableString, extraArgs: Type.Optional(strings),
    }),
    codexCli: Type.Object({
      command: Type.String(), model: Type.String(), codexHome: nullableString, approvalPolicy: Type.String(),
      sandboxMode: Type.String(), configOverrides: Type.Optional(Type.Record(Type.String(), Type.Unknown())),
    }),
  }),
  slack: Type.Object({
    enabled: Type.Boolean(), appToken: Type.String(), botToken: Type.String(),
    dmPolicy: policy, groupPolicy: policy, allowFrom: strings,
    channels: Type.Record(Type.String(), Type.Object({
      enabled: Type.Optional(Type.Boolean()), requireMention: Type.Optional(Type.Boolean()),
      allowFrom: Type.Optional(strings), allowBots: Type.Optional(Type.Boolean()),
      replyToMode: Type.Optional(replyMode), replyInThreads: Type.Optional(Type.Boolean()),
    })),
    replyToMode: replyMode,
    replyToModeByChatType: Type.Optional(Type.Object({
      direct: Type.Optional(replyMode), channel: Type.Optional(replyMode), group: Type.Optional(replyMode),
    }, { additionalProperties: false })),
    replyInThreads: Type.Optional(Type.Boolean()),
    ackReaction: nullableString, formatMrkdwn: Type.Boolean(), allowBots: Type.Boolean(),
    queueMode: Type.Union([Type.Literal("steer"), Type.Literal("followup")]),
    labelSenders: Type.Boolean(), streamEdits: Type.Boolean(), streamThrottleMs: Type.Number({ minimum: 0 }),
    progressCards: Type.Boolean(), subagentCards: Type.Boolean(),
    turnPresenceSec: Type.Number({ minimum: 0 }), downloadsDir: Type.String(),
  }),
  permissions: Type.Object({
    cron: Type.Object({ allowFrom: strings, allowCommandPayload: strings, manageAll: strings }),
    admin: strings,
  }),
  memory: Type.Object({
    enabled: Type.Boolean(), autoRecall: Type.Boolean(), autoRecallMaxResults: Type.Integer({ minimum: 0 }),
    includeCorpora: strings, includeChannelScopes: strings, workspaceFiles: strings, indexSessions: Type.Boolean(),
  }),
} satisfies Partial<Record<keyof OodaConfig, ReturnType<typeof Type.Object>>>;

export function loadConfig(explicitPath?: string, { required = false } = {}): { config: OodaConfig; configPath: string } {
  const configPath = resolveConfigPath(explicitPath);
  const base = defaultConfig();
  let raw: string | undefined;
  try {
    raw = fs.readFileSync(configPath, "utf8");
  } catch (err) {
    if (required || (err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw ?? "{}");
  } catch {
    throw new Error("Invalid JSON in ooda config");
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("Ooda config must be an object");
  // Only an explicit mode supersedes the old global opt-out.
  if ("slack" in parsed && parsed.slack && typeof parsed.slack === "object" &&
    !Object.hasOwn(parsed.slack, "replyToMode") && "replyInThreads" in parsed.slack && parsed.slack.replyInThreads === false) {
    base.slack.replyToMode = "off";
  }
  const merged = deepMerge(base, parsed);
  const cfg = interpolateEnv(merged) as OodaConfig;

  for (const [section, schema] of Object.entries(reloadableSchemas)) {
    if (!Check(schema, cfg[section as keyof typeof reloadableSchemas])) throw new Error(`Invalid ooda config section: ${section}`);
  }
  delete cfg.slack.replyInThreads; // Normalized into the global mode before merging.
  for (const { path: file } of cfg.agent.bootstrapFiles) {
    if (path.isAbsolute(file) || path.normalize(file).split(path.sep)[0] === "..") {
      throw new Error("agent.bootstrapFiles paths must be relative to the workspace");
    }
  }

  cfg.agent.workspace = path.resolve(expandHome(cfg.agent.workspace));
  cfg.agent.stateDir = path.resolve(expandHome(cfg.agent.stateDir));
  cfg.agent.sessionsDir = path.resolve(expandHome(cfg.agent.sessionsDir));
  cfg.agent.skillsDirs = cfg.agent.skillsDirs.map((d) => path.resolve(expandHome(d)));
  cfg.slack.downloadsDir = path.resolve(expandHome(cfg.slack.downloadsDir));
  if (cfg.api.socketPath) {
    cfg.api.socketPath = path.resolve(expandHome(cfg.api.socketPath));
  }
  for (const profile of Object.values(cfg.browser.profiles)) {
    if (profile.userDataDir) {
      profile.userDataDir = path.resolve(expandHome(profile.userDataDir));
    }
  }
  if (cfg.runtime.claudeCli.configDir) {
    cfg.runtime.claudeCli.configDir = path.resolve(expandHome(cfg.runtime.claudeCli.configDir));
  }
  if (cfg.runtime.codexCli.codexHome) {
    cfg.runtime.codexCli.codexHome = path.resolve(expandHome(cfg.runtime.codexCli.codexHome));
  }

  return { config: cfg, configPath };
}

export function ensureHarnessDirs(cfg: OodaConfig): void {
  const dirs = [
    cfg.agent.workspace,
    cfg.agent.stateDir,
    cfg.agent.sessionsDir,
    cfg.slack.downloadsDir,
    ...cfg.agent.skillsDirs,
  ];
  if (cfg.api.socketPath) {
    dirs.push(path.dirname(cfg.api.socketPath));
  }
  for (const d of dirs) {
    fs.mkdirSync(d, { recursive: true });
  }
}

export function matchesPrincipalList(list: string[], principal: Principal): boolean {
  if (!list || list.length === 0) return false;
  if (principal.channel === "cli" || principal.channel === "cron" || principal.channel === "heartbeat") {
    return true;
  }
  for (const entry of list) {
    const rule = entry.trim();
    if (!rule) continue;
    if (rule === "*") return true;
    if (rule === `${principal.channel}:*`) return true;
    if (principal.userId && (rule === principal.userId || rule === `${principal.channel}:user:${principal.userId}`)) {
      return true;
    }
    if (
      principal.channelId &&
      (rule === principal.channelId ||
        rule === `${principal.channel}:channel:${principal.channelId}` ||
        rule === `${principal.channel}:channel:*`)
    ) {
      return true;
    }
    if (principal.chatType === "direct" && rule === `${principal.channel}:dm:*`) {
      return true;
    }
  }
  return false;
}

export function canManageCron(cfg: OodaConfig, principal: Principal): boolean {
  return (
    matchesPrincipalList(cfg.permissions.admin, principal) ||
    matchesPrincipalList(cfg.permissions.cron.allowFrom, principal)
  );
}

export function canRunCommandCron(cfg: OodaConfig, principal: Principal): boolean {
  return (
    matchesPrincipalList(cfg.permissions.admin, principal) ||
    matchesPrincipalList(cfg.permissions.cron.allowCommandPayload, principal)
  );
}

export function canManageAllCrons(cfg: OodaConfig, principal: Principal): boolean {
  return (
    matchesPrincipalList(cfg.permissions.admin, principal) ||
    matchesPrincipalList(cfg.permissions.cron.manageAll, principal)
  );
}
