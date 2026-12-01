import fs from "node:fs";
import os from "node:os";
import path from "node:path";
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
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      out[k] = interpolateEnv(v);
    }
    return out;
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
    if (v === undefined) continue;
    const prev = result[k];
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
    agent: {
      id: "ooda",
      name: "OODA",
      workspace: "~/.ooda/workspace",
      stateDir: "~/.ooda/state",
      sessionsDir: "~/.ooda/sessions",
      skillsDirs: ["~/.ooda/workspace/skills"],
      systemPrompt:
        "You are a capable, autonomous team agent running on ooda-harness. Be direct, thorough, and verify your work.",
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
      replyInThreads: true,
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

export function loadConfig(explicitPath?: string): { config: OodaConfig; configPath: string } {
  const configPath = resolveConfigPath(explicitPath);
  const base = defaultConfig();
  let parsed: unknown = {};
  if (fs.existsSync(configPath)) {
    const raw = fs.readFileSync(configPath, "utf8");
    parsed = JSON.parse(raw);
  }
  const merged = deepMerge(base, parsed);
  const cfg = interpolateEnv(merged) as OodaConfig;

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
