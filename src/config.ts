import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { parseEnv } from "node:util";
import { Type, type TLiteral, type TSchema, type TUnion } from "typebox";
import { Check } from "typebox/value";
import { getBuiltinModel, getBuiltinProviders, type BuiltinProvider } from "@earendil-works/pi-ai/providers/all";
import type { ConversationRecord, TurnLane } from "@unblocklabs/ooda-sdk";
import {
  cronObjectiveModes, objectiveCrossThreadScopes,
  type CodemodeConfig, type FallbackTarget, type OodaConfig, type Principal, type SubagentProfileConfig, type ThinkingLevel,
} from "./types.ts";
import { MAX_TIMER_MS } from "./core/timer.ts";
import { defaultChildEnvStrip } from "./tools/shell.ts";
import { internalIdentityMedia, matchesPrincipalHandle, normalizeIdentityHandle, rawPrincipal, type IdentitySnapshot } from "./identities.ts";
import { validateToolPolicyConfig } from "./tool-policy.ts";

export const configPresets = ["autonomous-ops", "solo-ea", "team-channel"] as const;
type ConfigPreset = typeof configPresets[number];
export const thinkingLevels = ["off", "minimal", "low", "medium", "high", "xhigh", "max"] as const satisfies readonly ThinkingLevel[];
export const thinkingLevelSchema = literals(thinkingLevels);

/** Built-in lane defaults when `runtime.thinkingLevelByLane` leaves a lane unset (never above `runtime.thinkingLevel`). */
const defaultThinkingByLane: Partial<Record<TurnLane, ThinkingLevel>> = { heartbeat: "low", cron: "low" };

/** Thinking level for a turn with no explicit override: the configured lane level, else the lane default, else runtime. */
export function laneThinkingLevel(runtime: Pick<OodaConfig["runtime"], "thinkingLevel" | "thinkingLevelByLane">, lane: TurnLane): ThinkingLevel {
  const configured = runtime.thinkingLevelByLane?.[lane];
  if (configured) return configured;
  const fallback = defaultThinkingByLane[lane];
  return fallback && thinkingLevels.indexOf(fallback) < thinkingLevels.indexOf(runtime.thinkingLevel) ? fallback : runtime.thinkingLevel;
}

/** A string-enum schema: one `Type.Literal` per value (typed as a tuple, so `Static` stays the literal union). */
export function literals<const T extends readonly string[]>(values: T, options?: { description?: string }):
  TUnion<{ -readonly [K in keyof T]: TLiteral<T[K]> }> {
  return Type.Union(values.map((value) => Type.Literal(value)), options) as never;
}

const codemodeDirectTools = ["process", "read_file", "write_file", "edit_file", "subagents", "report", "sessions_spawn", "report_progress", "skills_read"] as const;
export const defaultCodemodeSpillRetentionSec = 86_400;
export const defaultCodemodeMaxResultChars = 0;
export const defaultInlineBase64MaxChars = 2048;
export const defaultHistoryMaxEntryChars = 4000;
/** Effective direct tools: `extraDirectTools` adds to `directTools`, never replaces it. */
export const directToolNames = ({ directTools, extraDirectTools }: Partial<CodemodeConfig>): string[] =>
  [...directTools ?? [], ...extraDirectTools ?? []];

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
  if (isPlainObject(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, interpolateEnv(item)]));
  }
  return value;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && Object.getPrototypeOf(value) === Object.prototype;
}

function deepMerge<T>(base: T, override: unknown): T {
  if (override === undefined) return base;
  if (!isPlainObject(base) || !isPlainObject(override)) return override as T;
  const result: Record<string, unknown> = { ...base };
  for (const [k, v] of Object.entries(override)) {
    if (v === undefined || k === "__proto__") continue;
    const prev = Object.hasOwn(result, k) ? result[k] : undefined;
    result[k] = deepMerge(prev, v);
  }
  return result as T;
}

export function applyConfigPreset(example: unknown, preset: ConfigPreset): unknown {
  // Keep the example's portable paths, environment placeholders, and bundled plugins.
  if (!isPlainObject(example) || !Array.isArray(example.plugins)) throw new Error("Invalid ooda.example.json");
  const sessionRecall = preset === "autonomous-ops" || preset === "solo-ea"
    ? { scope: "all" }
    : { scope: "audience" };
  const plugins: OodaConfig["plugins"] = [
    { id: "unblock-memory", package: "@unblocklabs/unblock-memory", config: { sessionRecall } },
  ];
  if (preset !== "autonomous-ops") {
    plugins.push({
      id: "ooda-slack",
      package: "@unblocklabs/ooda-slack",
      config: {
        appToken: "${SLACK_APP_TOKEN}",
        botToken: "${SLACK_BOT_TOKEN}",
        ...(preset === "solo-ea"
          ? { dmPolicy: "allowlist", groupPolicy: "disabled" }
          : { requireMention: true, wakeOnParticipatingThread: true, allowSilentReply: true }),
      },
    });
  }
  return deepMerge(example, {
    plugins: [...example.plugins, ...plugins],
    ...(preset === "autonomous-ops" ? {
      permissions: { mode: "autonomous", autoApproveRunnerPrompts: true },
      runtime: { thinkingLevel: "low", contextStrategy: "append" },
    } : {}),
  });
}

export const defaultEvidence = { maxShellCommands: 20, shellCommandChars: 200, maxClassifiedChars: 20_000 };

export function defaultConfig(): OodaConfig {
  return {
    config: { hotReload: true, reloadDebounceMs: 250 },
    agent: {
      id: "ooda",
      name: "OODA",
      workspace: "~/.ooda/workspace",
      stateDir: "~/.ooda/state",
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
      responder: null,
      contextStrategy: "append",
      recentEventLimit: 40,
      maxRetainedImages: 8,
      maxWarmImages: 40,
      timeoutSec: 0,
      streamFirstTokenTimeoutSec: 360,
      streamIdleTimeoutSec: 180,
      streamStallMaxRetries: 3,
      streamStallRetryDelayMs: 2000,
      streamDegeneracyMaxWhitespaceChars: 512,
      streamMaxResponseChars: 256_000,
      maxToolErrorChars: 4096,
      persistWakeContext: true,
      shutdownTimeoutMs: 15_000,
      foreignContext: { maxChars: 4096, maxExcerptChars: 1024, maxLabelChars: 96 },
      codemode: { mode: "off", inlineBudget: 3000, maxWorkers: 4, maxOutputTokens: 0, models: false,
        journalNested: "mutating",
        defaultTimeoutMs: 0, maxTimeoutMs: 0, maxResultChars: defaultCodemodeMaxResultChars,
        spillRetentionSec: defaultCodemodeSpillRetentionSec,
        directTools: [...codemodeDirectTools] },
      toolWhisperer: {
        enabled: true, minScore: 0.65, maxTools: 0, timeoutMs: 3000, maxDescriptionChars: 200,
        fallback: "off", bm25FallbackTopK: 5, bm25MinScore: 0,
      },
      compaction: { thresholdRatio: 0.8, thresholdTokens: 0, keepRecentTokens: 20_000 },
      cacheWarming: "off",
      toolResultPruning: { enabled: true, minAgeTurns: 6, minChars: 2000, cacheTtlSec: 300 },
      providers: {
        "codex-lb": {
          baseUrl: process.env.CODEX_LB_BASE_URL || "http://127.0.0.1:2455/backend-api/codex",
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
            { id: "gpt-6.1-terra", name: "GPT-6.1 Terra", reasoning: true },
          ],
        },
      },
      fallbacks: [],
      failover: { cooldownBaseSec: 30, cooldownMaxSec: 300 },
      deliveryRetry: { baseDelaySec: 2, maxDelaySec: 300, maxAttempts: 0, maxAgeSec: 86400 },
      interruptedTurns: { enabled: true, maxInterruptClaims: 3, resumeEffectfulPi: true },
      mediumStart: { baseDelaySec: 1, maxDelaySec: 60 },
      turnRetry: { enabled: true, baseDelaySec: 15, maxDelaySec: 300, maxRetries: 6, maxAgeSec: 1800 },
      healthAlerts: { enabled: true, failureThreshold: 3, notifyRecovery: true },
      claudeCli: {
        command: "claude",
        model: "claude-opus-5-6",
        permissionMode: null,
        idleTimeoutSec: 600,
        configDir: null,
      },
      codexCli: {
        command: "codex",
        model: "gpt-6.2-sol",
        codexHome: null,
        approvalPolicy: "never",
        sandboxMode: "danger-full-access",
        idleTimeoutSec: 600,
      },
      agyCli: {
        command: "agy",
        model: "gemini-4-neon-medium",
        dangerouslySkipPermissions: true,
        mode: null,
        sandbox: false,
        agent: null,
        settings: null,
        idleTimeoutSec: 600,
      },
    },
    prompt: { capabilities: true, fleetFetchTimeoutMs: 5_000, fleetCacheTtlMs: 300_000, fleetErrorBackoffMs: 30_000 },
    tools: { processRetentionChars: 512_000, processRunTimeoutSec: 30, processLogTailChars: 16_000,
      webFetchMaxChars: 40_000, webFetchTimeoutSec: 30, webFetchMaxDownloadBytes: 10_485_760,
      killGraceMs: 500, webSearchDefaultCount: 8, webSearchMaxCount: 20, webSearchTimeoutSec: 15,
      readFileMaxChars: 32_768, readFileMaxBytes: 10_485_760, readFileMaxImageBytes: 10_485_760, inlineBase64MaxChars: defaultInlineBase64MaxChars,
      childEnvStrip: [...defaultChildEnvStrip], maxExitedProcesses: 100 },
    plugins: [],
    permissions: {
      mode: "autonomous",
      autoApproveRunnerPrompts: true,
      audienceIsolation: "off",
      deny: [],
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
      triggerTimeoutSec: 60,
      commandMaxOutputChars: 0,
      scratchMaxAgeSec: 60,
      scratchMaxBytes: 512 * 1024,
      outageRetry: { enabled: true, maxRetries: 0, maxHoldSec: 3600 },
      heartbeat: {
        enabled: true,
        everySec: 1800,
        file: "HEARTBEAT.md",
        targetChannel: null,
        targetMedium: null,
        skipUnchanged: false,
        skipUnchangedMaxSec: 21_600,
      },
    },
    subagents: {
      enabled: true,
      notifyOnRestartInterrupt: true,
      maxConcurrent: 0,
      defaultBackend: null,
      defaultModel: null,
      maxDepth: 2,
      allowWorkerSpawns: false,
      workerForkDefault: false,
      defaultWaitCheckInSec: 0,
      completionDebounceMs: 2000,
      maxStatusHistory: 10,
      historyDefaultLimit: 50,
      historyMaxEntryChars: defaultHistoryMaxEntryChars,
      listLimit: 20,
      maxMilestonesPerRun: 200,
      recentMilestones: 5,
      statusPreviewChars: 2000,
      labelMaxWords: 8,
      labelMaxChars: 60,
      cliOrchestration: false,
      monitor: { pollStreakThreshold: 3, consecErrThreshold: 3, excerptChars: 300, alertParent: false },
      evidence: { ...defaultEvidence },
      profiles: {},
    },
    api: {
      enabled: true,
      host: "127.0.0.1",
      port: 18900,
      socketPath: "~/.ooda/ooda.sock",
      token: "${OODA_API_TOKEN}",
    },
    service: { label: "ai.unblocklabs.ooda-harness", logLevel: "info", logMaxBytes: 10_485_760 },
    update: { healthTimeoutSec: 90, keepReleases: 3 },
    objectives: {
      enabled: true,
      cron: { mode: "on_failure" },
      wake: { crossThreadScope: "private_same_principal", maxThreadItems: 0, maxCrossThreadItems: 10, maxObjectiveChars: 0 },
      director: { maxNotesPerObjective: 8, maxIterations: 0, maxDecisionReminders: 0, maxWaitSec: 0, stallBackoffSec: 0,
        minCheckInSec: 10, charterContextTurns: 5, charterShortRequestChars: 120 },
    },
    signals: { enabled: true, storeText: false, retentionDays: 30, maxPayloadBytes: 65_536 },
    watches: { enabled: true, maxPerObjective: 0, defaultTtlSec: 0 },
    sensors: { enabled: true, defaultIntervalSec: 60, defaultMaxBackoffSec: 3600, defaultTimeoutMs: 10_000, builtin: [] },
    gate: { enabled: true, allowOpen: false, minConfidence: 0.7, timeoutMs: 10_000, maxCandidates: 12, cooldownSec: 60 },
    situation: { enabled: true, maxItems: 0, maxChars: 4000, surpriseWindowSec: 86_400, minSurprise: 0.5 },
    completionGate: { enabled: false, lanes: ["cli", "subagent", "cron"], minToolCalls: 1, minConfidence: 0.65,
      maxBounces: 2, timeoutMs: 15_000 },
    storage: {
      ephemeralSessionRetentionDays: 14,
      sessionRetentionDays: 0,
      cronRunsRetentionDays: 30,
      skippedCronRunsRetentionDays: 3,
      downloadsRetentionDays: 14,
      downloadsMaxBytes: 0,
      downloadsMinAgeSec: 3600,
      pruneIntervalSec: 3600,
      maxSessionsPerSweep: 200,
      toolResultEventMaxChars: 4000,
      toolResultSearchMaxChars: 4000,
      incrementalVacuumPages: 256,
    },
  };
}

export function stateDbPath(cfg: OodaConfig): string {
  return path.join(cfg.agent.stateDir, "ooda.db");
}

export function resolveConfigPath(explicit?: string): string {
  if (explicit) return path.resolve(expandHome(explicit));
  if (process.env.OODA_CONFIG) return path.resolve(expandHome(process.env.OODA_CONFIG));
  const cwdCandidate = path.resolve(process.cwd(), "ooda.json");
  if (fs.existsSync(cwdCandidate)) return cwdCandidate;
  return expandHome("~/.ooda/ooda.json");
}

export function loadEnvFileIfExists(filePath: string): void {
  let contents: string;
  try {
    contents = fs.readFileSync(filePath, "utf8");
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return;
    throw err;
  }
  for (const [key, value] of Object.entries(parseEnv(contents))) {
    if (process.env[key] === undefined && value !== undefined) process.env[key] = value;
  }
}

let packageVersion: string | undefined;
export function getPackageVersion(): string {
  return packageVersion ??= (JSON.parse(fs.readFileSync(new URL("../package.json", import.meta.url), "utf8")) as { version: string }).version;
}

const secretKey = /(?:token|apikey|api_key|access_?key_?id|secret|password|passwd|passphrase|cookie|authorization|auth|bearer|credential|private_?key|webhook_?url|database_?url|dsn|key)s?$/i;
const isSecretKey = (key: string) => secretKey.test(key.replaceAll("-", "_"));
const isPlaceholder = (value: string) => /^\$\{[A-Za-z0-9_]+\}$/.test(value);
const redactString = (value: string) => !value || isPlaceholder(value) ? value : "[REDACTED]";
const secretUrlParam = /(?:token|secret|apikey|accesskey|signature|password|credential|privatekey)$|^(?:key|passwd|pwd|auth|authorization|sig|jwt|bearer|credentials|sas)$/;

function redactUrlParamValue(value: string): string {
  const decoded = new URLSearchParams(`url=${value}`).get("url") ?? value;
  const absolute = /^[a-z][a-z\d+.-]*:\/\//i.test(decoded);
  if (!absolute && !/^(?:\.{1,2}\/|[/?#])|^[^\s?#]+\?/u.test(decoded)) return redactUrls(value);
  const redacted = absolute ? redactUrls(decoded) : redactUrl(decoded);
  if (redacted === decoded) return value;
  return decoded === value ? redacted : encodeURIComponent(redacted);
}

function redactUrlParams(params: string): string {
  return params.replace(/(^|&)([^&=]+)=([^&]*)/g, (_part, prefix: string, key: string, value: string) => {
    const decodedKey = new URLSearchParams(key + "=").keys().next().value;
    const normalized = decodedKey?.toLowerCase().replace(/[-_]/g, "");
    const redacted = normalized && secretUrlParam.test(normalized)
      ? isPlaceholder(new URLSearchParams(`value=${value}`).get("value") ?? value) ? value : redactString(value)
      : redactUrlParamValue(value);
    return `${prefix}${key}=${redacted}`;
  });
}

function redactUrl(url: string): string {
  return url.replace(/(^https?:[/\\]+|^(?:[a-z][a-z\d+.-]*:)?\/\/)([^/?#\\]+)@/i,
    (_match, scheme: string, userinfo: string) => scheme +
      (userinfo.split(":").every((part) => !part || isPlaceholder(part)) ? userinfo : "[REDACTED]") + "@",
  ).replace(/(?:\?([^#]*))?(?:#(.*))?$/, (_match, query?: string, fragment?: string) =>
    (query === undefined ? "" : "?" + redactUrlParams(query)) +
    (fragment === undefined ? "" : "#" + redactUrlParams(fragment)),
  );
}

function redactUrls(value: string): string {
  const embedded = value.replace(/\b[a-z][a-z\d+.-]*:\/\/[^\s"'<>]+/gi, redactUrl);
  const url = embedded.trim();
  if (/^https?:\/\//i.test(url) && /[\s"'<>]/.test(url) && !/[\r\n]/.test(url) && URL.canParse(url)) {
    // Keep authored placeholders and escaping instead of reserializing the URL.
    return embedded.replace(url, () => redactUrl(url));
  }
  return embedded;
}

function redactHeader(value: string): string {
  return value.replace(/[^\r\n]+/g, (line) => {
    const parts = /^([^:]+):([ \t]*)(.*)$/.exec(line);
    if (parts && (isSecretKey(parts[1].trim()) || /^Bearer\s+/i.test(parts[3]))) {
      return `${parts[1]}:${parts[2]}${redactString(parts[3])}`;
    }
    return /^Bearer\s+/i.test(line.trimStart()) ? redactString(line) : redactUrls(line);
  });
}

export function redactConfig(cfg: unknown): unknown {
  function visit(value: unknown, secret = false): unknown {
    if (typeof value === "string") {
      return secret ? redactString(value) : redactUrls(value);
    }
    if (secret && (typeof value === "number" || typeof value === "boolean")) return "[REDACTED]";
    if (Array.isArray(value)) {
      let next: "secret" | "header" | undefined;
      return value.map((item: unknown) => {
        const hide = secret || next === "secret";
        const header = next === "header";
        next = undefined;
        if (!hide && typeof item === "string") {
          if (header) return redactHeader(item);
          if (item === "-H" || item === "--header") {
            next = "header";
            return item;
          }
          const attached = /^(--header=|-H=?)(.+)$/s.exec(item);
          if (attached) return attached[1] + redactHeader(attached[2]);
          const flag = /^(--[\w-]+)(?:=(.*))?$/s.exec(item);
          if (flag && isSecretKey(flag[1])) {
            if (flag[2] !== undefined) return `${flag[1]}=${redactString(flag[2])}`;
            next = "secret";
          }
        }
        return visit(item, hide);
      });
    }
    if (!isPlainObject(value)) return value;
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, visit(item, secret || isSecretKey(key))]));
  }
  return visit(cfg);
}

const strings = Type.Array(Type.String());
const nullableString = Type.Union([Type.String(), Type.Null()]);
const contextStrategy = literals(["append", "situated"]);
export const defaultBootstrapLanes: readonly TurnLane[] = ["user", "heartbeat", "cron", "api", "cli"];
const turnLane = literals([...defaultBootstrapLanes, "subagent"]);
const nonempty = Type.String({ minLength: 1 });
const nonnegativeInt = Type.Integer({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER });
const seconds = Type.Number({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER / 1000 });
const positiveSeconds = Type.Number({ exclusiveMinimum: 0, maximum: Number.MAX_SAFE_INTEGER / 1000 });
/** Shared by `sensors.builtin` and watch-attached sensors (`src/signals/sensors.ts`). */
export const sensorSpecFields = {
  type: literals(["http", "tcp", "command", "script"]), key: Type.Optional(nonempty), url: Type.Optional(nonempty),
  okStatus: Type.Optional(Type.Array(Type.Integer({ minimum: 100, maximum: 599 }))), host: Type.Optional(nonempty),
  port: Type.Optional(Type.Integer({ minimum: 1, maximum: 65535 })), command: Type.Optional(nonempty), script: Type.Optional(nonempty),
  cwd: Type.Optional(nonempty), intervalSec: Type.Optional(positiveSeconds), maxBackoffSec: Type.Optional(seconds),
  timeoutMs: Type.Optional(Type.Integer({ minimum: 0, maximum: MAX_TIMER_MS })),
};
const thinkingLevelMapEntry = Type.Optional(Type.Union([nonempty, Type.Null()]));
const thinkingLevelMapSchema = Type.Object({
  off: thinkingLevelMapEntry, minimal: thinkingLevelMapEntry, low: thinkingLevelMapEntry,
  medium: thinkingLevelMapEntry, high: thinkingLevelMapEntry, xhigh: thinkingLevelMapEntry, max: thinkingLevelMapEntry,
}, { additionalProperties: false });
const optionalText = Type.Optional(nonempty);
const signalAudienceSchema = Type.Object({ scope: literals(["owner", "principal", "conversation", "channel", "public"]),
  principalId: optionalText, conversationId: optionalText, medium: optionalText, accountId: optionalText,
  channelId: optionalText, threadId: optionalText }, { additionalProperties: false });
const codemodeSchema = Type.Object({
  mode: literals(["off", "on", "only"]),
  inlineBudget: nonnegativeInt, maxWorkers: nonnegativeInt, maxOutputTokens: nonnegativeInt,
  defaultTimeoutMs: Type.Optional(nonnegativeInt), maxTimeoutMs: Type.Optional(nonnegativeInt),
  maxResultChars: Type.Optional(nonnegativeInt),
  models: Type.Boolean(), journalNested: Type.Optional(literals(["mutating", "all", "off"])),
  directTools: Type.Optional(strings), extraDirectTools: Type.Optional(strings),
}, { additionalProperties: false });
/** Pi requires provider + model; CLI runners forbid provider and may pin a model. */
const fallbackTargetSchema = Type.Union([
  Type.Object({ runner: Type.Literal("pi"), provider: nonempty, model: nonempty }, { additionalProperties: false }),
  Type.Object({
    runner: literals(["claude-cli", "codex-cli", "agy-cli"]), model: Type.Optional(nonempty),
  }, { additionalProperties: false }),
]);
export const fallbackTargetsSchema = Type.Array(fallbackTargetSchema);
const profileBootstrapFileSchema = Type.Union([
  nonempty,
  Type.Object({ path: nonempty, privateOnly: Type.Optional(Type.Boolean()) }, { additionalProperties: false }),
]);
const subagentProfileSchema = Type.Object({
  runner: Type.Optional(nonempty), provider: Type.Optional(nonempty), model: Type.Optional(nonempty),
  thinkingLevel: Type.Optional(thinkingLevelSchema), codemode: Type.Optional(Type.Partial(codemodeSchema)),
  toolsAllow: Type.Optional(strings), toolsDeny: Type.Optional(strings),
  toolsGuard: Type.Optional(strings), toolPolicy: Type.Optional(nonempty),
  timeoutSec: Type.Optional(seconds), systemPrompt: Type.Optional(Type.String()),
  bootstrapFiles: Type.Optional(Type.Array(profileBootstrapFileSchema)),
  directTools: Type.Optional(strings),
  fallbacks: Type.Optional(fallbackTargetsSchema),
}, { additionalProperties: false });
export const controlPolicySchemas = {
  toolPolicies: Type.Optional(Type.Record(nonempty, Type.Object({ allow: strings, deny: Type.Optional(strings),
    guard: Type.Optional(strings), allowUnenforcedRunners: Type.Optional(Type.Boolean()) }, { additionalProperties: false }))),
  toolAccess: Type.Optional(Type.Array(Type.Object({ who: Type.Optional(strings), where: Type.Optional(strings),
    policy: nonempty }, { additionalProperties: false }))),
  surfaceCeilings: Type.Optional(Type.Array(Type.Object({ where: strings, policy: nonempty }, { additionalProperties: false }))),
};
const reloadableSchemas = {
  controlBundle: Type.Optional(Type.Object({ file: nonempty, publicKeyPem: Type.Optional(nonempty),
    workspaceId: Type.Optional(nonempty), profileId: Type.Optional(nonempty),
    requireSignature: Type.Optional(Type.Boolean()), required: Type.Optional(Type.Boolean()) }, { additionalProperties: false })),
  identities: Type.Optional(Type.Object({ files: Type.Optional(Type.Array(nonempty, { maxItems: 2 })), owner: Type.Optional(strings) }, { additionalProperties: false })),
  ownerDelivery: Type.Optional(Type.Object({ medium: nonempty, channelId: nonempty, accountId: Type.Optional(nonempty),
    threadId: Type.Optional(nonempty) }, { additionalProperties: false })),
  ...controlPolicySchemas,
  config: Type.Object({
    hotReload: Type.Boolean(),
    reloadDebounceMs: Type.Integer({ minimum: 0, maximum: MAX_TIMER_MS }),
  }),
  agent: Type.Object({
    id: nonempty, name: nonempty, workspace: nonempty, stateDir: nonempty, timezone: nonempty,
    systemPrompt: Type.String(), fleetPromptUrl: nullableString, skillsDirs: strings,
    bootstrapFiles: Type.Array(Type.Object({
      path: Type.String({ minLength: 1 }), privateOnly: Type.Optional(Type.Boolean()), lanes: Type.Optional(Type.Array(turnLane)),
    })),
  }),
  runtime: Type.Object({
    backend: nonempty,
    responder: Type.Null(), contextStrategy,
    contextStrategyByLane: Type.Optional(Type.Object({
      user: Type.Optional(contextStrategy), cron: Type.Optional(contextStrategy),
      heartbeat: Type.Optional(contextStrategy), subagent: Type.Optional(contextStrategy),
      api: Type.Optional(contextStrategy), cli: Type.Optional(contextStrategy),
    }, { additionalProperties: false })),
    recentEventLimit: Type.Integer({ minimum: 0 }),
    maxRetainedImages: nonnegativeInt,
    maxWarmImages: nonnegativeInt,
    provider: Type.String(), model: Type.String(),
    thinkingLevel: thinkingLevelSchema,
    thinkingLevelByLane: Type.Optional(Type.Object({
      user: Type.Optional(thinkingLevelSchema), cron: Type.Optional(thinkingLevelSchema),
      heartbeat: Type.Optional(thinkingLevelSchema), subagent: Type.Optional(thinkingLevelSchema),
      api: Type.Optional(thinkingLevelSchema), cli: Type.Optional(thinkingLevelSchema),
    }, { additionalProperties: false })),
    timeoutSec: seconds, streamFirstTokenTimeoutSec: seconds, streamIdleTimeoutSec: seconds,
    streamStallMaxRetries: nonnegativeInt, streamStallRetryDelayMs: Type.Integer({ minimum: 0, maximum: MAX_TIMER_MS }),
    streamDegeneracyMaxWhitespaceChars: nonnegativeInt, streamMaxResponseChars: nonnegativeInt, maxToolErrorChars: nonnegativeInt, persistWakeContext: Type.Boolean(),
    shutdownTimeoutMs: nonnegativeInt,
    foreignContext: Type.Object({
      maxChars: nonnegativeInt, maxExcerptChars: nonnegativeInt, maxLabelChars: nonnegativeInt,
    }),
    codemode: Type.Object({ ...codemodeSchema.properties, spillRetentionSec: Type.Optional(seconds) }, { additionalProperties: false }),
    toolWhisperer: Type.Object({
      enabled: Type.Boolean(), minScore: Type.Number({ minimum: 0, maximum: 1 }), maxTools: nonnegativeInt,
      timeoutMs: nonnegativeInt, maxDescriptionChars: nonnegativeInt, lanes: Type.Optional(Type.Array(turnLane)),
      namedToolFastPath: Type.Optional(Type.Boolean()),
      recentTurns: Type.Optional(nonnegativeInt), recentTurnMaxChars: Type.Optional(nonnegativeInt),
      fallback: Type.Optional(literals(["bm25", "off"])),
      bm25FallbackTopK: Type.Optional(nonnegativeInt),
      bm25MinScore: Type.Optional(Type.Number({ minimum: 0 })),
    }, { additionalProperties: false }),
    compaction: Type.Optional(Type.Object({
      strategy: Type.Optional(literals(["pi", "shadow-notebook"])),
      shadowNotebook: Type.Optional(Type.Object({
        requireCodemode: Type.Optional(Type.Boolean()), lanes: Type.Optional(Type.Array(turnLane)),
        provider: Type.Optional(Type.String({ minLength: 1 })), model: Type.Optional(Type.String({ minLength: 1 })),
        reasoningEffort: Type.Optional(literals(["none", "low", "medium", "high", "xhigh"])),
        minSessionTokens: Type.Optional(nonnegativeInt),
        rollupThresholdTokens: Type.Optional(nonnegativeInt),
        keepRecentTurns: Type.Optional(nonnegativeInt),
        maxArgsChars: Type.Optional(nonnegativeInt),
        maxResultChars: Type.Optional(nonnegativeInt),
        maxVisibleChars: Type.Optional(nonnegativeInt),
        maxOutputTokens: Type.Optional(nonnegativeInt),
        maxRollupOutputTokens: Type.Optional(nonnegativeInt),
        maxCompactionTokens: Type.Optional(nonnegativeInt),
        requestTimeoutMs: Type.Optional(nonnegativeInt),
        rollupTimeoutMs: Type.Optional(nonnegativeInt),
        rollupRetryBaseMs: Type.Optional(nonnegativeInt),
        rollupRetryMaxMs: Type.Optional(nonnegativeInt),
        catchupTimeoutMs: Type.Optional(nonnegativeInt),
      }, { additionalProperties: false })),
      thresholdRatio: Type.Number({ minimum: 0, maximum: 1 }), thresholdTokens: nonnegativeInt, keepRecentTokens: nonnegativeInt,
    }, { additionalProperties: false })),
    cacheWarming: Type.Optional(literals(["off", "streaming", "idle"])),
    toolResultPruning: Type.Optional(Type.Object({
      enabled: Type.Boolean(), minAgeTurns: nonnegativeInt, minChars: nonnegativeInt, cacheTtlSec: seconds,
    }, { additionalProperties: false })),
    providers: Type.Record(Type.String(), Type.Object({
      baseUrl: Type.String(),
      api: literals(["openai-responses", "openai-completions", "anthropic-messages", "google-generative-ai"]),
      apiKey: Type.Optional(Type.String()), authHeader: Type.Optional(Type.Boolean()),
      videoRead: Type.Optional(Type.Literal("server")),
      videoReadLimits: Type.Optional(Type.Object({
        maxVideos: Type.Optional(nonnegativeInt), maxTotalBytes: Type.Optional(nonnegativeInt),
        expirySeconds: Type.Optional(nonnegativeInt), uploadTimeoutMs: Type.Optional(nonnegativeInt),
        deleteTimeoutMs: Type.Optional(nonnegativeInt),
      }, { additionalProperties: false })),
      sessionHeader: Type.Optional(Type.Union([Type.String({ pattern: "^[!#$%&'*+.^_`|~0-9A-Za-z-]+$" }), Type.Literal(false)])),
      headers: Type.Optional(Type.Record(Type.String(), Type.String())),
      models: Type.Array(Type.Object({
        id: Type.String(), name: Type.Optional(Type.String()), reasoning: Type.Optional(Type.Boolean()),
        thinkingLevelMap: Type.Optional(thinkingLevelMapSchema),
        input: Type.Optional(Type.Array(literals(["text", "image"]))),
        contextWindow: Type.Optional(Type.Number()), maxTokens: Type.Optional(Type.Number()),
        cost: Type.Optional(Type.Object({ input: Type.Number(), output: Type.Number(), cacheRead: Type.Number(), cacheWrite: Type.Number() })),
        promptCache: Type.Optional(Type.Object({
          short: Type.Optional(Type.Number({ exclusiveMinimum: 0 })), long: Type.Optional(Type.Number({ exclusiveMinimum: 0 })),
        }, { additionalProperties: false })),
      })),
    })),
    fallbacks: fallbackTargetsSchema,
    failover: Type.Object({ cooldownBaseSec: seconds, cooldownMaxSec: seconds }, { additionalProperties: false }),
    deliveryRetry: Type.Object({
      baseDelaySec: positiveSeconds, maxDelaySec: seconds, maxAttempts: nonnegativeInt, maxAgeSec: seconds,
    }, { additionalProperties: false }),
    interruptedTurns: Type.Object({
      enabled: Type.Boolean(), maxInterruptClaims: nonnegativeInt, resumeEffectfulPi: Type.Boolean(),
    }, { additionalProperties: false }),
    mediumStart: Type.Object({ baseDelaySec: positiveSeconds, maxDelaySec: seconds }, { additionalProperties: false }),
    turnRetry: Type.Object({
      enabled: Type.Boolean(), baseDelaySec: seconds, maxDelaySec: seconds, maxRetries: nonnegativeInt, maxAgeSec: seconds,
    }, { additionalProperties: false }),
    healthAlerts: Type.Object({
      enabled: Type.Boolean(), failureThreshold: nonnegativeInt, observingExpirySec: Type.Optional(seconds), notifyRecovery: Type.Boolean(),
    }, { additionalProperties: false }),
    claudeCli: Type.Object({
      command: Type.String(), model: Type.String(), permissionMode: nullableString, idleTimeoutSec: Type.Number({ minimum: 0 }),
      configDir: nullableString, extraArgs: Type.Optional(strings),
    }),
    codexCli: Type.Object({
      command: Type.String(), model: Type.String(), codexHome: nullableString, approvalPolicy: Type.String(),
      sandboxMode: Type.String(), idleTimeoutSec: Type.Optional(seconds), configOverrides: Type.Optional(Type.Record(Type.String(), Type.Unknown())),
    }),
    agyCli: Type.Object({
      command: Type.String(), model: Type.String(), dangerouslySkipPermissions: Type.Boolean(), mode: nullableString,
      sandbox: Type.Boolean(), agent: nullableString, settings: nullableString, idleTimeoutSec: Type.Number({ minimum: 0 }),
      extraArgs: Type.Optional(strings),
    }),
  }),
  prompt: Type.Object({
    style: Type.Optional(Type.String()),
    modelStyles: Type.Optional(Type.Array(Type.Object({ match: Type.String(), text: Type.String() }, { additionalProperties: false }))),
    capabilities: Type.Optional(Type.Boolean()),
    fleetFetchTimeoutMs: nonnegativeInt, fleetCacheTtlMs: nonnegativeInt, fleetErrorBackoffMs: nonnegativeInt,
  }),
  tools: Type.Object({
    processRetentionChars: nonnegativeInt, webSearchDefaultCount: nonnegativeInt, webSearchMaxCount: nonnegativeInt,
    processRunTimeoutSec: seconds, processLogTailChars: nonnegativeInt, webFetchMaxChars: nonnegativeInt,
    webFetchTimeoutSec: seconds, webFetchMaxDownloadBytes: Type.Optional(nonnegativeInt),
    killGraceMs: nonnegativeInt, webSearchTimeoutSec: Type.Optional(seconds),
    readFileMaxChars: Type.Optional(nonnegativeInt), readFileMaxBytes: Type.Optional(nonnegativeInt),
    readFileMaxImageBytes: Type.Optional(nonnegativeInt), inlineBase64MaxChars: Type.Optional(nonnegativeInt),
    maxExitedProcesses: Type.Optional(nonnegativeInt),
    childEnvStrip: Type.Array(Type.String({ minLength: 1 })),
  }),
  plugins: Type.Array(Type.Object({
    id: nonempty, package: nonempty, enabled: Type.Optional(Type.Boolean()),
    capability: Type.Optional(Type.Union([Type.Literal(false), nonempty])),
    config: Type.Optional(Type.Record(Type.String(), Type.Unknown())),
  })),
  permissions: Type.Object({
    mode: Type.Literal("autonomous"), autoApproveRunnerPrompts: Type.Boolean(),
    audienceIsolation: Type.Optional(literals(["off", "strict"])),
    deny: strings,
    cron: Type.Object({ allowFrom: strings, allowCommandPayload: strings, manageAll: strings }),
    admin: strings,
  }),
  api: Type.Object({ enabled: Type.Boolean(), host: nonempty,
    port: Type.Integer({ minimum: -1, maximum: 65535 }), socketPath: nullableString, token: Type.String(), policyName: Type.Optional(nonempty) }),
  service: Type.Object({ label: nonempty, logMaxBytes: nonnegativeInt,
    logLevel: Type.Optional(literals(["debug", "info", "warn", "error"])) }),
  update: Type.Object({ healthTimeoutSec: seconds, keepReleases: nonnegativeInt, keepDbBackups: Type.Optional(nonnegativeInt) }),
  cron: Type.Object({ enabled: Type.Boolean(), pollIntervalMs: Type.Integer({ minimum: 1, maximum: MAX_TIMER_MS }),
    triggerTimeoutSec: seconds, commandMaxOutputChars: nonnegativeInt, scratchMaxAgeSec: seconds, scratchMaxBytes: nonnegativeInt,
    policyName: Type.Optional(nonempty),
    outageRetry: Type.Object({ enabled: Type.Boolean(), maxRetries: nonnegativeInt, maxHoldSec: seconds }, { additionalProperties: false }),
    heartbeat: Type.Object({ enabled: Type.Boolean(), everySec: seconds, file: nonempty,
      targetChannel: nullableString, targetMedium: nullableString, policyName: Type.Optional(nonempty),
      skipUnchanged: Type.Optional(Type.Boolean()), skipUnchangedMaxSec: Type.Optional(seconds) }) }),
  subagents: Type.Object({ enabled: Type.Boolean(), notifyOnRestartInterrupt: Type.Boolean(), maxConcurrent: Type.Integer({ minimum: 0 }),
    defaultBackend: nullableString, defaultModel: nullableString, maxDepth: nonnegativeInt,
    defaultWaitCheckInSec: seconds, completionDebounceMs: Type.Optional(Type.Integer({ minimum: 0, maximum: MAX_TIMER_MS })),
    maxStatusHistory: nonnegativeInt, historyDefaultLimit: nonnegativeInt, historyMaxEntryChars: Type.Optional(nonnegativeInt),
    allowWorkerSpawns: Type.Optional(Type.Boolean()), workerForkDefault: Type.Optional(Type.Boolean()),
    listLimit: Type.Optional(nonnegativeInt), maxMilestonesPerRun: nonnegativeInt, recentMilestones: nonnegativeInt, statusPreviewChars: nonnegativeInt,
    labelMaxWords: nonnegativeInt, labelMaxChars: nonnegativeInt, wakePrompt: Type.Optional(Type.String()),
    cliOrchestration: Type.Optional(Type.Boolean()),
    monitor: Type.Object({ pollStreakThreshold: nonnegativeInt, consecErrThreshold: nonnegativeInt,
      excerptChars: nonnegativeInt, alertParent: Type.Boolean() }),
    evidence: Type.Object({ maxShellCommands: nonnegativeInt, shellCommandChars: nonnegativeInt, maxClassifiedChars: nonnegativeInt }),
    profiles: Type.Record(nonempty, subagentProfileSchema) }),
  objectives: Type.Object({
    enabled: Type.Boolean(),
    cron: Type.Object({ mode: literals(cronObjectiveModes) }),
    wake: Type.Object({ crossThreadScope: literals(objectiveCrossThreadScopes),
      maxThreadItems: nonnegativeInt, maxCrossThreadItems: nonnegativeInt, maxObjectiveChars: Type.Optional(nonnegativeInt) }),
    director: Type.Object({
      maxNotesPerObjective: nonnegativeInt, thinkingLevel: Type.Optional(thinkingLevelSchema), maxIterations: nonnegativeInt, maxDecisionReminders: nonnegativeInt,
      maxWaitSec: seconds, stallBackoffSec: seconds,
      minCheckInSec: seconds, charterContextTurns: nonnegativeInt, charterShortRequestChars: nonnegativeInt,
    }),
  }),
  signals: Type.Object({ enabled: Type.Boolean(), storeText: Type.Boolean(), skippedCronJobIds: Type.Optional(Type.Array(nonempty)),
    retentionDays: Type.Number({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER / 86_400_000 }), maxPayloadBytes: nonnegativeInt }),
  watches: Type.Object({ enabled: Type.Boolean(), maxPerObjective: nonnegativeInt, defaultTtlSec: seconds }),
  sensors: Type.Object({ enabled: Type.Boolean(), defaultIntervalSec: positiveSeconds, defaultMaxBackoffSec: seconds,
    defaultTimeoutMs: Type.Integer({ minimum: 0, maximum: MAX_TIMER_MS }),
    builtin: Type.Array(Type.Object({ id: nonempty, demand: Type.Optional(literals(["always", "on_watch"])),
      audience: Type.Optional(signalAudienceSchema), ...sensorSpecFields }, { additionalProperties: false })) }),
  gate: Type.Object({ enabled: Type.Boolean(), allowOpen: Type.Boolean(), minConfidence: Type.Number({ minimum: 0, maximum: 1 }),
    timeoutMs: Type.Integer({ minimum: 0, maximum: MAX_TIMER_MS }), maxCandidates: nonnegativeInt, cooldownSec: seconds }),
  situation: Type.Object({ enabled: Type.Boolean(), maxItems: nonnegativeInt, maxChars: nonnegativeInt, surpriseWindowSec: seconds,
    minSurprise: Type.Optional(Type.Number({ minimum: 0, maximum: 1 })) }),
  completionGate: Type.Object({ enabled: Type.Boolean(), lanes: Type.Array(turnLane), minToolCalls: nonnegativeInt,
    minConfidence: Type.Number({ minimum: 0, maximum: 1 }), maxBounces: nonnegativeInt,
    timeoutMs: Type.Integer({ minimum: 0, maximum: MAX_TIMER_MS }) }),
  storage: Type.Object({
    ephemeralSessionRetentionDays: Type.Number({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER / 86_400_000 }),
    sessionRetentionDays: Type.Number({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER / 86_400_000 }),
    cronRunsRetentionDays: Type.Number({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER / 86_400_000 }),
    skippedCronRunsRetentionDays: Type.Number({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER / 86_400_000 }),
    downloadsRetentionDays: Type.Number({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER / 86_400_000 }),
    downloadsMaxBytes: nonnegativeInt,
    downloadsMinAgeSec: seconds,
    pruneIntervalSec: seconds,
    maxSessionsPerSweep: nonnegativeInt,
    toolResultEventMaxChars: nonnegativeInt,
    toolResultSearchMaxChars: nonnegativeInt,
    incrementalVacuumPages: nonnegativeInt,
  }),
} satisfies Record<keyof OodaConfig, TSchema>;

const configSchema = Type.Object(reloadableSchemas);
const retiredMouthEnvVars = {
  mainRole: "OODA_MAIN_ROLE",
  mouthTools: "OODA_MOUTH_TOOLS",
  recallTools: "OODA_RECALL_TOOLS",
  mouthPrompt: "OODA_MOUTH_PROMPT",
};
export const retiredRuntimeKeys: ReadonlySet<string> = new Set(Object.keys(retiredMouthEnvVars));

// Use the same schema for typo warnings and validation, including optional keys.
// Records allow arbitrary names; unknown values (e.g. plugin config) are opaque.
export function findUnknownConfigKeys(raw: unknown): string[] {
  const unknown: string[] = [];
  function visit(value: unknown, schema: TSchema, prefix: string): void {
    if (Array.isArray(value) && Type.IsArray(schema)) {
      value.forEach((item, index) => visit(item, schema.items, `${prefix}.${index}`));
    } else if (isPlainObject(value)) {
      if (Type.IsUnion(schema)) {
        const object = schema.anyOf.find((member) => Type.IsObject(member) || Type.IsRecord(member));
        if (object) visit(value, object, prefix);
      } else if (Type.IsObject(schema)) {
        for (const [key, child] of Object.entries(value)) {
          if (prefix === "runtime" && retiredRuntimeKeys.has(key)) continue;
          const dotted = prefix ? `${prefix}.${key}` : key;
          if (Object.hasOwn(schema.properties, key)) visit(child, schema.properties[key], dotted);
          else unknown.push(dotted);
        }
      } else if (Type.IsRecord(schema)) {
        const patterns = Object.entries(schema.patternProperties).map(([pattern, child]) => [new RegExp(pattern), child] as const);
        for (const [key, child] of Object.entries(value)) {
          const member = patterns.find(([pattern]) => pattern.test(key))?.[1];
          if (member) visit(child, member, `${prefix}.${key}`);
        }
      }
    }
  }
  visit(raw, configSchema, "");
  return unknown;
}

// Pi reads its worker pool size from process.env. Don't treat our own write as
// an operator override when loading a changed config.
let managedPiWorkers: string | undefined;
function piWorkersOverride(): string | undefined {
  const value = process.env.PI_CODEMODE_MAX_WORKERS;
  return value === managedPiWorkers ? undefined : value;
}

export function configurePiCodemodeWorkers(maxWorkers: number): void {
  if (piWorkersOverride() !== undefined) return;
  managedPiWorkers = maxWorkers > 0 ? String(maxWorkers) : undefined;
  if (managedPiWorkers === undefined) delete process.env.PI_CODEMODE_MAX_WORKERS;
  else process.env.PI_CODEMODE_MAX_WORKERS = managedPiWorkers;
}

function toolListEnv(value: string | undefined): string[] | undefined {
  return value?.split(",").map((name) => name.trim()).filter(Boolean);
}

function numberEnv(value: string | undefined) {
  return value === undefined ? undefined : value.trim() ? Number(value) : NaN;
}

function boolEnv(value: string | undefined): boolean | string | undefined {
  if (value === undefined) return;
  if (/^(true|1)$/i.test(value)) return true;
  if (/^(false|0)$/i.test(value)) return false;
  return value; // Let schema validation reject invalid values.
}

function applyEnv(config: OodaConfig): void {
  const env = process.env;
  const overlay = {
    runtime: {
      streamFirstTokenTimeoutSec: numberEnv(env.OODA_STREAM_FIRST_TOKEN_TIMEOUT_SEC),
      streamIdleTimeoutSec: numberEnv(env.OODA_STREAM_IDLE_TIMEOUT_SEC),
      streamStallMaxRetries: numberEnv(env.OODA_STREAM_STALL_MAX_RETRIES),
      streamStallRetryDelayMs: numberEnv(env.OODA_STREAM_STALL_RETRY_DELAY_MS),
      streamDegeneracyMaxWhitespaceChars: numberEnv(env.OODA_STREAM_DEGENERACY_MAX_WHITESPACE_CHARS),
      streamMaxResponseChars: numberEnv(env.OODA_STREAM_MAX_RESPONSE_CHARS),
      maxToolErrorChars: numberEnv(env.OODA_MAX_TOOL_ERROR_CHARS),
      persistWakeContext: boolEnv(env.OODA_PERSIST_WAKE_CONTEXT),
      maxRetainedImages: numberEnv(env.OODA_MAX_RETAINED_IMAGES),
      maxWarmImages: numberEnv(env.OODA_MAX_WARM_IMAGES),
      shutdownTimeoutMs: numberEnv(env.OODA_SHUTDOWN_TIMEOUT_MS),
      foreignContext: {
        maxChars: numberEnv(env.OODA_FOREIGN_CONTEXT_MAX_CHARS),
        maxExcerptChars: numberEnv(env.OODA_FOREIGN_CONTEXT_MAX_EXCERPT_CHARS),
        maxLabelChars: numberEnv(env.OODA_FOREIGN_CONTEXT_MAX_LABEL_CHARS),
      },
      codemode: {
        mode: env.OODA_CODEMODE_MODE,
        inlineBudget: numberEnv(env.OODA_CODEMODE_INLINE_BUDGET),
        maxWorkers: numberEnv(piWorkersOverride() ?? env.OODA_CODEMODE_MAX_WORKERS),
        maxOutputTokens: numberEnv(env.OODA_CODEMODE_MAX_OUTPUT_TOKENS),
        maxResultChars: numberEnv(env.OODA_CODEMODE_MAX_RESULT_CHARS),
        spillRetentionSec: numberEnv(env.OODA_CODEMODE_SPILL_RETENTION_SEC),
        defaultTimeoutMs: numberEnv(env.OODA_CODEMODE_DEFAULT_TIMEOUT_MS),
        maxTimeoutMs: numberEnv(env.OODA_CODEMODE_MAX_TIMEOUT_MS),
        directTools: toolListEnv(env.OODA_CODEMODE_DIRECT_TOOLS),
        extraDirectTools: toolListEnv(env.OODA_CODEMODE_EXTRA_DIRECT_TOOLS),
        models: boolEnv(env.OODA_CODEMODE_MODELS),
        journalNested: env.OODA_CODEMODE_JOURNAL_NESTED,
      },
    },
    prompt: {
      style: env.OODA_PROMPT_STYLE,
      fleetFetchTimeoutMs: numberEnv(env.OODA_FLEET_FETCH_TIMEOUT_MS),
      fleetCacheTtlMs: numberEnv(env.OODA_FLEET_CACHE_TTL_MS),
      fleetErrorBackoffMs: numberEnv(env.OODA_FLEET_ERROR_BACKOFF_MS),
    },
    tools: {
      processRunTimeoutSec: numberEnv(env.OODA_PROCESS_RUN_TIMEOUT_SEC),
      processLogTailChars: numberEnv(env.OODA_PROCESS_LOG_TAIL_CHARS),
      webFetchMaxChars: numberEnv(env.OODA_WEB_FETCH_MAX_CHARS),
      webFetchTimeoutSec: numberEnv(env.OODA_WEB_FETCH_TIMEOUT_SEC),
      killGraceMs: numberEnv(env.OODA_KILL_GRACE_MS),
    },
    cron: { commandMaxOutputChars: numberEnv(env.OODA_CRON_COMMAND_MAX_OUTPUT_CHARS) },
    subagents: {
      maxStatusHistory: numberEnv(env.OODA_SUBAGENTS_MAX_STATUS_HISTORY),
      historyDefaultLimit: numberEnv(env.OODA_SUBAGENTS_HISTORY_DEFAULT_LIMIT),
      wakePrompt: env.OODA_SUBAGENTS_WAKE_PROMPT,
    },
  };
  function mergeEnv(target: unknown, fields: Record<string, unknown>): void {
    // Do not turn a malformed config section into a valid object.
    if (!isPlainObject(target)) return;
    for (const [key, value] of Object.entries(fields)) {
      if (isPlainObject(value)) mergeEnv(target[key], value);
      else if (value !== undefined) target[key] = value;
    }
  }
  mergeEnv(config, overlay);
}

export function loadConfig(explicitPath?: string, { required = false, authored }: { required?: boolean; authored?: string } = {}) {
  const configPath = resolveConfigPath(explicitPath);
  const base = defaultConfig();
  let raw = authored === undefined ? undefined : Buffer.from(authored);
  if (raw === undefined) {
    try {
      raw = fs.readFileSync(configPath);
    } catch (err) {
      if (required || (err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
    }
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw?.toString("utf8") ?? "{}");
  } catch {
    throw new Error("Invalid JSON in ooda config");
  }
  if (!isPlainObject(parsed)) throw new Error("Ooda config must be an object");
  for (const section of ["slack", "memory", "browser", "mcp", "otel"]) {
    if (Object.hasOwn(parsed, section)) throw new Error(`Move legacy ${section} configuration into plugins`);
  }
  const deprecated: string[] = [];
  const ignore = (section: unknown, prefix: string, key: string) => {
    if (!isPlainObject(section) || !Object.hasOwn(section, key)) return;
    deprecated.push(`${prefix}.${key}`);
    delete section[key];
  };
  if (isPlainObject(parsed.objectives)) ignore(parsed.objectives.director, "objectives.director", "enabled");
  ignore(parsed.objectives, "objectives", "steward");
  ignore(parsed.objectives, "objectives", "judge");
  ignore(parsed.subagents, "subagents", "ledger");
  if (isPlainObject(parsed.subagents)) ignore(parsed.subagents.monitor, "subagents.monitor", "recentSteps");
  const retired: string[] = [];
  const runtime = isPlainObject(parsed.runtime) ? parsed.runtime : undefined;
  for (const [key, env] of Object.entries(retiredMouthEnvVars)) {
    if (runtime && Object.hasOwn(runtime, key)) {
      retired.push(`runtime.${key}`);
      delete runtime[key];
    }
    if (process.env[env] !== undefined) retired.push(env);
  }
  const merged = deepMerge(base, parsed);
  const cfg = interpolateEnv(merged) as OodaConfig;
  applyEnv(cfg);
  // Preserve existing keep-forever configurations unless skipped history has its own explicit policy.
  if (cfg.storage?.cronRunsRetentionDays === 0 && isPlainObject(parsed.storage) && !Object.hasOwn(parsed.storage, "skippedCronRunsRetentionDays")) {
    cfg.storage.skippedCronRunsRetentionDays = 0;
  }
  // Unless authored, the first-token limit never undercuts a longer or unlimited idle timeout.
  if (!(runtime && Object.hasOwn(runtime, "streamFirstTokenTimeoutSec")) && process.env.OODA_STREAM_FIRST_TOKEN_TIMEOUT_SEC === undefined) {
    const { streamIdleTimeoutSec: idle, streamFirstTokenTimeoutSec: floor } = cfg.runtime;
    cfg.runtime.streamFirstTokenTimeoutSec = idle === 0 ? 0 : Math.max(floor, idle);
  }

  for (const [section, schema] of Object.entries(reloadableSchemas)) {
    const value = cfg[section as keyof typeof reloadableSchemas];
    if (value === undefined && Type.IsOptional(schema)) continue;
    if (!Check(schema, value)) throw new Error(`Invalid ooda config section: ${section}`);
  }
  // Only an authored runtime.provider can conflict with a `<provider>/<model>` ref; the default one yields to it.
  Object.assign(cfg.runtime, normalizePiModelRef(cfg, runtime && Object.hasOwn(runtime, "provider") ? cfg.runtime.provider : undefined, cfg.runtime.model));
  for (const profile of Object.values(cfg.subagents.profiles)) {
    if (profile.model && (profile.runner ?? cfg.subagents.defaultBackend ?? cfg.runtime.backend) === "pi") {
      Object.assign(profile, normalizePiModelRef(cfg, profile.provider, profile.model));
    }
  }
  validateConfig(cfg);
  for (const [index, { match }] of (cfg.prompt.modelStyles ?? []).entries()) {
    try {
      new RegExp(match, "i");
    } catch {
      throw new Error(`Invalid regex in prompt.modelStyles[${index}].match`);
    }
  }
  if (!["127.0.0.1", "::1", "localhost"].includes(cfg.api.host)) throw new Error("API host must be loopback");
  cfg.api.token = cfg.api.token.trim();
  if (new Set(cfg.plugins.map(({ id }) => id)).size !== cfg.plugins.length) throw new Error("Duplicate plugin id");
  for (const plugin of cfg.plugins) {
    if (typeof plugin.capability === "string" && !plugin.capability.trim()) {
      throw new Error(`Invalid capability for plugin "${plugin.id}": expected false or a non-empty string`);
    }
  }
  for (const handle of cfg.identities?.owner ?? []) normalizeIdentityHandle(handle);
  // Bundle policy names and references must be validated together at the authority-loading boundary.
  if (!cfg.controlBundle) validateToolPolicyConfig(cfg);
  for (const { path: file } of cfg.agent.bootstrapFiles) {
    assertWorkspaceRelative(file, "agent.bootstrapFiles");
  }
  for (const [profileName, profile] of Object.entries(cfg.subagents.profiles)) {
    for (const entry of profile.bootstrapFiles ?? []) {
      const file = typeof entry === "string" ? entry : entry.path;
      assertWorkspaceRelative(file, `subagents.profiles.${profileName}.bootstrapFiles`);
    }
  }

  const configDir = path.dirname(configPath);
  const resolvePath = (value: string) => path.resolve(configDir, expandHome(value));
  cfg.agent.workspace = resolvePath(cfg.agent.workspace);
  cfg.agent.stateDir = resolvePath(cfg.agent.stateDir);
  cfg.agent.skillsDirs = cfg.agent.skillsDirs.map(resolvePath);
  if (cfg.identities?.files) cfg.identities.files = cfg.identities.files.map(resolvePath);
  if (cfg.api.socketPath) {
    cfg.api.socketPath = resolvePath(cfg.api.socketPath);
  }
  if (cfg.runtime.claudeCli.configDir) {
    cfg.runtime.claudeCli.configDir = resolvePath(cfg.runtime.claudeCli.configDir);
  }
  if (cfg.runtime.codexCli.codexHome) {
    cfg.runtime.codexCli.codexHome = resolvePath(cfg.runtime.codexCli.codexHome);
  }

  const warnings = retired.length ? [`Retired Mouth settings are ignored; remove ${retired.join(", ")}`] : [];
  if (deprecated.length) warnings.push(`Deprecated settings ignored: ${deprecated.join(", ")}`);
  // Return diagnostics for authored candidates without polluting CLI error envelopes.
  if (authored === undefined) for (const warning of warnings) console.warn(`[config] ${warning}`);
  return { config: cfg, configPath, configFingerprint: raw === undefined ? null : createHash("sha256").update(raw).digest("hex"), warnings };
}

/** Pi providers bundled with pi-ai; a fallback may name one even when it is not configured in runtime.providers. */
const builtinPiProviders: ReadonlySet<string> = new Set(getBuiltinProviders());

/**
 * Splits an OpenClaw-style `<provider>/<model>` Pi ref. With an explicit provider only its own redundant prefix is
 * stripped, so a proxy's vendor IDs (OpenRouter's `anthropic/...`, catalogued or not) stay intact. Without one, the
 * prefix is a provider when it names a configured or built-in Pi provider. Either way a ref that is itself a model of
 * the given (else runtime) provider, such as `openrouter/auto`, stays whole.
 */
export function normalizePiModelRef(cfg: Pick<OodaConfig, "runtime">, provider: string | undefined, model: string): { provider?: string; model: string } {
  const providers = cfg.runtime.providers ?? {};
  const slash = model.indexOf("/");
  const prefix = model.slice(0, slash);
  const target = provider ?? cfg.runtime.provider;
  const split = slash > 0 && slash < model.length - 1 && (provider === undefined
    ? Object.hasOwn(providers, prefix) || builtinPiProviders.has(prefix) : prefix === provider);
  const whole = split && (Object.hasOwn(providers, target) ? providers[target].models.some(({ id }) => id === model)
    : getBuiltinModel(target as BuiltinProvider, model as never) !== undefined);
  if (!split || whole) return provider === undefined ? { model } : { provider, model };
  return { provider: prefix, model: model.slice(slash + 1) };
}

/** Only an explicit Pi override is checked. Uncatalogued providers can still resolve their own IDs. */
export function validatePiModel(cfg: OodaConfig, ref: { provider?: string; model: string }): void {
  const provider = ref.provider ?? cfg.runtime.provider;
  const models = cfg.runtime.providers?.[provider]?.models;
  if (models?.length && !models.some(({ id }) => id === ref.model)) {
    throw new Error(`Unknown model "${ref.model}" for ${provider}. Valid IDs: ${models.map(({ id }) => id).join(", ")}. Omit model to use the profile default.`);
  }
}

/**
 * Validate fallback routes beyond their schema: strings must be non-blank and a Pi target must name a provider
 * the runtime can resolve (configured in `runtime.providers`, the runtime primary, or a pi-ai built-in).
 * A Pi target's redundant `<provider>/` model prefix is stripped in place.
 */
export function validateFallbackTargets(cfg: Pick<OodaConfig, "runtime">, targets: readonly FallbackTarget[] | undefined, field: string): void {
  if (targets === undefined) return;
  if (!Array.isArray(targets)) throw new Error(`${field} must be an array of fallback targets`);
  for (const [index, target] of targets.entries()) {
    const where = `${field}[${index}]`;
    if (!Check(fallbackTargetSchema, target)) throw new Error(`Invalid fallback target at ${where}`);
    if (target.model !== undefined && !target.model.trim()) throw new Error(`${where}.model must not be blank`);
    if (target.runner !== "pi") continue;
    const provider = target.provider.trim();
    if (!provider) throw new Error(`${where}.provider must not be blank`);
    const configured = Object.keys(cfg.runtime.providers ?? {});
    if (configured.length && !Object.hasOwn(cfg.runtime.providers, provider) && provider !== cfg.runtime.provider
      && !builtinPiProviders.has(provider)) {
      throw new Error(`${where}.provider references unknown Pi provider "${provider}"`);
    }
    target.model = normalizePiModelRef(cfg, provider, target.model).model;
  }
}

/** Cross-field validation that the per-section schemas cannot express. */
function validateConfig(cfg: OodaConfig): void {
  validateFallbackTargets(cfg, cfg.runtime.fallbacks, "runtime.fallbacks");
  for (const [name, profile] of Object.entries(cfg.subagents.profiles)) {
    validateFallbackTargets(cfg, profile.fallbacks, `subagents.profiles.${name}.fallbacks`);
  }
}

export function ensureHarnessDirs(cfg: OodaConfig): void {
  fs.mkdirSync(cfg.agent.stateDir, { recursive: true, mode: 0o700 });
  const dirs = [
    cfg.agent.workspace,
    ...cfg.agent.skillsDirs,
  ];
  for (const d of dirs) {
    fs.mkdirSync(d, { recursive: true });
  }
}

export function isSharedAudience(chatType?: Principal["chatType"]): boolean {
  return chatType === "channel" || chatType === "group";
}

export function matchesPrincipalList(list: string[], principal: Principal,
  { kind = "deny", requireVerified = false }: { kind?: "deny" | "legacy" | "identity" | "surface"; requireVerified?: boolean } = {},
): boolean {
  if (!list || list.length === 0) return false;
  const canMatchIdentity = kind === "deny" || canMatchGrant(principal, requireVerified);
  if (kind === "legacy" && !canMatchIdentity) return false;
  for (const entry of list) {
    const rule = entry.trim();
    if (!rule) continue;
    if (rule === "*") return true;
    if (rule.startsWith("person:")) {
      if (principal.senderVerified === true && principal.personId === rule.slice(7)) return true;
      continue;
    }
    if (rule.startsWith("group:")) {
      if (principal.senderVerified === true && principal.groups?.includes(rule.slice(6))) return true;
      continue;
    }
    if (matchesPrincipalHandle(rule, principal, kind === "deny")) return true;
    if (rule === `${principal.medium}:*` && (kind === "surface" || canMatchIdentity)) return true;
    if (kind !== "surface" && canMatchIdentity && principal.userId && (rule === principal.userId || rule === `${principal.medium}:user:${principal.userId}`)) {
      return true;
    }
    if (
      kind !== "identity" && (kind === "surface" || canMatchIdentity) && principal.channelId &&
      (rule === principal.channelId ||
        rule === `${principal.medium}:channel:${principal.channelId}` ||
        (principal.chatType !== "direct" && rule === `${principal.medium}:channel:*`))
    ) {
      return true;
    }
    if (kind !== "identity" && (kind === "surface" || canMatchIdentity) && principal.chatType === "direct" && rule === `${principal.medium}:dm:*`) {
      return true;
    }
  }
  return false;
}

function canMatchGrant(principal: Principal, requireVerified: boolean): boolean {
  return principal.senderVerified === true ||
    (principal.senderVerified !== false && (!requireVerified || internalIdentityMedia.has(principal.medium)));
}

function assertWorkspaceRelative(file: string, field: string): void {
  if (path.isAbsolute(file) || path.normalize(file).split(path.sep)[0] === "..") {
    throw new Error(`${field} paths must be relative to the workspace`);
  }
}

function hasPermission(cfg: OodaConfig, principal: Principal, grant: string[] = []): boolean {
  const access = classifyPrincipal(cfg, principal);
  return access === "admin" || (access !== "denied" &&
    matchesPrincipalList(grant, principal, { kind: "legacy", requireVerified: identityGrantsEnabled(cfg) }));
}

/** @internal */
export function classifyPrincipal(cfg: OodaConfig, principal: Principal): "denied" | "admin" | "other" {
  if (matchesPrincipalList(cfg.permissions.deny, principal)) return "denied";
  const requireVerified = identityGrantsEnabled(cfg);
  if (requireVerified && principal.medium === "cli") return "admin";
  if (cfg.identities?.owner?.length && principal.senderVerified === true && principal.personId === "_owner") return "admin";
  return matchesPrincipalList(cfg.permissions.admin, principal, { kind: "legacy", requireVerified }) ? "admin" : "other";
}

export function isAdminPrincipal(cfg: OodaConfig, principal: Principal): boolean {
  return classifyPrincipal(cfg, principal) === "admin";
}

/**
 * A medium-verified sender who is the owner: `identities.owner` when configured, otherwise a permissions
 * admin. Never inferred from an unverified claim or a conversation's peer ID.
 */
export function isVerifiedOwner(cfg: OodaConfig, identities: Pick<IdentitySnapshot, "enrichPrincipal">, principal: Principal): boolean {
  if (principal.senderVerified !== true) return false;
  const enriched = identities.enrichPrincipal(rawPrincipal(principal));
  return cfg.identities?.owner?.length
    ? enriched.personId === "_owner" || matchesPrincipalList(cfg.identities.owner, enriched)
    : isAdminPrincipal(cfg, enriched);
}

/** The newest verified owner DM on a usable medium; its verified event must belong to that DM (not a sessions_send). */
export function findOwnerDirectConversation(verified: Array<{ conversation: ConversationRecord; principal: Principal }>,
  isOwner: (principal: Principal) => boolean, hasMedium: (medium: string) => boolean): ConversationRecord | undefined {
  return verified.find(({ conversation, principal }) => conversation.nativeChannelId && hasMedium(conversation.medium)
    && principal.medium === conversation.medium
    && ((principal.channelId != null && principal.channelId === conversation.nativeChannelId)
      || (conversation.nativePeerId != null && principal.userId === conversation.nativePeerId))
    && isOwner(principal))?.conversation;
}

export function findSubagentProfile(cfg: Pick<OodaConfig, "subagents">, name: string): SubagentProfileConfig | undefined {
  return Object.hasOwn(cfg.subagents.profiles, name) ? cfg.subagents.profiles[name] : undefined;
}

/** Identity-scoped tool access is on once any identity, tool-access, or surface-ceiling config exists. */
export function identityGrantsEnabled(cfg: OodaConfig): boolean {
  return cfg.identities !== undefined || cfg.toolAccess !== undefined || cfg.surfaceCeilings !== undefined;
}

export function canManageCron(cfg: OodaConfig, principal: Principal): boolean {
  return hasPermission(cfg, principal, cfg.permissions.cron.allowFrom);
}

export function canRunCommandCron(cfg: OodaConfig, principal: Principal): boolean {
  return hasPermission(cfg, principal, cfg.permissions.cron.allowCommandPayload);
}

export function canManageAllCrons(cfg: OodaConfig, principal: Principal): boolean {
  return hasPermission(cfg, principal, cfg.permissions.cron.manageAll);
}
