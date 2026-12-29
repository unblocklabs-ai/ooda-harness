import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { findOwnerDirectConversation, findUnknownConfigKeys, getPackageVersion, isVerifiedOwner, stateDbPath } from "../config.ts";
import { loadAuthoritySnapshot } from "../control-bundle.ts";
import { authoredObject, loadCliConfig as loadConfig, readAuthored } from "./authored.ts";
import { errorMessage } from "../core/errors.ts";
import { heartbeatInstructions, readCronJobs, validateCronPolicyReferences } from "../cron/read.ts";
import { inspectPlugin } from "../plugins/loader.ts";
import { CURRENT_SCHEMA_VERSION, StateDb } from "../store/db.ts";
import { inspectReadOnly, listVerifiedDirectConversations } from "../store/records.ts";
import type { IdentitySnapshot } from "../identities.ts";
import type { CronJob, OodaConfig, PluginConfig } from "../types.ts";
import { ToolPolicyResolver } from "../tool-policy.ts";
import { checkBin, daemonStatus, serviceFor, type DaemonStatus } from "./host.ts";
import { nodeVersionOk, unitNodePath } from "./service.ts";
import { inspectToolCatalog } from "./tool-catalog.ts";

export type Check = { id: string; status: "pass" | "warn" | "fail"; detail: string; fix?: string };

export function checkUnknownKeys(raw: unknown): Check {
  const keys = findUnknownConfigKeys(raw);
  return {
    id: "config-unknown-keys", status: keys.length ? "warn" : "pass",
    detail: keys.length ? `Unknown config keys: ${keys.join(", ")}` : "No unknown config keys",
  };
}

function checkService(config: OodaConfig, configPath: string): Check {
  const id = "service-unit";
  if (process.platform !== "darwin" && process.platform !== "linux") {
    return { id, status: "warn", detail: `No service manager for ${process.platform}` };
  }
  const unit = serviceFor(config, configPath).unitPath();
  if (!fs.existsSync(unit)) return { id, status: "warn", detail: `Service not installed: ${unit}`, fix: "ooda service install" };
  try {
    const node = unitNodePath(fs.readFileSync(unit, "utf8"), process.platform === "darwin");
    if (!node || !path.isAbsolute(node) || !fs.statSync(node).isFile()) throw new Error(`Invalid node path: ${node ?? "(missing)"}`);
    fs.accessSync(node, fs.constants.X_OK);
    return { id, status: "pass", detail: unit };
  } catch (err) {
    return { id, status: "fail", detail: `${unit}: ${errorMessage(err)}`, fix: "ooda service install --node <path> --replace" };
  }
}

/** Live degradation a reachable daemon reports: failed plugins, open incidents, degraded components, unknown deliveries. */
/**
 * Where owner alerts land. `ownerDm`: the verified owner DM's medium, null for none, undefined when the state DB could
 * not be read. `mediums`: the running daemon's registered mediums (undefined when it is not reachable).
 */
export function ownerDeliveryCheck(target: OodaConfig["ownerDelivery"], ownerDm: string | null | undefined,
  mediums: string[] | undefined): Check {
  const id = "owner-delivery";
  const fix = 'Set "ownerDelivery": { "medium": "<medium>", "channelId": "<owner DM channel>" } in ooda.json, or DM the agent once as the owner';
  const dm = ownerDm ? `the verified owner DM on ${ownerDm}` : ownerDm === null ? "no verified owner DM" : "an unknown owner DM (state DB missing or unreadable)";
  if (target && mediums && !mediums.includes(target.medium)) {
    return { id, status: "warn", fix: `Set ownerDelivery.medium to one of: ${mediums.join(", ") || "(none registered)"}`,
      detail: `ownerDelivery.medium "${target.medium}" is not registered with the daemon; owner alerts fall back to ${dm}` };
  }
  if (target) return { id, status: "pass", detail: `ownerDelivery: ${target.medium} ${target.channelId}${mediums ? "" : " (medium not checked: daemon not reachable)"}` };
  if (ownerDm) return { id, status: "pass", detail: `Verified owner DM on ${ownerDm}` };
  return { id, status: "warn", fix, detail: ownerDm === null
    ? "No ownerDelivery target and no verified owner DM: health alerts and owner notices fail with owner_unreachable"
    : "No ownerDelivery target, and the owner DM could not be checked: the state DB is missing or unreadable" };
}

/** Who may use everything: wildcard cron grants, and external senders with no tool policy in front of them. */
export function wildcardAuthorityCheck(config: OodaConfig): Check {
  const { cron, admin } = config.permissions;
  const open = (["allowFrom", "allowCommandPayload", "manageAll"] as const).filter((key) => cron[key].some((rule) => rule.trim() === "*"));
  const exposed = config.toolAccess ? config.toolAccess.filter(({ who, policy }) => (who === undefined || who.includes("*")) && (policy === "full"
    || config.toolPolicies?.[policy]?.allow.includes("*") && !config.toolPolicies[policy].deny?.includes("process"))).map(({ policy }) => policy) : undefined;
  const issues = [
    open.length ? `permissions.cron.${open.join(", permissions.cron.")} allow "*": any admitted sender can ${open.includes("allowCommandPayload")
      ? "schedule shell commands" : "manage cron jobs"}` : "",
    exposed === undefined ? "toolAccess is not set: any admitted sender gets every tool, including shell and files"
      : exposed.length ? `toolAccess gives "*" the policy ${exposed.join(", ")}, which includes process` : "",
  ].filter(Boolean);
  return { id: "wildcard-authority", status: issues.length ? "warn" : "pass", detail: issues.length ? issues.join("\n") : "Cron and tool authority are scoped",
    ...issues.length && { fix: `${admin.length || config.identities?.owner?.length ? "" : "Set permissions.admin or identities.owner, then "}list owners in permissions.cron.* and give "*" a restricted policy in toolAccess` } };
}

/** iMessage has no native mentions: a group that requires one but has no pattern to match drops every message. */
export function imessageMentionCheck(config: OodaConfig): Check | undefined {
  const plugin = config.plugins.find(({ id, package: pkg, enabled }) => enabled !== false && (id === "ooda-imsg" || pkg.endsWith("/ooda-imsg")));
  if (!plugin) return undefined;
  const { groupPolicy, requireMention, mentionPatterns, chats } = plugin.config ?? {};
  const rules = Object.entries((chats ?? {}) as Record<string, { enabled?: boolean; requireMention?: boolean } | null>);
  const fallback = rules.find(([key]) => key === "*")?.[1]?.requireMention ?? requireMention ?? true;
  const required = fallback !== false || rules.some(([, rule]) => rule?.enabled !== false && rule?.requireMention === true);
  const id = "imessage-mentions";
  if (groupPolicy === "disabled" || !required) return { id, status: "pass", detail: "No iMessage group needs a mention" };
  return Array.isArray(mentionPatterns) && mentionPatterns.some((item) => typeof item === "string" && item.trim())
    ? { id, status: "pass", detail: `${mentionPatterns.length} iMessage mention pattern(s)` }
    : { id, status: "warn", detail: "iMessage groups require a mention but mentionPatterns is empty: every group message is dropped silently",
      fix: `Set mentionPatterns (for example ["${config.agent.name.toLowerCase()}"]) or requireMention: false in the ${plugin.id} plugin config` };
}

/** Enabled jobs (and the heartbeat) that announce to the owner or to nowhere, so nobody receives them. */
export function cronOwnerDeliveryCheck(config: OodaConfig, jobs: CronJob[]): Check {
  const id = "cron-owner-delivery";
  const { enabled, targetChannel } = config.cron.heartbeat;
  const lost = [
    ...jobs.filter((job) => job.enabled && job.deliveryMode === "announce" && (!job.deliveryChannel?.trim() || job.deliveryChannel === "owner"))
      .map((job) => `cron job ${job.id} (${job.name})`),
    ...enabled && targetChannel === "owner" ? ["cron.heartbeat"] : [],
  ];
  if (!lost.length) return { id, status: "pass", detail: "Every announcing cron job names a destination" };
  const owner = config.ownerDelivery;
  return { id, status: "warn", detail: `Announces to the owner without a destination${owner ? "" : ", and ownerDelivery is not set"}: ${lost.join(", ")}`,
    fix: `${owner ? "" : "Set ownerDelivery, then "}run ooda cron update <id> --medium ${owner?.medium ?? "<medium>"} --channel ${owner?.channelId ?? "<owner DM>"}` };
}

export function daemonHealthCheck(live: DaemonStatus): Check {
  const incidents = live.healthIncidents ?? [];
  const issues = [
    live.failedPlugins?.length ? `failed plugins: ${live.failedPlugins.join(", ")}` : "",
    incidents.length ? `open incidents: ${incidents.map(({ scopeKey, component }) =>
      component && component !== scopeKey ? `${scopeKey} (${component})` : scopeKey).join(", ")}` : "",
    live.degradedComponents?.length ? `degraded: ${live.degradedComponents.map(({ component }) => component).join(", ")}` : "",
    live.failedDeliveries ? `${live.failedDeliveries} failed deliveries` : "",
    live.unknownDeliveries ? `${live.unknownDeliveries} unknown deliveries (never retried; reconcile by hand)` : "",
  ].filter(Boolean);
  return issues.length
    ? { id: "daemon-health", status: "warn", detail: issues.join("; "),
      fix: "ooda health incidents --open | ooda deliveries list --state unknown --state failed (then ooda health close / ooda deliveries resolve)" }
    : { id: "daemon-health", status: "pass", detail: "No failed plugins, open incidents, degraded components or delivery issues" };
}

const runners = {
  "claude-cli": { plugin: "ooda-runner-claude", bin: "claude", args: ["auth", "status"], login: 'Run "claude auth login"', legacy: "claudeCli",
    // The same login store the runner plugin uses (packages/ooda-runner-claude, packages/ooda-runner-codex).
    env: (config: Record<string, unknown>) => typeof config.configDir === "string" ? { CLAUDE_CONFIG_DIR: config.configDir } : {} },
  "codex-cli": { plugin: "ooda-runner-codex", bin: "codex", args: ["login", "status"], login: 'Run "codex login"', legacy: "codexCli",
    env: (config: Record<string, unknown>) => typeof config.codexHome === "string" && config.codexHome ? { CODEX_HOME: config.codexHome } : {} },
  "agy-cli": { plugin: "ooda-runner-agy", bin: "agy", args: ["login", "--status"],
    login: 'Run "agy login" (or "agy login --no-browser" over SSH)', legacy: "agyCli", env: () => ({}) },
} as const;

/**
 * Is a CLI runner the config actually routes to logged in? Checks enabled runner plugins named by
 * runtime.backend, runtime.fallbacks, subagents.defaultBackend, or any subagents.profiles.*.runner.
 * Probe output is parsed, never echoed.
 */
function runnerAuthCheck(config: OodaConfig, plugins: PluginConfig[], runner: keyof typeof runners, bin: string | null,
  timeoutMs: number): Check | undefined {
  const { plugin, args, login, legacy, env } = runners[runner];
  const primary = config.runtime.backend === runner;
  const enabled = plugins.find(({ id }) => id === plugin);
  const subagentUses = config.subagents.defaultBackend === runner
    || Object.values(config.subagents.profiles ?? {}).some((profile) => profile.runner === runner);
  if (!bin || timeoutMs <= 0 || !enabled
    || (!primary && !subagentUses && !config.runtime.fallbacks?.some((target) => target.runner === runner))) return undefined;
  const id = `${runner}-auth`;
  const unauthed = (detail: string): Check => ({ id, status: primary ? "fail" : "warn", detail, fix: login });
  // The plugin's own config wins over the legacy runtime.*Cli block, as the daemon merges them.
  const merged: Record<string, unknown> = { ...config.runtime[legacy], ...enabled.config };
  const result = spawnSync(bin, args, { encoding: "utf8", timeout: timeoutMs, killSignal: "SIGKILL", stdio: ["ignore", "pipe", "ignore"],
    env: { ...process.env, ...env(merged) } });
  const probe = `\`${args.join(" ")}\``;
  const code = (result.error as NodeJS.ErrnoException | undefined)?.code;
  if (code) {
    return { id, status: "warn", detail: `Could not check the ${runner} login: ${code === "ETIMEDOUT"
      ? `${probe} timed out after ${timeoutMs} ms` : code}`, fix: "Raise or disable it with ooda doctor --auth-timeout <sec> (0 = skip)" };
  }
  // A crash (killed by a signal) says nothing about the login: warn, even for the primary runner.
  if (result.status === null) return { id, status: "warn", detail: `Could not check the ${runner} login: ${probe} was killed by ${result.signal}` };
  if (runner !== "claude-cli") {
    return result.status === 0 ? { id, status: "pass", detail: `${runner} is logged in` }
      : unauthed(`${runner} is not logged in (${probe} exited ${result.status})`);
  }
  let loggedIn: unknown;
  try { loggedIn = (JSON.parse(result.stdout) as { loggedIn?: unknown })?.loggedIn; } catch { /* reported below */ }
  if (loggedIn === true && result.status === 0) return { id, status: "pass", detail: "claude-cli is logged in" };
  // Only a clean `loggedIn: false` is a definite logout; a non-zero exit without it is a crash, not a verdict.
  if (loggedIn === false) return unauthed(`claude-cli is not logged in (${probe} exited ${result.status})`);
  return { id, status: "warn", detail: `Could not determine the claude-cli login: ${probe} exited ${result.status} without a loggedIn field` };
}

/**
 * Can each runtime.fallbacks route run when failover reaches it? Inspects config, enabled plugins, binaries and Pi's
 * offline model registry only (never a model call): a CLI route needs its runner plugin and binary (its login is probed
 * by runnerAuthCheck); a Pi route needs a model the runner would resolve (built-in catalog or runtime.providers) and,
 * for a configured provider, a non-empty key when one is set or required (or a stored `ooda auth` credential).
 */
export async function fallbackRoutesCheck(config: OodaConfig, plugins: PluginConfig[],
  binaries: { claude: string | null; codex: string | null; agy: string | null } | null): Promise<Check | undefined> {
  const fallbacks = config.runtime.fallbacks ?? [];
  if (!fallbacks.length) return undefined;
  // The Pi runner's own lookup: the bundled catalog plus runtime.providers, without refreshing over the network.
  const pi = fallbacks.some(({ runner }) => runner === "pi") ? await Promise.all([import("../runners/pi-runner.ts"),
    import("@earendil-works/pi-coding-agent")]).then(async ([{ createPiModelRuntime, piAuthPath }, { ModelRegistry, readStoredCredential }]) => ({
    registry: new ModelRegistry(await createPiModelRuntime(config.runtime.providers)),
    stored: (provider: string) => readStoredCredential(provider, piAuthPath(config.agent.stateDir)) !== undefined,
  })).catch(errorMessage) : undefined;
  const issues = fallbacks.flatMap((target, index) => {
    const where = `runtime.fallbacks[${index}] (${target.runner === "pi" ? `pi:${target.provider}/${target.model}` : target.runner})`;
    if (target.runner !== "pi") {
      const { plugin, bin } = runners[target.runner];
      if (!plugins.some(({ id }) => id === plugin)) return [`${where}: runner plugin ${plugin} is not enabled, so failover skips it`];
      return binaries && !binaries[bin] ? [`${where}: ${target.runner} binary not found`] : [];
    }
    const provider = Object.hasOwn(config.runtime.providers, target.provider) ? config.runtime.providers[target.provider] : undefined;
    // A credential from `ooda auth login` stands in for a missing or empty configured key.
    const stored = typeof pi === "object" && pi.stored(target.provider);
    return [
      ...stored ? [] : provider?.apiKey === "" ? [`${where}: runtime.providers.${target.provider}.apiKey is empty (unset environment variable?)`]
        : provider?.authHeader && !provider.apiKey ? [`${where}: runtime.providers.${target.provider} sends an auth header but has no apiKey`] : [],
      ...typeof pi === "string" ? [`${where}: Pi model registry could not load: ${pi}`]
        : pi?.registry.find(target.provider, target.model) ? []
        : [`${where}: model is unknown to Pi (not in its built-in catalog or runtime.providers.${target.provider}.models)`],
    ];
  });
  return issues.length
    ? { id: "runtime-fallbacks", status: "warn", detail: issues.join("\n"), fix: "Fix or remove the listed runtime.fallbacks routes" }
    : { id: "runtime-fallbacks", status: "pass", detail: `${fallbacks.length} fallback route(s) resolvable` };
}

/** The runner CLIs the daemon would launch: a runner plugin's own `config.command` wins over the legacy runtime.*Cli setting. */
export function runnerBinaries(config: OodaConfig | undefined, plugins: PluginConfig[]) {
  const pluginCommand = (id: string) => {
    const command = plugins.find((plugin) => plugin.id === id)?.config?.command;
    return typeof command === "string" && command.trim() ? command : undefined;
  };
  return {
    claude: checkBin(pluginCommand("ooda-runner-claude") ?? config?.runtime.claudeCli.command ?? "claude"),
    codex: checkBin(pluginCommand("ooda-runner-codex") ?? config?.runtime.codexCli.command ?? "codex"),
    agy: checkBin(pluginCommand("ooda-runner-agy") ?? config?.runtime.agyCli.command ?? "agy"),
  };
}

export async function doctorReport(configPath: string, preflight: boolean, { authTimeoutMs = 5_000 }: { authTimeoutMs?: number } = {}) {
  const [major, minor] = process.versions.node.split(".").map(Number);
  const nodeOk = nodeVersionOk(major, minor);
  const configExists = fs.existsSync(configPath);
  const checks: Check[] = [{ id: "node-engine", status: nodeOk ? "pass" : "fail", detail: `${process.version} (requires >=22.19.0)` }];
  let config: OodaConfig | undefined;
  try {
    ({ config } = loadConfig(configPath, { required: preflight }));
    checks.push({ id: "config-valid", status: "pass", detail: configExists ? configPath : "Using defaults; no config file" });
  } catch (err) {
    checks.push({ id: "config-valid", status: "fail", detail: `${configPath}: ${errorMessage(err)}` });
  }
  try { checks.push(checkUnknownKeys(authoredObject(configPath, readAuthored(configPath)))); }
  catch { /* The config-valid check reports parse and read failures. */ }

  const plugins = config?.plugins.filter((plugin) => plugin.enabled !== false) ?? [];
  const binaries = {
    ...preflight ? { claude: null, codex: null, agy: null } : runnerBinaries(config, plugins),
    chrome: preflight ? null : checkBin("google-chrome-stable") ?? checkBin("google-chrome") ?? checkBin("chromium")
      ?? checkBin("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"),
  };
  if (config) {
    let identities: IdentitySnapshot | undefined;
    try {
      const authority = loadAuthoritySnapshot(config, configPath);
      const { bundle } = authority;
      identities = authority.identities;
      config = authority.config;
      const catalog = await inspectToolCatalog(config, preflight).catch(() => inspectToolCatalog(authority.config, true));
      const resolver = new ToolPolicyResolver(config, identities, () => catalog.tools);
      if (catalog.complete) resolver.validateCatalog();
      const warnings = resolver.diagnostics(catalog.complete);
      checks.push({ id: "identity-and-tool-policy", status: warnings.length ? "warn" : "pass", detail: warnings.length
        ? warnings.join("\n") : `${identities.identityFiles.length} identity file(s); ${catalog.source} tool catalog checked` });
      if (bundle.file) checks.push({ id: "control-bundle", status: bundle.version === null ? "warn" : "pass",
        detail: bundle.version === null ? `Optional bundle absent: ${bundle.file}` : `Version ${bundle.version}; SHA-256 ${bundle.fingerprint}` });
    } catch (err) {
      checks.push({ id: "identity-and-tool-policy", status: "fail", detail: errorMessage(err) });
    }
    const { cron, agent } = config;
    if (cron.enabled && cron.heartbeat.enabled && cron.heartbeat.everySec > 0) {
      const file = path.resolve(agent.workspace, cron.heartbeat.file);
      let readable = false;
      try { readable = fs.statSync(file).isFile() && Boolean(heartbeatInstructions(fs.readFileSync(file, "utf8"))); }
      catch { /* An unreadable heartbeat file cannot provide instructions. */ }
      if (!readable) checks.push({ id: "heartbeat-file", status: "warn", detail: `missing_instructions: heartbeat file missing, empty or unreadable: ${file}` });
    }
    // A doctor warning, not a load error: an upgraded node must still boot. Announcing heartbeats fail until it is fixed.
    if (cron.heartbeat.targetChannel?.trim() && !cron.heartbeat.targetMedium?.trim()) {
      checks.push({ id: "heartbeat-target", status: "warn",
        detail: "cron.heartbeat.targetMedium is required when cron.heartbeat.targetChannel is set; heartbeat announcements fail until it is" });
    }
    checks.push(wildcardAuthorityCheck(config));
    const mentions = imessageMentionCheck(config);
    if (mentions) checks.push(mentions);
    const fallbackCheck = await fallbackRoutesCheck(config, plugins, preflight ? null : binaries);
    if (fallbackCheck) checks.push(fallbackCheck);
    const failures: string[] = [];
    for (const plugin of plugins) {
      try { await inspectPlugin(plugin, path.dirname(configPath)); }
      catch (err) { failures.push(`${plugin.id}: ${errorMessage(err)}`); }
    }
    checks.push({ id: "plugins-preflight", status: failures.length ? "fail" : "pass",
      detail: failures.length ? failures.join("\n") : `${plugins.length} enabled plugins checked` });
    const dbPath = stateDbPath(config);
    const dbCheck = preflight ? "sqlite-schema" : "sqlite-integrity";
    let inspectCronPolicies = false;
    try {
      const inspection = preflight ? undefined : StateDb.inspectDatabase(dbPath);
      const version = inspection ? inspection.schemaVersion : StateDb.inspectSchema(dbPath);
      const invalid = (inspection?.exists && !inspection.validOodaSchema) ||
        (version !== null && (!Number.isSafeInteger(version) || version < 0 || version > CURRENT_SCHEMA_VERSION));
      const detail = invalid && inspection ? inspection.error ?? inspection.quickCheck?.detail ?? "Not an OODA database"
        : version === null ? "No database yet" : `Schema ${version} (supports up to ${CURRENT_SCHEMA_VERSION})`;
      checks.push({ id: dbCheck, status: invalid ? "fail" : "pass", detail });
      inspectCronPolicies = !invalid && version !== null;
    } catch (err) {
      checks.push({ id: dbCheck, status: "fail", detail: `${dbPath}: ${errorMessage(err)}` });
    }
    if (inspectCronPolicies) {
      try {
        const jobs = readCronJobs(dbPath, { inspect: true });
        checks.push(cronOwnerDeliveryCheck(config, jobs));
        validateCronPolicyReferences(config, jobs);
      } catch (err) { checks.push({ id: "cron-tool-policy", status: "fail", detail: errorMessage(err) }); }
    }
    // Health alerts and owner notices go to a registered `ownerDelivery` medium, else to a verified owner DM.
    let ownerDm: string | null | undefined; // undefined: the state DB is missing or unreadable
    if (identities && inspectCronPolicies) {
      const live = config;
      try {
        ownerDm = inspectReadOnly(dbPath, (db) => findOwnerDirectConversation(listVerifiedDirectConversations(db),
          (principal) => isVerifiedOwner(live, identities, principal), () => true)?.medium) ?? null;
      } catch { /* Unknown; the sqlite check reports why. */ }
    }
    let liveMediums: string[] | undefined;
    if (!preflight) {
      checks.push(checkService(config, configPath));
      let detail = "Daemon not reachable";
      let status: Check["status"] = "warn";
      try {
        const live = await daemonStatus(config);
        if (live) {
          if (Array.isArray(live.mediums)) liveMediums = live.mediums.filter((medium) => typeof medium === "string");
          const installed = getPackageVersion();
          status = live.version === installed ? "pass" : "warn";
          detail = `Daemon ${live.version ?? "(unknown)"}; CLI ${installed}`;
          checks.push(daemonHealthCheck(live));
        }
      } catch (err) { status = "warn"; detail = errorMessage(err); }
      checks.push({ id: "version-sync", status, detail });
      for (const check of [runnerAuthCheck(config, plugins, "claude-cli", binaries.claude, authTimeoutMs),
        runnerAuthCheck(config, plugins, "codex-cli", binaries.codex, authTimeoutMs),
        runnerAuthCheck(config, plugins, "agy-cli", binaries.agy, authTimeoutMs)]) if (check) checks.push(check);
    }
    if (identities) checks.push(ownerDeliveryCheck(config.ownerDelivery, ownerDm, liveMediums));
  }
  if (!preflight) {
    // Antigravity is opt-in: a missing `agy` matters only to a config that uses it.
    const usesAgy = plugins.some(({ id }) => id === runners["agy-cli"].plugin) || config?.runtime.backend === "agy-cli"
      || config?.runtime.fallbacks?.some(({ runner }) => runner === "agy-cli") === true;
    const missing = Object.entries(binaries).filter(([name, binary]) => !binary && (name !== "agy" || usesAgy)).map(([name]) => name);
    checks.push({ id: "binaries", status: missing.length ? "warn" : "pass",
      detail: missing.length ? `Optional binaries not found: ${missing.join(", ")}` : `Claude, Codex${binaries.agy ? ", Antigravity" : ""} and Chrome found` });
  }
  return {
    ok: !checks.some(({ status }) => status === "fail"),
    supportedSchemaVersion: CURRENT_SCHEMA_VERSION,
    nodeVersion: process.version, platform: process.platform, configPath, configExists,
    agent: config?.agent.id ?? null, backend: config?.runtime.backend ?? null,
    provider: config?.runtime.provider ?? null, model: config?.runtime.model ?? null, binaries,
    plugins: plugins.map(({ id, package: pkg }) => ({ id, package: pkg })),
    codexLbKeySet: Boolean(process.env.CODEX_LB_API_KEY), anthropicKeySet: Boolean(process.env.ANTHROPIC_API_KEY),
    geminiKeySet: Boolean(process.env.GEMINI_API_KEY), checks,
  };
}
