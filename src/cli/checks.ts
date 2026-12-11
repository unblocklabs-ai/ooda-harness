import fs from "node:fs";
import path from "node:path";
import { findUnknownConfigKeys, getPackageVersion, stateDbPath } from "../config.ts";
import { loadAuthoritySnapshot } from "../control-bundle.ts";
import { authoredObject, loadCliConfig as loadConfig, readAuthored } from "./authored.ts";
import { errorMessage } from "../core/errors.ts";
import { heartbeatInstructions, readCronJobs, validateCronPolicyReferences } from "../cron/read.ts";
import { inspectPlugin } from "../plugins/loader.ts";
import { CURRENT_SCHEMA_VERSION, StateDb } from "../store/db.ts";
import type { OodaConfig } from "../types.ts";
import { ToolPolicyResolver } from "../tool-policy.ts";
import { checkBin, daemonStatus, serviceFor } from "./host.ts";
import { nodeVersionOk, unitNodePath } from "./service.ts";
import { inspectToolCatalog } from "./tool-catalog.ts";

type Check = { id: string; status: "pass" | "warn" | "fail"; detail: string; fix?: string };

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

export async function doctorReport(configPath: string, preflight: boolean) {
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
  // The runner plugin's own `config.command` wins over the legacy runtime.*Cli setting (as the daemon resolves it).
  const pluginCommand = (id: string) => {
    const command = plugins.find((plugin) => plugin.id === id)?.config?.command;
    return typeof command === "string" && command.trim() ? command : undefined;
  };
  const binaries = {
    claude: preflight ? null : checkBin(pluginCommand("ooda-runner-claude") ?? config?.runtime.claudeCli.command ?? "claude"),
    codex: preflight ? null : checkBin(pluginCommand("ooda-runner-codex") ?? config?.runtime.codexCli.command ?? "codex"),
    chrome: preflight ? null : checkBin("google-chrome-stable") ?? checkBin("google-chrome") ?? checkBin("chromium")
      ?? checkBin("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"),
  };
  if (config) {
    try {
      const authority = loadAuthoritySnapshot(config, configPath);
      const { identities, bundle } = authority;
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
      try { validateCronPolicyReferences(config, readCronJobs(dbPath, { inspect: true })); }
      catch (err) { checks.push({ id: "cron-tool-policy", status: "fail", detail: errorMessage(err) }); }
    }
    if (!preflight) {
      checks.push(checkService(config, configPath));
      let detail = "Daemon not reachable";
      let status: Check["status"] = "warn";
      try {
        const live = await daemonStatus(config);
        if (live) {
          const installed = getPackageVersion();
          status = live.version === installed ? "pass" : "warn";
          detail = `Daemon ${live.version ?? "(unknown)"}; CLI ${installed}`;
        }
      } catch (err) { status = "warn"; detail = errorMessage(err); }
      checks.push({ id: "version-sync", status, detail });
    }
  }
  if (!preflight) {
    const missing = Object.entries(binaries).filter(([, binary]) => !binary).map(([name]) => name);
    checks.push({ id: "binaries", status: missing.length ? "warn" : "pass",
      detail: missing.length ? `Optional binaries not found: ${missing.join(", ")}` : "Claude, Codex and Chrome found" });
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
