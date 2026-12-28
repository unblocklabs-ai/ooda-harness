import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { expandHome, loadEnvFileIfExists } from "../config.ts";
import { linuxProcessStartId } from "../core/process-identity.ts";
import { authoredObject, readAuthored } from "./authored.ts";
import type { OodaConfig } from "../types.ts";
import { optionalIpc } from "./context.ts";
import { atomicWrite, realpath, syncDirectory } from "./config-file.ts";
import { CliError, EXIT } from "./errors.ts";
import { ipcJson } from "./ipc.ts";
import { rotateLogIfNeeded, serviceLogNames } from "./logs.ts";
import { createServiceManager, type ServiceManager } from "./service.ts";

export interface DaemonStatus extends Record<string, unknown> {
  pid?: number;
  version?: string;
  activeTurns?: unknown[];
  activeConversations?: string[];
  runningChildRuns?: number;
  runningCronRuns?: number;
  pendingIngress?: number;
  backgroundProcesses?: number;
  pendingReplies?: number;
  mediumStates?: { id: string; state: string; lastError: string | null }[];
  failedDeliveries?: number;
  activeReloads?: number;
  failedPlugins?: string[];
  runtimePath?: string;
  configFingerprint?: string | null;
  controlBundleVersion?: number | null;
  controlBundleFingerprint?: string | null;
  restartRequired?: string[];
  plugins?: Array<{ id: string; package?: string; enabled?: boolean; loaded?: boolean; version?: string | null }>;
  healthIncidents?: Array<{ scopeKey: string; component?: string }>;
  degradedComponents?: Array<{ component: string }>;
  unknownDeliveries?: number;
}

export function socketPath(config: OodaConfig): string | null {
  return config.api.enabled ? config.api.socketPath : null;
}

export function requireSocket(config: OodaConfig): string {
  const socket = socketPath(config);
  if (!socket) throw new CliError("DAEMON_UNREACHABLE", "A Unix socket is required for supervised health checks", EXIT.UNREACHABLE);
  return socket;
}

export function daemonStatus(config: OodaConfig, timeoutMs = 1_000, signal?: AbortSignal): Promise<DaemonStatus | undefined> {
  return optionalIpc(ipcJson<DaemonStatus>(socketPath(config), "GET", "/status", undefined, { timeoutMs, signal }));
}

// Legacy daemons have no lock identity sidecar or runtime/config identity in /status.
export function daemonStartId(pid: number): string | null {
  try {
    if (process.platform === "linux") return linuxProcessStartId(pid, false);
    if (process.platform === "darwin") {
      const ps = spawnSync("/bin/ps", ["-o", "lstart=", "-p", String(pid)], {
        env: { ...process.env, LC_ALL: "C", TZ: "UTC" }, encoding: "utf8", timeout: 1_000,
      });
      return ps.status === 0 ? ps.stdout.trim() || null : null;
    }
  } catch { /* Process already exited, or identity unavailable. */ }
  return null;
}

export async function assertLegacyWorkingDirectory(service: ServiceManager, configPath: string, authored: string | null) {
  const { agent } = authoredObject(configPath, authored);
  if (!agent || typeof agent !== "object" || !("stateDir" in agent) || typeof agent.stateDir !== "string") return;
  const stateDir = expandStateDir(agent.stateDir);
  if (path.isAbsolute(stateDir)) return;
  const oldDir = await service.workingDirectory?.();
  if (!oldDir) return;
  const old = path.resolve(oldDir, stateDir);
  const db = path.join(old, "ooda.db");
  if (!fs.statSync(db, { throwIfNoEntry: false })) return;
  const next = path.resolve(path.dirname(configPath), stateDir);
  if (realpath(next) !== fs.realpathSync(old)) throw new CliError("RELATIVE_PATH_MISMATCH",
    `The old service's database is at ${db}. Set agent.stateDir to ${old} (an absolute path) before replacing or updating the service.`,
    EXIT.ATTENTION);
}

function expandStateDir(value: string): string {
  return expandHome(value.replace(/\$\{([A-Za-z0-9_]+)\}/g, (_match, key: string) => process.env[key] ?? ""));
}

export function defaultSchemaCeiling(version: string, currentSchemaVersion: number): number {
  return /^v?0\.0\.(?:[0-2](?:[-+]|$)|3-)/.test(version) ? 0 : currentSchemaVersion;
}

export const runtimeEntry = (home: string) => path.join(home, "runtime", "node_modules", ".bin", "oodad");
export const fallbackDaemonEntry = fileURLToPath(new URL(import.meta.url.endsWith(".ts") ? "../main.ts" : "../main.js", import.meta.url));
export const invokingCliEntry = fileURLToPath(new URL(import.meta.url.endsWith(".ts") ? "../cli.ts" : "../cli.js", import.meta.url));
const launcherMarker = "// Managed by ooda-harness\n";
const launcherPath = (home: string) => path.join(home, "ooda-service.mjs");

function launcherContents(home: string): string | undefined {
  const file = launcherPath(home);
  const stat = fs.lstatSync(file, { throwIfNoEntry: false });
  if (!stat) return;
  const contents = stat.isFile() ? fs.readFileSync(file, "utf8") : "";
  if (!contents.startsWith(launcherMarker)) throw new CliError("FOREIGN_SERVICE_LAUNCHER", `Unmanaged launcher: ${file}`, EXIT.BUSY);
  return contents;
}

export function launcherFallback(home: string): string {
  const contents = launcherContents(home);
  if (!contents) return fallbackDaemonEntry;
  const literal = contents.match(/^  \? "(?:[^"\\]|\\.)*" : ("(?:[^"\\]|\\.)*");$/m)?.[1];
  const entry: unknown = literal && JSON.parse(literal);
  if (typeof entry !== "string" || !path.isAbsolute(entry)) throw new CliError("INVALID_SERVICE_LAUNCHER", `Invalid launcher: ${launcherPath(home)}`);
  return entry;
}

export async function prepareLauncher(home: string, configPath: string, replace: boolean, currentSchemaVersion: number) {
  const { hasUnresolvedRestore, restoreJournalPath } = await import("../store/db.ts");
  const file = launcherPath(home);
  const prior = launcherContents(home);
  const fallback = replace ? fallbackDaemonEntry : launcherFallback(home);
  const runtime = path.join(home, "runtime");
  const releases = realpath(path.join(home, "releases"));
  const contents = launcherMarker + [
    'import fs from "node:fs";',
    'import { spawnSync } from "node:child_process";',
    'import os from "node:os";',
    'import path from "node:path";',
    'import { DatabaseSync } from "node:sqlite";',
    'import { pathToFileURL } from "node:url";',
    'import { parseEnv } from "node:util";',
    // The supervisor may launch us without the CLI, even while a cutover is journaled.
    ...[expandHome, expandStateDir, loadEnvFileIfExists, readAuthored, defaultSchemaCeiling,
      restoreJournalPath, hasUnresolvedRestore, linuxProcessStartId, daemonStartId].map((fn) => fn.toString()),
    'const args = process.argv.slice(2);',
    'const flag = args.indexOf("--config");',
    `if (flag < 0) process.argv.push("--config", ${JSON.stringify(configPath)});`,
    'const configPath = path.resolve(expandHome(flag < 0 ? process.argv.at(-1) : args[flag + 1]));',
    'const configDir = path.dirname(configPath);',
    'loadEnvFileIfExists(path.join(configDir, ".env"));',
    'const config = JSON.parse(readAuthored(configPath) ?? "{}");',
    'const dbPath = path.resolve(configDir, expandStateDir(config.agent?.stateDir ?? "~/.ooda/state"), "ooda.db");',
    'const blockRestore = (message) => {',
    '  fs.writeSync(2, `${message}\\n`);',
    `  process.exit(${EXIT.ATTENTION});`,
    '};',
    'if (hasUnresolvedRestore(dbPath)) blockRestore(`Database restore pending: ${restoreJournalPath(dbPath)}. Re-run ooda restore <file>.`);',
    'for (const file of [path.join(path.dirname(dbPath), "ooda.restore.lock"), `${dbPath}.restore.lock`]) {',
    '  try {',
    '    const stat = fs.lstatSync(file, { throwIfNoEntry: false });',
    '    if (!stat) continue;',
    '    if (!stat.isFile()) throw new Error("Not a regular PID lock");',
    '    const lock = JSON.parse(fs.readFileSync(file, "utf8"));',
    '    const pid = typeof lock === "number" ? lock : lock?.pid;',
    '    if (!Number.isInteger(pid) || pid < 1 || pid > 0x7fffffff) throw new Error("Invalid PID");',
    '    try { process.kill(pid, 0); } catch (error) { if (error.code !== "EPERM") throw error; }',
    '    const startId = lock?.startId && daemonStartId(pid);',
    '    if (!startId || startId === lock.startId) blockRestore(`Database restore in progress (PID ${pid}): ${file}`);',
    '  } catch (error) {',
    '    if (error.code !== "ENOENT" && error.code !== "ESRCH") blockRestore(`Cannot check database restore lock: ${file}`);',
    '  }',
    '}',
    `const runtime = ${JSON.stringify(runtime)};`,
    'const managed = fs.lstatSync(runtime, { throwIfNoEntry: false });',
    'const entry = managed',
    `  ? ${JSON.stringify(runtimeEntry(home))} : ${JSON.stringify(fallback)};`,
    'const selected = managed ? fs.realpathSync(runtime) : path.dirname(path.dirname(fs.realpathSync(entry)));',
    'const selectedEntry = managed ? fs.realpathSync(path.join(selected, path.relative(runtime, entry))) : fs.realpathSync(entry);',
    'if (fs.existsSync(dbPath)) {',
    `  const releases = ${JSON.stringify(releases)};`,
    '  const id = path.dirname(selected) === releases ? path.basename(selected) : null;',
    '  const state = JSON.parse(readAuthored(path.join(releases, "state.json")) ?? "{}");',
    '  const tx = state.pendingTransaction;',
    '  const matches = (idInReceipt, runtimePath) => id !== null ? idInReceipt === id',
    '    : idInReceipt === null && fs.existsSync(runtimePath) && fs.realpathSync(runtimePath) === selected;',
    '  const recorded = tx && matches(tx.targetReleaseId, tx.targetRuntimePath) ? tx.targetMaxSchemaVersion',
    '    : tx && matches(tx.previousReleaseId, tx.previousRuntimePath) ? tx.previousMaxSchemaVersion',
    '    : id !== null ? state.releases?.[id]?.supportedSchemaVersion : undefined;',
    '  const manifest = path.join(managed ? path.join(selected, "node_modules", "@unblocklabs", "ooda-core") : selected, "package.json");',
    `  const max = recorded ?? defaultSchemaCeiling(JSON.parse(fs.readFileSync(manifest, "utf8")).version, ${currentSchemaVersion});`,
    '  const db = new DatabaseSync(dbPath, { readOnly: true });',
    '  let actual;',
    '  try { actual = db.prepare("PRAGMA user_version").get().user_version; } finally { db.close(); }',
    '  if (!Number.isSafeInteger(max) || max < 0 || actual > max) {',
    '    fs.writeSync(2, `Database schema ${actual} at ${dbPath} is not supported by the selected release (max ${max})\\n`);',
    `    process.exit(${EXIT.ATTENTION});`,
    '  }',
    '}',
    'process.chdir(configDir);',
    'process.argv[1] = selectedEntry;',
    'await import(pathToFileURL(selectedEntry).href);',
    "",
  ].join("\n");
  if (prior === contents) return;
  const changedDuringInstall = () => new CliError("SERVICE_OWNERSHIP_CONFLICT", `Service launcher changed during install: ${file}`, EXIT.BUSY);
  return {
    publish() {
      atomicWrite(file, contents, 0o600, () => {
        if (launcherContents(home) !== prior) throw changedDuringInstall();
      });
    },
    restore() {
      const current = launcherContents(home);
      if (current === prior) return;
      if (current !== contents) throw changedDuringInstall();
      if (prior) atomicWrite(file, prior, 0o600);
      else { fs.unlinkSync(file); syncDirectory(home); }
    },
  };
}

export const runtimeIdentity = (home: string) => fs.existsSync(path.join(home, "runtime")) ? path.join(home, "runtime")
  : path.dirname(path.dirname(realpath(launcherFallback(home))));

export function installedVersion(home: string, directory?: string): string {
  const managed = directory ?? path.join(home, "runtime");
  const file = directory !== undefined || fs.existsSync(managed)
    ? path.join(managed, "node_modules", "@unblocklabs", "ooda-core", "package.json")
    : path.join(runtimeIdentity(home), "package.json");
  const { version } = JSON.parse(fs.readFileSync(file, "utf8")) as { version?: unknown };
  if (typeof version !== "string" || !version) throw new Error(`Missing core version in ${file}`);
  return version;
}

export function serviceFor(config: OodaConfig, configPath: string, opts: { node?: string; xvfb?: string } = {}) {
  const home = path.dirname(configPath);
  return createServiceManager({ spec: {
    label: config.service.label,
    nodePath: opts.node ?? process.execPath,
    entryPath: launcherPath(home),
    configPath,
    workingDir: home,
    logsDir: path.join(home, "logs"),
    homeDir: os.homedir(),
    pathEnv: process.env.PATH ?? "/usr/local/bin:/usr/bin:/bin",
    shutdownTimeoutMs: config.runtime.shutdownTimeoutMs,
    xvfbDisplay: opts.xvfb,
  } });
}

export function rotateServiceLogs(home: string, maxBytes: number): void {
  if (process.platform !== "darwin" || maxBytes <= 0) return;
  for (const name of serviceLogNames) {
    rotateLogIfNeeded(path.join(home, "logs", name), maxBytes);
  }
}

export function checkBin(command: string): string | null {
  if (command.includes(path.sep)) {
    const file = path.resolve(command);
    try {
      fs.accessSync(file, fs.constants.X_OK);
      return fs.statSync(file).isFile() ? file : null;
    } catch { return null; }
  }
  const result = spawnSync("which", [command], { encoding: "utf8" });
  return result.status === 0 ? result.stdout.trim() : null;
}
