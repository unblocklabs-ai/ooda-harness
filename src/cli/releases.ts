import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { getPackageVersion, stateDbPath } from "../config.ts";
import { errorMessage } from "../core/errors.ts";
import { isPathInside as inside } from "../core/paths.ts";
import { pidIsLive, readLiveLockPid, readLockPid, tryPidLock } from "../core/pid-lock.ts";
import { startTimer } from "../core/timer.ts";
import { CURRENT_SCHEMA_VERSION, StateDb } from "../store/db.ts";
import type { OodaConfig } from "../types.ts";
import { authoredObject, backupAuthored, configFingerprint, loadCliConfig as loadConfig, readAuthored, replaceAuthored, validateAuthored, withCandidateConfig } from "./authored.ts";
import { atomicWrite, realpath, syncDirectory, writeJsonAtomic } from "./config-file.ts";
import { optionalIpc, usage } from "./context.ts";
import { CliError, EXIT } from "./errors.ts";
import { assertLegacyWorkingDirectory, checkBin, daemonStartId, daemonStatus, defaultSchemaCeiling, installedVersion, launcherFallback, requireSocket, rotateServiceLogs, runtimeIdentity, serviceFor, socketPath, type DaemonStatus } from "./host.ts";
import { ipcJson, quiesceDaemon, unquiesceDaemon } from "./ipc.ts";
import { ownsDaemonPid, type ServiceManager, type ServiceStatus } from "./service.ts";
import { assertRestoreSettled, snapshotDatabase, timestamp } from "./snapshots.ts";

export const CORE = "@unblocklabs/ooda-core";
export const lockstep = [CORE, ...["sdk", "browser", "decisions", "mcp", "otel", "runner-claude", "runner-codex"]
  .map((name) => `@unblocklabs/ooda-${name}`)];
export type Dependencies = Record<string, string>;
interface ReleaseInfo { configSnapshotPath: string; supportedSchemaVersion?: number }
interface StopIdentity { pid: number; startId: string | null }
interface PendingStop extends StopIdentity { startId: string; leaseToken: string; dispatched: boolean }
interface PendingTransaction {
  kind: "release" | "plugin";
  targetReleaseId: string | null;
  targetRuntimePath: string;
  targetVersion: string;
  targetMaxSchemaVersion: number;
  previousReleaseId: string | null;
  previousRuntimePath: string;
  previousVersion: string;
  previousMaxSchemaVersion: number;
  previousPid?: number | null;
  previousStartId?: string | null;
  leaseToken?: string;
  stopHandoff?: true;
  targetStartAttempted?: boolean;
  wasRunning: boolean;
  previousConfigBackup: string | null;
  previousConfigFingerprint: string | null;
  targetConfigSnapshot: string | null;
  startedAt: string;
  adoptLegacy?: boolean;
  startTarget: boolean;
  backup: string | null;
}
export interface ReleaseState {
  configPath?: string;
  current: string | null;
  previous: string | null;
  staged: string | null;
  history: string[];
  releases?: Record<string, ReleaseInfo>;
  managedBackups?: string[];
  pendingStop?: PendingStop;
  pendingTransaction?: PendingTransaction;
}
export interface Installer { install(directory: string, dependencies: Dependencies): Promise<void> }
export interface PreflightRunner { run(directory: string, configPath: string): Promise<number | void> }
export interface Clock { now(): number; sleep(ms: number): Promise<void> }
export interface GuardOptions { force?: boolean; waitSec?: number }
export interface ActivationOptions extends GuardOptions { noRestart?: boolean }
interface ReleaseOptions { installer?: Installer; preflight?: PreflightRunner; service?: ServiceManager; clock?: Clock }
interface PendingConfig { fingerprint: string | null; authored: string }
interface ReleasePlan {
  dependencies: Dependencies;
  configure?: (directory: string) => Promise<Record<string, unknown>>;
}

const exec = promisify(execFile);
const clock: Clock = { now: Date.now, sleep: async (ms) => { await delay(ms); } };
const releaseId = (id: unknown): id is string => typeof id === "string" && /^[\da-z][\da-z-]*$/i.test(id);
function publishSymlink(target: string, file: string, directory: string, type?: "dir"): void {
  const temp = `${file}.link-${randomUUID()}`;
  fs.symlinkSync(target, temp, type);
  try { fs.renameSync(temp, file); syncDirectory(directory); }
  finally { fs.rmSync(temp, { force: true }); }
}
export const exactVersion = /^\d+\.\d+\.\d+(?:-[\w.-]+)?(?:\+[\w.-]+)?$/;
const legacy = (version: string) => /^0\.0\.[0-2](?:[-+]|$)/.test(version);
/**
 * Whether `version` may predate a storage format this CLI writes (content-addressed Pi entries). Only a newer core
 * version or this exact version is assumed to read it; anything else, including unparseable versions, may not.
 */
const mayPredateSelf = (version: string, self = getPackageVersion()) => {
  if (version === self) return false;
  const core = (value: string) => /^(\d+)\.(\d+)\.(\d+)/.exec(value)?.slice(1).map(Number);
  const [target, own] = [core(version), core(self)];
  const differs = target && own ? target.findIndex((part, i) => part !== own[i]) : -1;
  return !target || !own || differs < 0 || target[differs] < own[differs];
};
/** Legacy releases cannot run doctor --preflight; optionally treat them as schema 0. */
async function tolerateLegacy(run: () => Promise<number | void>, allowLegacy: boolean): Promise<number | void> {
  try { return await run(); }
  catch (err) {
    if (allowLegacy && err instanceof CliError && err.code === "PREFLIGHT_UNSUPPORTED") return 0;
    throw err;
  }
}
export const registrySemver = (spec: string) => /^[v~^<>=*xX\d][\w.*~^<>=+| -]*$/.test(spec)
  && !/^[a-z][a-z\d._-]*$/i.test(spec.replace(/^v(?=\d)|^[xX]$/g, ""));
const validDependencyName = /^(?:@[a-z0-9][a-z0-9._-]*\/)?[a-z0-9][a-z0-9._-]*$/i;

export function npmSpec(spec: string): { name: string; version: string } {
  const split = spec.lastIndexOf("@");
  const name = split > 0 ? spec.slice(0, split) : spec;
  const version = split > 0 ? npmVersion(spec.slice(split + 1)) : "latest";
  if (!validDependencyName.test(name)) throw usage(`Invalid npm package: ${name}`);
  return { name, version };
}

export function npmVersion(version: string): string {
  if (!/^[a-z\d][a-z\d.+_-]*$/i.test(version)) throw usage(`Expected an npm version or dist-tag: ${version}`);
  return version;
}

export async function resolveVersion(tag: string): Promise<string> {
  distTag(tag);
  let version: unknown;
  try {
    const { stdout } = await exec("npm", ["view", `${CORE}@${tag}`, "version", "--json"]);
    version = JSON.parse(stdout);
  } catch (err) {
    throw new CliError("VERSION_RESOLUTION_FAILED", `Could not resolve ${CORE}@${tag}`, EXIT.ATTENTION, errorMessage(err));
  }
  if (typeof version !== "string" || !exactVersion.test(version)) {
    throw new CliError("VERSION_RESOLUTION_FAILED", `Expected one exact version for ${CORE}@${tag}`, EXIT.ATTENTION);
  }
  return version;
}

export function distTag(tag: string): string {
  if (!/^[a-z\d][a-z\d._-]*$/i.test(tag) || registrySemver(tag)) throw usage(`Invalid npm dist-tag: ${tag}`);
  return tag;
}

export const npmInstaller: Installer = {
  async install(dir, dependencies) {
    writeJsonAtomic(path.join(dir, "package.json"), { private: true, dependencies });
    try { await exec("npm", ["install", "--omit=dev", "--no-audit", "--no-fund"], { cwd: dir }); }
    catch (err) { throw new CliError("INSTALL_FAILED", errorMessage(err)); }
  },
};

const candidatePreflight: PreflightRunner = {
  async run(dir, configPath) {
    return runPreflight(path.join(dir, "node_modules", ".bin", "ooda"), installedVersion("", dir), configPath, dir);
  },
};

async function runPreflight(entry: string, version: string, configPath: string, runtimeDir: string): Promise<number | void> {
  let stdout: string;
  let succeeded = true;
  try {
    ({ stdout } = await exec(process.execPath, [entry, "doctor", "--preflight", "--config", configPath, "--json"], {
      env: { ...process.env, OODA_RUNTIME_DIR: runtimeDir },
    }));
  } catch (err) {
    succeeded = false;
    stdout = (err as { stdout?: string }).stdout ?? "";
  }
  let report: { configExists?: boolean; ok?: boolean; supportedSchemaVersion?: number; maxSchemaVersion?: number; schemaVersion?: number;
    checks?: Array<{ id: string; status: string }> } | undefined;
  try {
    report = JSON.parse(stdout);
  } catch { /* A candidate may fail before producing a report. */ }
  if (succeeded && report && !Array.isArray(report.checks) && report.configExists === true && legacy(version)) {
    throw new CliError("PREFLIGHT_UNSUPPORTED", "Legacy release does not support doctor --preflight", EXIT.ATTENTION);
  }
  if (!succeeded || report?.ok !== true || !["node-engine", "config-valid", "config-unknown-keys", "plugins-preflight", "sqlite-schema"]
    .every((id) => report.checks?.some((check) => check.id === id && check.status !== "fail"))) {
    throw new CliError("PREFLIGHT_FAILED", "Candidate did not pass release preflight", EXIT.ATTENTION, report);
  }
  return report.maxSchemaVersion ?? report.supportedSchemaVersion ?? report.schemaVersion;
}

export function takeGuardFlags(args: string[]): { args: string[]; guard: GuardOptions } {
  const guard: GuardOptions = {};
  const remaining: string[] = [];
  let positional = false;
  for (const arg of args) {
    if (arg === "--") positional = true;
    if (!positional && (arg === "--wait" || arg.startsWith("--wait="))) {
      const raw = arg === "--wait" ? "0" : arg.slice(7);
      const seconds = Number(raw);
      if (!raw.trim() || !Number.isFinite(seconds) || !Number.isFinite(seconds * 1_000) || seconds < 0) {
        throw usage("--wait expects non-negative seconds (0 = unlimited)");
      }
      if (guard.waitSec !== undefined) throw usage("Use --wait once");
      guard.waitSec = seconds;
    } else if (!positional && arg === "--force") guard.force = true;
    else remaining.push(arg);
  }
  if (guard.force && guard.waitSec !== undefined) throw usage("Use either --wait or --force");
  return { args: remaining, guard };
}

function busy(detail: string, details?: unknown) {
  return new CliError("DAEMON_BUSY", detail, EXIT.BUSY, details);
}

const timedOut = (err: unknown) => err instanceof CliError && err.code === "DAEMON_TIMEOUT";
const waitDeadline = (options: GuardOptions, time: Clock) => options.waitSec ? time.now() + options.waitSec * 1_000 : Infinity;

async function checkGuard(
  readStatus: (timeoutMs: number) => Promise<DaemonStatus | undefined>, options: GuardOptions, time: Clock, deadline: number,
): Promise<DaemonStatus | undefined> {
  while (true) {
    let status;
    try { status = await readStatus(Math.max(1, Math.min(1_000, deadline - time.now()))); }
    catch (err) {
      if (!timedOut(err) || options.waitSec === undefined) throw err;
      if (time.now() >= deadline) throw busy("Timed out waiting for daemon status");
      await time.sleep(Math.min(250, deadline - time.now()));
      continue;
    }
    const activeTurns = status?.activeTurns ?? [];
    const legacyConversations = status?.runningChildRuns === undefined && (!status?.version || legacy(status.version))
      ? status?.activeConversations ?? [] : [];
    const runningChildRuns = status?.runningChildRuns ?? 0;
    const runningCronRuns = status?.runningCronRuns ?? 0;
    const pendingIngress = status?.pendingIngress ?? 0;
    const activeReloads = status?.activeReloads ?? 0;
    const backgroundProcesses = status?.backgroundProcesses ?? 0;
    const pendingReplies = status?.pendingReplies ?? 0;
    if (options.force || !(activeTurns.length || legacyConversations.length || runningChildRuns > 0 || runningCronRuns > 0 || pendingIngress > 0
      || activeReloads > 0 || backgroundProcesses > 0 || pendingReplies > 0)) return status;
    if (options.waitSec === undefined || time.now() >= deadline) {
      throw busy(`Daemon busy: ${activeTurns.length} active turns, ${legacyConversations.length} active conversations, ${runningChildRuns} running child runs, ${runningCronRuns} running cron runs, ${pendingIngress} pending ingress` +
        (backgroundProcesses ? `, ${backgroundProcesses} background processes` : "") +
        (pendingReplies ? `, ${pendingReplies} pending replies` : "") +
        (activeReloads ? `, ${activeReloads} active config reloads` : "") +
        (options.waitSec === undefined ? "; use --wait or --force" : "; wait timed out"),
      { activeTurns, activeConversations: legacyConversations, runningChildRuns, runningCronRuns, pendingIngress, activeReloads, backgroundProcesses, pendingReplies });
    }
    await time.sleep(Math.min(250, deadline - time.now()));
  }
}

type HealthIdentity = { runtimePath: string; configFingerprint: string | null };
type OwnsPid = (pid: number, signal?: AbortSignal) => Promise<boolean>;

async function probeBefore<T>(deadline: number, time: Clock, run: (signal?: AbortSignal) => Promise<T>): Promise<T> {
  if (deadline === Infinity) return run();
  const timeout = new CliError("DAEMON_TIMEOUT", "Timed out probing daemon or supervisor", EXIT.UNREACHABLE);
  const remaining = deadline - time.now();
  if (remaining <= 0) throw timeout;
  const controller = new AbortController();
  let cancel = () => {};
  const expired = new Promise<never>((_resolve, reject) => {
    cancel = startTimer(Math.ceil(remaining), () => {
      reject(timeout);
      controller.abort(timeout);
    });
  });
  try {
    const result = await Promise.race([run(controller.signal), expired]);
    if (time.now() >= deadline) throw timeout;
    return result;
  } finally { cancel(); }
}

async function checkHealth(cfg: OodaConfig, version: string, previousPid: number | null,
  identity: HealthIdentity, signal?: AbortSignal, inspectRestartRequired = false): Promise<DaemonStatus | undefined> {
  const live = await daemonStatus(cfg, 1_000, signal);
  if (!live || live.ok !== true) return;
  if (inspectRestartRequired && live.restartRequired?.length) return live;
  if (!legacy(version) || live.runtimePath !== undefined) {
    if (typeof live.runtimePath !== "string" || !sameRuntime(live.runtimePath, identity.runtimePath)) return;
  }
  if ((!legacy(version) || live.configFingerprint !== undefined) && live.configFingerprint !== identity.configFingerprint) return;
  if (live.pid && live.pid !== previousPid && live.version === version) return live;
  if (legacy(version) && live.version === undefined) {
    const health = await optionalIpc(ipcJson<{ ok: boolean; pid: number }>(socketPath(cfg), "GET", "/health",
      undefined, { timeoutMs: 1_000, signal }));
    if (health && health.ok === true && health.pid && health.pid !== previousPid) return { ...live, pid: health.pid, version };
  }
}

function probeHealth(cfg: OodaConfig, version: string, previousPid: number | null, identity: HealthIdentity,
  deadline: number, time: Clock, ownsPid?: OwnsPid, inspectRestartRequired = false) {
  return probeBefore(deadline, time, async (signal) => {
    const live = await checkHealth(cfg, version, previousPid, identity, signal, inspectRestartRequired);
    signal?.throwIfAborted();
    if (live?.pid && (!live.failedPlugins?.length || (inspectRestartRequired && live.restartRequired?.length)) && !live.activeReloads &&
      (!ownsPid || await ownsPid(live.pid, signal))) return live;
  }).catch((err: unknown) => { if (!timedOut(err)) throw err; });
}

const healthDeadline = (cfg: OodaConfig, time: Clock, maxMs = Infinity) =>
  time.now() + Math.min(maxMs, cfg.update.healthTimeoutSec ? cfg.update.healthTimeoutSec * 1_000 : Infinity);

export async function waitForHealth(
  cfg: OodaConfig, version: string, previousPid: number | null, identity: HealthIdentity, time: Clock = clock,
  ownsPid?: OwnsPid, inspectRestartRequired = false,
): Promise<DaemonStatus> {
  const deadline = healthDeadline(cfg, time);
  while (time.now() < deadline) {
    const live = await probeHealth(cfg, version, previousPid, identity, deadline, time, ownsPid, inspectRestartRequired);
    if (live) return live;
    const remaining = deadline - time.now();
    if (remaining > 0) await time.sleep(Math.min(250, remaining));
  }
  throw new CliError("HEALTH_TIMEOUT", `Expected a new OODA ${version} daemon before the health deadline`, EXIT.UNREACHABLE,
    { previousPid, expected: identity });
}

function sameRuntime(reported: string, expected: string): boolean {
  if (!path.isAbsolute(reported)) return false;
  const root = realpath(expected);
  return [root, path.join(root, "node_modules", CORE), path.join(root, "node_modules", CORE, "dist", "main.js"),
    path.join(root, "node_modules", ".bin", "oodad")].map(realpath).includes(realpath(reported));
}

function stopProcessIsLive({ pid, startId }: StopIdentity): boolean {
  if (!pidIsLive(pid)) return false;
  const actual = startId ? daemonStartId(pid) : null;
  return actual === null || actual === startId;
}

export class Releases {
  readonly configPath: string;
  private effectiveConfig?: OodaConfig;
  readonly home: string;
  readonly runtime: string;
  readonly root: string;
  private readonly stateFile: string;
  private readonly time: Clock;
  private readonly options: ReleaseOptions;

  constructor(configPath: string, config?: OodaConfig, options: ReleaseOptions = {}) {
    this.configPath = configPath;
    this.effectiveConfig = config;
    this.options = options;
    this.home = path.dirname(configPath);
    this.runtime = path.join(this.home, "runtime");
    this.root = path.join(this.home, "releases");
    this.stateFile = path.join(this.root, "state.json");
    this.time = options.clock ?? clock;
  }

  get config(): OodaConfig { return this.effectiveConfig ??= loadConfig(this.configPath).config; }
  set config(config: OodaConfig) { this.effectiveConfig = config; }
  get service(): ServiceManager { return this.options.service ?? serviceFor(this.config, this.configPath); }

  private canonicalConfigPath(file = this.configPath): string {
    return fs.existsSync(file) ? fs.realpathSync(file) : path.join(realpath(path.dirname(file)), path.basename(file));
  }

  private dir(id: string): string {
    if (!releaseId(id)) throw new Error(`Invalid release ID: ${id}`);
    return path.join(this.root, id);
  }

  state(): ReleaseState {
    const text = readAuthored(this.stateFile);
    const state: ReleaseState = text === null ? { current: null, previous: null, staged: null, history: [] } : JSON.parse(text);
    if (!state || !Array.isArray(state.history) || !state.history.every(releaseId) ||
      ![state.current, state.previous, state.staged].every((id) => id === null || releaseId(id))) {
      throw new Error(`Invalid release state: ${this.stateFile}`);
    }
    const priorConfig = state.configPath ?? (Array.isArray(state.managedBackups) ? state.managedBackups
      .find((file) => typeof file === "string" && /\.bak-[\da-f-]{36}$/.test(file))?.replace(/\.bak-[\da-f-]{36}$/, "") : undefined);
    if (priorConfig !== undefined && (typeof priorConfig !== "string" || !path.isAbsolute(priorConfig) ||
      (state.configPath ?? this.canonicalConfigPath(priorConfig)) !== this.canonicalConfigPath())) {
      throw new CliError("RELEASE_HOME_CONFLICT", `${this.root} belongs to ${priorConfig}; use a separate directory for ${this.configPath}`, EXIT.ATTENTION);
    }
    if (state.managedBackups && (!Array.isArray(state.managedBackups) || !state.managedBackups.every((file) => this.backupKind(file)))) {
      throw new Error(`Invalid managed backups in ${this.stateFile}`);
    }
    const fence = state.pendingStop;
    if (fence !== undefined && (!fence || !Number.isSafeInteger(fence.pid) || fence.pid <= 0 || fence.pid > 0x7fffffff ||
      typeof fence.startId !== "string" || !fence.startId.trim() || typeof fence.leaseToken !== "string" || !fence.leaseToken.trim() ||
      typeof fence.dispatched !== "boolean")) {
      throw new Error(`Invalid stop fence in ${this.stateFile}`);
    }
    if (state.pendingTransaction) {
      const tx = state.pendingTransaction;
      if (![tx.previousReleaseId, tx.targetReleaseId].every((id) => id === null || releaseId(id)) ||
        !["release", "plugin"].includes(tx.kind) ||
        (tx.kind === "release" && tx.targetReleaseId === null) ||
        (tx.kind === "plugin" && tx.targetReleaseId !== tx.previousReleaseId) ||
        (tx.adoptLegacy && !tx.previousReleaseId?.startsWith("adopted-")) ||
        ![tx.targetMaxSchemaVersion, tx.previousMaxSchemaVersion].every((version) => Number.isSafeInteger(version) && version >= 0) ||
        ![tx.targetRuntimePath, tx.previousRuntimePath].every((file) => typeof file === "string" && path.isAbsolute(file)) ||
        typeof tx.wasRunning !== "boolean" || typeof tx.startTarget !== "boolean" ||
        (tx.leaseToken !== undefined && typeof tx.leaseToken !== "string") ||
        (tx.stopHandoff !== undefined && tx.stopHandoff !== true) ||
        (tx.targetConfigSnapshot !== null && typeof tx.targetConfigSnapshot !== "string") ||
        (tx.previousConfigBackup !== null && this.backupKind(tx.previousConfigBackup) !== "config") ||
        (tx.backup !== null && this.backupKind(tx.backup) !== "db")) {
        throw new Error(`Invalid transaction in ${this.stateFile}`);
      }
      return state;
    }
    const runtime = fs.lstatSync(this.runtime, { throwIfNoEntry: false });
    if (runtime?.isSymbolicLink()) {
      const target = path.resolve(this.home, fs.readlinkSync(this.runtime));
      if (realpath(path.dirname(target)) !== realpath(this.root) || !releaseId(path.basename(target))) {
        throw new Error(`Runtime points outside managed releases: ${target}`);
      }
      const current = path.basename(target);
      // The pointer is authoritative if a process stopped between rename and state write.
      if (state.current !== current) {
        if (!this.ownsRelease(target, current)) throw new Error(`Runtime points to an unowned release: ${target}`);
        return this.record(state, { current, previous: state.current, staged: state.staged === current ? null : state.staged }, current);
      }
    } else if (runtime && !runtime.isDirectory()) throw new Error(`Not a release directory: ${this.runtime}`);
    else if (state.current) throw new Error(`Missing managed runtime: ${this.runtime}`);
    return state;
  }

  dependencies(state = this.state()): Dependencies {
    this.assertNoPendingTransaction(state);
    const base = state.staged ?? state.current;
    const file = path.join(base ? this.dir(base) : this.runtime, "package.json");
    const text = readAuthored(file);
    if (text === null) return Object.fromEntries(lockstep.map((name) => [name, getPackageVersion()]));
    const { dependencies } = JSON.parse(text) as { dependencies?: unknown };
    if (!dependencies || typeof dependencies !== "object" || Array.isArray(dependencies) ||
      Object.entries(dependencies).some(([name, value]) => !validDependencyName.test(name) || typeof value !== "string")) {
      throw new Error(`Invalid runtime dependencies: ${file}`);
    }
    return Object.fromEntries(Object.entries(dependencies as Dependencies).map(([name, spec]) => {
      if (spec.startsWith("file:") && !path.isAbsolute(spec.slice(5))) {
        const legacyLocation = path.resolve(this.runtime, spec.slice(5));
        return [name, "file:" + (base?.startsWith("adopted-") && !inside(this.runtime, legacyLocation)
          ? legacyLocation : path.resolve(path.dirname(file), spec.slice(5)))];
      }
      if (/[:/#]/.test(spec)) return [name, spec];
      const packageJson = readAuthored(path.join(path.dirname(file), "node_modules", name, "package.json"));
      if (!packageJson) return [name, spec];
      const { version } = JSON.parse(packageJson) as { version?: unknown };
      if (typeof version !== "string") return [name, spec];
      return [name, version];
    }));
  }

  async locked<T>(run: () => Promise<T>): Promise<T> {
    if (fs.mkdirSync(this.root, { recursive: true, mode: 0o700 })) syncDirectory(this.home);
    if (!fs.lstatSync(this.root).isDirectory()) throw new Error(`Not a regular releases directory: ${this.root}`);
    const lockPath = path.join(this.root, ".update.lock");
    const release = tryPidLock(lockPath);
    if (!release) {
      const pid = readLockPid(lockPath);
      throw new CliError("UPDATE_BUSY", `Release or config operation holds ${lockPath}${pid === null ? "" : ` (PID ${pid})`}`,
        EXIT.BUSY, { lockPath, pid });
    }
    try { this.state(); return await run(); }
    finally { release(); }
  }

  async stage(prepare: (dependencies: Dependencies) => ReleasePlan | Promise<ReleasePlan>, opts: ActivationOptions) {
    return this.locked(async () => {
      const state = await this.recover();
      // Don't silently supersede a deferred plugin edit with unrelated dependencies.
      this.assertNoStagedPlugin(state);
      const before = readAuthored(this.configPath);
      if (!opts.noRestart) {
        if (!state.current && legacy(installedVersion(this.home))) await assertLegacyWorkingDirectory(this.service, this.configPath, before);
        await this.guard(opts);
      }
      const plan = await prepare(this.dependencies(state));
      const id = `${timestamp(this.time.now())}-${randomUUID().slice(0, 8)}`;
      const directory = this.dir(id);
      fs.mkdirSync(directory, { mode: 0o700 });
      this.markRelease(id, directory);
      let keep = false;
      try {
        await (this.options.installer ?? npmInstaller).install(directory, plan.dependencies);
        const config = await plan.configure?.(directory);
        const pending = config && { fingerprint: configFingerprint(before), authored: JSON.stringify(config, null, 2) + "\n" };
        if (pending) validateAuthored(this.configPath, pending.authored);
        const schema = await this.preflight(directory, pending?.authored);
        if (opts.noRestart) {
          if (pending) writeJsonAtomic(this.pendingFile(id), pending);
          const staged = this.pairConfig(this.record(state, { staged: id }, id), id,
            pending?.authored ?? before, this.schemaLimit(schema));
          this.save(staged);
          keep = true;
          return { ...this.prune(staged), backup: null, configBackup: null };
        }
        const activated = await this.activate(state, id, opts, before, pending?.authored, schema);
        keep = true;
        return this.receipt(activated);
      } finally {
        const final = this.state();
        if (!keep && !this.pinned(final).has(id)) this.remove(id);
      }
    });
  }

  async discardStaged(): Promise<ReleaseState> {
    return this.locked(async () => {
      const state = await this.recover();
      const id = state.staged;
      if (!id) return state;
      const pinned = id === state.current || id === state.previous;
      const next = { ...state, staged: null, history: state.history.filter((entry) => entry !== id || pinned),
        releases: Object.fromEntries(Object.entries(state.releases ?? {}).filter(([entry]) => entry !== id || pinned)) };
      this.save(next);
      if (!pinned) this.remove(id);
      return next;
    });
  }

  async rollback(opts: GuardOptions) {
    return this.locked(async () => {
      const state = await this.recover();
      if (!state.previous) throw new CliError("NO_PREVIOUS_RELEASE", "No previous release to roll back to", EXIT.ATTENTION);
      const before = readAuthored(this.configPath);
      const current = state.current && state.releases?.[state.current];
      if (current && this.configSnapshot(state.current!, current) !== before && !opts.force) {
        throw new CliError("CONFIG_CHANGED", "Config changed since activation; use --force to restore the previous release's config", EXIT.BUSY);
      }
      const previous = state.releases?.[state.previous];
      const authored = previous ? this.configSnapshot(state.previous, previous) : before;
      const schema = await this.preflight(this.dir(state.previous), authored ?? undefined, true);
      const limit = previous?.supportedSchemaVersion ?? this.schemaLimit(schema);
      this.assertSchemaCompatible(validateAuthored(this.configPath, authored ?? "{}"), limit);
      return this.receipt(await this.activate(state, state.previous, opts, before, authored, schema, limit));
    });
  }

  async restart(opts: GuardOptions) {
    return this.locked(async () => {
      const hadPending = Boolean(this.state().pendingTransaction);
      const state = await this.recover();
      if (!state.staged) {
        if (hadPending) {
          const authored = readAuthored(this.configPath);
          const cfg = validateAuthored(this.configPath, authored ?? "{}");
          const version = installedVersion(this.home);
          const live = await probeHealth(cfg, version, null,
            { runtimePath: runtimeIdentity(this.home), configFingerprint: configFingerprint(authored) },
            healthDeadline(cfg, this.time, 1_000), this.time, ownsDaemonPid(this.service));
          if (live) return live;
        }
        return this.restartCurrent(state, opts);
      }
      const pending = this.pending(state.staged);
      const before = readAuthored(this.configPath);
      const schema = await this.preflight(this.dir(state.staged), pending?.authored);
      const activated = await this.activate(state, state.staged, opts, before, pending?.authored, schema);
      // Inline (not receipt()) so the result stays an object literal type in restart()'s DaemonStatus union.
      return { ...activated, ...this.prune(this.state(), activated) };
    });
  }

  /** Config-only plugin operations don't need a new npm tree. */
  async changePlugins(edit: (raw: Record<string, unknown>) => void | Promise<void>, opts: ActivationOptions) {
    return this.locked(async () => {
      const state = await this.recover();
      this.assertNoStagedPlugin(state);
      const before = readAuthored(this.configPath);
      const raw = authoredObject(this.configPath, before);
      await edit(raw);
      const authored = JSON.stringify(raw, null, 2) + "\n";
      const nextConfig = validateAuthored(this.configPath, authored);
      const version = installedVersion(this.home);
      this.assertStartCompatible(state, nextConfig);
      const schema = await this.preflightCurrent(version, authored, false);
      const limit = this.currentSchemaLimit(state) ?? this.schemaLimit(schema);
      this.assertSchemaCompatible(nextConfig, limit);
      const deadline = waitDeadline(opts, this.time);
      const status = opts.noRestart ? undefined : await this.guard(opts, true, deadline);
      const expectedRuntime = realpath(runtimeIdentity(this.home));
      let { state: prepared, tx } = this.prepareTransaction(state, {
        kind: "plugin", targetReleaseId: state.current, previousReleaseId: state.current,
        targetRuntimePath: expectedRuntime, previousRuntimePath: expectedRuntime,
        targetVersion: version, previousVersion: version,
        targetMaxSchemaVersion: limit, previousMaxSchemaVersion: limit,
        startTarget: !!status, wasRunning: !!status,
      }, before, authored, status);
      await this.stopForCutover(opts, deadline, status, version, prepared);
      try {
        this.assertSchemaCompatible(nextConfig, limit);
        replaceAuthored(this.configPath, before, authored);
        if (tx.startTarget) {
          this.rotate();
          ({ state: prepared, tx } = this.recordLaunch(prepared, tx));
          await this.service.start();
          await this.health(nextConfig, version, status?.pid, authored, tx.targetRuntimePath);
        }
      } catch (err) {
        return this.activationFailed(err);
      }
      const next = this.finishForward(prepared, tx);
      this.prune(next, { configBackup: tx.previousConfigBackup });
      return { backup: tx.previousConfigBackup, restartRequired: Boolean(opts.noRestart), restarted: tx.startTarget };
    });
  }

  private notInstalled() {
    return new CliError("SERVICE_NOT_INSTALLED", "No managed service owns this daemon. Run ooda service install.", EXIT.ATTENTION,
      { unitPath: this.service.unitPath() });
  }

  private async supervisor(deadline = Infinity) {
    if (!fs.lstatSync(this.service.unitPath(), { throwIfNoEntry: false })) throw this.notInstalled();
    const status = await probeBefore(Math.min(deadline, healthDeadline(this.config, this.time)), this.time,
      (signal) => this.service.status(signal));
    if (!status.installed) throw this.notInstalled();
    if (!status.owned) throw new CliError("SERVICE_OWNERSHIP_CONFLICT", `Service is not owned by ${this.configPath}: ${status.unitPath}`, EXIT.BUSY);
    return status;
  }

  private async guard(opts: GuardOptions, allowUninstalled = false, deadline = waitDeadline(opts, this.time)): Promise<DaemonStatus | undefined> {
    return checkGuard(async (timeoutMs) => {
      const socket = socketPath(this.config);
      const lockFile = path.join(this.config.agent.stateDir, "ooda.lock");
      let supervisor = allowUninstalled && !fs.lstatSync(this.service.unitPath(), { throwIfNoEntry: false })
        ? undefined : await this.supervisor(deadline);
      if (supervisor) requireSocket(this.config);
      let live: DaemonStatus | undefined;
      let actualPid: number | undefined;
      try {
        live = await daemonStatus(this.config, timeoutMs);
        actualPid = live?.pid ?? (live ? (await optionalIpc(ipcJson<{ pid: number }>(socket,
          "GET", "/health", undefined, { timeoutMs })))?.pid : undefined);
      } catch (err) {
        if (!opts.force || !timedOut(err)) throw err;
        live = undefined;
        supervisor = await this.supervisor(deadline);
      }
      const liveLockPid = readLiveLockPid(lockFile, { reclaimTorn: true }) ?? undefined;
      if (actualPid && liveLockPid && actualPid !== liveLockPid) throw this.notInstalled();
      const knownPid = actualPid ?? liveLockPid;
      if ((live && !knownPid) || (knownPid && (!supervisor?.running || supervisor.pid !== knownPid))) throw this.notInstalled();
      if (!live && supervisor?.running) {
        if (!opts.force) {
          throw new CliError("DAEMON_UNREACHABLE", "The daemon is running but cannot be checked over its socket", EXIT.UNREACHABLE);
        }
        if (!liveLockPid || supervisor.pid !== liveLockPid) throw this.notInstalled();
      }
      return live || knownPid ? { ...live, pid: knownPid } : undefined;
    }, opts, this.time, deadline);
  }

  private async stopForCutover(opts: GuardOptions, deadline: number, live: DaemonStatus | undefined, version: string, prepared?: ReleaseState) {
    if (!live) return;
    const settled = prepared ?? this.state();
    const socket = socketPath(this.config);
    const leaseToken = prepared?.pendingTransaction?.leaseToken ?? randomUUID();
    let leaseExpired: (() => boolean) | undefined;
    try {
      while (!opts.force) {
        if (this.time.now() >= deadline) throw busy("Timed out quiescing the daemon");
        try {
          // quiesceDaemon requests a 30s lease. Count from before the request,
          // not its reply, so a delayed response can't extend our stop window.
          const requestedAt = this.time.now();
          const requestedMono = performance.now();
          if (await quiesceDaemon(socket, legacy(live.version ?? version), leaseToken,
            { timeoutMs: Math.max(1, Math.min(1_000, deadline - requestedAt)) })) {
            leaseExpired = () => this.time.now() - requestedAt >= 30_000 || performance.now() - requestedMono >= 30_000;
          }
          break;
        } catch (err) {
          if (opts.waitSec === undefined || !(err instanceof CliError) || !["DAEMON_BUSY", "DAEMON_TIMEOUT"].includes(err.code)) throw err;
          if (this.time.now() >= deadline) throw busy("Timed out quiescing the daemon", err.details);
          await this.time.sleep(Math.min(250, deadline - this.time.now()));
          if (this.time.now() >= deadline) throw busy("Timed out quiescing the daemon", err.details);
          const current = await this.guard(opts, false, deadline);
          if (current?.pid !== live.pid) throw busy("Daemon changed while waiting to quiesce; retry the operation");
        }
      }
    } catch (err) {
      if (prepared && !(err instanceof CliError && err.code === "UNQUIESCE_FAILED")) this.save(this.clearPending(prepared));
      throw err;
    }
    const expiredLease = busy("Quiesce lease expired before the supervisor could stop the daemon; retry the operation");
    const probeDeadline = Math.min(deadline, healthDeadline(this.config, this.time));
    const timeout = new CliError("DAEMON_TIMEOUT", "Timed out probing daemon or supervisor before stop", EXIT.UNREACHABLE);
    const controller = new AbortController();
    const cancel = Number.isFinite(probeDeadline) ? startTimer(Math.max(0, probeDeadline - this.time.now()), () => controller.abort(timeout)) : undefined;
    const pid = live.pid;
    let fence: PendingStop | undefined;
    let stopRequested = false;
    try {
      if (this.time.now() >= probeDeadline) throw timeout;
      await this.service.stop({ currentPid: pid, probeSignal: controller.signal,
        beforeStop: async () => {
          if (leaseExpired?.()) throw expiredLease;
          if (this.time.now() >= probeDeadline) throw timeout;
          if (leaseExpired && pid !== undefined) {
            const startId = daemonStartId(pid);
            const expected = prepared?.pendingTransaction?.previousStartId;
            if (!startId || (expected && expected !== startId)) throw busy("Cannot verify daemon process identity before stop; retry the operation");
            fence = { pid, startId, leaseToken, dispatched: false };
            this.save({ ...settled, pendingStop: fence });
            if (leaseExpired()) throw expiredLease;
            if (this.time.now() >= probeDeadline) throw timeout;
            await quiesceDaemon(socket, false, leaseToken, { stopPid: pid, signal: controller.signal,
              timeoutMs: Math.max(1, Math.min(1_000, probeDeadline - this.time.now())) });
          }
          if (this.time.now() >= probeDeadline) throw timeout;
          cancel?.();
        },
        stopRequested: () => {
          // Recover by completing the stop, never by reopening admission while
          // an interrupted supervisor command might still deliver it.
          if (fence) {
            if (daemonStartId(fence.pid) !== fence.startId) throw busy("Daemon process changed before stop; retry the operation");
            this.save({ ...settled, pendingStop: { ...fence, dispatched: true } });
          }
          stopRequested = true;
        },
      });
      if (fence) {
        await this.waitForStopExit(fence);
        this.save(settled);
      }
    } catch (err) {
      if (leaseExpired && !stopRequested) {
        if (fence) {
          await this.reopenStopAdmission(fence);
          this.save(settled);
        } else await unquiesceDaemon(socket, leaseToken);
      }
      const failure = controller.signal.aborted ? controller.signal.reason : err;
      if (!stopRequested && prepared && (failure === expiredLease || failure === timeout)) this.save(this.clearPending(prepared));
      throw failure;
    } finally { cancel?.(); }
  }

  private async restartCurrent(state: ReleaseState, opts: GuardOptions) {
    const version = installedVersion(this.home);
    const authored = readAuthored(this.configPath);
    const cfg = validateAuthored(this.configPath, authored ?? "{}");
    this.assertStartCompatible(state, cfg);
    const schema = await this.preflightCurrent(version);
    const limit = this.currentSchemaLimit(state) ?? this.schemaLimit(schema);
    this.assertSchemaCompatible(cfg, limit);
    const deadline = waitDeadline(opts, this.time);
    const previous = await this.guard(opts, false, deadline);
    if (readAuthored(this.configPath) !== authored) throw new CliError("CONFIG_CHANGED", "Config changed during preflight", EXIT.BUSY);
    await this.stopForCutover(opts, deadline, previous, version);
    this.assertSchemaCompatible(cfg, limit);
    this.rotate();
    await this.service.start();
    return this.health(cfg, version, previous?.pid, authored);
  }

  health(config: OodaConfig, version: string, pid: number | null | undefined, authored: string | null,
    runtimePath = runtimeIdentity(this.home), inspectRestartRequired = false) {
    return waitForHealth(config, version, pid ?? null, { runtimePath, configFingerprint: configFingerprint(authored) },
      this.time, ownsDaemonPid(this.service), inspectRestartRequired);
  }

  private receipt(activated: ReleaseState & { backup: string | null; configBackup: string | null }) {
    return { ...activated, ...this.prune(this.state(), activated) };
  }

  private pendingFile(id: string): string {
    return path.join(this.dir(id), "config.pending.json");
  }

  private assertNoStagedPlugin(state: ReleaseState): void {
    if (state.staged && fs.existsSync(this.pendingFile(state.staged))) {
      throw busy("A plugin change is staged; run ooda restart or ooda update --discard-staged");
    }
  }

  private pending(id: string): PendingConfig | undefined {
    const text = readAuthored(this.pendingFile(id));
    if (text === null) return;
    const pending: PendingConfig = JSON.parse(text);
    if (typeof pending.authored !== "string" || configFingerprint(readAuthored(this.configPath)) !== pending.fingerprint) {
      throw new CliError("CONFIG_CHANGED", "Config changed since staging; run ooda update --discard-staged and stage again", EXIT.BUSY);
    }
    return pending;
  }

  private preflight(dir: string, authored?: string, allowLegacy = false) {
    return tolerateLegacy(() => withCandidateConfig(this.configPath, authored,
      (configPath) => (this.options.preflight ?? candidatePreflight).run(dir, configPath)), allowLegacy);
  }

  private async activate(state: ReleaseState, id: string, opts: GuardOptions, before: string | null,
    authored?: string | null, schema?: number | void, rollbackLimit?: number) {
    const target = this.dir(id);
    const targetVersion = installedVersion(this.home, target);
    const previousVersion = installedVersion(this.home);
    const after = authored === undefined ? before : authored;
    const nextConfig = validateAuthored(this.configPath, after ?? "{}");
    const previousMaxSchemaVersion = await this.previousSchema(state, previousVersion);
    const db = stateDbPath(this.config);
    const adoptLegacy = !state.current && fs.lstatSync(this.runtime, { throwIfNoEntry: false })?.isDirectory();
    const previousReleaseId = adoptLegacy ? `adopted-${timestamp(this.time.now())}-${randomUUID().slice(0, 8)}` : state.current;
    if (legacy(previousVersion)) await assertLegacyWorkingDirectory(this.service, this.configPath, before);
    const targetMaxSchemaVersion = rollbackLimit ?? state.releases?.[id]?.supportedSchemaVersion ?? this.schemaLimit(schema);
    this.assertSchemaCompatible(nextConfig, targetMaxSchemaVersion);
    const deadline = waitDeadline(opts, this.time);
    const live = await this.guard(opts, false, deadline);
    let { state: prepared, tx } = this.prepareTransaction(state, {
      kind: "release", targetReleaseId: id, previousReleaseId,
      targetRuntimePath: target, previousRuntimePath: realpath(runtimeIdentity(this.home)),
      targetVersion, previousVersion, previousMaxSchemaVersion,
      targetMaxSchemaVersion,
      wasRunning: !!live, startTarget: true, adoptLegacy: !!adoptLegacy,
    }, before, after, live);
    await this.stopForCutover(opts, deadline, live, previousVersion, prepared);
    try {
      this.assertSchemaCompatible(nextConfig, targetMaxSchemaVersion);
      // Before the backup, so both the target and its pre-update backup hold whole entries.
      this.inlineForOlder(targetVersion);
      if (fs.existsSync(db)) {
        const dir = path.join(realpath(this.home), "backups");
        fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
        if (!fs.lstatSync(dir).isDirectory()) throw new Error(`Not a regular backup directory: ${dir}`);
        // zstd shrinks the backup ~5-10x. Keep the `.db` suffix every released CLI accepts in managedBackups;
        // `ooda restore` detects compression from the file's magic bytes.
        const compress = checkBin("zstd") !== null;
        const backup = path.join(dir, `pre-update-${id}-${randomUUID()}${compress ? ".zst" : ""}.db`);
        tx = { ...tx, backup };
        prepared = this.withBackup({ ...prepared, pendingTransaction: tx }, backup);
        this.save(prepared);
        snapshotDatabase(db, backup, { compress });
      }
      prepared = this.finishAdoption(prepared, tx);
      prepared = this.pairConfig(prepared, previousReleaseId, before, previousMaxSchemaVersion);
      this.save(prepared);
      replaceAuthored(this.configPath, before, after);
      this.switchRuntime(id);
      this.rotate();
      ({ state: prepared, tx } = this.recordLaunch(prepared, tx));
      await this.service.start();
      await this.health(nextConfig, targetVersion, live?.pid, after, tx.targetRuntimePath);
    } catch (err) {
      return this.activationFailed(err);
    }
    // If persisting the receipt fails, let the next command finish the journal
    // rather than stopping the daemon we just verified.
    const next = this.finishForward(prepared, tx);
    return { ...next, backup: tx.backup, configBackup: tx.previousConfigBackup };
  }

  private schemaLimit(reported?: number | void): number {
    return typeof reported === "number" && Number.isSafeInteger(reported) && reported >= 0 ? reported : 0;
  }

  private async previousSchema(state: ReleaseState, version: string): Promise<number> {
    const limit = this.currentSchemaLimit(state);
    if (limit !== undefined) return limit;
    if (legacy(version) && fs.existsSync(this.runtime) && !fs.existsSync(path.join(this.runtime, "node_modules", ".bin", "ooda"))) return 0;
    return this.schemaLimit(await this.preflightCurrent(version));
  }

  private async preflightCurrent(version: string, authored?: string, allowLegacy = true) {
    if (fs.lstatSync(this.runtime, { throwIfNoEntry: false })) return this.preflight(this.runtime, authored, allowLegacy);
    const daemon = launcherFallback(this.home);
    const entry = path.join(path.dirname(daemon), daemon.endsWith(".ts") ? "cli.ts" : "cli.js");
    return tolerateLegacy(() => withCandidateConfig(this.configPath, authored,
      (file) => runPreflight(entry, version, file, runtimeIdentity(this.home))), allowLegacy);
  }

  private assertSchemaCompatible(config: OodaConfig, supported: number): void {
    const actual = StateDb.inspectSchema(stateDbPath(config)) ?? 0;
    if (!Number.isSafeInteger(supported) || supported < 0 || !Number.isSafeInteger(actual) || actual < 0 || actual > supported) {
      throw new CliError("PREFLIGHT_FAILED", `Database schema ${actual} is not supported by the selected release (max ${supported})`,
        EXIT.ATTENTION, { actual, supported });
    }
  }

  private prepareTransaction(state: ReleaseState, change: Omit<PendingTransaction,
    "previousConfigBackup" | "previousConfigFingerprint" | "targetConfigSnapshot" | "startedAt" | "backup">,
    before: string | null, after: string | null, live?: DaemonStatus) {
    if (before !== readAuthored(this.configPath)) throw new CliError("CONFIG_CHANGED", "Config changed during preflight", EXIT.BUSY);
    let registered = state;
    const backup = before === after ? null : backupAuthored(this.configPath, before, (file) => {
      registered = this.withBackup(state, file);
      this.save(registered);
    });
    const tx: PendingTransaction = {
      ...change, previousConfigBackup: backup, previousConfigFingerprint: configFingerprint(before), targetConfigSnapshot: after,
      previousPid: live?.pid ?? null, previousStartId: live?.pid ? daemonStartId(live.pid) : null, targetStartAttempted: false,
      ...(live && { leaseToken: randomUUID() }),
      startedAt: new Date(this.time.now()).toISOString(), backup: null,
    };
    const prepared: ReleaseState = { ...registered, pendingTransaction: tx };
    this.save(prepared);
    return { state: prepared, tx };
  }

  private recordLaunch(state: ReleaseState, tx: PendingTransaction) {
    tx = { ...tx, targetStartAttempted: true };
    state = { ...state, pendingTransaction: tx };
    this.save(state);
    return { state, tx };
  }

  private clearPending(state: ReleaseState): ReleaseState {
    const { pendingTransaction: _, ...settled } = state;
    return settled;
  }

  async reconcilePending(): Promise<ReleaseState> {
    const state = this.state();
    return state.pendingTransaction || state.pendingStop ? this.locked(() => this.recover()) : state;
  }

  /** Reconcile the journal under the release lock before any new lifecycle changes. */
  async recover(): Promise<ReleaseState> {
    assertRestoreSettled(stateDbPath(this.config));
    let state = this.state();
    if (state.pendingStop) state = await this.recoverStop(state);
    const tx = state.pendingTransaction;
    if (!tx) return state;
    const result = await this.resolveTransaction(state, tx, true);
    this.config = loadConfig(this.configPath).config;
    if (result.configConflict) {
      throw new CliError("CONFIG_CHANGED", result.configConflict, EXIT.BUSY, this.backupDetails(tx));
    }
    return result.state;
  }

  private async waitForStopExit(identity: StopIdentity): Promise<void> {
    const timeout = this.config.runtime.shutdownTimeoutMs;
    const deadline = timeout === 0 ? Infinity : this.time.now() + timeout + 7_000;
    while (stopProcessIsLive(identity)) {
      const remaining = deadline - this.time.now();
      if (remaining <= 0) throw new CliError("SERVICE_STOP_TIMEOUT", `Timed out waiting for daemon PID ${identity.pid} to exit`);
      await this.time.sleep(Math.min(100, remaining));
    }
  }

  private async finishDispatchedStop(identity: StopIdentity, supervisor?: ServiceStatus): Promise<void> {
    if (!stopProcessIsLive(identity)) return;
    supervisor ??= await this.supervisor();
    if (supervisor.pid === identity.pid && identity.startId && daemonStartId(identity.pid) === identity.startId) {
      await this.service.stop({ currentPid: identity.pid, beforeStop: () => {
        if (daemonStartId(identity.pid) !== identity.startId) throw busy("Daemon process changed before stop; retry recovery");
      } });
    }
    // launchd can forget the job while the old process is still draining.
    await this.waitForStopExit(identity);
  }

  private async recoverStop({ pendingStop: fence, ...state }: ReleaseState): Promise<ReleaseState> {
    if (!fence) return state;
    if (fence.dispatched) await this.finishDispatchedStop(fence);
    else await this.reopenStopAdmission(fence);
    this.save(state);
    return state;
  }

  private async reopenStopAdmission(fence: PendingStop): Promise<void> {
    if (!stopProcessIsLive(fence)) return;
    const live = await daemonStatus(this.config, 1_000);
    if (!stopProcessIsLive(fence)) return;
    if (live?.pid !== fence.pid) {
      throw new CliError("UNQUIESCE_FAILED", `Cannot confirm admission reopened for daemon PID ${fence.pid}`, EXIT.UNREACHABLE);
    }
    await unquiesceDaemon(socketPath(this.config), fence.leaseToken);
  }

  private backupDetails(tx: PendingTransaction) {
    return { backup: tx.backup && fs.existsSync(tx.backup) ? tx.backup : null, configBackup: tx.previousConfigBackup };
  }

  private async activationFailed(error: unknown): Promise<never> {
    const state = this.state();
    const tx = state.pendingTransaction;
    if (!tx) throw error;
    const result = await this.resolveTransaction(state, tx, false, error);
    throw new CliError("UPDATE_ROLLED_BACK", `Activation failed; restored OODA ${tx.previousVersion}: ${errorMessage(error)}`, EXIT.ERROR,
      { ...this.backupDetails(tx), configConflict: result.configConflict });
  }

  private finishForward(state: ReleaseState, tx: PendingTransaction): ReleaseState {
    if (readAuthored(this.configPath) !== tx.targetConfigSnapshot) {
      throw new CliError("CONFIG_CHANGED", "Config changed during activation; kept operator edits", EXIT.BUSY);
    }
    let next = this.clearPending(state);
    const id = tx.targetReleaseId;
    if (tx.kind === "release" && id) {
      if (!this.onTarget(tx)) this.switchRuntime(id);
      next = this.record(next, { current: id, previous: tx.previousReleaseId, staged: null }, id);
    }
    next = this.pairConfig(next, id, tx.targetConfigSnapshot, tx.targetMaxSchemaVersion);
    this.save(next);
    if (id && next.staged !== id && fs.existsSync(this.pendingFile(id))) fs.unlinkSync(this.pendingFile(id));
    return next;
  }

  private onTarget(tx: PendingTransaction): boolean {
    if (tx.kind === "plugin") return realpath(runtimeIdentity(this.home)) === tx.targetRuntimePath;
    return fs.lstatSync(this.runtime, { throwIfNoEntry: false })?.isSymbolicLink() === true &&
      realpath(this.runtime) === realpath(tx.targetRuntimePath);
  }

  private async tryForward(state: ReleaseState, tx: PendingTransaction, supervisor: ServiceStatus | undefined) {
    const authored = readAuthored(this.configPath);
    if (!supervisor || authored !== tx.targetConfigSnapshot) return;
    const targetConfig = validateAuthored(this.configPath, authored ?? "{}");
    const identity = { runtimePath: tx.targetRuntimePath, configFingerprint: configFingerprint(authored) };
    const published = this.onTarget(tx);
    if (supervisor.running && supervisor.pid) {
      const live = await probeHealth(targetConfig, tx.targetVersion, tx.previousPid ?? null, identity,
        healthDeadline(targetConfig, this.time, 1_000), this.time, ownsDaemonPid(this.service)).catch(() => undefined);
      // Two releases can point at the same file: core. In that case, a matching
      // version and core realpath cannot identify an unpublished target tree.
      const unambiguous = published || (tx.kind === "release" && (tx.targetVersion !== tx.previousVersion ||
        (live?.runtimePath !== undefined && !sameRuntime(live.runtimePath, tx.previousRuntimePath))));
      if (live?.pid && unambiguous &&
        (!legacy(tx.targetVersion) || (published && live.configFingerprint === identity.configFingerprint))) {
        return this.finishForward(state, tx);
      }
    }
    if (!published) return;
    try {
      const schema = StateDb.inspectSchema(stateDbPath(targetConfig)) ?? 0;
      if (schema <= tx.previousMaxSchemaVersion || schema > tx.targetMaxSchemaVersion) return;
      if (!supervisor.running) {
        if (!tx.targetStartAttempted) ({ state, tx } = this.recordLaunch(state, tx));
        await this.service.start();
      }
      await this.health(targetConfig, tx.targetVersion, undefined, authored, tx.targetRuntimePath);
    }
    catch { return; } // Cannot prove forward recovery; apply the guarded rollback.
    return this.finishForward(state, tx);
  }

  private async resolveTransaction(state: ReleaseState, tx: PendingTransaction, allowForward: boolean, error?: unknown) {
    let configConflict: string | undefined;
    try {
      let supervisor = tx.startTarget ? await this.supervisor() : undefined;
      if (tx.stopHandoff && tx.previousPid != null) {
        await this.finishDispatchedStop({ pid: tx.previousPid, startId: tx.previousStartId ?? null }, supervisor);
        supervisor = await this.supervisor();
      }
      const unchangedConfig = configFingerprint(readAuthored(this.configPath)) === tx.previousConfigFingerprint;
      if (tx.wasRunning && supervisor?.running && supervisor.pid && (unchangedConfig || tx.targetStartAttempted === false) &&
        (tx.kind === "plugin" || !this.onTarget(tx))) {
        const live = await daemonStatus(this.config).catch(() => undefined);
        const sameProcess = tx.previousPid === supervisor.pid && !!tx.previousStartId &&
          daemonStartId(supervisor.pid) === tx.previousStartId;
        const sameIdentity = live?.pid === supervisor.pid && typeof live.runtimePath === "string" &&
          sameRuntime(live.runtimePath, tx.previousRuntimePath) && live.configFingerprint === tx.previousConfigFingerprint;
        if (sameProcess || sameIdentity) {
          if (live?.quiescing === true || (live?.quiescing !== false && !legacy(live?.version ?? tx.previousVersion))) {
            await unquiesceDaemon(socketPath(this.config), tx.leaseToken);
          }
          const settled = this.clearPending(state);
          this.save(settled);
          return { state: settled };
        }
      }
      if (allowForward) {
        const forward = await this.tryForward(state, tx, supervisor);
        if (forward) return { state: forward };
        // Forward recovery may have started a candidate that failed its health check.
        state = this.state();
        tx = state.pendingTransaction ?? tx;
        if (tx.startTarget) supervisor = await this.supervisor();
      }
      // A failed candidate may still be writing its migration. Read schema only
      // after stopping it, except when preserving a verified healthy target.
      if (supervisor?.running) {
        const launchedCandidate = this.onTarget(tx) && tx.targetStartAttempted !== false && supervisor.pid !== tx.previousPid;
        const identified = launchedCandidate ? await probeBefore(healthDeadline(this.config, this.time, 1_000), this.time, (signal) =>
          checkHealth(this.config, tx.targetVersion, tx.previousPid ?? null, {
            runtimePath: tx.targetRuntimePath, configFingerprint: configFingerprint(tx.targetConfigSnapshot),
          }, signal)).catch(() => undefined) : undefined;
        if (launchedCandidate && identified?.pid !== supervisor.pid) await this.service.stop({ currentPid: supervisor.pid });
        else await this.stopForCutover({}, Infinity, await this.guard({}), tx.previousVersion);
      }
      const liveConfig = readAuthored(this.configPath);
      let restored = liveConfig;
      if (configFingerprint(liveConfig) !== tx.previousConfigFingerprint) {
        if (liveConfig === tx.targetConfigSnapshot) {
          restored = tx.previousConfigBackup === null ? null : readAuthored(tx.previousConfigBackup);
          if (configFingerprint(restored) !== tx.previousConfigFingerprint) throw new Error("Missing or invalid transaction config backup");
        } else configConflict = "Config changed during activation; kept operator edits";
      }
      let previous = this.finishAdoption(this.clearPending(state), tx);
      if (tx.adoptLegacy && tx.previousReleaseId && !previous.releases?.[tx.previousReleaseId]) {
        previous = this.pairConfig(previous, tx.previousReleaseId, restored, tx.previousMaxSchemaVersion);
      }
      if (tx.kind === "release") {
        this.inlineForOlder(tx.previousVersion);
        this.switchRuntime(tx.previousReleaseId);
      }
      replaceAuthored(this.configPath, liveConfig, restored);
      const cfg = validateAuthored(this.configPath, restored ?? "{}");
      // Keep the journal until the previous pair is published. Persist the prior
      // pointer before checking/restoring process state so an unsafe recovery is settled.
      const recovering = { ...previous, pendingTransaction: tx };
      this.save(recovering);
      if (tx.startTarget) {
        try { this.assertSchemaCompatible(cfg, tx.previousMaxSchemaVersion); }
        catch (schemaError) {
          this.save(previous);
          throw new Error(`${errorMessage(schemaError)}; daemon left stopped. Restore the pre-update backup with 'ooda restore' or activate a compatible release`);
        }
        if (tx.wasRunning) {
          await this.service.start();
          await this.health(cfg, tx.previousVersion, supervisor?.pid ?? undefined, restored,
            tx.previousReleaseId ? this.dir(tx.previousReleaseId) : tx.previousRuntimePath);
        }
      }
      this.save(previous);
      return { state: previous, configConflict };
    } catch (recoveryError) {
      const details = this.backupDetails(tx);
      throw new CliError("UPDATE_RECOVERY_FAILED",
        `${error === undefined ? "" : `Activation failed: ${errorMessage(error)}; `}recovery failed: ${errorMessage(recoveryError)}` +
        (details.backup ? `; database backup: ${details.backup}` : ""),
        EXIT.ERROR, { ...details, configConflict });
    }
  }

  private finishAdoption(state: ReleaseState, tx: PendingTransaction): ReleaseState {
    if (!tx.adoptLegacy || !tx.previousReleaseId) return state;
    const id = tx.previousReleaseId;
    const dir = this.dir(id);
    if (fs.lstatSync(this.runtime, { throwIfNoEntry: false })?.isDirectory()) {
      if (fs.lstatSync(dir, { throwIfNoEntry: false })) throw new Error(`Adoption destination already exists: ${dir}`);
      const oldRoot = fs.realpathSync(this.runtime);
      const bin = path.join("node_modules", ".bin", "ooda");
      const entry = path.join(this.runtime, bin);
      const target = fs.existsSync(entry) ? fs.realpathSync(entry) : undefined;
      this.rebaseExternalSymlinks(path.join(this.runtime, "node_modules"), oldRoot);
      this.markRelease(id, this.runtime);
      fs.renameSync(this.runtime, dir);
      syncDirectory(this.root);
      syncDirectory(this.home);
      if (target && fs.realpathSync(path.join(dir, bin)) !==
        (inside(oldRoot, target) ? path.join(fs.realpathSync(dir), path.relative(oldRoot, target)) : target)) {
        throw new Error(`Adopted CLI does not resolve to the original executable: ${path.join(dir, bin)}`);
      }
    }
    return this.record(state, { current: id }, id);
  }

  private rebaseExternalSymlinks(directory: string, oldRoot: string): void {
    if (!fs.lstatSync(directory, { throwIfNoEntry: false })?.isDirectory()) return;
    for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
      const file = path.join(directory, entry.name);
      if (entry.isDirectory()) this.rebaseExternalSymlinks(file, oldRoot);
      if (!entry.isSymbolicLink()) continue;
      const location = fs.readlinkSync(file);
      if (path.isAbsolute(location)) continue;
      const target = realpath(path.resolve(directory, location));
      if (inside(oldRoot, target)) continue;
      publishSymlink(target, file, directory);
    }
  }

  /** With the daemon stopped: a release older than this CLI must not open stubs it would read as empty entries. */
  private inlineForOlder(version: string): void {
    if (mayPredateSelf(version)) StateDb.inlinePiEntryBlobs(stateDbPath(this.config));
  }

  private switchRuntime(id: string | null): void {
    if (id === null) {
      const runtime = fs.lstatSync(this.runtime, { throwIfNoEntry: false });
      if (runtime?.isSymbolicLink()) {
        fs.unlinkSync(this.runtime);
        syncDirectory(this.home);
      } else if (runtime) throw new Error(`Not a managed runtime symlink: ${this.runtime}`);
      return;
    }
    const dir = this.dir(id);
    if (!fs.lstatSync(dir).isDirectory()) throw new Error(`Not a regular release directory: ${dir}`);
    publishSymlink(path.relative(this.home, dir), this.runtime, this.home, "dir");
  }

  private rotate(): void { rotateServiceLogs(this.home, this.config.service.logMaxBytes); }
  private save(state: ReleaseState): void {
    const stat = fs.lstatSync(this.stateFile, { throwIfNoEntry: false });
    if (stat && !stat.isFile()) throw new Error(`Not a regular release state file: ${this.stateFile}`);
    atomicWrite(this.stateFile, JSON.stringify({ ...state, configPath: this.canonicalConfigPath() }, null, 2) + "\n", 0o600);
  }
  private record(state: ReleaseState, patch: Partial<ReleaseState>, id: string): ReleaseState {
    return { ...state, ...patch, history: [id, ...state.history.filter((entry) => entry !== id)] };
  }
  private remove(id: string): void {
    const dir = this.dir(id);
    if (this.ownsRelease(dir, id)) fs.rmSync(dir, { recursive: true });
  }
  private markRelease(id: string, dir: string): void {
    writeJsonAtomic(path.join(dir, ".ooda-release.json"), {
      managedBy: "ooda", kind: "release", releaseId: id, createdAt: new Date(this.time.now()).toISOString(),
    });
  }
  private ownsRelease(dir: string, id?: string): boolean {
    if (!fs.lstatSync(dir, { throwIfNoEntry: false })?.isDirectory()) return false;
    const file = path.join(dir, ".ooda-release.json");
    if (!fs.lstatSync(file, { throwIfNoEntry: false })?.isFile()) return false;
    try {
      const mark = JSON.parse(fs.readFileSync(file, "utf8"));
      return mark?.managedBy === "ooda" && mark.kind === "release" && releaseId(mark.releaseId) &&
        (id === undefined || mark.releaseId === id);
    } catch { return false; }
  }

  private backupKind(file: unknown): "db" | "config" | undefined {
    if (typeof file !== "string" || !path.isAbsolute(file) || path.normalize(file) !== file) return;
    const parent = path.dirname(file);
    if (path.basename(parent) === "backups" && /^pre-update-.+\.db$/.test(path.basename(file)) &&
      realpath(path.dirname(parent)) === realpath(this.home)) return "db";
    const config = file.match(/^(.*)\.bak-[\da-f-]{36}$/)?.[1];
    if (config && this.canonicalConfigPath(config) === this.canonicalConfigPath()) return "config";
  }

  private canonicalBackupPath(file: string): string {
    if (this.backupKind(file) === "db") return path.join(realpath(this.home), "backups", path.basename(file));
    return path.join(realpath(path.dirname(file)), path.basename(file));
  }

  private withBackup(state: ReleaseState, file: string | null): ReleaseState {
    if (!file) return state;
    if (!this.backupKind(file)) throw new Error(`Invalid backup path: ${file}`);
    return { ...state, managedBackups: [...new Set([...(state.managedBackups ?? []), file].map((entry) => this.canonicalBackupPath(entry)))] };
  }

  /** Reserve the shared launcher and release home while holding the lifecycle lock. */
  bindHome(): void {
    const state = this.state();
    if (!state.configPath) this.save(state);
  }

  assertNoPendingTransaction(state = this.state()): void {
    if (state.pendingTransaction || state.pendingStop) {
      throw new CliError("UPDATE_RECOVERY_REQUIRED", "Run ooda update status to reconcile the interrupted transaction", EXIT.ATTENTION);
    }
  }

  /** Register a config backup while holding the lifecycle lock. */
  recordBackup(file: string): void { this.save(this.withBackup(this.state(), file)); }

  private currentSchemaLimit(state: ReleaseState): number | undefined {
    return state.current ? state.releases?.[state.current]?.supportedSchemaVersion : undefined;
  }
  assertStartCompatible(state = this.state(), config = this.config): void {
    const limit = this.currentSchemaLimit(state) ?? defaultSchemaCeiling(installedVersion(this.home), CURRENT_SCHEMA_VERSION);
    this.assertSchemaCompatible(config, limit);
  }
  private pairConfig(state: ReleaseState, id: string | null, authored: string | null, supportedSchemaVersion?: number): ReleaseState {
    if (!id) return state;
    const prior = state.releases?.[id];
    const supported = supportedSchemaVersion ?? prior?.supportedSchemaVersion;
    if (prior && this.configSnapshot(id, prior) === authored && prior.supportedSchemaVersion === supported) return state;
    const file = path.join(realpath(this.dir(id)), `config-snapshot-${randomUUID()}.json`);
    writeJsonAtomic(file, { authored });
    return { ...state, releases: { ...state.releases, [id]: { configSnapshotPath: file, supportedSchemaVersion: supported } } };
  }

  private configSnapshot(id: string, info: ReleaseInfo): string | null {
    if (!path.isAbsolute(info.configSnapshotPath) || realpath(path.dirname(info.configSnapshotPath)) !== realpath(this.dir(id)) ||
      !/^config-snapshot-[\da-f-]+\.json$/.test(path.basename(info.configSnapshotPath))) {
      throw new Error(`Invalid config snapshot for release ${id}`);
    }
    const snapshot = JSON.parse(fs.readFileSync(info.configSnapshotPath, "utf8")) as { authored?: unknown };
    if (snapshot.authored !== null && typeof snapshot.authored !== "string") throw new Error(`Invalid config snapshot for release ${id}`);
    return snapshot.authored;
  }

  private pinned(state: ReleaseState): Set<string> {
    return new Set([state.current, state.previous, state.staged, state.pendingTransaction?.previousReleaseId,
      state.pendingTransaction?.targetReleaseId].filter((id) => id != null));
  }

  private prune(state: ReleaseState, receipt: { backup?: string | null; configBackup?: string | null } = {}): ReleaseState {
    const { keepReleases: keep, keepDbBackups } = this.config.update;
    // A database backup is a full copy of ooda.db, so it has its own (smaller) limit; 0 keeps all backups.
    // Unset keeps one, except that keepReleases: 0 ("keep all") also keeps every DB backup unless explicitly bounded.
    const keepDb = keepDbBackups === undefined ? (keep ? 1 : 0) : keepDbBackups;
    if (!keep && !keepDb) return state;
    const retain = new Set([...keep ? state.history.slice(0, keep) : state.history, ...this.pinned(state)]);
    for (const entry of keep ? fs.readdirSync(this.root, { withFileTypes: true }) : []) {
      if (entry.isDirectory() && releaseId(entry.name) && !retain.has(entry.name)) this.remove(entry.name);
    }
    const managedBackups: string[] = [];
    const canonicalBackups = [...new Set((state.managedBackups ?? []).map((file) => this.canonicalBackupPath(file)))];
    for (const [kind, pinned, limit] of [["db", state.pendingTransaction?.backup ?? receipt.backup, keepDb],
      ["config", state.pendingTransaction?.previousConfigBackup ?? receipt.configBackup, keep]] as const) {
      const pinnedPath = pinned ? this.canonicalBackupPath(pinned) : undefined;
      const backups = canonicalBackups.filter((file) => this.backupKind(file) === kind)
        .flatMap((file, order) => {
          if (kind === "db" && !fs.lstatSync(path.dirname(file), { throwIfNoEntry: false })?.isDirectory()) return [];
          const info = fs.lstatSync(file, { throwIfNoEntry: false });
          return info?.isFile() ? [{ file, mtime: info.mtimeMs, order }] : [];
        })
        // zstd stores whole-second mtimes, so same-second backups tie; the later-recorded one is newer.
        .sort((a, b) => Number(b.file === pinnedPath) - Number(a.file === pinnedPath) || b.mtime - a.mtime || b.order - a.order);
      for (const { file } of limit ? backups.slice(limit) : []) fs.unlinkSync(file);
      managedBackups.push(...backups.slice(0, limit || undefined).map(({ file }) => file));
    }
    const history = state.history.filter((id) => retain.has(id));
    const next = { ...state, history, managedBackups };
    if (keep && state.releases) next.releases = Object.fromEntries(Object.entries(state.releases).filter(([id]) => retain.has(id)));
    this.save(next);
    return next;
  }
}
