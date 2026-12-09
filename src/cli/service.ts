import { execFile } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { raceAbort } from "@unblocklabs/ooda-sdk";
import { pidIsLive } from "../core/pid-lock.ts";
import { errorMessage } from "../core/errors.ts";
import { startTimer } from "../core/timer.ts";
import { atomicWrite, realpath, syncDirectory } from "./config-file.ts";
import { CliError, EXIT } from "./errors.ts";

export type ExecFn = (cmd: string, args: string[], opts?: { env?: NodeJS.ProcessEnv; timeout?: number; signal?: AbortSignal }) =>
  Promise<{ code: number; stdout: string; stderr: string }>;

export interface ServiceSpec {
  label: string;
  nodePath: string;
  entryPath: string;
  configPath: string;
  workingDir: string;
  logsDir: string;
  homeDir: string;
  pathEnv: string;
  shutdownTimeoutMs: number;
  xvfbDisplay?: string;
  uid?: number;
}

export interface ServiceStatus {
  platform: string;
  installed: boolean;
  owned: boolean;
  loaded: boolean;
  running: boolean;
  pid: number | null;
  unitPath: string;
  lingerEnabled?: boolean;
}

type StopOptions = {
  currentPid?: number | null;
  waitMs?: number;
  probeSignal?: AbortSignal;
  beforeStop?: () => void | Promise<void>;
  stopRequested?: (pid: number | null) => void;
};
export interface ServiceManager {
  unitPath(): string;
  workingDirectory?(): Promise<string | undefined>;
  render(): string;
  status(signal?: AbortSignal): Promise<ServiceStatus>;
  install(opts?: { replace?: boolean; start?: boolean; beforeWrite?: () => void; launcher?: { publish(): void; restore(): void };
    verifyStarted?: (previousPid: number | null, inspectRestartRequired?: boolean) => Promise<void | { restartRequired?: string[] }> }): Promise<{
    installed: boolean; unitPath: string; started: boolean; lingerWarning?: string;
  }>;
  uninstall(): Promise<{ uninstalled: boolean; unitPath: string }>;
  start(): Promise<void>;
  stop(opts?: StopOptions): Promise<void>;
  reloadSignal(): Promise<void>;
}

export const ownsDaemonPid = (service: ServiceManager) => async (pid: number, signal?: AbortSignal) => {
  const status = await service.status(signal);
  return status.owned && status.running && status.pid === pid;
};

const marker = "managed-by: ooda-harness";
export const systemdUnitName = (label: string) => label === "ai.unblocklabs.ooda-harness"
  ? "ooda-harness.service" : `${label.replace(/[^a-zA-Z0-9:_.-]/g, "_").replace(/^[-.]/, "_")}.service`;
const xmlEntities: Record<string, string> = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&apos;" };
const xml = (value: string) => value.replace(/[&<>"']/g, (char) => xmlEntities[char]);
const unxml = (value: string) => value.replace(/&(amp|lt|gt|quot|apos);/g,
  (entity) => Object.keys(xmlEntities).find((key) => xmlEntities[key] === entity) ?? entity);
/** OODA requires Node.js >=22.19.0; prerelease or build suffixes on the patch don't matter. */
export const nodeVersionOk = (major: number, minor: number) => major > 22 || (major === 22 && minor >= 19);
const daemonArgs = (spec: ServiceSpec) => [spec.nodePath, spec.entryPath, "--config", spec.configPath];
const launchdTimeout = (spec: ServiceSpec) => spec.shutdownTimeoutMs === 0 ? 0
  : Math.ceil((spec.shutdownTimeoutMs + 5_000) / 1_000);

export function renderLaunchdPlist(spec: ServiceSpec): string {
  return [
    '<?xml version="1.0" encoding="UTF-8"?>',
    '<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">',
    `<!-- ${marker} -->`,
    '<plist version="1.0">',
    "<dict>",
    `  <key>Label</key><string>${xml(spec.label)}</string>`,
    "  <key>ProgramArguments</key>",
    "  <array>",
    ...daemonArgs(spec).map((arg) => `    <string>${xml(arg)}</string>`),
    "  </array>",
    `  <key>WorkingDirectory</key><string>${xml(spec.workingDir)}</string>`,
    "  <key>EnvironmentVariables</key>",
    "  <dict>",
    `    <key>HOME</key><string>${xml(spec.homeDir)}</string>`,
    `    <key>PATH</key><string>${xml(spec.pathEnv)}</string>`,
    ...(spec.xvfbDisplay ? [`    <key>DISPLAY</key><string>${xml(spec.xvfbDisplay)}</string>`] : []),
    "  </dict>",
    "  <key>RunAtLoad</key><true/>",
    "  <key>KeepAlive</key><true/>",
    "  <key>ThrottleInterval</key><integer>5</integer>",
    `  <key>ExitTimeOut</key><integer>${launchdTimeout(spec)}</integer>`,
    `  <key>StandardOutPath</key><string>${xml(path.posix.join(spec.logsDir, "ooda.stdout.log"))}</string>`,
    `  <key>StandardErrorPath</key><string>${xml(path.posix.join(spec.logsDir, "ooda.stderr.log"))}</string>`,
    "</dict>",
    "</plist>",
    "",
  ].join("\n");
}

const escapeSpecifier = (value: string) => value.replaceAll("%", "%%");
function systemdQuote(value: string): string {
  return `"${escapeSpecifier(value).replace(/[\\"\x00-\x1f\x7f]/g, (char) =>
    char === '"' || char === "\\" ? `\\${char}`
      : `\\x${char.charCodeAt(0).toString(16).padStart(2, "0")}`)}"`;
}

function systemdPath(value: string): string {
  // WorkingDirectory takes an unquoted path, unlike ExecStart.
  if (!path.posix.isAbsolute(value) || /[\0\r\n]|[\s\\]$/.test(value)) {
    throw new CliError("INVALID_SERVICE_PATH", `Invalid systemd path: ${value}`, EXIT.USAGE);
  }
  return escapeSpecifier(value);
}

const systemdArg = (arg: string) => /^[\w./:+@=-]+$/.test(arg) ? arg : systemdQuote(arg);

function systemdCommand(content: string) {
  const starts = [...content.matchAll(/^\s*ExecStart\s*=([^\r\n]*)$/gm)];
  if (starts.length !== 1) return;
  // Decode the literal quoting emitted by renderSystemdUnit, not shell syntax.
  const line = starts[0][1].trim();
  const words = line.match(/"(?:[^"\\]|\\.)*"|[\w./:+@=-]+/g);
  if (words?.length !== 4 || words.join(" ") !== line) return;
  const argv = words.map((word) => (word.startsWith('"') ? word.slice(1, -1)
    .replace(/\\(["\\]|x[\da-f]{2})/gi, (_match, escape: string) =>
      escape.length === 1 ? escape : String.fromCharCode(parseInt(escape.slice(1), 16))) : word).replaceAll("%%", "%"));
  const flags = argv[0].startsWith(":") ? ["no-env-expand"] : [];
  argv[0] = argv[0].replace(/^:/, "");
  if (path.posix.isAbsolute(argv[0]) && argv[2] === "--config") return { argv, flags };
}

/** Lenient first-argv read for doctor, which also reports on hand-edited or foreign units. */
export function unitNodePath(content: string, mac: boolean): string | undefined {
  if (mac) {
    const arg = content.match(/<key>\s*ProgramArguments\s*<\/key>\s*<array>\s*<string>([^<]+)/)?.[1];
    return arg === undefined ? undefined : unxml(arg);
  }
  return content.match(/^\s*ExecStart\s*=\s*[:@+-]*(?:"((?:\\.|[^"])*)"|([^"\s]+))/m)?.slice(1).find(Boolean)
    ?.replace(/^[:@+-]+/, "")
    .replace(/\\x([\da-f]{2})|\\(["\\])|%%/gi, (_, hex, escaped) => hex ? String.fromCharCode(parseInt(hex, 16)) : escaped ?? "%");
}

export function renderSystemdUnit(spec: ServiceSpec): string {
  const args = daemonArgs(spec);
  // The ":" executable prefix disables systemd's environment expansion of argv.
  if (args.some((arg) => arg.includes("$"))) args[0] = ":" + args[0];
  const exec = args.map(systemdArg).join(" ");
  return [
    `# ${marker}`,
    "[Unit]",
    "Description=OODA Pi Harness Daemon",
    "After=network-online.target",
    "",
    "[Service]",
    "Type=simple",
    `ExecStart=${exec}`,
    "ExecReload=/bin/kill -HUP $MAINPID",
    `WorkingDirectory=${systemdPath(spec.workingDir)}`,
    `Environment=${systemdQuote(`PATH=${spec.pathEnv}`)}`,
    ...(spec.xvfbDisplay ? [`Environment=${systemdQuote(`DISPLAY=${spec.xvfbDisplay}`)}`] : []),
    "Restart=always",
    "RestartSec=5",
    `TimeoutStopSec=${spec.shutdownTimeoutMs > 0 ? `${spec.shutdownTimeoutMs + 5_000}ms` : "infinity"}`,
    "",
    "[Install]",
    "WantedBy=default.target",
    "",
  ].join("\n");
}

const defaultExec: ExecFn = (cmd, args, opts) => new Promise((resolve, reject) => {
  const signal = opts?.signal;
  signal?.throwIfAborted();
  let cancelTimeout: (() => void) | undefined;
  const cleanup = () => {
    cancelTimeout?.();
    signal?.removeEventListener("abort", onAbort);
  };
  const child = execFile(cmd, args, { env: opts?.env, encoding: "utf8" }, (err, stdout, stderr) => {
    cleanup();
    if (!err) resolve({ code: 0, stdout, stderr });
    else if (typeof err.code === "number") resolve({ code: err.code, stdout, stderr });
    else reject(err);
  });
  const terminate = (err: unknown) => {
    cleanup();
    child.kill("SIGKILL");
    reject(err);
  };
  const onAbort = () => terminate(signal?.reason);
  signal?.addEventListener("abort", onAbort, { once: true });
  if (opts?.timeout) cancelTimeout = startTimer(opts.timeout, () => terminate(
    Object.assign(new Error(`Timed out running ${cmd}`), { code: "ETIMEDOUT", killed: true })));
});

interface ServiceOptions {
  spec: ServiceSpec;
  platform?: NodeJS.Platform;
  exec?: ExecFn;
  env?: NodeJS.ProcessEnv;
}
type ExecResult = Awaited<ReturnType<ExecFn>>;

function checked(result: ExecResult, operation: string): ExecResult {
  if (result.code !== 0) {
    const message = result.stderr.trim() || result.stdout.trim() || `exit ${result.code}`;
    throw new CliError("SERVICE_COMMAND_FAILED", `${operation}: ${message}`);
  }
  return result;
}

const samePath = (actual: string, expected: string) => path.isAbsolute(actual) && realpath(actual) === realpath(expected);

function positivePid(raw: string | undefined): number | null {
  if (!raw || !/^\d+$/.test(raw)) return null;
  const pid = Number(raw);
  return Number.isSafeInteger(pid) && pid > 0 ? pid : null;
}

export function createServiceManager({
  spec, platform = process.platform, exec = defaultExec, env = process.env,
}: ServiceOptions): ServiceManager {
  const { homeDir } = spec;
  const mac = platform === "darwin";
  if (!mac && platform !== "linux") {
    throw new CliError("UNSUPPORTED_PLATFORM", `No OODA service manager for ${platform}`, EXIT.USAGE);
  }
  if (mac && !/^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(spec.label)) {
    throw new CliError("INVALID_SERVICE_LABEL", `Invalid launchd label: ${spec.label}`, EXIT.USAGE);
  }
  const uid = mac ? spec.uid ?? process.getuid?.() : undefined;
  if (mac && (uid === undefined || !Number.isSafeInteger(uid) || uid < 0)) {
    throw new CliError("INVALID_SERVICE_UID", "A valid user ID is required for launchd", EXIT.USAGE);
  }
  const domain = `gui/${uid}`;
  const target = `${domain}/${spec.label}`;
  const unitName = systemdUnitName(spec.label);
  const xdgConfig = env.XDG_CONFIG_HOME && path.isAbsolute(env.XDG_CONFIG_HOME)
    ? env.XDG_CONFIG_HOME : path.join(homeDir, ".config");
  const unitPath = mac
    ? path.join(homeDir, "Library", "LaunchAgents", `${spec.label}.plist`)
    : path.join(xdgConfig, "systemd", "user", unitName);
  const render = () => mac ? renderLaunchdPlist(spec) : renderSystemdUnit(spec);
  const launchctl = (...args: string[]) => exec("launchctl", args, { env });
  const systemctl = (...args: string[]) => exec("systemctl", ["--user", ...args], { env });
  const launchctlOk = async (...args: string[]) => checked(await launchctl(...args), `launchctl ${args[0]}`);
  const systemctlOk = async (...args: string[]) => checked(await systemctl(...args), `systemctl --user ${args[0]}`);

  function unitStat(): fs.Stats | undefined {
    try { return fs.lstatSync(unitPath); }
    catch (err) { if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err; }
  }

  function plistArgs(content: string): string[] | undefined {
    const args = content.match(/<key>\s*ProgramArguments\s*<\/key>\s*<array>([\s\S]*?)<\/array>/)?.[1];
    if (!args) return;
    const values = [...args.matchAll(/<string>([^<]*)<\/string>/g)].map((match) => unxml(match[1]));
    return values.length === 4 && values[2] === "--config" ? values : undefined;
  }

  function unitOwner(content: string): "owned" | "other-config" | "foreign" {
    const owner = (argv: string[]) => !samePath(argv[1], spec.entryPath) ? "foreign"
      : samePath(argv[3], spec.configPath) ? "owned" : "other-config";
    if (!mac) {
      if (!content.split(/\r?\n/).includes(`# ${marker}`)) return "foreign";
      const command = systemdCommand(content);
      if (!command) return "foreign";
      return owner(command.argv);
    }
    const values = plistArgs(content);
    if (!content.includes(`<!-- ${marker} -->`) ||
      content.match(/<key>\s*Label\s*<\/key>\s*<string>([^<]*)<\/string>/)?.[1] !== xml(spec.label) ||
      !values) return "foreign";
    return owner(values);
  }

  function ownershipError(owner: "other-config" | "foreign") {
    return new CliError(owner === "other-config" ? "SERVICE_OWNERSHIP_CONFLICT" : "FOREIGN_SERVICE",
      `${owner === "other-config" ? "Service belongs to a different config" : "Unmanaged service"}: ${unitPath}; ` +
      "use ooda service install --replace only after verifying ownership", EXIT.BUSY);
  }

  function requireOwned(): string {
    const existing = unitStat();
    if (!existing) throw new CliError("SERVICE_NOT_INSTALLED", `No managed unit at ${unitPath}`, EXIT.ATTENTION);
    if (!existing.isFile()) throw ownershipError("foreign");
    const content = fs.readFileSync(unitPath, "utf8");
    const owner = unitOwner(content);
    if (owner !== "owned") throw ownershipError(owner);
    return content;
  }

  function launchdEffectiveOwned(stdout: string, loaded: boolean, expectedUnit?: string): boolean {
    if (!loaded) return true;
    const expected = expectedUnit ? plistArgs(expectedUnit) : undefined;
    if (!expected) return false;
    const loadedPath = stdout.match(/^\s*path = (.+?)\s*$/m)?.[1];
    if (loadedPath !== undefined && !samePath(loadedPath, unitPath)) return false;
    const program = stdout.match(/^\s*program = (.+?)\s*$/m)?.[1];
    if (program !== undefined && !samePath(program, expected[0])) return false;
    const argsBlock = stdout.match(/^\s*arguments = \{\r?\n([\s\S]*?)\r?\n\s*\}/m)?.[1];
    if (argsBlock === undefined) return false;
    const actual = argsBlock.split(/\r?\n/).map((line) => line.trim()).filter(Boolean);
    if (actual.length !== expected.length) return false;
    return samePath(actual[0], expected[0]) && samePath(actual[1], expected[1]) &&
      actual[2] === expected[2] && samePath(actual[3], expected[3]);
  }

  async function launchdStatus(timeout?: number, expectedUnit?: string, signal?: AbortSignal) {
    signal?.throwIfAborted();
    const result = await exec("launchctl", ["print", target], { env, timeout, signal });
    if (![0, 36, 113].includes(result.code)) {
      throw new CliError("SERVICE_COMMAND_FAILED", `launchctl print: exit ${result.code}`);
    }
    const loaded = result.code !== 113;
    const pid = result.code === 0 ? positivePid(result.stdout.match(/^\s*pid = (\d+)\s*$/m)?.[1]) : null;
    const effectiveOwned = launchdEffectiveOwned(result.stdout, loaded, expectedUnit);
    return { loaded, running: pid !== null || (result.code === 0 && /^\s*state = running\s*$/m.test(result.stdout)), pid, effectiveOwned };
  }

  async function linger(signal?: AbortSignal): Promise<boolean | undefined> {
    signal?.throwIfAborted();
    try {
      const result = await exec("loginctl", ["show-user", env.USER || env.LOGNAME || os.userInfo().username, "-p", "Linger"], { env, signal });
      if (result.code !== 0) return;
      const value = result.stdout.trim();
      if (value === "Linger=yes") return true;
      if (value === "Linger=no") return false;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
    }
  }

  async function effectiveExecStartMatches(content: string, signal?: AbortSignal): Promise<boolean> {
    signal?.throwIfAborted();
    const expected = systemdCommand(content);
    if (!expected || unitOwner(content) !== "owned") return false;
    // systemctl show joins argv with spaces. Read the same command over D-Bus
    // to distinguish one argument containing spaces from several arguments.
    const service = "org.freedesktop.systemd1";
    const unitObject = unitName.replace(/^\d|[^A-Za-z\d]/g, (char) => "_" + char.charCodeAt(0).toString(16));
    const result = await exec("busctl", ["--user", "--json=short", "get-property", service,
      `/org/freedesktop/systemd1/unit/${unitObject}`, service + ".Service", "ExecStartEx"], { env, signal });
    checked(result, "busctl --user get-property ExecStartEx");
    const { data } = JSON.parse(result.stdout) as { data?: unknown };
    if (!Array.isArray(data) || data.length !== 1 || !Array.isArray(data[0])) return false;
    const [executable, argv, flags] = data[0] as unknown[];
    const matches = (actual: unknown, wanted: string[]) => Array.isArray(actual) &&
      actual.length === wanted.length && wanted.every((arg, i) => actual[i] === arg);
    return executable === expected.argv[0] && matches(argv, expected.argv) && matches(flags, expected.flags);
  }

  async function systemdProperties(signal?: AbortSignal) {
    signal?.throwIfAborted();
    const result = await exec("systemctl", ["--user", "show", unitName,
      "--property=LoadState,ActiveState,MainPID,FragmentPath,DropInPaths,WorkingDirectory"], { env, signal });
    const props = new Map(result.stdout.trimEnd().split("\n").map((line) => {
      const split = line.indexOf("=");
      return [line.slice(0, split), line.slice(split + 1)];
    }));
    if (props.get("LoadState") !== "not-found") checked(result, "systemctl --user show");
    return props;
  }

  async function systemdStatus(signal?: AbortSignal) {
    const props = await systemdProperties(signal);
    const loadState = props.get("LoadState");
    const loaded = loadState === "loaded";
    const pid = loaded ? positivePid(props.get("MainPID")) : null;
    const fragment = props.get("FragmentPath");
    const fragmentMatches = fragment === unitPath || (!!fragment && fs.existsSync(fragment) && fs.existsSync(unitPath) &&
      fs.realpathSync(fragment) === fs.realpathSync(unitPath));
    const effectiveOwned = loadState === "not-found" || (loaded && fragmentMatches && unitStat()?.isFile() === true &&
      await effectiveExecStartMatches(fs.readFileSync(unitPath, "utf8"), signal));
    return {
      loaded, running: loaded && props.get("ActiveState") === "active", pid,
      effectiveOwned,
      fragmentMatches, dropIns: props.get("DropInPaths"),
    };
  }

  async function requireLaunchdOwned(unit: string) {
    const current = await launchdStatus(undefined, unit);
    if (current.loaded && !current.effectiveOwned) throw ownershipError("foreign");
    return current;
  }

  function requireEffective(status: Awaited<ReturnType<typeof systemdStatus>>) {
    if (!status.effectiveOwned) throw new CliError("SERVICE_OWNERSHIP_CONFLICT",
      `Effective systemd unit ${unitName} does not belong to ${spec.configPath}; check FragmentPath, ExecStart and DropInPaths`, EXIT.BUSY);
  }

  async function verifyNode() {
    const result = await exec(spec.nodePath, ["-v"], { env, timeout: 5_000 }).catch(() => undefined);
    const version = result?.stdout.trim().match(/^v(\d+)\.(\d+)\.(\d+)(?:\+[-.\w]+)?$/);
    if (result?.code !== 0 || !version || !nodeVersionOk(Number(version[1]), Number(version[2]))) {
      throw new CliError("INVALID_NODE", `Expected a working Node.js >=22.19.0 at ${spec.nodePath}`, EXIT.ATTENTION);
    }
  }

  async function lingerWarning() {
    if (!mac && await linger() === false) {
      return "User lingering is disabled; enable it with loginctl enable-linger to run OODA without a login session.";
    }
  }

  async function bootstrap() {
    for (let attempt = 0;; attempt++) {
      const result = await launchctl("bootstrap", domain, unitPath);
      if (attempt === 5 || ![5, 37].includes(result.code)) {
        checked(result, "launchctl bootstrap");
        return;
      }
      await delay(100);
    }
  }

  async function stopOwnedJob({ currentPid, waitMs, probeSignal, beforeStop, stopRequested }: StopOptions = {},
    oldUnit?: string, allowForeign = false) {
    const checkPid = (pid: number | null) => {
      if (currentPid != null && pid !== currentPid) throw new CliError("DAEMON_BUSY", "Service PID changed before stop", EXIT.BUSY);
    };
    const prepareStop = async () => {
      probeSignal?.throwIfAborted();
      await beforeStop?.();
      probeSignal?.throwIfAborted();
    };
    const requestStop = async (pid: number | null, cmd: string, args: string[], timeout?: number, gone: number[] = []) => {
      // A lost or failed supervisor reply does not prove the job never got the request.
      stopRequested?.(pid);
      const result = await exec(cmd, args, { env, timeout });
      if (!gone.includes(result.code)) checked(result, `${cmd} ${args[0] === "--user" ? "--user stop" : args[0]}`);
    };
    if (mac) {
      const timeout = oldUnit?.match(/<key>\s*ExitTimeOut\s*<\/key>\s*<integer>(\d+)<\/integer>/)?.[1];
      const exitSec = timeout === undefined ? launchdTimeout(spec) : Number(timeout);
      const budget = waitMs ?? (exitSec === 0 ? 0 : (exitSec + 2) * 1_000);
      const deadline = budget > 0 ? performance.now() + budget : Infinity;
      const timeoutError = () => new CliError("SERVICE_STOP_TIMEOUT", `Timed out waiting for ${target} to unload and exit`);
      const remaining = () => {
        if (!Number.isFinite(deadline)) return undefined;
        const ms = Math.floor(deadline - performance.now());
        if (ms <= 0) throw timeoutError();
        return ms;
      };
      const stopCall = async <T>(run: (timeout?: number) => Promise<T>) => {
        const timeout = remaining();
        try { return await run(timeout); }
        catch (err) {
          if (timeout !== undefined && (err as { killed?: boolean }).killed) throw timeoutError();
          throw err;
        }
      };
      const before = await stopCall((t) => raceAbort(launchdStatus(t, oldUnit, probeSignal), probeSignal, () => probeSignal?.reason));
      if (!allowForeign && before.loaded && !before.effectiveOwned) throw ownershipError("foreign");
      if (before.pid !== null) checkPid(before.pid);
      const pids = new Set([currentPid, before.pid].filter((pid) => pid != null));
      if (before.loaded) {
        await prepareStop();
        await stopCall((t) => requestStop(before.pid, "launchctl", ["bootout", domain, unitPath], t, [36, 113]));
      }
      let status = before.loaded ? await stopCall((t) => launchdStatus(t, oldUnit)) : before;
      while (status.loaded || [...pids].some(pidIsLive)) {
        if (status.pid !== null) pids.add(status.pid);
        await delay(Math.min(100, remaining() ?? 100));
        status = await stopCall((t) => launchdStatus(t, oldUnit));
      }
      return;
    }
    const oldTimeout = oldUnit?.match(/^TimeoutStopSec=(\d+)ms$/m)?.[1];
    const budget = waitMs ?? (oldUnit?.includes("\nTimeoutStopSec=infinity\n") ? 0
      : oldTimeout !== undefined ? Number(oldTimeout) + 2_000
        : spec.shutdownTimeoutMs === 0 ? 0 : spec.shutdownTimeoutMs + 7_000);
    const timeoutError = new CliError("SERVICE_STOP_TIMEOUT", `Timed out waiting for ${unitName} to stop and exit`);
    const deadline = budget > 0 ? performance.now() + budget : Infinity;
    const controller = budget > 0 ? new AbortController() : undefined;
    const cancel = controller && startTimer(budget, () => controller.abort(timeoutError));
    const stopSignal = controller?.signal;
    const preStopSignal = probeSignal && stopSignal ? AbortSignal.any([probeSignal, stopSignal]) : probeSignal ?? stopSignal;
    try {
      const before = await raceAbort(systemdStatus(preStopSignal), preStopSignal, () => preStopSignal?.reason);
      if (!allowForeign) requireEffective(before);
      checkPid(before.pid);
      await raceAbort(prepareStop(), stopSignal, () => stopSignal?.reason);
      stopSignal?.throwIfAborted();
      const remaining = Math.floor(deadline - performance.now());
      if (remaining <= 0) throw timeoutError;
      try { await requestStop(before.pid, "systemctl", ["--user", "stop", unitName], Number.isFinite(remaining) ? remaining : undefined); }
      catch (err) { if ((err as { killed?: boolean }).killed) throw timeoutError; throw err; }
      const after = await raceAbort(systemdProperties(stopSignal), stopSignal, () => stopSignal?.reason);
      if (!["inactive", "failed"].includes(after.get("ActiveState") ?? "") || positivePid(after.get("MainPID")) !== null ||
        (before.pid !== null && pidIsLive(before.pid))) {
        throw new CliError("SERVICE_STOP_UNVERIFIED", `Could not verify ${unitName} stopped${before.pid === null ? "" : ` and PID ${before.pid} exited`}`);
      }
    } finally { cancel?.(); }
  }

  async function stop(opts?: StopOptions) {
    const old = requireOwned();
    await stopOwnedJob(opts, old);
  }

  return {
    unitPath: () => unitPath,
    async workingDirectory() {
      const effective = mac ? undefined : (await systemdProperties()).get("WorkingDirectory");
      if (effective) return effective;
      if (!unitStat()?.isFile()) return;
      const content = fs.readFileSync(unitPath, "utf8");
      if (!mac) return content.match(/^WorkingDirectory=(.*)$/m)?.[1]?.replaceAll("%%", "%");
      const directory = content.match(/<key>\s*WorkingDirectory\s*<\/key>\s*<string>([^<]*)<\/string>/)?.[1];
      return directory === undefined ? undefined : unxml(directory);
    },
    render,
    async status(signal) {
      const existing = unitStat();
      const unitText = existing?.isFile() ? fs.readFileSync(unitPath, "utf8") : undefined;
      const diskOwned = unitText !== undefined && unitOwner(unitText) === "owned";
      if (mac) {
        const { loaded, running, pid, effectiveOwned } = await launchdStatus(undefined, diskOwned ? unitText : undefined, signal);
        return { platform, installed: Boolean(existing), owned: diskOwned && effectiveOwned, unitPath, loaded, running, pid };
      }
      const { loaded, running, pid, effectiveOwned } = await systemdStatus(signal);
      return { platform, installed: Boolean(existing), owned: diskOwned && effectiveOwned, unitPath, loaded, running, pid, lingerEnabled: await linger(signal) };
    },
    async install({ replace = false, start = true, beforeWrite, launcher, verifyStarted } = {}) {
      const existing = unitStat();
      if (existing && !existing.isFile()) throw ownershipError("foreign");
      const prior = existing ? fs.readFileSync(unitPath) : undefined;
      const oldUnit = prior?.toString("utf8");
      const owner = oldUnit === undefined ? undefined : unitOwner(oldUnit);
      if (owner && owner !== "owned" && !replace) throw ownershipError(owner);
      await verifyNode();
      const content = render();
      const changed = oldUnit !== content;
      // Snapshot supervisor state before publishing a replacement. launchd's
      // stop path also checks when an existing job unloads.
      const systemdBefore = mac ? undefined : await systemdStatus();
      const before = mac ? await launchdStatus(undefined, oldUnit) : systemdBefore;
      const takeover = replace && (owner !== "owned" || (mac && before?.loaded && !before.effectiveOwned));
      if (!existing && before?.loaded && !replace) throw ownershipError("foreign");
      if (mac && before?.loaded && !before.effectiveOwned && !replace) throw ownershipError("foreign");
      if (systemdBefore && (!takeover || systemdBefore.dropIns || (existing && systemdBefore.loaded && !systemdBefore.fragmentMatches))) {
        requireEffective(systemdBefore);
      }
      const enablement = mac ? undefined : (await systemctl("is-enabled", unitName)).stdout.trim();
      beforeWrite?.();
      if (!changed && !launcher && before?.loaded && before.running && before.pid !== null && before.effectiveOwned) {
        const live = start ? await verifyStarted?.(null, true) : undefined;
        if (!start || !verifyStarted || live?.restartRequired?.length === 0) {
          if (!mac && enablement !== "enabled") await systemctlOk("enable", unitName);
          return { installed: true, unitPath, started: start, ...(mac ? {} : { lingerWarning: await lingerWarning() }) };
        }
      }
      fs.mkdirSync(path.dirname(unitPath), { recursive: true });
      if (mac) fs.mkdirSync(spec.logsDir, { recursive: true });
      const assertUnchanged = () => {
        const current = unitStat();
        if ((!current && existing) || (current && (!prior || !current.isFile() || !fs.readFileSync(unitPath).equals(prior)))) {
          throw new CliError("SERVICE_OWNERSHIP_CONFLICT", `Service unit changed during install: ${unitPath}`, EXIT.BUSY);
        }
      };
      let wroteUnit = false;
      let oldJobStopPid: number | null | undefined;
      let oldJobStopped = false;
      let launchAttempted = false;
      let systemdChanged = false;
      let launcherPublicationAttempted = false;
      try {
        if (before?.loaded && ((mac && start) || (!start && (takeover || changed || launcher)))) {
          // Keep the old unit and launcher in place until the stale job exits.
          assertUnchanged();
          await stopOwnedJob({ stopRequested: (pid) => { oldJobStopPid = pid; } }, oldUnit, takeover);
          oldJobStopped = true;
        }
        if (changed) {
          atomicWrite(unitPath, content, 0o644, assertUnchanged);
          wroteUnit = true;
        }
        launcherPublicationAttempted = !!launcher;
        launcher?.publish();
        if (mac) {
          await launchctlOk("enable", target);
          if (start) {
            launchAttempted = true;
            await bootstrap();
            await verifyStarted?.(before?.pid ?? null);
          }
          return { installed: true, unitPath, started: start };
        }
        const restartActive = start && before?.running;
        systemdChanged = true;
        await systemctlOk("daemon-reload");
        requireEffective(await systemdStatus());
        await systemctlOk("enable", unitName);
        if (start) {
          launchAttempted = true;
          await systemctlOk(restartActive ? "restart" : "start", unitName);
          await verifyStarted?.(before?.pid ?? null);
        }
      } catch (err) {
        let candidateStopError: unknown;
        if (launchAttempted) {
          try { await stop(); } catch (err) { candidateStopError = err; }
        }
        // The on-disk unit is restored even if the supervisor is unavailable.
        try {
          const freshSystemdUnit = !mac && wroteUnit && !prior && !before?.loaded;
          let disableError: unknown;
          if (freshSystemdUnit) {
            // systemd needs the new file to remove the enablement links it created.
            try { await systemctlOk("disable", unitName); }
            catch (err) { disableError = err; }
          }
          if (wroteUnit) {
            if (prior && existing) atomicWrite(unitPath, prior, existing.mode & 0o777);
            else { fs.unlinkSync(unitPath); syncDirectory(path.dirname(unitPath)); }
          }
          if (launcherPublicationAttempted) launcher?.restore();
          if (mac && oldJobStopPid !== undefined && !candidateStopError) {
            if (!oldJobStopped && ((await launchdStatus(1_000, oldUnit)).loaded ||
              [oldJobStopPid, before?.pid].some((pid) => pid != null && pidIsLive(pid)))) {
              throw new CliError("SERVICE_STOP_UNVERIFIED", `Could not verify ${target} unloaded and exited`);
            }
            if (oldUnit === undefined) throw new CliError("SERVICE_START_UNVERIFIED", `No prior plist to restore for ${target}`);
            if (!wroteUnit) assertUnchanged();
            await bootstrap();
            const restored = await launchdStatus(1_000, oldUnit);
            if (!restored.loaded || !restored.effectiveOwned) {
              throw new CliError("SERVICE_START_UNVERIFIED", `Could not verify ${target} was restored`);
            }
          }
          if (!mac && (systemdChanged || wroteUnit)) {
            if (!freshSystemdUnit) {
              await systemctlOk(enablement === "enabled" ? "enable" : "disable", unitName);
              if (enablement === "enabled-runtime") {
                checked(await systemctl("enable", "--runtime", unitName), "systemctl --user enable --runtime");
              }
            }
            if (!candidateStopError) await systemctlOk("daemon-reload");
            if (disableError) throw disableError;
          }
          if (candidateStopError) throw candidateStopError;
          if (!mac && before?.running && (launchAttempted || oldJobStopPid !== undefined)) {
            if (!launchAttempted && !oldJobStopped) throw new CliError("SERVICE_STOP_UNVERIFIED", `Could not verify ${unitName} stopped`);
            await systemctlOk("start", unitName);
            const restored = await systemdProperties();
            if (restored.get("ActiveState") !== "active" || positivePid(restored.get("MainPID")) === null) {
              throw new CliError("SERVICE_START_UNVERIFIED", `Could not verify ${unitName} resumed running`);
            }
          }
        } catch (rollbackError) {
          throw new CliError("SERVICE_ROLLBACK_FAILED",
            `Service install failed: ${errorMessage(err)}; restoration failed: ` +
            (candidateStopError && candidateStopError !== rollbackError ? `${errorMessage(candidateStopError)}; ` : "") + errorMessage(rollbackError));
        }
        throw err;
      }
      return { installed: true, unitPath, started: start, lingerWarning: await lingerWarning() };
    },
    async uninstall() {
      const existing = unitStat();
      if (!existing) return { uninstalled: false, unitPath };
      const unit = requireOwned();
      if (mac) await stopOwnedJob(undefined, unit);
      else {
        requireEffective(await systemdStatus());
        await systemctlOk("disable", "--now", unitName);
      }
      fs.unlinkSync(unitPath);
      if (!mac) await systemctlOk("daemon-reload");
      return { uninstalled: true, unitPath };
    },
    async start() {
      const unit = requireOwned();
      if (!mac) {
        requireEffective(await systemdStatus());
        await systemctlOk("start", unitName);
      } else {
        const current = await requireLaunchdOwned(unit);
        if (current.loaded) await launchctlOk("kickstart", target);
        else await bootstrap();
      }
    },
    stop,
    async reloadSignal() {
      const unit = requireOwned();
      if (mac) {
        await requireLaunchdOwned(unit);
        await launchctlOk("kill", "SIGHUP", target);
      } else {
        requireEffective(await systemdStatus());
        await systemctlOk("reload", unitName);
      }
    },
  };
}
