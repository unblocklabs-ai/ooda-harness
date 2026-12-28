import assert from "node:assert/strict";
import childProcess, { execFile, spawn, spawnSync, type SpawnSyncOptionsWithStringEncoding } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs";
import { createServer } from "node:http";
import { syncBuiltinESMExports } from "node:module";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { mock, test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { pathToFileURL } from "node:url";
import { CORE, Releases, type Installer, type PreflightRunner } from "../src/cli/releases.ts";
import { CliError, EXIT } from "../src/cli/errors.ts";
import { decompressSnapshot, isCompressedSnapshot } from "../src/cli/snapshots.ts";
import { daemonStartId } from "../src/cli/host.ts";
import { ipcJson, ipcRequest } from "../src/cli/ipc.ts";
import type { ServiceManager } from "../src/cli/service.ts";
import { getPackageVersion, loadConfig, stateDbPath } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { CURRENT_SCHEMA_VERSION, restoreJournalPath, StateDb } from "../src/store/db.ts";
import { schema } from "../src/store/schema.ts";
import { publishDaemonLock } from "../src/core/pid-lock.ts";
import { createServiceManager, systemdUnitName } from "../src/cli/service.ts";

const exec = promisify(execFile);
const repo = path.dirname(import.meta.dirname);
const cli = path.join(repo, "src", "cli.ts");
const pkg = "@fixture/extension";
const principal = { medium: "cli", chatType: "direct", userId: "tester" } as const;
const json = (file: string) => JSON.parse(fs.readFileSync(file, "utf8"));
const write = (file: string, value: unknown) => fs.writeFileSync(file, JSON.stringify(value, null, 2));

function home(t: TestContext, symlinked = false) {
  const tmp = fs.mkdtempSync("/tmp/ooda-cli-test-");
  t.after(() => fs.rmSync(tmp, { recursive: true, force: true }));
  const root = symlinked ? path.join(tmp, "alias") : tmp;
  if (symlinked) {
    const real = path.join(tmp, "real");
    fs.mkdirSync(real);
    fs.symlinkSync(real, root, "dir");
  }
  const socket = path.join(root, "api.sock");
  const configPath = path.join(root, "ooda.json");
  const authored = {
    agent: { workspace: root, stateDir: path.join(root, "state"), skillsDirs: [] },
    api: { socketPath: socket, port: -1, token: "${WAVE_TWO_TEST_SECRET}" },
    update: { healthTimeoutSec: 0.6, keepReleases: 3 },
    cron: { enabled: false },
    config: { hotReload: false },
  };
  write(configPath, authored);
  const { config } = loadConfig(configPath);
  const run = (...args: string[]) => exec(process.execPath, [cli, "--config", configPath, ...args], {
    cwd: root, timeout: 10_000, env: { ...process.env, HOME: root, XDG_CONFIG_HOME: path.join(root, ".config") },
  });
  return { root, socket, configPath, config, authored, run };
}

/** Open a pre-update backup read-only; with zstd installed it is a compressed archive. */
function openBackup(file: string) {
  if (!isCompressedSnapshot(file)) return new DatabaseSync(file, { readOnly: true });
  const plain = path.join(path.dirname(path.dirname(file)), `backup-${randomUUID()}.db`);
  decompressSnapshot(file, plain);
  return new DatabaseSync(plain, { readOnly: true });
}

function envelope(code: number, error: string) {
  return (err: unknown) => {
    const failure = err as { code: number; stderr: string };
    assert.equal(failure.code, code, failure.stderr);
    assert.equal(JSON.parse(failure.stderr).error.code, error);
    return true;
  };
}

function supervisedCli(fixture: ReturnType<typeof home>) {
  const { root, configPath, socket } = fixture;
  const label = loadConfig(configPath).config.service.label;
  const xdg = path.join(root, "xdg");
  const unitPath = process.platform === "darwin" ? path.join(root, "Library", "LaunchAgents", `${label}.plist`)
    : path.join(xdg, "systemd", "user", systemdUnitName(label));
  const bin = path.join(root, "supervisor-bin");
  fs.mkdirSync(bin);
  for (const name of ["launchctl", "systemctl", "loginctl", "busctl"]) {
    fs.writeFileSync(path.join(bin, name), `#!${process.execPath}
const http = require("node:http");
const fs = require("node:fs");
const file = ${JSON.stringify(unitPath)};
const cmd = process.argv.slice(2).find(arg => arg !== "--user");
if (process.argv.includes("get-property")) {
  const args = fs.readFileSync(file, "utf8").match(/^ExecStart=(.*)$/m)[1].split(" ");
  console.log(JSON.stringify({ type: "a(sasasttttuii)", data: [[args[0], args, [], 0, 0, 0, 0, 0, 0, 0]] }));
  process.exit(0);
}
const request = (action, reply) => {
  const req = http.request({ socketPath: ${JSON.stringify(socket)}, method: "POST", path: "/fixture-" + action }, res => {
    let body = "";
    res.on("data", chunk => { body += chunk; });
    res.on("end", () => { if (res.statusCode !== 200) process.exitCode = 78; else reply?.(JSON.parse(body)); });
  });
  req.on("error", () => { process.exitCode = 78; });
  req.end();
};
if (cmd === "print" || cmd === "show") {
  const report = ({ running, pid }) => {
    if (cmd === "print") {
      if (running) {
        const text = fs.existsSync(file) ? fs.readFileSync(file, "utf8") : "";
        const m = text.match(/<key>\\s*ProgramArguments\\s*<\\/key>\\s*<array>([\\s\\S]*?)<\\/array>/);
        const args = m ? [...m[1].matchAll(/<string>([^<]*)<\\/string>/g)].map((x) => x[1]) : [];
        console.log("state = running\\npid = " + pid + (args.length ? "\\nprogram = " + args[0] + "\\narguments = {\\n  " + args.join("\\n  ") + "\\n}" : ""));
      } else process.exitCode = 113;
    } else if (!fs.existsSync(file)) {
      console.log("LoadState=not-found\\nActiveState=inactive\\nMainPID=0"); process.exitCode = 4;
    } else {
      const text = fs.readFileSync(file, "utf8");
      const args = text.match(/^ExecStart=(.*)$/m)[1];
      console.log("LoadState=loaded\\nActiveState=" + (running ? "active" : "inactive") + "\\nMainPID=" + (pid ?? 0));
      console.log("FragmentPath=" + file + "\\nExecStart={ path=" + args.split(" ")[0] + " ; argv[]=" + args + " ; ignore_errors=no ; pid=" + (pid ?? 0) + " }");
      console.log("WorkingDirectory=" + text.match(/^WorkingDirectory=(.*)$/m)[1]);
    }
  };
  if (fs.existsSync(file)) request("supervisor", report); else report({ running: false });
}
if (cmd === "show-user") console.log("Linger=yes");
if (["bootstrap", "start", "kickstart", "restart"].includes(cmd)) request("start");
if (["stop", "bootout"].includes(cmd)) request("stop");
`, { mode: 0o700 });
  }
  return (...args: string[]) => exec(process.execPath, [cli, ...(args[0] === "--config" ? [] : ["--config", configPath]), ...args], {
    cwd: root, timeout: 10_000,
    env: { ...process.env, HOME: root, XDG_CONFIG_HOME: xdg, PATH: `${bin}:${process.env.PATH}` },
  });
}

function installed(dir: string, version: string, dependencies: Record<string, string> = { [CORE]: version }) {
  const core = path.join(dir, "node_modules", CORE);
  fs.mkdirSync(core, { recursive: true });
  write(path.join(dir, "package.json"), { dependencies });
  write(path.join(core, "package.json"), { version });
}

function installedCli(dir: string, source: string) {
  const core = path.join(dir, "node_modules", CORE);
  const bin = path.join(dir, "node_modules", ".bin");
  fs.mkdirSync(bin, { recursive: true });
  const entry = path.join(core, "cli.cjs");
  fs.writeFileSync(entry, source);
  fs.symlinkSync(path.relative(bin, entry), path.join(bin, "ooda"));
  return entry;
}

function installedDaemon(dir: string) {
  const entry = path.join(dir, "node_modules", CORE, "dist", "main.js");
  const bin = path.join(dir, "node_modules", ".bin");
  fs.mkdirSync(path.dirname(entry), { recursive: true });
  fs.mkdirSync(bin, { recursive: true });
  fs.writeFileSync(entry, 'console.log("runtime imported")');
  fs.symlinkSync(path.relative(bin, entry), path.join(bin, "oodad"));
}

const doctorReport = { ok: true, supportedSchemaVersion: 1,
  checks: ["node-engine", "config-valid", "config-unknown-keys", "plugins-preflight", "sqlite-schema"].map((id) => ({ id, status: "pass" })) };

const fixtureStartIds = new Map<number, string>();
test.before(() => {
  if (process.platform !== "darwin" || daemonStartId(process.pid) !== null) return;
  // Restricted macOS runners cannot execute ps. Only stub start-time reads for fixture children.
  const realSpawn = childProcess.spawnSync;
  mock.method(childProcess, "spawnSync", (cmd: string, args: string[], opts: SpawnSyncOptionsWithStringEncoding) => {
    if (cmd === "/bin/ps" && args[1] === "lstart=") {
      const id = fixtureStartIds.get(Number(args[3]));
      if (id) return { status: 0, stdout: id };
    }
    return realSpawn(cmd, args, opts);
  });
  syncBuiltinESMExports();
});
test.after(() => { mock.restoreAll(); syncBuiltinESMExports(); });

async function resident(t: TestContext, socket: string, runtime: string, initial: string, ownedQuiesce = false) {
  const spawnProcess = () => {
    const child = spawn("/bin/sleep", ["60"], { stdio: "ignore" });
    const pid = child.pid!;
    fixtureStartIds.set(pid, randomUUID());
    child.once("exit", () => fixtureStartIds.delete(pid));
    return child;
  };
  let processHandle = spawnProcess();
  const exitProcess = async () => {
    if (processHandle.exitCode !== null || processHandle.signalCode !== null) return;
    const exited = once(processHandle, "exit");
    processHandle.kill();
    await exited;
  };
  t.after(exitProcess);
  let version = initial;
  let pid = processHandle.pid!;
  let turn = true;
  let children = 1;
  let cronRuns = 0;
  let pendingIngress = 0;
  let backgroundProcesses = 0, pendingReplies = 0;
  let legacyConversations: string[] | undefined;
  let now = 0;
  let running = true;
  let rejectVersion: string | undefined;
  let failNext = false;
  let supervisorHangs = false;
  let hungProbes = 0;
  let failedPlugins: string[] = [];
  let restartRequired: string[] = [];
  let afterStart: (() => void) | undefined;
  let afterStop: (() => void) | undefined;
  let wrongRuntime = false;
  let wrongFingerprint = false;
  let omitted: "runtime" | "config" | undefined;
  let races = 0;
  let quiesceTimeouts = 0;
  const leases: unknown[] = [];
  let quiesced = false;
  let leaseToken: string | undefined;
  let beforePromotion: ((token: string) => void) | undefined;
  let refuseUnquiesce = false;
  let statusTimeouts = 0;
  let stopCount = 0;
  let startCount = 0;
  let reportedRuntime: string | undefined;
  let reportedPid: number | undefined;
  const server = createServer(async (req, res) => {
    // The interrupted updater runs in a child process; the supervisor survives it.
    if (req.url === "/fixture-supervisor") {
      if (supervisorHangs) { hungProbes++; return; }
      res.end(JSON.stringify(await service.status()));
      return;
    }
    if (req.url === "/fixture-start") { await service.start(); res.end("{}"); return; }
    if (req.url === "/fixture-stop") { await service.stop(); res.end("{}"); return; }
    if (!running) { res.destroy(); return; }
    if (req.method === "POST" && req.url === "/v1/quiesce" && !/^0\.0\.[012]$/.test(version)) {
      let body = "";
      for await (const chunk of req) body += chunk;
      const lease = JSON.parse(body);
      leases.push(lease.leaseMs);
      if (quiesceTimeouts > 0) { quiesceTimeouts--; return; }
      if (races > 0) { races--; res.writeHead(409).end(JSON.stringify({ busy: true, activeTurns: ["racing"] })); return; }
      if (ownedQuiesce) {
        if (typeof lease.leaseToken !== "string") { res.writeHead(400).end(); return; }
        leaseToken = lease.leaseToken;
      }
      quiesced = true;
      if (lease.stopPid !== undefined) beforePromotion?.(lease.leaseToken);
      res.end(JSON.stringify({ ok: true, quiesced: true, leaseMs: lease.leaseMs, leaseToken,
        ...(lease.stopPid === pid && { stopFence: { pid, token: lease.leaseToken } }) }));
      return;
    }
    if (req.method === "POST" && req.url === "/v1/unquiesce") {
      let body = "";
      for await (const chunk of req) body += chunk;
      if (refuseUnquiesce || (ownedQuiesce && quiesced && JSON.parse(body).leaseToken !== leaseToken)) { res.writeHead(409).end(); return; }
      quiesced = false;
      res.end(JSON.stringify({ ok: true, quiesced: false }));
      return;
    }
    if (req.method === "POST" && req.url === "/v1/reload") {
      req.resume();
      res.end(JSON.stringify({ reloaded: ["runtime"], restartRequired: [], failedPlugins: [] }));
      return;
    }
    if (req.url !== "/status") { res.writeHead(404).end(); return; }
    if (statusTimeouts > 0) { statusTimeouts--; return; }
    res.end(JSON.stringify({ ok: true, pid: reportedPid ?? pid, version, failedPlugins, restartRequired,
      activeTurns: turn ? [{ sessionKey: "cli:work" }] : [],
      activeConversations: legacyConversations, runningChildRuns: legacyConversations ? undefined : children,
      runningCronRuns: cronRuns, pendingIngress, backgroundProcesses, pendingReplies,
      runtimePath: omitted === "runtime" ? undefined : wrongRuntime ? path.dirname(runtime) : reportedRuntime ?? fs.realpathSync(runtime),
      configFingerprint: omitted === "config" ? undefined : wrongFingerprint ? "wrong-fingerprint" : createHash("sha256")
        .update(fs.readFileSync(path.join(path.dirname(runtime), "ooda.json"))).digest("hex") }));
  });
  await new Promise<void>((resolve, reject) => server.once("error", reject).listen(socket, resolve));
  t.after(() => new Promise<void>((resolve) => {
    server.close(() => resolve());
    server.closeAllConnections();
  }));
  const unitPath = path.join(path.dirname(runtime), "fixture.service");
  fs.writeFileSync(unitPath, "");
  const start = async () => {
    startCount++;
    version = json(path.join(runtime, "node_modules", CORE, "package.json")).version;
    if (version === rejectVersion || failNext) version = "wrong-version";
    failNext = false;
    failedPlugins = [];
    restartRequired = [];
    await exitProcess();
    processHandle = spawnProcess();
    pid = processHandle.pid!;
    running = true;
    const hook = afterStart;
    afterStart = undefined;
    hook?.();
  };
  const service: ServiceManager = {
    unitPath: () => unitPath,
    render: () => "",
    status: async () => ({ platform: "test", installed: true, owned: true, loaded: running, running, pid: running ? pid : null, unitPath }),
    install: async () => ({ installed: true, started: true, unitPath: "" }),
    uninstall: async () => ({ uninstalled: true, unitPath: "" }),
    start,
    stop: async (options) => {
      await options?.beforeStop?.();
      options?.stopRequested?.(pid);
      stopCount++;
      wrongFingerprint = wrongRuntime = false;
      reportedPid = undefined;
      const hook = afterStop;
      afterStop = undefined;
      hook?.();
      running = quiesced = false;
      leaseToken = undefined;
      omitted = undefined;
      await exitProcess();
    },
    reloadSignal: async () => {},
  };
  let idleOnSleep = false;
  return {
    service,
    clock: { now: () => now, sleep: async (ms: number) => {
      now += ms;
      if (idleOnSleep) { backgroundProcesses = pendingReplies = 0; turn = false; children = 0; cronRuns = 0; pendingIngress = 0; legacyConversations = undefined; }
    } },
    backgroundWork: (processes: number, replies: number) => { backgroundProcesses = processes; pendingReplies = replies; },
    idleAfterPoll: () => { idleOnSleep = true; },
    idle: () => { turn = false; children = 0; cronRuns = 0; legacyConversations = undefined; },
    reject: (target: string | undefined) => { rejectVersion = target; },
    failNextRestart: () => { failNext = true; },
    hangSupervisor: () => { supervisorHangs = true; },
    hungProbes: () => hungProbes,
    failPlugin: () => { failedPlugins = ["candidate-plugin"]; },
    requireRestart: () => { restartRequired = ["agent"]; },
    onStart: (hook: () => void) => { afterStart = hook; },
    onStop: (hook: () => void) => { afterStop = hook; },
    mismatch: (field: "runtime" | "config") => { wrongRuntime = field === "runtime"; wrongFingerprint = field === "config"; },
    omit: (field: typeof omitted) => { omitted = field; },
    reportRuntime: (file: string) => { reportedRuntime = file; },
    reportPid: (value: number) => { reportedPid = value; },
    race: () => { races++; },
    quiesceTimeout: () => { quiesceTimeouts++; },
    leases: () => leases,
    beforePromotion: (hook: (token: string) => void) => { beforePromotion = hook; },
    refuseUnquiesce: (refuse: boolean) => { refuseUnquiesce = refuse; },
    pendingIngress: () => { pendingIngress = 1; },
    quiesced: () => quiesced,
    counts: () => ({ startCount, stopCount }),
    timeouts: (count: number) => { statusTimeouts = count; },
    pid: (value: number) => { pid = value; },
    processPid: () => processHandle.pid!,
    legacyBusy: () => { turn = false; children = 0; legacyConversations = ["cli:legacy"]; },
    cronBusy: () => { cronRuns = 1; },
    isRunning: () => running,
  };
}

const fixtureInstaller: Installer = {
  async install(directory, dependencies) { installed(directory, dependencies[CORE], dependencies); },
};
const acceptPreflight: PreflightRunner = {
  async run(dir) { return /^0\.0\.[012]$/.test(json(path.join(dir, "node_modules", CORE, "package.json")).version) ? 0 : 1; },
};

test("update resolves a tag once, pins lockstep versions, and preserves non-registry specs", async (t) => {
  const { root, configPath, run } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2", {
    [CORE]: "0.0.2", [pkg]: "^3.0.0", file: "file:../addon", git: "git:remote", alias: "npm:other@^1",
  });
  const plugin = path.join(runtime, "node_modules", pkg);
  fs.mkdirSync(plugin, { recursive: true });
  write(path.join(plugin, "package.json"), { version: "3.1.4" });
  const bin = path.join(root, "bin");
  const log = path.join(root, "npm-calls");
  fs.mkdirSync(bin);
  fs.writeFileSync(log, "");
  fs.writeFileSync(path.join(bin, "npm"), `#!/bin/sh
printf '%s\\n' "$*" >> ${JSON.stringify(log)}
printf '"0.0.3-beta.1"\\n'
`, { mode: 0o700 });
  const before = fs.readdirSync(root);
  const { stdout } = await run("update", "--version", "0.0.3", "--dry-run");
  const { dependencies } = JSON.parse(stdout);
  assert.equal(dependencies[CORE], "0.0.3");
  assert.equal(dependencies["@unblocklabs/ooda-sdk"], "0.0.3");
  assert.equal(dependencies[pkg], "3.1.4");
  const { stdout: preview } = await exec(process.execPath, [cli, "--config", configPath, "update", "--tag", "beta", "--all", "--dry-run"], {
    cwd: root, timeout: 10_000, env: { ...process.env, PATH: `${bin}:${process.env.PATH}` },
  });
  const all = JSON.parse(preview).dependencies;
  const bundled = Object.entries(all).filter(([name]) => name.startsWith("@unblocklabs/ooda-"));
  assert.ok(bundled.length > 1);
  assert.deepEqual([...new Set(bundled.map(([, version]) => version))], ["0.0.3-beta.1"]);
  assert.equal(fs.readFileSync(log, "utf8"), `view ${CORE}@beta version --json\n`);
  assert.equal(all[pkg], "latest");
  assert.equal(all.file, `file:${path.join(root, "addon")}`);
  assert.equal(all.git, "git:remote");
  assert.equal(all.alias, "npm:other@^1");
  assert.deepEqual(fs.readdirSync(root), before);
  assert.ok(fs.lstatSync(runtime).isDirectory());
  const lock = path.join(root, "releases", ".update.lock");
  fs.mkdirSync(path.dirname(lock));
  fs.writeFileSync(lock, String(process.pid));
  await assert.rejects(run("--json", "update", "--no-restart"), (err: { stderr: string; code: number }) => {
    envelope(EXIT.BUSY, "UPDATE_BUSY")(err);
    assert.deepEqual(JSON.parse(err.stderr).error.details, { lockPath: lock, pid: process.pid });
    return true;
  });
  const dead = (await exec(process.execPath, ["-e", "console.log(process.pid)"])).stdout.trim();
  fs.writeFileSync(lock, dead);
  await run("config", "set", "runtime.streamIdleTimeoutSec", "0");
  assert.ok(!fs.existsSync(lock));
});

test("release preflight and busy guards don't cut over; wait adopts, health failure rolls back, staging promotes then rolls back", async (t) => {
  const { root, configPath, config, socket } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.1");
  const local = path.join(root, "local-plugin");
  fs.mkdirSync(local);
  fs.writeFileSync(path.join(local, "proof"), "external package");
  const externalLink = path.join(runtime, "node_modules", "@fixture", "local");
  fs.mkdirSync(path.dirname(externalLink), { recursive: true });
  fs.symlinkSync(path.relative(path.dirname(externalLink), local), externalLink);
  fs.writeFileSync(path.join(runtime, "legacy-marker"), "preserve");
  const host = await resident(t, socket, runtime, "0.0.1");
  const prepare = (version: string) => (dependencies: Record<string, string>) => ({ dependencies: { ...dependencies, [CORE]: version } });
  const manager = new Releases(configPath, config, {
    ...host, installer: fixtureInstaller, preflight: acceptPreflight,
  });
  const bad = new Releases(configPath, config, { ...host, installer: fixtureInstaller, preflight: {
    async run() { throw new CliError("PREFLIGHT_FAILED", "bad candidate", EXIT.ATTENTION); },
  } });
  host.idle();
  await assert.rejects(bad.stage(prepare("0.0.3"), {}), { code: "PREFLIGHT_FAILED" });
  assert.ok(fs.lstatSync(runtime).isDirectory());
  assert.deepEqual(fs.readdirSync(manager.root), []);
  host.legacyBusy();
  await assert.rejects(manager.stage(prepare("0.0.3"), {}), { code: "DAEMON_BUSY", message: /1 active conversations/ });
  host.idle();
  host.cronBusy();
  await assert.rejects(manager.stage(prepare("0.0.3"), {}), { code: "DAEMON_BUSY", message: /1 running cron runs/ });
  await assert.rejects(manager.stage(prepare("0.0.3"), { waitSec: 0.1 }), { code: "DAEMON_BUSY" });
  const db = new StateDb(stateDbPath(config));
  t.after(() => db.close());
  db.ensureSession({ sessionKey: "backup-includes-committed-state", principal });
  host.idleAfterPoll();
  const first = await manager.stage(prepare("0.0.3"), { waitSec: 1 });
  assert.ok(first.backup && fs.existsSync(first.backup));
  assert.ok(first.previous?.startsWith("adopted-"));
  assert.equal(json(path.join(manager.root, first.previous!, ".ooda-release.json")).managedBy, "ooda");
  assert.equal(fs.readFileSync(path.join(manager.root, first.previous!, "node_modules/@fixture/local/proof"), "utf8"), "external package");
  assert.equal(fs.readFileSync(path.join(manager.root, first.previous!, "legacy-marker"), "utf8"), "preserve");
  assert.ok(fs.lstatSync(runtime).isSymbolicLink());
  assert.equal(fs.realpathSync(runtime), fs.realpathSync(path.join(manager.root, first.current!)));
  const snapshot = openBackup(first.backup);
  try { assert.equal(snapshot.prepare("SELECT session_key FROM sessions").get()?.session_key, "backup-includes-committed-state"); }
  finally { snapshot.close(); }
  host.reject("0.0.4");
  await assert.rejects(manager.stage(prepare("0.0.4"), {}), (err: CliError) => {
    assert.equal(err.code, "UPDATE_ROLLED_BACK");
    assert.ok(fs.existsSync((err.details as { backup: string }).backup));
    return true;
  });
  assert.equal(manager.state().current, first.current);
  assert.equal(db.getSessionByKey("backup-includes-committed-state")?.sessionKey, "backup-includes-committed-state");
  host.reject(undefined);
  const staged = await manager.stage(prepare("0.0.4"), { noRestart: true });
  assert.equal(staged.current, first.current);
  assert.ok(staged.staged);
  await manager.restart({});
  assert.equal(manager.state().current, staged.staged);
  assert.equal(manager.state().staged, null);
  await manager.rollback({});
  assert.equal(manager.state().current, first.current);
  assert.equal(manager.state().previous, staged.staged);
});

test("release retention protects current, previous and staged; zero keeps all", async (t) => {
  const { root, configPath, config, socket } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const host = await resident(t, socket, runtime, "0.0.2");
  host.idle();
  config.update.keepReleases = 0;
  const releases = new Releases(configPath, config, { ...host, installer: fixtureInstaller, preflight: acceptPreflight });
  const dbPath = stateDbPath(config);
  fs.mkdirSync(path.dirname(dbPath), { recursive: true });
  new DatabaseSync(dbPath).close();
  const stage = (version: string, noRestart = false) => releases.stage(() => ({
    dependencies: { [CORE]: version }, configure: async () => ({ ...json(configPath), runtime: { streamIdleTimeoutSec: Number(version.at(-1)) } }),
  }), { noRestart });
  const first = await stage("0.0.3");
  const second = await stage("0.0.4");
  await stage("0.0.5");
  const third = await stage("0.0.6");
  assert.ok(fs.existsSync(path.join(releases.root, first.previous!)));
  assert.equal(releases.state().history.length, 5);
  const reuse = (id: string) => {
    const dir = path.join(releases.root, id);
    fs.renameSync(dir, path.join(root, `archive-${id}`));
    fs.mkdirSync(dir);
    const file = path.join(dir, "operator.txt");
    fs.writeFileSync(file, "operator");
    return file;
  };
  const reusedForPrune = reuse(first.current!);
  const archive = path.join(releases.root, "archive");
  fs.mkdirSync(archive);
  const orphan = path.join(releases.root, "ooda-orphan");
  fs.mkdirSync(orphan);
  write(path.join(orphan, ".ooda-release.json"), { managedBy: "ooda", kind: "release", releaseId: "ooda-orphan", createdAt: new Date().toISOString() });
  const manual = path.join(root, "backups", "pre-update-manual.db");
  const preRestore = path.join(root, "backups", "pre-restore-manual.db");
  const manualConfig = configPath + ".bak-manual";
  for (const file of [manual, preRestore, manualConfig]) fs.writeFileSync(file, "operator");
  for (const { backup } of [first, second, third]) assert.ok(backup && fs.existsSync(backup), "keepReleases: 0 keeps every DB backup");
  config.update.keepReleases = 1;
  const staged = await stage("0.0.7", true);
  assert.equal(staged.current, third.current);
  assert.equal(staged.previous, third.previous);
  for (const id of [staged.current, staged.previous, staged.staged]) assert.ok(fs.existsSync(path.join(releases.root, id!)));
  assert.ok(!fs.existsSync(path.join(releases.root, second.current!)));
  assert.equal(fs.readFileSync(reusedForPrune, "utf8"), "operator");
  assert.ok(!fs.existsSync(orphan));
  for (const file of [manual, preRestore, manualConfig]) assert.equal(fs.readFileSync(file, "utf8"), "operator");
  assert.ok(fs.statSync(archive).isDirectory());
  for (const path of [first.backup, first.configBackup]) assert.ok(path && !fs.existsSync(path));
  for (const path of [third.backup, third.configBackup]) assert.ok(path && fs.existsSync(path));
  assert.deepEqual(staged.history, releases.state().history);
  const reusedStaged = reuse(staged.staged!);
  assert.equal((await releases.discardStaged()).staged, null);
  assert.equal(fs.readFileSync(reusedStaged, "utf8"), "operator");
});

test("pre-update DB backups are zstd archives under a name every CLI accepts, bounded by keepDbBackups", async (t) => {
  if (spawnSync("zstd", ["--version"]).status !== 0) return t.skip("zstd is not installed");
  const { root, configPath, config, socket } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const host = await resident(t, socket, runtime, "0.0.2");
  host.idle();
  const releases = new Releases(configPath, config, { ...host, installer: fixtureInstaller, preflight: acceptPreflight });
  const dbPath = stateDbPath(config);
  fs.mkdirSync(path.dirname(dbPath), { recursive: true });
  const db = new DatabaseSync(dbPath);
  db.exec("CREATE TABLE marker (value TEXT); INSERT INTO marker VALUES ('pre-update');");
  db.close();
  const update = (version: string) => releases.stage(() => ({
    dependencies: { [CORE]: version }, configure: async () => ({ ...json(configPath), runtime: { streamIdleTimeoutSec: Number(version.at(-1)) } }),
  }), {});
  const updates = [await update("0.0.3"), await update("0.0.4"), await update("0.0.5")];
  // v0.0.53 and older CLIs reject release state naming any DB backup outside this grammar.
  for (const { backup } of updates) assert.match(path.basename(backup!), /^pre-update-.+\.zst\.db$/);
  const latest = updates.at(-1)!.backup!;
  assert.equal(fs.readFileSync(latest).readUInt32LE(), 0xfd2fb528, "zstd frame");
  const restored = path.join(root, "restored.db");
  assert.equal(spawnSync("zstd", ["-dq", "-o", restored, latest]).status, 0);
  const copy = new DatabaseSync(restored, { readOnly: true });
  assert.equal(copy.prepare("SELECT value FROM marker").get()?.value, "pre-update");
  copy.close();
  assert.deepEqual(updates.map(({ backup }) => fs.existsSync(backup!)), [false, false, true], "keepDbBackups: 1");
  assert.ok(updates.every(({ configBackup }) => configBackup && fs.existsSync(configBackup)), "config backups follow keepReleases: 3");
  assert.deepEqual(releases.state().managedBackups?.filter((file) => /pre-update-/.test(file)), [latest]);

  config.update.keepDbBackups = 0;
  const next = await update("0.0.6");
  const after = await update("0.0.7");
  const extra = await update("0.0.8");
  const fourth = await update("0.0.9");
  assert.ok([latest, next.backup!, after.backup!, extra.backup!, fourth.backup!].every((file) => fs.existsSync(file)), "0 keeps all DB backups");
});

test("cutover to a release older than this CLI inlines Pi entry blobs first; a newer one keeps them", async (t) => {
  const { root, configPath, config, socket } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const host = await resident(t, socket, runtime, "0.0.2");
  host.idle();
  const releases = new Releases(configPath, config, { ...host, installer: fixtureInstaller, preflight: acceptPreflight });
  const dbPath = stateDbPath(config);
  fs.mkdirSync(path.dirname(dbPath), { recursive: true });
  new StateDb(dbPath).close();
  const update = (version: string) => releases.stage(() => ({
    dependencies: { [CORE]: version }, configure: async () => ({ ...json(configPath), runtime: { streamIdleTimeoutSec: 1 } }),
  }), {});
  const older = await update("0.0.3");

  // The running release journals a large Pi entry as a content-addressed stub.
  const db = new StateDb(dbPath);
  const ingress = { eventKey: "ev-blob", sessionKey: "cron:blob", lane: "cron" as const, prompt: "run",
    principal: { medium: "cli", chatType: "internal" } as const };
  const { sessionId, conversationId, eventId } = db.commitIngress(ingress);
  db.claimIngressDispatch(eventId!, "run-blob");
  db.settleIngressDispatch(eventId!, "settled");
  const entries = [{ type: "custom", id: "system", parentId: null, timestamp: "2026-12-01T00:00:00.000Z", customType: "system-prompt",
    data: "You are the agent. ".repeat(2_000) }];
  db.journalPiStep({ ...ingress, sessionId, conversationId, runId: "run-blob", agentId: "test-agent", contextStrategy: "append",
    systemPrompt: "", wakeContextBlocks: [] }, "0", { header: { type: "session", id: sessionId }, entries });
  db.close();
  /** What a pre-blob release reads: `pi_entries.entry_json` alone. */
  const oldReader = () => {
    const raw = new DatabaseSync(dbPath, { readOnly: true });
    try {
      return { entries: raw.prepare("SELECT entry_json FROM pi_entries WHERE session_id = ? ORDER BY entry_seq").all(sessionId)
        .map(({ entry_json }) => JSON.parse(String(entry_json))), blobs: Number(raw.prepare("SELECT count(*) AS n FROM pi_entry_blobs").get()?.n) };
    } finally { raw.close(); }
  };
  assert.equal(oldReader().entries[0].customType, "ooda-pi-blob");

  await update("999.0.0");
  assert.equal(oldReader().blobs, 1, "a release newer than this CLI reads blobs; they are kept");
  assert.equal((await releases.rollback({})).current, older.current);
  assert.deepEqual(oldReader(), { entries, blobs: 0 }, "the older release reads whole entries, never stubs");
  const reopened = new StateDb(dbPath);
  try { assert.deepEqual(reopened.loadPiSession(sessionId)?.entries, entries); } finally { reopened.close(); }
});

test("the stable launcher honors a prerelease's recorded schema capability", async (t) => {
  const fixture = home(t);
  const { root, configPath, config, socket } = fixture;
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const host = await resident(t, socket, runtime, "0.0.2");
  host.idle();
  const run = supervisedCli(fixture);
  await run("service", "install", "--no-start");
  const manager = new Releases(configPath, config, { ...host, installer: {
    async install(dir, dependencies) {
      await fixtureInstaller.install(dir, dependencies);
      installedDaemon(dir);
      const bin = path.join(dir, "node_modules", ".bin");
      fs.writeFileSync(path.join(bin, "ooda"), `
        if (!process.argv.includes("--preflight")) process.exit(11);
        console.log(JSON.stringify({ ok: true, schemaVersion: 1,
          checks: ["node-engine", "config-valid", "config-unknown-keys", "plugins-preflight", "sqlite-schema"]
            .map(id => ({ id, status: "pass" })) }));
      `);
    },
  } });
  const active = await manager.stage(() => ({ dependencies: { [CORE]: "0.0.3-beta.1" } }), {});
  assert.equal(manager.state().releases?.[active.current!].supportedSchemaVersion, 1);
  fs.mkdirSync(config.agent.stateDir);
  const db = new DatabaseSync(stateDbPath(config));
  db.exec("PRAGMA user_version = 1");
  db.close();
  const launch = () => exec(process.execPath, [path.join(root, "ooda-service.mjs"), "--config", configPath], { cwd: root });
  assert.equal((await launch()).stdout.trim(), "runtime imported");
  assert.doesNotThrow(() => manager.assertStartCompatible());
  const tooNew = new DatabaseSync(stateDbPath(config));
  tooNew.exec("PRAGMA user_version = 2");
  tooNew.close();
  await assert.rejects(launch(), { code: EXIT.ATTENTION, stdout: "", stderr: /Database schema 2.*max 1/ });
});

function pluginFixture(dir: string, id: string, source = 'export default {register() { throw Error("preflight called register"); }};', entry = "main.mjs") {
  fs.mkdirSync(dir, { recursive: true });
  write(path.join(dir, "ooda.plugin.json"), { id, name: "Wave 2 fixture", version: "1.2.3", sdkApiVersion: 1, entry });
  fs.writeFileSync(path.join(dir, "main.mjs"), source);
}

test("plugin add/edit/remove uses authored settings, joins live status and rejects broken local entries without changing JSON", async (t) => {
  const { root, config, configPath, run } = home(t);
  const local = path.join(root, "addon");
  pluginFixture(local, "local", "export default { register() {} };");
  const elsewhere = path.join(root, "elsewhere");
  fs.mkdirSync(elsewhere);
  const fromElsewhere = (...args: string[]) => exec(process.execPath, [cli, "--config", configPath, ...args], { cwd: elsewhere, timeout: 10_000 });
  await fromElsewhere("plugin", "add", "../addon", "--enable", "--id", "local", "--set", "nested.count=7", "--set", "token=${WAVE_TWO_TEST_SECRET}");
  const effective = loadConfig(configPath).config;
  write(configPath, { ...json(configPath), plugins: [{ ...json(configPath).plugins[0], id: "${WAVE_TWO_PLUGIN_ID}" }] });
  fs.writeFileSync(path.join(root, ".env"), "WAVE_TWO_PLUGIN_ID=local\n");
  const daemon = new OodaDaemon(effective, { configPath });
  t.after(() => daemon.stop());
  await daemon.start();
  const listed = JSON.parse((await run("plugin", "list")).stdout).plugins;
  assert.equal(listed.length, 1);
  assert.equal(listed[0].live.loaded, true);
  assert.equal(listed[0].id, "local");
  await daemon.stop();
  // The source fixture migrates to schema 1 even though the workspace manifest is still 0.0.2.
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.3");
  installedCli(runtime, `import(${JSON.stringify(pathToFileURL(cli).href)});`);
  await run("plugin", "disable", "local");
  assert.equal(json(configPath).plugins[0].enabled, false);
  await run("plugin", "enable", "local");
  assert.deepEqual(json(configPath).plugins[0], {
    id: "${WAVE_TWO_PLUGIN_ID}", package: fs.realpathSync(local), enabled: true, config: { nested: { count: 7 }, token: "${WAVE_TWO_TEST_SECRET}" },
  });
  const prior = fs.readFileSync(configPath, "utf8");
  const bad = path.join(root, "bad");
  pluginFixture(bad, "bad", "", "missing.mjs");
  await assert.rejects(run("--json", "plugin", "add", bad, "--enable"), envelope(EXIT.ATTENTION, "PREFLIGHT_FAILED"));
  assert.equal(fs.readFileSync(configPath, "utf8"), prior);
  const data = path.join(config.agent.stateDir, "local-data");
  fs.writeFileSync(data, "retain");
  await run("plugin", "remove", "local", "--no-restart");
  assert.deepEqual(json(configPath).plugins, []);
  assert.equal(fs.readFileSync(data, "utf8"), "retain");
});

function interruptedUpdater(fixture: ReturnType<typeof home>, point: "adoption" | "plugin-config" | "before-quiesce" | "before-start" | "before-commit") {
  const { root, socket, configPath } = fixture;
  return exec(process.execPath, ["--input-type=module", "-e", `
    import fs from "node:fs";
    import { CORE, Releases } from ${JSON.stringify(pathToFileURL(path.join(repo, "src/cli/releases.ts")).href)};
    import { loadConfig } from ${JSON.stringify(pathToFileURL(path.join(repo, "src/config.ts")).href)};
    import { ipcJson } from ${JSON.stringify(pathToFileURL(path.join(repo, "src/cli/ipc.ts")).href)};
    const file = ${JSON.stringify(configPath)};
    const root = ${JSON.stringify(root)};
    const point = ${JSON.stringify(point)};
    const supervisor = (action) => ipcJson(${JSON.stringify(socket)}, "POST", "/fixture-" + action);
    const manager = new Releases(file, loadConfig(file).config, {
      service: {
        unitPath: () => root + "/fixture.service",
        status: () => supervisor("supervisor"),
        stop: () => supervisor("stop"),
        start: () => supervisor("start"),
      },
      installer: { async install(dir) {
        const core = dir + "/node_modules/" + CORE;
        fs.mkdirSync(core, { recursive: true });
        fs.writeFileSync(core + "/package.json", '{"version":"0.0.3"}');
      } },
      preflight: { async run() { return 1; } },
    });
    const rename = fs.renameSync;
    fs.renameSync = (from, to) => {
      if (point === "before-commit" && to === manager.root + "/state.json" && fs.existsSync(to) &&
        JSON.parse(fs.readFileSync(to)).pendingTransaction && !JSON.parse(fs.readFileSync(from)).pendingTransaction) process.exit(91);
      rename(from, to);
      if (point === "before-quiesce" && to === manager.root + "/state.json" &&
        JSON.parse(fs.readFileSync(to)).pendingTransaction) process.kill(process.pid, "SIGKILL");
      if ((point === "adoption" && from === manager.runtime) ||
          (point === "before-start" && to === manager.runtime) ||
          (point === "plugin-config" && to === file)) process.exit(91);
    };
    if (point === "plugin-config") {
      await manager.changePlugins(raw => { raw.runtime = { streamIdleTimeoutSec: 123 }; }, { noRestart: true });
    } else {
      await manager.stage(() => ({
        dependencies: { [CORE]: "0.0.3" },
        configure: async () => ({ ...JSON.parse(fs.readFileSync(file)), runtime: { streamIdleTimeoutSec: 456 } }),
      }), {});
    }
  `], { cwd: root, timeout: 10_000 });
}

test("killing the updater before quiesce leaves the original daemon running during recovery", async (t) => {
  const fixture = home(t);
  const { root, configPath, socket } = fixture;
  write(configPath, { ...fixture.authored, service: { label: "ai.ooda.nondefault" } });
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const host = await resident(t, socket, runtime, "0.0.2");
  host.idle();
  host.pid(process.pid);
  const run = supervisedCli(fixture);
  await run("service", "install", "--no-start");
  const stateFile = path.join(root, "releases", "state.json");
  await assert.rejects(interruptedUpdater(fixture, "before-quiesce"), { signal: "SIGKILL" });
  const { unitPath } = JSON.parse((await run("service", "status")).stdout);
  const journal = fs.readFileSync(stateFile, "utf8");
  host.pid(2_147_480_000); // A bootout regression must not wait for the test process itself.
  await assert.rejects(run("--json", "service", "uninstall"), envelope(EXIT.ATTENTION, "UPDATE_RECOVERY_REQUIRED"));
  host.pid(process.pid);
  assert.ok(fs.existsSync(unitPath));
  assert.equal(fs.readFileSync(stateFile, "utf8"), journal);
  assert.equal(json(stateFile).pendingTransaction.previousPid, process.pid);
  if (json(stateFile).pendingTransaction.previousStartId) {
    host.omit("runtime"); // Prove PID + start time suffices when the OS exposes it.
  } else t.diagnostic("Process start time unavailable; proving recovery by runtime and config identity");
  host.cronBusy();
  assert.equal(JSON.parse((await run("update", "status")).stdout).pendingTransaction, undefined);
  assert.deepEqual(host.counts(), { startCount: 0, stopCount: 0 });
  assert.equal(host.isRunning(), true);
  assert.equal(fs.lstatSync(runtime).isSymbolicLink(), false);

  host.idle();
  await assert.rejects(interruptedUpdater(fixture, "before-quiesce"), { signal: "SIGKILL" });
  const authored = fs.readFileSync(configPath, "utf8");
  fs.writeFileSync(configPath, "{");
  await assert.rejects(run("--json", "config", "set", "runtime.streamIdleTimeoutSec", "12"), (err) => {
    envelope(EXIT.ATTENTION, "UPDATE_RECOVERY_REQUIRED")(err);
    assert.match((err as { stderr: string }).stderr, /ooda update status/);
    return true;
  });
  assert.ok(json(stateFile).pendingTransaction);
  fs.writeFileSync(configPath, authored);
  await run("config", "set", "runtime.streamIdleTimeoutSec", "12");
  assert.equal(json(stateFile).pendingTransaction, undefined);
  assert.equal(json(configPath).runtime.streamIdleTimeoutSec, 12);
  assert.deepEqual(host.counts(), { startCount: 0, stopCount: 0 });
});

test("adoption through a symlinked home keeps the old CLI internal and preflights the candidate in its own runtime", async (t) => {
  const { root, configPath, config, socket } = home(t, true);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  installedCli(runtime, `console.log(process.argv.includes("--version") ? "0.0.2" : '{"configExists":true}');`);
  fs.mkdirSync(config.agent.stateDir);
  new DatabaseSync(stateDbPath(config)).close();
  const host = await resident(t, socket, runtime, "0.0.2");
  host.idle();
  const seen = path.join(root, "candidate-runtime");
  const oldEnv = process.env.OODA_RUNTIME_DIR;
  process.env.OODA_RUNTIME_DIR = runtime;
  try {
    const releases = new Releases(configPath, config, { ...host, installer: { async install(dir, deps) {
      installed(dir, "0.0.3", deps);
      installedCli(dir, `require("node:fs").writeFileSync(${JSON.stringify(seen)}, process.env.OODA_RUNTIME_DIR);
        console.log(${JSON.stringify(JSON.stringify(doctorReport))});`);
    } } });
    const activated = await releases.stage(() => ({ dependencies: { [CORE]: "0.0.3" } }), {});
    assert.equal(fs.readFileSync(seen, "utf8"), path.join(releases.root, activated.current!));
    const adopted = path.join(releases.root, activated.previous!, "node_modules", ".bin", "ooda");
    assert.equal(path.isAbsolute(fs.readlinkSync(adopted)), false);
    assert.equal((await exec(process.execPath, [adopted, "--version"])).stdout.trim(), "0.0.2");
    const canonical = new Releases(fs.realpathSync(configPath), config, host);
    assert.equal(canonical.state().current, activated.current);
    assert.equal(activated.backup, fs.realpathSync(activated.backup!));
    const receiptFile = path.join(canonical.root, "state.json");
    const receipt = canonical.state();
    // Receipts from older CLIs can still contain the spelling used at creation.
    const alias = (file: string) => path.join(root, path.relative(fs.realpathSync(root), file));
    receipt.managedBackups = receipt.managedBackups?.map(alias);
    for (const info of Object.values(receipt.releases ?? {})) info.configSnapshotPath = alias(info.configSnapshotPath);
    write(receiptFile, receipt);
    assert.equal((await canonical.rollback({})).current, activated.previous);
  } finally {
    if (oldEnv === undefined) delete process.env.OODA_RUNTIME_DIR;
    else process.env.OODA_RUNTIME_DIR = oldEnv;
  }
});

test("interrupted adoption and plugin config publication recover their previous pair from disk", async (t) => {
  const fixture = home(t);
  const { root, configPath, config, socket, run } = fixture;
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  fs.writeFileSync(path.join(runtime, "legacy-marker"), "keep");
  const host = await resident(t, socket, runtime, "0.0.2");
  host.idle();
  const manager = new Releases(configPath, config, { ...host });
  await assert.rejects(interruptedUpdater(fixture, "adoption"), { code: 91 });
  assert.ok(!fs.existsSync(runtime));
  const journal = json(path.join(manager.root, "state.json")).pendingTransaction;
  assert.equal(journal.adoptLegacy, true);
  assert.equal(journal.wasRunning, true);
  const adopted = await manager.reconcilePending();
  assert.equal(adopted.pendingTransaction, undefined);
  assert.equal(adopted.current, journal.previousReleaseId);
  assert.equal(fs.readFileSync(path.join(runtime, "legacy-marker"), "utf8"), "keep");
  assert.ok(host.isRunning());
  const before = fs.readFileSync(configPath, "utf8");
  await assert.rejects(interruptedUpdater(fixture, "plugin-config"), { code: 91 });
  assert.notEqual(fs.readFileSync(configPath, "utf8"), before);
  const interrupted = json(path.join(manager.root, "state.json")).pendingTransaction;
  assert.equal(interrupted.kind, "plugin");
  assert.equal(fs.readFileSync(interrupted.previousConfigBackup, "utf8"), before);
  assert.equal(JSON.parse((await run("update", "status")).stdout).pendingTransaction, undefined);
  assert.equal(fs.readFileSync(configPath, "utf8"), before);
});

test("recovery after migration keeps a healthy candidate or stops one that fails to restart", async (t) => {
  for (const mode of ["healthy", "stopped", "fails to restart", "wrong PID after restart"]) {
    await t.test(mode, async (t) => {
      const online = mode === "healthy";
      const fixture = home(t);
      const { root, configPath, config, socket } = fixture;
      const runtime = path.join(root, "runtime");
      installed(runtime, "0.0.2");
      const host = await resident(t, socket, runtime, "0.0.2");
      host.idle();
      const manager = new Releases(configPath, config, host);
      host.onStart(() => new StateDb(stateDbPath(config)).close());
      await assert.rejects(interruptedUpdater(fixture, "before-commit"), { code: 91 });
      const tx = manager.state().pendingTransaction!;
      assert.equal(tx.targetMaxSchemaVersion, 1);
      assert.equal(StateDb.inspectSchema(stateDbPath(config)), 1);
      const candidate = await ipcJson<{ pid: number }>(socket, "GET", "/status");
      if (!online) await host.service.stop();
      const calls = host.counts();
      if (mode === "fails to restart" || mode === "wrong PID after restart") {
        if (mode === "fails to restart") host.failNextRestart();
        else host.onStart(() => host.reportPid(2_147_480_000));
        await assert.rejects(manager.reconcilePending(), { code: "UPDATE_RECOVERY_FAILED", message: /schema 1.*max 0/ });
        assert.equal(host.isRunning(), false);
        assert.equal(manager.state().pendingTransaction, undefined);
        return;
      }
      const recovered = await manager.reconcilePending();
      assert.equal(recovered.current, tx.targetReleaseId);
      assert.equal(recovered.previous, tx.previousReleaseId);
      assert.equal(recovered.pendingTransaction, undefined);
      assert.equal(json(configPath).runtime.streamIdleTimeoutSec, 456);
      const after = await ipcJson<{ pid: number }>(socket, "GET", "/status");
      assert.equal(after.pid === candidate.pid, online);
      assert.deepEqual(host.counts(), { ...calls, startCount: calls.startCount + Number(!online) });
    });
  }
});

test("an interrupted cutover against a stopped service restores the old pair without starting it", async (t) => {
  const fixture = home(t);
  const { root, configPath, config, socket } = fixture;
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const host = await resident(t, socket, runtime, "0.0.2");
  await host.service.stop();
  const manager = new Releases(configPath, config, host);
  const before = fs.readFileSync(configPath, "utf8");
  await assert.rejects(interruptedUpdater(fixture, "before-start"), { code: 91 });
  assert.equal(manager.state().pendingTransaction?.wasRunning, false);
  assert.equal(json(path.join(runtime, "node_modules", CORE, "package.json")).version, "0.0.3");
  await manager.reconcilePending();
  assert.equal(manager.state().pendingTransaction, undefined);
  assert.equal(json(path.join(runtime, "node_modules", CORE, "package.json")).version, "0.0.2");
  assert.equal(fs.readFileSync(configPath, "utf8"), before);
  assert.equal(host.counts().startCount, 0);
  assert.equal(host.isRunning(), false);
});

test("ooda start reconciles before launch and rejects a daemon with the wrong supervisor PID", async (t) => {
  const fixture = home(t);
  const { root, configPath, config, socket } = fixture;
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const host = await resident(t, socket, runtime, "0.0.2");
  await host.service.stop();
  const run = supervisedCli(fixture);
  await run("service", "install", "--no-start");
  const manager = new Releases(configPath, config);
  const before = fs.readFileSync(configPath, "utf8");
  await assert.rejects(interruptedUpdater(fixture, "before-start"), { code: 91 });
  host.onStart(() => {
    assert.equal(manager.state().pendingTransaction, undefined);
    assert.equal(fs.readFileSync(configPath, "utf8"), before);
    assert.equal(json(path.join(runtime, "node_modules", CORE, "package.json")).version, "0.0.2");
  });
  assert.equal(JSON.parse((await run("start")).stdout).version, "0.0.2");
  assert.equal(host.counts().startCount, 1);
  host.reportPid(2_147_480_000);
  await assert.rejects(run("--json", "start"), envelope(EXIT.UNREACHABLE, "HEALTH_TIMEOUT"));
});

test("start verifies the installed fallback, and install --replace refreshes an owned launcher", async (t) => {
  const fixture = home(t);
  const { root, socket } = fixture;
  const oldTree = path.join(root, "old-tree");
  installed(oldTree, "0.0.3");
  const oldEntry = path.join(oldTree, "dist", "main.js");
  fs.mkdirSync(path.dirname(oldEntry));
  fs.writeFileSync(oldEntry, "");
  const preflightLog = path.join(root, "fallback-preflight");
  fs.writeFileSync(path.join(path.dirname(oldEntry), "cli.js"), `
    require("node:fs").appendFileSync(${JSON.stringify(preflightLog)}, process.env.OODA_RUNTIME_DIR + "\\n");
    console.log('{"ok":false,"checks":[]}');`);
  write(path.join(oldTree, "package.json"), { version: "0.0.3" });
  const host = await resident(t, socket, oldTree, "0.0.3");
  host.reportRuntime(oldTree);
  const run = supervisedCli(fixture);
  await run("service", "install", "--no-start");
  const launcher = path.join(root, "ooda-service.mjs");
  const original = fs.readFileSync(launcher, "utf8");
  fs.writeFileSync(launcher, original.replace(/( : )".*";/, `$1${JSON.stringify(oldEntry)};`));
  const verified = JSON.parse((await run("start")).stdout);
  assert.equal(verified.version, "0.0.3");
  assert.equal(verified.runtimePath, oldTree);
  host.idle();
  const local = path.join(root, "addon");
  pluginFixture(local, "local");
  for (const args of [["restart"], ["plugin", "add", local]]) {
    await assert.rejects(run("--json", ...args), envelope(EXIT.ATTENTION, "PREFLIGHT_FAILED"));
  }
  assert.deepEqual(fs.readFileSync(preflightLog, "utf8").trim().split("\n"), [fs.realpathSync(oldTree), fs.realpathSync(oldTree)]);
  assert.equal(host.counts().stopCount, 0);
  await run("service", "install", "--replace", "--no-start");
  assert.equal(fs.readFileSync(launcher, "utf8"), original);
});

test("first-hop replacement refuses to abandon state resolved from the old unit's working directory", async (t) => {
  const fixture = home(t);
  const { root, configPath, socket } = fixture;
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const host = await resident(t, socket, runtime, "0.0.2");
  const oldCwd = path.join(root, "old-cwd");
  const oldState = path.join(oldCwd, "state");
  fs.mkdirSync(oldState, { recursive: true });
  const db = new DatabaseSync(path.join(oldState, "ooda.db"));
  db.exec(schema);
  db.close();
  const run = supervisedCli(fixture);
  const { unitPath, unit } = JSON.parse((await run("--json", "service", "print")).stdout);
  const prior = unit.replace(root + (process.platform === "darwin" ? "</string>" : "\n"),
    oldCwd + (process.platform === "darwin" ? "</string>" : "\n"));
  assert.notEqual(prior, unit);
  fs.mkdirSync(path.dirname(unitPath), { recursive: true });
  fs.writeFileSync(unitPath, prior);
  write(configPath, { ...fixture.authored, agent: { workspace: ".", stateDir: "${OODA_TEST_LEGACY_STATE}" } });
  fs.writeFileSync(path.join(root, ".env"), "OODA_TEST_LEGACY_STATE=state\n");
  await assert.rejects(run("--json", "service", "install", "--replace", "--no-start"), (err) => {
    envelope(EXIT.ATTENTION, "RELATIVE_PATH_MISMATCH")(err);
    assert.match((err as { stderr: string }).stderr, /agent\.stateDir.*absolute/);
    return true;
  });
  await assert.rejects(run("--json", "update", "--version", "0.0.3"), envelope(EXIT.ATTENTION, "RELATIVE_PATH_MISMATCH"));
  const newState = path.join(root, "state");
  fs.mkdirSync(newState);
  const newDb = path.join(newState, "ooda.db");
  new DatabaseSync(newDb).close();
  await assert.rejects(run("--json", "service", "install", "--replace", "--no-start"), envelope(EXIT.ATTENTION, "RELATIVE_PATH_MISMATCH"));
  assert.equal(fs.readFileSync(unitPath, "utf8"), prior);
  assert.deepEqual(host.counts(), { stopCount: 0, startCount: 0 });
  fs.renameSync(newDb, path.join(newState, "unrelated.db"));
  fs.linkSync(path.join(oldState, "ooda.db"), newDb);
  await assert.rejects(run("--json", "service", "install", "--replace", "--no-start"), envelope(EXIT.ATTENTION, "RELATIVE_PATH_MISMATCH"));
  fs.renameSync(newState, newState + ".distinct");
  fs.symlinkSync(oldState, newState, "dir");
  await run("service", "install", "--replace", "--no-start");
});

test("service install leaves an unchanged healthy daemon running and rolls back failed replacement", async (t) => {
  const fixture = home(t);
  const { root, socket } = fixture;
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.3");
  const host = await resident(t, socket, runtime, "0.0.3");
  host.pid(2_147_480_000);
  const run = supervisedCli(fixture);
  const { unitPath } = JSON.parse((await run("service", "install", "--no-start")).stdout);
  await run("service", "install");
  assert.deepEqual(host.counts(), { stopCount: 0, startCount: 0 });
  const prior = fs.readFileSync(unitPath, "utf8") + "\n";
  fs.writeFileSync(unitPath, prior);
  host.failNextRestart();
  await assert.rejects(run("--json", "service", "install", "--replace"), envelope(EXIT.UNREACHABLE, "HEALTH_TIMEOUT"));
  assert.equal(fs.readFileSync(unitPath, "utf8"), prior);
  assert.deepEqual(host.counts(), { stopCount: process.platform === "darwin" ? 2 : 1, startCount: 2 });
  assert.equal((await ipcJson<{ version: string }>(socket, "GET", "/status")).version, "0.0.3");
  fs.writeFileSync(unitPath, prior.replace(fixture.configPath, path.join(root, "other.json")));
  await assert.rejects(run("--json", "reload"), envelope(EXIT.BUSY, "SERVICE_OWNERSHIP_CONFLICT"));
});

test("service install activates a restart-required daemon and rolls back a launcher-only replacement", async (t) => {
  const fixture = home(t);
  const { root, socket } = fixture;
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.3");
  const host = await resident(t, socket, runtime, "0.0.3");
  host.pid(2_147_480_000);
  const run = supervisedCli(fixture);
  await run("service", "install", "--no-start");
  host.requireRestart();
  await run("service", "install");
  assert.equal(host.counts().startCount, 1);
  assert.deepEqual((await ipcJson<{ restartRequired: string[] }>(socket, "GET", "/status")).restartRequired, []);

  const launcher = path.join(root, "ooda-service.mjs");
  const prior = fs.readFileSync(launcher, "utf8") + "// Prior launcher\n";
  fs.writeFileSync(launcher, prior);
  host.failNextRestart();
  await assert.rejects(run("--json", "service", "install"), envelope(EXIT.UNREACHABLE, "HEALTH_TIMEOUT"));
  assert.equal(fs.readFileSync(launcher, "utf8"), prior);
  assert.equal(host.counts().startCount, 3);
  assert.equal((await ipcJson<{ version: string }>(socket, "GET", "/status")).version, "0.0.3");
});

test("a hung supervisor health probe times out and releases the lifecycle lock", { timeout: 5_000 }, async (t) => {
  const fixture = home(t);
  const runtime = path.join(fixture.root, "runtime");
  installed(runtime, "0.0.3");
  const host = await resident(t, fixture.socket, runtime, "0.0.3");
  const run = supervisedCli(fixture);
  await run("service", "install", "--no-start");
  host.onStart(host.hangSupervisor);
  await assert.rejects(run("--json", "start"), envelope(EXIT.UNREACHABLE, "HEALTH_TIMEOUT"));
  assert.ok(host.hungProbes() > 0, "health reached the supervisor ownership probe");
  await run("config", "set", "runtime.streamIdleTimeoutSec", "12");
});

test("two config files cannot change the same canonical release home", async (t) => {
  const { root, configPath, authored, run } = home(t, true);
  await run("config", "set", "runtime.streamIdleTimeoutSec", "12");
  const state = path.join(root, "releases", "state.json");
  assert.equal(json(state).configPath, fs.realpathSync(configPath));
  const realConfig = fs.realpathSync(configPath);
  await exec(process.execPath, [cli, "--config", realConfig, "config", "set", "runtime.streamIdleTimeoutSec", "13"], { cwd: root });
  const other = path.join(root, "another.json");
  write(other, authored);
  await assert.rejects(exec(process.execPath, [cli, "--config", other, "--json", "config", "set", "runtime.streamIdleTimeoutSec", "99"],
    { cwd: root }), envelope(EXIT.ATTENTION, "RELEASE_HOME_CONFLICT"));
  assert.deepEqual(json(other), authored);
  assert.equal(json(configPath).runtime.streamIdleTimeoutSec, 13);
  fs.renameSync(realConfig, path.join(root, "archived.json"));
  fs.symlinkSync(other, realConfig);
  await assert.rejects(run("--json", "config", "set", "runtime.streamIdleTimeoutSec", "99"),
    envelope(EXIT.ATTENTION, "RELEASE_HOME_CONFLICT"));
  assert.deepEqual(json(other), authored);
});

test("the first service install binds the shared launcher to one canonical config", async (t) => {
  const fixture = home(t, true);
  const { root, configPath, authored, socket } = fixture;
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const host = await resident(t, socket, runtime, "0.0.2");
  await host.service.stop();
  const run = supervisedCli(fixture);
  const stateFile = path.join(root, "releases", "state.json");
  await assert.rejects(run("--json", "service", "install", "--no-start", "--node", path.join(root, "missing-node")),
    envelope(EXIT.ATTENTION, "INVALID_NODE"));
  assert.equal(fs.existsSync(stateFile), false);
  const { unitPath } = JSON.parse((await run("service", "install", "--no-start")).stdout);
  const launcher = path.join(root, "ooda-service.mjs");
  await run("--config", fs.realpathSync(configPath), "stop");
  const before = [fs.readFileSync(launcher, "utf8"), fs.readFileSync(unitPath, "utf8")];
  const other = path.join(root, "another.json");
  write(other, authored);
  await assert.rejects(run("--config", other, "--json", "service", "install", "--replace", "--no-start"),
    envelope(EXIT.ATTENTION, "RELEASE_HOME_CONFLICT"));
  assert.deepEqual([fs.readFileSync(launcher, "utf8"), fs.readFileSync(unitPath, "utf8")], before);
  assert.equal(json(stateFile).configPath, fs.realpathSync(configPath));
});

test("a receipt-free legacy runtime cannot launch against schema 1 through CLI or the stable launcher", async (t) => {
  const fixture = home(t);
  const { root, configPath, socket } = fixture;
  const run = supervisedCli(fixture);
  write(configPath, { ...fixture.authored, agent: { ...fixture.authored.agent, stateDir: "${OODA_TEST_LAUNCH_STATE}" } });
  fs.writeFileSync(path.join(root, ".env"), "OODA_TEST_LAUNCH_STATE=state\n");
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const core = path.join(runtime, "node_modules", CORE);
  installedDaemon(runtime);
  const host = await resident(t, socket, runtime, "0.0.2");
  await host.service.stop();
  const dbPath = stateDbPath(fixture.config);
  fs.mkdirSync(path.dirname(dbPath));
  const db = new DatabaseSync(dbPath);
  db.exec("PRAGMA user_version = 1");
  db.close();
  await run("service", "install", "--no-start");
  const launcher = path.join(root, "ooda-service.mjs");
  const launch = () => exec(process.execPath, [launcher, "--config", configPath], { cwd: root });
  fs.renameSync(dbPath, dbPath + ".saved");
  const journal = restoreJournalPath(dbPath);
  write(journal, { ready: true });
  await assert.rejects(launch(), { code: EXIT.ATTENTION, stdout: "", stderr: /restore pending/i });
  fs.writeFileSync(journal, "{");
  await assert.rejects(launch(), { code: EXIT.ATTENTION, stdout: "", stderr: /restore pending/i });
  fs.unlinkSync(journal);
  for (const lock of [dbPath + ".restore.lock", path.join(path.dirname(dbPath), "ooda.restore.lock")]) {
    write(lock, { pid: process.pid });
    await assert.rejects(launch(), { code: EXIT.ATTENTION, stdout: "", stderr: /restore in progress/i });
    fs.unlinkSync(lock);
  }
  fs.renameSync(dbPath + ".saved", dbPath);
  const refuse = () => Promise.all([
    assert.rejects(run("--json", "start"), envelope(EXIT.ATTENTION, "PREFLIGHT_FAILED")),
    assert.rejects(launch(), { code: EXIT.ATTENTION, stdout: "", stderr: /Database schema 1.*max 0/ }),
  ]);
  await refuse(); // Plain runtime directory, no receipt.
  const fallback = path.join(root, "fallback");
  fs.renameSync(core, fallback);
  fs.renameSync(runtime, path.join(root, "old-runtime"));
  fs.writeFileSync(launcher, fs.readFileSync(launcher, "utf8").replace(/( : )".*";/, `$1${JSON.stringify(path.join(fallback, "dist", "main.js"))};`));
  await refuse(); // Legacy fallback, still no receipt.
  assert.equal(host.counts().startCount, 0);
  const manifest = path.join(fallback, "package.json");
  write(manifest, { version: "0.0.3-rc.1" });
  await assert.rejects(launch(), { code: EXIT.ATTENTION, stdout: "", stderr: /Database schema 1.*max 0/ });
  write(manifest, { version: "0.0.3" });
  assert.equal((await launch()).stdout.trim(), "runtime imported");
  write(manifest, { version: "0.0.2" });
  const compatible = new DatabaseSync(dbPath);
  compatible.exec("PRAGMA user_version = 0");
  compatible.close();
  assert.equal((await launch()).stdout.trim(), "runtime imported");
});

test("failed schema-1 cutover keeps v0.0.2 stopped and its real pre-update backup restores without migration", async (t) => {
  const fixture = home(t);
  const { root, configPath, config, socket } = fixture;
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const host = await resident(t, socket, runtime, "0.0.2");
  host.idle();
  const manager = new Releases(configPath, config, { ...host, installer: fixtureInstaller, preflight: acceptPreflight });
  const dbPath = stateDbPath(config);
  fs.mkdirSync(path.dirname(dbPath), { recursive: true });
  const legacyDb = new DatabaseSync(dbPath);
  legacyDb.exec(schema); // This is the 0.0.2 DDL; no StateDb constructor or schema-1 migration.
  legacyDb.close();
  const changeSchema = (schema: number) => {
    const db = new DatabaseSync(dbPath);
    try { db.exec(`PRAGMA user_version = ${schema}`); } finally { db.close(); }
  };
  let backup: string | undefined;
  host.onStart(() => {
    host.mismatch("runtime");
    // Simulate the candidate committing its migration during shutdown.
    host.onStop(() => changeSchema(1));
  });
  await assert.rejects(manager.stage(() => ({ dependencies: { [CORE]: "0.0.3" } }), {}), (err: CliError) => {
    assert.equal(err.code, "UPDATE_RECOVERY_FAILED");
    assert.match(err.message, /schema 1.*max 0/);
    backup = (err.details as { backup: string }).backup;
    assert.ok(fs.existsSync(backup));
    const saved = openBackup(backup);
    try { assert.equal(saved.prepare("PRAGMA user_version").get()?.user_version, 0); }
    finally { saved.close(); }
    return true;
  });
  assert.equal(host.isRunning(), false);
  assert.equal(json(path.join(runtime, "node_modules", CORE, "package.json")).version, "0.0.2");
  assert.equal(manager.state().pendingTransaction, undefined);
  assert.throws(() => manager.assertStartCompatible(), { code: "PREFLIGHT_FAILED" });
  const run = supervisedCli(fixture);
  await run("service", "install", "--no-start");
  for (const args of [["start"], ["restart"], ["service", "install", "--replace"]]) {
    await assert.rejects(run("--json", ...args), envelope(EXIT.ATTENTION, "PREFLIGHT_FAILED"));
  }
  assert.equal(host.isRunning(), false);
  assert.deepEqual(host.counts(), { startCount: 1, stopCount: 2 });
  fs.writeFileSync(path.join(config.agent.stateDir, "ooda.lock"), "");
  assert.equal(JSON.parse((await run("restore", backup!)).stdout).restored, dbPath);
  const inspected = StateDb.inspectDatabase(dbPath);
  assert.equal(inspected.validOodaSchema, true);
  assert.equal(inspected.schemaVersion, 0);
});

test("restart --wait retries busy ingress and quiesce races; --force requires a matching PID lock", async (t) => {
  const { root, configPath, config, socket } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.3");
  const host = await resident(t, socket, runtime, "0.0.3");
  host.idle();
  const manager = new Releases(configPath, config, { ...host, preflight: acceptPreflight });
  fs.mkdirSync(config.agent.stateDir, { recursive: true });
  fs.writeFileSync(path.join(config.agent.stateDir, "ooda.lock"), "");
  host.pendingIngress();
  await assert.rejects(manager.restart({}), { code: "DAEMON_BUSY", details: { activeTurns: [], activeConversations: [],
    runningChildRuns: 0, runningCronRuns: 0, pendingIngress: 1, activeReloads: 0, backgroundProcesses: 0, pendingReplies: 0 } });
  assert.deepEqual(host.leases(), []);
  host.idleAfterPoll();
  host.timeouts(1);
  host.race();
  host.quiesceTimeout();
  assert.equal((await manager.restart({ waitSec: 2 })).version, "0.0.3");
  assert.deepEqual(host.leases(), [30_000, 30_000, 30_000, 0]);
  host.pid(process.pid);
  host.timeouts(1);
  await assert.rejects(manager.restart({ force: true }), { code: "SERVICE_NOT_INSTALLED" });
  const unlock = publishDaemonLock(path.join(config.agent.stateDir, "ooda.lock"));
  t.after(unlock);
  host.timeouts(1);
  assert.equal((await manager.restart({ force: true })).version, "0.0.3");
  assert.deepEqual(host.counts(), { startCount: 2, stopCount: 2 });
});

test("config-only plugin changes use managed preflight before quiesce; raced work vetoes the stop", async (t) => {
  const { root, configPath, config, socket, run } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.3");
  const bin = path.join(runtime, "node_modules", ".bin");
  fs.mkdirSync(bin);
  const preflight = path.join(bin, "ooda");
  const ran = path.join(root, "preflight-config");
  fs.writeFileSync(preflight, `
    const fs = require("node:fs");
    const file = process.argv[process.argv.indexOf("--config") + 1];
    fs.writeFileSync(${JSON.stringify(ran)}, fs.readFileSync(file));
    process.stdout.write(JSON.stringify({ ok: false, checks: [] }));
  `);
  const local = path.join(root, "plugin");
  pluginFixture(local, "local");
  const host = await resident(t, socket, runtime, "0.0.3");
  host.idle();
  const prior = fs.readFileSync(configPath, "utf8");
  await assert.rejects(run("--json", "plugin", "add", local), envelope(EXIT.ATTENTION, "PREFLIGHT_FAILED"));
  assert.equal(json(ran).plugins[0].id, "local");
  assert.equal(fs.readFileSync(configPath, "utf8"), prior);
  const manager = new Releases(configPath, config, { ...host, preflight: acceptPreflight });
  host.race();
  await assert.rejects(manager.changePlugins((raw) => { raw.runtime = { streamIdleTimeoutSec: 123 }; }, {}), {
    code: "DAEMON_BUSY", exitCode: EXIT.BUSY,
  });
  assert.equal(fs.readFileSync(configPath, "utf8"), prior);
  assert.equal(manager.state().pendingTransaction, undefined);
  assert.deepEqual(host.counts(), { startCount: 0, stopCount: 0 });
  assert.ok(!host.quiesced());
});

test("an expired quiesce lease vetoes cutover after the supervisor ownership probe", async (t) => {
  const { root, configPath, config, socket } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.3");
  const host = await resident(t, socket, runtime, "0.0.3", true);
  host.idle();
  const args = [process.execPath, path.join(root, "ooda-service.mjs"), "--config", configPath];
  let now = 0;
  const service = createServiceManager({ platform: "darwin", spec: {
    label: config.service.label, nodePath: args[0], entryPath: args[1], configPath, workingDir: root,
    logsDir: path.join(root, "logs"), homeDir: root, pathEnv: "", shutdownTimeoutMs: 1_000, uid: 501,
  }, exec: async (_cmd, [verb]) => {
    assert.equal(verb, "print", "an expired lease must not dispatch bootout");
    if (host.quiesced()) now += 30_001; // ownership probe consumed the full lease
    return { code: 0, stdout: `state = running\npid = ${host.processPid()}\narguments = {\n${args.join("\n")}\n}\n`, stderr: "" };
  } });
  fs.mkdirSync(path.dirname(service.unitPath()), { recursive: true });
  fs.writeFileSync(service.unitPath(), service.render());
  const manager = new Releases(configPath, config, { service, preflight: acceptPreflight,
    clock: { now: () => now, sleep: async (ms) => { now += ms; } } });
  const prior = fs.readFileSync(configPath, "utf8");
  await assert.rejects(manager.changePlugins((raw) => { raw.runtime = { streamIdleTimeoutSec: 12 }; }, {}), {
    code: "DAEMON_BUSY", message: /Quiesce lease expired/,
  });
  assert.equal(host.quiesced(), false);
  assert.equal(host.isRunning(), true);
  assert.equal(manager.state().pendingTransaction, undefined);
  assert.equal(fs.readFileSync(configPath, "utf8"), prior);
});

test("the wait deadline bounds both the initial and post-quiesce supervisor reads", { timeout: 5_000 }, async (t) => {
  for (const stall of ["initial", "post-quiesce"] as const) await t.test(stall, async (t) => {
    const { root, configPath, config, socket } = home(t);
    config.update.healthTimeoutSec = 0;
    const runtime = path.join(root, "runtime");
    installed(runtime, "0.0.3");
    const host = await resident(t, socket, runtime, "0.0.3", true);
    host.idle();
    const args = [process.execPath, path.join(root, "ooda-service.mjs"), "--config", configPath];
    let stalled = false;
    const service = createServiceManager({ platform: "darwin", spec: {
      label: config.service.label, nodePath: args[0], entryPath: args[1], configPath, workingDir: root,
      logsDir: path.join(root, "logs"), homeDir: root, pathEnv: "", shutdownTimeoutMs: 0, uid: 501,
    }, exec: async (_cmd, [verb]) => {
      assert.equal(verb, "print", "an unverified read must never dispatch a stop");
      if ((stall === "initial") !== host.quiesced()) {
        stalled = true;
        return new Promise(() => {});
      }
      return { code: 0, stdout: `state = running\npid = ${host.processPid()}\narguments = {\n${args.join("\n")}\n}\n`, stderr: "" };
    } });
    fs.mkdirSync(path.dirname(service.unitPath()), { recursive: true });
    fs.writeFileSync(service.unitPath(), service.render());
    const releases = new Releases(configPath, config, { service, preflight: acceptPreflight });
    await assert.rejects(releases.restart({ waitSec: 0.1 }), { code: stall === "initial" ? "DAEMON_BUSY" : "DAEMON_TIMEOUT" });
    assert.ok(stalled, "the hung read was reached");
    assert.equal(host.isRunning(), true);
    assert.equal(host.quiesced(), false);
  });
});

test("plain restart journals the fence before promotion and retains it until unquiesce is confirmed", async (t) => {
  const { root, configPath, config, socket, run } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.10");
  const host = await resident(t, socket, runtime, "0.0.10", true);
  host.idle();
  const releases = new Releases(configPath, config, { ...host, preflight: acceptPreflight, service: {
    ...host.service,
    async stop(options) {
      await options?.beforeStop?.();
      throw new Error("supervisor failed before dispatch");
    },
  } });
  let receipt: unknown;
  let leaseToken: string | undefined;
  host.beforePromotion((token) => { receipt = releases.state().pendingStop; leaseToken = token; });
  host.refuseUnquiesce(true);
  await assert.rejects(releases.restart({}), { code: "HTTP_409" });
  assert.ok(leaseToken);
  const pid = host.processPid();
  const startId = daemonStartId(pid);
  assert.ok(startId);
  assert.deepEqual(receipt, { pid, startId, leaseToken, dispatched: false });
  assert.deepEqual(releases.state().pendingStop, receipt);
  assert.equal(host.quiesced(), true);
  await assert.rejects(run("--json", "config", "set", "api.socketPath", path.join(root, "new.sock")), envelope(EXIT.ERROR, "HTTP_409"));
  await assert.rejects(run("--json", "restore", path.join(root, "snapshot.db")), envelope(EXIT.ATTENTION, "UPDATE_RECOVERY_REQUIRED"));
  host.refuseUnquiesce(false);
  assert.equal((await releases.reconcilePending()).pendingStop, undefined);
  assert.equal(host.quiesced(), false);
  assert.deepEqual(host.counts(), { startCount: 0, stopCount: 0 });
});

test("a dispatched stop stays fenced after a supervisor error and recovery completes the stop", async (t) => {
  const { root, configPath, config, socket } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.3");
  const host = await resident(t, socket, runtime, "0.0.3", true);
  host.idle();
  let failStop = true;
  const releases = new Releases(configPath, config, { ...host, preflight: acceptPreflight, service: {
    ...host.service,
    async stop(options) {
      if (!failStop) return host.service.stop(options);
      failStop = false;
      await options?.beforeStop?.();
      options?.stopRequested?.(host.processPid());
      throw new Error("lost stop reply");
    },
  } });
  const prior = fs.readFileSync(configPath, "utf8");
  await assert.rejects(releases.changePlugins((raw) => { raw.runtime = { streamIdleTimeoutSec: 12 }; }, {}), /lost stop reply/);
  assert.deepEqual(host.leases(), [30_000, 0]);
  assert.ok(host.quiesced(), "a dispatched stop keeps admission closed when its reply is lost");
  host.onStop(() => assert.ok(host.quiesced()));
  const recovered = await releases.reconcilePending();
  assert.deepEqual(host.counts(), { startCount: 1, stopCount: 1 });
  assert.equal(recovered.pendingTransaction, undefined);
  assert.equal(fs.readFileSync(configPath, "utf8"), prior);
});

test("handoff recovery waits for the journaled PID even after launchd reports unloaded", async (t) => {
  const { root, configPath, config, socket } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.10");
  const host = await resident(t, socket, runtime, "0.0.10", true);
  host.idle();
  let unloaded = false;
  let exiting: Promise<void> | undefined;
  const pid = host.processPid();
  const startId = daemonStartId(pid);
  assert.ok(startId);
  const releases = new Releases(configPath, config, { preflight: acceptPreflight, service: {
    ...host.service,
    async status() {
      const status = await host.service.status();
      if (!unloaded) return status;
      exiting ??= delay(80).then(() => host.service.stop());
      return { ...status, platform: "darwin", loaded: false, running: false, pid: null };
    },
    async stop(options) {
      await options?.beforeStop?.();
      options?.stopRequested?.(pid);
      unloaded = true;
      throw new Error("bootout reply lost");
    },
    async start() {
      assert.notEqual(daemonStartId(pid), startId, "do not start while the predecessor is still alive");
      await host.service.start();
      unloaded = false;
    },
  } });
  await assert.rejects(releases.changePlugins((raw) => { raw.runtime = { streamIdleTimeoutSec: 12 }; }, {}), /bootout reply lost/);
  assert.equal(daemonStartId(pid), startId);
  try {
    assert.equal((await releases.reconcilePending()).pendingTransaction, undefined);
    assert.deepEqual(host.counts(), { startCount: 1, stopCount: 1 });
  } finally { await exiting; }
});

test("only a lease held by the identified daemon can become a non-expiring stop fence", async (t) => {
  const { configPath, config, socket } = home(t);
  const daemon = new OodaDaemon(config, { configPath });
  t.after(() => daemon.stop());
  await daemon.start();
  const post = (route: string, data: unknown) => ipcRequest(socket, "POST", `/v1/${route}`, data);
  const leaseToken = "test-stop";
  const promote = (stopPid: number) => post("quiesce", { leaseMs: 0, leaseToken, stopPid });
  assert.equal((await promote(process.pid)).status, 409, "a handoff cannot acquire an unheld lease");
  assert.equal((await post("quiesce", { leaseMs: 250, leaseToken })).status, 200);
  assert.equal((await promote(process.pid + 1)).status, 409, "a different PID cannot receive the handoff");
  const promoted = await promote(process.pid);
  assert.equal(promoted.status, 200);
  assert.deepEqual(promoted.body, { ok: true, quiesced: true, leaseMs: 0, leaseToken, stopFence: { pid: process.pid, token: leaseToken } });
  await delay(300);
  assert.equal((await ipcJson<{ quiescing: boolean }>(socket, "GET", "/status")).quiescing, true);
  assert.equal((await post("unquiesce", { leaseToken })).status, 200);
  assert.equal((await ipcJson<{ quiescing: boolean }>(socket, "GET", "/status")).quiescing, false);
});

test("a failed stop reopens admission; candidate health requires identity, ownership, and clean plugins", async (t) => {
  const { root, configPath, config, socket } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.3");
  const host = await resident(t, socket, runtime, "0.0.3", true);
  host.idle();
  const broken = new Releases(configPath, config, { ...host, service: {
    ...host.service,
    async stop() { assert.ok(host.quiesced()); throw new Error("supervisor failed to stop"); },
  }, preflight: acceptPreflight });
  await assert.rejects(broken.restart({}), /supervisor failed to stop/);
  assert.equal(host.quiesced(), false);
  const manager = new Releases(configPath, config, { ...host, installer: fixtureInstaller, preflight: acceptPreflight });
  for (const field of ["config", "runtime", "pid", "plugin"] as const) {
    host.onStart(() => {
      if (field === "pid") host.reportPid(2_147_480_000);
      else if (field === "plugin") host.failPlugin();
      else host.omit(field);
    });
    await assert.rejects(manager.stage(() => ({ dependencies: { [CORE]: "0.0.4" } }), {}), {
      code: "UPDATE_ROLLED_BACK", message: /Expected a new OODA 0\.0\.4 daemon/,
    });
    assert.equal((await ipcJson<{ version: string }>(socket, "GET", "/status")).version, "0.0.3");
  }
  const external = path.join(root, "file-core");
  fs.renameSync(path.join(runtime, "node_modules", CORE), external);
  fs.symlinkSync(external, path.join(runtime, "node_modules", CORE), "dir");
  host.reportRuntime(external);
  assert.equal((await manager.restart({})).runtimePath, external);
  host.onStart(() => host.reportPid(2_147_480_000));
  await assert.rejects(manager.restart({}), { code: "HEALTH_TIMEOUT" });
});

test("recovery persists and restarts the old release even when rollback would overwrite config edits", async (t) => {
  const { root, configPath, config, socket } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const host = await resident(t, socket, runtime, "0.0.2");
  host.idle();
  const manager = new Releases(configPath, config, { ...host, installer: fixtureInstaller, preflight: acceptPreflight });
  host.onStart(() => {
    host.mismatch("config");
    write(configPath, { ...json(configPath), runtime: { streamIdleTimeoutSec: 321 } });
  });
  await assert.rejects(manager.stage((deps) => ({
    dependencies: { ...deps, [CORE]: "0.0.3" }, configure: async () => ({ ...json(configPath), runtime: { streamIdleTimeoutSec: 123 } }),
  }), {}), (err: CliError) => {
    assert.equal(err.code, "UPDATE_ROLLED_BACK");
    assert.match((err.details as { configConflict: string }).configConflict, /operator edits/);
    return true;
  });
  assert.equal(json(configPath).runtime.streamIdleTimeoutSec, 321);
  const state = json(path.join(manager.root, "state.json"));
  assert.equal(state.pendingTransaction, undefined);
  assert.equal(path.basename(fs.realpathSync(runtime)), state.current);
  assert.equal((await ipcJson<{ version: string }>(socket, "GET", "/status")).version, "0.0.2");
});

test("npm plugin add preflights the staged dependency, promotes config with the release and rejects a bad replacement", async (t) => {
  const { root, configPath, config, socket } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, getPackageVersion());
  installedCli(runtime, `console.log(${JSON.stringify(JSON.stringify(doctorReport))})`);
  const host = await resident(t, socket, runtime, getPackageVersion());
  host.idle();
  const bin = path.join(root, "bin");
  const good = path.join(root, "good");
  const bad = path.join(root, "bad");
  pluginFixture(good, "npm-id");
  pluginFixture(bad, "npm-id", "", "missing.mjs");
  fs.mkdirSync(bin);
  // Emit the current candidate sources into this test's private directory, not shared dist/.
  const candidateDist = path.join(root, "candidate-dist");
  await exec(path.join(repo, "node_modules", ".bin", "tsc"), ["-p", path.join(repo, "tsconfig.build.json"),
    "--outDir", candidateDist, "--noCheck"]);
  fs.writeFileSync(path.join(bin, "npm"), `#!${process.execPath}
import fs from "node:fs";
import path from "node:path";
const { dependencies } = JSON.parse(fs.readFileSync("package.json", "utf8"));
if (!process.argv.includes("--omit=dev")) process.exit(71);
const core = path.resolve("node_modules", ${JSON.stringify(CORE)});
fs.mkdirSync(core, { recursive: true });
fs.cpSync(${JSON.stringify(candidateDist)}, path.join(core, "dist"), { recursive: true });
fs.copyFileSync(${JSON.stringify(path.join(repo, "package.json"))}, path.join(core, "package.json"));
fs.symlinkSync(${JSON.stringify(path.join(repo, "node_modules"))}, path.join(core, "node_modules"), "dir");
fs.mkdirSync("node_modules/.bin");
fs.symlinkSync(path.join(core, "dist/cli.js"), "node_modules/.bin/ooda");
const dependency = ${JSON.stringify(pkg)};
if (dependencies[dependency]) {
  fs.cpSync(dependencies[dependency] === "bogus" ? ${JSON.stringify(bad)} : ${JSON.stringify(good)},
    path.resolve("node_modules", dependency), { recursive: true });
  fs.writeFileSync(path.resolve("node_modules", dependency, "package.json"), JSON.stringify({version: "1.2.3"}));
}
`, { mode: 0o700 });
  const run = (...args: string[]) => exec(process.execPath, [cli, "--config", configPath, ...args], {
    cwd: root, timeout: 10_000, env: { ...process.env, HOME: root, XDG_CONFIG_HOME: path.join(root, ".config"), PATH: `${bin}:${process.env.PATH}` },
  });
  const manager = new Releases(configPath, config, { ...host });
  const before = fs.readFileSync(configPath, "utf8");
  await assert.rejects(run("--json", "plugin", "add", "@unblocklabs/ooda-browser", "--no-restart"), envelope(EXIT.USAGE, "USAGE"));
  const discarded = JSON.parse((await run("plugin", "add", `${pkg}@1.2.3`, "--enable", "--no-restart")).stdout);
  await run("config", "set", "runtime.streamIdleTimeoutSec", "23");
  await assert.rejects(run("--json", "restart"), (err: { stderr: string; code: number }) => {
    envelope(EXIT.BUSY, "CONFIG_CHANGED")(err);
    assert.match(JSON.parse(err.stderr).error.message, /--discard-staged/);
    return true;
  });
  assert.equal(JSON.parse((await run("update", "--discard-staged")).stdout).staged, null);
  assert.ok(!fs.existsSync(path.join(manager.root, discarded.staged)));
  assert.equal(json(configPath).runtime.streamIdleTimeoutSec, 23);
  fs.writeFileSync(configPath, before);
  const staged = JSON.parse((await run("plugin", "add", `${pkg}@1.2.3`, "--enable", "--set", "active=true", "--no-restart")).stdout);
  assert.equal(fs.readFileSync(configPath, "utf8"), before);
  assert.ok(staged.staged);
  await manager.restart({});
  assert.deepEqual(json(configPath).plugins, [{ id: "npm-id", package: pkg, enabled: true, config: { active: true } }]);
  const active = manager.state();
  const authored = fs.readFileSync(configPath, "utf8");
  const bundled = { id: "bundled-browser", package: "@unblocklabs/ooda-browser", enabled: false };
  const file = { id: "local-addon", package: "file:./addon", enabled: false };
  write(configPath, { ...json(configPath), plugins: [...json(configPath).plugins, bundled, file] });
  await assert.rejects(run("--json", "plugin", "update", bundled.package, "--no-restart"), (err: { stderr: string; code: number }) => {
    envelope(EXIT.USAGE, "USAGE")(err);
    assert.match(JSON.parse(err.stderr).error.message, /ooda update/);
    return true;
  });
  const bare = JSON.parse((await run("plugin", "update", "--to", "2.0.0", "--no-restart")).stdout);
  const updated = json(path.join(manager.root, bare.staged, "package.json")).dependencies;
  assert.equal(updated[pkg], "2.0.0");
  assert.notEqual(updated[bundled.package], "2.0.0");
  assert.equal(updated[file.package], undefined);
  await run("update", "--discard-staged");
  fs.writeFileSync(configPath, authored);
  await assert.rejects(run("--json", "plugin", "update", "npm-id", "--to", "bogus", "--no-restart"), (err: { stderr: string; code: number }) => {
    envelope(EXIT.ATTENTION, "PREFLIGHT_FAILED")(err);
    const { error } = JSON.parse(err.stderr);
    assert.equal(error.message, "Candidate did not pass release preflight");
    assert.equal(error.details.checks.find((check: { id: string }) => check.id === "plugins-preflight").status, "fail");
    return true;
  });
  assert.deepEqual(manager.state(), active);
  assert.equal(fs.readFileSync(configPath, "utf8"), authored);
  await run("plugin", "remove", "npm-id", "--no-restart");
  host.failNextRestart();
  await assert.rejects(manager.restart({}), { code: "UPDATE_ROLLED_BACK" });
  assert.equal(manager.state().current, active.current);
  assert.equal(fs.readFileSync(configPath, "utf8"), authored);
  await manager.restart({});
  assert.deepEqual(json(configPath).plugins, []);
  assert.equal(json(path.join(runtime, "package.json")).dependencies[pkg], undefined);
  await run("config", "set", "runtime.streamIdleTimeoutSec", "24");
  await assert.rejects(manager.rollback({}), { code: "CONFIG_CHANGED" });
  await manager.rollback({ force: true });
  assert.equal(fs.readFileSync(configPath, "utf8"), authored);
  assert.equal(json(path.join(runtime, "package.json")).dependencies[pkg], "1.2.3");
  const current = manager.state().current;
  fs.mkdirSync(config.agent.stateDir);
  const db = new DatabaseSync(stateDbPath(config));
  db.exec(`PRAGMA user_version = ${CURRENT_SCHEMA_VERSION + 1}`);
  db.close();
  await assert.rejects(run("update", "--rollback", "--json"), envelope(EXIT.ATTENTION, "PREFLIGHT_FAILED"));
  assert.equal(manager.state().current, current);
});

test("config edits preserve authored environment expressions, redact effective secrets and don't publish invalid values", async (t) => {
  const { root, configPath, authored, run } = home(t);
  write(configPath, { ...authored, runtime: { inventedKey: true, mainRole: "mouth" } });
  fs.writeFileSync(path.join(root, ".env"), "WAVE_TWO_TEST_SECRET=wave-two-private\n");
  assert.equal((await run("config", "path")).stdout.trim(), configPath);
  assert.match((await run("config", "validate")).stdout, /runtime\.inventedKey/);
  assert.equal((await run("config", "get", "api.token")).stdout.trim(), "${WAVE_TWO_TEST_SECRET}");
  assert.equal((await run("config", "get", "api.token", "--effective")).stdout.trim(), "[REDACTED]");
  await run("config", "set", "runtime.streamIdleTimeoutSec", "0");
  assert.equal(json(configPath).api.token, "${WAVE_TWO_TEST_SECRET}");
  const before = fs.readFileSync(configPath, "utf8");
  for (const [key, value] of [
    ["runtime.streamIdleTimeoutSec", "-1"],
    ["runtime.mainRole", "full"],
    ["runtime.mouthTools", "[]"],
    ["runtime.mouthTools[0]", "lookup"],
    ["runtime.recallTools", "[]"],
    ["runtime.mouthPrompt", "obsolete"],
    ["runtime", '{"mouthPrompt":"obsolete"}'],
  ]) {
    await assert.rejects(run("--json", "config", "set", key, value), envelope(EXIT.ATTENTION, "INVALID_CONFIG"), key);
    assert.equal(fs.readFileSync(configPath, "utf8"), before, key);
  }
  await run("config", "unset", "runtime.streamIdleTimeoutSec");
  assert.equal(json(configPath).runtime.streamIdleTimeoutSec, undefined);
  for (const [verb, ...args] of [["get", "plugins[unknown]"], ["set", "plugins[unknown]", "true"], ["unset", "plugins[unknown]"]]) {
    await assert.rejects(run("--json", "config", verb, ...args), envelope(EXIT.ATTENTION, "CONFIG_PATH_NOT_FOUND"));
  }
  await assert.rejects(run("--config", path.join(root, "missing.json"), "--json", "config", "validate"),
    envelope(EXIT.ATTENTION, "INVALID_CONFIG"));
  fs.writeFileSync(configPath, "{");
  for (const args of [["validate"], ["get", "runtime"], ["set", "runtime.foo", "true"], ["unset", "runtime"]]) {
    await assert.rejects(run("--json", "config", ...args), envelope(EXIT.ATTENTION, "INVALID_CONFIG"));
  }
});

test("retired Mouth settings warn on load and config validate without rejecting the config", async (t) => {
  const { root, configPath, authored, run } = home(t);
  const runtime = { mainRole: "mouth", mouthTools: ["lookup"], recallTools: [], mouthPrompt: "retired-prompt-value" };
  const envNames = ["OODA_MAIN_ROLE", "OODA_MOUTH_TOOLS", "OODA_RECALL_TOOLS", "OODA_MOUTH_PROMPT"];
  write(configPath, { ...authored, runtime });
  fs.writeFileSync(path.join(root, ".env"), envNames.map((name) => `${name}=`).join("\n"));

  const result = JSON.parse((await run("--json", "config", "validate")).stdout);
  assert.equal(result.ok, true);
  const warnings = result.warnings.join("\n");
  assert.match(warnings, /retired.*remove/i);
  for (const key of [...Object.keys(runtime).map((name) => `runtime.${name}`), ...envNames]) {
    assert.ok(warnings.includes(key), `missing warning for ${key}`);
  }

  const logged: string[] = [];
  t.mock.method(console, "warn", (message: string) => logged.push(message));
  const loaded = loadConfig(configPath, { required: true }).config;
  for (const name of Object.keys(runtime)) {
    assert.equal(Object.hasOwn(loaded.runtime, name), false);
    assert.ok(logged.join("\n").includes(`runtime.${name}`), `missing load warning for runtime.${name}`);
  }
  assert.doesNotMatch(warnings + logged.join("\n"), /retired-prompt-value/);
});

test("effective config redacts nested URL credentials and preserves placeholders", async (t) => {
  const { root, configPath, authored, run } = home(t);
  const inner = "https://inner-user:inner-secret@nested.example/resource";
  const safeInner = "https://[REDACTED]@nested.example/resource";
  const outer = "https://api.example/Products('See https://docs.example')";
  const redirect = "https://outer.example/?redirect=";
  fs.writeFileSync(path.join(root, ".env"), "WAVE_TWO_NESTED_PLACEHOLDER='${TARGET}'\n");
  write(configPath, { ...authored, plugins: [{ id: "url-fixture", package: "url-fixture", enabled: false, config: {
    endpoints: [
      redirect + inner,
      `${outer}?redirect=${inner}&access_key=outer-secret&target=\${WAVE_TWO_NESTED_PLACEHOLDER}`,
      redirect + encodeURIComponent(inner + "?access_key=inner-query-secret"),
      redirect + "https://${WAVE_TWO_NESTED_PLACEHOLDER}@nested.example/resource",
    ],
  } }] });

  const { stdout } = await run("--json", "config", "get", "plugins[url-fixture].config.endpoints", "--effective");
  assert.deepEqual(JSON.parse(stdout), [
    redirect + safeInner,
    `${outer}?redirect=${safeInner}&access_key=[REDACTED]&target=\${TARGET}`,
    redirect + encodeURIComponent(safeInner + "?access_key=[REDACTED]"),
    redirect + "https://${TARGET}@nested.example/resource",
  ]);
});

test("session reads agree online and offline, abort resolves a session key, and restore requires an offline daemon", async (t) => {
  const { root, config, configPath, socket, run } = home(t);
  const daemon = new OodaDaemon(config, { configPath });
  t.after(() => daemon.stop());
  daemon.engine.registerRunner({
    id: "hold",
    capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false,
      enforcesHarnessToolList: true, supportsImages: false },
    async runTurn(req) {
      await new Promise<void>((resolve) => {
        if (req.signal?.aborted) resolve();
        else req.signal?.addEventListener("abort", () => resolve(), { once: true });
      });
      return { runId: req.runId, sessionId: req.sessionId, text: "", runner: "hold", model: "fixture", durationMs: 0, aborted: true };
    },
    async steer() { return false; }, async abort() { return true; }, async dispose() {},
  });
  await daemon.start();
  await run("config", "set", "runtime.streamIdleTimeoutSec", "19");
  assert.equal(daemon.cfg.runtime.streamIdleTimeoutSec, 19);
  await assert.rejects(run("config", "set", "agent.name", "Another name"), (err: { code: number; stdout: string }) => {
    assert.equal(err.code, EXIT.ATTENTION);
    assert.deepEqual(JSON.parse(err.stdout).restartRequired, ["agent"]);
    return true;
  });
  await assert.rejects(run("reload"), (err: { code: number; stdout: string }) => {
    assert.equal(err.code, EXIT.ATTENTION);
    assert.deepEqual(JSON.parse(err.stdout).restartRequired, ["agent"]);
    return true;
  });
  const session = daemon.db.ensureSession({ sessionKey: "key/with slash", principal });
  daemon.db.appendEvent(session.sessionId, { kind: "user", role: "user", payload: { text: "older" } });
  daemon.db.appendEvent(session.sessionId, { kind: "assistant", role: "assistant", payload: { text: "latest" } });
  const listing = JSON.parse((await run("sessions", "list", "--limit", "1", "--offline")).stdout);
  assert.equal(listing.sessions[0].sessionId, session.sessionId);
  const online = JSON.parse((await run("sessions", "show", session.sessionKey)).stdout);
  const offline = JSON.parse((await run("sessions", "show", session.sessionId, "--offline")).stdout);
  assert.deepEqual(online, offline);
  for (const key of [".", ".."]) {
    const dot = daemon.db.ensureSession({ sessionKey: key, principal });
    assert.equal(JSON.parse((await run("sessions", "show", key)).stdout).session.sessionId, dot.sessionId);
  }
  for (const verb of ["show", "tail"]) {
    for (const flag of [[], ["--offline"]]) {
      await assert.rejects(run("--json", "sessions", verb, "missing/key", ...flag), envelope(EXIT.ATTENTION, "SESSION_NOT_FOUND"));
    }
  }
  assert.equal((await run("sessions", "tail", session.sessionKey, "-n", "1", "--offline")).stdout.trim(), "assistant: latest");
  const turn = ipcJson<{ aborted: boolean }>(socket, "POST", "/v1/turns", {
    sessionKey: session.sessionKey, prompt: "wait for abort", runner: "hold",
  });
  for (let i = 0; i < 100 && !daemon.engine.isRunning(session.sessionId); i++) await delay(10);
  assert.equal(JSON.parse((await run("sessions", "abort", session.sessionKey)).stdout).ok, true);
  assert.equal((await turn).aborted, true);
  const file = (await run("backup")).stdout.trim();
  assert.ok(file.startsWith(path.join(root, "backups", "ooda-")));
  const archive = path.join(root, "archive.zst");
  const zstd = spawnSync("zstd", ["--version"]);
  if (zstd.status === 0) {
    assert.equal((await run("backup", archive)).stdout.trim(), archive);
    assert.equal(fs.readFileSync(archive).readUInt32LE(), 0xfd2fb528);
  }
  await assert.rejects(run("--json", "restore", file), envelope(EXIT.BUSY, "DAEMON_BUSY"));
  daemon.db.ensureSession({ sessionKey: "after backup", principal });
  await daemon.stop();
  const dbPath = stateDbPath(config);
  const existing = fs.readFileSync(dbPath);
  const corrupt = path.join(root, "corrupt.db");
  fs.writeFileSync(corrupt, "not a SQLite database");
  await assert.rejects(run("--json", "restore", corrupt), envelope(EXIT.ATTENTION, "INVALID_SNAPSHOT"));
  const unrelated = path.join(root, "unrelated.db");
  const foreign = new DatabaseSync(unrelated);
  foreign.exec("CREATE TABLE ledger (id INTEGER PRIMARY KEY)");
  foreign.close();
  await assert.rejects(run("--json", "restore", unrelated), envelope(EXIT.ATTENTION, "INVALID_SNAPSHOT"));
  assert.deepEqual(fs.readFileSync(dbPath), existing);
  if (zstd.error && (zstd.error as NodeJS.ErrnoException).code === "ENOENT") {
    fs.writeFileSync(archive, "compressed placeholder");
    await assert.rejects(run("--json", "restore", archive), envelope(EXIT.ATTENTION, "ZSTD_NOT_FOUND"));
  } else assert.equal(zstd.status, 0, zstd.stderr.toString());
  // Invalid journal magic simulates a stale (not hot) rollback journal.
  fs.writeFileSync(dbPath + "-journal", "stale rollback journal");
  const { previous } = JSON.parse((await run("restore", zstd.status === 0 ? archive : file)).stdout);
  assert.ok(previous.startsWith(dbPath + ".pre-restore-"));
  assert.deepEqual(fs.readFileSync(previous), existing);
  assert.equal(fs.readFileSync(previous + "-journal", "utf8"), "stale rollback journal");
  assert.ok(!fs.existsSync(dbPath + "-journal"));
  assert.ok(!fs.existsSync(dbPath + ".restore-staged"));
  const restored = new DatabaseSync(dbPath, { readOnly: true });
  try {
    assert.equal(restored.prepare("PRAGMA quick_check").get()?.quick_check, "ok");
    assert.ok(!restored.prepare("SELECT 1 FROM sessions WHERE session_key = 'after backup'").get());
  } finally { restored.close(); }
  const magicOnly = path.join(root, "no-extension");
  if (zstd.status === 0) fs.renameSync(archive, magicOnly);
  for (const suffix of ["", "-wal", "-shm", "-journal"]) fs.writeFileSync(dbPath + suffix, `corrupt${suffix}`);
  const corruptReceipt = JSON.parse((await run("restore", zstd.status === 0 ? magicOnly : file)).stdout);
  for (const suffix of ["", "-wal", "-shm", "-journal"]) {
    assert.equal(fs.readFileSync(corruptReceipt.previous + suffix, "utf8"), `corrupt${suffix}`);
    if (suffix) assert.ok(!fs.existsSync(dbPath + suffix));
  }
  assert.ok(StateDb.inspectDatabase(dbPath).validOodaSchema);
  assert.deepEqual(fs.readFileSync(previous), existing);
});

test("restore shares the release lock and reconciles interrupted swaps without touching operator files", async (t) => {
  const { root, config, configPath, run } = home(t);
  const dbPath = stateDbPath(config);
  const db = new StateDb(dbPath);
  db.ensureSession({ sessionKey: "saved", principal });
  const snapshot = (await run("backup")).stdout.trim();
  db.ensureSession({ sessionKey: "not in snapshot", principal });
  db.close();
  const releases = new Releases(configPath, config);
  await releases.locked(async () => {
    await assert.rejects(run("--json", "restore", snapshot), envelope(EXIT.BUSY, "UPDATE_BUSY"));
  });
  const other = path.join(path.dirname(dbPath), ".ooda-restore-operator");
  fs.mkdirSync(other);
  fs.writeFileSync(path.join(other, "data"), "operator");
  await assert.rejects(exec(process.execPath, ["--input-type=module", "-e", `
    import fs from "node:fs";
    import { pathToFileURL } from "node:url";
    const rename = fs.renameSync;
    fs.renameSync = (from, to) => {
      if (to === ${JSON.stringify(dbPath)} && from.endsWith("/snapshot.db")) process.exit(92);
      rename(from, to);
    };
    process.argv = [process.execPath, ${JSON.stringify(cli)}, "--config", ${JSON.stringify(configPath)}, "restore", ${JSON.stringify(snapshot)}];
    await import(pathToFileURL(process.argv[1]).href);
  `], { cwd: root, timeout: 10_000 }), { code: 92 });
  const temp = json(restoreJournalPath(dbPath)).temp;
  const preserved = fs.readdirSync(path.dirname(dbPath)).find((name) => name.startsWith(path.basename(dbPath) + ".pre-restore-"))!;
  await assert.rejects(run("--json", "start"), envelope(EXIT.ATTENTION, "RESTORE_RECOVERY_REQUIRED"));
  await assert.rejects(run("--json", "chat", "test restore fence"), envelope(EXIT.ATTENTION, "RESTORE_PENDING"));
  await run("restore", snapshot);
  assert.ok(!fs.existsSync(restoreJournalPath(dbPath)));
  assert.ok(!fs.existsSync(path.join(path.dirname(dbPath), temp)));
  assert.equal(fs.readFileSync(path.join(other, "data"), "utf8"), "operator");
  const prior = new StateDb(path.join(path.dirname(dbPath), preserved));
  try { assert.ok(prior.getSessionByKey("not in snapshot")); } finally { prior.close(); }
  const current = new StateDb(dbPath);
  try { assert.ok(!current.getSessionByKey("not in snapshot")); } finally { current.close(); }
});

test("cron run history applies the same owner and limit filters online and offline", async (t) => {
  const { config, configPath, run } = home(t);
  const daemon = new OodaDaemon(config, { configPath });
  t.after(() => daemon.stop());
  await daemon.start();
  const job = JSON.parse((await run("cron", "add", "--name", "limit fixture", "--disabled", "--kind", "every", "--expr", "1h",
    "--payload-kind", "command", "--payload", "true")).stdout);
  const instance = daemon.cron.getJob(job.id);
  assert.ok(instance);
  daemon.db.recordCronRun({
    id: "old-run", jobId: job.id, startedAt: 100, endedAt: 101, status: "ok", summary: "Former owner", error: null, sessionId: null,
  }, instance.instanceId);
  daemon.cron.removeJob(job.id);
  const current = daemon.cron.upsertJob({ id: job.id, enabled: false, scheduleKind: "every", scheduleExpr: "1h",
    payloadKind: "command", payloadText: "true" });
  for (let i = 0; i < 52; i++) daemon.db.recordCronRun({
    id: `run-${i}`, jobId: job.id, startedAt: i, endedAt: i + 1, status: "ok", summary: null, error: null, sessionId: null,
  }, current.instanceId);
  const args = ["cron", "runs", job.id];
  const online = JSON.parse((await run(...args, "--limit", "0")).stdout);
  assert.equal(online.length, 52);
  assert.equal(online[0].id, "run-51");
  assert.deepEqual(JSON.parse((await run(...args, "--limit", "2")).stdout), online.slice(0, 2));
  assert.equal(JSON.parse((await run(...args)).stdout).length, 50);
  assert.deepEqual(JSON.parse((await run(...args, "--offline", "--limit", "0")).stdout), online);
  await daemon.stop();
  assert.deepEqual(JSON.parse((await run(...args, "--limit", "0")).stdout), online);
  await assert.rejects(run("--json", "cron", "update", job.id, "--timeout", "nope"), envelope(EXIT.USAGE, "USAGE"));
});

test("doctor preflight reports bad manifests, missing entries and future schemas without creating sidecars", async (t) => {
  const { config, configPath, authored, root, run } = home(t);
  const invalid = path.join(root, "invalid");
  const missing = path.join(root, "missing");
  fs.mkdirSync(invalid);
  write(path.join(invalid, "ooda.plugin.json"), { id: "invalid" });
  pluginFixture(missing, "missing", "", "not-built.mjs");
  write(configPath, { ...authored, plugins: [{ id: "invalid", package: invalid }, { id: "missing", package: missing }] });
  fs.mkdirSync(config.agent.stateDir);
  const db = new DatabaseSync(stateDbPath(config));
  db.exec(`PRAGMA journal_mode = WAL; PRAGMA user_version = ${CURRENT_SCHEMA_VERSION + 1}`);
  db.close();
  const before = fs.readdirSync(config.agent.stateDir);
  await assert.rejects(run("doctor", "--preflight", "--json"), (err: { code: number; stdout: string }) => {
    assert.equal(err.code, EXIT.ATTENTION);
    const report = JSON.parse(err.stdout);
    assert.equal(report.ok, false);
    const failures = report.checks.filter((check: { status: string }) => check.status === "fail");
    assert.deepEqual(failures.map((check: { id: string }) => check.id), ["plugins-preflight", "sqlite-schema"]);
    assert.match(failures[0].detail, /Invalid OODA plugin manifest.*[\s\S]*not-built\.mjs/);
    return true;
  });
  assert.deepEqual(fs.readdirSync(config.agent.stateDir), before);
});

test("CLI version aliases and JSON errors use standardized exit codes", async (t) => {
  const { run, configPath, authored, root } = home(t);
  for (const flag of ["version", "--version", "-v"]) {
    assert.equal(JSON.parse((await run(flag, "--json")).stdout).version, getPackageVersion());
  }
  assert.equal(JSON.parse((await run("status", "--offline")).stdout).daemon, null);
  assert.ok(JSON.parse((await run("--json", "--help")).stdout).commands.includes("update"));
  await assert.rejects(run("--json", "nonesuch"), envelope(EXIT.USAGE, "USAGE"));
  await assert.rejects(run("--json", "status"), envelope(EXIT.UNREACHABLE, "DAEMON_UNREACHABLE"));
  assert.equal(JSON.parse((await run("doctor", "--json")).stdout).checks
    .find((check: { id: string }) => check.id === "version-sync").status, "warn");
  // Operator commands need the daemon: no offline fallback, no silent success.
  for (const args of [["message", "send", "--medium", "slack", "--target", "C1", "hi"], ["health", "incidents"], ["deliveries", "list"],
    ["health", "close", "endpoint:lb:443"], ["deliveries", "resolve", "op-1", "--resolution", "cancelled"]]) {
    await assert.rejects(run("--json", ...args), envelope(EXIT.UNREACHABLE, "DAEMON_UNREACHABLE"));
  }
  for (const args of [["message", "send", "--medium", "slack", "hi"], ["message", "send", "--medium", "slack", "--target", "C1"],
    ["message", "send", "--medium", "slack", "--target", "C1", "--message", "a", "b"], ["message", "post"],
    ["deliveries", "resolve", "op-1", "--resolution", "retry"], ["deliveries", "resolve", "op-1"], ["health", "close"],
    ["deliveries", "list", "--limit", "-1"], ["doctor", "--auth-timeout", "soon"],
    ...["--thread", "--account", "--operation-id"].map((flag) => ["message", "send", "--medium", "slack", "--target", "C1", flag, " ", "hi"])]) {
    await assert.rejects(run("--json", ...args), envelope(EXIT.USAGE, "USAGE"));
  }
  write(configPath, { ...authored, api: { ...authored.api, enabled: false } });
  await assert.rejects(run("--json", "status"), envelope(EXIT.UNREACHABLE, "DAEMON_UNREACHABLE"));
  await assert.rejects(run("status"), { code: EXIT.UNREACHABLE, stderr: /Daemon API is disabled/ });
  await assert.rejects(run("--json", "update", "--version", "0.0.3"), envelope(EXIT.ATTENTION, "SERVICE_NOT_INSTALLED"));
  await assert.rejects(run("--json", "backup"), envelope(EXIT.ERROR, "ERROR"));
  await assert.rejects(run("--json", "update", "--dry-run", "--tag", "bad/tag"), envelope(EXIT.USAGE, "USAGE"));
  await assert.rejects(run("--json", "init", "--bogus"), envelope(EXIT.USAGE, "USAGE"));
  await assert.rejects(run("--json", "init", "first.json", "second.json"), envelope(EXIT.USAGE, "USAGE"));
  for (const name of ["--bogus", "first.json", "second.json"]) assert.ok(!fs.existsSync(path.join(root, name)));
});

test("malformed JSON reports the config and offset without echoing secret bytes", async (t) => {
  const { configPath, run } = home(t);
  const secret = "private-token-never-print";
  const prefix = '{"api":{"token":';
  fs.writeFileSync(configPath, prefix + secret + "}}");
  for (const args of [["status", "--offline"], ["config", "validate"], ["config", "get", "api.token"]]) {
    await assert.rejects(run("--json", ...args), (err: { code: number; stdout: string; stderr: string }) => {
      envelope(EXIT.ATTENTION, "INVALID_CONFIG")(err);
      assert.equal(JSON.parse(err.stderr).error.message, `${configPath} (offset ${prefix.length})`);
      assert.ok(!err.stderr.includes(secret) && !err.stdout.includes(secret));
      return true;
    });
  }
});

test("doctor fails on a readable SQLite DB missing an OODA table", async (t) => {
  const { config, run } = home(t);
  const file = stateDbPath(config);
  new StateDb(file).close();
  const db = new DatabaseSync(file);
  db.exec("DROP TABLE cron_runs");
  db.close();
  await assert.rejects(run("doctor", "--json"), (err: { code: number; stdout: string }) => {
    assert.equal(err.code, EXIT.ATTENTION);
    const check = JSON.parse(err.stdout).checks.find((check: { id: string }) => check.id === "sqlite-integrity");
    assert.equal(check.status, "fail");
    assert.match(check.detail, /missing.*cron_runs/i);
    return true;
  });
});

test("update guards count live processes and unfinalized replies independently, wait for idle or honor force", async (t) => {
  const { root, configPath, config, socket } = home(t);
  const runtime = path.join(root, "runtime");
  installed(runtime, "0.0.2");
  const host = await resident(t, socket, runtime, "0.0.2");
  host.idle();
  const manager = new Releases(configPath, config, { ...host, installer: fixtureInstaller, preflight: acceptPreflight });
  const update = (version: string, opts = {}) => manager.stage(() => ({ dependencies: { [CORE]: version } }), opts);
  host.backgroundWork(1, 0);
  await assert.rejects(update("0.0.3"), { code: "DAEMON_BUSY", message: /1 background processes/ });
  await assert.rejects(update("0.0.3", { waitSec: 0.1 }), { code: "DAEMON_BUSY" });
  host.backgroundWork(0, 2);
  await assert.rejects(update("0.0.3"), { code: "DAEMON_BUSY", message: /2 pending replies/ });
  await assert.rejects(update("0.0.3", { waitSec: 0.1 }), { code: "DAEMON_BUSY" });
  assert.equal(host.counts().stopCount, 0);
  host.idleAfterPoll();
  await update("0.0.3", { waitSec: 1 });
  host.backgroundWork(1, 1);
  await update("0.0.4", { force: true });
  assert.equal(host.counts().startCount, 2);
});
