import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { configCommand } from "../src/cli/commands/config.ts";
import { getAtPath, parseCliValue, parsePath, setAtPath, unsetAtPath } from "../src/cli/config-file.ts";
import { CliError, EXIT, formatError } from "../src/cli/errors.ts";
import { optionalIpc } from "../src/cli/context.ts";
import { ipcJson, ipcRequest, isDaemonReachable } from "../src/cli/ipc.ts";
import { followLogFiles, followLogs, readLogs, readTailLines, rotateLogIfNeeded, type LogEntry } from "../src/cli/logs.ts";
import { createServiceManager, renderLaunchdPlist, renderSystemdUnit, type ExecFn, type ServiceSpec } from "../src/cli/service.ts";
import { pidIsLive, PidLockBusyError } from "../src/core/pid-lock.ts";

const label = "ai.unblocklabs.ooda-harness";
const unit = "ooda-harness.service";
const spec: ServiceSpec = {
  label, nodePath: "/usr/local/bin/node", entryPath: "/opt/OODA Runtime/main.js",
  configPath: "/home/bek/ooda.json", workingDir: "/home/bek/work & <test> 'x'",
  logsDir: "/home/bek/.ooda/logs", homeDir: "/home/bek", pathEnv: "/usr/local/bin:/usr/bin",
  shutdownTimeoutMs: 15_001, uid: 501,
};

function tempDir(t: TestContext, base = os.tmpdir()): string {
  const dir = fs.mkdtempSync(path.join(base, "ooda-cli-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}

function localSpec(homeDir: string): ServiceSpec {
  return { ...spec, homeDir, logsDir: path.join(homeDir, "logs") };
}

type SupervisorReply = { code?: number; stdout?: string; stderr?: string; execStart?: [string, string[]] };
type ExpectedCommand = [command: string, args: string[], result?: SupervisorReply];
function scriptedExec(t: TestContext, env: NodeJS.ProcessEnv, ...commands: ExpectedCommand[]): ExecFn {
  t.after(() => assert.deepEqual(commands, [], "all expected service commands ran"));
  let execStart: SupervisorReply["execStart"];
  return async (cmd, args, opts) => {
    if (cmd === "busctl") return execStartReply(execStart);
    const expected = commands.shift();
    assert.ok(expected, `unexpected command: ${cmd} ${args.join(" ")}`);
    assert.deepEqual([cmd, args, opts?.env], [expected[0], expected[1], env]);
    execStart = expected[2]?.execStart;
    return { code: 0, stdout: "", stderr: "", ...expected[2] };
  };
}

const nodeVersion = (node = spec.nodePath): ExpectedCommand => [node, ["-v"], { stdout: "v22.23.1\n" }];
const systemdShow = (name = unit) => ["--user", "show", name,
  "--property=LoadState,ActiveState,MainPID,FragmentPath,DropInPaths,WorkingDirectory"];
const unloadedUnit = { code: 4, stdout: "LoadState=not-found\nActiveState=inactive\nMainPID=0\n" };
function execStartReply(command: SupervisorReply["execStart"]) {
  assert.ok(command, "ExecStart queried only for a loaded unit");
  return { code: 0, stderr: "", stdout: JSON.stringify({ type: "a(sasasttttuii)", data: [[...command, [], 0, 0, 0, 0, 0, 0, 0]] }) };
}
// stop() checks the real OS after the scripted systemctl reply. This exceeds Linux and macOS PID ranges.
const exitedPid = 2_147_483_647;
function loadedUnit(file: string, config = spec.configPath, pid = exitedPid, dropIn = "", node = spec.nodePath):
  Required<Pick<SupervisorReply, "stdout" | "execStart">> {
  const args = [node, spec.entryPath, "--config", config];
  return { stdout: `LoadState=loaded\nActiveState=${pid ? "active" : "inactive"}\nMainPID=${pid}\nFragmentPath=${file}\n` +
    `ExecStart={ path=${node} ; argv[]=${args.join(" ")} ; ignore_errors=no ; pid=${pid} }\nDropInPaths=${dropIn}\n`,
    execStart: [node, args] };
}

test("CLI errors retain codes and details in a single JSON line", () => {
  const err = new CliError("BUSY", "Already running\nCheck status", EXIT.BUSY, { pid: 12 });
  assert.deepEqual(formatError(err, true), {
    text: '{"error":{"code":"BUSY","message":"Already running\\nCheck status","details":{"pid":12}}}', exitCode: 5,
  });
  assert.deepEqual(formatError(new Error("Failed"), false), { text: "Error: Failed", exitCode: 1 });
  assert.equal(formatError("Failed", true).text, '{"error":{"code":"ERROR","message":"Failed"}}');
});

test("PID lock contention exposes the daemon owner in the CLI busy envelope", () => {
  const result = formatError(new PidLockBusyError("/state/ooda.lock", 42, "Daemon already running"), true);
  assert.equal(result.exitCode, EXIT.BUSY);
  const { error } = JSON.parse(result.text);
  assert.equal(error.code, "DAEMON_BUSY");
  assert.deepEqual(error.details, { pid: 42, lockPath: "/state/ooda.lock" });
});

test("launchd plist matches the managed job contract and escapes XML", () => {
  assert.equal(renderLaunchdPlist({ ...spec, configPath: '/home/bek/"ooda".json' }), `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<!-- managed-by: ooda-harness -->
<plist version="1.0">
<dict>
  <key>Label</key><string>ai.unblocklabs.ooda-harness</string>
  <key>ProgramArguments</key>
  <array>
    <string>/usr/local/bin/node</string>
    <string>/opt/OODA Runtime/main.js</string>
    <string>--config</string>
    <string>/home/bek/&quot;ooda&quot;.json</string>
  </array>
  <key>WorkingDirectory</key><string>/home/bek/work &amp; &lt;test&gt; &apos;x&apos;</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>HOME</key><string>/home/bek</string>
    <key>PATH</key><string>/usr/local/bin:/usr/bin</string>
  </dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>ThrottleInterval</key><integer>5</integer>
  <key>ExitTimeOut</key><integer>21</integer>
  <key>StandardOutPath</key><string>/home/bek/.ooda/logs/ooda.stdout.log</string>
  <key>StandardErrorPath</key><string>/home/bek/.ooda/logs/ooda.stderr.log</string>
</dict>
</plist>
`);
  assert.match(renderLaunchdPlist({ ...spec, shutdownTimeoutMs: 0 }), /<key>ExitTimeOut<\/key><integer>0<\/integer>/);
});

test("systemd unit matches user-service syntax, including literal paths and optional display", () => {
  assert.equal(renderSystemdUnit({
    ...spec, configPath: "/home/bek/$user%/ooda.json", workingDir: "/home/bek/work space",
    pathEnv: '/bin:/with "quotes"', xvfbDisplay: ":99",
  }), `# managed-by: ooda-harness
[Unit]
Description=OODA Pi Harness Daemon
After=network-online.target

[Service]
Type=simple
ExecStart=:/usr/local/bin/node "/opt/OODA Runtime/main.js" --config "/home/bek/$user%%/ooda.json"
ExecReload=/bin/kill -HUP $MAINPID
WorkingDirectory=/home/bek/work space
Environment="PATH=/bin:/with \\"quotes\\""
Environment="DISPLAY=:99"
Restart=always
RestartSec=5
TimeoutStopSec=20001ms

[Install]
WantedBy=default.target
`);
  const unlimited = renderSystemdUnit({ ...spec, shutdownTimeoutMs: 0 });
  assert.match(unlimited, /^TimeoutStopSec=infinity$/m);
  assert.doesNotMatch(unlimited, /DISPLAY=|EnvironmentFile=/);
});

test("launchd lifecycle targets the GUI domain and restarts via graceful bootout", async (t) => {
  const home = tempDir(t);
  const plist = path.join(home, "Library", "LaunchAgents", label + ".plist");
  const domain = "gui/501";
  const target = `${domain}/${label}`;
  const env = { USER: "bek" };
  const missing = { code: 113, stderr: "Could not find service" };
  const pid = 2_147_483_647;
  const s = localSpec(home);
  const active = { stdout: `  path = ${plist}\n  state = running\n  pid = ${pid}\n  program = ${s.nodePath}\n  arguments = {\n    ${s.nodePath}\n    ${s.entryPath}\n    --config\n    ${s.configPath}\n  }\n  SECRET => not-for-status\n` };
  const svc = createServiceManager({ spec: s, platform: "darwin", env, exec: scriptedExec(t, env,
    nodeVersion(),
    ["launchctl", ["print", target], missing],
    ["launchctl", ["enable", target]],
    ["launchctl", ["bootstrap", domain, plist], { code: 5 }],
    ["launchctl", ["bootstrap", domain, plist], { code: 37 }],
    ["launchctl", ["bootstrap", domain, plist]],
    ["launchctl", ["print", target], active],
    nodeVersion(),
    ["launchctl", ["print", target], active],
    ["launchctl", ["print", target], active],
    ["launchctl", ["kickstart", target]],
    ["launchctl", ["print", target], active],
    ["launchctl", ["kill", "SIGHUP", target]],
    ["launchctl", ["print", target], active],
    ["launchctl", ["bootout", domain, plist]],
    ["launchctl", ["print", target], { code: 36 }],
    ["launchctl", ["print", target], missing],
    ["launchctl", ["print", target], missing],
    ["launchctl", ["bootstrap", domain, plist]],
    ["launchctl", ["print", target], active],
    ["launchctl", ["bootout", domain, plist]],
    ["launchctl", ["print", target], missing],
    ["launchctl", ["print", target], missing],
    ["launchctl", ["print", target], missing],
    ["launchctl", ["bootstrap", domain, plist]],
    ["launchctl", ["print", target], active],
    ["launchctl", ["bootout", domain, plist]],
    ["launchctl", ["print", target], missing],
  ) });
  const config = path.join(home, "ooda.json");
  fs.writeFileSync(config, "{}");
  assert.equal(svc.unitPath(), plist);
  assert.deepEqual(await svc.install(), { installed: true, unitPath: plist, started: true });
  assert.equal(fs.readFileSync(plist, "utf8"), svc.render());
  assert.ok(fs.statSync(path.join(home, "logs")).isDirectory());
  assert.deepEqual(await svc.status(), {
    platform: "darwin", installed: true, owned: true, loaded: true, running: true, pid, unitPath: plist,
  });
  assert.equal((await svc.install()).started, true);
  await svc.start();
  await svc.reloadSignal();
  await svc.stop({ currentPid: pid });
  await svc.start();
  await svc.stop();
  assert.deepEqual(await svc.status(), {
    platform: "darwin", installed: true, owned: true, loaded: false, running: false, pid: null, unitPath: plist,
  });
  await svc.start();
  assert.deepEqual(await svc.uninstall(), { uninstalled: true, unitPath: plist });
  assert.equal(await fs.promises.readFile(config, "utf8"), "{}");
  assert.equal(fs.existsSync(plist), false);
});

test("launchd stop waits for the old process even after the job unloads", { timeout: 5_000 }, async (t) => {
  const child = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"]);
  const exited = once(child, "exit");
  t.after(async () => { child.kill(); await exited; });
  await once(child, "spawn");
  let unloaded = false;
  const stopSpec = localSpec(tempDir(t));
  const svc = createServiceManager({
    spec: stopSpec, platform: "darwin", exec: async (_cmd, [verb]) => {
      if (verb === "bootout") {
        unloaded = true;
        return { stdout: "", stderr: "", code: 0 };
      }
      return unloaded
        ? { stdout: "", stderr: "", code: 113 }
        : { stdout: `pid = ${child.pid}\nprogram = ${stopSpec.nodePath}\narguments = {\n  ${stopSpec.nodePath}\n  ${stopSpec.entryPath}\n  --config\n  ${stopSpec.configPath}\n}\n`, stderr: "", code: 0 };
    },
  });
  fs.mkdirSync(path.dirname(svc.unitPath()), { recursive: true });
  fs.writeFileSync(svc.unitPath(), svc.render());
  await assert.rejects(svc.stop({ waitMs: 40 }), { code: "SERVICE_STOP_TIMEOUT" });
  assert.equal(child.exitCode, null);
  child.kill();
  await svc.stop({ currentPid: child.pid, waitMs: 2_000 });
  await exited;
});

test("a timed-out supervisor probe kills its child even if it ignores SIGTERM", { timeout: 5_000 }, async (t) => {
  const home = tempDir(t);
  const pidFile = path.join(home, "probe.pid");
  const probe = path.join(home, "launchctl");
  fs.writeFileSync(probe, `#!${process.execPath}
process.on("SIGTERM", () => {});
require("node:fs").writeFileSync(${JSON.stringify(pidFile)}, String(process.pid));
setTimeout(() => {}, 4000);`, { mode: 0o700 });
  const svc = createServiceManager({ platform: "darwin", spec: localSpec(home), env: { PATH: home } });
  fs.mkdirSync(path.dirname(svc.unitPath()), { recursive: true });
  fs.writeFileSync(svc.unitPath(), svc.render());
  const pid = () => fs.existsSync(pidFile) ? Number(fs.readFileSync(pidFile, "utf8")) : 0;
  t.after(() => { if (pidIsLive(pid())) process.kill(pid(), "SIGKILL"); });
  await assert.rejects(Promise.race([svc.stop({ waitMs: 750 }), delay(2_000, undefined, { ref: false }).then(() => {
    throw new Error("probe timeout did not settle");
  })]), { code: "SERVICE_STOP_TIMEOUT" });
  assert.ok(pid() > 0, "the probe process actually ran");
  for (let i = 0; i < 20 && pidIsLive(pid()); i++) await delay(10);
  assert.equal(pidIsLive(pid()), false);
});

test("launchd rejects loaded foreign argv before reporting ownership or signaling", async (t) => {
  const home = tempDir(t);
  const s = localSpec(home);
  const foreignPrint = {
    stdout: `\tstate = running\n\tpid = 4242\n\tprogram = /usr/bin/other\n\targuments = {\n\t\t/usr/bin/other\n\t\t--config\n\t\t${s.configPath}\n\t}\n`,
    stderr: "", code: 0,
  };
  const calls: string[] = [];
  const svc = createServiceManager({
    spec: s, platform: "darwin", exec: async (_cmd, args) => {
      calls.push(args[0]);
      if (args[0] === "print") return foreignPrint;
      throw new Error(`unexpected launchctl ${args.join(" ")}`);
    },
  });
  fs.mkdirSync(path.dirname(svc.unitPath()), { recursive: true });
  fs.writeFileSync(svc.unitPath(), svc.render());
  const st = await svc.status();
  assert.equal(st.owned, false);
  await assert.rejects(svc.reloadSignal(), { code: "FOREIGN_SERVICE" });
  await assert.rejects(svc.stop(), { code: "FOREIGN_SERVICE" });
  await assert.rejects(svc.start(), { code: "FOREIGN_SERVICE" });
  assert.deepEqual(calls, ["print", "print", "print", "print"]);
  const unverified = createServiceManager({
    spec: s, platform: "darwin", exec: async (_cmd, args) => {
      if (args[0] === "print") return { stdout: "", stderr: "", code: 36 };
      throw new Error(`unexpected launchctl ${args.join(" ")}`);
    },
  });
  assert.equal((await unverified.status()).owned, false);
  await assert.rejects(unverified.reloadSignal(), { code: "FOREIGN_SERVICE" });
  await assert.rejects(unverified.stop(), { code: "FOREIGN_SERVICE" });
});

test("systemd lifecycle reloads units and warns when lingering is disabled", async (t) => {
  const home = tempDir(t);
  const env = { USER: "bek", XDG_CONFIG_HOME: path.join(home, "xdg") };
  const unitPath = path.join(env.XDG_CONFIG_HOME, "systemd", "user", unit);
  const login: ExpectedCommand = ["loginctl", ["show-user", "bek", "-p", "Linger"], { stdout: "Linger=no\n" }];
  const active = loadedUnit(unitPath);
  const show = systemdShow();
  const svc = createServiceManager({ spec: localSpec(home), platform: "linux", env, exec: scriptedExec(t, env,
    nodeVersion(), ["systemctl", show, unloadedUnit], ["systemctl", ["--user", "is-enabled", unit]],
    ["systemctl", ["--user", "daemon-reload"]],
    ["systemctl", show, loadedUnit(unitPath, spec.configPath, 0)],
    ["systemctl", ["--user", "enable", unit]], ["systemctl", ["--user", "start", unit]], login,
    ["systemctl", show, active], login,
    nodeVersion(), ["systemctl", show, active], ["systemctl", ["--user", "is-enabled", unit], { code: 1, stdout: "disabled" }],
    ["systemctl", ["--user", "enable", unit]], login,
    ["systemctl", show, active],
    ["systemctl", ["--user", "start", unit]],
    ["systemctl", show, active],
    ["systemctl", ["--user", "reload", unit]],
    ["systemctl", show, active],
    ["systemctl", ["--user", "stop", unit]],
    ["systemctl", show, loadedUnit(unitPath, spec.configPath, 0)],
    ["systemctl", show, active],
    ["systemctl", ["--user", "disable", "--now", unit]],
    ["systemctl", ["--user", "daemon-reload"]],
    ["systemctl", show, unloadedUnit], login,
  ) });
  const receipt = await svc.install();
  assert.equal(receipt.unitPath, unitPath);
  assert.equal(receipt.installed, true);
  assert.equal(receipt.started, true);
  assert.match(receipt.lingerWarning ?? "", /loginctl enable-linger/);
  assert.deepEqual(await svc.status(), {
    platform: "linux", installed: true, owned: true, loaded: true, running: true, pid: exitedPid, lingerEnabled: false,
    unitPath,
  });
  assert.equal((await svc.install()).started, true);
  await svc.start();
  await svc.reloadSignal();
  await svc.stop();
  assert.deepEqual(await svc.uninstall(), { uninstalled: true, unitPath });
  assert.equal(fs.existsSync(unitPath), false);
  const after = await svc.status();
  assert.deepEqual([after.installed, after.loaded, after.running, after.pid], [false, false, false, null]);
});

test("install protects foreign units, permits explicit replacement and does not start when requested", async (t) => {
  for (const platform of ["darwin", "linux"] as const) {
    const env = { USER: "bek" };
    const home = tempDir(t);
    const loaded = loadedUnit(path.join(home, ".config", "systemd", "user", unit), spec.configPath, 0);
    const exec = platform === "darwin" ? scriptedExec(t, env,
      nodeVersion(),
      ["launchctl", ["print", `gui/501/${label}`], { code: 113 }],
      ["launchctl", ["enable", `gui/501/${label}`]],
      nodeVersion(),
      ["launchctl", ["print", `gui/501/${label}`], { code: 113 }],
      ["launchctl", ["enable", `gui/501/${label}`]],
    ) : scriptedExec(t, env,
      nodeVersion(), ["systemctl", systemdShow(), unloadedUnit], ["systemctl", ["--user", "is-enabled", unit]],
      ["systemctl", ["--user", "daemon-reload"]],
      ["systemctl", systemdShow(), loaded],
      ["systemctl", ["--user", "enable", unit]],
      ["loginctl", ["show-user", "bek", "-p", "Linger"], { stdout: "Linger=yes\n" }],
      nodeVersion(), ["systemctl", systemdShow(), loaded], ["systemctl", ["--user", "is-enabled", unit]],
      ["systemctl", ["--user", "daemon-reload"]],
      ["systemctl", systemdShow(), loaded],
      ["systemctl", ["--user", "enable", unit]],
      ["loginctl", ["show-user", "bek", "-p", "Linger"], { stdout: "Linger=yes\n" }],
    );
    const svc = createServiceManager({ platform, spec: localSpec(home), env, exec });
    const unitFile = svc.unitPath();
    fs.mkdirSync(path.dirname(unitFile), { recursive: true });
    const otherConfig = { ...localSpec(path.dirname(unitFile)), configPath: "/another/home/ooda.json" };
    const foreign = platform === "darwin" ? renderLaunchdPlist(otherConfig) : renderSystemdUnit(otherConfig);
    fs.writeFileSync(unitFile, foreign);
    const refused = { code: "SERVICE_OWNERSHIP_CONFLICT", exitCode: EXIT.BUSY };
    await assert.rejects(svc.install(), refused);
    for (const invoke of [svc.start, svc.stop, svc.reloadSignal, svc.uninstall]) {
      await assert.rejects(invoke(), refused);
    }
    assert.equal(fs.readFileSync(unitFile, "utf8"), foreign);
    const wrongLauncher = { ...localSpec(home), entryPath: "/opt/other/main.js" };
    fs.writeFileSync(unitFile, platform === "darwin" ? renderLaunchdPlist(wrongLauncher) : renderSystemdUnit(wrongLauncher));
    await assert.rejects(svc.stop(), { code: "FOREIGN_SERVICE", exitCode: EXIT.BUSY });
    const unmarked = svc.render().split("\n").filter((line) => !line.includes("managed-by:")).join("\n");
    fs.writeFileSync(unitFile, unmarked);
    await assert.rejects(svc.install(), { code: "FOREIGN_SERVICE", exitCode: EXIT.BUSY });
    await assert.rejects(svc.uninstall(), { code: "FOREIGN_SERVICE", exitCode: EXIT.BUSY });
    const replaced = await svc.install({ replace: true, start: false });
    assert.equal(replaced.started, false);
    assert.equal(replaced.lingerWarning, undefined);
    assert.equal((await svc.install({ start: false })).installed, true);
  }
});

test("launchd reinstall gives the old job its stop margin and restores it on activation failure", async (t) => {
  const spec = { ...localSpec(tempDir(t)), shutdownTimeoutMs: 100 };
  const prior = renderLaunchdPlist({ ...spec, nodePath: "/prior/node" });
  let loaded = true;
  let bootstraps = 0;
  let unitPath: string;
  const svc = createServiceManager({ platform: "darwin", spec, exec: async (_cmd, [verb], opts) => {
    if (verb === "-v") return { code: 0, stdout: "v22.23.1", stderr: "" };
    if (verb === "print") return loaded
      ? { code: 0, stdout: `state = running\nprogram = /prior/node\narguments = {\n  /prior/node\n  ${spec.entryPath}\n  --config\n  ${spec.configPath}\n}\n`, stderr: "" }
      : { code: 113, stdout: "", stderr: "" };
    if (verb === "bootout") {
      assert.equal(fs.readFileSync(unitPath, "utf8"), prior);
      assert.ok((opts?.timeout ?? 0) > 7_000, "ExitTimeOut is 6s; the CLI should add 2s");
      loaded = false;
    }
    if (verb === "bootstrap") {
      if (++bootstraps === 1) return { code: 7, stdout: "", stderr: "activation failed" };
      assert.equal(fs.readFileSync(unitPath, "utf8"), prior);
      loaded = true;
    }
    return { code: 0, stdout: "", stderr: "" };
  } });
  unitPath = svc.unitPath();
  fs.mkdirSync(path.dirname(unitPath), { recursive: true });
  fs.writeFileSync(unitPath, prior);
  await assert.rejects(svc.install(), { code: "SERVICE_COMMAND_FAILED", message: /activation failed/ });
  assert.equal(fs.readFileSync(unitPath, "utf8"), prior);
  assert.equal(bootstraps, 2);
});

test("launchd --no-start unloads the stale job before replacing its environment", async (t) => {
  const spec = localSpec(tempDir(t));
  const old = renderLaunchdPlist({ ...spec, pathEnv: "/old/bin" });
  let loaded = true;
  let refuseStop = true;
  let failPoll = false;
  let restored = false;
  const svc = createServiceManager({ platform: "darwin", spec, exec: async (_cmd, [verb]) => {
    if (verb === "-v") return { code: 0, stdout: "v22.23.1", stderr: "" };
    if (verb === "print") {
      if (!loaded && failPoll) { failPoll = false; return { code: 7, stdout: "", stderr: "" }; }
      return loaded
        ? { code: 0, stdout: `state = running\npid = 2147483647\narguments = {\n  ${spec.nodePath}\n  ${spec.entryPath}\n  --config\n  ${spec.configPath}\n}\n`, stderr: "" }
        : { code: 113, stdout: "", stderr: "" };
    }
    if (verb === "bootout") {
      assert.equal(fs.readFileSync(svc.unitPath(), "utf8"), old);
      if (refuseStop) return { code: 7, stdout: "", stderr: "bootout refused" };
      loaded = false;
    } else if (verb === "bootstrap") {
      assert.equal(fs.readFileSync(svc.unitPath(), "utf8"), old);
      loaded = restored = true;
    } else assert.equal(verb, "enable");
    return { code: 0, stdout: "", stderr: "" };
  } });
  fs.mkdirSync(path.dirname(svc.unitPath()), { recursive: true });
  fs.writeFileSync(svc.unitPath(), old);
  await assert.rejects(svc.install({ start: false }), { message: /bootout refused/ });
  assert.equal(fs.readFileSync(svc.unitPath(), "utf8"), old);
  assert.equal((await svc.status()).owned, true);
  refuseStop = false;
  failPoll = true;
  await assert.rejects(svc.install({ start: false }), { message: /launchctl print: exit 7/ });
  assert.ok(restored, "the accepted bootout must be rolled back despite the failed unload probe");
  assert.equal((await svc.install({ start: false })).started, false);
  assert.equal(fs.readFileSync(svc.unitPath(), "utf8"), svc.render());
  const { owned, running, loaded: jobLoaded } = await svc.status();
  assert.deepEqual({ owned, running, jobLoaded }, { owned: true, running: false, jobLoaded: false });
});

for (const mode of ["timed out", "failed reply", "old PID still live", "restore not loaded"] as const) {
  test(`launchd install verifies rollback after an uncertain bootout: ${mode}`, async (t) => {
    const spec = localSpec(tempDir(t));
    const old = renderLaunchdPlist({ ...spec, nodePath: "/old/node" });
    const oldPid = mode === "old PID still live" ? process.pid : 2_147_483_647;
    let loaded = true;
    const exec: ExecFn = async (_cmd, [verb]) => {
      if (verb === "-v") return { code: 0, stdout: "v22.23.1", stderr: "" };
      if (verb === "print") return loaded
        ? { code: 0, stdout: `pid = ${oldPid}\narguments = {\n  /old/node\n  ${spec.entryPath}\n  --config\n  ${spec.configPath}\n}\n`, stderr: "" }
        : { code: 113, stdout: "", stderr: "" };
      if (verb === "bootout") {
        loaded = false;
        if (mode === "failed reply") return { code: 7, stdout: "", stderr: "launchd connection failed" };
        throw Object.assign(new Error("timed out"), { killed: true, code: "ETIMEDOUT" });
      }
      assert.equal(verb, "bootstrap");
      assert.notEqual(mode, "old PID still live", "never bootstrap beside the old process");
      assert.equal(fs.readFileSync(svc.unitPath(), "utf8"), old);
      loaded = mode !== "restore not loaded";
      return { code: 0, stdout: "", stderr: "" };
    };
    const svc = createServiceManager({ platform: "darwin", spec, exec });
    fs.mkdirSync(path.dirname(svc.unitPath()), { recursive: true });
    fs.writeFileSync(svc.unitPath(), old);
    const code = mode === "timed out" ? "SERVICE_STOP_TIMEOUT" : mode === "failed reply" ? "SERVICE_COMMAND_FAILED"
      : "SERVICE_ROLLBACK_FAILED";
    await assert.rejects(svc.install({ start: false }), { code });
    assert.equal(fs.readFileSync(svc.unitPath(), "utf8"), old);
    const restored = await svc.status();
    assert.equal(restored.loaded && restored.owned, mode === "timed out" || mode === "failed reply");
  });
}

test("systemd installs custom labels independently and restarts an active changed unit", async (t) => {
  const home = tempDir(t);
  const custom = { ...localSpec(home), label: "ai.example.ooda", nodePath: "/new/node" };
  const unit = "ai.example.ooda.service";
  const env = { USER: "bek" };
  const file = path.join(home, ".config", "systemd", "user", unit);
  const active = loadedUnit(file, spec.configPath, 2_147_483_647, "", custom.nodePath);
  const svc = createServiceManager({ platform: "linux", spec: custom, env, exec: scriptedExec(t, env,
    nodeVersion(custom.nodePath), ["systemctl", systemdShow(unit), loadedUnit(file, spec.configPath, 2_147_483_647, "", "/old/node")],
    ["systemctl", ["--user", "is-enabled", unit]],
    ["systemctl", ["--user", "daemon-reload"]],
    ["systemctl", systemdShow(unit), active],
    ["systemctl", ["--user", "enable", unit]],
    ["systemctl", ["--user", "restart", unit]],
    ["loginctl", ["show-user", "bek", "-p", "Linger"], { stdout: "Linger=yes\n" }],
  ) });
  assert.equal(path.basename(svc.unitPath()), unit);
  fs.mkdirSync(path.dirname(svc.unitPath()), { recursive: true });
  fs.writeFileSync(svc.unitPath(), renderSystemdUnit({ ...custom, nodePath: "/old/node" }));
  await svc.install();
  assert.match(fs.readFileSync(svc.unitPath(), "utf8"), /ExecStart=\/new\/node /);
});

test("systemd --no-start stops the active job before replacing its environment", async (t) => {
  const home = tempDir(t);
  const replacement = localSpec(home);
  const env = { USER: "bek" };
  const file = path.join(home, ".config", "systemd", "user", unit);
  const prior = renderSystemdUnit({ ...replacement, pathEnv: "/old/bin" });
  const active = loadedUnit(file, spec.configPath, 2_147_483_647);
  const inactive = loadedUnit(file, spec.configPath, 0);
  const exec = scriptedExec(t, env, nodeVersion(), ["systemctl", systemdShow(), active],
    ["systemctl", ["--user", "is-enabled", unit], { stdout: "enabled" }],
    ["systemctl", systemdShow(), active], ["systemctl", ["--user", "stop", unit]], ["systemctl", systemdShow(), inactive],
    ["systemctl", ["--user", "daemon-reload"]], ["systemctl", systemdShow(), inactive],
    ["systemctl", ["--user", "enable", unit]], ["loginctl", ["show-user", "bek", "-p", "Linger"]]);
  const svc = createServiceManager({ spec: replacement, platform: "linux", env, exec: (cmd, args, opts) => {
    if (cmd === "systemctl" && args[1] === "stop") assert.equal(fs.readFileSync(file, "utf8"), prior);
    return exec(cmd, args, opts);
  } });
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, prior);
  assert.equal((await svc.install({ start: false })).started, false);
  assert.equal(fs.readFileSync(file, "utf8"), svc.render());
});

test("systemd refuses drop-ins that change the executable or argv, even with an identical flattened command", async (t) => {
  const calls: string[] = [];
  const args = [spec.nodePath, spec.entryPath, "--config", spec.configPath];
  let command: SupervisorReply["execStart"] = [spec.nodePath, args];
  const svc = createServiceManager({ spec: localSpec(tempDir(t)), platform: "linux", env: { USER: "bek" }, exec: async (cmd, args) => {
    if (cmd === "busctl") return execStartReply(command);
    const verb = args[1];
    calls.push(verb);
    if (cmd === "systemctl" && verb === "show") return { code: 0, stderr: "", ...loadedUnit(svc.unitPath(),
      spec.configPath, 2_147_483_647, svc.unitPath() + ".d/override.conf") };
    if (args[0] === "-v") return { code: 0, stderr: "", stdout: "v22.23.1" };
    return { code: 0, stdout: "", stderr: "" };
  } });
  fs.mkdirSync(path.dirname(svc.unitPath()), { recursive: true });
  fs.writeFileSync(svc.unitPath(), svc.render());
  assert.equal((await svc.status()).owned, true);
  for (const replacement of [
    ["/usr/bin/other", args],
    ["/usr/bin/other", ["/usr/bin/other", "--config", spec.configPath]],
    [spec.nodePath, [spec.nodePath, "/opt/OODA", "Runtime/main.js", "--config", spec.configPath]],
    [spec.nodePath, [spec.nodePath, spec.entryPath, "--config", "/another home/ooda.json"]],
  ] satisfies NonNullable<SupervisorReply["execStart"]>[]) {
    command = replacement;
    assert.equal((await svc.status()).owned, false);
    for (const act of [svc.stop, svc.reloadSignal, () => svc.install({ replace: true })]) {
      await assert.rejects(act(), { code: "SERVICE_OWNERSHIP_CONFLICT" });
    }
  }
  assert.ok(!calls.some((verb) => ["stop", "restart", "reload", "daemon-reload", "enable"].includes(verb)));
  assert.equal(fs.readFileSync(svc.unitPath(), "utf8"), svc.render());
});

test("systemd replacement verifies Node and reports whether it restored the prior unit", async (t) => {
  for (const mode of ["local unit", "vendor unit", "failed restoration", "candidate stop refused", "candidate survived"] as const) await t.test(mode, async (t) => {
    const vendor = mode === "vendor unit";
    const failed = mode === "failed restoration";
    const replacement = localSpec(tempDir(t));
    const prior = renderSystemdUnit({ ...replacement, nodePath: "/old/node" });
    let nodeVersion = vendor ? "v22.19.0" : "v22.13.0";
    let enabled = false;
    let pid = 2_147_483_647;
    let reloads = 0;
    const svc = createServiceManager({ spec: replacement, platform: "linux", env: { USER: "bek" }, exec: async (cmd, args) => {
      const result = (stdout = "", code = 0) => ({ stdout, code, stderr: "" });
      const installed = reloads > 0 && fs.existsSync(svc.unitPath());
      const loaded = loadedUnit(vendor && !installed ? "/usr/lib/systemd/user/" + unit : svc.unitPath(),
        replacement.configPath, pid, "", installed ? replacement.nodePath : "/old/node");
      if (cmd === "busctl") return execStartReply(loaded.execStart);
      if (args[0] === "-v") return result(nodeVersion);
      switch (args[1]) {
        case "show": return { ...result(), ...loaded, stdout: loaded.stdout + "WorkingDirectory=/old/cwd\n" };
        case "daemon-reload": reloads++; break;
        case "is-enabled": return enabled ? result("enabled") : result("disabled", 1);
        case "enable": enabled = true; break;
        case "disable": enabled = false; break;
        case "restart": pid = mode === "candidate survived" ? process.pid : 5555; break;
        case "stop":
          if (mode === "candidate stop refused") return { code: 1, stdout: "", stderr: "candidate stop refused" };
          pid = 0;
          break;
        case "start":
          assert.equal(reloads, 2, "restored unit was reloaded before starting");
          if (failed) return { code: 1, stdout: "", stderr: "old daemon failed to start" };
          pid = 4322;
          break;
      }
      return result();
    } });
    const disk = () => fs.existsSync(svc.unitPath()) ? fs.readFileSync(svc.unitPath(), "utf8") : null;
    fs.mkdirSync(path.dirname(svc.unitPath()), { recursive: true });
    if (!vendor) {
      fs.writeFileSync(svc.unitPath(), prior);
      await assert.rejects(svc.install({ replace: true }), { code: "INVALID_NODE" });
      assert.equal(pid, 2_147_483_647);
      assert.equal(enabled, false);
      assert.equal(disk(), prior);
    } else assert.equal(await svc.workingDirectory?.(), "/old/cwd");
    nodeVersion = "v22.19.0";
    await assert.rejects(svc.install({ replace: true, async verifyStarted(previousPid) {
      assert.equal(previousPid, 2_147_483_647);
      assert.equal(pid, mode === "candidate survived" ? process.pid : 5555);
      assert.equal(enabled, true);
      assert.equal(disk(), svc.render());
      throw new CliError("HEALTH_TIMEOUT", "Daemon did not come up healthy");
    } }), mode === "candidate stop refused"
      ? { code: "SERVICE_ROLLBACK_FAILED", message: /did not come up healthy.*candidate stop refused/ }
      : mode === "candidate survived" ? { code: "SERVICE_ROLLBACK_FAILED", message: /Could not verify .* exited/ } : failed
      ? { code: "SERVICE_ROLLBACK_FAILED", message: /did not come up healthy.*old daemon failed to start/ }
      : { code: "HEALTH_TIMEOUT" });
    assert.equal(disk(), vendor ? null : prior);
    assert.equal(enabled, false);
    assert.equal(pid, mode === "candidate stop refused" ? 5555 : failed || mode === "candidate survived" ? 0 : 4322);
  });
});

test("service status surfaces manager errors instead of declaring the daemon stopped", async (t) => {
  const env = { USER: "bek" };
  const svc = createServiceManager({
    spec: localSpec(tempDir(t)), platform: "linux", env, exec: scriptedExec(t, env,
      ["systemctl", systemdShow(),
        { code: 1, stderr: "Failed to connect to bus" }],
    ),
  });
  await assert.rejects(svc.status(), { code: "SERVICE_COMMAND_FAILED", message: /Failed to connect to bus/ });
});

test("config paths create plain branches and target the correct array item", () => {
  const config = { plugins: [{ id: "another", enabled: true }, { id: "ooda-slack", enabled: true }] };
  assert.deepEqual(parsePath("plugins[ooda-slack].config.requireMention"),
    ["plugins", { matchKey: "id", matchValue: "ooda-slack" }, "config", "requireMention"]);
  assert.deepEqual(parsePath("plugins[0].enabled"), ["plugins", 0, "enabled"]);
  setAtPath(config, "plugins[ooda-slack].config.requireMention", true);
  setAtPath(config, "plugins[0].enabled", false);
  setAtPath(config, "runtime.streamIdleTimeoutSec", 120);
  setAtPath(config, "subagents.profiles.orchestrator.model", "gpt-6.2-sol");
  assert.deepEqual(config, {
    plugins: [{ id: "another", enabled: false }, { id: "ooda-slack", enabled: true, config: { requireMention: true } }],
    runtime: { streamIdleTimeoutSec: 120 }, subagents: { profiles: { orchestrator: { model: "gpt-6.2-sol" } } },
  });
  assert.equal(getAtPath(config, "plugins[ooda-slack].config.requireMention"), true);
  assert.equal(getAtPath(config, "plugins[0].enabled"), false);
  assert.equal(unsetAtPath(config, "plugins[ooda-slack].config.requireMention"), true);
  assert.equal(unsetAtPath(config, "plugins[ooda-slack].config.requireMention"), false);
  assert.equal(unsetAtPath(config, "plugins[0]"), true);
  assert.equal(getAtPath(config, "plugins[0].id"), "ooda-slack");
});

test("config paths reject malformed and unsafe traversal without mutating data", () => {
  const config = { plugins: [{ id: "ooda-slack" }], runtime: null };
  for (const expr of ["", ".runtime", "a..b", "a[0]x", "a[]", "a.", "a[4294967295]",
    "__proto__.polluted", "runtime.constructor.prototype.polluted", "plugins[0].prototype.polluted"]) {
    assert.throws(() => setAtPath(config, expr, true), { code: "INVALID_CONFIG_PATH", exitCode: EXIT.USAGE });
  }
  for (const expr of ["plugins[other].enabled", "missing[other].enabled", "plugins[100].enabled", "runtime.model"]) {
    assert.throws(() => setAtPath(config, expr, true), { code: "CONFIG_PATH_NOT_FOUND" });
  }
  assert.equal(getAtPath(config, "toString"), undefined);
  assert.deepEqual(config, { plugins: [{ id: "ooda-slack" }], runtime: null });
  assert.equal(Object.hasOwn(Object.prototype, "polluted"), false);
});

test("CLI values preserve text and decode valid JSON literals", () => {
  for (const [raw, value] of [
    ["bar", "bar"], ["gpt-6.2-sol", "gpt-6.2-sol"], ["120", 120], ["true", true], ["false", false], ["null", null],
    ['"120"', "120"], ['[1,"two"]', [1, "two"]], ['{"models":true}', { models: true }], ["01", "01"],
  ] as const) assert.deepEqual(parseCliValue(raw), value);
});

test("config set preserves authored placeholders, private mode, and original backup bytes", async (t) => {
  const dir = tempDir(t);
  const file = path.join(dir, "ooda.json");
  const original = '{"agent":{"stateDir":"state"},"api":{"socketPath":null,"token":"${OODA_API_TOKEN}"}}\n';
  fs.writeFileSync(file, original, { mode: 0o600 });
  const output = t.mock.method(console, "log", (_message: string) => {});
  assert.equal(await configCommand(["set", "api.enabled", "false"], { configPath: file, json: true }), EXIT.OK);
  const { backup } = JSON.parse(output.mock.calls[0].arguments[0]) as { backup: string };
  assert.equal(fs.readFileSync(backup, "utf8"), original);
  assert.deepEqual(JSON.parse(fs.readFileSync(file, "utf8")), {
    agent: { stateDir: "state" }, api: { socketPath: null, token: "${OODA_API_TOKEN}", enabled: false },
  });
  for (const entry of [file, backup]) assert.equal(fs.statSync(entry).mode & 0o777, 0o600);
  assert.notEqual(fs.statSync(file).ino, fs.statSync(backup).ino);
  assert.deepEqual(fs.readdirSync(dir).sort(), ["ooda.json", path.basename(backup), "releases"]);
});

test("config set leaves the config intact and removes the staged write when backup publication fails", async (t) => {
  const dir = tempDir(t);
  const file = path.join(dir, "ooda.json");
  const original = '{"agent":{"stateDir":"state"},"api":{"socketPath":null}}\n';
  fs.writeFileSync(file, original);
  const rename = fs.renameSync;
  t.mock.method(fs, "renameSync", (source: fs.PathLike, target: fs.PathLike) => {
    if (String(target).startsWith(`${file}.bak-`)) throw Object.assign(new Error("backup destination unavailable"), { code: "ENOENT" });
    rename(source, target);
  });
  await assert.rejects(configCommand(["set", "api.enabled", "false"], { configPath: file, json: true }),
    { code: "ENOENT", message: "backup destination unavailable" });
  assert.equal(fs.readFileSync(file, "utf8"), original);
  assert.deepEqual(fs.readdirSync(dir).sort(), ["ooda.json", "releases"]);
});

test("log tails handle missing files, UTF-8, empty lines, and daemon-independent managed logs", async (t) => {
  const logsDir = tempDir(t);
  const out = path.join(logsDir, "ooda.stdout.log");
  const err = path.join(logsDir, "ooda.stderr.log");
  const legacy = path.join(logsDir, "oodad.log");
  fs.writeFileSync(out, "old\r\n\r\nlog 🪵\r\n");
  fs.writeFileSync(legacy, "legacy");
  const expected = [{ stream: "ooda.stdout.log", line: "" }, { stream: "ooda.stdout.log", line: "log 🪵" },
    { stream: "oodad.log", line: "legacy" }];
  assert.deepEqual(await readLogs({ platform: "darwin", logsDir, lines: 2 }), expected);
  assert.deepEqual(readTailLines([out, err, legacy], 0), []);
  fs.writeFileSync(err, "older\n" + "🪵".repeat(40_000) + "\nfinal");
  assert.deepEqual(readTailLines([err], 2).map(({ line }) => line), ["🪵".repeat(40_000), "final"]);
});

test("log rotation is disabled at zero and only moves oversized existing files", (t) => {
  const file = path.join(tempDir(t), "oodad.log");
  assert.equal(rotateLogIfNeeded(file, 4), false);
  fs.writeFileSync(file, "01234");
  assert.equal(rotateLogIfNeeded(file, 0), false);
  assert.equal(rotateLogIfNeeded(file, 5), false);
  assert.equal(rotateLogIfNeeded(file, 4), true);
  assert.equal(fs.existsSync(file), false);
  assert.equal(fs.readFileSync(file + ".1", "utf8"), "01234");
});

test("file following emits the initial tail, joins partial writes and follows a replaced log until aborted", { timeout: 5_000 }, async (t) => {
  const file = path.join(tempDir(t), "ooda.stdout.log");
  fs.writeFileSync(file, "older\ninitial\n");
  const controller = new AbortController();
  t.after(() => controller.abort());
  const entries: LogEntry[] = [];
  await followLogFiles([file], { lines: 1, signal: controller.signal, onLine(entry) {
    entries.push(entry);
    if (entry.line === "initial") {
      // Initial delivery is synchronous; schedule writes after the initial snapshot.
      setImmediate(() => {
        fs.appendFileSync(file, "app");
        setImmediate(() => fs.appendFileSync(file, "ended\n"));
      });
    } else if (entry.line === "appended") {
      fs.appendFileSync(file, "shutdown\n");
      fs.renameSync(file, file + ".1");
      fs.writeFileSync(file, "replacement\nignored after abort\n");
    } else if (entry.line === "replacement") controller.abort();
  } });
  assert.deepEqual(entries.map(({ line }) => line), ["initial", "appended", "shutdown", "replacement"]);
});

test("Linux log reader runs journalctl for the user unit and cancels its follow process", { timeout: 5_000 }, async (t) => {
  const dir = tempDir(t);
  fs.writeFileSync(path.join(dir, "journalctl"), `#!/bin/sh
printf '%s\\n' "$*"
case "$*" in
  *--follow) exec /bin/sleep 30 ;;
esac
`, { mode: 0o700 });
  const env = { PATH: dir };
  assert.deepEqual(await readLogs({ platform: "linux", env, lines: 2 }), [
    { stream: "journal", line: "--user -u ooda-harness.service -o cat --no-pager -n 2" },
  ]);
  const controller = new AbortController();
  t.after(() => controller.abort());
  const entries: LogEntry[] = [];
  await followLogs({ platform: "linux", env, lines: 0, signal: controller.signal, onLine(entry) {
    entries.push(entry);
    controller.abort();
  } });
  assert.deepEqual(entries, [{ stream: "journal", line: "--user -u ooda-harness.service -o cat --no-pager -n 0 --follow" }]);
});

test("Unix IPC sends JSON, exposes HTTP status and errors, and maps a missing daemon", { timeout: 5_000 }, async (t) => {
  const dir = tempDir(t, "/tmp");
  const socket = path.join(dir, "test.sock");
  const server = http.createServer(async (req, res) => {
    if (req.url === "/v1") {
      req.setEncoding("utf8");
      let request = "";
      for await (const chunk of req) request += chunk;
      res.end(JSON.stringify({ method: req.method, request, type: req.headers["content-type"] }));
    } else if (req.url === "/error") {
      res.writeHead(422).end('{"error":"Invalid config"}');
    } else if (req.url === "/internal") {
      res.writeHead(500).end('{"error":{"message":"Reload failed"}}');
    } else if (req.url === "/status") {
      res.writeHead(503).end("not ready");
    } else if (req.url === "/reset") {
      res.destroy();
    }
  });
  const listening = once(server, "listening");
  server.listen(socket);
  t.after(async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });
  await listening;
  assert.deepEqual(await ipcJson(socket, "POST", "/v1", { input: "🪵" }), {
    method: "POST", request: '{"input":"🪵"}', type: "application/json",
  });
  assert.deepEqual(await ipcRequest(socket, "GET", "/error"), { status: 422, body: { error: "Invalid config" } });
  await assert.rejects(ipcJson(socket, "GET", "/error"), { code: "HTTP_422", message: "Invalid config" });
  await assert.rejects(ipcJson(socket, "GET", "/internal"), { code: "HTTP_500", message: "Reload failed" });
  assert.equal(await isDaemonReachable(socket), true);
  const absent = path.join(dir, "missing.sock");
  for (const [socketPath, endpoint] of [[absent, "/status"], [socket, "/reset"]]) {
    await assert.rejects(ipcRequest(socketPath, "GET", endpoint), { code: "DAEMON_UNREACHABLE", exitCode: EXIT.UNREACHABLE });
  }
  assert.equal(await isDaemonReachable(absent), false);
  assert.equal(await isDaemonReachable(null), false);

  await assert.rejects(optionalIpc(ipcRequest(socket, "GET", "/wait", undefined, { timeoutMs: 20 })),
    { code: "DAEMON_TIMEOUT", exitCode: EXIT.ERROR });
  const controller = new AbortController();
  const received = once(server, "request");
  const aborted = assert.rejects(ipcRequest(socket, "GET", "/wait", undefined, { timeoutMs: 0, signal: controller.signal }),
    { name: "AbortError" });
  await received;
  controller.abort();
  await aborted;
});
