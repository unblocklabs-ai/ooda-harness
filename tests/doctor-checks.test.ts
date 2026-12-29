import assert from "node:assert/strict";
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import { daemonHealthCheck, doctorReport, ownerDeliveryCheck } from "../src/cli/checks.ts";
import { StateDb } from "../src/store/db.ts";

const runnerPlugins = (claude: string, codex: string, enabled = true) => [
  { id: "ooda-runner-claude", package: "@unblocklabs/ooda-runner-claude", enabled, config: { command: claude } },
  { id: "ooda-runner-codex", package: "@unblocklabs/ooda-runner-codex", enabled, config: { command: codex } },
];

async function home(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), "ooda-doctor-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  for (const key of ["CODEX_API_KEY", "OPENAI_API_KEY"] as const) {
    const saved = process.env[key];
    delete process.env[key];
    t.after(() => { if (saved === undefined) delete process.env[key]; else process.env[key] = saved; });
  }
  /** A fake runner CLI: a Node script that prints `stdout` and exits `code` (or never exits). */
  const bin = async (name: string, stdout: string, code = 0, hang = false) => {
    const file = join(dir, name);
    await writeFile(file, `#!${process.execPath}\nprocess.stdout.write(${JSON.stringify(stdout)});\n`
      + (hang ? "setTimeout(() => {}, 60_000);\n" : `process.exitCode = ${code};\n`));
    await chmod(file, 0o755);
    return file;
  };
  const doctor = async (runtime: Record<string, unknown>, plugins: unknown[], authTimeoutMs?: number) => {
    const configPath = join(dir, "ooda.json");
    await writeFile(configPath, JSON.stringify({ agent: { workspace: dir, stateDir: dir }, api: { socketPath: join(dir, "ooda.sock") },
      runtime, plugins }));
    const { checks } = await doctorReport(configPath, false, authTimeoutMs === undefined ? {} : { authTimeoutMs });
    return (id: string) => checks.find((check) => check.id === id);
  };
  /** A fake runner CLI with an arbitrary Node body. */
  const script = async (name: string, body: string) => {
    const file = join(dir, name);
    await writeFile(file, `#!${process.execPath}\n${body}\n`);
    await chmod(file, 0o755);
    return file;
  };
  return { bin, doctor, script, dir };
}

test("doctor probes the login of CLI runners the config routes to, never echoing their output", { timeout: 60_000 }, async (t) => {
  const { bin, doctor } = await home(t);
  const loggedOut = await bin("claude-out", JSON.stringify({ loggedIn: false, email: "owner@example.com" }), 1);
  const loggedIn = await bin("claude-in", JSON.stringify({ loggedIn: true, email: "owner@example.com" }));
  const codexOut = await bin("codex-out", "Not logged in", 1);

  let check = await doctor({ backend: "claude-cli" }, runnerPlugins(loggedOut, codexOut));
  assert.deepEqual({ ...check("claude-cli-auth") }, { id: "claude-cli-auth", status: "fail",
    detail: "claude-cli is not logged in (`auth status` exited 1)", fix: 'Run "claude auth login"' });
  assert.equal(check("codex-cli-auth"), undefined, "an unreferenced runner never alarms");
  check = await doctor({ fallbacks: [{ runner: "claude-cli" }, { runner: "codex-cli" }] }, runnerPlugins(loggedOut, codexOut));
  assert.deepEqual([check("claude-cli-auth")?.status, check("codex-cli-auth")?.status], ["warn", "warn"], "a fallback only warns");
  assert.ok(!JSON.stringify([check("claude-cli-auth"), check("codex-cli-auth")]).includes("example.com"));
  check = await doctor({ backend: "claude-cli" }, runnerPlugins(loggedOut, codexOut, false));
  assert.equal(check("claude-cli-auth"), undefined, "a disabled runner plugin is not probed");

  check = await doctor({ backend: "claude-cli" }, runnerPlugins(loggedIn, codexOut));
  assert.deepEqual([check("claude-cli-auth")?.status, check("claude-cli-auth")?.detail], ["pass", "claude-cli is logged in"]);
  check = await doctor({ backend: "claude-cli" }, runnerPlugins(await bin("claude-odd", "Logged in as someone"), codexOut));
  assert.match(check("claude-cli-auth")?.detail ?? "", /^Could not determine/);
  assert.equal(check("claude-cli-auth")?.status, "warn");

  check = await doctor({ backend: "codex-cli" }, runnerPlugins(loggedIn, codexOut));
  assert.deepEqual([check("codex-cli-auth")?.status, check("codex-cli-auth")?.fix], ["fail", 'Run "codex login"']);
  check = await doctor({ backend: "codex-cli" }, runnerPlugins(loggedIn, await bin("codex-in", "Logged in using ChatGPT")));
  assert.equal(check("codex-cli-auth")?.status, "pass");
  // Env keys must not bypass `codex login status`: codex app-server auth is validated by the CLI itself.
  process.env.OPENAI_API_KEY = "sk-test";
  check = await doctor({ backend: "codex-cli" }, runnerPlugins(loggedIn, codexOut));
  assert.equal(check("codex-cli-auth")?.status, "fail");
});

test("doctor flags runtime.fallbacks routes failover could not run, without calling a model", { timeout: 60_000 }, async (t) => {
  const { bin, doctor, dir } = await home(t);
  const claude = await bin("claude-in", JSON.stringify({ loggedIn: true }));
  delete process.env.OODA_DOCTOR_UNSET_KEY;
  const providers = {
    lb: { baseUrl: "http://127.0.0.1:9", api: "openai-responses", apiKey: "${OODA_DOCTOR_UNSET_KEY}", models: [{ id: "m" }] },
    gated: { baseUrl: "http://127.0.0.1:9", api: "openai-responses", authHeader: true, models: [{ id: "m" }] },
    local: { baseUrl: "http://127.0.0.1:9", api: "openai-responses", models: [{ id: "m" }] },
  };
  const fallbacks = [{ runner: "pi", provider: "lb", model: "m" }, { runner: "pi", provider: "gated", model: "m" },
    { runner: "pi", provider: "local", model: "other" }, { runner: "codex-cli" }, { runner: "claude-cli" },
    { runner: "pi", provider: "openai", model: "gpt-4o-typo" }];
  const [claudePlugin] = runnerPlugins(join(dir, "missing-claude"), "codex");
  let check = await doctor({ providers, fallbacks }, [claudePlugin]);
  assert.equal(check("runtime-fallbacks")?.status, "warn");
  assert.deepEqual(check("runtime-fallbacks")?.detail.split("\n"), [
    "runtime.fallbacks[0] (pi:lb/m): runtime.providers.lb.apiKey is empty (unset environment variable?)",
    "runtime.fallbacks[1] (pi:gated/m): runtime.providers.gated sends an auth header but has no apiKey",
    "runtime.fallbacks[2] (pi:local/other): model is unknown to Pi (not in its built-in catalog or runtime.providers.local.models)",
    "runtime.fallbacks[3] (codex-cli): runner plugin ooda-runner-codex is not enabled, so failover skips it",
    "runtime.fallbacks[4] (claude-cli): claude-cli binary not found",
    // An unconfigured built-in provider resolves against Pi's offline catalog, so a typo'd model is caught too.
    "runtime.fallbacks[5] (pi:openai/gpt-4o-typo): model is unknown to Pi (not in its built-in catalog or runtime.providers.openai.models)",
  ]);
  check = await doctor({ providers, fallbacks: [{ runner: "pi", provider: "local", model: "m" }, { runner: "claude-cli" },
    { runner: "pi", provider: "openai", model: "gpt-4o" }] }, runnerPlugins(claude, "codex").slice(0, 1));
  assert.deepEqual([check("runtime-fallbacks")?.status, check("runtime-fallbacks")?.detail], ["pass", "3 fallback route(s) resolvable"]);
  check = await doctor({ providers, fallbacks: [] }, []);
  assert.equal(check("runtime-fallbacks"), undefined, "no fallbacks, no check");
});

test("a hung login probe warns after the configured timeout, and a 0 timeout skips the probes", { timeout: 60_000 }, async (t) => {
  const { bin, doctor } = await home(t);
  const hung = await bin("claude-hung", "", 0, true);
  const started = Date.now();
  let check = await doctor({ backend: "claude-cli" }, runnerPlugins(hung, hung), 300);
  assert.ok(Date.now() - started < 30_000);
  assert.deepEqual([check("claude-cli-auth")?.status, check("claude-cli-auth")?.detail],
    ["warn", "Could not check the claude-cli login: `auth status` timed out after 300 ms"]);
  check = await doctor({ backend: "claude-cli" }, runnerPlugins(hung, hung), 0);
  assert.equal(check("claude-cli-auth"), undefined);
});

test("doctor warns when owner alerts have neither an ownerDelivery target nor a verified owner DM", async (t) => {
  const { dir } = await home(t);
  const configPath = join(dir, "ooda.json");
  const ownerCheck = async (extra: Record<string, unknown> = {}) => {
    await writeFile(configPath, JSON.stringify({ agent: { workspace: dir, stateDir: dir }, api: { socketPath: join(dir, "ooda.sock") },
      permissions: { admin: ["U-owner"] }, ...extra }));
    return (await doctorReport(configPath, true)).checks.find(({ id }) => id === "owner-delivery");
  };
  assert.match((await ownerCheck())?.detail ?? "", /state DB is missing or unreadable/, "no database yet");
  const db = new StateDb(join(dir, "ooda.db"));
  const dm = { medium: "slack", channelId: "D1", chatType: "direct", senderVerified: true } as const;
  db.commitIngress({ eventKey: "guest", sessionKey: "dm-guest", prompt: "hi", principal: { ...dm, userId: "U-guest" } });
  db.close();
  assert.match((await ownerCheck())?.detail ?? "", /no verified owner DM/, "a verified DM from someone else is not the owner's");
  assert.deepEqual(await ownerCheck({ ownerDelivery: { medium: "slack", channelId: "C-alerts" } }),
    { id: "owner-delivery", status: "pass", detail: "ownerDelivery: slack C-alerts (medium not checked: daemon not reachable)" });
  const owned = new StateDb(join(dir, "ooda.db"));
  owned.commitIngress({ eventKey: "owner", sessionKey: "dm-owner", prompt: "hi", principal: { ...dm, channelId: "D2", userId: "U-owner" } });
  owned.close();
  assert.deepEqual(await ownerCheck(), { id: "owner-delivery", status: "pass", detail: "Verified owner DM on slack" });
});

test("doctor warns when ownerDelivery names a medium the running daemon has not registered", () => {
  const target = { medium: "slak", channelId: "D1" };
  const check = ownerDeliveryCheck(target, "slack", ["slack"]);
  assert.equal(check.status, "warn");
  assert.match(check.detail, /"slak" is not registered with the daemon; owner alerts fall back to the verified owner DM on slack/);
  assert.match(ownerDeliveryCheck(target, undefined, []).detail, /unknown owner DM \(state DB missing or unreadable\)/);
  assert.equal(ownerDeliveryCheck({ ...target, medium: "slack" }, null, ["slack"]).status, "pass");
});

test("daemon-health names every failed plugin, open incident, degraded component and unknown delivery", () => {
  assert.equal(daemonHealthCheck({ failedPlugins: [], healthIncidents: [], degradedComponents: [], unknownDeliveries: 0 }).status, "pass");
  assert.equal(daemonHealthCheck({}).status, "pass", "an older daemon without these fields");
  const check = daemonHealthCheck({ failedPlugins: ["ooda-slack"], healthIncidents: [{ scopeKey: "mcp:github", component: "mcp:github" }],
    degradedComponents: [{ component: "endpoint:lb:443" }], unknownDeliveries: 2 });
  assert.equal(check.status, "warn");
  assert.equal(check.detail, "failed plugins: ooda-slack; open incidents: mcp:github; degraded: endpoint:lb:443; "
    + "2 unknown deliveries (never retried; reconcile by hand)");
  assert.match(check.fix ?? "", /ooda health incidents --open \| ooda deliveries list --state unknown/);
});

test("login probes read the login store the runner uses, and a crashed probe only warns", { timeout: 60_000 }, async (t) => {
  const { bin, doctor, script, dir } = await home(t);
  const pluginHome = join(dir, "claude-home");
  const codexHome = join(dir, "codex-home");
  const claude = await script("claude-env", "process.stdout.write(JSON.stringify({ loggedIn: process.env.CLAUDE_CONFIG_DIR === "
    + `${JSON.stringify(pluginHome)} }));`);
  const codex = await script("codex-env", `process.exitCode = process.env.CODEX_HOME === ${JSON.stringify(codexHome)} ? 0 : 1;`);
  const plugins = runnerPlugins(claude, codex);
  plugins[0].config = { ...plugins[0].config, configDir: pluginHome } as typeof plugins[0]["config"];
  // The plugin's configDir wins over the legacy runtime.claudeCli one; the legacy codexHome applies when the plugin sets none.
  const check = await doctor({ backend: "claude-cli", fallbacks: [{ runner: "codex-cli" }],
    claudeCli: { configDir: join(dir, "legacy-claude") }, codexCli: { codexHome } }, plugins);
  assert.deepEqual([check("claude-cli-auth")?.status, check("codex-cli-auth")?.status], ["pass", "pass"]);

  const unset = await doctor({ backend: "codex-cli" }, runnerPlugins(claude, codex));
  assert.equal(unset("codex-cli-auth")?.status, "fail", "without codexHome the probe sees the default store");

  // Neither a signal nor a non-JSON crash is a verdict on the login, even for the primary runner.
  const killed = await doctor({ backend: "claude-cli" }, runnerPlugins(await script("claude-killed", 'process.kill(process.pid, "SIGKILL");'), codex));
  assert.deepEqual([killed("claude-cli-auth")?.status, killed("claude-cli-auth")?.detail],
    ["warn", "Could not check the claude-cli login: `auth status` was killed by SIGKILL"]);
  const crashed = await doctor({ backend: "claude-cli" }, runnerPlugins(await bin("claude-crash", "TypeError: boom", 2), codex));
  assert.deepEqual([crashed("claude-cli-auth")?.status, crashed("claude-cli-auth")?.detail],
    ["warn", "Could not determine the claude-cli login: `auth status` exited 2 without a loggedIn field"]);
  const codexKilled = await doctor({ backend: "codex-cli" }, runnerPlugins(claude, await script("codex-killed", 'process.kill(process.pid, "SIGKILL");')));
  assert.equal(codexKilled("codex-cli-auth")?.status, "warn");
});

test("doctor checks the agy binary, its fallback route, and `agy login --status` by exit code alone", { timeout: 60_000 }, async (t) => {
  const { bin, doctor, script, dir } = await home(t);
  const plugin = (command: string) => [{ id: "ooda-runner-agy", package: "@unblocklabs/ooda-runner-agy", config: { command } }];
  const signedIn = await script("agy-in", 'process.exitCode = process.argv.slice(2).join(" ") === "login --status" ? 0 : 3;');
  const signedOut = await bin("agy-out", "owner@example.com", 1);

  let check = await doctor({ backend: "agy-cli" }, plugin(signedIn));
  assert.deepEqual({ ...check("agy-cli-auth") }, { id: "agy-cli-auth", status: "pass", detail: "agy-cli is logged in" });
  assert.doesNotMatch(check("binaries")?.detail ?? "", /agy/);
  check = await doctor({ backend: "agy-cli" }, plugin(signedOut));
  assert.deepEqual({ ...check("agy-cli-auth") }, { id: "agy-cli-auth", status: "fail",
    detail: "agy-cli is not logged in (`login --status` exited 1)", fix: 'Run "agy login" (or "agy login --no-browser" over SSH)' });
  check = await doctor({ fallbacks: [{ runner: "agy-cli" }] }, plugin(signedOut));
  assert.deepEqual([check("agy-cli-auth")?.status, check("runtime-fallbacks")?.status], ["warn", "pass"]);
  check = await doctor({}, plugin(signedOut));
  assert.equal(check("agy-cli-auth"), undefined, "an unreferenced runner never alarms");

  // Without a plugin command, the legacy runtime.agyCli.command is what the daemon runs.
  check = await doctor({ fallbacks: [{ runner: "agy-cli" }], agyCli: { command: join(dir, "missing-agy") } },
    [{ id: "ooda-runner-agy", package: "@unblocklabs/ooda-runner-agy" }]);
  assert.equal(check("runtime-fallbacks")?.detail, "runtime.fallbacks[0] (agy-cli): agy-cli binary not found");
  assert.match(check("binaries")?.detail ?? "", /not found: .*agy/);
  // A missing agy is news only to a config that enables or routes to it.
  const missing = { agyCli: { command: join(dir, "missing-agy") } };
  const installed = [{ id: "ooda-runner-agy", package: "@unblocklabs/ooda-runner-agy" }];
  for (const [runtime, plugins, warns] of [
    [{}, [], false], [{}, [{ ...installed[0], enabled: false }], false], [{}, installed, true],
    [{ backend: "agy-cli" }, [], true], [{ fallbacks: [{ runner: "agy-cli" }] }, [], true],
  ] as const) {
    check = await doctor({ ...missing, ...runtime }, [...plugins]);
    assert.equal(/agy|Antigravity/.test(check("binaries")?.detail ?? ""), warns, JSON.stringify([runtime, plugins]));
  }
  check = await doctor({ fallbacks: [{ runner: "agy-cli" }] }, []);
  assert.equal(check("runtime-fallbacks")?.detail, "runtime.fallbacks[0] (agy-cli): runner plugin ooda-runner-agy is not enabled, so failover skips it");
});

test("doctor warns about wildcard authority, unreachable owner crons and iMessage groups nobody can wake", async (t) => {
  const { dir } = await home(t);
  const configPath = join(dir, "ooda.json");
  const checks = async (extra: Record<string, unknown>) => {
    await writeFile(configPath, JSON.stringify({ agent: { workspace: dir, stateDir: dir }, api: { socketPath: join(dir, "ooda.sock") }, ...extra }));
    const report = await doctorReport(configPath, true);
    return (id: string) => report.checks.find((check) => check.id === id);
  };
  const imsg = (config: Record<string, unknown>) => [{ id: "ooda-imsg", package: "@unblocklabs/ooda-imsg", config }];
  const cron = (who: string[]) => ({ allowFrom: who, allowCommandPayload: who, manageAll: who });
  const db = new StateDb(join(dir, "ooda.db"));
  const job = { name: "Digest", enabled: true, scheduleKind: "every", scheduleExpr: "1h", timezone: "UTC", payloadKind: "agentTurn", payloadText: "x", model: null, thinking: null, runner: null, ownerPluginId: null,
    lastStatus: null, lastError: null, deliveryChannel: null,
    sessionTarget: "isolated", deliveryMode: "announce", deliveryMedium: null, deliveryThreadTs: null, createdBy: null, lastRunAt: null, createdAt: 1, updatedAt: 1, nextRunAt: null } as const;
  db.upsertCronJob({ ...job, id: "lost", deliveryChannel: "owner" });
  db.upsertCronJob({ ...job, id: "off", enabled: false, deliveryChannel: "owner" });
  db.upsertCronJob({ ...job, id: "fine", deliveryMedium: "slack", deliveryChannel: "C1" });
  db.close();

  let check = await checks({ permissions: { cron: cron(["*"]) }, plugins: imsg({ mentionPatterns: [] }) });
  assert.equal(check("wildcard-authority")?.status, "warn");
  assert.match(check("wildcard-authority")!.detail, /allowFrom, permissions\.cron\.allowCommandPayload, permissions\.cron\.manageAll allow "\*"[\s\S]*toolAccess is not set/);
  assert.equal(check("imessage-mentions")?.status, "warn");
  assert.match(check("cron-owner-delivery")!.detail, /ownerDelivery is not set: cron job lost \(Digest\)$/);

  const access = (policy: string) => ({ permissions: { cron: cron(["U1"]) }, toolPolicies: { member: { allow: ["*"], deny: ["process"] } },
    toolAccess: [{ who: ["U1"], policy: "full" }, { who: ["*"], policy }] });
  check = await checks({ ...access("member"), plugins: imsg({ mentionPatterns: ["vera"] }) });
  assert.deepEqual([check("wildcard-authority")?.status, check("imessage-mentions")?.status], ["pass", "pass"]);
  check = await checks({ ...access("full"), plugins: imsg({ requireMention: false }) });
  assert.deepEqual([check("wildcard-authority")?.status, check("imessage-mentions")?.status], ["warn", "pass"]);
});
