import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { publishDaemonLock } from "../src/core/pid-lock.ts";
import { readCronJobs } from "../src/cron/read.ts";

const cli = path.join(path.dirname(import.meta.dirname), "src", "cli.ts");
// Every CLI run asserts none of these reach stdout or stderr: env values and inline credentials in payloads and scripts.
const SECRETS = ["sk-oc-SECRET", "sk-ooda-SECRET", "super-secret-value"];
type Check = { id: string; status: string; detail: string };

type Job = Record<string, unknown>;
const DEFAULT_JOBS: Job[] = [
  { id: "legacy", name: "Morning report", enabled: true, schedule: { kind: "cron", expr: "0 9 * * *", tz: "America/New_York" },
    sessionTarget: "isolated", payload: { kind: "agentTurn", thinking: "high",
      message: "Run bash ~/.openclaw/scripts/report.sh, then openclaw cron run --token super-secret-value and summarize" },
    delivery: { mode: "announce", channel: "last", to: "channel:C0AC7RZLHRC" }, state: {} },
  { id: "dialect", name: "Watcher", enabled: true, schedule: { kind: "every", everyMs: 900_000 }, sessionTarget: "isolated",
    payload: { kind: "agentTurn", message: "check" }, state: {},
    trigger: { script: "const r = await tools.web_fetch({ url: 'https://example.com' });\nreturn json(r);" } },
  { id: "clean", name: "Ping", enabled: true, schedule: { kind: "at", at: "2030-01-01T09:00:00Z" }, sessionTarget: "main",
    payload: { kind: "systemEvent", text: "ping" }, delivery: { mode: "announce", channel: "slack", to: "slack:D123", threadId: "1700000000.1234" }, state: {} },
  { id: "every", name: "Sweep", enabled: false, schedule: { kind: "every", everyMs: 900_000 }, sessionTarget: "current",
    payload: { kind: "command", argv: ["bash", "-lc", "echo it's ok"] }, delivery: { mode: "none" }, state: {} },
];

function home(t: TestContext, { jobs = DEFAULT_JOBS, config = {}, openclawConfig }: { jobs?: Job[]; config?: Job; openclawConfig?: Job } = {}) {
  const root = fs.mkdtempSync("/tmp/ooda-migrate-test-");
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  const configPath = path.join(root, "ooda.json");
  const stateDir = path.join(root, "state");
  const openclaw = path.join(root, ".openclaw");
  fs.writeFileSync(configPath, JSON.stringify({
    agent: { workspace: root, stateDir, skillsDirs: [] },
    api: { socketPath: path.join(root, "api.sock"), port: -1, token: "${MIGRATE_SET_SECRET}" },
    cron: { enabled: false },
    config: { hotReload: false },
    identities: { owner: ["slack:T1:U1", "slack:T1:U2"] },
    runtime: { fallbacks: [{ runner: "codex-cli" }] },
    plugins: [{ id: "fixture", package: "@fixture/missing", enabled: false, config: { token: "${MIGRATE_MISSING_KEY}" } }],
    ...config,
  }, null, 2));
  fs.writeFileSync(path.join(root, ".env"), "MIGRATE_SET_SECRET=sk-ooda-SECRET\n");
  fs.mkdirSync(path.join(openclaw, "cron"), { recursive: true });
  fs.mkdirSync(path.join(openclaw, "scripts"));
  fs.writeFileSync(path.join(openclaw, ".env"), "MIGRATE_MISSING_KEY=sk-oc-SECRET\n");
  fs.writeFileSync(path.join(openclaw, "scripts", "report.sh"), "#!/bin/sh\nopenclaw message send --token super-secret-value \"$(date)\"\n");
  if (openclawConfig) fs.writeFileSync(path.join(openclaw, "openclaw.json"), JSON.stringify(openclawConfig));
  const writeJobs = (list: Job[]) => fs.writeFileSync(path.join(openclaw, "cron", "jobs.json"), JSON.stringify({ version: 1, jobs: list }, null, 2));
  writeJobs(jobs);
  const env: NodeJS.ProcessEnv = { ...process.env, HOME: root, XDG_CONFIG_HOME: path.join(root, ".config") };
  for (const key of ["MIGRATE_SET_SECRET", "MIGRATE_MISSING_KEY", "OODA_CONFIG"]) delete env[key];
  const run = (...args: string[]) => {
    const result = spawnSync(process.execPath, [cli, "--config", configPath, "--json", ...args], { cwd: root, env, encoding: "utf8", timeout: 30_000 });
    for (const secret of SECRETS) assert.ok(!result.stdout.includes(secret) && !result.stderr.includes(secret), `leaked ${secret}`);
    return { code: result.status, out: result.stdout ? JSON.parse(result.stdout) : undefined, err: result.stderr ? JSON.parse(result.stderr) : undefined };
  };
  const tree = () => {
    const hash = createHash("sha256");
    for (const file of fs.readdirSync(openclaw, { recursive: true, encoding: "utf8" }).sort()) {
      const full = path.join(openclaw, file);
      const stat = fs.statSync(full);
      hash.update(`${file}:${stat.mtimeMs}:${stat.isFile() ? fs.readFileSync(full, "base64") : "dir"}\n`);
    }
    return hash.digest("hex");
  };
  const dbPath = path.join(stateDir, "ooda.db");
  return { root, configPath, stateDir, dbPath, openclaw, run, tree, writeJobs };
}

const check = (out: { checks: Check[] }, id: string) => out.checks.find((item) => item.id === id);
const owner = ["--owner-medium", "slack", "--owner-channel", "D0OWNER", "--owner-user", "U1"];

test("dry-run reports legacy calls, trigger dialect, env and fallbacks, and owner gaps without mutating anything", (t) => {
  const { configPath, dbPath, openclaw, run, tree } = home(t);
  const before = [fs.readFileSync(configPath, "utf8"), tree()];
  const { code, out } = run("migrate", "openclaw");
  assert.equal(code, 4);
  assert.equal(out.mode, "dry-run");
  assert.equal(out.openclawDir, openclaw);
  const legacy = check(out, "legacy-openclaw-refs")!;
  assert.equal(legacy.status, "warn");
  // Location plus the matched reference only: never the line, which carries an inline --token.
  assert.deepEqual(legacy.detail.split("\n"), [
    "openclaw job legacy (Morning report): payload:1: openclaw cron",
    "openclaw job legacy (Morning report): payload:1: ~/.openclaw/scripts/report.sh",
    `openclaw job legacy (Morning report): ${openclaw}/scripts/report.sh:2: openclaw message`,
  ]);
  const dialect = check(out, "trigger-dialect")!;
  assert.equal(dialect.status, "fail");
  assert.match(dialect.detail, /job dialect \(Watcher\): trigger calls OpenClaw tools\.\*/);
  assert.match(dialect.detail, /json\(\.\.\.\) helper/);
  assert.deepEqual(out.cronAudit.filter((job: { importable: boolean }) => !job.importable).map((job: { id: string }) => job.id), ["dialect"]);
  const env = check(out, "env-placeholders")!;
  assert.equal(env.status, "warn");
  assert.match(env.detail, /\$\{MIGRATE_MISSING_KEY\} is unset or empty \(plugins\[0\]\.config\.token\); found in .*\.openclaw\/\.env/);
  assert.deepEqual(out.envAudit, [
    { name: "MIGRATE_SET_SECRET", paths: ["api.token"], set: true, inOpenclawEnv: false },
    { name: "MIGRATE_MISSING_KEY", paths: ["plugins[0].config.token"], set: false, inOpenclawEnv: true },
  ]);
  assert.equal(check(out, "runtime-fallbacks")?.status, "warn");
  assert.match(check(out, "runtime-fallbacks")!.detail, /runner plugin ooda-runner-codex is not enabled/);
  assert.equal(check(out, "owner-delivery")?.status, "warn");
  assert.equal(check(out, "owner-principal")?.status, "fail");
  assert.match(check(out, "owner-principal")!.detail, /Several owner identities .*slack:T1:U1, slack:T1:U2.*--owner-user/);
  assert.match(check(out, "cron-creator")!.detail, /openclaw job legacy \(Morning report\): creatorPrincipal missing/);
  assert.deepEqual([fs.readFileSync(configPath, "utf8"), tree()], before);
  assert.equal(fs.existsSync(dbPath), false);
});

test("--apply stamps ownerDelivery, keeps ${ENV} expressions, imports with a verified creator, and reruns idempotently", (t) => {
  const { configPath, dbPath, run, tree } = home(t);
  const before = tree();
  const { code, out } = run("migrate", "openclaw", "--apply", ...owner);
  assert.equal(code, 4, "the dialect job still needs a rewrite");
  assert.equal(out.mode, "apply");
  assert.equal(check(out, "owner-principal")?.status, "pass");
  assert.equal(out.applied.ownerDelivery, "stamped");
  assert.deepEqual(out.applied.imported.sort(), ["clean", "every", "legacy"]);
  assert.deepEqual(out.applied.skipped.map((skip: { id: string }) => skip.id), ["dialect"]);
  const authored = JSON.parse(fs.readFileSync(configPath, "utf8"));
  assert.deepEqual(authored.ownerDelivery, { medium: "slack", channelId: "D0OWNER" });
  assert.equal(authored.api.token, "${MIGRATE_SET_SECRET}");
  assert.equal(authored.plugins[0].config.token, "${MIGRATE_MISSING_KEY}");
  assert.ok(fs.existsSync(out.applied.configBackup));
  const jobs = Object.fromEntries(readCronJobs(dbPath).map((job) => [job.id, job]));
  for (const job of Object.values(jobs)) {
    assert.equal(job.createdBy, "openclaw-migrate");
    assert.equal(job.creatorPrincipal?.lane, "user");
    assert.deepEqual([job.creatorPrincipal?.principal.medium, job.creatorPrincipal?.principal.workspaceId,
      job.creatorPrincipal?.principal.userId, job.creatorPrincipal?.principal.senderVerified,
      job.creatorPrincipal?.principal.channelId], ["slack", "T1", "U1", true, "D0OWNER"]);
  }
  assert.deepEqual([jobs.legacy.scheduleExpr, jobs.legacy.timezone, jobs.legacy.thinking, jobs.legacy.deliveryMode,
    jobs.legacy.deliveryMedium, jobs.legacy.deliveryChannel], ["0 9 * * *", "America/New_York", "high", "announce", "slack", "C0AC7RZLHRC"]);
  assert.deepEqual([jobs.clean.scheduleKind, jobs.clean.payloadKind, jobs.clean.sessionTarget, jobs.clean.deliveryMedium,
    jobs.clean.deliveryChannel, jobs.clean.deliveryThreadTs], ["at", "agentTurn", "main", "slack", "D123", "1700000000.1234"]);
  assert.deepEqual([jobs.every.scheduleExpr, jobs.every.payloadKind, jobs.every.payloadText, jobs.every.enabled, jobs.every.sessionTarget],
    ["900", "command", "bash -lc 'echo it'\\''s ok'", false, "isolated"]);
  assert.equal(tree(), before, "the OpenClaw dir is never modified");

  const rerun = run("migrate", "openclaw", "--apply", ...owner);
  assert.equal(rerun.out.applied.ownerDelivery, "unchanged");
  assert.deepEqual(rerun.out.applied.imported, []);
  assert.deepEqual(rerun.out.applied.skipped.map((skip: { id: string; reason: string }) => `${skip.id}:${skip.reason === "exists"}`).sort(),
    ["clean:true", "dialect:false", "every:true", "legacy:true"]);
  assert.equal(readCronJobs(dbPath).length, 3);
});

test("--update-existing backfills a missing creator on existing OODA jobs, and only then", (t) => {
  const { dbPath, run } = home(t);
  assert.equal(run("cron", "add", "--name", "native", "--kind", "every", "--expr", "60", "--payload", "hello").code, 0);
  const native = () => readCronJobs(dbPath).find((job) => job.name === "native")!;
  assert.equal(native().creatorPrincipal, undefined);
  const dry = run("migrate", "openclaw", ...owner);
  assert.match(check(dry.out, "cron-creator")!.detail, /ooda job .* \(native\): creatorPrincipal missing \(backfill with --apply --update-existing\)/);
  assert.deepEqual(run("migrate", "openclaw", "--apply", ...owner).out.applied.backfilled, []);
  assert.equal(native().creatorPrincipal, undefined);
  assert.deepEqual(run("migrate", "openclaw", "--apply", "--update-existing", ...owner).out.applied.backfilled, [native().id]);
  assert.equal(native().creatorPrincipal?.principal.userId, "U1");
});

test("--apply refuses while a live daemon holds the lock, and without a verified owner", (t) => {
  const { configPath, dbPath, stateDir, run } = home(t);
  const config = fs.readFileSync(configPath, "utf8");
  fs.mkdirSync(stateDir, { recursive: true });
  const unlock = publishDaemonLock(path.join(stateDir, "ooda.lock"));
  try {
    const busy = run("migrate", "openclaw", "--apply", ...owner);
    assert.equal(busy.code, 5);
    assert.equal(busy.err.error.code, "DAEMON_RUNNING");
  } finally { unlock(); }
  assert.equal(fs.readFileSync(configPath, "utf8"), config);
  assert.deepEqual(readCronJobs(dbPath), []);

  const unverified = run("migrate", "openclaw", "--apply", "--owner-medium", "slack", "--owner-channel", "D0OWNER", "--owner-user", "slack:T1:U999");
  assert.equal(unverified.code, 4);
  assert.equal(unverified.err.error.code, "OWNER_UNVERIFIED");
  assert.match(unverified.err.error.message, /slack:T1:U999 is not a configured owner/);
  assert.equal(fs.readFileSync(configPath, "utf8"), config);
  assert.deepEqual(readCronJobs(dbPath), []);
});

test("--apply never writes ownerDelivery without a verified owner, even with no jobs or on a rerun", (t) => {
  const { configPath, run, writeJobs } = home(t, { jobs: [] });
  const config = fs.readFileSync(configPath, "utf8");
  const unverified = ["--apply", "--owner-medium", "slack", "--owner-channel", "D0OTHER", "--owner-user", "slack:T1:U999"];
  const empty = run("migrate", "openclaw", ...unverified);
  assert.deepEqual([empty.code, empty.err.error.code], [4, "OWNER_UNVERIFIED"]);
  assert.equal(fs.readFileSync(configPath, "utf8"), config);
  writeJobs([agentJob("one")]);
  assert.equal(run("migrate", "openclaw", "--apply", ...owner).out.applied.ownerDelivery, "stamped");
  const stamped = fs.readFileSync(configPath, "utf8");
  const rerun = run("migrate", "openclaw", ...unverified);
  assert.deepEqual([rerun.code, rerun.err.error.code], [4, "OWNER_UNVERIFIED"]);
  assert.equal(fs.readFileSync(configPath, "utf8"), stamped);
});

const agentJob = (id: string, extra: Job = {}): Job => ({ id, name: id, enabled: true, schedule: { kind: "every", everyMs: 60_000 },
  sessionTarget: "isolated", payload: { kind: "agentTurn", message: `run ${id}` }, state: {}, ...extra });

const policyName = (allow: string[]) => `openclaw-cron-${createHash("sha256").update(JSON.stringify(allow)).digest("hex").slice(0, 8)}`;
const effectiveTools = (run: ReturnType<typeof home>["run"], id: string) => run("tools", "--cron", id).out.tools
  .filter(({ access }: { access: string }) => access !== "denied").map(({ tool }: { tool: string }) => tool).sort();

test("toolsAllow imports under a shared generated policy, reuses a matching one, and keeps [] as deny-all", (t) => {
  const allow = (toolsAllow: unknown[], extra: Job = {}) => ({ payload: { kind: "agentTurn", message: "x", toolsAllow, ...extra } });
  const { configPath, dbPath, run } = home(t, {
    jobs: [agentJob("scoped"), agentJob("a", allow(["exec", "read", "web_search", "bash"])),
      agentJob("b", allow([" web_search", "read_file", "exec", "group:fs", 7])), agentJob("c", allow(["web_fetch"])),
      agentJob("none", allow([])), agentJob("default", allow(["web_fetch"], { toolsAllowIsDefault: true }))],
    config: { cron: { enabled: false, policyName: "narrow" }, toolPolicies: { narrow: { allow: ["read_file"] }, web: { allow: ["web_fetch"] } } },
  });
  const shared = policyName(["process", "read_file", "web_search"]);
  const empty = policyName([]);
  const before = fs.readFileSync(configPath, "utf8");
  const dry = run("migrate", "openclaw", ...owner);
  assert.deepEqual(dry.out.generatedToolPolicies, { [shared]: { allow: ["process", "read_file", "web_search"] }, [empty]: { allow: [] } });
  assert.equal(check(dry.out, "job-mapping")?.status, "warn");
  assert.match(check(dry.out, "job-mapping")!.detail, /job b \(b\): payload\.toolsAllow entries dropped \(not OODA tool selectors\): "group:fs", 7/);
  assert.equal(fs.readFileSync(configPath, "utf8"), before, "a dry run writes nothing");

  const { code, out } = run("migrate", "openclaw", "--apply", ...owner);
  assert.equal(code, 0);
  assert.deepEqual(out.applied.imported.sort(), ["a", "b", "c", "default", "none", "scoped"]);
  assert.deepEqual(out.applied.toolPolicies.sort(), [shared, empty].sort());
  const authored = JSON.parse(fs.readFileSync(configPath, "utf8"));
  assert.deepEqual(authored.toolPolicies, { narrow: { allow: ["read_file"] }, web: { allow: ["web_fetch"] },
    [shared]: { allow: ["process", "read_file", "web_search"] }, [empty]: { allow: [] } });
  assert.equal(authored.api.token, "${MIGRATE_SET_SECRET}");
  assert.ok(fs.existsSync(out.applied.configBackup));
  const jobs = Object.fromEntries(readCronJobs(dbPath).map((job) => [job.id, job]));
  assert.deepEqual(Object.fromEntries(Object.entries(jobs).map(([id, job]) => [id, [job.policyName, job.toolCap, job.creatorPrincipal?.principal.userId]])), {
    scoped: ["narrow", ["read_file"], "U1"], default: ["narrow", ["read_file"], "U1"], c: ["web", ["web_fetch"], "U1"],
    a: [shared, ["process", "read_file", "web_search"], "U1"], b: [shared, ["process", "read_file", "web_search"], "U1"], none: [empty, [], "U1"],
  });
  assert.deepEqual(effectiveTools(run, "a"), ["process", "read_file", "web_search"]);
  assert.deepEqual(effectiveTools(run, "none"), []);

  const written = fs.readFileSync(configPath, "utf8");
  const rerun = run("migrate", "openclaw", "--apply", ...owner);
  assert.deepEqual([rerun.out.generatedToolPolicies, rerun.out.applied.toolPolicies, rerun.out.applied.imported], [{}, [], []]);
  assert.equal(fs.readFileSync(configPath, "utf8"), written);
});

test("a non-strict config imports toolsAllow under a policy, and --update-existing re-routes a model off its old provider", (t) => {
  const model = (ref: string) => ({ payload: { kind: "agentTurn", message: "x", model: ref } });
  const tools = agentJob("tools", { payload: { kind: "agentTurn", message: "x", toolsAllow: ["exec"] } });
  const { dbPath, run, writeJobs } = home(t, { jobs: [tools, agentJob("switch", model("anthropic/claude-sonnet-5"))] });
  assert.equal(run("migrate", "openclaw", "--apply", ...owner).code, 0);
  const jobs = () => Object.fromEntries(readCronJobs(dbPath).map((job) => [job.id, job]));
  assert.deepEqual([jobs().tools.policyName, jobs().tools.toolCap], [policyName(["process"]), ["process"]]);
  assert.deepEqual([jobs().switch.provider, jobs().switch.model], ["anthropic", "claude-sonnet-5"]);
  writeJobs([tools, agentJob("switch", model("openai/gpt-6.2-sol"))]);
  const { code, out } = run("migrate", "openclaw", "--apply", "--update-existing", ...owner);
  assert.equal(code, 0);
  assert.deepEqual(out.applied.updated.sort(), ["switch", "tools"]);
  // null is the runtime provider (codex-lb); the stale anthropic route is gone.
  assert.deepEqual([jobs().switch.provider ?? null, jobs().switch.model], [null, "gpt-6.2-sol"]);
  assert.deepEqual([jobs().tools.policyName, jobs().tools.toolCap], [policyName(["process"]), ["process"]]);
});

test("a generated policy name never carries two allowlists in one run", (t) => {
  // sha256 prefixes of ["t95416"] and ["t95491"] collide at 76ab56a6.
  const allow = (tool: string) => ({ payload: { kind: "agentTurn", message: "x", toolsAllow: [tool] } });
  // A dry run: --apply's daemon start would warn on stderr about these made-up tool names.
  const { out } = home(t, { jobs: [agentJob("first", allow("t95416")), agentJob("second", allow("t95491"))] }).run("migrate", "openclaw", ...owner);
  assert.deepEqual(out.generatedToolPolicies, { "openclaw-cron-76ab56a6": { allow: ["t95416"] } });
  assert.equal(check(out, "job-mapping")?.status, "fail");
  assert.match(check(out, "job-mapping")!.detail, /job second \(second\): generated tool policy openclaw-cron-76ab56a6 already holds a different allowlist/);
  assert.deepEqual(out.cronAudit.map(({ id, importable }: { id: string; importable: boolean }) => [id, importable]), [["first", true], ["second", false]]);
});

test("an unreadable OODA database fails --apply instead of looking empty", (t) => {
  const { configPath, dbPath, stateDir, run } = home(t);
  fs.mkdirSync(stateDir, { recursive: true });
  fs.writeFileSync(dbPath, "not a sqlite database".repeat(256));
  const config = fs.readFileSync(configPath, "utf8");
  const dry = run("migrate", "openclaw", ...owner);
  assert.equal(check(dry.out, "ooda-cron")?.status, "fail");
  const applied = run("migrate", "openclaw", "--apply", ...owner);
  assert.equal(applied.code, 4);
  assert.equal(applied.err.error.code, "OODA_DB_UNREADABLE");
  assert.equal(fs.readFileSync(configPath, "utf8"), config);
  assert.equal(fs.readFileSync(dbPath, "utf8"), "not a sqlite database".repeat(256));
});

test("an upsert failure fails the report, while exists skips on a rerun do not", (t) => {
  const { run, writeJobs } = home(t, { jobs: [agentJob("good")] });
  const first = run("migrate", "openclaw", "--apply", ...owner);
  assert.deepEqual([first.code, first.out.ok, first.out.applied.imported], [0, true, ["good"]]);
  const rerun = run("migrate", "openclaw", "--apply", ...owner);
  assert.deepEqual([rerun.code, rerun.out.applied.skipped], [0, [{ id: "good", reason: "exists" }]]);
  writeJobs([agentJob("good"), agentJob("bad-at", { schedule: { kind: "at", at: "2030-01-01T09:00:00" } })]);
  const failed = run("migrate", "openclaw", "--apply", ...owner);
  assert.deepEqual([failed.code, failed.out.ok], [4, false]);
  assert.deepEqual(failed.out.applied.failed.map(({ id }: { id: string }) => id), ["bad-at"]);
  assert.match(check(failed.out, "apply-errors")!.detail, /^bad-at: Expected an ISO timestamp with a timezone offset$/);
});

test("--update-existing clears a removed trigger and delivery thread", (t) => {
  const delivery = { mode: "announce", channel: "slack", to: "channel:C42", threadId: "1700000000.0001" };
  const { dbPath, run, writeJobs } = home(t, { jobs: [agentJob("t", { delivery, trigger: { script: "return { fire: true };" } })] });
  assert.deepEqual(run("migrate", "openclaw", "--apply", ...owner).out.applied.imported, ["t"]);
  const job = () => readCronJobs(dbPath)[0];
  assert.deepEqual([job().triggerScript, job().deliveryChannel, job().deliveryThreadTs], ["return { fire: true };", "C42", "1700000000.0001"]);
  writeJobs([agentJob("t", { delivery: { ...delivery, threadId: undefined } })]);
  assert.deepEqual(run("migrate", "openclaw", "--apply", ...owner).out.applied.updated, [], "plain reruns never update");
  assert.deepEqual(run("migrate", "openclaw", "--apply", "--update-existing", ...owner).out.applied.updated, ["t"]);
  assert.deepEqual([job().triggerScript, job().triggerState, job().deliveryChannel, job().deliveryThreadTs], [null, null, "C42", null]);
});

test("skipIfScratchEmpty imports only onto a recurring, untriggered agent turn", (t) => {
  const gated = { kind: "agentTurn", message: "check", skipIfScratchEmpty: true };
  const { dbPath, run } = home(t, { jobs: [agentJob("hb", { payload: gated }),
    agentJob("once", { schedule: { kind: "at", at: "2030-01-01T09:00:00Z" }, payload: gated })] });
  const { out } = run("migrate", "openclaw", "--apply", ...owner);
  assert.deepEqual(out.applied.imported.sort(), ["hb", "once"]);
  const jobs = Object.fromEntries(readCronJobs(dbPath).map((job) => [job.id, job]));
  assert.deepEqual([jobs.hb.skipIfScratchEmpty, jobs.once.skipIfScratchEmpty], [true, undefined]);
  const notes = (id: string) => out.cronAudit.find((job: { id: string }) => job.id === id).notes.join("\n");
  assert.match(notes("hb"), /live producer/);
  assert.match(notes("once"), /skipIfScratchEmpty dropped/);
});

/** OpenClaw 2026.12's cron store; `rows` omit job_json fields to exercise the column fallbacks. */
function writeOpenClawDb(openclaw: string, rows: { job_id: string; name: string; enabled: number; job_json: string }[] | null) {
  fs.mkdirSync(path.join(openclaw, "state"), { recursive: true });
  const db = new DatabaseSync(path.join(openclaw, "state", "openclaw.sqlite"));
  try {
    if (!rows) return void db.exec("CREATE TABLE other (x)");
    db.exec("CREATE TABLE cron_jobs (job_id TEXT PRIMARY KEY, name TEXT, enabled INTEGER, agent_id TEXT, payload_kind TEXT, job_json TEXT)");
    const insert = db.prepare("INSERT INTO cron_jobs VALUES (?, ?, ?, 'main', 'agentTurn', ?)");
    for (const row of rows) insert.run(row.job_id, row.name, row.enabled, row.job_json);
  } finally { db.close(); }
}

test("state/openclaw.sqlite cron_jobs wins over a stale jobs.json, read-only; jobs.json is the fallback; a corrupt db fails", (t) => {
  const { dbPath, openclaw, run, tree } = home(t, { jobs: [agentJob("stale")] });
  const db = path.join(openclaw, "state", "openclaw.sqlite");
  writeOpenClawDb(openclaw, null);
  assert.match(check(run("migrate", "openclaw", ...owner).out, "openclaw-jobs")!.detail, /^1 job\(s\) in .*cron\/jobs\.json$/, "no cron_jobs table");
  fs.rmSync(db);
  const { id: _id, name: _name, enabled: _enabled, ...bare } = agentJob("ignored");
  writeOpenClawDb(openclaw, [
    { job_id: "row-1", name: "Row one", enabled: 1, job_json: JSON.stringify(agentJob("from-json", { name: "From JSON" })) },
    { job_id: "row-2", name: "Row two", enabled: 0, job_json: JSON.stringify(bare) },
  ]);
  const before = tree();
  const { code, out } = run("migrate", "openclaw", "--apply", ...owner);
  assert.equal(code, 0);
  assert.deepEqual(check(out, "openclaw-jobs"), { id: "openclaw-jobs", status: "pass",
    detail: `2 job(s) in ${db} (cron_jobs); ignored stale ${path.join(openclaw, "cron", "jobs.json")}` });
  assert.deepEqual(readCronJobs(dbPath).map(({ id, name, enabled }) => [id, name, enabled]).sort(),
    [["from-json", "From JSON", true], ["row-2", "Row two", false]]);
  assert.equal(tree(), before, "the OpenClaw database is opened read-only and never touched");

  fs.rmSync(db);
  writeOpenClawDb(openclaw, []);
  assert.deepEqual([check(run("migrate", "openclaw", ...owner).out, "openclaw-jobs")?.status], ["warn"], "an empty table is reported, not replaced by jobs.json");
  fs.writeFileSync(db, "not a sqlite database".repeat(256));
  const corrupt = run("migrate", "openclaw", ...owner);
  assert.equal(corrupt.code, 4);
  assert.equal(check(corrupt.out, "openclaw-jobs")?.status, "fail");
  assert.deepEqual(corrupt.out.cronAudit.filter(({ source }: { source: string }) => source === "openclaw"), []);
});

test("openai/ model refs and @auth-profile suffixes land on the configured codex-lb provider", (t) => {
  const model = (id: string, ref: string) => agentJob(id, { payload: { kind: "agentTurn", message: "x", model: ref } });
  const { dbPath, run } = home(t, { jobs: [model("plain", "openai/gpt-6.2-sol"), model("profiled", "openai/gpt-6.1-terra@openai:theo@example.com"),
    model("native", "codex-lb/gpt-6.2-sol"), model("unknown", "openai/gpt-9")] });
  const { out } = run("migrate", "openclaw", "--apply", ...owner);
  assert.ok(!JSON.stringify(out).includes("theo@"), "the auth profile account never reaches the report");
  const notes = (id: string) => out.cronAudit.find((job: { id: string }) => job.id === id).notes;
  assert.deepEqual(notes("profiled"), ["stripped auth profile suffix from model (openai/gpt-6.1-terra@openai:…)",
    "model openai/gpt-6.1-terra routed to configured provider codex-lb (gpt-6.1-terra)"]);
  assert.deepEqual(notes("native"), []);
  assert.match(notes("unknown").join("\n"), /model provider "openai" is not in runtime\.providers and none lists gpt-9; openai\/gpt-9 kept/);
  const jobs = Object.fromEntries(readCronJobs(dbPath).map((job) => [job.id, [job.provider ?? null, job.model]]));
  assert.deepEqual(jobs, { plain: [null, "gpt-6.2-sol"], profiled: [null, "gpt-6.1-terra"], native: ["codex-lb", "gpt-6.2-sol"], unknown: ["openai", "gpt-9"] });
});

test("owner, thread, iMessage and session targets map onto OODA delivery; a past-due at imports disabled", (t) => {
  const announce = (to?: string, channel = "slack", extra: Job = {}) => ({ delivery: { mode: "announce", channel, ...to && { to }, ...extra } });
  const { dbPath, run } = home(t, {
    jobs: [agentJob("owner", announce(undefined, "last", { target: "owner" })),
      agentJob("owner-thread", announce(undefined, "last", { target: "owner", threadId: "1800000000.0003" })),
      agentJob("thread", announce("channel:C0CCLRA569G:thread:1797632526.632759")),
      agentJob("chat", announce("chat_id:42", "imessage")), agentJob("prefixed", announce("imessage:chat_id:7", "last")),
      agentJob("main", { sessionTarget: "session:agent:main:main" }), agentJob("side", { sessionTarget: "session:agent:main:thread:9" }),
      agentJob("past", { schedule: { kind: "at", at: "2020-01-01T09:00:00Z" } })],
    config: { ownerDelivery: { medium: "slack", channelId: "D0OWNER", threadId: "1700000000.0002" } },
  });
  const { out } = run("migrate", "openclaw", "--apply", "--owner-user", "U1");
  assert.equal(out.applied.imported.length, 8);
  const jobs = Object.fromEntries(readCronJobs(dbPath).map((job) => [job.id, job]));
  const route = (id: string) => [jobs[id].deliveryMode, jobs[id].deliveryMedium, jobs[id].deliveryChannel, jobs[id].deliveryThreadTs];
  assert.deepEqual(route("owner"), ["announce", "slack", "D0OWNER", "1700000000.0002"]);
  assert.deepEqual(route("owner-thread"), ["announce", "slack", "D0OWNER", "1800000000.0003"], "an explicit threadId beats ownerDelivery's");
  assert.deepEqual(route("thread"), ["announce", "slack", "C0CCLRA569G", "1797632526.632759"]);
  assert.deepEqual(route("chat"), ["announce", "imessage", "chat_id:42", null]);
  assert.deepEqual(route("prefixed"), ["announce", "imessage", "chat_id:7", null]);
  assert.deepEqual([jobs.main.sessionTarget, jobs.side.sessionTarget], ["main", "cron:openclaw:thread:9:main"], "a named session keeps its history");
  assert.deepEqual([jobs.past.enabled, jobs.past.scheduleKind], [false, "at"]);
  const notes = (id: string) => out.cronAudit.find((job: { id: string }) => job.id === id).notes.join("\n");
  assert.match(notes("owner"), /owner delivery routed to ownerDelivery \(slack D0OWNER\)/);
  assert.match(notes("side"), /sessionTarget "session:agent:main:thread:9" became cron:openclaw:thread:9:main/);
  assert.equal(notes("past"), "past-due one-shot at schedule imported disabled to prevent immediate misfire");
});

test("a bare Slack admin ID resolves only with a known workspace, and stays owner-verified", (t) => {
  const bareOwner = ["--owner-medium", "slack", "--owner-channel", "D0OWNER"];
  const alone = home(t, { jobs: [agentJob("one")], config: { identities: {}, permissions: { admin: ["U09FU0EL0JD"] } } });
  const missing = check(alone.run("migrate", "openclaw", ...bareOwner).out, "owner-principal")!;
  assert.equal(missing.status, "fail");
  assert.match(missing.detail, /bare Slack user ID\(s\) U09FU0EL0JD without a single configured Slack workspace: pass --owner-user slack:<workspaceId>:<userId>/);
  assert.equal(check(alone.run("migrate", "openclaw", ...bareOwner, "--owner-user", "slack:T9:U09FU0EL0JD").out, "owner-principal")?.status, "pass");

  const { dbPath, run } = home(t, { jobs: [agentJob("one")], config: { identities: {}, permissions: { admin: ["slack:T1:UOTHER", "U09FU0EL0JD"] } } });
  const { out } = run("migrate", "openclaw", "--apply", ...bareOwner, "--owner-user", "U09FU0EL0JD");
  assert.deepEqual(check(out, "owner-principal"), { id: "owner-principal", status: "pass", detail: "Verified owner slack:T1:U09FU0EL0JD (slack D0OWNER)" });
  assert.deepEqual(readCronJobs(dbPath).map(({ creatorPrincipal }) => [creatorPrincipal?.principal.workspaceId, creatorPrincipal?.principal.userId]), [["T1", "U09FU0EL0JD"]]);
  assert.equal(check(run("migrate", "openclaw", ...bareOwner, "--owner-user", "UNOTADMIN").out, "owner-principal")?.status, "fail");
});

const slackOpenClaw = { commands: { ownerAllowFrom: ["U1"] },
  channels: { slack: { enabled: true, botToken: "sk-oc-SECRET", appToken: { source: "env", id: "OC_APP_TOKEN" }, dmPolicy: "allowlist", allowFrom: ["U1", "U5"] } } };
const bareOwnerConfig = { identities: { owner: ["U1"] }, cron: { enabled: false, heartbeat: { enabled: false } },
  permissions: { cron: { allowFrom: ["*"], allowCommandPayload: ["*"], manageAll: ["*"] } },
  plugins: [{ id: "ooda-slack", package: "@fixture/ooda-slack", enabled: false, config: { appToken: "${MIGRATE_SET_SECRET}" } }] };

test("--apply writes scoped access, canonical owners and channel settings from openclaw.json, never its tokens", (t) => {
  const { configPath, dbPath, run, tree } = home(t, { jobs: [agentJob("one", { delivery: { mode: "announce", channel: "last", target: "owner" } })],
    config: bareOwnerConfig, openclawConfig: slackOpenClaw });
  const before = [fs.readFileSync(configPath, "utf8"), tree()];
  const dry = run("migrate", "openclaw", "--slack-workspace", "T1").out;
  assert.deepEqual([fs.readFileSync(configPath, "utf8"), tree()], before, "a dry run writes nothing");
  assert.equal(check(dry, "wildcard-authority")?.status, "pass");
  const { code, out } = run("migrate", "openclaw", "--slack-workspace", "T1", "--apply");
  assert.equal(code, 0, JSON.stringify(out.checks));
  assert.deepEqual([...out.applied.config].sort(), Object.keys(dry.configMigration.changes).sort());
  assert.equal(fs.readFileSync(out.applied.configBackup, "utf8"), before[0]);
  const written = JSON.parse(fs.readFileSync(configPath, "utf8"));
  const me = "slack:T1:U1";
  assert.deepEqual(written.identities.owner, [me]);
  assert.deepEqual(written.permissions, { admin: [me], cron: { allowFrom: [me], allowCommandPayload: [me], manageAll: [me] } });
  assert.deepEqual(written.toolAccess, [{ who: [me], policy: "full" }, { who: ["*"], policy: "openclaw-member" }]);
  assert.deepEqual([written.plugins[0].config.appToken, written.plugins[0].config.botToken, written.plugins[0].config.allowFrom],
    ["${MIGRATE_SET_SECRET}", "${SLACK_BOT_TOKEN}", ["U1", "U5"]]);
  assert.equal(written.api.token, "${MIGRATE_SET_SECRET}", "authored expressions stay verbatim");
  // No ownerDelivery anywhere: the one verified owner's own handle becomes it, so an owner-bound job is not switched off.
  assert.deepEqual(written.ownerDelivery, { medium: "slack", channelId: "U1" });
  const [job] = readCronJobs(dbPath);
  assert.deepEqual([job.deliveryMode, job.deliveryMedium, job.deliveryChannel], ["announce", "slack", "U1"]);
  assert.deepEqual(effectiveTools(run, "one").includes("process"), true, "an imported job keeps its tools under the new toolAccess");
  assert.deepEqual(run("migrate", "openclaw").out.configMigration.changes, {}, "a second run has nothing left to change");
});

test("--config-mode off only repairs bare owners; an unknown workspace moves them to permissions.admin", (t) => {
  const { run } = home(t, { jobs: [], config: bareOwnerConfig, openclawConfig: slackOpenClaw });
  assert.deepEqual(run("migrate", "openclaw", "--config-mode", "off", "--slack-workspace", "T1").out.configMigration.changes, { "identities.owner": ["slack:T1:U1"] });
  const unknown = run("migrate", "openclaw", "--config-mode", "off", "--owner-medium", "slack", "--owner-channel", "D0OWNER").out;
  assert.deepEqual(unknown.configMigration.changes, { "identities.owner": [], "permissions.admin": ["U1"] });
  assert.match(check(unknown, "owner-principal")!.detail, /--slack-workspace/);
  assert.equal(run("migrate", "openclaw", "--config-mode", "maybe").code, 2);
  assert.equal(run("migrate", "openclaw", "--slack-workspace", "acme").code, 2);
});

test("an unreadable openclaw.json fails the preflight without quoting it", (t) => {
  const { openclaw, run } = home(t, { jobs: [] });
  fs.writeFileSync(path.join(openclaw, "openclaw.json"), '{"botToken": "sk-oc-SECRET" oops');
  assert.equal(check(run("migrate", "openclaw").out, "openclaw-config")?.status, "fail");
});

test("a generated toolAccess names existing jobs it would disarm, and --update-existing never adopts them", (t) => {
  const { dbPath, run, writeJobs } = home(t, { jobs: [agentJob("both"), agentJob("ooda-only")], openclawConfig: slackOpenClaw });
  assert.equal(run("migrate", "openclaw", "--config-mode", "off", "--apply", ...owner).out.applied.imported.length, 2);
  assert.ok(readCronJobs(dbPath).every(({ toolCap, policyName }) => toolCap === undefined && policyName === undefined));
  writeJobs([agentJob("both")]);
  assert.match(check(run("migrate", "openclaw", ...owner).out, "legacy-cron-tools")!.detail, /2 existing OODA job\(s\) without tools: .*ooda-only/);
  const { out } = run("migrate", "openclaw", "--apply", "--update-existing", ...owner);
  assert.deepEqual(out.applied.updated, ["both"]);
  for (const job of readCronJobs(dbPath)) {
    assert.equal(job.policyName, undefined, job.id);
    assert.deepEqual(effectiveTools(run, job.id), [], job.id);
  }
  assert.equal(check(out, "legacy-cron-tools")?.status, "warn");
});

test("script jobs, output limits and Slack-bound sessions survive; what cannot map is a named warning", (t) => {
  const script = (id: string, source: string, extra: Job = {}) => agentJob(id, { payload: { kind: "script", script: source, timeoutSeconds: 0, outputMaxBytes: 100 }, ...extra });
  const thread = "session:agent:main:slack:channel:c0ck792lfgv:thread:1796762061.340989";
  const quiet = { delivery: { mode: "announce", channel: "last" } };
  const { dbPath, configPath, run, writeJobs } = home(t, { config: { ownerDelivery: { medium: "slack", channelId: "D0OWNER" } }, jobs: [
    script("one-command", 'await tools.exec({ command: "printf \\"hi\\"" });'),
    script("logic", "const r = await tools.exec({ command: 'date' });\nreturn json(r);"),
    script("dynamic", 'await tools.exec({ command: `echo ${name}` });'),
    script("unreachable", "return\nawait tools.exec({ command: 'date' })"),
    script("literal", "const out = await tools.exec({ command: 'date' }); return out;"),
    agentJob("heartbeat-main"),
    agentJob("invalid", { payload: { kind: "command", argv: ["date"], noOutputTimeoutSeconds: -1, outputMaxBytes: 0.5 } }),
    agentJob("fraction", { payload: { kind: "command", argv: ["date"], noOutputTimeoutSeconds: 1.5, outputMaxBytes: null } }),
    agentJob("nullable", { payload: { kind: "agentTurn", message: "hi", noOutputTimeoutSeconds: null, outputMaxBytes: null } }),
    agentJob("agent-limits", { payload: { kind: "agentTurn", message: "hi", noOutputTimeoutSeconds: 0, outputMaxBytes: 0 } }),
    agentJob("limits", { payload: { kind: "command", argv: ["date"], noOutputTimeoutSeconds: 90, outputMaxBytes: 0 } }),
    agentJob("bound", { sessionTarget: thread, ...quiet }), agentJob("dm", { sessionTarget: "session:agent:main:slack:direct:u1" }),
    agentJob("hook", { delivery: { mode: "webhook", to: "https://example.com" } }),
  ] });
  const { out, code } = run("migrate", "openclaw", "--apply", "--owner-user", "U1");
  assert.equal(code, 4, "manual review is required even though other jobs import");
  assert.deepEqual(out.applied.failed, []);
  const jobs = Object.fromEntries(readCronJobs(dbPath).map((job) => [job.id, job]));
  assert.deepEqual([jobs["one-command"].payloadKind, jobs["one-command"].payloadText, jobs["one-command"].timeoutSec], ["command", 'printf "hi"', 0]);
  assert.equal(jobs.literal.payloadText, "date");
  assert.equal(out.configMigration.changes["cron.heartbeat.enabled"], false);
  for (const id of ["logic", "dynamic", "unreachable"]) {
    assert.equal(jobs[id], undefined, id);
    const reason = out.applied.skipped.find((job: Job) => job.id === id).reason;
    assert.match(reason, /manual review/i);
    assert.doesNotMatch(reason, /requires a command payload/);
  }
  assert.equal(JSON.parse(fs.readFileSync(configPath, "utf8")).cron.heartbeat.enabled, false);
  assert.deepEqual([jobs.fraction.noOutputTimeoutSec, jobs.fraction.outputMaxBytes], [1.5, undefined]);
  assert.deepEqual([jobs.nullable.noOutputTimeoutSec, jobs.nullable.outputMaxBytes], [undefined, undefined]);
  for (const id of ["invalid", "agent-limits"]) {
    assert.equal(jobs[id], undefined);
    assert.match(out.applied.skipped.find((job: Job) => job.id === id).reason, /noOutputTimeoutSeconds.*outputMaxBytes/);
  }
  assert.deepEqual([jobs.limits.noOutputTimeoutSec, jobs.limits.outputMaxBytes], [90, 0], "0 stays an explicit no-limit");
  const { bound, dm } = jobs;
  assert.equal(bound.sessionTarget, "slack:channel:C0CK792LFGV:thread:1796762061.340989");
  assert.deepEqual([bound.deliveryMedium, bound.deliveryChannel, bound.deliveryThreadTs], ["slack", "D0OWNER", null], "Slack is disabled, so announce to the owner");
  assert.deepEqual([bound.creatorPrincipal?.principal.channelId, bound.creatorPrincipal?.principal.threadId, bound.creatorPrincipal?.principal.chatType],
    ["C0CK792LFGV", "1796762061.340989", "channel"]);
  assert.equal(dm.sessionTarget, "isolated");
  const targets = check(out, "cron-targets")!;
  assert.equal(targets.status, "warn");
  assert.match(targets.detail, /job dm \(dm\): sessionTarget "session:agent:main:slack:direct:u1": runs isolated/);
  assert.match(targets.detail, /job hook \(hook\): delivery\.mode "webhook": .*delivery is off/);
  assert.doesNotMatch(targets.detail, /job bound/);
  writeJobs([agentJob("dm", { sessionTarget: thread, ...quiet })]);
  const update = run("migrate", "openclaw", "--apply", "--update-existing", "--owner-user", "U1");
  assert.match(update.out.applied.skipped[0].reason, /stored creator context/);
  assert.equal(readCronJobs(dbPath).find(({ id }) => id === "dm")?.sessionTarget, "isolated");
});

test("an enabled heartbeat-main already imported with config off disables the built-in heartbeat on rerun", (t) => {
  const { run, configPath } = home(t, { jobs: [agentJob("heartbeat-main")] });
  const first = run("migrate", "openclaw", "--apply", "--config-mode", "off", ...owner);
  assert.deepEqual(first.out.applied.imported, ["heartbeat-main"]);
  assert.equal(run("migrate", "openclaw", ...owner).out.configMigration.changes["cron.heartbeat.enabled"], false);
  const { out } = run("migrate", "openclaw", "--apply", ...owner);
  assert.deepEqual(out.applied.skipped, [{ id: "heartbeat-main", reason: "exists" }]);
  assert.equal(JSON.parse(fs.readFileSync(configPath, "utf8")).cron.heartbeat.enabled, false);
});

test("a skipped heartbeat-main update leaves the built-in heartbeat alone", (t) => {
  const { run, writeJobs, configPath } = home(t, { jobs: [agentJob("existing")] });
  assert.deepEqual(run("migrate", "openclaw", "--apply", ...owner).out.applied.imported, ["existing"]);
  writeJobs([agentJob("existing", { name: "heartbeat-main", sessionTarget: "agent:main:slack:channel:C42" })]);
  const { out } = run("migrate", "openclaw", "--apply", "--update-existing", ...owner);
  assert.match(out.applied.skipped[0].reason, /stored creator context/);
  assert.equal(out.configMigration.changes["cron.heartbeat.enabled"], undefined);
  assert.equal(JSON.parse(fs.readFileSync(configPath, "utf8")).cron.heartbeat?.enabled, undefined);
});

test("cron preflight reads committed jobs while the live WAL has an active writer", t => {
  const { openclaw, run } = home(t, { jobs: [] });
  writeOpenClawDb(openclaw, []);
  const db = new DatabaseSync(path.join(openclaw, "state", "openclaw.sqlite"));
  try {
    db.exec("PRAGMA journal_mode=WAL");
    const insert = db.prepare("INSERT INTO cron_jobs VALUES (?, ?, 1, 'main', 'agentTurn', ?)");
    insert.run("committed", "committed", JSON.stringify(agentJob("committed")));
    db.exec("BEGIN IMMEDIATE");
    insert.run("pending", "pending", JSON.stringify(agentJob("pending")));
    const { out } = run("migrate", "openclaw", ...owner);
    assert.equal(check(out, "openclaw-jobs")?.status, "pass");
    assert.deepEqual(out.cronAudit.map((job: Job) => job.id), ["committed"]);
  } finally { db.close(); }
});
