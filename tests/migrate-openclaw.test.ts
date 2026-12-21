import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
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

function home(t: TestContext, { jobs = DEFAULT_JOBS, config = {} }: { jobs?: Job[]; config?: Record<string, unknown> } = {}) {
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

test("imports honor the default cron.policyName ceiling, and an explicit toolsAllow blocks import", (t) => {
  const { dbPath, run } = home(t, {
    jobs: [agentJob("scoped"), agentJob("allowlisted", { payload: { kind: "agentTurn", message: "x", toolsAllow: ["web_fetch"] } })],
    config: { cron: { enabled: false, policyName: "narrow" }, toolPolicies: { narrow: { allow: ["read_file"] } } },
  });
  const dry = run("migrate", "openclaw", ...owner);
  assert.equal(check(dry.out, "job-mapping")?.status, "fail");
  assert.match(check(dry.out, "job-mapping")!.detail, /openclaw job allowlisted \(allowlisted\): payload\.toolsAllow restricts/);
  const { out } = run("migrate", "openclaw", "--apply", ...owner);
  assert.deepEqual(out.applied.imported, ["scoped"]);
  assert.deepEqual(out.applied.skipped.map(({ id }: { id: string }) => id), ["allowlisted"]);
  const [job] = readCronJobs(dbPath);
  assert.deepEqual([job.id, job.policyName, job.toolCap, job.creatorPrincipal?.principal.userId], ["scoped", "narrow", ["read_file"], "U1"]);
  const effective = run("tools", "--cron", "scoped").out.tools
    .filter(({ access }: { access: string }) => access !== "denied").map(({ tool }: { tool: string }) => tool);
  assert.deepEqual(effective, ["read_file"]);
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
