import assert from "node:assert/strict";
import { access, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { setImmediate as nextTick } from "node:timers/promises";
import { test, type TestContext } from "node:test";
import { Check } from "typebox/value";
import { defaultConfig } from "../src/config.ts";
import { OodaEngine } from "../src/core/engine.ts";
import { HarnessEventBus } from "../src/core/events.ts";
import { CronScheduler } from "../src/cron/scheduler.ts";
import { createCronTools } from "../src/cron/tools.ts";
import { StateDb } from "../src/store/db.ts";
import { SubagentManager } from "../src/subagents/manager.ts";
import { createSubagentAndSessionTools } from "../src/subagents/tools.ts";
import { ToolRegistry } from "../src/tools/registry.ts";
import { OodaTranscriptReader } from "../src/store/transcript-reader.ts";
import type { ChildLifecycleEvent, ChildRunInfo, EphemeralSessionEndedEvent, OodaRunner, ToolCallContext, RunnerTurnRequest as TurnRequest, RunnerTurnResult as TurnResult } from "@unblocklabs/ooda-sdk";

async function fixture(t: TestContext) {
  const workspace = await mkdtemp(join(tmpdir(), "ooda-cron-child-test-"));
  const cfg = defaultConfig();
  cfg.agent.workspace = workspace;
  cfg.agent.stateDir = workspace;
  cfg.agent.bootstrapFiles = [];
  cfg.runtime.backend = "fixture";
  cfg.cron.heartbeat.enabled = false;
  const db = new StateDb(join(workspace, "ooda.db"));
  const transcripts = new OodaTranscriptReader(db.dbPath, cfg.agent.id);
  const registry = new ToolRegistry(cfg);
  const bus = new HarnessEventBus();
  const engine = new OodaEngine(cfg, db, transcripts, registry);
  const subagents = new SubagentManager(cfg, db, engine, bus);
  const requests: TurnRequest[] = [];
  const steering: Array<[string, string]> = [];
  let respond = async (_req: TurnRequest): Promise<{ text: string; aborted?: boolean }> => ({ text: "Agent output" });
  const runner: OodaRunner = {
    id: "fixture",
    capabilities: { supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: true,
      enforcesHarnessToolList: true, supportsImages: false },
    async runTurn(req): Promise<TurnResult> {
      requests.push(req);
      let stop: (() => void) | undefined;
      try {
        const cancelled = new Promise<{ text: string; aborted: true }>((resolve) => {
          stop = () => resolve({ text: "", aborted: true });
          if (req.signal?.aborted) stop();
          else req.signal?.addEventListener("abort", stop, { once: true });
        });
        return { runId: req.runId, sessionId: req.sessionId, runner: "fixture", model: req.model ?? cfg.runtime.model,
          durationMs: 0, ...await Promise.race([respond(req), cancelled]) };
      } finally {
        if (stop) req.signal?.removeEventListener("abort", stop);
      }
    },
    async steer(sessionId, text) { steering.push([sessionId, text]); return true; },
    async abort() { return true; },
    async dispose() {},
  };
  engine.registerRunner(runner);
  const deliveries: Array<[string, string, string | undefined]> = [];
  const scheduler = new CronScheduler(cfg, db, engine, async (job, _run, text) => {
    deliveries.push([job.deliveryChannel!, text, job.deliveryThreadTs ?? undefined]);
  }, bus);
  registry.registerMany(createCronTools(scheduler, cfg));
  registry.registerMany(createSubagentAndSessionTools(subagents, engine, transcripts, cfg));
  const principal = { medium: "slack", channelId: "C1", threadId: "102.1", userId: "alice", chatType: "channel" } as const;
  const parent = db.ensureSession({ sessionKey: "slack:C1:102.1", principal, title: "Launch planning" });
  const ctx: ToolCallContext = { sessionId: parent.sessionId, sessionKey: parent.sessionKey,
    runId: "parent-turn", workspace, principal, agentId: cfg.agent.id, lane: "user", conversationId: parent.conversationId };
  const call = (name: string, params: Record<string, unknown>, userId = "alice") =>
    registry.execute(name, params, { ...ctx, principal: { ...principal, userId } });
  t.after(async () => {
    scheduler.stop();
    const live = subagents.list().filter((child) => child.status === "running");
    await Promise.all(live.map((child) => subagents.kill(child.runId)));
    await Promise.all(live.map((child) => subagents.wait(child.runId, 1000)));
    await engine.dispose();
    await scheduler.drain();
    transcripts.close();
    db.close();
    await rm(workspace, { recursive: true, force: true });
  });
  return { cfg, db, bus, engine, subagents, scheduler, requests, deliveries, steering, call, parent, registry, ctx,
    setResponse: (next: typeof respond) => { respond = next; } };
}

function gate() {
  let release!: () => void;
  const done = new Promise<void>((resolve) => { release = resolve; });
  return { done, release };
}

test("cron resolves wall time and durations; an overlapping poll never repeats a one-shot turn", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const now = Date.parse("2026-01-15T14:29:50Z");
  t.mock.timers.enable({ apis: ["Date", "setInterval"], now });
  f.cfg.cron.pollIntervalMs = 100;
  const agent = { payloadKind: "agentTurn", payloadText: "Review the release" } as const;
  for (const [scheduleExpr, next] of [["30 9 * * *", "14:30:00"], ["15 30 9 * * *", "14:30:15"]]) {
    const job = f.scheduler.upsertJob({ ...agent, scheduleKind: "cron", scheduleExpr, timezone: "America/New_York" });
    assert.equal(job.nextRunAt, Date.parse(`2026-01-15T${next}Z`));
  }
  for (const [scheduleExpr, seconds] of [["300", 300], ["5m", 300], ["1h", 3600], ["30s", 30]] as const) {
    const job = f.scheduler.upsertJob({ ...agent, scheduleKind: "every", scheduleExpr });
    assert.equal(job.nextRunAt, now + seconds * 1000);
  }
  const pending = gate();
  const entered = gate();
  const ephemeral: EphemeralSessionEndedEvent[] = [];
  f.bus.on("session.ephemeralEnded", (event) => { ephemeral.push(event); });
  f.setResponse(async () => { entered.release(); await pending.done; return { text: "Shipped" }; });
  const at = new Date(now + 1000).toISOString();
  const job = f.scheduler.upsertJob({ ...agent, scheduleKind: "at", scheduleExpr: at,
    runner: "fixture", model: "release-model", thinking: "xhigh", deliveryMode: "announce", deliveryChannel: "C2", deliveryThreadTs: "50.2" });
  assert.equal(job.nextRunAt, Date.parse(at));
  f.scheduler.start();
  t.mock.timers.tick(900);
  assert.equal(f.scheduler.listRuns(job.id).length, 0);
  const sql = new DatabaseSync(f.db.dbPath);
  t.after(() => sql.close());
  sql.exec("CREATE TRIGGER fail_cron_claim BEFORE INSERT ON cron_runs BEGIN SELECT RAISE(ABORT, 'test claim failure'); END");
  const errors = t.mock.method(console, "error", () => {});
  t.mock.timers.tick(100);
  assert.equal(errors.mock.callCount(), 1);
  assert.equal(f.scheduler.getJob(job.id)?.nextRunAt, Date.parse(at));
  assert.equal(f.scheduler.getJob(job.id)?.enabled, true);
  assert.equal(f.scheduler.listRuns(job.id).length, 0);
  sql.exec("DROP TRIGGER fail_cron_claim");
  t.mock.timers.tick(100);
  await entered.done;
  t.mock.timers.tick(500);
  await assert.rejects(f.scheduler.runNow(job.id), /already running/);
  const [running] = f.scheduler.listRuns(job.id);
  assert.equal(running.status, "running");
  assert.equal(f.scheduler.getJob(job.id)?.enabled, false);
  assert.equal(f.scheduler.getJob(job.id)?.nextRunAt, null);
  assert.deepEqual(ephemeral, []);
  assert.equal(f.requests.length, 1);
  assert.equal(f.requests[0].sessionKey, `cron:${job.id}:${running.id}`);
  assert.equal(f.requests[0].model, "release-model");
  assert.equal(f.requests[0].thinkingLevel, "xhigh");
  assert.equal(f.requests[0].principal.chatType, "channel");
  pending.release();
  await nextTick();
  assert.equal(f.scheduler.getJob(job.id)?.enabled, false);
  assert.equal(f.scheduler.getJob(job.id)?.nextRunAt, null);
  assert.equal(f.scheduler.listRuns(job.id)[0].status, "ok");
  assert.deepEqual(ephemeral, [{ sessionId: f.requests[0].sessionId, sessionKey: f.requests[0].sessionKey, lane: "cron" }]);
  assert.deepEqual(f.deliveries, [["C2", "Shipped", "50.2"]]);
  t.mock.timers.tick(1000);
  assert.equal(f.scheduler.listRuns(job.id).length, 1);
});

test("command cron executes in the workspace without a model and records failures", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "5m", payloadKind: "command",
    payloadText: 'printf "%s" "$(basename "$PWD")"; printf warning >&2; exit 7' });
  const run = await f.scheduler.runNow(job.id);
  assert.equal(run.status, "error");
  assert.deepEqual(run.command, { stdout: basename(f.cfg.agent.workspace), stderr: "warning", exitCode: 7, signal: null });
  assert.equal(f.scheduler.listRuns(job.id)[0].summary, `${basename(f.cfg.agent.workspace)}\nwarning`);
  assert.match(f.scheduler.listRuns(job.id)[0].error ?? "", /code 7/);
  assert.equal(f.requests.length, 0);
  assert.equal(run.sessionId, null);
});

test("cron trigger skips without waking, persists state, and wakes with its reason or error", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const id = "sensor";
  const payloadText = "Review the queue";
  const added = await f.call("cron", {
    action: "add", id, scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn", payloadText,
    deliveryMode: "announce", deliveryThreadId: "preferred", deliveryThreadTs: "legacy", thinking: "low",
    triggerState: { count: 0 },
    triggerScript: `
      const { stdout, stderr, aggregated, exitCode } = await exec({
        command: 'printf "%s" "$(basename "$PWD")"; printf warning >&2',
        cwd: ".", timeoutSeconds: 2, yieldMs: 10,
      });
      if (exitCode !== 0 || stderr !== "warning" || !aggregated.includes(stdout)) throw Error("exec failed");
      const count = trigger.state.count + 1;
      return { fire: count === 2, state: { count }, message: stdout };
    `,
  });
  assert.equal(added.isError, false);
  for (const res of [added, await f.call("cron", { action: "get", id })]) {
    const { job } = JSON.parse(res.content[0].type === "text" ? res.content[0].text : "");
    assert.equal(job.deliveryThreadId, "preferred");
    assert.equal(job.deliveryThreadTs, "preferred");
  }
  const runFromTool = async () => {
    const receipt = await f.call("cron", { action: "run", id });
    assert.equal(receipt.isError, false);
    return receipt.details?.run as Awaited<ReturnType<CronScheduler["runNow"]>>;
  };
  const skipped = await runFromTool();
  assert.equal(skipped.status, "skipped");
  assert.equal(skipped.sessionId, null);
  assert.equal(skipped.triggerFired, false);
  assert.equal(skipped.triggerStateUpdated, true);
  assert.deepEqual(skipped.triggerState, { count: 1 });
  assert.equal(f.scheduler.listRuns(id)[0]?.status, "skipped");
  assert.deepEqual(f.scheduler.getJob(id)?.triggerState, { count: 1 });
  assert.equal(f.requests.length, 0);
  assert.equal(f.deliveries.length, 0);

  const fired = await runFromTool();
  assert.equal(fired.status, "ok");
  assert.equal(fired.triggerFired, true);
  assert.equal(fired.triggerStateUpdated, true);
  assert.deepEqual(fired.triggerState, { count: 2 });
  assert.equal(f.requests[0]?.prompt, `${payloadText}\n\n[Trigger wake reason]\n${basename(f.cfg.agent.workspace)}`);
  assert.equal(f.requests[0]?.thinkingLevel, "low");
  assert.deepEqual(f.scheduler.getJob(id)?.triggerState, { count: 2 });
  assert.deepEqual(f.deliveries, [["C1", "Agent output", "preferred"]]);

  for (const triggerScript of ['throw Error("sensor offline")', 'return { fire: "yes" }']) {
    assert.equal((await f.call("cron", { action: "update", id, triggerScript })).isError, false);
    assert.equal((await f.scheduler.runNow(id)).status, "ok");
    assert.match(f.requests.at(-1)?.prompt ?? "", /^Review the queue\n\n\[Trigger error — fail-open\]/);
  }
  assert.match(f.requests[1]?.prompt ?? "", /sensor offline/);
  assert.deepEqual(f.scheduler.getJob(id)?.triggerState, { count: 2 });
});

test("cron test evaluates only the gate and writes only changed state on request", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "1h", payloadKind: "command",
    payloadText: "touch unexpected-payload", deliveryMode: "announce", deliveryMedium: "slack", deliveryChannel: "C1",
    triggerScript: `return { fire: true, message: "ready", state: { checked: true } }`,
  });
  const dry = await f.scheduler.testJob(job.id);
  assert.deepEqual(dry.gate, { hasTrigger: true, fire: true, message: "ready", stateBefore: null,
    stateAfter: { checked: true }, stateChanged: true, stateWritten: false, error: null, durationMs: dry.gate.durationMs });
  assert.deepEqual(f.scheduler.getJob(job.id), { ...job, triggerState: null });
  const checked = await f.scheduler.testJob(job.id, { persistState: true });
  assert.equal(checked.gate.stateWritten, true);
  assert.deepEqual(f.scheduler.getJob(job.id)?.triggerState, { checked: true });
  const unchanged = await f.scheduler.testJob(job.id, { persistState: true });
  assert.equal(unchanged.gate.stateChanged, false);
  assert.equal(unchanged.gate.stateWritten, false);
  f.scheduler.upsertJob({ id: job.id, triggerScript: 'return { fire: true, state: { stale: true } }' });
  const stale = f.scheduler.testJob(job.id, { persistState: true });
  f.scheduler.upsertJob({ id: job.id, triggerState: { checked: false } });
  const staleGate = (await stale).gate;
  assert.equal(staleGate.stateChanged, true);
  assert.equal(staleGate.stateWritten, false);
  assert.deepEqual(f.scheduler.getJob(job.id)?.triggerState, { checked: false });
  f.scheduler.upsertJob({ id: job.id, payloadKind: "agentTurn", triggerScript: 'throw Error("sensor offline")' });
  const failed = await f.scheduler.testJob(job.id, { persistState: true });
  assert.equal(failed.gate.error, "sensor offline");
  assert.equal(failed.gate.stateWritten, false);
  f.scheduler.upsertJob({ id: job.id, triggerScript: null });
  const noTrigger = await f.scheduler.testJob(job.id);
  assert.equal(noTrigger.gate.hasTrigger, false);
  assert.equal(noTrigger.gate.fire, true);
  const toolTest = await f.call("cron", { action: "test", id: job.id, sampleText: "", persistState: true });
  assert.equal(toolTest.isError, false);
  assert.deepEqual(toolTest.details?.delivery, { mode: "announce", medium: "slack", target: { channelId: "C1", threadId: null },
    resolved: false, error: null, suppressesNoReply: true, wouldDeliverSample: false });
  const openGate = await f.scheduler.testJob(f.scheduler.upsertJob({ ...job, id: "agent-gate", payloadKind: "agentTurn" }).id);
  assert.equal(openGate.gate.fire, true);
  assert.equal(f.requests.length, 0);
  assert.equal(f.deliveries.length, 0);
  assert.deepEqual(f.scheduler.listRuns(), []);
  await assert.rejects(access(join(f.cfg.agent.workspace, "unexpected-payload")), { code: "ENOENT" });
});

test("trigger shell deadlines are honored and stuck scripts fail open", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.cron.triggerTimeoutSec = 1;
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn",
    payloadText: "Check sensors",
    triggerScript: `const { exitCode } = await exec({ command: "sleep 3", timeoutSeconds: 0.1 });
      return { fire: exitCode !== null, state: { exitCode } };`,
  });
  assert.equal((await f.scheduler.runNow(job.id)).status, "skipped");
  assert.deepEqual(f.scheduler.getJob(job.id)?.triggerState, { exitCode: null });

  f.scheduler.upsertJob({ id: job.id, triggerScript: "await Promise.resolve(); while (true) {}" });
  assert.equal((await f.scheduler.runNow(job.id)).status, "ok");
  assert.match(f.requests[0]?.prompt ?? "", /\[Trigger error — fail-open\]\n.*timed out/i);
});

test("per-job cron timeout stops commands and overrides the runner deadline, including zero", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const add = { action: "add", scheduleKind: "every", scheduleExpr: "1h", timeoutSec: 1 };
  assert.equal((await f.call("cron", { ...add, id: "slow-shell", payloadKind: "command",
    payloadText: "printf started; sleep 3 & wait; printf finished",
  })).isError, false);
  const command = await f.scheduler.runNow("slow-shell");
  assert.equal(command.status, "error");
  assert.match(command.error ?? "", /timed out/i);
  assert.equal(command.summary, "started");
  assert.equal(f.requests.length, 0);

  const job = f.scheduler.upsertJob({ id: "slow-agent", scheduleKind: "every", scheduleExpr: "1h", timeoutSec: 0.1,
    payloadKind: "agentTurn", payloadText: "Check the queue" });
  f.setResponse(() => new Promise(() => {}));
  const turn = await f.scheduler.runNow(job.id);
  assert.equal(turn.status, "error");
  assert.match(turn.error ?? "", /timed out/i);
  assert.equal(f.requests[0]?.signal?.aborted, true);

  f.cfg.runtime.timeoutSec = 0.05;
  f.setResponse(async () => {
    await new Promise((resolve) => setTimeout(resolve, 150));
    return { text: "Completed" };
  });
  f.scheduler.upsertJob({ id: job.id, timeoutSec: 0 });
  assert.equal((await f.scheduler.runNow(job.id)).status, "ok");
});

test("opening a v2 database twice preserves cron rows and adds nullable trigger, timeout and thinking fields", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-cron-migration-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const filename = join(dir, "ooda.db");
  new StateDb(filename).close();
  const old = new DatabaseSync(filename);
  try {
    const columns = old.prepare("PRAGMA table_info(cron_jobs)").all();
    for (const name of ["trigger_script", "trigger_state_json", "timeout_sec", "thinking"]) {
      if (columns.some((column) => column.name === name)) old.exec(`ALTER TABLE cron_jobs DROP COLUMN ${name}`);
    }
    old.exec(`INSERT INTO cron_jobs (id, name, enabled, schedule_kind, schedule_expr, timezone,
      payload_kind, payload_text, session_target, delivery_mode, created_at, updated_at, next_run_at)
      VALUES ('legacy', 'Legacy', 1, 'every', '1h', 'UTC', 'agentTurn', 'Keep me', 'isolated', 'none', 1, 1, 42)`);
  } finally {
    old.close();
  }
  for (let i = 0; i < 2; i++) {
    const upgraded = new StateDb(filename);
    try {
      const job = upgraded.getCronJob("legacy");
      assert.ok(job);
      assert.equal(job.payloadText, "Keep me");
      assert.equal(job.nextRunAt, 42);
      assert.equal(job.triggerScript, null);
      assert.deepEqual(job.triggerState, i === 0 ? null : { count: 4 });
      assert.equal(job.timeoutSec, i === 0 ? null : 0);
      assert.equal(job.thinking, i === 0 ? null : "max");
      if (i === 0) upgraded.upsertCronJob({ ...job, triggerState: { count: 4 }, timeoutSec: 0, thinking: "max" });
    } finally {
      upgraded.close();
    }
  }
});

test("an interval cron skips missed ticks without shifting cadence and can target an existing session", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const now = Date.parse("2026-01-15T14:29:50Z");
  t.mock.timers.enable({ apis: ["Date", "setInterval"], now });
  f.cfg.cron.pollIntervalMs = 100;
  const pending = gate();
  const entered = gate();
  const ephemeral: EphemeralSessionEndedEvent[] = [];
  f.bus.on("session.ephemeralEnded", (event) => { ephemeral.push(event); });
  f.setResponse(async () => { entered.release(); await pending.done; return { text: "Finished" }; });
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "1s", payloadKind: "agentTurn",
    payloadText: "Check this thread", sessionTarget: f.parent.sessionId });
  f.scheduler.start();
  t.mock.timers.tick(1000);
  await entered.done;
  assert.equal(f.scheduler.listRuns(job.id)[0].status, "running");
  assert.equal(f.scheduler.getJob(job.id)?.nextRunAt, now + 2000);
  t.mock.timers.tick(1400);
  pending.release();
  await nextTick();
  assert.equal(f.scheduler.getJob(job.id)?.lastStatus, "ok");
  assert.equal(f.scheduler.getJob(job.id)?.nextRunAt, now + 3000);
  assert.equal(f.requests.length, 1);
  assert.equal(f.requests[0].sessionId, f.parent.sessionId);
  assert.equal(f.requests[0].sessionKey, f.parent.sessionKey);
  const main = f.scheduler.upsertJob({ scheduleKind: "at", scheduleExpr: new Date(now + 100).toISOString(),
    payloadKind: "agentTurn", payloadText: "Reuse the cron session", sessionTarget: "main" });
  assert.ok((await f.scheduler.runNow(main.id)).sessionId);
  assert.equal(f.scheduler.getJob(main.id)?.nextRunAt, main.nextRunAt, "manual run must not consume a scheduled slot");
  assert.deepEqual(ephemeral, []);
});

test("heartbeat skips missing and comments-only files, runs real instructions, and uses the configured timer file", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "1h", payloadKind: "heartbeat",
    sessionTarget: "main", deliveryMode: "announce", deliveryChannel: "C2", thinking: "medium" });
  assert.equal((await f.scheduler.runNow(job.id)).status, "skipped");
  const file = join(f.cfg.agent.workspace, "HEARTBEAT.md");
  await writeFile(file, "# Heartbeat\n<!-- add checks\n here -->\n");
  assert.equal((await f.scheduler.runNow(job.id)).status, "skipped");
  assert.equal(f.requests.length, 0);
  await writeFile(file, "Check the queue");
  f.setResponse(async () => ({ text: " HEARTBEAT_OK\n" }));
  assert.equal((await f.scheduler.runNow(job.id)).status, "ok");
  assert.equal(f.requests[0].prompt, "Check the queue");
  assert.equal(f.requests[0].sessionKey, `cron:${job.id}:main`);
  assert.equal(f.requests[0].thinkingLevel, "medium");
  assert.deepEqual(f.deliveries, []);

  f.cfg.cron.heartbeat = { enabled: true, everySec: 1, file: "custom-heartbeat.md", targetChannel: "C3", targetMedium: "test" };
  await writeFile(join(f.cfg.agent.workspace, f.cfg.cron.heartbeat.file), "Check the custom checklist");
  const ready = gate();
  f.setResponse(async () => { ready.release(); return { text: "Custom check passed" }; });
  t.mock.timers.enable({ apis: ["Date", "setTimeout", "setInterval"], now: Date.now() });
  f.scheduler.start();
  t.mock.timers.tick(1000);
  await ready.done;
  await nextTick();
  assert.equal(f.requests[1].prompt, "Check the custom checklist");
  assert.equal(f.requests[1].thinkingLevel, f.cfg.runtime.thinkingLevel);
  assert.deepEqual(f.deliveries, [["C3", "Custom check passed", undefined]]);
  assert.equal(f.scheduler.listRuns().length, 4);
});

test("cron aliases share open defaults and enforce tightened management, command and ownership permissions", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const add = { action: "add", scheduleKind: "every", scheduleExpr: "300", name: "Check" };
  const shell = { payloadKind: "command", payloadText: "printf ready" };
  const agent = { payloadKind: "agentTurn", payloadText: "Check status" };
  assert.equal((await f.call("automations", { ...add, ...shell, id: "open", deliveryMode: "announce" })).isError, false);
  const open = f.scheduler.getJob("open");
  assert.equal(open?.createdBy, "alice");
  assert.equal(open.deliveryChannel, "C1");
  assert.equal(open.deliveryThreadTs, "102.1");
  assert.equal((await f.call("cron", { action: "run", jobId: "open" })).isError, false);
  assert.deepEqual(f.deliveries, [["C1", "ready", "102.1"]]);
  const removed = await f.call("automations", { action: "remove", id: "open" });
  assert.equal(removed.details?.removed, true);
  assert.deepEqual(removed.structuredContent, { removed: true });

  f.cfg.permissions.cron = { allowFrom: ["alice", "bob"], allowCommandPayload: ["bob"], manageAll: [] };
  async function rejects(tool: string, params: Record<string, unknown>, reason: RegExp, userId?: string) {
    const res = await f.call(tool, params, userId);
    assert.equal(res.isError, true);
    assert.match(res.content[0].type === "text" ? res.content[0].text : "", reason);
  }
  await rejects("automations", add, /allowFrom/, "charlie");
  await rejects("cron", { ...add, ...shell }, /allowCommandPayload/);
  await rejects("cron", { ...add, ...agent, triggerScript: "return { fire: false }" }, /allowCommandPayload/);
  assert.equal((await f.call("cron", { ...add, ...agent, id: "owned", createdBy: "bob" })).isError, false);
  assert.equal(f.scheduler.getJob("owned")?.createdBy, "alice");
  await rejects("cron", { action: "update", id: "owned", ...shell }, /allowCommandPayload/);
  await rejects("cron", { action: "update", id: "owned", triggerScript: "return { fire: false }" }, /allowCommandPayload/);
  await rejects("automations", { action: "update", id: "owned", name: "Hijack" }, /access denied/, "bob");
  await rejects("cron", { action: "remove", id: "owned" }, /access denied/, "bob");
  assert.equal((await f.call("cron", { action: "update", id: "owned", name: "Updated" })).isError, false);
  assert.equal(f.scheduler.getJob("owned")?.name, "Updated");
  assert.equal((await f.call("cron", { action: "remove", id: "owned" })).details?.removed, true);
  assert.equal((await f.call("automations", { ...add, ...shell, id: "ops" }, "bob")).isError, false);
  await rejects("cron", { action: "run", id: "ops", ...agent }, /access denied/);
  const scheduled = await f.registry.execute("cron", { ...add, ...shell }, {
    ...f.ctx, principal: { medium: "cron", userId: "alice", chatType: "internal" },
  });
  assert.equal(scheduled.isError, true);
  assert.equal(f.requests.length, 0);
});

test("restricted cron lists and history expose only jobs the caller can get", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  t.mock.timers.enable({ apis: ["Date"], now: Date.now() });
  f.cfg.permissions.cron.manageAll = [];
  f.cfg.permissions.cron.allowCommandPayload = [];
  const schedule = { scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn", payloadText: "Check status" } as const;
  for (const job of [
    { ...schedule, id: "mine", createdBy: "alice" },
    { ...schedule, id: "other", createdBy: "bob" },
    { ...schedule, id: "plugin", createdBy: "alice", ownerPluginId: "plugin" },
    { ...schedule, id: "command", createdBy: "alice", payloadKind: "command" as const, payloadText: "printf ready" },
  ]) {
    f.scheduler.upsertJob(job);
  }
  await f.scheduler.runNow("mine");
  t.mock.timers.tick(1);
  await f.scheduler.runNow("other");
  assert.deepEqual((await f.call("cron", { action: "list" })).details?.jobs, [{ ...f.scheduler.getJob("mine"), deliveryThreadId: null }]);
  assert.deepEqual((await f.call("cron", { action: "runs", jobId: " ", limit: 1 })).details?.runs, f.scheduler.listRuns("mine"));
  for (const id of ["other", "plugin", "command"]) {
    assert.equal((await f.call("cron", { action: "get", id })).isError, true);
    assert.equal((await f.call("cron", { action: "test", id, persistState: true })).isError, true);
    assert.equal((await f.call("cron", { action: "runs", id })).isError, true);
  }
});

test("child tools queue at capacity, forward progress, steer active runs and persist terminal state", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.maxConcurrent = 1;
  const spawned: ChildRunInfo[] = [];
  const progress: Array<Extract<ChildLifecycleEvent, { type: "progress" }>> = [];
  const ended: ChildRunInfo[] = [];
  const ephemeral: EphemeralSessionEndedEvent[] = [];
  f.bus.on("session.ephemeralEnded", (event) => { ephemeral.push(event); });
  f.bus.on("child.lifecycle", (event) => {
    if (event.type === "spawned") spawned.push(event.child);
    else if (event.type === "ended") ended.push(event.child);
    else if (event.type === "progress") progress.push(event);
  });
  f.setResponse(async (req) => {
    req.onEvent?.({ type: "tool_end", toolCallId: "t1", toolName: "read", durationMs: 7, isError: false });
    req.onEvent?.({ type: "status", text: "working" });
    if (req.prompt === "hold") {
      await new Promise<void>((resolve) => {
        if (req.signal?.aborted) resolve();
        else req.signal?.addEventListener("abort", () => resolve(), { once: true });
      });
      return { text: "", aborted: true };
    }
    return { text: "queued work completed" };
  });
  const first = await f.call("sessions_spawn", { task: "hold", label: "first", model: "child-model", thinkingLevel: "low" });
  const blankOptions = { task: "next", label: " ", model: "", backend: "", thinkingLevel: " " };
  const spawnTool = f.registry.list(["sessions_spawn"])[0];
  assert.ok(Check(spawnTool.parameters, blankOptions));
  const second = await f.call("sessions_spawn", blankOptions);
  assert.deepEqual((await f.call("sessions_spawn", { task: " " })).content, [{ type: "text", text: "task is required" }]);
  const third = await f.call("sessions_spawn", { task: "never dispatch" });
  const runId = first.details?.runId;
  const childSessionId = first.details?.childSessionId;
  const queuedId = third.details?.runId;
  assert.ok(typeof runId === "string");
  assert.equal(typeof childSessionId, "string");
  await nextTick();
  assert.equal(first.details?.status, "running");
  assert.equal(second.details?.status, "running");
  assert.equal(spawned.length, 3);
  assert.equal(spawned[0].parentSessionId, f.parent.sessionId);
  await nextTick();
  assert.deepEqual(f.requests.map((req) => req.prompt), ["hold"]);
  assert.equal(f.requests[0].model, "child-model");
  assert.equal(f.requests[0].principal.chatType, "channel");
  assert.equal(f.requests[0].thinkingLevel, "low");
  assert.deepEqual(progress.map((event) => event.toolName ?? event.statusText), ["read", "working"]);
  const list = await f.call("subagents", { action: "list" });
  assert.ok(Array.isArray(list.details?.children));
  assert.equal(list.details.children.length, 3);
  const waiting = await f.call("subagents", { action: "wait", runId, timeoutMs: 0 });
  assert.deepEqual(waiting.details?.child, spawned[0]);
  const ac = new AbortController();
  const waitingUntilAborted = f.subagents.wait(runId, undefined, ac.signal);
  ac.abort();
  assert.equal((await waitingUntilAborted)?.status, "running");
  const active = await f.call("session_status", { sessionId: childSessionId });
  assert.equal(active.details?.running, true);
  assert.equal(active.details?.model, "child-model");
  const nestedCtx = { ...f.ctx, sessionId: String(childSessionId), lane: "subagent" as const };
  const nested = await f.registry.execute("sessions_spawn", { task: "nested child" }, nestedCtx);
  const nestedWait = await f.registry.execute("subagents", { action: "wait", runId: nested.details?.runId }, nestedCtx);
  assert.match(JSON.stringify(nestedWait.content), /holding the only subagent slot/);
  await f.registry.execute("subagents", { action: "kill", runId: nested.details?.runId }, nestedCtx);
  assert.equal((await f.call("subagents", { action: "steer", runId, text: "Focus" })).details?.steered, true);
  assert.equal((await f.call("sessions_send", { sessionId: childSessionId, text: "Narrow it", mode: "steer" })).details?.status, "steered");
  assert.deepEqual(f.steering, [[childSessionId, "Focus"], [childSessionId, "Narrow it"]]);
  assert.equal((await f.call("subagents", { action: "kill", runId: queuedId })).details?.killed, true);
  assert.equal((await f.call("subagents", { action: "kill", runId })).details?.killed, true);
  const all = await f.call("subagents", { action: "wait", runId: " " });
  assert.ok(Array.isArray(all.details?.children));
  assert.equal(all.details.children.length, 3);
  assert.equal(f.requests[0].signal?.aborted, true);
  assert.deepEqual(f.requests.map((req) => req.prompt), ["hold", "next"]);
  assert.deepEqual(ended.map((child) => child.status), ["killed", "killed", "killed", "completed"]);
  assert.equal(f.subagents.get(ended[3].runId)?.resultText, "queued work completed");
  assert.deepEqual(ephemeral, ended.map((child) => ({
    sessionId: child.childSessionId, sessionKey: `subagent:${child.runId}`, lane: "subagent",
  })));
});

test("subagents get only bootstrap files that opt into their lane", async (t) => {
  const f = await fixture(t);
  f.cfg.agent.bootstrapFiles = [{ path: "SOUL.md" }, { path: "CHILD.md", lanes: ["subagent"] }];
  await writeFile(join(f.ctx.workspace, "SOUL.md"), "regular persona");
  await writeFile(join(f.ctx.workspace, "CHILD.md"), "worker rules");
  await f.engine.runTurn({ sessionKey: f.parent.sessionKey, principal: f.ctx.principal, prompt: "parent" });
  const child = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: f.ctx.principal, task: "child" });
  assert.equal((await f.subagents.wait(child.runId))?.status, "completed");
  assert.match(f.requests[0].systemPrompt, /regular persona/);
  assert.doesNotMatch(f.requests[0].systemPrompt, /worker rules/);
  assert.match(f.requests[1].systemPrompt, /worker rules/);
  assert.doesNotMatch(f.requests[1].systemPrompt, /regular persona/);
});

test("zero child concurrency limit admits multiple active turns", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const pending = gate();
  f.setResponse(async () => { await pending.done; return { text: "Done" }; });
  const children = [];
  try {
    for (let i = 0; i < 6; i++) children.push(f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: f.ctx.principal, task: `Child ${i}` }));
    await nextTick();
    assert.equal(f.requests.length, children.length);
  } finally {
    pending.release();
    await Promise.all(children.map((child) => f.subagents.wait(child.runId)));
  }
});

test("session tools read the canonical branch, find old messages, and queue follow-ups by session key", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const { parent } = f;
  for (let i = 0; i < 65; i++) {
    f.db.commitIngress({ eventKey: `event:${i}`, sessionKey: parent.sessionKey,
      prompt: i ? `Prompt ${i}` : "Find the aubergine rollout", principal: f.ctx.principal });
  }
  const history = await f.call("sessions_history", { sessionId: " ", sessionKey: "", limit: 60 });
  assert.ok(Array.isArray(history.details?.entries));
  assert.equal(history.details.entries.length, 60);
  assert.equal(history.details.entries.at(-1)?.payload.text, "Prompt 64");
  const search = await f.call("sessions_search", { query: "AUBERGINE", channel: " ", limit: 1 });
  assert.match(JSON.stringify(search.details?.results), /Find the aubergine rollout/);
  const metadata = await f.call("sessions_search", { query: "launch planning" });
  assert.match(JSON.stringify(metadata.details?.results), /"matchedMetadata":true/);
  const list = await f.call("sessions_list", { channel: "slack", limit: 1 });
  assert.match(JSON.stringify(list.details?.sessions), new RegExp(parent.sessionId));
  assert.deepEqual((await f.call("sessions_list", { channel: "", limit: 1 })).details?.sessions, list.details?.sessions);
  const pending = gate();
  f.setResponse(async () => { await pending.done; return { text: "Sent" }; });
  try {
    const send = await f.call("sessions_send", { sessionKey: parent.sessionKey, text: "Follow up" });
    assert.equal(send.details?.status, "queued");
    await nextTick();
    const status = await f.call("session_status", {});
    assert.equal(status.details?.running, true);
    assert.equal(status.details?.childCount, 0);
    assert.equal(f.requests[0].prompt, "Follow up");
    assert.equal(f.requests[0].sessionId, parent.sessionId);
  } finally {
    pending.release();
    await nextTick();
  }
});
