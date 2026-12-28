import { strict as assert } from "node:assert";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { isOodaRunnerError, OodaRunnerError, type IngestMessageInput, type TypedRunnerFailure } from "@unblocklabs/ooda-sdk";
import { defaultConfig, loadConfig } from "../src/config.ts";
import { parseCronJobPatch } from "../src/cron/schema.ts";
import { CURRENT_SCHEMA_VERSION, StateDb, type ChildRunObjectiveInput } from "../src/store/db.ts";
import { routeCooldownMs, transportRetryDelayMs } from "../src/store/resilience.ts";
import {
  objectiveAdditiveColumns, objectiveDependentIndexes, objectivesAdditiveSchema, resilienceAdditiveColumns, schema,
} from "../src/store/schema.ts";
import type { ChildRunTelemetry, CronJobRecord, CronRunRecord } from "../src/types.ts";
import { parseRediscoveryConfig, rediscoveryDelayMs } from "../packages/ooda-mcp/src/index.ts";

const SEC = 1000;
const MIN = 60 * SEC;
const HOUR = 60 * MIN;
const DAY = 24 * HOUR;

function fixture(t: TestContext) {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-resilience-"));
  const db = new StateDb(path.join(dir, "ooda.db"));
  t.after(() => {
    try { db.close(); } catch { /* a test may close it to simulate a restart */ }
    rmSync(dir, { recursive: true, force: true });
  });
  const ingress: IngestMessageInput = {
    eventKey: "msg-1", sessionKey: "thread", prompt: "Ship the report",
    principal: { medium: "slack", accountId: "T1", channelId: "D1", chatType: "direct", userId: "U1", userName: "Ada" },
  };
  const { sessionId, conversationId, eventId } = db.commitIngress(ingress);
  if (!eventId) throw new Error("ingress was not committed");
  const origin = {
    originConversationId: conversationId, originMedium: "slack", originAccountId: "T1", originChannelId: "D1",
    originThreadId: null, originChatType: "direct", originPrincipal: ingress.principal,
    authorityCeiling: { toolCap: ["read_file"], spawnerLane: "user" as const },
  };
  let seq = 0;
  const spawn = (objective?: Partial<ChildRunObjectiveInput>, startedAt = Date.now()) => {
    const runId = `run-${++seq}`;
    const telemetry: ChildRunTelemetry = {
      depth: 1, profile: "orchestrator", isOrchestrator: true, phase: null, lastActivityAt: startedAt, progressNote: null, lastTool: null,
    };
    const run = {
      runId, parentSessionId: sessionId, label: "Post report", task: "Post the report", runner: "pi", model: null,
      status: "running" as const, medium: "slack", channelId: "D1", threadId: null, cardMessageId: null,
      startedAt, endedAt: null, resultText: null, error: null, telemetry,
    };
    const input = objective && { mode: "create" as const, title: "Post report", objective: "Post the weekly report", ...origin, ...objective };
    return db.createChildRun({ sessionKey: `subagent:${runId}`, principal: { medium: "subagent", chatType: "internal" }, lane: "subagent" },
      run, true, undefined, input);
  };
  return { db, dir, sessionId, conversationId, eventId, origin, spawn };
}

function sqlFile(file: string, ddl: string): void {
  const sql = new DatabaseSync(file);
  try { sql.exec(ddl); }
  finally { sql.close(); }
}

const columnsSql = (groups: Record<string, readonly (readonly [string, string])[]>) => Object.entries(groups)
  .flatMap(([table, columns]) => columns.map(([name, type]) => `ALTER TABLE ${table} ADD COLUMN ${name} ${type};`)).join("\n");
const v21Ddl = `${schema}
  ${objectivesAdditiveSchema}
  ${columnsSql(objectiveAdditiveColumns)}
  ${objectiveDependentIndexes};
  PRAGMA user_version = 1;`;

const failure = (overrides: Partial<TypedRunnerFailure> = {}): TypedRunnerFailure => ({
  kind: "rate_limit", stage: "connect", scope: "endpoint", retryable: true, message: "Rate limited", ...overrides,
});

// --- Schema compatibility ---

function columns(file: string, table: string): string[] {
  const probe = new DatabaseSync(file, { readOnly: true });
  try { return probe.prepare("SELECT name FROM pragma_table_info(?)").all(table).map(({ name }) => String(name)); }
  finally { probe.close(); }
}

test("v0.0.20 and v0.0.21 snapshots upgrade additively and older writers keep working after rollback", (t) => {
  assert.equal(CURRENT_SCHEMA_VERSION, 1);
  const { dir } = fixture(t);
  for (const [name, ddl] of [["v20", `${schema} PRAGMA user_version = 1;`], ["v21", v21Ddl]] as const) {
    const file = path.join(dir, `${name}.db`);
    sqlFile(file, ddl);
    const before = StateDb.inspectDatabase(file);
    assert.equal(before.validOodaSchema, true, `${name}: ${before.error}`);
    assert.equal(before.schemaVersion, 1);
    assert.deepEqual(columns(file, "turn_recovery"), []);
    const db = new StateDb(file);
    try {
      assert.equal(db.getSchemaVersion(), 1, "CURRENT_SCHEMA_VERSION stays 1");
      db.ensureBuiltinSchedule("builtin:heartbeat", HOUR, Date.now());
      db.recordRouteFailure({ scopeKey: "endpoint:x", reason: "pool_unavailable", now: Date.now(), baseSec: 30, maxSec: 0 });
    } finally { db.close(); }
    for (const table of ["turn_recovery", "turn_attempts", "turn_effects", "route_health", "recovery_work", "health_incidents",
      "pending_deliveries", "builtin_schedules", "daemon_health", "objectives"]) assert.ok(columns(file, table).length > 0, `${name}: ${table}`);
    for (const [table, added] of Object.entries(resilienceAdditiveColumns)) {
      for (const [column] of added) assert.ok(columns(file, table).includes(column), `${name}: ${table}.${column}`);
    }
    const after = StateDb.inspectDatabase(file);
    assert.equal(after.validOodaSchema, true, `${name} upgraded: ${after.error}`);

    // Roll back: an older binary writes rows using only the columns it knows; the current binary still opens it cleanly.
    const old = new DatabaseSync(file);
    try {
      assert.equal(old.prepare("PRAGMA user_version").get()?.user_version, 1);
      const now = Date.now();
      old.prepare(`INSERT INTO cron_jobs (id, name, enabled, schedule_kind, schedule_expr, timezone, payload_kind, payload_text,
          session_target, delivery_mode, created_at, updated_at, instance_id)
        VALUES ('legacy', 'Legacy', 1, 'every', '60', 'UTC', 'agentTurn', 'hi', 'isolated', 'none', ?, ?, 'legacy-1')`).run(now, now);
      old.prepare(`INSERT INTO cron_runs (id, job_id, job_instance_id, started_at, ended_at, status)
        VALUES ('legacy-run', 'legacy', 'legacy-1', ?, ?, 'ok')`).run(now, now);
    } finally { old.close(); }
    const reopened = new StateDb(file);
    try {
      assert.equal(reopened.getCronJob("legacy")?.fallbacks, undefined, "NULL fallbacks_json inherits runtime.fallbacks");
      assert.equal(reopened.getRouteHealth("endpoint:x")?.failureCount, 1);
    } finally { reopened.close(); }
    assert.equal(StateDb.inspectDatabase(file).validOodaSchema, true);
  }
});

test("a partial resilience group is rejected cleanly", (t) => {
  const { db, dir } = fixture(t);
  const snapshot = (name: string, mutate: (sql: DatabaseSync) => void) => {
    const file = path.join(dir, `${name}.db`);
    const source = new DatabaseSync(db.dbPath);
    try { source.prepare("VACUUM INTO ?").run(file); }
    finally { source.close(); }
    const copy = new DatabaseSync(file, { enableForeignKeyConstraints: false });
    try { mutate(copy); }
    finally { copy.close(); }
    return StateDb.inspectDatabase(file);
  };
  assert.equal(snapshot("intact", () => {}).validOodaSchema, true);
  assert.match(snapshot("no-claim-context", (sql) => sql.exec("ALTER TABLE cron_runs DROP COLUMN claim_context_json")).error ?? "",
    /cron_runs is missing required columns: claim_context_json/);

  // A v0.0.21 snapshot with only a stray resilience column is partial, not "absent".
  const stray = path.join(dir, "stray-column.db");
  sqlFile(stray, `${v21Ddl} ALTER TABLE cron_jobs ADD COLUMN fallbacks_json TEXT;`);
  const inspected = StateDb.inspectDatabase(stray);
  assert.equal(inspected.validOodaSchema, false);
  assert.match(inspected.error ?? "", /missing required table\(s\): .*turn_recovery/);
  // The objectives group is still all-or-nothing as well.
  const objectivesOnly = path.join(dir, "objectives-partial.db");
  sqlFile(objectivesOnly, `${schema} ${columnsSql({ cron_jobs: [["objective_mode", "TEXT"]] })} PRAGMA user_version = 1;`);
  assert.match(StateDb.inspectDatabase(objectivesOnly).error ?? "", /missing required table\(s\): .*\bobjectives\b/);
});

// --- Route health ---

test("route health backs off exponentially, honors Retry-After, and resets on success", (t) => {
  const { db } = fixture(t);
  const now = 1_000_000;
  const opts = { scopeKey: "pi:codex-lb", reason: "rate_limit", baseSec: 30, maxSec: 300 };
  const cooldowns = [1, 2, 3, 4, 5].map(() => db.recordRouteFailure({ ...opts, now }).notBefore! - now);
  assert.deepEqual(cooldowns, [30, 60, 120, 240, 300].map((sec) => sec * SEC));
  const health = db.getRouteHealth(opts.scopeKey)!;
  assert.equal(health.failureCount, 5);
  assert.equal(health.firstFailureAt, now);

  // Retry-After is a lower bound, but clamped to cooldownMaxSec (> 0): a hostile header cannot park a route forever.
  assert.equal(db.recordRouteFailure({ ...opts, now, retryAfterMs: 900 * SEC }).notBefore, now + 300 * SEC);
  // With maxSec = 0 (unlimited) the full Retry-After holds.
  assert.equal(db.recordRouteFailure({ ...opts, scopeKey: "uncapped", maxSec: 0, now, retryAfterMs: 900 * SEC }).notBefore, now + 900 * SEC);
  // A small Retry-After never shortens our own cooldown.
  assert.equal(db.recordRouteFailure({ ...opts, now, retryAfterMs: 1 }).notBefore, now + 300 * SEC);
  // base 0 disables our cooldown, but a provider Retry-After still holds the route.
  assert.equal(db.recordRouteFailure({ ...opts, scopeKey: "off", now, baseSec: 0 }).notBefore, null);
  assert.equal(db.recordRouteFailure({ ...opts, scopeKey: "off", now, baseSec: 0, retryAfterMs: 5 * SEC }).notBefore, now + 5 * SEC);
  // max 0 = uncapped.
  assert.equal(routeCooldownMs(6, 30, 0), 960 * SEC);
  assert.equal(routeCooldownMs(10_000, 30, 0), Number.MAX_SAFE_INTEGER);

  const { record, recovered } = db.recordRouteSuccess(opts.scopeKey, now + 1);
  assert.equal(recovered, true);
  assert.deepEqual([record.failureCount, record.notBefore, record.reason, record.lastSuccessAt], [0, null, null, now + 1]);
  assert.equal(db.recordRouteSuccess(opts.scopeKey, now + 2).recovered, false);
  assert.equal(db.recordRouteFailure({ ...opts, now }).notBefore, now + 30 * SEC, "success resets the backoff curve");
  assert.deepEqual(db.listRouteHealth({ unhealthyOnly: true }).map(({ scopeKey }) => scopeKey), ["off", "pi:codex-lb", "uncapped"]);
});

// --- Turn recovery, fenced attempts & effects ---

test("the durable retry queue claims one turn per session; boot exhausts replays that were running", (t) => {
  const { db, eventId } = fixture(t);
  const now = 50_000;
  db.scheduleTurnRecovery({ eventId: "q1", sessionId: "s-q", admission: { v: 1 }, nextAt: now, reason: "overload", now: now - 2 });
  db.scheduleTurnRecovery({ eventId: "q2", sessionId: "s-q", nextAt: now, reason: "overload", now: now - 1 });
  db.scheduleTurnRecovery({ eventId: "later", sessionId: "s-later", nextAt: now + MIN, now });
  assert.equal(db.nextClaimableTurnRecoveryAt(), now);
  const claimed = db.claimDueTurnRecovery(now);
  assert.deepEqual(claimed.map(({ eventId: id }) => id), ["q1"], "per-session order; future rows wait");
  assert.deepEqual([claimed[0].state, claimed[0].round], ["running", 0]);
  assert.deepEqual(db.claimDueTurnRecovery(now), [], "q2 waits behind the running q1");
  assert.equal(db.nextClaimableTurnRecoveryAt(), now + MIN, "a blocked session never arms the timer");
  // Rescheduling a failed replay bumps the round and keeps the admission it was queued with.
  const rescheduled = db.scheduleTurnRecovery({ eventId: "q1", sessionId: "s-q", admission: { v: 2 }, nextAt: now + 5, now })!;
  assert.deepEqual([rescheduled.state, rescheduled.round, rescheduled.admission], ["pending", 1, { v: 1 }]);
  assert.equal(db.settleTurnRecovery("q1", { state: "settled", now }), true);
  assert.equal(db.scheduleTurnRecovery({ eventId: "q1", sessionId: "s-q", nextAt: now, now }), null, "terminal rows are never revived");

  // Boot: a replay that was running when the daemon stopped is exhausted, never replayed. Legacy interrupted
  // ingress has no turn_recovery row and is never revived.
  const [q2] = db.claimDueTurnRecovery(now + 10);
  assert.equal(q2.eventId, "q2");
  assert.equal(db.claimIngressDispatch(eventId, "legacy-run"), true);
  db.settleIngressDispatch(eventId, "interrupted");
  assert.deepEqual(db.recoverTurnRecoveriesOnBoot(now + 20).map(({ eventId: id, state, reason }) => [id, state, reason]),
    [["q2", "exhausted", "daemon_restart"]]);
  assert.equal(db.getTurnRecovery(eventId), null);
  assert.deepEqual(db.listTurnRecoveries({ states: ["pending"] }).map(({ eventId: id }) => id), ["later"]);

  // A route recovery makes every waiting retry due now.
  db.recordRouteFailure({ scopeKey: "pi:x", reason: "overload", now, baseSec: 30, maxSec: 0 });
  db.recordRouteSuccess("pi:x", now + 30);
  assert.equal(db.getTurnRecovery("later")?.nextAt, now + 30);
});

// --- Health incidents ---

test("health incidents open at the threshold, coalesce, and close only on recovery", (t) => {
  const { db } = fixture(t);
  const observe = (ok: boolean, now: number, failureThreshold = 3, scopeKey = "pi:codex-lb") =>
    db.recordHealthObservation({ scopeKey, component: "provider", ok, reason: ok ? null : "overload", failureThreshold, now });
  assert.equal(observe(false, 1).opened, undefined);
  assert.equal(observe(false, 2).incident?.state, "observing");
  const opened = observe(false, 3);
  assert.deepEqual([opened.opened?.episode, opened.opened?.state, opened.opened?.openedAt], [1, "open", 3]);
  const coalesced = observe(false, 4);
  assert.equal(coalesced.opened, undefined, "repeat failures coalesce into the open episode");
  assert.equal(coalesced.incident?.failures, 4);
  assert.deepEqual(db.listHealthIncidents({ openOnly: true }).map(({ episode }) => episode), [1]);
  const closed = observe(true, 5);
  assert.deepEqual([closed.closed?.episode, closed.closed?.closedAt], [1, 5]);
  assert.deepEqual(observe(true, 6), { incident: null });
  assert.deepEqual(db.listHealthIncidents({ openOnly: true }), []);

  // Sub-threshold flaps never alert and do not burn episode numbers.
  observe(false, 7);
  assert.deepEqual(observe(true, 8), { incident: null });
  observe(false, 9); observe(false, 10);
  assert.equal(observe(false, 11).opened?.episode, 2);
  // threshold 0 = detector off; threshold 1 opens immediately.
  assert.deepEqual(observe(false, 12, 0, "mcp:github"), { incident: null });
  assert.equal(observe(false, 13, 1, "mcp:linear").opened?.episode, 1);
  assert.equal(db.listHealthIncidents({ scopeKey: "pi:codex-lb" }).length, 2);
});

test("an operator close ends the active episode, forgets the scope's route health, and the next failure starts a new one", (t) => {
  const { db } = fixture(t);
  const fail = (scopeKey: string, now: number, failureThreshold = 1) =>
    db.recordHealthObservation({ scopeKey, component: "pi:lb", ok: false, reason: "overload", failureThreshold, now });
  const scope = "endpoint:lb.internal:443";
  fail(scope, 1);
  db.recordRouteFailure({ scopeKey: scope, reason: "overload", now: 1, baseSec: 60, maxSec: 0 });
  db.recordRouteFailure({ scopeKey: "provider:openai", reason: "overload", now: 1, baseSec: 60, maxSec: 0 });
  const closed = db.closeHealthIncident(scope, { now: 2, reason: "operator" });
  assert.deepEqual([closed?.state, closed?.episode, closed?.closedAt, closed?.reason], ["closed", 1, 2, "operator"]);
  assert.equal(db.getRouteHealth(scope), null, "closing forgets the cooldown");
  db.recordRouteFailure({ scopeKey: scope, reason: "overload", now: 3, baseSec: 60, maxSec: 0 });
  assert.equal(db.closeHealthIncident(scope, { now: 3 }), null, "nothing active is left to close");
  assert.equal(db.getRouteHealth(scope)?.failureCount, 1, "a close that finds nothing active has no side effect");
  assert.equal(fail(scope, 4).opened?.episode, 2);
  // An observing (sub-threshold) episode closes too, on any scope; without a reason the recorded one is kept.
  fail("provider:openai", 5, 3);
  const observing = db.closeHealthIncident("provider:openai", { now: 6 });
  assert.deepEqual([observing?.state, observing?.reason], ["closed", "overload"]);
  assert.equal(db.getRouteHealth("provider:openai"), null);
});

test("operator resolution settles unknown, failed and pending deliveries only, and never revives or steals a row", (t) => {
  const { db, sessionId } = fixture(t);
  const enqueue = (operationId: string) => db.enqueuePendingDelivery({
    operationId, sessionId, medium: "slack", target: { channelId: "D1" }, payload: { text: "hi" }, now: 1 }).delivery;
  for (const id of ["unknown", "failed", "pending", "delivering", "delivered"]) enqueue(id);
  db.claimDuePendingDeliveries(2);
  db.settlePendingDelivery("unknown", "unknown", null, { error: "socket hang up", now: 3 });
  db.settlePendingDelivery("failed", "failed", null, { now: 3 });
  db.settlePendingDelivery("pending", "pending", 1_000, { now: 3 });
  db.settlePendingDelivery("delivered", "delivered", null, { now: 3 });
  const delivered = db.resolvePendingDelivery("unknown", "delivered", { note: "seen in Slack", now: 4 });
  assert.deepEqual([delivered?.state, delivered?.nextAt, delivered?.lastError, delivered?.updatedAt],
    ["delivered", null, "socket hang up | operator:delivered: seen in Slack", 4], "the transport error stays on record");
  assert.equal(db.resolvePendingDelivery("failed", "cancelled", { now: 4 })?.lastError, "operator:cancelled");
  assert.equal(db.resolvePendingDelivery("pending", "cancelled", { now: 4 })?.state, "cancelled");
  assert.deepEqual(db.claimDuePendingDeliveries(10_000), [], "a cancelled retry is never claimed");
  for (const id of ["unknown", "delivering", "delivered", "missing"]) {
    assert.equal(db.resolvePendingDelivery(id, "cancelled", { now: 5 }), null, id);
  }
  assert.equal(db.getPendingDelivery("delivering")?.state, "delivering", "the worker's in-flight row is left alone");
});

// --- Outbound reservation ---

// --- Builtin schedules ---

test("builtin schedules persist across restarts and coalesce missed slots into one run", (t) => {
  const { db, dir } = fixture(t);
  const t0 = 1_700_000_000_000;
  const id = "builtin:heartbeat";
  assert.equal(db.ensureBuiltinSchedule(id, 6 * HOUR, t0).nextFireAt, t0 + 6 * HOUR);
  assert.equal(db.ensureBuiltinSchedule(id, 6 * HOUR, t0 + HOUR).nextFireAt, t0 + 6 * HOUR, "a restart never resets the clock");
  assert.equal(db.claimOverdueBuiltinSchedule(id, 6 * HOUR, t0 + 5 * HOUR), null);

  // Restart after a long outage: four slots were missed (6h, 12h, 18h, 24h).
  db.close();
  const reopened = new StateDb(path.join(dir, "ooda.db"));
  t.after(() => reopened.close());
  const now = t0 + 27 * HOUR;
  const claimed = reopened.claimOverdueBuiltinSchedule(id, 6 * HOUR, now);
  assert.deepEqual([claimed?.missedSlots, claimed?.firedAt, claimed?.schedule.nextFireAt, claimed?.schedule.lastClaimedAt],
    [4, t0 + 6 * HOUR, t0 + 30 * HOUR, now], "one run; the next slot stays on the original cadence");
  assert.equal(reopened.claimOverdueBuiltinSchedule(id, 6 * HOUR, now), null, "coalesced to exactly one run");
  assert.equal(reopened.claimOverdueBuiltinSchedule(id, 6 * HOUR, t0 + 30 * HOUR)?.missedSlots, 1);

  const changed = reopened.updateBuiltinScheduleInterval(id, HOUR, t0 + 30 * HOUR + MIN);
  assert.deepEqual([changed.intervalMs, changed.nextFireAt], [HOUR, t0 + 31 * HOUR], "re-anchored on the last claim");
  assert.equal(reopened.claimOverdueBuiltinSchedule("builtin:new", HOUR, t0), null, "first sight only creates");
  assert.equal(reopened.getBuiltinSchedule("builtin:new")?.nextFireAt, t0 + HOUR);
  assert.throws(() => reopened.ensureBuiltinSchedule("bad", 0, t0), /positive/);
});

// --- Daemon health ---

// --- Pending deliveries ---

test("pending deliveries retry transport only under one logical operation", (t) => {
  const { db, sessionId } = fixture(t);
  const input = { operationId: "turn:e1:final", sessionId, runId: "r1", eventId: "e1", medium: "slack", target: { channelId: "D1" },
    payload: { text: "Done" }, mirrorConversationId: "conv", now: 100 };
  assert.equal(db.enqueuePendingDelivery(input).created, true);
  const replay = db.enqueuePendingDelivery({ ...input, payload: { text: "Different" }, now: 200 });
  assert.deepEqual([replay.created, replay.delivery.payload], [false, { text: "Done" }]);
  const [claimed] = db.claimDuePendingDeliveries(100);
  assert.deepEqual([claimed.state, claimed.attempts], ["delivering", 1]);
  assert.deepEqual(db.claimDuePendingDeliveries(100), []);
  assert.equal(db.settlePendingDelivery("turn:e1:final", "pending", 500, { error: "socket hang up", now: 101 }), true);
  assert.deepEqual(db.claimDuePendingDeliveries(499), []);
  assert.equal(db.claimDuePendingDeliveries(500)[0].attempts, 2);
  assert.equal(db.recoverPendingDeliveriesOnBoot(600), 1, "a dead daemon's claim returns to the queue");
  assert.equal(db.claimDuePendingDeliveries(600, 1)[0].lastError, "socket hang up");
  assert.equal(db.settlePendingDelivery("turn:e1:final", "delivered", null, { now: 601 }), true);
  assert.equal(db.settlePendingDelivery("turn:e1:final", "pending", 700), false, "delivered is final");
  assert.deepEqual(db.listPendingDeliveries({ states: ["delivered"] }).map(({ operationId }) => operationId), ["turn:e1:final"]);
});

// --- v0.0.22 Fix Track A: barriers, timer, atomic outbox ---

test("a minted root reuses the conversation's canonical key", (t) => {
  const { db, sessionId, conversationId } = fixture(t);
  db.archiveSession(sessionId);
  const minted = db.mintRootSessionForConversation(conversationId);
  assert.notEqual(minted.sessionId, sessionId);
  assert.equal(minted.sessionKey, "thread", "the next human message (routed by this key) continues in the minted root");
  assert.equal(db.getSessionByKey("thread")?.sessionId, minted.sessionId);
  assert.equal(db.mintRootSessionForConversation(conversationId).sessionId, minted.sessionId, "idempotent while active");
});

// --- One-shot cron ---

function cronJob(overrides: Partial<CronJobRecord> = {}): CronJobRecord {
  return {
    id: "once", name: "Once", enabled: true, scheduleKind: "at", scheduleExpr: "2030-01-01T00:00:00Z", timezone: "UTC",
    payloadKind: "agentTurn", payloadText: "Do it", sessionTarget: "isolated", deliveryMode: "none", deliveryMedium: null,
    deliveryChannel: null, deliveryThreadTs: null, runner: null, model: null, thinking: null, createdBy: null, ownerPluginId: null,
    createdAt: 1, updatedAt: 1, lastRunAt: null, nextRunAt: 1_000, lastStatus: null, lastError: null, ...overrides,
  };
}

test("a fired one-shot cron stays enabled, consumes its slot, and reports spent", (t) => {
  const { db } = fixture(t);
  const job = db.upsertCronJob(cronJob({ provider: "anthropic", fallbacks: [{ runner: "claude-cli" }] }));
  assert.deepEqual([job.provider, job.fallbacks, job.spent], ["anthropic", [{ runner: "claude-cli" }], false]);
  const run: CronRunRecord = { id: "run-1", jobId: job.id, startedAt: 1_000, endedAt: null, status: "running", summary: null, error: null, sessionId: null };
  assert.equal(db.claimCronSlot(job, run, 9_999), true);
  const claimed = db.getCronJob(job.id)!;
  // Spent as soon as the slot is claimed (not when the run finishes): a crash mid-run never re-fires it.
  assert.deepEqual([claimed.enabled, claimed.nextRunAt, claimed.spent], [true, null, true]);
  assert.equal(db.claimCronSlot(job, { ...run, id: "run-2" }, null), false, "the slot is consumed exactly once");

  db.settleCronRun({ ...run, status: "error", endedAt: 2_000, error: "boom" }, job, { skip: { from: 1_000, to: 5_000 } });
  const spent = db.getCronJob(job.id)!;
  assert.deepEqual([spent.enabled, spent.nextRunAt, spent.spent, spent.lastStatus], [true, null, true, "error"]);

  // An unrelated edit from a stale snapshot (nextRunAt still set) keeps the one-shot spent.
  const edited = db.upsertCronJob(cronJob({ name: "Renamed", nextRunAt: 1_000, lastRunAt: 1_000, fallbacks: [] }));
  assert.deepEqual([edited.name, edited.nextRunAt, edited.spent, edited.fallbacks, edited.provider], ["Renamed", null, true, [], undefined]);
  // An explicit schedule change re-arms it.
  const rearmed = db.upsertCronJob(cronJob({ scheduleExpr: "2031-01-01T00:00:00Z", nextRunAt: 7_000, lastRunAt: 1_000 }));
  assert.deepEqual([rearmed.nextRunAt, rearmed.spent], [7_000, false]);
  // Operator disable stays distinct from spent.
  const disabled = db.upsertCronJob(cronJob({ enabled: false, scheduleExpr: "2031-01-01T00:00:00Z", nextRunAt: null, lastRunAt: 1_000 }));
  assert.deepEqual([disabled.enabled, disabled.spent], [false, false]);
});

test("the latest active root session for a conversation never returns a child or archived session", (t) => {
  const { db, sessionId, conversationId, spawn } = fixture(t);
  const { session: child } = spawn();
  const raw = new DatabaseSync(db.dbPath);
  try {
    // Make the child the most recently updated session on the parent's conversation.
    raw.prepare("UPDATE sessions SET conversation_id = ?, updated_at = ? WHERE session_id = ?").run(conversationId, Date.now() + DAY, child.sessionId);
  } finally { raw.close(); }
  assert.equal(db.getLatestActiveRootSessionForConversation(conversationId)?.sessionId, sessionId);
  db.archiveSession(sessionId);
  assert.equal(db.getLatestActiveRootSessionForConversation(conversationId), null, "never falls back to a child");
  assert.equal(db.getLatestActiveSessionForConversation(conversationId)?.sessionId, child.sessionId, "legacy lookup unchanged");
});

test("fallback and resilience config defaults validate with 0 = unlimited/off knobs", () => {
  const cfg = defaultConfig();
  assert.deepEqual(cfg.runtime.fallbacks, []);
  assert.deepEqual(cfg.runtime.failover, { cooldownBaseSec: 30, cooldownMaxSec: 300 });
  assert.deepEqual(cfg.runtime.mediumStart, { baseDelaySec: 1, maxDelaySec: 60 });
  assert.deepEqual(cfg.runtime.deliveryRetry, { baseDelaySec: 2, maxDelaySec: 300, maxAttempts: 0, maxAgeSec: 86400 });
  assert.deepEqual(cfg.runtime.interruptedTurns, { enabled: true, maxInterruptClaims: 3, resumeEffectfulPi: true });
  assert.deepEqual(cfg.runtime.turnRetry, { enabled: true, baseDelaySec: 15, maxDelaySec: 300, maxRetries: 6, maxAgeSec: 1800 });
  assert.deepEqual(cfg.runtime.healthAlerts, { enabled: true, failureThreshold: 3, notifyRecovery: true });
  const load = (runtime: unknown, subagents?: unknown) =>
    loadConfig(undefined, { authored: JSON.stringify({ runtime, ...(subagents !== undefined && { subagents }) }) }).config;
  const loaded = load({
    fallbacks: [{ runner: "pi", provider: "codex-lb", model: "gpt" }, { runner: "pi", provider: "anthropic", model: "claude" },
      { runner: "claude-cli" }, { runner: "codex-cli", model: "gpt" }],
    failover: { cooldownBaseSec: 0, cooldownMaxSec: 0 },
    turnRetry: { enabled: true, baseDelaySec: 0, maxDelaySec: 0, maxRetries: 0, maxAgeSec: 0 },
    healthAlerts: { enabled: true, failureThreshold: 0, notifyRecovery: false },
  }, { profiles: { pinned: { runner: "pi", fallbacks: [] } } });
  assert.equal(loaded.runtime.fallbacks.length, 4);
  assert.equal(loaded.runtime.turnRetry.maxRetries, 0);
  assert.deepEqual(loaded.subagents.profiles.pinned.fallbacks, []);
  assert.throws(() => load({ fallbacks: [{ runner: "claude-cli", provider: "anthropic" }] }), /runtime/);
  assert.throws(() => load({ fallbacks: [{ runner: "pi", model: "m" }] }), /runtime/);
  assert.throws(() => load({ fallbacks: [{ runner: "pi", provider: "", model: "m" }] }), /runtime/);
  assert.throws(() => load({ fallbacks: [{ runner: "codex-cli", model: "" }] }), /runtime/);
  assert.throws(() => load({ fallbacks: [{ runner: "pi", provider: "nope", model: "m" }] }), /unknown Pi provider "nope"/);
  assert.throws(() => load({ fallbacks: [{ runner: "pi", provider: "  ", model: "m" }] }), /must not be blank/);
  assert.throws(() => load({}, { profiles: { p: { fallbacks: [{ runner: "pi", provider: "nope", model: "m" }] } } }),
    /subagents\.profiles\.p\.fallbacks\[0\]\.provider/);
  assert.throws(() => load({ failover: { cooldownBaseSec: -1, cooldownMaxSec: 0 } }), /runtime/);
  for (const key of ["mediumStart", "deliveryRetry"] as const) {
    for (const baseDelaySec of [0, -1]) assert.throws(() => load({ [key]: { baseDelaySec } }), /runtime/);
    assert.equal(load({ [key]: { baseDelaySec: 0.1, maxDelaySec: 0 } }).runtime[key].baseDelaySec, 0.1);
  }
  assert.ok(transportRetryDelayMs(0, { baseDelaySec: 0, maxDelaySec: 0 }) > 0);
  assert.ok(transportRetryDelayMs(0, { baseDelaySec: 0.0001, maxDelaySec: 0 }) > 0);
  assert.throws(() => load({ deliveryRetry: { maxAttempts: 1.5 } }), /runtime/);
  assert.throws(() => load({ interruptedTurns: { maxInterruptClaims: -1 } }), /runtime/);
  assert.throws(() => load({ turnRetry: { enabled: true, baseDelaySec: 1, maxDelaySec: 1, maxRetries: 1.5, maxAgeSec: 1 } }), /runtime/);

  const patch = parseCronJobPatch({ provider: "codex-lb", fallbacks: [{ runner: "claude-cli", model: "opus" }] });
  assert.deepEqual(patch.fallbacks, [{ runner: "claude-cli", model: "opus" }]);
  assert.equal(parseCronJobPatch({ fallbacks: null, provider: null }).fallbacks, null);
  assert.throws(() => parseCronJobPatch({ fallbacks: [{ runner: "claude-cli", provider: "x" }] }), /Invalid cron job fields/);
});

test("OodaRunnerError carries a typed failure and MCP rediscovery knobs are configurable", () => {
  const cause = new Error("socket reset");
  const error = new OodaRunnerError(failure({ kind: "network", retryAfterMs: 1000, httpStatus: 503 }), { cause });
  assert.equal(error.name, "OodaRunnerError");
  assert.equal(error.message, "Rate limited");
  assert.equal(error.cause, cause);
  assert.equal(error.failure.kind, "network");
  assert.equal(isOodaRunnerError(error), true);
  const foreign = Object.assign(new Error("x"), { name: "OodaRunnerError", failure: failure() });
  assert.equal(isOodaRunnerError(foreign), true, "a plugin's bundled SDK copy is recognized structurally");
  assert.equal(isOodaRunnerError(new Error("x")), false);

  assert.deepEqual(parseRediscoveryConfig({}), { baseSec: 30, maxSec: 600 });
  const off = parseRediscoveryConfig({ rediscoveryBaseSec: 0 });
  assert.equal(rediscoveryDelayMs(off, 1), null);
  const uncapped = parseRediscoveryConfig({ rediscoveryBaseSec: 1, rediscoveryMaxSec: 0 });
  assert.equal(rediscoveryDelayMs(uncapped, 4), 8000);
  assert.equal(rediscoveryDelayMs(parseRediscoveryConfig({}), 10), 600_000);
  assert.throws(() => parseRediscoveryConfig({ rediscoveryMaxSec: -1 }), /rediscoveryMaxSec/);
});

// ---------------------------------------------------------------------------
// v0.0.22 Round 2 regressions
// ---------------------------------------------------------------------------

test("R2 P0 #5: background (cron/heartbeat/steward) roots never stand in for the human root of a conversation", (t) => {
  const { db, sessionId, conversationId } = fixture(t);
  const raw = new DatabaseSync(db.dbPath);
  t.after(() => raw.close());
  const background = [
    db.ensureSession({ sessionKey: "cron:job-1:run-1", lane: "cron", principal: { medium: "cron", chatType: "internal" } }),
    db.ensureSession({ sessionKey: "heartbeat:main", lane: "heartbeat", principal: { medium: "heartbeat", chatType: "internal", isBot: true } }),
    db.ensureSession({ sessionKey: "steward:mirror", lane: "user", principal: { medium: "heartbeat", chatType: "internal", isBot: true } }),
  ];
  // Every background root shares the human conversation and is newer than the human root.
  for (const [index, session] of background.entries()) {
    raw.prepare("UPDATE sessions SET conversation_id = ?, updated_at = ? WHERE session_id = ?")
      .run(conversationId, Date.now() + (index + 1) * DAY, session.sessionId);
  }
  assert.equal(db.getLatestActiveRootSessionForConversation(conversationId)?.sessionId, sessionId);
  db.archiveSession(sessionId);
  assert.equal(db.getLatestActiveRootSessionForConversation(conversationId), null, "never falls back to a cron/heartbeat root");
  const minted = db.mintRootSessionForConversation(conversationId);
  assert.ok(!background.some(({ sessionId: id }) => id === minted.sessionId));
  assert.deepEqual([minted.lane, minted.sessionKey], ["user", "thread"], "inherits the human root's lane and key, never a cron one");
});

// ---------------------------------------------------------------------------
// v0.0.22 Round 3 regressions
// ---------------------------------------------------------------------------

test("finishTurn rolls back transcript, handle, ingress, outbox, retry and Director together, then commits once", (t) => {
  const { db, sessionId, eventId, conversationId, origin } = fixture(t);
  const runId = "director-run";
  const now = Date.now();
  assert.ok(db.claimIngressDispatch(eventId, runId));
  db.scheduleTurnRecovery({ eventId, sessionId, now, nextAt: now });
  db.claimDueTurnRecovery(now);
  db.enqueueInboxItem({ conversationId, kind: "cron_result", eventKey: "news", now, dueAt: now });
  const [item] = db.claimDueInboxForConversation(conversationId, now);
  const session = db.getSessionById(sessionId)!;
  const result = { sessionId, runId, text: "One answer", runner: "fixture", nativeHandleId: "new", model: "unit", durationMs: 1 };
  const reply = db.turnReplyPlan({ eventId, sessionId }, conversationId, { kind: "turn_final", text: result.text }, runId)!;
  let commits = 0;
  const finish = () => db.finishTurn({
    agentId: "fixture", sessionId, sessionKey: session.sessionKey, conversationId, runId, lane: "user", contextStrategy: "append",
    prompt: "Ship the report", principal: origin.originPrincipal, systemPrompt: "", wakeContextBlocks: [],
    commitContext: { rewriteGeneration: session.rewriteGeneration, ingressEventId: eventId,
      branchLeafEventId: session.activeLeafEventId, representedEventIds: [] },
    completion: { plan: () => ({ reply }), recoveryEventId: eventId, director: { itemIds: [item.id], runIds: [] },
      onCommitted: () => { commits++; } },
  }, result);
  const raw = new DatabaseSync(db.dbPath);
  t.after(() => raw.close());
  const snapshot = () => [
    raw.prepare("SELECT COUNT(*) n FROM events WHERE run_id = ?").get(runId)?.n,
    db.getBackendHandle(sessionId, "fixture")?.nativeHandleId, db.getPendingDelivery(reply.operationId)?.state,
    raw.prepare("SELECT status FROM ingress_dispatches WHERE event_id = ?").get(eventId)?.status,
    db.getTurnRecovery(eventId)?.state, raw.prepare("SELECT done_at IS NOT NULL AS done FROM inbox WHERE id = ?").get(item.id)?.done, commits,
  ];
  raw.exec(`CREATE TRIGGER cut AFTER UPDATE OF done_at ON inbox WHEN EXISTS (SELECT 1 FROM pending_deliveries)
    BEGIN SELECT RAISE(ABORT, 'cut after insert'); END`);
  assert.throws(finish, /cut after insert/);
  assert.deepEqual(snapshot(), [0, undefined, undefined, "dispatched", "running", 0, 0]);
  raw.exec("DROP TRIGGER cut");
  finish();
  finish();
  db.sweepInterruptedOnBoot();
  assert.deepEqual(snapshot(), [1, "new", "pending", "settled", "settled", 1, 1]);
});

test("boot triages only its own dispatched claims, with mutually exclusive recovery queues", (t) => {
  const { db, origin } = fixture(t);
  const sql = new DatabaseSync(db.dbPath);
  t.after(() => sql.close());
  function claim(key: string, level: number | null, count = 0, retry = false, bot = false) {
    const { eventId, sessionId } = db.commitIngress({ eventKey: key, sessionKey: key, prompt: key,
      principal: { ...origin.originPrincipal, isBot: bot } });
    assert.ok(eventId && db.claimIngressDispatch(eventId, key));
    sql.prepare("UPDATE ingress_dispatches SET replay_blocked = ?, interrupt_count = ? WHERE event_id = ?").run(level, count, eventId);
    if (retry) {
      db.scheduleTurnRecovery({ eventId, sessionId, now: 1, nextAt: 1 });
      db.claimDueTurnRecovery(1);
    }
    return () => {
      const row = sql.prepare("SELECT status, replay_blocked, interrupt_count FROM ingress_dispatches WHERE event_id = ?").get(eventId)!;
      return [row.status, row.replay_blocked, row.interrupt_count, db.getTurnRecovery(eventId)?.state,
        !!db.getPendingDelivery(`turn:${eventId}:final`)];
    };
  }
  const historical = claim("old", 0);
  sql.exec("UPDATE ingress_dispatches SET status = 'interrupted' WHERE run_id = 'old'");
  const clean = claim("clean", 0, 2), effect = claim("effect", 1), opaque = claim("opaque", 2);
  const unknown = claim("old-writer", null), spent = claim("spent", 0, 3), bot = claim("bot", 0, 0, false, true);
  const retry = claim("retry", 0, 0, true), unsafe = claim("unsafe", 1, 0, true), cap = claim("cap", 0, 3, true);
  const scheduling = claim("scheduling", 0);
  const scheduled = db.getSessionByKey("scheduling")!;
  const eventId = scheduled.activeLeafEventId!;
  db.scheduleTurnRecovery({ eventId, sessionId: scheduled.sessionId, now: 1, nextAt: 2 });
  db.sweepInterruptedOnBoot();
  db.sweepInterruptedOnBoot();
  assert.deepEqual(historical(), ["interrupted", 0, 0, undefined, false]);
  assert.deepEqual(clean(), ["queued", null, 3, undefined, false]);
  assert.deepEqual(effect(), ["queued", 1, 1, undefined, false]);
  assert.deepEqual(opaque(), ["interrupted", 2, 1, undefined, true]);
  assert.deepEqual(unknown(), ["interrupted", null, 1, undefined, true]);
  assert.deepEqual(spent(), ["interrupted", 0, 4, undefined, true]);
  assert.deepEqual(bot(), ["interrupted", 0, 1, undefined, false]);
  assert.deepEqual(retry(), ["interrupted", 0, 1, "pending", false]);
  assert.deepEqual(scheduling(), ["interrupted", 0, 1, "pending", false]);
  assert.deepEqual(unsafe(), ["interrupted", 1, 1, "exhausted", true]);
  assert.deepEqual(cap(), ["interrupted", 0, 4, "exhausted", true]);
  const off = claim("no-effects", 1), unlimited = claim("unlimited", 0, 99);
  db.sweepInterruptedOnBoot({ enabled: true, maxInterruptClaims: 0, resumeEffectfulPi: false });
  assert.deepEqual(off(), ["interrupted", 1, 1, undefined, true]);
  assert.deepEqual(unlimited(), ["queued", null, 100, undefined, false]);
  const disabled = claim("disabled", 0), disabledRetry = claim("disabled-retry", 0, 0, true);
  db.sweepInterruptedOnBoot({ enabled: false, maxInterruptClaims: 0, resumeEffectfulPi: true });
  assert.deepEqual(disabled(), ["interrupted", 0, 1, undefined, false]);
  assert.deepEqual(disabledRetry(), ["interrupted", 0, 1, "exhausted", true]);
});

test("boot refuses omitted inline images but replays disk attachments, and retires orphan retry ingress", t => {
  const { db, eventId, sessionId, conversationId, origin } = fixture(t);
  const principal = origin.originPrincipal;
  const image = db.commitIngress({ sessionKey: "image", eventKey: "image", principal, prompt: "describe",
    images: [{ data: "AAAA", mimeType: "image/png" }] });
  const file = db.commitIngress({ sessionKey: "file", eventKey: "file", principal, prompt: "read",
    attachments: [{ localPath: "/fixture/doc.txt", mimeType: "text/plain" }] });
  assert.ok(image.eventId && db.claimIngressDispatch(image.eventId, "image"));
  assert.ok(file.eventId && db.claimIngressDispatch(file.eventId, "file"));
  assert.ok(db.claimIngressDispatch(eventId, "original"));
  db.settleIngressDispatch(eventId, "interrupted");
  db.scheduleTurnRecovery({ eventId, sessionId, admission: { v: 1, eligible: true, conversationId }, now: 1, nextAt: 1 });
  db.claimDueTurnRecovery(1);
  assert.ok(db.requeueIngressForRecovery(eventId));
  assert.deepEqual(db.listPendingIngress("slack").map(row => row.eventId), [eventId]);
  db.sweepInterruptedOnBoot();
  db.sweepInterruptedOnBoot();
  assert.deepEqual(db.listPendingIngress("slack").map(row => row.eventId), [file.eventId]);
  assert.equal(db.getTurnRecovery(eventId)?.state, "exhausted");
  const notices = db.listPendingDeliveries();
  assert.equal(notices.length, 2);
  assert.match(JSON.stringify(notices.find(row => row.eventId === image.eventId)?.payload), /interrupted/);
  assert.match(JSON.stringify(notices.find(row => row.eventId === eventId)?.payload), /after retrying/);
});
