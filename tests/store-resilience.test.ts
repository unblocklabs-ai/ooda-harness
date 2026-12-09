import { strict as assert } from "node:assert";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { isOodaRunnerError, OodaRunnerError, type IngestMessageInput, type TypedRunnerFailure } from "@unblocklabs/ooda-sdk";
import { defaultConfig, loadConfig } from "../src/config.ts";
import { parseCronJobPatch } from "../src/cron/schema.ts";
import { StateDb, type ChildRunObjectiveInput } from "../src/store/db.ts";
import { LEDGER_REMINDER_WORK, routeCooldownMs, STEWARD_CHECK_WORK } from "../src/store/resilience.ts";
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

test("v0.0.20 and v0.0.21 snapshots stay valid and upgrade to the resilience group additively", (t) => {
  const { dir } = fixture(t);
  for (const [name, ddl] of [["v20", `${schema} PRAGMA user_version = 1;`], ["v21", v21Ddl]] as const) {
    const file = path.join(dir, `${name}.db`);
    sqlFile(file, ddl);
    const before = StateDb.inspectDatabase(file);
    assert.equal(before.validOodaSchema, true, `${name}: ${before.error}`);
    assert.equal(before.schemaVersion, 1);
    const upgraded = new StateDb(file);
    try { assert.equal(upgraded.getSchemaVersion(), 1, "CURRENT_SCHEMA_VERSION stays 1"); }
    finally { upgraded.close(); }
    const raw = new DatabaseSync(file, { readOnly: true });
    try {
      const tables = new Set(raw.prepare("SELECT name FROM sqlite_schema WHERE type = 'table'").all().map(({ name }) => name));
      for (const table of ["turn_recovery", "turn_attempts", "turn_effects", "route_health", "recovery_work", "health_incidents",
        "pending_deliveries", "builtin_schedules", "daemon_health", "objectives"]) assert.ok(tables.has(table), `${name}: ${table}`);
      const columns = (table: string) => raw.prepare("SELECT name FROM pragma_table_info(?)").all(table).map(({ name }) => name);
      assert.ok(columns("cron_jobs").includes("fallbacks_json"));
      assert.ok(columns("cron_jobs").includes("provider"));
      assert.ok(columns("cron_runs").includes("claim_context_json"));
    } finally { raw.close(); }
    const after = StateDb.inspectDatabase(file);
    assert.equal(after.validOodaSchema, true, `${name} upgraded: ${after.error}`);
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
  assert.match(snapshot("no-effects", (sql) => sql.exec("DROP TABLE turn_effects")).error ?? "",
    /missing required table\(s\): turn_effects/);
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
  assert.deepEqual(Object.keys(resilienceAdditiveColumns).sort(), ["cron_jobs", "cron_runs"]);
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
  // With maxSec = 0 (unlimited) the full Retry-After holds, and a later shorter cooldown never shortens it.
  assert.equal(db.recordRouteFailure({ ...opts, scopeKey: "uncapped", maxSec: 0, now, retryAfterMs: 900 * SEC }).notBefore, now + 900 * SEC);
  assert.equal(db.recordRouteFailure({ ...opts, scopeKey: "uncapped", maxSec: 0, now: now + 1 }).notBefore, now + 900 * SEC);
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

test("only one fenced half-open probe runs per route", (t) => {
  const { db } = fixture(t);
  const now = 5_000_000;
  const key = "pi:codex-lb";
  assert.deepEqual(db.tryAcquireRouteProbe(key, "daemon-a", now), { status: "healthy" });
  db.recordRouteFailure({ scopeKey: key, reason: "overload", now, baseSec: 30, maxSec: 300 });
  assert.deepEqual(db.tryAcquireRouteProbe(key, "daemon-a", now + 1), { status: "cooling", notBefore: now + 30 * SEC });
  const later = now + 31 * SEC;
  const first = db.tryAcquireRouteProbe(key, "daemon-a", later);
  assert.equal(first.status, "acquired");
  assert.deepEqual(db.tryAcquireRouteProbe(key, "daemon-b", later), { status: "busy", probeOwner: "daemon-a", probeStartedAt: later });
  assert.deepEqual(db.tryAcquireRouteProbe(key, "daemon-a", later), { status: "busy", probeOwner: "daemon-a", probeStartedAt: later });
  assert.equal(db.releaseRouteProbe(key, "wrong-token"), false);
  // A restarted daemon reclaims probes held by the dead incarnation.
  assert.equal(db.reclaimStaleRouteProbes("daemon-b"), 1);
  const second = db.tryAcquireRouteProbe(key, "daemon-b", later);
  assert.equal(second.status, "acquired");
  assert.equal(first.status === "acquired" && db.releaseRouteProbe(key, first.probeToken), false, "stale token cannot release");
  assert.ok(second.status === "acquired");
  // Fencing: another session's success (no token) never clears the live probe or the breaker.
  assert.equal(db.recordRouteSuccess(key, later + 1).recovered, false);
  assert.equal(db.getRouteHealth(key)?.probeToken, second.probeToken);
  assert.equal(db.getRouteHealth(key)?.failureCount, 1);
  // A failed probe (settled by its own token) ends the half-open window and starts the next cooldown step.
  const failed = db.recordRouteFailure({ scopeKey: key, reason: "overload", now: later, baseSec: 30, maxSec: 300,
    probeToken: second.probeToken });
  assert.equal(failed.probeToken, null);
  assert.equal(failed.notBefore, later + 60 * SEC);
  const third = db.tryAcquireRouteProbe(key, "daemon-b", later + 61 * SEC);
  assert.ok(third.status === "acquired");
  // Another session's failure while the probe runs keeps the probe (only its holder settles it).
  const foreign = db.recordRouteFailure({ scopeKey: key, reason: "overload", now: later + 61 * SEC, baseSec: 30, maxSec: 300 });
  assert.equal(foreign.probeToken, third.probeToken);
  // The prober's success must not erase the failure recorded after the probe started: its cooldown stands.
  const afterForeign = db.recordRouteSuccess(key, later + 62 * SEC, { probeToken: third.probeToken, attemptStartedAt: later + 61 * SEC - 1 });
  assert.equal(afterForeign.recovered, false);
  assert.equal(afterForeign.record.probeToken, null, "its own probe is released");
  assert.equal(afterForeign.record.notBefore, foreign.notBefore);
  // A clean probe success resets the breaker.
  const fourth = db.tryAcquireRouteProbe(key, "daemon-b", foreign.notBefore! + 1);
  assert.ok(fourth.status === "acquired");
  assert.equal(db.recordRouteSuccess(key, foreign.notBefore! + 2, { probeToken: fourth.probeToken, attemptStartedAt: foreign.notBefore! + 1 })
    .recovered, true);
  assert.deepEqual(db.tryAcquireRouteProbe(key, "daemon-b", foreign.notBefore! + 3), { status: "healthy" });

  // A probe that never settles is reclaimed on lookup after its TTL (not only at boot).
  const ttlKey = "endpoint:stuck";
  db.recordRouteFailure({ scopeKey: ttlKey, reason: "timeout", now, baseSec: 1, maxSec: 0 });
  const stuck = db.tryAcquireRouteProbe(ttlKey, "daemon-a", now + 2 * SEC, MIN);
  assert.equal(stuck.status, "acquired");
  assert.equal(db.tryAcquireRouteProbe(ttlKey, "daemon-a", now + 30 * SEC, MIN).status, "busy");
  const takeover = db.tryAcquireRouteProbe(ttlKey, "daemon-a", now + 2 * SEC + MIN, MIN);
  assert.equal(takeover.status, "acquired", "a stale probe is taken over");
  assert.equal(stuck.status === "acquired" && db.releaseRouteProbe(ttlKey, stuck.probeToken), false, "the stale holder lost its fence");
  assert.equal(db.earliestRouteRetryAt([ttlKey], now + 3 * SEC + MIN, MIN), now + 2 * SEC + 2 * MIN, "busy until the probe TTL");
  assert.equal(db.earliestRouteRetryAt([ttlKey, "never-failed"], now), null, "a healthy candidate is attemptable now");
});

// --- Turn recovery, fenced attempts & effects ---

test("fenced attempts never repeat a confirmed effect and pause on uncertain ones", (t) => {
  const { db, sessionId } = fixture(t);
  const now = 10_000;
  const a1 = db.recordTurnAttempt({ eventId: "e1", sessionId, runner: "pi", provider: "codex-lb", model: "m", routeKey: "pi:codex-lb",
    admission: { policy: "frozen" }, now });
  assert.equal(a1.ordinal, 1);
  assert.equal(a1.generation, 1);
  assert.equal(db.isCurrentTurnAttempt("e1", a1.attemptId), true);
  assert.equal(db.getTurnRecovery("e1")?.state, "running");

  const sent = db.reserveTurnEffect({ eventId: "e1", operationId: "slack:post:1", attemptId: a1.attemptId, kind: "tool", target: "slack_post", now });
  assert.equal(sent.status, "reserved");
  assert.equal(db.reserveTurnEffect({ eventId: "e1", operationId: "slack:post:1", attemptId: a1.attemptId, kind: "tool", now }).status,
    "conflict", "a live reservation is granted exactly once, even to its holder");
  assert.equal(db.settleTurnEffect({ eventId: "e1", operationId: "slack:post:1", attemptId: a1.attemptId, state: "confirmed",
    receiptRef: "ts-1", now }), true);
  assert.equal(db.reserveTurnEffect({ eventId: "e1", operationId: "fs:write:1", attemptId: a1.attemptId, kind: "tool", now }).status, "reserved");
  assert.equal(db.reserveTurnEffect({ eventId: "e1", operationId: "rm:1", attemptId: a1.attemptId, kind: "tool", now }).status, "reserved");
  assert.equal(db.settleTurnEffect({ eventId: "e1", operationId: "rm:1", attemptId: a1.attemptId, state: "failed", now }), true);
  assert.equal(db.finishTurnAttempt(a1.attemptId, { status: "failed", failure: failure(), now: now + 1 }), true);
  assert.equal(db.finishTurnAttempt(a1.attemptId, { status: "succeeded", now: now + 2 }), false, "finished once");
  assert.equal(db.getTurnAttempt(a1.attemptId)?.reason, "rate_limit");
  assert.equal(db.getTurnAttempt(a1.attemptId)?.failure?.kind, "rate_limit");

  const a2 = db.recordTurnAttempt({ eventId: "e1", sessionId, runner: "claude-cli", admission: { policy: "widened" }, now: now + 3 });
  assert.equal(a2.ordinal, 2);
  assert.equal(db.isCurrentTurnAttempt("e1", a1.attemptId), false);
  assert.deepEqual(db.getTurnRecovery("e1")?.admission, { policy: "frozen" }, "admission is frozen at first write");
  const confirmed = db.reserveTurnEffect({ eventId: "e1", operationId: "slack:post:1", attemptId: a2.attemptId, kind: "tool", now });
  assert.equal(confirmed.status, "already_confirmed");
  assert.equal(confirmed.effect?.receiptRef, "ts-1");
  assert.equal(db.reserveTurnEffect({ eventId: "e1", operationId: "fs:write:1", attemptId: a2.attemptId, kind: "tool", now }).status,
    "conflict", "a live reservation held by another executor is never granted to a second one");
  assert.equal(db.reserveTurnEffect({ eventId: "e1", operationId: "rm:1", attemptId: a2.attemptId, kind: "tool", now }).status,
    "reserved", "a definitively failed effect may be retried");
  assert.equal(db.reserveTurnEffect({ eventId: "e1", operationId: "new", attemptId: a1.attemptId, kind: "tool", now }).status, "fenced");
  assert.equal(db.settleTurnEffect({ eventId: "e1", operationId: "fs:write:1", attemptId: a2.attemptId, state: "confirmed", now }), false,
    "only the reserving attempt settles its barrier");

  // A third attempt supersedes a still-running one.
  const a3 = db.recordTurnAttempt({ eventId: "e1", sessionId, runner: "pi", now: now + 4 });
  assert.equal(db.getTurnAttempt(a2.attemptId)?.status, "superseded");
  assert.equal(db.settleTurnRecovery("e1", { state: "settled", attemptId: a2.attemptId, now: now + 5 }), false, "stale fence");
  assert.equal(db.settleTurnRecovery("e1", { state: "settled", attemptId: a3.attemptId, now: now + 5 }), true);
  assert.deepEqual(db.listTurnAttempts("e1").map(({ ordinal }) => ordinal), [1, 2, 3]);
  assert.deepEqual(db.listTurnEffects("e1").map(({ operationId }) => operationId).sort(), ["fs:write:1", "rm:1", "slack:post:1"]);

  // A settled turn is never revived.
  assert.equal(db.upsertTurnRecovery({ eventId: "e1", sessionId, nextAt: now, now: now + 6 }).state, "settled");
  assert.throws(() => db.recordTurnAttempt({ eventId: "e1", sessionId, runner: "pi", now: now + 7 }), /already settled/);
  assert.equal(db.isCurrentTurnAttempt("e1", a3.attemptId), false);
});

test("the durable retry queue claims one turn per session and boot recovery fences dead attempts", (t) => {
  const { db, sessionId, eventId } = fixture(t);
  const now = 50_000;
  db.upsertTurnRecovery({ eventId: "q1", sessionId: "s-q", nextAt: now, reason: "overload", incrementRound: true, now: now - 2 });
  db.upsertTurnRecovery({ eventId: "q2", sessionId: "s-q", nextAt: now, reason: "overload", incrementRound: true, now: now - 1 });
  db.upsertTurnRecovery({ eventId: "later", sessionId: "s-later", nextAt: now + MIN, now });
  const claimed = db.claimDueTurnRecovery(now, "daemon-a");
  assert.deepEqual(claimed.map(({ eventId: id }) => id), ["q1"], "per-session order; future rows wait");
  assert.equal(claimed[0].generation, 1);
  assert.equal(claimed[0].round, 1);
  assert.equal(claimed[0].claimOwner, "daemon-a");
  assert.deepEqual(db.claimDueTurnRecovery(now, "daemon-a"), [], "q2 waits behind the running q1");
  // Rescheduling bumps the round without changing frozen admission.
  const rescheduled = db.upsertTurnRecovery({ eventId: "q1", sessionId: "s-q", nextAt: now + 5, incrementRound: true, now });
  assert.deepEqual([rescheduled.state, rescheduled.round, rescheduled.activeAttemptId], ["pending", 2, null]);

  // Boot recovery: a running attempt with an unsettled effect needs review; one without is rescheduled.
  const risky = db.recordTurnAttempt({ eventId: "risky", sessionId: "s-risky", runner: "pi", now });
  db.reserveTurnEffect({ eventId: "risky", operationId: "op", attemptId: risky.attemptId, kind: "tool", now });
  const safe = db.recordTurnAttempt({ eventId: "safe", sessionId: "s-safe", runner: "pi", now });
  db.recordTurnAttempt({ eventId: "done", sessionId: "s-done", runner: "pi", now });
  db.settleTurnRecovery("done", { state: "settled", now });

  // Legacy interrupted ingress has no turn_recovery row and must never be revived.
  assert.equal(db.claimIngressDispatch(eventId, "legacy-run"), true);
  db.settleIngressDispatch(eventId, "interrupted");

  const recovered = db.recoverActiveTurnAttemptsOnBoot(now + 10);
  assert.equal(recovered.interruptedAttempts, 3);
  assert.deepEqual(recovered.needsReview.map(({ eventId: id }) => id), ["risky"]);
  assert.deepEqual(recovered.rescheduled.map(({ eventId: id }) => id).sort(), ["safe"]);
  assert.equal(db.getTurnAttempt(safe.attemptId)?.status, "interrupted");
  assert.equal(db.listTurnEffects("risky")[0].state, "uncertain");
  assert.equal(db.getTurnRecovery("done")?.state, "settled");
  assert.equal(db.getTurnRecovery(eventId), null);
  const raw = new DatabaseSync(db.dbPath, { readOnly: true });
  try {
    assert.equal(raw.prepare("SELECT status FROM ingress_dispatches WHERE event_id = ?").get(eventId)?.status, "interrupted");
  } finally { raw.close(); }

  const reclaimed = db.claimDueTurnRecovery(now + 10, "daemon-b").map(({ eventId: id }) => id).sort();
  assert.deepEqual(reclaimed, ["q1", "safe"]);
  assert.equal(db.getTurnRecovery("safe")?.generation, 2, "every claim bumps the fence");
  assert.deepEqual(db.listTurnRecoveries({ states: ["needs_review"] }).map(({ eventId: id }) => id), ["risky"]);
  assert.equal(sessionId.length > 0, true);
});

// --- Recovery work, outage refunds & Ledger→Steward handoff ---

test("ledger reminders reserve then settle, refund outages, and hand off to the Steward on exhaustion", (t) => {
  const { db, spawn } = fixture(t);
  const { child, objective } = spawn({});
  const now = Date.now() + 10 * DAY;
  db.finishChildRun({ ...child, status: "interrupted", endedAt: now - HOUR, resultText: null }, {
    now: now - HOUR, judgeEnabled: false, initialCheckDelaySec: 900, maxAutoAttempts: 3,
  });
  assert.equal(db.getObjective(objective!.objectiveId)?.nextCheckAt, null, "the ledger owns interrupted attempts");
  const claim = { staleRunningSec: 0, remindCooldownSec: 60, maxRemindersPerRun: 2, daemonId: "daemon-a" };
  const due = (at: number) => db.claimDueObjectives({ now: at, minRecheckSec: 0, maxBackoffSec: 0, maxItems: 0, maxRemindersPerRun: 2 });

  // Reserve without spending budget.
  const [first] = db.reserveOrchestratorReminders({ ...claim, now });
  assert.equal(first.entry.runId, child.runId);
  assert.equal(db.getChildRun(child.runId) && db.listOrchestratorLedger()[0].remindCount, 0);
  assert.deepEqual(db.reserveOrchestratorReminders({ ...claim, now }), [], "a held claim is never double-dispatched");

  // An infra outage refunds the claim and holds the run; no counters advance.
  assert.equal(db.deferRecoveryWorkOnOutage(LEDGER_REMINDER_WORK, child.runId, first.claimToken, now + 5 * MIN, now), true);
  assert.equal(db.listOrchestratorLedger()[0].remindCount, 0);
  assert.equal(db.listOrchestratorLedger()[0].lastRemindedAt, null);
  assert.equal(db.getRecoveryWork(LEDGER_REMINDER_WORK, child.runId)?.infraDeferrals, 1);
  assert.deepEqual(db.reserveOrchestratorReminders({ ...claim, now: now + MIN }), [], "outage hold");
  // Outage-held objectives never age toward check-in or auto-park.
  const stale = db.listStaleObjectivesForCheckinOrPark({ now: now + MIN, autoParkAfterDays: 5, parkGraceHours: 24 });
  assert.deepEqual([...stale.checkin, ...stale.park], []);

  const [second] = db.reserveOrchestratorReminders({ ...claim, now: now + 6 * MIN });
  assert.ok(second);
  const one = db.commitOrchestratorReminderDelivered(child.runId, now + 6 * MIN, 2, second.claimToken);
  assert.deepEqual([one.entry?.remindCount, one.released, one.objective], [1, false, null]);
  assert.equal(db.getRecoveryWork(LEDGER_REMINDER_WORK, child.runId)?.infraNotBefore, null, "settling clears the hold");
  assert.deepEqual(due(now + 6 * MIN), [], "still ledger-owned with budget left");
  assert.deepEqual(db.reserveOrchestratorReminders({ ...claim, now: now + 6 * MIN + SEC }), [], "cooldown");

  const handoffAt = now + 8 * MIN;
  const [third] = db.reserveOrchestratorReminders({ ...claim, now: handoffAt });
  const last = db.commitOrchestratorReminderDelivered(child.runId, handoffAt, 2, third.claimToken);
  assert.equal(last.entry?.remindCount, 2);
  assert.equal(last.released, true);
  assert.equal(last.objective?.nextCheckAt, handoffAt, "a NULL next_check_at becomes due for the Steward");
  assert.equal(db.getRecoveryWork(LEDGER_REMINDER_WORK, child.runId)?.ownershipState, "released");
  assert.deepEqual(db.reserveOrchestratorReminders({ ...claim, maxRemindersPerRun: 0, now: handoffAt + HOUR }), [],
    "released runs are never reminded again");
  assert.deepEqual(due(handoffAt).map(({ objectiveId }) => objectiveId), [objective!.objectiveId]);
});

test("ledger ownership ends once reminders are exhausted even without an explicit release", (t) => {
  const { db, spawn } = fixture(t);
  const { child, objective } = spawn({});
  const now = Date.now() + HOUR;
  db.finishChildRun({ ...child, status: "failed", endedAt: now, error: "boom" }, {
    now, judgeEnabled: false, initialCheckDelaySec: 0, maxAutoAttempts: 3,
  });
  const due = (max: number) => db.claimDueObjectives({ now: now + MIN, minRecheckSec: 0, maxBackoffSec: 0, maxItems: 0,
    maxRemindersPerRun: max }).map(({ objectiveId }) => objectiveId);
  assert.deepEqual(due(3), [], "unresolved, undelivered, budget left");
  db.claimOrchestratorReminders({ now, staleRunningSec: 0, remindCooldownSec: 0, maxRemindersPerRun: 1 });
  assert.deepEqual(due(0), [], "0 = unlimited: the ledger still owns it");
  assert.deepEqual(due(1), [objective!.objectiveId], "exhausted budget hands off");
});

test("Steward work deferred by an outage is held instead of backing off", (t) => {
  const { db, origin } = fixture(t);
  const now = Date.now();
  const created = db.createObjective({ ...origin, title: "Fix deploy", objective: "Fix the deploy", nextCheckAt: now, now });
  const token = db.reserveRecoveryWork({ kind: STEWARD_CHECK_WORK, subjectId: created.objectiveId, daemonId: "d", version: created.version,
    episode: created.episode, now });
  assert.ok(token);
  assert.equal(db.reserveRecoveryWork({ kind: STEWARD_CHECK_WORK, subjectId: created.objectiveId, daemonId: "d2", now }), null);
  assert.equal(db.reclaimStaleRecoveryWork("d"), 0);
  assert.equal(db.reclaimStaleRecoveryWork("d2"), 1, "a new daemon reclaims the dead daemon's claim");
  const again = db.reserveRecoveryWork({ kind: STEWARD_CHECK_WORK, subjectId: created.objectiveId, daemonId: "d2", now })!;
  assert.equal(db.deferRecoveryWorkOnOutage(STEWARD_CHECK_WORK, created.objectiveId, "bogus", now + HOUR, now), false);
  assert.equal(db.deferRecoveryWorkOnOutage(STEWARD_CHECK_WORK, created.objectiveId, again, now + HOUR, now), true);
  const claim = (at: number) => db.claimDueObjectives({ now: at, minRecheckSec: 0, maxBackoffSec: 0, maxItems: 0 });
  assert.deepEqual(claim(now + MIN), [], "held");
  assert.equal(db.getObjective(created.objectiveId)?.lastCheckedAt, null, "backoff did not advance");
  const stale = (at: number) => db.listStaleObjectivesForCheckinOrPark({ now: at, autoParkAfterDays: 5, parkGraceHours: 24 });
  // Pre-settlement: an expired hold still awaits its recovery check, so the row never ages toward check-in or
  // auto-park until that check actually settles (recovery runs before any stale-park evaluation).
  assert.equal(stale(now + 10 * DAY).checkin.length, 0, "an unsettled outage hold never ages toward check-in");
  assert.deepEqual(claim(now + HOUR + 1).map(({ objectiveId }) => objectiveId), [created.objectiveId]);
  const settleToken = db.reserveRecoveryWork({ kind: STEWARD_CHECK_WORK, subjectId: created.objectiveId, daemonId: "d2", now: now + HOUR + 2 })!;
  assert.equal(db.settleRecoveryWork(STEWARD_CHECK_WORK, created.objectiveId, settleToken, now + HOUR + 3), true);
  assert.equal(db.getRecoveryWork(STEWARD_CHECK_WORK, created.objectiveId)?.infraDeferrals, 0);
  assert.equal(stale(now + 10 * DAY).checkin.length, 1, "once the recovery check settled, the row ages normally again (minus the hold)");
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

// --- Outbound reservation ---

test("reserveOutboundIntentIfAbsent never overwrites a live outbound intent", (t) => {
  const { db, sessionId } = fixture(t);
  const intent = (operationId: string) => ({ operationId, sessionId, runId: "run", medium: "slack", target: { channelId: "D1" } });
  assert.equal(db.reserveOutboundIntentIfAbsent(intent("health:1:1:open")), "reserved");
  assert.equal(db.getOutboundIntent("health:1:1:open")?.status, "in_flight");
  assert.equal(db.reserveOutboundIntentIfAbsent(intent("health:1:1:open")), "in_flight");
  db.recordOutboundIntent({ ...intent("health:1:1:open"), status: "committed", platformReceipt: { messageId: "m1" } });
  assert.equal(db.reserveOutboundIntentIfAbsent(intent("health:1:1:open")), "already_committed");
  assert.equal(db.getOutboundIntent("health:1:1:open")?.status, "committed");

  assert.equal(db.reserveOutboundIntentIfAbsent(intent("crashed")), "reserved");
  db.sweepInterruptedOnBoot();
  assert.equal(db.reserveOutboundIntentIfAbsent(intent("crashed")), "unknown");
  assert.equal(db.getOutboundIntent("crashed")?.status, "unknown");

  db.recordOutboundIntent({ ...intent("failed"), status: "failed" });
  assert.equal(db.reserveOutboundIntentIfAbsent(intent("failed")), "reserved", "a definitive failure may be retried");
});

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

test("daemon health reports an unclean previous exit", (t) => {
  const { db } = fixture(t);
  assert.equal(db.recordDaemonBoot("a", 1).uncleanPrevious, false);
  assert.equal(db.recordDaemonTick("a", 2), true);
  assert.equal(db.recordDaemonTick("stale", 3), false);
  const crashed = db.recordDaemonBoot("b", 4);
  assert.deepEqual([crashed.uncleanPrevious, crashed.previous?.daemonId, crashed.previous?.lastTickAt], [true, "a", 2]);
  assert.equal(db.recordDaemonCleanStop("b", 5), true);
  const clean = db.recordDaemonBoot("c", 6);
  assert.deepEqual([clean.uncleanPrevious, clean.current.bootCount], [false, 3]);
});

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

test("boot recovery treats any non-failed effect (even confirmed) as a replay barrier", (t) => {
  const { db } = fixture(t);
  const now = 70_000;
  const confirmed = db.recordTurnAttempt({ eventId: "paid", sessionId: "s-paid", runner: "pi", now });
  db.reserveTurnEffect({ eventId: "paid", operationId: "pay", attemptId: confirmed.attemptId, kind: "tool", now });
  db.settleTurnEffect({ eventId: "paid", operationId: "pay", attemptId: confirmed.attemptId, state: "confirmed", now });
  const failedOnly = db.recordTurnAttempt({ eventId: "noop", sessionId: "s-noop", runner: "pi", now });
  db.reserveTurnEffect({ eventId: "noop", operationId: "rm", attemptId: failedOnly.attemptId, kind: "tool", now });
  db.settleTurnEffect({ eventId: "noop", operationId: "rm", attemptId: failedOnly.attemptId, state: "failed", now });
  assert.equal(db.hasTurnMutationBarrier("paid"), true);
  assert.equal(db.hasTurnMutationBarrier("noop"), false);
  const recovered = db.recoverActiveTurnAttemptsOnBoot(now + 1);
  assert.deepEqual(recovered.needsReview.map(({ eventId, reason }) => [eventId, reason]), [["paid", "effect_barrier"]]);
  assert.deepEqual(recovered.rescheduled.map(({ eventId }) => eventId), ["noop"], "a definitively failed effect is not a barrier");
});

test("the recovery timer only sees claimable rows, so a blocked session never spins it", (t) => {
  const { db } = fixture(t);
  const now = 80_000;
  db.recordTurnAttempt({ eventId: "busy", sessionId: "s1", runner: "pi", now });
  db.upsertTurnRecovery({ eventId: "queued-behind", sessionId: "s1", nextAt: now - 5_000, now: now + 1 });
  assert.equal(db.nextClaimableTurnRecoveryAt(), null, "overdue but blocked by a running row: not claimable");
  db.upsertTurnRecovery({ eventId: "other", sessionId: "s2", nextAt: now + 9_000, now });
  db.upsertTurnRecovery({ eventId: "other-newer", sessionId: "s2", nextAt: now + 1_000, now: now + 2 });
  assert.equal(db.nextClaimableTurnRecoveryAt(), now + 9_000, "only a session's oldest pending row is claimable");
  assert.equal(db.countTurnRecoveries(["pending"]), 3);
  assert.equal(db.countTurnRecoveries(["running", "pending"]), 4);
  db.settleTurnRecovery("busy", { state: "settled", now });
  assert.equal(db.nextClaimableTurnRecoveryAt(), now - 5_000);
  assert.deepEqual(db.listTurnRecoveries({ states: ["settled"] }).map(({ eventId }) => eventId), ["busy"]);
});

test("settle-and-enqueue and health-alert outbox writes are atomic", (t) => {
  const { db, sessionId } = fixture(t);
  const now = 90_000;
  const attempt = db.recordTurnAttempt({ eventId: "answered", sessionId, runner: "pi", now });
  const plan = { operationId: "turn:answered:final", sessionId, medium: "slack", target: { channelId: "D1" }, payload: { text: "Done" }, now };
  // A stale fence settles nothing and enqueues nothing.
  const fenced = db.settleTurnRecoveryAndEnqueueDelivery("answered", { state: "settled", attemptId: "stale", now }, plan);
  assert.deepEqual([fenced.settled, fenced.delivery], [false, null]);
  assert.equal(db.getPendingDelivery(plan.operationId), null);
  const done = db.settleTurnRecoveryAndEnqueueDelivery("answered", { state: "settled", attemptId: attempt.attemptId, now }, plan);
  assert.deepEqual([done.settled, done.created, done.recovery?.state, done.delivery?.eventId], [true, true, "settled", "answered"]);
  const replay = db.settleTurnRecoveryAndEnqueueDelivery("answered", { state: "settled", now }, plan);
  assert.deepEqual([replay.settled, replay.created, replay.delivery?.operationId], [false, false, plan.operationId], "idempotent");

  const observe = (ok: boolean, at: number, planAlert: Parameters<StateDb["recordHealthObservationWithAlert"]>[1]) =>
    db.recordHealthObservationWithAlert({ scopeKey: "endpoint:x", component: "pi:x", ok, reason: "overload", failureThreshold: 1, now: at },
      planAlert);
  const alert: Parameters<StateDb["recordHealthObservationWithAlert"]>[1] = ({ phase, incident }) => ({
    operationId: `health:${incident.scopeKey}:${incident.episode}:${phase}`, sessionId, medium: "owner_dm", target: { channelId: "owner" },
    payload: { text: phase },
  });
  // If planning the alert fails, the incident transition rolls back with it (both or neither).
  assert.throws(() => observe(false, now, () => { throw new Error("boom"); }), /boom/);
  assert.deepEqual(db.listHealthIncidents(), []);
  const opened = observe(false, now, alert);
  assert.deepEqual([opened.opened?.state, opened.alerts.map(({ operationId }) => operationId)], ["open", ["health:endpoint:x:1:open"]]);
  assert.equal(observe(false, now + 1, alert).alerts.length, 0, "coalesced: no second alert");
  const closed = observe(true, now + 2, alert);
  assert.deepEqual(closed.alerts.map(({ operationId }) => operationId), ["health:endpoint:x:1:recovered"]);
});

test("a minted root reuses the conversation's canonical key; sessions_send ingress carries provenance", (t) => {
  const { db, sessionId, conversationId } = fixture(t);
  db.archiveSession(sessionId);
  const minted = db.mintRootSessionForConversation(conversationId);
  assert.notEqual(minted.sessionId, sessionId);
  assert.equal(minted.sessionKey, "thread", "the next human message (routed by this key) continues in the minted root");
  assert.equal(db.getSessionByKey("thread")?.sessionId, minted.sessionId);
  assert.equal(db.mintRootSessionForConversation(conversationId).sessionId, minted.sessionId, "idempotent while active");
  const sent = db.commitIngress({ eventKey: "send-1", sessionKey: "thread", prompt: "from a sibling", provenance: "sessions_send",
    principal: { medium: "slack", accountId: "T1", channelId: "D1", chatType: "direct", userId: "U1" } });
  const raw = new DatabaseSync(db.dbPath, { readOnly: true });
  try {
    const payload = JSON.parse(String(raw.prepare("SELECT payload_json FROM events WHERE event_id = ?").get(sent.eventId!)?.payload_json));
    assert.equal(payload.provenance, "sessions_send");
  } finally { raw.close(); }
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
  assert.equal(db.claimCronSlot(job, run, 9_999, { creator: "U1", instanceId: job.instanceId }), true);
  const claimed = db.getCronJob(job.id)!;
  // Spent as soon as the slot is claimed (not when the run finishes): a crash mid-run never re-fires it.
  assert.deepEqual([claimed.enabled, claimed.nextRunAt, claimed.spent], [true, null, true]);
  assert.deepEqual(db.getCronRunClaimContext("run-1"), { creator: "U1", instanceId: job.instanceId });
  assert.equal(db.claimCronSlot(job, { ...run, id: "run-2" }, null), false, "the slot is consumed exactly once");

  db.finishCronRun({ ...run, status: "error", endedAt: 2_000, error: "boom" }, job, { from: 1_000, to: 5_000 });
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

// --- Human ingress ---

test("human ingress refreshes progress without touching parked rows and still bumps the check-in episode", (t) => {
  const { db, origin, conversationId } = fixture(t);
  const t0 = Date.now() - 6 * DAY;
  const create = (title: string) => db.createObjective({ ...origin, title, objective: title, nextCheckAt: t0 + DAY, now: t0 });
  const active = create("Active");
  const pending = create("Pending check-in");
  const parked = create("Parked");
  const other = db.createObjective({ ...origin, originConversationId: db.commitIngress({
    eventKey: "other", sessionKey: "other", prompt: "hi",
    principal: { medium: "slack", accountId: "T1", channelId: "C9", chatType: "channel", userId: "U1" },
  }).conversationId, title: "Elsewhere", objective: "Elsewhere", now: t0 });
  const checkinAt = t0 + 5 * DAY;
  const sent = db.markFinalCheckinSentCas({ objectiveId: pending.objectiveId, episode: pending.episode,
    expectedLastProgressAt: pending.lastProgressAt, now: checkinAt, parkGraceHours: 24 })!;
  db.updateObjective({ objectiveId: parked.objectiveId, park: true, author: "test", now: t0 });

  const now = checkinAt + HOUR;
  const replies = db.recordHumanIngressForConversation(conversationId, now);
  assert.deepEqual(replies.map(({ objectiveId }) => objectiveId), [pending.objectiveId]);
  assert.equal(replies[0].episode, sent.episode + 1);
  assert.equal(replies[0].finalCheckinSentAt, null);
  assert.ok(db.listObjectiveNotes(pending.objectiveId).some(({ kind }) => kind === "checkin_reply"));

  const refreshed = db.getObjective(active.objectiveId)!;
  assert.equal(refreshed.lastProgressAt, now);
  assert.deepEqual([refreshed.version, refreshed.episode], [active.version, active.episode], "a liveness refresh keeps CAS tokens valid");
  assert.equal(db.listObjectiveNotes(active.objectiveId).some(({ kind }) => kind === "checkin_reply"), false);
  assert.equal(db.getObjective(parked.objectiveId)?.lastProgressAt, t0, "parked rows are never touched");
  assert.equal(db.getObjective(other.objectiveId)?.lastProgressAt, t0, "other conversations are not refreshed");
  const stale = db.listStaleObjectivesForCheckinOrPark({ now, autoParkAfterDays: 5, parkGraceHours: 24 });
  assert.deepEqual([...stale.checkin, ...stale.park].map(({ title }) => title), ["Elsewhere"]);

  // Restricting to controllable objectives limits the refresh too.
  const later = now + HOUR;
  db.recordHumanIngressForConversation(conversationId, later, { allowedObjectiveIds: new Set([pending.objectiveId]) });
  assert.equal(db.getObjective(active.objectiveId)?.lastProgressAt, now);
  assert.equal(db.getObjective(pending.objectiveId)?.lastProgressAt, later);
});

// --- Root sessions & legacy adoption ---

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

test("legacy unresolved orchestrators can be listed and adopted idempotently", (t) => {
  const { db, spawn, origin } = fixture(t);
  const { child: legacy } = spawn();
  const { child: linked } = spawn({});
  assert.deepEqual(db.listUnlinkedUnresolvedOrchestrators().map(({ runId }) => runId), [legacy.runId]);
  const now = Date.now();
  db.finishChildRun({ ...legacy, status: "failed", endedAt: now, error: "boom" });
  const adopted = db.adoptLegacyOrchestrator(legacy.runId, { ...origin, title: "Legacy", objective: "Finish legacy work", now });
  assert.equal(adopted.created, true);
  assert.deepEqual([adopted.objective.latestRunId, adopted.objective.nextCheckAt], [legacy.runId, now]);
  assert.equal(db.getChildRun(legacy.runId)?.objectiveId, adopted.objective.objectiveId);
  assert.ok(db.listObjectiveNotes(adopted.objective.objectiveId).some(({ kind }) => kind === "adopted"));
  const again = db.adoptLegacyOrchestrator(legacy.runId, { ...origin, title: "Other", objective: "Other", now });
  assert.deepEqual([again.created, again.objective.objectiveId], [false, adopted.objective.objectiveId]);
  assert.deepEqual(db.listUnlinkedUnresolvedOrchestrators(), []);
  assert.throws(() => db.adoptLegacyOrchestrator("missing", { ...origin, title: "x", objective: "x", now }), /Unknown orchestrator run/);
  assert.ok(linked.objectiveId);
});

// --- Config, cron schema, SDK & MCP knobs ---

test("fallback and resilience config defaults validate with 0 = unlimited/off knobs", () => {
  const cfg = defaultConfig();
  assert.deepEqual(cfg.runtime.fallbacks, []);
  assert.deepEqual(cfg.runtime.failover, { cooldownBaseSec: 30, cooldownMaxSec: 300 });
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

test("R2 P0 #1: boot consumes a Steward check / Ledger reminder whose launched turn parked at needs_review", (t) => {
  const { db, origin, spawn } = fixture(t);
  const now = Date.now();
  /** A background turn the dead daemon launched for `claimToken`: one recorded (reserved) mutation, then a crash. */
  const launch = (kind: string, subjectId: string, claimToken: string, key: string) => {
    const receipt = db.commitIngress({
      eventKey: `bg-${key}`, sessionKey: key, prompt: "background check", lane: "heartbeat",
      principal: { medium: "heartbeat", chatType: "internal", isBot: true },
      recoveryMeta: { recoveryWork: [{ kind, subjectId, claimToken }] },
    });
    const attempt = db.recordTurnAttempt({ eventId: receipt.eventId!, sessionId: receipt.sessionId, runner: "pi", now });
    assert.equal(db.reserveTurnEffect({ eventId: receipt.eventId!, operationId: `tool:${attempt.attemptId}:c1`, attemptId: attempt.attemptId,
      kind: "tool", target: "update_record", now }).status, "reserved");
    return receipt.eventId!;
  };

  // Steward: a due objective whose check launched a turn that mutated before the crash.
  const steward = db.createObjective({ ...origin, title: "Fix deploy", objective: "Fix the deploy", nextCheckAt: now, now });
  const stewardToken = db.reserveRecoveryWork({ kind: STEWARD_CHECK_WORK, subjectId: steward.objectiveId, daemonId: "dead", version: steward.version,
    episode: steward.episode, now })!;
  const stewardEvent = launch(STEWARD_CHECK_WORK, steward.objectiveId, stewardToken, "objective-steward:dead-1");
  // Control: an unlinked claim of the dead daemon (its turn never started) is released as before.
  const idle = db.createObjective({ ...origin, title: "Idle", objective: "Idle objective", nextCheckAt: now, now });
  assert.ok(db.reserveRecoveryWork({ kind: STEWARD_CHECK_WORK, subjectId: idle.objectiveId, daemonId: "dead", now }));

  // Ledger: an interrupted orchestrator run whose reminder turn mutated before the crash.
  const { child } = spawn({});
  db.finishChildRun({ ...child, status: "interrupted", endedAt: now - HOUR, resultText: null }, {
    now: now - HOUR, judgeEnabled: false, initialCheckDelaySec: 900, maxAutoAttempts: 3,
  });
  const claim = { staleRunningSec: 0, remindCooldownSec: 60, maxRemindersPerRun: 3, daemonId: "dead" };
  const [reminder] = db.reserveOrchestratorReminders({ ...claim, now });
  assert.ok(reminder);
  launch(LEDGER_REMINDER_WORK, child.runId, reminder.claimToken, "slack:D1:ledger-wake");

  // Boot order: turns first (the crashed attempts park at needs_review), then the background claims.
  const turns = db.recoverActiveTurnAttemptsOnBoot(now + SEC);
  assert.equal(turns.needsReview.length, 2);
  assert.equal(db.getTurnRecovery(stewardEvent)?.state, "needs_review");
  const released = db.reclaimStaleRecoveryWork("alive", { now: now + SEC, maxRemindersPerRun: 3, stewardReviewHoldMs: HOUR });
  assert.equal(released, 1, "only the unlinked claim is released back as due");

  // The Steward check is spent and its objective is not immediately re-reservable.
  assert.equal(db.getRecoveryWork(STEWARD_CHECK_WORK, steward.objectiveId)?.claimToken, null);
  assert.equal(db.getObjective(steward.objectiveId)?.nextCheckAt, now + SEC + HOUR, "next check held out, not due now");
  const due = db.reserveDueObjectives({ now: now + 2 * SEC, minRecheckSec: 0, maxBackoffSec: 0, maxItems: 0, daemonId: "alive" });
  assert.deepEqual(due.map(({ objective }) => objective.objectiveId), [idle.objectiveId]);
  // The Ledger reminder is spent (budget + cooldown advance), never re-dispatched as a fresh turn.
  const entry = db.listOrchestratorLedger().find(({ runId }) => runId === child.runId)!;
  assert.deepEqual([entry.remindCount, entry.lastRemindedAt], [1, now + SEC]);
  assert.deepEqual(db.reserveOrchestratorReminders({ ...claim, daemonId: "alive", now: now + 2 * SEC }), [], "cooldown, not due");
});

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

test("R2 Fable P1-A: a Steward check that edits blockerSummary still applies its backoff on settlement", (t) => {
  const { db, origin } = fixture(t);
  const now = Date.now();
  const created = db.createObjective({ ...origin, title: "Fix deploy", objective: "Fix the deploy", nextCheckAt: now, now });
  const [reserved] = db.reserveDueObjectives({ now, minRecheckSec: 60, maxBackoffSec: 0, initialBackoffSec: 60, maxItems: 0, daemonId: "d" });
  assert.equal(reserved.objective.objectiveId, created.objectiveId);
  // The check itself edits the blocker (and status): the version moves, the schedule does not.
  db.updateObjective({ objectiveId: created.objectiveId, now: now + SEC, author: "steward", status: "blocked",
    blockerKind: "needs_third_party", blockerSummary: "Waiting on the vendor" });
  assert.equal(db.getObjective(created.objectiveId)?.nextCheckAt, now, "untouched schedule");
  assert.equal(db.settleRecoveryWork(STEWARD_CHECK_WORK, created.objectiveId, reserved.claimToken, now + 2 * SEC), true);
  const settled = db.getObjective(created.objectiveId)!;
  assert.deepEqual([settled.lastCheckedAt, settled.nextCheckAt], [now + 2 * SEC, now + 2 * SEC + MIN], "backoff applied");

  // A check whose schedule was moved meanwhile (e.g. progress re-scheduled it) keeps that schedule.
  const other = db.createObjective({ ...origin, title: "Other", objective: "Other goal", nextCheckAt: now, now });
  const [second] = db.reserveDueObjectives({ now, minRecheckSec: 60, maxBackoffSec: 0, initialBackoffSec: 60, maxItems: 0, daemonId: "d" });
  assert.equal(second.objective.objectiveId, other.objectiveId);
  db.updateObjective({ objectiveId: other.objectiveId, now: now + SEC, author: "human", nextCheckAt: now + DAY });
  db.settleRecoveryWork(STEWARD_CHECK_WORK, other.objectiveId, second.claimToken, now + 2 * SEC);
  assert.equal(db.getObjective(other.objectiveId)?.nextCheckAt, now + DAY);
});

test("R2 Fable P1-B: a live probe defers waiters by one retry step; a recovery wakes retries waiting on that route", (t) => {
  const { db, sessionId } = fixture(t);
  const now = Date.now();
  const scope = "endpoint:pool:443";
  db.recordRouteFailure({ scopeKey: scope, reason: "pool_unavailable", now, baseSec: 0, maxSec: 0 });
  const probe = db.tryAcquireRouteProbe(scope, "other-daemon", now);
  assert.equal(probe.status, "acquired");
  assert.equal(db.earliestRouteRetryAt([scope], now + SEC, 15 * MIN, 5 * SEC), now + 6 * SEC, "one retry step, not the probe TTL");
  assert.equal(db.earliestRouteRetryAt([scope], now + SEC, 15 * MIN), now + 15 * MIN, "legacy: the probe TTL");

  // Three pending retries: one last ran on this route, one never got an attempt, one is blocked on another route.
  const pending = (key: string, route: string | null) => {
    const { eventId } = db.commitIngress({ eventKey: key, sessionKey: `s-${key}`, prompt: key,
      principal: { medium: "slack", accountId: "T1", channelId: `C-${key}`, chatType: "channel", userId: "U1" } });
    if (route) db.recordTurnAttempt({ eventId: eventId!, sessionId, runner: "pi", routeKey: route, now });
    db.upsertTurnRecovery({ eventId: eventId!, sessionId, state: "pending", nextAt: now + HOUR, now });
    return eventId!;
  };
  const onRoute = pending("on-route", scope);
  const noAttempt = pending("no-attempt", null);
  const elsewhere = pending("elsewhere", "provider:other");
  const success = db.recordRouteSuccess(scope, now + 2 * SEC, { probeToken: probe.status === "acquired" ? probe.probeToken : null });
  assert.deepEqual([success.accepted, success.recovered, success.woken], [true, true, 2]);
  assert.equal(db.getTurnRecovery(onRoute)?.nextAt, now + 2 * SEC);
  assert.equal(db.getTurnRecovery(noAttempt)?.nextAt, now + 2 * SEC);
  assert.equal(db.getTurnRecovery(elsewhere)?.nextAt, now + HOUR, "blocked on another route: unchanged");
});

test("R2 Astra P1 #6: a same-millisecond failure is never cleared by an older attempt's success", (t) => {
  const { db } = fixture(t);
  const scope = "provider:primary";
  const at = Date.now();
  // Attempt A starts on a healthy route and snapshots the breaker.
  const observed = { failureCount: 0, lastFailureAt: null };
  // Session B fails on the same route in the very same millisecond.
  db.recordRouteFailure({ scopeKey: scope, reason: "overload", now: at, baseSec: 30, maxSec: 0 });
  // The timestamp fence alone cannot see it (lastFailureAt == attemptStartedAt); the snapshot fence does.
  const stale = db.recordRouteSuccess(scope, at, { attemptStartedAt: at, observed });
  assert.deepEqual([stale.accepted, stale.recovered, stale.record.failureCount], [false, false, 1]);
  assert.ok(stale.record.notBefore !== null && stale.record.notBefore > at, "B's cooldown stands");
  // A success that observed the current generation is accepted.
  const fresh = db.recordRouteSuccess(scope, at + 1, { attemptStartedAt: at + 1, observed: { failureCount: 1, lastFailureAt: at } });
  assert.deepEqual([fresh.accepted, fresh.recovered, fresh.record.failureCount], [true, true, 0]);
});

// ---------------------------------------------------------------------------
// v0.0.22 Round 3 regressions
// ---------------------------------------------------------------------------

test("R3 Astra P1 #9: claiming ingress and admitting its turn_recovery row commit atomically (both or neither)", (t) => {
  const { db, sessionId, eventId } = fixture(t);
  const raw = new DatabaseSync(db.dbPath);
  raw.exec("PRAGMA busy_timeout = 2000");
  t.after(() => raw.close());
  const ingress = () => {
    const row = raw.prepare("SELECT status, run_id FROM ingress_dispatches WHERE event_id = ?").get(eventId)!;
    return [row.status, row.run_id];
  };
  const admission = { eventId, sessionId, state: "running" as const, admission: { v: 1, eligible: true }, now: Date.now() };
  // A crash (any failure) between the claim and the admission insert: the claim must not survive on its own.
  raw.exec(`CREATE TRIGGER r3_crash_admission BEFORE INSERT ON turn_recovery
    BEGIN SELECT RAISE(ABORT, 'crash between claim and admission'); END`);
  assert.throws(() => db.claimIngressDispatchWithRecovery(eventId, "run-1", admission), /crash between claim and admission/);
  assert.deepEqual(ingress(), ["queued", null], "the ingress claim rolled back with the failed admission");
  assert.equal(db.getTurnRecovery(eventId), null);
  raw.exec("DROP TRIGGER r3_crash_admission");

  const claimed = db.claimIngressDispatchWithRecovery(eventId, "run-1", admission);
  assert.equal(claimed.claimed, true);
  assert.equal(claimed.recovery?.state, "running");
  assert.deepEqual(ingress(), ["dispatched", "run-1"]);
  // A duplicate dispatch claims nothing and admits nothing.
  assert.deepEqual(db.claimIngressDispatchWithRecovery(eventId, "run-2", admission), { claimed: false, recovery: null });
  assert.deepEqual(ingress(), ["dispatched", "run-1"]);
  // A crash now: the interrupted ingress always has its recovery row, so boot requeues it.
  db.sweepInterruptedOnBoot();
  assert.deepEqual(ingress(), ["interrupted", "run-1"]);
  assert.deepEqual(db.recoverActiveTurnAttemptsOnBoot(Date.now()).rescheduled.map(({ eventId: id }) => id), [eventId]);
});

test("R3 Astra P1 #8: boot reschedules a committed-but-undelivered answer for delivery instead of parking it at needs_review", (t) => {
  const { db, sessionId, eventId } = fixture(t);
  const now = Date.now();
  const admission = { v: 1, eligible: true };
  const mutate = (id: string, runId: string) => {
    db.claimIngressDispatchWithRecovery(id, runId, { eventId: id, sessionId, state: "running", admission, now });
    const attempt = db.recordTurnAttempt({ eventId: id, sessionId, runner: "pi", runId, now });
    assert.equal(db.reserveTurnEffect({ eventId: id, operationId: `tool:${runId}`, attemptId: attempt.attemptId, kind: "tool",
      target: "send_email", now }).status, "reserved");
    db.settleTurnEffect({ eventId: id, operationId: `tool:${runId}`, attemptId: attempt.attemptId, state: "confirmed", now });
  };
  // The replay mutated, committed its answer (ingress settled), and crashed before its delivery plan was enqueued.
  mutate(eventId, "run-answered");
  db.appendEvent(sessionId, { kind: "assistant", role: "assistant", runId: "run-answered", visibility: { display: "Paid." },
    payload: { text: "Paid.", runner: "pi", model: "m" } });
  db.settleIngressDispatch(eventId, "settled");
  // Control: a turn that mutated but never committed an answer is still held for review.
  const other = db.commitIngress({ eventKey: "msg-2", sessionKey: "thread-2", prompt: "Pay it",
    principal: { medium: "slack", accountId: "T1", channelId: "D2", chatType: "direct", userId: "U1" } }).eventId!;
  mutate(other, "run-unanswered");

  db.sweepInterruptedOnBoot();
  const boot = db.recoverActiveTurnAttemptsOnBoot(now + SEC);
  assert.deepEqual(boot.rescheduled.map(({ eventId: id }) => id), [eventId], "the saved answer is queued for delivery");
  assert.deepEqual(boot.needsReview.map(({ eventId: id }) => id), [other]);
  assert.equal(db.getTurnRecovery(eventId)?.state, "pending");
  assert.equal(db.getCommittedIngressAnswer(eventId)?.text, "Paid.");
});

test("R3 Shared #7: a route recovery wakes retries that attempted it earlier or whose admitted chain contains it", (t) => {
  const { db, sessionId } = fixture(t);
  const now = Date.now();
  const [a, b, c, d] = ["endpoint:a:443", "endpoint:b:443", "endpoint:c:443", "endpoint:d:443"];
  const pending = (key: string, routes: string[], eligibleScopes: string[]) => {
    const { eventId } = db.commitIngress({ eventKey: key, sessionKey: `s-${key}`, prompt: key,
      principal: { medium: "slack", accountId: "T1", channelId: `C-${key}`, chatType: "channel", userId: "U1" } });
    const admission = { v: 1, eligible: true, eligibleScopes };
    for (const routeKey of routes) {
      const attempt = db.recordTurnAttempt({ eventId: eventId!, sessionId, runner: "pi", routeKey, admission, now });
      db.finishTurnAttempt(attempt.attemptId, { status: "failed", now });
    }
    db.upsertTurnRecovery({ eventId: eventId!, sessionId, state: "pending", admission, nextAt: now + HOUR, now });
    return eventId!;
  };
  const failedAThenB = pending("a-then-b", [a, b], [a, b]);
  const chainOnly = pending("chain-only", [b], [b, c]);
  const unrelated = pending("unrelated", [d], [d]);
  const recover = (scopeKey: string, at: number) => {
    db.recordRouteFailure({ scopeKey, reason: "pool_unavailable", now: at - SEC, baseSec: 0, maxSec: 0 });
    return db.recordRouteSuccess(scopeKey, at).woken;
  };
  assert.equal(recover(a, now + SEC), 1, "A recovered: the turn that failed A then B wakes at once");
  assert.equal(db.getTurnRecovery(failedAThenB)?.nextAt, now + SEC);
  assert.equal(recover(c, now + 2 * SEC), 1, "C is in the admitted chain even though it was never attempted");
  assert.equal(db.getTurnRecovery(chainOnly)?.nextAt, now + 2 * SEC);
  assert.equal(db.getTurnRecovery(unrelated)?.nextAt, now + HOUR, "no route of this turn recovered: unchanged");
});

test("R3 Astra P1 #11: an outbound intent records whether its original send was idempotent", (t) => {
  const { db, sessionId } = fixture(t);
  const intent = (operationId: string) => ({ operationId, sessionId, runId: "run", medium: "slack", target: { channelId: "D1" } });
  assert.equal(db.reserveOutboundIntentIfAbsent(intent("plain"), { idempotentSend: false }), "reserved");
  assert.equal(db.reserveOutboundIntentIfAbsent(intent("dedupe"), { idempotentSend: true }), "reserved");
  assert.equal(db.reserveOutboundIntentIfAbsent(intent("legacy")), "reserved");
  // The flag survives the crash sweep and later status updates without a receipt.
  db.sweepInterruptedOnBoot();
  db.recordOutboundIntent({ ...intent("dedupe"), status: "in_flight" });
  assert.deepEqual(["plain", "dedupe", "legacy"].map((id) => [db.getOutboundIntent(id)?.status, db.getOutboundIntent(id)?.idempotentSend]),
    [["unknown", false], ["in_flight", true], ["unknown", undefined]]);
});
