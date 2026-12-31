import { strict as assert } from "node:assert";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { matchSignal, OODA_PLUGIN_API_MINOR, type SignalRecord } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { HarnessEventBus } from "../src/core/events.ts";
import { SensorRunner } from "../src/signals/sensors.ts";
import { CURRENT_SCHEMA_VERSION, SignalInputError, StateDb } from "../src/store/db.ts";
import {
  objectiveAdditiveColumns, objectiveDependentIndexes, objectivesAdditiveSchema, resilienceAdditiveColumns, resilienceAdditiveSchema, schema,
} from "../src/store/schema.ts";
import { sensorDelayMs } from "../src/store/signals.ts";

const sha = (text: string) => createHash("sha256").update(text).digest("hex");
const signal = (over: Partial<SignalRecord> = {}) => ({ source: "sensor:wda", kind: "world.changed", key: "wda", ...over });

test("matchSignal: exact/prefix/any-of strings, case-insensitive keywords, dot-path where, self-caused exclusion", () => {
  assert.ok(OODA_PLUGIN_API_MINOR >= 8);
  assert.ok(matchSignal({ kind: "world.changed", key: "wda" }, signal()));
  assert.ok(matchSignal({ kind: "world.*" }, signal()));
  assert.ok(matchSignal({ kind: ["x", "world.changed"] }, signal()));
  assert.ok(!matchSignal({ kind: "world" }, signal()), "no implicit prefix");
  assert.ok(!matchSignal({ kind: "w.*d" }, signal({ kind: "world" })), "patterns are literal text, never regexes");
  assert.ok(!matchSignal({ key: "wda" }, signal({ key: null })));
  assert.ok(matchSignal({ keywords: ["INVOICE"] }, signal({ summary: "Rico sent the invoice" })));
  assert.ok(matchSignal({ keywords: ["paid"] }, signal({ payload: { items: [{ note: "Marked PAID" }] } })));
  assert.ok(!matchSignal({ keywords: ["refund"] }, signal({ summary: "invoice" })));
  assert.ok(matchSignal({ where: { "items.0.id": 7, status: { up: true } } }, signal({ payload: { items: [{ id: 7 }], status: { up: true } } })));
  assert.ok(!matchSignal({ where: { "items.1.id": 7 } }, signal({ payload: { items: [{ id: 7 }] } })));
  assert.ok(!matchSignal({ where: { "__proto__.x": 1 } }, signal({ payload: {} })));
  assert.ok(matchSignal({ channelId: "C1", medium: "slack" }, signal({ pointer: { channelId: "C1" }, audience: { scope: "channel", medium: "slack" } })));
  assert.ok(!matchSignal({ kind: "world.changed" }, signal({ selfCaused: true })), "self-caused excluded by default");
  assert.ok(matchSignal({ kind: "world.changed", excludeSelfCaused: false }, signal({ selfCaused: true })));
  assert.ok(!matchSignal({ keywords: "x" as never }, signal()), "malformed matchers fail closed");
});

function fixture(t: TestContext, file = "ooda.db") {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-signals-"));
  const bus = new HarnessEventBus();
  const db = new StateDb(path.join(dir, file), bus);
  t.after(() => { try { db.close(); } catch { /* closed by the test */ } rmSync(dir, { recursive: true, force: true }); });
  const receipt = db.commitIngress({ eventKey: "m1", sessionKey: "fx:D1", prompt: "hi",
    principal: { medium: "fx", channelId: "D1", chatType: "direct", userId: "U1", senderVerified: true } });
  const objective = (status: "open" | "blocked" = "blocked") => db.createObjective({
    source: "manual", title: "Wait for WDA", objective: "Run the iPhone flow", status, originConversationId: receipt.conversationId,
    originMedium: "fx", originAccountId: null, originChannelId: "D1", originThreadId: null, originChatType: "direct",
    originPrincipal: { medium: "fx", channelId: "D1", chatType: "direct", userId: "U1", senderVerified: true },
    authorityCeiling: { toolCap: [], spawnerLane: "user" }, author: "user:U1", now: Date.now(),
  });
  return { dir, db, bus, objective };
}

test("signal log: idempotent emit, payload budget, post-commit publication, monotonic cursors, first disposition wins, retention", (t) => {
  const { db, bus } = fixture(t);
  const published: SignalRecord[] = [];
  bus.on("signal.committed", (record) => { published.push(record); });
  const first = db.emitSignal({ source: "ooda-loggie", kind: "meeting.transcript_ready", dedupeKey: "t1:m1", ttlSec: 60 }, 64);
  const again = db.emitSignal({ source: "ooda-loggie", kind: "meeting.transcript_ready", dedupeKey: "t1:m1" }, 64);
  const otherTenant = db.emitSignal({ source: "ooda-loggie", kind: "meeting.transcript_ready", dedupeKey: "t2:m1" }, 64);
  assert.equal(again.deduplicated, true);
  assert.equal(again.record.seq, first.record.seq);
  assert.notEqual(otherTenant.record.seq, first.record.seq);
  assert.deepEqual(published.map(({ seq }) => seq), [first.record.seq, otherTenant.record.seq], "dedupes never republish");
  assert.deepEqual(first.record.audience, { scope: "owner" }, "omitted audience fails closed to owner");
  assert.throws(() => db.emitSignal({ source: "x", kind: "y", payload: { blob: "x".repeat(100) } }, 64), SignalInputError);
  assert.throws(() => db.emitSignal({ source: "x", kind: "y", audience: { scope: "everyone" as never } }, 0), SignalInputError);
  db.emitSignal({ source: "x", kind: "y", payload: { blob: "x".repeat(100) } }, 0); // 0 = unlimited

  db.ackSignalCursor("memory", 5);
  db.ackSignalCursor("memory", 2);
  assert.equal(db.getSignalCursor("memory"), 5, "cursors never move backward");
  assert.equal(db.updateSignalDisposition(first.record.seq, "watched"), true);
  assert.equal(db.updateSignalDisposition(first.record.seq, "noted"), false);
  assert.equal(db.getSignal(first.record.seq)?.disposition, "watched");

  assert.equal(db.pruneExpiredSignals(0, Date.now() + 61_000), 1, "TTL expiry prunes even with retention off");
  assert.equal(db.pruneExpiredSignals(30, Date.now() + 31 * 86_400_000), 2, "retentionDays prunes old rows");
});

test("watches: indexed candidates, maxPerObjective, atomic one-shot fire, trigger cancels on park/close and emits status signal", (t) => {
  const { db, objective } = fixture(t);
  const target = objective();
  const limits = { maxPerObjective: 2, defaultTtlSec: 0 };
  const exact = db.createWatch({ objectiveId: target.objectiveId, spec: { kind: "world.changed", key: "wda" }, createdBy: "t" }, limits);
  const wildcard = db.createWatch({ objectiveId: target.objectiveId, spec: { kind: "message.*" }, createdBy: "t" }, limits);
  assert.throws(() => db.createWatch({ objectiveId: target.objectiveId, spec: { kind: "z" }, createdBy: "t" }, limits), /maxPerObjective/);
  assert.deepEqual(db.listActiveWatchesForSignal("world.changed", "wda").map(({ watchId }) => watchId), [exact.watchId, wildcard.watchId]);
  assert.deepEqual(db.listActiveWatchesForSignal("world.changed", "other").map(({ watchId }) => watchId), [wildcard.watchId]);

  const seq = db.emitSignal({ source: "s", kind: "world.changed", key: "wda" }, 0).record.seq;
  const fire = () => db.fireWatch({ watchId: exact.watchId, objectiveId: target.objectiveId, seq, note: "fired", noteDetail: {}, now: Date.now() });
  assert.equal(fire(), true);
  assert.equal(fire(), false, "one-shot");
  const woken = db.getObjective(target.objectiveId)!;
  assert.ok(woken.nextCheckAt !== null && woken.nextCheckAt <= Date.now(), "due now");
  assert.equal(db.getSignal(seq)?.disposition, "watched");

  db.updateObjective({ objectiveId: target.objectiveId, now: Date.now(), author: "user:U1", park: true });
  assert.equal(db.getWatch(wildcard.watchId)?.status, "cancelled", "parking cancels active watches");
  const other = objective("open");
  const late = db.createWatch({ objectiveId: other.objectiveId, spec: { kind: "k" }, createdBy: "t" }, limits);
  db.updateObjective({ objectiveId: other.objectiveId, now: Date.now(), author: "user:U1", status: "achieved" });
  assert.equal(db.getWatch(late.watchId)?.status, "cancelled", "closing cancels active watches");
  const status = db.listSignalsSince(0, { kinds: ["objective.status_changed"] });
  assert.equal(status.length, 1);
  assert.deepEqual(status[0]!.payload, { from: "open", objectiveId: other.objectiveId, to: "achieved", version: status[0]!.payload.version });
  assert.equal(status[0]!.audience.scope, "conversation");
  assert.equal(status[0]!.audience.conversationId, other.originConversationId);
  assert.equal(status[0]!.gate, "skip");
  assert.throws(() => db.createWatch({ objectiveId: other.objectiveId, spec: { kind: "k" }, createdBy: "t" }, limits), /not active/);
});

test("world state: canonical SHA-256 hash diff, unchangedCount, changedAt, and the world.changed signal on a flip", (t) => {
  const { db } = fixture(t);
  const changed = (record: { status: string }) => ({ source: "sensor:x", kind: "world.changed", key: "svc", payload: { status: record.status } });
  const a = db.recordWorldState({ key: "svc", value: { b: 1, a: 2 }, status: "degraded" }, changed, 0, 1000);
  const b = db.recordWorldState({ key: "svc", value: { a: 2, b: 1 }, status: "degraded" }, changed, 0, 2000);
  const c = db.recordWorldState({ key: "svc", value: { a: 2, b: 1 }, status: "ok" }, changed, 0, 3000);
  assert.equal(a.changed, true);
  assert.equal(b.changed, false, "key order is canonical");
  assert.equal(b.record.unchangedCount, 1);
  assert.equal(b.record.changedAt, 1000);
  assert.equal(c.changed, true);
  assert.equal(c.record.unchangedCount, 0);
  assert.equal(c.record.changedAt, 3000);
  assert.equal(db.getWorldState("svc")?.lastSignalSeq, c.signal?.seq);
  assert.deepEqual(db.listSignalsSince(0).map(({ payload }) => payload.status), ["degraded", "ok"]);
  assert.deepEqual(db.listWorldState({ prefix: "sv" }).map(({ key }) => key), ["svc"]);
});

test("sensor schedule: x2 backoff while unchanged, cap (0 = uncapped), snap back on change, demand-driven activity", (t) => {
  const { db, objective } = fixture(t);
  assert.equal(sensorDelayMs(10, 60, 0), 10_000);
  assert.equal(sensorDelayMs(10, 60, 3), 60_000, "capped");
  assert.equal(sensorDelayMs(10, 0, 5), 320_000, "0 = uncapped");
  assert.ok(Number.isFinite(sensorDelayMs(10, 0, 5000)));
  const base = { key: "wda", spec: null, audience: { scope: "owner" as const }, intervalSec: 10, maxBackoffSec: 0, timeoutMs: 0 };
  db.upsertSensorState({ ...base, sensorId: "always", origin: "plugin", demand: "always" }, 0);
  db.upsertSensorState({ ...base, sensorId: "lazy", key: "lazy", origin: "plugin", demand: "on_watch" }, 0);
  assert.deepEqual(db.listDueSensors(0).map(({ sensorId }) => sensorId), ["always"], "on_watch sensors idle without a watch");
  const watch = db.createWatch({ objectiveId: objective().objectiveId, spec: { kind: "world.changed", key: "lazy" }, createdBy: "t" },
    { maxPerObjective: 0, defaultTtlSec: 0 });
  assert.deepEqual(db.listDueSensors(0).map(({ sensorId }) => sensorId), ["always", "lazy"]);
  assert.equal(db.recordSensorProbe("always", { changed: false }, 0)?.nextProbeAt, 20_000);
  assert.equal(db.recordSensorProbe("always", { changed: false }, 20_000)?.nextProbeAt, 60_000);
  assert.equal(db.recordSensorProbe("always", { changed: true }, 60_000)?.nextProbeAt, 70_000, "snaps back on change");
  assert.equal(db.recordSensorProbe("always", { changed: false, error: "boom" }, 70_000)?.nextProbeAt, 80_000, "errors keep the step");
  db.cancelWatches(watch.objectiveId);
  assert.deepEqual(db.listSensors({ activeOnly: true }).map(({ sensorId }) => sensorId), ["always"]);
});

test("sensor schedule: repeated probe exceptions never stretch the interval toward max backoff", async (t) => {
  const { db } = fixture(t);
  let probes = 0;
  const runner = new SensorRunner({ db, cfg: defaultConfig() });
  runner.register({ id: "flaky", key: "flaky", demand: "always", intervalSec: 0.02, maxBackoffSec: 0,
    probe: async () => { probes++; throw new Error("boom"); } });
  runner.start();
  t.after(() => runner.stop());
  const row = () => db.listSensors().find(({ sensorId }) => sensorId === "flaky");
  for (const deadline = Date.now() + 5_000; probes < 4 || row()?.lastError !== "boom";) {
    assert(Date.now() < deadline, `sensor never reached 4 failed probes: probes=${probes} row=${JSON.stringify(row())}`);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  await runner.stop();
  const sensor = row()!;
  assert.equal(sensor.unchangedTicks, 0);
  assert.equal(sensor.nextProbeAt - sensor.lastProbeAt!, 20, "the base interval, not x2 per failure");
});

test("sensor runner: DB throws in wake() or probe() log, re-arm, and never reject unhandled", async (t) => {
  const { db } = fixture(t);
  const unhandled: unknown[] = [];
  const onUnhandled = (reason: unknown) => unhandled.push(reason);
  process.on("unhandledRejection", onUnhandled);
  t.after(() => process.off("unhandledRejection", onUnhandled));
  const cfg = defaultConfig();
  cfg.sensors.defaultIntervalSec = 0.5; // retry floor is 1 s
  const warnings: string[] = [];
  const runner = new SensorRunner({ db, cfg, logger: { warn: (message: string) => warnings.push(message) } });
  let probes = 0;
  runner.register({ id: "s", key: "s", demand: "always", intervalSec: 0.02, maxBackoffSec: 0,
    probe: async () => { probes++; return { value: probes }; } });
  const waitFor = async (done: () => boolean, label: string) => {
    for (const deadline = Date.now() + 5_000; !done();) {
      assert(Date.now() < deadline, label);
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
  };
  // (a) A transient throw while scheduling re-arms instead of stalling forever.
  const listDue = db.listDueSensors.bind(db);
  let failSchedule = true;
  db.listDueSensors = (now) => { if (failSchedule) { failSchedule = false; throw new Error("database is locked"); } return listDue(now); };
  runner.start();
  t.after(() => runner.stop());
  assert.deepEqual(warnings, ["[sensors] schedule failed"]);
  await waitFor(() => probes >= 2, "polling resumed after a transient schedule error");
  // (b) getWorldState throws: recorded as a probe error; recordSensorProbe throws: logged, retried on a timer.
  const getWorldState = db.getWorldState.bind(db);
  // Keep the fault active until the persisted error is observed, even if several ticks elapse.
  db.getWorldState = () => { throw new Error("bad row"); };
  await waitFor(() => db.listSensors().find(({ sensorId }) => sensorId === "s")?.lastError === "bad row", "probe error recorded");
  db.getWorldState = getWorldState;
  const record = db.recordSensorProbe.bind(db);
  db.recordSensorProbe = () => { db.recordSensorProbe = record; throw new Error("disk I/O error"); };
  await waitFor(() => warnings.includes("[sensors] probe failed"), "probe failure logged");
  const before = probes;
  await waitFor(() => probes > before + 1, "polling resumed after a failed probe write");
  await runner.stop();
  assert.deepEqual(unhandled, []);
});

test("sensor runner: a failing probe write does not postpone a sooner-due healthy sensor", async (t) => {
  const { db } = fixture(t);
  const cfg = defaultConfig();
  cfg.sensors.defaultIntervalSec = 30; // a 30 s retry, far beyond the healthy sensor's 20 ms cadence
  const runner = new SensorRunner({ db, cfg, logger: { warn() {} } });
  let healthy = 0;
  runner.register({ id: "h", key: "h", demand: "always", intervalSec: 0.02, maxBackoffSec: 0,
    probe: async () => ({ value: ++healthy }) });
  // The failing probe settles after the healthy one has already re-armed the timer.
  runner.register({ id: "f", key: "f", demand: "always", intervalSec: 0.02, maxBackoffSec: 0,
    probe: async () => { await new Promise((resolve) => setTimeout(resolve, 10)); return { value: 1 }; } });
  const record = db.recordSensorProbe.bind(db);
  db.recordSensorProbe = (sensorId, ...rest) => {
    if (sensorId === "f") throw new Error("disk I/O error");
    return record(sensorId, ...rest);
  };
  runner.start();
  t.after(() => runner.stop());
  for (const deadline = Date.now() + 2_000; healthy < 5;) {
    assert(Date.now() < deadline, `healthy sensor stalled after ${healthy} probes`);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  await runner.stop();
});

// --- v0.0.20–v0.0.23 compatibility (additive v1 DDL only) ---

const columnsSql = (groups: Record<string, readonly (readonly [string, string])[]>) => Object.entries(groups)
  .flatMap(([table, columns]) => columns.map(([name, type]) => `ALTER TABLE ${table} ADD COLUMN ${name} ${type};`)).join("\n");

test("v0.0.20–v0.0.23 snapshots stay valid and gain the Observe group additively; v1 DDL strings are byte-identical", (t) => {
  assert.equal(CURRENT_SCHEMA_VERSION, 1);
  assert.equal(sha(schema), "ffc63e862e99c8db31a8a1f7b9ca9201921f70f1716b286196427a53a5760ed7");
  assert.equal(sha(objectivesAdditiveSchema), "31dcf6b56530610067a64dfcf3767068102659a36caa3435a5b4c167d8fc236f");
  assert.equal(sha(resilienceAdditiveSchema), "e92a487c97cb28db32cbd7cf741ad627e180f3dabfdec971a1c06aab9e9d9c9f");
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-signals-compat-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const v21 = `${schema} ${objectivesAdditiveSchema} ${columnsSql(objectiveAdditiveColumns)} ${objectiveDependentIndexes};`;
  const v23 = `${v21} ${resilienceAdditiveSchema} ${columnsSql(resilienceAdditiveColumns)}`;
  for (const [name, ddl] of [["v20", schema], ["v21", v21], ["v23", v23]] as const) {
    const file = path.join(dir, `${name}.db`);
    const raw = new DatabaseSync(file);
    raw.exec(`${ddl} PRAGMA user_version = 1;`);
    raw.close();
    assert.equal(StateDb.inspectDatabase(file).validOodaSchema, true, `${name} before`);
    const db = new StateDb(file);
    assert.equal(db.getSchemaVersion(), 1);
    db.emitSignal({ source: "s", kind: "k" }, 0);
    db.close();
    const after = StateDb.inspectDatabase(file);
    assert.equal(after.validOodaSchema, true, `${name} after: ${after.error}`);
    const partial = new DatabaseSync(file);
    partial.exec("DROP TABLE world_state");
    partial.close();
    assert.match(StateDb.inspectDatabase(file).error ?? "", /missing required table\(s\): world_state/, "the Observe group is never partial");
  }
});
