import { strict as assert } from "node:assert";
import { createHash } from "node:crypto";
import fs, { mkdtempSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import type { Principal } from "@unblocklabs/ooda-sdk";
import { claudeApiFailure } from "../packages/ooda-runner-claude/src/index.ts";
import { restoreSnapshot, snapshotDatabase } from "../src/cli/snapshots.ts";
import { defaultConfig, loadConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { StateDb } from "../src/store/db.ts";
import { schema } from "../src/store/schema.ts";

const DAY_MS = 86_400_000;
const principal: Principal = { medium: "slack", chatType: "direct", userId: "U1", senderVerified: true };

function createTempDb() {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-storage-retention-"));
  const db = new StateDb(path.join(dir, "ooda.db"));
  let closed = false;
  const close = () => { if (!closed) db.close(); closed = true; };
  return {
    close,
    db,
    dir,
    cleanup() {
      close();
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

function seedSession(
  db: StateDb,
  opts: { sessionKey: string; lane: "subagent" | "cron" | "heartbeat" | "user" | "cli" | "api"; eventKey: string; ageDays: number; now: number },
) {
  const receipt = db.commitIngress({
    eventKey: opts.eventKey,
    sessionKey: opts.sessionKey,
    lane: opts.lane,
    prompt: `hello from ${opts.sessionKey}`,
    principal: { ...principal, userId: `U-${opts.sessionKey}` },
    occurredAt: opts.now - opts.ageDays * DAY_MS,
  });
  assert.equal(receipt.accepted, true);
  // Claim & settle so ingress_dispatches is terminal.
  db.claimIngressDispatch(receipt.eventId!, `run-${opts.sessionKey}`);
  db.settleIngressDispatch(receipt.eventId!, "settled");
  const raw = (db as unknown as { db: import("node:sqlite").DatabaseSync }).db;
  raw.prepare("INSERT INTO pi_entries (session_id, entry_seq, entry_id, entry_json) VALUES (?, 1, ?, ?)")
    .run(receipt.sessionId, `pi-${opts.sessionKey}`, JSON.stringify({ id: `pi-${opts.sessionKey}`, type: "message", message: { role: "user", content: "big payload" } }));
  raw.prepare("INSERT INTO pi_session_meta (session_id, header_json, active_leaf_id, updated_at) VALUES (?, ?, ?, ?)")
    .run(receipt.sessionId, JSON.stringify({ type: "session", version: 3, id: receipt.sessionId }), `pi-${opts.sessionKey}`, opts.now - opts.ageDays * DAY_MS);
  // Backdate session.updated_at to simulate age.
  raw.prepare("UPDATE sessions SET updated_at = ? WHERE session_id = ?").run(opts.now - opts.ageDays * DAY_MS, receipt.sessionId);
  return receipt;
}

test("storage retention prunes expired ephemeral sessions and terminal cron_runs while preserving interactive, active, and objective-linked sessions", () => {
  const { db, cleanup } = createTempDb();
  const now = Date.now();
  try {
    const oldSubagent = seedSession(db, { sessionKey: "sub:old", lane: "subagent", eventKey: "ev-sub-old", ageDays: 20, now });
    const freshSubagent = seedSession(db, { sessionKey: "sub:fresh", lane: "subagent", eventKey: "ev-sub-fresh", ageDays: 3, now });
    const activeOldCron = seedSession(db, { sessionKey: "cron:active", lane: "cron", eventKey: "ev-cron-active", ageDays: 25, now });
    const oldUser = seedSession(db, { sessionKey: "user:old", lane: "user", eventKey: "ev-user-old", ageDays: 60, now });
    const objectiveSession = seedSession(db, { sessionKey: "sub:obj", lane: "subagent", eventKey: "ev-sub-obj", ageDays: 30, now });

    // Attach an open objective to objectiveSession's conversation so it must be protected.
    const raw = (db as unknown as { db: import("node:sqlite").DatabaseSync }).db;
    raw.prepare(`
      INSERT INTO objectives (
        objective_id, source, title, objective, status, origin_conversation_id, origin_chat_type,
        origin_principal_json, authority_ceiling_json, last_progress_at, created_at, updated_at
      ) VALUES ('obj-1', 'manual', 'Keep alive', 'Do not prune', 'open', ?, 'direct', '{}', '{}', ?, ?, ?)
    `).run(objectiveSession.conversationId, now, now, now);

    // Seed old terminal cron_run, fresh terminal cron_run, and old running cron_run.
    raw.prepare("INSERT INTO cron_runs (id, job_id, started_at, ended_at, status) VALUES (?, ?, ?, ?, ?)")
      .run("cr-old", "j1", now - 40 * DAY_MS, now - 40 * DAY_MS + 1000, "ok");
    raw.prepare("INSERT INTO cron_runs (id, job_id, started_at, ended_at, status) VALUES (?, ?, ?, ?, ?)")
      .run("cr-fresh", "j1", now - 5 * DAY_MS, now - 5 * DAY_MS + 1000, "ok");
    raw.prepare("INSERT INTO cron_runs (id, job_id, started_at, ended_at, status) VALUES (?, ?, ?, ?, ?)")
      .run("cr-running", "j1", now - 40 * DAY_MS, null, "running");

    const cfg = defaultConfig().storage;
    const stats = db.pruneStorage(cfg, { now, activeSessionIds: new Set([activeOldCron.sessionId]) });

    assert.equal(stats.prunedSessions, 1);
    assert.equal(stats.deletedPiEntries, 1);
    assert.equal(stats.deletedEvents, 1);
    assert.equal(stats.deletedCronRuns, 1);

    const countPi = (sid: string) => Number(raw.prepare("SELECT count(*) AS c FROM pi_entries WHERE session_id = ?").get(sid)?.c ?? 0);
    const countEvents = (sid: string) => Number(raw.prepare("SELECT count(*) AS c FROM events WHERE session_id = ?").get(sid)?.c ?? 0);

    // Old ephemeral subagent pruned; session row + ingress_dedupe key preserved.
    assert.equal(countPi(oldSubagent.sessionId), 0);
    assert.equal(countEvents(oldSubagent.sessionId), 0);
    assert.ok(db.getSessionById(oldSubagent.sessionId), "session row preserved for FK integrity");
    const dedupeRow = raw.prepare("SELECT event_key, event_id, session_id FROM ingress_dedupe WHERE event_key = 'ev-sub-old'").get() as { event_key: string; event_id: string | null; session_id: string | null };
    assert.equal(dedupeRow.event_key, "ev-sub-old");
    assert.equal(dedupeRow.event_id, null);
    assert.equal(dedupeRow.session_id, oldSubagent.sessionId);

    // Replaying a pruned eventKey returns accepted: false cleanly instead of throwing.
    const replay = db.commitIngress({
      eventKey: "ev-sub-old",
      sessionKey: "sub:old",
      lane: "subagent",
      prompt: "duplicate delivery after prune",
      principal: { ...principal, userId: "U-sub:old" },
    });
    assert.equal(replay.accepted, false);
    assert.equal(replay.sessionId, oldSubagent.sessionId);
    assert.equal(replay.conversationId, oldSubagent.conversationId);

    // Protected sessions untouched.
    assert.equal(countPi(freshSubagent.sessionId), 1);
    assert.equal(countPi(activeOldCron.sessionId), 1);
    assert.equal(countPi(oldUser.sessionId), 1, "interactive user session kept forever when sessionRetentionDays=0");
    assert.equal(countPi(objectiveSession.sessionId), 1, "open objective session protected");

    // Running & fresh cron_runs untouched.
    const remainingCronRuns = (raw.prepare("SELECT id FROM cron_runs ORDER BY id").all() as Array<{ id: string }>).map((r) => r.id);
    assert.deepEqual(remainingCronRuns, ["cr-fresh", "cr-running"]);

    // Second sweep is a clean no-op (already-pruned sessions are not re-counted).
    const second = db.pruneStorage(cfg, { now, activeSessionIds: new Set([activeOldCron.sessionId]) });
    assert.deepEqual(second, { prunedSessions: 0, deletedPiEntries: 0, deletedEvents: 0, deletedCronRuns: 0, vacuumedPages: 0 });

    // Setting all retention windows to 0 disables pruning completely.
    const zeroCfg = { ...cfg, ephemeralSessionRetentionDays: 0, sessionRetentionDays: 0, cronRunsRetentionDays: 0 };
    const zeroStats = db.pruneStorage(zeroCfg, { now: now + 365 * DAY_MS });
    assert.deepEqual(zeroStats, { prunedSessions: 0, deletedPiEntries: 0, deletedEvents: 0, deletedCronRuns: 0, vacuumedPages: 0 });
  } finally {
    cleanup();
  }
});

test("storage retention config validates partial overrides and unlimited 0 settings", () => {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-storage-cfg-"));
  try {
    const cfgPath = path.join(dir, "ooda.json");
    const loaded = loadConfig(cfgPath, {
      authored: JSON.stringify({ storage: { ephemeralSessionRetentionDays: 7, maxSessionsPerSweep: 0 } }),
    });
    assert.equal(loaded.config.storage.ephemeralSessionRetentionDays, 7);
    assert.equal(loaded.config.storage.sessionRetentionDays, 0);
    assert.equal(loaded.config.storage.cronRunsRetentionDays, 30);
    assert.equal(loaded.config.storage.maxSessionsPerSweep, 0);
    assert.equal(loaded.config.storage.skippedCronRunsRetentionDays, 3);
    assert.equal(loaded.config.storage.downloadsRetentionDays, 14);
    assert.equal(loaded.config.storage.downloadsMaxBytes, 0);
    assert.equal(loaded.config.storage.downloadsMinAgeSec, 3600);
    const storage = { skippedCronRunsRetentionDays: 0, downloadsRetentionDays: 0, downloadsMaxBytes: 57, downloadsMinAgeSec: 0 };
    const configured = loadConfig(cfgPath, { authored: JSON.stringify({ storage, service: { logLevel: "warn" } }) }).config;
    assert.deepEqual(configured.storage, { ...defaultConfig().storage, ...storage });
    assert.equal(configured.service.logLevel, "warn");
    for (const key of Object.keys(storage)) {
      assert.throws(() => loadConfig(cfgPath, { authored: JSON.stringify({ storage: { [key]: -1 } }) }));
    }
    assert.throws(() => loadConfig(cfgPath, { authored: '{"service":{"logLevel":"trace"}}' }));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("claudeApiFailure classifies plain-text CLI OAuth expiration and login errors as auth_invalid credential failure", () => {
  for (const details of [
    "Failed to authenticate: OAuth session expired and could not be refreshed",
    "Not logged in · Please run /login",
    "Error: Not logged in · Please run /login",
    "Invalid API key · Fix external API key",
    "Error: OAuth token has expired",
  ]) {
    const f = claudeApiFailure(details, "stream");
    assert.ok(f, `expected typed failure for: ${details}`);
    assert.equal(f.kind, "auth_invalid");
    assert.equal(f.scope, "credential");
    assert.equal(f.retryable, false);
  }
  assert.equal(claudeApiFailure("some ordinary tool output mentioning nothing", "stream"), undefined);
  assert.equal(claudeApiFailure("GitHub OAuth token expired while cloning repo", "stream"), undefined);
});

test("storage retention migrates existing v1 DBs lacking ingress_dedupe.session_id, preserves :main crons, and ignores non-orchestrator completed workers", () => {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-v1-upgrade-"));
  const dbPath = path.join(dir, "ooda.db");
  try {
    // 1. Create a v1 database, then drop ingress_dedupe.session_id by rebuilding ingress_dedupe as pre-v0.0.49 schema.
    const initial = new StateDb(dbPath);
    initial.close();
    const { DatabaseSync } = process.getBuiltinModule("node:sqlite");
    const raw = new DatabaseSync(dbPath);
    raw.exec(`
      DROP INDEX IF EXISTS idx_ingress_dedupe_event_id;
      ALTER TABLE ingress_dedupe RENAME TO ingress_dedupe_old;
      CREATE TABLE ingress_dedupe (
        event_key TEXT PRIMARY KEY,
        event_id TEXT REFERENCES events(event_id),
        created_at INTEGER NOT NULL
      );
      DROP TABLE ingress_dedupe_old;
    `);
    raw.close();

    // 2. Re-open with StateDb: applyAdditiveV1Schema must restore ingress_dedupe.session_id on existing v1 DBs.
    const db = new StateDb(dbPath);
    try {
      const now = 2_000_000_000_000;
      const old = now - 30 * DAY_MS;

      // Long-lived persistent :main cron session (must NOT be pruned by 14-day ephemeral retention)
      const mainCron = seedSession(db, { sessionKey: "cron:job-1:inst-1:main", lane: "cron", eventKey: "ev-main-cron", ageDays: 30, now });

      // Old isolated cron with completed non-orchestrator worker (resolution IS NULL): MUST be pruned!
      const isolatedCron = seedSession(db, { sessionKey: "cron:job-2:run-99", lane: "cron", eventKey: "ev-iso-cron", ageDays: 30, now });
      const workerChild = seedSession(db, { sessionKey: "subagent:w1", lane: "subagent", eventKey: "ev-w1", ageDays: 30, now });

      // Old isolated cron with unresolved LEDGER ORCHESTRATOR (isOrchestrator=true, depth=1): MUST be preserved!
      const orchParent = seedSession(db, { sessionKey: "cron:job-3:run-100", lane: "cron", eventKey: "ev-orch-parent", ageDays: 30, now });
      const orchChild = seedSession(db, { sessionKey: "subagent:o1", lane: "subagent", eventKey: "ev-o1", ageDays: 30, now });

      // Loggie ingress on an internal lane ('api') must still be external_untrusted (not internal).
      const loggieReceipt = db.commitIngress({
        eventKey: "loggie:test:deliv-1",
        sessionKey: "loggie:test:linear:1",
        lane: "api",
        prompt: "External Linear issue",
        principal: { medium: "loggie", accountId: "default", userId: "linear", chatType: "group" },
      });
      assert.ok(loggieReceipt.eventId);
      const rawDb = (db as unknown as { db: import("node:sqlite").DatabaseSync }).db;
      const loggieEv = rawDb.prepare("SELECT trust_tier FROM events WHERE event_id = ?").get(loggieReceipt.eventId) as { trust_tier: string };
      assert.equal(loggieEv.trust_tier, "external_untrusted");

      rawDb.prepare(`INSERT INTO child_runs (run_id, parent_session_id, child_session_id, label, task, runner, model, status, started_at, ended_at, telemetry_json)
        VALUES ('run-worker', ?, ?, 'worker', 'do work', 'pi', 'm', 'completed', ?, ?, ?)`).run(isolatedCron.sessionId, workerChild.sessionId, old, old, JSON.stringify({ depth: 1 }));
      rawDb.prepare(`INSERT INTO child_runs (run_id, parent_session_id, child_session_id, label, task, runner, model, status, started_at, ended_at, telemetry_json)
        VALUES ('run-orch', ?, ?, 'orch', 'orchestrate', 'pi', 'm', 'completed', ?, ?, ?)`).run(orchParent.sessionId, orchChild.sessionId, old, old, JSON.stringify({ isOrchestrator: true, depth: 1 }));

      const cfg = defaultConfig().storage;
      const stats = db.pruneStorage(cfg, { now });
      assert.equal(stats.prunedSessions, 3, "prunes isolatedCron + workerChild + orchChild, preserving mainCron + orchParent");
      const countEvents = (sid: string) =>
        Number((rawDb.prepare("SELECT COUNT(*) AS n FROM events WHERE session_id = ?").get(sid) as { n: number }).n);
      assert.equal(countEvents(mainCron.sessionId), 1, ":main cron session preserved");
      assert.equal(countEvents(isolatedCron.sessionId), 0, "parent with completed non-orchestrator worker pruned");
      assert.equal(countEvents(orchParent.sessionId), 1, "parent with unresolved orchestrator preserved");
    } finally {
      db.close();
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

/**
 * A Pi root session whose transcript carries the same ~100 KB system snapshot every session repeats, under the
 * session's own entry ids, parent and timestamp (as Pi writes them).
 */
function seedPiSession(db: StateDb, sessionKey: string, systemPrompt: string, timestamp = "2026-12-01T00:00:00.000Z") {
  const ingress = { eventKey: `ev-${sessionKey}`, sessionKey, lane: "cron" as const, prompt: "run", principal };
  const { sessionId, conversationId, eventId } = db.commitIngress(ingress);
  db.claimIngressDispatch(eventId!, `run-${sessionKey}`);
  db.settleIngressDispatch(eventId!, "settled");
  const req = { ...ingress, sessionId, conversationId, runId: `run-${sessionKey}`, agentId: "test-agent",
    contextStrategy: "append" as const, systemPrompt: "", wakeContextBlocks: [] };
  const [root, system, user] = ["root", "system", "user"].map((name) => `${name}:${sessionKey}`);
  const entries = [
    { type: "custom", id: root, parentId: null, timestamp, customType: "session-start" },
    { type: "custom", id: system, parentId: root, timestamp, customType: "system-prompt", data: systemPrompt },
    { type: "message", id: user, parentId: system, timestamp, message: { role: "user", content: "run", timestamp: 0 } },
  ];
  db.journalPiStep(req, "0", { header: { type: "session", id: sessionId }, entries });
  return { sessionId, entries, leaf: user, req };
}

test("Pi entry bodies are stored once: repeated snapshots and fork copies share one blob that retention frees last", () => {
  const { db, cleanup } = createTempDb();
  try {
    const raw = (db as unknown as { db: import("node:sqlite").DatabaseSync }).db;
    const count = (sql: string) => Number(raw.prepare(sql).get()?.n);
    const systemPrompt = "You are the agent. ".repeat(5_000);
    // Independent sessions: the snapshot's id, parentId and timestamp all differ; only its content repeats.
    const a = seedPiSession(db, "cron:job:a", systemPrompt);
    const b = seedPiSession(db, "cron:job:b", systemPrompt, "2026-12-02T09:30:00.000Z");
    assert.notDeepEqual(a.entries[1], b.entries[1]);
    const { session: child } = db.createChildRun({ sessionKey: "subagent:fork", lane: "subagent", principal },
      { runId: "fork", parentSessionId: a.sessionId, label: "Fork", task: "Fork", runner: "pi", model: null, status: "failed",
        medium: null, channelId: null, threadId: null, cardMessageId: null, startedAt: 0, endedAt: 0, resultText: null, error: "x",
        telemetry: { depth: 2, profile: "worker", isOrchestrator: false, phase: null, lastActivityAt: 0, progressNote: null, lastTool: null } },
      false, { leafId: a.leaf });

    assert.equal(count("SELECT count(*) AS n FROM pi_entry_blobs"), 1, "two independent sessions and a fork share one body");
    assert.equal(count("SELECT count(*) AS n FROM pi_entries WHERE blob_hash IS NOT NULL"), 3);
    assert.equal(count("SELECT count(*) AS n FROM pi_entries WHERE blob_hash IS NULL"), 6, "small rows stay inline");
    assert.ok(count("SELECT sum(length(entry_json)) AS n FROM pi_entries") < 3_000, "no session row repeats the 95 KB body");
    // Each session reads back its own exact entries, re-attaching its own id/parentId/timestamp to the shared body.
    for (const [sessionId, entries] of [[a.sessionId, a.entries], [b.sessionId, b.entries], [child.sessionId, a.entries]] as const) {
      assert.deepEqual(db.loadPiSession(sessionId)?.entries, entries);
    }
    assert.deepEqual(db.loadPiSession(child.sessionId, "resume")?.entries, a.entries, "the fork resumes through the shared body");

    // Retention frees the body only when its last referencing session is pruned.
    const age = (ids: string[]) => raw.prepare("UPDATE sessions SET updated_at = 0 WHERE session_id IN (SELECT value FROM json_each(?))")
      .run(JSON.stringify(ids));
    const cfg = { ...defaultConfig().storage, incrementalVacuumPages: 0 };
    age([a.sessionId, b.sessionId]);
    assert.equal(db.pruneStorage(cfg).prunedSessions, 2);
    assert.equal(count("SELECT count(*) AS n FROM pi_entry_blobs"), 1);
    assert.deepEqual(db.loadPiSession(child.sessionId)?.entries, a.entries);
    age([child.sessionId]);
    assert.equal(db.pruneStorage(cfg).prunedSessions, 1);
    assert.equal(count("SELECT count(*) AS n FROM pi_entry_blobs"), 0);
  } finally {
    cleanup();
  }
});

test("new databases vacuum incrementally, and a retention sweep returns at most incrementalVacuumPages free pages", () => {
  const { db, cleanup } = createTempDb();
  try {
    const raw = (db as unknown as { db: import("node:sqlite").DatabaseSync }).db;
    const pragma = (name: string) => Number(raw.prepare(`PRAGMA ${name}`).get()?.[name]);
    assert.equal(pragma("auto_vacuum"), 2, "INCREMENTAL");
    const sessions = Array.from({ length: 4 }, (_, i) => seedPiSession(db, `cron:job:${i}`, `${i} `.repeat(60_000)).sessionId);
    raw.prepare("UPDATE sessions SET updated_at = 0").run();
    const cfg = { ...defaultConfig().storage, incrementalVacuumPages: 5 };

    const pagesBefore = pragma("page_count");
    const stats = db.pruneStorage(cfg);
    assert.equal(stats.prunedSessions, sessions.length);
    assert.equal(stats.vacuumedPages, 5);
    assert.equal(pragma("page_count"), pagesBefore - 5);
    assert.ok(pragma("freelist_count") > 0, "the rest stays on the freelist for reuse or a later sweep");
  } finally {
    cleanup();
  }
});

test("a snapshot of a pre-incremental database is written with incremental vacuum and leaves the source untouched", () => {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-storage-snapshot-"));
  try {
    const legacy = path.join(dir, "legacy.db");
    const raw = new DatabaseSync(legacy);
    raw.exec(`${schema} PRAGMA user_version = 1;`);
    raw.close();
    const copy = snapshotDatabase(legacy, path.join(dir, "copy.db"));
    const mode = (file: string) => {
      const db = new DatabaseSync(file, { readOnly: true });
      try { return Number(db.prepare("PRAGMA auto_vacuum").get()?.auto_vacuum); } finally { db.close(); }
    };
    assert.equal(mode(legacy), 0);
    assert.equal(mode(copy), 2);
    assert.equal(StateDb.inspectDatabase(copy).validOodaSchema, true);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("a daemon retention sweep spends incrementalVacuumPages once across all of its chunks", async (t) => {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-storage-sweep-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir: dir, bootstrapFiles: [] });
  Object.assign(cfg.storage, { incrementalVacuumPages: 100, maxSessionsPerSweep: 0 });
  const daemon = new OodaDaemon(cfg, { localOnly: true });
  t.after(() => daemon.db.close());
  daemon.db.migrate();
  const gc = t.mock.method(daemon.db, "prunePiAssets");
  // Five full 25-session chunks, each able to free 40 pages if its budget allows.
  const budgets: number[] = [];
  t.mock.method(daemon.db, "pruneStorage", ((chunk: typeof cfg.storage) => {
    budgets.push(chunk.incrementalVacuumPages);
    return { prunedSessions: budgets.length < 5 ? chunk.maxSessionsPerSweep : 0, deletedPiEntries: 1, deletedEvents: 0,
      deletedCronRuns: 0, vacuumedPages: Math.min(chunk.incrementalVacuumPages, 40) };
  }) as StateDb["pruneStorage"]);
  const sweep = daemon as unknown as { workersRunning: boolean; workerTasks: Set<Promise<unknown>>; pruneStorage(now: number): void };
  sweep.workersRunning = true;
  sweep.pruneStorage(Date.now());
  await Promise.all(sweep.workerTasks);
  sweep.workersRunning = false;
  assert.equal(gc.mock.callCount(), 1);
  assert.deepEqual(budgets, [100, 60, 20, 0, 0], "100 pages per sweep, not per chunk; a spent budget is off");
});

test("Pi images survive replay, failed pruning and a standalone backup, then expire at the last reference", (t) => {
  const { db, dir, cleanup } = createTempDb();
  t.after(cleanup);
  const sql = new DatabaseSync(db.dbPath);
  t.after(() => sql.close());
  const images = path.join(dir, "blobs/images");
  const image = (text: string) => ({ type: "image", mimeType: "image/png", data: Buffer.from(text).toString("base64") });
  const seed = (key: string) => {
    const { sessionId, req, leaf, entries } = seedPiSession(db, key, "short");
    const frames = [
      { type: "message", id: "a", parentId: leaf, message: { role: "user", content: [image("normalized")] },
        oodaOriginalImages: [image("original")] },
      { type: "message", id: "b", parentId: "a", message: { role: "toolResult", content: [image("original")] } },
    ];
    db.journalPiStep(req, "0", { header: {}, entries: frames });
    sql.prepare("UPDATE pi_session_meta SET active_leaf_id = 'b' WHERE session_id = ?").run(sessionId);
    return { sessionId, entries: [...entries, ...frames] };
  };
  const a = seed("cron:a"), b = seed("cron:b");
  assert.deepEqual(readdirSync(images).map(name => {
    assert.match(name, /^[a-f0-9]{64}\.png$/);
    return readFileSync(path.join(images, name), "utf8");
  }).sort(), ["normalized", "original"]);
  const bodies = JSON.stringify(sql.prepare("SELECT body_json FROM pi_entry_blobs").all());
  assert.match(bodies, /image_ref/);
  assert.ok(!bodies.includes(image("original").data));
  for (const mode of ["resume", "audit", "resume-full"] as const) assert.deepEqual(db.loadPiSession(a.sessionId, mode)?.entries, a.entries);
  const backup = snapshotDatabase(db.dbPath, path.join(dir, "standalone.db"));
  const damaged = new DatabaseSync(snapshotDatabase(db.dbPath, path.join(dir, "bad.db")));
  damaged.exec("UPDATE pi_assets SET data = x'00' WHERE extension IS NOT NULL");
  damaged.close();
  assert.throws(() => restoreSnapshot(path.join(dir, "other.db"), path.join(dir, "bad.db")), /Invalid snapshot image/);
  const cfg = defaultConfig().storage;
  sql.prepare("UPDATE sessions SET updated_at = 0 WHERE session_id = ?").run(a.sessionId);
  assert.equal(db.pruneStorage(cfg).prunedSessions, 1);
  assert.deepEqual(db.loadPiSession(b.sessionId)?.entries, b.entries);
  sql.exec("UPDATE sessions SET updated_at = 0; CREATE TRIGGER fail BEFORE DELETE ON events BEGIN SELECT RAISE(ABORT, 'stop retention'); END");
  assert.throws(() => db.pruneStorage(cfg), /stop retention/);
  assert.deepEqual(db.loadPiSession(b.sessionId)?.entries, b.entries);
  sql.exec("DROP TRIGGER fail");
  assert.equal(db.pruneStorage(cfg).prunedSessions, 1);
  assert.deepEqual(readdirSync(images), []);
  const fresh = path.join(dir, "fresh");
  mkdirSync(fresh);
  const target = path.join(fresh, "ooda.db");
  restoreSnapshot(target, backup);
  const restored = new StateDb(target);
  assert.deepEqual(restored.loadPiSession(a.sessionId, "resume")?.entries, a.entries);
  restored.close();
  assert.equal(StateDb.inlinePiEntryBlobs(target), 4);
  const legacy = new StateDb(target);
  try { assert.deepEqual(legacy.loadPiSession(b.sessionId, "resume")?.entries, b.entries); }
  finally { legacy.close(); }
  restoreSnapshot(target, backup);
  const empty = snapshotDatabase(db.dbPath, path.join(dir, "empty.db"));
  const previous = restoreSnapshot(target, empty)!;
  const current = new StateDb(target);
  current.pruneStorage(cfg);
  current.close();
  assert.deepEqual(readdirSync(path.join(fresh, "blobs/images")), []);
  const prior = new StateDb(previous);
  try { assert.deepEqual(prior.loadPiSession(a.sessionId)?.entries, a.entries); }
  finally { prior.close(); }
});

test("nested system timestamps and changing notebook tails round-trip without copying shared text", t => {
  const { db, cleanup } = createTempDb();
  t.after(cleanup);
  const sql = new DatabaseSync(db.dbPath);
  t.after(() => sql.close());
  const { req, leaf, entries, sessionId } = seedPiSession(db, "cron:notes", "short");
  const objective = "verbatim objective ".repeat(200) + "\ud800";
  const updates = [0, 1].flatMap(i => [
    { id: "s" + i, type: "message", parentId: i ? "c0" : leaf, message: { role: "system", timestamp: i, content: "prompt ".repeat(500) } },
    { id: "c" + i, type: "compaction", parentId: "s" + i, firstKeptEntryId: "s" + i,
      summary: `Objective (verbatim):\n${objective}\n\n# Shadow Lab Notebook (${i + 1} turns logged prior to compaction)\n\nstep ${i}` },
  ]);
  db.journalPiStep(req, "0", { header: {}, entries: updates });
  sql.prepare("UPDATE pi_session_meta SET active_leaf_id = 'c1' WHERE session_id = ?").run(sessionId);
  assert.deepEqual(db.loadPiSession(sessionId)?.entries, [...entries, ...updates]);
  assert.deepEqual(db.loadPiSession(sessionId, "resume")?.entries, [{ ...updates[2], parentId: null }, updates[3]]);
  assert.equal(sql.prepare("SELECT count(DISTINCT blob_hash) n FROM pi_entries WHERE entry_id IN ('s0','s1')").get()?.n, 1);
  assert.ok(!sql.prepare("SELECT 1 FROM pi_entry_blobs WHERE instr(body_json, ?)").get("verbatim objective "));
  assert.equal(sql.prepare("SELECT count(*) n FROM pi_assets WHERE extension IS NULL").get()?.n, 1);
  db.journalPiStep(req, "0", { header: {}, entries: updates });
  const changed = { ...updates[0], message: { ...updates[0].message, timestamp: 99 } };
  assert.throws(() => db.journalPiStep(req, "0", { header: {}, entries: [changed] }), /collision/);
});

test("existing v1 FTS migrates transactionally and tracks edits, deletes and snapshots", t => {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-v1-fts-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = path.join(dir, "ooda.db");
  const raw = new DatabaseSync(file);
  t.after(() => raw.close());
  raw.exec(`${schema} PRAGMA user_version = 1;
    INSERT INTO conversations(conversation_id,medium,chat_type,created_at,updated_at) VALUES('c','cli','internal',1,1);
    INSERT INTO sessions(session_id,session_key,conversation_id,lane,created_at,updated_at) VALUES('s','test','c','cli',1,1);
    INSERT INTO events(event_id,session_id,seq,kind,role,trust_tier,visibility_json,payload_json,searchable_text,occurred_at,observed_at)
    VALUES ('old','s',1,'user','user','internal','{}','{}','running',1,1),
           ('notes','s',2,'compaction','system','internal','{}','{"text":"dump"}','dump',2,2);`);
  const matches = (query: string) => raw.prepare("SELECT event_id FROM events_fts WHERE events_fts MATCH ?").all(query).map(r => r.event_id);
  assert.deepEqual(matches("dump"), ["notes"]);
  raw.exec("CREATE TRIGGER fail_migration BEFORE UPDATE ON events BEGIN SELECT RAISE(ABORT, 'migration stopped'); END");
  assert.throws(() => new StateDb(file), /migration stopped/);
  assert.deepEqual(matches("dump"), ["notes"]);
  raw.exec("DROP TRIGGER fail_migration");
  const db = new StateDb(file);
  db.close();
  assert.deepEqual(matches("run"), ["old"]);
  assert.deepEqual(matches("dump"), []);
  assert.ok(!raw.prepare("SELECT 1 FROM sqlite_schema WHERE name='events_fts_content'").get());
  raw.exec("UPDATE events SET searchable_text = 'edited' WHERE event_id='old'");
  assert.deepEqual(matches("run"), []);
  assert.deepEqual(matches("edit"), ["old"]);
  raw.exec("DELETE FROM events WHERE event_id='notes'; UPDATE events SET rowid=42 WHERE event_id='old'");
  const copy = new DatabaseSync(snapshotDatabase(file, path.join(dir, "snapshot.db")));
  try { copy.exec("INSERT INTO events_fts(events_fts,rank) VALUES('integrity-check',1)"); } finally { copy.close(); }
  raw.exec("DELETE FROM events WHERE event_id='old'");
  assert.deepEqual(matches("edit"), []);
});

test("skipped cron runs have independent retention with zero falling back to general history", t => {
  const { db, cleanup } = createTempDb();
  t.after(cleanup);
  const sql = new DatabaseSync(db.dbPath);
  t.after(() => sql.close());
  const now = Date.now();
  const add = (id: string, status: string, days: number) => sql.prepare(
    "INSERT INTO cron_runs(id,job_id,status,started_at) VALUES (?,'j',?,?)").run(id, status, now - days * DAY_MS);
  for (const status of ["running", "ok", "error", "skipped"]) add(status, status, 5);
  add("fresh", "skipped", 1);
  const cfg = defaultConfig().storage;
  assert.equal(db.pruneStorage(cfg, { now }).deletedCronRuns, 1);
  assert.deepEqual(sql.prepare("SELECT id FROM cron_runs ORDER BY id").all().map(r => r.id), ["error","fresh","ok","running"]);
  add("old", "skipped", 35);
  const load = (storage: object) => loadConfig(undefined, { authored: JSON.stringify({ storage }) }).config.storage;
  assert.equal(db.pruneStorage(load({ cronRunsRetentionDays: 0 }), { now }).deletedCronRuns, 0);
  assert.equal(db.pruneStorage(load({ skippedCronRunsRetentionDays: 0, cronRunsRetentionDays: 0 }), { now }).deletedCronRuns, 0);
  assert.equal(db.pruneStorage({ ...cfg, skippedCronRunsRetentionDays: 0 }, { now }).deletedCronRuns, 1);
  assert.equal(db.pruneStorage(load({ cronRunsRetentionDays: 0, skippedCronRunsRetentionDays: 3 }), { now: now + 5 * DAY_MS }).deletedCronRuns, 1);
});

function imageSession(t: TestContext) {
  const { dir, db, close, cleanup } = createTempDb();
  t.after(cleanup);
  const { sessionId, req, leaf } = seedPiSession(db, "cron:recover", "short");
  const bytes = Buffer.from("frame");
  const hash = createHash("sha256").update(bytes).digest("hex");
  const image = { type: "image", data: bytes.toString("base64"), mimeType: "image/png" };
  const entry = { type: "message", id: "frame", parentId: leaf, message: { role: "user", content: [image] } };
  db.journalPiStep(req, "0", { header: {}, entries: [entry] });
  const sql = new DatabaseSync(db.dbPath);
  sql.prepare("UPDATE pi_session_meta SET active_leaf_id = ? WHERE session_id = ?").run(entry.id, sessionId);
  sql.close();
  const file = path.join(dir, "blobs/images", hash + ".png");
  const last = (source: StateDb) => source.loadPiSession(sessionId, "resume")?.entries.at(-1);
  const missing = { ...entry, message: { ...entry.message, content: [{ type: "text", text: `[Image unavailable: ${hash}]` }] } };
  return { dir, db, close, req, entry, file, hash, last, missing };
}

for (const damage of ["absent", "corrupt"]) {
  test(`${damage} external image degrades locally in resume, portable backup and rollback`, t => {
    const { dir, db, close, file, hash, last, missing } = imageSession(t);
    const warn = t.mock.method(console, "warn", () => {});
    if (damage === "absent") rmSync(file);
    else writeFileSync(file, "wrong");
    assert.deepEqual(last(db), missing);
    assert.match(JSON.stringify(warn.mock.calls.map(c => c.arguments)), new RegExp(hash));
    warn.mock.resetCalls();
    const backup = snapshotDatabase(db.dbPath, path.join(dir, "backup.db"));
    assert.match(JSON.stringify(warn.mock.calls.map(c => c.arguments)), new RegExp(hash));
    const fresh = path.join(dir, "fresh");
    mkdirSync(fresh);
    const target = path.join(fresh, "ooda.db");
    restoreSnapshot(target, backup);
    const restored = new StateDb(target);
    try { assert.deepEqual(last(restored), missing); } finally { restored.close(); }
    close();
    warn.mock.resetCalls();
    assert.equal(StateDb.inlinePiEntryBlobs(db.dbPath), 1);
    assert.match(JSON.stringify(warn.mock.calls.map(c => c.arguments)), new RegExp(hash));
    const legacy = new StateDb(db.dbPath);
    try { assert.deepEqual(last(legacy), missing); } finally { legacy.close(); }
  });
}

test("restoring over missing images preserves a usable previous copy without extra restore artifacts", t => {
  const { dir, db, close, file, last, missing } = imageSession(t);
  const good = new StateDb(path.join(dir, "good.db"));
  good.ensureSession({ sessionKey: "recovered", principal });
  good.close();
  close();
  rmSync(file);
  const warn = t.mock.method(console, "warn", () => {});
  const previous = restoreSnapshot(db.dbPath, good.dbPath)!;
  assert.deepEqual(readdirSync(dir).filter(name => name.includes("pre-restore")), [path.basename(previous)]);
  assert.ok(warn.mock.callCount());
  const prior = new StateDb(previous);
  try { assert.deepEqual(last(prior), missing); } finally { prior.close(); }
  const restored = new StateDb(db.dbPath);
  try { assert.ok(restored.getSessionByKey("recovered")); } finally { restored.close(); }
});

test("restore continues if packing the previous database fails and cleans partial sidecar copies", t => {
  const { dir, db, close, last, entry } = imageSession(t);
  const good = new StateDb(path.join(dir, "good.db"));
  good.close();
  close();
  const prior = new DatabaseSync(db.dbPath);
  prior.exec("CREATE TRIGGER fail_pack BEFORE UPDATE ON pi_assets BEGIN SELECT RAISE(ABORT, 'pack failed'); END");
  prior.close();
  const artifacts = () => readdirSync(dir).filter(name => name.includes("pre-restore") || name.startsWith(".ooda-restore-"));
  const journal = db.dbPath + "-journal";
  writeFileSync(journal, "stale");
  const copy = fs.copyFileSync;
  const fail = t.mock.method(fs, "copyFileSync", (...args: Parameters<typeof copy>) => {
    if (args[0] === journal) throw new Error("sidecar failed");
    copy(...args);
  });
  assert.throws(() => restoreSnapshot(db.dbPath, good.dbPath), /sidecar failed/);
  assert.deepEqual(artifacts(), []);
  fail.mock.restore();
  rmSync(journal);
  const warn = t.mock.method(console, "warn", () => {});
  const previous = restoreSnapshot(db.dbPath, good.dbPath)!;
  assert.match(String(warn.mock.calls.at(-1)?.arguments[0]), /pack failed/);
  assert.deepEqual(artifacts(), [path.basename(previous)]);
  const old = new StateDb(previous);
  try { assert.deepEqual(last(old), entry); } finally { old.close(); }
  const restored = new StateDb(db.dbPath);
  try { assert.equal(last(restored), undefined); } finally { restored.close(); }
});

test("restore keeps target write errors distinct from corrupt source bytes", t => {
  const { dir, db } = imageSession(t);
  const backup = snapshotDatabase(db.dbPath, path.join(dir, "backup.db"));
  const target = path.join(dir, "target");
  mkdirSync(target);
  const rename = fs.renameSync;
  t.mock.method(fs, "renameSync", (from: fs.PathLike, to: fs.PathLike) => {
    if (String(to).endsWith(".png")) throw Object.assign(new Error("disk full"), { code: "ENOSPC" });
    rename(from, to);
  });
  assert.throws(() => restoreSnapshot(path.join(target, "ooda.db"), backup), { code: "ENOSPC" });
  assert.ok(readdirSync(target).every(name => name === "blobs"));
});

test("a live backup protects its images if the last session expires after VACUUM INTO", t => {
  const { db, dir, file, last, entry } = imageSession(t);
  const open = fs.openSync;
  let swept = false;
  t.mock.method(fs, "openSync", (...args: Parameters<typeof open>) => {
    if (!swept && args[0] === file) {
      swept = true;
      db.pruneStorage(defaultConfig().storage, { now: Date.now() + 31 * DAY_MS });
    }
    return open(...args);
  });
  const backup = snapshotDatabase(db.dbPath, path.join(dir, "portable.db"));
  assert.ok(swept);
  assert.equal(last(db), undefined);
  db.prunePiAssets();
  assert.ok(!fs.existsSync(file));
  const portable = new StateDb(backup);
  try { assert.deepEqual(last(portable), entry); } finally { portable.close(); }
});

test("journal retries preserve untyped entries, foreign image_ref parts and image metadata", t => {
  const { db, req, entry, hash } = imageSession(t);
  const legacy = { id: "untyped", data: "x".repeat(2048) };
  const foreign = { type: "image_ref", sha256: hash, bytes: 5, source: "tool" };
  const original = { ...entry.message.content[0], bytes: 100, sha256: "source", __oodaImageRef: "plugin", label: "extra" };
  const mixed = { ...entry, id: "mixed", message: { role: "toolResult", content: [foreign, original] } };
  const append = (item: { id: string }) => db.journalPiStep(req, "0", { header: {}, entries: [item] });
  append(legacy);
  append(legacy);
  append(mixed);
  append(mixed);
  assert.deepEqual(db.loadPiSession(req.sessionId)?.entries.slice(-2), [legacy, mixed]);
});

test("a sweep isolates filesystem failures and stops cleanup when quiesced between chunks", async t => {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-sweep-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir: dir, bootstrapFiles: [] });
  const daemon = new OodaDaemon(cfg);
  daemon.db.migrate();
  t.after(() => daemon.db.close());
  const sweep = daemon as unknown as { workersRunning: boolean; workerTasks: Set<Promise<unknown>>; pruneStorage(now: number): void };
  sweep.workersRunning = true;
  let now = Date.now();
  const run = async () => {
    now += (cfg.storage.pruneIntervalSec + 1) * 1000;
    sweep.pruneStorage(now);
    await Promise.all(sweep.workerTasks);
  };
  const gc = t.mock.method(daemon.db, "prunePiAssets", () => { throw new Error("image GC failed"); });
  const info = t.mock.method(console, "info", () => {});
  const warn = t.mock.method(console, "warn", () => {});
  const download = path.join(dir, "downloads/report.pdf");
  mkdirSync(path.dirname(download));
  writeFileSync(download, "expired");
  fs.utimesSync(download, 1, 1);
  await run();
  assert.ok(!fs.existsSync(download));
  assert.match(String(info.mock.calls.at(-1)?.arguments[0]), /"deletedDownloads":1/);
  assert.match(String(warn.mock.calls.at(-1)?.arguments[0]), /image GC failed/);
  writeFileSync(download, "paused");
  fs.utimesSync(download, 1, 1);
  const read = t.mock.method(fs.promises, "readdir", async () => { throw new Error("download scan failed"); });
  seedSession(daemon.db, { lane: "cron", sessionKey: "cron:old", eventKey: "expired", ageDays: 31, now });
  await run();
  assert.match(String(info.mock.calls.at(-1)?.arguments[0]), /"prunedSessions":1/);
  assert.match(String(warn.mock.calls.at(-1)?.arguments[0]), /download scan failed/);
  read.mock.restore();
  gc.mock.resetCalls();
  t.mock.method(daemon.db, "pruneStorage", (chunk: typeof cfg.storage) => {
    assert.equal(daemon.quiesce({ leaseMs: 0, leaseToken: "pause" }).ok, true);
    return { prunedSessions: chunk.maxSessionsPerSweep, deletedPiEntries: 0, deletedEvents: 0, deletedCronRuns: 0, vacuumedPages: 0 };
  });
  await run();
  assert.equal(gc.mock.callCount(), 0);
  assert.equal(readFileSync(download, "utf8"), "paused");
  sweep.workersRunning = false;
});
