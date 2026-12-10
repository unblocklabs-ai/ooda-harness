import { strict as assert } from "node:assert";
import { once } from "node:events";
import fs from "node:fs";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import type { TestContext } from "node:test";
import { Worker } from "node:worker_threads";
import { SessionManager, type SessionEntry, type SessionHeader } from "@earendil-works/pi-coding-agent";
import type { IngestMessageInput, ToolCallContext } from "@unblocklabs/ooda-sdk";
import { HarnessEventBus } from "../src/core/events.ts";
import { PidLockBusyError } from "../src/core/pid-lock.ts";
import { CURRENT_SCHEMA_VERSION, StateDb } from "../src/store/db.ts";
import type { TurnCommitRequest } from "../src/store/db.ts";
import { openOodaTranscriptReader } from "../src/store/public-transcript-reader.ts";
import { schema } from "../src/store/schema.ts";
import { OodaTranscriptReader } from "../src/store/transcript-reader.ts";
import { createEventTools } from "../src/tools/event-tools.ts";

function fixture(t: TestContext) {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-store-"));
  const bus = new HarnessEventBus();
  const db = new StateDb(path.join(dir, "ooda.db"), bus);
  const reader = new OodaTranscriptReader(db.dbPath, "test-agent", bus);
  t.after(() => {
    reader.close();
    db.close();
    rmSync(dir, { recursive: true });
  });
  return { db, reader, dir };
}

const ingress: IngestMessageInput = {
  eventKey: "msg-1", sessionKey: "chat", prompt: "The runners are running by the river.",
  principal: { medium: "example-chat", accountId: "work", channelId: "C123", threadId: "100.0",
    chatType: "channel", userId: "U123", userName: "Ada", messageId: "1" },
  occurredAt: 100,
};

const childRun = (runId: string, parentSessionId: string) => ({
  runId, parentSessionId, label: "Fork", task: "Test fork", runner: "pi", model: null,
  status: "running" as const, medium: null, channelId: null, threadId: null, cardMessageId: null,
  startedAt: Date.now(), endedAt: null, resultText: null, error: null,
  telemetry: { depth: 1, profile: "orchestrator", isOrchestrator: true, phase: null, lastActivityAt: 0, progressNote: null, lastTool: null },
});

test("ingress is durable and deduped across connections; a rolled-back claim can retry", (t) => {
  const { db, reader } = fixture(t);
  const other = new StateDb(db.dbPath);
  const sqlite = new DatabaseSync(db.dbPath, { readOnly: true });
  t.after(() => { other.close(); sqlite.close(); });
  assert.equal(sqlite.prepare("PRAGMA journal_mode").get()?.journal_mode, "wal");

  assert.throws(() => db.commitIngress(ingress, "unknown-parent"), /FOREIGN KEY/);
  assert.equal(reader.getSessionByKey(ingress.sessionKey), null);
  const recoveryMeta = { envelope: { timestamp: "1.0" } };
  const attachments = [{ name: "brief.txt", localPath: "/tmp/brief.txt" }];
  const accepted = other.commitIngress({ ...ingress, recoveryMeta, attachments, displayText: "display only" });
  assert.equal(accepted.accepted, true);
  assert.deepEqual(db.commitIngress({ ...ingress, sessionKey: "wrong-key" }), { ...accepted, accepted: false });
  assert.equal(reader.getSessionByKey("wrong-key"), null);
  const branch = reader.readActiveBranch(accepted.sessionId);
  assert.equal(branch?.events[0].payload.text, "display only");
  assert.equal(branch?.events[0].occurredAt, 100);
  assert.equal(branch?.events[0].senderName, "Ada");
  assert.equal(branch?.conversation.accountId, "work");
  assert.equal(branch?.conversation.threadId, "100.0");
  assert.deepEqual(reader.listSessions({ limit: 1, lane: "user", medium: "example-chat" }), [branch?.session]);
  const next = db.commitIngress({ ...ingress, eventKey: "msg-2" });
  db.commitIngress({ ...ingress, eventKey: "msg-other", sessionKey: "other", principal: { ...ingress.principal, accountId: "personal" } });
  assert.deepEqual(new Set(reader.listSessions({ limit: 0 }).map(({ sessionKey }) => sessionKey)), new Set(["chat", "other"]));
  const queued = db.listPendingIngress("example-chat", { accountId: "work" });
  assert.deepEqual(queued.map(({ eventId }) => eventId), [accepted.eventId, next.eventId]);
  assert.deepEqual(queued[0], {
    eventId: accepted.eventId, sessionId: accepted.sessionId, conversationId: accepted.conversationId,
    seq: accepted.seq, sessionKey: ingress.sessionKey, prompt: ingress.prompt,
    principal: { ...ingress.principal, trustTier: "external_untrusted" }, occurredAt: 100, recoveryMeta, attachments,
  });
  assert.ok(accepted.eventId);
  assert.equal(other.claimIngressDispatch(accepted.eventId, "winner"), true);
  assert.equal(db.claimIngressDispatch(accepted.eventId, "loser"), false);
  assert.deepEqual(db.listPendingIngress("example-chat", { accountId: "work" }).map(({ eventId }) => eventId), [next.eventId]);
  assert.deepEqual(db.listPendingIngress("unrelated"), []);
});

test("branch rewrites and archival retire only the ingress that can no longer run", (t) => {
  const { db } = fixture(t);
  const first = db.commitIngress(ingress);
  const detached = db.commitIngress({ ...ingress, eventKey: "detached" });
  const sibling = db.commitIngress({ ...ingress, eventKey: "other-session", sessionKey: "other-session" });
  assert.ok(first.eventId && detached.eventId && sibling.eventId);
  const pending = () => db.listPendingIngress(ingress.principal.medium).map(({ eventId }) => eventId).sort();
  // Branching from the first message detaches the queued one after it.
  db.appendEvent(first.sessionId, { parentEventId: first.eventId, kind: "assistant", role: "assistant", payload: { text: "Branch" } });
  assert.deepEqual(pending(), [first.eventId, sibling.eventId].sort());
  assert.equal(db.claimIngressDispatch(detached.eventId, "late-replay"), false);

  const sql = new DatabaseSync(db.dbPath);
  t.after(() => sql.close());
  sql.prepare("UPDATE sessions SET status = 'archived' WHERE session_id = ?").run(first.sessionId);
  assert.deepEqual(pending(), [sibling.eventId]);
  assert.equal(db.claimIngressDispatch(first.eventId, "archive-replay"), false);
  const replacement = db.commitIngress({ ...ingress, eventKey: "new-session" });
  assert.notEqual(replacement.sessionId, first.sessionId);
  assert.deepEqual(pending(), [replacement.eventId, sibling.eventId].sort());
});

test("reopening after a legacy branch rewrite retires detached queued ingress even with the archive trigger installed", (t) => {
  const { db } = fixture(t);
  const first = db.commitIngress(ingress);
  const detached = db.commitIngress({ ...ingress, eventKey: "detached-by-old-writer" });
  const old = new DatabaseSync(db.dbPath);
  try {
    old.prepare("UPDATE sessions SET active_leaf_event_id = ? WHERE session_id = ?").run(first.eventId!, first.sessionId);
  } finally { old.close(); }
  const reopened = new StateDb(db.dbPath);
  try {
    assert.deepEqual(reopened.listPendingIngress(ingress.principal.medium).map(({ eventId }) => eventId), [first.eventId]);
    assert.equal(reopened.claimIngressDispatch(detached.eventId!, "late-replay"), false);
  } finally { reopened.close(); }
});

test("visible cursors page the selected branch, skip hidden events and reset after a rewrite", (t) => {
  const { db, reader } = fixture(t);
  const receipt = db.commitIngress(ingress);
  const { sessionId } = receipt;
  const root = reader.readActiveBranch(sessionId)!.events[0];
  const hidden = db.appendEvent(sessionId, {
    kind: "assistant", role: "assistant", visibility: { isHidden: true }, payload: { text: "hidden" },
  });
  const old = db.appendEvent(sessionId, { kind: "assistant", role: "assistant", payload: { text: "Abandoned" } });
  const first = reader.readVisibleDelta({ sessionId, maxMessages: 1, maxBytes: Buffer.byteLength(JSON.stringify(root)) });
  assert.deepEqual(first.events.map((event) => event.seq), [root.seq]);
  assert.equal(first.cursor, "0:" + hidden.seq);
  assert.equal(first.hasMore, true);
  const bounded = reader.readVisibleDelta({ sessionId, cursor: first.cursor, maxBytes: 1 });
  assert.deepEqual(bounded, { status: "unavailable", cursor: first.cursor, hasMore: false, events: [] });
  const second = reader.readVisibleDelta({ sessionId, cursor: first.cursor });
  assert.deepEqual(second.events.map((event) => event.seq), [old.seq]);
  assert.equal(second.hasMore, false);

  const replacement = db.appendEvent(sessionId, {
    parentEventId: root.eventId,
    kind: "assistant", role: "assistant", payload: { text: "Selected" },
  });
  const selected = reader.readActiveBranch(sessionId)!;
  assert.equal(selected.maxSeq, replacement.seq);
  assert.notEqual(selected.rewriteGeneration, "0");
  assert.deepEqual(selected.events.map((event) => event.eventId), [root.eventId, replacement.eventId]);
  assert.deepEqual(reader.readVisibleDelta({ sessionId, cursor: second.cursor }), {
    status: "reset", rewriteGeneration: selected.rewriteGeneration, cursor: selected.rewriteGeneration + ":0",
    hasMore: true, events: [],
  });
  assert.deepEqual(reader.eventsSince({ sessionId, afterSeq: 1 }).map((event) => event.eventId),
    [hidden.eventId, old.eventId, replacement.eventId]);
  assert.deepEqual(reader.eventsSince({ afterObservedAt: root.observedAt, limit: 2 }).map((event) => event.eventId),
    [hidden.eventId, old.eventId]);
  assert.equal(reader.readVisibleDelta({ sessionId: "missing" }).status, "missing");
});

test("a one-event transcript page does not decode later branch payloads", (t) => {
  const { db, reader } = fixture(t);
  const { sessionId, eventId } = db.commitIngress(ingress);
  const later = db.appendEvent(sessionId, { kind: "assistant", role: "assistant", payload: { text: "later" } });
  // A corrupt later payload cannot break a page that does not contain it.
  const sqlite = new DatabaseSync(db.dbPath);
  try { sqlite.prepare("UPDATE events SET payload_json = ? WHERE event_id = ?").run("{", later.eventId); }
  finally { sqlite.close(); }
  const branch = reader.readActiveBranch(sessionId, { limit: 1 });
  assert.deepEqual(branch?.events.map((event) => event.eventId), [eventId]);
  assert.equal(branch?.maxSeq, later.seq);
  const delta = reader.readVisibleDelta({ sessionId, maxMessages: 1 });
  assert.equal(delta.status, "ok");
  assert.deepEqual(delta.events.map((event) => event.eventId), [eventId]);
  assert.ok(delta.hasMore);
  assert.equal(reader.readVisibleDelta({ sessionId, cursor: delta.cursor }).status, "unavailable");
});

test("opening an existing v1 store installs the outbound query indexes without a schema bump", (t) => {
  const { db } = fixture(t);
  const sqlite = new DatabaseSync(db.dbPath);
  t.after(() => sqlite.close());
  sqlite.exec("DROP INDEX IF EXISTS idx_outbound_intents_run_id; DROP INDEX IF EXISTS idx_outbound_intents_updated_at");
  const reopened = new StateDb(db.dbPath);
  t.after(() => reopened.close());
  assert.equal(reopened.getSchemaVersion(), 1);
  const indexed = sqlite.prepare("SELECT name FROM pragma_index_info(?)");
  assert.equal(indexed.get("idx_outbound_intents_run_id")?.name, "run_id");
  assert.equal(indexed.get("idx_outbound_intents_updated_at")?.name, "updated_at");
});

test("public outbound intents expose the receipt action when present", (t) => {
  const { db } = fixture(t);
  const { sessionId } = db.commitIngress(ingress);
  for (const [operationId, action] of [["posted", "post"], ["deleted", "delete"], ["legacy", undefined]] as const) {
    db.recordOutboundIntent({ operationId, sessionId, medium: "slack", target: { channelId: "C123" }, status: "committed",
      platformReceipt: { messageId: "123.456", ...(action !== undefined && { action }) } });
  }
  const reader = openOodaTranscriptReader({ dbPath: db.dbPath });
  try {
    const intents = new Map(reader.listOutboundIntents({ sessionId }).map((intent) => [intent.intentId, intent]));
    assert.equal(intents.get("posted")?.action, "post");
    assert.equal(intents.get("deleted")?.action, "delete");
    const legacy = intents.get("legacy");
    assert.ok(legacy);
    assert.equal(Object.hasOwn(legacy, "action"), false);
  } finally { reader.close(); }
});

test("outbound metadata backfill cannot resurrect a deleted post or reassign its owner", (t) => {
  const { db, reader } = fixture(t);
  t.mock.timers.enable({ apis: ["Date"] });
  const { sessionId } = db.commitIngress(ingress);
  const other = db.commitIngress({ ...ingress, eventKey: "delete", sessionKey: "moderation" });
  const target = { channelId: "C123", threadId: "root", accountId: "work" };
  const post = { operationId: "post", sessionId, medium: "slack", target, status: "committed" as const,
    platformReceipt: { action: "post", messageId: "message" } };
  db.recordOutboundIntent(post);
  t.mock.timers.tick(1);
  db.recordOutboundIntent({ operationId: "delete", sessionId: other.sessionId, medium: "slack", status: "committed",
    target: { channelId: "C123", accountId: "work" }, platformReceipt: { action: "delete", externalId: "message" } });
  t.mock.timers.tick(1);
  db.recordOutboundIntent({ ...post, runId: "answer", platformReceipt: { ...post.platformReceipt, note: "backfilled" } });
  assert.equal(db.hasSurvivingOutboundDelivery(sessionId, "answer", "slack", target), false);
  db.recordOutboundIntent({ ...post, platformReceipt: { error: "metadata only" } });
  assert.equal(db.hasSurvivingOutboundDelivery(sessionId, "answer", "slack", target), false);
  const [intent] = reader.listOutboundIntents({ runId: "answer", sinceMs: Date.now() - 1 });
  assert.equal(intent?.updatedAt, Date.now(), "metadata updates must remain visible to transcript readers");
  assert.equal(intent?.error, "metadata only");
  for (const key of ["channelId", "threadId", "accountId"] as const) {
    assert.throws(() => db.recordOutboundIntent({ ...post, target: { ...target, [key]: "different" } }), /conflicting/);
  }
  assert.throws(() => db.recordOutboundIntent({ ...post, runId: "unrelated-run" }), /conflicting/);
});

test("same-tick outbound effects compare commit order, not intent insertion order", (t) => {
  const { db } = fixture(t);
  t.mock.timers.enable({ apis: ["Date"] });
  const { sessionId } = db.commitIngress(ingress);
  const target = { channelId: "C123" };
  const effect = (action: "post" | "delete", status: "in_flight" | "committed") => db.recordOutboundIntent({
    operationId: action, sessionId, runId: "answer", medium: "slack", target, status,
    platformReceipt: status === "committed" ? { action, messageId: "message" } : undefined,
  });
  effect("delete", "in_flight");
  effect("post", "in_flight");
  effect("post", "committed");
  assert.equal(db.hasSurvivingOutboundDelivery(sessionId, "answer", "slack", target), true);
  effect("delete", "committed");
  assert.equal(db.hasSurvivingOutboundDelivery(sessionId, "answer", "slack", target), false);
  db.recordOutboundIntent({ operationId: "repost", sessionId, runId: "answer", medium: "slack", target,
    status: "committed", platformReceipt: { messageId: "message" } });
  assert.equal(db.hasSurvivingOutboundDelivery(sessionId, "answer", "slack", target), true);
});

test("legacy outbound metadata timestamps cannot certify a deleted post on upgrade or reopen", (t) => {
  const { db } = fixture(t);
  const { sessionId } = db.commitIngress(ingress);
  const target = { channelId: "C123" };
  const old = new DatabaseSync(db.dbPath);
  try {
    old.exec("DROP INDEX idx_outbound_intents_committed_at; ALTER TABLE outbound_intents DROP COLUMN committed_at");
    const write = old.prepare(`INSERT INTO outbound_intents
      (operation_id, session_id, run_id, medium, target_json, status, platform_receipt_json, created_at, updated_at)
      VALUES (?, ?, 'answer', 'slack', ?, 'committed', ?, ?, ?)`);
    write.run("post", sessionId, JSON.stringify(target), '{"action":"post","messageId":"message"}', 1, 3);
    write.run("delete", sessionId, JSON.stringify(target), '{"action":"delete","messageId":"message"}', 2, 2);
  } finally { old.close(); }
  for (let reopen = 0; reopen < 2; reopen++) {
    const upgraded = new StateDb(db.dbPath);
    try {
      assert.equal(upgraded.hasSurvivingOutboundDelivery(sessionId, "answer", "slack", target), false);
      upgraded.recordOutboundIntent({ operationId: "post", sessionId, runId: "answer", medium: "slack", target,
        status: "committed", platformReceipt: { note: "late metadata" } });
    } finally { upgraded.close(); }
  }
  const raw = new DatabaseSync(db.dbPath, { readOnly: true });
  try { assert.equal(raw.prepare("SELECT committed_at FROM outbound_intents WHERE operation_id = 'post'").get()?.committed_at, null); }
  finally { raw.close(); }
});

test("failed outbound updates cannot attach a receipt to a committed delivery", (t) => {
  const { db, reader } = fixture(t);
  const { sessionId } = db.commitIngress(ingress);
  const intent = { operationId: "receipt", sessionId, runId: "answer", medium: "slack", target: { channelId: "C123" } };
  db.recordOutboundIntent({ ...intent, status: "committed" });
  for (const status of ["failed", "unknown"] as const) {
    db.recordOutboundIntent({ ...intent, status, platformReceipt: { action: "delete", messageId: "unconfirmed" } });
    assert.equal(reader.listOutboundIntents({ sessionId })[0]?.externalId, undefined);
  }
  db.recordOutboundIntent({ ...intent, status: "committed", platformReceipt: { action: "post", messageId: "confirmed" } });
  assert.equal(reader.listOutboundIntents({ sessionId })[0]?.externalId, "confirmed");
  const retry = { ...intent, operationId: "retry" };
  db.recordOutboundIntent({ ...retry, status: "failed", platformReceipt: { action: "delete", messageId: "unconfirmed" } });
  db.recordOutboundIntent({ ...retry, status: "committed" });
  assert.equal(reader.listOutboundIntents({ sessionId }).find(({ intentId }) => intentId === "retry")?.externalId, undefined);
});

test("the packaged transcript reader tails a live daemon database from a worker without creating state", async (t) => {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-transcript-worker-"));
  t.after(() => rmSync(dir, { recursive: true }));
  const dbPath = path.join(dir, "ooda.db");
  const db = new StateDb(dbPath);
  const release = db.acquireDaemonLock();
  const { sessionId } = db.commitIngress(ingress);
  const large = db.appendEvent(sessionId, { kind: "assistant", role: "assistant", payload: { text: "大".repeat(1000) } });
  const run = (filename: string, live: boolean) => new Worker(`
    const { parentPort, workerData: { filename, sessionId, sessionKey, live, after } } = require("node:worker_threads");
    (async () => {
      const { openOodaTranscriptReader } = await import("@unblocklabs/ooda-core/transcript-reader");
      let reader;
      try { reader = openOodaTranscriptReader({ dbPath: filename }); }
      catch (err) { parentPort.postMessage({ openError: err.message }); return; }
      const meta = reader.getSessionMeta(sessionId);
      if (!live) {
        reader.close();
        reader.close();
        parentPort.postMessage({ meta });
        return;
      }
      const first = reader.readVisibleDelta({ sessionId, maxMessages: 1 });
      const truncated = reader.readVisibleDelta({ sessionId, cursor: first.cursor, maxBytes: 1024, skipOversized: true });
      parentPort.once("message", () => {
        try {
          parentPort.postMessage({
            session: reader.getSession(sessionId), byKey: reader.getSessionByKey(sessionKey),
            sessions: reader.listSessions({ limit: 0 }), branch: reader.readBranch(sessionId),
            meta: reader.getSessionMeta(sessionId),
            delta: reader.readVisibleDelta({ sessionId, cursor: truncated.cursor }),
            events: reader.eventsSince({ sinceObservedAt: after, sessionId, limit: 1 }),
            intents: reader.listOutboundIntents({ runId: "run", sessionId, sinceMs: 0, limit: 0 }),
            ascIntents: reader.listOutboundIntents({ order: "asc" }).map(({ intentId, target }) => [intentId, target]),
            descIntents: reader.listOutboundIntents({ order: "desc" }).map(({ intentId }) => intentId),
            noIntents: reader.listOutboundIntents({ sinceMs: Number.MAX_SAFE_INTEGER }),
          });
        } finally { reader.close(); }
      });
      parentPort.postMessage({ meta, truncated });
    })();
  `, { eval: true, workerData: { filename, sessionId, sessionKey: ingress.sessionKey, live, after: large.observedAt } });
  let finalMeta: unknown;
  try {
    const before = fs.readdirSync(dir).sort();
    const worker = run(dbPath, true);
    try {
      const [initial] = await once(worker, "message");
      assert.deepEqual(initial, {
        meta: { rewriteGeneration: "0", maxSeq: large.seq, archived: false },
        truncated: { status: "ok", rewriteGeneration: "0", cursor: `0:${large.seq}`, hasMore: false, events: [],
          truncated: true, truncatedSeq: large.seq, truncatedEventId: large.eventId },
      });
      const next = db.appendEvent(sessionId, { kind: "assistant", role: "assistant", payload: { text: "after the oversized event" } });
      db.recordOutboundIntent({ operationId: "intent", sessionId, runId: "run", medium: "fixture",
        target: { channelId: "room", threadId: "thread" }, status: "failed", platformReceipt: { messageId: "external", error: "failed" } });
      db.recordOutboundIntent({ operationId: "other-intent", sessionId, runId: "other", medium: "fixture",
        target: { channelId: "other-room" }, status: "in_flight" });
      const sqlite = new DatabaseSync(dbPath);
      try {
        sqlite.prepare("UPDATE outbound_intents SET updated_at = updated_at + 100, target_json = ? WHERE operation_id = 'other-intent'")
          .run('{"channelId":null}');
      } finally { sqlite.close(); }
      worker.postMessage(null);
      const [live] = await once(worker, "message");
      assert.equal(live.session.sessionId, sessionId);
      assert.deepEqual(live.byKey, live.session);
      assert.deepEqual(live.sessions, [live.session]);
      assert.deepEqual(live.branch.events.slice(1), [large, next]);
      assert.deepEqual(live.meta, { rewriteGeneration: "0", maxSeq: next.seq, archived: false });
      assert.deepEqual(live.events, [next]);
      assert.deepEqual(live.delta.events, [next]);
      assert.deepEqual(live.noIntents, []);
      assert.deepEqual(live.ascIntents, [["intent", "room"], ["other-intent", ""]]);
      assert.deepEqual(live.descIntents, ["other-intent", "intent"]);
      const [{ createdAt, updatedAt, ...intent }] = live.intents;
      assert.equal(live.intents.length, 1);
      assert.deepEqual(intent, { intentId: "intent", runId: "run", sessionId, medium: "fixture",
        target: "room", threadId: "thread", status: "failed", externalId: "external", error: "failed" });
      assert.ok(createdAt > 0 && updatedAt >= createdAt);
      assert.deepEqual(fs.readdirSync(dir).sort(), before);
      const rewritten = db.appendEvent(sessionId, { parentEventId: large.parentEventId, kind: "assistant", role: "assistant", payload: { text: "rewritten" } });
      finalMeta = { rewriteGeneration: "1", maxSeq: rewritten.seq, archived: false };
    } finally { await worker.terminate(); }
  } finally {
    release();
    db.close();
  }
  assert.deepEqual(fs.readdirSync(dir), ["ooda.db"]);
  assert.deepEqual((await once(run(dbPath, false), "message"))[0], { meta: finalMeta });
  assert.match((await once(run(path.join(dir, "missing.db"), false), "message"))[0].openError, /unable to open database/i);
  assert.deepEqual(fs.readdirSync(dir), ["ooda.db"]);
});

test("a failure committing canonical output rolls back the Pi entry delta", (t) => {
  const { db, reader } = fixture(t);
  const { sessionId, conversationId, eventId } = db.commitIngress(ingress);
  assert.ok(eventId);
  assert.equal(db.claimIngressDispatch(eventId, "atomic-test"), true);
  const hinted: string[] = [];
  t.after(reader.onCommitted(({ eventId }) => { hinted.push(eventId); }));
  const req: TurnCommitRequest = {
    sessionId, conversationId, sessionKey: ingress.sessionKey, prompt: ingress.prompt, principal: ingress.principal,
    agentId: "test-agent", runId: "atomic-test", lane: "user", contextStrategy: "append",
    systemPrompt: "", wakeContextBlocks: [],
    commitContext: { rewriteGeneration: "0", ingressEventId: eventId, branchLeafEventId: eventId, representedEventIds: [] },
  };
  assert.throws(() => db.finishTurn(req, {
    runId: req.runId, sessionId, text: "not committed", model: "test-model", runner: "pi", durationMs: 0, nativeHandleId: sessionId,
  }, {
    header: { type: "session" }, entries: [{ id: "entry-1" }], activeLeafId: "entry-1",
    events: [
      { kind: "assistant", role: "assistant", payload: { text: "not committed" } },
      { kind: "assistant", role: "assistant", payload: {}, parentEventId: "missing-event" },
    ],
  }), /FOREIGN KEY/);
  assert.equal(db.loadPiSession(sessionId), null);
  assert.equal(db.getBackendHandle(sessionId, "pi"), null);
  assert.deepEqual(hinted, []);
  const sql = new DatabaseSync(db.dbPath, { readOnly: true });
  t.after(() => sql.close());
  const status = () => sql.prepare("SELECT status FROM ingress_dispatches WHERE event_id = ?").get(eventId)?.status;
  assert.equal(status(), "dispatched");
  assert.deepEqual(reader.readActiveBranch(sessionId)?.events.map((event) => event.payload.text), [ingress.prompt]);
  const settledStatuses: string[] = [];
  t.after(reader.onCommitted(() => { settledStatuses.push(String(status())); }));
  db.finishTurn(req, {
    runId: req.runId, sessionId, text: "committed", model: "test-model", runner: "pi", durationMs: 0, nativeHandleId: sessionId,
  });
  assert.equal(settledStatuses.at(-1), "settled");
});

test("Pi fork copies only the selected ancestry, preserving image bytes and compaction anchors", (t) => {
  const { db, dir } = fixture(t);
  const { sessionId, conversationId } = db.commitIngress(ingress);
  const request: TurnCommitRequest = {
    sessionId, conversationId, sessionKey: ingress.sessionKey, prompt: ingress.prompt, principal: ingress.principal,
    agentId: "test-agent", runId: "fork-parent", lane: "user", contextStrategy: "append",
    systemPrompt: "", wakeContextBlocks: [],
  };
  const native = SessionManager.inMemory(dir, { id: sessionId });
  const timestamp = Date.now();
  const image = { type: "image" as const, mimeType: "image/png", data: "aW1hZ2U=" };
  const root = native.appendMessage({ role: "user", timestamp, content: [image] });
  const compacted = native.appendCompaction("Earlier thread summary", root, 100);
  const header = native.getHeader();
  const kept = native.getEntries();
  db.finishTurn(request, { runId: request.runId, sessionId, text: "", model: "fixture", runner: "pi", durationMs: 0,
    nativeHandleId: sessionId }, { header, entries: kept, activeLeafId: compacted });

  const wake = native.appendCustomMessageEntry("ooda-context", "stale wake", false);
  const prompt = native.appendMessage({ role: "user", timestamp, content: "Current request" });
  native.appendMessage({
    role: "assistant", api: "openai-responses", provider: "fixture", model: "fixture", timestamp, stopReason: "toolUse",
    usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
    content: ["completed", "still-pending"].map((id) => ({ type: "toolCall", id, name: "lookup", arguments: {} })),
  });
  native.appendMessage({ role: "toolResult", timestamp, toolName: "lookup", toolCallId: "completed", isError: false,
    content: [{ type: "text", text: "Partial batch result" }] });
  native.resetLeaf();
  native.appendMessage({ role: "user", timestamp, content: "Detached journal branch" });
  db.journalPiStep(request, "0", { header, entries: native.getEntries().slice(kept.length) });
  const parentEntries = db.loadPiSession(sessionId)!.entries as SessionEntry[];

  const { session: child, forked } = db.createChildRun({ sessionKey: "subagent:fork", lane: "subagent", principal: ingress.principal },
    childRun("fork-child", sessionId), false, { leafId: prompt });
  assert.equal(forked, true);
  const saved = db.loadPiSession(child.sessionId)!;
  assert.equal(saved.activeLeafId, prompt);
  assert.equal(saved.forkBaseLeafId, prompt);
  assert.equal((saved.header as SessionHeader).id, child.sessionId);
  const entries = saved.entries as SessionEntry[];
  assert.deepEqual(entries.slice(0, 2), parentEntries.slice(0, 2));
  assert.equal(entries.length, 4);
  assert.deepEqual(entries[2], { type: "custom", id: wake, parentId: compacted, timestamp: parentEntries[2].timestamp, customType: "ooda-context" });
  assert.deepEqual(entries[3], native.getEntry(prompt));
  assert.deepEqual(db.getBackendHandle(child.sessionId, "pi"), { nativeHandleId: child.sessionId, coveredThroughSeq: 0, rewriteGeneration: "0" });
  // The fork replays the parent's prefix, so its upstream cache affinity is the parent; a non-fork is its own root.
  assert.equal(db.piForkRoot(child.sessionId), sessionId);
  assert.equal(db.piForkRoot(sessionId), sessionId);
  const { session: grandchild } = db.createChildRun({ sessionKey: "subagent:fork-of-fork", lane: "subagent", principal: ingress.principal },
    childRun("fork-grandchild", child.sessionId), false, { leafId: prompt });
  assert.equal(db.piForkRoot(grandchild.sessionId), sessionId);
  const { session: fresh, forked: freshForked } = db.createChildRun({ sessionKey: "subagent:fresh", lane: "subagent", principal: ingress.principal },
    childRun("fresh-child", sessionId), true);
  assert.equal(freshForked, false);
  assert.equal(db.piForkRoot(fresh.sessionId), fresh.sessionId);

  const followUp = { id: "child-turn", parentId: prompt, type: "custom", customType: "test", timestamp: new Date(timestamp).toISOString() };
  const childReq = { ...request, sessionId: child.sessionId, conversationId: child.conversationId, sessionKey: child.sessionKey, runId: "child" };
  db.finishTurn(childReq, { runId: childReq.runId, sessionId: child.sessionId, text: "", model: "fixture", runner: "pi", durationMs: 0,
    nativeHandleId: child.sessionId }, { header, entries: [followUp], activeLeafId: followUp.id });
  db.clearBackendHandle(child.sessionId, "pi");
  const recovery = db.loadPiSession(child.sessionId, "fork-base")!;
  assert.equal(recovery.activeLeafId, followUp.id);
  assert.equal(recovery.forkBaseLeafId, prompt);
  assert.deepEqual(recovery.entries.slice(0, -1), entries);
  assert.deepEqual(db.loadPiSession(child.sessionId, "resume")?.entries.at(-1), followUp);
});

test("failed Pi forks leave no copied session, and an explicit task can fall back on broken ancestry", (t) => {
  const { db, reader } = fixture(t);
  const { sessionId, conversationId } = db.commitIngress(ingress);
  const req: TurnCommitRequest = {
    ...ingress, sessionId, conversationId, runId: "fork-parent", agentId: "test-agent", lane: "user",
    contextStrategy: "append", systemPrompt: "", wakeContextBlocks: [],
  };
  const entries = [{ id: "root", parentId: null }, { id: "dangling", parentId: "absent" },
    { id: "cycle-a", parentId: "cycle-b" }, { id: "cycle-b", parentId: "cycle-a" }];
  db.journalPiStep(req, "0", { header: { type: "session", id: sessionId }, entries });
  const session = { sessionKey: "subagent:atomic-fork", principal: ingress.principal, lane: "subagent" as const };
  for (const leafId of ["absent", "dangling", "cycle-a"]) {
    assert.throws(() => db.createChildRun(session, childRun(`fork-${leafId}`, sessionId), false, { leafId }), /explicit task is required/);
    assert.equal(reader.getSessionByKey(session.sessionKey), null);
    assert.equal(db.getChildRun(`fork-${leafId}`), null);
  }

  const child = childRun("child", sessionId);
  const sql = new DatabaseSync(db.dbPath);
  t.after(() => sql.close());
  sql.exec(`CREATE TRIGGER fail_child_insert BEFORE INSERT ON child_runs BEGIN SELECT RAISE(ABORT, 'Child insert failed'); END`);
  assert.throws(() => db.createChildRun(session, child, true, { leafId: "root" }), /Child insert failed/);
  assert.equal(reader.getSessionByKey(session.sessionKey), null);
  assert.equal(db.getChildRun(child.runId), null);
  assert.equal(sql.prepare("SELECT COUNT(*) AS count FROM pi_session_meta").get()?.count, 1);

  sql.exec("DROP TRIGGER fail_child_insert");
  const fresh = db.createChildRun(session, child, true, { leafId: "dangling" });
  assert.equal(db.loadPiSession(fresh.session.sessionId), null);
  assert.equal(db.getChildRun(child.runId)?.childSessionId, fresh.session.sessionId);
});

test("queued ingress preserves existing prefixes, but a new handle cannot cover unseen input", (t) => {
  const { db, reader } = fixture(t);
  const first = db.commitIngress(ingress);
  const { sessionId, conversationId } = first;
  assert.ok(first.eventId);
  const eventId = first.eventId;
  const finish = (runner: string, runId: string) => {
    const req: TurnCommitRequest = {
      sessionId, conversationId, runId, sessionKey: ingress.sessionKey, prompt: ingress.prompt,
      principal: ingress.principal, agentId: "test-agent", lane: "user", contextStrategy: "append",
      systemPrompt: "", wakeContextBlocks: [],
      commitContext: { rewriteGeneration: "0", ingressEventId: eventId, branchLeafEventId: eventId, representedEventIds: [] },
    };
    db.finishTurn(req, { runId, sessionId, runner, text: runId, nativeHandleId: runner, model: "test-model", durationMs: 0 });
  };
  finish("claude-cli", "claude output");
  const queued = db.commitIngress({ ...ingress, eventKey: "msg-2", prompt: "queued", principal: { ...ingress.principal, messageId: "2" } });
  finish("codex-cli", "codex output");
  assert.equal(db.getBackendHandle(sessionId, "codex-cli"), null);
  assert.equal(db.getBackendHandle(sessionId, "claude-cli")?.nativeHandleId, "claude-cli");
  assert.equal(reader.findActiveIngress(sessionId, "reformatted", { ...ingress.principal, messageId: "2" })?.seq, queued.seq);
  assert.ok(queued.eventId && queued.seq);
  db.appendEvent(sessionId, { parentEventId: queued.eventId, kind: "assistant", role: "assistant", payload: { text: "edited" } });
  assert.throws(() => finish("codex-cli", "stale output"), /branch changed/);
  assert.equal(db.getBackendHandle(sessionId, "claude-cli"), null);
  assert.equal(db.getBackendHandle(sessionId, "codex-cli"), null);
  assert.deepEqual(reader.readActiveBranch(sessionId)?.events.map(({ payload }) => payload.text),
    [ingress.prompt, "claude output", "queued", "edited"]);
});

test("events_search retries FTS5 grammar errors as phrases without changing valid queries", async (t) => {
  const { db, dir } = fixture(t);
  const { sessionId, conversationId } = db.commitIngress(ingress);
  const { tools, close } = createEventTools(db.dbPath);
  t.after(close);
  const context: ToolCallContext = {
    agentId: "test-agent", sessionId, sessionKey: ingress.sessionKey, conversationId,
    runId: "run", principal: ingress.principal, lane: "user", workspace: dir,
  };
  const search = async (query: string) => {
    const result = await tools.find(({ name }) => name === "events_search")!.execute({ query, sessionId }, context);
    assert.ok(!result.isError, JSON.stringify(result.content));
    return (result.details?.matches as { seq: number }[]).map(({ seq }) => seq).sort((a, b) => a - b);
  };
  const append = (text: string) => db.appendEvent(sessionId, {
    kind: "assistant", role: "assistant", payload: { text }, occurredAt: 200,
  }).seq;
  const cases = [
    "dip-cup-rev-b-blender", "550e8400-e29b-41d4-a716-446655440000", "newton.py", "foo:bar",
    "don't", "wait,Newton", '"unclosed quote',
  ];
  const expected = cases.map((query) => append(`Found ${query} in an event.`));
  const isaac = append("AI Isaac");
  const newton = append("Newton head");
  const reordered = append("Isaac studied AI");
  append("quartz not zircon");
  assert.deepEqual(await search('"AI Isaac" OR "Newton head"'), [isaac, newton]);
  assert.deepEqual(await search("blen*"), [expected[0]]);
  assert.deepEqual(await search("AI Isaac"), [isaac, reordered]);
  assert.deepEqual(await search("quartz NOT zircon"), []);
  for (const [i, query] of cases.entries()) assert.deepEqual(await search(query), [expected[i]], query);
});

test("L2 tools read canonical metadata, ranked FTS and verbatim ranges without accepting writes", async (t) => {
  const { db, dir } = fixture(t);
  const { sessionId, conversationId } = db.commitIngress(ingress);
  const reply = db.appendEvent(sessionId, {
    kind: "assistant", role: "assistant", payload: { text: "Moss on the gravel.", structured: { exact: [1, "é"] } },
    occurredAt: 200,
  });
  const { tools, close } = createEventTools(db.dbPath);
  t.after(close);
  const context: ToolCallContext = {
    agentId: "test-agent", sessionId, sessionKey: ingress.sessionKey, conversationId,
    runId: "run", principal: ingress.principal, lane: "user", workspace: dir,
  };
  const exec = (name: string, params: Record<string, unknown>) => tools.find((tool) => tool.name === name)!.execute(params, context);

  const list = await exec("events_list", { medium: "example-chat", chatType: "channel" });
  assert.deepEqual(list.details?.sessions, [{
    sessionId, sessionKey: "chat", title: null, lane: "user", medium: "example-chat",
    chatType: "channel", eventCount: 2, firstOccurredAt: 100, lastOccurredAt: 200,
  }]);
  assert.deepEqual((await exec("events_list", { medium: "", chatType: "", limit: 0 })).details?.sessions, list.details?.sessions);
  const search = await exec("events_search", { query: "run", sessionId });
  assert.deepEqual(JSON.parse(search.content[0].type === "text" ? search.content[0].text : "{}").matches.map(
    ({ rank, ...row }: { rank: number; [key: string]: unknown }) => ({ ...row, ranked: rank < 0 })),
  [{ session_id: sessionId, seq: 1, occurred_at: 100, sender_name: "Ada",
    snippet: "The runners are [running] by the river.", ranked: true }]);
  assert.deepEqual((await exec("events_search", { query: "run", sessionId: "" })).details?.matches, search.details?.matches);
  const read = await exec("events_read", { sessionId, fromSeq: 2, toSeq: 2 });
  assert.deepEqual(JSON.parse(read.content[0].type === "text" ? read.content[0].text : "{}").events, [reply]);
  for (const [name, field, params] of [
    ["events_read", "sessionId", { sessionId: " ", fromSeq: 1, toSeq: 1 }],
    ["events_search", "query", { query: " " }],
    ["events_query", "sql", { sql: " " }],
  ] as const) {
    const rejected = await exec(name, params);
    assert.equal(rejected.isError, true);
    assert.deepEqual(rejected.content, [{ type: "text", text: `${field} must be a non-empty string` }]);
  }

  const select = "/* aggregate */ SELECT c.medium, COUNT(*) AS n FROM conversations c JOIN sessions s USING (conversation_id) JOIN events e USING (session_id);";
  assert.deepEqual((await exec("events_query", { sql: select })).details?.rows, [{ medium: "example-chat", n: 2 }]);
  assert.deepEqual((await exec("events_query", { sql: "SELECT 'a;b' AS text" })).details?.rows, [{ text: "a;b" }]);
  assert.deepEqual((await exec("events_query", { sql: "SELECT 'sqlite_version' AS label" })).details?.rows, [{ label: "sqlite_version" }]);
  for (const sql of [
    "UPDATE events SET payload_json = '{}'",
    "PRAGMA query_only = OFF",
    "ATTACH DATABASE ':memory:' AS other",
    "SELECT 1; DELETE FROM events",
    "SELECT * FROM main.[pi_entries]",
    "SELECT * FROM sqlite_master",
    "SELECT * FROM pragma_table_info('events')",
  ]) {
    const result = await exec("events_query", { sql });
    assert.equal(result.isError, true, sql);
    assert.match(result.content[0].type === "text" ? result.content[0].text : "", /Only a single SELECT|SQL may only read/);
  }
  assert.equal((await exec("events_query", { sql: "SELECT * FROM main.'pi_entries'" })).isError, true);
  assert.deepEqual((await exec("events_query", { sql: select })).details?.rows, [{ medium: "example-chat", n: 2 }]);
});

test("visible transcript pages retain image metadata without inline image bytes", (t) => {
  const { db, reader } = fixture(t);
  const data = Buffer.alloc(512 * 1024).toString("base64");
  const { sessionId } = db.commitIngress({ ...ingress, images: [{ mimeType: "image/png", data }] });
  const page = reader.readVisibleDelta({ sessionId });
  assert.equal(page.status, "ok");
  assert.deepEqual(page.events[0]?.payload.images, [{ mimeType: "image/png", bytes: 512 * 1024, omitted: true }]);
});

test("schema inspection leaves a missing database alone and reports the version and integrity once migrated", (t) => {
  const { db, dir } = fixture(t);
  const missing = path.join(dir, "missing.db");
  assert.deepEqual(StateDb.inspectDatabase(missing), { exists: false, schemaVersion: null, quickCheck: null,
    validOodaSchema: false, detail: "Missing database", error: "Missing database" });
  assert.equal(existsSync(missing), false);
  const sqlite = new DatabaseSync(db.dbPath, { readOnly: true });
  try {
    assert.equal(sqlite.prepare("PRAGMA user_version").get()?.user_version, CURRENT_SCHEMA_VERSION);
  } finally {
    sqlite.close();
  }
  assert.equal(db.getSchemaVersion(), CURRENT_SCHEMA_VERSION);
  const check = { ok: true, detail: "ok" };
  assert.deepEqual(db.quickCheck(), check);
  assert.deepEqual(StateDb.inspectDatabase(db.dbPath), { exists: true, schemaVersion: CURRENT_SCHEMA_VERSION, quickCheck: check,
    validOodaSchema: true, detail: "ok" });
  const corrupt = path.join(dir, "corrupt.db");
  writeFileSync(corrupt, "Not a SQLite database");
  const inspected = StateDb.inspectDatabase(corrupt);
  assert.equal(inspected.exists, true);
  assert.equal(inspected.schemaVersion, null);
  assert.equal(inspected.quickCheck?.ok, false);
  assert.equal(inspected.validOodaSchema, false);
  assert.match(inspected.quickCheck?.detail ?? "", /not a database/);
});

test("opening a VACUUM INTO snapshot restores WAL mode without changing its transcript", (t) => {
  const { db, dir } = fixture(t);
  const { sessionId } = db.commitIngress(ingress);
  const snapshot = path.join(dir, "snapshot.db");
  const source = new DatabaseSync(db.dbPath);
  try { source.prepare("VACUUM INTO ?").run(snapshot); }
  finally { source.close(); }
  const journalMode = () => {
    const sql = new DatabaseSync(snapshot, { readOnly: true });
    try { return sql.prepare("PRAGMA journal_mode").get()?.journal_mode; }
    finally { sql.close(); }
  };
  assert.equal(journalMode(), "delete");
  assert.equal(StateDb.inspectSchema(snapshot), CURRENT_SCHEMA_VERSION);
  const restored = new StateDb(snapshot);
  try {
    assert.equal(journalMode(), "wal");
    assert.equal(restored.getSessionById(sessionId)?.sessionKey, ingress.sessionKey);
  } finally { restored.close(); }
});

test("schema inspection rejects healthy non-OODA and legacy SQLite snapshots", (t) => {
  const { dir } = fixture(t);
  const snapshot = path.join(dir, "not-ooda.db");
  const sql = new DatabaseSync(snapshot);
  try {
    sql.exec(`PRAGMA user_version = ${CURRENT_SCHEMA_VERSION}; CREATE TABLE notes (body TEXT)`);
    const unrelated = StateDb.inspectDatabase(snapshot);
    assert.equal(unrelated.quickCheck?.ok, true);
    assert.equal(unrelated.validOodaSchema, false);
    assert.match(unrelated.detail, /missing.*sessions/i);
    sql.exec(schema);
    sql.exec("ALTER TABLE sessions RENAME COLUMN session_key TO pilot_key");
    const pilot = StateDb.inspectDatabase(snapshot);
    assert.equal(pilot.validOodaSchema, false);
    assert.match(pilot.detail, /sessions.*missing.*session_key/i);
  } finally { sql.close(); }
});

test("schema inspection names missing tables", (t) => {
  const { db, dir } = fixture(t);
  const source = new DatabaseSync(db.dbPath);
  t.after(() => source.close());
  const tables = source.prepare("SELECT name FROM pragma_table_list WHERE type IN ('table', 'virtual') AND name NOT GLOB 'sqlite_*'").all();
  for (const { name } of tables) {
    const snapshot = path.join(dir, `without-${name}.db`);
    source.prepare("VACUUM INTO ?").run(snapshot);
    const copy = new DatabaseSync(snapshot, { enableForeignKeyConstraints: false });
    try { copy.exec(`DROP TABLE "${name}"`); }
    finally { copy.close(); }
    const inspection = StateDb.inspectDatabase(snapshot);
    assert.equal(inspection.validOodaSchema, false);
    assert.equal(inspection.error, `Not an OODA database: missing required table(s): ${name}`);
  }
});

test("schema inspection accepts a canonical v0.0.2 snapshot without upgrading it", (t) => {
  const { dir } = fixture(t);
  const file = path.join(dir, "v0.0.2.db");
  const sql = new DatabaseSync(file);
  try { sql.exec(schema); }
  finally { sql.close(); }
  const inspected = StateDb.inspectDatabase(file);
  assert.equal(inspected.schemaVersion, 0);
  assert.equal(inspected.validOodaSchema, true, inspected.error);
  assert.equal(StateDb.inspectSchema(file), 0);
});

test("a v1 snapshot opens without trusting unstamped cron history", (t) => {
  const { dir } = fixture(t);
  const file = path.join(dir, "v1-cron.db");
  const sql = new DatabaseSync(file);
  try {
    sql.exec(`${schema}
      PRAGMA user_version = 1;
      INSERT INTO cron_jobs (id, name, schedule_kind, schedule_expr, timezone, payload_kind, payload_text, created_at, updated_at)
        VALUES ('job', 'Existing job', 'every', '1h', 'UTC', 'agentTurn', 'Check status', 1, 1);
      INSERT INTO cron_runs (id, job_id, started_at, status, summary, error, session_id)
        VALUES ('unknown-owner', 'job', 1, 'error', 'Private result', 'Private error', 'private-session'),
               ('old-heartbeat', 'builtin:heartbeat', 1, 'ok', 'Healthy', NULL, NULL);`);
  } finally { sql.close(); }
  const inspection = StateDb.inspectDatabase(file);
  assert.equal(inspection.schemaVersion, 1);
  assert.equal(inspection.validOodaSchema, true, inspection.error);
  const migrated = new StateDb(file);
  try {
    assert.equal(migrated.getSchemaVersion(), 1);
    const job = migrated.getCronJob("job");
    assert.equal(job?.name, "Existing job");
    assert.ok(job);
    assert.deepEqual(migrated.listCronRuns("job"), []);
    assert.deepEqual(migrated.listCronRuns().map(({ id }) => id), ["old-heartbeat"]);
    const run = { id: "known-owner", jobId: "job", startedAt: 2, endedAt: 3, status: "ok" as const,
      summary: "Current result", error: null, sessionId: null };
    migrated.recordCronRun(run, job.instanceId);
    assert.deepEqual(migrated.listCronRuns("job"), [run]);
  } finally { migrated.close(); }
  const reopened = new StateDb(file);
  try {
    assert.deepEqual(reopened.listCronRuns("job").map(({ id }) => id), ["known-owner"]);
  } finally { reopened.close(); }
  const raw = new DatabaseSync(file, { readOnly: true });
  try { assert.equal(raw.prepare("SELECT summary FROM cron_runs WHERE id = 'unknown-owner'").get()?.summary, "Private result"); }
  finally { raw.close(); }
});

test("schema inspection rejects a current database missing a ledger column", (t) => {
  const { db } = fixture(t);
  const sql = new DatabaseSync(db.dbPath);
  try { sql.exec("ALTER TABLE child_runs RENAME COLUMN resolution TO old_resolution"); }
  finally { sql.close(); }
  const inspected = StateDb.inspectDatabase(db.dbPath);
  assert.equal(inspected.schemaVersion, CURRENT_SCHEMA_VERSION);
  assert.equal(inspected.quickCheck?.ok, true);
  assert.equal(inspected.validOodaSchema, false);
  assert.match(inspected.error ?? "", /child_runs.*missing.*\bresolution\b/);
});

test("schema inspection rejects a current database missing an events FTS trigger", (t) => {
  const { db } = fixture(t);
  const sql = new DatabaseSync(db.dbPath);
  try { sql.exec("DROP TRIGGER events_fts_insert"); }
  finally { sql.close(); }
  const inspected = StateDb.inspectDatabase(db.dbPath);
  assert.equal(inspected.schemaVersion, CURRENT_SCHEMA_VERSION);
  assert.equal(inspected.quickCheck?.ok, true);
  assert.equal(inspected.validOodaSchema, false);
  assert.match(inspected.error ?? "", /missing.*events_fts_insert/i);
});

test("an unresolved restore fences writable opens and daemon lock acquisition", (t) => {
  const { db, dir } = fixture(t);
  const journalPath = `${db.dbPath}.restore-journal.json`;
  const assertFenced = (open: () => void) => assert.throws(open, { name: "RestorePendingError", journalPath });
  for (const journal of ['{"ready":true}', "{torn"]) {
    writeFileSync(journalPath, journal);
    assertFenced(() => new StateDb(db.dbPath).close());
    assertFenced(() => db.acquireDaemonLock()());
    assert.equal(existsSync(path.join(dir, "ooda.lock")), false);
    assert.equal(StateDb.inspectDatabase(db.dbPath).validOodaSchema, true);
  }
  writeFileSync(journalPath, '{"ready":false}');
  new StateDb(db.dbPath).close();
});

test("daemon locks are decimal PID files, respect legacy owners, and recover torn writes", (t) => {
  const { db, dir } = fixture(t);
  const lock = path.join(dir, "ooda.lock");
  const meta = lock + ".meta";
  const assertBusy = () => assert.throws(() => db.acquireDaemonLock(),
    (err) => err instanceof PidLockBusyError && err.pid === process.pid && err.lockPath === lock);
  fs.writeFileSync(lock, `${process.pid}\n`);
  assertBusy();
  assert.equal(fs.existsSync(meta), false);
  fs.writeFileSync(meta, JSON.stringify({ pid: process.pid + 1, startId: "different-process" }));
  assertBusy();
  fs.writeFileSync(meta, '{"pid":');
  assertBusy();
  for (const contents of ["", '{"pid":', "invalid"]) {
    fs.writeFileSync(lock, contents);
    const release = db.acquireDaemonLock();
    assert.equal(fs.readFileSync(lock, "utf8"), `${process.pid}\n`);
    assert.equal(Number(fs.readFileSync(lock)), process.pid);
    assert.equal(JSON.parse(fs.readFileSync(meta, "utf8")).pid, process.pid);
    assertBusy();
    release();
    assert.equal(fs.existsSync(lock), false);
    assert.equal(fs.existsSync(meta), false);
  }
});

test("Linux lock identity uses boot ID and field 22 after the final parenthesis", (t) => {
  const { db, dir } = fixture(t);
  const lock = path.join(dir, "ooda.lock");
  const platform = Object.getOwnPropertyDescriptor(process, "platform")!;
  Object.defineProperty(process, "platform", { ...platform, value: "linux" });
  let statAvailable = true;
  const read = fs.readFileSync;
  t.mock.method(fs, "readFileSync", (...args: unknown[]) => {
    if (args[0] === "/proc/sys/kernel/random/boot_id") return "fixture-boot\n";
    if (args[0] === `/proc/${process.pid}/stat`) {
      if (!statAvailable) throw Object.assign(new Error("proc unavailable"), { code: "ENOENT" });
      return `${process.pid} (odd ) name) S ${Array(18).fill(0).join(" ")} 123456 99`;
    }
    return Reflect.apply(read, fs, args);
  });
  try {
    fs.writeFileSync(lock, `${process.pid}\n`);
    fs.writeFileSync(lock + ".meta", JSON.stringify({ pid: process.pid, startId: "fixture-boot:old" }));
    statAvailable = false;
    assert.throws(() => db.acquireDaemonLock(), PidLockBusyError);
    statAvailable = true;
    const release = db.acquireDaemonLock();
    assert.deepEqual(JSON.parse(fs.readFileSync(lock + ".meta", "utf8")),
      { pid: process.pid, startId: "fixture-boot:123456" });
    assert.throws(() => db.acquireDaemonLock(), PidLockBusyError);
    release();
  } finally {
    Object.defineProperty(process, "platform", platform);
  }
});

test("failed lock publication leaves neither a partial PID nor its sidecar or temporary files", (t) => {
  const { db, dir } = fixture(t);
  const before = fs.readdirSync(dir).sort();
  const fsync = fs.fsyncSync;
  let writes = 0;
  const fault = t.mock.method(fs, "fsyncSync", (fd: number) => {
    if (++writes === 2) throw Object.assign(new Error("disk full"), { code: "ENOSPC" });
    return fsync(fd);
  });
  assert.throws(() => db.acquireDaemonLock(), { code: "ENOSPC" });
  assert.deepEqual(fs.readdirSync(dir).sort(), before);
  fault.mock.restore();
  db.acquireDaemonLock()();
});

test("opening a newer database refuses migration without changing its version or schema", (t) => {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-future-schema-"));
  const dbPath = path.join(dir, "ooda.db");
  const sqlite = new DatabaseSync(dbPath);
  t.after(() => { sqlite.close(); rmSync(dir, { recursive: true }); });
  const future = CURRENT_SCHEMA_VERSION + 1;
  sqlite.exec(`PRAGMA user_version = ${future}; CREATE TABLE future_data (value TEXT); INSERT INTO future_data VALUES ('keep');`);
  const inspected = StateDb.inspectDatabase(dbPath);
  assert.equal(inspected.schemaVersion, future);
  assert.equal(inspected.validOodaSchema, false);
  assert.match(inspected.error ?? "", /Unsupported OODA schema version/);
  assert.throws(() => new StateDb(dbPath), /schema version .* newer than supported version/);
  assert.throws(() => new StateDb(dbPath, undefined, { deferMigrate: true }), /schema version .* newer than supported version/);
  assert.equal(sqlite.prepare("PRAGMA user_version").get()?.user_version, future);
  assert.equal(sqlite.prepare("SELECT journal_mode FROM pragma_journal_mode").get()?.journal_mode, "delete");
  assert.equal(sqlite.prepare("SELECT value FROM future_data").get()?.value, "keep");
  assert.equal(sqlite.prepare("SELECT 1 FROM sqlite_schema WHERE name = 'sessions'").get(), undefined);
});

test("opening an old pilot database refuses migration without discarding it", (t) => {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-pilot-"));
  const dbPath = path.join(dir, "ooda.db");
  const sqlite = new DatabaseSync(dbPath);
  t.after(() => { sqlite.close(); rmSync(dir, { recursive: true }); });
  sqlite.exec("CREATE TABLE sessions (session_id TEXT PRIMARY KEY, conversation_key TEXT); INSERT INTO sessions VALUES ('old', 'keep');");
  assert.throws(() => new StateDb(dbPath), /legacy schema.*fresh stateDir/);
  assert.equal(sqlite.prepare("SELECT conversation_key FROM sessions WHERE session_id = 'old'").get()?.conversation_key, "keep");
  assert.equal(sqlite.prepare("SELECT 1 FROM sqlite_schema WHERE name = 'conversations'").get(), undefined);
});

test("an existing globally unique session key can be reused after archiving without losing its transcript", (t) => {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-session-migration-"));
  t.after(() => rmSync(dir, { recursive: true }));
  const dbPath = path.join(dir, "ooda.db");
  const legacy = new DatabaseSync(dbPath);
  try {
    legacy.exec(schema.replace("session_key TEXT NOT NULL", "session_key TEXT UNIQUE NOT NULL"));
    legacy.exec(`DROP TABLE ingress_dispatches;
      DROP INDEX IF EXISTS idx_sessions_active_key;
      INSERT INTO conversations (conversation_id, medium, chat_type, created_at, updated_at)
        VALUES ('legacy-conversation', 'example-chat', 'channel', 0, 0);
      INSERT INTO sessions (session_id, session_key, conversation_id, lane, created_at, updated_at)
        VALUES ('legacy-session', 'chat', 'legacy-conversation', 'user', 0, 0);
      INSERT INTO events (event_id, session_id, seq, kind, role, trust_tier, payload_json, visibility_json, searchable_text, occurred_at, observed_at)
        VALUES ('legacy-event', 'legacy-session', 1, 'user', 'user', 'external_untrusted', '{"text":"keep me"}', '{}', 'keep me', 0, 0);
      INSERT INTO backend_handles VALUES ('legacy-session', 'pi', 'legacy-handle', 1, 0, 0);
      UPDATE sessions SET active_leaf_event_id = 'legacy-event', status = 'archived' WHERE session_id = 'legacy-session';`);
  } finally {
    legacy.close();
  }
  const db = new StateDb(dbPath);
  assert.equal(db.getSchemaVersion(), CURRENT_SCHEMA_VERSION);
  const reader = new OodaTranscriptReader(dbPath, "test-agent");
  t.after(() => { reader.close(); db.close(); });
  assert.equal(reader.getSessionByKey(ingress.sessionKey), null);
  const newer = db.commitIngress(ingress);
  assert.equal(reader.getSessionByKey(ingress.sessionKey)?.sessionId, newer.sessionId);
  assert.equal(reader.readActiveBranch("legacy-session")?.events[0].payload.text, "keep me");
  assert.equal(db.getBackendHandle("legacy-session", "pi"), null);
  assert.deepEqual(db.listPendingIngress("example-chat").map(({ eventId }) => eventId), [newer.eventId]);
});
