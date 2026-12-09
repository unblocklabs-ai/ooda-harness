import { DatabaseSync } from "node:sqlite";
import fs from "node:fs";
import { pathToFileURL } from "node:url";
import type { SQLOutputValue } from "node:sqlite";
import type { CanonicalEvent, ConversationRecord, SessionRecord, TurnLane } from "@unblocklabs/ooda-sdk";

export type Row = Record<string, SQLOutputValue>;

export const sqlLimit = (n = 0): number => n > 0 ? n : -1;

export function receiptIdentitySql(column: string): string {
  return `COALESCE(json_extract(${column}, '$.externalId'), json_extract(${column}, '$.messageId'))`;
}

// Sequence is an append cursor; parent links define the selected history.
export const ACTIVE_BRANCH_CTE = `WITH RECURSIVE branch(event_id, parent_event_id, seq, depth) AS (
  SELECT event_id, parent_event_id, seq, 0 FROM events WHERE session_id = ? AND event_id = ?
  UNION ALL
  SELECT e.event_id, e.parent_event_id, e.seq, b.depth + 1
    FROM branch b JOIN events e ON e.event_id = b.parent_event_id
    WHERE e.seq < b.seq AND e.seq >= ?
)`;
export const ACTIVE_BRANCH = `${ACTIVE_BRANCH_CTE} SELECT e.* FROM branch b JOIN events e USING (event_id)`;
export const VISIBLE = `
  AND coalesce(json_extract(e.visibility_json, '$.isHidden'), 0) = 0
  AND coalesce(json_extract(e.visibility_json, '$.isSynthetic'), 0) = 0
  AND coalesce(json_extract(e.visibility_json, '$.deliveryMirror'), 0) = 0`;

export function textOrNull(value: SQLOutputValue | undefined): string | null {
  return value == null ? null : String(value);
}

export function numberOrNull(value: SQLOutputValue | undefined): number | null {
  return value == null ? null : Number(value);
}

/** Lenient JSON column read: a non-text value or malformed JSON reads as null. */
export function parseJsonOrNull(value: SQLOutputValue | undefined): unknown {
  if (typeof value !== "string") return null;
  try { return JSON.parse(value); }
  catch (error) { if (error instanceof SyntaxError) return null; throw error; }
}

export function openReadOnly(dbPath: string): DatabaseSync {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try {
    db.exec("PRAGMA query_only = ON; PRAGMA busy_timeout = 5000;");
    return db;
  } catch (error) {
    db.close();
    throw error;
  }
}

/** Avoid creating WAL sidecars on a stopped, checkpointed database. */
export function inspectReadOnly<T>(dbPath: string, inspect: (db: DatabaseSync) => T): T {
  if (!fs.existsSync(`${dbPath}-wal`)) {
    const db = new DatabaseSync(`${pathToFileURL(dbPath).href}?immutable=1`, { readOnly: true });
    try {
      const result = inspect(db);
      if (!fs.existsSync(`${dbPath}-wal`)) return result;
    } finally { db.close(); }
  }
  // A live WAL must be read with normal SQLite locking. Don't create a
  // shared-memory index for an orphaned WAL during a read-only inspection.
  if (!fs.existsSync(`${dbPath}-shm`)) throw new Error(`WAL needs SQLite recovery before inspection: ${dbPath}`);
  const db = openReadOnly(dbPath);
  try { return inspect(db); }
  finally { db.close(); }
}

export function mapSession(row: Row): SessionRecord {
  return {
    sessionId: String(row.session_id),
    sessionKey: String(row.session_key),
    conversationId: String(row.conversation_id),
    lane: row.lane as TurnLane,
    parentSessionId: textOrNull(row.parent_session_id),
    activeLeafEventId: textOrNull(row.active_leaf_event_id),
    rewriteGeneration: String(row.rewrite_generation),
    status: row.status as SessionRecord["status"],
    title: textOrNull(row.title),
    createdAt: Number(row.created_at),
    updatedAt: Number(row.updated_at),
  };
}

export function mapConversation(row: Row): ConversationRecord {
  return {
    conversationId: String(row.conversation_id),
    medium: String(row.medium),
    accountId: textOrNull(row.account_id),
    chatType: row.chat_type as ConversationRecord["chatType"],
    nativeChannelId: textOrNull(row.native_channel_id),
    nativePeerId: textOrNull(row.native_peer_id),
    threadId: textOrNull(row.thread_id),
    label: textOrNull(row.label),
    createdAt: Number(row.created_at),
    updatedAt: Number(row.updated_at),
  };
}

export function mapEvent(row: Row): CanonicalEvent {
  return {
    eventId: String(row.event_id),
    sessionId: String(row.session_id),
    seq: Number(row.seq),
    parentEventId: textOrNull(row.parent_event_id),
    runId: textOrNull(row.run_id),
    kind: row.kind as CanonicalEvent["kind"],
    role: row.role as CanonicalEvent["role"],
    senderId: textOrNull(row.sender_id),
    senderName: textOrNull(row.sender_name),
    trustTier: row.trust_tier as CanonicalEvent["trustTier"],
    visibility: JSON.parse(String(row.visibility_json)) as CanonicalEvent["visibility"],
    payload: JSON.parse(String(row.payload_json)) as CanonicalEvent["payload"],
    occurredAt: Number(row.occurred_at),
    observedAt: Number(row.observed_at),
    idempotencyKey: textOrNull(row.idempotency_key),
  };
}

export function getSessionById(db: DatabaseSync, sessionId: string): SessionRecord | null {
  const row = db.prepare("SELECT * FROM sessions WHERE session_id = ?").get(sessionId);
  return row ? mapSession(row) : null;
}

export function getSessionByKey(db: DatabaseSync, sessionKey: string): SessionRecord | null {
  const row = db.prepare("SELECT * FROM sessions WHERE session_key = ? AND status != 'archived'").get(sessionKey);
  return row ? mapSession(row) : null;
}

export function getConversation(db: DatabaseSync, conversationId: string): ConversationRecord | null {
  const row = db.prepare("SELECT * FROM conversations WHERE conversation_id = ?").get(conversationId);
  return row ? mapConversation(row) : null;
}

export function listSessions(db: DatabaseSync, opts: { limit?: number; lane?: TurnLane; medium?: string }): SessionRecord[] {
  return db.prepare(`SELECT s.* FROM sessions s JOIN conversations c USING (conversation_id)
    WHERE (?1 IS NULL OR s.lane = ?1) AND (?2 IS NULL OR c.medium = ?2)
    ORDER BY s.updated_at DESC, s.session_id LIMIT ?3`)
    .all({ "?1": opts.lane ?? null, "?2": opts.medium ?? null, "?3": sqlLimit(opts.limit) }).map(mapSession);
}
