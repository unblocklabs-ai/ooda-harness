import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import type { DatabaseSync, StatementSync } from "node:sqlite";
import { zstdDecompressSync } from "node:zlib";
import { errorMessage } from "../core/errors.ts";
import { isPathInside } from "../core/paths.ts";
import type { Row } from "../store/records.ts";
import { obj, str, type Raw } from "./openclaw-config.ts";

export function agentDirectory(root: string, config?: Raw) {
  const agents = obj(config?.agents);
  const entries = Object.entries(obj(agents.entries)).map(([id, value]) => ({ ...obj(value), id }));
  const roster: Raw[] = entries.length ? entries : Array.isArray(agents.list) ? agents.list.map(obj) : [];
  const agent = roster.find(entry => entry.default === true) ?? roster[0];
  const id = (str(agent?.id) ?? str(agents.defaultAgentId) ?? "main").trim().toLowerCase();
  if (!/^[\w-]+$/.test(id)) throw new Error("Invalid OpenClaw agent ID");
  return path.join(root, "agents", id);
}

function parse(value: unknown) {
  if (typeof value !== "string") throw new Error("Missing transcript JSON");
  try { return obj(JSON.parse(value)); }
  catch { throw new Error("Invalid transcript JSON"); } // SyntaxError can quote the message.
}

function decode(bytes: unknown) {
  if (!(bytes instanceof Uint8Array)) throw new Error("Missing compressed transcript data");
  return new TextDecoder("utf-8", { fatal: true }).decode(zstdDecompressSync(bytes));
}

type Message = { role: "user" | "assistant"; text: string; senderId: string | null; senderName: string | null; isBot: boolean; occurredAt: number };
export type TranscriptWindow = { id: string; key: string; window: Row; conversation: Row; cold: boolean; messages: Message[] };

function timestamp(value: unknown) {
  if (typeof value !== "number" && typeof value !== "bigint" && !str(value)) throw new Error("Invalid transcript timestamp");
  const ms = typeof value === "string" && !Number.isFinite(Number(value)) ? Date.parse(value) : Number(value);
  if (!Number.isFinite(new Date(ms).getTime())) throw new Error("Invalid transcript timestamp");
  return ms;
}

// Run visibility changes in branch order. A human steer exposes only subsequent replies.
function branchMessages(rows: Iterable<Raw>) {
  const hiddenInputs = new Set<string>();
  const steeredRuns = new Set<string>();
  const messages: Message[] = [];
  for (const row of rows) {
    const event = parse(row.event_json ?? decode(row.event_zstd));
    if (event.type !== "message") continue;
    const message = obj(event.message);
    const meta = obj(message.__openclaw);
    const runId = str(meta.runId)?.trim();
    if (message.role === "user") {
      const provenance = obj(message.provenance);
      if (provenance.kind === "inter_session" && provenance.sourceRole === "subagent" && str(provenance.sourceTool)?.trim() === "sessions_send") {
        const key = message.idempotencyKey ?? meta.idempotencyKey;
        if (typeof key === "string" && !meta.steerTargetRunId) hiddenInputs.add(key);
        continue;
      }
      const steer = str(meta.steerTargetRunId) ?? runId;
      if (steer) steeredRuns.add(steer);
    } else if (runId && hiddenInputs.has(`${runId}:user`) && !steeredRuns.has(runId)) continue;
    const visible = visibleMessage(event, message, meta, row.created_at);
    if (visible) messages.push(visible);
  }
  return messages;
}

function visibleMessage(event: Raw, message: Raw, meta: Raw, createdAt: unknown): Message | undefined {
  const { role } = message;
  if (role !== "user" && role !== "assistant") return;
  if ([event, message, meta, obj(message.visibility)].some(item => item.display === false || item.isHidden || item.isSynthetic || item.deliveryMirror)
    || (message.provider === "openclaw" && ["delivery-mirror", "gateway-injected"].includes(String(message.model)))) return;
  if (role === "assistant" && message.channel === "analysis") return;
  const content = role === "assistant" && Object.hasOwn(message, "openclawDisplayContent")
    ? message.openclawDisplayContent : message.content;
  const text = (Array.isArray(content) ? content.map(obj)
    .filter(block => block.type === "text" && block.channel !== "analysis" && typeof block.text === "string")
    .map(block => block.text).join("\n") : str(content))?.trim();
  if (!text) return;
  const identity = obj(meta.senderIdentity ?? message.senderIdentity);
  const senderId = str(meta.senderId) ?? str(identity.id) ?? str(message.senderId) ?? null;
  const senderName = str(meta.senderName) ?? str(meta.senderUsername) ?? str(identity.name) ?? str(message.senderName) ?? str(message.senderUsername) ?? null;
  const isBot = role === "assistant" || identity.senderKind === "bot" || identity.type === "agent" || identity.type === "bot"
    || identity.isBot === true || meta.isBot === true || message.isBot === true;
  const occurredAt = timestamp(message.timestamp ?? createdAt ?? event.timestamp);
  return { role, text, senderId, senderName, isBot, occurredAt };
}

function checkProjection(index: Raw | undefined, frontier: unknown) {
  if (!index || index.needs_rebuild !== 0 || frontier == null || index.indexed_seq !== frontier) {
    throw new Error("Transcript projection missing, stale or needs rebuild");
  }
}

function* coldEvents(archive: Row, chunks: StatementSync | undefined, dir: string) {
  const events = new Map<number, Raw>();
  const active: { position: number; seq: number }[] = [];
  let index: Raw | undefined;
  let frontier = -Infinity;
  let eventOnly = true;
  const read = (part: Row) => {
    let bytes = part.archive_blob;
    if (archive.storage === "file") {
      const name = str(part.archive_name);
      if (!name || !/^[\w.-]+\.jsonl\.zst$/.test(name)) throw new Error("Invalid cold archive name");
      const file = path.join(dir, "sessions", "cold", name);
      if (!isPathInside(fs.realpathSync(dir), fs.realpathSync(file)) || !fs.lstatSync(file).isFile()) throw new Error("Unsafe cold archive path");
      bytes = fs.readFileSync(file);
    } else if (archive.storage !== "sqlite") throw new Error("Unknown cold archive storage");
    if (bytes instanceof Uint8Array && part.archive_sha256 && createHash("sha256").update(bytes).digest("hex") !== part.archive_sha256) {
      throw new Error("Cold archive checksum mismatch");
    }
    for (const line of decode(bytes).split("\n")) {
      if (!line.trim()) continue;
      const record = parse(line);
      const row = obj(record.row);
      if (record.kind === "header" && record.sessionId != null && record.sessionId !== archive.session_id) throw new Error("Cold archive session mismatch");
      if (record.kind === "event") {
        const seq = Number(row.seq);
        if (!Number.isSafeInteger(seq) || events.has(seq)) throw new Error("Invalid event sequence in cold archive");
        events.set(seq, row);
        frontier = Math.max(frontier, seq);
        continue;
      }
      if (record.kind !== "header") eventOnly = false;
      if (record.kind === "active") active.push({ position: Number(row.active_position), seq: Number(row.event_seq) });
      if (record.kind === "index") {
        if (index) throw new Error("Duplicate cold transcript index");
        index = row;
      }
    }
  };
  let chunked = false;
  for (const chunk of chunks?.iterate(archive.session_id) ?? []) {
    chunked = true;
    read(chunk);
  }
  if (!chunked) read(archive);
  if (!events.size || (archive.event_count != null && events.size !== archive.event_count)) throw new Error("Incomplete cold archive");
  if (index) {
    checkProjection(index, frontier);
    if (index.active_event_count !== active.length) throw new Error("Cold archive active event count mismatch");
  } else if (!eventOnly && !active.length) {
    throw new Error("Transcript projection missing, stale or needs rebuild");
  }
  // Only legacy event-only exports imply that every event is active.
  if (eventOnly) {
    for (const seq of [...events.keys()].sort((a, b) => a - b)) yield events.get(seq)!;
    return;
  }
  for (const [i, { position, seq }] of active.sort((a, b) => a.position - b.position).entries()) {
    const row = events.get(seq);
    if (!row || position !== i) throw new Error("Invalid active event in cold archive");
    events.delete(seq);
    yield row;
  }
}

/** Iterate one window at a time. Never hydrate cold rows back into the OpenClaw store. */
export function* transcriptWindows(db: DatabaseSync, dir: string): Generator<TranscriptWindow | { id: string; cold: boolean; reason: string }> {
  db.exec("BEGIN");
  const tables = new Set(db.prepare("SELECT name FROM sqlite_master WHERE type='table'").all().map(row => row.name));
  const primary = tables.has("conversations") ? db.prepare("SELECT * FROM conversations WHERE conversation_id=?") : undefined;
  const hasRole = db.prepare("PRAGMA table_info(session_conversations)").all().some(row => row.name === "role");
  const linked = primary && tables.has("session_conversations") ? db.prepare(`SELECT c.* FROM session_conversations sc
    JOIN conversations c USING(conversation_id) WHERE sc.session_id=?${hasRole ? " AND sc.role='primary'" : ""}
    ORDER BY c.conversation_id LIMIT 1`) : undefined;
  const cold = tables.has("session_transcript_cold_archives") ? db.prepare("SELECT * FROM session_transcript_cold_archives WHERE session_id=?") : undefined;
  const chunks = tables.has("session_transcript_cold_archive_chunks")
    ? db.prepare("SELECT * FROM session_transcript_cold_archive_chunks WHERE session_id=? ORDER BY chunk_index") : undefined;
  const compressed = db.prepare("PRAGMA table_info(transcript_events)").all().some(row => row.name === "event_zstd");
  const hot = tables.has("session_transcript_active_events") ? db.prepare(`SELECT e.created_at, e.event_json${compressed ? ", e.event_zstd" : ""} FROM session_transcript_active_events a
    LEFT JOIN transcript_events e ON e.session_id=a.session_id AND e.seq=a.event_seq WHERE a.session_id=? ORDER BY a.active_position`) : undefined;
  const projection = hot && tables.has("session_transcript_index_state") ? db.prepare(`SELECT
    (SELECT MAX(seq) FROM transcript_events WHERE session_id=?) AS frontier,
    i.session_id AS has_index, i.indexed_seq, i.needs_rebuild
    FROM (SELECT 1) LEFT JOIN session_transcript_index_state i ON i.session_id=?`) : undefined;
  if (!hot && (!cold || tables.has("transcript_events"))) throw new Error("Missing OpenClaw transcript tables");
  const windows = db.prepare("SELECT * FROM session_windows ORDER BY session_id");
  // An out-of-range timestamp must reach window validation instead of throwing from the outer iterator.
  windows.setReadBigInts(true);
  for (const window of windows.iterate()) {
    const id = str(window.session_id) ?? "";
    let archive: Row | undefined;
    try {
      archive = cold?.get(id);
      const key = str(window.session_key);
      if (!id || !key) throw new Error("Invalid OpenClaw session window");
      if (window.created_at != null) window.created_at = timestamp(window.created_at);
      if (window.updated_at != null) window.updated_at = timestamp(window.updated_at);
      const conversation = primary?.get(window.primary_conversation_id ?? null) ?? linked?.get(id) ?? {};
      if (!archive && projection) {
        const state = projection.get(id, id);
        if (state?.frontier != null) checkProjection(state.has_index != null ? state : undefined, state.frontier);
      }
      const messages = branchMessages(archive ? coldEvents(archive, chunks, dir) : hot?.iterate(id) ?? []);
      yield { id, key, window, conversation, cold: !!archive, messages };
    } catch (error) {
      if (error instanceof Error && "code" in error && error.code === "ERR_SQLITE_ERROR") throw error;
      yield { id: id || "(missing session ID)", cold: !!archive, reason: errorMessage(error) };
    }
  }
}
