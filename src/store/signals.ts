import { createHash, randomUUID } from "node:crypto";
import type { DatabaseSync, SQLInputValue } from "node:sqlite";
import {
  canonicalJson, isRecord,
  type SignalAudience, type SignalDisposition, type SignalInput, type SignalMatch, type SignalRecord, type WorldStateRecord,
} from "@unblocklabs/ooda-sdk";
import { numberOrNull, sqlLimit, textOrNull, type Row } from "./records.ts";

// Durable Observe state: the cursored signal log, consumer cursors, Typed Watches, the delta(Env) world model, and
// sensor schedules. Plain functions over one connection; StateDb wraps writes in IMMEDIATE transactions.

export class SignalInputError extends Error {}

const AUDIENCE_SCOPES = new Set(["owner", "principal", "conversation", "channel", "public"]);
const AUDIENCE_FIELDS = ["principalId", "conversationId", "medium", "accountId", "channelId", "threadId"] as const;
const POINTER_FIELDS = ["medium", "channelId", "threadId", "messageId", "url", "ref"] as const;
const GATES = new Set(["auto", "skip", "force"]);
const OWNER: SignalAudience = { scope: "owner" };

const parse = (value: unknown) => typeof value === "string" ? JSON.parse(value) as unknown : null;
const text = (value: unknown) => typeof value === "string" && value.trim() ? value : undefined;

/** Keep only known, non-empty string fields (SQL-built audiences carry JSON nulls). */
function pick<K extends string>(value: unknown, fields: readonly K[]): Partial<Record<K, string>> {
  const out: Partial<Record<K, string>> = {};
  if (isRecord(value)) for (const field of fields) if (text(value[field])) out[field] = value[field] as string;
  return out;
}

function normalizeAudience(value: unknown): SignalAudience {
  if (value === undefined || value === null) return OWNER;
  if (!isRecord(value) || typeof value.scope !== "string" || !AUDIENCE_SCOPES.has(value.scope)) {
    throw new SignalInputError("audience.scope must be owner, principal, conversation, channel, or public");
  }
  return { scope: value.scope as SignalAudience["scope"], ...pick(value, AUDIENCE_FIELDS) };
}

function readAudience(value: unknown): SignalAudience {
  try { return normalizeAudience(parse(value)); } catch { return OWNER; } // unreadable = owner-only (fail closed)
}

function mapSignal(row: Row): SignalRecord {
  const pointer = parse(row.pointer_json);
  return {
    seq: Number(row.seq), signalId: String(row.signal_id), source: String(row.source), kind: String(row.kind),
    key: textOrNull(row.key), dedupeKey: textOrNull(row.dedupe_key), actor: textOrNull(row.actor),
    ts: Number(row.ts), createdAt: Number(row.created_at), audience: readAudience(row.audience_json),
    payload: (parse(row.payload_json) ?? {}) as Record<string, unknown>,
    pointer: isRecord(pointer) ? pick(pointer, POINTER_FIELDS) : null, summary: textOrNull(row.summary),
    gate: row.gate as SignalRecord["gate"], selfCaused: Number(row.self_caused) === 1,
    runId: textOrNull(row.run_id), sessionId: textOrNull(row.session_id),
    expiresAt: numberOrNull(row.expires_at),
    disposition: row.disposition as SignalDisposition,
    dispositionMeta: parse(row.disposition_meta_json) as Record<string, unknown> | null,
  };
}

export function payloadBytes(payload: unknown): number {
  return Buffer.byteLength(JSON.stringify(payload ?? {}), "utf8");
}

/** Validate and durably commit a signal; idempotent on `(source, dedupeKey)`. */
export function emitSignal(db: DatabaseSync, input: SignalInput, now: number, maxPayloadBytes: number) {
  if (!isRecord(input)) throw new SignalInputError("signal must be an object");
  const source = text(input.source)?.trim();
  const kind = text(input.kind)?.trim();
  if (!source || !kind) throw new SignalInputError("source and kind are required");
  const optional = (name: keyof SignalInput) => {
    const value = input[name];
    if (value !== undefined && value !== null && typeof value !== "string") throw new SignalInputError(`${name} must be a string`);
    return text(value) ?? null;
  };
  if (input.payload !== undefined && !isRecord(input.payload)) throw new SignalInputError("payload must be an object");
  if (input.pointer !== undefined && !isRecord(input.pointer)) throw new SignalInputError("pointer must be an object");
  const gate = input.gate ?? "auto";
  if (!GATES.has(gate)) throw new SignalInputError("gate must be auto, skip, or force");
  const ttlSec = input.ttlSec ?? 0;
  if (typeof ttlSec !== "number" || !Number.isFinite(ttlSec) || ttlSec < 0) throw new SignalInputError("ttlSec must be >= 0");
  const ts = input.ts ?? now;
  if (!Number.isSafeInteger(ts)) throw new SignalInputError("ts must be an integer epoch ms");
  let payloadJson: string;
  try { payloadJson = canonicalJson(input.payload ?? {}); }
  catch { throw new SignalInputError("payload must be JSON-serializable"); }
  if (maxPayloadBytes > 0 && Buffer.byteLength(payloadJson, "utf8") > maxPayloadBytes) {
    throw new SignalInputError(`payload exceeds signals.maxPayloadBytes (${maxPayloadBytes})`);
  }
  const dedupeKey = optional("dedupeKey");
  const pointer = input.pointer ? pick(input.pointer, POINTER_FIELDS) : null;
  const row = db.prepare(`INSERT INTO signals (signal_id, source, kind, key, dedupe_key, actor, ts, created_at, audience_json,
      payload_json, pointer_json, summary, gate, self_caused, run_id, session_id, expires_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (source, dedupe_key) DO NOTHING RETURNING *`).get(
    randomUUID(), source, kind, optional("key"), dedupeKey, optional("actor"), ts, now,
    JSON.stringify(normalizeAudience(input.audience)), payloadJson, pointer && Object.keys(pointer).length ? JSON.stringify(pointer) : null,
    optional("summary"), gate, input.selfCaused === true ? 1 : 0, optional("runId"), optional("sessionId"),
    ttlSec > 0 ? now + Math.round(ttlSec * 1000) : null);
  if (row) return { record: mapSignal(row), deduplicated: false };
  const existing = db.prepare("SELECT * FROM signals WHERE source = ? AND dedupe_key = ?").get(source, dedupeKey);
  if (!existing) throw new SignalInputError("signal conflict without an existing row");
  return { record: mapSignal(existing), deduplicated: true };
}

export function listSignalsSince(db: DatabaseSync, after: number, opts: { limit?: number; kinds?: readonly string[] } = {}) {
  const kinds = opts.kinds?.filter(Boolean) ?? [];
  return db.prepare(`SELECT * FROM signals WHERE seq > ?${kinds.length ? ` AND kind IN (${kinds.map(() => "?").join(", ")})` : ""}
    ORDER BY seq LIMIT ?`).all(after, ...kinds, sqlLimit(opts.limit)).map(mapSignal);
}

export function getSignal(db: DatabaseSync, seq: number): SignalRecord | null {
  const row = db.prepare("SELECT * FROM signals WHERE seq = ?").get(seq);
  return row ? mapSignal(row) : null;
}

export function latestSignalSeq(db: DatabaseSync): number {
  return Number(db.prepare("SELECT COALESCE(MAX(seq), 0) AS seq FROM signals").get()?.seq ?? 0);
}

/**
 * Situation Board surprises since `since`, newest first: escalated signals, and `expectation.resolved` signals that scored
 * `surprise >= minSurprise` (surprise = 1 - p(observed)). A broken expectation nobody scored counts; a scored slip must qualify.
 */
export function listSurpriseSignals(db: DatabaseSync, since: number, minSurprise = 0.5): SignalRecord[] {
  return db.prepare(`SELECT * FROM signals WHERE created_at >= ? AND (disposition = 'escalated' OR (kind = 'expectation.resolved'
    AND COALESCE(json_extract(payload_json, '$.surprise'),
      CASE WHEN json_extract(payload_json, '$.status') IN ('broken', 'wrong') THEN 1 END) >= ?))
    ORDER BY seq DESC`).all(since, minSurprise).map(mapSignal);
}

/** Set a signal's disposition, only while it is still `pending` (first decision wins). */
export function updateSignalDisposition(db: DatabaseSync, seq: number, disposition: SignalDisposition, meta?: Record<string, unknown>) {
  return db.prepare("UPDATE signals SET disposition = ?, disposition_meta_json = ? WHERE seq = ? AND disposition = 'pending'")
    .run(disposition, meta ? JSON.stringify(meta) : null, seq).changes === 1;
}

/** Retention: drop signals older than `retentionDays` (0 = keep forever) and signals past their TTL. */
export function pruneExpiredSignals(db: DatabaseSync, now: number, retentionDays: number): number {
  const cutoff = retentionDays > 0 ? now - retentionDays * 86_400_000 : -1;
  return Number(db.prepare("DELETE FROM signals WHERE created_at < ? OR expires_at <= ?").run(cutoff, now).changes);
}

export function getSignalCursor(db: DatabaseSync, consumer: string): number {
  return Number(db.prepare("SELECT seq FROM signal_cursors WHERE consumer = ?").get(consumer)?.seq ?? 0);
}

/** Monotonic: a cursor never moves backward. */
export function ackSignalCursor(db: DatabaseSync, consumer: string, seq: number, now: number): void {
  if (!text(consumer) || !Number.isSafeInteger(seq) || seq < 0) throw new SignalInputError("ack requires a consumer and seq >= 0");
  db.prepare(`INSERT INTO signal_cursors (consumer, seq, updated_at) VALUES (?, ?, ?)
    ON CONFLICT (consumer) DO UPDATE SET seq = MAX(seq, excluded.seq), updated_at = excluded.updated_at`).run(consumer, seq, now);
}

export function listSignalCursors(db: DatabaseSync): Record<string, number> {
  return Object.fromEntries(db.prepare("SELECT consumer, seq FROM signal_cursors").all().map((row) => [String(row.consumer), Number(row.seq)]));
}

export function countSignalsByDisposition(db: DatabaseSync): Record<string, number> {
  return Object.fromEntries(db.prepare("SELECT disposition, COUNT(*) AS n FROM signals GROUP BY disposition").all()
    .map((row) => [String(row.disposition), Number(row.n)]));
}

// --- Watches ---

export interface WatchRecord {
  watchId: string;
  objectiveId: string;
  status: "active" | "fired" | "cancelled" | "expired";
  spec: SignalMatch;
  whenState: Record<string, unknown> | null;
  sensorId: string | null;
  createdBy: string;
  createdAt: number;
  expiresAt: number | null;
  firedAt: number | null;
  firedSeq: number | null;
}

function mapWatch(row: Row): WatchRecord {
  return {
    watchId: String(row.watch_id), objectiveId: String(row.objective_id), status: row.status as WatchRecord["status"],
    spec: parse(row.spec_json) as SignalMatch, whenState: parse(row.when_state_json) as Record<string, unknown> | null,
    sensorId: textOrNull(row.sensor_id), createdBy: String(row.created_by), createdAt: Number(row.created_at),
    expiresAt: numberOrNull(row.expires_at), firedAt: numberOrNull(row.fired_at), firedSeq: numberOrNull(row.fired_seq),
  };
}

/** The single exact value of a string-or-array matcher, used as an index bucket (`null` = any). */
const exact = (value: unknown): string | null => typeof value === "string" && !value.endsWith("*") ? value
  : Array.isArray(value) && value.length === 1 ? exact(value[0]) : null;

export interface CreateWatchInput {
  objectiveId: string;
  spec: SignalMatch;
  whenState?: Record<string, unknown> & { key: string };
  sensorId?: string;
  createdBy: string;
  ttlSec?: number;
}

export function createWatch(db: DatabaseSync, input: CreateWatchInput, now: number, limits: { maxPerObjective: number; defaultTtlSec: number }) {
  if (limits.maxPerObjective > 0) {
    const active = Number(db.prepare("SELECT COUNT(*) AS n FROM watches WHERE objective_id = ? AND status = 'active'")
      .get(input.objectiveId)?.n ?? 0);
    if (active >= limits.maxPerObjective) throw new SignalInputError(`Objective already has ${active} active watches (watches.maxPerObjective)`);
  }
  const ttlSec = input.ttlSec ?? limits.defaultTtlSec;
  const row = db.prepare(`INSERT INTO watches (watch_id, objective_id, status, match_kind, match_key, state_key, spec_json,
      when_state_json, sensor_id, created_by, created_at, expires_at)
    VALUES (?, ?, 'active', ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING *`).get(
    `w_${randomUUID().replaceAll("-", "").slice(0, 16)}`, input.objectiveId, exact(input.spec.kind), exact(input.spec.key),
    input.whenState?.key ?? null, canonicalJson(input.spec), input.whenState ? canonicalJson(input.whenState) : null,
    input.sensorId ?? null, input.createdBy, now, ttlSec > 0 ? now + Math.round(ttlSec * 1000) : null);
  return mapWatch(row!);
}

/** Candidate watches for a signal via the (status, match_kind, match_key) index; `matchSignal` decides. */
export function listActiveWatchesForSignal(db: DatabaseSync, kind: string, key: string | null, now: number) {
  return db.prepare(`SELECT * FROM watches WHERE status = 'active' AND (match_kind IS NULL OR match_kind = ?)
    AND (match_key IS NULL OR match_key = ?) AND (expires_at IS NULL OR expires_at > ?) ORDER BY created_at, rowid`)
    .all(kind, key, now).map(mapWatch);
}

export function listWatches(db: DatabaseSync, filter: { objectiveId?: string; status?: WatchRecord["status"]; limit?: number } = {}) {
  return db.prepare(`SELECT * FROM watches WHERE (? IS NULL OR objective_id = ?) AND (? IS NULL OR status = ?)
    ORDER BY created_at DESC, rowid DESC LIMIT ?`).all(filter.objectiveId ?? null, filter.objectiveId ?? null,
    filter.status ?? null, filter.status ?? null, sqlLimit(filter.limit)).map(mapWatch);
}

export function getWatch(db: DatabaseSync, watchId: string): WatchRecord | null {
  const row = db.prepare("SELECT * FROM watches WHERE watch_id = ?").get(watchId);
  return row ? mapWatch(row) : null;
}

/** Cancel one active watch, or every active watch of an objective. */
export function cancelWatches(db: DatabaseSync, objectiveId: string, watchId?: string): WatchRecord[] {
  return db.prepare(`UPDATE watches SET status = 'cancelled' WHERE objective_id = ? AND status = 'active'
    AND (? IS NULL OR watch_id = ?) RETURNING *`).all(objectiveId, watchId ?? null, watchId ?? null).map(mapWatch);
}

export function hasExpiredWatches(db: DatabaseSync, now: number): boolean {
  return !!db.prepare("SELECT 1 FROM watches WHERE status = 'active' AND expires_at IS NOT NULL AND expires_at <= ? LIMIT 1").get(now);
}

export function expireWatches(db: DatabaseSync, now: number): number {
  return Number(db.prepare("UPDATE watches SET status = 'expired' WHERE status = 'active' AND expires_at <= ?").run(now).changes);
}

/** Atomic one-shot: only the first caller moves an active watch to `fired`. */
export function markWatchFired(db: DatabaseSync, watchId: string, seq: number | null, now: number): boolean {
  return db.prepare("UPDATE watches SET status = 'fired', fired_at = ?, fired_seq = ? WHERE watch_id = ? AND status = 'active'")
    .run(now, seq, watchId).changes === 1;
}

// --- World state ---

function mapWorldState(row: Row): WorldStateRecord {
  return {
    key: String(row.key), value: parse(row.value_json), stateHash: String(row.state_hash), status: row.status as WorldStateRecord["status"],
    unchangedCount: Number(row.unchanged_count), changedAt: Number(row.changed_at),
    lastSignalSeq: numberOrNull(row.last_signal_seq), audience: readAudience(row.audience_json),
    summary: textOrNull(row.summary), updatedAt: Number(row.updated_at),
  };
}

export interface WorldStateInput {
  key: string;
  value: unknown;
  status?: WorldStateRecord["status"];
  summary?: string | null;
  audience?: SignalAudience;
}

/** Hash-diff upsert: an identical canonical (value, status) only bumps `unchangedCount`. */
export function upsertWorldState(db: DatabaseSync, input: WorldStateInput, now: number) {
  const status = input.status ?? "unknown";
  const valueJson = canonicalJson(input.value ?? null);
  const hash = createHash("sha256").update(canonicalJson([valueJson, status])).digest("hex");
  const previous = getWorldState(db, input.key);
  const changed = previous?.stateHash !== hash;
  const row = db.prepare(`INSERT INTO world_state (key, value_json, state_hash, status, summary, audience_json, unchanged_count,
      changed_at, updated_at) VALUES (:key, :value, :hash, :status, :summary, :audience, 0, :now, :now)
    ON CONFLICT (key) DO UPDATE SET value_json = :value, state_hash = :hash, status = :status, summary = :summary,
      audience_json = :audience, updated_at = :now,
      unchanged_count = CASE WHEN state_hash = :hash THEN unchanged_count + 1 ELSE 0 END,
      changed_at = CASE WHEN state_hash = :hash THEN changed_at ELSE :now END
    RETURNING *`).get({ key: input.key, value: valueJson, hash, status, summary: input.summary ?? null,
    audience: JSON.stringify(normalizeAudience(input.audience)), now } as Record<string, SQLInputValue>);
  return { record: mapWorldState(row!), previous, changed };
}

export function linkWorldStateSignal(db: DatabaseSync, key: string, seq: number): void {
  db.prepare("UPDATE world_state SET last_signal_seq = ? WHERE key = ?").run(seq, key);
}

export function getWorldState(db: DatabaseSync, key: string): WorldStateRecord | null {
  const row = db.prepare("SELECT * FROM world_state WHERE key = ?").get(key);
  return row ? mapWorldState(row) : null;
}

export function listWorldState(db: DatabaseSync, opts: { prefix?: string; status?: WorldStateRecord["status"] } = {}) {
  return db.prepare(`SELECT * FROM world_state WHERE substr(key, 1, length(?)) = ? AND (? IS NULL OR status = ?) ORDER BY key`)
    .all(opts.prefix ?? "", opts.prefix ?? "", opts.status ?? null, opts.status ?? null).map(mapWorldState);
}

export function deleteWorldState(db: DatabaseSync, key: string): boolean {
  return Number(db.prepare("DELETE FROM world_state WHERE key = ?").run(key).changes) > 0;
}

// --- Sensor schedules ---

export interface SensorStateRecord {
  sensorId: string;
  key: string;
  origin: "builtin" | "plugin" | "watch";
  demand: "always" | "on_watch";
  spec: Record<string, unknown> | null;
  audience: SignalAudience;
  intervalSec: number;
  maxBackoffSec: number;
  timeoutMs: number;
  unchangedTicks: number;
  nextProbeAt: number;
  lastProbeAt: number | null;
  lastError: string | null;
}

function mapSensor(row: Row): SensorStateRecord {
  return {
    sensorId: String(row.sensor_id), key: String(row.key), origin: row.origin as SensorStateRecord["origin"],
    demand: row.demand as SensorStateRecord["demand"], spec: parse(row.spec_json) as Record<string, unknown> | null,
    audience: readAudience(row.audience_json), intervalSec: Number(row.interval_sec), maxBackoffSec: Number(row.max_backoff_sec),
    timeoutMs: Number(row.timeout_ms), unchangedTicks: Number(row.unchanged_ticks), nextProbeAt: Number(row.next_probe_at),
    lastProbeAt: numberOrNull(row.last_probe_at), lastError: textOrNull(row.last_error),
  };
}

export type SensorStateInput = Pick<SensorStateRecord, "sensorId" | "key" | "origin" | "demand" | "spec" | "audience"
  | "intervalSec" | "maxBackoffSec" | "timeoutMs">;

/** Register or refresh a sensor definition; its persisted schedule and backoff survive restarts. */
export function upsertSensorState(db: DatabaseSync, input: SensorStateInput, now: number): SensorStateRecord {
  return mapSensor(db.prepare(`INSERT INTO sensors (sensor_id, key, origin, demand, spec_json, audience_json, interval_sec,
      max_backoff_sec, timeout_ms, next_probe_at, updated_at) VALUES (:id, :key, :origin, :demand, :spec, :audience, :interval,
      :cap, :timeout, :now, :now)
    ON CONFLICT (sensor_id) DO UPDATE SET key = :key, origin = :origin, demand = :demand, spec_json = :spec,
      audience_json = :audience, interval_sec = :interval, max_backoff_sec = :cap, timeout_ms = :timeout, updated_at = :now
    RETURNING *`).get({ id: input.sensorId, key: input.key, origin: input.origin, demand: input.demand,
    spec: input.spec ? canonicalJson(input.spec) : null, audience: JSON.stringify(normalizeAudience(input.audience)),
    interval: input.intervalSec, cap: input.maxBackoffSec, timeout: input.timeoutMs, now })!);
}

/** An `on_watch` sensor exists only while an active watch references it (by sensor id, match key, or state key). */
const DEMANDED = `(s.demand = 'always' OR EXISTS (SELECT 1 FROM watches w WHERE w.status = 'active'
  AND (w.sensor_id = s.sensor_id OR w.match_key = s.key OR w.state_key = s.key)))`;

export function listSensors(db: DatabaseSync, opts: { activeOnly?: boolean } = {}): SensorStateRecord[] {
  return db.prepare(`SELECT * FROM sensors s ${opts.activeOnly ? `WHERE ${DEMANDED}` : ""} ORDER BY next_probe_at, sensor_id`)
    .all().map(mapSensor);
}

export function listDueSensors(db: DatabaseSync, now: number): SensorStateRecord[] {
  return db.prepare(`SELECT * FROM sensors s WHERE next_probe_at <= ? AND ${DEMANDED} ORDER BY next_probe_at, sensor_id`)
    .all(now).map(mapSensor);
}

/** Probe promptly once demand appears (a watch was armed on the key or sensor). */
export function touchSensors(db: DatabaseSync, keys: readonly string[], sensorIds: readonly string[], now: number): void {
  const update = db.prepare("UPDATE sensors SET next_probe_at = MIN(next_probe_at, ?), unchanged_ticks = 0 WHERE key = ? OR sensor_id = ?");
  for (const key of keys) update.run(now, key, null);
  for (const id of sensorIds) update.run(now, null, id);
}

/** Drop sensors no longer defined: unregistered builtin/plugin ids, and watch sensors with no active watch. */
export function deleteStaleSensors(db: DatabaseSync, registered: readonly string[]): number {
  const keep = JSON.stringify(registered);
  return Number(db.prepare(`DELETE FROM sensors WHERE (origin <> 'watch' AND sensor_id NOT IN (SELECT value FROM json_each(?)))
    OR (origin = 'watch' AND NOT EXISTS (SELECT 1 FROM watches w WHERE w.status = 'active' AND w.sensor_id = sensors.sensor_id))`)
    .run(keep).changes);
}

/** x2 backoff while unchanged (capped by `maxBackoffSec`; 0 = uncapped), snapping back to the interval on change. */
export function sensorDelayMs(intervalSec: number, maxBackoffSec: number, unchangedTicks: number): number {
  const delay = intervalSec * 1000 * 2 ** Math.min(unchangedTicks, 1023);
  const capped = maxBackoffSec > 0 ? Math.min(delay, Math.max(maxBackoffSec, intervalSec) * 1000) : delay;
  return Math.min(capped, 8_640_000_000_000_000);
}

export function recordSensorProbe(db: DatabaseSync, sensorId: string, outcome: { changed: boolean | null; error?: string | null }, now: number) {
  const current = db.prepare("SELECT * FROM sensors WHERE sensor_id = ?").get(sensorId);
  if (!current) return null;
  const sensor = mapSensor(current);
  // A skipped tick (`changed: null`) or an error keeps the backoff step; a change resets it.
  const ticks = outcome.changed === true ? 0
    : outcome.changed === false && outcome.error == null ? sensor.unchangedTicks + 1 : sensor.unchangedTicks;
  const next = Math.min(now + sensorDelayMs(sensor.intervalSec, sensor.maxBackoffSec, ticks), 8_640_000_000_000_000);
  return mapSensor(db.prepare(`UPDATE sensors SET unchanged_ticks = ?, next_probe_at = ?, last_probe_at = ?, last_error = ?, updated_at = ?
    WHERE sensor_id = ? RETURNING *`).get(ticks, next, now, outcome.error ?? null, now, sensorId)!);
}
