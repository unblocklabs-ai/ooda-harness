import type { DatabaseSync, SQLInputValue } from "node:sqlite";
import type { MediumDeliveryTarget } from "@unblocklabs/ooda-sdk";
import { numberOrNull, parseJsonOrNull, sqlLimit, textOrNull, type Row } from "./records.ts";
import type { TurnRetryConfig } from "../types.ts";
import type { pendingDeliveryStates, turnRecoveryStates } from "./schema.ts";

// Durable resilience state. Every writer here assumes the caller holds a write transaction (StateDb.write).
// v0.0.22 tables this binary no longer writes (turn_attempts, turn_effects, recovery_work, daemon_health) stay
// defined in schema.ts so older binaries and rollbacks keep opening the same database.

function requireNonnegative(value: number, field: string): number {
  if (!(Number.isFinite(value) && value >= 0)) throw new Error(`${field} must be a non-negative number`);
  return value;
}
/** Optional `states` / `sessionId` list filters as a WHERE clause and its bound args. */
function stateSessionFilter(opts: { states?: readonly string[]; sessionId?: string }): { where: string; args: SQLInputValue[] } {
  const where: string[] = [];
  const args: SQLInputValue[] = [];
  if (opts.states) { where.push("state IN (SELECT value FROM json_each(?))"); args.push(JSON.stringify(opts.states)); }
  if (opts.sessionId !== undefined) { where.push("session_id = ?"); args.push(opts.sessionId); }
  return { where: where.length ? `WHERE ${where.join(" AND ")}` : "", args };
}
/** Clamp to a safe epoch-millisecond timestamp; Infinity means "never" and saturates. */
const safeTime = (value: number): number => Math.min(Math.round(value), Number.MAX_SAFE_INTEGER);

// ---------------------------------------------------------------------------
// Route health: a cooldown is a routing preference (skip while a backup exists), never a gate.
// ---------------------------------------------------------------------------

export interface RouteHealthRecord {
  scopeKey: string;
  reason: string | null;
  failureCount: number;
  firstFailureAt: number | null;
  lastFailureAt: number | null;
  lastSuccessAt: number | null;
  notBefore: number | null;
  updatedAt: number;
}

export type RouteFailureInput = {
  scopeKey: string;
  reason: string;
  now: number;
  /** Provider Retry-After hint: a floor on the cooldown, clamped to `maxSec` when that is > 0. */
  retryAfterMs?: number | null;
  /** First cooldown step; 0 disables our own cooldown. */
  baseSec: number;
  /** Exponential cap and Retry-After clamp; 0 = uncapped. */
  maxSec: number;
};

function mapRouteHealth(row: Row): RouteHealthRecord {
  return {
    scopeKey: String(row.scope_key), reason: textOrNull(row.reason), failureCount: Number(row.failure_count),
    firstFailureAt: numberOrNull(row.first_failure_at), lastFailureAt: numberOrNull(row.last_failure_at),
    lastSuccessAt: numberOrNull(row.last_success_at), notBefore: numberOrNull(row.not_before), updatedAt: Number(row.updated_at),
  };
}

/** Exponential cooldown in ms for the Nth consecutive failure (1-based). */
export function routeCooldownMs(failureCount: number, baseSec: number, maxSec: number): number {
  requireNonnegative(baseSec, "cooldownBaseSec");
  requireNonnegative(maxSec, "cooldownMaxSec");
  if (baseSec === 0 || failureCount < 1) return 0;
  let ms = baseSec * 1000 * 2 ** Math.min(failureCount - 1, 1023);
  if (maxSec > 0) ms = Math.min(ms, maxSec * 1000);
  return Math.min(ms, Number.MAX_SAFE_INTEGER);
}

/** A provider Retry-After in ms, clamped to `maxSec` when that is > 0 (0 = unlimited). Invalid hints are 0. */
export function clampRetryAfterMs(retryAfterMs: number | null | undefined, maxSec: number): number {
  requireNonnegative(maxSec, "cooldownMaxSec");
  if (retryAfterMs == null || !Number.isFinite(retryAfterMs) || retryAfterMs <= 0) return 0;
  return maxSec > 0 ? Math.min(retryAfterMs, maxSec * 1000) : retryAfterMs;
}

export function getRouteHealth(db: DatabaseSync, scopeKey: string): RouteHealthRecord | null {
  const row = db.prepare("SELECT * FROM route_health WHERE scope_key = ?").get(scopeKey);
  return row ? mapRouteHealth(row) : null;
}

export function listRouteHealth(db: DatabaseSync, opts: { unhealthyOnly?: boolean } = {}): RouteHealthRecord[] {
  return db.prepare(`SELECT * FROM route_health ${opts.unhealthyOnly ? "WHERE failure_count > 0" : ""} ORDER BY scope_key`)
    .all().map(mapRouteHealth);
}

/** One more consecutive failure: `not_before = now + max(backoff, clamped Retry-After)`. */
export function recordRouteFailure(db: DatabaseSync, input: RouteFailureInput): RouteHealthRecord {
  const { scopeKey, reason, now } = input;
  const failureCount = (getRouteHealth(db, scopeKey)?.failureCount ?? 0) + 1;
  const cooldownMs = Math.max(routeCooldownMs(failureCount, input.baseSec, input.maxSec), clampRetryAfterMs(input.retryAfterMs, input.maxSec));
  const row = db.prepare(`INSERT INTO route_health
      (scope_key, reason, failure_count, first_failure_at, last_failure_at, not_before, updated_at)
      VALUES (:scopeKey, :reason, :failureCount, :now, :now, :notBefore, :now)
    ON CONFLICT(scope_key) DO UPDATE SET reason = excluded.reason, failure_count = excluded.failure_count,
      first_failure_at = COALESCE(CASE WHEN route_health.failure_count > 0 THEN route_health.first_failure_at END, excluded.first_failure_at),
      last_failure_at = excluded.last_failure_at, not_before = excluded.not_before, updated_at = excluded.updated_at
    RETURNING *`).get({ scopeKey, reason, failureCount, now, notBefore: cooldownMs > 0 ? safeTime(now + cooldownMs) : null });
  return mapRouteHealth(row!);
}

/**
 * A route answered: reset it. A recovery (it had failures) also makes pending durable retries due now, so queued
 * turns resume immediately instead of sleeping out their backoff. `expedite` limits that to retries that can use
 * this route; others keep their own backoff (e.g. another route's Retry-After). Omitted: every pending retry.
 */
export function recordRouteSuccess(db: DatabaseSync, scopeKey: string, now: number,
  expedite?: (record: TurnRecoveryRecord) => boolean): { record: RouteHealthRecord; recovered: boolean } {
  const recovered = (getRouteHealth(db, scopeKey)?.failureCount ?? 0) > 0;
  const row = db.prepare(`INSERT INTO route_health (scope_key, failure_count, last_success_at, updated_at) VALUES (?, 0, ?, ?)
    ON CONFLICT(scope_key) DO UPDATE SET reason = NULL, failure_count = 0, first_failure_at = NULL, not_before = NULL,
      last_success_at = excluded.last_success_at, updated_at = excluded.updated_at
    RETURNING *`).get(scopeKey, now, now);
  if (recovered && !expedite) {
    db.prepare("UPDATE turn_recovery SET next_at = ?, updated_at = ? WHERE state = 'pending' AND next_at > ?").run(now, now, now);
  } else if (recovered) {
    const due = db.prepare("UPDATE turn_recovery SET next_at = ?, updated_at = ? WHERE event_id = ? AND state = 'pending' AND next_at > ?");
    for (const record of listTurnRecoveries(db, { states: ["pending"] })) {
      if ((record.nextAt ?? 0) > now && expedite!(record)) due.run(now, now, record.eventId, now);
    }
  }
  return { record: mapRouteHealth(row!), recovered };
}

// ---------------------------------------------------------------------------
// Turn recovery: a retry queue for effect-free human turns that exhausted every route on an outage.
// States written: pending → running → settled | exhausted | cancelled.
// ---------------------------------------------------------------------------

export type TurnRecoveryState = typeof turnRecoveryStates[number];

export interface TurnRecoveryRecord {
  eventId: string;
  sessionId: string;
  state: TurnRecoveryState;
  admission: unknown;
  round: number;
  reason: string | null;
  nextAt: number | null;
  createdAt: number;
  updatedAt: number;
  settledAt: number | null;
}

function mapTurnRecovery(row: Row): TurnRecoveryRecord {
  return {
    eventId: String(row.event_id), sessionId: String(row.session_id), state: String(row.state) as TurnRecoveryState,
    admission: parseJsonOrNull(row.admission_json), round: Number(row.round), reason: textOrNull(row.reason),
    nextAt: numberOrNull(row.next_at), createdAt: Number(row.created_at), updatedAt: Number(row.updated_at),
    settledAt: numberOrNull(row.settled_at),
  };
}

export type ScheduleTurnRecoveryInput = {
  eventId: string;
  sessionId: string;
  /** Written once with the first schedule; a reschedule keeps the original admission. */
  admission?: unknown;
  nextAt: number;
  reason?: string | null;
  now: number;
};

/** Queue (or requeue after a failed replay, one more round) a pending retry. Terminal rows are never revived. */
export function scheduleTurnRecovery(db: DatabaseSync, input: ScheduleTurnRecoveryInput): TurnRecoveryRecord | null {
  const row = db.prepare(`INSERT INTO turn_recovery (event_id, session_id, state, admission_json, round, reason, next_at, created_at, updated_at)
      VALUES (:eventId, :sessionId, 'pending', :admission, 0, :reason, :nextAt, :now, :now)
    ON CONFLICT(event_id) DO UPDATE SET state = 'pending', round = turn_recovery.round + 1, reason = excluded.reason,
      next_at = excluded.next_at, updated_at = excluded.updated_at
    WHERE turn_recovery.state IN ('pending', 'running')
    RETURNING *`).get({
    eventId: input.eventId, sessionId: input.sessionId, admission: input.admission === undefined ? null : JSON.stringify(input.admission),
    reason: input.reason ?? null, nextAt: safeTime(input.nextAt), now: input.now,
  });
  return row ? mapTurnRecovery(row) : null;
}

export function getTurnRecovery(db: DatabaseSync, eventId: string): TurnRecoveryRecord | null {
  const row = db.prepare("SELECT * FROM turn_recovery WHERE event_id = ?").get(eventId);
  return row ? mapTurnRecovery(row) : null;
}

export function listTurnRecoveries(db: DatabaseSync, opts: {
  states?: readonly TurnRecoveryState[]; sessionId?: string; limit?: number;
} = {}): TurnRecoveryRecord[] {
  const { where, args } = stateSessionFilter(opts);
  return db.prepare(`SELECT * FROM turn_recovery ${where}
    ORDER BY created_at, event_id LIMIT ?`).all(...args, sqlLimit(opts.limit)).map(mapTurnRecovery);
}

/** r is its session's oldest pending row and the session has no running row (one replay per session, in order). */
const claimableRecovery = `r.state = 'pending' AND r.next_at IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM turn_recovery o WHERE o.session_id = r.session_id AND o.state = 'running')
        AND NOT EXISTS (SELECT 1 FROM turn_recovery o WHERE o.session_id = r.session_id AND o.state = 'pending'
          AND (o.created_at < r.created_at OR (o.created_at = r.created_at AND o.event_id < r.event_id)))`;

/** When the next retry can actually be claimed (null when none can, so a blocked session never spins a timer). */
export function nextClaimableTurnRecoveryAt(db: DatabaseSync): number | null {
  const row = db.prepare(`SELECT MIN(r.next_at) AS at FROM turn_recovery r WHERE ${claimableRecovery}`).get();
  return numberOrNull(row?.at);
}

/** Claim every due pending retry (oldest first, one per session) as `running`. */
export function claimDueTurnRecovery(db: DatabaseSync, now: number, limit = 0): TurnRecoveryRecord[] {
  return db.prepare(`UPDATE turn_recovery SET state = 'running', next_at = NULL, updated_at = ?
    WHERE event_id IN (SELECT r.event_id FROM turn_recovery r WHERE ${claimableRecovery} AND r.next_at <= ?
      ORDER BY r.next_at, r.event_id LIMIT ?)
    RETURNING *`).all(now, now, sqlLimit(limit)).map(mapTurnRecovery)
    .sort((a, b) => a.createdAt - b.createdAt || a.eventId.localeCompare(b.eventId));
}

export function settleTurnRecovery(db: DatabaseSync, eventId: string, input: {
  state: Extract<TurnRecoveryState, "settled" | "exhausted" | "cancelled">; now: number; reason?: string | null;
}): boolean {
  return db.prepare(`UPDATE turn_recovery SET state = ?, reason = COALESCE(?, reason), next_at = NULL, settled_at = ?, updated_at = ?
    WHERE event_id = ? AND state IN ('pending', 'running')`)
    .run(input.state, input.reason ?? null, input.now, input.now, eventId).changes > 0;
}

/** Exhaust remaining orphan claims after triaging running retries with dispatched ingress. */
export function recoverTurnRecoveriesOnBoot(db: DatabaseSync, now: number): TurnRecoveryRecord[] {
  return db.prepare(`UPDATE turn_recovery SET state = 'exhausted', reason = 'daemon_restart', next_at = NULL, settled_at = ?, updated_at = ?
    WHERE state = 'running' RETURNING *`).all(now, now).map(mapTurnRecovery);
}

// ---------------------------------------------------------------------------
// Health incidents: zero-model coalesced outage episodes.
// ---------------------------------------------------------------------------

export interface HealthIncidentRecord {
  scopeKey: string;
  episode: number;
  component: string;
  state: "observing" | "open" | "closed";
  reason: string | null;
  failures: number;
  firstFailureAt: number | null;
  lastFailureAt: number | null;
  openedAt: number | null;
  closedAt: number | null;
  updatedAt: number;
}

function mapIncident(row: Row): HealthIncidentRecord {
  return {
    scopeKey: String(row.scope_key), episode: Number(row.episode), component: String(row.component),
    state: String(row.state) as HealthIncidentRecord["state"], reason: textOrNull(row.reason), failures: Number(row.failures),
    firstFailureAt: numberOrNull(row.first_failure_at), lastFailureAt: numberOrNull(row.last_failure_at),
    openedAt: numberOrNull(row.opened_at), closedAt: numberOrNull(row.closed_at), updatedAt: Number(row.updated_at),
  };
}

export type HealthObservationInput = {
  scopeKey: string;
  component: string;
  ok: boolean;
  reason?: string | null;
  /** Consecutive failures that open an incident; 0 disables the detector (recoveries still close open incidents). */
  failureThreshold: number;
  now: number;
};

export type HealthObservationResult = {
  opened?: HealthIncidentRecord;
  closed?: HealthIncidentRecord;
  incident: HealthIncidentRecord | null;
};

export function recordHealthObservation(db: DatabaseSync, input: HealthObservationInput): HealthObservationResult {
  const { scopeKey, now } = input;
  const threshold = Math.floor(requireNonnegative(input.failureThreshold, "failureThreshold"));
  const activeRow = db.prepare("SELECT * FROM health_incidents WHERE scope_key = ? AND state <> 'closed' ORDER BY episode DESC LIMIT 1")
    .get(scopeKey);
  const active = activeRow ? mapIncident(activeRow) : null;
  if (input.ok) {
    if (!active) return { incident: null };
    if (active.state === "observing") {
      // Sub-threshold flaps never alerted; forget them so the episode number is reused.
      db.prepare("DELETE FROM health_incidents WHERE scope_key = ? AND episode = ?").run(scopeKey, active.episode);
      return { incident: null };
    }
    const closed = mapIncident(db.prepare(`UPDATE health_incidents SET state = 'closed', closed_at = ?, updated_at = ?
      WHERE scope_key = ? AND episode = ? RETURNING *`).get(now, now, scopeKey, active.episode)!);
    return { closed, incident: closed };
  }
  if (threshold === 0) return { incident: active };
  if (!active) {
    const episode = Number(db.prepare("SELECT COALESCE(MAX(episode), 0) + 1 AS n FROM health_incidents WHERE scope_key = ?")
      .get(scopeKey)?.n);
    const state = threshold <= 1 ? "open" : "observing";
    const row = mapIncident(db.prepare(`INSERT INTO health_incidents
        (scope_key, episode, component, state, reason, failures, first_failure_at, last_failure_at, opened_at, updated_at)
        VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?) RETURNING *`)
      .get(scopeKey, episode, input.component, state, input.reason ?? null, now, now, state === "open" ? now : null, now)!);
    return state === "open" ? { opened: row, incident: row } : { incident: row };
  }
  const opens = active.state === "observing" && active.failures + 1 >= threshold;
  const row = mapIncident(db.prepare(`UPDATE health_incidents SET failures = failures + 1, last_failure_at = ?,
      reason = COALESCE(?, reason), component = ?, state = ?, opened_at = COALESCE(opened_at, ?), updated_at = ?
    WHERE scope_key = ? AND episode = ? RETURNING *`)
    .get(now, input.reason ?? null, input.component, opens ? "open" : active.state, opens ? now : null, now, scopeKey, active.episode)!);
  return opens ? { opened: row, incident: row } : { incident: row };
}

export function listHealthIncidents(
  db: DatabaseSync, opts: { openOnly?: boolean; activeOnly?: boolean; scopeKey?: string; limit?: number } = {},
): HealthIncidentRecord[] {
  const where: string[] = [];
  const args: SQLInputValue[] = [];
  if (opts.openOnly) where.push("state = 'open'");
  else if (opts.activeOnly) where.push("state <> 'closed'");
  if (opts.scopeKey !== undefined) { where.push("scope_key = ?"); args.push(opts.scopeKey); }
  return db.prepare(`SELECT * FROM health_incidents ${where.length ? `WHERE ${where.join(" AND ")}` : ""}
    ORDER BY updated_at DESC, scope_key, episode DESC LIMIT ?`).all(...args, sqlLimit(opts.limit)).map(mapIncident);
}

/** Drop `observing` episodes with no failure since `before`: old blips must not linger, nor count toward a new streak. */
export function pruneObservingIncidents(db: DatabaseSync, before: number): number {
  return Number(db.prepare("DELETE FROM health_incidents WHERE state = 'observing' AND COALESCE(last_failure_at, updated_at) < ?").run(before).changes);
}

/**
 * Operator close: end the active (observing/open) episode for `scopeKey`, or null when none is active. Closing one
 * also forgets the scope's route health, so it stops reading as degraded; with nothing active, nothing changes.
 */
export function closeHealthIncident(db: DatabaseSync, scopeKey: string, opts: { now: number; reason?: string | null }): HealthIncidentRecord | null {
  const row = db.prepare(`UPDATE health_incidents SET state = 'closed', closed_at = ?, updated_at = ?, reason = COALESCE(?, reason)
    WHERE scope_key = ? AND state IN ('observing', 'open') RETURNING *`).get(opts.now, opts.now, opts.reason ?? null, scopeKey);
  if (!row) return null;
  clearRouteHealth(db, scopeKey);
  return mapIncident(row);
}

/** Forget a scope's route health (failures and cooldown). */
export function clearRouteHealth(db: DatabaseSync, scopeKey: string): boolean {
  return db.prepare("DELETE FROM route_health WHERE scope_key = ?").run(scopeKey).changes > 0;
}

// ---------------------------------------------------------------------------
// Pending deliveries: one logical reply, retried as delivery only (never inference).
// ---------------------------------------------------------------------------

/** Exponential retry delay for the Nth retry (0-based round); `maxDelaySec = 0` is uncapped, Retry-After is a floor. */
export function turnRetryDelayMs(round: number, retry: Pick<TurnRetryConfig, "baseDelaySec" | "maxDelaySec">, retryAfterMs?: number): number {
  let ms = retry.baseDelaySec * 1000 * 2 ** Math.min(Math.max(0, round), 1023);
  if (retry.maxDelaySec > 0) ms = Math.min(ms, retry.maxDelaySec * 1000);
  if (retryAfterMs !== undefined && Number.isFinite(retryAfterMs) && retryAfterMs > ms) ms = retryAfterMs;
  return Math.min(Math.round(ms), Number.MAX_SAFE_INTEGER);
}

/** Transport retries must advance the clock even for fractional or unvalidated settings. */
export function transportRetryDelayMs(round: number, retry: Pick<TurnRetryConfig, "baseDelaySec" | "maxDelaySec">) {
  return Math.max(1, turnRetryDelayMs(round, retry));
}

export type DeliveryRoutes = { ready: ReadonlySet<string>; ownerMedium?: string; maxAgeMs?: number };
export const ownerDeliveryKinds = ["health_alert", "owner_notice"];
const ownerDeliverySql = "json_extract(payload_json, '$.kind') IN (SELECT value FROM json_each(?))";
const ownerKindsJson = JSON.stringify(ownerDeliveryKinds);

/** Avoid scanning verified conversations on every send or idle tick when no owner alert needs routing. */
export function hasPendingOwnerDelivery(db: DatabaseSync): boolean {
  return !!db.prepare(`SELECT 1 FROM pending_deliveries WHERE state = 'pending' AND ${ownerDeliverySql} LIMIT 1`).get(ownerKindsJson);
}

function readyFilter(routes?: DeliveryRoutes) {
  if (!routes) return { sql: "", args: [] };
  return {
    sql: `AND CASE WHEN ${ownerDeliverySql} THEN ? ELSE medium END IN (SELECT value FROM json_each(?))`,
    args: [ownerKindsJson, routes.ownerMedium ?? null, JSON.stringify([...routes.ready])],
  };
}

export type PendingDeliveryState = typeof pendingDeliveryStates[number];

export interface PendingDeliveryRecord {
  operationId: string;
  sessionId: string;
  runId: string | null;
  eventId: string | null;
  medium: string;
  target: MediumDeliveryTarget;
  payload: unknown;
  state: PendingDeliveryState;
  attempts: number;
  lastError: string | null;
  nextAt: number | null;
  mirrorConversationId: string | null;
  createdAt: number;
  updatedAt: number;
}

function mapPendingDelivery(row: Row): PendingDeliveryRecord {
  return {
    operationId: String(row.operation_id), sessionId: String(row.session_id), runId: textOrNull(row.run_id), eventId: textOrNull(row.event_id),
    medium: String(row.medium), target: parseJsonOrNull(row.target_json) as MediumDeliveryTarget, payload: parseJsonOrNull(row.payload_json),
    state: String(row.state) as PendingDeliveryState, attempts: Number(row.attempts), lastError: textOrNull(row.last_error),
    nextAt: numberOrNull(row.next_at), mirrorConversationId: textOrNull(row.mirror_conversation_id),
    createdAt: Number(row.created_at), updatedAt: Number(row.updated_at),
  };
}

export type EnqueuePendingDeliveryInput = {
  operationId: string;
  sessionId: string;
  runId?: string | null;
  eventId?: string | null;
  medium: string;
  target: MediumDeliveryTarget;
  payload: unknown;
  nextAt?: number;
  mirrorConversationId?: string | null;
  now: number;
};

/** Insert-if-absent: a replayed enqueue returns the existing plan unchanged. */
export function enqueuePendingDelivery(db: DatabaseSync, input: EnqueuePendingDeliveryInput, state: "pending" | "delivering" = "pending"): { delivery: PendingDeliveryRecord; created: boolean } {
  const inserted = db.prepare(`INSERT INTO pending_deliveries
      (operation_id, session_id, run_id, event_id, medium, target_json, payload_json, state, attempts, next_at, mirror_conversation_id, created_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(operation_id) DO NOTHING RETURNING *`)
    .get(input.operationId, input.sessionId, input.runId ?? null, input.eventId ?? null, input.medium, JSON.stringify(input.target),
      JSON.stringify(input.payload ?? null), state, Number(state === "delivering"), input.nextAt ?? input.now, input.mirrorConversationId ?? null, input.now, input.now);
  if (inserted) return { delivery: mapPendingDelivery(inserted), created: true };
  return { delivery: getPendingDelivery(db, input.operationId)!, created: false };
}

export function getPendingDelivery(db: DatabaseSync, operationId: string): PendingDeliveryRecord | null {
  const row = db.prepare("SELECT * FROM pending_deliveries WHERE operation_id = ?").get(operationId);
  return row ? mapPendingDelivery(row) : null;
}

/** Claim due deliveries (limit 0 = all) and count the attempt. */
export function claimDuePendingDeliveries(db: DatabaseSync, now: number, limit = 0, routes?: DeliveryRoutes): PendingDeliveryRecord[] {
  const { sql, args } = readyFilter(routes);
  return db.prepare(`UPDATE pending_deliveries SET state = 'delivering', attempts = attempts + 1, updated_at = ?
    WHERE operation_id IN (SELECT operation_id FROM pending_deliveries
      WHERE state = 'pending' AND (next_at IS NULL OR next_at <= ?) ${sql} ORDER BY next_at, created_at, operation_id LIMIT ?)
    RETURNING *`).all(now, now, ...args, sqlLimit(limit)).map(mapPendingDelivery)
    .sort((a, b) => (a.nextAt ?? 0) - (b.nextAt ?? 0) || a.createdAt - b.createdAt);
}

/**
 * Settle a claimed delivery. `pending` with nextAt reschedules a transport retry; delivered/failed/cancelled are final.
 */
export function settlePendingDelivery(db: DatabaseSync, operationId: string, status: Exclude<PendingDeliveryState, "delivering">,
  nextAt?: number | null, opts: { error?: string | null; now?: number } = {}): boolean {
  const now = opts.now ?? Date.now();
  return db.prepare(`UPDATE pending_deliveries SET state = ?, next_at = ?, last_error = COALESCE(?, last_error), updated_at = ?
    WHERE operation_id = ? AND state IN ('pending', 'delivering')`)
    .run(status, status === "pending" ? nextAt ?? now : null, opts.error?.slice(0, 500) ?? null, now, operationId).changes > 0;
}

export function listPendingDeliveries(db: DatabaseSync, opts: { states?: readonly PendingDeliveryState[]; sessionId?: string; limit?: number } = {}): PendingDeliveryRecord[] {
  const { where, args } = stateSessionFilter(opts);
  return db.prepare(`SELECT * FROM pending_deliveries ${where}
    ORDER BY created_at, operation_id LIMIT ?`).all(...args, sqlLimit(opts.limit)).map(mapPendingDelivery);
}

/** Count pending_deliveries rows matching `states` without reading or JSON-parsing target/payload blobs. */
export function countPendingDeliveries(db: DatabaseSync, states: readonly PendingDeliveryState[]): number {
  if (!states.length) return 0;
  return Number(db.prepare(`SELECT COUNT(*) AS count FROM pending_deliveries WHERE state IN (${states.map(() => "?").join(", ")})`)
    .get(...states)?.count ?? 0);
}

/** Wake for the earliest ready send or any expiry, including offline routes and deferred retries. */
export function nextPendingDeliveryAt(db: DatabaseSync, now: number, routes?: DeliveryRoutes): number | null {
  const { sql, args } = readyFilter(routes);
  const row = db.prepare(`SELECT MIN(COALESCE(next_at, ?)) FILTER (WHERE 1 ${sql}) AS next_at,
      MIN(created_at) AS oldest FROM pending_deliveries WHERE state = 'pending'`).get(now, ...args);
  const next = numberOrNull(row?.next_at);
  if (!routes?.maxAgeMs || row?.oldest == null) return next;
  return Math.min(next ?? Infinity, Number(row.oldest) + routes.maxAgeMs);
}

/**
 * Operator reconciliation of a delivery the worker will not finish on its own (`unknown` is never retried or
 * expired automatically). A `delivering` row belongs to the worker and is left alone.
 */
export function resolvePendingDelivery(db: DatabaseSync, operationId: string, resolution: "delivered" | "cancelled",
  opts: { note?: string | null; now: number }): PendingDeliveryRecord | null {
  // The operator tag is appended: the transport error that made the row ambiguous stays on record.
  const row = db.prepare(`UPDATE pending_deliveries SET state = ?1, next_at = NULL,
      last_error = CASE WHEN last_error IS NULL OR last_error = '' THEN ?2 ELSE last_error || ' | ' || ?2 END, updated_at = ?3
    WHERE operation_id = ?4 AND state IN ('unknown', 'failed', 'pending') RETURNING *`)
    .get(resolution, `operator:${resolution}${opts.note?.trim() ? `: ${opts.note.trim()}` : ""}`, opts.now, operationId);
  return row ? mapPendingDelivery(row) : null;
}

/** A delivery claimed by a dead daemon returns to the queue; outbound_intents dedupe guards a post that did land. */
export function recoverPendingDeliveriesOnBoot(db: DatabaseSync, now: number): number {
  return Number(db.prepare("UPDATE pending_deliveries SET state = 'pending', next_at = ?, updated_at = ? WHERE state = 'delivering'")
    .run(now, now).changes);
}

// ---------------------------------------------------------------------------
// Builtin schedules: deploy-stable cadence for harness-owned timers (e.g. builtin:heartbeat).
// ---------------------------------------------------------------------------

export interface BuiltinScheduleRecord {
  id: string;
  intervalMs: number;
  nextFireAt: number;
  lastClaimedAt: number | null;
  createdAt: number;
  updatedAt: number;
}

function mapSchedule(row: Row): BuiltinScheduleRecord {
  return {
    id: String(row.id), intervalMs: Number(row.interval_ms), nextFireAt: Number(row.next_fire_at),
    lastClaimedAt: numberOrNull(row.last_claimed_at), createdAt: Number(row.created_at), updatedAt: Number(row.updated_at),
  };
}

function requireInterval(intervalMs: number): number {
  if (!Number.isSafeInteger(intervalMs) || intervalMs <= 0) throw new Error("Builtin schedule interval must be a positive integer of milliseconds");
  return intervalMs;
}

export function getBuiltinSchedule(db: DatabaseSync, id: string): BuiltinScheduleRecord | null {
  const row = db.prepare("SELECT * FROM builtin_schedules WHERE id = ?").get(id);
  return row ? mapSchedule(row) : null;
}

/** Persist the schedule on first sight; an existing schedule keeps its clock across restarts and deploys. */
export function ensureBuiltinSchedule(db: DatabaseSync, id: string, intervalMs: number, now: number): BuiltinScheduleRecord {
  requireInterval(intervalMs);
  db.prepare(`INSERT INTO builtin_schedules (id, interval_ms, next_fire_at, created_at, updated_at) VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(id) DO NOTHING`).run(id, intervalMs, safeTime(now + intervalMs), now, now);
  return getBuiltinSchedule(db, id)!;
}

/**
 * If the schedule is due, claim exactly one run for all missed slots and advance next_fire_at to the first
 * future slot on the original cadence. Returns null when not due (creating the schedule if absent).
 */
export function claimOverdueBuiltinSchedule(db: DatabaseSync, id: string, intervalMs: number, now: number): {
  schedule: BuiltinScheduleRecord; missedSlots: number; firedAt: number;
} | null {
  requireInterval(intervalMs);
  const current = getBuiltinSchedule(db, id);
  if (!current) { ensureBuiltinSchedule(db, id, intervalMs, now); return null; }
  if (current.nextFireAt > now) return null;
  const missedSlots = Math.floor((now - current.nextFireAt) / intervalMs) + 1;
  const next = safeTime(current.nextFireAt + missedSlots * intervalMs);
  const row = db.prepare(`UPDATE builtin_schedules SET next_fire_at = ?, interval_ms = ?, last_claimed_at = ?, updated_at = ?
    WHERE id = ? AND next_fire_at = ? RETURNING *`).get(next, intervalMs, now, now, id, current.nextFireAt);
  return row ? { schedule: mapSchedule(row), missedSlots, firedAt: current.nextFireAt } : null;
}

/** Re-anchor a changed interval on the last claim (or the previous slot) so the new cadence applies immediately. */
export function updateBuiltinScheduleInterval(db: DatabaseSync, id: string, intervalMs: number, now: number): BuiltinScheduleRecord {
  requireInterval(intervalMs);
  const current = getBuiltinSchedule(db, id);
  if (!current) return ensureBuiltinSchedule(db, id, intervalMs, now);
  if (current.intervalMs === intervalMs) return current;
  const anchor = current.lastClaimedAt ?? current.nextFireAt - current.intervalMs;
  const row = db.prepare("UPDATE builtin_schedules SET interval_ms = ?, next_fire_at = ?, updated_at = ? WHERE id = ? RETURNING *")
    .get(intervalMs, safeTime(anchor + intervalMs), now, id);
  return mapSchedule(row!);
}
