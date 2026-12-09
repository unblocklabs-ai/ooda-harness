import { randomUUID } from "node:crypto";
import type { DatabaseSync, SQLInputValue } from "node:sqlite";
import type { MediumDeliveryTarget, TypedRunnerFailure } from "@unblocklabs/ooda-sdk";
import { sqlLimit, textOrNull, type Row } from "./records.ts";
import { objectiveActiveStatusSql, type pendingDeliveryStates, type turnAttemptStatuses, type turnEffectStates, type turnRecoveryStates } from "./schema.ts";

// Durable resilience state (v0.0.22). Every writer here assumes the caller holds a write transaction
// (StateDb.write → BEGIN IMMEDIATE), so read-then-write sequences are atomic across daemons and CLIs.

const nullableNumber = (value: Row[string] | undefined): number | null => value == null ? null : Number(value);
const json = (value: unknown): string | null => value === undefined || value === null ? null : JSON.stringify(value);
function parseJson(value: Row[string] | undefined): unknown {
  if (typeof value !== "string") return null;
  try { return JSON.parse(value); }
  catch (error) { if (error instanceof SyntaxError) return null; throw error; }
}
function requireNonnegative(value: number, field: string): number {
  if (!(Number.isFinite(value) && value >= 0)) throw new Error(`${field} must be a non-negative number`);
  return value;
}
/** Clamp to a safe epoch-millisecond timestamp; Infinity means "never" and saturates. */
const safeTime = (value: number): number => Math.min(Math.round(value), Number.MAX_SAFE_INTEGER);

// ---------------------------------------------------------------------------
// Route health: scoped circuit breaker with Retry-After floor and a single fenced half-open probe.
// ---------------------------------------------------------------------------

export interface RouteHealthRecord {
  scopeKey: string;
  reason: string | null;
  failureCount: number;
  firstFailureAt: number | null;
  lastFailureAt: number | null;
  lastSuccessAt: number | null;
  notBefore: number | null;
  probeToken: string | null;
  probeOwner: string | null;
  probeStartedAt: number | null;
  updatedAt: number;
}

export type RouteFailureInput = {
  scopeKey: string;
  reason: string;
  now: number;
  /**
   * Provider Retry-After hint; a lower bound on the cooldown even when our own backoff is off, but clamped to
   * `maxSec` when that is > 0 (a hostile or buggy header can never park a route indefinitely).
   */
  retryAfterMs?: number | null;
  /** First cooldown step; 0 disables our own cooldown. */
  baseSec: number;
  /** Exponential cap and Retry-After clamp; 0 = uncapped. */
  maxSec: number;
  /** The half-open probe this failure settles. Only its holder (or a stale probe) is cleared. */
  probeToken?: string | null;
  /** Probes older than this are stale and may be cleared by anyone (default DEFAULT_ROUTE_PROBE_TTL_MS). */
  probeTtlMs?: number;
};

export type RouteSuccessOptions = {
  /** The half-open probe this success settles; another session's live probe is never cleared. */
  probeToken?: string | null;
  /** When the succeeding attempt started: a failure recorded after it keeps its (later) cooldown. */
  attemptStartedAt?: number;
  /**
   * The breaker state observed before the attempt started (monotonic fence). Any failure recorded since (even in
   * the same millisecond as the attempt start) changes `failureCount`/`lastFailureAt`, so an older attempt's
   * success can never clear it.
   */
  observed?: RouteHealthSnapshot | null;
  probeTtlMs?: number;
};

/** The breaker fence captured before an attempt: compared, never written. */
export type RouteHealthSnapshot = { failureCount: number; lastFailureAt: number | null };

export function routeHealthSnapshot(record: Pick<RouteHealthRecord, "failureCount" | "lastFailureAt"> | null): RouteHealthSnapshot {
  return { failureCount: record?.failureCount ?? 0, lastFailureAt: record?.lastFailureAt ?? null };
}

export type RouteProbeResult =
  | { status: "healthy" }
  | { status: "acquired"; probeToken: string }
  | { status: "cooling"; notBefore: number }
  | { status: "busy"; probeOwner: string | null; probeStartedAt?: number | null };

/** A half-open probe that never settled (crashed turn, lost callback) is reclaimable after this long. */
export const DEFAULT_ROUTE_PROBE_TTL_MS = 15 * 60_000;

function mapRouteHealth(row: Row): RouteHealthRecord {
  return {
    scopeKey: String(row.scope_key), reason: textOrNull(row.reason), failureCount: Number(row.failure_count),
    firstFailureAt: nullableNumber(row.first_failure_at), lastFailureAt: nullableNumber(row.last_failure_at),
    lastSuccessAt: nullableNumber(row.last_success_at), notBefore: nullableNumber(row.not_before),
    probeToken: textOrNull(row.probe_token), probeOwner: textOrNull(row.probe_owner),
    probeStartedAt: nullableNumber(row.probe_started_at), updatedAt: Number(row.updated_at),
  };
}

/** Exponential cooldown in ms for the Nth consecutive failure (1-based). */
export function routeCooldownMs(failureCount: number, baseSec: number, maxSec: number): number {
  requireNonnegative(baseSec, "cooldownBaseSec");
  requireNonnegative(maxSec, "cooldownMaxSec");
  if (baseSec === 0 || failureCount < 1) return 0;
  // Saturate instead of overflowing; maxSec = 0 leaves the curve uncapped.
  const exponent = Math.min(failureCount - 1, 1023);
  let ms = baseSec * 1000 * 2 ** exponent;
  if (maxSec > 0) ms = Math.min(ms, maxSec * 1000);
  return Math.min(ms, Number.MAX_SAFE_INTEGER);
}

/** A provider Retry-After in ms, clamped to `maxSec` when that is > 0 (0 = unlimited). Invalid hints are 0. */
export function clampRetryAfterMs(retryAfterMs: number | null | undefined, maxSec: number): number {
  requireNonnegative(maxSec, "cooldownMaxSec");
  if (retryAfterMs == null || !Number.isFinite(retryAfterMs) || retryAfterMs <= 0) return 0;
  return maxSec > 0 ? Math.min(retryAfterMs, maxSec * 1000) : retryAfterMs;
}

/** Whether a held probe is past its TTL (it can never settle; anyone may reclaim it). */
export function isRouteProbeStale(record: Pick<RouteHealthRecord, "probeToken" | "probeStartedAt">, now: number,
  ttlMs = DEFAULT_ROUTE_PROBE_TTL_MS): boolean {
  return record.probeToken !== null && ttlMs > 0 && (record.probeStartedAt === null || record.probeStartedAt + ttlMs <= now);
}

export function getRouteHealth(db: DatabaseSync, scopeKey: string): RouteHealthRecord | null {
  const row = db.prepare("SELECT * FROM route_health WHERE scope_key = ?").get(scopeKey);
  return row ? mapRouteHealth(row) : null;
}

export function listRouteHealth(db: DatabaseSync, opts: { unhealthyOnly?: boolean } = {}): RouteHealthRecord[] {
  return db.prepare(`SELECT * FROM route_health ${opts.unhealthyOnly ? "WHERE failure_count > 0" : ""} ORDER BY scope_key`)
    .all().map(mapRouteHealth);
}

export function recordRouteFailure(db: DatabaseSync, input: RouteFailureInput): RouteHealthRecord {
  const { scopeKey, reason, now } = input;
  const previous = getRouteHealth(db, scopeKey);
  const failureCount = (previous?.failureCount ?? 0) + 1;
  const retryAfterMs = clampRetryAfterMs(input.retryAfterMs, input.maxSec);
  const cooldownMs = Math.max(routeCooldownMs(failureCount, input.baseSec, input.maxSec), retryAfterMs);
  let notBefore = cooldownMs > 0 ? safeTime(now + cooldownMs) : null;
  // Never shorten an outstanding (later) cooldown, e.g. a long Retry-After recorded by another session.
  if (previous?.notBefore != null && previous.notBefore > now && (notBefore === null || previous.notBefore > notBefore)) {
    notBefore = previous.notBefore;
  }
  // Only the probe's holder (or a stale probe) ends the half-open window: another session's failure must not
  // clear a live probe, or a second prober could start while the first is still running.
  const clearProbe = !previous || previous.probeToken === null
    || (input.probeToken != null && input.probeToken === previous.probeToken)
    || isRouteProbeStale(previous, now, input.probeTtlMs);
  const row = db.prepare(`INSERT INTO route_health
      (scope_key, reason, failure_count, first_failure_at, last_failure_at, not_before, updated_at)
      VALUES (:scopeKey, :reason, :failureCount, :now, :now, :notBefore, :now)
    ON CONFLICT(scope_key) DO UPDATE SET reason = excluded.reason, failure_count = excluded.failure_count,
      first_failure_at = COALESCE(CASE WHEN route_health.failure_count > 0 THEN route_health.first_failure_at END, excluded.first_failure_at),
      last_failure_at = excluded.last_failure_at, not_before = excluded.not_before,
      probe_token = CASE WHEN :clearProbe = 1 THEN NULL ELSE route_health.probe_token END,
      probe_owner = CASE WHEN :clearProbe = 1 THEN NULL ELSE route_health.probe_owner END,
      probe_started_at = CASE WHEN :clearProbe = 1 THEN NULL ELSE route_health.probe_started_at END,
      updated_at = excluded.updated_at
    RETURNING *`).get({ scopeKey, reason, failureCount, now, notBefore, clearProbe: Number(clearProbe) });
  return mapRouteHealth(row!);
}

/**
 * A route answered. Resets the breaker unless another session holds a live probe (only that probe settles the
 * half-open window) or a failure was recorded after this attempt started (its later cooldown stands). In both
 * cases this caller's own probe, if any, is released and `accepted` is false.
 *
 * A recovery (a cooling or probing route reset to healthy) also makes pending durable retries that were waiting
 * on this route due now (`woken`), so queued turns resume immediately instead of sleeping out their backoff.
 */
export function recordRouteSuccess(db: DatabaseSync, scopeKey: string, now: number, opts: RouteSuccessOptions = {}):
  { record: RouteHealthRecord; recovered: boolean; accepted: boolean; woken: number } {
  const previous = getRouteHealth(db, scopeKey);
  const ownProbe = opts.probeToken != null && previous?.probeToken === opts.probeToken;
  const foreignProbe = previous !== null && previous.probeToken !== null && !ownProbe
    && !isRouteProbeStale(previous, now, opts.probeTtlMs);
  const laterFailure = previous !== null && previous.failureCount > 0 && (
    (opts.attemptStartedAt !== undefined && previous.lastFailureAt !== null && previous.lastFailureAt > opts.attemptStartedAt)
    // Monotonic fence: any failure recorded since the snapshot moved the counter or the failure clock.
    || (opts.observed != null && (previous.failureCount !== opts.observed.failureCount
      || previous.lastFailureAt !== opts.observed.lastFailureAt)));
  if (previous && previous.failureCount > 0 && (foreignProbe || laterFailure)) {
    if (ownProbe) releaseRouteProbe(db, scopeKey, opts.probeToken!);
    db.prepare("UPDATE route_health SET last_success_at = ?, updated_at = ? WHERE scope_key = ?").run(now, now, scopeKey);
    return { record: getRouteHealth(db, scopeKey)!, recovered: false, accepted: false, woken: 0 };
  }
  const row = db.prepare(`INSERT INTO route_health (scope_key, failure_count, last_success_at, updated_at)
      VALUES (?, 0, ?, ?)
    ON CONFLICT(scope_key) DO UPDATE SET reason = NULL, failure_count = 0, first_failure_at = NULL, not_before = NULL,
      probe_token = NULL, probe_owner = NULL, probe_started_at = NULL,
      last_success_at = excluded.last_success_at, updated_at = excluded.updated_at
    RETURNING *`).get(scopeKey, now, now);
  const recovered = (previous?.failureCount ?? 0) > 0;
  return { record: mapRouteHealth(row!), recovered, accepted: true, woken: recovered ? wakeTurnRecoveriesForRoute(db, scopeKey, now) : 0 };
}

/**
 * A route recovered: pending durable retries that could run on it become due now. That is every pending row that
 * never got an attempt (every route was cooling when they failed), any row that attempted this route at all (a turn
 * that failed A then B wakes when A recovers), and any row whose frozen admission chain (`eligibleScopes`) contains
 * it. Rows already due, or whose routes are all unrelated to this one, keep their schedule.
 */
export function wakeTurnRecoveriesForRoute(db: DatabaseSync, scopeKey: string, now: number): number {
  return Number(db.prepare(`UPDATE turn_recovery SET next_at = :now, updated_at = :now
    WHERE state = 'pending' AND next_at IS NOT NULL AND next_at > :now AND (
      NOT EXISTS (SELECT 1 FROM turn_attempts a WHERE a.event_id = turn_recovery.event_id)
      OR EXISTS (SELECT 1 FROM turn_attempts a WHERE a.event_id = turn_recovery.event_id AND a.route_key = :scopeKey)
      OR (json_valid(admission_json) AND json_type(admission_json, '$.eligibleScopes') = 'array'
        AND EXISTS (SELECT 1 FROM json_each(admission_json, '$.eligibleScopes') j WHERE j.value = :scopeKey)))`)
    .run({ now, scopeKey }).changes);
}

/**
 * Once a route's cooldown expires exactly one caller may probe it; everyone else keeps routing around it
 * until the probe settles (recordRouteSuccess/recordRouteFailure) or is released. A probe older than
 * `probeTtlMs` can never settle and is taken over on lookup (not only at boot).
 */
export function tryAcquireRouteProbe(db: DatabaseSync, scopeKey: string, daemonId: string, now: number,
  probeTtlMs = DEFAULT_ROUTE_PROBE_TTL_MS): RouteProbeResult {
  const current = getRouteHealth(db, scopeKey);
  if (!current || current.failureCount === 0) return { status: "healthy" };
  if (current.notBefore !== null && current.notBefore > now) return { status: "cooling", notBefore: current.notBefore };
  const stale = isRouteProbeStale(current, now, probeTtlMs);
  if (current.probeToken !== null && !stale) {
    return { status: "busy", probeOwner: current.probeOwner, probeStartedAt: current.probeStartedAt };
  }
  const probeToken = randomUUID();
  const claimed = db.prepare(`UPDATE route_health SET probe_token = ?, probe_owner = ?, probe_started_at = ?, updated_at = ?
    WHERE scope_key = ? AND probe_token IS ? AND failure_count > 0 AND (not_before IS NULL OR not_before <= ?)`)
    .run(probeToken, daemonId, now, now, scopeKey, current.probeToken, now);
  return claimed.changes ? { status: "acquired", probeToken } : { status: "busy", probeOwner: null };
}

export function releaseRouteProbe(db: DatabaseSync, scopeKey: string, probeToken: string): boolean {
  return db.prepare(`UPDATE route_health SET probe_token = NULL, probe_owner = NULL, probe_started_at = NULL
    WHERE scope_key = ? AND probe_token = ?`).run(scopeKey, probeToken).changes > 0;
}

/** Probes held by a previous daemon incarnation (or past their TTL) can never settle; free them. */
export function reclaimStaleRouteProbes(db: DatabaseSync, activeDaemonId: string, now?: number,
  probeTtlMs = DEFAULT_ROUTE_PROBE_TTL_MS): number {
  const ttlClause = now === undefined || !(probeTtlMs > 0) ? "" : " OR probe_started_at IS NULL OR probe_started_at + ? <= ?";
  const args: SQLInputValue[] = [activeDaemonId, ...(ttlClause ? [probeTtlMs, now!] : [])];
  return Number(db.prepare(`UPDATE route_health SET probe_token = NULL, probe_owner = NULL, probe_started_at = NULL
    WHERE probe_token IS NOT NULL AND (probe_owner IS NOT ?${ttlClause})`).run(...args).changes);
}

/**
 * The earliest time any of `scopeKeys` may be attempted again (a cooling route's `not_before`, or for a live
 * half-open probe `now + busyRetryMs`); null when one of them is attemptable now or nothing is known. A live probe
 * settles in about one attempt, so a waiter re-checks after one retry step (`busyRetryMs`, typically
 * `turnRetry.baseDelaySec`) rather than sleeping out the probe's whole TTL; without it the TTL expiry is used.
 */
export function earliestRouteRetryAt(db: DatabaseSync, scopeKeys: readonly string[], now: number,
  probeTtlMs = DEFAULT_ROUTE_PROBE_TTL_MS, busyRetryMs?: number): number | null {
  let earliest: number | null = null;
  for (const scopeKey of new Set(scopeKeys)) {
    const health = getRouteHealth(db, scopeKey);
    if (!health || health.failureCount === 0) return null;
    let at: number | null;
    if (health.notBefore !== null && health.notBefore > now) at = health.notBefore;
    else if (health.probeToken === null || isRouteProbeStale(health, now, probeTtlMs)) return null; // Probe-able now.
    else if (busyRetryMs !== undefined && Number.isFinite(busyRetryMs) && busyRetryMs > 0) at = safeTime(now + busyRetryMs);
    else if (probeTtlMs > 0 && health.probeStartedAt !== null) at = health.probeStartedAt + probeTtlMs;
    else continue; // A live probe without a TTL: no known time.
    if (earliest === null || at < earliest) earliest = at;
  }
  return earliest;
}

// ---------------------------------------------------------------------------
// Turn recovery: one durable user turn (event_id) with many fenced attempts (attempt_id).
// ---------------------------------------------------------------------------

export type TurnRecoveryState = typeof turnRecoveryStates[number];
export type TurnAttemptStatus = typeof turnAttemptStatuses[number];
export type TurnEffectState = typeof turnEffectStates[number];
const terminalRecovery = "('settled', 'exhausted', 'cancelled')";

export interface TurnRecoveryRecord {
  eventId: string;
  sessionId: string;
  state: TurnRecoveryState;
  generation: number;
  admission: unknown;
  round: number;
  activeAttemptId: string | null;
  claimOwner: string | null;
  reason: string | null;
  nextAt: number | null;
  createdAt: number;
  updatedAt: number;
  settledAt: number | null;
}

export interface TurnAttemptRecord {
  attemptId: string;
  eventId: string;
  ordinal: number;
  generation: number;
  runner: string;
  provider: string | null;
  model: string | null;
  routeKey: string | null;
  runId: string | null;
  status: TurnAttemptStatus;
  stage: string | null;
  reason: string | null;
  failure: TypedRunnerFailure | null;
  startedAt: number;
  endedAt: number | null;
}

export interface TurnEffectRecord {
  eventId: string;
  operationId: string;
  attemptId: string;
  kind: string;
  target: string | null;
  state: TurnEffectState;
  receiptRef: string | null;
  createdAt: number;
  updatedAt: number;
}

function mapTurnRecovery(row: Row): TurnRecoveryRecord {
  return {
    eventId: String(row.event_id), sessionId: String(row.session_id), state: String(row.state) as TurnRecoveryState,
    generation: Number(row.generation), admission: parseJson(row.admission_json), round: Number(row.round),
    activeAttemptId: textOrNull(row.active_attempt_id), claimOwner: textOrNull(row.claim_owner), reason: textOrNull(row.reason),
    nextAt: nullableNumber(row.next_at), createdAt: Number(row.created_at), updatedAt: Number(row.updated_at),
    settledAt: nullableNumber(row.settled_at),
  };
}

function mapTurnAttempt(row: Row): TurnAttemptRecord {
  return {
    attemptId: String(row.attempt_id), eventId: String(row.event_id), ordinal: Number(row.ordinal), generation: Number(row.generation),
    runner: String(row.runner), provider: textOrNull(row.provider), model: textOrNull(row.model), routeKey: textOrNull(row.route_key),
    runId: textOrNull(row.run_id), status: String(row.status) as TurnAttemptStatus, stage: textOrNull(row.stage),
    reason: textOrNull(row.reason), failure: parseJson(row.failure_json) as TypedRunnerFailure | null,
    startedAt: Number(row.started_at), endedAt: nullableNumber(row.ended_at),
  };
}

function mapTurnEffect(row: Row): TurnEffectRecord {
  return {
    eventId: String(row.event_id), operationId: String(row.operation_id), attemptId: String(row.attempt_id), kind: String(row.kind),
    target: textOrNull(row.target), state: String(row.state) as TurnEffectState, receiptRef: textOrNull(row.receipt_ref),
    createdAt: Number(row.created_at), updatedAt: Number(row.updated_at),
  };
}

export type UpsertTurnRecoveryInput = {
  eventId: string;
  sessionId: string;
  now: number;
  /** Defaults to "pending" (a scheduled retry). */
  state?: Extract<TurnRecoveryState, "pending" | "running" | "needs_review">;
  /** Frozen admission snapshot; written once and never widened by later upserts. */
  admission?: unknown;
  nextAt?: number | null;
  reason?: string | null;
  /** Count this schedule as one more retry round. */
  incrementRound?: boolean;
};

/** Create or reschedule a recovery row. Terminal rows (settled/exhausted/cancelled) are never revived. */
export function upsertTurnRecovery(db: DatabaseSync, input: UpsertTurnRecoveryInput): TurnRecoveryRecord {
  const state = input.state ?? "pending";
  const row = db.prepare(`INSERT INTO turn_recovery
      (event_id, session_id, state, generation, admission_json, round, reason, next_at, created_at, updated_at)
      VALUES (:eventId, :sessionId, :state, 0, :admission, :round, :reason, :nextAt, :now, :now)
    ON CONFLICT(event_id) DO UPDATE SET state = excluded.state,
      admission_json = COALESCE(turn_recovery.admission_json, excluded.admission_json),
      round = turn_recovery.round + :increment, reason = excluded.reason, next_at = excluded.next_at,
      active_attempt_id = CASE WHEN excluded.state = 'running' THEN turn_recovery.active_attempt_id END,
      claim_owner = CASE WHEN excluded.state = 'running' THEN turn_recovery.claim_owner END,
      updated_at = excluded.updated_at
    WHERE turn_recovery.state NOT IN ${terminalRecovery}
    RETURNING *`).get({
    eventId: input.eventId, sessionId: input.sessionId, state, admission: json(input.admission),
    round: input.incrementRound ? 1 : 0, increment: input.incrementRound ? 1 : 0,
    reason: input.reason ?? null, nextAt: input.nextAt ?? null, now: input.now,
  });
  return row ? mapTurnRecovery(row) : getTurnRecovery(db, input.eventId)!;
}

export function getTurnRecovery(db: DatabaseSync, eventId: string): TurnRecoveryRecord | null {
  const row = db.prepare("SELECT * FROM turn_recovery WHERE event_id = ?").get(eventId);
  return row ? mapTurnRecovery(row) : null;
}

export function listTurnRecoveries(db: DatabaseSync, opts: {
  states?: readonly TurnRecoveryState[]; sessionId?: string; limit?: number;
} = {}): TurnRecoveryRecord[] {
  const where: string[] = [];
  const args: SQLInputValue[] = [];
  if (opts.states) {
    if (!opts.states.length) return [];
    where.push(opts.states.length === 1 ? "state = ?" : `state IN (${opts.states.map(() => "?").join(", ")})`);
    args.push(...opts.states);
  }
  if (opts.sessionId !== undefined) { where.push("session_id = ?"); args.push(opts.sessionId); }
  return db.prepare(`SELECT * FROM turn_recovery ${where.length ? `WHERE ${where.join(" AND ")}` : ""}
    ORDER BY created_at, event_id LIMIT ?`).all(...args, sqlLimit(opts.limit)).map(mapTurnRecovery);
}

/** Count rows in the given states (state-filtered; never a full-table scan of history). */
export function countTurnRecoveries(db: DatabaseSync, states: readonly TurnRecoveryState[]): number {
  if (!states.length) return 0;
  return Number(db.prepare(`SELECT COUNT(*) AS n FROM turn_recovery WHERE ${states.length === 1 ? "state = ?"
    : `state IN (${states.map(() => "?").join(", ")})`}`).get(...states)?.n ?? 0);
}

/** Predicate shared by claim and timer: r is its session's oldest pending row and the session has no running row. */
const claimableRecovery = `r.state = 'pending' AND r.next_at IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM turn_recovery o WHERE o.session_id = r.session_id AND o.state = 'running')
        AND NOT EXISTS (SELECT 1 FROM turn_recovery o WHERE o.session_id = r.session_id AND o.state = 'pending'
          AND (o.created_at < r.created_at OR (o.created_at = r.created_at AND o.event_id < r.event_id)))`;

/**
 * When the next durable retry can actually be claimed, for the daemon timer: the earliest `next_at` over each
 * session's oldest pending row, skipping sessions that currently have a `running` row (their next row becomes
 * claimable only when that settles, which re-arms the timer). Null when nothing is claimable, so a blocked
 * session can never make the timer spin at 0 ms.
 */
export function nextClaimableTurnRecoveryAt(db: DatabaseSync): number | null {
  const row = db.prepare(`SELECT MIN(r.next_at) AS at FROM turn_recovery r WHERE ${claimableRecovery}`).get();
  return row?.at == null ? null : Number(row.at);
}

/** Whether a turn has any effect that may have run (reserved, uncertain, or confirmed): an irreversible replay barrier. */
export function hasTurnMutationBarrier(db: DatabaseSync, eventId: string): boolean {
  return !!db.prepare("SELECT 1 FROM turn_effects WHERE event_id = ? AND state <> 'failed' LIMIT 1").get(eventId);
}

/**
 * Claim every due pending recovery (oldest first per session, one per session) and bump its fencing
 * generation. A claimed row is `running` until an attempt settles it or reschedules it.
 */
export function claimDueTurnRecovery(db: DatabaseSync, now: number, daemonId: string, limit = 0): TurnRecoveryRecord[] {
  return db.prepare(`UPDATE turn_recovery SET state = 'running', generation = generation + 1, claim_owner = ?,
      next_at = NULL, updated_at = ?
    WHERE event_id IN (
      SELECT r.event_id FROM turn_recovery r
      WHERE ${claimableRecovery} AND r.next_at <= ?
      ORDER BY r.next_at, r.event_id LIMIT ?)
    RETURNING *`).all(daemonId, now, now, sqlLimit(limit)).map(mapTurnRecovery)
    .sort((a, b) => a.createdAt - b.createdAt || a.eventId.localeCompare(b.eventId));
}

export type RecordTurnAttemptInput = {
  eventId: string;
  sessionId: string;
  runner: string;
  provider?: string | null;
  model?: string | null;
  routeKey?: string | null;
  runId?: string | null;
  attemptId?: string;
  admission?: unknown;
  now: number;
};

/** Start a new fenced attempt: supersedes any running attempt and becomes the only writer for the turn. */
export function recordTurnAttempt(db: DatabaseSync, input: RecordTurnAttemptInput): TurnAttemptRecord {
  const existing = getTurnRecovery(db, input.eventId);
  if (existing && ["settled", "exhausted", "cancelled"].includes(existing.state)) {
    throw new Error(`Turn ${input.eventId} is already ${existing.state}`);
  }
  if (!existing) {
    upsertTurnRecovery(db, { eventId: input.eventId, sessionId: input.sessionId, state: "running", admission: input.admission, now: input.now });
  } else if (input.admission !== undefined && existing.admission === null) {
    db.prepare("UPDATE turn_recovery SET admission_json = ? WHERE event_id = ? AND admission_json IS NULL")
      .run(json(input.admission), input.eventId);
  }
  const { now } = input;
  const attemptId = input.attemptId ?? randomUUID();
  db.prepare(`UPDATE turn_attempts SET status = 'superseded', ended_at = ? WHERE event_id = ? AND status = 'running'`)
    .run(now, input.eventId);
  const ordinal = Number(db.prepare("SELECT COALESCE(MAX(ordinal), 0) + 1 AS n FROM turn_attempts WHERE event_id = ?")
    .get(input.eventId)?.n);
  // A first attempt that was never claimed through the retry queue still needs a nonzero fence generation.
  const recovery = db.prepare(`UPDATE turn_recovery SET state = 'running', active_attempt_id = ?,
      generation = MAX(generation, 1), next_at = NULL, updated_at = ?
    WHERE event_id = ? RETURNING generation`).get(attemptId, now, input.eventId);
  const row = db.prepare(`INSERT INTO turn_attempts
      (attempt_id, event_id, ordinal, generation, runner, provider, model, route_key, run_id, status, started_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'running', ?) RETURNING *`)
    .get(attemptId, input.eventId, ordinal, Number(recovery?.generation ?? 1), input.runner, input.provider ?? null,
      input.model ?? null, input.routeKey ?? null, input.runId ?? null, now);
  return mapTurnAttempt(row!);
}

export function getTurnAttempt(db: DatabaseSync, attemptId: string): TurnAttemptRecord | null {
  const row = db.prepare("SELECT * FROM turn_attempts WHERE attempt_id = ?").get(attemptId);
  return row ? mapTurnAttempt(row) : null;
}

export function listTurnAttempts(db: DatabaseSync, eventId: string): TurnAttemptRecord[] {
  return db.prepare("SELECT * FROM turn_attempts WHERE event_id = ? ORDER BY ordinal").all(eventId).map(mapTurnAttempt);
}

export type FinishTurnAttemptInput = {
  status: Exclude<TurnAttemptStatus, "running" | "superseded">;
  stage?: string | null;
  reason?: string | null;
  failure?: TypedRunnerFailure | null;
  now: number;
};

/** Ends a running attempt. Returns false when the attempt was already finished or superseded. */
export function finishTurnAttempt(db: DatabaseSync, attemptId: string, input: FinishTurnAttemptInput): boolean {
  return db.prepare(`UPDATE turn_attempts SET status = ?, stage = COALESCE(?, stage), reason = ?, failure_json = ?, ended_at = ?
    WHERE attempt_id = ? AND status = 'running'`)
    .run(input.status, input.stage ?? input.failure?.stage ?? null, input.reason ?? input.failure?.kind ?? null,
      json(input.failure), input.now, attemptId).changes > 0;
}

/** Fencing check: only the turn's active, still-running attempt may commit transcript or effects. */
export function isCurrentTurnAttempt(db: DatabaseSync, eventId: string, attemptId: string): boolean {
  return !!db.prepare(`SELECT 1 FROM turn_recovery r JOIN turn_attempts a ON a.attempt_id = r.active_attempt_id
    WHERE r.event_id = ? AND r.active_attempt_id = ? AND r.state = 'running' AND a.status = 'running'`).get(eventId, attemptId);
}

export type ReserveTurnEffectInput = {
  eventId: string;
  operationId: string;
  attemptId: string;
  kind: string;
  target?: string | null;
  now: number;
};

export type ReserveTurnEffectResult =
  /** Proceed: this attempt now owns the effect barrier (granted exactly once per operation). */
  | { status: "reserved"; effect: TurnEffectRecord }
  /** A live reservation already exists (another executor, or a duplicate call): never run it twice. */
  | { status: "conflict"; effect: TurnEffectRecord | null }
  /** Already happened: continue read-only from the receipt, never repeat it. */
  | { status: "already_confirmed"; effect: TurnEffectRecord }
  /** An earlier attempt may have performed it: pause at needs_review instead of replaying. */
  | { status: "uncertain"; effect: TurnEffectRecord }
  /** This attempt lost its fence (superseded or the turn settled). */
  | { status: "fenced"; effect: TurnEffectRecord | null };

export function reserveTurnEffect(db: DatabaseSync, input: ReserveTurnEffectInput): ReserveTurnEffectResult {
  const existingRow = db.prepare("SELECT * FROM turn_effects WHERE event_id = ? AND operation_id = ?").get(input.eventId, input.operationId);
  const existing = existingRow ? mapTurnEffect(existingRow) : null;
  if (!isCurrentTurnAttempt(db, input.eventId, input.attemptId)) return { status: "fenced", effect: existing };
  if (existing?.state === "confirmed") return { status: "already_confirmed", effect: existing };
  // A live reservation is never granted twice, not even to its own holder: a duplicate call is a conflict.
  if (existing?.state === "reserved") return { status: "conflict", effect: existing };
  if (existing && existing.state !== "failed") return { status: "uncertain", effect: existing };
  // Absent, or a definitively failed earlier attempt: safe to (re)claim, by exactly one executor.
  const row = db.prepare(`INSERT INTO turn_effects (event_id, operation_id, attempt_id, kind, target, state, created_at, updated_at)
      VALUES (?, ?, ?, ?, ?, 'reserved', ?, ?)
    ON CONFLICT(event_id, operation_id) DO UPDATE SET attempt_id = excluded.attempt_id, kind = excluded.kind,
      target = excluded.target, state = 'reserved', receipt_ref = NULL, updated_at = excluded.updated_at
    WHERE turn_effects.state = 'failed'
    RETURNING *`).get(input.eventId, input.operationId, input.attemptId, input.kind, input.target ?? null, input.now, input.now);
  return row ? { status: "reserved", effect: mapTurnEffect(row) } : { status: "conflict", effect: existing };
}

/** Settle an effect barrier. Only the attempt holding the reservation may settle it; confirmed is final. */
export function settleTurnEffect(db: DatabaseSync, input: {
  eventId: string; operationId: string; attemptId: string;
  state: Exclude<TurnEffectState, "reserved">; receiptRef?: string | null; now: number;
}): boolean {
  return db.prepare(`UPDATE turn_effects SET state = ?, receipt_ref = COALESCE(?, receipt_ref), updated_at = ?
    WHERE event_id = ? AND operation_id = ? AND attempt_id = ? AND state IN ('reserved', 'uncertain')`)
    .run(input.state, input.receiptRef ?? null, input.now, input.eventId, input.operationId, input.attemptId).changes > 0;
}

export function listTurnEffects(db: DatabaseSync, eventId: string): TurnEffectRecord[] {
  return db.prepare("SELECT * FROM turn_effects WHERE event_id = ? ORDER BY created_at, operation_id").all(eventId).map(mapTurnEffect);
}

export type SettleTurnRecoveryInput = {
  state: Extract<TurnRecoveryState, "settled" | "needs_review" | "exhausted" | "cancelled">;
  now: number;
  reason?: string | null;
  /** When set, only that attempt's fence may settle the turn. */
  attemptId?: string;
};

export function settleTurnRecovery(db: DatabaseSync, eventId: string, input: SettleTurnRecoveryInput): boolean {
  const terminal = input.state !== "needs_review";
  const fence = input.attemptId === undefined ? "" : " AND active_attempt_id = :attemptId";
  return db.prepare(`UPDATE turn_recovery SET state = :state, reason = COALESCE(:reason, reason), next_at = NULL,
      claim_owner = NULL, settled_at = CASE WHEN :terminal = 1 THEN :now ELSE settled_at END, updated_at = :now
    WHERE event_id = :eventId AND state NOT IN ${terminalRecovery}${fence}`)
    .run({
      state: input.state, reason: input.reason ?? null, terminal: Number(terminal), now: input.now, eventId,
      ...(input.attemptId !== undefined && { attemptId: input.attemptId }),
    }).changes > 0;
}

/**
 * SQL predicate: a retry-eligible turn whose answer is already committed: its ingress is `settled` and the claiming
 * run saved a non-empty, non-aborted assistant reply (the same answer `getCommittedIngressAnswer` would deliver).
 */
function committedAnswerSql(alias: string): string {
  return `(json_valid(${alias}.admission_json) AND json_extract(${alias}.admission_json, '$.eligible') = 1 AND EXISTS (
    SELECT 1 FROM ingress_dispatches d JOIN events e ON e.session_id = d.session_id AND e.run_id = d.run_id AND e.kind = 'assistant'
    WHERE d.event_id = ${alias}.event_id AND d.status = 'settled' AND d.run_id IS NOT NULL
      AND json_valid(e.payload_json) AND trim(COALESCE(json_extract(e.payload_json, '$.text'), '')) <> ''
      AND COALESCE(json_extract(e.payload_json, '$.aborted'), 0) <> 1))`;
}

/**
 * Boot recovery for turns owned by the previous daemon. Running attempts become `interrupted`; their turns
 * are rescheduled for `now`, or parked at `needs_review` when *any* effect may have run (reserved, uncertain,
 * or confirmed): a write-capable prompt is never replayed after a mutation. Only rows already tracked in
 * turn_recovery are touched: legacy `interrupted` ingress is never revived.
 *
 * A retry-eligible turn whose answer was already committed (its ingress is `settled` with a saved assistant reply)
 * crashed only before its delivery plan: it is rescheduled for saved-answer delivery (zero inference), never parked,
 * even past an effect barrier (delivering the saved reply repeats nothing).
 */
export function recoverActiveTurnAttemptsOnBoot(db: DatabaseSync, now: number): {
  interruptedAttempts: number; rescheduled: TurnRecoveryRecord[]; needsReview: TurnRecoveryRecord[];
} {
  const interruptedAttempts = Number(db.prepare(`UPDATE turn_attempts SET status = 'interrupted', ended_at = ?,
      reason = COALESCE(reason, 'daemon_restart') WHERE status = 'running'`).run(now).changes);
  db.prepare(`UPDATE turn_effects SET state = 'uncertain', updated_at = ? WHERE state = 'reserved'`).run(now);
  const mutated = `EXISTS (SELECT 1 FROM turn_effects e WHERE e.event_id = turn_recovery.event_id AND e.state <> 'failed')`;
  const needsReview = db.prepare(`UPDATE turn_recovery SET state = 'needs_review', reason = 'effect_barrier',
      claim_owner = NULL, next_at = NULL, updated_at = ?
    WHERE state = 'running' AND ${mutated} AND NOT ${committedAnswerSql("turn_recovery")} RETURNING *`).all(now).map(mapTurnRecovery);
  const rescheduled = db.prepare(`UPDATE turn_recovery SET state = 'pending', claim_owner = NULL, next_at = ?,
      reason = COALESCE(reason, 'daemon_restart'), updated_at = ?
    WHERE state = 'running' RETURNING *`).all(now, now).map(mapTurnRecovery);
  return { interruptedAttempts, rescheduled, needsReview };
}

// ---------------------------------------------------------------------------
// Recovery work: reserve-then-settle claims that infra outages defer instead of consuming.
// ---------------------------------------------------------------------------

export const LEDGER_REMINDER_WORK = "ledger_reminder";
export const STEWARD_CHECK_WORK = "steward_check";

export interface RecoveryWorkRecord {
  kind: string;
  subjectId: string;
  claimToken: string | null;
  daemonId: string | null;
  version: number | null;
  episode: number | null;
  claimedAt: number | null;
  infraNotBefore: number | null;
  infraDeferrals: number;
  ownershipState: "owned" | "released";
  settledAt: number | null;
  updatedAt: number;
}

function mapRecoveryWork(row: Row): RecoveryWorkRecord {
  return {
    kind: String(row.kind), subjectId: String(row.subject_id), claimToken: textOrNull(row.claim_token), daemonId: textOrNull(row.daemon_id),
    version: nullableNumber(row.version), episode: nullableNumber(row.episode), claimedAt: nullableNumber(row.claimed_at),
    infraNotBefore: nullableNumber(row.infra_not_before), infraDeferrals: Number(row.infra_deferrals),
    ownershipState: row.ownership_state === "released" ? "released" : "owned", settledAt: nullableNumber(row.settled_at),
    updatedAt: Number(row.updated_at),
  };
}

export function getRecoveryWork(db: DatabaseSync, kind: string, subjectId: string): RecoveryWorkRecord | null {
  const row = db.prepare("SELECT * FROM recovery_work WHERE kind = ? AND subject_id = ?").get(kind, subjectId);
  return row ? mapRecoveryWork(row) : null;
}

export type ReserveRecoveryWorkInput = {
  kind: string;
  subjectId: string;
  daemonId: string;
  version?: number | null;
  episode?: number | null;
  now: number;
};

/** Returns a claim token, or null while another claim is held, an outage hold is active, or ownership was released. */
export function reserveRecoveryWork(db: DatabaseSync, input: ReserveRecoveryWorkInput): string | null {
  const claimToken = randomUUID();
  const row = db.prepare(`INSERT INTO recovery_work
      (kind, subject_id, claim_token, daemon_id, version, episode, claimed_at, updated_at)
      VALUES (:kind, :subjectId, :claimToken, :daemonId, :version, :episode, :now, :now)
    ON CONFLICT(kind, subject_id) DO UPDATE SET claim_token = excluded.claim_token, daemon_id = excluded.daemon_id,
      version = excluded.version, episode = excluded.episode, claimed_at = excluded.claimed_at, updated_at = excluded.updated_at
    WHERE recovery_work.claim_token IS NULL AND recovery_work.ownership_state = 'owned'
      AND (recovery_work.infra_not_before IS NULL OR recovery_work.infra_not_before <= excluded.claimed_at)
    RETURNING claim_token`).get({
    kind: input.kind, subjectId: input.subjectId, claimToken, daemonId: input.daemonId,
    version: input.version ?? null, episode: input.episode ?? null, now: input.now,
  });
  return row?.claim_token === claimToken ? claimToken : null;
}

/** The work happened: release the claim and clear any outage hold. */
export function settleRecoveryWork(db: DatabaseSync, kind: string, subjectId: string, claimToken: string, now = Date.now()): boolean {
  return db.prepare(`UPDATE recovery_work SET claim_token = NULL, infra_not_before = NULL, infra_deferrals = 0,
      settled_at = ?, updated_at = ?
    WHERE kind = ? AND subject_id = ? AND claim_token = ?`).run(now, now, kind, subjectId, claimToken).changes > 0;
}

/** A retryable infra outage: refund the claim (no counters advance) and hold the subject until notBefore. */
export function deferRecoveryWorkOnOutage(
  db: DatabaseSync, kind: string, subjectId: string, claimToken: string, notBefore: number, now: number,
): boolean {
  return db.prepare(`UPDATE recovery_work SET claim_token = NULL, infra_not_before = ?, infra_deferrals = infra_deferrals + 1,
      updated_at = ?
    WHERE kind = ? AND subject_id = ? AND claim_token = ?`).run(safeTime(notBefore), now, kind, subjectId, claimToken).changes > 0;
}

/** A stale claim whose launched turn may already have acted (see listBarrierRecoveryWork). */
export type BarrierRecoveryClaim = { kind: string; subjectId: string; claimToken: string; eventId: string };

/**
 * Stale claims (held by another daemon incarnation) whose launched turn passed an effect barrier: the turn the
 * claim dispatched (linked by `recoveryMeta.recoveryWork[].claimToken` on its ingress) is parked at needs_review
 * or recorded any non-failed effect. Such work must be consumed (or its schedule advanced), never released back
 * as due: a fresh Ledger reminder or Steward check could repeat the effect. Run boot turn recovery first, so
 * crashed attempts are already parked when this reads them.
 */
export function listBarrierRecoveryWork(db: DatabaseSync, activeDaemonId: string): BarrierRecoveryClaim[] {
  return db.prepare(`SELECT DISTINCT w.kind, w.subject_id, w.claim_token, d.event_id
    FROM recovery_work w JOIN ingress_dispatches d ON d.recovery_meta_json IS NOT NULL
      AND (w.claimed_at IS NULL OR d.created_at >= w.claimed_at)
    JOIN json_each(d.recovery_meta_json, '$.recoveryWork') j
    WHERE w.claim_token IS NOT NULL AND w.daemon_id IS NOT ?
      AND (CASE WHEN j.type = 'object' THEN json_extract(j.value, '$.claimToken') END) = w.claim_token
      AND (EXISTS (SELECT 1 FROM turn_recovery r WHERE r.event_id = d.event_id AND r.state = 'needs_review')
        OR EXISTS (SELECT 1 FROM turn_effects e WHERE e.event_id = d.event_id AND e.state <> 'failed'))
    ORDER BY w.kind, w.subject_id`).all(activeDaemonId).map((row) => ({
    kind: String(row.kind), subjectId: String(row.subject_id), claimToken: String(row.claim_token), eventId: String(row.event_id),
  }));
}

/**
 * A Steward check whose turn may already have acted is spent, and the objective's next check moves out by
 * `holdMs` (version-fenced) instead of becoming due again at once.
 */
export function holdStewardCheckForReview(db: DatabaseSync, claim: Pick<BarrierRecoveryClaim, "subjectId" | "claimToken">,
  now: number, holdMs: number): boolean {
  if (!settleRecoveryWork(db, STEWARD_CHECK_WORK, claim.subjectId, claim.claimToken, now)) return false;
  db.prepare(`UPDATE objectives SET last_checked_at = :now, next_check_at = :next, version = version + 1, updated_at = :now
    WHERE objective_id = :id AND status IN ${objectiveActiveStatusSql} AND next_check_at IS NOT NULL`)
    .run({ now, next: safeTime(now + Math.max(0, holdMs)), id: claim.subjectId });
  return true;
}

export function reclaimStaleRecoveryWork(db: DatabaseSync, activeDaemonId: string): number {
  return Number(db.prepare(`UPDATE recovery_work SET claim_token = NULL
    WHERE claim_token IS NOT NULL AND daemon_id IS NOT ?`).run(activeDaemonId).changes);
}

/**
 * Ledger→Steward handoff: the ledger stops owning this run and its active, unparked objective becomes due now
 * (including rows whose next_check_at was NULL while the ledger owned them).
 */
export function releaseLedgerOwnership(db: DatabaseSync, runId: string, now: number): { released: boolean; objectiveId: string | null } {
  const released = db.prepare(`INSERT INTO recovery_work (kind, subject_id, ownership_state, updated_at)
      VALUES (?, ?, 'released', ?)
    ON CONFLICT(kind, subject_id) DO UPDATE SET ownership_state = 'released', claim_token = NULL, updated_at = excluded.updated_at
    WHERE recovery_work.ownership_state <> 'released'`).run(LEDGER_REMINDER_WORK, runId, now).changes > 0;
  const row = db.prepare(`UPDATE objectives AS o SET next_check_at = :now, version = version + 1, updated_at = :now
    WHERE o.latest_run_id = :runId
      AND o.objective_id = (SELECT c.objective_id FROM child_runs c WHERE c.run_id = :runId)
      AND o.status IN ${objectiveActiveStatusSql} AND o.parked_at IS NULL
      AND (o.next_check_at IS NULL OR o.next_check_at > :now)
    RETURNING objective_id`).get({ now, runId });
  return { released, objectiveId: textOrNull(row?.objective_id) };
}

/** SQL predicate: an objective is held by an infra outage (Steward or ledger work deferred past `nowParam`). */
export function outageHeldSql(alias: string, nowParam: string): string {
  return `EXISTS (SELECT 1 FROM recovery_work w WHERE w.infra_not_before > ${nowParam} AND (
    (w.kind = '${STEWARD_CHECK_WORK}' AND w.subject_id = ${alias}.objective_id)
    OR (w.kind = '${LEDGER_REMINDER_WORK}' AND w.subject_id = ${alias}.latest_run_id)))`;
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
    firstFailureAt: nullableNumber(row.first_failure_at), lastFailureAt: nullableNumber(row.last_failure_at),
    openedAt: nullableNumber(row.opened_at), closedAt: nullableNumber(row.closed_at), updatedAt: Number(row.updated_at),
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

export function listHealthIncidents(db: DatabaseSync, opts: { openOnly?: boolean; scopeKey?: string; limit?: number } = {}): HealthIncidentRecord[] {
  const where: string[] = [];
  const args: SQLInputValue[] = [];
  if (opts.openOnly) where.push("state = 'open'");
  if (opts.scopeKey !== undefined) { where.push("scope_key = ?"); args.push(opts.scopeKey); }
  return db.prepare(`SELECT * FROM health_incidents ${where.length ? `WHERE ${where.join(" AND ")}` : ""}
    ORDER BY updated_at DESC, scope_key, episode DESC LIMIT ?`).all(...args, sqlLimit(opts.limit)).map(mapIncident);
}

// ---------------------------------------------------------------------------
// Pending deliveries: one logical reply, retried as delivery only (never inference).
// ---------------------------------------------------------------------------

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
    medium: String(row.medium), target: parseJson(row.target_json) as MediumDeliveryTarget, payload: parseJson(row.payload_json),
    state: String(row.state) as PendingDeliveryState, attempts: Number(row.attempts), lastError: textOrNull(row.last_error),
    nextAt: nullableNumber(row.next_at), mirrorConversationId: textOrNull(row.mirror_conversation_id),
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
export function enqueuePendingDelivery(db: DatabaseSync, input: EnqueuePendingDeliveryInput): { delivery: PendingDeliveryRecord; created: boolean } {
  const inserted = db.prepare(`INSERT INTO pending_deliveries
      (operation_id, session_id, run_id, event_id, medium, target_json, payload_json, state, next_at, mirror_conversation_id, created_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?)
    ON CONFLICT(operation_id) DO NOTHING RETURNING *`)
    .get(input.operationId, input.sessionId, input.runId ?? null, input.eventId ?? null, input.medium, JSON.stringify(input.target),
      JSON.stringify(input.payload ?? null), input.nextAt ?? input.now, input.mirrorConversationId ?? null, input.now, input.now);
  if (inserted) return { delivery: mapPendingDelivery(inserted), created: true };
  return { delivery: getPendingDelivery(db, input.operationId)!, created: false };
}

export function getPendingDelivery(db: DatabaseSync, operationId: string): PendingDeliveryRecord | null {
  const row = db.prepare("SELECT * FROM pending_deliveries WHERE operation_id = ?").get(operationId);
  return row ? mapPendingDelivery(row) : null;
}

/** Claim due deliveries (limit 0 = all) and count the attempt. */
export function claimDuePendingDeliveries(db: DatabaseSync, now: number, limit = 0): PendingDeliveryRecord[] {
  return db.prepare(`UPDATE pending_deliveries SET state = 'delivering', attempts = attempts + 1, updated_at = ?
    WHERE operation_id IN (SELECT operation_id FROM pending_deliveries
      WHERE state = 'pending' AND (next_at IS NULL OR next_at <= ?) ORDER BY next_at, created_at, operation_id LIMIT ?)
    RETURNING *`).all(now, now, sqlLimit(limit)).map(mapPendingDelivery)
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
    .run(status, status === "pending" ? nextAt ?? now : null, opts.error ?? null, now, operationId).changes > 0;
}

export function listPendingDeliveries(db: DatabaseSync, opts: { states?: readonly PendingDeliveryState[]; sessionId?: string; limit?: number } = {}): PendingDeliveryRecord[] {
  const where: string[] = [];
  const args: SQLInputValue[] = [];
  if (opts.states) { where.push("state IN (SELECT value FROM json_each(?))"); args.push(JSON.stringify(opts.states)); }
  if (opts.sessionId !== undefined) { where.push("session_id = ?"); args.push(opts.sessionId); }
  return db.prepare(`SELECT * FROM pending_deliveries ${where.length ? `WHERE ${where.join(" AND ")}` : ""}
    ORDER BY created_at, operation_id LIMIT ?`).all(...args, sqlLimit(opts.limit)).map(mapPendingDelivery);
}

export type SettleAndEnqueueResult = {
  /** The recovery row moved to the requested state in this call. */
  settled: boolean;
  /** The delivery plan (new, or the existing one on an idempotent replay); null when the row could not settle. */
  delivery: PendingDeliveryRecord | null;
  created: boolean;
  recovery: TurnRecoveryRecord | null;
};

/**
 * Atomically settle a durable turn and enqueue its single logical reply (caller holds the write transaction):
 * either both commit or neither does, so a crash can never leave an answered turn without a delivery plan.
 * A row already in `input.state` (an idempotent replay) still gets its insert-if-absent delivery; a row that
 * cannot settle (fenced, or already terminal in another state) enqueues nothing.
 */
export function settleTurnRecoveryAndEnqueueDelivery(db: DatabaseSync, eventId: string, input: SettleTurnRecoveryInput,
  delivery: EnqueuePendingDeliveryInput): SettleAndEnqueueResult {
  const settled = settleTurnRecovery(db, eventId, input);
  const recovery = getTurnRecovery(db, eventId);
  if (!settled && recovery?.state !== input.state) return { settled, delivery: null, created: false, recovery };
  const { delivery: planned, created } = enqueuePendingDelivery(db, { ...delivery, eventId: delivery.eventId ?? eventId });
  return { settled, delivery: planned, created, recovery };
}

export type HealthAlertTransition = { phase: "open" | "recovered"; incident: HealthIncidentRecord };

/**
 * Atomically record a health observation and enqueue the deterministic alert outbox row for each incident
 * transition (caller holds the write transaction). `planAlert` must be pure (it runs inside the transaction and
 * must not call back into StateDb); returning null skips that alert. Operation IDs should be derived from
 * `(scopeKey, episode, phase)` so a replay never posts twice.
 */
export function recordHealthObservationWithAlert(db: DatabaseSync, input: HealthObservationInput,
  planAlert: (transition: HealthAlertTransition) => Omit<EnqueuePendingDeliveryInput, "now"> & { now?: number } | null | undefined,
): HealthObservationResult & { alerts: PendingDeliveryRecord[] } {
  const result = recordHealthObservation(db, input);
  const alerts: PendingDeliveryRecord[] = [];
  const transitions: HealthAlertTransition[] = [
    ...(result.opened ? [{ phase: "open" as const, incident: result.opened }] : []),
    ...(result.closed ? [{ phase: "recovered" as const, incident: result.closed }] : []),
  ];
  for (const transition of transitions) {
    const plan = planAlert(transition);
    if (plan) alerts.push(enqueuePendingDelivery(db, { ...plan, now: plan.now ?? input.now }).delivery);
  }
  return { ...result, alerts };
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
    lastClaimedAt: nullableNumber(row.last_claimed_at), createdAt: Number(row.created_at), updatedAt: Number(row.updated_at),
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

// ---------------------------------------------------------------------------
// Daemon health: boot/tick/clean-stop markers for unclean-exit reporting.
// ---------------------------------------------------------------------------

const DAEMON_HEALTH_ID = "daemon";

export interface DaemonHealthRecord {
  daemonId: string;
  bootedAt: number;
  lastTickAt: number | null;
  cleanStopAt: number | null;
  bootCount: number;
  updatedAt: number;
}

function mapDaemonHealth(row: Row): DaemonHealthRecord {
  return {
    daemonId: String(row.daemon_id), bootedAt: Number(row.booted_at), lastTickAt: nullableNumber(row.last_tick_at),
    cleanStopAt: nullableNumber(row.clean_stop_at), bootCount: Number(row.boot_count), updatedAt: Number(row.updated_at),
  };
}

export function getDaemonHealth(db: DatabaseSync): DaemonHealthRecord | null {
  const row = db.prepare("SELECT * FROM daemon_health WHERE id = ?").get(DAEMON_HEALTH_ID);
  return row ? mapDaemonHealth(row) : null;
}

/** Record this boot. `uncleanPrevious` is true when the previous daemon never recorded a clean stop. */
export function recordDaemonBoot(db: DatabaseSync, daemonId: string, now: number): {
  uncleanPrevious: boolean; previous: DaemonHealthRecord | null; current: DaemonHealthRecord;
} {
  const previous = getDaemonHealth(db);
  const row = db.prepare(`INSERT INTO daemon_health (id, daemon_id, booted_at, last_tick_at, clean_stop_at, boot_count, updated_at)
      VALUES (?, ?, ?, ?, NULL, 1, ?)
    ON CONFLICT(id) DO UPDATE SET daemon_id = excluded.daemon_id, booted_at = excluded.booted_at,
      last_tick_at = excluded.last_tick_at, clean_stop_at = NULL, boot_count = daemon_health.boot_count + 1,
      updated_at = excluded.updated_at
    RETURNING *`).get(DAEMON_HEALTH_ID, daemonId, now, now, now);
  return {
    uncleanPrevious: previous !== null && previous.cleanStopAt === null && previous.daemonId !== daemonId,
    previous, current: mapDaemonHealth(row!),
  };
}

export function recordDaemonTick(db: DatabaseSync, daemonId: string, now: number): boolean {
  return db.prepare("UPDATE daemon_health SET last_tick_at = ?, updated_at = ? WHERE id = ? AND daemon_id = ?")
    .run(now, now, DAEMON_HEALTH_ID, daemonId).changes > 0;
}

export function recordDaemonCleanStop(db: DatabaseSync, daemonId: string, now: number): boolean {
  return db.prepare("UPDATE daemon_health SET clean_stop_at = ?, last_tick_at = ?, updated_at = ? WHERE id = ? AND daemon_id = ?")
    .run(now, now, now, DAEMON_HEALTH_ID, daemonId).changes > 0;
}
