import type { DatabaseSync } from "node:sqlite";
import type { ChildRunRecord, ChildRunTelemetry, LedgerEntry, OrchestratorResolution } from "../types.ts";
import { sqlLimit, textOrNull, type Row } from "./records.ts";
import { LEDGER_REMINDER_WORK, releaseLedgerOwnership, reserveRecoveryWork, settleRecoveryWork } from "./resilience.ts";

export const CHILD_RESTART_ERROR = "Interrupted by daemon restart";
export const LEDGER_SCOPE_SQL = `CASE WHEN json_valid(telemetry_json) THEN
  json_type(telemetry_json, '$.isOrchestrator') = 'true'
  AND json_type(telemetry_json, '$.depth') IN ('integer', 'real')
  AND json_extract(telemetry_json, '$.depth') = 1 END`;
const waitPendingPath = "$.waitReceiptPending";
const pendingWait = `CASE WHEN json_valid(telemetry_json) THEN json_type(telemetry_json, '${waitPendingPath}') = 'true' END`;
const unreadWait = `(${pendingWait}) AND resolution IS NULL AND wake_delivered = 0`;
const pendingTelemetry = (source: string) => `CASE WHEN json_valid(${source})
  THEN json_set(${source}, '${waitPendingPath}', json('true')) ELSE ${source} END`;

export function isLedgerOrchestrator(run: ChildRunRecord): boolean {
  return run.telemetry?.isOrchestrator === true && run.telemetry.depth === 1;
}

export type LedgerOptions = { unresolvedOnly?: boolean; parentSessionId?: string; limit?: number };
export type ReminderClaim = {
  now: number; staleRunningSec: number; remindCooldownSec: number; maxRemindersPerRun: number;
  includeInterrupted?: boolean;
  runIds?: readonly string[]; excludedRunIds?: readonly string[]; liveActiveRunIds?: readonly string[];
};
type Write = <T>(query: () => T) => T;
type ResolvedLedgerEntry = LedgerEntry & { resolution: OrchestratorResolution };

export function listDescendantSessionIds(db: DatabaseSync, sessionId: string): string[] {
  return db.prepare(`
    WITH RECURSIVE descendants(session_id) AS (
      SELECT session_id FROM sessions WHERE parent_session_id = ?
      UNION
      SELECT s.session_id FROM sessions s JOIN descendants d ON s.parent_session_id = d.session_id
    ) SELECT session_id FROM descendants
  `).all(sessionId).map((row) => String(row.session_id));
}

export function interruptChildRuns(db: DatabaseSync, now: number): void {
  db.prepare(`UPDATE child_runs SET status = 'interrupted', ended_at = ?, error = ?,
    telemetry_json = ${pendingTelemetry("telemetry_json")} WHERE status = 'running'`)
    .run(now, CHILD_RESTART_ERROR);
}

export function upsertChildRun(db: DatabaseSync, run: ChildRunRecord): ChildRunRecord {
  const row = db.prepare(`INSERT INTO child_runs (
    run_id, child_session_id, parent_session_id, label, task, runner, model,
    status, medium, channel_id, thread_ts, card_message_id, started_at, ended_at,
    result_text, error, telemetry_json, resolution, resolved_at
  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  ON CONFLICT(run_id) DO UPDATE SET
    status = excluded.status,
    card_message_id = COALESCE(excluded.card_message_id, child_runs.card_message_id),
    ended_at = excluded.ended_at,
    result_text = excluded.result_text,
    error = excluded.error,
    telemetry_json = CASE WHEN excluded.status <> 'running' AND (child_runs.status = 'running' OR ${pendingWait})
      THEN ${pendingTelemetry("COALESCE(excluded.telemetry_json, child_runs.telemetry_json)")}
      ELSE COALESCE(excluded.telemetry_json, child_runs.telemetry_json) END,
    resolved_at = CASE WHEN child_runs.resolution IS NULL THEN excluded.resolved_at ELSE child_runs.resolved_at END,
    resolution = COALESCE(child_runs.resolution, excluded.resolution)
  RETURNING *`)
    .get(run.runId, run.childSessionId, run.parentSessionId, run.label, run.task, run.runner, run.model,
      run.status, run.medium, run.channelId, run.threadId, run.cardMessageId, run.startedAt, run.endedAt,
      run.resultText, run.error, run.telemetry ? JSON.stringify(run.telemetry) : null, run.resolution ?? null, run.resolvedAt ?? null);
  return mapChildRun(row!);
}

export function acknowledgeChildWaitReceipts(
  db: DatabaseSync, parentSessionId: string, runIds: readonly string[], source: "implicit_wait" | "explicit_wait" | "wake",
): string[] {
  if (!runIds.length) return [];
  const resolves = source === "wake" ? "0" : `status = 'completed' AND resolution IS NULL AND ${LEDGER_SCOPE_SQL}`;
  // Explicit waits can resolve historical completions that predate the optional unread marker.
  const eligible = source === "implicit_wait" ? unreadWait
    : source === "explicit_wait" ? `(${pendingWait}) OR (${resolves})` : pendingWait;
  return db.prepare(`UPDATE child_runs SET
    telemetry_json = CASE WHEN ${pendingWait} THEN json_remove(telemetry_json, '${waitPendingPath}') ELSE telemetry_json END,
    resolution = CASE WHEN ${resolves} THEN 'resolved' ELSE resolution END,
    resolved_at = CASE WHEN ${resolves} THEN ? ELSE resolved_at END
    WHERE parent_session_id = ? AND run_id IN (SELECT value FROM json_each(?))
      AND status <> 'running' AND (${eligible}) RETURNING run_id`)
    .all(Date.now(), parentSessionId, JSON.stringify(runIds)).map(({ run_id }) => String(run_id));
}

export function getChildRun(db: DatabaseSync, runId: string): ChildRunRecord | null {
  const row = db.prepare("SELECT * FROM child_runs WHERE run_id = ?").get(runId);
  return row ? mapChildRun(row) : null;
}

export function markChildWakeDelivered(db: DatabaseSync, runId: string): void {
  const resolves = `status = 'completed' AND resolution IS NULL AND ${LEDGER_SCOPE_SQL}`;
  db.prepare(`UPDATE child_runs SET
    telemetry_json = CASE WHEN ${pendingWait} THEN json_remove(telemetry_json, '${waitPendingPath}') ELSE telemetry_json END,
    wake_delivered = CASE WHEN ${LEDGER_SCOPE_SQL} THEN 1 ELSE wake_delivered END,
    resolved_at = CASE WHEN ${resolves} THEN ? ELSE resolved_at END,
    resolution = CASE WHEN ${resolves} THEN 'resolved' ELSE resolution END
    WHERE run_id = ? AND (${LEDGER_SCOPE_SQL} OR ${pendingWait})`).run(Date.now(), runId);
}

export function resolveLedgerEntry(
  db: DatabaseSync, runId: string, resolution: OrchestratorResolution, note?: string | null,
  { parentSessionId }: { parentSessionId?: string } = {},
): ResolvedLedgerEntry | null {
  const row = db.prepare(`UPDATE child_runs SET resolution = ?, resolution_note = ?, resolved_at = ?
    WHERE run_id = ? AND ${LEDGER_SCOPE_SQL}${parentSessionId === undefined ? "" : " AND parent_session_id = ?"} RETURNING *`)
    .get(resolution, note ?? null, Date.now(), runId, ...(parentSessionId === undefined ? [] : [parentSessionId]));
  return row ? { ...mapLedgerEntry(row), resolution } : null;
}

export function resolutionReceipt({ runId, resolution, resolutionNote }: ResolvedLedgerEntry) {
  return { resolved: true as const, runId, resolution, note: resolutionNote };
}

export function listOrchestratorLedger(db: DatabaseSync, opts: LedgerOptions = {}, hasResolution = true): LedgerEntry[] {
  const { unresolvedOnly, parentSessionId, limit } = opts;
  return db.prepare(`SELECT * FROM child_runs WHERE ${LEDGER_SCOPE_SQL}
    ${unresolvedOnly && hasResolution ? "AND resolution IS NULL" : ""}
    ${parentSessionId !== undefined ? "AND parent_session_id = ?" : ""}
    ORDER BY started_at DESC, rowid DESC LIMIT ?`)
    .all(...(parentSessionId === undefined ? [] : [parentSessionId]), sqlLimit(limit)).map((row) => mapLedgerEntry(row));
}

export function readOrchestratorLedger(db: DatabaseSync, opts?: LedgerOptions): LedgerEntry[] {
  const columns = new Set(db.prepare("PRAGMA table_info(child_runs)").all().map(({ name }) => name));
  return columns.has("telemetry_json") ? listOrchestratorLedger(db, opts, columns.has("resolution")) : [];
}

export function countUnresolvedOrchestrators(db: DatabaseSync): number {
  return Number(db.prepare(`SELECT COUNT(*) AS count FROM child_runs WHERE resolution IS NULL AND ${LEDGER_SCOPE_SQL}`).get()?.count);
}

function reminderEligibility(opts: ReminderClaim) {
  const { now, staleRunningSec, remindCooldownSec, maxRemindersPerRun, runIds, includeInterrupted = true,
    excludedRunIds = [], liveActiveRunIds = [] } = opts;
  const where = `resolution IS NULL AND ${LEDGER_SCOPE_SQL}
      AND (status = 'failed' OR (:includeInterrupted = 1 AND status = 'interrupted')
        OR (status = 'completed' AND wake_delivered = 0)
        OR (status = 'running' AND :stale > 0
          AND COALESCE(json_extract(telemetry_json, '$.lastActivityAt'), started_at) <= :now - :stale
          AND run_id NOT IN (SELECT value FROM json_each(:active))))
      AND (last_reminded_at IS NULL OR (:cooldown > 0 AND last_reminded_at <= :now - :cooldown))
      AND (:max = 0 OR remind_count < :max)
      AND COALESCE(json_extract(telemetry_json, '$.suppressOriginWake'), 0) NOT IN (1, 'true')
      AND run_id NOT IN (SELECT value FROM json_each(:excluded))
      ${runIds === undefined ? "" : "AND run_id IN (SELECT value FROM json_each(:runIds))"}
      AND parent_session_id IN (SELECT session_id FROM sessions WHERE status <> 'archived')`;
  const params = {
    now, stale: staleRunningSec * 1000, cooldown: remindCooldownSec * 1000, max: maxRemindersPerRun,
    includeInterrupted: Number(includeInterrupted), excluded: JSON.stringify(excludedRunIds), active: JSON.stringify(liveActiveRunIds),
    ...(runIds !== undefined && { runIds: JSON.stringify(runIds) }),
  };
  return { where, params };
}

/**
 * Reserve-then-settle reminders (v0.0.22): select eligible due reminders and reserve a `recovery_work` claim for
 * each, WITHOUT advancing `remind_count` or `last_reminded_at`. Call commitOrchestratorReminderDelivered once the
 * reminder is durably delivered, or deferRecoveryWorkOnOutage when infra failed so the budget is refunded.
 * Runs released to the Steward, held by an outage, or already claimed are skipped.
 */
export function reserveOrchestratorReminders(db: DatabaseSync, write: Write, opts: ReminderClaim & { daemonId: string }):
  Array<{ entry: LedgerEntry; claimToken: string }> {
  if (opts.runIds?.length === 0) return [];
  const { where, params } = reminderEligibility(opts);
  return write(() => {
    const reserved: Array<{ entry: LedgerEntry; claimToken: string }> = [];
    for (const row of db.prepare(`SELECT * FROM child_runs WHERE ${where} ORDER BY started_at, rowid`).all(params)) {
      const entry = mapLedgerEntry(row);
      const claimToken = reserveRecoveryWork(db, {
        kind: LEDGER_REMINDER_WORK, subjectId: entry.runId, daemonId: opts.daemonId, version: entry.remindCount, now: opts.now,
      });
      if (claimToken) reserved.push({ entry, claimToken });
    }
    return reserved;
  });
}

/**
 * A reserved reminder was delivered: advance the budget, settle the claim, and once the last meaningful reminder
 * is spent (maxRemindersPerRun > 0) atomically release ledger ownership and make the linked objective due now.
 * Must run inside a write transaction.
 */
export function commitOrchestratorReminderDelivered(db: DatabaseSync, runId: string, now: number, maxRemindersPerRun: number,
  claimToken?: string): { entry: LedgerEntry | null; released: boolean; objectiveId: string | null } {
  if (claimToken === undefined || !settleRecoveryWork(db, LEDGER_REMINDER_WORK, runId, claimToken, now)) {
    return { entry: null, released: false, objectiveId: null };
  }
  const row = db.prepare(`UPDATE child_runs SET last_reminded_at = ?, remind_count = remind_count + 1
    WHERE run_id = ? AND ${LEDGER_SCOPE_SQL} RETURNING *`).get(now, runId);
  if (!row) return { entry: null, released: false, objectiveId: null };
  const entry = mapLedgerEntry(row);
  if (maxRemindersPerRun > 0 && entry.remindCount >= maxRemindersPerRun) {
    const { released, objectiveId } = releaseLedgerOwnership(db, runId, now);
    return { entry, released, objectiveId };
  }
  return { entry, released: false, objectiveId: null };
}

/** Unresolved orchestrator runs that predate objectives (or were never linked), for `ooda ledger adopt`. */
export function listUnlinkedUnresolvedOrchestrators(db: DatabaseSync, limit = 0): LedgerEntry[] {
  return db.prepare(`SELECT * FROM child_runs WHERE resolution IS NULL AND objective_id IS NULL AND ${LEDGER_SCOPE_SQL}
    ORDER BY started_at DESC, rowid DESC LIMIT ?`).all(sqlLimit(limit)).map((row) => mapLedgerEntry(row));
}

export function claimOrchestratorReminders(db: DatabaseSync, write: Write, opts: ReminderClaim): LedgerEntry[] {
  if (opts.runIds?.length === 0) return [];
  const { where, params } = reminderEligibility(opts);
  // Commit the claim before dispatch; all triggers share the same cooldown.
  return write(() => db.prepare(`UPDATE child_runs SET last_reminded_at = :now, remind_count = remind_count + 1
    WHERE ${where} RETURNING *`).all(params).map((row) => mapLedgerEntry(row)));
}

export function getChildRunBySession(db: DatabaseSync, sessionId: string): ChildRunRecord | null {
  const row = db.prepare("SELECT * FROM child_runs WHERE child_session_id = ? ORDER BY started_at DESC LIMIT 1").get(sessionId);
  return row ? mapChildRun(row) : null;
}

export function listChildStatus(db: DatabaseSync, parentSessionId: string, history: number, orchestratorsOnly = false): ChildRunRecord[] {
  const scope = `parent_session_id = ?${orchestratorsOnly ? ` AND ${LEDGER_SCOPE_SQL}` : ""}`;
  return db.prepare(`
    SELECT * FROM child_runs WHERE ${scope} AND status = 'running'
    UNION ALL
    SELECT * FROM (SELECT * FROM child_runs WHERE ${scope} AND status <> 'running'
      ORDER BY ended_at DESC, started_at DESC, rowid DESC LIMIT ?)
    ORDER BY started_at DESC
  `).all(parentSessionId, parentSessionId, sqlLimit(history)).map(mapChildRun);
}

export function listChildWaitTargets(db: DatabaseSync, parentSessionId: string): ChildRunRecord[] {
  return db.prepare(`SELECT * FROM child_runs WHERE parent_session_id = ?
    AND (status = 'running' OR (${unreadWait}))
    ORDER BY started_at DESC, rowid DESC`).all(parentSessionId).map(mapChildRun);
}

export function countChildStatuses(db: DatabaseSync, parentSessionId: string) {
  return db.prepare("SELECT status, COUNT(*) AS count FROM child_runs WHERE parent_session_id = ? GROUP BY status")
    .all(parentSessionId).map(({ status, count }) => ({ status: String(status), count: Number(count) }));
}

export function listChildRuns(db: DatabaseSync, parentSessionId?: string, limit = 50): ChildRunRecord[] {
  return db.prepare(`SELECT * FROM child_runs ${parentSessionId ? "WHERE parent_session_id = ?" : ""}
    ORDER BY started_at DESC, rowid DESC LIMIT ?`).all(...(parentSessionId ? [parentSessionId] : []), sqlLimit(limit)).map(mapChildRun);
}

export function setChildCardMessageId(db: DatabaseSync, runId: string, cardMessageId: string): void {
  db.prepare("UPDATE child_runs SET card_message_id = ? WHERE run_id = ?").run(cardMessageId, runId);
}

function mapChildRun(row: Row): ChildRunRecord {
  const child = mapChildRunBase(row);
  return isLedgerOrchestrator(child) ? mapLedgerEntry(row, child) : child;
}

function readTelemetry(value: Row[string] | undefined): ChildRunTelemetry | undefined {
  if (typeof value !== "string") return;
  try {
    const telemetry: (ChildRunTelemetry & { waitReceiptPending?: true }) | null = JSON.parse(value);
    if (telemetry) delete telemetry.waitReceiptPending;
    return telemetry ?? undefined;
  }
  catch (error) { if (!(error instanceof SyntaxError)) throw error; }
}

function mapChildRunBase(row: Row): ChildRunRecord {
  const telemetry = readTelemetry(row.telemetry_json);
  return {
    runId: String(row.run_id), childSessionId: String(row.child_session_id), parentSessionId: String(row.parent_session_id),
    label: String(row.label), task: String(row.task), runner: String(row.runner), model: row.model ? String(row.model) : null,
    status: String(row.status) as ChildRunRecord["status"], medium: textOrNull(row.medium),
    ...(telemetry?.parentAccountId !== undefined && { accountId: telemetry.parentAccountId }),
    channelId: textOrNull(row.channel_id), threadId: textOrNull(row.thread_ts), cardMessageId: textOrNull(row.card_message_id),
    startedAt: Number(row.started_at), endedAt: row.ended_at == null ? null : Number(row.ended_at),
    resultText: row.result_text ? String(row.result_text) : null, error: row.error ? String(row.error) : null,
    ...(telemetry && { telemetry }),
    ...(row.objective_id != null && { objectiveId: String(row.objective_id) }),
  };
}

function mapLedgerEntry(row: Row, child = mapChildRunBase(row)): LedgerEntry {
  return {
    ...child, resolution: (row.resolution ?? null) as LedgerEntry["resolution"], resolutionNote: textOrNull(row.resolution_note),
    resolvedAt: row.resolved_at == null ? null : Number(row.resolved_at), wakeDelivered: row.wake_delivered === 1,
    lastRemindedAt: row.last_reminded_at == null ? null : Number(row.last_reminded_at), remindCount: Number(row.remind_count ?? 0),
  };
}
