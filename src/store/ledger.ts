import type { DatabaseSync } from "node:sqlite";
import type { AssignmentJoinMode, ChildRunRecord, ChildRunTelemetry, LedgerEntry, OrchestratorResolution, StructuredReport } from "../types.ts";
import { numberOrNull, parseJsonOrNull, sqlLimit, textOrNull, type Row } from "./records.ts";
import { objectiveActiveStatusSql } from "./schema.ts";

export const CHILD_RESTART_ERROR = "Interrupted by daemon restart";
export const LEDGER_SCOPE_SQL = `CASE WHEN json_valid(telemetry_json) THEN
  json_type(telemetry_json, '$.isOrchestrator') = 'true'
  AND json_type(telemetry_json, '$.depth') IN ('integer', 'real')
  AND json_extract(telemetry_json, '$.depth') = 1 END`;
const waitPendingPath = "$.waitReceiptPending";
const pendingWait = `CASE WHEN json_valid(telemetry_json) THEN json_type(telemetry_json, '${waitPendingPath}') = 'true' END`;
const unreadWait = `(${pendingWait}) AND resolution IS NULL AND wake_delivered = 0`;
const clearPendingWait = `telemetry_json = CASE WHEN ${pendingWait} THEN json_remove(telemetry_json, '${waitPendingPath}') ELSE telemetry_json END`;
/** An undelivered ledger completion a wait or wake may resolve. */
const resolvableCompletion = `status = 'completed' AND resolution IS NULL AND ${LEDGER_SCOPE_SQL}`;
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

export function interruptChildRuns(db: DatabaseSync, now: number): ChildRunRecord[] {
  const rows = db.prepare(`UPDATE child_runs SET status = 'interrupted', ended_at = ?, error = ?,
    telemetry_json = ${pendingTelemetry("telemetry_json")} WHERE status = 'running'
    RETURNING *`).all(now, CHILD_RESTART_ERROR);
  return rows.map(mapChildRun);
}

export function upsertChildRun(db: DatabaseSync, run: ChildRunRecord): ChildRunRecord {
  const row = db.prepare(`INSERT INTO child_runs (
    run_id, child_session_id, parent_session_id, label, task, runner, model,
    status, medium, channel_id, thread_ts, card_message_id, started_at, ended_at,
    result_text, error, telemetry_json, resolution, resolved_at, assignment_group_id, assignment_join_mode, structured_report_json
  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
    resolution = COALESCE(child_runs.resolution, excluded.resolution),
    structured_report_json = COALESCE(excluded.structured_report_json, child_runs.structured_report_json)
  RETURNING *`)
    .get(run.runId, run.childSessionId, run.parentSessionId, run.label, run.task, run.runner, run.model,
      run.status, run.medium, run.channelId, run.threadId, run.cardMessageId, run.startedAt, run.endedAt,
      run.resultText, run.error, run.telemetry ? JSON.stringify(run.telemetry) : null, run.resolution ?? null, run.resolvedAt ?? null,
      run.assignmentGroupId ?? null, run.assignmentJoinMode ?? null, run.structuredReport ? JSON.stringify(run.structuredReport) : null);
  return mapChildRun(row!);
}

export function acknowledgeChildWaitReceipts(
  db: DatabaseSync, parentSessionId: string, runIds: readonly string[], source: "implicit_wait" | "explicit_wait" | "wake",
): string[] {
  if (!runIds.length) return [];
  const resolves = source === "wake" ? "0" : resolvableCompletion;
  // Explicit waits can resolve historical completions that predate the optional unread marker.
  const eligible = source === "implicit_wait" ? unreadWait
    : source === "explicit_wait" ? `(${pendingWait}) OR (${resolves})` : pendingWait;
  return db.prepare(`UPDATE child_runs SET
    ${clearPendingWait},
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

/** Every attempt on an objective, oldest first; `groupId` narrows to one set of parallel assignments. */
export function listObjectiveRuns(db: DatabaseSync, objectiveId: string, groupId?: string): ChildRunRecord[] {
  return db.prepare(`SELECT * FROM child_runs WHERE objective_id = ? ${groupId === undefined ? "" : "AND assignment_group_id = ?"}
    ORDER BY started_at, rowid`).all(objectiveId, ...(groupId === undefined ? [] : [groupId])).map(mapChildRun);
}

export function markChildWakeDelivered(db: DatabaseSync, runId: string): void {
  db.prepare(`UPDATE child_runs SET
    ${clearPendingWait},
    wake_delivered = CASE WHEN ${LEDGER_SCOPE_SQL} THEN 1 ELSE wake_delivered END,
    resolved_at = CASE WHEN ${resolvableCompletion} THEN ? ELSE resolved_at END,
    resolution = CASE WHEN ${resolvableCompletion} THEN 'resolved' ELSE resolution END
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

/**
 * Claim due reminders before dispatch (all triggers share the same cooldown). A claim that spends a run's last
 * reminder (`maxRemindersPerRun` > 0) hands its linked objective to the Steward: it becomes due now.
 */
export function claimOrchestratorReminders(db: DatabaseSync, write: Write, opts: ReminderClaim): LedgerEntry[] {
  const { now, staleRunningSec, remindCooldownSec, maxRemindersPerRun, runIds, includeInterrupted = true,
    excludedRunIds = [], liveActiveRunIds = [] } = opts;
  if (runIds?.length === 0) return [];
  return write(() => {
    const claimed = db.prepare(`UPDATE child_runs SET last_reminded_at = :now, remind_count = remind_count + 1
    WHERE resolution IS NULL AND ${LEDGER_SCOPE_SQL}
      AND ((status = 'failed' AND wake_delivered = 0) OR (:includeInterrupted = 1 AND status = 'interrupted')
        OR (status = 'completed' AND wake_delivered = 0)
        OR (status = 'running' AND :stale > 0
          AND COALESCE(json_extract(telemetry_json, '$.lastActivityAt'), started_at) <= :now - :stale
          AND run_id NOT IN (SELECT value FROM json_each(:active))))
      AND (last_reminded_at IS NULL OR (:cooldown > 0 AND last_reminded_at <= :now - :cooldown))
      AND (:max = 0 OR remind_count < :max)
      AND COALESCE(json_extract(telemetry_json, '$.suppressOriginWake'), 0) NOT IN (1, 'true')
      AND run_id NOT IN (SELECT value FROM json_each(:excluded))
      ${runIds === undefined ? "" : "AND run_id IN (SELECT value FROM json_each(:runIds))"}
      AND EXISTS (SELECT 1 FROM sessions s WHERE s.session_id = child_runs.parent_session_id AND s.status <> 'archived')
      -- A v0.0.22 Ledger→Steward release is honoured read-only.
      AND run_id NOT IN (SELECT subject_id FROM recovery_work WHERE kind = 'ledger_reminder' AND ownership_state = 'released')
    RETURNING *`).all({
      now, stale: staleRunningSec * 1000, cooldown: remindCooldownSec * 1000, max: maxRemindersPerRun,
      includeInterrupted: Number(includeInterrupted), excluded: JSON.stringify(excludedRunIds), active: JSON.stringify(liveActiveRunIds),
      ...(runIds !== undefined && { runIds: JSON.stringify(runIds) }),
    }).map((row) => mapLedgerEntry(row));
    const exhausted = claimed.filter(({ remindCount }) => maxRemindersPerRun > 0 && remindCount >= maxRemindersPerRun);
    const handOff = db.prepare(`UPDATE objectives AS o SET next_check_at = :now, version = version + 1, updated_at = :now
      WHERE o.latest_run_id = :runId AND o.objective_id = (SELECT c.objective_id FROM child_runs c WHERE c.run_id = :runId)
        AND o.status IN ${objectiveActiveStatusSql} AND o.parked_at IS NULL AND (o.next_check_at IS NULL OR o.next_check_at > :now)`);
    for (const { runId } of exhausted) handOff.run({ now, runId });
    return claimed;
  });
}

/**
 * A claimed reminder's turn hit a proven-clean model outage: give the reminder back. `lastRemindedAt` is what
 * the claim's cooldown should count from (null makes it due at once); guarded so a newer claim is never undone.
 */
export function refundOrchestratorReminder(db: DatabaseSync, claimed: Pick<LedgerEntry, "runId" | "remindCount" | "lastRemindedAt">,
  lastRemindedAt: number | null): boolean {
  return db.prepare(`UPDATE child_runs SET remind_count = remind_count - 1, last_reminded_at = ?
    WHERE run_id = ? AND remind_count = ? AND last_reminded_at IS ? AND remind_count > 0`)
    .run(lastRemindedAt, claimed.runId, claimed.remindCount, claimed.lastRemindedAt).changes > 0;
}

/** Unresolved orchestrator runs that predate objectives (or were never linked), for `ooda ledger adopt`. */
export function listUnlinkedUnresolvedOrchestrators(db: DatabaseSync, limit = 0): LedgerEntry[] {
  return db.prepare(`SELECT * FROM child_runs WHERE resolution IS NULL AND objective_id IS NULL AND ${LEDGER_SCOPE_SQL}
    ORDER BY started_at DESC, rowid DESC LIMIT ?`).all(sqlLimit(limit)).map((row) => mapLedgerEntry(row));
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
    ...(telemetry?.surface && { surface: telemetry.surface }),
    channelId: textOrNull(row.channel_id), threadId: textOrNull(row.thread_ts), cardMessageId: textOrNull(row.card_message_id),
    startedAt: Number(row.started_at), endedAt: numberOrNull(row.ended_at),
    resultText: row.result_text ? String(row.result_text) : null, error: row.error ? String(row.error) : null,
    ...(telemetry && { telemetry }),
    ...(row.objective_id != null && { objectiveId: String(row.objective_id) }),
    ...(row.assignment_group_id != null && { assignmentGroupId: String(row.assignment_group_id),
      assignmentJoinMode: String(row.assignment_join_mode) as AssignmentJoinMode }),
    ...(row.structured_report_json != null && { structuredReport: parseJsonOrNull(row.structured_report_json) as StructuredReport }),
  };
}

function mapLedgerEntry(row: Row, child = mapChildRunBase(row)): LedgerEntry {
  return {
    ...child, resolution: (row.resolution ?? null) as LedgerEntry["resolution"], resolutionNote: textOrNull(row.resolution_note),
    resolvedAt: numberOrNull(row.resolved_at), wakeDelivered: row.wake_delivered === 1,
    lastRemindedAt: numberOrNull(row.last_reminded_at), remindCount: Number(row.remind_count ?? 0),
  };
}
