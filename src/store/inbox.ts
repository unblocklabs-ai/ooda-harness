import type { DatabaseSync } from "node:sqlite";
import type { ChildRunRecord, InboxItem, InboxKind, ObjectiveRecord } from "../types.ts";
import { numberOrNull, parseJsonOrNull, textOrNull, type Row } from "./records.ts";

// Mouth's durable inbox. Like ./objectives.ts, every write assumes the caller holds a transaction (StateDb.write).

/** A deadline or a check-in is an alarm, not a decision Mouth already owes: neither counts as pending work on a goal. */
const DEADLINE_KEY = "deadline:";
export const pendingDecisionSql = `done_at IS NULL AND kind <> 'check_in' AND event_key NOT GLOB '${DEADLINE_KEY}*'`;
export const isDeadlineItem = ({ eventKey }: Pick<InboxItem, "eventKey">) => eventKey.startsWith(DEADLINE_KEY);

export type InboxInput = Pick<InboxItem, "conversationId" | "kind" | "eventKey" | "dueAt">
  & Partial<Pick<InboxItem, "objectiveId" | "runId" | "payload">> & { now: number };

function mapInbox(row: Row): InboxItem {
  return {
    id: Number(row.id), conversationId: String(row.conversation_id), kind: String(row.kind) as InboxKind, eventKey: String(row.event_key),
    objectiveId: textOrNull(row.objective_id), runId: textOrNull(row.run_id),
    payload: (parseJsonOrNull(row.payload_json) ?? {}) as Record<string, unknown>,
    dueAt: Number(row.due_at), claimedAt: numberOrNull(row.claimed_at), doneAt: numberOrNull(row.done_at), createdAt: Number(row.created_at),
  };
}

/** Idempotent on `eventKey`: false when the event was already queued (or handled). */
export function enqueueInboxItem(db: DatabaseSync, item: InboxInput): boolean {
  return db.prepare(`INSERT INTO inbox (conversation_id, kind, event_key, objective_id, run_id, payload_json, due_at, created_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(event_key) DO NOTHING`)
    .run(item.conversationId, item.kind, item.eventKey, item.objectiveId ?? null, item.runId ?? null,
      JSON.stringify(item.payload ?? {}), item.dueAt, item.now).changes > 0;
}

export function listDueInboxItems(db: DatabaseSync, now: number, conversationId?: string): InboxItem[] {
  return db.prepare(`SELECT * FROM inbox WHERE done_at IS NULL AND claimed_at IS NULL AND due_at <= ?
    ${conversationId === undefined ? "" : "AND conversation_id = ?"} ORDER BY due_at, id`)
    .all(now, ...(conversationId === undefined ? [] : [conversationId])).map(mapInbox);
}

/** Claims every due item of a conversation (that `accept` admits) for one Mouth turn. */
export function claimDueInboxForConversation(
  db: DatabaseSync, conversationId: string, now: number, accept: (item: InboxItem) => boolean = () => true,
): InboxItem[] {
  const claim = db.prepare("UPDATE inbox SET claimed_at = ? WHERE id = ?");
  return listDueInboxItems(db, now, conversationId).filter(accept).map((item) => {
    claim.run(now, item.id);
    return { ...item, claimedAt: now };
  });
}

export function markInboxDone(db: DatabaseSync, ids: readonly number[], now: number): void {
  db.prepare("UPDATE inbox SET done_at = ? WHERE done_at IS NULL AND id IN (SELECT value FROM json_each(?))").run(now, JSON.stringify(ids));
}

/** Postpones unclaimed items. */
export function deferInbox(db: DatabaseSync, ids: readonly number[], dueAt: number): void {
  db.prepare("UPDATE inbox SET due_at = ? WHERE done_at IS NULL AND claimed_at IS NULL AND id IN (SELECT value FROM json_each(?))")
    .run(dueAt, JSON.stringify(ids));
}

/**
 * Returns claimed items to the queue: the given `ids`, or every unfinished claim `except` those a live turn still holds. A
 * check-in or checkpoint that a newer one replaced while it was claimed is dropped instead, so each stays at most one.
 */
export function releaseClaimedInbox(db: DatabaseSync, { ids, except = [], dueAt }: {
  ids?: readonly number[]; except?: readonly number[]; dueAt?: number;
} = {}): number {
  const claimed = `done_at IS NULL AND claimed_at IS NOT NULL AND id ${ids ? "IN" : "NOT IN"} (SELECT value FROM json_each(?))`;
  const selected = JSON.stringify(ids ?? except);
  db.prepare(`UPDATE inbox SET done_at = ? WHERE ${claimed} AND kind IN ('check_in', 'checkpoint') AND EXISTS (SELECT 1 FROM inbox newer
    WHERE newer.objective_id = inbox.objective_id AND newer.kind = inbox.kind AND newer.run_id IS inbox.run_id
      AND newer.done_at IS NULL AND newer.claimed_at IS NULL)`).run(Date.now(), selected);
  return Number(db.prepare(`UPDATE inbox SET claimed_at = NULL, due_at = COALESCE(?, due_at) WHERE ${claimed}`).run(dueAt ?? null, selected).changes);
}

/**
 * Sets a goal's one deadline alarm, replacing any alarm for an earlier version of it. A deadline fires once: only one that
 * was closed or moved away before it fired is armed again.
 */
export function armDeadline(db: DatabaseSync, { objectiveId, originConversationId: conversationId, deadlineAt, version }: ObjectiveRecord, now: number): void {
  if (deadlineAt === null) return;
  const deadline = `${DEADLINE_KEY}${objectiveId}:${deadlineAt}:`;
  if (db.prepare("SELECT 1 FROM inbox WHERE event_key GLOB ? AND (claimed_at IS NOT NULL OR done_at >= due_at) LIMIT 1").get(`${deadline}*`)) return;
  const eventKey = `${deadline}${version}`;
  db.prepare(`UPDATE inbox SET done_at = ? WHERE objective_id = ? AND done_at IS NULL AND claimed_at IS NULL
    AND event_key GLOB '${DEADLINE_KEY}*' AND event_key <> ?`).run(now, objectiveId, eventKey);
  enqueueInboxItem(db, { conversationId, kind: "timer", eventKey, objectiveId, dueAt: deadlineAt, now,
    payload: { reason: "The deadline has passed", deadlineAt } });
}

/**
 * Replaces a goal's next check-in on its running work: `at`, else one cadence from now, else none. An item a live Mouth
 * turn holds is left to that turn. Like the run's own report, it goes to the conversation that started the latest running pass.
 */
export function armCheckIn(
  db: DatabaseSync, { objectiveId, originConversationId, checkInEveryMs }: ObjectiveRecord, now: number, at?: number | null,
): void {
  db.prepare("UPDATE inbox SET done_at = ? WHERE objective_id = ? AND kind = 'check_in' AND done_at IS NULL AND claimed_at IS NULL")
    .run(now, objectiveId);
  const dueAt = at ?? (checkInEveryMs ? now + checkInEveryMs : null);
  if (dueAt === null) return;
  const started = db.prepare(`SELECT s.conversation_id FROM child_runs c JOIN sessions s ON s.session_id = c.parent_session_id
    WHERE c.objective_id = ? AND c.status = 'running' ORDER BY c.started_at DESC, c.rowid DESC LIMIT 1`).get(objectiveId);
  // Moving a check-in away and back again reuses its key.
  db.prepare(`INSERT INTO inbox (conversation_id, kind, event_key, objective_id, payload_json, due_at, created_at)
    VALUES (?, 'check_in', ?, ?, '{}', ?, ?) ON CONFLICT(event_key) DO UPDATE SET due_at = excluded.due_at, claimed_at = NULL, done_at = NULL`)
    .run(started ? String(started.conversation_id) : originConversationId, `check_in:${objectiveId}:${dueAt}`, objectiveId, dueAt, now);
}

/** Updates the checkpoint of a run that Mouth has not picked up yet; false when there is none. A backed-off one stays backed off. */
export function replacePendingCheckpoint(db: DatabaseSync, objectiveId: string, runId: string, payload: Record<string, unknown>, now: number): boolean {
  return db.prepare(`UPDATE inbox SET payload_json = ?, due_at = MAX(due_at, ?)
    WHERE objective_id = ? AND run_id = ? AND kind = 'checkpoint' AND done_at IS NULL AND claimed_at IS NULL`)
    .run(JSON.stringify(payload), now, objectiveId, runId).changes > 0;
}

/** A check-in is about running work: once none is left (on one goal, or on any), it must not fire. */
export function settleIdleCheckIns(db: DatabaseSync, now: number, objectiveId: string | null = null): void {
  db.prepare(`UPDATE inbox SET done_at = :now WHERE kind = 'check_in' AND done_at IS NULL AND claimed_at IS NULL
    AND (:objectiveId IS NULL OR objective_id = :objectiveId)
    AND NOT EXISTS (SELECT 1 FROM child_runs c WHERE c.objective_id = inbox.objective_id AND c.status = 'running')`).run({ now, objectiveId });
}

export function nextCheckInAt(db: DatabaseSync, objectiveId: string): number | null {
  return numberOrNull(db.prepare(`SELECT MIN(due_at) AS due_at FROM inbox
    WHERE objective_id = ? AND kind = 'check_in' AND done_at IS NULL AND claimed_at IS NULL`).get(objectiveId)?.due_at);
}

/** Every run a `run_ended` item reports on: its own, and the siblings its snapshot of the group lists. */
export const inboxRuns = ({ runId, payload }: Pick<InboxItem, "runId" | "payload">): { runId: string; status?: string }[] =>
  [...(payload.assignments as { runId: string; status: string }[] | undefined ?? []), ...(runId ? [{ runId }] : [])];

/** Runs of a goal whose ending still waits for a Mouth turn: named by an unclaimed `run_ended` item and by no earlier one. */
export function listUnseenRunIds(db: DatabaseSync, objectiveId: string): Set<string> {
  const items = db.prepare("SELECT * FROM inbox WHERE objective_id = ? AND kind = 'run_ended'").all(objectiveId).map(mapInbox);
  const waiting = (item: InboxItem) => item.claimedAt === null && item.doneAt === null;
  const unseen = new Set(items.filter(waiting).flatMap(inboxRuns).map(({ runId }) => runId));
  for (const { runId, status } of items.filter((item) => !waiting(item)).flatMap(inboxRuns)) if (status !== "running") unseen.delete(runId);
  return unseen;
}

/** Handled items are only idempotency receipts: drop those finished before `cutoff`. */
export function pruneInbox(db: DatabaseSync, cutoff: number): void {
  db.prepare("DELETE FROM inbox WHERE done_at < ?").run(cutoff);
}

export function countPendingInbox(db: DatabaseSync): number {
  return Number(db.prepare("SELECT COUNT(*) AS count FROM inbox WHERE done_at IS NULL").get()?.count);
}

export function hasPendingInboxForObjective(db: DatabaseSync, objectiveId: string): boolean {
  return !!db.prepare(`SELECT 1 FROM inbox WHERE objective_id = ? AND ${pendingDecisionSql} LIMIT 1`).get(objectiveId);
}

/** A new decision supersedes what the goal was waiting on: its timers and stalls, or (when it closes) everything. */
export function settleObjectiveInbox(db: DatabaseSync, objectiveId: string, now: number, closed: boolean): void {
  db.prepare(`UPDATE inbox SET done_at = ? WHERE objective_id = ? AND done_at IS NULL
    ${closed ? "" : `AND claimed_at IS NULL AND kind IN ('timer', 'stall') AND ${pendingDecisionSql}`}`).run(now, objectiveId);
}

/**
 * Queues the wake a finished assignment owes Mouth. `all` siblings wake it once, when the last one ends; `all_or_error` also
 * does so right away for a blocked or failed one; `any` on each. A run its own parent stopped, or was told not to wake for,
 * queues nothing unless it was the last of a joined group whose other reports no unfinished item covers. The payload snapshots the whole
 * group at that moment.
 */
export function enqueueRunEnded(
  db: DatabaseSync, run: ChildRunRecord, siblings: readonly ChildRunRecord[], conversationId: string, now: number,
  { cancelledByParent = false }: { cancelledByParent?: boolean } = {},
): boolean {
  const { assignmentGroupId: groupId, assignmentJoinMode: joinMode, structuredReport } = run;
  const joined = groupId !== undefined && joinMode !== "any";
  const complete = siblings.every(({ status }) => status !== "running");
  const failed = run.status === "failed" || run.status === "interrupted"
    || structuredReport?.outcome === "blocked" || structuredReport?.outcome === "failed";
  if (joined && !complete && !(joinMode === "all_or_error" && failed)) return false;
  const wakes = ({ telemetry }: ChildRunRecord) => telemetry?.wakeOnComplete !== false;
  // A turn over a claimed item reads the reports of every sibling that had ended by then; an unclaimed one will.
  const covered = ({ runId, endedAt }: ChildRunRecord) => db.prepare("SELECT * FROM inbox WHERE objective_id = ? AND kind = 'run_ended' AND done_at IS NULL")
    .all(run.objectiveId ?? null).map(mapInbox).some((item) => item.runId === runId
      || (inboxRuns(item).some((named) => named.runId === runId) && (item.claimedAt === null || (endedAt !== null && endedAt < item.claimedAt))));
  const subject = !cancelledByParent && wakes(run) ? run : joined && complete
    ? siblings.findLast((sibling) => sibling.runId !== run.runId && !sibling.resolution && wakes(sibling) && !covered(sibling)) : undefined;
  if (!subject) return false;
  return enqueueInboxItem(db, {
    conversationId, kind: "run_ended", eventKey: joined && complete ? `run_ended:group:${groupId}` : `run_ended:${run.runId}`,
    objectiveId: run.objectiveId, runId: subject.runId, dueAt: now, now,
    payload: {
      ...(groupId && { assignmentGroupId: groupId }),
      assignments: siblings.map(({ runId, label, status, structuredReport }) => ({ runId, label, status, outcome: structuredReport?.outcome ?? null })),
    },
  });
}
