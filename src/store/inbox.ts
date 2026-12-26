import type { DatabaseSync } from "node:sqlite";
import type { ChildRunRecord, InboxItem, InboxKind, ObjectiveRecord } from "../types.ts";
import { numberOrNull, parseJsonOrNull, textOrNull, type Row } from "./records.ts";

// Mouth's durable inbox. Like ./objectives.ts, every write assumes the caller holds a transaction (StateDb.write).

/** A deadline is a future alarm, not a decision Mouth already owes: it never counts as pending work on a goal. */
const DEADLINE_KEY = "deadline:";
export const pendingDecisionSql = `done_at IS NULL AND event_key NOT GLOB '${DEADLINE_KEY}*'`;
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

/** Returns claimed items to the queue: the given `ids`, or every unfinished claim `except` those a live turn still holds. */
export function releaseClaimedInbox(db: DatabaseSync, { ids, except = [], dueAt }: {
  ids?: readonly number[]; except?: readonly number[]; dueAt?: number;
} = {}): number {
  return Number(db.prepare(`UPDATE inbox SET claimed_at = NULL, due_at = COALESCE(?, due_at) WHERE done_at IS NULL AND claimed_at IS NOT NULL
    AND id ${ids ? "IN" : "NOT IN"} (SELECT value FROM json_each(?))`).run(dueAt ?? null, JSON.stringify(ids ?? except)).changes);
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
 * Queues the wake a finished assignment owes Mouth. Joined-`all` siblings wake it once, when the last one ends; a
 * blocked or failed sibling wakes it right away. The payload snapshots the whole group at that moment.
 */
export function enqueueRunEnded(db: DatabaseSync, run: ChildRunRecord, siblings: readonly ChildRunRecord[], conversationId: string, now: number): boolean {
  const { runId, assignmentGroupId: groupId, structuredReport } = run;
  const joined = groupId !== undefined && run.assignmentJoinMode === "all";
  const complete = siblings.every(({ status }) => status !== "running");
  const urgent = run.status === "failed" || run.status === "interrupted"
    || structuredReport?.outcome === "blocked" || structuredReport?.outcome === "failed";
  if (joined && !complete && !urgent) return false;
  return enqueueInboxItem(db, {
    conversationId, kind: "run_ended", eventKey: joined && complete ? `run_ended:group:${groupId}` : `run_ended:${runId}`,
    objectiveId: run.objectiveId, runId, dueAt: now, now,
    payload: {
      blockerClaimed: joined && complete
        ? siblings.some(sibling => !sibling.resolution && sibling.structuredReport?.outcome === "blocked")
        : structuredReport?.outcome === "blocked",
      ...(groupId && { assignmentGroupId: groupId }),
      assignments: siblings.map(({ runId, label, status, structuredReport }) => ({ runId, label, status, outcome: structuredReport?.outcome ?? null })),
    },
  });
}
