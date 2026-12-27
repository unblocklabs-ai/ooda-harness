import { randomUUID } from "node:crypto";
import type { DatabaseSync, SQLInputValue } from "node:sqlite";
import type { ConversationRecord, ObjectiveBlockerKind, Principal } from "@unblocklabs/ooda-sdk";
import { rawPrincipal } from "../identities.ts";
import {
  objectiveBlockerKinds, objectiveStatuses,
  type ChildRunRecord, type ObjectiveAuthorityCeiling, type ObjectiveConversationLink, type ObjectiveNoteRecord,
  type ObjectiveRecord, type ObjectiveSource, type ObjectiveStatus, type ObjectiveTerminalOutcome,
} from "../types.ts";
import {
  armCheckIn, enqueueInboxItem, enqueueRunEnded, nextCheckInAt, pendingDecisionSql, replacePendingCheckpoint, settleIdleCheckIns, settleObjectiveInbox,
} from "./inbox.ts";
import { isLedgerOrchestrator, LEDGER_SCOPE_SQL, listObjectiveRuns } from "./ledger.ts";
import { numberOrNull, parseJsonOrNull, sqlLimit, textOrNull, type Row } from "./records.ts";
import { objectiveActiveStatusSql } from "./schema.ts";

// Every function here assumes the caller already holds a write transaction (StateDb.write).

export const HARNESS_AUTHOR = "harness";

export type ObjectiveConflictCode =
  | "not_found" | "cancelled" | "attempt_running" | "version_mismatch" | "invalid_transition" | "invalid_input";

export class ObjectiveConflictError extends Error {
  readonly code: ObjectiveConflictCode;
  readonly objectiveId: string | null;

  constructor(code: ObjectiveConflictCode, objectiveId: string | null, message: string) {
    super(message);
    this.name = "ObjectiveConflictError";
    this.code = code;
    this.objectiveId = objectiveId;
  }
}

type Origin = {
  originConversationId: string;
  originMedium: string | null;
  originAccountId: string | null;
  originChannelId: string | null;
  originThreadId: string | null;
  originChatType: string;
  originPrincipal: Principal;
  authorityCeiling: ObjectiveAuthorityCeiling;
};

/** The route of an objective born in `conversation`; its principal and authority are set separately. */
export function originFromConversation(conversation: ConversationRecord) {
  return {
    originConversationId: conversation.conversationId, originMedium: conversation.medium,
    originAccountId: conversation.accountId, originChannelId: conversation.nativeChannelId,
    originThreadId: conversation.threadId, originChatType: conversation.chatType,
  } satisfies Partial<Origin>;
}

type Blocker = Partial<Pick<ObjectiveRecord, "blockerKind" | "blockerSummary" | "unblockHint" | "waitingOn">>;

/** What the user asked for and the effort they committed to. */
export type Commitment = Partial<Pick<ObjectiveRecord, "deliverables" | "mustKeep" | "nonGoals" | "continueUntil" | "deadlineAt" | "checkInEveryMs">>;

export type CreateObjectiveInput = Origin & Blocker & Commitment & {
  /** The user's verbatim request; `amend` can correct or clear it. */
  originalRequest?: string | null;
  objectiveId?: string;
  source?: ObjectiveSource;
  cronJobId?: string | null;
  cronJobInstanceId?: string | null;
  dedupeKey?: string | null;
  title: string;
  objective: string;
  status?: Extract<ObjectiveStatus, "open" | "blocked">;
  latestRunId?: string | null;
  nextCheckAt?: number | null;
  author?: string;
  authorAuthority?: unknown;
  now: number;
};

/** Objective binding accepted by StateDb.createChildRun, applied inside its transaction. */
export type ChildRunObjectiveInput = Origin & Commitment & Pick<CreateObjectiveInput, "originalRequest" | "cronJobId" | "cronJobInstanceId" | "dedupeKey"> & {
  mode: "create" | "resume";
  objectiveId?: string;
  title: string;
  objective: string;
  expectedVersion?: number;
  /** The first check-in on this pass; null or absent follows the goal's cadence. */
  checkInAt?: number | null;
  /** Passes a goal may use; 0 = unlimited. Parallel assignments of one group are one pass. */
  maxIterations?: number;
};

export type ObjectiveNoteInput = {
  objectiveId: string;
  kind: string;
  author: string;
  authorAuthority?: unknown;
  conversationId?: string | null;
  runId?: string | null;
  summary: string;
  detail?: unknown;
  now: number;
};

export type ObjectiveListFilter = {
  statuses?: readonly ObjectiveStatus[];
  /** Origin or linked conversation. */
  conversationId?: string;
  originConversationId?: string;
  includeParked?: boolean;
  cronJobId?: string;
  dedupeKey?: string;
  limit?: number; // 0 = all
};

export type ObjectiveUpdateInput = Blocker & Commitment & {
  /** With a closing `status`; defaults to that status. */
  terminalOutcome?: ObjectiveTerminalOutcome;
  /** Director `wait`: replaces the goal's pending timer. Mouth wakes then; null waits on an event alone. */
  wakeAt?: number | null;
  /** The next check-in on running work; null drops it and returns to the goal's cadence. */
  checkInAt?: number | null;
  objectiveId: string;
  expectedVersion?: number;
  now: number;
  author: string;
  authorAuthority?: unknown;
  conversationId?: string | null;
  runId?: string | null;
  status?: ObjectiveStatus;
  /** true parks, false unparks. */
  park?: boolean;
  title?: string;
  objective?: string;
  /** null clears it. */
  originalRequest?: string | null;
  nextCheckAt?: number | null;
  linkConversationId?: string;
  note?: string;
  noteKind?: string;
  noteDetail?: unknown;
};

const statusSet = new Set<string>(objectiveStatuses);
const blockerSet = new Set<string>(objectiveBlockerKinds);
/** Every caller aliases `objectives` as `o`. */
const runningChild = "EXISTS (SELECT 1 FROM child_runs c WHERE c.objective_id = o.objective_id AND c.status = 'running')";

function json(value: unknown): string | null {
  return value === undefined || value === null ? null : JSON.stringify(value);
}

function requireText(value: string, field: string, objectiveId: string | null = null): string {
  const text = value.trim();
  if (!text) throw new ObjectiveConflictError("invalid_input", objectiveId, `Objective ${field} must not be empty`);
  return text;
}

function blockerKind(value: unknown): ObjectiveBlockerKind | null {
  return typeof value === "string" && blockerSet.has(value) ? value as ObjectiveBlockerKind : null;
}

function mapObjective(row: Row): ObjectiveRecord {
  return {
    objectiveId: String(row.objective_id), source: String(row.source) as ObjectiveSource,
    cronJobId: textOrNull(row.cron_job_id), cronJobInstanceId: textOrNull(row.cron_job_instance_id), dedupeKey: textOrNull(row.dedupe_key),
    version: Number(row.version), episode: Number(row.episode), title: String(row.title), objective: String(row.objective),
    status: String(row.status) as ObjectiveStatus, parkedAt: numberOrNull(row.parked_at),
    blockerKind: blockerKind(row.blocker_kind), blockerSummary: textOrNull(row.blocker_summary),
    unblockHint: textOrNull(row.unblock_hint), waitingOn: textOrNull(row.waiting_on),
    originConversationId: String(row.origin_conversation_id), originMedium: textOrNull(row.origin_medium),
    originAccountId: textOrNull(row.origin_account_id), originChannelId: textOrNull(row.origin_channel_id),
    originThreadId: textOrNull(row.origin_thread_id), originChatType: String(row.origin_chat_type),
    originPrincipal: (parseJsonOrNull(row.origin_principal_json) ?? {}) as Principal,
    authorityCeiling: (parseJsonOrNull(row.authority_ceiling_json) ?? {}) as ObjectiveAuthorityCeiling,
    latestRunId: textOrNull(row.latest_run_id), autoAttemptCount: Number(row.auto_attempt_count),
    lastProgressAt: Number(row.last_progress_at), nextCheckAt: numberOrNull(row.next_check_at),
    lastCheckedAt: numberOrNull(row.last_checked_at), lastOutreachAt: numberOrNull(row.last_outreach_at),
    outreachCount: Number(row.outreach_count), finalCheckinSentAt: numberOrNull(row.final_checkin_sent_at),
    createdAt: Number(row.created_at), updatedAt: Number(row.updated_at), closedAt: numberOrNull(row.closed_at),
    originalRequest: textOrNull(row.original_request), deliverables: (parseJsonOrNull(row.deliverables) ?? []) as string[],
    mustKeep: (parseJsonOrNull(row.must_keep) ?? []) as string[], nonGoals: (parseJsonOrNull(row.non_goals) ?? []) as string[],
    checkInEveryMs: numberOrNull(row.check_in_every_ms),
    continueUntil: numberOrNull(row.continue_until), deadlineAt: numberOrNull(row.deadline_at),
    iterationCount: Number(row.iteration_count), terminalOutcome: textOrNull(row.terminal_outcome) as ObjectiveTerminalOutcome | null,
  };
}

function mapNote(row: Row): ObjectiveNoteRecord {
  return {
    noteId: Number(row.note_id), objectiveId: String(row.objective_id), kind: String(row.kind), author: String(row.author),
    authorAuthority: parseJsonOrNull(row.author_authority_json), conversationId: textOrNull(row.conversation_id),
    runId: textOrNull(row.run_id), summary: String(row.summary), detail: parseJsonOrNull(row.detail_json), createdAt: Number(row.created_at),
  };
}

function mapLink(row: Row): ObjectiveConversationLink {
  return {
    objectiveId: String(row.objective_id), conversationId: String(row.conversation_id),
    role: String(row.role), linkedAt: Number(row.linked_at),
  };
}

// --- Reads ---

/** Open or blocked and not parked: still live work Mouth and watches may act on. */
export function isActiveObjective(objective: Pick<ObjectiveRecord, "status" | "parkedAt">): boolean {
  return objective.parkedAt === null && (objective.status === "open" || objective.status === "blocked");
}

export function getObjective(db: DatabaseSync, objectiveId: string): ObjectiveRecord | null {
  const row = db.prepare("SELECT * FROM objectives WHERE objective_id = ?").get(objectiveId);
  return row ? mapObjective(row) : null;
}

export function getObjectiveForRun(db: DatabaseSync, runId: string): ObjectiveRecord | null {
  const row = db.prepare(`SELECT o.* FROM child_runs c JOIN objectives o ON o.objective_id = c.objective_id
    WHERE c.run_id = ?`).get(runId);
  return row ? mapObjective(row) : null;
}

export function listObjectives(db: DatabaseSync, filter: ObjectiveListFilter = {}): ObjectiveRecord[] {
  const { statuses, conversationId, originConversationId, includeParked = true, cronJobId, dedupeKey, limit } = filter;
  const where: string[] = [];
  const args: SQLInputValue[] = [];
  if (statuses) {
    if (!statuses.length) return [];
    where.push(`o.status IN (${statuses.map(() => "?").join(", ")})`);
    args.push(...statuses);
  }
  if (conversationId !== undefined) {
    // Deduplicated UNION lets both idx_objectives_origin_conv and idx_objective_conversations_conv seek.
    where.push(`o.objective_id IN (
      SELECT objective_id FROM objectives WHERE origin_conversation_id = ?
      UNION
      SELECT objective_id FROM objective_conversations WHERE conversation_id = ?
    )`);
    args.push(conversationId, conversationId);
  }
  if (originConversationId !== undefined) {
    where.push("o.origin_conversation_id = ?");
    args.push(originConversationId);
  }
  if (!includeParked) where.push("o.parked_at IS NULL");
  if (cronJobId !== undefined) {
    where.push("o.cron_job_id = ?");
    args.push(cronJobId);
  }
  if (dedupeKey !== undefined) {
    where.push("o.dedupe_key = ?");
    args.push(dedupeKey.trim());
  }
  return db.prepare(`SELECT o.* FROM objectives o ${where.length ? `WHERE ${where.join(" AND ")}` : ""}
    ORDER BY o.updated_at DESC, o.objective_id LIMIT ?`).all(...args, sqlLimit(limit)).map(mapObjective);
}

export function listObjectiveNotes(db: DatabaseSync, objectiveId: string, limit = 0): ObjectiveNoteRecord[] {
  // Newest `limit` notes, returned oldest first for prompt rendering.
  return db.prepare("SELECT * FROM objective_notes WHERE objective_id = ? ORDER BY note_id DESC LIMIT ?")
    .all(objectiveId, sqlLimit(limit)).reverse().map(mapNote);
}

/** Whether `originalRequest` was edited after the goal began, so it is no longer the user's verbatim text. */
export function isRequestAmended(db: DatabaseSync, objectiveId: string): boolean {
  return !!db.prepare("SELECT 1 FROM objective_notes WHERE objective_id = ? AND json_type(detail_json, '$.patch.original_request') IS NOT NULL LIMIT 1")
    .get(objectiveId);
}

export function listObjectiveConversations(db: DatabaseSync, objectiveId: string): ObjectiveConversationLink[] {
  return db.prepare("SELECT * FROM objective_conversations WHERE objective_id = ? ORDER BY linked_at, conversation_id")
    .all(objectiveId).map(mapLink);
}

/** All objective IDs linked to a single conversation (indexed on `idx_objective_conversations_conv`). */
export function listLinkedObjectiveIdsForConversation(db: DatabaseSync, conversationId: string): Set<string> {
  const rows = db.prepare("SELECT objective_id FROM objective_conversations WHERE conversation_id = ?").all(conversationId);
  return new Set(rows.map((row) => String(row.objective_id)));
}

function requireObjective(db: DatabaseSync, objectiveId: string): ObjectiveRecord {
  const objective = getObjective(db, objectiveId);
  if (!objective) throw new ObjectiveConflictError("not_found", objectiveId, `Unknown objective ${objectiveId}`);
  return objective;
}

function assertVersion(current: ObjectiveRecord, expectedVersion: number | undefined): void {
  if (expectedVersion !== undefined && expectedVersion !== current.version) {
    throw new ObjectiveConflictError("version_mismatch", current.objectiveId,
      `Objective ${current.objectiveId} is at version ${current.version}, expected ${expectedVersion}`);
  }
}

/** Only a new pass reopens a cancelled objective; nothing edits it before that. */
function assertNotCancelled(current: ObjectiveRecord): void {
  if (current.status === "cancelled") {
    throw new ObjectiveConflictError("cancelled", current.objectiveId, `Objective ${current.objectiveId} is cancelled; use continue to reopen it`);
  }
}

// --- Primitive writes ---

export function addObjectiveNote(db: DatabaseSync, note: ObjectiveNoteInput): ObjectiveNoteRecord {
  const row = db.prepare(`INSERT INTO objective_notes
    (objective_id, kind, author, author_authority_json, conversation_id, run_id, summary, detail_json, created_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING *`)
    .get(note.objectiveId, requireText(note.kind, "note kind", note.objectiveId), requireText(note.author, "note author", note.objectiveId),
      json(note.authorAuthority), note.conversationId ?? null, note.runId ?? null,
      requireText(note.summary, "note summary", note.objectiveId), json(note.detail), note.now);
  return mapNote(row!);
}

/** A link records relevance only; it never grants read or control authority. */
function linkObjectiveConversation(
  db: DatabaseSync, objectiveId: string, conversationId: string, now: number, role = "linked",
): boolean {
  return db.prepare(`INSERT INTO objective_conversations (objective_id, conversation_id, role, linked_at)
    VALUES (?, ?, ?, ?) ON CONFLICT(objective_id, conversation_id) DO NOTHING`)
    .run(objectiveId, conversationId, role, now).changes > 0;
}

type Patch = Partial<Record<
  | "status" | "parked_at" | "blocker_kind" | "blocker_summary" | "unblock_hint" | "waiting_on" | "title" | "objective"
  | "latest_run_id" | "last_progress_at" | "next_check_at" | "dedupe_key"
  | "closed_at" | "original_request"
  | "deliverables" | "must_keep" | "non_goals" | "check_in_every_ms" | "continue_until" | "deadline_at" | "iteration_count" | "terminal_outcome",
  SQLInputValue
>>;

/** Version-checked single-row update. Returns null when another writer won the race. */
function patchObjective(db: DatabaseSync, current: ObjectiveRecord, patch: Patch, now: number): ObjectiveRecord | null {
  const entries = Object.entries(patch).filter(([, value]) => value !== undefined) as [string, SQLInputValue][];
  const sets = entries.map(([column]) => `${column} = ?`);
  const row = db.prepare(`UPDATE objectives SET ${[...sets, "version = version + 1", "updated_at = ?"].join(", ")}
    WHERE objective_id = ? AND version = ? RETURNING *`)
    .get(...entries.map(([, value]) => value), now, current.objectiveId, current.version);
  return row ? mapObjective(row) : null;
}

function mustPatch(db: DatabaseSync, current: ObjectiveRecord, patch: Patch, now: number): ObjectiveRecord {
  const next = patchObjective(db, current, patch, now);
  if (!next) throw new ObjectiveConflictError("version_mismatch", current.objectiveId, `Objective ${current.objectiveId} changed concurrently`);
  return next;
}

const clearedBlocker = { blocker_kind: null, blocker_summary: null, unblock_hint: null, waiting_on: null } satisfies Patch;

function blockerPatch(blocker: Blocker | null | undefined, fallbackKind: ObjectiveBlockerKind | null = null): Patch {
  return {
    blocker_kind: blockerKind(blocker?.blockerKind) ?? fallbackKind,
    blocker_summary: blocker?.blockerSummary?.trim() || null,
    unblock_hint: blocker?.unblockHint?.trim() || null,
    waiting_on: blocker?.waitingOn?.trim() || null,
  };
}

/** An empty list clears its field. */
const listPatch = (items: string[] | undefined) => items && (items.length ? json(items) : null);

function commitmentPatch({ deliverables, mustKeep, nonGoals, continueUntil, deadlineAt, checkInEveryMs }: Commitment): Patch {
  return { deliverables: listPatch(deliverables), must_keep: listPatch(mustKeep), non_goals: listPatch(nonGoals),
    continue_until: continueUntil, deadline_at: deadlineAt, check_in_every_ms: checkInEveryMs };
}

type DedupeScope = Pick<CreateObjectiveInput, "originConversationId" | "cronJobId" | "cronJobInstanceId">;
function dedupeKeyTaken(db: DatabaseSync, { originConversationId, cronJobId, cronJobInstanceId }: DedupeScope, dedupeKey: string): boolean {
  if (cronJobId) {
    return !!db.prepare(`SELECT 1 FROM objectives WHERE dedupe_key = ?
      AND cron_job_id = ? AND cron_job_instance_id IS ? AND status IN ${objectiveActiveStatusSql}`)
      .get(dedupeKey, cronJobId, cronJobInstanceId ?? null);
  }
  return !!db.prepare(`SELECT 1 FROM objectives WHERE dedupe_key = ? AND origin_conversation_id = ?
    AND cron_job_id IS NULL AND cron_job_instance_id IS NULL AND status IN ${objectiveActiveStatusSql}`)
    .get(dedupeKey, originConversationId);
}

/** A closed goal gives its key up to the active one that has since taken it, so reopening never fails on the key. */
function reopenedKey(db: DatabaseSync, objective: ObjectiveRecord): Patch {
  const { status, dedupeKey } = objective;
  return dedupeKey !== null && status !== "open" && status !== "blocked" && dedupeKeyTaken(db, objective, dedupeKey)
    ? { dedupe_key: null } : {};
}

// --- Creation & attempts ---

export function createObjective(db: DatabaseSync, input: CreateObjectiveInput): ObjectiveRecord {
  const objectiveId = input.objectiveId ?? randomUUID();
  const title = requireText(input.title, "title", objectiveId);
  const objective = requireText(input.objective, "objective", objectiveId);
  const status = input.status ?? "open";
  const blocker = status === "blocked" ? blockerPatch(input) : clearedBlocker;
  const { now } = input;
  const dedupeKey = input.dedupeKey?.trim() || null;
  if (dedupeKey && dedupeKeyTaken(db, input, dedupeKey)) {
    throw new ObjectiveConflictError("invalid_input", null, `Another active objective in this conversation already uses dedupeKey ${dedupeKey}`);
  }
  const row = db.prepare(`INSERT INTO objectives (
      objective_id, source, cron_job_id, cron_job_instance_id, version, episode, title, objective, status,
      blocker_kind, blocker_summary, unblock_hint, waiting_on,
      origin_conversation_id, origin_medium, origin_account_id, origin_channel_id, origin_thread_id, origin_chat_type,
      origin_principal_json, authority_ceiling_json, latest_run_id, auto_attempt_count, last_progress_at, next_check_at,
      outreach_count, created_at, updated_at, original_request, deliverables, continue_until, deadline_at, dedupe_key,
      must_keep, non_goals, check_in_every_ms
    ) VALUES (?, ?, ?, ?, 1, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING *`)
    .get(objectiveId, input.source ?? "orchestrator", input.cronJobId ?? null, input.cronJobInstanceId ?? null,
      title, objective, status, blocker.blocker_kind ?? null, blocker.blocker_summary ?? null, blocker.unblock_hint ?? null,
      blocker.waiting_on ?? null, input.originConversationId, input.originMedium, input.originAccountId, input.originChannelId,
      input.originThreadId, input.originChatType, JSON.stringify(rawPrincipal(input.originPrincipal)),
      JSON.stringify(input.authorityCeiling), input.latestRunId ?? null, now, input.nextCheckAt ?? null, now, now,
      input.originalRequest?.trim() ? input.originalRequest : null, input.deliverables?.length ? json(input.deliverables) : null,
      input.continueUntil ?? null, input.deadlineAt ?? null, dedupeKey,
      listPatch(input.mustKeep) ?? null, listPatch(input.nonGoals) ?? null, input.checkInEveryMs ?? null);
  linkObjectiveConversation(db, objectiveId, input.originConversationId, now, "origin");
  addObjectiveNote(db, {
    objectiveId, kind: "created", author: input.author ?? HARNESS_AUTHOR, authorAuthority: input.authorAuthority,
    conversationId: input.originConversationId, runId: input.latestRunId ?? null, summary: `Objective created: ${title}`,
    detail: { source: input.source ?? "orchestrator", status }, now,
  });
  return mapObjective(row!);
}

/**
 * Binds a just-inserted child run to a new or resumed objective. Runs inside createChildRun's transaction;
 * any throw rolls back the spawn. Idempotent for a replayed spawn of the same run.
 */
export function bindChildRunObjective(
  db: DatabaseSync, child: Pick<ChildRunRecord, "runId" | "childSessionId" | "assignmentGroupId">, childConversationId: string,
  input: ChildRunObjectiveInput, now: number,
): ObjectiveRecord {
  const bound = db.prepare("SELECT objective_id FROM child_runs WHERE run_id = ?").get(child.runId);
  if (bound?.objective_id != null) {
    const existing = requireObjective(db, String(bound.objective_id));
    if (input.mode === "resume" && input.objectiveId !== existing.objectiveId) {
      throw new ObjectiveConflictError("invalid_input", input.objectiveId ?? null, `Run ${child.runId} is bound to another objective`);
    }
    return existing;
  }
  const author = HARNESS_AUTHOR;
  let objective: ObjectiveRecord;
  let joinsPass = false;
  if (input.mode === "create") {
    objective = createObjective(db, { ...input, objectiveId: undefined, source: "orchestrator", latestRunId: child.runId, now });
  } else {
    if (!input.objectiveId) throw new ObjectiveConflictError("invalid_input", null, "Resuming an objective requires objectiveId");
    const current = requireObjective(db, input.objectiveId);
    assertVersion(current, input.expectedVersion);
    joinsPass = child.assignmentGroupId !== undefined && listObjectiveRuns(db, current.objectiveId, child.assignmentGroupId).length > 0;
    const { maxIterations = 0 } = input;
    if (!joinsPass && maxIterations > 0 && current.iterationCount + 1 >= maxIterations) {
      throw new ObjectiveConflictError("invalid_transition", current.objectiveId,
        `This objective already used its ${maxIterations} passes (objectives.director.maxIterations). Finish it, or wait for the user.`);
    }
    objective = mustPatch(db, current, {
      status: "open", ...clearedBlocker, parked_at: null, closed_at: null,
      latest_run_id: child.runId, next_check_at: null, last_progress_at: now,
      terminal_outcome: null, ...reopenedKey(db, current),
      ...(!joinsPass && { iteration_count: current.iterationCount + 1 }), ...commitmentPatch(input),
    }, now);
    settleObjectiveInbox(db, objective.objectiveId, now, false);
    linkObjectiveConversation(db, objective.objectiveId, input.originConversationId, now);
  }
  linkObjectiveConversation(db, objective.objectiveId, childConversationId, now, "attempt");
  db.prepare("UPDATE child_runs SET objective_id = ? WHERE run_id = ?").run(objective.objectiveId, child.runId);
  // A parallel sibling joins the check-in its pass already set.
  if (!joinsPass) armCheckIn(db, objective, now, input.checkInAt);
  addObjectiveNote(db, {
    objectiveId: objective.objectiveId, kind: "attempt_started", author, conversationId: input.originConversationId,
    runId: child.runId, summary: "Attempt started",
    detail: { childSessionId: child.childSessionId, mode: input.mode }, now,
  });
  return objective;
}

/** Settle finished assignments, including any that finish after the close. */
function settleClosedRuns(db: DatabaseSync, goal: ObjectiveRecord, now: number, note?: string) {
  db.prepare(`UPDATE child_runs SET resolution = ?, resolution_note = ?, resolved_at = ?
    WHERE objective_id = ? AND status <> 'running' AND resolution IS NULL AND ${LEDGER_SCOPE_SQL}`)
    .run(goal.status === "cancelled" ? "dismissed" : "resolved", note ?? "Objective closed", now, goal.objectiveId);
}

/** The goal stays exactly as Mouth left it, and the wake Mouth is owed is queued atomically. */
export function recordDirectedRunEnded(
  db: DatabaseSync, child: ChildRunRecord, now: number, opts?: Parameters<typeof enqueueRunEnded>[5],
): ObjectiveRecord | null {
  const current = getObjectiveForRun(db, child.runId);
  if (!current || child.status === "running") return null;
  const { structuredReport: report } = child;
  addObjectiveNote(db, {
    objectiveId: current.objectiveId, kind: "attempt_ended", author: HARNESS_AUTHOR, runId: child.runId,
    summary: terminalSummary(child.status), detail: { runStatus: child.status, report: report ?? null }, now,
  });
  settleIdleCheckIns(db, now, current.objectiveId);
  if (current.status === "achieved" || current.status === "cancelled") {
    settleClosedRuns(db, current, now);
    return current;
  }
  const next = mustPatch(db, current, { last_progress_at: now, ...(current.status !== "blocked" && { next_check_at: null }) }, now);
  const parent = db.prepare("SELECT conversation_id FROM sessions WHERE session_id = ?").get(child.parentSessionId);
  if (parent && isLedgerOrchestrator(child)) {
    const siblings = child.assignmentGroupId ? listObjectiveRuns(db, current.objectiveId, child.assignmentGroupId) : [child];
    enqueueRunEnded(db, { ...child, objectiveId: current.objectiveId }, siblings, String(parent.conversation_id), now, opts);
  }
  return next;
}

export type CheckpointInput = { summary: string; question?: string; options?: string[]; phase?: string | null; wakeParent: boolean };

/** A running assignment asks Mouth to look: kept on the goal and, unless told not to, queued for a Mouth turn
 * (the newest one, if Mouth has not seen the last). The run goes on. */
export function recordCheckpoint(db: DatabaseSync, child: ChildRunRecord, { wakeParent, ...input }: CheckpointInput, now: number): boolean {
  const current = getObjectiveForRun(db, child.runId);
  const parent = db.prepare("SELECT conversation_id FROM sessions WHERE session_id = ?").get(child.parentSessionId);
  if (!current || !parent) return false;
  const conversationId = String(parent.conversation_id);
  const { noteId } = addObjectiveNote(db, { objectiveId: current.objectiveId, kind: "checkpoint", author: `child:${child.runId}`,
    conversationId, runId: child.runId, summary: input.summary, detail: input, now });
  if (!wakeParent || !isActiveObjective(current)) return false;
  const payload = { label: child.label, ...input };
  return replacePendingCheckpoint(db, current.objectiveId, child.runId, payload, now) || enqueueInboxItem(db, { conversationId, kind: "checkpoint",
    eventKey: `checkpoint:${current.objectiveId}:${child.runId}:${noteId}`, objectiveId: current.objectiveId, runId: child.runId, dueAt: now, now, payload });
}

/** The handled items' recurring check-ins repeat, unless the turn already set the next one or the goal has nothing left to look at. */
export function rearmCheckIns(db: DatabaseSync, handledIds: readonly number[], now: number): void {
  const due = db.prepare(`SELECT * FROM objectives o WHERE o.status IN ${objectiveActiveStatusSql} AND o.parked_at IS NULL AND o.check_in_every_ms > 0
    AND ${runningChild} AND o.objective_id IN (SELECT objective_id FROM inbox WHERE kind = 'check_in' AND id IN (SELECT value FROM json_each(?)))`)
    .all(JSON.stringify(handledIds)).map(mapObjective);
  for (const objective of due) if (nextCheckInAt(db, objective.objectiveId) === null) armCheckIn(db, objective, now);
}

/**
 * Open goals nobody is working on, waiting for, or about to decide: each is one silent stop away from being forgotten.
 * Only goals of a conversation Mouth talks in: one opened inside a child or background session is not Mouth's to decide.
 * `ignoreInboxIds` are items the asking turn itself holds.
 */
export function listUndecidedObjectives(db: DatabaseSync, opts: { objectiveIds?: readonly string[]; ignoreInboxIds?: readonly number[] } = {}): ObjectiveRecord[] {
  return db.prepare(`SELECT o.* FROM objectives o WHERE o.status = 'open' AND o.parked_at IS NULL AND o.next_check_at IS NULL
      AND EXISTS (SELECT 1 FROM conversations c WHERE c.conversation_id = o.origin_conversation_id
        AND c.medium NOT IN ('subagent', 'cron', 'heartbeat', 'internal', 'api'))
      AND (o.source <> 'manual' OR EXISTS (SELECT 1 FROM child_runs WHERE objective_id = o.objective_id))
      AND NOT ${runningChild} ${opts.objectiveIds ? "AND o.objective_id IN (SELECT value FROM json_each(:ids))" : ""}
      AND NOT EXISTS (SELECT 1 FROM inbox WHERE objective_id = o.objective_id AND ${pendingDecisionSql}
        AND id NOT IN (SELECT value FROM json_each(:ignore)))
    ORDER BY o.created_at, o.objective_id`)
    .all({ ignore: JSON.stringify(opts.ignoreInboxIds ?? []), ...(opts.objectiveIds && { ids: JSON.stringify(opts.objectiveIds) }) }).map(mapObjective);
}

/** Moves due `next_check_at` schedules (fired watches and legacy rechecks) into Mouth's inbox. */
export function enqueueScheduledChecks(db: DatabaseSync, now: number): void {
  const due = db.prepare(`UPDATE objectives SET next_check_at = NULL, version = version + 1, updated_at = :now
    WHERE status IN ${objectiveActiveStatusSql} AND parked_at IS NULL AND next_check_at <= :now RETURNING *`).all({ now }).map(mapObjective);
  for (const { objectiveId, originConversationId: conversationId, source, version } of due) {
    // Notes can belong to a private conversation. Only the event kind crosses into the origin's prompt.
    const [note] = listObjectiveNotes(db, objectiveId, 1);
    const kind = note?.kind === "watch_fired" ? "watch_fired" : source === "cron" ? "cron_result" : "timer";
    enqueueInboxItem(db, { conversationId, kind, eventKey: `${kind}:${objectiveId}:${version}`, objectiveId, dueAt: now, now });
  }
}

function terminalSummary(runStatus: ChildRunRecord["status"]): string {
  switch (runStatus) {
    case "completed": return "Attempt completed";
    case "killed": return "Attempt killed";
    case "interrupted": return "Attempt interrupted";
    default: return "Attempt failed";
  }
}

export function updateObjective(
  db: DatabaseSync, input: ObjectiveUpdateInput,
): { objective: ObjectiveRecord; changed: boolean; note: ObjectiveNoteRecord | null } {
  const current = requireObjective(db, input.objectiveId);
  const { now } = input;
  assertVersion(current, input.expectedVersion);
  assertNotCancelled(current);
  if (input.status !== undefined && !statusSet.has(input.status)) {
    throw new ObjectiveConflictError("invalid_input", current.objectiveId, `Unknown objective status ${String(input.status)}`);
  }
  if (input.blockerKind != null && !blockerSet.has(input.blockerKind)) {
    throw new ObjectiveConflictError("invalid_input", current.objectiveId, `Unknown blocker kind ${String(input.blockerKind)}`);
  }
  const status = input.status ?? current.status;
  const statusChanged = status !== current.status;
  const closed = status === "achieved" || status === "cancelled";
  const patch: Patch = {};
  if (input.title !== undefined) patch.title = requireText(input.title, "title", current.objectiveId);
  if (input.objective !== undefined) patch.objective = requireText(input.objective, "objective", current.objectiveId);
  if (input.originalRequest !== undefined) {
    const request = input.originalRequest?.trim() ? input.originalRequest : null;
    if (request !== current.originalRequest) patch.original_request = request;
  }
  if (statusChanged) {
    patch.status = status;
    patch.last_progress_at = now;
    patch.closed_at = closed ? now : null;
    patch.terminal_outcome = closed ? input.terminalOutcome ?? status : null;
    if (closed) patch.next_check_at = null;
    if (status !== "blocked") Object.assign(patch, clearedBlocker);
    if (!closed) Object.assign(patch, reopenedKey(db, current));
  }
  Object.assign(patch, commitmentPatch(input));
  const blockerFields = { blockerKind: "blocker_kind", blockerSummary: "blocker_summary", unblockHint: "unblock_hint", waitingOn: "waiting_on" } as const;
  for (const [field, column] of Object.entries(blockerFields) as [keyof typeof blockerFields, typeof blockerFields[keyof typeof blockerFields]][]) {
    if (input[field] !== undefined) patch[column] = typeof input[field] === "string" ? input[field].trim() || null : null;
  }
  const parked = input.park ?? (current.parkedAt !== null);
  if (!closed && parked !== (current.parkedAt !== null)) {
    Object.assign(patch, { parked_at: parked ? now : null, next_check_at: null, last_progress_at: now });
  }
  if (input.nextCheckAt !== undefined) {
    if (input.nextCheckAt !== null && (closed || parked)) {
      throw new ObjectiveConflictError("invalid_transition", current.objectiveId,
        `Cannot schedule a check for a ${parked ? "parked" : status} objective`);
    }
    patch.next_check_at = input.nextCheckAt === null ? null : Math.round(input.nextCheckAt);
  }
  const changed = Object.values(patch).some((value) => value !== undefined);
  const objective = changed ? mustPatch(db, current, patch, now) : current;
  if (closed) settleClosedRuns(db, objective, now, input.note);
  if (closed || parked || input.wakeAt !== undefined || statusChanged) settleObjectiveInbox(db, current.objectiveId, now, closed || parked);
  if (typeof input.wakeAt === "number") enqueueInboxItem(db, {
    conversationId: current.originConversationId, kind: "timer", eventKey: `timer:${current.objectiveId}:${objective.version}`,
    objectiveId: current.objectiveId, dueAt: input.wakeAt, now,
    payload: input.conversationId === current.originConversationId ? { waitReason: objective.blockerSummary } : {},
  });
  if (input.checkInAt !== undefined || input.checkInEveryMs !== undefined) {
    if ((input.checkInAt || input.checkInEveryMs) && (closed || parked)) {
      throw new ObjectiveConflictError("invalid_transition", current.objectiveId, `Cannot schedule a check-in for a ${parked ? "parked" : status} objective`);
    }
    const running = !!db.prepare("SELECT 1 FROM child_runs WHERE objective_id = ? AND status = 'running' LIMIT 1").get(current.objectiveId);
    if (input.checkInAt && !running) {
      throw new ObjectiveConflictError("invalid_transition", current.objectiveId,
        "Nothing is running on this objective to check in on: pass checkInAt to continue, or use wait");
    }
    // Without running work only the cadence is kept, for the next pass.
    if (running) armCheckIn(db, objective, now, input.checkInAt);
  }
  if (input.linkConversationId !== undefined) {
    linkObjectiveConversation(db, current.objectiveId, input.linkConversationId, now);
  }
  const summary = input.note?.trim() || (statusChanged ? `Status ${current.status} → ${status}`
    : patch.original_request !== undefined ? "Original request amended" : "");
  const note = summary ? addObjectiveNote(db, {
    objectiveId: current.objectiveId, kind: input.noteKind ?? (statusChanged ? "status_changed" : "note"),
    author: input.author, authorAuthority: input.authorAuthority, conversationId: input.conversationId ?? null,
    runId: input.runId ?? null, summary, detail: input.noteDetail ?? (changed ? { patch } : undefined), now,
  }) : null;
  return { objective, changed, note };
}
