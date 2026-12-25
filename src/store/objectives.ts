import { randomUUID } from "node:crypto";
import type { DatabaseSync, SQLInputValue } from "node:sqlite";
import type { ConversationRecord, ObjectiveBlockerKind, ObjectiveJudgeResult, Principal } from "@unblocklabs/ooda-sdk";
import { rawPrincipal } from "../identities.ts";
import {
  objectiveBlockerKinds, objectiveStatuses,
  type ChildRunRecord, type ObjectiveAuthorityCeiling, type ObjectiveConversationLink, type ObjectiveNoteRecord,
  type ObjectiveOutcomeDeclaration, type ObjectiveRecord, type ObjectiveSource, type ObjectiveStatus, type ObjectiveTerminalOutcome,
} from "../types.ts";
import { enqueueInboxItem, enqueueRunEnded, pendingDecisionSql, settleObjectiveInbox } from "./inbox.ts";
import { isLedgerOrchestrator, LEDGER_SCOPE_SQL, listObjectiveRuns } from "./ledger.ts";
import { numberOrNull, parseJsonOrNull, sqlLimit, textOrNull, type Row } from "./records.ts";
import { objectiveActiveStatusSql } from "./schema.ts";

// Every function here assumes the caller already holds a write transaction (StateDb.write).
// Each objective row mutation bumps `version`, which is the optimistic CAS token for all
// asynchronous writers (judge verdicts, Steward claims, check-ins, tool updates).

export const HARNESS_AUTHOR = "harness";
export const RETRY_LIMIT_BLOCKER = "Reached autonomous retry limit without completing the objective";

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
type Commitment = Partial<Pick<ObjectiveRecord, "deliverables" | "continueUntil" | "deadlineAt">>;

export type CreateObjectiveInput = Origin & Blocker & Commitment & {
  /** The user's verbatim request. Written once, here. */
  originalRequest?: string | null;
  objectiveId?: string;
  source?: ObjectiveSource;
  cronJobId?: string | null;
  cronJobInstanceId?: string | null;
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
export type ChildRunObjectiveInput = Origin & Commitment & Pick<CreateObjectiveInput, "originalRequest"> & {
  mode: "create" | "resume";
  objectiveId?: string;
  title: string;
  objective: string;
  isAutoAttempt?: boolean;
  expectedVersion?: number;
  /** Mouth may run several assignments on one goal at once. */
  allowParallel?: boolean;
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

export type ObjectiveTerminalOptions = {
  now: number;
  judgeEnabled: boolean;
  initialCheckDelaySec: number;
  maxAutoAttempts: number; // 0 = unlimited
  /** The attempt's end only records evidence and queues Mouth's wake; the goal stays open. */
  director?: boolean;
};

export type JudgeVerdictInput = {
  objectiveId: string;
  expectedVersion: number;
  runId: string;
  verdict: ObjectiveJudgeResult;
  declaredOutcome: ObjectiveOutcomeDeclaration | null | undefined;
  minConfidence: number;
  now: number;
  initialCheckDelaySec: number;
  maxAutoAttempts: number; // 0 = unlimited
};

export type CronFailureObjectiveInput = Origin & {
  cronJobId: string;
  cronJobInstanceId: string;
  title: string;
  objective: string;
  cronRunId: string;
  error: string | null;
  /** `trigger`: a fail-open trigger errored but the payload ran and succeeded, so only the trigger needs repair. */
  failure?: "payload" | "trigger";
  now: number;
};

export type ClaimDueObjectivesOptions = {
  now: number;
  minRecheckSec: number; // 0 = no floor
  maxBackoffSec: number; // 0 = uncapped
  /** First backoff after progress; later claims without progress grow by `backoffFactor`. Defaults to minRecheckSec. */
  initialBackoffSec?: number;
  backoffFactor?: number;
  maxItems: number; // 0 = unlimited
  activeConversationIds?: readonly string[];
} & LedgerOwnership;

/**
 * The ledger settings that decide whether it (not the Steward) still owns an orchestrator objective. Absent fields
 * keep the v0.0.21 rule: the ledger owns every unresolved, undelivered run.
 */
export type LedgerOwnership = {
  ledgerEnabled?: boolean;
  /** `subagents.ledger.maxRemindersPerRun`; 0/absent = unlimited. */
  maxRemindersPerRun?: number;
  /** `subagents.ledger.remindCooldownSec`; 0 = one reminder only. */
  remindCooldownSec?: number;
};

export type StaleObjectiveOptions = {
  now: number;
  autoParkAfterDays: number; // 0 = never
  parkGraceHours: number;
  activeConversationIds?: readonly string[];
  /** When false (outreach policy "none"), stale rows park without a prior check-in. */
  checkinEnabled?: boolean;
};

export type ObjectiveListFilter = {
  statuses?: readonly ObjectiveStatus[];
  /** Origin or linked conversation. */
  conversationId?: string;
  originConversationId?: string;
  includeParked?: boolean;
  cronJobId?: string;
  limit?: number; // 0 = all
};

export type ObjectiveUpdateInput = Blocker & Commitment & {
  /** With a closing `status`; defaults to that status. */
  terminalOutcome?: ObjectiveTerminalOutcome;
  /** Director `wait`: replaces the goal's pending timer. Mouth wakes then; null waits on an event alone. */
  wakeAt?: number | null;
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
  /** null clears the schedule; a number is clamped to at least now + minRecheckSec. */
  nextCheckAt?: number | null;
  minRecheckSec?: number;
  /** Delay before the first check after a reopen or unpark that does not pass nextCheckAt. Default 900. */
  initialCheckDelaySec?: number;
  linkConversationId?: string;
  note?: string;
  noteKind?: string;
  noteDetail?: unknown;
};

const statusSet = new Set<string>(objectiveStatuses);
const blockerSet = new Set<string>(objectiveBlockerKinds);
/** Every caller aliases `objectives` as `o`. */
const runningChild = "EXISTS (SELECT 1 FROM child_runs c WHERE c.objective_id = o.objective_id AND c.status = 'running')";
/**
 * The ledger owns an objective while its latest run is an unresolved, undelivered orchestrator run that it can
 * still remind about: running, or with the ledger enabled, reminder budget left, a live parent and wakes allowed.
 * Otherwise the Steward does (the Ledger→Steward handoff). Binds :ledgerEnabled, :budget and :once (see
 * ledgerParams). A v0.0.22 release row in `recovery_work` is honoured read-only.
 */
const ledgerOwned = `EXISTS (SELECT 1 FROM child_runs c WHERE c.run_id = o.latest_run_id
  AND c.wake_delivered = 0 AND c.resolution IS NULL AND ${LEDGER_SCOPE_SQL}
  AND (c.status = 'running' OR (:ledgerEnabled = 1 AND NOT (:budget > 0 AND c.remind_count >= :budget)
    AND NOT (:once = 1 AND c.last_reminded_at IS NOT NULL)
    AND COALESCE(json_extract(c.telemetry_json, '$.suppressOriginWake'), 0) NOT IN (1, 'true')
    AND EXISTS (SELECT 1 FROM sessions s JOIN conversations p USING (conversation_id)
      WHERE s.session_id = c.parent_session_id AND s.status <> 'archived' AND (c.medium IS NULL OR c.medium = p.medium))))
  AND NOT EXISTS (SELECT 1 FROM recovery_work w WHERE w.kind = 'ledger_reminder' AND w.subject_id = c.run_id
    AND w.ownership_state = 'released'))`;
const ledgerParams = (opts: LedgerOwnership) => ({
  ledgerEnabled: Number(opts.ledgerEnabled !== false), budget: opts.maxRemindersPerRun ?? 0, once: Number(opts.remindCooldownSec === 0),
});
const afterSec = (now: number, sec: number) => now + Math.round(sec * 1000);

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
    cronJobId: textOrNull(row.cron_job_id), cronJobInstanceId: textOrNull(row.cron_job_instance_id),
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

/** Open or blocked and not parked: still live work the Steward and watches may act on. */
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
  const { statuses, conversationId, originConversationId, includeParked = true, cronJobId, limit } = filter;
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
  return db.prepare(`SELECT o.* FROM objectives o ${where.length ? `WHERE ${where.join(" AND ")}` : ""}
    ORDER BY o.updated_at DESC, o.objective_id LIMIT ?`).all(...args, sqlLimit(limit)).map(mapObjective);
}

export function listObjectiveNotes(db: DatabaseSync, objectiveId: string, limit = 0): ObjectiveNoteRecord[] {
  // Newest `limit` notes, returned oldest first for prompt rendering.
  return db.prepare("SELECT * FROM objective_notes WHERE objective_id = ? ORDER BY note_id DESC LIMIT ?")
    .all(objectiveId, sqlLimit(limit)).reverse().map(mapNote);
}

/** True when any non-harness note (or `signal_wake` note) was recorded strictly after `since`. */
export function hasObjectiveExternalNoteAfter(db: DatabaseSync, objectiveId: string, since: number): boolean {
  return !!db.prepare(`SELECT 1 FROM objective_notes
    WHERE objective_id = ? AND created_at > ? AND (author <> ? OR kind = 'signal_wake')
    LIMIT 1`).get(objectiveId, since, HARNESS_AUTHOR);
}

/** True when any note from `conversationId` was recorded at or after `since`. */
export function hasObjectiveConversationNoteSince(
  db: DatabaseSync, objectiveId: string, conversationId: string, since: number,
): boolean {
  return !!db.prepare(`SELECT 1 FROM objective_notes
    WHERE objective_id = ? AND created_at >= ? AND conversation_id = ?
    LIMIT 1`).get(objectiveId, since, conversationId);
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

function hasRunningAttempt(db: DatabaseSync, objectiveId: string): boolean {
  return !!db.prepare("SELECT 1 FROM child_runs WHERE objective_id = ? AND status = 'running' LIMIT 1").get(objectiveId);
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

/** A cancelled objective is final: nothing resumes or edits it. */
function assertNotCancelled(current: ObjectiveRecord): void {
  if (current.status === "cancelled") {
    throw new ObjectiveConflictError("cancelled", current.objectiveId, `Objective ${current.objectiveId} is cancelled`);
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
  | "latest_run_id" | "auto_attempt_count" | "last_progress_at" | "next_check_at" | "last_checked_at" | "last_outreach_at"
  | "outreach_count" | "final_checkin_sent_at" | "closed_at" | "episode"
  | "origin_conversation_id" | "origin_medium" | "origin_account_id" | "origin_channel_id" | "origin_thread_id"
  | "origin_chat_type" | "origin_principal_json" | "authority_ceiling_json"
  | "deliverables" | "continue_until" | "deadline_at" | "iteration_count" | "terminal_outcome",
  SQLInputValue
>>;

/** Version-checked single-row update. Returns null when another writer won the race. */
function patchObjective(db: DatabaseSync, current: ObjectiveRecord, patch: Patch, now: number): ObjectiveRecord | null {
  // Progress during check-in grace cancels the check-in and starts a new episode (fresh `obj_checkin` op ID);
  // otherwise `last_progress_at > final_checkin_sent_at` leaves the row neither check-in- nor park-eligible.
  if (typeof patch.last_progress_at === "number" && current.finalCheckinSentAt !== null && typeof patch.final_checkin_sent_at !== "number") {
    patch = { ...patch, final_checkin_sent_at: null,
      episode: typeof patch.episode === "number" && patch.episode > current.episode ? patch.episode : current.episode + 1 };
  }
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

function achievedPatch(now: number): Patch {
  return { status: "achieved", terminal_outcome: "achieved", ...clearedBlocker, closed_at: now, next_check_at: null, last_progress_at: now };
}

function blockerPatch(blocker: Blocker | null | undefined, fallbackKind: ObjectiveBlockerKind | null = null): Patch {
  return {
    blocker_kind: blockerKind(blocker?.blockerKind) ?? fallbackKind,
    blocker_summary: blocker?.blockerSummary?.trim() || null,
    unblock_hint: blocker?.unblockHint?.trim() || null,
    waiting_on: blocker?.waitingOn?.trim() || null,
  };
}

function commitmentPatch({ deliverables, continueUntil, deadlineAt }: Commitment): Patch {
  return { deliverables: deliverables && json(deliverables), continue_until: continueUntil, deadline_at: deadlineAt };
}

// --- Creation & attempts ---

export function createObjective(db: DatabaseSync, input: CreateObjectiveInput): ObjectiveRecord {
  const objectiveId = input.objectiveId ?? randomUUID();
  const title = requireText(input.title, "title", objectiveId);
  const objective = requireText(input.objective, "objective", objectiveId);
  const status = input.status ?? "open";
  const blocker = status === "blocked" ? blockerPatch(input) : clearedBlocker;
  const { now } = input;
  const row = db.prepare(`INSERT INTO objectives (
      objective_id, source, cron_job_id, cron_job_instance_id, version, episode, title, objective, status,
      blocker_kind, blocker_summary, unblock_hint, waiting_on,
      origin_conversation_id, origin_medium, origin_account_id, origin_channel_id, origin_thread_id, origin_chat_type,
      origin_principal_json, authority_ceiling_json, latest_run_id, auto_attempt_count, last_progress_at, next_check_at,
      outreach_count, created_at, updated_at, original_request, deliverables, continue_until, deadline_at
    ) VALUES (?, ?, ?, ?, 1, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, ?, ?, ?, ?, ?) RETURNING *`)
    .get(objectiveId, input.source ?? "orchestrator", input.cronJobId ?? null, input.cronJobInstanceId ?? null,
      title, objective, status, blocker.blocker_kind ?? null, blocker.blocker_summary ?? null, blocker.unblock_hint ?? null,
      blocker.waiting_on ?? null, input.originConversationId, input.originMedium, input.originAccountId, input.originChannelId,
      input.originThreadId, input.originChatType, JSON.stringify(rawPrincipal(input.originPrincipal)),
      JSON.stringify(input.authorityCeiling), input.latestRunId ?? null, now, input.nextCheckAt ?? null, now, now,
      input.originalRequest?.trim() ? input.originalRequest : null, input.deliverables?.length ? json(input.deliverables) : null,
      input.continueUntil ?? null, input.deadlineAt ?? null);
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
  if (input.mode === "create") {
    objective = createObjective(db, { ...input, objectiveId: undefined, source: "orchestrator", latestRunId: child.runId, now });
  } else {
    if (!input.objectiveId) throw new ObjectiveConflictError("invalid_input", null, "Resuming an objective requires objectiveId");
    const current = requireObjective(db, input.objectiveId);
    assertNotCancelled(current);
    if (input.isAutoAttempt && current.parkedAt !== null) {
      throw new ObjectiveConflictError("invalid_transition", current.objectiveId, `Objective ${current.objectiveId} is parked`);
    }
    assertVersion(current, input.expectedVersion);
    if (!input.allowParallel && hasRunningAttempt(db, current.objectiveId)) {
      throw new ObjectiveConflictError("attempt_running", current.objectiveId,
        `Objective ${current.objectiveId} already has a running attempt`);
    }
    const joinsPass = child.assignmentGroupId !== undefined && listObjectiveRuns(db, current.objectiveId, child.assignmentGroupId).length > 0;
    const { maxIterations = 0 } = input;
    if (!joinsPass && maxIterations > 0 && current.iterationCount + 1 >= maxIterations) {
      throw new ObjectiveConflictError("invalid_transition", current.objectiveId,
        `This objective already used its ${maxIterations} passes (objectives.director.maxIterations). Finish it, or wait for the user.`);
    }
    // A new episode starts whenever the goal leaves a blocked, parked, or closed state.
    const newEpisode = current.status !== "open" || current.parkedAt !== null;
    objective = mustPatch(db, current, {
      status: "open", ...clearedBlocker, parked_at: null, final_checkin_sent_at: null, closed_at: null,
      latest_run_id: child.runId, next_check_at: null, last_progress_at: now,
      auto_attempt_count: input.isAutoAttempt ? current.autoAttemptCount + 1 : 0,
      episode: newEpisode ? current.episode + 1 : current.episode, terminal_outcome: null,
      ...(!joinsPass && { iteration_count: current.iterationCount + 1 }), ...commitmentPatch(input),
    }, now);
    settleObjectiveInbox(db, objective.objectiveId, now, false);
    linkObjectiveConversation(db, objective.objectiveId, input.originConversationId, now);
  }
  linkObjectiveConversation(db, objective.objectiveId, childConversationId, now, "attempt");
  db.prepare("UPDATE child_runs SET objective_id = ? WHERE run_id = ?").run(objective.objectiveId, child.runId);
  addObjectiveNote(db, {
    objectiveId: objective.objectiveId, kind: "attempt_started", author, conversationId: input.originConversationId,
    runId: child.runId, summary: input.isAutoAttempt ? "Autonomous attempt started" : "Attempt started",
    detail: { childSessionId: child.childSessionId, mode: input.mode, episode: objective.episode,
      autoAttemptCount: objective.autoAttemptCount }, now,
  });
  return objective;
}

// --- Terminal commit (synchronous, pessimistic) ---

export function recordChildOutcomeOnTerminal(
  db: DatabaseSync, runId: string, runStatus: ChildRunRecord["status"],
  declaredOutcome: ObjectiveOutcomeDeclaration | null | undefined, opts: ObjectiveTerminalOptions,
): ObjectiveRecord | null {
  if (runStatus === "running") return null;
  const current = getObjectiveForRun(db, runId);
  // A newer attempt or a cancellation owns the objective now.
  if (!current || current.latestRunId !== runId || current.status === "cancelled") return null;
  const { now } = opts;
  // A parked objective stays unscheduled until someone resumes it.
  const recheckAt = current.parkedAt === null ? afterSec(now, opts.initialCheckDelaySec) : null;
  const declared = declaredOutcome?.outcome ?? null;
  let patch: Patch;
  let summary = terminalSummary(runStatus);
  if (current.status === "achieved") {
    // Closed by an authorized human while the attempt ran; keep it closed.
    patch = {};
  } else if (runStatus === "killed") {
    patch = { parked_at: current.parkedAt ?? now, next_check_at: null };
  } else if (runStatus === "interrupted") {
    // LedgerCoordinator owns restart recovery for the interrupted run.
    patch = { next_check_at: null };
  } else if (declared === "blocked") {
    patch = {
      status: "blocked", ...blockerPatch(declaredOutcome), next_check_at: recheckAt, last_progress_at: now,
      episode: current.status === "blocked" ? current.episode : current.episode + 1,
    };
    // Child-authored blocker text stays in `detail` (untrusted); the trusted summary is static.
    summary = "Attempt declared blocked";
  } else if (declared === "achieved" && runStatus === "completed") {
    // With a judge enabled, the judge (not the child's own claim) closes the goal.
    patch = opts.judgeEnabled ? { next_check_at: recheckAt } : achievedPatch(now);
  } else {
    ({ patch, summary } = incompletePatch(current, opts, recheckAt, now, summary));
  }
  const next = mustPatch(db, current, patch, now);
  addObjectiveNote(db, {
    objectiveId: current.objectiveId, kind: runStatus === "killed" ? "parked" : "attempt_ended", author: HARNESS_AUTHOR, runId,
    summary, detail: { runStatus, declaredOutcome: declaredOutcome ?? null, status: next.status }, now,
  });
  return next;
}

/** Director mode: the goal stays exactly as Mouth left it, and Mouth is owed a decision (queued atomically). */
export function recordDirectedRunEnded(db: DatabaseSync, child: ChildRunRecord, now: number): ObjectiveRecord | null {
  const current = getObjectiveForRun(db, child.runId);
  if (!current || child.status === "running") return null;
  const { structuredReport: report } = child;
  addObjectiveNote(db, {
    objectiveId: current.objectiveId, kind: "attempt_ended", author: HARNESS_AUTHOR, runId: child.runId,
    summary: terminalSummary(child.status), detail: { runStatus: child.status, report: report ?? null }, now,
  });
  if (current.status === "achieved" || current.status === "cancelled") return current;
  const next = mustPatch(db, current, { last_progress_at: now, next_check_at: null }, now);
  const parent = db.prepare("SELECT conversation_id FROM sessions WHERE session_id = ?").get(child.parentSessionId);
  if (parent && isLedgerOrchestrator(child)) {
    const siblings = child.assignmentGroupId ? listObjectiveRuns(db, current.objectiveId, child.assignmentGroupId) : [child];
    enqueueRunEnded(db, { ...child, objectiveId: current.objectiveId }, siblings, String(parent.conversation_id), now);
  }
  return next;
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
      AND NOT ${runningChild} ${opts.objectiveIds ? "AND o.objective_id IN (SELECT value FROM json_each(:ids))" : ""}
      AND NOT EXISTS (SELECT 1 FROM inbox WHERE objective_id = o.objective_id AND ${pendingDecisionSql}
        AND id NOT IN (SELECT value FROM json_each(:ignore)))
    ORDER BY o.created_at, o.objective_id`)
    .all({ ignore: JSON.stringify(opts.ignoreInboxIds ?? []), ...(opts.objectiveIds && { ids: JSON.stringify(opts.objectiveIds) }) }).map(mapObjective);
}

/** Legacy mode after a director canary: the Steward takes over every goal the inbox still owed a decision. */
export function releaseDirectedObjectives(db: DatabaseSync, now: number): void {
  db.prepare(`UPDATE objectives SET next_check_at = :now, version = version + 1, updated_at = :now
    WHERE status IN ${objectiveActiveStatusSql} AND parked_at IS NULL AND next_check_at IS NULL
      AND objective_id IN (SELECT objective_id FROM inbox WHERE done_at IS NULL)`).run({ now });
  db.prepare("UPDATE inbox SET done_at = ? WHERE done_at IS NULL").run(now);
}

/** Moves due `next_check_at` schedules (fired watches, cron failures, tracked-goal rechecks) into Mouth's inbox. */
export function enqueueScheduledChecks(db: DatabaseSync, now: number): void {
  const due = db.prepare(`UPDATE objectives SET next_check_at = NULL, version = version + 1, updated_at = :now
    WHERE status IN ${objectiveActiveStatusSql} AND parked_at IS NULL AND next_check_at <= :now RETURNING *`).all({ now }).map(mapObjective);
  for (const { objectiveId, originConversationId: conversationId, source, version } of due) {
    const [note] = listObjectiveNotes(db, objectiveId, 1);
    const kind = note?.kind === "watch_fired" ? "watch_fired" : source === "cron" ? "cron_result" : "timer";
    enqueueInboxItem(db, { conversationId, kind, eventKey: `${kind}:${objectiveId}:${version}`, objectiveId, dueAt: now, now,
      payload: { reason: note?.summary ?? null } });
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

function incompletePatch(
  current: ObjectiveRecord, { maxAutoAttempts }: Pick<ObjectiveTerminalOptions, "maxAutoAttempts">,
  recheckAt: number | null, now: number, summary: string,
): { patch: Patch; summary: string } {
  if (maxAutoAttempts > 0 && current.autoAttemptCount >= maxAutoAttempts) {
    return {
      patch: {
        status: "blocked", ...blockerPatch({ blockerKind: "needs_user", blockerSummary: RETRY_LIMIT_BLOCKER }),
        next_check_at: recheckAt, last_progress_at: current.status === "blocked" ? undefined : now,
        episode: current.status === "blocked" ? current.episode : current.episode + 1,
      },
      summary: `${summary}; ${RETRY_LIMIT_BLOCKER.toLowerCase()}`,
    };
  }
  return {
    patch: {
      status: "open", ...(current.status === "open" ? {} : { ...clearedBlocker, last_progress_at: now }),
      next_check_at: recheckAt,
    },
    summary,
  };
}

// --- Asynchronous judge refinement ---

/** Returns null when the CAS lost (newer attempt, newer version, terminal state, or a running attempt). */
export function applyJudgeVerdictCas(db: DatabaseSync, input: JudgeVerdictInput): ObjectiveRecord | null {
  const current = getObjective(db, input.objectiveId);
  if (!current || current.version !== input.expectedVersion || current.latestRunId !== input.runId
    || current.status === "achieved" || current.status === "cancelled" || hasRunningAttempt(db, current.objectiveId)) return null;
  const { verdict, now } = input;
  const recheckAt = current.parkedAt === null ? afterSec(now, input.initialCheckDelaySec) : null;
  // An uncalibrated verdict carries no confidence, and only a cleanly completed run can close the goal.
  const confidence = typeof verdict.confidence === "number" && Number.isFinite(verdict.confidence) ? verdict.confidence : 0;
  const runCompleted = db.prepare("SELECT status FROM child_runs WHERE run_id = ?").get(input.runId)?.status === "completed";
  const verified = runCompleted && input.declaredOutcome?.outcome === "achieved" && verdict.outcome === "achieved"
    && confidence >= input.minConfidence;
  let patch: Patch;
  if (verified) {
    patch = achievedPatch(now);
  } else if (verdict.outcome === "blocked") {
    patch = {
      status: "blocked", ...blockerPatch({ ...input.declaredOutcome, ...definedBlocker(verdict) }, "failed_attempt"),
      next_check_at: recheckAt,
      ...(current.status !== "blocked" && { last_progress_at: now, episode: current.episode + 1 }),
    };
  } else if (verdict.outcome === "achieved" && current.status === "blocked") {
    // The judge alone never upgrades an unverified claim, including over a child's own blocker.
    patch = {};
  } else {
    patch = incompletePatch(current, input, recheckAt, now, "").patch;
  }
  const next = patchObjective(db, current, patch, now);
  if (!next) return null;
  addObjectiveNote(db, {
    objectiveId: current.objectiveId, kind: "judge_verdict", author: HARNESS_AUTHOR, runId: input.runId,
    summary: `Outcome judge classified attempt as ${judgeOutcomeLabel(verdict.outcome)}`,
    detail: { verdict, declaredOutcome: input.declaredOutcome ?? null, verified, runCompleted, status: next.status }, now,
  });
  return next;
}

function judgeOutcomeLabel(outcome: unknown): "achieved" | "blocked" | "incomplete" {
  return outcome === "achieved" || outcome === "blocked" ? outcome : "incomplete";
}

function definedBlocker(verdict: ObjectiveJudgeResult): Blocker {
  return Object.fromEntries(Object.entries({
    blockerKind: verdict.blockerKind, blockerSummary: verdict.blockerSummary, waitingOn: verdict.waitingOn, unblockHint: verdict.unblockHint,
  }).filter(([, value]) => value !== undefined && value !== ""));
}

// --- Human ingress & startup reconciliation ---

export type HumanIngressOptions = {
  /** Delay before the next check after a check-in reply. Default 900. */
  initialCheckDelaySec?: number;
  /** Restrict to objectives the speaking principal may control. Empty touches nothing. */
  allowedObjectiveIds?: ReadonlySet<string>;
  /** When true (e.g. owner replying in their DM to an owner_only check-in), match allowedObjectiveIds across conversations. */
  includeCrossConversation?: boolean;
};

/**
 * Genuine human ingress is progress. In the origin conversation it refreshes `last_progress_at` on every active,
 * unparked objective the speaker may control, so live discussion never ages toward auto-park. That refresh is a
 * liveness signal, not a state transition: it does not bump `version`, so in-flight judge/Steward CAS tokens stay
 * valid (the check-in CAS already guards on `last_progress_at`).
 *
 * A reply during a pending pre-park check-in (in the origin conversation, or an owner DM answering an owner_only
 * check-in) additionally cancels the check-in, starts a new episode (so the next stale period gets a fresh
 * check-in op ID), and reschedules. Returns only those check-in replies. Parked rows (killed, user/operator/
 * auto-parked, authority revoked) are never touched: only an authorized explicit resume/unpark brings them back.
 */
export function recordHumanIngressForConversation(
  db: DatabaseSync, conversationId: string, now: number, opts: HumanIngressOptions = {},
): ObjectiveRecord[] {
  const { allowedObjectiveIds, includeCrossConversation = false } = opts;
  if (allowedObjectiveIds && allowedObjectiveIds.size === 0) return [];
  const recheckAt = afterSec(now, opts.initialCheckDelaySec ?? 900);
  const cross = includeCrossConversation && Boolean(allowedObjectiveIds);
  const scopeFilter = cross
    ? "objective_id IN (SELECT value FROM json_each(:allowed))"
    : `origin_conversation_id = :conversationId${allowedObjectiveIds ? " AND objective_id IN (SELECT value FROM json_each(:allowed))" : ""}`;
  const rows = db.prepare(`UPDATE objectives SET
      final_checkin_sent_at = NULL, episode = episode + 1, last_progress_at = :now,
      next_check_at = :recheckAt, version = version + 1, updated_at = :now
    WHERE ${scopeFilter} AND status IN ${objectiveActiveStatusSql}
      AND parked_at IS NULL AND final_checkin_sent_at IS NOT NULL
    RETURNING *`).all({
    now, recheckAt,
    ...(!cross && { conversationId }),
    ...(allowedObjectiveIds && { allowed: JSON.stringify([...allowedObjectiveIds]) }),
  }).map(mapObjective);
  for (const objective of rows) {
    addObjectiveNote(db, {
      objectiveId: objective.objectiveId, kind: "checkin_reply", author: HARNESS_AUTHOR, conversationId,
      summary: "Human replied during check-in grace", detail: { episode: objective.episode }, now,
    });
  }
  db.prepare(`UPDATE objectives SET last_progress_at = :now, updated_at = :now
    WHERE origin_conversation_id = :conversationId
      ${allowedObjectiveIds ? "AND objective_id IN (SELECT value FROM json_each(:allowed))" : ""}
      AND status IN ${objectiveActiveStatusSql} AND parked_at IS NULL AND final_checkin_sent_at IS NULL
      AND last_progress_at < :now`).run({
    now, conversationId,
    ...(allowedObjectiveIds && { allowed: JSON.stringify([...allowedObjectiveIds]) }),
  });
  return rows;
}

const terminalNoteKinds = "('attempt_ended', 'attempt_terminal', 'judge_verdict', 'reconciled', 'parked')";

/**
 * An older binary can terminate a linked child without updating its objective, leaving an open row that
 * is never due. Reschedule those once no attempt is running and the ledger no longer owns the run, and
 * park objectives whose latest attempt was killed. A run that already has a terminal note was committed
 * by this binary; leave a deliberately unscheduled objective alone.
 */
export function reconcileObjectivesOnStartup(db: DatabaseSync, now: number, initialCheckDelaySec: number): ObjectiveRecord[] {
  const noTerminalNote = `NOT EXISTS (SELECT 1 FROM objective_notes n WHERE n.objective_id = o.objective_id
    AND n.run_id = o.latest_run_id AND n.kind IN ${terminalNoteKinds})`;
  // Self-heal rows stuck before patchObjective cancelled check-ins on progress (neither check-in- nor park-eligible).
  db.prepare(`UPDATE objectives SET final_checkin_sent_at = NULL, episode = episode + 1, version = version + 1, updated_at = ?
    WHERE status IN ${objectiveActiveStatusSql} AND parked_at IS NULL
      AND final_checkin_sent_at IS NOT NULL AND last_progress_at >= final_checkin_sent_at`).run(now);
  const killed = db.prepare(`UPDATE objectives AS o SET parked_at = ?, next_check_at = NULL, version = version + 1, updated_at = ?
    WHERE o.status IN ${objectiveActiveStatusSql} AND o.parked_at IS NULL AND o.latest_run_id IS NOT NULL
      AND NOT ${runningChild}
      AND EXISTS (SELECT 1 FROM child_runs c WHERE c.run_id = o.latest_run_id AND c.status = 'killed')
      AND ${noTerminalNote}
    RETURNING *`).all(now, now).map(mapObjective);
  for (const objective of killed) {
    addObjectiveNote(db, {
      objectiveId: objective.objectiveId, kind: "parked", author: HARNESS_AUTHOR, runId: objective.latestRunId,
      summary: "Attempt killed", detail: { reconciled: true }, now,
    });
  }
  const rows = db.prepare(`UPDATE objectives AS o SET next_check_at = ?, version = version + 1, updated_at = ?
    WHERE o.status = 'open' AND o.parked_at IS NULL AND o.next_check_at IS NULL AND o.latest_run_id IS NOT NULL
      AND NOT ${runningChild}
      AND EXISTS (SELECT 1 FROM child_runs c WHERE c.run_id = o.latest_run_id
        AND (c.status IN ('completed', 'failed') OR (c.status = 'interrupted' AND c.resolution IS NOT NULL)))
      AND ${noTerminalNote}
    RETURNING *`).all(afterSec(now, initialCheckDelaySec), now).map(mapObjective);
  for (const objective of rows) {
    addObjectiveNote(db, {
      objectiveId: objective.objectiveId, kind: "reconciled", author: HARNESS_AUTHOR, runId: objective.latestRunId,
      summary: "Rescheduled an objective whose attempt ended without an outcome commit", now,
    });
  }
  return [...killed, ...rows];
}

/**
 * Once the parent resolves an interrupted attempt, the ledger no longer owns it; schedule its objective so it
 * is not stranded until the next boot.
 */
export function scheduleObjectiveAfterInterruptedResolution(
  db: DatabaseSync, runId: string, now: number, initialCheckDelaySec = 900,
): ObjectiveRecord | null {
  const row = db.prepare(`UPDATE objectives AS o SET next_check_at = ?, version = version + 1, updated_at = ?
    WHERE o.objective_id = (SELECT c.objective_id FROM child_runs c
        WHERE c.run_id = ? AND c.status = 'interrupted' AND c.resolution IS NOT NULL)
      AND o.latest_run_id = ? AND o.status IN ${objectiveActiveStatusSql}
      AND o.parked_at IS NULL AND o.next_check_at IS NULL AND NOT ${runningChild}
    RETURNING *`).get(afterSec(now, initialCheckDelaySec), now, runId, runId);
  if (!row) return null;
  const objective = mapObjective(row);
  addObjectiveNote(db, {
    objectiveId: objective.objectiveId, kind: "reconciled", author: HARNESS_AUTHOR, runId,
    summary: "Rescheduled after the interrupted attempt was resolved", now,
  });
  return objective;
}

// --- Legacy ledger adoption ---

export type AdoptLegacyOrchestratorInput = Origin & {
  title: string;
  objective: string;
  now: number;
  author?: string;
  authorAuthority?: unknown;
  /** Defaults to now for a terminal run (the ledger still gates it while it owns the run), null while running. */
  nextCheckAt?: number | null;
};

/**
 * Backfill an objective for an unresolved orchestrator run that predates objectives (or was never linked).
 * Idempotent: a run that is already linked returns its objective with created=false.
 */
export function adoptLegacyOrchestrator(
  db: DatabaseSync, runId: string, input: AdoptLegacyOrchestratorInput,
): { objective: ObjectiveRecord; created: boolean } {
  const run = db.prepare(`SELECT run_id, status, resolution, objective_id FROM child_runs WHERE run_id = ? AND ${LEDGER_SCOPE_SQL}`).get(runId);
  if (!run) throw new ObjectiveConflictError("not_found", null, `Unknown orchestrator run ${runId}`);
  if (run.objective_id != null) return { objective: requireObjective(db, String(run.objective_id)), created: false };
  if (run.resolution != null) {
    throw new ObjectiveConflictError("invalid_transition", null, `Orchestrator run ${runId} is already resolved`);
  }
  const { now } = input;
  const nextCheckAt = input.nextCheckAt !== undefined ? input.nextCheckAt : run.status === "running" ? null : now;
  const objective = createObjective(db, {
    ...input, source: "orchestrator", latestRunId: runId, nextCheckAt, author: input.author ?? HARNESS_AUTHOR,
  });
  db.prepare("UPDATE child_runs SET objective_id = ? WHERE run_id = ? AND objective_id IS NULL").run(objective.objectiveId, runId);
  addObjectiveNote(db, {
    objectiveId: objective.objectiveId, kind: "adopted", author: input.author ?? HARNESS_AUTHOR, authorAuthority: input.authorAuthority,
    conversationId: input.originConversationId, runId, summary: "Adopted a legacy orchestrator run", detail: { runStatus: run.status }, now,
  });
  return { objective, created: true };
}

// --- Cron ---

function activeCronObjective(db: DatabaseSync, cronJobId: string, cronJobInstanceId: string): ObjectiveRecord | null {
  const row = db.prepare(`SELECT * FROM objectives WHERE cron_job_id = ? AND cron_job_instance_id = ?
    AND status IN ${objectiveActiveStatusSql}`).get(cronJobId, cronJobInstanceId);
  return row ? mapObjective(row) : null;
}

export function upsertCronFailureObjective(
  db: DatabaseSync, input: CronFailureObjectiveInput,
): { objective: ObjectiveRecord; created: boolean } {
  const { now } = input;
  const current = activeCronObjective(db, input.cronJobId, input.cronJobInstanceId);
  let objective: ObjectiveRecord;
  let created = false;
  if (current) {
    const lastFailure = db.prepare(`SELECT detail_json FROM objective_notes
      WHERE objective_id = ? AND kind = 'cron_failure' ORDER BY note_id DESC LIMIT 1`).get(current.objectiveId);
    let lastKind: string | undefined;
    if (typeof lastFailure?.detail_json === "string") {
      try {
        const parsed = JSON.parse(lastFailure.detail_json) as { failure?: unknown };
        lastKind = typeof parsed?.failure === "string" ? parsed.failure : "payload";
      } catch { /* ignore malformed note detail */ }
    }
    const nextKind = input.failure ?? "payload";
    // Repeated failures dedupe into notes and keep the Steward's backoff; a parked objective stays parked.
    // Route and authority follow the latest job snapshot so a narrowed job never acts with its old ceiling.
    objective = mustPatch(db, current, {
      ...(current.parkedAt === null && current.nextCheckAt === null && { next_check_at: now }),
      origin_conversation_id: input.originConversationId, origin_medium: input.originMedium,
      origin_account_id: input.originAccountId, origin_channel_id: input.originChannelId,
      origin_thread_id: input.originThreadId, origin_chat_type: input.originChatType,
      origin_principal_json: JSON.stringify(rawPrincipal(input.originPrincipal)),
      authority_ceiling_json: JSON.stringify(input.authorityCeiling),
      // Only rewrite the objective text when the failure kind flips between trigger and payload, preserving operator edits.
      ...(lastKind !== undefined && lastKind !== nextKind && { objective: input.objective }),
    }, now);
    if (input.originConversationId !== current.originConversationId) {
      linkObjectiveConversation(db, objective.objectiveId, input.originConversationId, now, "origin");
    }
  } else {
    objective = createObjective(db, { ...input, source: "cron", status: "open", nextCheckAt: now });
    created = true;
  }
  addObjectiveNote(db, {
    objectiveId: objective.objectiveId, kind: "cron_failure", author: HARNESS_AUTHOR, conversationId: input.originConversationId,
    summary: input.failure === "trigger" ? "Cron trigger failed (fail-open); the payload ran and succeeded" : "Cron job failed",
    detail: { cronJobId: input.cronJobId, cronJobInstanceId: input.cronJobInstanceId, cronRunId: input.cronRunId, error: input.error,
      failure: input.failure ?? "payload" }, now,
  });
  return { objective, created };
}

/** Cancel active objectives for a cron job that was deleted, disabled, or opted out of objective tracking. */
export function closeCronObjectivesForJob(db: DatabaseSync, cronJobId: string, reason: string, now: number): ObjectiveRecord[] {
  const rows = db.prepare(`UPDATE objectives SET status = 'cancelled', terminal_outcome = 'cancelled', closed_at = :now, next_check_at = NULL,
      blocker_kind = NULL, blocker_summary = NULL, unblock_hint = NULL, waiting_on = NULL,
      version = version + 1, updated_at = :now
    WHERE cron_job_id = :cronJobId AND status IN ${objectiveActiveStatusSql} RETURNING *`)
    .all({ now, cronJobId }).map(mapObjective);
  for (const objective of rows) {
    addObjectiveNote(db, {
      objectiveId: objective.objectiveId, kind: "cron_closed", author: HARNESS_AUTHOR,
      summary: requireText(reason, "close reason", objective.objectiveId), detail: { cronJobId }, now,
    });
  }
  return rows;
}

export function resolveCronObjectiveOnSuccess(
  db: DatabaseSync, cronJobId: string, cronJobInstanceId: string, runId: string, now: number,
): ObjectiveRecord | null {
  const current = activeCronObjective(db, cronJobId, cronJobInstanceId);
  if (!current) return null;
  const objective = mustPatch(db, current, achievedPatch(now), now);
  addObjectiveNote(db, {
    objectiveId: objective.objectiveId, kind: "cron_recovered", author: HARNESS_AUTHOR,
    summary: "Next scheduled cron run succeeded; objective closed", detail: { cronJobId, cronJobInstanceId, cronRunId: runId }, now,
  });
  return objective;
}

// --- Steward ---

/**
 * Selects due objectives and commits the claim (last_checked_at + backed-off next_check_at) before any model
 * call, so a crashed or forgetful Steward cannot spin on the same row. Objectives the ledger just stopped owning
 * (see ledgerOwned) with no schedule become due first.
 */
export type ClaimedObjective = ObjectiveRecord & {
  /** The schedule before this claim, so a proven-clean outage can refund it (refundObjectiveCheck). */
  previousCheck: Pick<ObjectiveRecord, "lastCheckedAt" | "nextCheckAt">;
};

export function claimDueObjectives(db: DatabaseSync, opts: ClaimDueObjectivesOptions): ClaimedObjective[] {
  const { now, minRecheckSec, maxBackoffSec, maxItems, activeConversationIds = [], backoffFactor = 4 } = opts;
  const ledger = ledgerParams(opts);
  db.prepare(`UPDATE objectives AS o SET next_check_at = :now, version = version + 1, updated_at = :now
    WHERE o.status IN ${objectiveActiveStatusSql} AND o.parked_at IS NULL AND o.next_check_at IS NULL
      AND EXISTS (SELECT 1 FROM child_runs c WHERE c.run_id = o.latest_run_id AND c.objective_id = o.objective_id
        AND c.status <> 'running' AND c.wake_delivered = 0 AND c.resolution IS NULL AND ${LEDGER_SCOPE_SQL})
      AND NOT ${runningChild} AND NOT ${ledgerOwned}`).run({ now, ...ledger });
  const due = db.prepare(`SELECT o.* FROM objectives o
    WHERE o.status IN ${objectiveActiveStatusSql} AND o.parked_at IS NULL
      AND o.next_check_at IS NOT NULL AND o.next_check_at <= :now
      AND NOT ${runningChild} AND NOT ${ledgerOwned}
      AND o.origin_conversation_id NOT IN (SELECT value FROM json_each(:active))
    ORDER BY o.next_check_at, o.objective_id LIMIT :limit`)
    .all({ now, active: JSON.stringify(activeConversationIds), limit: sqlLimit(maxItems), ...ledger }).map(mapObjective);
  const initialMs = Math.max(0, (opts.initialBackoffSec ?? minRecheckSec) * 1000);
  const claimed: ClaimedObjective[] = [];
  for (const objective of due) {
    // Grow geometrically across consecutive claims with no intervening progress.
    const previous = objective.lastCheckedAt !== null && objective.lastCheckedAt >= objective.lastProgressAt
      ? (objective.nextCheckAt ?? now) - objective.lastCheckedAt : 0;
    let delayMs = previous > 0 ? Math.max(previous * backoffFactor, initialMs) : initialMs;
    delayMs = Math.max(delayMs, minRecheckSec * 1000);
    if (maxBackoffSec > 0) delayMs = Math.min(delayMs, maxBackoffSec * 1000);
    const next = patchObjective(db, objective, { last_checked_at: now, next_check_at: now + Math.max(1, Math.round(delayMs)) }, now);
    if (next) claimed.push({ ...next, previousCheck: { lastCheckedAt: objective.lastCheckedAt, nextCheckAt: objective.nextCheckAt } });
  }
  return claimed;
}

/**
 * A claimed Steward check hit a proven-clean model outage: refund it. One version-guarded UPDATE restores the
 * pre-claim backoff interval, shifted so the next check is no earlier than `holdUntil`. Returns false when the
 * objective changed since the claim (the claim then stays spent, the safe default).
 */
export function refundObjectiveCheck(db: DatabaseSync, input: {
  objectiveId: string; claimedVersion: number; previous: ClaimedObjective["previousCheck"];
  holdUntil: number; now: number;
}): boolean {
  const { previous, now } = input;
  const nextCheckAt = Math.max(input.holdUntil, previous.nextCheckAt ?? input.holdUntil);
  const lastCheckedAt = previous.lastCheckedAt === null ? null
    : previous.lastCheckedAt + (nextCheckAt - (previous.nextCheckAt ?? nextCheckAt));
  return db.prepare(`UPDATE objectives SET last_checked_at = ?, next_check_at = ?, version = version + 1, updated_at = ?
    WHERE objective_id = ? AND version = ? AND status IN ${objectiveActiveStatusSql}`)
    .run(lastCheckedAt, nextCheckAt, now, input.objectiveId, input.claimedVersion).changes > 0;
}

export function listStaleObjectivesForCheckinOrPark(
  db: DatabaseSync, opts: StaleObjectiveOptions,
): { checkin: ObjectiveRecord[]; park: ObjectiveRecord[] } {
  const { now, autoParkAfterDays, parkGraceHours, activeConversationIds = [], checkinEnabled = true } = opts;
  if (!(autoParkAfterDays > 0)) return { checkin: [], park: [] };
  const rows = db.prepare(`SELECT o.* FROM objectives o
    WHERE o.status IN ${objectiveActiveStatusSql} AND o.parked_at IS NULL AND o.last_progress_at <= ?
      AND NOT ${runningChild} AND o.origin_conversation_id NOT IN (SELECT value FROM json_each(?))
    ORDER BY o.last_progress_at, o.objective_id`)
    .all(now - Math.round(autoParkAfterDays * 86_400_000), JSON.stringify(activeConversationIds)).map(mapObjective);
  const checkin: ObjectiveRecord[] = [];
  const park: ObjectiveRecord[] = [];
  for (const objective of rows) {
    if (objective.finalCheckinSentAt === null) (checkinEnabled ? checkin : park).push(objective);
    else if (graceElapsed(objective, now, parkGraceHours)) park.push(objective);
  }
  return { checkin, park };
}

function graceElapsed(objective: ObjectiveRecord, now: number, parkGraceHours: number): boolean {
  const sent = objective.finalCheckinSentAt;
  return sent !== null && now - sent >= parkGraceHours * 3_600_000 && objective.lastProgressAt < sent;
}

/** Stamp a committed pre-park check-in. Fails if a human made progress or a new episode began meanwhile. */
export function markFinalCheckinSentCas(db: DatabaseSync, input: {
  objectiveId: string; episode: number; expectedLastProgressAt: number; now: number; parkGraceHours: number;
}): ObjectiveRecord | null {
  const current = getObjective(db, input.objectiveId);
  if (!current || current.episode !== input.episode || current.lastProgressAt !== input.expectedLastProgressAt
    || current.finalCheckinSentAt !== null || !isActiveObjective(current)) return null;
  const { now } = input;
  const next = patchObjective(db, current, {
    final_checkin_sent_at: now, last_outreach_at: now, outreach_count: current.outreachCount + 1,
    next_check_at: afterSec(now, input.parkGraceHours * 3600),
  }, now);
  if (next) {
    addObjectiveNote(db, {
      objectiveId: next.objectiveId, kind: "checkin_sent", author: HARNESS_AUTHOR, conversationId: next.originConversationId,
      summary: "Sent final check-in before auto-park", detail: { episode: next.episode }, now,
    });
  }
  return next;
}

/** Record committed autonomous outreach (Steward follow-up): updates outreach_count + last_outreach_at and appends a note. */
export function recordObjectiveOutreach(db: DatabaseSync, input: {
  objectiveId: string;
  now: number;
  conversationId?: string | null;
  summary: string;
  detail?: Record<string, unknown>;
}): { objective: ObjectiveRecord; note: ObjectiveNoteRecord } {
  const current = requireObjective(db, input.objectiveId);
  const objective = mustPatch(db, current, {
    last_outreach_at: input.now,
    outreach_count: current.outreachCount + 1,
  }, input.now);
  const note = addObjectiveNote(db, {
    objectiveId: objective.objectiveId,
    kind: "outreach_sent",
    author: HARNESS_AUTHOR,
    runId: null,
    conversationId: input.conversationId ?? null,
    summary: input.summary,
    detail: input.detail,
    now: input.now,
  });
  return { objective, note };
}

/** Park a stale objective after its check-in grace elapsed (or immediately when check-ins are disabled). */
export function autoParkObjectiveCas(db: DatabaseSync, input: {
  objectiveId: string; expectedVersion?: number; now: number; parkGraceHours: number; requireCheckin?: boolean;
}): ObjectiveRecord | null {
  const current = getObjective(db, input.objectiveId);
  const { now, requireCheckin = true } = input;
  if (!current || !isActiveObjective(current)
    || (input.expectedVersion !== undefined && current.version !== input.expectedVersion)
    || (requireCheckin && !graceElapsed(current, now, input.parkGraceHours))
    || hasRunningAttempt(db, current.objectiveId)) return null;
  const next = patchObjective(db, current, { parked_at: now, next_check_at: null }, now);
  if (next) {
    addObjectiveNote(db, {
      objectiveId: next.objectiveId, kind: "parked", author: HARNESS_AUTHOR,
      summary: "Auto-parked after no progress", detail: { lastProgressAt: next.lastProgressAt, finalCheckinSentAt: next.finalCheckinSentAt }, now,
    });
  }
  return next;
}

// --- Unified validated transition ---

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
  if (statusChanged) {
    patch.status = status;
    patch.last_progress_at = now;
    patch.closed_at = closed ? now : null;
    patch.terminal_outcome = closed ? input.terminalOutcome ?? status : null;
    if (closed) patch.next_check_at = null;
    if (status === "blocked" || current.status === "achieved") patch.episode = current.episode + 1;
    if (status !== "blocked") Object.assign(patch, clearedBlocker);
  }
  Object.assign(patch, commitmentPatch(input));
  const blockerFields = { blockerKind: "blocker_kind", blockerSummary: "blocker_summary", unblockHint: "unblock_hint", waitingOn: "waiting_on" } as const;
  for (const [field, column] of Object.entries(blockerFields) as [keyof typeof blockerFields, typeof blockerFields[keyof typeof blockerFields]][]) {
    if (input[field] !== undefined) patch[column] = typeof input[field] === "string" ? input[field].trim() || null : null;
  }
  let parked = current.parkedAt !== null;
  let rearm = false;
  if (input.park !== undefined && !closed) {
    if (input.park && !parked) {
      Object.assign(patch, { parked_at: now, next_check_at: null });
      parked = true;
    } else if (!input.park && parked) {
      Object.assign(patch, { parked_at: null, last_progress_at: now, final_checkin_sent_at: null, auto_attempt_count: 0 });
      patch.episode = (typeof patch.episode === "number" ? patch.episode : current.episode) + 1;
      parked = false;
      rearm = true;
    }
  }
  if (current.status === "achieved" && (status === "open" || status === "blocked")) rearm = true;
  // A reopened or unparked objective is due again unless the caller scheduled (or cleared) it explicitly.
  if (rearm && !parked && input.nextCheckAt === undefined) {
    patch.next_check_at = afterSec(now, input.initialCheckDelaySec ?? 900);
  }
  if (input.nextCheckAt !== undefined) {
    if (input.nextCheckAt !== null && (closed || parked)) {
      throw new ObjectiveConflictError("invalid_transition", current.objectiveId,
        `Cannot schedule a check for a ${parked ? "parked" : status} objective`);
    }
    patch.next_check_at = input.nextCheckAt === null ? null
      : Math.max(Math.round(input.nextCheckAt), afterSec(now, input.minRecheckSec ?? 0));
  }
  const changed = Object.values(patch).some((value) => value !== undefined);
  const objective = changed ? mustPatch(db, current, patch, now) : current;
  if (closed || input.wakeAt !== undefined) settleObjectiveInbox(db, current.objectiveId, now, closed);
  if (typeof input.wakeAt === "number") enqueueInboxItem(db, {
    conversationId: current.originConversationId, kind: "timer", eventKey: `timer:${current.objectiveId}:${objective.version}`,
    objectiveId: current.objectiveId, dueAt: input.wakeAt, now, payload: { reason: objective.blockerSummary },
  });
  if (input.linkConversationId !== undefined) {
    linkObjectiveConversation(db, current.objectiveId, input.linkConversationId, now);
  }
  const summary = input.note?.trim() || (statusChanged ? `Status ${current.status} → ${status}` : "");
  const note = summary ? addObjectiveNote(db, {
    objectiveId: current.objectiveId, kind: input.noteKind ?? (statusChanged ? "status_changed" : "note"),
    author: input.author, authorAuthority: input.authorAuthority, conversationId: input.conversationId ?? null,
    runId: input.runId ?? null, summary, detail: input.noteDetail ?? (changed ? { patch } : undefined), now,
  }) : null;
  return { objective, changed, note };
}
