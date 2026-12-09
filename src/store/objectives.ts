import { randomUUID } from "node:crypto";
import type { DatabaseSync, SQLInputValue } from "node:sqlite";
import type { ObjectiveBlockerKind, ObjectiveJudgeResult, Principal } from "@unblocklabs/ooda-sdk";
import { rawPrincipal } from "../identities.ts";
import {
  objectiveBlockerKinds, objectiveStatuses,
  type ChildRunRecord, type ObjectiveAuthorityCeiling, type ObjectiveConversationLink, type ObjectiveNoteRecord,
  type ObjectiveOutcomeDeclaration, type ObjectiveRecord, type ObjectiveSource, type ObjectiveStatus,
} from "../types.ts";
import { LEDGER_SCOPE_SQL } from "./ledger.ts";
import { sqlLimit, textOrNull, type Row } from "./records.ts";
import {
  deferRecoveryWorkOnOutage, LEDGER_REMINDER_WORK, releaseLedgerOwnership, reserveRecoveryWork, settleRecoveryWork, STEWARD_CHECK_WORK,
} from "./resilience.ts";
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

type Blocker = Partial<Pick<ObjectiveRecord, "blockerKind" | "blockerSummary" | "unblockHint" | "waitingOn">>;

export type CreateObjectiveInput = Origin & Blocker & {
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
export type ChildRunObjectiveInput = Origin & {
  mode: "create" | "resume";
  objectiveId?: string;
  title: string;
  objective: string;
  isAutoAttempt?: boolean;
  expectedVersion?: number;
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
  now: number;
  /** Claim provenance captured when the run's slot was claimed (`cron_runs.claim_context_json`). */
  claimContext?: unknown;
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
  /**
   * Ledger reminder budget (`subagents.ledger.maxRemindersPerRun`). Once a run's reminders are exhausted the
   * ledger no longer owns its objective. 0/absent = unlimited (the ledger owns it until resolved or released).
   */
  maxRemindersPerRun?: number;
  ledgerEnabled?: boolean;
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

export type ObjectiveUpdateInput = Blocker & {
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
const runningChild = (alias: string) =>
  `EXISTS (SELECT 1 FROM child_runs c WHERE c.objective_id = ${alias}.objective_id AND c.status = 'running')`;
/**
 * The ledger owns an objective while its latest run is an unresolved, undelivered orchestrator run whose ownership
 * was not released (Ledger→Steward handoff) and whose reminder budget is not exhausted.
 */
const ledgerOwned = (alias: string) => {
  return `EXISTS (SELECT 1 FROM child_runs c WHERE c.run_id = ${alias}.latest_run_id
  AND c.wake_delivered = 0 AND c.resolution IS NULL AND ${LEDGER_SCOPE_SQL}
  AND NOT EXISTS (SELECT 1 FROM recovery_work w WHERE w.kind = '${LEDGER_REMINDER_WORK}' AND w.subject_id = c.run_id
    AND w.ownership_state = 'released'))`;
};
const afterSec = (now: number, sec: number) => now + Math.round(sec * 1000);

// A due check may claim an expired hold. Staleness must wait for the recovery work to actually settle.
const awaitingRecovery = (alias: string, nowParam?: string) => `EXISTS (SELECT 1 FROM recovery_work w
  WHERE w.ownership_state = 'owned' AND w.infra_not_before ${nowParam ? "> " + nowParam : "IS NOT NULL"}
    AND ((w.kind = '${STEWARD_CHECK_WORK}' AND w.subject_id = ${alias}.objective_id)
      OR (w.kind = '${LEDGER_REMINDER_WORK}' AND w.subject_id = ${alias}.latest_run_id)))`;

function json(value: unknown): string | null {
  return value === undefined || value === null ? null : JSON.stringify(value);
}

function parseJson(value: Row[string] | undefined): unknown {
  if (typeof value !== "string") return null;
  try { return JSON.parse(value); }
  catch (error) { if (error instanceof SyntaxError) return null; throw error; }
}

function nullableNumber(value: Row[string] | undefined): number | null {
  return value == null ? null : Number(value);
}

function requireText(value: string, field: string, objectiveId: string | null = null): string {
  const text = value.trim();
  if (!text) throw new ObjectiveConflictError("invalid_input", objectiveId, `Objective ${field} must not be empty`);
  return text;
}

function blockerKind(value: unknown): ObjectiveBlockerKind | null {
  return typeof value === "string" && blockerSet.has(value) ? value as ObjectiveBlockerKind : null;
}

export function mapObjective(row: Row): ObjectiveRecord {
  return {
    objectiveId: String(row.objective_id), source: String(row.source) as ObjectiveSource,
    cronJobId: textOrNull(row.cron_job_id), cronJobInstanceId: textOrNull(row.cron_job_instance_id),
    version: Number(row.version), episode: Number(row.episode), title: String(row.title), objective: String(row.objective),
    status: String(row.status) as ObjectiveStatus, parkedAt: nullableNumber(row.parked_at),
    blockerKind: blockerKind(row.blocker_kind), blockerSummary: textOrNull(row.blocker_summary),
    unblockHint: textOrNull(row.unblock_hint), waitingOn: textOrNull(row.waiting_on),
    originConversationId: String(row.origin_conversation_id), originMedium: textOrNull(row.origin_medium),
    originAccountId: textOrNull(row.origin_account_id), originChannelId: textOrNull(row.origin_channel_id),
    originThreadId: textOrNull(row.origin_thread_id), originChatType: String(row.origin_chat_type),
    originPrincipal: (parseJson(row.origin_principal_json) ?? {}) as Principal,
    authorityCeiling: (parseJson(row.authority_ceiling_json) ?? {}) as ObjectiveAuthorityCeiling,
    latestRunId: textOrNull(row.latest_run_id), autoAttemptCount: Number(row.auto_attempt_count),
    lastProgressAt: Number(row.last_progress_at), nextCheckAt: nullableNumber(row.next_check_at),
    lastCheckedAt: nullableNumber(row.last_checked_at), lastOutreachAt: nullableNumber(row.last_outreach_at),
    outreachCount: Number(row.outreach_count), finalCheckinSentAt: nullableNumber(row.final_checkin_sent_at),
    createdAt: Number(row.created_at), updatedAt: Number(row.updated_at), closedAt: nullableNumber(row.closed_at),
  };
}

function mapNote(row: Row): ObjectiveNoteRecord {
  return {
    noteId: Number(row.note_id), objectiveId: String(row.objective_id), kind: String(row.kind), author: String(row.author),
    authorAuthority: parseJson(row.author_authority_json), conversationId: textOrNull(row.conversation_id),
    runId: textOrNull(row.run_id), summary: String(row.summary), detail: parseJson(row.detail_json), createdAt: Number(row.created_at),
  };
}

function mapLink(row: Row): ObjectiveConversationLink {
  return {
    objectiveId: String(row.objective_id), conversationId: String(row.conversation_id),
    role: String(row.role), linkedAt: Number(row.linked_at),
  };
}

// --- Reads ---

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
    where.push("o.status IN (SELECT value FROM json_each(?))");
    args.push(JSON.stringify(statuses));
  }
  if (conversationId !== undefined) {
    where.push(`(o.origin_conversation_id = ? OR EXISTS (SELECT 1 FROM objective_conversations l
      WHERE l.objective_id = o.objective_id AND l.conversation_id = ?))`);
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

export function listObjectiveConversations(db: DatabaseSync, objectiveId: string): ObjectiveConversationLink[] {
  return db.prepare("SELECT * FROM objective_conversations WHERE objective_id = ? ORDER BY linked_at, conversation_id")
    .all(objectiveId).map(mapLink);
}

function hasRunningAttempt(db: DatabaseSync, objectiveId: string): boolean {
  return !!db.prepare("SELECT 1 FROM child_runs WHERE objective_id = ? AND status = 'running' LIMIT 1").get(objectiveId);
}

function requireObjective(db: DatabaseSync, objectiveId: string): ObjectiveRecord {
  const objective = getObjective(db, objectiveId);
  if (!objective) throw new ObjectiveConflictError("not_found", objectiveId, `Unknown objective ${objectiveId}`);
  return objective;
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
export function linkObjectiveConversation(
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
  | "origin_chat_type" | "origin_principal_json" | "authority_ceiling_json",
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

// --- Creation & attempts ---

export function createObjective(db: DatabaseSync, input: CreateObjectiveInput): ObjectiveRecord {
  installOutageClock(db);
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
      outreach_count, created_at, updated_at
    ) VALUES (?, ?, ?, ?, 1, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, ?) RETURNING *`)
    .get(objectiveId, input.source ?? "orchestrator", input.cronJobId ?? null, input.cronJobInstanceId ?? null,
      title, objective, status, blocker.blocker_kind ?? null, blocker.blocker_summary ?? null, blocker.unblock_hint ?? null,
      blocker.waiting_on ?? null, input.originConversationId, input.originMedium, input.originAccountId, input.originChannelId,
      input.originThreadId, input.originChatType, JSON.stringify(rawPrincipal(input.originPrincipal)),
      JSON.stringify(input.authorityCeiling), input.latestRunId ?? null, now, input.nextCheckAt ?? null, now, now);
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
  db: DatabaseSync, child: Pick<ChildRunRecord, "runId" | "childSessionId">, childConversationId: string,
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
    if (current.status === "cancelled") {
      throw new ObjectiveConflictError("cancelled", current.objectiveId, `Objective ${current.objectiveId} is cancelled`);
    }
    if (input.isAutoAttempt && current.parkedAt !== null) {
      throw new ObjectiveConflictError("invalid_transition", current.objectiveId, `Objective ${current.objectiveId} is parked`);
    }
    if (input.expectedVersion !== undefined && input.expectedVersion !== current.version) {
      throw new ObjectiveConflictError("version_mismatch", current.objectiveId,
        `Objective ${current.objectiveId} is at version ${current.version}, expected ${input.expectedVersion}`);
    }
    if (hasRunningAttempt(db, current.objectiveId)) {
      throw new ObjectiveConflictError("attempt_running", current.objectiveId,
        `Objective ${current.objectiveId} already has a running attempt`);
    }
    // A new episode starts whenever the goal leaves a blocked, parked, or closed state.
    const newEpisode = current.status !== "open" || current.parkedAt !== null;
    objective = mustPatch(db, current, {
      status: "open", ...clearedBlocker, parked_at: null, final_checkin_sent_at: null, closed_at: null,
      latest_run_id: child.runId, next_check_at: null, last_progress_at: now,
      auto_attempt_count: input.isAutoAttempt ? current.autoAttemptCount + 1 : 0,
      episode: newEpisode ? current.episode + 1 : current.episode,
    }, now);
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
  let summary: string;
  if (current.status === "achieved") {
    // Closed by an authorized human while the attempt ran; keep it closed.
    patch = {};
    summary = terminalSummary(runStatus);
  } else if (runStatus === "killed") {
    patch = { parked_at: current.parkedAt ?? now, next_check_at: null };
    summary = "Attempt killed";
  } else if (runStatus === "interrupted") {
    // LedgerCoordinator owns restart recovery for the interrupted run.
    patch = { next_check_at: null };
    summary = "Attempt interrupted";
  } else if (declared === "blocked") {
    patch = {
      status: "blocked", ...blockerPatch(declaredOutcome), next_check_at: recheckAt, last_progress_at: now,
      episode: current.status === "blocked" ? current.episode : current.episode + 1,
    };
    // Child-authored blocker text stays in `detail` (untrusted); the trusted summary is static.
    summary = "Attempt declared blocked";
  } else if (declared === "achieved" && runStatus === "completed" && !opts.judgeEnabled) {
    patch = { status: "achieved", ...clearedBlocker, closed_at: now, next_check_at: null, last_progress_at: now };
    summary = "Attempt completed";
  } else if (declared === "achieved" && runStatus === "completed") {
    patch = { next_check_at: recheckAt };
    summary = "Attempt completed";
  } else {
    ({ patch, summary } = incompletePatch(current, opts, recheckAt, now, terminalSummary(runStatus)));
  }
  const next = mustPatch(db, current, patch, now);
  addObjectiveNote(db, {
    objectiveId: current.objectiveId, kind: runStatus === "killed" ? "parked" : "attempt_ended", author: HARNESS_AUTHOR, runId,
    summary, detail: { runStatus, declaredOutcome: declaredOutcome ?? null, status: next.status }, now,
  });
  return next;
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
    patch = { status: "achieved", ...clearedBlocker, closed_at: now, next_check_at: null, last_progress_at: now };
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
  installOutageClock(db);
  reconcileSpentCronFailures(db, now);
  const noTerminalNote = `NOT EXISTS (SELECT 1 FROM objective_notes n WHERE n.objective_id = o.objective_id
    AND n.run_id = o.latest_run_id AND n.kind IN ${terminalNoteKinds})`;
  const killed = db.prepare(`UPDATE objectives AS o SET parked_at = ?, next_check_at = NULL, version = version + 1, updated_at = ?
    WHERE o.status IN ${objectiveActiveStatusSql} AND o.parked_at IS NULL AND o.latest_run_id IS NOT NULL
      AND NOT ${runningChild("o")}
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
      AND NOT ${runningChild("o")}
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
      AND o.parked_at IS NULL AND o.next_check_at IS NULL AND NOT ${runningChild("o")}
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

/** Run only the unpaid objective write, never the spent payload. Caller owns the write transaction. */
export function reconcileSpentCronFailures(db: DatabaseSync, now: number): void {
  const rows = db.prepare(`SELECT r.id, r.job_id, r.job_instance_id, r.status, r.error, r.claim_context_json,
      j.enabled, j.objective_mode FROM cron_runs r LEFT JOIN cron_jobs j
      ON j.id = r.job_id AND j.instance_id = r.job_instance_id
    WHERE r.status <> 'running' AND json_valid(r.claim_context_json)
      AND json_type(r.claim_context_json, '$.pendingFailure') = 'object'
    ORDER BY r.started_at, r.rowid`).all();
  for (const row of rows) {
    const { pendingFailure, ...claim }: { pendingFailure: CronFailureObjectiveInput } = JSON.parse(String(row.claim_context_json));
    if (row.enabled === 1 && row.objective_mode !== "off" && pendingFailure.cronRunId === row.id &&
      pendingFailure.cronJobId === row.job_id && pendingFailure.cronJobInstanceId === row.job_instance_id &&
      (row.status === "error" || row.status === "interrupted" || (row.status === "ok" && row.error !== null))) {
      upsertCronFailureObjective(db, { ...pendingFailure, claimContext: claim, error: textOrNull(row.error), now });
    } else {
      db.prepare("UPDATE cron_runs SET claim_context_json = ? WHERE id = ?").run(JSON.stringify(claim), row.id);
    }
  }
}

export function upsertCronFailureObjective(
  db: DatabaseSync, input: CronFailureObjectiveInput,
): { objective: ObjectiveRecord; created: boolean } {
  const { now } = input;
  const claim = db.prepare(`UPDATE cron_runs SET claim_context_json = json_remove(claim_context_json, '$.pendingFailure')
    WHERE id = ? AND job_instance_id = ? AND json_type(claim_context_json, '$.pendingFailure') IS NOT NULL
    RETURNING claim_context_json`).get(input.cronRunId, input.cronJobInstanceId);
  const row = db.prepare(`SELECT * FROM objectives WHERE cron_job_id = ? AND cron_job_instance_id = ?
    AND status IN ${objectiveActiveStatusSql}`).get(input.cronJobId, input.cronJobInstanceId);
  let objective: ObjectiveRecord;
  let created = false;
  if (row) {
    const current = mapObjective(row);
    // Repeated failures dedupe into notes and keep the Steward's backoff; a parked objective stays parked.
    // Route and authority follow the latest job snapshot so a narrowed job never acts with its old ceiling.
    objective = mustPatch(db, current, {
      ...(current.parkedAt === null && current.nextCheckAt === null && { next_check_at: now }),
      origin_conversation_id: input.originConversationId, origin_medium: input.originMedium,
      origin_account_id: input.originAccountId, origin_channel_id: input.originChannelId,
      origin_thread_id: input.originThreadId, origin_chat_type: input.originChatType,
      origin_principal_json: JSON.stringify(rawPrincipal(input.originPrincipal)),
      authority_ceiling_json: JSON.stringify(input.authorityCeiling),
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
    summary: "Cron job failed",
    detail: {
      cronJobId: input.cronJobId, cronJobInstanceId: input.cronJobInstanceId, cronRunId: input.cronRunId, error: input.error,
      ...(claim ? { claim: JSON.parse(String(claim.claim_context_json)) } : input.claimContext !== undefined && { claim: input.claimContext }),
    }, now,
  });
  return { objective, created };
}

/** Cancel active objectives for a cron job that was deleted, disabled, or opted out of objective tracking. */
export function closeCronObjectivesForJob(db: DatabaseSync, cronJobId: string, reason: string, now: number): ObjectiveRecord[] {
  db.prepare(`UPDATE cron_runs SET claim_context_json = json_remove(claim_context_json, '$.pendingFailure')
    WHERE job_id = ? AND json_type(claim_context_json, '$.pendingFailure') IS NOT NULL`).run(cronJobId);
  const rows = db.prepare(`UPDATE objectives SET status = 'cancelled', closed_at = :now, next_check_at = NULL,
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
  // A later green run also discharges an earlier unpaid failure of this incarnation.
  db.prepare(`UPDATE cron_runs SET claim_context_json = json_remove(claim_context_json, '$.pendingFailure')
    WHERE job_id = ? AND job_instance_id = ? AND json_type(claim_context_json, '$.pendingFailure') IS NOT NULL
      AND rowid <= (SELECT rowid FROM cron_runs WHERE id = ?)`).run(cronJobId, cronJobInstanceId, runId);
  const row = db.prepare(`SELECT * FROM objectives WHERE cron_job_id = ? AND cron_job_instance_id = ?
    AND status IN ${objectiveActiveStatusSql}`).get(cronJobId, cronJobInstanceId);
  if (!row) return null;
  const objective = mustPatch(db, mapObjective(row), {
    status: "achieved", ...clearedBlocker, closed_at: now, next_check_at: null, last_progress_at: now,
  }, now);
  addObjectiveNote(db, {
    objectiveId: objective.objectiveId, kind: "cron_recovered", author: HARNESS_AUTHOR,
    summary: "Next scheduled cron run succeeded; objective closed", detail: { cronJobId, cronJobInstanceId, cronRunId: runId }, now,
  });
  return objective;
}

// --- Steward ---

type LedgerReconciliation = Pick<ClaimDueObjectivesOptions, "now" | "ledgerEnabled" | "maxRemindersPerRun" | "remindCooldownSec">;

export function reconcileUnremindableLedgerObjectives(db: DatabaseSync, opts: LedgerReconciliation): number {
  const rows = db.prepare(`SELECT c.run_id FROM objectives o JOIN child_runs c ON c.run_id = o.latest_run_id
    WHERE o.status IN ${objectiveActiveStatusSql} AND o.parked_at IS NULL AND c.objective_id = o.objective_id
      AND c.status <> 'running' AND ${ledgerOwned("o")}
      AND (:disabled OR (:budget > 0 AND c.remind_count >= :budget) OR (:once AND c.last_reminded_at IS NOT NULL)
        OR COALESCE(json_extract(c.telemetry_json, '$.suppressOriginWake'), 0) IN (1, 'true')
        OR NOT EXISTS (SELECT 1 FROM sessions s JOIN conversations p USING (conversation_id)
          WHERE s.session_id = c.parent_session_id AND s.status <> 'archived' AND (c.medium IS NULL OR c.medium = p.medium)))`)
    .all({ disabled: Number(opts.ledgerEnabled === false), budget: opts.maxRemindersPerRun ?? 0, once: Number(opts.remindCooldownSec === 0) });
  for (const { run_id } of rows) {
    releaseLedgerOwnership(db, String(run_id), opts.now);
    db.prepare("UPDATE recovery_work SET infra_not_before = NULL WHERE kind = ? AND subject_id = ?").run(LEDGER_REMINDER_WORK, run_id);
  }
  return rows.length;
}

/** Due, unparked, unowned objectives that are not held by an infra outage. */
function selectDueObjectives(db: DatabaseSync, opts: ClaimDueObjectivesOptions): ObjectiveRecord[] {
  const { now, maxItems, activeConversationIds = [] } = opts;
  reconcileUnremindableLedgerObjectives(db, opts);
  // Outage-held objectives wait for infra_not_before instead of advancing the Steward's backoff.
  return db.prepare(`SELECT o.* FROM objectives o
    WHERE o.status IN ${objectiveActiveStatusSql} AND o.parked_at IS NULL
      AND o.next_check_at IS NOT NULL AND o.next_check_at <= :now
      AND NOT ${runningChild("o")} AND NOT ${ledgerOwned("o")}
      AND NOT EXISTS (SELECT 1 FROM recovery_work w WHERE w.kind = '${STEWARD_CHECK_WORK}'
        AND w.subject_id = o.objective_id AND w.claim_token IS NOT NULL)
      AND NOT ${awaitingRecovery("o", ":now")}
      AND o.origin_conversation_id NOT IN (SELECT value FROM json_each(:active))
    ORDER BY o.next_check_at, o.objective_id LIMIT :limit`)
    .all({ now, active: JSON.stringify(activeConversationIds), limit: sqlLimit(maxItems) }).map(mapObjective);
}

/** The next Steward check delay: grows geometrically across consecutive claims with no intervening progress. */
function nextCheckDelayMs(objective: ObjectiveRecord, opts: ClaimDueObjectivesOptions): number {
  const { now, minRecheckSec, maxBackoffSec, backoffFactor = 4 } = opts;
  const initialMs = Math.max(0, (opts.initialBackoffSec ?? minRecheckSec) * 1000);
  const previous = objective.lastCheckedAt !== null && objective.lastCheckedAt >= objective.lastProgressAt
    ? (objective.nextCheckAt ?? now) - objective.lastCheckedAt : 0;
  let delayMs = previous > 0 ? Math.max(previous * backoffFactor, initialMs) : initialMs;
  delayMs = Math.max(delayMs, minRecheckSec * 1000);
  if (maxBackoffSec > 0) delayMs = Math.min(delayMs, maxBackoffSec * 1000);
  return Math.max(1, Math.round(delayMs));
}

/**
 * Synchronous legacy acknowledgement. Model-backed checks use reserveDueObjectives and settle separately.
 */
export function claimDueObjectives(db: DatabaseSync, opts: ClaimDueObjectivesOptions): ObjectiveRecord[] {
  return reserveDueObjectives(db, { ...opts, daemonId: "synchronous" }).map(({ objective, claimToken }) => {
    settleRecoveryWork(db, STEWARD_CHECK_WORK, objective.objectiveId, claimToken, opts.now);
    return requireObjective(db, objective.objectiveId);
  });
}

export type ReservedObjectiveCheck = {
  objective: ObjectiveRecord;
  claimToken: string;
  /** Kept for existing callers; reservation leaves these timestamps untouched. */
  previous: { lastCheckedAt: number | null; nextCheckAt: number | null };
};

/**
 * Reserve-then-settle Steward claim (v0.0.22): each due objective gets a `recovery_work` claim before its
 * backoff advances. Objectives whose work is already claimed (another sweep or daemon) are skipped.
 * Settle with settleRecoveryWork once the check ran, or refundObjectiveCheckOnOutage on a retryable outage.
 */
export function reserveDueObjectives(db: DatabaseSync, opts: ClaimDueObjectivesOptions & { daemonId: string }): ReservedObjectiveCheck[] {
  const { now } = opts;
  const reserved: ReservedObjectiveCheck[] = [];
  // Only a successful token settlement charges a check. Proposals can disappear with this connection:
  // the durable due time is unchanged and another daemon can reclaim the reservation.
  // The backoff applies whenever the check's *schedule* is untouched (next_check_at still the claimed value), not
  // only when nothing changed: a check that edits blockerSummary or status bumps the version (a blocked transition
  // also the episode) but must still back off. A close, park, unpark, reopen, or explicit re-schedule rewrites
  // next_check_at and wins.
  db.exec(`CREATE TEMP TABLE IF NOT EXISTS steward_check_proposals_v2(token TEXT PRIMARY KEY, delay_ms INTEGER NOT NULL,
      claimed_next_check_at INTEGER);
    CREATE TEMP TRIGGER IF NOT EXISTS settle_steward_check_v2 AFTER UPDATE OF settled_at ON main.recovery_work
    WHEN NEW.kind = '${STEWARD_CHECK_WORK}' AND OLD.claim_token IS NOT NULL AND NEW.claim_token IS NULL
    BEGIN
      UPDATE objectives SET last_checked_at = NEW.settled_at,
        next_check_at = NEW.settled_at + (SELECT delay_ms FROM steward_check_proposals_v2 WHERE token = OLD.claim_token),
        updated_at = NEW.settled_at
      WHERE objective_id = NEW.subject_id AND status IN ${objectiveActiveStatusSql}
        AND EXISTS (SELECT 1 FROM steward_check_proposals_v2 p WHERE p.token = OLD.claim_token
          AND objectives.next_check_at IS p.claimed_next_check_at);
    END;`);
  db.prepare(`DELETE FROM steward_check_proposals_v2 WHERE NOT EXISTS
    (SELECT 1 FROM recovery_work WHERE kind = ? AND claim_token = token)`).run(STEWARD_CHECK_WORK);
  for (const objective of selectDueObjectives(db, opts)) {
    const claimToken = reserveRecoveryWork(db, {
      kind: STEWARD_CHECK_WORK, subjectId: objective.objectiveId, daemonId: opts.daemonId,
      version: objective.version + 1, episode: objective.episode, now,
    });
    if (!claimToken) continue;
    // Fence older actors now; completing this same check must not invalidate its own outreach CAS.
    const claimed = mustPatch(db, objective, {}, now);
    db.prepare("INSERT INTO steward_check_proposals_v2 VALUES (?, ?, ?)").run(claimToken, nextCheckDelayMs(objective, opts), claimed.nextCheckAt);
    reserved.push({ objective: claimed, claimToken, previous: { lastCheckedAt: objective.lastCheckedAt, nextCheckAt: objective.nextCheckAt } });
  }
  return reserved;
}

/**
 * A Steward check hit a retryable infra outage (or was aborted before it could act): release the claim without
 * advancing anything. With `notBefore` the objective is held until then; no timestamp rollback is necessary.
 */
export function refundObjectiveCheck(db: DatabaseSync, input: {
  objectiveId: string; claimToken: string; claimedVersion: number;
  previous: ReservedObjectiveCheck["previous"]; notBefore: number | null; now: number;
}): { refunded: boolean; restored: boolean } {
  const { objectiveId, claimToken, now } = input;
  const refunded = input.notBefore === null
    // Aborting the recovery check is not evidence of recovery. Preserve any previous outage hold.
    ? db.prepare("UPDATE recovery_work SET claim_token = NULL, updated_at = ? WHERE kind = ? AND subject_id = ? AND claim_token = ?")
      .run(now, STEWARD_CHECK_WORK, objectiveId, claimToken).changes > 0
    : deferRecoveryWorkOnOutage(db, STEWARD_CHECK_WORK, objectiveId, claimToken, input.notBefore, now);
  if (!refunded) return { refunded: false, restored: false };
  const restored = !!db.prepare("SELECT 1 FROM objectives WHERE objective_id = ? AND version = ?").get(objectiveId, input.claimedVersion);
  return { refunded, restored };
}

// Preserve the intervals themselves: progress or a final check-in may land partway through a hold.
// Recording at the shared SQLite transition covers both Ledger and Steward, including restart.
function installOutageClock(db: DatabaseSync): void {
  if (db.prepare("SELECT 1 FROM sqlite_schema WHERE type = 'trigger' AND name = 'record_objective_outage'").get()) return;
  db.exec(`CREATE TABLE IF NOT EXISTS objective_outage_intervals (
      objective_id TEXT NOT NULL REFERENCES objectives(objective_id) ON DELETE CASCADE, started_at INTEGER NOT NULL, until_at INTEGER NOT NULL,
      PRIMARY KEY(objective_id, started_at));
    CREATE TRIGGER IF NOT EXISTS record_objective_outage AFTER UPDATE OF infra_not_before ON recovery_work
    WHEN NEW.infra_not_before > NEW.updated_at AND NEW.kind IN ('${STEWARD_CHECK_WORK}', '${LEDGER_REMINDER_WORK}')
    BEGIN
      INSERT INTO objective_outage_intervals SELECT objective_id, NEW.updated_at, NEW.infra_not_before FROM objectives
        WHERE (NEW.kind = '${STEWARD_CHECK_WORK}' AND objective_id = NEW.subject_id)
           OR (NEW.kind = '${LEDGER_REMINDER_WORK}' AND latest_run_id = NEW.subject_id)
        ON CONFLICT(objective_id, started_at) DO UPDATE SET until_at = MAX(until_at, excluded.until_at);
    END;
    INSERT OR IGNORE INTO objective_outage_intervals
      SELECT o.objective_id, w.updated_at, w.infra_not_before FROM recovery_work w JOIN objectives o
        ON (w.kind = '${STEWARD_CHECK_WORK}' AND w.subject_id = o.objective_id)
        OR (w.kind = '${LEDGER_REMINDER_WORK}' AND w.subject_id = o.latest_run_id)
      WHERE w.infra_not_before > w.updated_at;`);
}

export function listStaleObjectivesForCheckinOrPark(
  db: DatabaseSync, opts: StaleObjectiveOptions,
): { checkin: ObjectiveRecord[]; park: ObjectiveRecord[] } {
  const { now, autoParkAfterDays, parkGraceHours, activeConversationIds = [], checkinEnabled = true } = opts;
  if (!(autoParkAfterDays > 0)) return { checkin: [], park: [] };
  // An infra outage is not a lack of progress: held objectives never age toward check-in or auto-park.
  const rows = db.prepare(`SELECT o.* FROM objectives o
    WHERE o.status IN ${objectiveActiveStatusSql} AND o.parked_at IS NULL AND o.last_progress_at <= :cutoff
      AND NOT ${runningChild("o")} AND NOT ${awaitingRecovery("o")}
      AND o.origin_conversation_id NOT IN (SELECT value FROM json_each(:active))
    ORDER BY o.last_progress_at, o.objective_id`)
    .all({ cutoff: now - Math.round(autoParkAfterDays * 86_400_000), active: JSON.stringify(activeConversationIds) })
    .map(mapObjective);
  const checkin: ObjectiveRecord[] = [];
  const park: ObjectiveRecord[] = [];
  const intervals = rows.length && db.prepare("SELECT 1 FROM sqlite_schema WHERE name = 'objective_outage_intervals'").get()
    ? db.prepare(`SELECT started_at, until_at FROM objective_outage_intervals
        WHERE objective_id = ? AND until_at > ? AND started_at < ? ORDER BY started_at`) : undefined;
  for (const objective of rows) {
    const holds = intervals?.all(objective.objectiveId, objective.lastProgressAt, now) ?? [];
    const elapsed = (since: number) => {
      let cursor = since, held = 0;
      for (const row of holds) {
        const end = Math.min(now, Number(row.until_at));
        held += Math.max(0, end - Math.max(cursor, Number(row.started_at)));
        cursor = Math.max(cursor, end);
      }
      return now - since - held;
    };
    if (elapsed(objective.lastProgressAt) < autoParkAfterDays * 86_400_000) continue;
    if (objective.finalCheckinSentAt === null) (checkinEnabled ? checkin : park).push(objective);
    else if (graceElapsed(objective, now, parkGraceHours) && elapsed(objective.finalCheckinSentAt) >= parkGraceHours * 3_600_000) park.push(objective);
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
    || current.finalCheckinSentAt !== null || current.parkedAt !== null
    || (current.status !== "open" && current.status !== "blocked")) return null;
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
  if (!current || current.parkedAt !== null || (current.status !== "open" && current.status !== "blocked")
    || (input.expectedVersion !== undefined && current.version !== input.expectedVersion)
    || (requireCheckin && !graceElapsed(current, now, input.parkGraceHours))
    || db.prepare(`SELECT 1 FROM objectives o WHERE o.objective_id = ? AND ${awaitingRecovery("o")}`).get(current.objectiveId)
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
  if (input.expectedVersion !== undefined && input.expectedVersion !== current.version) {
    throw new ObjectiveConflictError("version_mismatch", current.objectiveId,
      `Objective ${current.objectiveId} is at version ${current.version}, expected ${input.expectedVersion}`);
  }
  if (current.status === "cancelled") {
    throw new ObjectiveConflictError("cancelled", current.objectiveId, `Objective ${current.objectiveId} is cancelled`);
  }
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
    if (closed) patch.next_check_at = null;
    if (status === "blocked" || current.status === "achieved") patch.episode = current.episode + 1;
    if (status !== "blocked") Object.assign(patch, clearedBlocker);
  }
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
  const changed = Object.keys(patch).length > 0;
  const objective = changed ? mustPatch(db, current, patch, now) : current;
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
