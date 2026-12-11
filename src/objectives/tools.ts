import { Type, type Static } from "typebox";
import { Check, Clean } from "typebox/value";
import type { ToolCallContext } from "@unblocklabs/ooda-sdk";
import { errorMessage } from "../core/errors.ts";
import { verifiedHandle } from "../identities.ts";
import { ObjectiveConflictError, SignalInputError } from "../store/db.ts";
import { originFromConversation } from "../store/objectives.ts";
import { watchView, type WatchRuntime } from "../signals/watches.ts";
import { jsonResult, omitBlankOptionalStrings, toolFailure, toolParameters } from "../tools/params.ts";
import {
  objectiveBlockerKinds, objectiveStatuses,
  type HarnessTool, type ObjectiveNoteRecord, type ObjectiveOutcomeDeclaration, type ObjectiveRecord, type ObjectiveStatus,
  type OodaConfig,
} from "../types.ts";
import {
  callerAuthoritySnapshot, canControlObjective, canDiscloseObjectiveToConversation, canReadConversation, canReadObjective,
  captureAuthorityCeiling, filterNotesForAudience, filterTrustedNotes, live, objectiveCallerFromContext, objectiveCeilingAuthority,
  OPERATOR_CLI_AUTHOR, type ObjectiveCaller, type ObjectiveRuntimeDeps,
} from "./access.ts";
import { iso } from "./wake.ts";

const objectiveToolNames = ["objectives", "report_outcome"] as const;

export type CancelObjectiveHandler = (objectiveId: string, reason: string, ctx: ToolCallContext | null) => void | Promise<void>;
/** `turnRunId` is the reporting turn; the host accepts it only from the child's currently executing turn. */
export type RecordChildOutcomeHandler = (
  runId: string, declaration: ObjectiveOutcomeDeclaration, turnRunId: string,
) => void | Promise<void>;

export interface ObjectiveToolDeps extends ObjectiveRuntimeDeps {
  /** Stop any running attempt tree after an objective is cancelled. */
  onCancelObjective?: CancelObjectiveHandler;
  /** Persist a child's declaration so the terminal commit can apply it. */
  onRecordChildOutcome?: RecordChildOutcomeHandler;
  /** Tier-1 Typed Watches (`watch` / `unwatch` actions). */
  watches?: Pick<WatchRuntime, "arm" | "unwatch">;
}

const literals = <T extends string>(values: readonly T[]) => Type.Union(values.map((value) => Type.Literal(value)));
const text = Type.String({ minLength: 1 });
const blockerFields = {
  blockerKind: Type.Optional(literals(objectiveBlockerKinds)),
  blockerSummary: Type.Optional(text),
  waitingOn: Type.Optional(text),
  unblockHint: Type.Optional(text),
};
const objectivesParameters = Type.Object({
  action: literals(["list", "get", "create", "update", "watch", "unwatch"] as const),
  objectiveId: Type.Optional(text),
  scope: Type.Optional(literals(["conversation", "all"] as const)),
  statuses: Type.Optional(Type.Array(literals(objectiveStatuses))),
  includeParked: Type.Optional(Type.Boolean()),
  limit: Type.Optional(Type.Integer({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER })),
  noteLimit: Type.Optional(Type.Integer({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER })),
  title: Type.Optional(text),
  objective: Type.Optional(text),
  status: Type.Optional(literals(objectiveStatuses)),
  ...blockerFields,
  park: Type.Optional(Type.Boolean()),
  unpark: Type.Optional(Type.Boolean()),
  nextCheckAt: Type.Optional(Type.Union([text, Type.Integer({ minimum: 0 }), Type.Null()])),
  linkConversationId: Type.Optional(text),
  note: Type.Optional(text),
  expectedVersion: Type.Optional(Type.Integer({ minimum: 1 })),
  match: Type.Optional(Type.Object({}, { additionalProperties: true })),
  whenState: Type.Optional(Type.Object({}, { additionalProperties: true })),
  sensor: Type.Optional(Type.Object({}, { additionalProperties: true })),
  ttlSec: Type.Optional(Type.Number({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER / 1000 })),
  watchId: Type.Optional(text),
});
type ObjectivesInput = Static<typeof objectivesParameters>;
/** One `objectives` tool call, after validation and caller resolution. */
type ActionCall = {
  input: ObjectivesInput; ctx: ToolCallContext; cfg: OodaConfig; caller: ReturnType<typeof objectiveCallerFromContext>;
  childRunId: string | undefined; now: number;
};
const reportOutcomeParameters = Type.Object({
  outcome: literals(["achieved", "blocked", "incomplete"] as const),
  ...blockerFields,
  summary: Type.Optional(text),
});


/** Model-facing view: never exposes the frozen principal or authority ceiling. */
function objectiveView(objective: ObjectiveRecord) {
  return {
    objectiveId: objective.objectiveId, title: objective.title, objective: objective.objective, status: objective.status,
    parked: objective.parkedAt !== null, source: objective.source, version: objective.version, episode: objective.episode,
    blockerKind: objective.blockerKind, blockerSummary: objective.blockerSummary, waitingOn: objective.waitingOn,
    unblockHint: objective.unblockHint, originMedium: objective.originMedium, originChatType: objective.originChatType,
    cronJobId: objective.cronJobId, latestRunId: objective.latestRunId, autoAttemptCount: objective.autoAttemptCount,
    outreachCount: objective.outreachCount, lastOutreachAt: iso(objective.lastOutreachAt), lastProgressAt: iso(objective.lastProgressAt),
    nextCheckAt: iso(objective.nextCheckAt), createdAt: iso(objective.createdAt), updatedAt: iso(objective.updatedAt),
    closedAt: iso(objective.closedAt),
  };
}

function result(details: Record<string, unknown>) {
  return jsonResult(details, { structuredContent: details });
}

/** The largest magnitude a JS Date accepts; anything beyond it throws RangeError when rendered. */
const MAX_DATE_MS = 8_640_000_000_000_000;

function parseTime(value: string | number | null | undefined): number | null | undefined {
  if (value === undefined || value === null) return value;
  const parsed = typeof value === "number" ? value
    : /^\d+$/.test(value.trim()) ? Number(value.trim()) : Date.parse(value.trim());
  if (!Number.isFinite(parsed) || Math.abs(parsed) > MAX_DATE_MS) {
    throw new ObjectiveConflictError("invalid_input", null, `Invalid nextCheckAt: ${value} (expected an ISO time or epoch milliseconds)`);
  }
  return parsed;
}

function authorLabel(caller: ObjectiveCaller, childRunId: string | undefined): string {
  if (childRunId) return `child:${childRunId}`;
  if (caller.stewardObjectiveIds) return "steward";
  const { principal } = caller;
  const who = verifiedHandle(principal) ?? `${principal.medium}:${principal.userId ?? "unknown"}`;
  return `${caller.lane}:${who}`;
}

/**
 * Notes written in conversations the caller cannot read stay hidden, and notes written in a private DM never
 * appear in a shared audience (even for an owner reading from a shared channel).
 */
function visibleNotes(caller: ObjectiveCaller, objective: ObjectiveRecord, notes: readonly ObjectiveNoteRecord[]) {
  const readable = notes.filter(({ conversationId }) => conversationId === null || conversationId === objective.originConversationId
    || canReadConversation(caller, conversationId));
  return filterNotesForAudience(caller.db, readable, caller.chatType, objective.originConversationId);
}

export function createObjectiveTools(deps: ObjectiveToolDeps): HarnessTool[] {
  const { db } = deps;

  function readable(caller: ObjectiveCaller, objective: ObjectiveRecord | null): objective is ObjectiveRecord {
    if (!objective || !canReadObjective(caller, objective)) return false;
    // A Steward turn runs in a fresh session with the origin's audience, dispatched for exactly these objectives.
    if (caller.stewardObjectiveIds?.has(objective.objectiveId)) return true;
    const here = caller.conversationId ? new Set([caller.conversationId]) : undefined;
    const linked = here && db.listObjectiveConversations(objective.objectiveId).some(({ conversationId }) => here.has(conversationId));
    return canDiscloseObjectiveToConversation(caller.cfg, objective, caller.chatType, caller.conversationId, linked ? here : undefined);
  }

  function list({ input, ctx, caller }: ActionCall) {
    const statuses: readonly ObjectiveStatus[] = input.statuses ?? ["open", "blocked"];
    const all = db.listObjectives({
      statuses, includeParked: input.includeParked ?? true, ...(input.scope !== "all" && { conversationId: ctx.conversationId }),
    });
    // Authorize before limiting so hidden rows never consume the caller's page.
    const visible = all.filter((objective) => readable(caller, objective));
    const limit = input.limit ?? 0;
    const page = limit > 0 ? visible.slice(0, limit) : visible;
    return result({ objectives: page.map(objectiveView), total: visible.length });
  }

  function create({ input, ctx, cfg, caller, childRunId, now }: ActionCall) {
    if (caller.stewardObjectiveIds) return toolFailure("A steward turn cannot create objectives; update the objectives it was given");
    if (!input.title || !input.objective) return toolFailure("create requires title and objective");
    const conversation = db.getConversation(ctx.conversationId);
    if (!conversation) return toolFailure("This conversation is not tracked");
    const status = input.status ?? "open";
    if (status !== "open" && status !== "blocked") return toolFailure("A new objective must be open or blocked");
    const { minRecheckSec, initialCheckDelaySec } = cfg.objectives.steward;
    const requested = parseTime(input.nextCheckAt);
    const nextCheckAt = requested === null ? null
      : Math.max(requested ?? now + initialCheckDelaySec * 1000, now + minRecheckSec * 1000);
    const created = db.createObjective({
      source: "manual", title: input.title, objective: input.objective, status,
      blockerKind: input.blockerKind, blockerSummary: input.blockerSummary, waitingOn: input.waitingOn, unblockHint: input.unblockHint,
      ...originFromConversation(conversation), originPrincipal: ctx.principal,
      authorityCeiling: captureAuthorityCeiling(caller.toolAuthority, caller.toolConstraints, caller.grant),
      nextCheckAt, author: authorLabel(caller, childRunId), authorAuthority: callerAuthoritySnapshot(caller), now,
    });
    return result({ objective: objectiveView(created) });
  }

  function get({ input, cfg, caller }: ActionCall, current: ObjectiveRecord) {
    const limit = input.noteLimit ?? cfg.objectives.steward.maxNotesPerObjective;
    const notes = visibleNotes(caller, current, db.listObjectiveNotes(current.objectiveId, limit));
    const { trusted, untrusted } = filterTrustedNotes(notes, objectiveCeilingAuthority(current));
    const links = db.listObjectiveConversations(current.objectiveId);
    const shown = links.filter(({ conversationId }) => canReadConversation(caller, conversationId));
    return result({
      objective: objectiveView(current),
      notes: trusted.map((note) => ({ ...note, createdAt: iso(note.createdAt) })), untrustedEvidence: untrusted,
      conversations: shown.map(({ conversationId, role, linkedAt }) => {
        const conversation = db.getConversation(conversationId);
        return { conversationId, role, linkedAt: iso(linkedAt), medium: conversation?.medium ?? null, chatType: conversation?.chatType ?? null };
      }),
      hiddenConversations: links.length - shown.length,
    });
  }

  function watch({ input, caller, childRunId }: ActionCall, current: ObjectiveRecord) {
    if (!deps.watches) return toolFailure("Watches are unavailable");
    if (input.action === "unwatch") {
      return result({ cancelled: deps.watches.unwatch(current.objectiveId, input.watchId).map(watchView) });
    }
    if (input.sensor !== undefined && !caller.authority.isOwner) {
      return toolFailure("Only the owner can attach sensors to watches");
    }
    const armed = deps.watches.arm({
      objective: current, match: input.match, whenState: input.whenState, sensor: input.sensor, ttlSec: input.ttlSec,
      createdBy: authorLabel(caller, childRunId), allowCodeSensors: caller.authority.isOwner,
    });
    return result({ watch: watchView(armed.watch), firedImmediately: armed.firedImmediately });
  }

  async function update({ input, ctx, cfg, caller, childRunId, now }: ActionCall, current: ObjectiveRecord) {
    if (input.park && input.unpark) return toolFailure("Use only one of park and unpark");
    if (caller.stewardObjectiveIds !== undefined) {
      if (input.unpark) return toolFailure("A steward turn cannot unpark a parked objective");
      if (current.parkedAt !== null || current.status === "achieved" || current.status === "cancelled") {
        return toolFailure(`Objective ${current.objectiveId} is no longer active for this steward turn`);
      }
      if (input.expectedVersion === undefined) {
        return toolFailure("Steward updates must pass expectedVersion");
      }
    }
    const link = input.linkConversationId;
    if (link !== undefined && (!db.getConversation(link) || !canReadConversation(caller, link))) {
      return toolFailure(`Conversation not found: ${link}`);
    }
    const updated = db.updateObjective({
      objectiveId: current.objectiveId, expectedVersion: input.expectedVersion, now,
      author: authorLabel(caller, childRunId), authorAuthority: callerAuthoritySnapshot(caller),
      conversationId: ctx.conversationId, runId: childRunId ?? null,
      status: input.status, park: input.park ? true : input.unpark ? false : undefined,
      title: input.title, objective: input.objective,
      blockerKind: input.blockerKind, blockerSummary: input.blockerSummary, waitingOn: input.waitingOn, unblockHint: input.unblockHint,
      nextCheckAt: parseTime(input.nextCheckAt), minRecheckSec: cfg.objectives.steward.minRecheckSec,
      initialCheckDelaySec: cfg.objectives.steward.initialCheckDelaySec,
      linkConversationId: link, note: input.note,
    });
    if (input.status === "cancelled" && current.status !== "cancelled") {
      await deps.onCancelObjective?.(current.objectiveId, input.note ?? "Cancelled", ctx);
    }
    return result({ objective: objectiveView(updated.objective), changed: updated.changed });
  }

  const objectives: HarnessTool = {
    name: objectiveToolNames[0],
    label: "Objectives",
    description: "Track goals across turns and threads. list/get read objectives visible here; create opens a goal for this conversation; update changes status, blocker, parking, schedule, links, or adds a note; watch arms a zero-token Typed Watch (match: {kind, key, ...}; whenState: {key, status, equals}; sensor: {type: http|tcp|command|script, ...}) that wakes the objective when the signal/condition occurs; unwatch cancels one (watchId) or all.",
    parameters: toolParameters(objectivesParameters),
    isAvailable: () => live(deps.cfg).objectives.enabled === true,
    outputSchema: {
      type: "object", properties: {
        objective: { type: "object" }, objectives: { type: "array", items: { type: "object" } },
        notes: { type: "array", items: { type: "object" } }, untrustedEvidence: { type: "array", items: { type: "string" } },
        conversations: { type: "array", items: { type: "object" } }, hiddenConversations: { type: "integer" },
      },
    },
    async execute(raw, ctx) {
      // Defense in depth with the engine's lane gate: a child reports through report_outcome only.
      if (ctx.lane === "subagent") return toolFailure("objectives tool is not available inside a subagent run; use report_outcome instead");
      const params = Clean(objectivesParameters, omitBlankOptionalStrings(raw, ["action"]));
      if (!Check(objectivesParameters, params)) return toolFailure("Invalid objectives parameters");
      const input = params as ObjectivesInput;
      const cfg = live(deps.cfg);
      if (!cfg.objectives.enabled) return toolFailure("Objectives are disabled");
      const caller = objectiveCallerFromContext(deps, ctx);
      const call: ActionCall = { input, ctx, cfg, caller, childRunId: db.getChildRunBySession(ctx.sessionId)?.runId, now: Date.now() };
      try {
        if (input.action === "list") return list(call);
        if (input.action === "create") return create(call);
        if (!input.objectiveId) return toolFailure(`${input.action} requires objectiveId`);
        const current = db.getObjective(input.objectiveId);
        // Unreadable and nonexistent look the same.
        if (!readable(caller, current)) return toolFailure(`Objective not found: ${input.objectiveId}`);
        if (input.action === "get") return get(call, current);
        if (!canControlObjective(caller, current)) return toolFailure("Insufficient authority to control this objective");
        if (input.action === "watch" || input.action === "unwatch") return watch(call, current);
        return await update(call, current);
      } catch (err) {
        if (err instanceof ObjectiveConflictError) return toolFailure(`${err.code}: ${err.message}`);
        if (err instanceof SignalInputError) return toolFailure(err.message);
        return toolFailure(errorMessage(err));
      }
    },
  };

  const reportOutcome: HarnessTool = {
    name: objectiveToolNames[1],
    label: "Report Outcome",
    description: "Child runs only: declare whether this attempt achieved its objective, is blocked (say on what and how to unblock), or is incomplete. Call once before finishing.",
    parameters: toolParameters(reportOutcomeParameters),
    // Only a child bound to an objective (an orchestrator, not a worker) can report one: never offer a call that must fail.
    isAvailable: ({ lane, sessionId }) => {
      if (live(deps.cfg).objectives.enabled !== true || lane !== "subagent") return false;
      const child = db.getChildRunBySession(sessionId);
      return !!child && !!(child.objectiveId ? db.getObjective(child.objectiveId) : db.getObjectiveForRun(child.runId));
    },
    outputSchema: { type: "object", properties: { objectiveId: { type: "string" }, runId: { type: "string" }, outcome: { type: "string" } } },
    async execute(raw, ctx) {
      const params = Clean(reportOutcomeParameters, omitBlankOptionalStrings(raw, ["outcome"]));
      if (!Check(reportOutcomeParameters, params)) return toolFailure("Invalid report_outcome parameters");
      const input = params as Static<typeof reportOutcomeParameters>;
      if (!live(deps.cfg).objectives.enabled) return toolFailure("Objectives are disabled");
      // Bound strictly to the caller's own child run.
      const child = db.getChildRunBySession(ctx.sessionId) ?? db.getChildRun(ctx.runId);
      if (!child || child.childSessionId !== ctx.sessionId) return toolFailure("report_outcome is only available inside a child run");
      if (child.status !== "running") return toolFailure("This child run has already finished");
      const objective = child.objectiveId ? db.getObjective(child.objectiveId) : db.getObjectiveForRun(child.runId);
      if (!objective) return toolFailure("This child run is not bound to an objective");
      if (objective.latestRunId !== child.runId) return toolFailure("A newer attempt owns this objective");
      if (objective.status === "cancelled") return toolFailure("This objective was cancelled");
      if (!deps.onRecordChildOutcome) return toolFailure("Outcome reporting is unavailable");
      const declaration: ObjectiveOutcomeDeclaration = {
        outcome: input.outcome,
        ...(input.blockerKind !== undefined && { blockerKind: input.blockerKind }),
        ...(input.blockerSummary !== undefined && { blockerSummary: input.blockerSummary }),
        ...(input.waitingOn !== undefined && { waitingOn: input.waitingOn }),
        ...(input.unblockHint !== undefined && { unblockHint: input.unblockHint }),
      };
      try {
        await deps.onRecordChildOutcome(child.runId, declaration, ctx.runId);
        const caller = objectiveCallerFromContext(deps, ctx);
        db.addObjectiveNote({
          objectiveId: objective.objectiveId, kind: "attempt_outcome_declared", author: `child:${child.runId}`,
          authorAuthority: callerAuthoritySnapshot(caller), conversationId: ctx.conversationId, runId: child.runId,
          summary: input.summary ?? `Attempt declared ${input.outcome}${input.blockerSummary ? `: ${input.blockerSummary}` : ""}`,
          detail: declaration, now: Date.now(),
        });
      } catch (err) {
        return toolFailure(errorMessage(err));
      }
      return result({ objectiveId: objective.objectiveId, runId: child.runId, outcome: input.outcome });
    },
  };

  return [objectives, reportOutcome];
}

// --- Operator surface (CLI / private Unix socket) ---

export const objectiveCloseStatuses = ["achieved", "cancelled", "parked"] as const;
export type ObjectiveCloseStatus = typeof objectiveCloseStatuses[number];

export interface ObjectiveDetail {
  objective: ObjectiveRecord;
  notes: ObjectiveNoteRecord[];
  conversations: ReturnType<ObjectiveToolDeps["db"]["listObjectiveConversations"]>;
}

/** Operator handlers backing `ooda objectives` and `/v1/objectives`. The socket attests the local operator. */
export interface ObjectivesOperatorApi {
  list(opts?: { all?: boolean; limit?: number }): { objectives: ObjectiveRecord[] };
  get(objectiveId: string): ObjectiveDetail | null;
  sweep(): Promise<unknown>;
  close(objectiveId: string, opts?: { status?: ObjectiveCloseStatus; note?: string }): Promise<{ objective: ObjectiveRecord; changed: boolean }>;
}

export function createObjectivesOperatorApi(deps: {
  db: ObjectiveToolDeps["db"];
  sweep: () => Promise<unknown>;
  onCancelObjective?: CancelObjectiveHandler;
}): ObjectivesOperatorApi {
  const { db } = deps;
  return {
    list: ({ all = false, limit = 0 } = {}) => ({
      objectives: db.listObjectives({ ...(!all && { statuses: ["open", "blocked"] as const }), limit }),
    }),
    get(objectiveId) {
      const objective = db.getObjective(objectiveId);
      return objective && {
        objective, notes: db.listObjectiveNotes(objectiveId), conversations: db.listObjectiveConversations(objectiveId),
      };
    },
    sweep: () => deps.sweep(),
    async close(objectiveId, { status = "achieved", note } = {}) {
      const current = db.getObjective(objectiveId);
      if (!current) throw new ObjectiveConflictError("not_found", objectiveId, `Unknown objective ${objectiveId}`);
      const updated = db.updateObjective({
        objectiveId, now: Date.now(), author: OPERATOR_CLI_AUTHOR,
        ...(status === "parked" ? { park: true } : { status }),
        note: note ?? (status === "parked" ? "Parked by operator" : `Closed by operator (${status})`),
      });
      if (status === "cancelled" && current.status !== "cancelled") {
        await deps.onCancelObjective?.(objectiveId, note ?? "Cancelled by operator", null);
      }
      return { objective: updated.objective, changed: updated.changed };
    },
  };
}
