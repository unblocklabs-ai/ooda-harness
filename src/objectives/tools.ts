import { randomUUID } from "node:crypto";
import { Type, type Static } from "typebox";
import { Check, Clean } from "typebox/value";
import type { JsonSchemaObject, ToolCallContext } from "@unblocklabs/ooda-sdk";
import { thinkingLevelSchema } from "../config.ts";
import { errorMessage } from "../core/errors.ts";
import { verifiedHandle } from "../identities.ts";
import { ObjectiveConflictError, SignalInputError } from "../store/db.ts";
import { isLedgerOrchestrator } from "../store/ledger.ts";
import { isActiveObjective, originFromConversation, type ObjectiveUpdateInput } from "../store/objectives.ts";
import { watchView, type WatchRuntime } from "../signals/watches.ts";
import { jsonResult, omitBlankOptionalStrings, toolFailure, toolParameters } from "../tools/params.ts";
import type { SubagentManager } from "../subagents/manager.ts";
import { orchestratorTools } from "../subagents/tool-names.ts";
import { childSummary, runnerField, textList, toTextList, type StartOrchestrator } from "../subagents/tools.ts";
import {
  assignmentJoinModes, objectiveBlockerKinds, objectiveStatuses,
  type HarnessTool, type ObjectiveNoteRecord, type ObjectiveOutcomeDeclaration, type ObjectiveRecord, type ObjectiveStatus,
  type OodaConfig,
} from "../types.ts";
import {
  belongsToJob, callerAuthoritySnapshot, canControlObjective, canDiscloseObjectiveToCaller, canReadConversation, canReadObjective,
  captureAuthorityCeiling, createObjectiveReader, filterNotesForAudience, filterTrustedNotes, live, objectiveCallerFromContext,
  objectiveCeilingAuthority, OPERATOR_CLI_AUTHOR, type ObjectiveCaller, type ObjectiveRuntimeDeps,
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
  /** Starts and steers the orchestrators working on a goal; without it the tool only tracks goals. */
  orchestrators?: {
    start: StartOrchestrator;
    runs: Pick<SubagentManager, "message" | "statusSummary" | "terminate">;
    /** Why this run may not act through the given retired tool's grant, or undefined. */
    denial(retiredName: string, params: Record<string, unknown>, ctx: ToolCallContext): Promise<string | undefined>;
  };
  /** Tier-1 Typed Watches (`watch` / `unwatch` actions). */
  watches?: Pick<WatchRuntime, "arm" | "unwatch">;
}

const literals = <T extends string>(values: readonly T[], options?: { description: string }) => Type.Union(values.map((value) => Type.Literal(value)), options);
const text = Type.String({ minLength: 1 });
const blockerFields = {
  blockerKind: Type.Optional(literals(objectiveBlockerKinds)),
  blockerSummary: Type.Optional(text),
  waitingOn: Type.Optional(text),
  unblockHint: Type.Optional(text),
};
const time = Type.Optional(Type.Union([text, Type.Integer({ minimum: 0 }), Type.Null()]));
const trackingActions = ["list", "inspect", "amend", "check_in", "wait", "finish", "cancel", "watch", "unwatch", "get", "create", "update"] as const;
const assignmentActions = ["start", "continue", "steer", "resume"] as const;
/** What a child run may do with goals: read them. Only the main session changes one. */
const readActions = ["list", "get", "inspect"] as const;
const charterFields = ["mustKeep", "nonGoals", "deliverables"] as const;
const assignment = Type.Object({
  task: Type.String({ minLength: 1, description: "This pass for one orchestrator: outcome, constraints, and what done looks like. Self-contained unless fork is true." }),
  label: Type.Optional(Type.String({ minLength: 1, description: "Short human-readable title shown on the live task card." })),
  context: Type.Optional(text), constraints: Type.Optional(text), fork: Type.Optional(Type.Boolean()),
  profile: Type.Optional(text), runner: Type.Optional(runnerField), model: Type.Optional(text), thinkingLevel: Type.Optional(thinkingLevelSchema),
});
const assignmentFields = {
  assignments: Type.Optional(Type.Array(assignment, { minItems: 1, description: "start/continue: one orchestrator per item, run in parallel. Omit to run one on objective: the goal for start, this pass for continue." })),
  joinMode: Type.Optional(literals(assignmentJoinModes, { description: "When parallel assignments wake you: all (default) once every one has ended, any on each, all_or_error once all ended or as soon as one is blocked or fails." })),
  message: Type.Optional(text), runId: Type.Optional(text),
};
const objectivesParameters = Type.Object({
  action: literals([...assignmentActions, ...trackingActions]),
  ...assignmentFields,
  deliverables: Type.Optional(Type.Union(textList.anyOf, { description: "What the user should end up with. Replaces the list; [] clears it." })),
  mustKeep: Type.Optional(Type.Union(textList.anyOf, { description: "What the user will not trade away. Replaces the list; [] clears it." })),
  nonGoals: Type.Optional(Type.Union(textList.anyOf, { description: "What is out of bounds. Replaces the list; [] clears it." })),
  checkInAt: time, checkInEvery: time,
  continueUntil: time, deadline: time, until: time,
  outcome: Type.Optional(literals(["achieved", "concluded"] as const)),
  summary: Type.Optional(text), reason: Type.Optional(text),
  objectiveId: Type.Optional(text),
  dedupeKey: Type.Optional(Type.String({ minLength: 1, description: "create/start: a stable key for what this tracks (e.g. an incident or alert ID). While an active goal has it, that goal is reused instead of duplicated." })),
  scope: Type.Optional(literals(["conversation", "all"] as const)),
  statuses: Type.Optional(Type.Array(literals(objectiveStatuses))),
  includeParked: Type.Optional(Type.Boolean()),
  limit: Type.Optional(Type.Integer({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER })),
  noteLimit: Type.Optional(Type.Integer({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER })),
  title: Type.Optional(text),
  objective: Type.Optional(text),
  originalRequest: Type.Optional(Type.Union([text, Type.Null()], { description: "amend/update: replaces the recorded user request; null clears it." })),
  status: Type.Optional(literals([...objectiveStatuses, "parked"] as const)),
  ...blockerFields,
  park: Type.Optional(Type.Boolean()),
  unpark: Type.Optional(Type.Boolean()),
  nextCheckAt: time,
  linkConversationId: Type.Optional(text),
  note: Type.Optional(text),
  expectedVersion: Type.Optional(Type.Integer({ minimum: 1 })),
  match: Type.Optional(Type.Object({}, { additionalProperties: true })),
  whenState: Type.Optional(Type.Object({}, { additionalProperties: true })),
  sensor: Type.Optional(Type.Object({}, { additionalProperties: true })),
  ttlSec: Type.Optional(Type.Number({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER / 1000 })),
  watchId: Type.Optional(text),
});
/** A run as `inspect` shows it; `start` and `continue` return its IDs, label, and status only. */
const runView = JSON.parse(JSON.stringify(Type.Partial(childSummary))) as JsonSchemaObject;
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


const trackingDescription = "list and inspect read goals visible here (inspect: request, runs, reports, notes). amend changes the goal text, mustKeep, nonGoals, deliverables, originalRequest, continueUntil (how long the user wants work to go on), deadline, or check-ins. check_in only sets when you look at work that is still running: checkInEvery repeats (a duration like \"45m\"; 0 or null clears it), checkInAt is the next one (ISO time or \"45m\"); start and continue take both too, and the goal stays open. wait records that a goal is waiting (optional reason, and until: when to look again). finish closes it as achieved, or concluded for an honest wrap-up short of the target, with an optional summary; before continueUntil it also returns earlyFinish and the minutes left. cancel stops it and its running work; with runId it stops only that run and the goal stays open. A finished or cancelled goal can be reopened with continue. create tracks a goal without starting work; update edits any of these fields directly (also status, park/unpark, blocker fields, nextCheckAt, linkConversationId) or adds a note; watch arms a zero-token Typed Watch (match: {kind, key, ...}; whenState: {key, status, equals}; sensor: {type: http|tcp|command|script, ...}) that wakes the objective when the signal/condition occurs; unwatch cancels one (watchId) or all.";

const trackingParameters = Type.Object({
  ...Object.fromEntries(Object.entries(objectivesParameters.properties).filter(([name]) => !(name in assignmentFields))),
  action: literals(trackingActions),
});

const readParameters = Type.Object({
  ...Type.Pick(objectivesParameters, ["objectiveId", "scope", "statuses", "includeParked", "limit", "noteLimit"]).properties,
  action: literals(readActions),
});

/** What a run is shown of `objectives`: a child (`readOnly`) its reads; one that may not start orchestrators (CLI direct mode, a narrower policy) no assignments. */
export function presentTool(tool: HarnessTool, granted: (name: string) => boolean, readOnly = false): HarnessTool {
  if (tool.name !== "objectives") return tool;
  if (readOnly) return { ...tool, description: "Read the goals visible here: list them, or inspect one (its request, runs, reports, and notes). Only the main session can change a goal.",
    parameters: toolParameters(readParameters) };
  return granted(orchestratorTools.spawn) ? tool
    : { ...tool, description: `Track goals across turns and threads. ${trackingDescription}`, parameters: toolParameters(trackingParameters) };
}

/** Model-facing view: never exposes the frozen principal or authority ceiling. */
function objectiveView(objective: ObjectiveRecord) {
  return {
    objectiveId: objective.objectiveId, title: objective.title, objective: objective.objective, status: objective.status,
    parked: objective.parkedAt !== null, source: objective.source, version: objective.version, episode: objective.episode,
    blockerKind: objective.blockerKind, blockerSummary: objective.blockerSummary, waitingOn: objective.waitingOn,
    unblockHint: objective.unblockHint, originMedium: objective.originMedium, originChatType: objective.originChatType,
    cronJobId: objective.cronJobId, dedupeKey: objective.dedupeKey, latestRunId: objective.latestRunId, autoAttemptCount: objective.autoAttemptCount,
    outreachCount: objective.outreachCount, lastOutreachAt: iso(objective.lastOutreachAt), lastProgressAt: iso(objective.lastProgressAt),
    nextCheckAt: iso(objective.nextCheckAt), createdAt: iso(objective.createdAt), updatedAt: iso(objective.updatedAt),
    closedAt: iso(objective.closedAt), deliverables: objective.deliverables, mustKeep: objective.mustKeep, nonGoals: objective.nonGoals,
    checkInEveryMs: objective.checkInEveryMs, iterationCount: objective.iterationCount,
    continueUntil: iso(objective.continueUntil), deadline: iso(objective.deadlineAt), terminalOutcome: objective.terminalOutcome,
  };
}

function result(details: Record<string, unknown>) {
  return jsonResult(details, { structuredContent: details });
}

/** The shortest `wait`. */
const MIN_WAIT_MS = 10_000;

/** The largest magnitude a JS Date accepts; anything beyond it throws RangeError when rendered. */
const MAX_DATE_MS = 8_640_000_000_000_000;

const DURATION_UNITS_MS: Record<string, number> = {
  ms: 1, s: 1_000, sec: 1_000, secs: 1_000, second: 1_000, seconds: 1_000,
  m: 60_000, min: 60_000, mins: 60_000, minute: 60_000, minutes: 60_000,
  h: 3_600_000, hr: 3_600_000, hrs: 3_600_000, hour: 3_600_000, hours: 3_600_000,
  d: 86_400_000, day: 86_400_000, days: 86_400_000,
};
const RELATIVE_DURATION_RE = /^\+?(\d+(?:\.\d+)?)\s*(ms|secs?|seconds?|s|mins?|minutes?|m|hrs?|hours?|h|days?|d)$/i;

function parseTime(value: string | number | null | undefined, now: number, field = "nextCheckAt"): number | null | undefined {
  if (value === undefined || value === null) return value;
  let parsed: number;
  if (typeof value === "number") {
    parsed = value;
  } else {
    const trimmed = value.trim();
    const rel = RELATIVE_DURATION_RE.exec(trimmed);
    parsed = rel ? Math.round(now + Number(rel[1]) * DURATION_UNITS_MS[rel[2].toLowerCase()])
      : /^\d+$/.test(trimmed) ? Number(trimmed) : Date.parse(trimmed);
  }
  if (!Number.isFinite(parsed) || Math.abs(parsed) > MAX_DATE_MS) {
    throw new ObjectiveConflictError("invalid_input", null, `Invalid ${field}: ${value} (expected an ISO time, epoch milliseconds, or duration like "30m" / "3h")`);
  }
  return parsed;
}

/** A repeat interval in ms; `0` and null both mean none. */
function parseInterval(value: string | number | null | undefined, field: string): number | null | undefined {
  if (value === undefined || value === null) return value;
  const text = String(value).trim();
  const relative = RELATIVE_DURATION_RE.exec(text);
  const ms = relative ? Math.round(Number(relative[1]) * DURATION_UNITS_MS[relative[2].toLowerCase()]) : /^\d+$/.test(text) ? Number(text) : NaN;
  if (!(ms <= MAX_DATE_MS)) {
    throw new ObjectiveConflictError("invalid_input", null, `Invalid ${field}: ${value} (expected a duration like "45m" / "1h", milliseconds, or 0 for none)`);
  }
  return ms || null;
}

/** Unlike the other lists, an empty charter list is meaningful: it clears the field. */
const charterList = (value: string | string[] | undefined) => value === undefined ? undefined : toTextList(value) ?? [];

function nextCheckAt(value: ObjectivesInput["nextCheckAt"], now: number) {
  const requested = parseTime(value, now);
  return requested == null ? requested : Math.max(now + MIN_WAIT_MS, requested);
}

function authorLabel(caller: ObjectiveCaller, childRunId: string | undefined): string {
  if (childRunId) return `child:${childRunId}`;
  const { principal } = caller;
  const who = verifiedHandle(principal) ?? `${principal.medium}:${principal.userId ?? "unknown"}`;
  return `${caller.lane}:${who}`;
}

/**
 * Notes (and attempts) from conversations the caller cannot read stay hidden, and those from a private DM never
 * appear in a shared audience (even for an owner reading from a shared channel).
 */
function visibleNotes<T extends Pick<ObjectiveNoteRecord, "conversationId">>(caller: ObjectiveCaller, objective: ObjectiveRecord, notes: readonly T[]) {
  const readable = notes.filter(({ conversationId }) => conversationId === null || conversationId === objective.originConversationId
    || canReadConversation(caller, conversationId));
  return filterNotesForAudience(caller.db, readable, caller.chatType, objective.originConversationId);
}

export function createObjectiveTools(deps: ObjectiveToolDeps): HarnessTool[] {
  const { db } = deps;

  /** A child's own goal: its handoff already carries it, wherever the goal began. */
  const isOwnGoal = (caller: ObjectiveCaller, { objectiveId }: ObjectiveRecord) => caller.lane === "subagent" && !!caller.sessionId
    && db.getChildRunBySession(caller.sessionId)?.objectiveId === objectiveId;

  /** An exact lookup (by ID or dedupe key), so an owner may reach harness-internal goals from a shared channel. */
  function readable(caller: ObjectiveCaller, objective: ObjectiveRecord | null): objective is ObjectiveRecord {
    if (!objective || !canReadObjective(caller, objective)) return false;
    if (isOwnGoal(caller, objective)) return true;
    const linked = db.listObjectiveConversations(objective.objectiveId).some(({ conversationId }) => conversationId === caller.conversationId);
    return canDiscloseObjectiveToCaller(caller, objective, { linked, explicit: true });
  }

  /** Active objective already tracking this `dedupeKey`, if the caller may see and control it. A cron run joins only its own job's (even across isolated runs with distinct conversations). */
  function tracked({ input: { dedupeKey }, caller }: ActionCall): ObjectiveRecord | undefined {
    if (dedupeKey === undefined) return;
    if (caller.cronJob) {
      return db.listObjectives({ statuses: ["open", "blocked"], dedupeKey })
        .find((objective) => belongsToJob(objective, caller.cronJob)
          && readable(caller, objective) && canControlObjective(caller, objective));
    }
    if (!caller.conversationId) return;
    return db.listObjectives({ statuses: ["open", "blocked"], dedupeKey, originConversationId: caller.conversationId })
      .find((objective) => readable(caller, objective) && canControlObjective(caller, objective));
  }

  /** Another sighting of a tracked goal: recorded as a note, never as a rewrite of the goal or its lifecycle. */
  function reuse(call: ActionCall, current: ObjectiveRecord): ObjectiveRecord {
    const { input, now } = call;
    const blocked = current.status === "blocked";
    return db.updateObjective({ ...decide(call, current), noteKind: "reused",
      note: input.note ?? input.blockerSummary ?? input.objective ?? input.assignments?.[0]?.task ?? input.title ?? "Requested again",
      ...(blocked && { blockerKind: input.blockerKind, blockerSummary: input.blockerSummary, waitingOn: input.waitingOn, unblockHint: input.unblockHint }),
      ...(current.parkedAt === null && { nextCheckAt: nextCheckAt(input.nextCheckAt, now) }),
    }).objective;
  }

  function list({ input, ctx, caller }: ActionCall) {
    const statuses: readonly ObjectiveStatus[] = input.statuses ?? ["open", "blocked"];
    const all = db.listObjectives({
      statuses, includeParked: input.includeParked ?? true,
      ...(input.scope !== "all" && !caller.cronJob && { conversationId: ctx.conversationId }),
    });
    // Authorize before limiting so hidden rows never consume the caller's page, preserving `total`.
    const canRead = createObjectiveReader(caller);
    const linkedObjectiveIds = caller.conversationId ? db.listLinkedObjectiveIdsForConversation(caller.conversationId) : undefined;
    const inDefaultScope = (objective: ObjectiveRecord) => input.scope === "all" || !caller.cronJob
      || objective.originConversationId === ctx.conversationId || linkedObjectiveIds?.has(objective.objectiveId)
      || belongsToJob(objective, caller.cronJob);
    const visible = all.filter((objective) => inDefaultScope(objective) && canRead(objective)
      && (isOwnGoal(caller, objective) || canDiscloseObjectiveToCaller(caller, objective,
        { linked: linkedObjectiveIds?.has(objective.objectiveId), explicit: input.scope === "all" })));
    const limit = input.limit ?? 0;
    const page = limit > 0 ? visible.slice(0, limit) : visible;
    return result({ objectives: page.map(objectiveView), total: visible.length });
  }

  function create(call: ActionCall) {
    const { input, ctx, caller, childRunId, now } = call;
    if (!input.title || !input.objective) return toolFailure("create requires title and objective");
    const conversation = db.getConversation(ctx.conversationId);
    if (!conversation) return toolFailure("This conversation is not tracked");
    const status = input.status ?? "open";
    if (status !== "open" && status !== "blocked") return toolFailure("A new objective must be open or blocked");
    const existing = tracked(call);
    if (existing) return result({ objective: objectiveView(reuse(call, existing)), reused: true });
    const created = db.createObjective({
      source: "manual", title: input.title, objective: input.objective, status, dedupeKey: input.dedupeKey,
      cronJobId: caller.cronJob?.jobId, cronJobInstanceId: caller.cronJob?.jobInstanceId,
      blockerKind: input.blockerKind, blockerSummary: input.blockerSummary, waitingOn: input.waitingOn, unblockHint: input.unblockHint,
      ...originFromConversation(conversation), originPrincipal: ctx.principal,
      authorityCeiling: captureAuthorityCeiling(caller.toolAuthority, caller.toolConstraints, caller.grant),
      nextCheckAt: nextCheckAt(input.nextCheckAt, now), author: authorLabel(caller, childRunId), authorAuthority: callerAuthoritySnapshot(caller), now,
      mustKeep: charterList(input.mustKeep), nonGoals: charterList(input.nonGoals),
    });
    return result({ objective: objectiveView(created) });
  }

  /** When Mouth next looks at running work, as given. A time of 0 clears it, like null. */
  function checkIns({ checkInAt, checkInEvery }: ObjectivesInput, cfg: OodaConfig, now: number) {
    const floor = cfg.objectives.director.minCheckInSec * 1000;
    const at = checkInAt === 0 || checkInAt === "0" ? null : parseTime(checkInAt, now, "checkInAt");
    const every = parseInterval(checkInEvery, "checkInEvery");
    if (every && every < floor) {
      throw new ObjectiveConflictError("invalid_input", null, `checkInEvery ${checkInEvery} is ${every} ms, below the ${floor / 1000}s minimum. `
        + `Bare numbers are milliseconds: use a duration string like "30m" or "1h", or 0 / null for none`);
    }
    return { checkInAt: at && Math.max(now + floor, at), checkInEveryMs: every };
  }

  const nextCheckIn = (objectiveId: string) => {
    const at = db.nextCheckInAt(objectiveId);
    return at === null ? {} : { nextCheckInAt: iso(at) };
  };

  /** The user's commitment, as given: absent fields stay untouched. */
  function commitment(input: ObjectivesInput, cfg: OodaConfig, now: number) {
    const { deliverables, continueUntil, deadline, mustKeep, nonGoals } = input;
    return { ...checkIns(input, cfg, now), mustKeep: charterList(mustKeep), nonGoals: charterList(nonGoals),
      deliverables: charterList(deliverables), continueUntil: parseTime(continueUntil, now, "continueUntil"), deadlineAt: parseTime(deadline, now, "deadline") };
  }

  /** A deadline is one durable alarm in Mouth's inbox. */
  function armDeadline(cfg: OodaConfig, objective: ObjectiveRecord, now: number) {
    if (cfg.objectives.enabled) db.armDeadline(objective, now);
  }

  /**
   * Finished runs of a goal Mouth has now decided on need no further ledger attention. While the goal goes on, a run whose
   * report still waits for a Mouth turn (its own, or its joined group's) is not decided on yet: resolving it would drop it.
   */
  function settleRetriedRuns(objectiveId: string) {
    const runs = db.listObjectiveRuns(objectiveId);
    const unseen = db.listUnseenRunIds(objectiveId);
    const awaited = new Set(runs.flatMap(({ status, assignmentJoinMode, assignmentGroupId }) =>
      status === "running" && assignmentJoinMode !== "any" ? [assignmentGroupId] : []));
    for (const run of runs) {
      if (run.status === "running" || run.resolution || !isLedgerOrchestrator(run)) continue;
      if (!unseen.has(run.runId) && !(run.assignmentGroupId && awaited.has(run.assignmentGroupId))) db.resolveLedgerEntry(run.runId, "retried", "Continued with a new pass");
    }
  }

  /** `start`, unless its `dedupeKey` names a goal already tracked: then join that one, with a new pass only if nothing runs. */
  function start(call: ActionCall) {
    const existing = tracked(call);
    if (!existing) return assign(call);
    const running = db.listObjectiveRuns(existing.objectiveId).filter(({ status }) => status === "running");
    const current = reuse(call, existing);
    if (!running.length) return assign(call, current, { reused: true });
    return result({ objective: objectiveView(current), reused: true,
      runs: running.map(({ runId, label, childSessionId, status }) => ({ runId, label, childSessionId, status })) });
  }

  /** `start` a goal or `continue` one: the same pass of one or more parallel assignments. */
  function assign({ input, ctx, cfg, now }: ActionCall, current?: ObjectiveRecord, extra?: { reused: true }) {
    // On an existing goal `objective` names this pass; the goal itself changes only through amend.
    const passes: (Static<typeof assignment> | undefined)[] = input.assignments ?? [current && input.objective ? { task: input.objective } : undefined];
    const goal = current ? undefined : input.objective ?? (passes.length > 1 ? undefined : passes[0]?.task);
    if (!current && !goal && passes.length > 1) return toolFailure("start with several assignments requires objective: the goal they share");
    const committed = commitment(input, cfg, now);
    const group = passes.length > 1 ? { groupId: randomUUID(), joinMode: input.joinMode ?? "all" as const } : undefined;
    let objectiveId = current?.objectiveId;
    const started: Record<string, unknown>[] = [];
    const errors: string[] = [];
    for (const [index, pass] of passes.entries()) {
      const first = started.length === 0;
      try {
        const run = deps.orchestrators!.start({
          objectiveId, ...(!objectiveId && { objective: goal, dedupeKey: input.dedupeKey }), ...(!current && first && input.title && { objectiveTitle: input.title }),
          focus: pass && pass.task !== goal ? pass.task : undefined,
          label: pass?.label ?? (passes.length === 1 ? input.title : undefined), context: pass?.context, constraints: pass?.constraints,
          fork: pass?.fork, profile: pass?.profile, runner: pass?.runner, model: pass?.model, thinkingLevel: pass?.thinkingLevel,
          ...(first && { commitment: committed }), ...(group && { assignment: { ...group, index } }),
        }, ctx);
        objectiveId = run.objectiveId ?? objectiveId;
        started.push({ runId: run.runId, label: run.label, childSessionId: run.childSessionId, status: run.status });
      } catch (err) {
        if (passes.length === 1) throw err;
        errors.push(`${pass?.label ?? `assignment ${index + 1}`}: ${errorMessage(err)}`);
      }
    }
    const objective = objectiveId ? db.getObjective(objectiveId) : null;
    if (!started.length) return toolFailure(errors.join("\n"));
    if (current) settleRetriedRuns(current.objectiveId);
    if (objective) armDeadline(cfg, objective, now);
    return result({ ...(objective && { objective: objectiveView(objective), ...nextCheckIn(objective.objectiveId) }), runs: started, ...(errors.length && { errors }), ...extra });
  }

  async function steer({ input, ctx }: ActionCall, current: ObjectiveRecord) {
    if (!input.message) return toolFailure("steer requires message");
    const targets = db.listObjectiveRuns(current.objectiveId).filter(({ runId, status }) => input.runId ? runId === input.runId : status === "running");
    if (!targets.length) return toolFailure(input.runId ? `Run not found on this objective: ${input.runId}` : "Nothing is running on this objective; use continue");
    const { runs } = deps.orchestrators!;
    return result({ deliveries: await Promise.all(targets.map(async ({ runId }) =>
      ({ runId, ...await runs.message(runId, input.message!, ctx.sessionId, true, ctx) }))) });
  }

  /** A transition Mouth decided: the common fields of every direct status write. */
  function decide({ ctx, caller, childRunId, now }: ActionCall, current: ObjectiveRecord) {
    return { objectiveId: current.objectiveId, now, author: authorLabel(caller, childRunId), authorAuthority: callerAuthoritySnapshot(caller),
      conversationId: ctx.conversationId, runId: childRunId ?? null };
  }

  /** The goal's text, title, request, and commitment as given. Running children's notebooks follow an "amended" note. */
  function goalPatch({ input, cfg, now }: ActionCall, current: ObjectiveRecord) {
    const text = input.objective?.trim() === current.objective ? undefined : input.objective;
    return { ...commitment(input, cfg, now), title: input.title, objective: text, originalRequest: input.originalRequest,
      note: input.note ?? (text && "Objective text amended"), ...(text && { noteKind: "amended" }) };
  }

  /** New goal text keeps the charter it was written with: name what stayed, so the caller can decide whether it still fits. */
  function retained({ input }: ActionCall, before: ObjectiveRecord, after: ObjectiveRecord) {
    const kept = before.objective === after.objective ? [] : charterFields.filter((field) => input[field] === undefined && after[field].length);
    return kept.length ? { retainedCharter: Object.fromEntries(kept.map((field) => [field, after[field]])) } : {};
  }

  function amend(call: ActionCall, current: ObjectiveRecord) {
    const { cfg, now } = call;
    const { objective, changed } = db.updateObjective({ ...decide(call, current), noteKind: "amended", ...goalPatch(call, current) });
    armDeadline(cfg, objective, now);
    return result({ objective: objectiveView(objective), changed, ...retained(call, current, objective), ...nextCheckIn(objective.objectiveId) });
  }

  /** Sets, moves, or clears check-ins on running work; the goal's status never changes. */
  function checkIn(call: ActionCall, current: ObjectiveRecord) {
    const { input, cfg, now } = call;
    if (input.checkInAt === undefined && input.checkInEvery === undefined) return toolFailure("check_in requires checkInEvery or checkInAt (0 or null clears it)");
    const { objective, changed } = db.updateObjective({ ...decide(call, current), ...checkIns(input, cfg, now), note: input.note });
    return result({ objective: objectiveView(objective), changed, ...nextCheckIn(objective.objectiveId) });
  }

  /** Stops one running assignment so its goal can pivot; the goal stays open. */
  function cancelRun({ input, ctx }: ActionCall, current: ObjectiveRecord) {
    const run = db.listObjectiveRuns(current.objectiveId).find(({ runId }) => runId === input.runId);
    if (!run) return toolFailure(`Run not found on this objective: ${input.runId}`);
    if (run.status !== "running") return toolFailure(`Run ${run.runId} has already ended (${run.status})`);
    const { runId } = run;
    deps.orchestrators!.runs.terminate(ctx.sessionId, runId, input.reason ?? input.summary, ctx);
    return result({ objective: objectiveView(current), cancelledRunId: runId });
  }

  /** What a direct edit does to the deadline alarm: set anew when the deadline moved or the goal became active again. */
  function rearmDeadline({ input, cfg, now }: ActionCall, before: ObjectiveRecord, after: ObjectiveRecord) {
    if (isActiveObjective(after) && (input.deadline !== undefined || (!isActiveObjective(before) && after.deadlineAt !== null && after.deadlineAt > now))) {
      armDeadline(cfg, after, now);
    }
  }

  /** `edits` are the other fields an `update` changes along with the status. */
  function wait(call: ActionCall, current: ObjectiveRecord, edits: Partial<ObjectiveUpdateInput> = {}) {
    const { input, cfg, now } = call;
    const reason = input.reason ?? input.blockerSummary ?? null;
    if (current.status === "achieved") return toolFailure("This objective is finished; use continue to reopen it");
    const { maxWaitSec } = cfg.objectives.director;
    // Untimed only when waits are unlimited; the floor keeps a past time from waking Mouth in a loop.
    const latest = maxWaitSec > 0 ? now + maxWaitSec * 1000 : null;
    const requested = parseTime(input.until ?? input.nextCheckAt, now, "until") ?? latest;
    const until = requested === null ? null : Math.max(now + MIN_WAIT_MS, Math.min(requested, latest ?? requested));
    const { objective } = db.updateObjective({ ...decide(call, current), ...edits, status: "blocked", blockerKind: input.blockerKind, blockerSummary: reason,
      waitingOn: input.waitingOn, unblockHint: input.unblockHint, note: edits.note ?? reason ?? "Waiting", noteKind: edits.noteKind ?? "waiting",
      nextCheckAt: null, wakeAt: until });
    rearmDeadline(call, current, objective);
    return result({ objective: objectiveView(objective), waitingUntil: iso(until), ...retained(call, current, objective) });
  }

  async function close(call: ActionCall, current: ObjectiveRecord, cancel: boolean, edits: Partial<ObjectiveUpdateInput> = {}) {
    const { input, ctx, now } = call;
    const summary = input.summary ?? input.reason ?? input.note;
    const { objective } = db.updateObjective({ ...decide(call, current), ...edits, status: cancel ? "cancelled" : "achieved",
      terminalOutcome: cancel ? "cancelled" : input.outcome ?? "achieved", note: summary ?? edits.note, noteKind: cancel ? "status_changed" : "finished" });
    const { objectiveId, continueUntil } = objective;
    const remainingMin = cancel || continueUntil === null ? 0 : Math.ceil((continueUntil - now) / 60_000);
    await deps.onCancelObjective?.(objectiveId, summary ?? (cancel ? "Cancelled" : "Finished"), ctx);
    return result({ objective: objectiveView(objective), ...(remainingMin > 0 && { earlyFinish: true, continueUntilRemainingMin: remainingMin }) });
  }

  function get({ input, cfg, caller }: ActionCall, current: ObjectiveRecord) {
    const limit = input.noteLimit ?? cfg.objectives.director.maxNotesPerObjective;
    const notes = visibleNotes(caller, current, db.listObjectiveNotes(current.objectiveId, limit));
    const { trusted, untrusted } = filterTrustedNotes(notes, objectiveCeilingAuthority(current), caller.liveTools);
    const links = db.listObjectiveConversations(current.objectiveId);
    const shown = links.filter(({ conversationId }) => canReadConversation(caller, conversationId));
    const { orchestrators } = deps;
    const runs = visibleNotes(caller, current, db.listObjectiveRuns(current.objectiveId).map((run) =>
      ({ run, conversationId: db.getSessionById(run.parentSessionId)?.conversationId ?? "" })));
    return result({
      objective: { ...objectiveView(current), originalRequest: current.originalRequest }, ...nextCheckIn(current.objectiveId),
      ...(orchestrators && { runs: runs.map(({ run }) => orchestrators.runs.statusSummary(run)) }),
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

  /** Edits a goal directly; a status that ends or blocks it goes through close() or wait(). `parked` is a status here, as the schema offers it. */
  async function update(call: ActionCall, current: ObjectiveRecord) {
    const { input, caller, now } = call;
    const link = input.linkConversationId;
    if (link !== undefined && (!db.getConversation(link) || !canReadConversation(caller, link))) {
      return toolFailure(`Conversation not found: ${link}`);
    }
    const { status } = input;
    const park = status === "parked" || (input.unpark || status === "open" ? false : input.park);
    if (park && current.closedAt !== null) return toolFailure("A closed goal cannot be parked; use continue to reopen it");
    const edits: Partial<ObjectiveUpdateInput> = {
      ...goalPatch(call, current), expectedVersion: input.expectedVersion, park, linkConversationId: link,
      blockerKind: input.blockerKind, blockerSummary: input.blockerSummary, waitingOn: input.waitingOn, unblockHint: input.unblockHint,
      nextCheckAt: nextCheckAt(input.nextCheckAt, now),
    };
    if ((status === "achieved" || status === "cancelled") && status !== current.status) return close(call, current, status === "cancelled", edits);
    if (status === "blocked" && (status !== current.status || (input.until ?? input.nextCheckAt) !== undefined)) return wait(call, current, edits);
    const { objective, changed } = db.updateObjective({ ...decide(call, current), ...edits, status: status === "parked" ? undefined : status });
    rearmDeadline(call, current, objective);
    return result({ objective: objectiveView(objective), changed, ...retained(call, current, objective), ...nextCheckIn(objective.objectiveId) });
  }

  async function denied(tool: "spawn" | "message" | "terminate", input: ObjectivesInput, ctx: ToolCallContext) {
    const denial = deps.orchestrators ? await deps.orchestrators.denial(orchestratorTools[tool], input, ctx) : "Orchestrators are unavailable";
    return denial === undefined ? undefined : toolFailure(denial);
  }

  const objectives: HarnessTool = {
    name: objectiveToolNames[0],
    label: "Objectives",
    description: `Start, direct, and close goals. start opens a goal and puts orchestrators on it in the background (objective: the goal and acceptance criteria; assignments: one or more parallel passes; joinMode says when they wake you); it returns immediately. continue runs the next pass on objectiveId. steer sends message to its running orchestrators (or runId). ${trackingDescription}`,
    parameters: toolParameters(objectivesParameters),
    isAvailable: () => live(deps.cfg).objectives.enabled === true,
    outputSchema: {
      type: "object", properties: {
        objective: { type: "object" }, objectives: { type: "array", items: { type: "object" } }, total: { type: "integer" },
        runs: { type: "array", items: runView }, errors: { type: "array", items: { type: "string" } },
        deliveries: { type: "array", items: { type: "object" } }, cancelledRunId: { type: "string" },
        reused: { type: "boolean" }, changed: { type: "boolean" }, retainedCharter: { type: "object" },
        earlyFinish: { type: "boolean" }, continueUntilRemainingMin: { type: "integer" }, nextCheckInAt: { type: "string" }, waitingUntil: { type: ["string", "null"] },
        watch: { type: "object" }, firedImmediately: { type: "boolean" }, cancelled: { type: "array", items: { type: "object" } },
        notes: { type: "array", items: { type: "object" } }, untrustedEvidence: { type: "array", items: { type: "string" } },
        conversations: { type: "array", items: { type: "object" } }, hiddenConversations: { type: "integer" },
      },
    },
    async execute(raw, ctx) {
      const params = Clean(objectivesParameters, omitBlankOptionalStrings(raw, ["action"]));
      if (!Check(objectivesParameters, params)) return toolFailure("Invalid objectives parameters");
      const input = params as ObjectivesInput;
      if (ctx.lane === "subagent" && !(readActions as readonly string[]).includes(input.action)) {
        return toolFailure("A child run can only read goals (list, get, inspect). Use report to tell your parent what should change");
      }
      const cfg = live(deps.cfg);
      if (!cfg.objectives.enabled) return toolFailure("Objectives are disabled");
      const caller = objectiveCallerFromContext(deps, ctx);
      const call: ActionCall = { input, ctx, cfg, caller, childRunId: db.getChildRunBySession(ctx.sessionId)?.runId, now: Date.now() };
      try {
        if (input.action === "list") return list(call);
        if (input.action === "create") return create(call);
        if (input.action === "start") return await denied("spawn", input, ctx) ?? start(call);
        let objectiveId = input.objectiveId;
        if (!objectiveId && input.runId && (input.action === "steer" || input.action === "cancel")) {
          const child = db.getChildRun(input.runId);
          objectiveId = child?.objectiveId ?? (child ? db.getObjectiveForRun(child.runId)?.objectiveId : undefined);
          if (!objectiveId) return toolFailure(`Run not found on any objective: ${input.runId}`);
        }
        if (!objectiveId) return toolFailure(`${input.action} requires objectiveId`);
        const current = db.getObjective(objectiveId);
        // Unreadable and nonexistent look the same.
        if (!readable(caller, current)) {
          return toolFailure(input.objectiveId ? `Objective not found: ${objectiveId}` : `Run not found on any objective: ${input.runId}`);
        }
        if (input.action === "get" || input.action === "inspect") return get(call, current);
        if (!canControlObjective(caller, current)) return toolFailure("Insufficient authority to control this objective");
        if (input.action === "watch" || input.action === "unwatch") return watch(call, current);
        switch (input.action) {
          case "continue": case "resume": return await denied("spawn", input, ctx) ?? assign(call, current);
          case "steer": return await denied("message", input, ctx) ?? await steer(call, current);
          case "amend": return amend(call, current);
          case "check_in": return checkIn(call, current);
          case "wait": return wait(call, current);
          case "cancel": if (input.runId) return await denied("terminate", input, ctx) ?? cancelRun(call, current);
          // falls through
          case "finish": return await close(call, current, input.action === "cancel");
        }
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
      if (status !== "parked" && current.status !== status) {
        await deps.onCancelObjective?.(objectiveId, note ?? `Closed by operator (${status})`, null);
      }
      return { objective: updated.objective, changed: updated.changed };
    },
  };
}
