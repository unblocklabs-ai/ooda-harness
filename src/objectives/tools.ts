import { randomUUID } from "node:crypto";
import { Type, type Static } from "typebox";
import { Check, Clean } from "typebox/value";
import type { ToolCallContext } from "@unblocklabs/ooda-sdk";
import { directorEnabled, thinkingLevelSchema } from "../config.ts";
import { errorMessage } from "../core/errors.ts";
import { verifiedHandle } from "../identities.ts";
import { ObjectiveConflictError, SignalInputError } from "../store/db.ts";
import { isLedgerOrchestrator } from "../store/ledger.ts";
import { HARNESS_AUTHOR, originFromConversation } from "../store/objectives.ts";
import { watchView, type WatchRuntime } from "../signals/watches.ts";
import { jsonResult, omitBlankOptionalStrings, toolFailure, toolParameters } from "../tools/params.ts";
import type { SubagentManager } from "../subagents/manager.ts";
import { orchestratorTools } from "../subagents/tool-names.ts";
import { textList, toTextList, type StartOrchestrator } from "../subagents/tools.ts";
import {
  assignmentJoinModes, objectiveBlockerKinds, objectiveStatuses,
  type HarnessTool, type ObjectiveNoteRecord, type ObjectiveOutcomeDeclaration, type ObjectiveRecord, type ObjectiveStatus,
  type OodaConfig,
} from "../types.ts";
import {
  callerAuthoritySnapshot, canControlObjective, canDiscloseObjectiveToConversation, canReadConversation, canReadObjective,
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
    runs: Pick<SubagentManager, "message" | "statusSummary">;
    /** Why this run may not act through the given retired tool's grant, or undefined. */
    denial(retiredName: string, params: Record<string, unknown>, ctx: ToolCallContext): Promise<string | undefined>;
  };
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
const time = Type.Optional(Type.Union([text, Type.Integer({ minimum: 0 }), Type.Null()]));
const trackingActions = ["list", "inspect", "amend", "wait", "finish", "cancel", "watch", "unwatch", "get", "create", "update"] as const;
const assignmentActions = ["start", "continue", "steer", "resume"] as const;
const assignment = Type.Object({
  task: Type.String({ minLength: 1, description: "This pass for one orchestrator: outcome, constraints, and what done looks like. Self-contained unless fork is true." }),
  label: Type.Optional(Type.String({ minLength: 1, description: "Short human-readable title shown on the live task card." })),
  context: Type.Optional(text), constraints: Type.Optional(text), fork: Type.Optional(Type.Boolean()),
  profile: Type.Optional(text), model: Type.Optional(text), thinkingLevel: Type.Optional(thinkingLevelSchema),
});
const assignmentFields = {
  assignments: Type.Optional(Type.Array(assignment, { minItems: 1, description: "start/continue: one orchestrator per item, run in parallel. Omit to run one on objective: the goal for start, this pass for continue." })),
  joinMode: Type.Optional(literals(assignmentJoinModes)),
  message: Type.Optional(text), runId: Type.Optional(text),
};
const objectivesParameters = Type.Object({
  action: literals([...assignmentActions, ...trackingActions]),
  ...assignmentFields,
  deliverables: Type.Optional(textList),
  continueUntil: time, deadline: time, until: time,
  outcome: Type.Optional(literals(["achieved", "concluded"] as const)),
  summary: Type.Optional(text), reason: Type.Optional(text),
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


const trackingDescription = "list and inspect read goals visible here (inspect: request, runs, reports, notes). amend changes the goal text, deliverables, continueUntil (minimum effort), or deadline. wait records that nothing can move until reason is resolved (until: when to look again). finish closes it as achieved, or concluded for an honest wrap-up short of the target. cancel stops it and its running work. create tracks a goal without starting work; update changes status, blocker, parking, schedule, links, or adds a note; watch arms a zero-token Typed Watch (match: {kind, key, ...}; whenState: {key, status, equals}; sensor: {type: http|tcp|command|script, ...}) that wakes the objective when the signal/condition occurs; unwatch cancels one (watchId) or all.";

const trackingParameters = Type.Object({
  ...Object.fromEntries(Object.entries(objectivesParameters.properties).filter(([name]) => !(name in assignmentFields))),
  action: literals(trackingActions),
});

/** What a run that may not start orchestrators (CLI direct mode, a narrower policy) is shown of `objectives`. */
export function presentTool(tool: HarnessTool, granted: (name: string) => boolean): HarnessTool {
  return tool.name !== "objectives" || granted(orchestratorTools.spawn) ? tool
    : { ...tool, description: `Track goals across turns and threads. ${trackingDescription}`, parameters: toolParameters(trackingParameters) };
}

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
    closedAt: iso(objective.closedAt), deliverables: objective.deliverables, iterationCount: objective.iterationCount,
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

function parseTime(value: string | number | null | undefined, field = "nextCheckAt"): number | null | undefined {
  if (value === undefined || value === null) return value;
  const parsed = typeof value === "number" ? value
    : /^\d+$/.test(value.trim()) ? Number(value.trim()) : Date.parse(value.trim());
  if (!Number.isFinite(parsed) || Math.abs(parsed) > MAX_DATE_MS) {
    throw new ObjectiveConflictError("invalid_input", null, `Invalid ${field}: ${value} (expected an ISO time or epoch milliseconds)`);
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
    // Authorize before limiting so hidden rows never consume the caller's page, preserving `total`.
    const canRead = createObjectiveReader(caller);
    const here = caller.conversationId ? new Set([caller.conversationId]) : undefined;
    const linkedObjectiveIds = caller.conversationId ? db.listLinkedObjectiveIdsForConversation(caller.conversationId) : undefined;
    const visible = all.filter((objective) => {
      if (!canRead(objective)) return false;
      if (caller.stewardObjectiveIds?.has(objective.objectiveId)) return true;
      const linked = linkedObjectiveIds?.has(objective.objectiveId) ? here : undefined;
      return canDiscloseObjectiveToConversation(caller.cfg, objective, caller.chatType, caller.conversationId, linked);
    });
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

  /** The user's commitment, as given: absent fields stay untouched. */
  function commitment({ deliverables, continueUntil, deadline }: ObjectivesInput) {
    return { deliverables: toTextList(deliverables), continueUntil: parseTime(continueUntil, "continueUntil"), deadlineAt: parseTime(deadline, "deadline") };
  }

  /** A deadline is one durable alarm in Mouth's inbox. */
  function armDeadline(cfg: OodaConfig, objective: ObjectiveRecord, now: number) {
    if (directorEnabled(cfg)) db.armDeadline(objective, now);
  }

  /**
   * Finished runs of a goal Mouth has now decided on need no further ledger attention. While the goal goes on, a run whose
   * report still waits for a Mouth turn (its own, or its joined group's) is not decided on yet: resolving it would drop it.
   */
  function settleRuns(objectiveId: string, resolution: "resolved" | "dismissed" | "retried", note: string) {
    const runs = db.listObjectiveRuns(objectiveId);
    const unseen = resolution === "retried" ? db.listUnseenRunIds(objectiveId) : new Set<string>();
    const awaited = new Set(resolution === "retried" ? runs.flatMap(({ status, assignmentJoinMode, assignmentGroupId }) =>
      status === "running" && assignmentJoinMode === "all" ? [assignmentGroupId] : []) : []);
    for (const run of runs) {
      if (run.status === "running" || run.resolution || !isLedgerOrchestrator(run)) continue;
      if (!unseen.has(run.runId) && !(run.assignmentGroupId && awaited.has(run.assignmentGroupId))) db.resolveLedgerEntry(run.runId, resolution, note);
    }
  }

  /** `start` a goal or `continue` one: the same pass of one or more parallel assignments. */
  function assign({ input, ctx, cfg, now }: ActionCall, current?: ObjectiveRecord) {
    const director = directorEnabled(cfg);
    // On an existing goal `objective` names this pass; the goal itself changes only through amend.
    const passes: (Static<typeof assignment> | undefined)[] = input.assignments ?? [current && input.objective ? { task: input.objective } : undefined];
    if (passes.length > 1 && !director) return toolFailure("Parallel assignments require objectives.director.enabled");
    const goal = current ? undefined : input.objective ?? (passes.length > 1 ? undefined : passes[0]?.task);
    if (!current && !goal && passes.length > 1) return toolFailure("start with several assignments requires objective: the goal they share");
    const committed = commitment(input);
    const group = passes.length > 1 ? { groupId: randomUUID(), joinMode: input.joinMode ?? "all" as const } : undefined;
    let objectiveId = current?.objectiveId;
    const started: Record<string, unknown>[] = [];
    const errors: string[] = [];
    for (const [index, pass] of passes.entries()) {
      const first = started.length === 0;
      try {
        const run = deps.orchestrators!.start({
          objectiveId, ...(!objectiveId && { objective: goal }), focus: pass && pass.task !== goal ? pass.task : undefined,
          label: pass?.label ?? (passes.length === 1 ? input.title : undefined), context: pass?.context, constraints: pass?.constraints,
          fork: pass?.fork, profile: pass?.profile, model: pass?.model, thinkingLevel: pass?.thinkingLevel,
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
    if (current) settleRuns(current.objectiveId, "retried", "Continued with a new pass");
    if (objective) armDeadline(cfg, objective, now);
    return result({ ...(objective && { objective: objectiveView(objective) }), runs: started, ...(errors.length && { errors }) });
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

  function amend(call: ActionCall, current: ObjectiveRecord) {
    const { input, cfg, now } = call;
    const { objective, changed } = db.updateObjective({ ...decide(call, current), title: input.title, objective: input.objective,
      ...commitment(input), note: input.note, noteKind: "amended" });
    armDeadline(cfg, objective, now);
    return result({ objective: objectiveView(objective), changed });
  }

  function wait(call: ActionCall, current: ObjectiveRecord) {
    const { input, cfg, now } = call;
    const reason = input.reason ?? input.blockerSummary;
    if (!reason) return toolFailure("wait requires reason: what has to happen before work can continue");
    if (current.status === "achieved") return toolFailure("This objective is finished; use continue to reopen it");
    const { maxWaitSec } = cfg.objectives.director;
    // Untimed only when waits are unlimited; the floor keeps a past time from waking Mouth in a loop.
    const latest = maxWaitSec > 0 ? now + maxWaitSec * 1000 : null;
    const requested = parseTime(input.until ?? input.nextCheckAt, "until") ?? latest;
    const until = requested === null ? null : Math.max(now + MIN_WAIT_MS, Math.min(requested, latest ?? requested));
    const { objective } = db.updateObjective({ ...decide(call, current), status: "blocked", blockerKind: input.blockerKind, blockerSummary: reason,
      waitingOn: input.waitingOn, unblockHint: input.unblockHint, note: reason, noteKind: "waiting",
      // Mouth's own inbox wakes it in director mode; otherwise the Steward rechecks on schedule.
      ...(directorEnabled(cfg) ? { nextCheckAt: null, wakeAt: until } : { nextCheckAt: until ?? undefined }) });
    return result({ objective: objectiveView(objective), waitingUntil: iso(until) });
  }

  async function close(call: ActionCall, current: ObjectiveRecord) {
    const { input, ctx, now } = call;
    const cancel = input.action === "cancel";
    const summary = input.summary ?? input.reason ?? input.note;
    if (!cancel && !summary) return toolFailure("finish requires summary: what was reached, and what was not");
    const { objectiveId, continueUntil, iterationCount: iteration } = current;
    if (!cancel && continueUntil !== null && now < continueUntil && !db.listObjectiveNotes(objectiveId).some(({ kind, detail }) =>
      kind === "finish_bounced" && (detail as { iteration?: number } | null)?.iteration === iteration)) {
      db.addObjectiveNote({ objectiveId, kind: "finish_bounced", author: HARNESS_AUTHOR, summary: "Finish questioned: the minimum effort is not spent",
        detail: { iteration }, now });
      return toolFailure(`Not finished yet: the user asked for work to continue until ${iso(continueUntil)}, ${Math.ceil((continueUntil - now) / 60_000)} minutes from now. `
        + "Start another pass with continue: deepen, verify, or try a different approach. If the user asked to stop, use cancel. If no useful work is left, call finish again and say so.");
    }
    const { objective } = db.updateObjective({ ...decide(call, current), status: cancel ? "cancelled" : "achieved",
      terminalOutcome: cancel ? "cancelled" : input.outcome ?? "achieved", note: summary, noteKind: cancel ? "status_changed" : "finished" });
    await deps.onCancelObjective?.(objectiveId, summary ?? "Cancelled", ctx);
    settleRuns(objectiveId, cancel ? "dismissed" : "resolved", summary ?? "Cancelled");
    return result({ objective: objectiveView(objective) });
  }

  function get({ input, cfg, caller }: ActionCall, current: ObjectiveRecord) {
    const limit = input.noteLimit ?? cfg.objectives.steward.maxNotesPerObjective;
    const notes = visibleNotes(caller, current, db.listObjectiveNotes(current.objectiveId, limit));
    const { trusted, untrusted } = filterTrustedNotes(notes, objectiveCeilingAuthority(current));
    const links = db.listObjectiveConversations(current.objectiveId);
    const shown = links.filter(({ conversationId }) => canReadConversation(caller, conversationId));
    const { orchestrators } = deps;
    const runs = visibleNotes(caller, current, db.listObjectiveRuns(current.objectiveId).map((run) =>
      ({ run, conversationId: db.getSessionById(run.parentSessionId)?.conversationId ?? "" })));
    return result({
      objective: { ...objectiveView(current), originalRequest: current.originalRequest },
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

  async function denied(tool: "spawn" | "message", input: ObjectivesInput, ctx: ToolCallContext) {
    const denial = deps.orchestrators ? await deps.orchestrators.denial(orchestratorTools[tool], input, ctx) : "Orchestrators are unavailable";
    return denial === undefined ? undefined : toolFailure(denial);
  }

  const objectives: HarnessTool = {
    name: objectiveToolNames[0],
    label: "Objectives",
    description: `Start, direct, and close goals. start opens a goal and puts orchestrators on it in the background (objective: the goal and acceptance criteria; assignments: one or more parallel passes; joinMode all wakes you when every one ends or one is blocked or failed, any on each); it returns immediately. continue runs the next pass on objectiveId. steer sends message to its running orchestrators (or runId). ${trackingDescription}`,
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
      if (ctx.lane === "subagent") return toolFailure("objectives tool is not available inside a subagent run; use report instead");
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
        if (input.action === "start") return await denied("spawn", input, ctx) ?? assign(call);
        if (!input.objectiveId) return toolFailure(`${input.action} requires objectiveId`);
        const current = db.getObjective(input.objectiveId);
        // Unreadable and nonexistent look the same.
        if (!readable(caller, current)) return toolFailure(`Objective not found: ${input.objectiveId}`);
        if (input.action === "get" || input.action === "inspect") return get(call, current);
        if (!canControlObjective(caller, current)) return toolFailure("Insufficient authority to control this objective");
        if (input.action === "watch" || input.action === "unwatch") return watch(call, current);
        // A Steward turn moves goals only through versioned updates and its own attempts.
        if (caller.stewardObjectiveIds && !["update", "continue", "resume"].includes(input.action)) return toolFailure(`A steward turn cannot ${input.action} an objective; use update`);
        switch (input.action) {
          case "continue": case "resume": return await denied("spawn", input, ctx) ?? assign(call, current);
          case "steer": return await denied("message", input, ctx) ?? await steer(call, current);
          case "amend": return amend(call, current);
          case "wait": return wait(call, current);
          case "finish": case "cancel": return await close(call, current);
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
      // In director mode parallel assignments share a goal, and every one of them reports.
      if (!directorEnabled(live(deps.cfg)) && objective.latestRunId !== child.runId) return toolFailure("A newer attempt owns this objective");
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
