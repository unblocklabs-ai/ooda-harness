import { createHash, randomUUID } from "node:crypto";
import {
  startTimer, type ChildProgressStep, type MailboxSteer, type RunnerTurnResult, type SteerOptions, type ToolExecutionResult,
  type WorkerAuditFlag,
} from "@unblocklabs/ooda-sdk";
import { findSubagentProfile, identityGrantsEnabled, isSharedAudience, normalizePiModelRef, validatePiModel } from "../config.ts";
import type { DispatchTurnInput, OodaEngine } from "../core/engine.ts";
import { errorMessage } from "../core/errors.ts";
import { campaignHorizon, forkedOrchestratorIntro, forkedWorkerPrompt, orchestratorPrompt, workerPrompt, type ReportTools } from "../core/roles.ts";
import type { HarnessEventBus } from "../core/events.ts";
import { isDuration } from "../core/timer.ts";
import { audienceFromConversation, originFromConversationRecord, resolveTurnView, type Audience, type TurnView } from "../core/visibility.ts";
import { PiRunner } from "../runners/pi-runner.ts";
import type { ChildRunObjectiveInput, StateDb } from "../store/db.ts";
import type { CheckpointInput, Commitment } from "../store/objectives.ts";
import { CHILD_RESTART_ERROR, isLedgerOrchestrator } from "../store/ledger.ts";
import type { ToolAuthority } from "../tool-policy.ts";
import type { RunToolGrant } from "../tools/registry.ts";
import type { AssignmentJoinMode, BackendKind, ChildRunRecord, ChildRunTelemetry, ObjectiveOutcomeDeclaration, ObjectiveRecord, OodaConfig, OrchestratorResolution, Principal, SessionRecord, StructuredReport, SubagentProfileConfig, ThinkingLevel, ToolCallContext, TurnEvent } from "../types.ts";
import { canControlObjective, filterNotesForView, STEWARD_SESSION_PREFIX } from "../objectives/access.ts";
import { claimedCronJob } from "../objectives/cron-claims.ts";
import {
  badgeKind, createFacts, deterministicBadges, harnessFacts, observeTool, trustedReceipt, type SessionFacts,
} from "./harness-facts.ts";
import { ParentWakes, objectiveSummaryForRun, type Deliver, type DirectorWake, type WakeDelivery } from "./parent-wake.ts";
import {
  authoritySnapshot, childCeiling, controlAuthority, dominatesToolAuthority, durableOrigin, intersectTools, isLeafWorker, rawAuthority,
  readAuthoritySnapshot, resolveRunCaller, unionTools, uniqueAuthorities, withWorkerSpawn, workerSpawnTools,
} from "./tool-authority.ts";
import { orchestratorLifecycleTools, orchestratorTools } from "./tool-names.ts";

export const OBJECTIVE_CONTROL_DENIED = "Objective not found or not accessible for control";
const controlDenied = "Insufficient tool authority to control target run";
const directLifecycleTools = ["subagents", "report", "report_progress", orchestratorTools.spawn, orchestratorTools.message];
const progressStepStatuses = new Set<string>(["pending", "in_progress", "complete", "error"]);
type ProgressPlan = { steps: ChildProgressStep[]; planTitle?: string };
type Caller = Pick<ToolCallContext, "runId" | "sessionId" | "conversationId" | "principal" | "lane">;

export function profileDirectTools(profile: SubagentProfileConfig | undefined, allows: (tool: string) => boolean, isOrchestrator = false): string[] | undefined {
  const direct = profile?.directTools ?? profile?.codemode?.directTools;
  // Presentation only: dispatch still enforces the effective grant.
  const lifecycle = isOrchestrator ? [...directLifecycleTools, "report_outcome"] : directLifecycleTools;
  return direct === undefined ? undefined : unionTools(direct, lifecycle.filter(allows));
}

/** Whether a child with these turn options may call `tool`. Presentation only: dispatch still enforces the grant. */
function childAllows(tool: string, toolCap: string[] | undefined, allowed: string[] | undefined, denied: string[] | undefined): boolean {
  return toolCap?.includes(tool) ?? (!denied?.includes(tool) && (allowed?.includes(tool) ?? !orchestratorLifecycleTools.has(tool)));
}

/** The goal and reporting tools a child may call, named as it must call them. Never tell a child to call a tool it does not have. */
function reportTools(allows: (tool: string) => boolean, objectives: boolean): ReportTools {
  const inspect = objectives && allows("objectives") ? { inspect: 'objectives({ action: "inspect", objectiveId })' } : {};
  if (allows("report")) return { progress: 'report({ kind: "progress", phase, summary })', result: 'report({ kind: "result", outcome, summary })',
    checkpoint: 'report({ kind: "checkpoint", summary, question, options })', ...inspect };
  return { ...inspect, ...(allows("report_progress") && { progress: "report_progress({ phase, summary })" }),
    ...(objectives && allows("report_outcome") && { result: "report_outcome" }) };
}

export interface SpawnInput {
  parentSessionId: string;
  principal: Principal;
  originPrincipal?: Principal;
  task?: string;
  label?: string;
  profile?: string;
  provider?: string;
  backend?: BackendKind;
  model?: string;
  thinkingLevel?: ThinkingLevel;
  wakeOnComplete?: boolean;
  isOrchestrator?: boolean;
  fork?: boolean;
  parentRunId?: string;
  parentToolCallId?: string;
  focus?: string;
  objective?: string;
  objectiveTitle?: string;
  objectiveId?: string;
  caller?: ToolCallContext;
  context?: string;
  constraints?: string;
  /** Identity of what a new goal tracks; see `ObjectiveRecord.dedupeKey`. */
  dedupeKey?: string;
  /** One of the assignments a single `objectives` call starts; `index` keeps their run IDs distinct and replay-stable. */
  assignment?: { groupId: string; joinMode: AssignmentJoinMode; index: number };
  /** What the user asked for and the effort they committed to; recorded on the goal. */
  commitment?: Commitment & Pick<ChildRunObjectiveInput, "checkInAt">;
}

function childPrompts(
  input: SpawnInput, profile: SubagentProfileConfig | undefined, forked: boolean, isOrchestrator: boolean, tools: ReportTools, canDelegate: boolean,
) {
  const context = input.context ?? input.task;
  const scope = [
    input.objective?.trim() && `Objective:\n${input.objective}`,
    input.focus?.trim() && `Focus:\n${input.focus}`,
    context?.trim() && `Context:\n${context}`,
  ].filter(Boolean);
  const constraints = input.constraints?.trim() && `Constraints:\n${input.constraints}`;
  const requested = input.objective?.trim() || input.focus?.trim() || input.context?.trim()
    ? scope.join("\n\n") : input.task?.trim();
  const task = [requested || "Latest request in the parent conversation", constraints].filter(Boolean).join("\n\n");
  const label = input.label?.trim() && `Label: ${input.label}`;
  const profileText = profile?.systemPrompt && `Profile instructions:\n${profile.systemPrompt}`;
  const handoff = !forked ? task : (isOrchestrator ? [orchestratorPrompt(tools, { canDelegate }), forkedOrchestratorIntro, label, ...scope, constraints, profileText]
    : [forkedWorkerPrompt(tools), label, `Your slice:\n${task}`, profileText]).filter(Boolean).join("\n\n");
  return { task, handoff };
}

function forkTurnOptions(inheritedSystemPrompt: DispatchTurnInput["inheritedSystemPrompt"]) {
  return { contextStrategy: "append" as const, systemPromptAddition: undefined, systemPromptAdditionForRunner: undefined, inheritedSystemPrompt };
}

interface ChildWork {
  child: ChildRunRecord;
  turn: DispatchTurnInput & Required<Pick<DispatchTurnInput, "parentMailbox">>;
  mailboxRevision: number;
  parentPrincipal: Principal;
  telemetry: ChildRunTelemetry;
  state: ChildState;
  abort: AbortController;
  inbox: { text: string; steering?: boolean; canDeliver?: () => boolean; author?: () => RunToolGrant | undefined }[];
  pendingParentSteer: boolean;
  legacySteering?: Promise<boolean>;
  slot?: "ordinary" | "control";
  /** Run ID of the child turn currently executing; report_outcome must come from it. */
  activeTurnRunId?: string;
  /** Its own parent conversation stopped it, so it owes that parent no wake. */
  cancelledByParent?: boolean;
  /** The child's one turn has started; once it is no longer running, no queued prompt may run in its session. */
  turnStarted?: boolean;
  waitWakers: Set<(parentMessage?: true) => void>;
  /** Harness-counted telemetry for this run (TrustedReceipt, badges, collisions). */
  facts: SessionFacts;
  actualRunner?: string;
  auditFlags?: WorkerAuditFlag[];
  /** The child's own `report` result, committed with its terminal row. */
  report?: StructuredReport;
  done: Promise<ChildRunRecord>;
  resolve: (child: ChildRunRecord) => void;
  reject: (err: unknown) => void;
}

interface WaitInput {
  requesterSessionId: string;
  runId?: string;
  runIds?: string[];
  caller?: Caller;
  wakeOn?: "all" | "any" | "first_error";
  checkInSec?: number;
  timeoutMs?: number;
  signal?: AbortSignal;
}
type WakeReason = "completed" | "any" | "first_error" | "parent_message" | "check_in" | "aborted";
type WaitResult = {
  wakeReason: WakeReason;
  interruptedByParent: boolean;
  parentMessages: string[];
  completed: (ReturnType<SubagentManager["summary"]> & Partial<NonNullable<ReturnType<typeof objectiveSummaryForRun>>>)[];
  stillRunning: ReturnType<SubagentManager["runningSummary"]>[];
  child?: ChildRunRecord;
};
type MessageReceipt = {
  accepted: true; delivery: "queued" | "immediate";
  delivered: boolean; mode: "woke_wait" | "steered" | "queued";
} | ({ ok: true; alreadyTerminal: true; delivered: false; mode?: never } & Pick<ChildRunRecord, "runId" | "status" | "label" | "resultText" | "error">);
type Outcome = Pick<ChildRunRecord, "status"> & Partial<Pick<ChildRunRecord, "resultText" | "error">>;
type Termination = { status: "killed" | "interrupted"; error: string | null };
type FinalizationFailure = { cause: unknown };
type ChildState =
  | { kind: "queued" }
  | { kind: "executing" }
  | { kind: "stopping"; termination: Termination }
  | { kind: "finalizing"; failure?: FinalizationFailure };
type Subscriber = { sessionId: string; notify: () => void };

function acceptsWork({ state }: ChildWork): boolean {
  return state.kind === "queued" || state.kind === "executing";
}

export class SubagentManager {
  private readonly work = new Map<string, ChildWork>();
  private readonly bySession = new Map<string, ChildWork>();
  private readonly pending = new Set<ChildWork>();
  private readonly subscribers = new Map<string, Set<Subscriber>>();
  private readonly heldReceipts = new Map<string, { child: ChildRunRecord; wake?: () => void }>();
  private readonly wakes: ParentWakes;
  private readonly resuming = new Map<ChildWork, { ready: Promise<void>; resolve: () => void }>();
  /** Sessions with a live child in this process; only they track their own edits for collisions. */
  private readonly parentsWithChildren = new Set<string>();
  /** Current-turn harness facts of parents that are not themselves live children (for edit collisions). */
  private readonly parentFacts = new Map<string, SessionFacts>();
  /** CONFLICT lines already announced, per parent, so each collision goes out once. */
  private readonly emittedCollisions = new Map<string, Set<string>>();
  /** An assignment ended or sent a checkpoint, and its inbox item is committed. Must track the wake it starts before returning. */
  drainInbox?: (sessionId: string) => void;
  onAssignmentNews?: (child: ChildRunRecord) => void;
  assertObjectiveControl?: (ctx: ToolCallContext, objective: ObjectiveRecord) => void;
  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly engine: OodaEngine;
  /** Medium delivery for a reply that no ingress path will deliver (e.g. a sessions_send prompt). */
  readonly deliver?: Deliver;
  private readonly bus: HarnessEventBus;
  private ordinaryRunning = 0;
  private controlInUse = false;
  private stopping = false;

  constructor(
    cfg: OodaConfig, db: StateDb, engine: OodaEngine, bus: HarnessEventBus, deliver?: Deliver,
    onCliWake?: (reply: RunnerTurnResult) => void,
  ) {
    this.cfg = cfg;
    this.db = db;
    this.engine = engine;
    this.bus = bus;
    this.deliver = deliver;
    this.wakes = new ParentWakes({ cfg, db, engine, deliver, onCliWake,
      parentTurnOptions: (sessionId) => this.parentTurnOptions(sessionId),
    });
  }

  get pendingWakeCount(): number { return this.wakes.pendingWakeCount; }

  parentTurnOptions(sessionId: string) {
    const child = this.db.getChildRunBySession(sessionId);
    if (!child) return;
    const { telemetry } = child;
    const { profile, isOrchestrator, originPrincipal } = telemetry ?? {};
    const name = profile ?? undefined;
    const profileConfig = this.profile(name);
    const route = profileConfig;
    const options = this.profileTurnOptions(profileConfig, name, isOrchestrator, telemetry?.toolCap, this.engine.bridgesHarnessTools(child.runner));
    return {
      ...options,
      ...childCeiling(telemetry),
      ...(telemetry?.forked && forkTurnOptions(this.db.getPiForkPrompt(sessionId))),
      ...(telemetry?.forked && !isOrchestrator && { inheritedToolSurface: this.db.getPiForkTools(sessionId) }),
      provider: telemetry?.provider ?? this.routeProvider(route, child.runner),
      thinkingLevel: telemetry?.thinkingLevel ?? route?.thinkingLevel,
      runner: child.runner, model: child.model ?? undefined, originPrincipal,
      // Continuations keep the spawn's route contract: the profile chain, else runtime.fallbacks unless pinned.
      ...(route?.fallbacks !== undefined && { fallbacks: route.fallbacks }),
      ...(telemetry?.explicitRoutePin === true && { explicitPin: true }),
    };
  }

  private profile(name?: string): SubagentProfileConfig | undefined {
    if (!name) return;
    const profile = findSubagentProfile(this.cfg, name);
    if (profile) return profile;
    if (name !== "orchestrator" && name !== "worker") throw new Error(`Unknown subagent profile: ${name}`);
  }

  /** The runner a child gets when its caller names none. */
  private defaultBackend(route: SubagentProfileConfig | undefined): BackendKind {
    return route?.runner ?? this.cfg.subagents.defaultBackend ?? this.cfg.runtime.backend;
  }

  /** The profile's provider, unless the child was switched to a CLI runner that the profile was not written for. */
  private routeProvider(route: SubagentProfileConfig | undefined, backend: BackendKind): string | undefined {
    return backend === "pi" || backend === this.defaultBackend(route) ? route?.provider : undefined;
  }

  private profileTurnOptions(profile: SubagentProfileConfig | undefined, name: string | undefined, isOrchestrator: boolean | undefined,
    toolCap: string[] | undefined, bridgesTools: boolean) {
    const expand = (selectors?: string[]) => selectors?.some((name) => /[:*]/.test(name))
      ? [...this.engine.expandToolSelectors(selectors)] : selectors;
    const allowedToolNames = toolCap === undefined && profile?.toolsAllow ? expand(withWorkerSpawn(profile.toolsAllow)) : undefined;
    // An unscoped (e.g. CLI) leaf worker has no cap to strip its spawn tools from, so deny them by name.
    const leaf = isLeafWorker(this.cfg, { isOrchestrator: isOrchestrator === true, profile: name ?? null });
    const profileDenied = expand(profile?.toolsDeny);
    const deniedToolNames = toolCap !== undefined ? undefined : leaf ? unionTools(profileDenied, workerSpawnTools) : profileDenied;
    const allows = (tool: string) => childAllows(tool, toolCap, allowedToolNames, deniedToolNames);
    const directTools = profileDirectTools(profile, allows, isOrchestrator);
    const rolePromptFor = (bridges: boolean) => {
      const reporting = bridges ? reportTools(allows, this.cfg.objectives.enabled) : {};
      const role = isOrchestrator ? orchestratorPrompt(reporting, { canDelegate: bridges }) : workerPrompt(reporting);
      return [role, profile?.systemPrompt].filter(Boolean).join("\n\n");
    };
    return {
      provider: profile?.provider, thinkingLevel: profile?.thinkingLevel,
      systemPromptAddition: rolePromptFor(bridgesTools),
      systemPromptAdditionForRunner: rolePromptFor,
      bootstrapFiles: profile?.bootstrapFiles,
      codemodeOverride: directTools === undefined ? profile?.codemode
        : { ...profile?.codemode, directTools },
      codemodeScope: name,
      allowedToolNames, deniedToolNames, timeoutSec: profile?.timeoutSec,
    };
  }

  private checkObjectiveControl(objective: ObjectiveRecord, ctx: ToolCallContext | undefined, session: SessionRecord | null,
    principal: Principal, grant: Pick<RunToolGrant, "allowed" | "guarded" | "isOwner">): void {
    if (ctx && this.assertObjectiveControl) return this.assertObjectiveControl(ctx, objective);
    const identities = this.engine.identitiesSnapshot();
    const conversationId = ctx?.conversationId ?? session?.conversationId ?? null;
    const childTelemetry = session ? this.db.getChildRunBySession(session.sessionId)?.telemetry : undefined;
    const view = (ctx ? this.engine.getRunView(ctx.runId) : undefined) ?? resolveTurnView({
      cfg: this.cfg, identities, db: this.db, principal, lane: ctx?.lane ?? session?.lane ?? "user",
      conversationId, inheritedReaders: childTelemetry?.parentReaders, grantIsOwner: grant.isOwner,
    });
    const linked = !!conversationId && this.db.listObjectiveConversations(objective.objectiveId)
      .some((row) => row.conversationId === conversationId);
    const ok = canControlObjective({
      cfg: this.cfg, db: this.db, identities, principal, lane: ctx?.lane ?? session?.lane ?? "user",
      sessionId: ctx?.sessionId ?? session?.sessionId ?? null, conversationId,
      view, authority: grant, liveTools: this.engine.liveToolNames(),
    }, objective, { linked });
    if (!ok) throw new Error(OBJECTIVE_CONTROL_DENIED);
  }

  private objectiveBlock(objective: ObjectiveRecord, existing: boolean, view: TurnView): string {
    const { objectiveId, title, objective: goal, blockerSummary, unblockHint, authorityCeiling } = objective;
    const target = controlAuthority(authorityCeiling.toolCap, authorityCeiling.guardTools, authorityCeiling.spawnerPrincipal?.isOwner === true);
    const liveTools = this.engine.liveToolNames();
    const recent = existing ? this.db.listObjectiveNotes(objectiveId, this.cfg.objectives.director.maxNotesPerObjective) : [];
    const notes = filterNotesForView(this.db, recent, view, objective.originConversationId)
      .map(({ kind, summary, authorAuthority }) => {
        const author = readAuthoritySnapshot(authorAuthority);
        return { kind, summary, ...(!author || !dominatesToolAuthority(author, target, liveTools) ? { untrustedEvidence: true } : {}) };
      });
    const { originalRequest, deliverables, mustKeep, nonGoals, continueUntil, deadlineAt } = objective;
    // Earlier passes, so the next one builds on their evidence instead of repeating it.
    const runs = existing ? this.db.listObjectiveRuns(objectiveId).map((run) =>
      ({ ...run, conversationId: this.db.getSessionById(run.parentSessionId)?.conversationId ?? null })) : [];
    const reports = filterNotesForView(this.db, runs, view, objective.originConversationId).flatMap(({ label, structuredReport }) =>
      structuredReport ? [{ assignment: label, ...structuredReport }] : []).slice(-this.cfg.objectives.director.maxNotesPerObjective);
    const data = JSON.stringify({ objectiveId, title, goal, ...(originalRequest && { [this.db.isRequestAmended(objectiveId) ? "amendedRequest" : "originalRequest"]: originalRequest }),
      ...(mustKeep.length && { mustKeep }),
      ...(nonGoals.length && { nonGoals }), ...(deliverables.length && { deliverables }),
      ...(continueUntil && { campaignHorizon: campaignHorizon(new Date(continueUntil).toISOString()) }), ...(deadlineAt && { deadline: new Date(deadlineAt).toISOString() }),
      blockerSummary, unblockHint, notes, ...(reports.length && { previousReports: reports }) }).replaceAll("<", "\\u003c");
    return `<objective>\n${data}\n</objective>\n\n`;
  }

  /**
   * A short message that starts a goal ("yeah send it") approves what the user asked for before it: keep those messages
   * too, verbatim and in order, back to the goal started before this one.
   */
  private withEarlierRequests(prompt: string, { parentSessionId, principal }: SpawnInput, parentRunId: string, conversationId?: string): string {
    const { charterContextTurns, charterShortRequestChars } = this.cfg.objectives.director;
    if (!conversationId || charterContextTurns === 0 || (charterShortRequestChars > 0 && prompt.trim().length >= charterShortRequestChars)) return prompt;
    const history = this.engine.earlierUserMessages(parentSessionId, principal, parentRunId);
    if (!history) return prompt;
    // Goals this same turn started share its context.
    const since = Math.max(0, ...this.db.listObjectives({ originConversationId: conversationId })
      .flatMap(({ source, createdAt }) => source === "orchestrator" && createdAt < history.triggeredAt ? [createdAt] : []));
    return [...history.earlier.filter(({ at }) => at > since).slice(-charterContextTurns).map(({ text }) => text), prompt].join("\n\n");
  }

  spawn(input: SpawnInput): ChildRunRecord {
    const settings = this.cfg.subagents;
    if (this.stopping || !settings.enabled) throw new Error("Subagents are disabled");
    const parentSessionId = input.parentSessionId;
    const parentSession = this.db.getSessionById(parentSessionId);
    const parent = this.bySession.get(parentSessionId);
    const parentTelemetry = parent?.telemetry ?? this.db.getChildRunBySession(parentSessionId)?.telemetry;
    const profile = this.profile(input.profile);
    const route = profile;
    // An explicit false (sessions_spawn) wins over the profile name, so a worker never mints a tracked orchestrator.
    const isOrchestrator = input.isOrchestrator === true || (input.isOrchestrator !== false && input.profile === "orchestrator");
    const trackObjective = this.cfg.objectives.enabled && isOrchestrator;
    if (input.objectiveId !== undefined && !trackObjective) throw new Error("Objective tracking is not available for this spawn");
    const resumed = input.objectiveId === undefined ? null : this.db.getObjective(input.objectiveId);
    if (input.objectiveId !== undefined && !resumed) throw new Error("Objective not found or not accessible");
    if (parent && !acceptsWork(parent)) throw new Error("Parent subagent is terminating");
    const parentConversation = parentSession && this.db.getConversation(parentSession.conversationId);
    if (trackObjective && (!parentSession || !parentConversation)) throw new Error("Objective requires an originating conversation");
    const parentPrincipal = input.principal;
    if (input.wakeOnComplete && (parentConversation?.medium ?? parentPrincipal.medium) === "cli"
      && !this.engine.hasCompletionSink({ ...parentPrincipal, medium: "cli" })) {
      throw new Error("This CLI session has no completion sink. Spawn with wakeOnComplete: false and wait inline.");
    }
    if (isLeafWorker(this.cfg, parentTelemetry)) {
      throw new Error("Leaf workers cannot spawn sub-workers; set subagents.allowWorkerSpawns or list subagents in the worker profile's toolsAllow");
    }
    const depth = (parentTelemetry?.depth ?? 0) + 1;
    if (settings.maxDepth > 0 && depth > settings.maxDepth) {
      throw new Error(`Subagent depth ${depth} exceeds maxDepth ${settings.maxDepth}`);
    }
    const {
      live: activeGrant, inherited, authority: callerAuthority, constraints: callerConstraints, legacyCap,
    } = resolveRunCaller(this.engine, { runId: input.parentRunId, principal: input.principal, lane: parentSession?.lane ?? "user" }, parentTelemetry);
    const frozen = childCeiling(resumed?.authorityCeiling);
    const authority = callerAuthority;
    if (!authority) throw new Error("Objective has no originating tool authority");
    const parentConstraints = uniqueAuthorities([
      ...callerConstraints,
      ...(resumed ? [frozen.toolAuthority, ...frozen.toolConstraints ?? []] : []),
    ]);
    const scoped = activeGrant !== undefined || identityGrantsEnabled(this.cfg) || inherited.capToolNames !== undefined
      || profile?.toolPolicy !== undefined || profile?.toolsGuard !== undefined;
    const callerGrant = activeGrant ?? (trackObjective || scoped
      ? this.engine.resolveToolAuthority(callerAuthority, callerConstraints) : undefined);
    const callerCap = callerGrant && intersectTools(intersectTools(callerGrant.allowed, inherited.capToolNames), legacyCap);
    if (resumed && callerGrant && callerCap) {
      this.checkObjectiveControl(resumed, input.caller, parentSession, input.principal,
        controlAuthority(callerCap, unionTools(callerGrant.guarded, inherited.guardToolNames), callerGrant.isOwner));
    }
    const fromInternalWake = Boolean(input.parentRunId && this.engine.getActiveInternalWake(input.parentSessionId, input.parentRunId));
    const spawnCallId = input.caller?.toolCallId ?? input.parentToolCallId;
    // Stable within one tool invocation; different calls with identical input remain distinct attempts.
    const runId = trackObjective && input.parentRunId && spawnCallId
      ? createHash("sha256").update(JSON.stringify([input.parentRunId, spawnCallId, ...(input.assignment?.index ? [input.assignment.index] : [])])).digest("hex").slice(0, 32)
        .replace(/^(........)(....)(....)(....)(............)$/, "$1-$2-$3-$4-$5")
      : randomUUID();
    const replay = trackObjective ? this.db.getChildRun(runId) : null;
    if (replay) {
      if (replay.parentSessionId !== parentSessionId || (resumed && replay.objectiveId !== resumed.objectiveId)) {
        throw new Error("Spawn invocation is already bound to another objective or parent");
      }
      return replay;
    }
    const liveGrant = resumed ? this.engine.resolveToolAuthority(authority, parentConstraints)
      : scoped || (trackObjective && legacyCap !== undefined) ? callerGrant : undefined;
    const parentGrant = liveGrant && { ...liveGrant, isOwner: liveGrant.isOwner && (activeGrant?.isOwner ?? callerGrant?.isOwner ?? false) };
    if (parentGrant && !parentGrant.isOwner && (scoped || resumed) && (input.backend || input.provider || input.model)) {
      throw new Error("Only an owner may override the child runner, provider, or model");
    }
    const parentToolCap = parentGrant && intersectTools(intersectTools(parentGrant.allowed, callerCap), frozen.capToolNames);
    const parentGuardTools = parentGrant && unionTools(parentGrant.guarded, callerGrant?.guarded, inherited.guardToolNames,
      frozen.guardToolNames);
    // Profile tool policy applies to scoped orchestrators and workers alike (as the unscoped path already does).
    const profileAuthority: ToolAuthority | undefined = profile?.toolPolicy === undefined ? undefined
      : { principal: authority.principal, lane: "subagent", policyName: profile.toolPolicy };
    const profileGrant = profileAuthority && this.engine.resolveToolAuthority(profileAuthority);
    const profileAllow = profile?.toolsAllow ? this.engine.expandToolSelectors(withWorkerSpawn(profile.toolsAllow)) : undefined;
    const profileDeny = profile?.toolsDeny ? this.engine.expandToolSelectors(profile.toolsDeny) : undefined;
    const leafWorker = isLeafWorker(this.cfg, { isOrchestrator, profile: input.profile ?? null });
    const toolCap = parentToolCap && intersectTools(intersectTools(parentToolCap, profileAllow), profileGrant?.allowed)
      .filter((name) => !orchestratorLifecycleTools.has(name) && !profileDeny?.has(name) && !(leafWorker && workerSpawnTools.includes(name)));
    const guardTools = parentGrant && unionTools(parentGuardTools, profileGrant?.guarded,
      profile?.toolsGuard ? this.engine.expandToolSelectors(profile.toolsGuard) : undefined);
    const objectiveText = input.objective?.trim();
    if (isOrchestrator && fromInternalWake && !resumed && !objectiveText) {
      throw new Error("An explicit objective is required when spawning an orchestrator from an internal wake");
    }
    const defaultBackend = this.defaultBackend(route);
    const backend = input.backend ?? defaultBackend;
    // The configured model belongs to the configured runner: a caller who switches only the runner gets that runner's default.
    const switchedRunner = backend !== defaultBackend;
    const routeProvider = this.routeProvider(route, backend);
    // Only a caller's own runner/provider/model choice pins the route; profile and default routing do not.
    const explicitRoutePin = input.backend !== undefined || input.provider !== undefined || input.model !== undefined;
    // Orchestrators start fresh unless asked to fork; so do workers, unless subagents.workerForkDefault.
    const wantsFork = isOrchestrator ? input.fork === true : input.fork ?? settings.workerForkDefault === true;
    const parentRunner = wantsFork && backend === "pi" && input.parentRunId
      ? this.engine.getActiveAppendRunner(input.parentSessionId, input.parentRunId) : undefined;
    const forkPoint = parentRunner instanceof PiRunner && input.parentToolCallId
      ? parentRunner.forkPoint(input.parentSessionId, input.parentToolCallId) : undefined;
    // An orchestrator on Pi without a fork point still starts fresh; on another runner it never could have forked.
    if (input.fork === true && !forkPoint && (!isOrchestrator || backend !== "pi")) {
      const child = isOrchestrator ? "orchestrator" : "worker";
      const why = backend !== "pi" ? `the ${child} runs on the "${backend}" backend, and only Pi ${child}s can fork`
        : !parentRunner ? "this parent is not a live Pi turn with append context"
          : "this conversation has no complete fork point at this call";
      throw new Error(`Cannot fork: ${why}. Retry with fork: false and a self-contained task (goal, owned paths, do-not-touch files, done criteria).`);
    }
    // A forked worker replays the parent's exact request, so it keeps the parent's route unless the caller pinned one:
    // a different model or provider would miss the whole cached prefix.
    const parentRoute = forkPoint && !isOrchestrator ? this.engine.captureForkSurface(input.parentSessionId) : undefined;
    const inheritRoute = parentRoute && input.provider === undefined && input.model === undefined ? parentRoute : undefined;
    const pinnedProvider = input.provider ?? inheritRoute?.provider;
    const requestedModel = input.model ?? inheritRoute?.model ?? (switchedRunner ? null : route?.model ?? settings.defaultModel);
    // A Pi child may name its model `<provider>/<model>`; only a provider split from it is new route state.
    const ref = backend === "pi" && requestedModel ? normalizePiModelRef(this.cfg, pinnedProvider ?? routeProvider, requestedModel) : undefined;
    if (input.model && ref) validatePiModel(this.cfg, ref);
    // Validate an explicit caller runner before any goal or child run exists; default/profile routes may still fail over.
    const bridgesTools = input.backend !== undefined
      ? this.engine.getRunner(backend).capabilities.bridgesHarnessTools !== false
      : this.engine.bridgesHarnessTools(backend);
    const model = ref?.model ?? requestedModel;
    const provider = ref?.provider !== undefined && ref.provider !== (pinnedProvider ?? routeProvider) ? ref.provider : pinnedProvider;
    const thinkingLevel = input.thinkingLevel ?? inheritRoute?.thinkingLevel;
    const userPrompt = resumed || !isOrchestrator ? undefined
      : this.engine.latestAuthorizedUserPrompt(parentSessionId, input.principal, input.parentRunId);
    // Recorded as the user's own words only when this very turn is theirs: a wake would find some older message.
    const originalRequest = input.parentRunId && userPrompt === this.engine.getActiveUserText(parentSessionId, input.parentRunId)
      ? userPrompt && this.withEarlierRequests(userPrompt, input, input.parentRunId, parentConversation?.conversationId) : undefined;
    // A focus alone tells a fork enough, but a fresh orchestrator needs the request it narrows.
    const latestPrompt = objectiveText || (forkPoint && input.focus?.trim()) ? undefined : userPrompt?.trim();
    const impliedTask = resumed?.objective || latestPrompt;
    const profileOptions = this.profileTurnOptions(profile, input.profile, isOrchestrator, toolCap, bridgesTools);
    // The child's own grant decides, not its parent's declarations. A fork reaches undeclared tools only from codemode.
    const reporting = bridgesTools ? reportTools((tool) => childAllows(tool, toolCap, profileOptions.allowedToolNames, profileOptions.deniedToolNames),
      this.cfg.objectives.enabled) : {};
    for (const kind of parentRoute ? ["progress", "result", "checkpoint", "inspect"] as const : []) {
      const call = reporting[kind];
      if (!call || parentRoute!.tools.toolNames.includes(call.split("(", 1)[0])) continue;
      reporting[kind] = (parentRoute!.tools.codemodeOverride?.mode ?? this.cfg.runtime.codemode.mode) === "off" ? undefined
        : `tools.${call} inside codemode`;
    }
    const { task, handoff } = childPrompts(!objectiveText && !input.task?.trim() && impliedTask
      ? { ...input, objective: impliedTask } : input, profile, !!forkPoint, isOrchestrator, reporting, bridgesTools);
    const hasExplicitTask = Boolean(resumed || objectiveText || input.focus?.trim() || latestPrompt || input.task?.trim());
    const titleSource = objectiveText || input.focus?.trim() || resumed?.title || latestPrompt || input.task;
    const words = titleSource?.replace(/<@[^>]+>/gu, " ").match(/[\p{L}\p{N}][^\s]*/gu) ?? [];
    const derivedLabel = words.slice(0, settings.labelMaxWords || undefined).join(" ")
      .slice(0, settings.labelMaxChars || undefined).replace(/[^\p{L}\p{N})\]]+$/u, "");
    const label = input.label ?? (derivedLabel || (isOrchestrator ? "orchestrator" : "subagent"));
    const { medium, channelId, threadId } = parentPrincipal;
    const parentLane = input.caller?.lane ?? parentSession?.lane;
    const surface = isOrchestrator && depth === 1
      && (parentLane === "user" || parentLane === "cli")
      && (parentSession?.lane === "user" || parentSession?.lane === "cli")
      && !parentSession.parentSessionId && !/^(cron|heartbeat|steward):/.test(parentSession.sessionKey)
      && parentTelemetry?.surface !== "none" && input.profile !== "reviewer" ? "card" : "none";
    const chatType = parentConversation && isSharedAudience(parentConversation.chatType) ? parentConversation.chatType : parentPrincipal.chatType;
    const identities = this.engine.identitiesSnapshot();
    const parentReaders: readonly Audience[] = this.engine.captureReaders(input.parentSessionId)
      ?? parentTelemetry?.parentReaders
      ?? [audienceFromConversation(this.cfg, identities, parentConversation, parentPrincipal)];
    const childView = resolveTurnView({
      cfg: this.cfg, identities, db: this.db, principal: parentPrincipal, lane: "subagent",
      conversation: parentConversation, inheritedReaders: parentReaders, grantIsOwner: parentGrant?.isOwner ?? callerGrant?.isOwner,
    });
    const principal: Principal = { ...parentPrincipal, medium: "subagent", chatType: "internal" };
    const sessionInput = { sessionKey: `subagent:${runId}`, lane: "subagent" as const, principal, title: label };
    const prompt = forkPoint ? this.engine.captureSystemPrompt(input.parentSessionId) : undefined;
    const now = Date.now();
    const originPrincipal = durableOrigin(input.originPrincipal ?? parentTelemetry?.originPrincipal ?? input.principal, !parentGrant);
    const telemetryInput: ChildRunTelemetry = {
      depth, surface, profile: input.profile ?? null, isOrchestrator, phase: isOrchestrator ? "observe" : null,
      lastActivityAt: now, progressNote: null, lastTool: null,
      ...(isOrchestrator && parentPrincipal.userId && { parentUserId: parentPrincipal.userId }),
      parentAccountId: parentPrincipal.accountId ?? null,
      originPrincipal,
      parentReaders,
      ...(parentGrant && {
        toolCap, guardTools, policyName: profileAuthority?.policyName ?? parentGrant.policyName,
        spawnerPrincipal: { ...rawAuthority(authority).principal, isOwner: parentGrant.isOwner },
        spawnerLane: authority.lane, assignedPolicyName: authority.policyName,
        toolConstraints: uniqueAuthorities([...parentConstraints, profileAuthority]),
        parentToolCap, parentGuardTools, parentToolConstraints: uniqueAuthorities(parentConstraints),
      }),
      ...(provider !== undefined && { provider }),
      ...(thinkingLevel !== undefined && { thinkingLevel }),
      ...(explicitRoutePin && { explicitRoutePin }),
      ...(input.wakeOnComplete !== undefined && { wakeOnComplete: input.wakeOnComplete }),
    };
    // Work a scheduled job starts, directly or through its own orchestrators, stays that job's.
    const job = claimedCronJob(input.parentRunId, parentSession?.sessionKey);
    const parentGoalId = job ? undefined : this.db.getChildRunBySession(parentSessionId)?.objectiveId;
    const parentGoal = parentGoalId ? this.db.getObjective(parentGoalId) : null;
    const provenance = job ? { cronJobId: job.id, cronJobInstanceId: job.instanceId } : parentGoal
      && { cronJobId: parentGoal.cronJobId, cronJobInstanceId: parentGoal.cronJobInstanceId };
    const objectiveInput: ChildRunObjectiveInput | undefined = trackObjective && parentConversation ? {
      mode: resumed ? "resume" : "create", objectiveId: resumed?.objectiveId, expectedVersion: resumed?.version,
      ...input.commitment, ...provenance, dedupeKey: input.dedupeKey, originalRequest, maxIterations: this.cfg.objectives.director.maxIterations,
      title: input.objectiveTitle?.trim() || label, objective: objectiveText || input.focus?.trim() || resumed?.objective || latestPrompt || input.task?.trim() || label,
      originConversationId: parentConversation.conversationId, originMedium: medium, originAccountId: parentPrincipal.accountId ?? null,
      originChannelId: channelId ?? null, originThreadId: threadId ?? null, originChatType: chatType,
      originPrincipal, authorityCeiling: {
        toolCap: parentToolCap ?? callerCap, guardTools: parentGuardTools ?? [...callerGrant?.guarded ?? []],
        spawnerPrincipal: { ...rawAuthority(authority).principal, isOwner: parentGrant?.isOwner ?? callerGrant?.isOwner ?? false },
        spawnerLane: authority.lane, assignedPolicyName: authority.policyName,
        policyName: parentGrant?.policyName ?? callerGrant?.policyName, toolConstraints: parentConstraints,
      },
    } : undefined;
    const passObjective = input.focus?.trim() || objectiveText || task;
    const amended = Object.fromEntries(Object.entries(input.commitment ?? {}).filter(([, value]) => value !== undefined));
    const resumeBlock = resumed ? this.objectiveBlock({ ...resumed, ...amended }, true, childView) : "";
    const { child, session, forked, objective } = this.db.createChildRun(sessionInput, {
      runId, parentSessionId, label, task, surface,
      runner: backend, model, status: "running", medium: medium,
      accountId: telemetryInput.parentAccountId,
      channelId: channelId ?? null, threadId: threadId ?? null,
      cardMessageId: null, startedAt: now,
      endedAt: null, resultText: null, error: null, telemetry: telemetryInput,
      ...(input.assignment && { assignmentGroupId: input.assignment.groupId, assignmentJoinMode: input.assignment.joinMode }),
    }, hasExplicitTask, forkPoint ? { leafId: forkPoint, objective: passObjective, prompt, ...(parentRoute && { tools: parentRoute.tools }) } : undefined, objectiveInput);
    // Mouth writes a goal's assignments: give a fresh orchestrator the charter, and the user's own words whenever its task does not carry them.
    const objectiveBlock = resumeBlock || (objective && (forked || objective.mustKeep.length || objective.nonGoals.length || objective.deliverables.length
      || (objective.originalRequest && !task.includes(objective.originalRequest))) ? this.objectiveBlock(objective, false, childView) : "");
    const telemetry = { ...child.telemetry };
    const abort = new AbortController();
    const turn: ChildWork["turn"] = {
      ...profileOptions,
      ...childCeiling(telemetry),
      inheritedReaders: parentReaders,
      ...(forked && forkTurnOptions(prompt)),
      ...(forked && parentRoute && { inheritedToolSurface: parentRoute.tools }),
      sessionKey: session.sessionKey, lane: "subagent", prompt: objectiveBlock + (forked ? handoff : task), runner: backend, model: model ?? undefined,
      // The gate judges this pass, not the whole campaign.
      objective: passObjective,
      ...(objectiveBlock && { cleanUserText: fromInternalWake ? "" : task }),
      provider: provider ?? routeProvider, thinkingLevel: thinkingLevel ?? route?.thinkingLevel,
      ...(route?.fallbacks !== undefined && { fallbacks: route.fallbacks }),
      ...(explicitRoutePin && { explicitPin: true }),
      parentSessionId, title: label, principal, signal: abort.signal,
      originPrincipal,
      onRunStart: (turnRunId) => { work.activeTurnRunId = turnRunId; work.turnStarted = true; },
      parentMailbox: {
        revision: () => work.mailboxRevision,
        peek: () => [...this.liveInbox(work)],
        acknowledge: (messages) => {
          const consumed = new Set(messages);
          work.inbox = work.inbox.filter((message) => !consumed.has(message));
        },
        appendToPrompt: (prompt) => {
          const corrections = this.takeInbox(work);
          return corrections.length ? `${prompt}\n\nParent corrections:\n${corrections.join("\n\n")}` : prompt;
        },
      },
      onEvent: (event) => { if (acceptsWork(work)) this.progress(work, event); },
    };
    let resolve!: ChildWork["resolve"];
    let reject!: ChildWork["reject"];
    const done = new Promise<ChildRunRecord>((yes, no) => { resolve = yes; reject = no; });
    // Spawns are background work; report persistence failures even without a waiter.
    void done.catch((err: unknown) => console.error(`[subagent] ${runId}:`, err));
    const work: ChildWork = {
      child, turn, parentPrincipal: { ...parentPrincipal }, telemetry, state: { kind: "queued" },
      abort, done, resolve, reject, inbox: [], mailboxRevision: 0, pendingParentSteer: false, waitWakers: new Set(), facts: createFacts(undefined, settings.evidence),
    };
    this.work.set(runId, work);
    this.bySession.set(child.childSessionId, work);
    this.parentsWithChildren.add(parentSessionId);
    this.pending.add(work);
    this.bus.emit("child.lifecycle", { type: "spawned", child });
    this.drain();
    return child;
  }

  get(runId: string): ChildRunRecord | null {
    return this.db.getChildRun(runId);
  }

  list(parentSessionId?: string): ChildRunRecord[] {
    return this.db.listChildRuns(parentSessionId, 0);
  }

  private ownedChild(parentSessionId: string, runId: string): ChildRunRecord {
    const child = this.get(runId);
    if (!child || child.parentSessionId !== parentSessionId) throw new Error(`Child run not found: ${runId}`);
    return child;
  }

  private callerScope(ctx: Caller) {
    const { live, inherited, authority, constraints } =
      resolveRunCaller(this.engine, ctx, this.db.getChildRunBySession(ctx.sessionId)?.telemetry);
    if (!live && !identityGrantsEnabled(this.cfg) && inherited.capToolNames === undefined) return;
    const grant = live ?? this.engine.resolveToolAuthority(authority, constraints);
    return { ...grant, allowed: new Set(intersectTools(grant.allowed, inherited.capToolNames)),
      guarded: new Set(unionTools(grant.guarded, inherited.guardToolNames)), authority, constraints };
  }

  private sameConversationOrTree(ctx: Caller, sessionId: string, loaded?: SessionRecord): boolean {
    let session: SessionRecord | null = loaded ?? this.db.getSessionById(sessionId);
    if (session?.conversationId === ctx.conversationId) return true;
    const seen = new Set<string>();
    while (session && !seen.has(session.sessionId)) {
      if (session.sessionId === ctx.sessionId) return true;
      seen.add(session.sessionId);
      session = session.parentSessionId ? this.db.getSessionById(session.parentSessionId) : null;
    }
    return false;
  }

  private callerView(ctx: Caller, grantIsOwner?: boolean): TurnView {
    const childTelemetry = this.db.getChildRunBySession(ctx.sessionId)?.telemetry;
    return this.engine.getRunView(ctx.runId) ?? resolveTurnView({
      cfg: this.cfg, identities: this.engine.identitiesSnapshot(), db: this.db,
      principal: ctx.principal, lane: ctx.lane, conversationId: ctx.conversationId,
      inheritedReaders: childTelemetry?.parentReaders, grantIsOwner,
    });
  }

  private rootConversation(session: SessionRecord, loadSession: (id: string) => SessionRecord | null = (id) => this.db.getSessionById(id)): string {
    let root: SessionRecord = session;
    const seen = new Set<string>();
    while (root.parentSessionId && !seen.has(root.sessionId)) {
      seen.add(root.sessionId);
      const parent = loadSession(root.parentSessionId);
      if (!parent) break;
      root = parent;
    }
    return root.conversationId;
  }

  assertSessionAccess(ctx: Caller, session: SessionRecord): void {
    const caller = this.callerScope(ctx);
    const same = this.sameConversationOrTree(ctx, session.sessionId, session);
    if (caller && !caller.isOwner && !same) {
      throw new Error("Target session is outside the caller's conversation and child tree");
    }
    if (!same) {
      const view = this.callerView(ctx, caller?.isOwner);
      const rootConv = this.db.getConversation(this.rootConversation(session));
      if (rootConv && !view.canSeeOrigin(originFromConversationRecord(rootConv))) {
        throw new Error("Target session is outside the caller's audience");
      }
    }
  }

  /**
   * Request-local hoisted discovery filter equivalent to `canDiscoverSession(ctx, session)`: computes
   * caller identity/scope once and memoizes ancestor root conversation lookups across the list/search call.
   */
  createSessionDiscoveryFilter(ctx: Caller): (session: SessionRecord) => boolean {
    if (this.db.getSessionById(ctx.sessionId)?.sessionKey.startsWith(STEWARD_SESSION_PREFIX)) {
      return (session) => session.sessionId === ctx.sessionId;
    }
    let scope: ReturnType<SubagentManager["callerScope"]>;
    try { scope = this.callerScope(ctx); }
    catch { return () => false; }

    const isOwner = scope ? scope.isOwner : ctx.principal.trustTier === "trusted_operator";
    const view = this.callerView(ctx, isOwner);
    if (isOwner && view.mode === "off") return () => true;

    const sessionCache = new Map<string, SessionRecord | null>();
    const loadSession = (id: string): SessionRecord | null => {
      if (sessionCache.has(id)) return sessionCache.get(id)!;
      const loaded = this.db.getSessionById(id);
      sessionCache.set(id, loaded);
      return loaded;
    };
    const inTreeCache = new Map<string, boolean>();
    const sameConvOrTree = (session: SessionRecord): boolean => {
      if (session.conversationId === ctx.conversationId) return true;
      const cached = inTreeCache.get(session.sessionId);
      if (cached !== undefined) return cached;
      const visited: string[] = [];
      const seen = new Set<string>();
      let cur: SessionRecord | null = session;
      let hit = false;
      let cyclic = false;
      while (cur) {
        if (seen.has(cur.sessionId)) { cyclic = true; break; }
        const known = inTreeCache.get(cur.sessionId);
        if (known !== undefined) { hit = known; break; }
        if (cur.sessionId === ctx.sessionId) { hit = true; visited.push(cur.sessionId); break; }
        seen.add(cur.sessionId);
        visited.push(cur.sessionId);
        cur = cur.parentSessionId ? loadSession(cur.parentSessionId) : null;
      }
      if (!cyclic) for (const id of visited) inTreeCache.set(id, hit);
      return hit;
    };

    const rootConvCache = new Map<string, string>();
    const rootRecordCache = new Map<string, ReturnType<StateDb["getConversation"]>>();
    const convVisibleCache = new Map<string, boolean>();
    const getRootConv = (session: SessionRecord) => {
      let rootConvId = rootConvCache.get(session.sessionId);
      if (rootConvId === undefined) {
        rootConvId = this.rootConversation(session, loadSession);
        rootConvCache.set(session.sessionId, rootConvId);
      }
      if (!rootRecordCache.has(rootConvId)) rootRecordCache.set(rootConvId, this.db.getConversation(rootConvId));
      return { rootConvId, conv: rootRecordCache.get(rootConvId) ?? null };
    };
    const canSeeRoot = (session: SessionRecord): boolean => {
      const { rootConvId, conv } = getRootConv(session);
      let visible = convVisibleCache.get(rootConvId);
      if (visible === undefined) {
        visible = !conv || view.canSeeOrigin(originFromConversationRecord(conv));
        convVisibleCache.set(rootConvId, visible);
      }
      return visible;
    };

    // Strict owner: can discover sessions visible to their current TurnView (never another audience's DM from a shared channel).
    if (isOwner) {
      return (session) => sameConvOrTree(session) || canSeeRoot(session);
    }

    // Scoped non-owner: assertSessionAccess requires sameConversationOrTree; non-owner also hides Steward sessions.
    if (scope) {
      return (session) => !session.sessionKey.startsWith(STEWARD_SESSION_PREFIX) && sameConvOrTree(session);
    }

    // Unscoped non-owner: hides Steward sessions, other conversations' private DM trees, and sessions outside TurnView.
    return (session) => {
      if (session.sessionKey.startsWith(STEWARD_SESSION_PREFIX)) return false;
      if (sameConvOrTree(session)) return true;
      const { conv } = getRootConv(session);
      if (conv?.chatType === "direct") return false;
      return view.mode === "strict" ? canSeeRoot(session) : true;
    };
  }

  /**
   * Whether session discovery (list/search/history) may reveal a session to this caller: it must pass the
   * session ACL, Steward briefing sessions are owner/operator-only, and another conversation's private DM
   * stays hidden from non-owners.
   */
  canDiscoverSession(ctx: Caller, session: SessionRecord): boolean {
    return this.createSessionDiscoveryFilter(ctx)(session);
  }

  /**
   * Without tool policies a spawn freezes no ceiling of its own, yet a director wake runs under one. The goal its
   * orchestrator opened recorded the authority that orchestrator and its workers run under: controlling them takes as much.
   */
  private goalCeiling(sessionId: string): ObjectiveRecord["authorityCeiling"] | undefined {
    for (let child = this.db.getChildRunBySession(sessionId); child && !child.telemetry?.toolCap; child = this.db.getChildRunBySession(child.parentSessionId)) {
      if (child.objectiveId) return this.db.getObjective(child.objectiveId)?.authorityCeiling;
    }
  }

  private controlAllowed(caller: RunToolGrant, ctx: Caller, sessionId: string, operation: string): boolean {
    if (!caller.allowed.has(operation) || (!caller.isOwner && !this.sameConversationOrTree(ctx, sessionId))) return false;
    const live = this.engine.getSessionToolPolicy(sessionId);
    const target = this.db.getChildRunBySession(sessionId)?.telemetry;
    const goal = target?.toolCap || live ? undefined : this.goalCeiling(sessionId);
    const cap = target?.toolCap ?? live?.allowed ?? goal?.toolCap;
    const storedOwner = target?.spawnerPrincipal?.isOwner ?? goal?.spawnerPrincipal?.isOwner;
    return cap !== undefined && (live !== undefined || typeof storedOwner === "boolean") && dominatesToolAuthority(caller,
      controlAuthority(cap, unionTools(target?.guardTools, live?.guarded, goal?.guardTools), live?.isOwner === true || storedOwner === true));
  }

  private sessionControl(ctx: Caller, sessionId: string, operation: string) {
    const caller = this.callerScope(ctx);
    const author = () => {
      try {
        let ceiling: RunToolGrant | undefined;
        if (!caller) ceiling = this.callerScope(ctx);
        else {
          const current = this.engine.getRunToolPolicy(ctx.runId) ?? this.engine.resolveToolAuthority(caller.authority, caller.constraints);
          ceiling = { ...current, isOwner: caller.isOwner && current.isOwner,
            allowed: new Set(intersectTools(caller.allowed, current.allowed)), guarded: new Set(unionTools(caller.guarded, current.guarded)) };
        }
        return ceiling && !this.controlAllowed(ceiling, ctx, sessionId, operation) ? null : ceiling;
      } catch {
        // A persisted policy can disappear after the caller's turn has finished.
        return null;
      }
    };
    return { author: () => author() ?? undefined, canDeliver: () => author() !== null };
  }

  assertSessionControl(ctx: Caller, sessionId: string, operation: string): () => boolean {
    const { canDeliver } = this.sessionControl(ctx, sessionId, operation);
    if (!canDeliver()) throw new Error(controlDenied);
    return canDeliver;
  }

  queuedTurnOptions(ctx: Caller, sessionId: string): Partial<DispatchTurnInput> | undefined {
    const target = this.parentTurnOptions(sessionId);
    const caller = this.callerScope(ctx);
    if (!caller) return target;
    const live = this.engine.getSessionToolPolicy(sessionId);
    return {
      ...target,
      capToolNames: intersectTools(intersectTools(caller.allowed, target?.capToolNames), live?.allowed),
      guardToolNames: unionTools(caller.guarded, target?.guardToolNames, live?.guarded),
      toolAuthority: rawAuthority(caller.authority),
      toolConstraints: uniqueAuthorities([...caller.constraints, target?.toolAuthority, ...target?.toolConstraints ?? []]),
    };
  }

  resolve(parentSessionId: string, runId: string, resolution: OrchestratorResolution, note?: string, caller?: Caller) {
    if (caller) {
      const target = this.ownedChild(parentSessionId, runId);
      this.assertSessionControl(caller, target.childSessionId, orchestratorTools.resolve);
    }
    const receipt = this.db.resolveLedgerEntry(runId, resolution, note, { parentSessionId });
    if (!receipt) throw new Error(`Orchestrator not found: ${runId}`);
    return receipt;
  }

  /**
   * Whether a prompt queued for this child session may still run. A child runs exactly one turn, so once that turn
   * has started and is no longer running, anything still queued behind it would only revive a finished worker.
   */
  acceptsQueuedPrompt(sessionId: string): boolean {
    const work = this.bySession.get(sessionId);
    return !!work && acceptsWork(work) && (!work.turnStarted || this.engine.isRunning(sessionId));
  }

  /**
   * Whether sessions_send has anything to offer this session. Outside leaf workers it always does; a leaf worker may
   * not message its ancestors, so it needs a live sibling (same parent, not yet finished) within its reach.
   */
  hasSendTargets(ctx: Caller): boolean {
    const own = this.bySession.get(ctx.sessionId);
    const child = own?.child ?? this.db.getChildRunBySession(ctx.sessionId);
    if (!child || !isLeafWorker(this.cfg, own?.telemetry ?? child.telemetry)) return true;
    for (const work of this.work.values()) {
      const { parentSessionId, childSessionId } = work.child;
      if (parentSessionId !== child.parentSessionId || childSessionId === ctx.sessionId || !acceptsWork(work)) continue;
      const session = this.db.getSessionById(childSessionId);
      if (!session) continue;
      try {
        this.assertSessionAccess(ctx, session);
        return true;
      } catch { /* Outside this worker's reach. */ }
    }
    return false;
  }

  /**
   * Append-only parent update on a real state change: steered into the parent's active turn (Pi persists it after
   * the current step, so the cached prefix only grows), else `wakeOnIdle`. Never re-sent on quiet turns.
   * `wakeParked: false` queues behind a parked `subagents(wait)` instead of returning it early.
   */
  private notifyParent(parentSessionId: string, text: string, wakeOnIdle?: () => void, wakeParked = true): void {
    if (this.stopping) return;
    if (!this.engine.isRunning(parentSessionId)) return wakeOnIdle?.();
    void this.engine.steer(parentSessionId, text, undefined, undefined, { wakeParked })
      .catch(() => false).then((steered) => { if (!steered) wakeOnIdle?.(); });
  }

  /** A severe alert wakes an idle parent only when the child would wake it on completion anyway. */
  private alert(work: ChildWork, text: string, parentSessionId = work.child.parentSessionId): void {
    const wake = parentSessionId === work.child.parentSessionId && work.telemetry.wakeOnComplete
      ? () => { if (!this.stopping && acceptsWork(work)) this.wakes.scheduleAlert({ ...work.child, telemetry: work.telemetry }, text, work.parentPrincipal); }
      : undefined;
    this.notifyParent(parentSessionId, text, wake);
  }

  private alertLine(work: ChildWork, detail: string): string {
    return `[Subagent update — alert] - ${work.child.runId} ${JSON.stringify(work.child.label)} ${detail}`;
  }

  /** A terminal child's one update: steered into an active parent turn; an idle parent keeps the completion wake. */
  private announceTerminal(stored: ChildRunRecord, wake?: () => void): void {
    const full = stored.status === "completed" ? stored.resultText : stored.error;
    const shown = this.preview(full);
    // A wake with orchestrator, objective, or parent-correction duties (or a clipped result) stays the sole delivery.
    if (wake && (isLedgerOrchestrator(stored) || stored.objectiveId || stored.telemetry?.unconsumedParentMessages?.length || shown !== full)) {
      return wake();
    }
    const receipt = trustedReceipt(stored.telemetry?.harnessFacts, stored.telemetry?.auditFlags);
    const elapsed = Math.round(Math.max(0, ((stored.endedAt ?? Date.now()) - stored.startedAt) / 1000));
    // Harness-counted facts go above the worker's own prose, so a claim they contradict stands out.
    const text = `[Subagent update — ${stored.status}]\n- ${stored.runId} ${JSON.stringify(stored.label)} ${stored.status} ${elapsed}s:`
      + `${receipt ? `\n  ${receipt}\n ` : ""} ${shown ? JSON.stringify(shown) : "(no output)"}`
      + (shown !== full ? " — truncated; subagents({ action: \"wait\" }) returns the full result" : "");
    this.notifyParent(stored.parentSessionId, text, wake, false);
  }

  /** Files edited by two or more active runs in this parent's tree (the parent's current turn and its live children). */
  private editConflicts(parentSessionId: string): string[] {
    const runs: [string, SessionFacts][] = [];
    const own = this.bySession.get(parentSessionId)?.facts ?? this.parentFacts.get(parentSessionId);
    if (own) runs.push(["you (parent)", own]);
    for (const work of this.work.values()) {
      if (work.child.parentSessionId === parentSessionId && acceptsWork(work)) runs.push([JSON.stringify(work.child.label), work.facts]);
    }
    const editors = new Map<string, string[]>();
    for (const [label, facts] of runs) {
      for (const file of facts.filesEdited) editors.set(file, [...editors.get(file) ?? [], label]);
    }
    return [...editors].filter(([, labels]) => labels.length > 1).map(([file, labels]) =>
      `CONFLICT: ${file} edited by both ${labels.slice(0, -1).join(", ")} and ${labels.at(-1)}`);
  }

  /** Harness facts of a live session's current run: a live child's own, or a parent's (only once it has children). */
  private factsFor(sessionId: string, runId?: string): SessionFacts | undefined {
    const work = this.bySession.get(sessionId);
    if (work) return acceptsWork(work) ? work.facts : undefined;
    if (!this.parentsWithChildren.has(sessionId)) return;
    let facts = this.parentFacts.get(sessionId);
    // A parent's facts describe its current turn.
    if (!facts || (runId !== undefined && facts.runId !== runId)) this.parentFacts.set(sessionId, facts = createFacts(runId, this.cfg.subagents.evidence));
    return facts;
  }

  /** Tool execution hook: deterministic telemetry (no model calls, no IO), announcing each new collision (and, opt-in, badge) once. */
  observeToolResult(name: string, params: Record<string, unknown>, ctx: Pick<ToolCallContext, "sessionId" | "runId" | "workspace">,
    result: ToolExecutionResult): void {
    const facts = this.factsFor(ctx.sessionId, ctx.runId);
    if (!facts) return;
    observeTool(facts, name, params, result, ctx.workspace, this.cfg.subagents.monitor);
    const work = this.bySession.get(ctx.sessionId);
    if (work) {
      const badges = deterministicBadges(facts, this.cfg.subagents.monitor);
      const active = new Set(badges.map(badgeKind));
      for (const kind of facts.emittedBadges) if (!active.has(kind)) facts.emittedBadges.delete(kind);
      const fresh = badges.filter((badge) => !facts.emittedBadges.has(badgeKind(badge)));
      for (const badge of fresh) facts.emittedBadges.add(badgeKind(badge));
      if (fresh.length && this.cfg.subagents.monitor.alertParent) this.alert(work, this.alertLine(work, fresh.join(" ")));
    }
    if (result.isError || (name !== "write_file" && name !== "edit_file")) return;
    // An edit can collide in the tree this session runs in and in the tree it parents.
    for (const parentSessionId of new Set([work?.child.parentSessionId, this.parentsWithChildren.has(ctx.sessionId) ? ctx.sessionId : undefined])) {
      if (!parentSessionId) continue;
      let emitted = this.emittedCollisions.get(parentSessionId);
      const fresh = this.editConflicts(parentSessionId).filter((line) => !emitted?.has(line));
      if (!fresh.length) continue;
      if (!emitted) this.emittedCollisions.set(parentSessionId, emitted = new Set());
      for (const line of fresh) emitted.add(line);
      const text = ["[Subagent update — conflict]", ...fresh].join("\n");
      if (work) this.alert(work, text, parentSessionId);
      else this.notifyParent(parentSessionId, text);
    }
  }

  /** One model request of a session: counts the turn. */
  noteModelRequest(sessionId: string): void {
    const facts = this.factsFor(sessionId);
    if (!facts) return;
    facts.turns++;
  }

  private preview(text: string | null): string | null {
    const max = this.cfg.subagents.statusPreviewChars;
    return text !== null && max > 0 && text.length > max ? text.slice(0, max - 1) + "…" : text;
  }

  listStatus(parentSessionId: string, limit = this.cfg.subagents.listLimit ?? 20) {
    const now = Date.now();
    const conflicts = this.editConflicts(parentSessionId);
    return {
      children: this.db.listChildStatus(parentSessionId, limit).map((child) => this.summary(child, now, false)),
      totalCount: this.db.countChildStatuses(parentSessionId).reduce((total, row) => total + row.count, 0),
      ...(conflicts.length && { conflicts }),
    };
  }

  /** Full-text status summary of one child (the `subagents status` view). */
  statusSummary(child: ChildRunRecord) { return this.summary(child, Date.now(), true); }

  private summary(child: ChildRunRecord, now: number, full = true) {
    const live = this.work.get(child.runId);
    const telemetry = live?.telemetry ?? child.telemetry;
    const { runId, childSessionId, label, status, runner, model, resultText, error } = child;
    const progress = telemetry?.progressNote ?? null;
    const shown = full ? { resultText, error, progressNote: progress }
      : { resultText: this.preview(resultText), error: this.preview(error), progressNote: this.preview(progress) };
    // A clipped preview says so: `subagents status` returns the full text.
    const truncated = !full && (shown.resultText !== resultText || shown.error !== error || shown.progressNote !== progress);
    const receipt = trustedReceipt(telemetry?.harnessFacts, telemetry?.auditFlags);
    const facts = live && acceptsWork(live) ? live.facts : undefined;
    const alerts = facts ? deterministicBadges(facts, this.cfg.subagents.monitor) : [];
    const milestones = full ? telemetry?.milestones : telemetry?.milestones?.slice(-this.cfg.subagents.recentMilestones);
    return {
      runId, childSessionId, label, status, runner, model,
      // Harness-counted facts precede the worker's own prose.
      ...(receipt && { trustedReceipt: receipt }),
      resultText: shown.resultText, error: shown.error,
      depth: telemetry?.depth ?? null, profile: telemetry?.profile ?? null, phase: telemetry?.phase ?? null,
      progressNote: shown.progressNote,
      ...(full && telemetry?.steps && { steps: telemetry.steps }), ...(full && telemetry?.planTitle && { planTitle: telemetry.planTitle }),
      lastTool: telemetry?.lastTool ?? null, unconsumedParentMessageCount: telemetry?.unconsumedParentMessages?.length ?? 0,
      elapsedSec: Math.max(0, ((child.endedAt ?? now) - child.startedAt) / 1000),
      lastActivitySec: Math.max(0, (now - (telemetry?.lastActivityAt ?? child.endedAt ?? child.startedAt)) / 1000),
      ...(alerts.length && { alerts }),
      ...(live && facts && this.factsObserved(live) && { harnessFacts: harnessFacts(facts) }),
      ...(live && facts && telemetry?.isOrchestrator && { childCounts: this.childCounts(childSessionId), activeWorkers: this.activeWorkers(childSessionId) }),
      ...(milestones?.length && { milestones }),
      ...(child.structuredReport && { report: child.structuredReport }),
      ...(truncated && { truncated: true as const }),
    };
  }

  private childCounts(childSessionId: string) {
    const counts = { running: 0, completed: 0, failed: 0, killed: 0 };
    for (const { status, count } of this.db.countChildStatuses(childSessionId)) {
      if (status === "running" || status === "completed" || status === "killed") counts[status] = count;
      else counts.failed += count; // Includes runs interrupted by daemon recovery.
    }
    return counts;
  }

  /** Labels of a live run's unfinished direct workers. */
  private activeWorkers(childSessionId: string): string[] {
    return [...this.work.values()].flatMap((work) => work.child.parentSessionId === childSessionId && acceptsWork(work) ? [work.child.label] : []);
  }

  /** What Mouth sees of a running assignment at the start of a wake: counts and recent milestones, never whole lists. */
  dashboard(child: ChildRunRecord, now = Date.now()) {
    const { runId, label, elapsedSec, phase, progressNote, lastTool, harnessFacts: facts, activeWorkers, milestones, alerts } = this.summary(child, now, false);
    return { runId, label, elapsedMin: Math.round(elapsedSec / 60), ...(phase && { phase }), ...(progressNote && { progressNote }), ...(lastTool && { lastTool }),
      ...(facts && { turns: facts.turns, toolsOk: facts.toolsOk, toolsErr: facts.toolsErr, filesEdited: facts.filesEdited.length, shellOk: facts.shellOk }),
      ...(activeWorkers?.length && { activeWorkers }), ...(alerts && { alerts }),
      ...(milestones && { recentMilestones: milestones.map(({ ts, phase, summary }) =>
        ({ minAgo: Math.max(0, Math.round((now - ts) / 60_000)), phase, summary: this.preview(summary) })) }) };
  }

  private runningSummary(child: ChildRunRecord, now: number) {
    const { runId, label, status, depth, phase, progressNote, lastTool, elapsedSec, lastActivitySec, alerts } = this.summary(child, now, false);
    return { runId, label, status, ...(depth !== null && { depth }), ...(phase !== null && { phase }),
      ...(progressNote !== null && { progressNote }), ...(lastTool !== null && { lastTool }), elapsedSec, lastActivitySec, ...(alerts && { alerts }) };
  }

  getStatus(parentSessionId: string, runId?: string) {
    const now = Date.now();
    const runs = runId ? [this.ownedChild(parentSessionId, runId)]
      : this.db.listChildStatus(parentSessionId, this.cfg.subagents.maxStatusHistory, true);
    return runs.filter(isLedgerOrchestrator).map((child) => {
      const workers = this.db.listChildStatus(child.childSessionId, 1).filter((worker) => worker.status === "running");
      return {
        ...this.summary(child, now, !!runId), childCounts: this.childCounts(child.childSessionId),
        workers: workers.map((worker) => this.summary(worker, now, false)),
      };
    });
  }

  async waitMany({ requesterSessionId, runId, runIds, caller, wakeOn = "all", checkInSec, timeoutMs, signal }: WaitInput): Promise<WaitResult> {
    const implicit = !runId && !runIds?.length;
    const candidates = implicit ? this.db.listChildWaitTargets(requesterSessionId)
      : [...new Set(runId ? [runId] : runIds)].map((id) => this.ownedChild(requesterSessionId, id));
    const controls = new Map<string, () => boolean>();
    const targets = caller ? candidates.filter((child) => {
      const { canDeliver } = this.sessionControl(caller, child.childSessionId, "subagents");
      if (!canDeliver()) return false;
      controls.set(child.runId, canDeliver);
      return true;
    }) : candidates;
    const authorized = ({ runId }: { runId: string }) => controls.get(runId)?.() ?? !caller;
    const initiallyRunning = new Set(targets.filter((child) => child.status === "running").map((child) => child.runId));
    const requester = this.bySession.get(requesterSessionId);
    const legacyTimeout = checkInSec === undefined ? timeoutMs : undefined;
    const delay = legacyTimeout ?? (checkInSec ?? this.cfg.subagents.defaultWaitCheckInSec) * 1000;
    if (!isDuration(delay) || (legacyTimeout !== undefined && !Number.isSafeInteger(legacyTimeout))) {
      throw new Error("Wait timing must be non-negative and finite; timeoutMs must be an integer");
    }
    const read = (trigger?: "check_in" | "aborted" | "parent_message", correction?: string): WaitResult | undefined => {
      const now = Date.now();
      const completed: WaitResult["completed"] = [];
      const stillRunning: WaitResult["stillRunning"] = [];
      for (const initial of targets) {
        if (!authorized(initial)) continue;
        const state = this.work.get(initial.runId)?.state;
        if (state?.kind === "finalizing" && state.failure) throw state.failure.cause;
        const child = initial.status === "running" ? this.get(initial.runId) ?? initial : initial;
        if (child.status === "running") stillRunning.push(this.runningSummary(child, now));
        else completed.push(this.summary(child, now));
      }
      const aborted = trigger === "aborted" || signal?.aborted || requester?.abort.signal.aborted;
      const parentMessages = !aborted && requester ? this.takeInbox(requester) : [];
      if (!aborted && correction !== undefined) parentMessages.push(correction);
      const parentSteered = !aborted && requester?.pendingParentSteer;
      if (parentSteered && requester) requester.pendingParentSteer = false;
      const wakeReason = aborted ? "aborted"
        : parentMessages.length || parentSteered || trigger === "parent_message" ? "parent_message"
        : wakeOn === "first_error" && completed.some(({ runId, status }) => (implicit || initiallyRunning.has(runId)) && status !== "completed") ? "first_error"
        : wakeOn === "any" && completed.some(({ runId }) => implicit || initiallyRunning.has(runId)) ? "any"
        : !stillRunning.length ? "completed"
        : trigger;
      if (!wakeReason) return;
      return { wakeReason, interruptedByParent: wakeReason === "parent_message", parentMessages, completed, stillRunning };
    };
    const returnReceipts = (result: WaitResult) => {
      // A parked child controller can yield again while reacquiring its execution slot.
      let completed = result.completed.filter(authorized);
      const stillRunning = result.stillRunning.filter(authorized);
      if (result.wakeReason !== "aborted" && !signal?.aborted
        && !requester?.abort.signal.aborted && !this.engine.activeTurnSignal(requesterSessionId)?.aborted) {
        const returned = this.db.acknowledgeChildWaitReceipts(requesterSessionId,
          completed.map(({ runId }) => runId), implicit ? "implicit_wait" : "explicit_wait");
        if (implicit) {
          const claimed = new Set(returned);
          completed = completed.filter(({ runId }) => claimed.has(runId));
        }
        for (const runId of returned) this.heldReceipts.delete(runId);
        this.wakes.suppressCompletions(returned);
      } else if (implicit) completed = [];
      const wakeReason = (result.wakeReason === "any" && !completed.length ||
        result.wakeReason === "first_error" && !completed.some(({ status }) => status !== "completed"))
        ? (stillRunning.length ? "check_in" : "completed") : result.wakeReason;
      const child = runId && wakeReason === "check_in" && stillRunning.length ? this.get(runId) : undefined;
      if (this.cfg.objectives.enabled) completed = completed.map((receipt) => ({
        ...receipt, ...objectiveSummaryForRun(this.db, receipt.runId),
      }));
      return { ...result, wakeReason, completed, stillRunning, ...(child?.status === "running" && { child }) };
    };
    // Explicit zero milliseconds is the legacy nonblocking status poll.
    const immediate = read(legacyTimeout === 0 ? "check_in" : undefined);
    if (immediate) return returnReceipts(immediate);
    let releaseSubscriptions = () => {};
    const parked = new Promise<WaitResult>((resolve, reject) => {
      const notify = (trigger?: "check_in" | "aborted" | "parent_message", correction?: string): boolean => {
        try {
          const result = read(trigger, correction);
          if (result) {
            cleanup();
            resolve(result);
            return result.wakeReason === "parent_message";
          }
        } catch (err) {
          cleanup();
          reject(err);
        }
        return false;
      };
      const wake = (parentMessage?: true) => notify(parentMessage ? "parent_message" : undefined);
      const abort = () => notify("aborted");
      const subscriber: Subscriber = { sessionId: requesterSessionId, notify: wake };
      const subscriptions = [...initiallyRunning].flatMap((runId) => {
        if (!this.work.has(runId)) return [];
        let waiters = this.subscribers.get(runId);
        if (!waiters) this.subscribers.set(runId, waiters = new Set());
        waiters.add(subscriber);
        return [{ runId, waiters }];
      });
      const stopTimer = delay > 0 ? startTimer(delay, () => notify("check_in")) : undefined;
      const stopSteering = this.engine.onParkedSteer(requesterSessionId,
        (correction) => notify("parent_message", correction));
      const cleanup = () => {
        stopTimer?.();
        stopSteering();
        requester?.waitWakers.delete(wake);
        signal?.removeEventListener("abort", abort);
        requester?.abort.signal.removeEventListener("abort", abort);
      };
      releaseSubscriptions = () => {
        for (const { runId, waiters } of subscriptions) {
          waiters.delete(subscriber);
          if (!waiters.size) this.subscribers.delete(runId);
          const held = this.heldReceipts.get(runId);
          if (held && !this.hasParentWait(waiters, held.child.parentSessionId)) {
            this.heldReceipts.delete(runId);
            if (!this.stopping) held.wake?.();
          }
        }
      };
      requester?.waitWakers.add(wake);
      signal?.addEventListener("abort", abort, { once: true });
      requester?.abort.signal.addEventListener("abort", abort, { once: true });
    });
    if (requester) this.releaseSlot(requester);
    try {
      let result: WaitResult;
      try {
        result = await parked;
      } finally {
        // Reacquire for the turn, not for an individual tool's cancellation.
        if (requester) await this.resume(requester, this.engine.activeTurnSignal(requesterSessionId));
      }
      return returnReceipts(result);
    } finally {
      releaseSubscriptions();
    }
  }

  async message(runId: string, text: string, parentSessionId: string, orchestratorOnly = false, caller?: Caller,
    options?: SteerOptions): Promise<MessageReceipt> {
    const work = this.work.get(runId);
    const child = this.get(runId);
    const notFound = () => new Error(`${orchestratorOnly ? "Orchestrator" : "Child run"} not found: ${runId}`);
    if (!child || ((!caller || !this.callerScope(caller)) && child.parentSessionId !== parentSessionId)) throw notFound();
    if (orchestratorOnly && !isLedgerOrchestrator(child)) {
      if (child.parentSessionId === parentSessionId) {
        throw new Error(`Run ${runId} is a regular worker, not an orchestrator — use subagents({ action: "steer", runId }) instead.`);
      }
      throw notFound();
    }
    if (!text.trim()) throw new Error("message is required");
    const control = caller && this.sessionControl(caller, child.childSessionId, orchestratorOnly ? orchestratorTools.message : "subagents");
    if (control?.canDeliver() === false) throw new Error(controlDenied);
    const terminal = ({ status, label, resultText, error }: ChildRunRecord): MessageReceipt => {
      if (control?.canDeliver() === false) throw new Error(controlDenied);
      return { ok: true, alreadyTerminal: true, delivered: false, runId, status, label, resultText, error };
    };
    if (child.status !== "running") return terminal(child);
    if (!work || !acceptsWork(work)) throw notFound();
    const entry: ChildWork["inbox"][number] = { text, ...control };
    work.inbox.push(entry);
    work.mailboxRevision++;
    work.facts.pollStreak = 0;
    work.facts.consecErr = 0;
    work.facts.emittedBadges.clear();
    const queued = { accepted: true, delivery: "queued", delivered: false, mode: "queued" } as const;
    const woke = { accepted: true, delivery: "immediate", delivered: true, mode: "woke_wait" } as const;
    if (this.pending.has(work)) return queued;
    const wakeWait = (parentMessage?: true) => {
      for (const wake of [...work.waitWakers]) wake(parentMessage);
    };
    if (work.waitWakers.size) {
      wakeWait(true);
      return work.inbox.includes(entry) ? queued : woke;
    }
    const mailbox: MailboxSteer = {
      peek: work.turn.parentMailbox.peek,
      acknowledge: work.turn.parentMailbox.acknowledge,
      // The v1.2 runner API reports acceptance, not consumption. Only Pi
      // supports claiming directly from the mailbox at its tool boundary.
      legacy: (steer) => {
        const send = async () => {
          const inbox = this.liveInbox(work);
          const index = inbox.indexOf(entry);
          if (index < 0 || !acceptsWork(work)) return false;
          const batch = inbox.slice(0, index + 1);
          const first = batch[0];
          first.steering = true;
          try {
            // Reserve the prefix so a concurrent wait cannot deliver it again.
            const delivered = await steer(batch.map(({ text }) => text).join("\n\n"));
            if (delivered) {
              mailbox.acknowledge(batch);
              work.pendingParentSteer = true;
            }
            return delivered;
          } finally {
            first.steering = false;
            wakeWait();
          }
        };
        const request = work.legacySteering ? work.legacySteering.then(send, send) : send();
        work.legacySteering = request;
        return request;
      },
    };
    const steered = await this.engine.steer(work.child.childSessionId, text, mailbox, undefined, options).catch(() => false);
    if (steered) {
      work.telemetry.lastActivityAt = Date.now();
      // Keep the legacy acknowledgement; "delivery" describes consumption, not runner acceptance.
      return { ...queued, delivered: true, mode: "steered" };
    }
    if (!work.inbox.includes(entry)) return woke;
    if (!acceptsWork(work)) {
      const settled = this.get(runId);
      if (settled && settled.status !== "running") return terminal(settled);
    }
    return queued;
  }

  private liveInbox(work: ChildWork): ChildWork["inbox"] {
    work.inbox = work.inbox.filter((entry) => entry.steering || entry.canDeliver?.() !== false);
    return work.inbox;
  }

  private takeInbox(work: ChildWork): string[] {
    const inbox = this.liveInbox(work);
    const inFlight = inbox.findIndex((message) => message.steering);
    return inbox.splice(0, inFlight < 0 ? inbox.length : inFlight).map(({ text }) => text);
  }

  kill(runId: string, caller?: Caller): boolean {
    return this.killTree(runId, undefined, caller, "subagents") > 0;
  }

  terminate(parentSessionId: string, runId: string, reason?: string, caller?: Caller): number {
    const child = caller && this.callerScope(caller) ? this.get(runId) : this.ownedChild(parentSessionId, runId);
    if (!child || !isLedgerOrchestrator(child)) {
      throw new Error(`Orchestrator not found: ${runId}`);
    }
    const count = this.killTree(runId, reason, caller, orchestratorTools.terminate);
    if (!count) throw new Error("Orchestrator is not running");
    return count;
  }

  cancelActiveRunsForObjective(objectiveId: string, reason: string, ctx?: ToolCallContext): number {
    if (ctx) {
      const objective = this.db.getObjective(objectiveId);
      if (!objective) throw new Error("Objective not found or not accessible");
      const grant = this.callerScope(ctx) ?? this.engine.resolveToolAuthority({ principal: ctx.principal, lane: ctx.lane });
      this.checkObjectiveControl(objective, ctx, this.db.getSessionById(ctx.sessionId), ctx.principal, grant);
    }
    let count = 0;
    // Only live work can be running; never scan historical rows.
    for (const work of [...this.work.values()]) {
      if (work.child.objectiveId === objectiveId && acceptsWork(work)) count += this.killTree(work.child.runId, reason);
    }
    return count;
  }

  private killTree(runId: string, reason?: string, caller?: Caller, operation?: string): number {
    const root = this.get(runId);
    if (!root) return 0;
    const descendants = this.db.listDescendantSessionIds(root.childSessionId).reverse();
    if (caller && operation) {
      this.assertSessionControl(caller, root.childSessionId, operation);
      for (const sessionId of descendants) {
        const work = this.bySession.get(sessionId);
        if (work && acceptsWork(work)) this.assertSessionControl(caller, sessionId, operation);
      }
    }
    const active = this.work.get(runId);
    if (isLedgerOrchestrator(root) && active && acceptsWork(active)) {
      this.db.resolveLedgerEntry(runId, "dismissed", reason ?? "Terminated by parent");
      active.cancelledByParent = !caller || caller.conversationId === this.db.getSessionById(root.parentSessionId)?.conversationId;
    }
    return this.stopChildren([...descendants, root.childSessionId],
      { status: "killed", error: reason ?? null });
  }

  private stopChildren(sessions: string[], termination: Termination): number {
    const stopping = sessions.flatMap((sessionId) => {
      const child = this.bySession.get(sessionId);
      return child && acceptsWork(child) ? [child] : [];
    });
    for (const work of stopping) {
      work.state = { kind: "stopping", termination };
      this.cancelResume(work);
    }
    for (const work of stopping) {
      work.abort.abort(termination.error ? new Error(termination.error) : undefined);
    }
    const failures: unknown[] = [];
    for (const work of stopping) {
      if (!this.pending.delete(work)) continue;
      try { this.finish(work, termination); }
      catch (cause) { failures.push(cause); }
    }
    if (failures.length) throw new AggregateError(failures, "Child terminal persistence failed");
    return stopping.length;
  }

  async dispose(): Promise<void> {
    this.stopping = true;
    this.wakes.stop();
    const work = [...this.work.values()];
    try {
      this.stopChildren(work.map((item) => item.child.childSessionId), { status: "interrupted", error: CHILD_RESTART_ERROR });
    } finally {
      await Promise.allSettled(work.map((item) => item.done));
      await Promise.allSettled(this.wakes.pendingWakes());
    }
  }

  /** Direct restart notices are only for newly interrupted top-level orchestrators without Director. */
  notifyInterrupted(child: ChildRunRecord): void {
    if (!isLedgerOrchestrator(child) || child.resolution) return;
    const parent = this.db.getSessionById(child.parentSessionId);
    const conversation = parent && this.db.getConversation(parent.conversationId);
    if (!conversation || conversation.medium === "cli" || !child.channelId || child.medium !== conversation.medium) return;
    const origin = child.telemetry?.originPrincipal;
    this.wakes.scheduleCompletion(child, {
      ...(origin?.medium === child.medium && origin), medium: child.medium, chatType: conversation.chatType,
      userId: child.telemetry?.parentUserId ?? conversation.nativePeerId ?? origin?.userId,
      accountId: child.accountId ?? conversation.accountId ?? undefined, channelId: child.channelId, threadId: child.threadId ?? undefined,
    });
  }

  wakeDirector(wake: DirectorWake): Promise<WakeDelivery | undefined> { return this.wakes.wakeDirector(wake); }

  async settleSession(sessionId: string): Promise<void> {
    for (;;) {
      const sessions = new Set([sessionId, ...this.db.listDescendantSessionIds(sessionId)]);
      const active: Promise<ChildRunRecord>[] = [];
      const failures: unknown[] = [];
      for (const { child, state, done } of this.work.values()) {
        if (!sessions.has(child.parentSessionId)) continue;
        if (state.kind === "finalizing" && state.failure) failures.push(state.failure.cause);
        else active.push(done);
      }
      this.drainInbox?.(sessionId);
      this.wakes.flushCompletions(sessions);
      const waking = this.wakes.pendingWakes(sessions);
      if (!active.length && !waking.length) {
        if (failures.length) throw new AggregateError(failures, "Child terminal persistence failed");
        return;
      }
      await Promise.allSettled([...active, ...waking]);
    }
  }

  private releaseSlot(work: ChildWork): void {
    if (work.slot) {
      if (work.slot === "control") this.controlInUse = false;
      else this.ordinaryRunning--;
      work.slot = undefined;
      this.drain();
    }
  }

  private cancelResume(work: ChildWork): void {
    const queued = this.resuming.get(work);
    if (!queued) return;
    this.resuming.delete(work);
    queued.resolve();
  }

  private async resume(work: ChildWork, signal?: AbortSignal): Promise<void> {
    if (work.slot || work.state.kind !== "executing" || this.stopping || signal?.aborted) return;
    const queued = this.resuming.get(work);
    if (queued) {
      this.drain(); // The last parked overlap may have woken since we queued.
      return queued.ready;
    }
    let resolve!: () => void;
    const ready = new Promise<void>((yes) => { resolve = yes; });
    const resume = { ready, resolve };
    this.resuming.set(work, resume);
    const abort = () => {
      if (this.resuming.get(work) === resume) this.resuming.delete(work);
      resolve();
    };
    signal?.addEventListener("abort", abort, { once: true });
    this.drain();
    try { await ready; }
    finally { signal?.removeEventListener("abort", abort); }
  }

  private drain(): void {
    if (this.stopping) return;
    const max = this.cfg.subagents.maxConcurrent;
    // Only controllers returning from a child wait may borrow the extra permit.
    for (const [work, { resolve }] of this.resuming) {
      const useControl = max > 0 && (work.waitWakers.size > 0 || this.ordinaryRunning >= max);
      // A partial resumption must leave ordinary capacity for its remaining children.
      if (useControl && this.controlInUse) continue;
      this.resuming.delete(work);
      work.slot = useControl ? "control" : "ordinary";
      if (useControl) this.controlInUse = true;
      else this.ordinaryRunning++;
      resolve();
    }
    for (const work of this.pending) {
      if (work.state.kind !== "queued") continue; // Stop premarks the whole batch before abort handlers can reenter.
      if (max > 0 && this.ordinaryRunning >= max) return;
      this.pending.delete(work);
      work.state = { kind: "executing" };
      work.slot = "ordinary";
      this.ordinaryRunning++;
      void this.execute(work).catch(work.reject).finally(() => {
        this.releaseSlot(work);
      });
    }
  }

  private factsObserved(work: ChildWork): boolean {
    if (work.facts.turns > 0 || work.facts.toolOkCount > 0 || work.facts.toolErrCount > 0) return true;
    try {
      return this.engine.getRunner(work.actualRunner ?? work.child.runner).capabilities.enforcesHarnessToolList !== false;
    } catch {
      return false;
    }
  }

  private async execute(work: ChildWork): Promise<void> {
    let outcome: Outcome;
    let turnRunId: string | undefined;
    try {
      const result = await this.engine.runTurn(work.turn).finally(() => { work.activeTurnRunId = undefined; });
      turnRunId = result.runId;
      work.actualRunner = result.runner;
      if (!result.aborted && result.completionGateVerdict?.flags.length) work.auditFlags = result.completionGateVerdict.flags;
      outcome = result.aborted ? { status: "failed", error: "Agent turn aborted" }
        : { status: "completed", resultText: result.text };
    } catch (err) {
      outcome = { status: "failed", error: errorMessage(err) };
    }
    this.finish(work, work.state.kind === "stopping" ? work.state.termination : outcome, turnRunId);
  }

  private finish(work: ChildWork, outcome: Outcome, turnRunId?: string): void {
    const stopping = work.state.kind === "stopping";
    work.state = { kind: "finalizing" };
    this.cancelResume(work);
    try {
      if (work.telemetry.isOrchestrator && !stopping && outcome.status !== "completed") {
        this.stopChildren(this.db.listDescendantSessionIds(work.child.childSessionId).reverse(),
          { status: "killed", error: "Parent orchestrator ended unsuccessfully" });
      }
    } finally {
      this.commitTerminal(work, outcome, stopping, turnRunId);
    }
  }

  private hasParentWait(subscribers: Iterable<Subscriber>, sessionId: string): boolean {
    for (const subscriber of subscribers) {
      if (subscriber.sessionId === sessionId) return true;
    }
    return false;
  }

  private commitTerminal(work: ChildWork, outcome: Outcome, stopping: boolean, turnRunId?: string): void {
    const endedAt = Date.now();
    const inbox = this.liveInbox(work);
    const child = { ...work.child, ...outcome, endedAt, ...(work.report && { structuredReport: work.report }), telemetry: {
      ...work.telemetry, lastActivityAt: endedAt,
      ...(outcome.status === "completed" && { phase: null, progressNote: null }),
      ...(turnRunId && { turnRunId }),
      ...(this.factsObserved(work) ? { harnessFacts: harnessFacts(work.facts) } : {}),
      ...(work.auditFlags && { auditFlags: work.auditFlags }),
      ...(inbox.length && { unconsumedParentMessages: inbox.map(({ text }) => text),
        unconsumedParentMessageAuthors: inbox.map(({ author }) => {
          const grant = author?.();
          return grant ? authoritySnapshot(grant) : null;
        }),
      }),
    } };
    const subscribers = [...this.subscribers.get(child.runId) ?? []];
    let terminal: ReturnType<StateDb["finishChildRun"]>;
    try {
      terminal = this.db.finishChildRun(child, { cancelledByParent: work.cancelledByParent });
    } catch (cause) {
      // Keep ownership while SQLite still reports a running row. Later waits fail too.
      const failure = { cause };
      work.state = { kind: "finalizing", failure };
      work.reject(cause);
      for (const { notify } of subscribers) notify();
      throw cause;
    }
    const { child: stored, objective } = terminal;
    this.work.delete(child.runId);
    this.bySession.delete(child.childSessionId);
    if (![...this.work.values()].some((live) => live.child.parentSessionId === child.parentSessionId)) {
      this.parentsWithChildren.delete(child.parentSessionId);
      this.parentFacts.delete(child.parentSessionId);
      this.emittedCollisions.delete(child.parentSessionId);
    }
    // What a goal's assignment owes Mouth was queued with its commit.
    const directed = this.cfg.objectives.enabled && objective !== null && isLedgerOrchestrator(stored);
    const wake = directed ? this.stopping ? undefined : () => this.onAssignmentNews?.(stored)
      : work.telemetry.wakeOnComplete && !stopping && !this.stopping
      ? () => this.wakes.scheduleCompletion(stored, work.parentPrincipal) : undefined;
    if (this.hasParentWait(subscribers, child.parentSessionId)) {
      // The parent's wait returns the full result (and receipt), so it gets no separate update.
      this.heldReceipts.set(child.runId, { child: stored, wake });
    } else if (stopping) {
      wake?.();
    } else {
      this.announceTerminal(stored, wake);
    }
    work.resolve(stored);
    this.bus.emit("child.lifecycle", { type: "ended", child: stored });
    this.bus.emit("session.ephemeralEnded", { sessionId: child.childSessionId, sessionKey: work.turn.sessionKey, lane: "subagent" });
    for (const { notify } of subscribers) notify();
  }

  /** Accepts a declaration only from the child's own currently executing turn (never a queued or foreign turn). */
  recordChildOutcomeDeclaration(runId: string, declaration: ObjectiveOutcomeDeclaration, callerTurnRunId?: string): void {
    const work = this.work.get(runId);
    if (!this.cfg.objectives.enabled || !work?.child.objectiveId || work.state.kind !== "executing"
      || !callerTurnRunId || work.activeTurnRunId !== callerTurnRunId) {
      throw new Error("Reporting an outcome requires an active objective attempt");
    }
    const { outcome, blockerSummary } = declaration;
    work.report = { outcome: outcome === "achieved" ? "satisfied" : outcome === "blocked" ? "blocked" : "partial",
      summary: blockerSummary ?? `Declared ${outcome}`, ...(blockerSummary && { blocker: blockerSummary }) };
  }

  /** A child's structured result: evidence for its parent. On a tracked goal it is also the attempt's declared outcome. */
  reportResult(childSessionId: string, callerTurnRunId: string, report: StructuredReport): void {
    const work = this.bySession.get(childSessionId);
    if (!work || work.state.kind !== "executing" || work.activeTurnRunId !== callerTurnRunId) {
      throw new Error("Reporting a result requires an active child run");
    }
    work.report = report;
  }

  private addMilestone(work: ChildWork, phase: string, summary: string): void {
    work.telemetry.milestones = [...work.telemetry.milestones ?? [], { ts: Date.now(), phase, summary }].slice(-this.cfg.subagents.maxMilestonesPerRun);
  }

  /**
   * A running child asks its parent to look, and keeps running. On a tracked goal the request is durable and wakes Mouth;
   * any other parent gets it like an alert. `woken` is whether the parent was asked at all.
   */
  reportCheckpoint(childSessionId: string, callerTurnRunId: string, input: CheckpointInput): { woken: boolean } {
    const work = this.bySession.get(childSessionId);
    if (!work || work.state.kind !== "executing" || work.activeTurnRunId !== callerTurnRunId) {
      throw new Error("A checkpoint requires an active child run");
    }
    this.addMilestone(work, "checkpoint", input.summary);
    work.telemetry.lastActivityAt = Date.now();
    this.db.upsertChildRun({ ...work.child, telemetry: work.telemetry });
    this.progress(work, { type: "status", text: `[checkpoint] ${input.summary}` }, "milestone");
    if (this.cfg.objectives.enabled && work.child.objectiveId && isLedgerOrchestrator(work.child)) {
      const woken = this.db.recordCheckpoint(work.child, { ...input, phase: work.telemetry.phase });
      if (woken) this.onAssignmentNews?.(work.child);
      return { woken };
    }
    if (input.wakeParent) {
      const { summary, question, options } = input;
      this.alert(work, this.alertLine(work, `checkpoint: ${JSON.stringify({ summary, question, options })}`));
    }
    return { woken: input.wakeParent };
  }

  reportProgress(childSessionId: string, phase: string, summary: string, plan?: ProgressPlan): void {
    const work = this.bySession.get(childSessionId);
    if (!work || !acceptsWork(work)) throw new Error("Progress requires an active child run");
    if (!phase.trim() || !summary.trim()) throw new Error("phase and summary are required");
    const steps = plan?.steps.map(({ id, title, status, details }) => {
      if (!title?.trim()) throw new Error("Each step needs a non-empty title");
      if (!progressStepStatuses.has(status)) throw new Error(`Invalid step status: ${String(status)}`);
      return { ...(id?.trim() && { id }), title: title.trim(), status, ...(details?.trim() && { details: details.trim() }) };
    });
    const hasTitle = plan !== undefined && plan.planTitle !== undefined;
    const nextTitle = hasTitle ? (plan.planTitle!.trim() || undefined) : work.telemetry.planTitle;
    const planned = steps && { steps, ...(nextTitle && { planTitle: nextTitle }) };
    if (planned && hasTitle && !nextTitle) delete work.telemetry.planTitle;
    Object.assign(work.telemetry, { phase, progressNote: summary, lastActivityAt: Date.now(), ...planned });
    this.addMilestone(work, phase, summary);
    this.db.upsertChildRun({ ...work.child, telemetry: work.telemetry });
    this.progress(work, { type: "status", text: `[${phase}] ${summary}` }, "milestone", planned ? { ...planned, ...(hasTitle && !nextTitle && { planTitle: "" }) } : undefined);
  }

  private progress(work: ChildWork, event: TurnEvent, statusKind: "routine" | "milestone" = "routine", plan?: ProgressPlan): void {
    const { runId, childSessionId, parentSessionId, label, surface } = work.child;
    const ids = { type: "progress" as const, runId, childSessionId, parentSessionId, label, surface };
    work.telemetry.lastActivityAt = Date.now();
    if (event.type === "tool_start" || event.type === "tool_end") work.telemetry.lastTool = event.toolName;
    // Codemode is not a harness tool, so a failed script is never in toolsErr: count it on its own.
    if (event.type === "tool_end" && event.toolName === "codemode" && event.isError && !event.nested) work.facts.scriptsErr++;
    if (event.type === "tool_start") {
      this.bus.emit("child.lifecycle", { ...ids, activityKind: "tool_start", toolName: event.toolName });
    } else if (event.type === "tool_end") {
      this.bus.emit("child.lifecycle", { ...ids, activityKind: "tool_end", toolName: event.toolName, isError: event.isError, durationMs: event.durationMs });
    } else if (event.type === "status") {
      this.bus.emit("child.lifecycle", { ...ids, activityKind: statusKind, statusText: event.text, ...plan });
    }
  }
}
