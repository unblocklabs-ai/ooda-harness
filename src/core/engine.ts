import { randomUUID } from "node:crypto";
import { IngressDeniedError, isOodaRunnerError, isRecord, OodaRunnerError } from "@unblocklabs/ooda-sdk";
import type {
  CanonicalEvent, ContextStrategy, DispatchAcceptedTurnInput, FallbackTarget, IngestCommitReceipt, IngestMessageInput, MessageAddressing, ObservationSignal,
  MailboxSteer, ObservationSink, OodaHostContext, OodaRunner, Principal, RunnerRecordedToolCall, RunnerTurnResult, SteerOptions,
  ThinkingLevel, ToolCallContext, TurnEvent, TurnLane, TypedRunnerFailure, WakeContext, WakeContribution,
  WakeContributor, WakeReplay,
} from "@unblocklabs/ooda-sdk";
import type { CanonicalEventInput, StateDb, TurnCommitRequest } from "../store/db.ts";
import type { EnqueuePendingDeliveryInput, TurnRecoveryRecord } from "../store/resilience.ts";
import type { OodaTranscriptReader } from "../store/transcript-reader.ts";
import { projectToolCall } from "../store/turn-events.ts";
import { orchestratorLifecycleTools, orchestratorTools } from "../subagents/tool-names.ts";
import { childCeiling, childProfileCeiling, isLeafWorker, uniqueAuthorities, workerSpawnTools } from "../subagents/tool-authority.ts";
import { loadIdentities, rawPrincipal } from "../identities.ts";
import { hostedVideoTool, intersectSet, ToolPolicyResolver, type ToolAuthority } from "../tool-policy.ts";
import type { ActionObservation, RunToolGrant, ToolEffectFence, ToolRegistry } from "../tools/registry.ts";
import { matchesJobScope } from "../tools/scope.ts";
import { TOOL_WHISPERER_WAKE_ID } from "../tools/whisperer.ts";
import { identityGrantsEnabled, isAdminPrincipal, isSharedAudience, laneThinkingLevel, matchesPrincipalList } from "../config.ts";
import type { CodemodeConfig, ForkToolSurface, OodaConfig, ProfileBootstrapFile, RunnerTurnRequest } from "../types.ts";
import { AgentCapabilities } from "./capabilities.ts";
import {
  bootstrapForLane, fleetDirectives, isHeadlessTurn, readBootstrapPrompt, SessionPromptSnapshots, sharedChatContext, styleDirectives,
  type PromptSnapshot,
} from "./prompt.ts";
import { mouthPrompt, workerFanOutDiscipline } from "./roles.ts";
import { errorMessage } from "./errors.ts";
import { logTelemetry } from "./logger.ts";
import {
  canFailoverToNextCandidate, classifyRunnerFailure, configuredEndpointScopes, countsAgainstRouteHealth, independentRouteFailureKinds,
  isModelUnavailable, isRetryableTurnFailure, resolveFallbackChain, routeComponent, routeScopeKey, transientFailureKinds,
} from "./failover.ts";
import { clampRetryAfterMs, turnRetryDelayMs } from "../store/resilience.ts";
import { markEffectBarrierTripped } from "./outage.ts";
import { KeyedQueue, trackPending } from "./queue.ts";
import { isSilentReply } from "./sentinels.ts";
import { videoDestination } from "./video-destination.ts";
import { isDuration, startTimer } from "./timer.ts";
import { isPrivateAudience, resolveTurnView, type Audience, type TurnView } from "./visibility.ts";
import { turnWakeContextKey } from "./wake-key.ts";

export function isInternalWake(value: unknown): value is NonNullable<WakeContext["internalWake"]> {
  return value === "child_completion" || value === "orchestrator_reminder";
}

/**
 * What a durable retry replays, built only when the retry is queued. Replays re-resolve live policy; the tool list
 * is a ceiling. Rows written by v0.0.22 carry extra fields, which are tolerated and ignored.
 */
export interface TurnRecoveryAdmission {
  v: 1;
  eligible: boolean;
  sessionId: string;
  sessionKey: string;
  conversationId: string;
  lane: TurnLane;
  principal: Principal;
  originPrincipal?: Principal;
  runner: string;
  provider?: string;
  model?: string;
  /** The resolved chain after the primary; replays use it verbatim (never re-inherit runtime.fallbacks). */
  fallbacks: FallbackTarget[];
  /** Tool ceiling at admission; a replay intersects it with live policy. */
  allowedToolNames: string[];
  /** Credential-free endpoint scope of the primary permitted to receive this ingress's MP4s. */
  videoScope?: string;
  native?: Record<string, unknown>;
  thinkingLevel?: ThinkingLevel;
  contextStrategy?: ContextStrategy;
  timeoutSec?: number;
  policyName?: string;
  maxIsOwner?: boolean;
}

export { isEffectBarrierTripped } from "./outage.ts";

/** Fixed, channel-safe status shown while a turn moves to a backup route: no provider names or failure kinds. */
export const FALLBACK_STATUS_TEXT = "Still working on it — switching to a backup route…";

/** Error code for a turn whose answer could not be persisted (never a provider failure, never failed over). */
export const TURN_COMMIT_FAILED = "TURN_COMMIT_FAILED";

export function parseTurnRecoveryAdmission(value: unknown): TurnRecoveryAdmission | null {
  if (!isRecord(value) || value.v !== 1 || typeof value.eligible !== "boolean" || typeof value.sessionId !== "string"
    || typeof value.sessionKey !== "string" || typeof value.conversationId !== "string" || typeof value.lane !== "string"
    || !isRecord(value.principal) || typeof value.runner !== "string" || !Array.isArray(value.fallbacks)
    || !Array.isArray(value.allowedToolNames)) return null;
  const admission = value as unknown as TurnRecoveryAdmission & { resolvedIsOwner?: unknown };
  // A v0.0.22 row froze owner authority separately: it never widens a replay.
  return admission.resolvedIsOwner === false ? { ...admission, maxIsOwner: false } : admission;
}

/** `recovered`: this success reset a failing route (queued durable retries were made due). */
export type RouteHealthEvent = { scopeKey: string; component: string; ok: boolean; reason?: string; target: FallbackTarget; recovered?: boolean };

export type TurnRecoveryOutcome = {
  eventId: string;
  sessionId: string;
  status: "settled" | "rescheduled" | "exhausted" | "cancelled";
  reason?: string;
  result?: RunnerTurnResult;
  recovery: TurnRecoveryRecord | null;
};

export type TurnRecoveryDelivery = { record: TurnRecoveryRecord; admission: TurnRecoveryAdmission; result: RunnerTurnResult };
/** A recovered answer's delivery hook: a returned plan is enqueued in the delivery outbox before the turn settles. */
export type TurnRecoveryDeliver = (delivery: TurnRecoveryDelivery) =>
  EnqueuePendingDeliveryInput | null | void;

export { turnRetryDelayMs } from "../store/resilience.ts";

/** The durable retry a failed turn was scheduled into, if any (attached to the error the turn threw). */
export function turnRecoveryFromError(error: unknown): TurnRecoveryRecord | undefined {
  const value = error && typeof error === "object" ? Reflect.get(error, "turnRecovery") : undefined;
  return isRecord(value) && typeof value.eventId === "string" ? value as unknown as TurnRecoveryRecord : undefined;
}

/** A typed outage a runner reported on an aborted result instead of throwing (e.g. a CLI idle timeout). */
function reportedFailure(result: RunnerTurnResult): TypedRunnerFailure | undefined {
  const failure = Reflect.get(result, "failure");
  return isRecord(failure) && typeof failure.kind === "string" && typeof failure.stage === "string"
    && typeof failure.scope === "string" && typeof failure.retryable === "boolean" ? failure as unknown as TypedRunnerFailure : undefined;
}

type TurnOverrides = {
  provider?: string;
  /** What the run must accomplish, for the completion gate (defaults to the user's request, then the prompt). */
  objective?: string;
  systemPromptAddition?: string;
  /** Per-attempt role prompt builder when failover can cross the tool-bridging boundary. */
  systemPromptAdditionForRunner?: (bridgesHarnessTools: boolean) => string | undefined;
  inheritedSystemPrompt?: PromptSnapshot;
  /** A forked worker re-declares its parent's tools and codemode menu; its own grant still decides what runs. */
  inheritedToolSurface?: ForkToolSurface;
  allowedToolNames?: string[];
  deniedToolNames?: string[];
  capToolNames?: string[];
  guardToolNames?: string[];
  policyName?: string;
  toolAuthority?: ToolAuthority;
  toolConstraints?: ToolAuthority[];
  originPrincipal?: Principal;
  /** Inherited reader audiences from a spawning parent (for subagents/workers). */
  inheritedReaders?: readonly Audience[];
  /** Additional reader audiences beyond the execution conversation (e.g. cron announcement destination). */
  extraReaders?: readonly Audience[];
  codemodeOverride?: RunnerTurnRequest["codemodeOverride"];
  codemodeScope?: string;
  cacheAffinitySessionId?: string;
  signal?: AbortSignal;
  timeoutSec?: number;
  parentMailbox?: TurnCommitRequest["parentMailbox"];
  bootstrapFiles?: ProfileBootstrapFile[];
  internalWake?: WakeContext["internalWake"];
  /** false caps the run below owner: neither the grant nor the principal's trust tier may be owner. */
  maxIsOwner?: boolean;
  /** Called once the run is registered as active (before the runner starts). */
  onRunStart?: (runId: string) => void;
  /** Not a human message in this conversation (e.g. sessions_send); never counts as a check-in reply. */
  suppressHumanIngress?: boolean;
  /**
   * Ordered fallback routes for this turn (profile or cron chain). `[]` disables fallback; absent inherits
   * `runtime.fallbacks` unless `explicitPin` is set.
   */
  fallbacks?: readonly FallbackTarget[];
  /** The caller pinned runner/model for this call: without an explicit `fallbacks` chain, run only the primary. */
  explicitPin?: boolean;
  /**
   * A real human turn whose answer can still be delivered later: on a retryable outage with no replay barrier,
   * it is persisted for durable retry. `dispatchTurn` (accepted medium ingress) defaults this to true.
   */
  durableRetry?: boolean;
  /** Internal: this execution is a durable retry claimed from `turn_recovery`. */
  recovery?: boolean;
  videoScope?: string;
  completion?: TurnCommitRequest["completion"];
};
export type DispatchTurnInput = Omit<IngestMessageInput, "eventKey"> &
  Pick<DispatchAcceptedTurnInput, "runner" | "model" | "thinkingLevel" | "contextStrategy" | "onEvent" | "cleanUserText"> & TurnOverrides & {
  parentSessionId?: string;
  expectedSessionId?: string;
  /**
   * Rechecked when the queued turn reaches the front of its session queue, before anything is committed. Returning
   * false drops the turn (it rejects with `TurnNotAdmittedError`), e.g. a prompt whose subagent target has finished.
   */
  admit?: () => boolean;
  jobId?: string;
  /**
   * Same-slot re-run of a failed turn (a cron slot held through an outage): the engine records the committed ingress
   * here, and a later call with the same handle replays that ingress while nothing visible follows it on the active
   * branch, instead of committing (and showing the model) the prompt again.
   */
  retryHandle?: { ingressEventId?: string };
};

/** A queued turn whose `admit` check refused it at dequeue; nothing was committed. */
export class TurnNotAdmittedError extends Error {
  constructor() {
    super("Queued turn dropped: its target no longer accepts prompts");
    this.name = "TurnNotAdmittedError";
  }
}

type ActiveRun = {
  runner: OodaRunner;
  contextStrategy: RunnerTurnRequest["contextStrategy"];
  startedAt: number;
  lastActivityAt: number;
  abort: AbortController;
  context: ToolCallContext;
  allowedToolNames: string[];
  legacyToolCap?: readonly string[];
  rawPrincipal: Principal;
  authority: ToolAuthority;
  constraints: ToolAuthority[];
  /** Tools the run's runner must be able to hide when they are withheld (policy reloads re-check it). */
  laneAllowsTool: (name: string) => boolean;
  jobId?: string;
  grant?: RunToolGrant;
  unScopePolicy?: () => void;
  userPrompt: string;
  toolCalled: boolean;
  recordAction: (action: ActionObservation) => void;
  systemPrompt?: PromptSnapshot;
  internalWake?: WakeContext["internalWake"];
  cleanUserText: string;
  /** The message this turn answers. */
  ingressEventId: string;
  /** Tools this run's policy allows but it may not call: lane-gated (see laneGatedTools) or inapplicable (`isAvailable`). */
  authorityOnly: string[];
  /** Effective codemode configuration for this run (including profile and direct-tool overrides). */
  codemode: CodemodeConfig;
  declaredToolNames?: readonly string[];
  /** Centrally resolved actor/reader visibility policy for this turn. */
  view: TurnView;
  /** What the current attempt sent the model: a forked worker copies it to keep the cached prefix identical. */
  forkSurface?: ForkSurface;
};

/** The tool surface and route of a run's latest model request. */
export type ForkSurface = { tools: ForkToolSurface; provider?: string; model?: string; thinkingLevel?: ThinkingLevel };

/**
 * Tools gated purely by lane: the reporting tools only run in a child. (`objectives` gates its own actions by lane.)
 * Where a run's lane cannot call them they still count toward its authority, so children inherit them and
 * control checks compare like with like, but they are never presented or executable there.
 */
const laneGatedTools = new Set(["report_outcome", "report"]);
const shutdownReason = new Error("Daemon shutdown");
const replayNote = "A previous attempt was interrupted. Tools may have run without a recorded result; verify before repeating.";
const branchChanged = "Session branch changed before dispatch";

function withAuthorityOnly(active: ActiveRun | undefined): RunToolGrant | undefined {
  const grant = active?.grant;
  if (!grant || !active.authorityOnly.length) return grant;
  return { ...grant, allowed: new Set([...grant.allowed, ...active.authorityOnly]) };
}

async function wake(contributor: WakeContributor, ctx: WakeContext, cfg: OodaConfig): Promise<WakeContribution | null> {
  const started = performance.now();
  let outcome = "empty";
  let error: unknown;
  let chars = 0;
  const deadlineMs = contributor.deadlineMs ?? 1_500;
  const controller = new AbortController();
  const signal = ctx.signal ? AbortSignal.any([controller.signal, ctx.signal]) : controller.signal;
  let stopTimeout: (() => void) | undefined;
  let cancel: (() => void) | undefined;
  try {
    const cancelled = new Promise<null>((resolve) => {
      cancel = () => resolve(null);
      if (signal.aborted) cancel();
      else signal.addEventListener("abort", cancel, { once: true });
      if (deadlineMs > 0) stopTimeout = startTimer(deadlineMs, () => controller.abort());
    });
    const result = await Promise.race([
      cancelled,
      Promise.resolve().then(() => signal.aborted ? null : contributor.contribute({
        ...ctx, deadlineMs, signal, principal: { ...ctx.principal },
        recentEvents: ctx.recentEvents.map((event) => ({ ...event })),
        originPrincipal: ctx.originPrincipal && { ...ctx.originPrincipal },
        allowedToolNames: ctx.allowedToolNames && [...ctx.allowedToolNames],
      })),
    ]);
    outcome = ctx.signal?.aborted ? "aborted" : controller.signal.aborted ? "deadline" : result ? "contributed" : "empty";
    if (result && outcome === "contributed") {
      for (const blocks of [result.systemPromptAdditions, result.contextBlocks]) {
        for (const block of blocks ?? []) {
          if (typeof block === "string") chars += block.length;
        }
      }
    }
    return result;
  } catch (err) {
    outcome = err instanceof Error && err.name === "TimeoutError" ? "timeout" : "error";
    error = err instanceof Error ? err : errorMessage(err);
    return null;
  } finally {
    stopTimeout?.();
    if (cancel) signal.removeEventListener("abort", cancel);
    const level = error !== undefined || outcome === "deadline" ? "warn" : "debug";
    logTelemetry(cfg, level, "wake_contributor", { runId: ctx.runId,
      contributorId: contributor.id, internalWake: ctx.internalWake, outcome, error, chars, durationMs: Math.round(performance.now() - started) });
  }
}

export class OodaEngine {
  readonly queue = new KeyedQueue();
  private readonly runners = new Map<string, OodaRunner>();
  private readonly contributors = new Map<string, WakeContributor>();
  private readonly observers = new Map<string, ObservationSink>();
  private readonly active = new Map<string, ActiveRun>();
  private readonly parkedSteering = new Map<string, Set<(correction?: string) => boolean>>();
  private readonly activeByRunId = new Map<string, ActiveRun>();
  private readonly pending = new Set<Promise<unknown>>();
  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly transcripts: OodaTranscriptReader;
  private readonly tools: ToolRegistry;
  private readonly detachToolObserver: () => void;
  private readonly promptSnapshots = new SessionPromptSnapshots();
  readonly agentCapabilities = new AgentCapabilities();
  private policy: ToolPolicyResolver;
  readonly hasCompletionSink: (principal: Principal) => boolean;
  /** Invoked after a turn's transcript committed (never for failed or aborted turns). */
  onTurnCommitted?: (sessionId: string, runId: string) => void;
  supportsIdempotentDelivery?: (medium: string) => boolean;
  /**
   * Route health signal for every attempt that reached a provider/runner (success, or an outage-shaped failure).
   * Feeds zero-model health incidents and owner alerts; never carries secrets or user content.
   */
  onRouteHealthEvent?: (event: RouteHealthEvent) => void;
  private stopping = false;
  private admitting = 0;

  get pendingAdmissions(): number { return this.admitting; }

  constructor(cfg: OodaConfig, db: StateDb, transcripts: OodaTranscriptReader, tools: ToolRegistry,
    hasCompletionSink: (principal: Principal) => boolean = () => false,
    policy = new ToolPolicyResolver(cfg, loadIdentities(cfg), () => tools.catalog()),
  ) {
    this.cfg = cfg;
    this.db = db;
    this.transcripts = transcripts;
    this.tools = tools;
    this.detachToolObserver = tools.observeActions((action) => {
      const active = this.activeByRunId.get(action.runId);
      if (active) active.recordAction(action);
      else this.observe(action);
    });
    this.policy = policy;
    this.hasCompletionSink = hasCompletionSink;
  }

  /** Every tool registered now; a frozen authority ceiling may still name ones since retired. */
  liveToolNames(): ReadonlySet<string> { return new Set(this.tools.catalog().map(({ name }) => name)); }

  registerRunner(runner: OodaRunner): void {
    if (this.runners.has(runner.id)) throw new Error(`Runner already registered: ${runner.id}`);
    this.runners.set(runner.id, runner);
  }

  registerWakeContributor(contributor: WakeContributor): void {
    if (this.contributors.has(contributor.id)) throw new Error(`Wake contributor already registered: ${contributor.id}`);
    if (contributor.deadlineMs !== undefined &&
      (!Number.isSafeInteger(contributor.deadlineMs) || !isDuration(contributor.deadlineMs))) {
      throw new Error(`Invalid wake deadline: ${contributor.id}`);
    }
    this.contributors.set(contributor.id, contributor);
  }

  /** A session's persisted wake context was dropped, or never committed: contributors that send only changes must start over. */
  resetWakeContributors(sessionId: string): void {
    for (const contributor of this.contributors.values()) {
      try { contributor.onWakeContextReset?.(sessionId); }
      catch (err) { console.warn("[wake contributor] reset failed", { contributorId: contributor.id, sessionId, error: errorMessage(err) }); }
    }
  }

  registerObservationSink(observer: ObservationSink): void {
    if (this.observers.has(observer.id)) throw new Error(`Observer already registered: ${observer.id}`);
    this.observers.set(observer.id, observer);
  }

  observe(signal: ObservationSignal): void {
    if (!this.observers.size) return;
    setImmediate(() => {
      for (const sink of this.observers.values()) {
        void Promise.resolve().then(() => sink.offer(signal)).catch(() => {});
      }
    });
  }

  getRunner(id = this.cfg.runtime.backend): OodaRunner {
    const runner = this.runners.get(id);
    if (!runner) throw new Error(`No runner registered: ${id} (registered: ${[...this.runners.keys()].join(", ") || "none"})`);
    return runner;
  }

  /** Whether the runner's model can call OODA host tools. An unregistered runner is assumed to: dispatch reports it. */
  bridgesHarnessTools(id: string): boolean { return this.runners.get(id)?.capabilities.bridgesHarnessTools !== false; }

  resolveToolPolicy(principal: Principal, lane: TurnLane, options?: { policyName?: string; jobId?: string }): RunToolGrant {
    return this.policy.resolve(principal, lane, options);
  }

  resolvePrincipalIdentity(principal: Principal): Principal {
    return this.policy.resolvePrincipalIdentity(principal);
  }

  identitiesSnapshot() {
    return this.policy.identities;
  }

  expandToolSelectors(selectors: string[]): Set<string> {
    return this.policy.expandToolSelectors(selectors);
  }

  /** The run's authority: its executable grant plus lane-gated objective tools its policy allows. */
  getRunToolPolicy(runId: string): RunToolGrant | undefined { return withAuthorityOnly(this.activeByRunId.get(runId)); }
  getRunLegacyToolCap(runId: string): readonly string[] | undefined { return this.activeByRunId.get(runId)?.legacyToolCap; }
  getRunToolAuthority(runId: string): ToolAuthority | undefined { return this.activeByRunId.get(runId)?.authority; }
  getRunToolConstraints(runId: string): ToolAuthority[] { return this.activeByRunId.get(runId)?.constraints ?? []; }
  getRunCodemode(runId: string): CodemodeConfig | undefined { return this.activeByRunId.get(runId)?.codemode; }
  /** The parent's tool surface a forked run declares instead of its own. */
  getRunDeclaredTools(runId: string): readonly string[] | undefined { return this.activeByRunId.get(runId)?.declaredToolNames; }
  getRunRunner(runId: string): string | undefined { return this.activeByRunId.get(runId)?.runner.id; }
  getSessionToolPolicy(sessionId: string): RunToolGrant | undefined { return withAuthorityOnly(this.active.get(sessionId)); }

  resolveToolAuthority(authority: ToolAuthority, constraints: readonly ToolAuthority[] = [], jobId?: string): RunToolGrant {
    return this.policy.resolveAuthority(authority, constraints, jobId);
  }

  assertToolPolicyRunner(runnerId: string | undefined, grant: RunToolGrant,
    { jobId, laneAllowsTool = (name) => this.cfg.subagents.enabled || !orchestratorLifecycleTools.has(name) }:
      { jobId?: string; laneAllowsTool?: (name: string) => boolean } = {},
  ): void {
    const runner = this.getRunner(runnerId);
    if (runner.capabilities.enforcesHarnessToolList === false && grant.allowUnenforcedRunners !== true &&
      (grant.guarded.size > 0 || this.tools.catalog().some((tool) =>
        matchesJobScope(tool, jobId) && laneAllowsTool(tool.name) && !grant.allowed.has(tool.name)))) {
      throw new Error(`Runner ${runner.id} does not enforce the harness tool list (policy ${grant.policyName ?? "ceiling"})`);
    }
  }

  checkToolGuards(name: string, params: Record<string, unknown>, ctx: ToolCallContext, grant: RunToolGrant, userPrompt?: string) {
    return this.tools.checkToolGuards(name, params, ctx, grant, userPrompt);
  }

  /**
   * Why a run may not take a lifecycle action, or undefined. The action answers to the retired tool it replaced: the run
   * must hold that grant, and the policy guard on it applies.
   */
  async actionDenial(retiredName: string, params: Record<string, unknown>, ctx: ToolCallContext): Promise<string | undefined> {
    const active = this.activeRun(ctx.sessionId, ctx.runId);
    if (!active) return "This run is no longer active";
    if (!active.allowedToolNames.includes(retiredName) || active.grant?.allowed.has(retiredName) === false) {
      return `This action is not available in this run (it needs the ${retiredName} grant)`;
    }
    return active.grant && this.tools.checkToolGuards(retiredName, params, ctx, active.grant, active.userPrompt);
  }

  private runPrincipal(raw: Principal, authority: ToolAuthority, grant?: RunToolGrant): Principal {
    const resolved = this.resolvePrincipalIdentity(authority.principal);
    return { ...raw, ...(resolved.personId && { personId: resolved.personId }),
      ...(resolved.groups?.length && { groups: resolved.groups }),
      trustTier: (grant ? grant.isOwner : isAdminPrincipal(this.cfg, resolved)) ? "trusted_operator"
        : raw.trustTier === "internal" ? "internal" : "external_untrusted" };
  }

  updateToolPolicy(policy: ToolPolicyResolver): void {
    this.policy = policy;
    const aborts: Array<{ abort: AbortController; reason: unknown }> = [];
    for (const active of this.activeByRunId.values()) {
      const { authority, constraints, jobId, rawPrincipal, context, userPrompt } = active;
      const current = this.resolveToolAuthority(authority, constraints, jobId);
      if (!identityGrantsEnabled(this.cfg) && !current.policyName && !active.grant) continue;
      const allowed = intersectSet(current.allowed, active.grant?.allowed ?? new Set(active.allowedToolNames));
      const guarded = intersectSet([...current.guarded, ...active.grant?.guarded ?? []], allowed);
      const grant = { ...current, allowed, guarded, isOwner: current.isOwner && (active.grant?.isOwner ?? true) };
      active.grant = grant;
      active.authorityOnly = active.authorityOnly.filter((name) => current.allowed.has(name));
      context.principal = this.runPrincipal(rawPrincipal, authority, grant);
      if (active.unScopePolicy) this.tools.updateRunPolicy(context.runId, grant, context.principal);
      else active.unScopePolicy = this.tools.scopeRunPolicy(context.runId, grant, context.principal, userPrompt);
      try { this.assertToolPolicyRunner(active.runner.id, grant, { jobId, laneAllowsTool: active.laneAllowsTool }); }
      catch (reason) { aborts.push({ abort: active.abort, reason }); }
    }
    // Abort listeners may dispatch synchronously. Publish every run scope first.
    for (const { abort, reason } of aborts) abort.abort(reason);
  }

  getActiveAppendRunner(sessionId: string, runId: string): OodaRunner | undefined {
    const active = this.active.get(sessionId);
    if (active?.context.runId === runId && active.contextStrategy === "append") return active.runner;
  }

  /** Drop a session's static prompt snapshot (archive, ephemeral end, compaction): its next turn re-reads bootstrap. */
  forgetPromptSnapshot(sessionId: string): void {
    this.promptSnapshots.forget(sessionId);
  }

  /** Drop every static prompt snapshot (config reload): each session's next turn picks up bootstrap/fleet edits. */
  clearPromptSnapshots(): void {
    this.promptSnapshots.clear();
  }

  hasPromptSnapshot(sessionId: string): boolean {
    return this.promptSnapshots.has(sessionId);
  }

  captureSystemPrompt(sessionId: string): PromptSnapshot | undefined {
    return this.active.get(sessionId)?.systemPrompt;
  }

  captureForkSurface(sessionId: string): ForkSurface | undefined {
    return this.active.get(sessionId)?.forkSurface;
  }

  captureReaders(sessionId: string): readonly Audience[] | undefined {
    return this.active.get(sessionId)?.view.readers;
  }

  getRunView(runId: string): TurnView | undefined {
    return this.activeByRunId.get(runId)?.view;
  }

  /** The run, only while it is still the live turn of this session. */
  private activeRun(sessionId: string, runId: string): ActiveRun | undefined {
    const active = this.activeByRunId.get(runId);
    return active?.context.sessionId === sessionId ? active : undefined;
  }

  getActiveInternalWake(sessionId: string, runId: string): ActiveRun["internalWake"] {
    return this.activeRun(sessionId, runId)?.internalWake;
  }

  getActiveUserText(sessionId: string, runId: string): string | undefined {
    return this.activeRun(sessionId, runId)?.cleanUserText;
  }

  latestAuthorizedUserPrompt(sessionId: string, principal: Principal, runId?: string): string | undefined {
    const active = runId ? this.activeRun(sessionId, runId) : undefined;
    if (active && !active.context.principal.isBot &&
      (active.context.lane === "user" || active.context.lane === "cli") && active.cleanUserText.trim()) return active.cleanUserText;
    return this.authorizedUserMessages(sessionId, principal).at(-1)?.visibility.display ?? undefined;
  }

  /** The same sender's messages on this branch before the one the live run answers (oldest first), and when that one arrived. */
  earlierUserMessages(sessionId: string, principal: Principal, runId: string): { triggeredAt: number; earlier: { text: string; at: number }[] } | undefined {
    const messages = this.authorizedUserMessages(sessionId, principal);
    const index = messages.findIndex(({ eventId }) => eventId === this.activeRun(sessionId, runId)?.ingressEventId);
    return index < 0 ? undefined : { triggeredAt: messages[index].observedAt,
      earlier: messages.slice(0, index).map(({ visibility, observedAt }) => ({ text: visibility.display!, at: observedAt })) };
  }

  private authorizedUserMessages(sessionId: string, principal: Principal): CanonicalEvent[] {
    return this.transcripts.readActiveBranch(sessionId, { forContext: true })?.events.filter((event) => {
      const author = event.payload.principal as Principal | undefined;
      return event.kind === "user" && !!event.visibility.display?.trim() && !event.visibility.isSynthetic && !event.payload.internalWake && !author?.isBot &&
        !event.payload.isBot && author?.medium === principal.medium && author.accountId === principal.accountId &&
        author.workspaceId === principal.workspaceId && author.userId === principal.userId &&
        (principal.senderVerified !== true || author.senderVerified === true) &&
        !matchesPrincipalList(this.cfg.permissions.deny, this.resolvePrincipalIdentity(author));
    }) ?? [];
  }

  checkAdmission(): void {
    if (this.stopping) throw new Error("Engine is stopping");
  }

  private assertIngressAllowed(principal: Principal): void {
    if (matchesPrincipalList(this.cfg.permissions.deny, this.resolvePrincipalIdentity(principal))) {
      throw new IngressDeniedError();
    }
  }

  commitIngress(input: IngestMessageInput): IngestCommitReceipt {
    this.checkAdmission();
    this.assertIngressAllowed(input.principal);
    this.admitting++;
    try { return this.db.commitIngress(input, undefined, this.cfg); }
    finally { this.admitting--; }
  }

  async runTurn(input: DispatchTurnInput): Promise<RunnerTurnResult> {
    this.checkAdmission();
    const { principal } = input;
    this.assertIngressAllowed(principal);
    return this.enqueue(input.sessionKey, () => {
      input.signal?.throwIfAborted();
      this.assertIngressAllowed(principal);
      if (input.toolAuthority) this.assertIngressAllowed(input.toolAuthority.principal);
      if (input.expectedSessionId !== undefined && this.db.getSessionByKey(input.sessionKey)?.sessionId !== input.expectedSessionId) {
        throw new Error("Target session is no longer active");
      }
      if (input.admit && !input.admit()) throw new TurnNotAdmittedError();
      const prompt = input.parentMailbox?.appendToPrompt(input.prompt) ?? input.prompt;
      const replay = this.replayableIngress(input.sessionKey, principal, input.retryHandle?.ingressEventId);
      if (replay) return this.execute({ ...input, principal, prompt, ...replay }, replay.ingress, input.jobId);
      const receipt = this.db.commitIngress({ ...input, principal, prompt, displayText: input.displayText ?? input.prompt,
        eventKey: randomUUID() }, input.parentSessionId, this.cfg);
      if (input.retryHandle) input.retryHandle.ingressEventId = receipt.eventId;
      const turn = { ...input, principal, prompt,
        sessionId: receipt.sessionId, ingressEventId: receipt.eventId };
      const ingress = this.transcripts.findActiveIngress(turn.sessionId, turn.prompt, turn.principal, turn.ingressEventId);
      if (!ingress) throw new Error("Committed ingress event not found on active branch");
      return this.execute(turn, ingress, input.jobId);
    });
  }

  /**
   * A failed (interrupted) ingress still unanswered on the active branch, requeued for one more execution. Only its
   * failed attempt's hidden record may follow it: any newer visible event means the conversation moved on.
   */
  private replayableIngress(sessionKey: string, principal: Principal, eventId: string | undefined) {
    const session = eventId === undefined ? undefined : this.db.getSessionByKey(sessionKey);
    if (!session || session.status === "archived") return undefined;
    const ingress = this.transcripts.findActiveIngress(session.sessionId, "", principal, eventId);
    const after = ingress && this.transcripts.readActiveBranch(session.sessionId, { fromSeq: ingress.seq, forContext: true })?.events;
    return ingress && after?.length === 1 && this.db.requeueIngressForRecovery(ingress.eventId)
      ? { sessionId: session.sessionId, ingressEventId: ingress.eventId, ingress } : undefined;
  }

  async dispatchTurn(input: DispatchAcceptedTurnInput): Promise<RunnerTurnResult> {
    this.checkAdmission();
    const session = this.transcripts.getSession(input.sessionId);
    if (!session || session.status === "archived" || session.sessionKey !== input.sessionKey) {
      return Promise.reject(new Error("Committed session not found"));
    }
    const ingress = this.transcripts.findActiveIngress(input.sessionId, input.prompt, input.principal, input.ingressEventId);
    if (!ingress) return Promise.reject(new Error("Committed ingress event not found on active branch"));
    // Accepted medium ingress is a real human turn whose answer can be delivered later: eligible for durable retry.
    return this.enqueue(session.sessionKey, () => this.execute({ ...input, durableRetry: true }, ingress, undefined, session.rewriteGeneration));
  }

  private enqueue<T>(key: string, task: () => Promise<T>): Promise<T> {
    if (this.stopping) return Promise.reject(new Error("Engine is stopping"));
    this.admitting++;
    const promise = this.queue.enqueue(key, () => {
      try {
        if (this.stopping) throw new Error("Engine is stopping");
        return task();
      } finally {
        // execute() registers the active turn before its first await.
        this.admitting--;
      }
    });
    return trackPending(this.pending, promise);
  }

  private async execute(
    input: DispatchAcceptedTurnInput & TurnOverrides, ingress: CanonicalEvent, jobId?: string, generation?: string,
  ): Promise<RunnerTurnResult> {
    const ingressSeq = ingress.seq;
    const window = this.cfg.runtime.recentEventLimit;
    const snapshot = this.transcripts.readActiveBranch(input.sessionId, {
      tail: true, forContext: true, beforeUserSeq: ingressSeq, limit: window > 0 ? window : undefined,
    });
    if (!snapshot || snapshot.session.status === "archived" || snapshot.session.sessionKey !== input.sessionKey) {
      throw new Error("Committed session not found");
    }
    if (generation !== undefined && generation !== snapshot.rewriteGeneration) throw new Error(branchChanged);
    const { session, conversation } = snapshot;
    const { sessionId, sessionKey, conversationId } = session;
    const cfg = this.cfg;
    // Older rows predate the stored identity; recover it from durable metadata rather than dispatch input.
    const storedPrincipal: Principal = (ingress.payload.principal as Principal | undefined) ?? {
      medium: conversation.medium, accountId: conversation.accountId ?? undefined, chatType: conversation.chatType,
      channelId: conversation.nativeChannelId ?? undefined, threadId: conversation.threadId ?? undefined,
      userId: ingress.senderId ?? undefined, userName: ingress.senderName ?? undefined,
      isBot: ingress.payload.isBot === true,
    };
    const lane = (ingress.payload.lane as TurnLane | undefined) ?? session.lane;
    const raw = rawPrincipal(storedPrincipal);
    // Tier here describes the stored lane; only runPrincipal assigns operator trust.
    raw.trustTier = storedPrincipal.trustTier === "internal" ? "internal" : undefined;
    const authority = input.toolAuthority ?? { principal: rawPrincipal(raw), lane, policyName: input.policyName };
    // All routes that reuse a child session, not just sessions_send, inherit its durable cap.
    const telemetry = session.parentSessionId ? this.db.getChildRunBySession(sessionId)?.telemetry : undefined;
    const persisted = childCeiling(telemetry);
    const profile = childProfileCeiling(cfg, telemetry, (selectors) => this.expandToolSelectors(selectors));
    const constraints = uniqueAuthorities([...input.toolConstraints ?? [], persisted.toolAuthority, ...persisted.toolConstraints ?? []])
      .filter((constraint) => JSON.stringify(constraint) !== JSON.stringify(authority));
    const resolved = this.resolveToolAuthority(authority, constraints, jobId);
    // A capped run (e.g. a Steward turn for a non-owner objective) never gains owner privileges.
    const current = input.maxIsOwner === false ? { ...resolved, isOwner: false } : resolved;
    const scoped = input.maxIsOwner === false || identityGrantsEnabled(this.cfg) || current.policyName !== undefined || input.capToolNames !== undefined ||
      input.guardToolNames !== undefined || persisted.capToolNames !== undefined || profile.guard !== undefined || constraints.length > 0;
    const principal = this.runPrincipal(raw, authority, scoped ? current : undefined);
    const committedText = ingress.payload.prompt ?? ingress.payload.text;
    const prompt = input.ingressEventId !== undefined && typeof committedText === "string" ? committedText : input.prompt;
    const contextStrategy = input.contextStrategy ?? cfg.runtime.contextStrategyByLane?.[lane] ?? cfg.runtime.contextStrategy;
    const agentId = cfg.agent.id;
    const runId = randomUUID();
    const mainTurn = lane === "user" || lane === "cli";
    const wakeKind = ingress.payload.internalWake;
    const internalWake = isInternalWake(wakeKind) ? wakeKind : undefined;
    const humanAuthored = !internalWake && !ingress.visibility.isSynthetic && !principal.isBot && !ingress.payload.isBot
      && !input.suppressHumanIngress;
    const primaryRunnerId = input.runner ?? cfg.runtime.backend;
    const model = input.model ?? this.runners.get(primaryRunnerId)?.defaultModel;
    const duplicate = (): RunnerTurnResult => ({
      runId, sessionId, text: "", runner: primaryRunnerId, model: model ?? "", durationMs: 0, noReply: true,
    });
    if (matchesPrincipalList(cfg.permissions.deny, principal) ||
      matchesPrincipalList(cfg.permissions.deny, this.resolvePrincipalIdentity(authority.principal))) {
      if (!this.db.settleDeniedIngress(ingress.eventId)) return duplicate();
      throw new IngressDeniedError();
    }
    // Ordered route candidates `[primary, ...fallbacks]`. Capability is checked here, authority after admission;
    // neither check ever widens what the turn may do.
    const chain = resolveFallbackChain(cfg, {
      primary: this.primaryTarget(primaryRunnerId, input.provider, model, input.model),
      jobFallbacks: input.fallbacks, explicitPin: input.explicitPin,
    });
    const capable = chain.flatMap((target, index) => {
      const candidateRunner = this.runners.get(target.runner);
      if (!candidateRunner) return [];
      if (contextStrategy === "situated" && !candidateRunner.capabilities.supportsFreshFrame) return [];
      // A fallback that would silently drop the user's images is not the same turn.
      if (index > 0 && input.images?.length && candidateRunner.capabilities.supportsImages !== true) return [];
      return [{ target, runner: candidateRunner }];
    });
    if (!capable.length) {
      // Runner configuration can be repaired; leave ingress queued until it can run.
      const runner = this.getRunner(primaryRunnerId);
      throw new Error(`Runner ${runner.id} does not support situated context`);
    }
    const started = Date.now();
    const abort = new AbortController();
    const signal = input.signal ? AbortSignal.any([input.signal, abort.signal]) : abort.signal;
    const preserveOnShutdown = () => cfg.runtime.interruptedTurns.enabled && signal.reason === shutdownReason
      && humanAuthored && lane === "user"
      && !!conversation.nativeChannelId && conversation.medium !== "cli";
    const timeoutSec = input.timeoutSec ?? cfg.runtime.timeoutSec;
    const timeoutError = new Error(`Agent turn timed out after ${timeoutSec}s`);
    let stopTimeout: (() => void) | undefined;
    let unScope: (() => void) | undefined;
    let unFence: (() => void) | undefined;
    let active: ActiveRun | undefined;
    const turn = { agentId, runId, sessionId, lane, runner: capable[0].runner.id };
    let result: RunnerTurnResult | undefined;
    let error: string | undefined;
    let turnCommitted = false;
    // Each top-level call is observed as it ends, followed by its finished children in start order, so a tool's span
    // always precedes theirs. Whatever never ended is observed when the turn does.
    const actions = new Map<string | symbol, ActionObservation | undefined>();
    const correlatedCalls = new Set<string>();
    const endedCalls = new Set<string>();
    const observedCalls = new Set<string>();
    const observeAction = (key: string | symbol, action: ActionObservation) => {
      actions.delete(key);
      const { toolCallId, ...uncorrelated } = action;
      if (toolCallId !== undefined) observedCalls.add(toolCallId);
      this.observe(toolCallId !== undefined && correlatedCalls.has(toolCallId) ? action : uncorrelated);
    };
    const observeEnded = (toolCallId: string) => {
      const tree = new Set([toolCallId]);
      for (const [key, action] of [...actions]) {
        if (!action || (typeof key === "string" && !endedCalls.has(key))) continue;
        if (key !== toolCallId && (action.parentToolCallId === undefined || !tree.has(action.parentToolCallId))) continue;
        if (typeof key === "string") tree.add(key);
        observeAction(key, action);
      }
    };
    const recordAction = (action: ActionObservation) => {
      const { toolCallId, parentToolCallId } = action;
      if (toolCallId !== undefined && observedCalls.has(toolCallId)) return;
      if (parentToolCallId !== undefined) {
        correlatedCalls.add(parentToolCallId);
        if (toolCallId !== undefined) correlatedCalls.add(toolCallId);
      }
      // A call without an ID (e.g. a host RPC) has no end event to wait for: it is recorded once, when done.
      if (toolCallId === undefined && (parentToolCallId === undefined || observedCalls.has(parentToolCallId))) this.observe(action);
      else actions.set(toolCallId ?? Symbol(), action);
    };
    const runnerAction = (run: ActiveRun, toolName: string) => ({
      kind: "action" as const, agentId, runId, sessionId, toolName, disposition: "executed" as const,
      ...this.tools.actionMetadata(run.context, toolName, run.grant?.policyName),
    });
    let outputStarted = false;
    let visibleOutput = false;
    let afterTool = false;
    let terminalText = "";
    const publish = (event: TurnEvent) => {
      if (!active) return;
      active.lastActivityAt = Date.now();
      if (event.type === "delta" || event.type === "thinking") outputStarted = true;
      if (event.type === "delta" && event.text) visibleOutput = true;
      if (event.type === "tool_start" || event.type === "tool_end") {
        active.toolCalled = true;
        if (!event.nested) {
          afterTool = event.type === "tool_end";
          terminalText = "";
        }
      }
      if (event.type === "tool_start" && !actions.has(event.toolCallId) && !observedCalls.has(event.toolCallId)) {
        actions.set(event.toolCallId, undefined);
        // Known before it ends, so a parent that finishes first still carries the ID this child links to.
        if (event.parentToolCallId !== undefined) correlatedCalls.add(event.parentToolCallId).add(event.toolCallId);
      }
      if (event.type === "delta" && afterTool) terminalText += event.text;
      if (event.type === "tool_end") {
        // Host dispatch has the actual policy/guard outcome; runner events also
        // cover native tools and supply existing timing and span correlation.
        recordAction({
          ...(actions.get(event.toolCallId) ?? runnerAction(active, event.toolName)),
          toolCallId: event.toolCallId, isError: event.isError, durationMs: event.durationMs, timestampMs: Date.now(),
          ...(event.parentToolCallId !== undefined && { parentToolCallId: event.parentToolCallId }),
          ...(event.nested !== undefined && { nested: event.nested }),
        });
        endedCalls.add(event.toolCallId);
        if (event.parentToolCallId === undefined || observedCalls.has(event.parentToolCallId)) observeEnded(event.toolCallId);
      }
      try { input.onEvent?.(event); } catch (err) { console.warn("[turn callback]", err); }
    };
    // Effect fence: any potentially mutating host tool (not `readOnly`) or an opaque CLI submission makes the turn
    // non-replayable (no failover, no durable retry). Once a route attempt ends, its stragglers never run.
    let replayBlocked = false;
    // Never replay after a potentially mutating effect, and never show a second answer to a live stream.
    const canReplay = () => !signal.aborted && !replayBlocked && !(visibleOutput && input.onEvent);
    let attemptSignal: AbortSignal | undefined;
    let attemptsStarted = 0;
    const fence: ToolEffectFence = (name) => {
      if (attemptSignal ? attemptSignal.aborted : attemptsStarted > 0) return `Tool ${name} was not run: its route attempt has ended`;
      try { this.db.markReplayBlocked(ingress.eventId, 1); }
      catch (err) { return `Tool ${name} was not run: could not persist the effect fence (${errorMessage(err)})`; }
      replayBlocked = true;
    };
    /** This execution owns the ingress claim (and so its settlement and turn telemetry). */
    let claimed = false;
    /** This turn's wake blocks were meant to stay in the transcript: contributors may have sent only changes. */
    let wakeContextPersisted = false;
    try {
      const completionSink = mainTurn && this.hasCompletionSink(principal);
      const laneAllowsTool = (name: string): boolean => {
        if (laneGatedTools.has(name)) return lane === "subagent";
        if (!orchestratorLifecycleTools.has(name)) return true;
        if (!cfg.subagents.enabled) return false;
        if (lane === "subagent") return name !== orchestratorTools.resolve && !!input.allowedToolNames?.includes(name);
        // CLI turns act directly (subagents stays) unless Mouth → Orchestrator is opted into.
        if (name === orchestratorTools.spawn && principal.medium === "cli") return completionSink && cfg.subagents.cliOrchestration === true;
        return true;
      };
      const explicitlyAllowed = input.allowedToolNames?.includes("*") ? undefined : input.allowedToolNames;
      const eligible = (name: string) =>
        (!explicitlyAllowed || explicitlyAllowed.includes(name)) &&
        !input.deniedToolNames?.includes(name) &&
        (!profile.allow || profile.allow.has(name)) && !profile.deny?.has(name) &&
        (!scoped || (current.allowed.has(name) && (!input.capToolNames || input.capToolNames.includes(name)) &&
          (!persisted.capToolNames || persisted.capToolNames.includes(name))));
      const availableToolNames = this.tools.available(principal, jobId);
      const laneToolNames = availableToolNames.filter(laneAllowsTool);
      const grantedToolNames = laneToolNames.filter(eligible);
      // Tools whose own `isAvailable` check says they cannot apply to this turn (feature off, no targets) are never
      // declared, listed in codemode, or hinted. Like lane-gated tools, they still count toward the run's authority.
      const availability = { agentId, sessionId, sessionKey, conversationId, lane, principal, ...(jobId !== undefined && { jobId }) };
      const inapplicable = new Set(availableToolNames.filter((name) => !this.tools.isApplicable(name, availability)));
      const allowedToolNames = grantedToolNames.filter((name) => !inapplicable.has(name));
      const guardNames = [...current.guarded, ...input.guardToolNames ?? [], ...persisted.guardToolNames ?? [], ...profile.guard ?? []];
      // The hosted capability has no local pre-tool hook. Fail closed for guards and name collisions.
      // A queued replay must not follow a provider name reconfigured to point at a different endpoint.
      const primary = chain[0];
      const videoScope = lane === "user" && humanAuthored && primary.runner === "pi"
        && ingress.visibility.attachments?.some((item) => item.mimeType?.split(";", 1)[0].trim().toLowerCase() === "video/mp4")
        && current.allowed.has(hostedVideoTool) && eligible(hostedVideoTool) && !guardNames.includes(hostedVideoTool)
        && !this.tools.toolProvenance(hostedVideoTool)
        ? videoDestination(cfg.runtime.providers[primary.provider], primary.provider, primary.model) : undefined;
      if (videoScope && (!input.recovery || input.videoScope === videoScope)) allowedToolNames.push(hostedVideoTool);
      const authorityOnly = scoped ? availableToolNames.filter((name) => eligible(name)
        && ((laneGatedTools.has(name) && !laneAllowsTool(name)) || (inapplicable.has(name) && laneAllowsTool(name)))) : [];
      const allowed = new Set(allowedToolNames);
      const effective: RunToolGrant = { ...current, allowed, guarded: intersectSet(guardNames, allowed) };
      // A leaf worker's spawn tools are withheld for efficiency, not authority (dispatch still refuses them), so they
      // never disqualify a runner that cannot hide tools.
      // Inapplicable tools are withheld for the same reason.
      const leafTools: ReadonlySet<string> = new Set([...isLeafWorker(cfg, telemetry) ? workerSpawnTools : [], ...inapplicable]);
      const runnerMustHide = leafTools.size ? (name: string) => !leafTools.has(name) && laneAllowsTool(name) : laneAllowsTool;
      // Per-candidate authority: a restricted run never falls back to a runner that cannot enforce its tool list.
      let policyError: unknown;
      const remaining = capable.filter((candidate) => {
        try {
          this.assertToolPolicyRunner(candidate.runner.id, effective, { jobId, laneAllowsTool: runnerMustHide });
          return true;
        } catch (err) {
          policyError ??= err;
          return false;
        }
      });
      if (!remaining.length) throw policyError;
      const grant = scoped ? effective : undefined;
      if (!this.db.claimIngressDispatch(ingress.eventId, runId)) return duplicate();
      claimed = true;
      const notedReplay = this.db.replayBlocked(ingress.eventId) === 1;
      let delivery: RunnerTurnResult["delivery"];
      const ownership = input.reply;
      const baseCompletion: TurnCommitRequest["completion"] = input.completion ?? (ownership && {
        plan: (answer) => {
          const silent = answer.noReply || isSilentReply(answer.text, lane) || !answer.text.trim();
          if (silent && ownership.owner === "host") return {};
          const reply = this.db.turnReplyPlan({ sessionId, eventId: ingress.eventId }, conversationId, {
            kind: silent ? "turn_retract" : "turn_final", text: silent ? "" : answer.text, native: ownership.native,
          }, runId);
          if (!reply || ownership.owner === "host") return { reply };
          return { reply, state: "delivering", idempotent: this.supportsIdempotentDelivery?.(reply.medium) };
        },
      });
      const completion: TurnCommitRequest["completion"] = {
        plan: (answer) => baseCompletion?.plan(answer) ?? {},
        recoveryEventId: baseCompletion?.recoveryEventId,
        director: baseCompletion?.director,
        onCommitted: (committed) => {
          turnCommitted = true;
          delivery = committed;
          baseCompletion?.onCommitted?.(committed);
        },
      };
      // A real human turn whose answer can still be delivered later: a clean outage queues a durable retry.
      const retryEligible = input.durableRetry === true && !input.images?.length && this.turnRetryEnabled() && lane === "user"
        && humanAuthored && !session.parentSessionId && jobId === undefined && !input.parentMailbox;
      const failoverAware = remaining.length > 1 || retryEligible;
      // A legacy profile can narrow dispatch without opting into scoped ownership rules.
      const legacyToolCap = !scoped && grantedToolNames.length < laneToolNames.length ? grantedToolNames : undefined;
      const extraDirect = [
        ...(mainTurn && cfg.subagents.enabled ? orchestratorLifecycleTools : []),
        ...(mainTurn && allowed.has(orchestratorTools.spawn) ? ["objectives"] : []),
        ...(cfg.subagents.enabled && allowed.has("subagents") ? ["subagents"] : []),
        ...(allowed.has("report") ? ["report"] : []),
      ];
      const codemodeOverride = input.inheritedToolSurface ? input.inheritedToolSurface.codemodeOverride : extraDirect.length ? {
        ...input.codemodeOverride,
        directTools: [...new Set([
          ...(input.codemodeOverride?.directTools ?? cfg.runtime.codemode.directTools ?? []),
          ...extraDirect,
        ])],
      } : input.codemodeOverride;
      stopTimeout = timeoutSec > 0 ? startTimer(timeoutSec * 1000, () => abort.abort(timeoutError)) : undefined;
      const cleanUserText = internalWake || ingress.visibility.isSynthetic ? ""
        : input.cleanUserText ?? ingress.visibility.display ?? (typeof ingress.payload.text === "string" ? ingress.payload.text : "");
      const gateObjective = input.objective?.trim() || cleanUserText.trim();
      // An internal wake or a synthetic root turn has no real objective: never gate it against its own dispatch prompt.
      const noObjective = !gateObjective && (internalWake || !session.parentSessionId);
      const turnObjective = gateObjective || (!noObjective ? prompt.trim() : "");
      const turnView = resolveTurnView({
        cfg, identities: this.policy.identities, db: this.db, principal, lane, conversation,
        inheritedReaders: input.inheritedReaders ?? telemetry?.parentReaders,
        extraReaders: input.extraReaders,
        grantIsOwner: grant?.isOwner,
      });
      const privateAudience = turnView.readers.every(isPrivateAudience);
      const context: ToolCallContext = {
        agentId, sessionId, sessionKey, conversationId, runId, lane, principal, workspace: cfg.agent.workspace, signal,
        isPrivateAudience: privateAudience,
        ...(input.originPrincipal && { originPrincipal: { ...input.originPrincipal } }),
        ...(turnObjective && { objective: turnObjective }),
      };
      const codemode: CodemodeConfig = { ...cfg.runtime.codemode, ...codemodeOverride };
      active = { runner: remaining[0].runner, contextStrategy, startedAt: started, lastActivityAt: started, abort, context,
        allowedToolNames, toolCalled: false, recordAction, internalWake, cleanUserText, ingressEventId: ingress.eventId, rawPrincipal: raw, authority, constraints, jobId,
        laneAllowsTool: runnerMustHide, grant, legacyToolCap, userPrompt: cleanUserText, authorityOnly, codemode,
        declaredToolNames: input.inheritedToolSurface?.toolNames, view: turnView };
      if (grant) active.unScopePolicy = this.tools.scopeRunPolicy(runId, grant, principal, cleanUserText);
      this.active.set(sessionId, active);
      this.activeByRunId.set(runId, active);
      try { input.onRunStart?.(runId); } catch (err) { console.warn("[turn start callback]", err); }
      unScope = jobId ? this.tools.scopeRun(runId, jobId) : undefined;
      unFence = this.tools.scopeRunEffects(runId, fence);
      signal.throwIfAborted();
      const humanIngress = mainTurn && humanAuthored;
      // A newer human message answers for any older turn still waiting on a durable retry in this session.
      if (humanIngress && !input.recovery) this.supersedeTurnRecoveries(sessionId, ingress.eventId);
      this.observe({ kind: "turn", phase: "start", ...turn, timestampMs: started });

      const recentWindow = snapshot.events;
      // Setup runs concurrently. If one part fails, the others must not outlive the turn.
      const setupAbort = new AbortController();
      const setupSignal = AbortSignal.any([signal, setupAbort.signal]);
      const allowWakeReplay = contextStrategy === "append" && cfg.runtime.persistWakeContext
        && !isSharedAudience(conversation.chatType)
        && (cfg.permissions.audienceIsolation !== "strict" || privateAudience);
      const wakeContextKey = turnWakeContextKey(cfg, { principal, allowedToolNames, readers: turnView.readers });
      wakeContextPersisted = allowWakeReplay && remaining.every(({ runner }) => runner.capabilities.supportsNativeResume);
      const primaryHandle = allowWakeReplay && remaining[0].runner.id === "pi"
        ? this.resumableHandle(sessionId, "pi", snapshot.rewriteGeneration, ingressSeq) : null;
      // Without a handle to resume, earlier turns' blocks are not replayed: this turn needs them in full.
      if (wakeContextPersisted && recentWindow.length
        && !this.resumableHandle(sessionId, remaining[0].runner.id, snapshot.rewriteGeneration, ingressSeq)) this.resetWakeContributors(sessionId);
      const wakeReplay: WakeReplay = primaryHandle
        ? { kind: "resume", key: wakeContextKey, blocks: this.db.persistedWakeContext(sessionId, wakeContextKey) }
        : { kind: "fresh" };
      const wakeContext: WakeContext = {
        agentId, sessionId, sessionKey, conversationId, runId, lane, contextStrategy,
        prompt, principal, recentEvents: recentWindow, deadlineMs: 0, signal: setupSignal,
        ingressEventId: ingress.eventId, internalWake, cleanUserText,
        allowedToolNames, originPrincipal: input.originPrincipal,
        ...(jobId !== undefined && { jobId }),
        wakeContextPersisted,
        wakeReplay,
        isPrivateAudience: privateAudience,
      };
      const inherited = input.inheritedSystemPrompt;
      const readOnlyObjectives = input.inheritedToolSurface ? input.inheritedToolSurface.readOnlyObjectives === true : lane === "subagent";
      // Mouth's chat turns skip the parallel file-tool guidance. The session's medium decides, not the turn's sender:
      // every turn of a session (users and wakes alike) keeps one cached prefix.
      const mouth = input.inheritedToolSurface ? input.inheritedToolSurface.mouth === true
        : lane === "user" && conversation.medium !== "cli" && completionSink && allowed.has(orchestratorTools.spawn);
      const wakeContributors = [...this.contributors.values()]
        .filter((item) => (!item.lanes || item.lanes.includes(lane)) && (!internalWake || item.kind !== "retrieval"));
      const contributorsPromise = Promise.all(wakeContributors.map((item) => wake(item, wakeContext, this.cfg)));
      // Inherited forks reuse their parent's frozen prefix and pinned fleet bundle without rebuilding bootstrap/fleet.
      const basePromptPromise: Promise<PromptSnapshot> = inherited
        ? Promise.resolve(inherited)
        : this.promptSnapshots.build(sessionId, cfg, principal, lane, setupSignal, input.bootstrapFiles,
          this.tools.hasResultTransforms(), this.agentCapabilities.render(cfg, allowed,
            (pluginId) => this.tools.catalog().filter((tool) => tool.pluginId === pluginId).map(({ name }) => name)),
          turnView.allowsPrivateBootstrap)
          .then(({ text, bootstrapPaths, fleet }) => ({ prefix: text, bootstrapPaths, ...(fleet && { fleet }) }));
      const taskBootstrapPromise = inherited && ingressSeq === 1
        ? readBootstrapPrompt(cfg.agent.workspace, principal,
          [...bootstrapForLane(cfg, lane), ...(input.bootstrapFiles ?? [])], inherited.bootstrapPaths, turnView.allowsPrivateBootstrap)
        : Promise.resolve(undefined);
      const setup = [contributorsPromise, basePromptPromise, taskBootstrapPromise] as const;
      let contributions: Awaited<typeof contributorsPromise>;
      let base: Awaited<typeof basePromptPromise>;
      let taskBootstrap: Awaited<typeof taskBootstrapPromise>;
      try {
        [contributions, base, taskBootstrap] = await Promise.all(setup);
      } catch (err) {
        // Cancel the still-running parts and let them settle before the turn is torn down.
        setupAbort.abort(err);
        await Promise.allSettled(setup);
        throw err;
      }
      signal.throwIfAborted();
      // Invariant per main session, across user turns and internal wakes alike: toggling it would move
      // every later byte of the system prompt and bust its cached prefix. Its own wording limits it to
      // new user requests, and spawn_orchestrator separately refuses objective-less internal wakes.
      const delegate = !inherited && completionSink && allowedToolNames.includes(orchestratorTools.spawn);
      // Without it (e.g. CLI direct mode), spawning workers needs its own direct-first discipline.
      // Subagent orchestrators already carry it in their profile prompt.
      const fanOut = !inherited && lane !== "subagent" && (allowed.has("subagents") || allowed.has("sessions_spawn"))
        && !allowedToolNames.includes(orchestratorTools.spawn);
      // A cron job targeting an existing user session keeps that session's style: alternating it would bust the cached prefix.
      const ownStyle = lane === "cron" && session.lane !== "cron";
      const styleLane = ownStyle ? session.lane : lane;
      const styleMedium = ownStyle ? conversation.medium : principal.medium;
      const headlessStyle = inherited ? inherited.headlessStyle === true : isHeadlessTurn(styleLane, styleMedium);
      const styles = (attemptModel: string | undefined) => inherited
        ? styleDirectives(cfg, attemptModel, headlessStyle ? "subagent" : "user", headlessStyle ? "cli" : undefined)
        : styleDirectives(cfg, attemptModel, styleLane, styleMedium);
      const contributorAdditions = contributions
        .flatMap((item) => item?.systemPromptAdditions ?? [])
        .filter((text): text is string => !!text && !inherited?.staticAdditions?.includes(text));
      const allStaticAdditions = [...(inherited?.staticAdditions ?? []), ...contributorAdditions];
      const assemble = (attemptModel: string | undefined, runnerId: string, bridgesTools: boolean): { text: string; snapshot: PromptSnapshot } => {
        const roleAddition = input.systemPromptAdditionForRunner
          ? input.systemPromptAdditionForRunner(bridgesTools)
          : input.systemPromptAddition;
        const prefix = [
          base.prefix,
          delegate && bridgesTools ? mouthPrompt({ objectives: allowed.has("objectives"), director: allowed.has("objectives") && cfg.objectives.enabled }) : undefined,
          fanOut && bridgesTools ? workerFanOutDiscipline : undefined,
          ...contributorAdditions,
          roleAddition,
        ].filter(Boolean).join("\n\n");
        const overlays = [
          ...fleetDirectives(base.fleet, attemptModel, runnerId),
          ...styles(attemptModel),
        ].filter((text) => !inherited?.staticAdditions?.includes(text));
        return {
          text: [prefix, ...overlays].filter(Boolean).join("\n\n"),
          snapshot: {
            prefix,
            bootstrapPaths: base.bootstrapPaths,
            ...(base.fleet && { fleet: base.fleet }),
            ...(headlessStyle && { headlessStyle: true }),
            ...(allStaticAdditions.length && { staticAdditions: allStaticAdditions }),
          },
        };
      };
      const taskPrompt = [prompt, taskBootstrap ? taskBootstrap.text : undefined].filter(Boolean).join("\n\n");

      // Attempts over the candidate list, sharing the outer turn deadline.
      const failedScopes = new Set<string>();
      let lastError: unknown;
      let lastFailure: TypedRunnerFailure | undefined;
      /** First retryable outage in the chain: a later route's non-retryable failure (e.g. expired auth) never cancels the retry. */
      let retryableFailure: TypedRunnerFailure | undefined;
      let lastScope: string | undefined;
      let lastTarget: FallbackTarget | undefined;
      let deferredCommit: (() => void) | undefined;
      let commitError: Error | undefined;
      const observeModel = (runnerId: string, attempt: RunnerTurnResult) => this.observe({
        kind: "model", agentId, runId, sessionId, runner: runnerId, model: attempt.model,
        inputTokens: attempt.usage?.inputTokens, outputTokens: attempt.usage?.outputTokens,
        cacheReadTokens: attempt.usage?.cacheReadTokens, cacheWriteTokens: attempt.usage?.cacheWriteTokens,
        cacheReadIncludedInInput: attempt.usage?.cacheReadIncludedInInput,
        ...(attempt.usage?.cacheWarm && { cacheWarm: attempt.usage.cacheWarm }),
        durationMs: attempt.durationMs, timestampMs: Date.now(),
      });
      while (remaining.length && !signal.aborted) {
        const { candidate, scopeKey } = this.pickRoute(remaining, failedScopes);
        const { runner, target } = candidate;
        if (lastFailure && lastScope !== undefined
          && !canFailoverToNextCandidate(lastFailure, lastScope, scopeKey, { current: lastTarget, next: target })) break;
        const attemptModel = target.model ?? runner.defaultModel;
        const attemptProvider = target.runner === "pi" ? target.provider : input.provider ?? cfg.runtime.provider;
        const attemptAbort = new AbortController();
        const thisAttempt = AbortSignal.any([signal, attemptAbort.signal]);
        const { commitsOwnTranscript, detectsSilentReply } = runner.capabilities;
        // An opaque CLI may run native tools the harness never sees: its submission is itself an effect barrier.
        const opaque = runner.capabilities.enforcesHarnessToolList === false;
        let previousFence = 0;
        /** The runner was invoked: from here a failure is the route's, before it is our own setup's. */
        let invoked = false;
        let next: "commit" | "failover" | "stop" = "stop";
        let attemptResult: RunnerTurnResult | undefined;
        let commitRequest: TurnCommitRequest | undefined;
        try {
          if (lastFailure) {
            deferredCommit = undefined; // Failing over: the failed attempt stays quarantined, never committed.
            publish({ type: "status", text: FALLBACK_STATUS_TEXT });
          }
          attemptSignal = thisAttempt;
          attemptsStarted++;
          active.runner = runner;
          active.toolCalled = false;
          outputStarted = visibleOutput = afterTool = false;
          terminalText = "";
          // Any non-Pi attempt (whether failover or starting directly on a backup while Pi is cooling) cannot assume
          // Pi's persisted deltas exist there: re-evaluate wake contributors once as fresh for complete context.
          const attemptContributions = runner.id !== "pi" && wakeReplay.kind === "resume"
            ? await Promise.all(wakeContributors.map((item) => wake(item, { ...wakeContext, signal: thisAttempt, wakeContextPersisted: false, wakeReplay: { kind: "fresh" } }, this.cfg)))
            : contributions;
          const systemPrompt = assemble(attemptModel, runner.id, runner.capabilities.bridgesHarnessTools !== false);
          active.systemPrompt = systemPrompt.snapshot;
          const attemptPublish = (event: TurnEvent) => { if (attemptSignal === thisAttempt) publish(event); };
          const branch = attemptsStarted === 1 ? session : this.transcripts.getSession(sessionId);
          if (!branch || branch.rewriteGeneration !== snapshot.rewriteGeneration) throw new Error(branchChanged);
          const handle = contextStrategy === "append" && runner.capabilities.supportsNativeResume
            ? this.resumableHandle(sessionId, runner.id, snapshot.rewriteGeneration, ingressSeq) : null;
          // Cross-runner handoff: a resumed handle must see every uncovered message, and a runner with no handle
          // taking over from another (e.g. the first Pi→CLI failover) the full branch, not just the recent window.
          const handoff = contextStrategy === "append" && (attemptsStarted > 1 || this.hasForeignHandle(sessionId, runner.id));
          const recentEvents = handle ? this.uncoveredEvents(sessionId, recentWindow, handle.coveredThroughSeq, ingressSeq)
            : handoff ? this.fullBranchEvents(sessionId, recentWindow, ingressSeq) : recentWindow;
          const req: TurnCommitRequest = {
            agentId, sessionId, sessionKey, conversationId, runId, lane, contextStrategy,
            prompt: input.parentMailbox?.appendToPrompt(taskPrompt) ?? taskPrompt,
            parentMailbox: input.parentMailbox, images: input.images, principal: { ...active.context.principal },
            // Pin to the admitted primary, not the first healthy route: recovery reuses this same chain.
            ...(videoScope && allowed.has(hostedVideoTool) && target.runner === "pi"
              && videoDestination(this.cfg.runtime.providers[target.provider], target.provider, target.model) === videoScope
              && { videoScope, inboundAttachments: ingress.visibility.attachments }),
            ...(internalWake && { internalWake }),
            ...(input.originPrincipal && { originPrincipal: { ...input.originPrincipal } }),
            provider: attemptProvider, model: attemptModel, thinkingLevel: input.thinkingLevel ?? laneThinkingLevel(cfg.runtime, lane),
            autoApproveRunnerPrompts: cfg.permissions.autoApproveRunnerPrompts, idleTimeoutSec: cfg.runtime.claudeCli.idleTimeoutSec,
            systemPrompt: systemPrompt.text,
            wakeContextKey,
            allowWakeReplay,
            // Wake context is built once, before routing: `tools.<name>()` codemode hints only apply to a Pi attempt.
            wakeContextBlocks: [
              ...(notedReplay ? [replayNote] : []),
              ...attemptContributions.flatMap((item, index) =>
                runner.id !== "pi" && wakeContributors[index]?.id === TOOL_WHISPERER_WAKE_ID ? [] : item?.contextBlocks ?? []),
              ...(lane === "user" && !internalWake && !input.suppressHumanIngress && isSharedAudience(conversation.chatType)
                ? [sharedChatContext(ingress.payload.addressing as MessageAddressing | undefined)] : []),
            ],
            recentEvents, nativeHandleId: handle?.nativeHandleId, coveredThroughSeq: handle?.coveredThroughSeq,
            allowedToolNames: [...active.grant?.allowed ?? allowedToolNames], codemodeOverride, codemodeScope: input.codemodeScope,
            ...(gateObjective ? { objective: gateObjective } : noObjective && { objective: null }),
            ...(mouth && { mouth }), ...(readOnlyObjectives && { readOnlyObjectives }),
            ...(input.inheritedToolSurface && { declaredToolNames: [...input.inheritedToolSurface.toolNames] }),
            ...(input.cacheAffinitySessionId !== undefined && { cacheAffinitySessionId: input.cacheAffinitySessionId }),
            signal: thisAttempt, onEvent: attemptPublish,
            ...(failoverAware && { deferTerminalCommit: true }),
          };
          active.forkSurface = {
            tools: { toolNames: [...req.declaredToolNames ?? req.allowedToolNames ?? []], ...(codemodeOverride && { codemodeOverride }), ...(mouth && { mouth }),
              ...(readOnlyObjectives && { readOnlyObjectives }) },
            provider: attemptProvider, model: attemptModel, thinkingLevel: req.thinkingLevel,
          };
          const commit = (request: RunnerTurnRequest): TurnCommitRequest => ({
            ...request, completion, preserveOnShutdown,
            ...(notedReplay && { replayFromSeq: ingressSeq }),
            commitContext: {
              rewriteGeneration: snapshot.rewriteGeneration, ingressEventId: ingress.eventId,
              branchLeafEventId: branch.activeLeafEventId,
              representedEventIds: (request.recentEvents ?? []).filter((event) => event.seq > (request.coveredThroughSeq ?? 0) &&
                (event.kind === "user" || event.kind === "assistant") && typeof event.payload.text === "string")
                .map((event) => event.eventId),
            },
          });
          commitRequest = commit(req);
          const runRunner = async (request: RunnerTurnRequest): Promise<RunnerTurnResult> => {
            try {
              return await runner.runTurn(commitsOwnTranscript ? commitRequest! : request);
            } catch (err) {
              if (!commitsOwnTranscript) this.persistPartialToolCalls(commitRequest!, runner.id, err);
              throw err;
            }
          };
          if (opaque) {
            previousFence = this.db.replayBlocked(ingress.eventId) ?? 0;
            this.db.markReplayBlocked(ingress.eventId, 2);
          }
          invoked = true;
          try {
            attemptResult = await runRunner(req);
          } catch (err) {
            const missing = (err as { code?: unknown } | null)?.code === "MISSING_NATIVE_HANDLE";
            if (!req.nativeHandleId || !missing || active.toolCalled || outputStarted || signal.aborted) throw err;
            this.db.clearBackendHandle(sessionId, runner.id);
            const fresh = { ...req, nativeHandleId: undefined, coveredThroughSeq: undefined,
              recentEvents: handoff ? this.fullBranchEvents(sessionId, recentWindow, ingressSeq) : recentWindow };
            commitRequest = commit(fresh);
            attemptResult = await runRunner(fresh);
          }
          if (attemptResult.runner !== runner.id) throw new Error(`Runner returned a different id: ${attemptResult.runner}`);
          if (signal.aborted && !attemptResult.aborted) attemptResult = { ...attemptResult, aborted: true };
          // A runner may report its own outage as an aborted result (e.g. a CLI idle timeout). Before submission
          // nothing can have run: promote it to a typed failure so the same failover / retry policy applies.
          const returned = attemptResult.aborted && !signal.aborted ? reportedFailure(attemptResult) : undefined;
          if (returned && !commitsOwnTranscript && !attemptResult.toolCalls?.length
            && (returned.stage === "preflight" || returned.stage === "connect")) {
            throw new OodaRunnerError(returned);
          }
          // A post-submission outage (e.g. a CLI idle stall) still commits, but counts against the route's health.
          if (returned) this.recordRouteFailure(scopeKey, target, returned);
          else if (!attemptResult.aborted) this.recordRouteSuccess(scopeKey, target);
          next = "commit";
        } catch (err) {
          lastError = err;
          if (!invoked) {
            // Our own setup failed (prompt assembly, branch fence): never a provider failure, never failed over.
            lastFailure = classifyRunnerFailure(err, { stage: "preflight", runner: runner.id });
          } else {
            const failure = signal.aborted && !isOodaRunnerError(err)
              ? { kind: "aborted", stage: "stream", scope: "turn", retryable: false, message: "aborted" } satisfies TypedRunnerFailure
              // Post-invocation: an explicit post-submit stage, so a generic ENOENT never reads as "never submitted"
              // (only the adapter that observed a failed spawn may assert preflight, with a typed error).
              : classifyRunnerFailure(err, { stage: "stream", runner: runner.id });
            // Before submission nothing can have run natively; after it, the outcome is unknowable.
            if (opaque) {
              if (failure.stage === "preflight" || failure.stage === "connect") {
                this.db.restorePreflightFence(ingress.eventId, replayBlocked ? Math.max(1, previousFence) : previousFence);
              }
              if (failure.stage !== "preflight" && failure.stage !== "connect") {
                replayBlocked = true;
                // The CLI's native session now holds a partial turn; never resume it on failover or retry.
                if (failoverAware) this.db.clearBackendHandle(sessionId, runner.id);
              } else if (failoverAware && failure.nativeSessionDirty === true) {
                // Pre-assistant admission rejection happened after prompt write: safe to replay, but clear
                // the dirty native handle so failover/retry never resumes an unanswered prompt. Clean
                // pre-submit `connect` failures (e.g. initialize/resume timeout) keep their existing handle intact.
                this.db.clearBackendHandle(sessionId, runner.id);
              }
            }
            if (!signal.aborted) this.recordRouteFailure(scopeKey, target, failure);
            lastFailure = failure;
            if (!retryableFailure && isRetryableTurnFailure(failure)) retryableFailure = failure;
            lastScope = scopeKey;
            lastTarget = target;
            failedScopes.add(scopeKey);
            deferredCommit = (err as { deferredCommit?: () => void } | null)?.deferredCommit;
            const failedAttempt = (err as { failedAttempt?: RunnerTurnResult } | null)?.failedAttempt;
            if (failedAttempt) observeModel(runner.id, failedAttempt);
            console.warn("[turn attempt failed]", { sessionId, runId, attempt: attemptsStarted, runner: runner.id, failure: failure.message });
            const failover = canReplay() && (transientFailureKinds.has(failure.kind) || independentRouteFailureKinds.has(failure.kind));
            next = failover ? "failover" : "stop";
          }
        } finally {
          attemptSignal = undefined;
          // A committing attempt keeps its signal live until the commit: finishTurn reads it as "was this aborted".
          if (next !== "commit") attemptAbort.abort();
        }
        if (next === "failover") continue;
        if (next === "stop" || !attemptResult || !commitRequest) { attemptAbort.abort(); break; }

        // Commit phase, outside the route catch: a persistence failure is never a provider failure, and the turn
        // has no result (and fires no commit callback) until its transcript is durably committed.
        let final: RunnerTurnResult = attemptResult;
        const terminal = terminalText.trim() && final.text.trimEnd().endsWith(terminalText.trim()) ? terminalText : final.text;
        if (!detectsSilentReply && isSilentReply(terminal, lane)) final = { ...final, noReply: true };
        // An opaque runner that returned aborted after submission may have run native tools: the barrier holds.
        if (opaque && final.aborted) replayBlocked = true;
        if (!commitsOwnTranscript && !preserveOnShutdown()) {
          try {
            // An interrupted runner may return the old handle without ever sending this prompt.
            this.db.finishTurn(commitRequest, final.aborted && !outputStarted && !active.toolCalled
              ? { ...final, nativeHandleId: null } : final);
          } catch (cause) {
            commitError = Object.assign(new Error(`Turn answer could not be committed: ${errorMessage(cause)}`, { cause }),
              { code: TURN_COMMIT_FAILED });
          }
        }
        attemptAbort.abort(); // Its stragglers never run once the attempt is committed (or failed to commit).
        // The model answered but its transcript could not be persisted: never retry inference.
        if (commitError) throw commitError;
        result = delivery ? { ...final, delivery } : final;
        if (final.aborted && replayBlocked) markEffectBarrierTripped(result);
        break;
      }
      if (preserveOnShutdown() && !turnCommitted) {
        result = { ...duplicate(), interrupted: true, aborted: true };
        return result;
      }
      if (result === undefined) {
        // Every eligible route failed (or none could run): one durable retry, or the last failure stands.
        const retryFailure = lastFailure && !isRetryableTurnFailure(lastFailure) ? retryableFailure ?? lastFailure : lastFailure;
        const recovery = retryEligible && retryFailure && canReplay()
          ? this.enqueueTurnRecovery({ eventId: ingress.eventId, sessionId, failure: retryFailure,
            admission: input.recovery ? undefined : this.recoveryAdmission(input, { sessionId, sessionKey, conversationId, lane,
              principal: storedPrincipal, chain, allowedToolNames, videoScope }) })
          : null;
        if (recovery?.state !== "pending") {
          try { deferredCommit?.(); } catch (err) { console.warn("[turn failed] could not commit failed attempt", { sessionId, error: errorMessage(err) }); }
        }
        let thrown: unknown = lastError ?? signal.reason ?? new Error("No route candidate was available for this turn");
        if (!thrown || typeof thrown !== "object") thrown = new Error(String(thrown), { cause: thrown });
        if (recovery) Object.defineProperty(thrown, "turnRecovery", { value: recovery, configurable: true });
        throw thrown;
      }
      const runner = active.runner;
      if (!result.aborted && this.onTurnCommitted) {
        try { this.onTurnCommitted(sessionId, runId); } catch (err) { console.warn("[turn commit callback]", err); }
      }
      for (const { toolCallId, toolName, isError, durationMs } of result.toolCalls ?? []) {
        if (!actions.get(toolCallId) && !observedCalls.has(toolCallId)) recordAction({
          ...runnerAction(active, toolName), toolCallId, isError, durationMs, timestampMs: Date.now(),
        });
      }
      observeModel(runner.id, result);
      // Per-turn and global (`runtime.timeoutSec`) deadlines alike surface as a timeout, never a silent abort.
      if (signal.reason === timeoutError) throw timeoutError;
      return result;
    } catch (err) {
      if (claimed && preserveOnShutdown() && !turnCommitted) {
        result = { ...duplicate(), interrupted: true, aborted: true };
        return result;
      }
      error = errorMessage(err);
      console.error("[turn failed]", { sessionId, runId, runner: active?.runner.id ?? turn.runner, error });
      // Admission threw before the claim: claim the ingress now (nothing ran) so it settles as interrupted.
      if (!claimed) {
        try { claimed = this.db.claimIngressDispatch(ingress.eventId, runId); }
        catch (claimError) { console.warn("[turn failed] could not claim ingress", { sessionId, error: errorMessage(claimError) }); }
      }
      if (replayBlocked) markEffectBarrierTripped(err);
      throw err;
    } finally {
      // An unclaimed ingress (a duplicate dispatch) was never this execution's turn.
      if (claimed) {
        stopTimeout?.();
        unScope?.();
        unFence?.();
        active?.unScopePolicy?.();
        this.active.delete(sessionId);
        this.activeByRunId.delete(runId);
        if (error !== undefined || result?.aborted) {
          if (!result?.interrupted) this.db.settleIngressDispatch(ingress.eventId, "interrupted");
          // The turn never reached the active leaf, so nothing it was shown is replayed.
          if (wakeContextPersisted) this.resetWakeContributors(sessionId);
        }
        for (const [key, action] of [...actions]) if (action) observeAction(key, action);
        this.observe({
          kind: "turn", phase: "end", ...turn, model: result?.model ?? model, isError: error !== undefined,
          aborted: result ? result.aborted : signal.aborted, durationMs: Date.now() - started, timestampMs: Date.now(),
        });
      }
    }
  }

  private primaryTarget(runnerId: string, provider: string | undefined, model: string | undefined, explicitModel: string | undefined): FallbackTarget {
    if (runnerId === "pi") return { runner: "pi", provider: provider ?? this.cfg.runtime.provider, model: model ?? this.cfg.runtime.model };
    // CLI (and plugin) runners keep an unset model unset: the runner applies its own default, never the Pi model.
    return { runner: runnerId as "claude-cli" | "codex-cli" | "agy-cli", ...(explicitModel ? { model: explicitModel } : {}) };
  }

  /**
   * Next candidate (removed from `remaining`): the first whose route is not cooling and has not failed this turn.
   * A cooldown is a preference, never a gate: when every remaining route is cooling, the first one is tried anyway.
   */
  private pickRoute<T extends { target: FallbackTarget }>(remaining: T[], failedScopes: ReadonlySet<string>): { candidate: T; scopeKey: string } {
    const now = Date.now();
    const routes = remaining.map((candidate) => {
      const scopeKey = routeScopeKey(this.cfg, candidate.target);
      let cooling = false;
      try { cooling = (this.db.getRouteHealth(scopeKey)?.notBefore ?? 0) > now; }
      catch (err) { console.warn("[route health] could not read cooldown", { scopeKey, error: errorMessage(err) }); }
      return { candidate, scopeKey, cooling };
    });
    const picked = routes.find(({ scopeKey, cooling }) => !cooling && !failedScopes.has(scopeKey))
      ?? routes.find(({ scopeKey }) => !failedScopes.has(scopeKey)) ?? routes[0];
    remaining.splice(remaining.indexOf(picked.candidate), 1);
    return picked;
  }

  /** The full uncovered suffix for a resumed handle, when the recent window does not already reach back to it. */
  private uncoveredEvents(sessionId: string, window: CanonicalEvent[], coveredThroughSeq: number, ingressSeq: number): CanonicalEvent[] {
    const limit = this.cfg.runtime.recentEventLimit;
    if (!(limit > 0) || window.length < limit || (window[0]?.seq ?? 0) <= coveredThroughSeq + 1) return window;
    return this.transcripts.readActiveBranch(sessionId, {
      tail: true, forContext: true, beforeUserSeq: ingressSeq, fromSeq: coveredThroughSeq + 1,
    })?.events ?? window;
  }

  /** The whole active branch before the ingress, for a runner taking over without any native handle. */
  private fullBranchEvents(sessionId: string, window: CanonicalEvent[], ingressSeq: number): CanonicalEvent[] {
    const limit = this.cfg.runtime.recentEventLimit;
    if (!(limit > 0) || window.length < limit || (window[0]?.seq ?? 0) <= 1) return window;
    return this.transcripts.readActiveBranch(sessionId, { tail: true, forContext: true, beforeUserSeq: ingressSeq, fromSeq: 0 })?.events
      ?? window;
  }

  /** The runner's native handle, if it still continues this branch. */
  private resumableHandle(sessionId: string, runnerId: string, rewriteGeneration: string, ingressSeq: number) {
    const stored = this.db.getBackendHandle(sessionId, runnerId);
    return stored?.nativeHandleId && stored.rewriteGeneration === rewriteGeneration && stored.coveredThroughSeq < ingressSeq ? stored : null;
  }

  /** Whether another runner holds a native handle on this session (so this runner would be a cross-runner handoff). */
  private hasForeignHandle(sessionId: string, runnerId: string): boolean {
    try {
      return [...this.runners.keys()].some((id) => id !== runnerId && !!this.db.getBackendHandle(sessionId, id)?.nativeHandleId);
    } catch { return false; }
  }

  private emitRouteHealth(event: RouteHealthEvent): void {
    try { this.onRouteHealthEvent?.(event); } catch (err) { console.warn("[route health callback]", err); }
  }

  /**
   * An attempt that started before a reload removed its endpoint finishes against a scope nothing routes to any more:
   * its outcome must not recreate the retired endpoint's route health or incident.
   */
  private isRetiredEndpoint(scopeKey: string): boolean {
    return scopeKey.startsWith("endpoint:") && !configuredEndpointScopes(this.cfg).has(scopeKey);
  }

  private recordRouteSuccess(scopeKey: string, target: FallbackTarget): void {
    if (this.isRetiredEndpoint(scopeKey)) return;
    let recovered = false;
    try {
      if (this.db.getRouteHealth(scopeKey)?.failureCount) {
        recovered = this.db.recordRouteSuccess(scopeKey, Date.now(), (record) => this.recoveryUsesRoute(record, scopeKey)).recovered;
      }
    } catch (err) { console.warn("[route health] could not record success", { scopeKey, error: errorMessage(err) }); }
    this.emitRouteHealth({ scopeKey, component: routeComponent(target), ok: true, target, ...(recovered && { recovered: true }) });
  }

  /** Whether a queued retry's admitted chain includes this route: only those wake early when it recovers. */
  private recoveryUsesRoute(record: TurnRecoveryRecord, scopeKey: string): boolean {
    const admission = parseTurnRecoveryAdmission(record.admission);
    if (!admission) return false;
    const primary = this.primaryTarget(admission.runner, admission.provider, admission.model, admission.model);
    return [primary, ...admission.fallbacks].some((target) => routeScopeKey(this.cfg, target) === scopeKey);
  }

  private recordRouteFailure(scopeKey: string, target: FallbackTarget, failure: TypedRunnerFailure): void {
    if (this.isRetiredEndpoint(scopeKey)) return;
    const counts = countsAgainstRouteHealth(failure);
    try {
      if (counts) {
        const { cooldownBaseSec, cooldownMaxSec } = this.cfg.runtime.failover ?? { cooldownBaseSec: 0, cooldownMaxSec: 0 };
        this.db.recordRouteFailure({ scopeKey, reason: failure.kind, now: Date.now(), retryAfterMs: failure.retryAfterMs ?? null,
          baseSec: cooldownBaseSec, maxSec: cooldownMaxSec });
      }
    } catch (err) { console.warn("[route health] could not record failure", { scopeKey, error: errorMessage(err) }); }
    // A model-level `candidate_unavailable` (404 / unknown model) says nothing about the endpoint: no incident.
    if (counts || (failure.kind === "candidate_unavailable" && !isModelUnavailable(failure))) {
      this.emitRouteHealth({ scopeKey, component: routeComponent(target), ok: false, reason: failure.message, target });
    }
  }

  private turnRetryEnabled(): boolean {
    const retry = this.cfg.runtime.turnRetry;
    return !!retry?.enabled && retry.baseDelaySec > 0;
  }

  /** Older turns of this session still waiting on a durable retry are answered by the newer human message. */
  private supersedeTurnRecoveries(sessionId: string, eventId: string): void {
    try {
      for (const record of this.db.listTurnRecoveries({ states: ["pending"], sessionId })) {
        if (record.eventId !== eventId) {
          this.db.settleTurnRecovery(record.eventId, { state: "cancelled", reason: "superseded", now: Date.now() });
        }
      }
    } catch (err) { console.warn("[turn recovery] could not supersede", { sessionId, error: errorMessage(err) }); }
  }

  /** What a durable retry replays: the same route chain and tool ceiling the turn was admitted with. */
  private recoveryAdmission(input: DispatchAcceptedTurnInput & TurnOverrides, turn: Pick<TurnRecoveryAdmission,
    "sessionId" | "sessionKey" | "conversationId" | "lane" | "principal" | "allowedToolNames" | "videoScope"> & { chain: FallbackTarget[] }): TurnRecoveryAdmission {
    const [primary, ...fallbacks] = turn.chain;
    return {
      v: 1, eligible: true, sessionId: turn.sessionId, sessionKey: turn.sessionKey, conversationId: turn.conversationId, lane: turn.lane,
      ...(input.reply?.native && { native: input.reply.native }),
      principal: turn.principal, ...(input.originPrincipal && { originPrincipal: input.originPrincipal }),
      runner: primary.runner, ...(primary.runner === "pi" && { provider: primary.provider }),
      ...(primary.model !== undefined && { model: primary.model }), fallbacks, allowedToolNames: [...turn.allowedToolNames],
      ...(turn.videoScope && { videoScope: turn.videoScope }),
      ...(input.thinkingLevel !== undefined && { thinkingLevel: input.thinkingLevel }),
      ...(input.contextStrategy !== undefined && { contextStrategy: input.contextStrategy }),
      ...(input.timeoutSec !== undefined && { timeoutSec: input.timeoutSec }),
      ...(input.policyName !== undefined && { policyName: input.policyName }),
      ...(input.maxIsOwner !== undefined && { maxIsOwner: input.maxIsOwner }),
    };
  }

  /**
   * Queue (or requeue) a durable retry for a human turn that exhausted every route on a retryable outage with no
   * effect run. Exponential `baseDelaySec → maxDelaySec`, Retry-After as a floor; `maxRetries` / `maxAgeSec` of 0
   * are unlimited. Returns the pending row, a terminal row once a replay's budget is spent, or null.
   */
  enqueueTurnRecovery(input: {
    eventId: string; sessionId: string; failure: TypedRunnerFailure; now?: number;
    /** Required for a new row; a replay's row keeps the admission it was queued with. */
    admission?: TurnRecoveryAdmission;
  }): TurnRecoveryRecord | null {
    if (!this.turnRetryEnabled() || !isRetryableTurnFailure(input.failure)) return null;
    const retry = this.cfg.runtime.turnRetry;
    const now = input.now ?? Date.now();
    const existing = this.db.getTurnRecovery(input.eventId);
    if (existing ? existing.state !== "pending" && existing.state !== "running" : !input.admission) return existing;
    const round = existing ? existing.round + 1 : 0;
    const delayMs = turnRetryDelayMs(round, retry,
      clampRetryAfterMs(input.failure.retryAfterMs, this.cfg.runtime.failover?.cooldownMaxSec ?? 0) || undefined);
    const spent = (retry.maxRetries > 0 && round >= retry.maxRetries)
      || (retry.maxAgeSec > 0 && now + delayMs - (existing?.createdAt ?? now) > retry.maxAgeSec * 1000);
    if (spent) {
      if (!existing) return null;
      this.db.settleTurnRecovery(input.eventId, { state: "exhausted", reason: retry.maxRetries > 0 && round >= retry.maxRetries ? "max_retries" : "max_age", now });
      return this.db.getTurnRecovery(input.eventId);
    }
    return this.db.scheduleTurnRecovery({ eventId: input.eventId, sessionId: input.sessionId, admission: input.admission,
      nextAt: now + delayMs, reason: input.failure.kind, now });
  }

  /** Earliest *claimable* durable retry, for the daemon's timer; null when none is. */
  nextTurnRecoveryAt(): number | null {
    return this.db.nextClaimableTurnRecoveryAt();
  }

  /**
   * Claim every due durable retry (one per session, oldest first) and replay it on its session queue.
   * `deliver` receives each recovered answer exactly once; delivery failure never re-runs inference. A returned
   * delivery plan is enqueued before the turn settles, so a crash can never drop the recovered answer.
   */
  async processDueTurnRecoveries(now = Date.now(), deliver?: TurnRecoveryDeliver): Promise<TurnRecoveryOutcome[]> {
    if (this.stopping) return [];
    return Promise.all(this.db.claimDueTurnRecovery(now).map((record) => this.replayTurnRecovery(record, deliver)));
  }

  private async replayTurnRecovery(record: TurnRecoveryRecord, deliver?: TurnRecoveryDeliver): Promise<TurnRecoveryOutcome> {
    const { eventId, sessionId } = record;
    const outcome = (status: TurnRecoveryOutcome["status"], extra: Partial<TurnRecoveryOutcome> = {}): TurnRecoveryOutcome =>
      ({ eventId, sessionId, status, recovery: this.db.getTurnRecovery(eventId), ...extra });
    const finish = (state: "settled" | "cancelled" | "exhausted", reason: string | null, extra?: Partial<TurnRecoveryOutcome>) => {
      this.db.settleTurnRecovery(eventId, { state, reason, now: Date.now() });
      return outcome(state, { ...reason && { reason }, ...extra });
    };
    const admission = parseTurnRecoveryAdmission(record.admission);
    if (!admission?.eligible) return finish("exhausted", "ineligible");
    if (!this.turnRetryEnabled()) return finish("exhausted", "retry_disabled");
    const { maxAgeSec } = this.cfg.runtime.turnRetry;
    if (maxAgeSec > 0 && Date.now() - record.createdAt > maxAgeSec * 1000) return finish("exhausted", "max_age");
    const session = this.transcripts.getSession(sessionId);
    if (!session || session.status === "archived" || session.sessionKey !== admission.sessionKey) return finish("exhausted", "session_unavailable");
    let result: RunnerTurnResult;
    try {
      const replayed = await this.enqueue(session.sessionKey, async () => {
        const ingress = this.transcripts.findActiveIngress(sessionId, "", admission.principal, eventId);
        if (ingress && this.db.hasNewerHumanClaim(sessionId, ingress.seq)) return "superseded";
        if (!ingress || !this.db.requeueIngressForRecovery(eventId)) return null;
        return this.execute({
          sessionId, sessionKey: session.sessionKey, ingressEventId: eventId, prompt: "", principal: admission.principal,
          lane: admission.lane, runner: admission.runner, model: admission.model, provider: admission.provider,
          fallbacks: admission.fallbacks, explicitPin: true, allowedToolNames: admission.allowedToolNames,
          thinkingLevel: admission.thinkingLevel, contextStrategy: admission.contextStrategy, timeoutSec: admission.timeoutSec,
          policyName: admission.policyName, originPrincipal: admission.originPrincipal, maxIsOwner: admission.maxIsOwner,
          durableRetry: true, recovery: true, videoScope: admission.videoScope,
          completion: {
            recoveryEventId: eventId,
            plan: (result) => {
              if (result.noReply || isSilentReply(result.text, admission.lane) || !result.text.trim()) return {};
              return { reply: deliver?.({ record, admission, result }) ?? undefined };
            },
          },
        }, ingress);
      });
      if (replayed === "superseded") return finish("cancelled", "superseded");
      if (!replayed) return finish("exhausted", "ingress_unavailable");
      result = replayed;
    } catch (err) {
      const state = this.db.getTurnRecovery(eventId)?.state;
      // Rescheduled (or exhausted) by execute(); interrupted by our own shutdown: boot reports it.
      if (state !== "running" || this.stopping) {
        return outcome(state === "pending" || state === "running" ? "rescheduled" : state === "settled" || state === "cancelled" ? state : "exhausted",
          { reason: errorMessage(err) });
      }
      return finish("exhausted", "replay_failed");
    }
    if (result.aborted) {
      if (this.stopping) return outcome("rescheduled", { reason: "stopping", result });
      return finish("cancelled", "aborted", { result });
    }
    return outcome("settled", { result });
  }

  /**
   * A runner that fails mid-turn may already have run host tools (e.g. Codex's post-ack idle watchdog).
   * Record those completed calls on the turn's branch so the next turn sees their effects. This does not
   * finish the turn: no assistant reply, no backend handle, and the ingress still settles as interrupted.
   */
  private persistPartialToolCalls(req: TurnCommitRequest, runnerId: string, err: unknown): void {
    const partial = err && typeof err === "object" ? (err as { partialToolCalls?: unknown }).partialToolCalls : undefined;
    if (!Array.isArray(partial) || !partial.length) return;
    const events: CanonicalEventInput[] = [];
    for (const call of partial as Partial<RunnerRecordedToolCall>[]) {
      if (!call || typeof call.toolCallId !== "string" || typeof call.toolName !== "string") continue;
      const { toolCallId, toolName } = call;
      const key = `turn:${req.runId}:partial:${toolCallId}`;
      events.push(...projectToolCall(runnerId, {
        toolCallId, toolName, args: call.args ?? {}, resultText: String(call.resultText ?? ""),
        isError: call.isError === true, durationMs: call.durationMs,
      }, { runId: req.runId, key }));
    }
    if (!events.length || !req.commitContext) return;
    try {
      // Fenced on the turn's branch generation: a rewind or edit during the turn drops them.
      this.db.journalPiStep(req, req.commitContext.rewriteGeneration, { header: undefined, entries: [], events });
    } catch (persistError) {
      console.warn("[turn failed] could not record partial tool calls", { sessionId: req.sessionId, runId: req.runId,
        error: errorMessage(persistError) });
    }
  }

  listActiveTurns(): Array<{
    sessionId: string; sessionKey: string; runId: string; runner: string; startedAt: number; lastActivityAt: number;
  }> {
    return [...this.active.values()].map(({ context, runner, startedAt, lastActivityAt }) => ({
      sessionId: context.sessionId, sessionKey: context.sessionKey, runId: context.runId,
      runner: runner.id, startedAt, lastActivityAt,
    }));
  }

  async executeTool(
    name: string, params: Record<string, unknown>, { runId, toolCallId, signal }: Parameters<OodaHostContext["executeTool"]>[2],
  ) {
    const active = this.activeByRunId.get(runId);
    if (!active || !active.allowedToolNames.includes(name)) {
      if (active) this.tools.observePolicyDenial(name, params, { ...active.context, toolCallId });
      throw new Error(`Tool ${name} is not available for run ${runId}`);
    }
    const turnSignal = active.context.signal ?? active.abort.signal;
    const runSignal = signal ? AbortSignal.any([turnSignal, signal]) : turnSignal;
    runSignal.throwIfAborted();
    active.toolCalled = true;
    const { originPrincipal } = active.context;
    return this.tools.execute(name, params, {
      ...active.context, principal: { ...active.context.principal }, toolCallId, signal: runSignal,
      ...(originPrincipal && { originPrincipal: { ...originPrincipal } }),
    });
  }

  isRunning(sessionId: string): boolean {
    return this.active.has(sessionId);
  }

  activeTurnSignal(sessionId: string): AbortSignal | undefined {
    return this.active.get(sessionId)?.context.signal;
  }

  onParkedSteer(sessionId: string, wake: (correction?: string) => boolean): () => void {
    let waiters = this.parkedSteering.get(sessionId);
    if (!waiters) this.parkedSteering.set(sessionId, waiters = new Set());
    const registered = waiters;
    registered.add(wake);
    return () => {
      registered.delete(wake);
      if (!registered.size && this.parkedSteering.get(sessionId) === registered) this.parkedSteering.delete(sessionId);
    };
  }

  /** `wakeParked: false` queues behind a parked `subagents(wait)` instead of returning it early as a parent message. */
  async steer(sessionId: string, text: string, mailbox?: MailboxSteer, canDeliver?: () => boolean,
    options?: SteerOptions & { wakeParked?: boolean }): Promise<boolean> {
    const active = this.active.get(sessionId);
    if (!active || active.context.signal?.aborted || canDeliver?.() === false) return false;
    const { runner } = active;
    if (!mailbox && options?.wakeParked !== false) {
      // Wake parallel waits, but only the first live waiter owns the correction.
      let claimed = false;
      for (const wake of [...this.parkedSteering.get(sessionId) ?? []]) {
        if (wake(claimed ? undefined : text)) claimed = true;
      }
      if (claimed) return true;
    }
    if (mailbox && runner.steerMailbox) {
      return runner.steerMailbox(sessionId, mailbox, options);
    }
    return mailbox ? mailbox.legacy((batch) => runner.steer(sessionId, batch, undefined, options))
      : runner.steer(sessionId, text, canDeliver, options);
  }

  /** Cancel the session's active turn (a durable replay in flight is cancelled, never requeued). */
  async abort(sessionId: string): Promise<boolean> {
    const active = this.active.get(sessionId);
    if (!active) return false;
    active.abort.abort();
    await active.runner.abort(sessionId);
    return true;
  }

  async dispose(): Promise<void> {
    this.stopping = true;
    await Promise.allSettled([...this.active].map(async ([id, active]) => {
      active.abort.abort(shutdownReason);
      await active.runner.abort(id);
    }));
    await Promise.allSettled(this.pending);
    await Promise.allSettled([...this.runners.values()].map((runner) => runner.dispose()));
    this.detachToolObserver();
    await new Promise<void>((resolve) => setImmediate(resolve));
    await Promise.allSettled([...this.observers.values()].map((observer) => observer.dispose?.()));
    this.observers.clear();
  }
}
