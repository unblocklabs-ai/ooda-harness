import { randomUUID } from "node:crypto";
import { isOodaRunnerError, isRecord, OodaRunnerError } from "@unblocklabs/ooda-sdk";
import type {
  CanonicalEvent, ContextStrategy, DispatchAcceptedTurnInput, FallbackTarget, IngestCommitReceipt, IngestMessageInput, ObservationSignal,
  MailboxSteer, ObservationSink, OodaHostContext, OodaRunner, Principal, RunnerRecordedToolCall, RunnerTurnResult,
  ThinkingLevel, ToolCallContext, TurnEvent, TurnLane, TypedRunnerFailure, WakeContext, WakeContribution, WakeContributor,
} from "@unblocklabs/ooda-sdk";
import type { CanonicalEventInput, StateDb, TurnCommitRequest } from "../store/db.ts";
import type { EnqueuePendingDeliveryInput, TurnRecoveryRecord } from "../store/resilience.ts";
import type { OodaTranscriptReader } from "../store/transcript-reader.ts";
import { projectToolCall } from "../store/turn-events.ts";
import { orchestratorLifecycleTools, orchestratorTools } from "../subagents/tool-names.ts";
import { childCeiling, childProfileCeiling, uniqueAuthorities } from "../subagents/tool-authority.ts";
import { loadIdentities, rawPrincipal } from "../identities.ts";
import { ToolPolicyResolver, type ToolAuthority } from "../tool-policy.ts";
import type { ActionObservation, RunToolGrant, ToolEffectFence, ToolRegistry } from "../tools/registry.ts";
import { matchesJobScope } from "../tools/scope.ts";
import { isAdminPrincipal, isSharedAudience, matchesPrincipalList } from "../config.ts";
import type { ObjectiveRecord, OodaConfig, ProfileBootstrapFile, RunnerTurnRequest, TurnRetryConfig } from "../types.ts";
import { bootstrapForLane, buildSystemPrompt, mainDelegation, readBootstrapPrompt, styleDirectives } from "./prompt.ts";
import { errorMessage } from "./errors.ts";
import {
  canFailoverToNextCandidate, classifyRunnerFailure, countsAgainstRouteHealth, fallbackTargetKey, independentRouteFailureKinds,
  isModelUnavailable, isRetryableTurnFailure, resolveFallbackChain, routeComponent, routeScopeKey, transientFailureKinds,
} from "./failover.ts";
import { clampRetryAfterMs, DEFAULT_ROUTE_PROBE_TTL_MS, routeHealthSnapshot, type RouteHealthSnapshot } from "../store/resilience.ts";
import { daemonDrainError, isDaemonDrain, isEffectBarrierTripped, markEffectBarrierTripped } from "./outage.ts";
import { KeyedQueue, trackPending } from "./queue.ts";
import { isSilentReply } from "./sentinels.ts";
import { isDuration, startTimer } from "./timer.ts";

function intersectTools(a: Iterable<string>, b: ReadonlySet<string>): Set<string> {
  return new Set([...a].filter((name) => b.has(name)));
}

type AssembledPrompt = { readonly text: string; readonly additions: readonly string[]; readonly bootstrapPaths?: readonly string[] };

export function isInternalWake(value: unknown): value is NonNullable<WakeContext["internalWake"]> {
  return value === "child_completion" || value === "orchestrator_reminder";
}

/** Frozen admission persisted with a durable retry: replays re-check live policy but can never widen this. */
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
  thinkingLevel?: ThinkingLevel;
  contextStrategy?: ContextStrategy;
  timeoutSec?: number;
  policyName?: string;
  maxIsOwner?: boolean;
  /**
   * The full effective authority frozen at admission (v0.0.22). A replay runs under the intersection of these and
   * the live policy, re-checked before every attempt; absent fields (older rows) never widen anything.
   */
  resolvedIsOwner?: boolean;
  allowUnenforcedRunners?: boolean;
  guardedToolNames?: string[];
  /** `fallbackTargetKey`s of the candidates authorized at admission; a replay never runs any other route. */
  eligibleRoutes?: string[];
  /** Route-health scope keys of the admitted chain: a recovery of any of them wakes this turn's pending retry. */
  eligibleScopes?: string[];
  /**
   * A background wake (Steward check / Ledger reminder, linked by `recoveryMeta`) tracked only for its effect fence:
   * never replayed, and nobody waits on it, so it never sends a user notice.
   */
  background?: boolean;
}

export { isEffectBarrierTripped } from "./outage.ts";

/** Fixed, channel-safe status shown while a turn moves to a backup route: no provider names or failure kinds. */
export const FALLBACK_STATUS_TEXT = "Still working on it — switching to a backup route…";

/** The earliest time a route-cooldown error (every candidate cooling or probe-busy) may be retried. */
export function routeCooldownRetryAt(error: unknown): number | undefined {
  const at = error && typeof error === "object" ? Reflect.get(error, "earliestRetryAt") : undefined;
  return typeof at === "number" && Number.isFinite(at) ? at : undefined;
}

/** Error code for a turn whose answer could not be persisted (never a provider failure, never failed over). */
export const TURN_COMMIT_FAILED = "TURN_COMMIT_FAILED";

export function parseTurnRecoveryAdmission(value: unknown): TurnRecoveryAdmission | null {
  if (!isRecord(value) || value.v !== 1 || typeof value.eligible !== "boolean" || typeof value.sessionId !== "string"
    || typeof value.sessionKey !== "string" || typeof value.conversationId !== "string" || typeof value.lane !== "string"
    || !isRecord(value.principal) || typeof value.runner !== "string" || !Array.isArray(value.fallbacks)
    || !Array.isArray(value.allowedToolNames)) return null;
  const optionalNames = (names: unknown) => names === undefined || (Array.isArray(names) && names.every((name) => typeof name === "string"));
  if ((value.resolvedIsOwner !== undefined && typeof value.resolvedIsOwner !== "boolean")
    || (value.allowUnenforcedRunners !== undefined && typeof value.allowUnenforcedRunners !== "boolean")
    || !optionalNames(value.guardedToolNames) || !optionalNames(value.eligibleRoutes) || !optionalNames(value.eligibleScopes)
    || (value.background !== undefined && typeof value.background !== "boolean")) return null;
  return value as unknown as TurnRecoveryAdmission;
}

/** `recovered`: this success reset a cooling/probing breaker (queued durable retries were made due). */
export type RouteHealthEvent = { scopeKey: string; component: string; ok: boolean; reason?: string; target: FallbackTarget; recovered?: boolean };

/** Fixed, non-retryable failure for a principal denied by a live `permissions.deny` before an attempt submission. */
const permissionsDeniedFailure: TypedRunnerFailure = {
  kind: "policy_denied", stage: "preflight", scope: "turn", retryable: false, message: "policy_denied [permissions_deny]",
};

export type TurnRecoveryOutcome = {
  eventId: string;
  sessionId: string;
  status: "settled" | "rescheduled" | "exhausted" | "cancelled" | "needs_review" | "failed";
  reason?: string;
  result?: RunnerTurnResult;
  recovery: TurnRecoveryRecord | null;
};

export type TurnRecoveryDelivery = { record: TurnRecoveryRecord; admission: TurnRecoveryAdmission; result: RunnerTurnResult };
/**
 * A recovered answer's delivery hook. Returning a delivery plan makes the engine settle the turn and enqueue that
 * plan in one transaction (`settleTurnRecoveryAndEnqueueDelivery`); returning nothing settles the turn after the
 * hook ran (legacy: the hook enqueues on its own). Must not post synchronously; the plan is the outbox row.
 */
export type TurnRecoveryDeliver = (delivery: TurnRecoveryDelivery) =>
  Promise<EnqueuePendingDeliveryInput | null | void> | EnqueuePendingDeliveryInput | null | void;

/** Exponential retry delay for the Nth retry (0-based round); `maxDelaySec = 0` is uncapped, Retry-After is a floor. */
export function turnRetryDelayMs(round: number, retry: Pick<TurnRetryConfig, "baseDelaySec" | "maxDelaySec">, retryAfterMs?: number): number {
  let ms = retry.baseDelaySec * 1000 * 2 ** Math.min(Math.max(0, round), 1023);
  if (retry.maxDelaySec > 0) ms = Math.min(ms, retry.maxDelaySec * 1000);
  if (retryAfterMs !== undefined && Number.isFinite(retryAfterMs) && retryAfterMs > ms) ms = retryAfterMs;
  return Math.min(Math.round(ms), Number.MAX_SAFE_INTEGER);
}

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

const terminalRecoveryStates = new Set(["settled", "exhausted", "cancelled"]);

type TurnOverrides = {
  provider?: string;
  systemPromptAddition?: string;
  inheritedSystemPrompt?: AssembledPrompt;
  allowedToolNames?: string[];
  deniedToolNames?: string[];
  capToolNames?: string[];
  guardToolNames?: string[];
  policyName?: string;
  toolAuthority?: ToolAuthority;
  toolConstraints?: ToolAuthority[];
  originPrincipal?: Principal;
  codemodeOverride?: RunnerTurnRequest["codemodeOverride"];
  codemodeScope?: string;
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
  /** Internal: the frozen admission of a durable retry; the replay can never exceed it. */
  recoveryAdmission?: TurnRecoveryAdmission;
  /** Background work claims this turn carries (Steward / Ledger): its effects are always durably fenced. */
  recoveryMeta?: Record<string, unknown>;
};
export type DispatchTurnInput = Omit<IngestMessageInput, "eventKey"> &
  Pick<DispatchAcceptedTurnInput, "runner" | "model" | "thinkingLevel" | "contextStrategy" | "onEvent" | "cleanUserText"> & TurnOverrides & {
  parentSessionId?: string;
  expectedSessionId?: string;
  jobId?: string;
};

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
  laneAllowsTool: (name: string) => boolean;
  jobId?: string;
  grant?: RunToolGrant;
  unScopePolicy?: () => void;
  userPrompt: string;
  toolCalled: boolean;
  recordAction: (action: ActionObservation) => void;
  systemPrompt?: AssembledPrompt;
  internalWake?: WakeContext["internalWake"];
  cleanUserText: string;
  /** Lane-gated objective tools this run's policy allows but its lane may not call (see laneGatedTools). */
  authorityOnly: string[];
};

/**
 * Objective tools gated purely by lane: `objectives` never runs in a child, `report_outcome` only runs in one.
 * Where a run's lane cannot call them they still count toward its authority, so children inherit them and
 * control checks compare like with like, but they are never presented or executable there.
 */
const laneGatedTools = new Set(["objectives", "report_outcome"]);
function laneAllowsGatedTool(name: string, lane: TurnLane): boolean {
  return name === "objectives" ? lane !== "subagent" : lane === "subagent";
}

function withAuthorityOnly(active: ActiveRun | undefined): RunToolGrant | undefined {
  const grant = active?.grant;
  if (!grant || !active.authorityOnly.length) return grant;
  return { ...grant, allowed: new Set([...grant.allowed, ...active.authorityOnly]) };
}

async function wake(contributor: WakeContributor, ctx: WakeContext): Promise<WakeContribution | null> {
  const started = performance.now();
  let outcome = "empty";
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
    outcome = "error";
    console.warn(`[wake:${contributor.id}]`, err);
    return null;
  } finally {
    stopTimeout?.();
    if (cancel) signal.removeEventListener("abort", cancel);
    process.stderr.write(JSON.stringify({ kind: "wake_contributor", ts: new Date().toISOString(), runId: ctx.runId,
      contributorId: contributor.id, internalWake: ctx.internalWake, outcome, chars, durationMs: Math.round(performance.now() - started) }) + "\n");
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
  private policy: ToolPolicyResolver;
  readonly hasCompletionSink: (principal: Principal) => boolean;
  /** Invoked after a turn's transcript committed (never for failed or aborted turns). */
  onTurnCommitted?: (sessionId: string, runId: string) => void;
  /**
   * Whether a human speaking in a conversation may control an objective there; only those objectives treat
   * the message as a check-in reply. Without it, human ingress touches no objective.
   */
  canControlObjectiveForIngress?: (ctx: ToolCallContext, objective: ObjectiveRecord) => boolean;
  /** Identifies this daemon instance for route half-open probes and turn recovery claims. */
  daemonId = `engine:${process.pid}:${randomUUID()}`;
  /**
   * Route health signal for every attempt that reached a provider/runner (success, or an outage-shaped failure).
   * Feeds zero-model health incidents and owner alerts; never carries secrets or user content.
   */
  onRouteHealthEvent?: (event: RouteHealthEvent) => void;
  /**
   * A durable turn was parked at needs_review (it may already have acted, so it is never replayed). The daemon
   * durably enqueues the fixed-text user notice and the zero-model owner alert; both are idempotent per event.
   */
  onTurnNeedsReview?: (record: TurnRecoveryRecord) => void;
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
    if (!runner) throw new Error(`No runner registered: ${id}`);
    return runner;
  }

  resolveToolPolicy(principal: Principal, lane: TurnLane, options?: { policyName?: string; jobId?: string }): RunToolGrant {
    return this.policy.resolve(principal, lane, options);
  }

  resolvePrincipalIdentity(principal: Principal): Principal {
    return this.policy.resolvePrincipalIdentity(principal);
  }

  expandToolSelectors(selectors: string[]): Set<string> {
    return this.policy.expandToolSelectors(selectors);
  }

  /** The run's authority: its executable grant plus lane-gated objective tools its policy allows. */
  getRunToolPolicy(runId: string): RunToolGrant | undefined { return withAuthorityOnly(this.activeByRunId.get(runId)); }
  getRunLegacyToolCap(runId: string): readonly string[] | undefined { return this.activeByRunId.get(runId)?.legacyToolCap; }
  getRunToolAuthority(runId: string): ToolAuthority | undefined { return this.activeByRunId.get(runId)?.authority; }
  getRunToolConstraints(runId: string): ToolAuthority[] { return this.activeByRunId.get(runId)?.constraints ?? []; }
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

  private runPrincipal(raw: Principal, authority: ToolAuthority, grant?: RunToolGrant): Principal {
    const resolved = this.resolvePrincipalIdentity(authority.principal);
    return { ...raw, ...(resolved.personId && { personId: resolved.personId }),
      ...(resolved.groups?.length && { groups: resolved.groups }),
      trustTier: (grant ? grant.isOwner : isAdminPrincipal(this.cfg, resolved)) ? "trusted_operator"
        : raw.trustTier === "internal" ? "internal" : "external_untrusted" };
  }

  private get scopedAccess(): boolean {
    return this.cfg.toolAccess !== undefined || this.cfg.identities !== undefined || this.cfg.surfaceCeilings !== undefined;
  }

  updateToolPolicy(policy: ToolPolicyResolver): void {
    this.policy = policy;
    const aborts: Array<{ abort: AbortController; reason: unknown }> = [];
    for (const active of this.activeByRunId.values()) {
      const { authority, constraints, jobId, rawPrincipal, context, userPrompt } = active;
      const current = this.resolveToolAuthority(authority, constraints, jobId);
      if (!this.scopedAccess && !current.policyName && !active.grant) continue;
      const allowed = intersectTools(current.allowed, active.grant?.allowed ?? new Set(active.allowedToolNames));
      const guarded = intersectTools([...current.guarded, ...active.grant?.guarded ?? []], allowed);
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

  captureSystemPrompt(sessionId: string): AssembledPrompt | undefined {
    return this.active.get(sessionId)?.systemPrompt;
  }

  getActiveInternalWake(sessionId: string, runId: string): ActiveRun["internalWake"] {
    const active = this.activeByRunId.get(runId);
    if (active?.context.sessionId === sessionId) return active.internalWake;
  }

  getActiveUserText(sessionId: string, runId: string): string | undefined {
    const active = this.activeByRunId.get(runId);
    if (active?.context.sessionId === sessionId) return active.cleanUserText;
  }

  latestAuthorizedUserPrompt(sessionId: string, principal: Principal, runId?: string): string | undefined {
    const active = runId ? this.activeByRunId.get(runId) : undefined;
    if (active?.context.sessionId === sessionId && !active.context.principal.isBot &&
      (active.context.lane === "user" || active.context.lane === "cli") && active.cleanUserText.trim()) return active.cleanUserText;
    return this.transcripts.readActiveBranch(sessionId, { forContext: true })?.events.findLast((event) => {
      const author = event.payload.principal as Principal | undefined;
      return event.kind === "user" && !!event.visibility.display?.trim() && !event.visibility.isSynthetic && !event.payload.internalWake && !author?.isBot &&
        !event.payload.isBot && author?.medium === principal.medium && author.accountId === principal.accountId &&
        author.workspaceId === principal.workspaceId && author.userId === principal.userId &&
        (principal.senderVerified !== true || author.senderVerified === true) &&
        !matchesPrincipalList(this.cfg.permissions.deny, this.resolvePrincipalIdentity(author));
    })?.visibility.display ?? undefined;
  }

  checkAdmission(): void {
    if (this.stopping) throw new Error("Engine is stopping");
  }

  private assertIngressAllowed(principal: Principal): void {
    if (matchesPrincipalList(this.cfg.permissions.deny, this.resolvePrincipalIdentity(principal))) {
      throw new Error("Turn denied by permissions.deny");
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
      const prompt = input.parentMailbox?.appendToPrompt(input.prompt) ?? input.prompt;
      const receipt = this.db.commitIngress({ ...input, principal, prompt, displayText: input.displayText ?? input.prompt,
        eventKey: randomUUID(),
        // Provenance: an internal send (sessions_send) is never a newer human message that supersedes a durable retry.
        ...(input.suppressHumanIngress && { provenance: "sessions_send" }) }, input.parentSessionId, this.cfg);
      const turn = { ...input, principal, prompt,
        sessionId: receipt.sessionId, ingressEventId: receipt.eventId };
      const ingress = this.transcripts.findActiveIngress(turn.sessionId, turn.prompt, turn.principal, turn.ingressEventId);
      if (!ingress) throw new Error("Committed ingress event not found on active branch");
      return this.execute(turn, ingress, input.jobId);
    });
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
    if (generation !== undefined && generation !== snapshot.rewriteGeneration) throw new Error("Session branch changed before dispatch");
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
    const scoped = input.maxIsOwner === false || this.scopedAccess || current.policyName !== undefined || input.capToolNames !== undefined ||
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
    const primaryRunnerId = input.runner ?? cfg.runtime.backend;
    const model = input.model ?? this.runners.get(primaryRunnerId)?.defaultModel;
    const duplicate = (): RunnerTurnResult => ({
      runId, sessionId, text: "", runner: primaryRunnerId, model: model ?? "", durationMs: 0, noReply: true,
    });
    if (matchesPrincipalList(cfg.permissions.deny, principal) ||
      matchesPrincipalList(cfg.permissions.deny, this.resolvePrincipalIdentity(authority.principal))) {
      if (!this.db.settleDeniedIngress(ingress.eventId)) return duplicate();
      throw new Error("Turn denied by permissions.deny");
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
    const timeoutSec = input.timeoutSec ?? cfg.runtime.timeoutSec;
    const timeoutError = new Error(`Agent turn timed out after ${timeoutSec}s`);
    let stopTimeout: (() => void) | undefined;
    let unScope: (() => void) | undefined;
    let unFence: (() => void) | undefined;
    let active: ActiveRun | undefined;
    const turn = { agentId, runId, sessionId, lane, runner: capable[0].runner.id };
    let result: RunnerTurnResult | undefined;
    let error: string | undefined;
    // Emit completed actions in start order so a tool's span precedes its children.
    const actions = new Map<string | symbol, ActionObservation | undefined>();
    const correlatedCalls = new Set<string>();
    const recordAction = (action: ActionObservation) => {
      const { toolCallId, parentToolCallId } = action;
      if (parentToolCallId !== undefined) {
        correlatedCalls.add(parentToolCallId);
        if (toolCallId !== undefined) correlatedCalls.add(toolCallId);
      }
      actions.set(toolCallId ?? Symbol(), action);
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
      if (event.type === "tool_start" && !actions.has(event.toolCallId)) actions.set(event.toolCallId, undefined);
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
      }
      try { input.onEvent?.(event); } catch (err) { console.warn("[turn callback]", err); }
    };
    // Effect fence: one logical turn, many fenced attempts. A potentially mutating host tool (or an opaque CLI
    // submission) makes the turn non-replayable; only the live attempt may run tools at all.
    let replayBlocked = false;
    let uncertainEffect = false;
    let attempt: { id: string; durable: boolean; signal: AbortSignal } | undefined;
    let attemptsStarted = 0;
    /** Attempts this execution recorded: the safety net settles their turn if anything throws past the loop. */
    const ownAttempts = new Set<string>();
    /** This execution created the turn's durable row before setup: a setup crash/drain must still settle or requeue it. */
    let ownsRecoveryRow = false;
    const fence: ToolEffectFence = {
      before: (name, ctx) => {
        const current = attempt;
        // Turn setup (before any attempt) is unfenced as before; once an attempt ends, its stragglers never run.
        if (current ? current.signal.aborted : attemptsStarted > 0) return { denied: `Tool ${name} was not run: its route attempt has ended` };
        replayBlocked = true;
        if (!current) return { token: null };
        if (!current.durable) return { token: null };
        const operationId = `tool:${current.id}:${ctx.toolCallId ?? randomUUID()}`;
        const reserved = this.db.reserveTurnEffect({ eventId: ingress.eventId, operationId, attemptId: current.id, kind: "tool",
          target: name, now: Date.now() });
        if (reserved.status !== "reserved") return { denied: `Tool ${name} was not run: effect barrier ${reserved.status}` };
        return { token: { operationId, attemptId: current.id } };
      },
      after: (token, outcome) => {
        if (outcome === "uncertain") uncertainEffect = true;
        if (!token) return;
        const { operationId, attemptId } = token as { operationId: string; attemptId: string };
        try {
          this.db.settleTurnEffect({ eventId: ingress.eventId, operationId, attemptId, state: outcome, now: Date.now() });
        } catch (err) { console.warn("[turn effect] could not settle barrier", { sessionId, error: errorMessage(err) }); }
      },
    };
    // Admission is decided (synchronously) before the ingress claim, so claiming the ingress and creating its durable
    // recovery row commit in one SQLite transaction: a crash can never leave a claimed (later `interrupted`) ingress
    // with no recovery row.
    /** The atomic claim + admission was attempted (a failure of it committed neither). */
    let claimAttempted = false;
    /** This execution owns the ingress claim (and so its settlement and turn telemetry). */
    let claimed = false;
    try {
      const completionSink = mainTurn && this.hasCompletionSink(principal);
      const laneAllowsTool = (name: string): boolean => {
        if (laneGatedTools.has(name)) return laneAllowsGatedTool(name, lane);
        if (!orchestratorLifecycleTools.has(name)) return true;
        if (!cfg.subagents.enabled) return false;
        if (lane === "subagent") return name !== orchestratorTools.resolve && !!input.allowedToolNames?.includes(name);
        if (name === orchestratorTools.spawn && principal.medium === "cli") return completionSink;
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
      const allowedToolNames = laneToolNames.filter(eligible);
      const authorityOnly = scoped
        ? availableToolNames.filter((name) => laneGatedTools.has(name) && !laneAllowsTool(name) && eligible(name)) : [];
      const allowed = new Set(allowedToolNames);
      const frozen = input.recoveryAdmission;
      const effective: RunToolGrant = { ...current, allowed, guarded: intersectTools([
        ...current.guarded, ...input.guardToolNames ?? [], ...persisted.guardToolNames ?? [], ...profile.guard ?? [],
        ...frozen?.guardedToolNames ?? [],
      ], allowed) };
      if (frozen) {
        // A replay never exceeds the authority frozen at admission (absent fields on older rows never widen).
        effective.isOwner = effective.isOwner && frozen.resolvedIsOwner === true;
        effective.allowUnenforcedRunners = effective.allowUnenforcedRunners === true && frozen.allowUnenforcedRunners === true;
      }
      const scopedNow = (live: RunToolGrant) => scoped || this.scopedAccess || live.policyName !== undefined;
      /** A config reload (live `permissions.deny`) revoked this turn's sender or authority principal. */
      const liveDenied = () => matchesPrincipalList(this.cfg.permissions.deny, this.resolvePrincipalIdentity(raw))
        || matchesPrincipalList(this.cfg.permissions.deny, this.resolvePrincipalIdentity(authority.principal));
      /** The frozen effective grant intersected with the *live* policy (a config reload can only narrow it). */
      const liveGrant = (): RunToolGrant => {
        // Legacy (unscoped) mode too: a live revocation empties the grant rather than keeping the frozen one.
        if (liveDenied()) return { ...effective, allowed: new Set(), guarded: new Set(), isOwner: false, allowUnenforcedRunners: false };
        const live = this.resolveToolAuthority(authority, constraints, jobId);
        if (!scopedNow(live)) return effective;
        const allowedNow = new Set([...effective.allowed].filter((name) => live.allowed.has(name)));
        return {
          ...effective, allowed: allowedNow, guarded: new Set(intersectTools([...effective.guarded, ...live.guarded], allowedNow)),
          isOwner: effective.isOwner && live.isOwner,
          allowUnenforcedRunners: effective.allowUnenforcedRunners === true && live.allowUnenforcedRunners === true,
        };
      };
      // Per-candidate authority: a restricted run never falls back to a runner that cannot enforce its tool list.
      let policyError: unknown;
      const eligibleRoutes = frozen?.eligibleRoutes ? new Set(frozen.eligibleRoutes) : undefined;
      const authorized = capable.filter((candidate) => {
        if (eligibleRoutes && !eligibleRoutes.has(fallbackTargetKey(candidate.target))) return false;
        try {
          this.assertToolPolicyRunner(candidate.runner.id, effective, { jobId, laneAllowsTool });
          return true;
        } catch (err) {
          policyError ??= err;
          return false;
        }
      });
      if (!authorized.length) throw policyError ?? new Error("No admitted route is available for this turn");
      const grant = scoped ? effective : undefined;
      // Durable admission is decided (and its row created) before any setup await: a crash or drain while wake
      // contributors / prompt assembly run must requeue the effect-free turn, never leave interrupted ingress
      // with no recovery row.
      const retryEligible = input.durableRetry === true && !input.images?.length && this.turnRetryEnabled() && lane === "user"
        && !internalWake && !ingress.visibility.isSynthetic && !principal.isBot && !ingress.payload.isBot
        && !session.parentSessionId && jobId === undefined && !input.suppressHumanIngress && !input.parentMailbox;
      const failoverAware = authorized.length > 1 || retryEligible || input.recovery === true;
      // A background wake carrying claims (Steward check / Ledger reminder `recoveryMeta`) is always fenced, even on a
      // single route: its recorded effects are what let boot consume (never release) the claim after a crash.
      const background = input.recoveryMeta !== undefined;
      // Every failover-aware turn is durable, including the shipped single-route default (`fallbacks: []`): its
      // turn_recovery row and effect barriers are what make a later replay safe (or refuse it).
      const durable = failoverAware || background;
      const admission: TurnRecoveryAdmission | undefined = durable ? {
        v: 1, eligible: retryEligible || input.recovery === true, sessionId, sessionKey, conversationId, lane,
        principal: storedPrincipal, ...(input.originPrincipal && { originPrincipal: input.originPrincipal }),
        runner: chain[0].runner, ...(chain[0].runner === "pi" && { provider: chain[0].provider }),
        ...(chain[0].model !== undefined && { model: chain[0].model }),
        fallbacks: chain.slice(1), allowedToolNames: [...allowedToolNames],
        ...(input.thinkingLevel !== undefined && { thinkingLevel: input.thinkingLevel }),
        ...(input.contextStrategy !== undefined && { contextStrategy: input.contextStrategy }),
        ...(input.timeoutSec !== undefined && { timeoutSec: input.timeoutSec }),
        ...(input.policyName !== undefined && { policyName: input.policyName }),
        ...(input.maxIsOwner !== undefined && { maxIsOwner: input.maxIsOwner }),
        resolvedIsOwner: effective.isOwner, allowUnenforcedRunners: effective.allowUnenforcedRunners === true,
        guardedToolNames: [...effective.guarded], eligibleRoutes: authorized.map(({ target }) => fallbackTargetKey(target)),
        eligibleScopes: [...new Set(authorized.map(({ target }) => routeScopeKey(cfg, target)))],
        ...(background && { background: true }),
      } : undefined;
      // One transaction: claim the ingress and admit its durable row together (both or neither).
      claimAttempted = true;
      const admitted = this.db.claimIngressDispatchWithRecovery(ingress.eventId, runId, durable && !input.recovery
        ? { eventId: ingress.eventId, sessionId, state: "running", admission, now: Date.now() } : undefined);
      if (!admitted.claimed) return duplicate();
      claimed = true;
      ownsRecoveryRow = admitted.recovery?.state === "running";
      // A legacy profile can narrow dispatch without opting into scoped ownership rules.
      const legacyToolCap = !scoped && allowedToolNames.length < laneToolNames.length ? allowedToolNames : undefined;
      const extraDirect = [
        ...(mainTurn && cfg.subagents.enabled ? orchestratorLifecycleTools : []),
        ...(cfg.subagents.enabled && allowed.has("subagents") ? ["subagents"] : []),
      ];
      const codemodeOverride = extraDirect.length ? {
        ...input.codemodeOverride,
        directTools: [...new Set([
          ...(input.codemodeOverride?.directTools ?? cfg.runtime.codemode.directTools ?? []),
          ...extraDirect,
        ])],
      } : input.codemodeOverride;
      stopTimeout = timeoutSec > 0 ? startTimer(timeoutSec * 1000, () => abort.abort(timeoutError)) : undefined;
      const context: ToolCallContext = {
        agentId, sessionId, sessionKey, conversationId, runId, lane, principal, workspace: cfg.agent.workspace, signal,
        ...(input.originPrincipal && { originPrincipal: { ...input.originPrincipal } }),
      };
      const cleanUserText = internalWake || ingress.visibility.isSynthetic ? ""
        : input.cleanUserText ?? ingress.visibility.display ?? (typeof ingress.payload.text === "string" ? ingress.payload.text : "");
      active = { runner: authorized[0].runner, contextStrategy, startedAt: started, lastActivityAt: started, abort, context,
        allowedToolNames, toolCalled: false, recordAction, internalWake, cleanUserText, rawPrincipal: raw, authority, constraints, jobId, laneAllowsTool,
        grant, legacyToolCap, userPrompt: cleanUserText, authorityOnly };
      if (grant) active.unScopePolicy = this.tools.scopeRunPolicy(runId, grant, principal, cleanUserText);
      this.active.set(sessionId, active);
      this.activeByRunId.set(runId, active);
      try { input.onRunStart?.(runId); } catch (err) { console.warn("[turn start callback]", err); }
      unScope = jobId ? this.tools.scopeRun(runId, jobId) : undefined;
      unFence = this.tools.scopeRunEffects(runId, fence);
      signal.throwIfAborted();
      const humanIngress = mainTurn && !principal.isBot && !internalWake && !ingress.visibility.isSynthetic
        && !input.suppressHumanIngress && !ingress.payload.isBot && ingress.payload.provenance === undefined;
      // Once per ingress event: an automatic replay never refreshes progress again or clears a newer check-in.
      if (cfg.objectives.enabled && humanIngress && !input.recovery) this.recordHumanIngress(context, started);
      // A newer human message answers for any older turn still waiting on a durable retry in this session.
      if (humanIngress && !input.recovery) this.supersedeTurnRecoveries(sessionId, ingress.eventId);
      this.observe({ kind: "turn", phase: "start", ...turn, timestampMs: started });

      const recentWindow = snapshot.events;
      // Setup runs concurrently. If one part fails, the others must not outlive the turn.
      const setupAbort = new AbortController();
      const setupSignal = AbortSignal.any([signal, setupAbort.signal]);
      const wakeContext: WakeContext = {
        agentId, sessionId, sessionKey, conversationId, runId, lane, contextStrategy,
        prompt, principal, recentEvents: recentWindow, deadlineMs: 0, signal: setupSignal,
        ingressEventId: ingress.eventId, internalWake, cleanUserText,
        allowedToolNames, originPrincipal: input.originPrincipal,
        ...(jobId !== undefined && { jobId }),
      };
      const inherited = input.inheritedSystemPrompt;
      // The sender authorizes the turn; the conversation limits what it can see.
      const bootstrapPrincipal = isSharedAudience(conversation.chatType) ? { ...principal, chatType: conversation.chatType } : principal;
      const contributorsPromise = Promise.all([...this.contributors.values()]
        .filter((item) => (!item.lanes || item.lanes.includes(lane)) && (!internalWake || item.kind !== "retrieval"))
        .map((item) => wake(item, wakeContext)));
      // Preserve the parent's exact bytes for prefix caching, even when the child's model differs.
      const basePromptPromise: Promise<Pick<AssembledPrompt, "text" | "bootstrapPaths">> = inherited
        ? Promise.resolve(inherited)
        : buildSystemPrompt(cfg, bootstrapPrincipal, undefined, lane, setupSignal, input.bootstrapFiles);
      const taskBootstrapPromise = inherited && ingressSeq === 1
        ? readBootstrapPrompt(cfg.agent.workspace, bootstrapPrincipal,
          [...bootstrapForLane(cfg, lane), ...(input.bootstrapFiles ?? [])], inherited.bootstrapPaths)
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
      const assemble = (attemptModel: string | undefined): AssembledPrompt => {
        const additions = [
          ...contributions.flatMap((item) => item?.systemPromptAdditions ?? []),
          input.systemPromptAddition,
          ...styleDirectives(cfg, attemptModel),
        ].filter((text): text is string => !!text && !inherited?.additions.includes(text));
        return {
          text: [base.text, delegate ? mainDelegation : undefined, ...additions].filter(Boolean).join("\n\n"),
          bootstrapPaths: base.bootstrapPaths, additions: [...(inherited?.additions ?? []), ...additions],
        };
      };
      const taskPrompt = [prompt, taskBootstrap ? taskBootstrap.text : undefined].filter(Boolean).join("\n\n");

      // Fenced attempts over the candidate list, sharing the outer turn deadline.
      /** A daemon drain (not a user abort) with nothing irreversible done: the turn goes back to the queue. */
      const drainRequeue = () => durable && admission?.eligible === true && isDaemonDrain(signal.reason)
        && !replayBlocked && !uncertainEffect && !(visibleOutput && input.onEvent);
      const requeueForDrain = (): TurnRecoveryRecord | null => {
        try {
          return this.db.upsertTurnRecovery({ eventId: ingress.eventId, sessionId, state: "pending", admission, nextAt: Date.now(),
            reason: "daemon_drain", now: Date.now() });
        } catch (err) {
          console.warn("[turn recovery] could not requeue drained turn", { sessionId, error: errorMessage(err) });
          return null;
        }
      };
      const remaining = [...authorized];
      const failedScopes = new Set<string>();
      let attempts = 0;
      let lastError: unknown;
      let lastFailure: TypedRunnerFailure | undefined;
      let lastScope: string | undefined;
      let lastTarget: FallbackTarget | undefined;
      let deferredCommit: (() => void) | undefined;
      let commitFailure: { error: Error; attemptId: string; opaque: boolean } | undefined;
      for (;;) {
        if (signal.aborted) break;
        // Live authority, immediately before every submission (intra-turn failover and durable replay alike):
        // a reload that denies the principal (`permissions.deny`) stops the turn before any backup runner sees it,
        // and one that revoked opaque-runner permission blocks fallback to an unenforced CLI at once.
        if (liveDenied()) {
          lastError = new Error("Turn denied by permissions.deny");
          lastFailure = permissionsDeniedFailure;
          break;
        }
        const grantNow = liveGrant();
        for (const candidate of [...remaining]) {
          try { this.assertToolPolicyRunner(candidate.runner.id, grantNow, { jobId, laneAllowsTool }); }
          catch (err) {
            remaining.splice(remaining.indexOf(candidate), 1);
            policyError ??= err;
          }
        }
        if (!remaining.length) {
          if (attempts === 0) lastError = policyError ?? new Error("No route candidate was available for this turn");
          break;
        }
        const picked = this.pickRouteCandidate(remaining, failedScopes);
        if (!picked) {
          // Every remaining route is cooling down or probe-busy: never bypass the breaker. Before any attempt this
          // is a retryable outage carrying the earliest eligible time, so a durable retry waits exactly that long.
          if (attempts === 0) {
            lastError = this.routeCoolingError(remaining.map(({ target }) => routeScopeKey(cfg, target)));
            lastFailure = classifyRunnerFailure(lastError);
          }
          break;
        }
        const { candidate, scopeKey, observed } = picked;
        let probeToken = picked.probeToken;
        const runner = candidate.runner;
        const { target } = candidate;
        if (lastFailure && lastScope !== undefined
          && !canFailoverToNextCandidate(lastFailure, lastScope, scopeKey, { current: lastTarget, next: target })) {
          if (probeToken) this.releaseProbe(scopeKey, probeToken);
          break;
        }
        const attemptModel = target.model ?? runner.defaultModel;
        const attemptProvider = target.runner === "pi" ? target.provider : input.provider ?? cfg.runtime.provider;
        const attemptId = randomUUID();
        const attemptAbort = new AbortController();
        const attemptSignal = AbortSignal.any([signal, attemptAbort.signal]);
        const attemptState = { id: attemptId, durable, signal: attemptSignal };
        const attemptStartedAt = Date.now();
        const { commitsOwnTranscript, detectsSilentReply } = runner.capabilities;
        // An opaque CLI may run native tools the harness never sees: its submission is itself an effect barrier.
        const opaque = runner.capabilities.enforcesHarnessToolList === false;
        const opaqueOperation = `opaque:${attemptId}`;
        attempts++;
        let routeSettled = false;
        let attemptRecorded = false;
        let opaqueReserved = false;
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
          if (durable) {
            this.db.recordTurnAttempt({ eventId: ingress.eventId, sessionId, runner: runner.id,
              provider: target.runner === "pi" ? target.provider : null, model: attemptModel ?? null, routeKey: scopeKey, runId, attemptId,
              admission, now: attemptStartedAt });
            attemptRecorded = true;
            ownAttempts.add(attemptId);
          }
          attempt = attemptState;
          attemptsStarted++;
          active.runner = runner;
          active.toolCalled = false;
          outputStarted = visibleOutput = afterTool = false;
          terminalText = "";
          const systemPrompt = assemble(attemptModel);
          active.systemPrompt = systemPrompt;
          const attemptPublish = (event: TurnEvent) => { if (attempt === attemptState) publish(event); };
          if (opaque && durable) {
            const reserved = this.db.reserveTurnEffect({ eventId: ingress.eventId, operationId: opaqueOperation, attemptId,
              kind: "opaque_submit", target: runner.id, now: Date.now() });
            if (reserved.status !== "reserved") throw new Error(`Opaque submission barrier ${reserved.status}`);
            opaqueReserved = true;
          }
          const branch = attempts === 1 ? session : this.transcripts.getSession(sessionId);
          if (!branch || branch.rewriteGeneration !== snapshot.rewriteGeneration) throw new Error("Session branch changed before dispatch");
          const stored = contextStrategy === "append" && runner.capabilities.supportsNativeResume
            ? this.db.getBackendHandle(sessionId, runner.id) : null;
          const handle = stored?.nativeHandleId && stored.rewriteGeneration === snapshot.rewriteGeneration
            && stored.coveredThroughSeq < ingressSeq ? stored : null;
          // Cross-runner handoff: a resumed handle must see every uncovered message, and a runner with no handle
          // taking over from another (e.g. the first Pi→CLI failover) the full branch, not just the recent window.
          const handoff = contextStrategy === "append" && (attempts > 1 || this.hasForeignHandle(sessionId, runner.id));
          const recentEvents = handle ? this.uncoveredEvents(sessionId, recentWindow, handle.coveredThroughSeq, ingressSeq)
            : handoff ? this.fullBranchEvents(sessionId, recentWindow, ingressSeq) : recentWindow;
          const req: TurnCommitRequest = {
            agentId, sessionId, sessionKey, conversationId, runId, lane, contextStrategy,
            prompt: input.parentMailbox?.appendToPrompt(taskPrompt) ?? taskPrompt,
            parentMailbox: input.parentMailbox, images: input.images, principal: { ...active.context.principal },
            ...(internalWake && { internalWake }),
            ...(input.originPrincipal && { originPrincipal: { ...input.originPrincipal } }),
            provider: attemptProvider, model: attemptModel, thinkingLevel: input.thinkingLevel ?? cfg.runtime.thinkingLevel,
            autoApproveRunnerPrompts: cfg.permissions.autoApproveRunnerPrompts, idleTimeoutSec: cfg.runtime.claudeCli.idleTimeoutSec,
            systemPrompt: systemPrompt.text, wakeContextBlocks: contributions.flatMap((item) => item?.contextBlocks ?? []),
            recentEvents, nativeHandleId: handle?.nativeHandleId, coveredThroughSeq: handle?.coveredThroughSeq,
            allowedToolNames: [...active.grant?.allowed ?? allowedToolNames], codemodeOverride, codemodeScope: input.codemodeScope,
            signal: attemptSignal, onEvent: attemptPublish,
            ...(failoverAware && { deferTerminalCommit: true }),
          };
          const commit = (request: RunnerTurnRequest): TurnCommitRequest => ({
            ...request,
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
          invoked = true;
          try {
            attemptResult = await runRunner(req);
          } catch (err) {
            const missing = (err as { code?: unknown } | null)?.code === "MISSING_NATIVE_HANDLE";
            if (!req.nativeHandleId || !missing || active.toolCalled || outputStarted || signal.aborted) throw err;
            this.db.clearBackendHandle(sessionId, runner.id);
            // A second submission: re-check live authority exactly as before any attempt, so a `permissions.deny`
            // (or a tool-policy reload that bars this runner) landing while the resume was in flight blocks it too.
            const blocked = liveDenied() ? Object.assign(new OodaRunnerError(permissionsDeniedFailure),
              { message: "Turn denied by permissions.deny" }) : this.liveRunnerPolicyError(runner.id, liveGrant(), jobId, laneAllowsTool);
            if (blocked) throw blocked;
            const fresh = { ...req, nativeHandleId: undefined, coveredThroughSeq: undefined,
              recentEvents: handoff ? this.fullBranchEvents(sessionId, recentWindow, ingressSeq) : recentWindow };
            commitRequest = commit(fresh);
            attemptResult = await runRunner(fresh);
          }
          if (attemptResult.runner !== runner.id) throw new Error(`Runner returned a different id: ${attemptResult.runner}`);
          if (signal.aborted && !attemptResult.aborted) attemptResult = { ...attemptResult, aborted: true };
          // A runner may report its own outage as an aborted result (e.g. a CLI idle timeout). Before submission
          // nothing can have run: promote it to a typed failure, whether or not another candidate remains, so the
          // same failover / durable-retry policy applies to the last candidate too.
          const returned = attemptResult.aborted && !signal.aborted ? reportedFailure(attemptResult) : undefined;
          if (returned && !commitsOwnTranscript && !attemptResult.toolCalls?.length
            && (returned.stage === "preflight" || returned.stage === "connect")) {
            throw new OodaRunnerError(returned);
          }
          if (!attemptResult.aborted) {
            routeSettled = true;
            this.recordRouteSuccess(scopeKey, target, probeToken, attemptStartedAt, observed);
            probeToken = undefined;
          }
          next = "commit";
        } catch (err) {
          lastError = err;
          if (!invoked) {
            // Our own setup failed (bookkeeping, prompt assembly, branch fence): never a provider failure, never
            // failed over. The attempt row and its opaque barrier are settled so nothing is left `running`.
            lastFailure = classifyRunnerFailure(err, { stage: "preflight", runner: runner.id });
            if (opaqueReserved) this.settleEffectQuietly(ingress.eventId, opaqueOperation, attemptId, "failed");
            if (attemptRecorded) this.finishAttemptQuietly(attemptId, { status: "failed", stage: "preflight", reason: "setup_failed" });
            next = "stop";
          } else {
            const failure = signal.aborted && !isOodaRunnerError(err)
              ? { kind: "aborted", stage: "stream", scope: "turn", retryable: false, message: "aborted" } satisfies TypedRunnerFailure
              // Post-invocation: an explicit post-submit stage, so a generic ENOENT never reads as "never submitted"
              // (only the adapter that observed a failed spawn may assert preflight, with a typed error).
              : classifyRunnerFailure(err, { stage: "stream", runner: runner.id });
            if (opaque) {
              // Before submission nothing can have run natively; after it, the outcome is unknowable.
              const submitted = failure.stage !== "preflight" && failure.stage !== "connect";
              if (submitted) {
                replayBlocked = uncertainEffect = true;
                // The CLI's native session now holds a partial turn; never resume it on failover or retry.
                if (failoverAware) this.db.clearBackendHandle(sessionId, runner.id);
              }
              if (opaqueReserved) this.settleEffectQuietly(ingress.eventId, opaqueOperation, attemptId, submitted ? "uncertain" : "failed");
            }
            if (!signal.aborted) {
              routeSettled = true;
              this.recordRouteFailure(scopeKey, target, failure, probeToken);
              probeToken = undefined;
            }
            if (durable) {
              this.finishAttemptQuietly(attemptId, { status: signal.aborted ? "interrupted" : "failed", failure });
            }
            lastFailure = failure;
            lastScope = scopeKey;
            lastTarget = target;
            failedScopes.add(scopeKey);
            deferredCommit = (err as { deferredCommit?: () => void } | null)?.deferredCommit;
            console.warn("[turn attempt failed]", { sessionId, runId, attempt: attempts, runner: runner.id, failure: failure.message });
            // Never replay after a potentially mutating effect, and never show a second answer to a live stream.
            const failover = !signal.aborted && !replayBlocked && !(visibleOutput && input.onEvent)
              && (transientFailureKinds.has(failure.kind) || independentRouteFailureKinds.has(failure.kind));
            next = failover ? "failover" : "stop";
          }
        } finally {
          attempt = undefined;
          // A committing attempt keeps its signal live until the commit: finishTurn reads it as "was this aborted".
          if (next !== "commit") attemptAbort.abort();
          if (probeToken && !routeSettled) this.releaseProbe(scopeKey, probeToken);
        }
        if (next === "failover") continue;
        if (next === "stop" || !attemptResult || !commitRequest) { attemptAbort.abort(); break; }

        // Commit phase, outside the route catch: a persistence failure is never a provider failure, and the turn
        // has no result (and fires no commit callback) until its transcript is durably committed.
        let final: RunnerTurnResult = attemptResult;
        const terminal = terminalText.trim() && final.text.trimEnd().endsWith(terminalText.trim()) ? terminalText : final.text;
        if (!detectsSilentReply && isSilentReply(terminal, lane)) final = { ...final, noReply: true };
        // An opaque runner that returned aborted after submission (a post-submit idle timeout, a user abort) may
        // have run native tools: the barrier holds, exactly as if it had thrown.
        if (opaque && final.aborted) replayBlocked = uncertainEffect = true;
        if (!commitsOwnTranscript) {
          try {
            // An interrupted runner may return the old handle without ever sending this prompt.
            this.db.finishTurn(commitRequest, final.aborted && !outputStarted && !active.toolCalled
              ? { ...final, nativeHandleId: null } : final);
          } catch (cause) {
            const error = Object.assign(new Error(`Turn answer could not be committed: ${errorMessage(cause)}`, { cause }),
              { code: TURN_COMMIT_FAILED });
            commitFailure = { error, attemptId, opaque: opaqueReserved };
            break;
          } finally {
            attemptAbort.abort(); // Its stragglers never run once the attempt is committed (or failed to commit).
          }
        }
        attemptAbort.abort();
        result = final;
        if (opaqueReserved) {
          this.db.settleTurnEffect({ eventId: ingress.eventId, operationId: opaqueOperation, attemptId,
            state: final.aborted ? "uncertain" : "confirmed", now: Date.now() });
        }
        if (durable) {
          this.db.finishTurnAttempt(attemptId, { status: final.aborted ? "interrupted" : "succeeded", now: Date.now() });
          if (final.aborted && drainRequeue()) {
            requeueForDrain();
          } else if (final.aborted && (uncertainEffect
            // A drain is not the user's cancel: past the full effect barrier (any non-failed effect, confirmed included)
            // nobody chose to stop the turn, so it is held for review (user + owner notices), never silently cancelled.
            || (isDaemonDrain(signal.reason) && (replayBlocked || this.db.hasTurnMutationBarrier(ingress.eventId))))) {
            if (this.db.settleTurnRecovery(ingress.eventId, { state: "needs_review", attemptId, now: Date.now(), reason: "effect_barrier" })) {
              this.notifyNeedsReview(ingress.eventId);
            }
          } else if (final.aborted || !input.recovery) {
            this.db.settleTurnRecovery(ingress.eventId, { state: final.aborted ? "cancelled" : "settled", attemptId, now: Date.now(),
              reason: final.aborted ? "aborted" : null });
          }
          // A recovered (replayed) answer stays `running` until replayTurnRecovery settles it together with its delivery.
        }
        if (final.aborted && (replayBlocked || uncertainEffect)) markEffectBarrierTripped(result);
        break;
      }
      if (commitFailure) {
        // The model answered but its transcript could not be persisted: settle the turn, never retry inference.
        const { error, attemptId, opaque: opaqueCommit } = commitFailure;
        if (opaqueCommit) { this.settleEffectQuietly(ingress.eventId, `opaque:${attemptId}`, attemptId, "uncertain"); replayBlocked = true; }
        if (durable) {
          this.finishAttemptQuietly(attemptId, { status: "failed", stage: "commit", reason: "commit_failed" });
          this.settleRecoveryQuietly(ingress.eventId, { state: replayBlocked || uncertainEffect ? "needs_review" : "exhausted",
            reason: "commit_failed", now: Date.now() });
        }
        throw error;
      }
      if (result === undefined) {
        // Every eligible route failed (or none could run): one durable retry, or the last failure stands.
        const failure = lastFailure;
        const drained = drainRequeue();
        const recovery = drained ? requeueForDrain()
          : admission?.eligible && failure && !replayBlocked && !signal.aborted && isRetryableTurnFailure(failure)
            && !(visibleOutput && input.onEvent)
            ? this.enqueueTurnRecovery({ eventId: ingress.eventId, sessionId, admission, failure,
              earliestRetryAt: routeCooldownRetryAt(lastError) })
            : null;
        if (recovery?.state !== "pending") {
          try { deferredCommit?.(); } catch (err) { console.warn("[turn failed] could not commit failed attempt", { sessionId, error: errorMessage(err) }); }
          if (durable || input.recovery) {
            this.settleRecoveryQuietly(ingress.eventId, { now: Date.now(),
              reason: failure?.kind ?? (signal.aborted ? "aborted" : "no_route"),
              state: replayBlocked || uncertainEffect ? "needs_review" : signal.aborted ? "cancelled" : "exhausted" });
          }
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
        if (!actions.get(toolCallId)) recordAction({
          ...runnerAction(active, toolName), toolCallId, isError, durationMs, timestampMs: Date.now(),
        });
      }
      this.observe({
        kind: "model", agentId, runId, sessionId, runner: runner.id, model: result.model,
        inputTokens: result.usage?.inputTokens, outputTokens: result.usage?.outputTokens,
        cacheReadTokens: result.usage?.cacheReadTokens, cacheWriteTokens: result.usage?.cacheWriteTokens,
        cacheReadIncludedInInput: result.usage?.cacheReadIncludedInInput,
        durationMs: result.durationMs, timestampMs: Date.now(),
      });
      if (input.timeoutSec !== undefined && signal.reason === timeoutError) throw timeoutError;
      return result;
    } catch (err) {
      error = errorMessage(err);
      console.error("[turn failed]", { sessionId, runId, runner: active?.runner.id ?? turn.runner, error });
      // Admission threw before the claim was attempted: claim the ingress now (no durable row; nothing ran) so it
      // settles as interrupted like any setup failure. A failed atomic claim + admission committed neither: the
      // ingress stays queued and this execution owns nothing to settle.
      if (!claimed && !claimAttempted) {
        try { claimed = this.db.claimIngressDispatch(ingress.eventId, runId); }
        catch (claimError) { console.warn("[turn failed] could not claim ingress", { sessionId, error: errorMessage(claimError) }); }
      }
      if (!claimed) throw err;
      // Safety net: whatever threw, a turn this execution started is never left `running` (it would block the
      // session's retry queue forever). The attempt loop normally settles it; this only catches the unexpected.
      if (ownAttempts.size || ownsRecoveryRow) {
        const requeued = this.settleLeakedRecovery(ingress.eventId, ownAttempts, replayBlocked || uncertainEffect, signal, ownsRecoveryRow);
        if (requeued && err && typeof err === "object" && !turnRecoveryFromError(err)) {
          try { Object.defineProperty(err, "turnRecovery", { value: requeued, configurable: true }); } catch { /* frozen */ }
        }
      }
      if (replayBlocked || uncertainEffect) markEffectBarrierTripped(err);
      throw err;
    } finally {
      // An unclaimed ingress (a duplicate dispatch, or a failed atomic claim) was never this execution's turn.
      if (claimed) {
        stopTimeout?.();
        unScope?.();
        unFence?.();
        active?.unScopePolicy?.();
        this.active.delete(sessionId);
        this.activeByRunId.delete(runId);
        if (error !== undefined || result?.aborted) this.db.settleIngressDispatch(ingress.eventId, "interrupted");
        for (const action of actions.values()) {
          if (!action) continue;
          const { toolCallId, ...uncorrelated } = action;
          this.observe(toolCallId !== undefined && correlatedCalls.has(toolCallId) ? action : uncorrelated);
        }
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
    return { runner: runnerId as "claude-cli" | "codex-cli", ...(explicitModel ? { model: explicitModel } : {}) };
  }

  /** Half-open probes older than this can never settle and are reclaimed on lookup. */
  private probeTtlMs(): number {
    const timeoutSec = this.cfg.runtime.timeoutSec;
    // A probe lasts one attempt, which the turn deadline bounds; leave a margin for commit and settle.
    return timeoutSec > 0 ? Math.max(DEFAULT_ROUTE_PROBE_TTL_MS, timeoutSec * 1000 + 60_000) : DEFAULT_ROUTE_PROBE_TTL_MS;
  }

  /**
   * Next candidate to attempt. Healthy routes and routes whose cooldown expired (with a freshly acquired half-open
   * probe, or a stale probe taken over) come first, preferring scopes that have not failed this turn. Cooling or
   * probe-busy routes are never attempted: undefined means every remaining route must wait.
   */
  private pickRouteCandidate<T extends { target: FallbackTarget }>(remaining: T[], failedScopes: ReadonlySet<string>):
    { candidate: T; scopeKey: string; probeToken?: string; observed: RouteHealthSnapshot } | undefined {
    if (!remaining.length) return undefined;
    const now = Date.now();
    const ttl = this.probeTtlMs();
    const assessed = remaining.map((candidate) => {
      const scopeKey = routeScopeKey(this.cfg, candidate.target);
      const health = this.db.getRouteHealth(scopeKey);
      const stale = !!health && health.probeToken !== null && ttl > 0
        && (health.probeStartedAt === null || health.probeStartedAt + ttl <= now);
      const state = !health || health.failureCount === 0 ? "healthy"
        : health.notBefore !== null && health.notBefore > now ? "cooling" : health.probeToken !== null && !stale ? "busy" : "probe";
      // The breaker fence observed before the attempt: a later (even same-millisecond) failure moves it.
      return { candidate, scopeKey, state, observed: routeHealthSnapshot(health) };
    });
    const take = (entry: (typeof assessed)[number], probeToken?: string) => {
      remaining.splice(remaining.indexOf(entry.candidate), 1);
      return { candidate: entry.candidate, scopeKey: entry.scopeKey, observed: entry.observed, ...(probeToken && { probeToken }) };
    };
    const ready = assessed.filter(({ state }) => state === "healthy" || state === "probe");
    for (const entry of [...ready.filter(({ scopeKey }) => !failedScopes.has(scopeKey)), ...ready.filter(({ scopeKey }) => failedScopes.has(scopeKey))]) {
      if (entry.state === "healthy") return take(entry);
      const probe = this.db.tryAcquireRouteProbe(entry.scopeKey, this.daemonId, now, ttl);
      if (probe.status === "acquired") return take(entry, probe.probeToken);
      if (probe.status === "healthy") return take(entry);
    }
    return undefined;
  }

  /** A retryable outage for a turn whose every route is cooling down or probe-busy, carrying `earliestRetryAt`. */
  private routeCoolingError(scopeKeys: readonly string[]): OodaRunnerError {
    const now = Date.now();
    let earliest: number | null = null;
    let kind: TypedRunnerFailure["kind"] = "overload";
    try {
      // A live half-open probe settles in about one attempt: re-check after one retry step, not the probe's TTL.
      const baseDelaySec = this.cfg.runtime.turnRetry?.baseDelaySec ?? 0;
      earliest = this.db.earliestRouteRetryAt(scopeKeys, now, this.probeTtlMs(), baseDelaySec > 0 ? baseDelaySec * 1000 : undefined);
      const reason = scopeKeys.map((scopeKey) => this.db.getRouteHealth(scopeKey)?.reason)
        .find((value): value is TypedRunnerFailure["kind"] => !!value && transientFailureKinds.has(value as TypedRunnerFailure["kind"]));
      if (reason) kind = reason;
    } catch (err) { console.warn("[route health] could not read cooldowns", { error: errorMessage(err) }); }
    const error = new OodaRunnerError({
      kind, stage: "preflight", scope: "endpoint", retryable: true, code: "route_cooling", message: `${kind} [route_cooling]`,
      ...(earliest !== null && { retryAfterMs: Math.max(0, earliest - now) }),
    });
    error.message = "Every route for this turn is cooling down";
    if (earliest !== null) Object.defineProperty(error, "earliestRetryAt", { value: earliest, enumerable: true, configurable: true });
    return error;
  }

  /** A typed, non-retryable `policy_denied` when the live grant no longer admits `runnerId`; never a route failure. */
  private liveRunnerPolicyError(runnerId: string, grant: RunToolGrant, jobId: string | undefined,
    laneAllowsTool: (name: string) => boolean): OodaRunnerError | undefined {
    try {
      this.assertToolPolicyRunner(runnerId, grant, { jobId, laneAllowsTool });
      return undefined;
    } catch (err) {
      const error = new OodaRunnerError({ kind: "policy_denied", stage: "preflight", scope: "turn", retryable: false,
        message: "policy_denied [tool_policy]" });
      error.message = errorMessage(err);
      return error;
    }
  }

  private releaseProbe(scopeKey: string, probeToken: string): void {
    try { this.db.releaseRouteProbe(scopeKey, probeToken); }
    catch (err) { console.warn("[route health] could not release probe", { scopeKey, error: errorMessage(err) }); }
  }

  private settleEffectQuietly(eventId: string, operationId: string, attemptId: string, state: "confirmed" | "uncertain" | "failed"): void {
    try { this.db.settleTurnEffect({ eventId, operationId, attemptId, state, now: Date.now() }); }
    catch (err) { console.warn("[turn effect] could not settle barrier", { eventId, error: errorMessage(err) }); }
  }

  private finishAttemptQuietly(attemptId: string, input: Omit<Parameters<StateDb["finishTurnAttempt"]>[1], "now">): void {
    try { this.db.finishTurnAttempt(attemptId, { ...input, now: Date.now() }); }
    catch (err) { console.warn("[turn attempt] could not finish", { attemptId, error: errorMessage(err) }); }
  }

  private settleRecoveryQuietly(eventId: string, input: Parameters<StateDb["settleTurnRecovery"]>[1]): void {
    try {
      if (this.db.settleTurnRecovery(eventId, input) && input.state === "needs_review") this.notifyNeedsReview(eventId);
    } catch (err) { console.warn("[turn recovery] could not settle", { eventId, error: errorMessage(err) }); }
  }

  /** Tell the daemon a turn was just parked at needs_review (user notice + owner alert, both idempotent). */
  private notifyNeedsReview(eventId: string): void {
    try {
      const record = this.db.getTurnRecovery(eventId);
      if (record?.state === "needs_review") this.onTurnNeedsReview?.(record);
    } catch (err) { console.warn("[turn recovery] needs_review callback failed", { eventId, error: errorMessage(err) }); }
  }

  /**
   * Never leave a turn this execution owns `running`: requeue a safe drain (returning the pending row), otherwise
   * settle it. `ownsRow`: this execution created the row before setup, so it owns it even with no attempt yet.
   */
  private settleLeakedRecovery(eventId: string, ownAttempts: ReadonlySet<string>, barrier: boolean, signal: AbortSignal,
    ownsRow = false): TurnRecoveryRecord | null {
    try {
      const record = this.db.getTurnRecovery(eventId);
      if (record?.state !== "running") return null;
      if (record.activeAttemptId ? !ownAttempts.has(record.activeAttemptId) : !ownsRow) return null;
      for (const attemptId of ownAttempts) this.finishAttemptQuietly(attemptId, { status: "failed", reason: "turn_failed" });
      const mutated = barrier || this.db.hasTurnMutationBarrier(eventId);
      if (!mutated && isDaemonDrain(signal.reason) && parseTurnRecoveryAdmission(record.admission)?.eligible) {
        return this.db.upsertTurnRecovery({ eventId, sessionId: record.sessionId, state: "pending", nextAt: Date.now(), reason: "daemon_drain",
          now: Date.now() });
      }
      const state = mutated ? "needs_review" : signal.aborted ? "cancelled" : "exhausted";
      if (this.db.settleTurnRecovery(eventId, { now: Date.now(), reason: "turn_failed", state }) && state === "needs_review") {
        this.notifyNeedsReview(eventId);
      }
    } catch (err) { console.warn("[turn recovery] could not settle leaked turn", { eventId, error: errorMessage(err) }); }
    return null;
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

  /** Whether another runner holds a native handle on this session (so this runner would be a cross-runner handoff). */
  private hasForeignHandle(sessionId: string, runnerId: string): boolean {
    try {
      return [...this.runners.keys()].some((id) => id !== runnerId && !!this.db.getBackendHandle(sessionId, id)?.nativeHandleId);
    } catch { return false; }
  }

  private emitRouteHealth(event: RouteHealthEvent): void {
    try { this.onRouteHealthEvent?.(event); } catch (err) { console.warn("[route health callback]", err); }
  }

  private recordRouteSuccess(scopeKey: string, target: FallbackTarget, probeToken: string | undefined, attemptStartedAt: number,
    observed?: RouteHealthSnapshot): void {
    let accepted = true;
    let recovered = false;
    try {
      const health = this.db.getRouteHealth(scopeKey);
      // Fenced by probe token, attempt start, and the observed breaker generation: never clears another session's
      // probe or a later (even same-millisecond) failure.
      if (probeToken || (health && health.failureCount > 0)) {
        const outcome = this.db.recordRouteSuccess(scopeKey, Date.now(), { probeToken, attemptStartedAt, observed, probeTtlMs: this.probeTtlMs() });
        ({ accepted, recovered } = outcome);
      }
    } catch (err) {
      accepted = false;
      console.warn("[route health] could not record success", { scopeKey, error: errorMessage(err) });
    }
    // A stale success the breaker rejected is not a recovery signal: it must never close an incident.
    if (accepted) this.emitRouteHealth({ scopeKey, component: routeComponent(target), ok: true, target, ...(recovered && { recovered: true }) });
  }

  private recordRouteFailure(scopeKey: string, target: FallbackTarget, failure: TypedRunnerFailure, probeToken?: string): void {
    const counts = countsAgainstRouteHealth(failure);
    try {
      if (counts) {
        const { cooldownBaseSec, cooldownMaxSec } = this.cfg.runtime.failover ?? { cooldownBaseSec: 0, cooldownMaxSec: 0 };
        this.db.recordRouteFailure({ scopeKey, reason: failure.kind, now: Date.now(), retryAfterMs: failure.retryAfterMs ?? null,
          baseSec: cooldownBaseSec, maxSec: cooldownMaxSec, probeToken: probeToken ?? null, probeTtlMs: this.probeTtlMs() });
      } else if (probeToken) this.db.releaseRouteProbe(scopeKey, probeToken);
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

  private hasNewerHumanIngress(sessionId: string, seq: number): boolean {
    return this.transcripts.readActiveBranch(sessionId, { fromSeq: seq + 1, forContext: true })?.events.some((event) =>
      event.kind === "user" && !event.visibility.isSynthetic && !isInternalWake(event.payload.internalWake) && event.payload.isBot !== true
      // Internal sends (sessions_send) carry provenance: they are never a newer human message.
      && event.payload.provenance === undefined && (event.payload.principal as Principal | undefined)?.isBot !== true
    ) ?? false;
  }

  /**
   * Persist (or reschedule) a durable retry for a real human turn that exhausted every eligible route on a
   * retryable outage. Exponential `baseDelaySec → maxDelaySec`; `maxRetries` / `maxAgeSec` of 0 are unlimited.
   * Returns the pending row, a terminal row once the budget is spent, or null when retry does not apply.
   */
  enqueueTurnRecovery(input: {
    eventId: string; sessionId: string; admission: TurnRecoveryAdmission; failure: TypedRunnerFailure; now?: number;
    /** Every route was cooling down: retry exactly when the first becomes eligible (never earlier). */
    earliestRetryAt?: number;
  }): TurnRecoveryRecord | null {
    if (!this.turnRetryEnabled() || !input.admission.eligible || !isRetryableTurnFailure(input.failure)) return null;
    const retry = this.cfg.runtime.turnRetry;
    const now = input.now ?? Date.now();
    const existing = this.db.getTurnRecovery(input.eventId);
    if (existing && terminalRecoveryStates.has(existing.state)) return existing;
    const exhaust = (reason: string) => {
      if (!existing) {
        this.db.upsertTurnRecovery({ eventId: input.eventId, sessionId: input.sessionId, state: "running", admission: input.admission,
          reason, now });
      }
      this.db.settleTurnRecovery(input.eventId, { state: "exhausted", reason, now });
      return this.db.getTurnRecovery(input.eventId);
    };
    const round = existing?.round ?? 0;
    if (retry.maxRetries > 0 && round >= retry.maxRetries) return exhaust("max_retries");
    // Never wait on an unbounded Retry-After: it is clamped like the route breaker's (cooldownMaxSec > 0).
    const retryAfterMs = clampRetryAfterMs(input.failure.retryAfterMs, this.cfg.runtime.failover?.cooldownMaxSec ?? 0) || undefined;
    const delayMs = input.earliestRetryAt !== undefined ? Math.max(0, input.earliestRetryAt - now)
      : turnRetryDelayMs(round, retry, retryAfterMs);
    if (retry.maxAgeSec > 0 && now + delayMs - (existing?.createdAt ?? now) > retry.maxAgeSec * 1000) return exhaust("max_age");
    // Waiting behind a cooling or probe-busy route ran no attempt: it is not a retry round (maxAgeSec and the probe TTL
    // still bound the wait), so polling a live probe can never exhaust `maxRetries`.
    return this.db.upsertTurnRecovery({ eventId: input.eventId, sessionId: input.sessionId, state: "pending", admission: input.admission,
      nextAt: now + delayMs, reason: input.failure.kind, incrementRound: input.earliestRetryAt === undefined, now });
  }

  /** Durable retries waiting for their next attempt. */
  get pendingTurnRecoveryCount(): number {
    return this.db.countTurnRecoveries(["pending"]);
  }

  /**
   * Earliest *claimable* durable retry, for the daemon's timer; null when none is. Sessions blocked by a running
   * row are skipped (their settle re-arms the timer), so the timer never spins at 0 ms.
   */
  nextTurnRecoveryAt(): number | null {
    return this.db.nextClaimableTurnRecoveryAt();
  }

  /**
   * Claim every due durable retry (one per session, oldest first) and replay it on its session queue under its
   * frozen admission. `deliver` receives each recovered answer exactly once; delivery failure never re-runs
   * inference. When `deliver` returns a delivery plan, the turn settles and the plan is enqueued atomically.
   */
  async processDueTurnRecoveries(now = Date.now(), deliver?: TurnRecoveryDeliver): Promise<TurnRecoveryOutcome[]> {
    if (this.stopping) return [];
    const claimed = this.db.claimDueTurnRecovery(now, this.daemonId);
    return Promise.all(claimed.map((record) => this.replayTurnRecovery(record, deliver)));
  }

  private async replayTurnRecovery(record: TurnRecoveryRecord, deliver?: TurnRecoveryDeliver): Promise<TurnRecoveryOutcome> {
    const { eventId, sessionId } = record;
    const outcome = (status: TurnRecoveryOutcome["status"], extra: Partial<TurnRecoveryOutcome> = {}): TurnRecoveryOutcome =>
      ({ eventId, sessionId, status, recovery: this.db.getTurnRecovery(eventId), ...extra });
    const finish = (state: "cancelled" | "exhausted" | "needs_review", reason: string) => {
      this.db.settleTurnRecovery(eventId, { state, reason, now: Date.now() });
      return outcome(state, { reason });
    };
    // Any effect that may have run (reserved, uncertain, or confirmed) is an irreversible barrier: a write-capable
    // prompt is never replayed after a mutation. An answer already committed (ingress settled) is not a replay, though:
    // it is delivered as saved below, with zero inference.
    if (this.db.hasTurnMutationBarrier(eventId) && !this.db.getCommittedIngressAnswer(eventId)) return finish("needs_review", "effect_barrier");
    const admission = parseTurnRecoveryAdmission(record.admission);
    if (!admission?.eligible) return finish("cancelled", "ineligible");
    if (!this.turnRetryEnabled()) return finish("cancelled", "retry_disabled");
    const { maxAgeSec } = this.cfg.runtime.turnRetry;
    if (maxAgeSec > 0 && Date.now() - record.createdAt > maxAgeSec * 1000) return finish("exhausted", "max_age");
    const session = this.transcripts.getSession(sessionId);
    if (!session || session.status === "archived" || session.sessionKey !== admission.sessionKey) return finish("cancelled", "session_unavailable");
    let result: RunnerTurnResult | null;
    try {
      result = await this.enqueue(session.sessionKey, async (): Promise<RunnerTurnResult | null> => {
        const ingress = this.transcripts.findActiveIngress(sessionId, "", admission.principal, eventId);
        if (!ingress) { finish("cancelled", "ingress_unavailable"); return null; }
        // A crash after the answer committed (ingress settled) but before its delivery plan: deliver the committed
        // answer as is. Inference never runs twice for one turn.
        const committed = this.committedRecoveryAnswer(eventId, sessionId, admission);
        if (committed) return committed;
        if (this.hasNewerHumanIngress(sessionId, ingress.seq)) { finish("cancelled", "superseded"); return null; }
        // Re-checked on the session queue: nothing may have run since the claim.
        if (this.db.hasTurnMutationBarrier(eventId)) { finish("needs_review", "effect_barrier"); return null; }
        if (!this.db.requeueIngressForRecovery(eventId)) { finish("cancelled", "ingress_settled"); return null; }
        return this.execute({
          sessionId, sessionKey: session.sessionKey, ingressEventId: eventId, prompt: "", principal: admission.principal,
          lane: admission.lane, runner: admission.runner, model: admission.model, provider: admission.provider,
          fallbacks: admission.fallbacks, explicitPin: true, allowedToolNames: admission.allowedToolNames,
          ...(admission.guardedToolNames?.length && { guardToolNames: admission.guardedToolNames }),
          thinkingLevel: admission.thinkingLevel, contextStrategy: admission.contextStrategy, timeoutSec: admission.timeoutSec,
          policyName: admission.policyName, originPrincipal: admission.originPrincipal,
          // Frozen owner authority caps the replay: never owner unless it was owner at admission.
          maxIsOwner: admission.maxIsOwner === false || admission.resolvedIsOwner !== true ? false : admission.maxIsOwner,
          durableRetry: true, recovery: true, recoveryAdmission: admission,
        }, ingress);
      });
    } catch (err) {
      const current = this.db.getTurnRecovery(eventId);
      // A failure outside the attempt loop must never leave the row running (it would block the session's queue).
      if (current?.state === "running") {
        // A drain before any attempt ran is safe, effect-free work: back to the queue, not a terminal failure.
        if ((isDaemonDrain(err) || this.stopping) && !isEffectBarrierTripped(err) && !this.db.hasTurnMutationBarrier(eventId)) {
          this.db.upsertTurnRecovery({ eventId, sessionId, state: "pending", nextAt: Date.now(), reason: "daemon_drain", now: Date.now() });
          return outcome("rescheduled", { reason: "daemon_drain" });
        }
        return finish(this.db.hasTurnMutationBarrier(eventId) ? "needs_review" : "exhausted", "replay_failed");
      }
      const status = current?.state === "pending" ? "rescheduled" : current?.state === "needs_review" ? "needs_review"
        : current?.state === "exhausted" || current?.state === "cancelled" ? current.state : "failed";
      return outcome(status, { reason: errorMessage(err) });
    }
    if (!result) {
      const state = this.db.getTurnRecovery(eventId)?.state;
      return outcome(state === "exhausted" || state === "needs_review" ? state : "cancelled");
    }
    const answered = this.db.getTurnRecovery(eventId);
    if (result.aborted || answered?.state !== "running") {
      // execute() already settled an aborted/fenced replay (cancelled, needs_review, or requeued on drain).
      if (answered?.state === "running") this.db.settleTurnRecovery(eventId, { state: "cancelled", reason: "aborted", now: Date.now() });
      const state = this.db.getTurnRecovery(eventId)?.state;
      return outcome(state === "pending" ? "rescheduled" : state === "needs_review" ? "needs_review" : result.aborted ? "cancelled" : "settled",
        { result });
    }
    // A silent (NO_REPLY) answer is settled but never delivered.
    let plan: EnqueuePendingDeliveryInput | null | void = undefined;
    if (!result.noReply && deliver) {
      try { plan = await deliver({ record: answered, admission, result }); }
      catch (err) { console.warn("[turn recovery] delivery failed", { eventId, error: errorMessage(err) }); }
    }
    if (plan && typeof plan === "object") {
      // Answered + delivery plan commit together: a crash can never drop the recovered answer.
      this.db.settleTurnRecoveryAndEnqueueDelivery(eventId, { state: "settled", now: Date.now() }, plan);
    } else {
      this.db.settleTurnRecovery(eventId, { state: "settled", now: Date.now() });
    }
    return outcome("settled", { result });
  }

  /** The answer a recovered turn already committed before a crash (its ingress settled), as a turn result. */
  private committedRecoveryAnswer(eventId: string, sessionId: string, admission: TurnRecoveryAdmission): RunnerTurnResult | null {
    const answer = this.db.getCommittedIngressAnswer(eventId);
    if (!answer || answer.sessionId !== sessionId) return null;
    const attempt = this.db.listTurnAttempts(eventId).findLast(({ runId }) => runId === answer.runId);
    return {
      runId: answer.runId, sessionId, text: answer.text, runner: answer.runner ?? attempt?.runner ?? admission.runner,
      model: answer.model ?? attempt?.model ?? admission.model ?? "", durationMs: 0, ...(answer.noReply && { noReply: true }),
    };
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

  /** A genuine human message is a check-in reply for objectives the speaker controls (in this thread, or in an owner DM for owner_only check-ins). */
  private recordHumanIngress(ctx: ToolCallContext, now: number): void {
    const canControl = this.canControlObjectiveForIngress;
    if (!canControl) return;
    const conv = this.db.getConversation(ctx.conversationId);
    const ownerDmCross = (conv?.chatType ?? ctx.principal.chatType) === "direct"
      && ctx.principal.trustTier === "trusted_operator"
      && this.cfg.objectives.steward.outreachPolicy === "owner_only";
    const controllable = (objective: ObjectiveRecord) => { try { return canControl(ctx, objective); } catch { return false; } };
    // Every controllable active objective in this conversation: an ordinary human message refreshes its progress
    // (and answers its check-in, if one is pending).
    const local = this.db.listObjectives({ originConversationId: ctx.conversationId, statuses: ["open", "blocked"], includeParked: false })
      .filter(controllable);
    // Cross-conversation (owner DM) only for objectives actually waiting on a check-in reply.
    const cross = ownerDmCross
      ? this.db.listObjectives({ statuses: ["open", "blocked"], includeParked: false }).filter((objective) =>
        objective.originConversationId !== ctx.conversationId && objective.finalCheckinSentAt !== null && controllable(objective))
      : [];
    const allowedObjectiveIds = new Set([...local, ...cross].map(({ objectiveId }) => objectiveId));
    if (!allowedObjectiveIds.size) return;
    this.db.recordHumanIngressForConversation(ctx.conversationId, now, {
      initialCheckDelaySec: this.cfg.objectives.steward.initialCheckDelaySec,
      allowedObjectiveIds,
      includeCrossConversation: ownerDmCross,
    });
  }

  activeConversationIds(): ReadonlySet<string> {
    return new Set([...this.active.values()].map(({ context }) => context.conversationId));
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

  async steer(sessionId: string, text: string, mailbox?: MailboxSteer, canDeliver?: () => boolean): Promise<boolean> {
    const active = this.active.get(sessionId);
    if (!active || active.context.signal?.aborted || canDeliver?.() === false) return false;
    const { runner } = active;
    if (!mailbox) {
      // Wake parallel waits, but only the first live waiter owns the correction.
      let claimed = false;
      for (const wake of [...this.parkedSteering.get(sessionId) ?? []]) {
        if (wake(claimed ? undefined : text)) claimed = true;
      }
      if (claimed) return true;
    }
    if (mailbox && runner.steerMailbox) {
      return runner.steerMailbox(sessionId, mailbox);
    }
    return mailbox ? mailbox.legacy((batch) => runner.steer(sessionId, batch)) : runner.steer(sessionId, text, canDeliver);
  }

  /** A user's cancel: the turn ends as aborted (a durable retry is cancelled, never requeued). */
  async abort(sessionId: string): Promise<boolean> {
    const active = this.active.get(sessionId);
    if (!active) return false;
    active.abort.abort();
    await active.runner.abort(sessionId);
    return true;
  }

  /**
   * Our own drain (shutdown/quiesce), distinct from a user abort: a durable turn that ran no effect returns to the
   * retry queue instead of being cancelled; one past an effect barrier still parks at needs_review.
   */
  async abortForDrain(sessionId: string): Promise<boolean> {
    const active = this.active.get(sessionId);
    if (!active) return false;
    active.abort.abort(daemonDrainError());
    await active.runner.abort(sessionId);
    return true;
  }

  async dispose(): Promise<void> {
    this.stopping = true;
    await Promise.allSettled([...this.active.keys()].map((id) => this.abortForDrain(id)));
    await Promise.allSettled(this.pending);
    await Promise.allSettled([...this.runners.values()].map((runner) => runner.dispose()));
    this.detachToolObserver();
    await new Promise<void>((resolve) => setImmediate(resolve));
    await Promise.allSettled([...this.observers.values()].map((observer) => observer.dispose?.()));
    this.observers.clear();
  }
}
