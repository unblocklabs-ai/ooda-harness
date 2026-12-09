import { randomUUID } from "node:crypto";
import type {
  CanonicalEvent, DispatchAcceptedTurnInput, IngestCommitReceipt, IngestMessageInput, ObservationSignal,
  MailboxSteer, ObservationSink, OodaHostContext, OodaRunner, Principal, RunnerRecordedToolCall, RunnerTurnResult,
  ToolCallContext, TurnEvent, TurnLane, WakeContext, WakeContribution, WakeContributor,
} from "@unblocklabs/ooda-sdk";
import type { CanonicalEventInput, StateDb, TurnCommitRequest } from "../store/db.ts";
import type { OodaTranscriptReader } from "../store/transcript-reader.ts";
import { projectToolCall } from "../store/turn-events.ts";
import { orchestratorLifecycleTools, orchestratorTools } from "../subagents/tool-names.ts";
import { childCeiling, childProfileCeiling, uniqueAuthorities } from "../subagents/tool-authority.ts";
import { loadIdentities, rawPrincipal } from "../identities.ts";
import { ToolPolicyResolver, type ToolAuthority } from "../tool-policy.ts";
import type { ActionObservation, RunToolGrant, ToolRegistry } from "../tools/registry.ts";
import { matchesJobScope } from "../tools/scope.ts";
import { isAdminPrincipal, isSharedAudience, matchesPrincipalList } from "../config.ts";
import type { ObjectiveRecord, OodaConfig, ProfileBootstrapFile, RunnerTurnRequest } from "../types.ts";
import { bootstrapForLane, buildSystemPrompt, mainDelegation, readBootstrapPrompt, styleDirectives } from "./prompt.ts";
import { errorMessage } from "./errors.ts";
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
  private readonly pending = new Set<Promise<RunnerTurnResult>>();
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
        eventKey: randomUUID() }, input.parentSessionId, this.cfg);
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
    return this.enqueue(session.sessionKey, () => this.execute({ ...input }, ingress, undefined, session.rewriteGeneration));
  }

  private enqueue(key: string, task: () => Promise<RunnerTurnResult>): Promise<RunnerTurnResult> {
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
    const runnerId = input.runner ?? cfg.runtime.backend;
    const model = input.model ?? this.runners.get(runnerId)?.defaultModel;
    const duplicate = (): RunnerTurnResult => ({
      runId, sessionId, text: "", runner: runnerId, model: model ?? "", durationMs: 0, noReply: true,
    });
    const claim = () => this.db.claimIngressDispatch(ingress.eventId, runId);
    if (matchesPrincipalList(cfg.permissions.deny, principal) ||
      matchesPrincipalList(cfg.permissions.deny, this.resolvePrincipalIdentity(authority.principal))) {
      if (!this.db.settleDeniedIngress(ingress.eventId)) return duplicate();
      throw new Error("Turn denied by permissions.deny");
    }
    // Runner configuration can be repaired; leave ingress queued until it can run.
    const runner = this.getRunner(runnerId);
    if (contextStrategy === "situated" && !runner.capabilities.supportsFreshFrame) {
      throw new Error(`Runner ${runner.id} does not support situated context`);
    }
    const { commitsOwnTranscript, detectsSilentReply } = runner.capabilities;
    const started = Date.now();
    const abort = new AbortController();
    const signal = input.signal ? AbortSignal.any([input.signal, abort.signal]) : abort.signal;
    const timeoutSec = input.timeoutSec ?? cfg.runtime.timeoutSec;
    const timeoutError = new Error(`Agent turn timed out after ${timeoutSec}s`);
    let stopTimeout: (() => void) | undefined;
    let unScope: (() => void) | undefined;
    let active: ActiveRun | undefined;
    const turn = { agentId, runId, sessionId, lane, runner: runner.id };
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
    let afterTool = false;
    let terminalText = "";
    const publish = (event: TurnEvent) => {
      if (!active) return;
      active.lastActivityAt = Date.now();
      if (event.type === "delta" || event.type === "thinking") outputStarted = true;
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
    if (!claim()) return duplicate();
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
      const effective = { ...current, allowed, guarded: intersectTools([
        ...current.guarded, ...input.guardToolNames ?? [], ...persisted.guardToolNames ?? [], ...profile.guard ?? [],
      ], allowed) };
      this.assertToolPolicyRunner(runner.id, effective, { jobId, laneAllowsTool });
      const grant = scoped ? effective : undefined;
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
      active = { runner, contextStrategy, startedAt: started, lastActivityAt: started, abort, context,
        allowedToolNames, toolCalled: false, recordAction, internalWake, cleanUserText, rawPrincipal: raw, authority, constraints, jobId, laneAllowsTool,
        grant, legacyToolCap, userPrompt: cleanUserText, authorityOnly };
      if (grant) active.unScopePolicy = this.tools.scopeRunPolicy(runId, grant, principal, cleanUserText);
      this.active.set(sessionId, active);
      this.activeByRunId.set(runId, active);
      try { input.onRunStart?.(runId); } catch (err) { console.warn("[turn start callback]", err); }
      unScope = jobId ? this.tools.scopeRun(runId, jobId) : undefined;
      signal.throwIfAborted();
      if (cfg.objectives.enabled && mainTurn && !principal.isBot && !internalWake && !ingress.visibility.isSynthetic
        && !input.suppressHumanIngress && !ingress.payload.isBot) {
        this.recordHumanIngress(context, started);
      }
      this.observe({ kind: "turn", phase: "start", ...turn, timestampMs: started });

      const candidate = contextStrategy === "append" && runner.capabilities.supportsNativeResume
        ? this.db.getBackendHandle(sessionId, runner.id) : null;
      const handle = candidate?.nativeHandleId && candidate.rewriteGeneration === snapshot.rewriteGeneration
        && candidate.coveredThroughSeq < ingressSeq ? candidate : null;
      const recentEvents = snapshot.events;
      // Setup runs concurrently. If one part fails, the others must not outlive the turn.
      const setupAbort = new AbortController();
      const setupSignal = AbortSignal.any([signal, setupAbort.signal]);
      const wakeContext: WakeContext = {
        agentId, sessionId, sessionKey, conversationId, runId, lane, contextStrategy,
        prompt, principal, recentEvents, deadlineMs: 0, signal: setupSignal,
        ingressEventId: ingress.eventId, internalWake, cleanUserText,
        allowedToolNames, originPrincipal: input.originPrincipal,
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
      const additions = [
        ...contributions.flatMap((item) => item?.systemPromptAdditions ?? []),
        input.systemPromptAddition,
        ...styleDirectives(cfg, model),
      ].filter((text): text is string => !!text && !inherited?.additions.includes(text));
      const systemPrompt = [base.text, delegate ? mainDelegation : undefined, ...additions].filter(Boolean).join("\n\n");
      active.systemPrompt = { text: systemPrompt, bootstrapPaths: base.bootstrapPaths,
        additions: [...(inherited?.additions ?? []), ...additions] };
      const taskPrompt = [prompt, taskBootstrap ? taskBootstrap.text : undefined].filter(Boolean).join("\n\n");
      const req: TurnCommitRequest = {
        agentId, sessionId, sessionKey, conversationId, runId, lane, contextStrategy,
        prompt: input.parentMailbox?.appendToPrompt(taskPrompt) ?? taskPrompt,
        parentMailbox: input.parentMailbox, images: input.images, principal: { ...active.context.principal },
        ...(internalWake && { internalWake }),
        ...(input.originPrincipal && { originPrincipal: { ...input.originPrincipal } }),
        provider: input.provider ?? cfg.runtime.provider, model, thinkingLevel: input.thinkingLevel ?? cfg.runtime.thinkingLevel,
        autoApproveRunnerPrompts: cfg.permissions.autoApproveRunnerPrompts, idleTimeoutSec: cfg.runtime.claudeCli.idleTimeoutSec,
        systemPrompt, wakeContextBlocks: contributions.flatMap((item) => item?.contextBlocks ?? []),
        recentEvents, nativeHandleId: handle?.nativeHandleId, coveredThroughSeq: handle?.coveredThroughSeq,
        allowedToolNames: [...active.grant?.allowed ?? allowedToolNames], codemodeOverride, codemodeScope: input.codemodeScope, signal, onEvent: publish,
      };
      const commit = (request: RunnerTurnRequest): TurnCommitRequest => ({
        ...request,
        commitContext: {
          rewriteGeneration: snapshot.rewriteGeneration, ingressEventId: ingress.eventId,
          branchLeafEventId: session.activeLeafEventId,
          representedEventIds: recentEvents.filter((event) => event.seq > (request.coveredThroughSeq ?? 0) &&
            (event.kind === "user" || event.kind === "assistant") && typeof event.payload.text === "string")
            .map((event) => event.eventId),
        },
      });
      let commitRequest = commit(req);
      const runRunner = async (request: RunnerTurnRequest): Promise<RunnerTurnResult> => {
        try {
          return await runner.runTurn(commitsOwnTranscript ? commitRequest : request);
        } catch (err) {
          if (!commitsOwnTranscript) this.persistPartialToolCalls(commitRequest, runner.id, err);
          throw err;
        }
      };
      try {
        result = await runRunner(req);
      } catch (err) {
        const missing = (err as { code?: unknown } | null)?.code === "MISSING_NATIVE_HANDLE";
        if (!req.nativeHandleId || !missing || active.toolCalled || outputStarted || signal.aborted) throw err;
        this.db.clearBackendHandle(sessionId, runner.id);
        const fresh = { ...req, nativeHandleId: undefined, coveredThroughSeq: undefined };
        commitRequest = commit(fresh);
        result = await runRunner(fresh);
      }
      if (result.runner !== runner.id) throw new Error(`Runner returned a different id: ${result.runner}`);
      if (signal.aborted && !result.aborted) result = { ...result, aborted: true };
      const terminal = terminalText.trim() && result.text.trimEnd().endsWith(terminalText.trim()) ? terminalText : result.text;
      if (!detectsSilentReply && isSilentReply(terminal, lane)) {
        result = { ...result, noReply: true };
      }
      if (!commitsOwnTranscript) {
        // An interrupted runner may return the old handle without ever sending this prompt.
        this.db.finishTurn(commitRequest, result.aborted && !outputStarted && !active.toolCalled
          ? { ...result, nativeHandleId: null } : result);
      }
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
      console.error("[turn failed]", { sessionId, runId, runner: runner.id, error });
      throw err;
    } finally {
      stopTimeout?.();
      unScope?.();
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
    const candidates = this.db.listObjectives({
      ...(ownerDmCross ? {} : { originConversationId: ctx.conversationId }),
      statuses: ["open", "blocked"], includeParked: false,
    });
    const allowedObjectiveIds = new Set(candidates.filter((objective) => {
      if (objective.finalCheckinSentAt === null) return false;
      try { return canControl(ctx, objective); } catch { return false; }
    }).map(({ objectiveId }) => objectiveId));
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

  async abort(sessionId: string): Promise<boolean> {
    const active = this.active.get(sessionId);
    if (!active) return false;
    active.abort.abort();
    await active.runner.abort(sessionId);
    return true;
  }

  async dispose(): Promise<void> {
    this.stopping = true;
    await Promise.allSettled([...this.active.keys()].map((id) => this.abort(id)));
    await Promise.allSettled(this.pending);
    await Promise.allSettled([...this.runners.values()].map((runner) => runner.dispose()));
    this.detachToolObserver();
    await new Promise<void>((resolve) => setImmediate(resolve));
    await Promise.allSettled([...this.observers.values()].map((observer) => observer.dispose?.()));
    this.observers.clear();
  }
}
