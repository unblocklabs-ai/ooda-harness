import { randomUUID } from "node:crypto";
import type {
  CanonicalEvent, DispatchAcceptedTurnInput, IngestCommitReceipt, IngestMessageInput, ObservationSignal,
  MailboxSteer, ObservationSink, OodaHostContext, OodaRunner, Principal, RunnerTurnResult,
  ToolCallContext, TurnEvent, TurnLane, WakeContext, WakeContribution, WakeContributor,
} from "@unblocklabs/ooda-sdk";
import type { StateDb, TurnCommitRequest } from "../store/db.ts";
import type { OodaTranscriptReader } from "../store/transcript-reader.ts";
import type { ToolRegistry } from "../tools/registry.ts";
import { isAdminPrincipal, isSharedAudience, matchesPrincipalList } from "../config.ts";
import type { OodaConfig, ProfileBootstrapFile, RunnerTurnRequest } from "../types.ts";
import { bootstrapForLane, buildSystemPrompt, mainDelegation, readBootstrapPrompt, styleDirectives } from "./prompt.ts";
import { errorMessage } from "./errors.ts";
import { KeyedQueue } from "./queue.ts";
import { isSilentReply } from "./sentinels.ts";
import { isDuration, startTimer } from "./timer.ts";

const orchestratorLifecycleTools = new Set(["spawn_orchestrator", "orchestrator_status", "message_orchestrator", "terminate_orchestrator", "resolve_orchestrator"]);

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
  originPrincipal?: Principal;
  codemodeOverride?: RunnerTurnRequest["codemodeOverride"];
  codemodeScope?: string;
  signal?: AbortSignal;
  timeoutSec?: number;
  parentMailbox?: TurnCommitRequest["parentMailbox"];
  bootstrapFiles?: ProfileBootstrapFile[];
  internalWake?: WakeContext["internalWake"];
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
  toolCalled: boolean;
  systemPrompt?: AssembledPrompt;
  internalWake?: WakeContext["internalWake"];
  cleanUserText: string;
};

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
  readonly hasCompletionSink: (principal: Principal) => boolean;
  private stopping = false;
  private admitting = 0;

  get pendingAdmissions(): number { return this.admitting; }

  constructor(cfg: OodaConfig, db: StateDb, transcripts: OodaTranscriptReader, tools: ToolRegistry,
    hasCompletionSink: (principal: Principal) => boolean = () => false,
  ) {
    this.cfg = cfg;
    this.db = db;
    this.transcripts = transcripts;
    this.tools = tools;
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

  checkAdmission(): void {
    if (this.stopping) throw new Error("Engine is stopping");
  }

  commitIngress(input: IngestMessageInput): IngestCommitReceipt {
    this.checkAdmission();
    this.admitting++;
    try { return this.db.commitIngress(input, undefined, this.cfg); }
    finally { this.admitting--; }
  }

  async runTurn(input: DispatchTurnInput): Promise<RunnerTurnResult> {
    this.checkAdmission();
    if (matchesPrincipalList(this.cfg.permissions.deny, input.principal)) return Promise.reject(new Error("Turn denied by permissions.deny"));
    return this.enqueue(input.sessionKey, () => {
      input.signal?.throwIfAborted();
      if (input.expectedSessionId !== undefined && this.db.getSessionByKey(input.sessionKey)?.sessionId !== input.expectedSessionId) {
        throw new Error("Target session is no longer active");
      }
      const prompt = input.parentMailbox?.appendToPrompt(input.prompt) ?? input.prompt;
      const receipt = this.db.commitIngress({ ...input, prompt, displayText: input.displayText ?? input.prompt,
        eventKey: randomUUID() }, input.parentSessionId, this.cfg);
      const turn = { ...input, prompt,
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
    this.pending.add(promise);
    void promise.then(() => this.pending.delete(promise), () => this.pending.delete(promise));
    return promise;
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
    const principal: Principal = (ingress.payload.principal as Principal | undefined) ?? {
      medium: conversation.medium, accountId: conversation.accountId ?? undefined, chatType: conversation.chatType,
      channelId: conversation.nativeChannelId ?? undefined, threadId: conversation.threadId ?? undefined,
      userId: ingress.senderId ?? undefined, userName: ingress.senderName ?? undefined,
      isBot: ingress.payload.isBot === true,
    };
    principal.trustTier = isAdminPrincipal(cfg, principal) ? "trusted_operator"
      : principal.trustTier === "internal" ? "internal" : "external_untrusted";
    const lane = (ingress.payload.lane as TurnLane | undefined) ?? session.lane;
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
    if (matchesPrincipalList(cfg.permissions.deny, principal)) {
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
    const actions = new Map<string, Extract<ObservationSignal, { kind: "action" }> | undefined>();
    const correlatedCalls = new Set<string>();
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
        if (event.parentToolCallId !== undefined) {
          correlatedCalls.add(event.parentToolCallId);
          correlatedCalls.add(event.toolCallId);
        }
        actions.set(event.toolCallId, {
          kind: "action", agentId, runId, sessionId, toolName: event.toolName, isError: event.isError,
          disposition: "executed", durationMs: event.durationMs, timestampMs: Date.now(),
          ...(event.parentToolCallId !== undefined && { parentToolCallId: event.parentToolCallId }),
          ...(event.nested !== undefined && { nested: event.nested }),
        });
      }
      try { input.onEvent?.(event); } catch (err) { console.warn("[turn callback]", err); }
    };
    if (!claim()) return duplicate();
    try {
      const completionSink = mainTurn && this.hasCompletionSink(principal);
      const lifecycleAllowed = (name: string): boolean => {
        if (!orchestratorLifecycleTools.has(name)) return true;
        if (!cfg.subagents.enabled) return false;
        if (lane === "subagent") return name !== "resolve_orchestrator" && !!input.allowedToolNames?.includes(name);
        if (name === "spawn_orchestrator" && principal.medium === "cli") return completionSink;
        return true;
      };
      const allowedToolNames = this.tools.available(principal, jobId).filter((name) =>
        (!input.allowedToolNames || input.allowedToolNames.includes(name)) &&
        !input.deniedToolNames?.includes(name) && lifecycleAllowed(name));
      const codemodeOverride = mainTurn && cfg.subagents.enabled ? {
        ...input.codemodeOverride,
        directTools: [...new Set([
          ...(input.codemodeOverride?.directTools ?? cfg.runtime.codemode.directTools ?? []),
          ...orchestratorLifecycleTools,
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
        allowedToolNames, toolCalled: false, internalWake, cleanUserText };
      this.active.set(sessionId, active);
      this.activeByRunId.set(runId, active);
      unScope = jobId ? this.tools.scopeRun(runId, jobId) : undefined;
      signal.throwIfAborted();
      this.observe({ kind: "turn", phase: "start", ...turn, timestampMs: started });

      const candidate = contextStrategy === "append" && runner.capabilities.supportsNativeResume
        ? this.db.getBackendHandle(sessionId, runner.id) : null;
      const handle = candidate?.nativeHandleId && candidate.rewriteGeneration === snapshot.rewriteGeneration
        && candidate.coveredThroughSeq < ingressSeq ? candidate : null;
      const recentEvents = snapshot.events;
      const wakeContext: WakeContext = {
        agentId, sessionId, sessionKey, conversationId, runId, lane, contextStrategy,
        prompt, principal, recentEvents, deadlineMs: 0, signal,
        ingressEventId: ingress.eventId, internalWake, cleanUserText,
        allowedToolNames, originPrincipal: input.originPrincipal,
      };
      const contributions = await Promise.all([...this.contributors.values()]
        .filter((item) => (!item.lanes || item.lanes.includes(lane)) && (!internalWake || item.kind !== "retrieval"))
        .map((item) => wake(item, wakeContext)));
      signal.throwIfAborted();
      const inherited = input.inheritedSystemPrompt;
      // The sender authorizes the turn; the conversation limits what it can see.
      const bootstrapPrincipal = isSharedAudience(conversation.chatType) ? { ...principal, chatType: conversation.chatType } : principal;
      // Preserve the parent's exact bytes for prefix caching, even when the child's model differs.
      const base = inherited ?? await buildSystemPrompt(cfg, bootstrapPrincipal, undefined, lane, signal, input.bootstrapFiles);
      const delegate = !inherited && completionSink && allowedToolNames.includes("spawn_orchestrator")
        && (internalWake === "child_completion" || (!internalWake && !principal.isBot && !ingress.visibility.isSynthetic));
      const additions = [
        ...contributions.flatMap((item) => item?.systemPromptAdditions ?? []),
        input.systemPromptAddition,
        ...styleDirectives(cfg, model),
      ].filter((text): text is string => !!text && !inherited?.additions.includes(text));
      const systemPrompt = [base.text, delegate ? mainDelegation : undefined, ...additions].filter(Boolean).join("\n\n");
      const taskBootstrap = inherited && ingressSeq === 1 && await readBootstrapPrompt(cfg.agent.workspace, bootstrapPrincipal,
        [...bootstrapForLane(cfg, lane), ...(input.bootstrapFiles ?? [])], inherited.bootstrapPaths);
      signal.throwIfAborted();
      active.systemPrompt = { text: systemPrompt, bootstrapPaths: base.bootstrapPaths,
        additions: [...(inherited?.additions ?? []), ...additions] };
      const taskPrompt = [prompt, taskBootstrap ? taskBootstrap.text : undefined].filter(Boolean).join("\n\n");
      const req: TurnCommitRequest = {
        agentId, sessionId, sessionKey, conversationId, runId, lane, contextStrategy,
        prompt: input.parentMailbox?.appendToPrompt(taskPrompt) ?? taskPrompt,
        parentMailbox: input.parentMailbox, images: input.images, principal: { ...principal },
        ...(internalWake && { internalWake }),
        ...(input.originPrincipal && { originPrincipal: { ...input.originPrincipal } }),
        provider: input.provider ?? cfg.runtime.provider, model, thinkingLevel: input.thinkingLevel ?? cfg.runtime.thinkingLevel,
        autoApproveRunnerPrompts: cfg.permissions.autoApproveRunnerPrompts, idleTimeoutSec: cfg.runtime.claudeCli.idleTimeoutSec,
        systemPrompt, wakeContextBlocks: contributions.flatMap((item) => item?.contextBlocks ?? []),
        recentEvents, nativeHandleId: handle?.nativeHandleId, coveredThroughSeq: handle?.coveredThroughSeq,
        allowedToolNames: [...allowedToolNames], codemodeOverride, codemodeScope: input.codemodeScope, signal, onEvent: publish,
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
      try {
        result = await runner.runTurn(commitsOwnTranscript ? commitRequest : req);
      } catch (err) {
        const missing = (err as { code?: unknown } | null)?.code === "MISSING_NATIVE_HANDLE";
        if (!req.nativeHandleId || !missing || active.toolCalled || outputStarted || signal.aborted) throw err;
        this.db.clearBackendHandle(sessionId, runner.id);
        const fresh = { ...req, nativeHandleId: undefined, coveredThroughSeq: undefined };
        commitRequest = commit(fresh);
        result = await runner.runTurn(commitsOwnTranscript ? commitRequest : fresh);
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
      for (const { toolCallId, toolName, isError, durationMs } of result.toolCalls ?? []) {
        if (!actions.get(toolCallId)) actions.set(toolCallId, {
          kind: "action", agentId, sessionId, runId, toolName, isError, durationMs,
          disposition: "executed", timestampMs: Date.now(),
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
      this.active.delete(sessionId);
      this.activeByRunId.delete(runId);
      if (error !== undefined || result?.aborted) this.db.settleIngressDispatch(ingress.eventId, "interrupted");
      for (const [toolCallId, action] of actions) {
        if (action) this.observe(correlatedCalls.has(toolCallId) ? { ...action, toolCallId } : action);
      }
      this.observe({
        kind: "turn", phase: "end", ...turn, model: result?.model ?? model, isError: error !== undefined,
        aborted: result ? result.aborted : signal.aborted, durationMs: Date.now() - started, timestampMs: Date.now(),
      });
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
    if (!active || !active.allowedToolNames.includes(name)) throw new Error(`Tool ${name} is not available for run ${runId}`);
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

  async steer(sessionId: string, text: string, mailbox?: MailboxSteer): Promise<boolean> {
    const active = this.active.get(sessionId);
    if (!active || active.context.signal?.aborted) return false;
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
    return mailbox ? mailbox.legacy((batch) => runner.steer(sessionId, batch)) : runner.steer(sessionId, text);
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
    await new Promise<void>((resolve) => setImmediate(resolve));
    await Promise.allSettled([...this.observers.values()].map((observer) => observer.dispose?.()));
    this.observers.clear();
  }
}
