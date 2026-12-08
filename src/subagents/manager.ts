import { randomUUID } from "node:crypto";
import { startTimer, type MailboxSteer, type RunnerTurnResult } from "@unblocklabs/ooda-sdk";
import { isSharedAudience } from "../config.ts";
import type { DispatchTurnInput, OodaEngine } from "../core/engine.ts";
import type { HarnessEventBus } from "../core/events.ts";
import { isDuration } from "../core/timer.ts";
import { PiRunner } from "../runners/pi-runner.ts";
import type { StateDb } from "../store/db.ts";
import { CHILD_RESTART_ERROR, isLedgerOrchestrator } from "../store/ledger.ts";
import type { ToolAuthority } from "../tool-policy.ts";
import type { RunToolGrant } from "../tools/registry.ts";
import type { BackendKind, ChildRunRecord, ChildRunTelemetry, OodaConfig, OrchestratorResolution, Principal, SessionRecord, SubagentProfileConfig, ThinkingLevel, ToolCallContext, TurnEvent } from "../types.ts";
import { LedgerCoordinator, type Deliver } from "./ledger-coordinator.ts";
import { authoritySnapshot, childCeiling, dominatesToolAuthority, durableOrigin, intersectTools, rawAuthority, unionTools, uniqueAuthorities } from "./tool-authority.ts";

const userLifecycleTools = new Set(["spawn_orchestrator", "orchestrator_status", "message_orchestrator", "terminate_orchestrator", "resolve_orchestrator"]);
const directLifecycleTools = ["subagents", "report_progress", "spawn_orchestrator", "message_orchestrator"];
type Caller = Pick<ToolCallContext, "runId" | "sessionId" | "conversationId" | "principal" | "lane">;

export function profileDirectTools(profile: SubagentProfileConfig | undefined, allows: (tool: string) => boolean): string[] | undefined {
  const direct = profile?.directTools ?? profile?.codemode?.directTools;
  // Presentation only: dispatch still enforces the effective grant.
  return direct === undefined ? undefined : unionTools(direct, directLifecycleTools.filter(allows));
}

const orchestratorPrompt = `You are the OODA Loop Orchestrator. Own the objective end to end.
Observe: Gather ground truth about the workspace, current state, and constraints with codemode or a scout worker.
Orient: Define the contract, interfaces, verification criteria, and non-overlapping work slices.
Decide: Handle trivial one-step tasks with codemode (or direct tools if off). For independent slices, spawn parallel sessions_spawn workers with profile: "worker" and wakeOnComplete: false. Do independent work first; when waiting on children, call subagents({action:"wait", runIds:[...]}) ONCE, directly — completion, steering, or cancellation wakes you automatically. Never poll in 1–2s loops.
Act & Verify: On completion, check-in, or interruptedByParent, return to Observe and Orient. Incorporate parentMessages, verify outputs and receipts, use reviewers or retry as needed, and report_progress({ phase, summary }) at major transitions. Loop until each objective criterion has been verified. Close the turn once with a concise final report of what was done and verified. Mention an unverified item only when it is an objective criterion that failed or could not be checked.
Delivery: Do not post full prose summaries directly into the user's thread—return the verified report to the parent. If you must upload an attachment or screenshot directly into the thread, keep its caption minimal (or if you already posted the complete answer with the attachment, say so clearly and omit same-thread permalinks).`;

const forkHandoff = `You are the forked background orchestrator, not the main chat session. The main-session delegation and short-acknowledgment rules do not apply to you — execute the work end-to-end and never reply with only an acknowledgment. Carry out the user's latest request, scoped by any notes below. For parallel or heavy slices, use sessions_spawn with profile: "worker" and wakeOnComplete: false; when you need their results, call subagents({ action: "wait" }) once, directly. Call report_progress at major transitions, verify the outputs, and report the finished result to the parent session. Keep captions for direct thread attachments minimal.`;

interface SpawnInput {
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
  context?: string;
  constraints?: string;
}

function childPrompts(input: SpawnInput, profile: SubagentProfileConfig | undefined, forked: boolean) {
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
  const handoff = forked ? [forkHandoff, input.label?.trim() && `Label: ${input.label}`, ...scope, constraints,
    profile?.systemPrompt && `Profile instructions:\n${profile.systemPrompt}`].filter(Boolean).join("\n\n") : task;
  return { task, handoff };
}

function forkTurnOptions(inheritedSystemPrompt: DispatchTurnInput["inheritedSystemPrompt"]) {
  return { contextStrategy: "append" as const, systemPromptAddition: undefined, inheritedSystemPrompt };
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
  waitWakers: Set<(parentMessage?: true) => void>;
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
  observer?: boolean;
}
type WakeReason = "completed" | "any" | "first_error" | "parent_message" | "check_in" | "aborted";
type WaitResult = {
  wakeReason: WakeReason;
  interruptedByParent: boolean;
  parentMessages: string[];
  completed: ReturnType<SubagentManager["summary"]>[];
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
  | { kind: "finalizing"; failure?: FinalizationFailure }
  | { kind: "terminal" };
type Subscriber = { kind: "observer"; notify: () => void } | { kind: "parentWait"; sessionId: string; notify: () => void };

function acceptsWork({ state }: ChildWork): boolean {
  return state.kind === "queued" || state.kind === "executing";
}

export class SubagentManager {
  private readonly work = new Map<string, ChildWork>();
  private readonly bySession = new Map<string, ChildWork>();
  private readonly pending = new Set<ChildWork>();
  private readonly subscribers = new Map<string, Set<Subscriber>>();
  private readonly heldReceipts = new Map<string, { child: ChildRunRecord; wake?: () => void }>();
  private readonly ledger: LedgerCoordinator;
  private readonly resuming = new Map<ChildWork, { ready: Promise<void>; resolve: () => void }>();
  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly engine: OodaEngine;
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
    this.ledger = new LedgerCoordinator({ cfg, db, engine, deliver, onCliWake,
      liveRuns: () => Array.from(this.work.values(), (work) => ({
        child: work.child, telemetry: work.telemetry, ending: !acceptsWork(work),
      })), heldReceiptIds: () => this.heldReceipts.keys(), preview: (text) => this.preview(text),
      parentTurnOptions: (sessionId) => this.parentTurnOptions(sessionId),
    });
  }

  get pendingWakeCount(): number { return this.ledger.pendingWakeCount; }

  parentTurnOptions(sessionId: string) {
    const child = this.db.getChildRunBySession(sessionId);
    if (!child) return;
    const { telemetry } = child;
    const { profile, isOrchestrator, originPrincipal } = telemetry ?? {};
    const name = profile ?? undefined;
    const options = this.profileTurnOptions(this.profile(name), name, isOrchestrator, telemetry?.toolCap);
    return {
      ...options,
      ...childCeiling(telemetry),
      ...(telemetry?.forked && forkTurnOptions(this.db.getPiForkPrompt(sessionId))),
      provider: telemetry?.provider ?? options.provider,
      thinkingLevel: telemetry?.thinkingLevel ?? options.thinkingLevel,
      runner: child.runner, model: child.model ?? undefined, originPrincipal,
    };
  }

  private profile(name?: string): SubagentProfileConfig | undefined {
    if (!name) return;
    const profiles = this.cfg.subagents.profiles;
    if (Object.hasOwn(profiles, name)) return profiles[name];
    if (name !== "orchestrator" && name !== "worker") throw new Error(`Unknown subagent profile: ${name}`);
  }

  private profileTurnOptions(profile: SubagentProfileConfig | undefined, name?: string, isOrchestrator?: boolean, toolCap?: string[]) {
    const expand = (selectors?: string[]) => selectors?.some((name) => /[:*]/.test(name))
      ? [...this.engine.expandToolSelectors(selectors)] : selectors;
    const allowedToolNames = toolCap === undefined ? expand(profile?.toolsAllow) : undefined;
    const deniedToolNames = toolCap === undefined ? expand(profile?.toolsDeny) : undefined;
    const directTools = profileDirectTools(profile, (tool) => toolCap?.includes(tool) ?? (
      !deniedToolNames?.includes(tool) && (allowedToolNames?.includes(tool) ?? !userLifecycleTools.has(tool))
    ));
    return {
      provider: profile?.provider, thinkingLevel: profile?.thinkingLevel,
      systemPromptAddition: profile?.systemPrompt ?? (isOrchestrator ? orchestratorPrompt : undefined),
      bootstrapFiles: profile?.bootstrapFiles,
      codemodeOverride: directTools === undefined ? profile?.codemode
        : { ...profile?.codemode, directTools },
      codemodeScope: name,
      allowedToolNames, deniedToolNames, timeoutSec: profile?.timeoutSec,
    };
  }

  private get securityEnabled(): boolean {
    return this.cfg.toolAccess !== undefined || this.cfg.identities !== undefined || this.cfg.surfaceCeilings !== undefined;
  }

  spawn(input: SpawnInput): ChildRunRecord {
    const settings = this.cfg.subagents;
    if (this.stopping || !settings.enabled) throw new Error("Subagents are disabled");
    const parent = this.bySession.get(input.parentSessionId);
    if (parent && !acceptsWork(parent)) throw new Error("Parent subagent is terminating");
    const parentSession = this.db.getSessionById(input.parentSessionId);
    const parentConversation = parentSession && this.db.getConversation(parentSession.conversationId);
    if (input.wakeOnComplete && (parentConversation?.medium ?? input.principal.medium) === "cli"
      && !this.engine.hasCompletionSink({ ...input.principal, medium: "cli" })) {
      throw new Error("This CLI session has no completion sink. Spawn with wakeOnComplete: false and wait inline.");
    }
    const parentTelemetry = parent?.telemetry ?? this.db.getChildRunBySession(input.parentSessionId)?.telemetry;
    const depth = (parentTelemetry?.depth ?? 0) + 1;
    if (settings.maxDepth > 0 && depth > settings.maxDepth) {
      throw new Error(`Subagent depth ${depth} exceeds maxDepth ${settings.maxDepth}`);
    }
    const profile = this.profile(input.profile);
    const isOrchestrator = input.isOrchestrator === true || input.profile === "orchestrator";
    const activeGrant = input.parentRunId ? this.engine.getRunToolPolicy(input.parentRunId) : undefined;
    const activeAuthority = input.parentRunId ? this.engine.getRunToolAuthority(input.parentRunId) : undefined;
    const inherited = childCeiling(parentTelemetry);
    const authority = activeAuthority ?? inherited.toolAuthority ?? { principal: input.principal, lane: parentSession?.lane ?? "user" };
    const parentConstraints = activeAuthority && input.parentRunId ? this.engine.getRunToolConstraints(input.parentRunId)
      : inherited.toolConstraints ?? [];
    const parentGrant = activeGrant ?? (this.securityEnabled || inherited.capToolNames !== undefined
      || profile?.toolPolicy !== undefined || profile?.toolsGuard !== undefined
      ? this.engine.resolveToolAuthority(authority, parentConstraints) : undefined);
    if (parentGrant && !parentGrant.isOwner && (input.backend || input.provider || input.model)) {
      throw new Error("Only an owner may override the child runner, provider, or model");
    }
    const parentToolCap = parentGrant && intersectTools(parentGrant.allowed, inherited.capToolNames);
    const parentGuardTools = parentGrant && unionTools(parentGrant.guarded, inherited.guardToolNames);
    const profileAuthority: ToolAuthority | undefined = isOrchestrator || profile?.toolPolicy === undefined ? undefined
      : { principal: authority.principal, lane: "subagent", policyName: profile.toolPolicy };
    const profileGrant = profileAuthority && this.engine.resolveToolAuthority(profileAuthority);
    const profileAllow = isOrchestrator || !profile?.toolsAllow ? undefined : this.engine.expandToolSelectors(profile.toolsAllow);
    const profileDeny = isOrchestrator || !profile?.toolsDeny ? undefined : this.engine.expandToolSelectors(profile.toolsDeny);
    const toolCap = parentToolCap && intersectTools(intersectTools(parentToolCap, profileAllow), profileGrant?.allowed)
      .filter((name) => !userLifecycleTools.has(name) && !profileDeny?.has(name));
    const guardTools = parentGrant && unionTools(parentGuardTools, profileGrant?.guarded,
      !isOrchestrator && profile?.toolsGuard ? this.engine.expandToolSelectors(profile.toolsGuard) : undefined);
    if (isOrchestrator && input.parentRunId && this.engine.getActiveInternalWake(input.parentSessionId, input.parentRunId) && !input.objective?.trim()) {
      throw new Error("An explicit objective is required when spawning an orchestrator from an internal wake");
    }
    const runId = randomUUID();
    const backend = input.backend ?? profile?.runner ?? settings.defaultBackend ?? this.cfg.runtime.backend;
    const model = input.model ?? profile?.model ?? settings.defaultModel;
    const parentRunner = isOrchestrator && input.fork !== false && backend === "pi" && input.parentRunId
      ? this.engine.getActiveAppendRunner(input.parentSessionId, input.parentRunId) : undefined;
    const forkPoint = parentRunner instanceof PiRunner && input.parentToolCallId
      ? parentRunner.forkPoint(input.parentSessionId, input.parentToolCallId) : undefined;
    const { task, handoff } = childPrompts(input, profile, !!forkPoint);
    const hasExplicitTask = Boolean(input.objective?.trim() || input.task?.trim());
    const titleSource = input.objective?.trim() || input.focus?.trim() || (forkPoint && input.parentRunId
      ? this.engine.getActiveUserText(input.parentSessionId, input.parentRunId) : input.task);
    const words = titleSource?.match(/[\p{L}\p{N}][^\s]*/gu) ?? [];
    const derivedLabel = words.slice(0, settings.labelMaxWords || undefined).join(" ")
      .slice(0, settings.labelMaxChars || undefined).replace(/[^\p{L}\p{N})\]]+$/u, "");
    const label = input.label ?? (derivedLabel || (isOrchestrator ? "orchestrator" : "subagent"));
    const { medium, channelId, threadId } = input.principal;
    const chatType = parentConversation && isSharedAudience(parentConversation.chatType) ? parentConversation.chatType : input.principal.chatType;
    const principal: Principal = {
      ...input.principal, medium: "subagent",
      chatType: isSharedAudience(chatType) ? chatType : "internal",
    };
    const sessionInput = { sessionKey: `subagent:${runId}`, lane: "subagent" as const, principal, title: label };
    const prompt = forkPoint ? this.engine.captureSystemPrompt(input.parentSessionId) : undefined;
    const now = Date.now();
    const originPrincipal = durableOrigin(input.originPrincipal ?? parentTelemetry?.originPrincipal ?? input.principal, !parentGrant);
    const telemetryInput: ChildRunTelemetry = {
      depth, profile: input.profile ?? null, isOrchestrator, phase: isOrchestrator ? "observe" : null,
      lastActivityAt: now, progressNote: null, lastTool: null,
      ...(isOrchestrator && input.principal.userId && { parentUserId: input.principal.userId }),
      parentAccountId: input.principal.accountId ?? null,
      originPrincipal,
      ...(parentGrant && {
        toolCap, guardTools, policyName: profileAuthority?.policyName ?? parentGrant.policyName,
        spawnerPrincipal: { ...rawAuthority(authority).principal, isOwner: parentGrant.isOwner },
        spawnerLane: authority.lane, assignedPolicyName: authority.policyName,
        toolConstraints: uniqueAuthorities([...parentConstraints, profileAuthority]),
        parentToolCap, parentGuardTools, parentToolConstraints: uniqueAuthorities(parentConstraints),
      }),
      ...(input.provider !== undefined && { provider: input.provider }),
      ...(input.thinkingLevel !== undefined && { thinkingLevel: input.thinkingLevel }),
      ...(input.wakeOnComplete !== undefined && { wakeOnComplete: input.wakeOnComplete }),
    };
    const { child, session, forked } = this.db.createChildRun(sessionInput, {
      runId, parentSessionId: input.parentSessionId, label, task,
      runner: backend, model, status: "running", medium, accountId: telemetryInput.parentAccountId, channelId: channelId ?? null,
      threadId: threadId ?? null, cardMessageId: null, startedAt: now,
      endedAt: null, resultText: null, error: null, telemetry: telemetryInput,
    }, hasExplicitTask, forkPoint ? { leafId: forkPoint, prompt } : undefined);
    const telemetry = { ...child.telemetry };
    const abort = new AbortController();
    const profileOptions = this.profileTurnOptions(profile, input.profile, isOrchestrator, toolCap);
    const turn: ChildWork["turn"] = {
      ...profileOptions,
      ...childCeiling(telemetry),
      ...(forked && forkTurnOptions(prompt)),
      sessionKey: session.sessionKey, lane: "subagent", prompt: forked ? handoff : task, runner: backend, model: model ?? undefined,
      provider: input.provider ?? profileOptions.provider, thinkingLevel: input.thinkingLevel ?? profileOptions.thinkingLevel,
      parentSessionId: input.parentSessionId, title: label, principal, signal: abort.signal,
      originPrincipal,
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
      child, turn, parentPrincipal: { ...input.principal }, telemetry, state: { kind: "queued" },
      abort, done, resolve, reject, inbox: [], mailboxRevision: 0, pendingParentSteer: false, waitWakers: new Set(),
    };
    this.work.set(runId, work);
    this.bySession.set(child.childSessionId, work);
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
    const live = this.engine.getRunToolPolicy(ctx.runId);
    const inherited = childCeiling(this.db.getChildRunBySession(ctx.sessionId)?.telemetry);
    if (!live && !this.securityEnabled && inherited.capToolNames === undefined) return;
    const activeAuthority = this.engine.getRunToolAuthority(ctx.runId);
    const authority = activeAuthority ?? inherited.toolAuthority ?? { principal: ctx.principal, lane: ctx.lane };
    const constraints = activeAuthority ? this.engine.getRunToolConstraints(ctx.runId) : inherited.toolConstraints ?? [];
    const grant = live ?? this.engine.resolveToolAuthority(authority, constraints);
    return { ...grant, allowed: new Set(intersectTools(grant.allowed, inherited.capToolNames)),
      guarded: new Set(unionTools(grant.guarded, inherited.guardToolNames)), authority, constraints };
  }

  private sameConversationOrTree(ctx: Caller, sessionId: string): boolean {
    let session = this.db.getSessionById(sessionId);
    if (session?.conversationId === ctx.conversationId) return true;
    while (session) {
      if (session.sessionId === ctx.sessionId) return true;
      session = session.parentSessionId ? this.db.getSessionById(session.parentSessionId) : null;
    }
    return false;
  }

  assertSessionAccess(ctx: Caller, session: SessionRecord): void {
    const caller = this.callerScope(ctx);
    if (caller && !caller.isOwner && !this.sameConversationOrTree(ctx, session.sessionId)) {
      throw new Error("Target session is outside the caller's conversation and child tree");
    }
  }

  private controlAllowed(caller: RunToolGrant, ctx: Caller, sessionId: string, operation: string): boolean {
    if (!caller.allowed.has(operation) || (!caller.isOwner && !this.sameConversationOrTree(ctx, sessionId))) return false;
    const live = this.engine.getSessionToolPolicy(sessionId);
    const target = this.db.getChildRunBySession(sessionId)?.telemetry;
    const cap = target?.toolCap ?? live?.allowed;
    const storedOwner = target?.spawnerPrincipal?.isOwner;
    return cap !== undefined && (live !== undefined || typeof storedOwner === "boolean") && dominatesToolAuthority(caller, {
      allowed: new Set(cap), guarded: new Set(unionTools(target?.guardTools, live?.guarded)),
      isOwner: live?.isOwner === true || storedOwner === true,
    });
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
    if (!canDeliver()) throw new Error("Insufficient tool authority to control target run");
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
      this.assertSessionControl(caller, target.childSessionId, "resolve_orchestrator");
    }
    const receipt = this.db.resolveLedgerEntry(runId, resolution, note, { parentSessionId });
    if (!receipt) throw new Error(`Orchestrator not found: ${runId}`);
    return receipt;
  }

  private preview(text: string | null): string | null {
    const max = this.cfg.subagents.statusPreviewChars;
    return text !== null && max > 0 && text.length > max ? text.slice(0, max - 1) + "…" : text;
  }

  listStatus(parentSessionId: string, limit = this.cfg.subagents.listLimit ?? 20) {
    const now = Date.now();
    return {
      children: this.db.listChildStatus(parentSessionId, limit).map((child) => this.summary(child, now, false)),
      totalCount: this.db.countChildStatuses(parentSessionId).reduce((total, row) => total + row.count, 0),
    };
  }

  private summary(child: ChildRunRecord, now: number, full = true) {
    const live = this.work.get(child.runId);
    const telemetry = live?.telemetry ?? child.telemetry;
    const { runId, childSessionId, label, status, runner, model, resultText, error } = child;
    return {
      runId, childSessionId, label, status, runner, model,
      resultText: full ? resultText : this.preview(resultText), error: full ? error : this.preview(error),
      depth: telemetry?.depth ?? null, profile: telemetry?.profile ?? null, phase: telemetry?.phase ?? null,
      progressNote: full ? telemetry?.progressNote ?? null : this.preview(telemetry?.progressNote ?? null),
      lastTool: telemetry?.lastTool ?? null, unconsumedParentMessageCount: telemetry?.unconsumedParentMessages?.length ?? 0,
      elapsedSec: Math.max(0, ((child.endedAt ?? now) - child.startedAt) / 1000),
      lastActivitySec: Math.max(0, (now - (telemetry?.lastActivityAt ?? child.endedAt ?? child.startedAt)) / 1000),
    };
  }

  private runningSummary(child: ChildRunRecord, now: number) {
    const { runId, label, status, depth, phase, progressNote, lastTool, elapsedSec, lastActivitySec } = this.summary(child, now, false);
    return { runId, label, status, ...(depth !== null && { depth }), ...(phase !== null && { phase }),
      ...(progressNote !== null && { progressNote }), ...(lastTool !== null && { lastTool }), elapsedSec, lastActivitySec };
  }

  getStatus(parentSessionId: string, runId?: string) {
    const now = Date.now();
    const runs = runId ? [this.ownedChild(parentSessionId, runId)]
      : this.db.listChildStatus(parentSessionId, this.cfg.subagents.maxStatusHistory, true);
    return runs.filter(isLedgerOrchestrator).map((child) => {
      const workers = this.db.listChildStatus(child.childSessionId, 1).filter((worker) => worker.status === "running");
      const childCounts = { running: 0, completed: 0, failed: 0, killed: 0 };
      for (const { status, count } of this.db.countChildStatuses(child.childSessionId)) {
        if (status === "running" || status === "completed" || status === "killed") childCounts[status] = count;
        else childCounts.failed += count; // Includes runs interrupted by daemon recovery.
      }
      return {
        ...this.summary(child, now, !!runId), childCounts,
        workers: workers.map((worker) => this.summary(worker, now, false)),
      };
    });
  }

  async wait(runId: string, timeoutMs?: number, signal?: AbortSignal, requesterSessionId?: string): Promise<ChildRunRecord | null> {
    const child = this.get(runId);
    if (child && requesterSessionId !== undefined && child.parentSessionId !== requesterSessionId) {
      throw new Error(`Child run not found: ${runId}`);
    }
    if (!child || (requesterSessionId === undefined && !this.work.has(runId))) return child;
    await this.waitMany({
      requesterSessionId: requesterSessionId ?? child.parentSessionId, runIds: [runId],
      checkInSec: timeoutMs === undefined ? 0 : undefined, timeoutMs, signal,
      observer: requesterSessionId === undefined,
    });
    return this.get(runId);
  }

  async waitMany({ requesterSessionId, runId, runIds, caller, wakeOn = "all", checkInSec, timeoutMs, signal, observer }: WaitInput): Promise<WaitResult> {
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
    const requester = observer ? undefined : this.bySession.get(requesterSessionId);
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
      if (!observer && result.wakeReason !== "aborted" && !signal?.aborted
        && !requester?.abort.signal.aborted && !this.engine.activeTurnSignal(requesterSessionId)?.aborted) {
        const returned = this.db.acknowledgeChildWaitReceipts(requesterSessionId,
          completed.map(({ runId }) => runId), implicit ? "implicit_wait" : "explicit_wait");
        if (implicit) {
          const claimed = new Set(returned);
          completed = completed.filter(({ runId }) => claimed.has(runId));
        }
        for (const runId of returned) this.heldReceipts.delete(runId);
        this.ledger.suppressCompletions(returned);
      } else if (implicit) completed = [];
      const wakeReason = (result.wakeReason === "any" && !completed.length ||
        result.wakeReason === "first_error" && !completed.some(({ status }) => status !== "completed"))
        ? (stillRunning.length ? "check_in" : "completed") : result.wakeReason;
      const child = runId && wakeReason === "check_in" && stillRunning.length ? this.get(runId) : undefined;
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
      const subscriber: Subscriber = observer ? { kind: "observer", notify: wake }
        : { kind: "parentWait", sessionId: requesterSessionId, notify: wake };
      const subscriptions = [...initiallyRunning].flatMap((runId) => {
        if (!this.work.has(runId)) return [];
        let waiters = this.subscribers.get(runId);
        if (!waiters) this.subscribers.set(runId, waiters = new Set());
        waiters.add(subscriber);
        return [{ runId, waiters }];
      });
      const stopTimer = delay > 0 ? startTimer(delay, () => notify("check_in")) : undefined;
      const stopSteering = observer ? undefined : this.engine.onParkedSteer(requesterSessionId,
        (correction) => notify("parent_message", correction));
      const cleanup = () => {
        stopTimer?.();
        stopSteering?.();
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

  async message(runId: string, text: string, parentSessionId: string, orchestratorOnly = false, caller?: Caller): Promise<MessageReceipt> {
    const work = this.work.get(runId);
    const child = this.get(runId);
    const notFound = () => new Error(`${orchestratorOnly ? "Orchestrator" : "Child run"} not found: ${runId}`);
    if (!child || ((!caller || !this.callerScope(caller)) && child.parentSessionId !== parentSessionId)
      || (orchestratorOnly && !isLedgerOrchestrator(child))) throw notFound();
    if (!text.trim()) throw new Error("message is required");
    const control = caller && this.sessionControl(caller, child.childSessionId, orchestratorOnly ? "message_orchestrator" : "subagents");
    if (control?.canDeliver() === false) throw new Error("Insufficient tool authority to control target run");
    const terminal = ({ status, label, resultText, error }: ChildRunRecord): MessageReceipt => {
      if (control?.canDeliver() === false) throw new Error("Insufficient tool authority to control target run");
      return { ok: true, alreadyTerminal: true, delivered: false, runId, status, label, resultText, error };
    };
    if (child.status !== "running") return terminal(child);
    if (!work || !acceptsWork(work)) throw notFound();
    const entry: ChildWork["inbox"][number] = { text, ...control };
    work.inbox.push(entry);
    work.mailboxRevision++;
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
    const steered = await this.engine.steer(work.child.childSessionId, text, mailbox).catch(() => false);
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
    const count = this.killTree(runId, reason, caller, "terminate_orchestrator");
    if (!count) throw new Error("Orchestrator is not running");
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
    this.ledger.stop();
    const work = [...this.work.values()];
    try {
      this.stopChildren(work.map((item) => item.child.childSessionId), { status: "interrupted", error: CHILD_RESTART_ERROR });
    } finally {
      await Promise.allSettled(work.map((item) => item.done));
      await Promise.allSettled(this.ledger.pendingWakes());
    }
  }

  startLedgerSweeper(): void { this.ledger.start(); }
  sweepLedger(runIds?: readonly string[]) { return this.ledger.sweep(runIds); }
  recoverInterrupted(): Promise<void> { return this.ledger.recoverInterrupted(); }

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
      const waking = this.ledger.pendingWakes(sessions);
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

  private async execute(work: ChildWork): Promise<void> {
    let outcome: Outcome;
    let turnRunId: string | undefined;
    try {
      const result = await this.engine.runTurn(work.turn);
      turnRunId = result.runId;
      outcome = result.aborted ? { status: "failed", error: "Agent turn aborted" }
        : { status: "completed", resultText: result.text };
    } catch (err) {
      outcome = { status: "failed", error: err instanceof Error ? err.message : String(err) };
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
      if (subscriber.kind === "parentWait" && subscriber.sessionId === sessionId) return true;
    }
    return false;
  }

  private commitTerminal(work: ChildWork, outcome: Outcome, stopping: boolean, turnRunId?: string): void {
    const endedAt = Date.now();
    const inbox = this.liveInbox(work);
    const child = { ...work.child, ...outcome, endedAt, telemetry: {
      ...work.telemetry, lastActivityAt: endedAt,
      ...(outcome.status === "completed" && { phase: null, progressNote: null }),
      ...(turnRunId && { turnRunId }),
      ...(inbox.length && { unconsumedParentMessages: inbox.map(({ text }) => text),
        unconsumedParentMessageAuthors: inbox.map(({ author }) => {
          const grant = author?.();
          return grant ? authoritySnapshot(grant) : null;
        }),
      }),
    } };
    const subscribers = [...this.subscribers.get(child.runId) ?? []];
    let stored: ChildRunRecord;
    try {
      stored = this.db.upsertChildRun(child);
      work.state = { kind: "terminal" };
    } catch (cause) {
      // Keep ownership while SQLite still reports a running row. Later waits fail too.
      const failure = { cause };
      work.state = { kind: "finalizing", failure };
      work.reject(cause);
      for (const { notify } of subscribers) notify();
      throw cause;
    } finally {
      if (work.state.kind === "terminal") {
        this.work.delete(child.runId);
        this.bySession.delete(child.childSessionId);
      }
    }
    const wake = work.telemetry.wakeOnComplete && !stopping && !this.stopping
      ? () => this.ledger.scheduleCompletion(stored, work.parentPrincipal) : undefined;
    if (this.hasParentWait(subscribers, child.parentSessionId)) {
      this.heldReceipts.set(child.runId, { child: stored, wake });
    } else {
      wake?.();
    }
    work.resolve(stored);
    this.bus.emit("child.lifecycle", { type: "ended", child: stored });
    this.bus.emit("session.ephemeralEnded", { sessionId: child.childSessionId, sessionKey: work.turn.sessionKey, lane: "subagent" });
    for (const { notify } of subscribers) notify();
  }


  reportProgress(childSessionId: string, phase: string, summary: string): void {
    const work = this.bySession.get(childSessionId);
    if (!work || !acceptsWork(work)) throw new Error("Progress requires an active child run");
    if (!phase.trim() || !summary.trim()) throw new Error("phase and summary are required");
    Object.assign(work.telemetry, { phase, progressNote: summary, lastActivityAt: Date.now() });
    this.db.upsertChildRun({ ...work.child, telemetry: work.telemetry });
    this.progress(work, { type: "status", text: `[${phase}] ${summary}` }, "milestone");
  }

  private progress(work: ChildWork, event: TurnEvent, statusKind: "routine" | "milestone" = "routine"): void {
    const { runId, childSessionId, parentSessionId, label } = work.child;
    const ids = { type: "progress" as const, runId, childSessionId, parentSessionId, label };
    work.telemetry.lastActivityAt = Date.now();
    if (event.type === "tool_start" || event.type === "tool_end") work.telemetry.lastTool = event.toolName;
    if (event.type === "tool_start") {
      this.bus.emit("child.lifecycle", { ...ids, activityKind: "tool_start", toolName: event.toolName });
    } else if (event.type === "tool_end") {
      this.bus.emit("child.lifecycle", { ...ids, activityKind: "tool_end", toolName: event.toolName, isError: event.isError, durationMs: event.durationMs });
    } else if (event.type === "status") {
      this.bus.emit("child.lifecycle", { ...ids, activityKind: statusKind, statusText: event.text });
    }
  }
}
