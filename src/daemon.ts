import { randomUUID } from "node:crypto";
import { existsSync, realpathSync, watch, type FSWatcher } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import {
  ATTENTION_GATE_CAPABILITY, OBJECTIVE_JUDGE_CAPABILITY, OODA_PLUGIN_API_MINOR, OODA_PLUGIN_API_VERSION,
  TURN_COMPLETION_GATE_CAPABILITY, WORKER_COMPLETION_AUDITOR_CAPABILITY, WORKER_HEALTH_MONITOR_CAPABILITY,
  type TurnCompletionGate, type WorkerCompletionAuditor, type WorkerHealthMonitor,
} from "@unblocklabs/ooda-sdk";
import type {
  AttentionGateCapability, MediumDeliveryTarget, ObjectiveOutcomeJudge, OodaHostContext, Principal, OodaLogger, OodaMedium, OodaPluginApi, OodaService,
  ToolRelevanceScorer,
} from "@unblocklabs/ooda-sdk";
import { HttpError, LocalApiServer, type DeliverMessageInput } from "./api/server.ts";
import type { ReloadResult } from "./api/reload.ts";
import { defaultCodemodeSpillRetentionSec, directorEnabled, ensureHarnessDirs, findOwnerDirectConversation, getPackageVersion, isVerifiedOwner, loadConfig, resolveConfigPath, stateDbPath } from "./config.ts";
import { loadAuthoritySnapshot } from "./control-bundle.ts";
import { OodaEngine, parseTurnRecoveryAdmission, turnRecoveryFromError, turnRetryDelayMs, type RouteHealthEvent } from "./core/engine.ts";
import { errorMessage } from "./core/errors.ts";
import { configuredEndpointScopes } from "./core/failover.ts";
import { HarnessEventBus } from "./core/events.ts";
import { isDuration, startTimer } from "./core/timer.ts";
import { CronScheduler, DaemonDrainingError } from "./cron/scheduler.ts";
import { validateCronPolicyReferences } from "./cron/read.ts";
import { cronDeliveryTarget } from "./cron/schema.ts";
import { createCronTools } from "./cron/tools.ts";
import type { IdentitySnapshot } from "./identities.ts";
import {
  canControlObjective, captureAuthorityCeiling, createObjectivesOperatorApi, createObjectivesWakeContributor,
  createObjectiveTools, objectiveCallerFromContext, ObjectiveSteward, resolveLiveObjectiveAuthority,
  type ObjectiveDeliveryReceipt, type ObjectiveDeliveryRequest, type ObjectiveDeliveryStatus, type ObjectiveRuntimeDeps,
  type ObjectivesWakeContributor,
} from "./objectives/index.ts";
import { ObjectiveDirector, openGoalsPin } from "./objectives/director.ts";
import { loadPlugin, type PluginSkillDir } from "./plugins/loader.ts";
import { ObserveRuntime } from "./signals/index.ts";
import { PiRunner } from "./runners/pi-runner.ts";
import { startPiSpillCleanup } from "./runners/pi-spills.ts";
import { StateDb } from "./store/db.ts";
import { HARNESS_AUTHOR, isActiveObjective, originFromConversation } from "./store/objectives.ts";
import type { EnqueuePendingDeliveryInput, HealthIncidentRecord, PendingDeliveryRecord, TurnRecoveryRecord } from "./store/resilience.ts";
import { OodaTranscriptReader } from "./store/transcript-reader.ts";
import { wakeOperationId } from "./subagents/ledger-coordinator.ts";
import { OBJECTIVE_CONTROL_DENIED, SubagentManager, type StewardOrigin } from "./subagents/manager.ts";
import { createSubagentAndSessionTools, orchestratorStarter } from "./subagents/tools.ts";
import { createBuiltinTools, ProcessManager } from "./tools/builtins.ts";
import { createEventTools } from "./tools/event-tools.ts";
import { ToolPolicyResolver } from "./tool-policy.ts";
import { ToolRegistry } from "./tools/registry.ts";
import { createToolWhisperer, type ToolWhispererWakeContributor } from "./tools/whisperer.ts";
import type { CronJobRecord, CronRunRecord, OodaConfig, PluginConfig, TurnResult } from "./types.ts";
import type { DispatchAcceptedTurnInput, RunnerTurnResult } from "@unblocklabs/ooda-sdk";

export interface OodaDaemonOptions {
  configPath?: string;
  configFingerprint?: string | null;
  localOnly?: boolean;
  onCliWake?: (reply: TurnResult) => void;
}

type Reload = NonNullable<OodaService["onConfigReload"]>;
type Bound = { apiPort: number | null; apiSocket: string | null };
type Admission = { kind: "open" } | { kind: "quiesced"; leaseToken: string; expiresAt: number | null } | { kind: "stopping" };
type PluginStatus = { id: string; package: string; version: string | null; enabled: boolean; loaded: boolean };
type RpcHandler = Parameters<OodaHostContext["registerRpc"]>[1];
type OutboundDelivery = Pick<Parameters<OodaHostContext["recordOutboundIntent"]>[0],
  "operationId" | "sessionId" | "runId" | "medium" | "target">;
type Send = () => ReturnType<OodaMedium["deliver"]>;
type RpcRegistrations = {
  base: Map<string, RpcHandler>;
  reloaded?: Map<string, RpcHandler>;
  staging?: { rpcs: Map<string, RpcHandler>; capabilities: Map<string, unknown> };
};
const runtimePath = realpathSync(path.resolve(path.dirname(fileURLToPath(import.meta.url)), ".."));
/** Cadence of MCP health observation and worker re-arming (not a cap on any work). */
const DAEMON_TICK_MS = 30_000;
/**
 * Informational pending_deliveries medium for zero-model owner alerts. Routing is by the payload's delivery
 * `kind` (OWNER_DELIVERY_KINDS), never by this name: a real plugin medium called `owner-dm` keeps its own replies.
 */
const OWNER_DM_DELIVERY = "owner-dm";
/** Delivery kinds resolved to the verified owner DM at send time (`owner_notice`: rows queued by v0.0.22). */
const OWNER_DELIVERY_KINDS: ReadonlySet<string> = new Set(["health_alert", "owner_notice"]);
/** The `ooda-mcp` health capability (structural; the core never imports plugin code). */
const MCP_HEALTH_CAPABILITY = "mcp.health";
type McpNamespaceStatus = "pending" | "healthy" | "unreachable" | "registration_error";
type McpHealth = {
  degradedNamespaces(): Array<{ namespace: string; error: string; toolPrefix?: string }>;
  /** Absent namespace = removed/disabled from config (never evidence of recovery). Optional for older plugins. */
  namespaceStatuses?(): Array<{ namespace: string; toolPrefix?: string; status: McpNamespaceStatus; error?: string }>;
};
/** Fixed wording: a retry notice never echoes provider or user text. */
export const TURN_RETRY_NOTICE = "The model service is temporarily unavailable. I'll retry automatically and answer here.";
/** Fixed wording: a durable retry gave up (exhausted, replay failed, or its session went away). */
export const TURN_RETRY_FAILED_NOTICE = "Sorry — I couldn't complete my answer to your earlier message after retrying. Please send it again if you still need it.";
/** A recovery pass that claimed nothing never re-arms sooner than this (no 0 ms spin). */
const TURN_RECOVERY_MIN_REARM_MS = 1_000;
const OUTBOUND_INTENT_CONFLICT = /conflicting session, medium, target, or run ID/;
type OwnerTarget = { medium: string; target: MediumDeliveryTarget; conversationId: string | null };

/** Share the daemon's gate across HTTP, plugin ingress, and internal turn callers. */
class DaemonEngine extends OodaEngine {
  private readonly admit: () => void;

  constructor(admit: () => void, ...args: ConstructorParameters<typeof OodaEngine>) {
    super(...args);
    this.admit = admit;
  }

  override checkAdmission(): void {
    this.admit();
    super.checkAdmission();
  }
}

export class OodaDaemon {
  readonly cfg: OodaConfig;
  readonly db: StateDb;
  readonly transcripts: OodaTranscriptReader;
  readonly bus = new HarnessEventBus();
  readonly tools: ToolRegistry;
  readonly engine: OodaEngine;
  readonly subagents: SubagentManager;
  readonly steward: ObjectiveSteward;
  /** Set only in director mode, where it replaces the Steward, the outcome judge, and the ledger sweeper. */
  readonly director?: ObjectiveDirector;
  private readonly objectivesWake: ObjectivesWakeContributor;
  private readonly toolWhisperer: ToolWhispererWakeContributor;
  private warnedOwnerDeliveryMedium?: string;
  readonly observe: ObserveRuntime;
  readonly cron: CronScheduler;
  readonly api: LocalApiServer;

  private readonly options: OodaDaemonOptions;
  private readonly configPath?: string;
  private readonly bootConfig: OodaConfig;
  private configFingerprint: string | null;
  private identities: IdentitySnapshot;
  private controlBundle: ReturnType<typeof loadAuthoritySnapshot>["bundle"];
  private readonly startedAt = Date.now();
  private restartRequired: string[] = [];
  private failedPlugins: string[] = [];
  private readonly loadedPlugins: PluginStatus[] = [];
  private readonly pluginSkillDirs: PluginSkillDir[] = [];
  private readonly capabilities = new Map<string, { pluginId: string; impl: unknown }>();
  private readonly toolScorers = new Map<string, ToolRelevanceScorer>();
  private readonly pluginRpcs = new Map<string, RpcRegistrations>();
  private readonly activeRpcs = new Map<AbortController, Promise<unknown>>();
  private readonly closeEventTools: () => void;
  private readonly processes = new ProcessManager();
  private releaseLock?: () => void;
  private readonly mediums = new Map<string, OodaMedium>();
  private readonly startedMedia = new Set<OodaMedium>();
  private readonly services = new Map<string, OodaService>();
  private stopStartingService?: () => Promise<void>;
  private readonly cleanups: (() => Promise<void>)[] = [];
  /** Daemon-backed `ooda chat` under `subagents.cliOrchestration`: child-completion replies awaiting the CLI. */
  private readonly cliWakeReplies = new Map<string, RunnerTurnResult[]>();
  private readonly reloadHandlers = new Map<string, Set<Reload>>();
  private reloadTail: Promise<unknown> = Promise.resolve();
  private activeReloads = 0;
  private startPromise?: Promise<Bound>;
  private booting = false;
  private stopPromise?: Promise<void>;
  private started = false;
  private admission: Admission = { kind: "open" };
  private cancelLeaseExpiry?: () => void;
  private readonly configWatchers = new Map<string, { watcher: FSWatcher; names: Set<string> }>();
  private reloadTimer?: ReturnType<typeof setTimeout>;
  /** Drops per-session cache-shaping state (sticky prune/evict sets, static prompt snapshot). */
  private forgetSessionCaches: (sessionId: string) => void = () => {};
  private pendingWatchReload = false;
  private piSpillCleanup?: ReturnType<typeof startPiSpillCleanup>;
  // Resilience workers: durable turn retry, the delivery outbox, and the MCP health tick.
  private workersRunning = false;
  private tickTimer?: ReturnType<typeof setInterval>;
  private lastStoragePrunedAt = 0;
  private recoveryTimer?: { at: number; cancel: () => void };
  private deliveryTimer?: { at: number; cancel: () => void };
  private readonly workerTasks = new Set<Promise<unknown>>();
  private activeTurnRecoveries = 0;
  private activeDeliveries = 0;

  constructor(cfg: OodaConfig, options: OodaDaemonOptions = {}) {
    this.options = options;
    this.configPath = options.configPath;
    const snapshot = loadAuthoritySnapshot(cfg, this.configPath);
    this.cfg = cfg = snapshot.config;
    this.identities = snapshot.identities;
    this.controlBundle = snapshot.bundle;
    this.bootConfig = structuredClone(cfg);
    this.configFingerprint = options.configFingerprint ?? null;
    ensureHarnessDirs(cfg);
    this.db = new StateDb(stateDbPath(cfg), this.bus, { deferMigrate: true });
    this.transcripts = new OodaTranscriptReader(this.db.dbPath, cfg.agent.id, this.bus);
    this.tools = new ToolRegistry(cfg);
    // A resident daemon is a CLI completion sink only under `subagents.cliOrchestration`; `ooda chat` collects
    // the buffered replies through `settleCliSession`. Otherwise CLI turns act directly, as before.
    const cliWake = options.localOnly ? options.onCliWake
      : cfg.subagents.cliOrchestration === true ? (reply: RunnerTurnResult) => this.bufferCliWake(reply) : undefined;
    this.engine = new DaemonEngine(() => this.assertAdmission(), cfg, this.db, this.transcripts, this.tools,
      ({ medium, channelId }) => medium === "cli" ? cliWake !== undefined
        : !options.localOnly && !!channelId?.trim() && this.mediums.has(medium), this.policyResolver());
    this.engine.onRouteHealthEvent = (event) => this.observeRouteHealth(event);
    const piRunner = new PiRunner(cfg, this.db, this.tools);
    // Compaction or a principal/grant change stripped persisted wake blocks: re-emit them on the next turn.
    piRunner.onWakeContextReset = (sessionId) => {
      this.objectivesWake.forget(sessionId);
      this.observe.situation.forget(sessionId);
      this.toolWhisperer.forget(sessionId);
    };
    // A compacted prefix is rebuilt anyway: let the next turn re-read the static prompt too.
    piRunner.onCompaction = (sessionId) => this.engine.forgetPromptSnapshot(sessionId);
    this.forgetSessionCaches = (sessionId) => {
      piRunner.forgetSession(sessionId);
      this.engine.forgetPromptSnapshot(sessionId);
    };
    this.engine.registerRunner(piRunner);
    this.tools.registerMany(createBuiltinTools(cfg, this.processes, this.pluginSkillDirs));
    const l2 = createEventTools(this.db.dbPath);
    this.closeEventTools = l2.close;
    this.tools.registerMany(l2.tools);
    this.subagents = new SubagentManager(cfg, this.db, this.engine, this.bus, async (medium, target, text, { sessionId, runId }) => {
      const adapter = this.mediums.get(medium);
      if (!adapter) return;
      const intent = { operationId: wakeOperationId(runId), sessionId, runId, medium, target };
      return this.deliverWithIntent(intent, () => adapter.deliver(target, text, { runId, operationId: intent.operationId }));
    }, cliWake);
    this.tools.registerMany(createSubagentAndSessionTools(this.subagents, this.engine, this.transcripts, cfg));
    piRunner.onModelRequest = (sessionId) => this.subagents.noteModelRequest(sessionId);
    piRunner.completionGate = () => this.capabilities.get(TURN_COMPLETION_GATE_CAPABILITY)?.impl as TurnCompletionGate | undefined;
    this.tools.observeToolResults((name, params, ctx, result) => this.subagents.observeToolResult(name, params, ctx, result));
    this.subagents.completionAuditor = () =>
      this.capabilities.get(WORKER_COMPLETION_AUDITOR_CAPABILITY)?.impl as WorkerCompletionAuditor | undefined;
    this.subagents.workerMonitor = () => this.capabilities.get(WORKER_HEALTH_MONITOR_CAPABILITY)?.impl as WorkerHealthMonitor | undefined;
    this.steward = new ObjectiveSteward({
      cfg: () => this.cfg,
      db: this.db,
      engine: this.engine,
      identities: () => this.identities,
      policyResolver: () => this.policyResolver(),
      isQuiescing: () => this.isQuiesced(),
      getActiveConversationIds: () => this.engine.activeConversationIds(),
      getJudgeCapability: () => this.capabilities.get(OBJECTIVE_JUDGE_CAPABILITY)?.impl as ObjectiveOutcomeJudge | undefined,
      deliverToTarget: (req) => this.deliverObjective(req),
      onSessionArchived: (sessionId) => {
        this.objectivesWake.forget(sessionId); this.observe.situation.forget(sessionId); this.toolWhisperer.forget(sessionId);
        this.forgetSessionCaches(sessionId);
      },
      armProposedWatches: (objective, proposals) => this.observe.watches.armProposed(objective, proposals),
    });
    // Boot-only: a reload never switches a running daemon between the two goal lifecycles.
    this.director = directorEnabled(cfg) ? new ObjectiveDirector({ cfg, db: this.db, engine: this.engine, subagents: this.subagents,
      canDispatch: () => !this.isQuiesced() && cfg.objectives.enabled,
      isStopping: () => this.admission.kind === "stopping",
      queueReply: (reply) => {
        this.db.enqueuePendingDelivery(reply);
        this.scheduleDeliveries();
      } }) : undefined;
    this.subagents.onDirectedRunEnded = (child) => this.director?.runEnded(child);
    piRunner.decisionGuard = (runId) => this.director?.guard(runId);
    piRunner.compactionPin = (sessionId, conversationId) => openGoalsPin(cfg, this.db, sessionId, conversationId);
    const objectiveDeps: ObjectiveRuntimeDeps = {
      cfg: () => this.cfg,
      db: this.db,
      identities: () => this.identities,
      policyResolver: () => this.policyResolver(),
      runAuthority: this.engine,
      stewardScope: this.steward.stewardScope,
    };
    this.objectivesWake = createObjectivesWakeContributor(objectiveDeps);
    // A root work turn the completion gate released unfinished becomes an Objective, so the Steward follows up.
    if (!this.director) this.engine.onUnfinishedTurn = (ctx, goal, verdict, jobId) => {
      const { objectives, subagents: { labelMaxWords, labelMaxChars } } = this.cfg;
      const conversation = this.db.getConversation(ctx.conversationId);
      if (!objectives.enabled || !conversation || !goal.trim()) return;
      // A cron job's objective follows its objective mode, and is one per job: isolated runs each get a fresh conversation.
      const cronJobId = ctx.lane === "cron" ? jobId : undefined;
      if (cronJobId !== undefined) {
        if ((this.db.getCronJob(cronJobId)?.objectiveMode ?? objectives.cron.mode) === "off") return;
        if (this.db.listObjectives({ statuses: ["open", "blocked"], includeParked: true, cronJobId }).length) return;
      }
      // One tracked goal per conversation: an open objective here already has the Steward's attention.
      if (this.db.listObjectives({ statuses: ["open", "blocked"], includeParked: true, conversationId: ctx.conversationId }).length) return;
      const caller = objectiveCallerFromContext(objectiveDeps, ctx);
      if (caller.stewardObjectiveIds) return;
      const words = goal.match(/[\p{L}\p{N}][^\s]*/gu) ?? [];
      const title = words.slice(0, labelMaxWords || undefined).join(" ").slice(0, labelMaxChars || undefined) || "Unfinished request";
      const now = Date.now();
      this.db.createObjective({
        source: "manual", title, objective: goal, status: verdict.outcome === "blocked" ? "blocked" : "open",
        ...(cronJobId !== undefined && { cronJobId }),
        ...originFromConversation(conversation), originPrincipal: ctx.principal,
        authorityCeiling: captureAuthorityCeiling(caller.toolAuthority, caller.toolConstraints, caller.grant),
        nextCheckAt: now + objectives.steward.initialCheckDelaySec * 1000, author: HARNESS_AUTHOR, now,
      });
    };
    this.engine.registerWakeContributor(this.objectivesWake);
    this.observe = new ObserveRuntime({
      db: this.db, bus: this.bus, cfg: () => this.cfg, identities: () => this.identities, objectiveDeps,
      wakeObjectives: () => this.director ? this.director.drain() : this.steward.poke(),
      getGate: () => this.capabilities.get(ATTENTION_GATE_CAPABILITY)?.impl as AttentionGateCapability | undefined,
      escalate: (operationId, text) => this.enqueueOwnerAlert(operationId, text, Date.now()),
    });
    this.engine.registerWakeContributor(this.observe.situation);
    this.toolWhisperer = createToolWhisperer({
      cfg: () => this.cfg,
      tools: this.tools,
      getScorer: () => this.toolScorers.values().next().value,
      getRunCodemode: (runId) => this.engine.getRunCodemode(runId),
      getRunRunner: (runId) => this.engine.getRunRunner(runId),
      getRunDeclaredTools: (runId) => this.engine.getRunDeclaredTools(runId),
    });
    this.engine.registerWakeContributor(this.toolWhisperer);
    // Wake dedupe trusts only what a committed turn persisted; an aborted turn re-emits next time.
    this.engine.onTurnCommitted = (sessionId, runId) => {
      this.objectivesWake.confirm(sessionId, runId);
      this.observe.situation.confirm(sessionId, runId);
      this.toolWhisperer.confirm(sessionId, runId);
      this.director?.committed(runId);
    };
    this.bus.on("session.ephemeralEnded", ({ sessionId }) => {
      this.objectivesWake.forget(sessionId);
      this.observe.situation.forget(sessionId);
      this.toolWhisperer.forget(sessionId);
      this.forgetSessionCaches(sessionId);
    });
    // A human message is a check-in reply only for objectives in that conversation the speaker may control.
    this.engine.canControlObjectiveForIngress = (ctx, objective) =>
      canControlObjective(objectiveCallerFromContext(objectiveDeps, ctx), objective);
    this.tools.registerMany(createObjectiveTools({
      ...objectiveDeps,
      orchestrators: { start: orchestratorStarter(this.subagents, this.engine, cfg), runs: this.subagents,
        denial: (name, params, ctx) => this.engine.actionDenial(name, params, ctx) },
      watches: this.observe.watches,
      onCancelObjective: async (objectiveId, reason, ctx) => {
        this.subagents.cancelActiveRunsForObjective(objectiveId, reason, ctx ?? undefined);
      },
      onRecordChildOutcome: (runId, declaration, turnRunId) => {
        this.subagents.recordChildOutcomeDeclaration(runId, declaration, turnRunId);
      },
    }));
    this.subagents.hasJudgeCapability = () => Boolean(this.capabilities.get(OBJECTIVE_JUDGE_CAPABILITY)?.impl);
    if (!this.director) this.subagents.onChildTerminalForJudge = (child, objective, declaredOutcome, gate) => {
      void this.steward.judgeTerminalRun({
        runId: child.runId,
        objectiveId: objective.objectiveId,
        expectedVersion: objective.version,
        runStatus: child.status,
        resultText: child.resultText,
        error: child.error,
        lastPhase: child.telemetry?.phase ?? null,
        progressNote: child.telemetry?.progressNote ?? null,
        declaredOutcome,
        gate,
      });
    };
    this.subagents.assertObjectiveControl = (ctx, objective) => {
      const caller = objectiveCallerFromContext(objectiveDeps, ctx);
      if (!canControlObjective(caller, objective)) {
        throw new Error(OBJECTIVE_CONTROL_DENIED);
      }
    };
    this.subagents.resolveStewardOrigin = (ctx, objectiveId): StewardOrigin | undefined => {
      const scope = this.steward.stewardScope(ctx.sessionKey);
      if (!scope) return undefined;
      if (!objectiveId || !scope.has(objectiveId)) {
        throw new Error("A steward turn may only spawn an orchestrator for an assigned objectiveId");
      }
      const objective = this.db.getObjective(objectiveId);
      if (!objective || !isActiveObjective(objective)) {
        throw new Error(`Objective ${objectiveId} is not active`);
      }
      // Someone else moved the objective on since this steward check claimed it: act on fresh state next sweep.
      if (this.steward.stewardClaimedVersion(ctx.sessionKey, objectiveId) === undefined
        || this.steward.stewardClaimIsStale(ctx.sessionKey, objective)) {
        throw new Error(`Objective ${objectiveId} changed since this steward check; skipping`);
      }
      const authority = resolveLiveObjectiveAuthority(this.cfg, this.policyResolver(), this.identities, objective);
      if (!authority) throw new Error(`Objective ${objectiveId} has no live authority`);
      // Route by durable conversation_id: the newest active *root* there, or a fresh root minted on that exact
      // conversation when every earlier root was archived (rotated). Never a child session.
      const originSession = this.db.getLatestActiveRootSessionForConversation(objective.originConversationId)
        ?? this.db.mintRootSessionForConversation(objective.originConversationId, { title: "Objective origin" });
      if (originSession.conversationId !== objective.originConversationId || originSession.parentSessionId !== null) {
        throw new Error(`Objective ${objectiveId} has no active origin session`);
      }
      const { outreachPolicy } = this.cfg.objectives.steward;
      const sessionKey = ctx.sessionKey;
      return {
        suppressOriginWake: outreachPolicy === "owner_only" || outreachPolicy === "none",
        onSpawned: () => this.steward.recordStewardAction(sessionKey, objectiveId),
        parentSessionId: originSession.sessionId,
        originConversationId: objective.originConversationId,
        principal: objective.originPrincipal,
        originPrincipal: objective.originPrincipal,
        authorityCeiling: captureAuthorityCeiling(authority.toolAuthority, authority.toolConstraints, authority.grant),
        isOwner: authority.grant.isOwner,
      };
    };
    this.cron = new CronScheduler(cfg, this.db, this.engine, (job, run, text, signal, turnRunId) =>
      this.deliverCron(job, run, text, signal, turnRunId), this.bus,
      async (id, target, signal) => this.cronMedium(id).previewDelivery?.(target, { signal }), () => this.isQuiesced());
    // A deleted, disabled, or opted-out cron job closes its objective; stop any attempt still working on it.
    this.cron.onCronObjectiveClosed = (objectiveId, reason) => {
      this.subagents.cancelActiveRunsForObjective(objectiveId, reason);
    };
    this.cron.onRunSettled = (job, run) => { this.observe.emitCronRun(job, run); };
    if (cfg.cron.enabled) this.tools.registerMany(createCronTools(this.cron, cfg, (sessionKey) => this.steward.stewardCronJobs(sessionKey)));
    this.api = new LocalApiServer(cfg, this.engine, this.db, this.transcripts, {
      reloadConfig: options.configPath ? () => this.reloadConfig() : undefined,
      quiesce: (options) => this.quiesce(options),
      unquiesce: (options) => this.unquiesce(options),
      signals: this.observe.signals,
      cron: this.cron,
      subagents: { sweepLedger: () => {
        this.assertAdmission();
        return this.subagents.sweepLedger();
      } },
      objectives: this.objectivesOperatorApi(),
      getStatus: () => this.status(),
      settleCliSession: (sessionId) => this.settleCliSession(sessionId),
      getPublicStatus: () => ({ ok: true, agent: this.cfg.agent.id, version: getPackageVersion(), pid: process.pid,
        uptimeSec: Math.floor((Date.now() - this.startedAt) / 1000) }),
      toolCatalog: () => this.tools.catalog(),
      invokePluginRpc: (pluginId, method, params, requestSignal) => this.invokePluginRpc(pluginId, method, params, requestSignal),
      deliverMessage: (input) => this.deliverMessage(input),
      onHealthIncidentClosed: (closed) => this.observe.emitHealthIncident(closed, "recovered"),
    });
    this.wireChildObservations();
  }

  private bufferCliWake(reply: RunnerTurnResult): void {
    const replies = this.cliWakeReplies.get(reply.sessionId) ?? [];
    replies.push(reply);
    this.cliWakeReplies.set(reply.sessionId, replies);
  }

  /** Wait for a CLI session's children (and their wakes) to settle, then hand over the buffered wake replies. */
  async settleCliSession(sessionId: string): Promise<RunnerTurnResult[]> {
    if (this.options.localOnly || this.bootConfig.subagents.cliOrchestration !== true) return [];
    await this.subagents.settleSession(sessionId);
    const replies = this.cliWakeReplies.get(sessionId) ?? [];
    this.cliWakeReplies.delete(sessionId);
    return replies;
  }

  private cachedPolicy?: {
    identities: IdentitySnapshot;
    toolPolicies: OodaConfig["toolPolicies"];
    toolAccess: OodaConfig["toolAccess"];
    surfaceCeilings: OodaConfig["surfaceCeilings"];
    subagents: OodaConfig["subagents"];
    cron: OodaConfig["cron"];
    api: OodaConfig["api"];
    plugins: OodaConfig["plugins"];
    resolver: ToolPolicyResolver;
  };

  private policyResolver(cfg = this.cfg, identities = this.identities): ToolPolicyResolver {
    if (cfg === this.cfg && identities === this.identities) {
      const cached = this.cachedPolicy;
      if (
        cached &&
        cached.identities === identities &&
        cached.toolPolicies === cfg.toolPolicies &&
        cached.toolAccess === cfg.toolAccess &&
        cached.surfaceCeilings === cfg.surfaceCeilings &&
        cached.subagents === cfg.subagents &&
        cached.cron === cfg.cron &&
        cached.api === cfg.api &&
        cached.plugins === cfg.plugins
      ) {
        return cached.resolver;
      }
      const resolver = new ToolPolicyResolver(cfg, identities, () => this.tools.catalog());
      this.cachedPolicy = {
        identities,
        toolPolicies: cfg.toolPolicies,
        toolAccess: cfg.toolAccess,
        surfaceCeilings: cfg.surfaceCeilings,
        subagents: cfg.subagents,
        cron: cfg.cron,
        api: cfg.api,
        plugins: cfg.plugins,
        resolver,
      };
      return resolver;
    }
    return new ToolPolicyResolver(cfg, identities, () => this.tools.catalog());
  }

  startupSummary() {
    return {
      version: getPackageVersion(),
      pluginVersions: Object.fromEntries(this.loadedPlugins.filter((plugin) => plugin.loaded).map((plugin) => [plugin.id, plugin.version])),
      toolsRegistered: this.tools.list().length,
    };
  }

  status() {
    const { cfg } = this;
    return {
      ok: true,
      agent: cfg.agent.id,
      backend: cfg.runtime.backend,
      model: cfg.runtime.model,
      activeConversations: this.engine.queue.activeKeys(),
      sessionsCount: this.db.countSessions(),
      cronJobsCount: this.db.listCronJobs(true).length,
      unresolvedOrchestrators: this.db.countUnresolvedOrchestrators(),
      toolsRegistered: this.tools.list().length,
      mediums: [...this.mediums.keys()],
      cronEnabled: cfg.cron.enabled,
      version: getPackageVersion(),
      pid: process.pid,
      uptimeSec: Math.floor((Date.now() - this.startedAt) / 1000),
      runtimePath,
      configPath: this.configPath ?? null,
      configFingerprint: this.configFingerprint,
      identityFingerprint: this.identities.identityFingerprint,
      identityFiles: this.identities.identityFiles.length,
      controlBundleVersion: this.controlBundle.version,
      controlBundleFingerprint: this.controlBundle.fingerprint,
      restartRequired: [...this.restartRequired],
      failedPlugins: [...this.failedPlugins],
      plugins: this.loadedPlugins.map((plugin) => ({ ...plugin })),
      ...this.backgroundWork(),
      activeTurns: this.engine.listActiveTurns(),
      quiescing: this.isQuiesced(),
      schemaVersion: this.db.getSchemaVersion(),
      // Operational health: authenticated /status only (public /health and anonymous /status never include it).
      ...this.resilienceStatus(),
      observe: this.observe.status(),
    };
  }

  /** Degraded routes/MCP servers, open incidents, durable retry and delivery queues, and the heartbeat schedule. */
  resilienceStatus() {
    const recoveries = this.db.listTurnRecoveries({ states: ["pending", "running", "needs_review"] });
    return {
      degradedComponents: this.degradedComponents(),
      healthIncidents: this.db.listHealthIncidents({ openOnly: true }).map(({ scopeKey, episode, component, reason, failures, openedAt }) =>
        ({ scopeKey, episode, component, reason, failures, openedAt })),
      pendingTurnRecoveries: recoveries.filter(({ state }) => state !== "needs_review").length,
      turnRecoveriesNeedingReview: recoveries.filter(({ state }) => state === "needs_review").length,
      pendingDeliveries: this.db.countPendingDeliveries(["pending", "delivering"]),
      // Ambiguous sends on non-idempotent media: never retried (a retry could double-post); reconcile out of band.
      unknownDeliveries: this.db.countPendingDeliveries(["unknown"]),
      heartbeatStatus: this.cron.heartbeatStatus(),
    };
  }

  private degradedComponents(): Array<{ component: string; scopeKey: string; reason: string | null; since: number | null }> {
    const routes = this.db.listRouteHealth({ unhealthyOnly: true }).map(({ scopeKey, reason, firstFailureAt }) =>
      ({ component: scopeKey, scopeKey, reason, since: firstFailureAt }));
    const mcp = this.mcpHealth()?.degradedNamespaces() ?? [];
    const incidents = new Map(this.db.listHealthIncidents({ activeOnly: true })
      .map((incident) => [incident.scopeKey, incident]));
    // MCP errors can carry server output: report a fixed reason, never the raw text.
    return [...routes, ...mcp.map(({ namespace }) => ({
      component: `mcp:${namespace}`, scopeKey: `mcp:${namespace}`, reason: "mcp_unreachable",
      since: incidents.get(`mcp:${namespace}`)?.firstFailureAt ?? null,
    }))];
  }

  private backgroundWork() {
    return {
      runningChildRuns: this.db.countRunningChildRuns(),
      runningCronRuns: this.cron.runningCount(),
      pendingIngress: this.engine.pendingAdmissions,
      activeRpcs: this.activeRpcs.size,
      activeReloads: this.activeReloads,
      pendingWakes: this.subagents.pendingWakeCount,
      pendingObjectives: this.steward.pendingCount,
      // Resilience workers report only while busy, so an idle daemon's quiesce/status shape is unchanged.
      ...(this.activeTurnRecoveries > 0 && { activeTurnRecoveries: this.activeTurnRecoveries }),
      ...(this.activeDeliveries > 0 && { activeDeliveries: this.activeDeliveries }),
    };
  }

  private isQuiesced(): boolean {
    if (this.admission.kind === "quiesced" && this.admission.expiresAt !== null && Date.now() >= this.admission.expiresAt) {
      this.reopenAdmission();
    }
    return this.admission.kind !== "open";
  }

  private reopenAdmission(): void {
    this.cancelLeaseExpiry?.();
    this.cancelLeaseExpiry = undefined;
    this.admission = { kind: "open" };
    this.flushWatchReload();
    // Work held during maintenance resumes now, not on the next tick.
    this.scheduleTurnRecovery();
    this.scheduleDeliveries();
    if (this.started) this.director?.resume();
  }

  private assertAdmission(): void {
    if (this.isQuiesced()) throw new DaemonDrainingError();
  }

  quiesce({ leaseMs = 30_000, leaseToken, stopPid }: { leaseMs?: number; leaseToken?: string; stopPid?: number } = {}) {
    if (this.admission.kind === "stopping") throw new DaemonDrainingError();
    if (!isDuration(leaseMs)) throw new Error("leaseMs must be a non-negative timer duration (0 = no expiry)");
    if (leaseMs === 0 && !leaseToken?.trim()) throw new Error("leaseToken is required when leaseMs is 0");
    const held = this.isQuiesced();
    const work = this.backgroundWork();
    const activeTurns = this.engine.listActiveTurns().length;
    // A stop handoff must promote the lease already held by this owner, not
    // acquire a new lease on a replacement daemon or after the original expired.
    if ((stopPid !== undefined && (stopPid !== process.pid || leaseMs !== 0 || !held)) ||
      (held && this.admission.kind === "quiesced" && leaseToken !== this.admission.leaseToken) ||
      activeTurns || Object.values(work).some((count) => count > 0)) {
      return { ok: false, busy: true, activeTurns, ...work } as const;
    }
    leaseToken ??= randomUUID();
    this.cancelLeaseExpiry?.();
    const admission = this.admission = { kind: "quiesced", leaseToken, expiresAt: leaseMs > 0 ? Date.now() + leaseMs : null };
    this.cancelLeaseExpiry = leaseMs > 0 ? startTimer(leaseMs, () => {
      if (this.admission === admission) this.reopenAdmission();
    }) : undefined;
    return { ok: true, quiesced: true, leaseMs, leaseToken,
      ...(stopPid === undefined ? {} : { stopFence: { pid: stopPid, token: leaseToken } }),
    } as const;
  }

  unquiesce({ leaseToken }: { leaseToken?: string } = {}) {
    if (this.admission.kind === "stopping") throw new DaemonDrainingError();
    if (this.isQuiesced() && this.admission.kind === "quiesced" && this.admission.leaseToken !== leaseToken) {
      return { ok: false, quiesced: true, error: "quiesce_lease_mismatch" } as const;
    }
    this.reopenAdmission();
    return { ok: true, quiesced: false } as const;
  }

  private async invokePluginRpc(pluginId: string, method: string, params: unknown, requestSignal?: AbortSignal) {
    this.assertAdmission();
    const registrations = this.pluginRpcs.get(pluginId);
    const handler = registrations?.reloaded?.get(method) ?? registrations?.base.get(method);
    if (!handler) return;
    const controller = new AbortController();
    const signal = requestSignal ? AbortSignal.any([controller.signal, requestSignal]) : controller.signal;
    const handling = Promise.resolve().then(() => {
      signal.throwIfAborted();
      return handler(params, { signal });
    });
    this.activeRpcs.set(controller, handling);
    try { return { result: await handling }; }
    finally { this.activeRpcs.delete(controller); }
  }

  private cronMedium(id: string): OodaMedium {
    const medium = this.mediums.get(id);
    if (!medium) throw new Error(`No medium registered: ${id}`);
    return medium;
  }

  private wireChildObservations(): void {
    this.bus.on("child.lifecycle", (event) => {
      const { runId, childSessionId, parentSessionId, label } = event.type === "progress" ? event : event.child;
      const info = {
        kind: "child_run" as const, agentId: this.cfg.agent.id, runId, childSessionId, parentSessionId, label, timestampMs: Date.now(),
      };
      if (event.type === "progress") {
        const { toolName, isError, durationMs } = event;
        this.engine.observe({ ...info, phase: "progress", toolName, isError, durationMs });
        return;
      }
      const { status, startedAt, endedAt } = event.child;
      const phase = event.type === "spawned" ? "spawned" : status;
      if (phase === "running") return;
      this.engine.observe({
        ...info, phase, isError: phase === "failed", durationMs: endedAt === null ? undefined : endedAt - startedAt,
      });
    });
  }

  private async deliverCron(job: CronJobRecord, run: CronRunRecord, text: string, signal: AbortSignal, turnRunId?: string): Promise<void> {
    const medium = job.deliveryMedium;
    const target = cronDeliveryTarget(job);
    if (!medium || !target) throw new Error("Cron announcement requires a medium and channel");
    const adapter = this.cronMedium(medium);
    // The turn already posted to this exact destination (e.g. with the `message` tool): announcing would repeat it.
    // Aliases are resolved only when the turn committed a post on this medium; other destinations still get the summary.
    const sessionId = run.sessionId;
    if (turnRunId !== undefined && sessionId && this.transcripts.listOutboundIntents({ runId: turnRunId, sessionId })
      .some((intent) => intent.medium === medium && intent.status === "committed")) {
      const resolved = await adapter.previewDelivery?.(target, { signal }).catch(() => undefined);
      if ([target, resolved].some((dest) => dest && this.db.hasSurvivingAnswerDelivery(sessionId, turnRunId, medium, dest))) return;
    }
    const source = turnRunId === undefined ? {} : { runId: turnRunId };
    const intent = {
      operationId: `cron:${run.id}`, sessionId: run.sessionId ?? this.db.ensureSession({
        sessionKey: `cron:${job.id}:deliveries`, lane: "cron", principal: { medium: "cron", chatType: "internal" },
      }).sessionId,
      ...source, medium, target,
    };
    await this.deliverWithIntent(intent, () => adapter.deliver(target, text, { signal, ...source }));
  }

  private async deliverWithIntent(intent: OutboundDelivery, send: Send) {
    this.db.recordOutboundIntent({ ...intent, status: "in_flight" });
    let receipt: Awaited<ReturnType<Send>>;
    try {
      receipt = await send();
    } catch (err) {
      this.db.recordOutboundIntent({ ...intent, status: "unknown" });
      throw err;
    }
    this.db.recordOutboundIntent({ ...intent, status: "committed", platformReceipt: { action: "send", hasText: true, ...receipt } });
    return receipt;
  }

  /**
   * Operator send (`ooda message send`): one post through a registered medium under an outbound intent. A reused
   * operation ID (an outbound intent or an outbox row) is rejected, never re-posted, except an `unknown` send on a
   * medium that dedupes by operation ID. Tracked as an active RPC, so quiesce waits and shutdown aborts it.
   */
  async deliverMessage(input: DeliverMessageInput) {
    this.assertAdmission();
    const { medium, channelId, text } = input;
    if (!medium?.trim() || !channelId?.trim() || !text?.trim()) throw new HttpError(400, "medium, channelId and text are required");
    const adapter = this.mediums.get(medium);
    if (!adapter) throw new HttpError(404, `No medium registered: ${medium}`);
    // Aborted before dispatch: nothing was sent, so record no intent (an in_flight row would read as unknown forever).
    if (input.signal?.aborted) throw new HttpError(499, "client_disconnected");
    const operationId = input.operationId?.trim() || `cli:deliver:${randomUUID()}`;
    const target: MediumDeliveryTarget = {
      channelId, ...(input.threadId && { threadId: input.threadId }), ...(input.accountId && { accountId: input.accountId }),
    };
    const intent = this.db.getOutboundIntent(operationId);
    const queued = this.db.getPendingDelivery(operationId);
    // Only a medium that dedupes by operation ID may retry an ambiguous send, and only to the same destination.
    const retryable = intent?.status === "unknown" && adapter.supportsIdempotentDelivery === true
      && intent.medium === medium && isDeepStrictEqual(intent.target, target);
    if ((intent && !retryable) || queued) {
      const priorStatus = intent?.status ?? queued!.state;
      throw new HttpError(409, `Operation ${operationId} is already ${priorStatus}; not resent`,
        { code: "DUPLICATE_OPERATION_ID", priorStatus });
    }
    const { sessionId } = this.db.ensureSession({
      // An internal principal: never the interactive CLI user's direct conversation.
      sessionKey: `cli:deliver:${medium}:${channelId}`, lane: "cli", principal: { medium: "cli", userId: "cli:deliver", chatType: "internal" },
    });
    const controller = new AbortController();
    const signal = input.signal ? AbortSignal.any([controller.signal, input.signal]) : controller.signal;
    const sending = this.deliverWithIntent({ operationId, sessionId, medium, target },
      () => adapter.deliver(target, text, { signal, operationId }));
    this.activeRpcs.set(controller, sending);
    try { return { operationId, medium, target, receipt: await sending }; }
    finally { this.activeRpcs.delete(controller); }
  }

  private objectivesOperatorApi() {
    const api = createObjectivesOperatorApi({
      db: this.db,
      sweep: async () => {
        this.assertAdmission();
        return this.director ? this.director.drain() : this.steward.sweep();
      },
      onCancelObjective: async (objectiveId, reason) => {
        this.subagents.cancelActiveRunsForObjective(objectiveId, reason);
      },
    });
    return {
      ...api,
      close: (...args: Parameters<typeof api.close>) => {
        this.assertAdmission();
        return api.close(...args);
      },
    };
  }

  private isVerifiedOwner(principal: Principal): boolean {
    return isVerifiedOwner(this.cfg, this.identities, principal);
  }

  /** The configured `ownerDelivery` when its medium is registered; otherwise warns (once per medium) and yields none. */
  private ownerDeliveryOverride(): OodaConfig["ownerDelivery"] {
    const configured = this.cfg.ownerDelivery;
    if (!configured || this.mediums.has(configured.medium)) return configured;
    if (this.warnedOwnerDeliveryMedium !== configured.medium) {
      this.warnedOwnerDeliveryMedium = configured.medium;
      console.warn(`[owner delivery] ownerDelivery.medium "${configured.medium}" is not registered; using the verified owner DM`);
    }
    return undefined;
  }

  /** Where owner-routed sends go: a usable configured `ownerDelivery`, else the newest verified owner DM. */
  private findOwnerTarget(): OwnerTarget | null {
    const verified = this.db.listVerifiedDirectConversations();
    const configured = this.ownerDeliveryOverride();
    if (configured) {
      const { medium, channelId, threadId, accountId } = configured;
      // A DM at the configured target still receives the Steward's reply mirror.
      const dm = verified.find(({ conversation: c }) => c.medium === medium && c.nativeChannelId === channelId
        && (c.threadId ?? undefined) === threadId && (accountId === undefined || c.accountId === accountId));
      return { medium, target: { channelId, ...(threadId && { threadId }), ...(accountId && { accountId }) },
        conversationId: dm?.conversation.conversationId ?? null };
    }
    const dm = findOwnerDirectConversation(verified, (principal) => this.isVerifiedOwner(principal), (medium) => this.mediums.has(medium));
    return dm ? { medium: dm.medium, conversationId: dm.conversationId,
      target: { channelId: dm.nativeChannelId!, threadId: dm.threadId, accountId: dm.accountId } } : null;
  }

  private async deliverObjective(req: ObjectiveDeliveryRequest): Promise<ObjectiveDeliveryStatus | ObjectiveDeliveryReceipt> {
    const existing = this.db.getOutboundIntent(req.operationId);
    if (existing?.status === "committed") {
      // Not resent; still report where it landed so the Steward's reply mirror runs (idempotently) after a crash.
      return { status: "already_committed", conversationId: this.committedDestination(req, existing) };
    }
    if (existing?.status === "unknown" || existing?.status === "in_flight") return "unknown";
    // Aborted before dispatch: nothing was sent, so record no intent (an in_flight row would read as unknown forever).
    if (req.signal.aborted) return "unreachable";
    let medium = req.medium;
    let target = req.target;
    // The conversation the message lands in, so a committed Steward reply can be mirrored into its transcript.
    let destination: string | null = req.route === "origin" ? req.conversationId : null;
    if (req.route === "owner") {
      const first = req.objectives[0];
      const originMatchesDest = Boolean(first && first.originPrincipal
        && ((first.originPrincipal.channelId != null && first.originPrincipal.channelId === first.originChannelId)
          || (first.originPrincipal.userId != null && first.originPrincipal.userId === this.db.getConversation(first.originConversationId)?.nativePeerId)));
      const originIsOwnerDm = Boolean(first && first.originChatType === "direct"
        && first.originMedium && first.originChannelId && this.mediums.has(first.originMedium)
        && first.originPrincipal?.medium === first.originMedium && originMatchesDest && this.isVerifiedOwner(first.originPrincipal));
      // An explicit, usable ownerDelivery wins; otherwise a reply stays in the owner DM it came from.
      if (originIsOwnerDm && first && !this.ownerDeliveryOverride()) {
        medium = first.originMedium;
        target = { channelId: first.originChannelId!, threadId: first.originThreadId, accountId: first.originAccountId };
        destination = first.originConversationId;
      } else {
        const ownerTarget = this.findOwnerTarget();
        if (!ownerTarget) return "unreachable";
        medium = ownerTarget.medium;
        target = ownerTarget.target;
        destination = ownerTarget.conversationId;
      }
    }
    if (!medium || !target) return "unreachable";
    const adapter = this.mediums.get(medium);
    if (!adapter) return "unreachable";
    const sessionId = req.source?.sessionId
      ?? this.db.getLatestActiveSessionForConversation(req.conversationId)?.sessionId
      ?? this.db.ensureSession({
        sessionKey: `objective-delivery:${req.conversationId}`,
        lane: "heartbeat",
        principal: { medium: "heartbeat", chatType: "internal", isBot: true },
      }).sessionId;
    try {
      await this.deliverWithIntent(
        { operationId: req.operationId, sessionId, ...(req.source?.runId && { runId: req.source.runId }), medium, target },
        () => adapter.deliver(target!, req.text, { signal: req.signal, operationId: req.operationId,
          ...(req.source?.runId && { runId: req.source.runId }) }),
      );
      return { status: "committed", conversationId: destination };
    } catch (err) {
      if (this.db.getOutboundIntent(req.operationId)?.status === "unknown") {
        console.warn(`[objective delivery] ${req.operationId} failed with unknown outcome:`, errorMessage(err));
        return "unknown";
      }
      throw err;
    }
  }

  /** The conversation an already-committed objective delivery landed in (from its recorded intent target). */
  private committedDestination(req: ObjectiveDeliveryRequest,
    intent: { medium: string; target: MediumDeliveryTarget }): string | null {
    if (req.route === "origin") return req.conversationId;
    const first = req.objectives[0];
    const same = (medium: string | null | undefined, channelId: string | null | undefined, threadId?: string | null,
      accountId?: string | null) => medium === intent.medium && channelId === intent.target.channelId
      && (threadId ?? null) === (intent.target.threadId ?? null) && (accountId ?? null) === (intent.target.accountId ?? null);
    if (first && same(first.originMedium, first.originChannelId, first.originThreadId, first.originAccountId)) return first.originConversationId;
    const owner = this.findOwnerTarget();
    return owner && same(owner.medium, owner.target.channelId, owner.target.threadId, owner.target.accountId) ? owner.conversationId : null;
  }

  private resolvedPluginConfig(plugin: PluginConfig, runtime = this.cfg.runtime): Record<string, unknown> {
    // Preserve legacy CLI settings only for the matching runner plugin.
    const runnerConfig = plugin.id === "ooda-runner-claude" ? runtime.claudeCli
      : plugin.id === "ooda-runner-codex" ? runtime.codexCli : {};
    return structuredClone({ ...runnerConfig, ...plugin.config });
  }

  private pluginApi(plugin: PluginConfig): OodaPluginApi {
    const { cfg, engine, tools } = this;
    const register = <T extends { id: string }>(map: Map<string, T>, item: T) => {
      if (map.has(item.id)) throw new Error(`Duplicate plugin registration: ${item.id}`);
      map.set(item.id, item);
    };
    const logger: OodaLogger = {
      debug: (msg, meta) => (this.options.localOnly ? console.error : console.debug)(`[${plugin.id}] ${msg}`, meta ?? ""),
      info: (msg, meta) => (this.options.localOnly ? console.error : console.info)(`[${plugin.id}] ${msg}`, meta ?? ""),
      warn: (msg, meta) => console.warn(`[${plugin.id}] ${msg}`, meta ?? ""),
      error: (msg, meta) => console.error(`[${plugin.id}] ${msg}`, meta ?? ""),
    };
    const addReload = (listener: Reload) => {
      const handlers = this.reloadHandlers.get(plugin.id) ?? new Set<Reload>();
      handlers.add(listener);
      this.reloadHandlers.set(plugin.id, handlers);
    };
    const daemon = this;
    const rpc: RpcRegistrations = { base: new Map() };
    this.pluginRpcs.set(plugin.id, rpc);
    const host: OodaHostContext = {
      sdkApiVersion: OODA_PLUGIN_API_VERSION,
      sdkMinorVersion: OODA_PLUGIN_API_MINOR,
      agentId: cfg.agent.id, agentName: cfg.agent.name, timezone: cfg.agent.timezone,
      agent: cfg.agent.id, configPath: resolveConfigPath(this.configPath),
      workspace: cfg.agent.workspace, stateDir: cfg.agent.stateDir,
      get defaults() { return {
        provider: cfg.runtime.provider, model: cfg.runtime.model, thinkingLevel: cfg.runtime.thinkingLevel,
        autoApproveRunnerPrompts: cfg.permissions.autoApproveRunnerPrompts, claudeIdleTimeoutSec: cfg.runtime.claudeCli.idleTimeoutSec,
      }; },
      get pluginConfig() { return daemon.resolvedPluginConfig(cfg.plugins.find((item) => item.id === plugin.id) ?? plugin); },
      logger, transcripts: this.transcripts.pluginView(),
      registerCapability: (name, impl) => {
        if (!name.trim()) throw new Error("Capability name must not be empty");
        const existing = this.capabilities.get(name);
        if (existing && existing.pluginId !== plugin.id) {
          throw new Error(`Capability "${name}" is already registered by plugin "${existing.pluginId}"`);
        }
        if (rpc.staging) rpc.staging.capabilities.set(name, impl);
        else this.capabilities.set(name, { pluginId: plugin.id, impl });
      },
      capability: <T = unknown>(name: string) => this.capabilities.get(name)?.impl as T | undefined,
      registerRpc: (method, handler) => {
        if (!method.trim() || typeof handler !== "function") throw new Error("RPC requires a method name and handler");
        (rpc.staging?.rpcs ?? rpc.base).set(method, handler);
      },
      children: {
        onEvent: (listener) => this.bus.on("child.lifecycle", (event) => listener(structuredClone(event))),
        setCardMessageId: (id, messageId) => this.db.setChildCardMessageId(id, messageId),
      },
      commitIngress: (input) => {
        const receipt = engine.commitIngress(input);
        this.observe.emitMessageReceived(receipt, input.principal, input.displayText ?? input.prompt);
        return receipt;
      },
      isAcceptingIngress: () => !this.isQuiesced(),
      settleDeniedIngress: (eventId) => this.db.settleDeniedIngress(eventId),
      listPendingIngress: (mediumId, opts) => this.db.listPendingIngress(mediumId, opts),
      onEphemeralSessionEnded: (listener) => this.bus.on("session.ephemeralEnded", (event) => listener({ ...event })),
      dispatchTurn: (input) => this.dispatchAcceptedTurn(input),
      isSessionRunning: (id) => engine.isRunning(id),
      steerSession: (id, text) => engine.steer(id, text),
      abortSession: (id) => engine.abort(id),
      executeTool: (name, params, call) => engine.executeTool(name, params, call),
      registerToolGuard: (guard) => {
        const dispose = tools.registerToolGuard(guard);
        this.cleanups.push(async () => { dispose(); });
        return dispose;
      },
      listTools: (allowedNames) => tools.list(allowedNames).map(({ name, label, description, parameters, outputSchema }) => ({
        name, label, description, parameters: structuredClone(parameters),
        ...(outputSchema && { outputSchema: structuredClone(outputSchema) }),
      })),
      listToolCatalog: () => tools.list().map(({ name, label, description }) => ({
        name, label, description, provenance: tools.toolProvenance(name)!,
      })),
      // Exact-deny continuity for a namespace (re)published after boot validation (e.g. a recovered MCP server): every
      // exact deny selector under its prefix must still name one of its tools, or the namespace fails closed.
      validateToolNamespace: ({ toolPrefix, toolNames }) => this.policyResolver().validateNamespaceDenies(toolPrefix, toolNames),
      requestReload: async () => {
        if (rpc.staging) return { ok: false, error: "Cannot request reload from a config reload handler" };
        try { await this.reloadConfig(); return { ok: true }; }
        catch (err) { return { ok: false, error: errorMessage(err) }; }
      },
      recordOutboundIntent: (intent) => this.db.recordOutboundIntent(intent),
      resolveProviderCredential: (options) => resolveProviderCredential(this.cfg.runtime.providers, options ?? {}),
      ...(cfg.signals.enabled && { signals: this.observe.signals }),
    };
    return {
      host,
      registerTool: (tool, provenance) => tools.register(tool, { pluginId: plugin.id,
        ...(plugin.id === "ooda-mcp" && provenance?.mcpServer && { mcpServer: provenance.mcpServer }) }),
      registerToolResultTransform: (transform) => {
        const dispose = tools.registerResultTransform(transform);
        this.cleanups.push(async () => { dispose(); });
        return dispose;
      },
      registerMedium: (medium) => {
        register(this.mediums, medium);
        if (medium.onConfigReload) addReload((next) => medium.onConfigReload?.(next));
      },
      registerRunner: (runner) => engine.registerRunner(runner),
      registerWakeContributor: (contributor) => engine.registerWakeContributor(contributor),
      registerSensor: (sensor) => this.observe.sensors.register(sensor),
      registerToolScorer: (scorer) => {
        if (!scorer.id.trim() || typeof scorer.score !== "function") throw new Error("Tool scorer requires an id and score function");
        register(this.toolScorers, scorer);
        const dispose = () => { if (this.toolScorers.get(scorer.id) === scorer) this.toolScorers.delete(scorer.id); };
        this.cleanups.push(async () => { dispose(); });
        return dispose;
      },
      registerObservationSink: (sink) => engine.registerObservationSink(sink),
      registerService: (service) => {
        let stopped: Promise<void> | undefined;
        const stop = () => stopped ??= Promise.resolve().then(() => service.stop());
        register(this.services, { id: service.id, start: () => service.start(), stop });
        this.cleanups.push(stop);
        if (service.onConfigReload) addReload((next) => service.onConfigReload?.(next));
      },
    };
  }

  reloadConfig(): Promise<ReloadResult> {
    if (this.isQuiesced()) return Promise.reject(new DaemonDrainingError());
    this.activeReloads++;
    // A reload (SIGHUP, IPC, plugin) never runs concurrently with boot(): it waits for boot to settle.
    const booted = this.booting ? this.startPromise?.then(() => {}, () => {}) : undefined;
    const reload = this.reloadTail.then(() => booted).then(() => {
      if (this.isQuiesced()) throw new DaemonDrainingError();
      return this.applyReload();
    }).finally(() => { this.activeReloads--; });
    this.reloadTail = reload.catch(() => {});
    return reload;
  }

  private async applyReload(): Promise<ReloadResult> {
    const { configPath } = this;
    if (!configPath) throw new Error("No config file was configured for this daemon");
    const { config: local, configFingerprint } = loadConfig(configPath, { required: true });
    const { config: next, identities, bundle } = loadAuthoritySnapshot(local, configPath, this.controlBundle.version !== null);
    const currentVersion = this.controlBundle.version;
    if (currentVersion !== null) {
      if (bundle.version === null) throw new Error("Cannot remove the loaded control bundle during reload");
      if (bundle.version < currentVersion) throw new Error(`Control bundle rollback: version ${bundle.version} is older than ${currentVersion}`);
    }
    validateCronPolicyReferences(next, this.db.listCronJobs(true));
    const { bootConfig, cfg } = this;
    const { workspace, stateDir, id, name, timezone } = bootConfig.agent;
    const plugins = cfg.plugins.map((current) => {
      const same = next.plugins.find((item) => item.id === current.id && item.package === current.package &&
        (item.enabled ?? true) === (current.enabled ?? true));
      return same && (isDeepStrictEqual(same.config, current.config) || this.reloadHandlers.get(current.id)?.size)
        ? same : current;
    });
    const applied: OodaConfig = {
      ...cfg, config: next.config, agent: { ...next.agent, workspace, stateDir, id, name, timezone },
      runtime: next.runtime, prompt: next.prompt, permissions: next.permissions, tools: next.tools, plugins,
      service: next.service, update: next.update, objectives: next.objectives,
      // Observe consumers (bus, watches, gate, sensors, situation) read the live config; sensors re-reconcile on wake.
      signals: next.signals, watches: next.watches, sensors: next.sensors, gate: next.gate, situation: next.situation,
      completionGate: next.completionGate, storage: next.storage,
      controlBundle: next.controlBundle, identities: next.identities, ownerDelivery: next.ownerDelivery, toolPolicies: next.toolPolicies,
      toolAccess: next.toolAccess, surfaceCeilings: next.surfaceCeilings,
    };
    applied.objectives = { ...applied.objectives, director: { ...applied.objectives.director, enabled: this.director !== undefined } };
    const candidatePolicy = this.policyResolver(applied, identities);
    candidatePolicy.validateCatalog(this.degradedMcpNamespaces());
    const reloaded: string[] = [];
    const failedPlugins: string[] = [];
    for (const [i, plugin] of plugins.entries()) {
      const handlers = this.reloadHandlers.get(plugin.id);
      if (!handlers?.size) continue;
      const previous = this.resolvedPluginConfig(cfg.plugins[i]);
      const updated = this.resolvedPluginConfig(plugin, next.runtime);
      // A handler may have changed live state before failing. Reconcile it even
      // when the edit was reverted to the last successfully applied config.
      if (!this.failedPlugins.includes(plugin.id) && isDeepStrictEqual(previous, updated)) continue;
      const rpc = this.pluginRpcs.get(plugin.id);
      // Keep boot handlers across config-only reloads. Replace reload-scoped handlers only on success.
      const staging = { rpcs: new Map<string, RpcHandler>(), capabilities: new Map<string, unknown>() };
      if (rpc) rpc.staging = staging;
      try {
        for (const listener of handlers) await listener(structuredClone(updated));
        if (rpc) rpc.reloaded = staging.rpcs;
        for (const [name, impl] of staging.capabilities) this.capabilities.set(name, { pluginId: plugin.id, impl });
        reloaded.push(plugin.id);
      } catch (err) {
        plugins[i] = cfg.plugins[i];
        if (plugin.id === "ooda-runner-claude") applied.runtime = { ...applied.runtime, claudeCli: cfg.runtime.claudeCli };
        if (plugin.id === "ooda-runner-codex") applied.runtime = { ...applied.runtime, codexCli: cfg.runtime.codexCli };
        failedPlugins.push(plugin.id);
        console.warn(`[reload:${plugin.id}]`, err);
      } finally {
        if (rpc) rpc.staging = undefined;
      }
    }
    const afterReload = { ...applied, api: bootConfig.api, cron: bootConfig.cron, subagents: bootConfig.subagents };
    const restartRequired = (Object.keys(afterReload) as (keyof OodaConfig)[]).filter((section) =>
      (section === "plugins" && failedPlugins.length > 0) || !isDeepStrictEqual(afterReload[section], next[section])
      // Plugins receive the Signal Bus handle only at load: enabling signals live still needs a restart for them.
      || (section === "signals" && !bootConfig.signals.enabled && next.signals.enabled));
    const retentionChanged = cfg.runtime.codemode.spillRetentionSec !== applied.runtime.codemode.spillRetentionSec;
    const stewardChanged = cfg.objectives.enabled !== applied.objectives.enabled
      || !isDeepStrictEqual(cfg.objectives.steward, applied.objectives.steward);
    Object.assign(cfg, applied);
    this.cachedPolicy = undefined;
    this.retireUnconfiguredEndpoints();
    // An intentional reload is the one point where live sessions pick up bootstrap and fleet prompt edits.
    this.engine.clearPromptSnapshots();
    this.identities = identities;
    this.controlBundle = bundle;
    this.configFingerprint = configFingerprint;
    this.engine.updateToolPolicy(this.policyResolver());
    for (const warning of candidatePolicy.diagnostics(true)) console.warn(`[policy] ${warning}`);
    if (retentionChanged && this.piSpillCleanup) await this.configurePiSpillCleanup();
    if (stewardChanged && this.started && !this.options.localOnly && !this.director) this.steward.restart();
    // Apply observe edits now (both no-ops until started): sensors re-read definitions, watches/gate drain any backlog.
    this.observe.sensors.wake();
    this.observe.watches.pump();
    this.restartRequired = restartRequired;
    this.failedPlugins = failedPlugins;
    this.watchConfig();
    return { reloaded, restartRequired: [...restartRequired], failedPlugins: [...failedPlugins] };
  }

  private watchConfig(): void {
    const { configPath } = this;
    if (!this.started || !configPath || !this.cfg.config.hotReload) {
      this.closeConfigWatcher();
      return;
    }
    const directories = new Map<string, Set<string>>();
    const bundlePaths = this.controlBundle.file ? [this.controlBundle.file] : [];
    for (let watched of [configPath, ...this.identities.watchPaths, ...bundlePaths]) {
      // Optional authority files and their directories may not exist yet.
      while (!existsSync(path.dirname(watched))) watched = path.dirname(watched);
      const dir = path.dirname(watched);
      const names = directories.get(dir) ?? new Set<string>();
      names.add(path.basename(watched));
      directories.set(dir, names);
    }
    for (const [dir, entry] of this.configWatchers) {
      if (!directories.has(dir)) { entry.watcher.close(); this.configWatchers.delete(dir); }
    }
    for (const [dir, names] of directories) {
      const existing = this.configWatchers.get(dir);
      if (existing) { existing.names = names; continue; }
      try {
        const watcher = watch(dir, { persistent: false }, (_event, filename) => {
          if (filename !== null && !this.configWatchers.get(dir)?.names.has(filename)) return;
          clearTimeout(this.reloadTimer);
          this.reloadTimer = setTimeout(() => {
            this.pendingWatchReload = true;
            this.flushWatchReload();
          }, this.cfg.config.reloadDebounceMs).unref();
        });
        this.configWatchers.set(dir, { watcher, names });
        watcher.on("error", (err) => {
          watcher.close();
          this.configWatchers.delete(dir);
          console.warn("[config] watcher failed:", err);
        });
      } catch (err) { console.warn("[config] watcher failed:", err); }
    }
  }

  private flushWatchReload(): void {
    if (!this.pendingWatchReload || this.admission.kind !== "open") return;
    this.pendingWatchReload = false;
    if (!this.started || !this.cfg.config.hotReload) return;
    void this.reloadConfig().then(({ restartRequired }) => {
      if (restartRequired.length) console.warn("[config] restart required:", restartRequired.join(", "));
    }).catch((err: unknown) => console.warn("[config] reload failed:", err));
  }

  private closeConfigWatcher(): void {
    clearTimeout(this.reloadTimer);
    for (const { watcher } of this.configWatchers.values()) watcher.close();
    this.configWatchers.clear();
  }

  private async configurePiSpillCleanup(): Promise<void> {
    await this.piSpillCleanup?.stop();
    this.piSpillCleanup = startPiSpillCleanup(this.cfg.agent.stateDir,
      this.cfg.runtime.codemode.spillRetentionSec ?? defaultCodemodeSpillRetentionSec);
    await this.piSpillCleanup.ready;
  }

  async start(): Promise<Bound> {
    if (this.stopPromise) throw new Error("Daemon closed");
    if (!this.startPromise) {
      this.booting = true;
      this.startPromise = this.boot().finally(() => { this.booting = false; });
    }
    try {
      return await this.startPromise;
    } catch (err) {
      await this.stop();
      throw err;
    }
  }

  private async boot(): Promise<Bound> {
    const checkStopping = () => {
      if (this.admission.kind === "stopping") throw new DaemonDrainingError();
    };
    this.releaseLock = this.db.acquireDaemonLock();
    this.db.migrate();
    validateCronPolicyReferences(this.cfg, this.db.listCronJobs(true));
    const { interruptedChildren } = this.db.sweepInterruptedOnBoot();
    this.recoverResilienceOnBoot();
    this.db.reconcileObjectivesOnStartup(Date.now(), this.director ? 0 : this.cfg.objectives.steward.initialCheckDelaySec);
    await this.configurePiSpillCleanup();
    const dir = this.configPath ? path.dirname(this.configPath) : this.cfg.agent.workspace;
    for (const plugin of this.cfg.plugins) {
      checkStopping();
      const enabled = plugin.enabled !== false;
      const loaded = enabled ? await loadPlugin(plugin, dir, this.pluginApi(plugin)) : null;
      if (loaded) this.pluginSkillDirs.push(...loaded.skillDirs);
      this.loadedPlugins.push({ id: plugin.id, package: plugin.package, version: loaded?.manifest.version ?? null,
        enabled, loaded: loaded !== null });
    }
    checkStopping();
    this.engine.getRunner();
    for (const service of this.services.values()) {
      checkStopping();
      this.stopStartingService = service.stop;
      try { await service.start(); }
      finally { this.stopStartingService = undefined; }
    }
    checkStopping();
    const policy = this.policyResolver();
    // An MCP server that is down at boot has no tools yet: an exact deny on its namespace stays valid.
    policy.validateCatalog(this.degradedMcpNamespaces());
    for (const warning of policy.diagnostics(true)) console.warn(`[policy] ${warning}`);
    if (this.options.localOnly) return { apiPort: null, apiSocket: null };
    for (const medium of this.mediums.values()) {
      checkStopping();
      this.startedMedia.add(medium);
      await medium.start();
    }
    checkStopping();
    const bound = await this.api.start();
    checkStopping();
    if (!this.director) this.subagents.startLedgerSweeper();
    // Best-effort boot replay so mediums can settle open progress cards left running before a crash/restart.
    for (const child of interruptedChildren) {
      if (child.cardMessageId) this.bus.emit("child.lifecycle", { type: "ended", child });
    }
    if (!this.director) void this.subagents.recoverInterrupted()
      .catch((err: unknown) => console.error("[child restart recovery]", err));
    this.cron.start();
    if (!this.director) {
      this.db.releaseDirectedObjectives();
      this.steward.start();
    }
    this.observe.start();
    this.director?.recover();
    this.startResilienceWorkers();
    this.started = true;
    this.watchConfig();
    return { apiPort: bound.port, apiSocket: bound.socketPath };
  }

  stop(): Promise<void> {
    return this.stopPromise ??= this.shutdown();
  }

  private async shutdown(): Promise<void> {
    this.admission = { kind: "stopping" };
    this.stopResilienceWorkers();
    this.steward.stop();
    const observeStopped = this.observe.stop();
    this.cancelLeaseExpiry?.();
    for (const controller of this.activeRpcs.keys()) controller.abort(new DaemonDrainingError());
    const rpcsDrained = Promise.allSettled(this.activeRpcs.values());
    const stopStarting = this.stopStartingService?.();
    // A service can use stop() to release an in-progress, deadline-free start().
    // Attach a handler immediately; the normal cleanup pass reports stop errors.
    void stopStarting?.catch(() => {});
    await this.startPromise?.catch(() => {});
    this.started = false;
    this.closeConfigWatcher();
    const cronDrained = this.cron.drain();
    // Stop after admitted reloads (which can reactivate a medium), without waiting on
    // cron or turn drains: some media only release their pending deliveries in stop().
    const mediaStopped = this.reloadTail.then(() => Promise.all([...this.startedMedia].reverse().map(async (medium) => {
      try { await medium.stop(); } catch (err) { console.warn(`[medium stop:${medium.id}]`, err); }
    })));
    await Promise.allSettled([mediaStopped, rpcsDrained, this.api.stop(), this.subagents.dispose(), this.steward.drain(), this.engine.dispose(),
      cronDrained, this.processes.stop(), observeStopped, ...this.workerTasks]);
    await this.piSpillCleanup?.stop();
    for (const stop of this.cleanups.reverse()) {
      try { await stop(); } catch (err) { console.warn("[plugin stop]", err); }
    }
    this.pluginRpcs.clear();
    this.capabilities.clear();
    this.closeEventTools();
    this.transcripts.close();
    try { this.releaseLock?.(); }
    finally { this.db.close(); }
  }

  // ---------------------------------------------------------------------------
  // Resilience: boot recovery, zero-model health alerts, durable turn retry and delivery workers.
  // ---------------------------------------------------------------------------

  /** Boot recovery for state a previous incarnation could not settle. Never runs a model. */
  private recoverResilienceOnBoot(): void {
    const now = Date.now();
    // A replay that was running when the previous daemon stopped is never replayed: its user hears it failed.
    const interrupted = this.db.recoverTurnRecoveriesOnBoot(now);
    const deliveries = this.db.recoverPendingDeliveriesOnBoot(now);
    if (interrupted.length || deliveries) console.warn("[boot recovery]", { interruptedRetries: interrupted.length, deliveries });
    for (const record of interrupted) {
      if (parseTurnRecoveryAdmission(record.admission)?.eligible) this.enqueueTurnFailureNotice(record);
    }
    this.retireUnconfiguredEndpoints(now);
  }

  /**
   * An `endpoint:*` scope no configured provider routes to any more can never recover: close its incident quietly
   * (no owner alert) and forget its route health. Other scopes (mcp:*, runner:*, provider:*) are never touched here.
   */
  private retireUnconfiguredEndpoints(now = Date.now()): void {
    // Best effort: a transient DB error must never abort boot or a reload halfway.
    try {
      const configured = configuredEndpointScopes(this.cfg);
      const scopes = new Set([
        ...this.db.listHealthIncidents({ activeOnly: true }).map(({ scopeKey }) => scopeKey),
        ...this.db.listRouteHealth().map(({ scopeKey }) => scopeKey),
      ].filter((scopeKey) => scopeKey.startsWith("endpoint:") && !configured.has(scopeKey)));
      for (const scopeKey of scopes) {
        const closed = this.db.closeHealthIncident(scopeKey, { now, reason: "endpoint_unconfigured" });
        if (closed) this.observe.emitHealthIncident(closed, "recovered");
        this.db.clearRouteHealth(scopeKey); // A cooldown-only scope never opened an incident.
      }
      if (scopes.size) console.warn("[health] retired unconfigured endpoints", [...scopes]);
    } catch (err) { console.warn("[health] could not retire unconfigured endpoints", errorMessage(err)); }
  }

  private startResilienceWorkers(): void {
    if (this.workersRunning || this.options.localOnly) return;
    this.workersRunning = true;
    this.tickTimer = setInterval(() => this.tick(), DAEMON_TICK_MS);
    this.tickTimer.unref?.();
    this.tick();
  }

  private stopResilienceWorkers(): void {
    this.workersRunning = false;
    clearInterval(this.tickTimer);
    this.tickTimer = undefined;
    this.recoveryTimer?.cancel();
    this.recoveryTimer = undefined;
    this.deliveryTimer?.cancel();
    this.deliveryTimer = undefined;
  }

  /** MCP health observation, due goal events, and re-arming the durable workers. */
  tick(now = Date.now()): void {
    this.observeMcpHealth(now);
    this.observe.prune(now);
    this.pruneStorage(now);
    this.scheduleTurnRecovery();
    this.scheduleDeliveries();
    this.director?.drain(now);
  }

  private pruningStorage = false;

  private pruneStorage(now: number): void {
    const intervalSec = this.cfg.storage.pruneIntervalSec;
    if (intervalSec <= 0 || this.pruningStorage || this.isQuiesced()) return;
    if (this.lastStoragePrunedAt > 0 && now - this.lastStoragePrunedAt < intervalSec * 1000) return;
    this.lastStoragePrunedAt = now;
    this.pruningStorage = true;
    const maxTotal = this.cfg.storage.maxSessionsPerSweep;
    const CHUNK_SIZE = 25;
    const vacuumBudget = this.cfg.storage.incrementalVacuumPages;
    void this.trackWorker((async () => {
      let totalPruned = 0;
      let totalPiEntries = 0;
      let totalEvents = 0;
      let totalCronRuns = 0;
      let totalVacuumedPages = 0;
      let firstChunk = true;
      try {
        while (this.workersRunning && !this.isQuiesced()) {
          const remaining = maxTotal > 0 ? maxTotal - totalPruned : CHUNK_SIZE;
          if (maxTotal > 0 && remaining <= 0) break;
          const batchLimit = Math.min(CHUNK_SIZE, remaining);
          const activeSessionIds = new Set(this.engine.listActiveTurns().map((turn) => turn.sessionId));
          const chunkCfg = {
            ...this.cfg.storage,
            maxSessionsPerSweep: batchLimit,
            cronRunsRetentionDays: firstChunk ? this.cfg.storage.cronRunsRetentionDays : 0,
            // One page budget per sweep, not per chunk; a spent budget is 0 (off) for the remaining chunks.
            incrementalVacuumPages: Math.max(0, vacuumBudget - totalVacuumedPages),
          };
          firstChunk = false;
          const result = this.db.pruneStorage(chunkCfg, {
            now,
            activeSessionIds,
            onSessionPruned: (sid) => this.forgetSessionCaches(sid),
          });
          totalPruned += result.prunedSessions;
          totalPiEntries += result.deletedPiEntries;
          totalEvents += result.deletedEvents;
          totalCronRuns += result.deletedCronRuns;
          totalVacuumedPages += result.vacuumedPages;
          if (result.prunedSessions < batchLimit) break;
          await new Promise<void>((resolve) => setImmediate(resolve));
        }
        if (totalPruned > 0 || totalCronRuns > 0) {
          console.info("[storage] retention sweep completed:", {
            prunedSessions: totalPruned, deletedPiEntries: totalPiEntries,
            deletedEvents: totalEvents, deletedCronRuns: totalCronRuns, vacuumedPages: totalVacuumedPages,
          });
        }
      } catch (err) {
        console.warn("[storage] retention sweep failed:", errorMessage(err));
      } finally {
        this.pruningStorage = false;
      }
    })());
  }

  private trackWorker<T>(task: Promise<T>): Promise<T> {
    this.workerTasks.add(task);
    void task.finally(() => this.workerTasks.delete(task)).catch(() => {});
    return task;
  }

  private mcpHealth(): McpHealth | undefined {
    const impl = this.capabilities.get(MCP_HEALTH_CAPABILITY)?.impl as Partial<McpHealth> | undefined;
    return typeof impl?.degradedNamespaces === "function" ? impl as McpHealth : undefined;
  }

  /** Degraded MCP namespaces (with their tool prefix) for deny-selector tolerance; [] when unavailable. */
  private degradedMcpNamespaces(): Array<{ namespace: string; toolPrefix?: string }> {
    try { return this.mcpHealth()?.degradedNamespaces() ?? []; }
    catch (err) { console.warn("[mcp health]", errorMessage(err)); return []; }
  }

  /**
   * MCP servers feed health incidents: a failure observation per tick while degraded, a recovery once a namespace
   * with an open incident is `healthy` again. A namespace removed from config (or the whole plugin) is retired, not
   * recovered: its incident closes quietly, with no "recovered" alert.
   */
  observeMcpHealth(now = Date.now()): void {
    const health = this.mcpHealth();
    let degraded = new Set<string>();
    let statuses: Map<string, McpNamespaceStatus> | null = null;
    try {
      if (health) {
        degraded = new Set(health.degradedNamespaces().map(({ namespace }) => namespace));
        // Older plugins have no namespaceStatuses: a namespace that is not degraded counts as healthy.
        statuses = health.namespaceStatuses ? new Map(health.namespaceStatuses().map(({ namespace, status }) => [namespace, status])) : null;
      }
      for (const namespace of degraded) {
        this.recordHealth({ scopeKey: `mcp:${namespace}`, component: `mcp:${namespace}`, ok: false, reason: "mcp_unreachable" }, now);
      }
      for (const { scopeKey, component } of this.db.listHealthIncidents({ activeOnly: true })) {
        const namespace = scopeKey.startsWith("mcp:") ? scopeKey.slice(4) : undefined;
        if (namespace === undefined || degraded.has(namespace)) continue;
        const status = !health ? undefined : statuses ? statuses.get(namespace) : "healthy";
        // pending / registration_error: neither a failure nor a recovery yet.
        if (status === "healthy" || status === undefined) this.recordHealth({ scopeKey, component, ok: true }, now, { quiet: status === undefined });
      }
    } catch (err) { console.warn("[mcp health]", errorMessage(err)); }
  }

  private observeRouteHealth(event: RouteHealthEvent): void {
    this.recordHealth({ scopeKey: event.scopeKey, component: event.component, ok: event.ok, reason: event.reason }, Date.now());
    // The route recovered and its waiting durable retries were made due: wake the recovery worker now.
    if (event.ok && event.recovered) this.scheduleTurnRecovery();
  }

  /**
   * Coalesce an observation into an incident episode and enqueue its zero-model owner alert. Alert operation IDs
   * are derived from (scope, episode, phase), so a replay never posts twice. `quiet` closes without any alert.
   */
  private recordHealth(observation: { scopeKey: string; component: string; ok: boolean; reason?: string }, now: number,
    { quiet = false }: { quiet?: boolean } = {}): void {
    const alerts = this.cfg.runtime.healthAlerts;
    try {
      const { opened, closed } = this.db.recordHealthObservation({
        ...observation, reason: observation.reason ?? null, failureThreshold: alerts?.enabled ? alerts.failureThreshold : 0, now,
      });
      if (opened) this.observe.emitHealthIncident(opened, "open");
      if (closed) this.observe.emitHealthIncident(closed, "recovered");
      if (!alerts?.enabled || quiet) return;
      if (opened) this.enqueueOwnerAlert(`health:${opened.scopeKey}:${opened.episode}:open`, incidentAlertText(opened, "open"), now);
      if (closed && alerts.notifyRecovery) {
        this.enqueueOwnerAlert(`health:${closed.scopeKey}:${closed.episode}:recovered`, incidentAlertText(closed, "recovered"), now);
      }
    } catch (err) {
      console.warn("[health incident]", { scopeKey: observation.scopeKey, error: errorMessage(err) });
    }
  }

  /** Zero-model owner alert: queued durably and delivered straight to the verified owner DM (no model call). */
  private enqueueOwnerAlert(operationId: string, text: string, now: number): void {
    try {
      const sessionId = this.db.ensureSession({
        sessionKey: "system:health-alerts", lane: "heartbeat", principal: { medium: "heartbeat", chatType: "internal", isBot: true },
      }).sessionId;
      this.db.enqueuePendingDelivery({ operationId, sessionId, medium: OWNER_DM_DELIVERY, target: { channelId: OWNER_DM_DELIVERY },
        payload: { kind: "health_alert", text }, now });
      this.scheduleDeliveries(now);
    } catch (err) {
      console.warn("[owner alert] could not enqueue", { operationId, error: errorMessage(err) });
    }
  }

  // --- Durable turn retry ---

  /** Accepted medium ingress: an outage with a durable retry is a scheduled answer, not a terminal failure. */
  private async dispatchAcceptedTurn(input: DispatchAcceptedTurnInput): Promise<RunnerTurnResult> {
    try {
      return await this.engine.dispatchTurn(input);
    } catch (err) {
      const recovery = turnRecoveryFromError(err);
      if (recovery?.state !== "pending") throw err;
      this.scheduleTurnRecovery();
      try { input.onEvent?.({ type: "status", text: TURN_RETRY_NOTICE }); } catch (callbackError) { console.warn("[turn callback]", callbackError); }
      return Object.assign({
        runId: `turn-recovery:${recovery.eventId}`, sessionId: recovery.sessionId, text: TURN_RETRY_NOTICE,
        runner: input.runner ?? this.cfg.runtime.backend, model: input.model ?? "", durationMs: 0,
      } satisfies RunnerTurnResult, { retryScheduled: true, retryAt: recovery.nextAt, eventId: recovery.eventId });
    }
  }

  /** Arm the durable-retry timer from the earliest *claimable* retry, never sooner than `notBefore` (no 0 ms spin). */
  private scheduleTurnRecovery(notBefore = 0): void {
    if (!this.workersRunning) return;
    let next: number | null;
    try { next = this.engine.nextTurnRecoveryAt(); }
    catch (err) { console.warn("[turn recovery] could not schedule:", errorMessage(err)); return; }
    if (next === null) return;
    this.armAt("recoveryTimer", Math.max(next, notBefore), () => this.runDueTurnRecoveries());
  }

  /** Arm a worker timer for `at` unless it already fires no later; a fired timer clears its own slot. */
  private armAt(slot: "recoveryTimer" | "deliveryTimer", at: number, fire: () => void): void {
    const armed = this[slot];
    if (armed && armed.at <= at) return;
    armed?.cancel();
    const cancel = startTimer(Math.max(0, at - Date.now()), () => {
      if (this[slot]?.at === at) this[slot] = undefined;
      fire();
    });
    this[slot] = { at, cancel };
  }

  /** Replay every due durable retry; a recovered answer goes to the delivery outbox, an exhausted one gets a notice. */
  runDueTurnRecoveries(now = Date.now()): Promise<unknown> {
    // Maintenance holds the queue; the tick or unquiesce re-arms it.
    if (!this.workersRunning || this.isQuiesced()) return Promise.resolve([]);
    this.activeTurnRecoveries++;
    let claimedNothing = true;
    return this.trackWorker(this.engine.processDueTurnRecoveries(now, ({ record, admission, result }) =>
      this.turnReplyPlan(record, admission.conversationId, { kind: "turn_final", text: result.text }, result.runId))
      .then((outcomes) => {
        claimedNothing = outcomes.length === 0;
        for (const outcome of outcomes) {
          if (outcome.status === "exhausted") this.enqueueTurnFailureNotice({ ...outcome, admission: outcome.recovery?.admission });
        }
        return outcomes;
      })
      .catch((err: unknown) => { console.error("[turn recovery]", err); return []; })
      .finally(() => {
        this.activeTurnRecoveries--;
        this.scheduleTurnRecovery(claimedNothing ? Date.now() + TURN_RECOVERY_MIN_REARM_MS : 0);
        this.scheduleDeliveries();
      }));
  }

  /**
   * The conversation-level reply for a durable turn (enqueued even while its medium is not loaded; the delivery
   * worker sends it once the medium is back), or null when it has no native channel to answer in.
   */
  private turnReplyPlan(record: Pick<TurnRecoveryRecord, "eventId" | "sessionId">, conversationId: string | undefined,
    payload: { kind: string; text: string }, runId?: string | null): EnqueuePendingDeliveryInput | null {
    const conversation = conversationId ? this.db.getConversation(conversationId) : null;
    if (!conversation?.nativeChannelId || conversation.medium === "cli") return null;
    return {
      operationId: `turn:${record.eventId}:final`, sessionId: record.sessionId, runId: runId ?? null, eventId: record.eventId,
      medium: conversation.medium,
      target: { channelId: conversation.nativeChannelId, threadId: conversation.threadId, accountId: conversation.accountId },
      payload, now: Date.now(),
    };
  }

  /** A durable retry ended without an answer: a fixed-text `turn:<eventId>:final` notice, so nobody is left waiting. */
  private enqueueTurnFailureNotice({ eventId, sessionId, admission }: { eventId: string; sessionId: string; admission?: unknown }): void {
    try {
      const conversationId = parseTurnRecoveryAdmission(admission)?.conversationId ?? this.db.getSessionById(sessionId)?.conversationId;
      const plan = this.turnReplyPlan({ eventId, sessionId }, conversationId, { kind: "turn_notice", text: TURN_RETRY_FAILED_NOTICE });
      if (plan) this.db.enqueuePendingDelivery(plan);
      this.scheduleDeliveries();
    } catch (err) {
      console.warn("[turn recovery] could not enqueue failure notice", { eventId, error: errorMessage(err) });
    }
  }

  // --- Delivery outbox ---

  private scheduleDeliveries(now = Date.now()): void {
    if (!this.workersRunning) return;
    const next = this.db.nextPendingDeliveryAt(now);
    if (next === null) return;
    this.armAt("deliveryTimer", next, () => void this.processDueDeliveries());
  }

  /** Claim and send every due pending delivery. Never runs a model. */
  processDueDeliveries(now = Date.now()): Promise<unknown> {
    if (!this.workersRunning || this.isQuiesced()) return Promise.resolve([]);
    let claimed: PendingDeliveryRecord[];
    try { claimed = this.db.claimDuePendingDeliveries(now); }
    catch (err) { console.warn("[delivery] claim failed:", errorMessage(err)); return Promise.resolve([]); }
    if (!claimed.length) return Promise.resolve([]);
    this.activeDeliveries++;
    return this.trackWorker(Promise.all(claimed.map((delivery) => this.sendPendingDelivery(delivery)))
      .finally(() => {
        this.activeDeliveries--;
        this.scheduleDeliveries();
      }));
  }

  /**
   * Send one outbox row through `deliverWithIntent`. A transport failure is retried (bounded by `turnRetry`) only
   * on a medium that dedupes by operation ID; on any other medium an ambiguous send is left `unknown`, never resent.
   */
  private async sendPendingDelivery(delivery: PendingDeliveryRecord): Promise<void> {
    const { operationId } = delivery;
    const now = Date.now();
    const { maxRetries, maxAgeSec } = this.cfg.runtime.turnRetry;
    const expired = maxAgeSec > 0 && now - delivery.createdAt >= maxAgeSec * 1000;
    const payload = delivery.payload && typeof delivery.payload === "object" ? delivery.payload as { text?: unknown; kind?: unknown } : {};
    const text = typeof payload.text === "string" ? payload.text : "";
    const settle = (state: "failed" | "unknown" | "cancelled" | "delivered", error?: string) =>
      this.db.settlePendingDelivery(operationId, state, null, { error: error ?? null, now: Date.now() });
    const retry = (error: string) => {
      if ((maxRetries > 0 && delivery.attempts > maxRetries) || expired) return settle("failed", error);
      const delay = turnRetryDelayMs(Math.max(0, delivery.attempts - 1), this.cfg.runtime.turnRetry);
      return this.db.settlePendingDelivery(operationId, "pending", now + (delay > 0 ? delay : DAEMON_TICK_MS), { error, now });
    };
    try {
      if (!text.trim()) { settle("cancelled", "empty_payload"); return; }
      if (expired) { settle("failed", "max_age"); return; }
      let { medium, target } = delivery;
      // Routed by explicit delivery kind, never by medium name: a plugin medium named `owner-dm` keeps its replies.
      if (typeof payload.kind === "string" && OWNER_DELIVERY_KINDS.has(payload.kind)) {
        const owner = this.findOwnerTarget();
        if (!owner) { retry("owner_unreachable"); return; }
        ({ medium, target } = owner);
      }
      const adapter = this.mediums.get(medium);
      if (!adapter) { retry("medium_unavailable"); return; }
      const idempotent = adapter.supportsIdempotentDelivery === true;
      const previous = this.db.getOutboundIntent(operationId);
      if (previous?.status === "committed") { settle("delivered"); return; }
      // An earlier send may have landed: only a medium that dedupes by operation ID may try again.
      if (previous && !idempotent) { settle("unknown", `outbound_${previous.status}`); return; }
      const intent = { operationId, sessionId: delivery.sessionId, ...(delivery.runId && { runId: delivery.runId }), medium, target };
      try {
        await this.deliverWithIntent(intent, () => adapter.deliver(target, text, { operationId, ...(delivery.runId && { runId: delivery.runId }) }));
      } catch (err) {
        const error = errorMessage(err).slice(0, 200);
        if (idempotent) { retry(error); return; }
        settle("unknown", error);
        console.warn("[delivery] outcome unknown; not retried", { operationId, medium });
        return;
      }
      settle("delivered");
    } catch (err) {
      // Classify on the full message: a long prefix must not push the conflict marker past the stored slice.
      const message = errorMessage(err);
      const conflict = OUTBOUND_INTENT_CONFLICT.test(message);
      const error = message.slice(0, 200);
      console.warn("[delivery]", { operationId, error });
      // A conflicting outbound intent is permanent: retrying can never succeed.
      try { if (conflict) settle("failed", error); else retry(error); }
      catch { /* best effort; boot recovery requeues */ }
    }
  }
}

/** Fixed wording from safe fields only (component, classified reason, counts): no provider or user text. */
function incidentAlertText(incident: HealthIncidentRecord, phase: "open" | "recovered"): string {
  const since = incident.firstFailureAt ? new Date(incident.firstFailureAt).toISOString() : "unknown";
  return phase === "open"
    ? `OODA health alert: ${incident.component} is failing (${incident.reason ?? "unknown"}; ${incident.failures} consecutive failures since ${since}). `
      + "Fallback routes and automatic retries are active."
    : `OODA health: ${incident.component} recovered${incident.openedAt ? ` (open since ${new Date(incident.openedAt).toISOString()})` : ""}.`;
}

/**
 * The plaintext key (env-interpolated at load) of the matched configured provider. A `baseUrl` only selects/filters by
 * origin: the host cannot stop the caller from sending the returned key elsewhere.
 */
function resolveProviderCredential(providers: OodaConfig["runtime"]["providers"], options: { provider?: string; baseUrl?: string }) {
  const origin = (url: string) => { const value = URL.parse(url)?.origin; return value && value !== "null" ? value : undefined; };
  const wanted = options.baseUrl === undefined ? undefined : origin(options.baseUrl);
  if (options.baseUrl !== undefined && !wanted) return undefined;
  if (options.provider !== undefined) {
    const entry = Object.hasOwn(providers, options.provider) ? providers[options.provider] : undefined;
    return entry && (!wanted || origin(entry.baseUrl) === wanted) ? entry.apiKey || undefined : undefined;
  }
  // Origin-only: resolve only when every keyed provider at that origin shares one key.
  const keys = new Set(Object.values(providers).filter((entry) => entry.apiKey && origin(entry.baseUrl) === wanted).map((entry) => entry.apiKey));
  return wanted && keys.size === 1 ? [...keys][0] : undefined;
}
