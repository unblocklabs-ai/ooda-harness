import { randomUUID } from "node:crypto";
import { existsSync, realpathSync, watch, type FSWatcher } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import { OBJECTIVE_JUDGE_CAPABILITY, SDK_API_VERSION, SDK_MINOR_VERSION } from "@unblocklabs/ooda-sdk";
import type {
  MediumDeliveryTarget, ObjectiveOutcomeJudge, OodaHostContext, Principal, OodaLogger, OodaMedium, OodaPluginApi, OodaService,
} from "@unblocklabs/ooda-sdk";
import { LocalApiServer } from "./api/server.ts";
import type { ReloadResult } from "./api/reload.ts";
import { defaultCodemodeSpillRetentionSec, ensureHarnessDirs, getPackageVersion, isAdminPrincipal, loadConfig, matchesPrincipalList, resolveConfigPath, stateDbPath } from "./config.ts";
import { loadAuthoritySnapshot } from "./control-bundle.ts";
import {
  OodaEngine, parseTurnRecoveryAdmission, turnRecoveryFromError, turnRetryDelayMs, type RouteHealthEvent, type TurnRecoveryDelivery,
  type TurnRecoveryOutcome,
} from "./core/engine.ts";
import { errorMessage } from "./core/errors.ts";
import { HarnessEventBus } from "./core/events.ts";
import { isDuration, startTimer } from "./core/timer.ts";
import { CronScheduler, DaemonDrainingError } from "./cron/scheduler.ts";
import { validateCronPolicyReferences } from "./cron/read.ts";
import { createCronTools } from "./cron/tools.ts";
import { rawPrincipal, type IdentitySnapshot } from "./identities.ts";
import {
  canControlObjective, captureAuthorityCeiling, createObjectivesOperatorApi, createObjectivesWakeContributor,
  createObjectiveTools, objectiveCallerFromContext, ObjectiveSteward, resolveLiveObjectiveAuthority,
  type ObjectiveDeliveryReceipt, type ObjectiveDeliveryRequest, type ObjectiveDeliveryStatus, type ObjectiveRuntimeDeps,
  type ObjectivesWakeContributor,
} from "./objectives/index.ts";
import { loadPlugin, type PluginSkillDir } from "./plugins/loader.ts";
import { PiRunner } from "./runners/pi-runner.ts";
import { startPiSpillCleanup } from "./runners/pi-spills.ts";
import { StateDb } from "./store/db.ts";
import type {
  EnqueuePendingDeliveryInput, HealthAlertTransition, HealthIncidentRecord, PendingDeliveryRecord, TurnRecoveryRecord,
} from "./store/resilience.ts";
import { OodaTranscriptReader } from "./store/transcript-reader.ts";
import { SubagentManager, type StewardOrigin } from "./subagents/manager.ts";
import { createSubagentAndSessionTools } from "./subagents/tools.ts";
import { createBuiltinTools, ProcessManager } from "./tools/builtins.ts";
import { createEventTools } from "./tools/event-tools.ts";
import { ToolPolicyResolver } from "./tool-policy.ts";
import { ToolRegistry } from "./tools/registry.ts";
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
/** Liveness cadence: daemon_health ticks, MCP health observation, and worker re-arming (not a cap on any work). */
const DAEMON_TICK_MS = 30_000;
/**
 * Informational pending_deliveries medium for zero-model owner alerts. Routing is by the payload's delivery
 * `kind` (OWNER_DELIVERY_KINDS), never by this name: a real plugin medium called `owner-dm` keeps its own replies.
 */
export const OWNER_DM_DELIVERY = "owner-dm";
/** Delivery kinds resolved to the verified owner DM at send time. */
export const OWNER_DELIVERY_KINDS: ReadonlySet<string> = new Set(["health_alert", "owner_notice"]);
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
/** Fixed wording: a durable retry may already have acted, so it is held for review instead of replayed. */
export const TURN_RETRY_REVIEW_NOTICE = "Sorry — I couldn't finish your earlier request, and it may already have taken an action, so I didn't retry it automatically. The owner has been asked to review it.";
/** A recovery pass that claimed nothing never re-arms sooner than this (no 0 ms spin). */
const TURN_RECOVERY_MIN_REARM_MS = 1_000;
const OUTBOUND_INTENT_CONFLICT = /conflicting session, medium, target, or run ID/;
type OwnerTarget = { medium: string; target: MediumDeliveryTarget; conversationId: string };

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
  private readonly objectivesWake: ObjectivesWakeContributor;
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
  private readonly reloadHandlers = new Map<string, Set<Reload>>();
  private reloadTail: Promise<unknown> = Promise.resolve();
  private activeReloads = 0;
  private startPromise?: Promise<Bound>;
  private stopPromise?: Promise<void>;
  private started = false;
  private admission: Admission = { kind: "open" };
  private cancelLeaseExpiry?: () => void;
  private readonly configWatchers = new Map<string, { watcher: FSWatcher; names: Set<string> }>();
  private reloadTimer?: ReturnType<typeof setTimeout>;
  private pendingWatchReload = false;
  private piSpillCleanup?: ReturnType<typeof startPiSpillCleanup>;
  // Resilience workers (v0.0.22): durable turn retry, single-logical-delivery queue, and the daemon tick.
  private workersRunning = false;
  private bootRecorded = false;
  private tickTimer?: ReturnType<typeof setInterval>;
  private recoveryTimer?: { at: number; cancel: () => void };
  private deliveryTimer?: { at: number; cancel: () => void };
  private readonly workerTasks = new Set<Promise<unknown>>();
  private activeTurnRecoveries = 0;
  private activeDeliveries = 0;
  private mcpDegraded = new Map<string, string>();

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
    const cliWake = options.localOnly ? options.onCliWake : undefined;
    this.engine = new DaemonEngine(() => this.assertAdmission(), cfg, this.db, this.transcripts, this.tools,
      ({ medium, channelId }) => medium === "cli" ? cliWake !== undefined
        : !options.localOnly && !!channelId?.trim() && this.mediums.has(medium), this.policyResolver());
    // One identity per daemon incarnation: route probes, recovery_work claims, and daemon_health are fenced by it.
    this.engine.daemonId = `daemon:${process.pid}:${randomUUID()}`;
    this.engine.onRouteHealthEvent = (event) => this.observeRouteHealth(event);
    // A live turn parked at needs_review (e.g. a mutation, then an outage): the owner always hears; the user hears
    // when the turn was a human turn eligible for durable retry (internal wakes have no one waiting on them).
    this.engine.onTurnNeedsReview = (record) => this.enqueueTurnFailureNotice(record, true,
      { userNotice: parseTurnRecoveryAdmission(record.admission)?.eligible === true });
    this.engine.registerRunner(new PiRunner(cfg, this.db, this.tools));
    this.tools.registerMany(createBuiltinTools(cfg, this.processes, this.pluginSkillDirs));
    const l2 = createEventTools(this.db.dbPath);
    this.closeEventTools = l2.close;
    this.tools.registerMany(l2.tools);
    this.subagents = new SubagentManager(cfg, this.db, this.engine, this.bus, async (medium, target, text, { sessionId, runId }) => {
      const adapter = this.mediums.get(medium);
      if (!adapter) return;
      const intent = { operationId: `wake:${runId}`, sessionId, runId, medium, target };
      return this.deliverWithIntent(intent, () => adapter.deliver(target, text, { runId }));
    }, cliWake);
    this.tools.registerMany(createSubagentAndSessionTools(this.subagents, this.engine, this.transcripts, cfg));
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
      onSessionArchived: (sessionId) => this.objectivesWake.forget(sessionId),
    });
    const objectiveDeps: ObjectiveRuntimeDeps = {
      cfg: () => this.cfg,
      db: this.db,
      identities: () => this.identities,
      policyResolver: () => this.policyResolver(),
      runAuthority: this.engine,
      stewardScope: this.steward.stewardScope,
    };
    this.objectivesWake = createObjectivesWakeContributor(objectiveDeps);
    this.engine.registerWakeContributor(this.objectivesWake);
    // Wake dedupe trusts only what a committed turn persisted; an aborted turn re-emits next time.
    this.engine.onTurnCommitted = (sessionId, runId) => this.objectivesWake.confirm(sessionId, runId);
    this.bus.on("session.ephemeralEnded", ({ sessionId }) => this.objectivesWake.forget(sessionId));
    // A human message is a check-in reply only for objectives in that conversation the speaker may control.
    this.engine.canControlObjectiveForIngress = (ctx, objective) =>
      canControlObjective(objectiveCallerFromContext(objectiveDeps, ctx), objective);
    this.tools.registerMany(createObjectiveTools({
      ...objectiveDeps,
      onCancelObjective: async (objectiveId, reason, ctx) => {
        this.subagents.cancelActiveRunsForObjective(objectiveId, reason, ctx ?? undefined);
      },
      onRecordChildOutcome: (runId, declaration, turnRunId) => {
        this.subagents.recordChildOutcomeDeclaration(runId, declaration, turnRunId);
      },
    }));
    this.subagents.hasJudgeCapability = () => Boolean(this.capabilities.get(OBJECTIVE_JUDGE_CAPABILITY)?.impl);
    this.subagents.onChildTerminalForJudge = (child, objective, declaredOutcome) => {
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
      });
    };
    this.subagents.assertObjectiveControl = (ctx, objective) => {
      const caller = objectiveCallerFromContext(objectiveDeps, ctx);
      if (!canControlObjective(caller, objective)) {
        throw new Error("Objective not found or not accessible for control");
      }
    };
    this.subagents.resolveStewardOrigin = (ctx, objectiveId): StewardOrigin | undefined => {
      const scope = this.steward.stewardScope(ctx.sessionKey);
      if (!scope) return undefined;
      if (!objectiveId || !scope.has(objectiveId)) {
        throw new Error("A steward turn may only spawn an orchestrator for an assigned objectiveId");
      }
      const objective = this.db.getObjective(objectiveId);
      if (!objective || objective.parkedAt !== null || (objective.status !== "open" && objective.status !== "blocked")) {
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
    if (cfg.cron.enabled) this.tools.registerMany(createCronTools(this.cron, cfg));
    this.api = new LocalApiServer(cfg, this.engine, this.db, this.transcripts, {
      reloadConfig: options.configPath ? () => this.reloadConfig() : undefined,
      quiesce: (options) => this.quiesce(options),
      unquiesce: (options) => this.unquiesce(options),
      cron: this.cron,
      subagents: { sweepLedger: () => {
        this.assertAdmission();
        return this.subagents.sweepLedger();
      } },
      objectives: this.objectivesOperatorApi(),
      getStatus: () => this.status(),
      getPublicStatus: () => ({ ok: true, agent: this.cfg.agent.id, version: getPackageVersion(), pid: process.pid,
        uptimeSec: Math.floor((Date.now() - this.startedAt) / 1000) }),
      toolCatalog: () => this.tools.catalog(),
      invokePluginRpc: (pluginId, method, params, requestSignal) => this.invokePluginRpc(pluginId, method, params, requestSignal),
    });
    this.wireChildObservations();
  }

  private policyResolver(cfg = this.cfg, identities = this.identities): ToolPolicyResolver {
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
      pendingDeliveries: this.db.listPendingDeliveries({ states: ["pending", "delivering"] }).length,
      // Ambiguous sends on non-idempotent media: never retried (a retry could double-post); reconcile out of band.
      unknownDeliveries: this.db.listPendingDeliveries({ states: ["unknown"] }).length,
      heartbeatStatus: this.cron.heartbeatStatus(),
    };
  }

  private degradedComponents(): Array<{ component: string; scopeKey: string; reason: string | null; since: number | null }> {
    const routes = this.db.listRouteHealth({ unhealthyOnly: true }).map(({ scopeKey, reason, firstFailureAt }) =>
      ({ component: scopeKey, scopeKey, reason, since: firstFailureAt }));
    const mcp = this.mcpHealth()?.degradedNamespaces() ?? [];
    const incidents = new Map(this.db.listHealthIncidents().filter(({ state }) => state !== "closed")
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
    const { deliveryMedium: medium, deliveryChannel: channelId } = job;
    if (!medium || !channelId) throw new Error("Cron announcement requires a medium and channel");
    const creator = job.creatorPrincipal?.principal;
    const accountId = creator?.medium === medium && creator.channelId === channelId ? creator.accountId : undefined;
    const target: MediumDeliveryTarget = { channelId, threadId: job.deliveryThreadTs, ...(accountId && { accountId }) };
    const source = turnRunId === undefined ? {} : { runId: turnRunId };
    const intent = {
      operationId: `cron:${run.id}`, sessionId: run.sessionId ?? this.db.ensureSession({
        sessionKey: `cron:${job.id}:deliveries`, lane: "cron", principal: { medium: "cron", chatType: "internal" },
      }).sessionId,
      ...source, medium, target,
    };
    await this.deliverWithIntent(intent, () => this.cronMedium(medium).deliver(target, text, { signal, ...source }));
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
    this.db.recordOutboundIntent({ ...intent, status: "committed", platformReceipt: receipt });
    return receipt;
  }

  private objectivesOperatorApi() {
    const api = createObjectivesOperatorApi({
      db: this.db,
      sweep: () => {
        this.assertAdmission();
        return this.steward.sweep();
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

  /**
   * A medium-verified sender who is the owner: `identities.owner` when configured, otherwise a permissions
   * admin. Never inferred from an unverified claim or a conversation's peer ID.
   */
  private isVerifiedOwner(principal: Principal): boolean {
    if (principal.senderVerified !== true) return false;
    const enriched = this.identities.enrichPrincipal(rawPrincipal(principal));
    return this.cfg.identities?.owner?.length
      ? enriched.personId === "_owner" || matchesPrincipalList(this.cfg.identities.owner, enriched)
      : isAdminPrincipal(this.cfg, enriched);
  }

  private findOwnerDirectTarget(): OwnerTarget | null {
    for (const { conversation, principal } of this.db.listVerifiedDirectConversations()) {
      if (!conversation.nativeChannelId || !this.mediums.has(conversation.medium) || principal.medium !== conversation.medium) continue;
      // Ensure the verified owner event actually belongs to this DM (not a sessions_send from another conversation).
      const matchesDest = (principal.channelId != null && principal.channelId === conversation.nativeChannelId)
        || (conversation.nativePeerId != null && principal.userId === conversation.nativePeerId);
      if (!matchesDest || !this.isVerifiedOwner(principal)) continue;
      return {
        medium: conversation.medium, conversationId: conversation.conversationId,
        target: { channelId: conversation.nativeChannelId, threadId: conversation.threadId, accountId: conversation.accountId },
      };
    }
    return null;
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
      if (originIsOwnerDm && first) {
        medium = first.originMedium;
        target = { channelId: first.originChannelId!, threadId: first.originThreadId, accountId: first.originAccountId };
        destination = first.originConversationId;
      } else {
        const ownerTarget = this.findOwnerDirectTarget();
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
    const same = (medium: string | null | undefined, channelId: string | null | undefined, threadId?: string | null) =>
      medium === intent.medium && channelId === intent.target.channelId && (threadId ?? null) === (intent.target.threadId ?? null);
    if (first && same(first.originMedium, first.originChannelId, first.originThreadId)) return first.originConversationId;
    const owner = this.findOwnerDirectTarget();
    return owner && same(owner.medium, owner.target.channelId, owner.target.threadId) ? owner.conversationId : null;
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
      sdkApiVersion: SDK_API_VERSION,
      sdkMinorVersion: SDK_MINOR_VERSION,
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
      commitIngress: (input) => engine.commitIngress(input),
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
    const reload = this.reloadTail.then(() => this.applyReload()).finally(() => { this.activeReloads--; });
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
      controlBundle: next.controlBundle, identities: next.identities, toolPolicies: next.toolPolicies,
      toolAccess: next.toolAccess, surfaceCeilings: next.surfaceCeilings,
    };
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
      (section === "plugins" && failedPlugins.length > 0) || !isDeepStrictEqual(afterReload[section], next[section]));
    const retentionChanged = cfg.runtime.codemode.spillRetentionSec !== applied.runtime.codemode.spillRetentionSec;
    const stewardChanged = cfg.objectives.enabled !== applied.objectives.enabled
      || !isDeepStrictEqual(cfg.objectives.steward, applied.objectives.steward);
    Object.assign(cfg, applied);
    this.identities = identities;
    this.controlBundle = bundle;
    this.configFingerprint = configFingerprint;
    this.engine.updateToolPolicy(this.policyResolver());
    for (const warning of candidatePolicy.diagnostics(true)) console.warn(`[policy] ${warning}`);
    if (retentionChanged && this.piSpillCleanup) await this.configurePiSpillCleanup();
    if (stewardChanged && this.started && !this.options.localOnly) this.steward.restart();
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
    this.startPromise ??= this.boot();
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
    this.db.sweepInterruptedOnBoot();
    this.recoverResilienceOnBoot();
    this.db.reconcileObjectivesOnStartup(Date.now(), this.cfg.objectives.steward.initialCheckDelaySec);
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
    this.subagents.startLedgerSweeper();
    void this.subagents.recoverInterrupted()
      .catch((err: unknown) => console.error("[child restart recovery]", err));
    this.cron.start();
    this.steward.start();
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
      cronDrained, this.processes.stop(), ...this.workerTasks]);
    await this.piSpillCleanup?.stop();
    for (const stop of this.cleanups.reverse()) {
      try { await stop(); } catch (err) { console.warn("[plugin stop]", err); }
    }
    this.pluginRpcs.clear();
    this.capabilities.clear();
    this.closeEventTools();
    this.transcripts.close();
    if (this.bootRecorded) {
      // A clean stop: the next boot does not report an unclean exit.
      try { this.db.recordDaemonCleanStop(this.engine.daemonId); }
      catch (err) { console.warn("[daemon health] could not record clean stop:", errorMessage(err)); }
    }
    try { this.releaseLock?.(); }
    finally { this.db.close(); }
  }

  // ---------------------------------------------------------------------------
  // Resilience (v0.0.22): boot recovery, zero-model health alerts, durable turn retry and delivery workers.
  // ---------------------------------------------------------------------------

  /** Boot recovery for state a previous incarnation could not settle. Never runs a model. */
  private recoverResilienceOnBoot(): void {
    const daemonId = this.engine.daemonId;
    const now = Date.now();
    const boot = this.db.recordDaemonBoot(daemonId, now);
    this.bootRecorded = true;
    this.db.reclaimStaleRouteProbes(daemonId);
    // Turns first: a crashed attempt past an effect barrier is parked at needs_review before any background claim is
    // reclaimed, so the Ledger reminder or Steward check that launched it is consumed, never released back as due.
    const turns = this.db.recoverActiveTurnAttemptsOnBoot(now);
    const { steward } = this.cfg.objectives;
    this.db.reclaimStaleRecoveryWork(daemonId, {
      now, maxRemindersPerRun: this.cfg.subagents.ledger.maxRemindersPerRun,
      // A check that may already have acted backs off fully instead of running again at once.
      stewardReviewHoldMs: Math.max(steward.maxBackoffSec, steward.initialCheckDelaySec, steward.minRecheckSec) * 1000 || 3_600_000,
    });
    const deliveries = this.db.recoverPendingDeliveriesOnBoot(now);
    if (turns.interruptedAttempts || turns.needsReview.length || deliveries) {
      console.warn("[boot recovery]", { interruptedAttempts: turns.interruptedAttempts, rescheduled: turns.rescheduled.length,
        needsReview: turns.needsReview.length, deliveries });
    }
    // A turn that crashed past an effect barrier is never replayed: tell its user and the owner (zero-model).
    for (const record of turns.needsReview) this.enqueueTurnFailureNotice(record, true);
    if (boot.uncleanPrevious && this.cfg.runtime.healthAlerts?.enabled) {
      const lastTick = boot.previous?.lastTickAt;
      this.enqueueOwnerAlert(`health:daemon:${boot.current.bootCount}:unclean_restart`,
        `OODA restarted after an unclean exit${lastTick ? ` (last heartbeat ${new Date(lastTick).toISOString()})` : ""}. `
        + "Interrupted turns resume automatically; anything that may have run is held for review.", now);
    }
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

  /** Liveness tick: daemon_health, MCP health, and re-arming the durable workers. */
  tick(now = Date.now()): void {
    try { this.db.recordDaemonTick(this.engine.daemonId, now); }
    catch (err) { console.warn("[daemon health] tick failed:", errorMessage(err)); }
    this.observeMcpHealth(now);
    this.scheduleTurnRecovery();
    this.scheduleDeliveries();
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
   * MCP servers that were down at boot (and their rediscovery) feed health incidents: a failure observation per
   * tick while degraded, and a positive recovery only once the namespace is explicitly `healthy` again. A
   * namespace removed or disabled in config (absent from namespaceStatuses) retires its incident quietly: that
   * is not a recovery and never sends a "recovered" alert.
   */
  observeMcpHealth(now = Date.now()): void {
    const health = this.mcpHealth();
    if (!health) {
      // The MCP plugin was unloaded or removed: its namespaces are retired, not recovered. Close any persisted open
      // `mcp:*` incident quietly so it never lingers as a degraded component (no "recovered" alert).
      this.mcpDegraded = new Map();
      try {
        for (const incident of this.db.listHealthIncidents()) {
          if (!incident.scopeKey.startsWith("mcp:") || incident.state === "closed") continue;
          this.recordHealth({ scopeKey: incident.scopeKey, component: incident.component, ok: true }, now, { quiet: true });
        }
      } catch (err) { console.warn("[mcp health]", errorMessage(err)); }
      return;
    }
    let degraded: Map<string, string>;
    let statuses: Map<string, McpNamespaceStatus> | null;
    try {
      degraded = new Map(health.degradedNamespaces().map(({ namespace, error }) => [namespace, error]));
      statuses = typeof health.namespaceStatuses === "function"
        ? new Map(health.namespaceStatuses().map(({ namespace, status }) => [namespace, status])) : null;
    } catch (err) { console.warn("[mcp health]", errorMessage(err)); return; }
    // Legacy capability (no namespaceStatuses): a namespace that is not degraded counts as healthy.
    const statusOf = (namespace: string): McpNamespaceStatus | undefined =>
      degraded.has(namespace) ? "unreachable" : statuses ? statuses.get(namespace) : "healthy";
    const settled = new Set([...this.mcpDegraded.keys()].filter((namespace) => !degraded.has(namespace)));
    for (const incident of this.db.listHealthIncidents()) {
      const namespace = incident.scopeKey.startsWith("mcp:") ? incident.scopeKey.slice(4) : undefined;
      if (namespace && incident.state !== "closed" && !degraded.has(namespace)) settled.add(namespace);
    }
    for (const namespace of degraded.keys()) {
      this.recordHealth({ scopeKey: `mcp:${namespace}`, component: `mcp:${namespace}`, ok: false, reason: "mcp_unreachable" }, now);
    }
    for (const namespace of settled) {
      const status = statusOf(namespace);
      const observation = { scopeKey: `mcp:${namespace}`, component: `mcp:${namespace}`, ok: true };
      if (status === "healthy") this.recordHealth(observation, now);
      else if (status === undefined) this.recordHealth(observation, now, { quiet: true });
      // pending / registration_error: neither a failure nor a recovery yet.
    }
    this.mcpDegraded = degraded;
  }

  private observeRouteHealth(event: RouteHealthEvent): void {
    this.recordHealth({ scopeKey: event.scopeKey, component: event.component, ok: event.ok, reason: event.reason }, Date.now());
    // The route recovered and its waiting durable retries were made due: wake the recovery worker now.
    if (event.ok && event.recovered) this.scheduleTurnRecovery();
  }

  /**
   * Coalesce an observation into an incident episode and enqueue its zero-model owner alert, exactly once: the
   * incident transition and its deterministic alert outbox row commit in one SQLite transaction. `quiet` closes
   * an incident without any alert (its component was retired, not recovered).
   */
  private recordHealth(observation: { scopeKey: string; component: string; ok: boolean; reason?: string }, now: number,
    { quiet = false }: { quiet?: boolean } = {}): void {
    const alerts = this.cfg.runtime.healthAlerts;
    try {
      // Resolved before the transaction: planAlert runs inside it and must not call back into StateDb.
      const sessionId = alerts?.enabled && !quiet ? this.healthAlertSessionId() : null;
      const { alerts: queued } = this.db.recordHealthObservationWithAlert({
        ...observation, reason: observation.reason ?? null, failureThreshold: alerts?.enabled ? alerts.failureThreshold : 0, now,
      }, (transition) => {
        if (!sessionId || !alerts?.enabled) return null;
        if (transition.phase === "recovered" && !alerts.notifyRecovery) return null;
        return this.incidentAlertPlan(transition, sessionId);
      });
      if (queued.length) this.scheduleDeliveries(now);
    } catch (err) {
      console.warn("[health incident]", { scopeKey: observation.scopeKey, error: errorMessage(err) });
    }
  }

  private healthAlertSessionId(): string {
    return this.db.ensureSession({
      sessionKey: "system:health-alerts", lane: "heartbeat", principal: { medium: "heartbeat", chatType: "internal", isBot: true },
    }).sessionId;
  }

  /** Pure: the deterministic alert outbox row for one incident transition (safe inside the write transaction). */
  private incidentAlertPlan({ phase, incident }: HealthAlertTransition, sessionId: string): Omit<EnqueuePendingDeliveryInput, "now"> {
    return this.ownerAlertPlan(`health:${incident.scopeKey}:${incident.episode}:${phase}`, incidentAlertText(incident, phase),
      sessionId, "health_alert");
  }

  private ownerAlertPlan(operationId: string, text: string, sessionId: string, kind: "health_alert" | "owner_notice"):
    Omit<EnqueuePendingDeliveryInput, "now"> {
    return { operationId, sessionId, medium: OWNER_DM_DELIVERY, target: { channelId: OWNER_DM_DELIVERY }, payload: { kind, text } };
  }

  /** Zero-model owner alert: queued durably and delivered straight to the verified owner DM (no model call). */
  private enqueueOwnerAlert(operationId: string, text: string, now: number, kind: "health_alert" | "owner_notice" = "health_alert"): void {
    try {
      this.db.enqueuePendingDelivery({ ...this.ownerAlertPlan(operationId, text, this.healthAlertSessionId(), kind), now });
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
      const attempt = this.db.listTurnAttempts(recovery.eventId).at(-1);
      return Object.assign({
        runId: attempt?.runId ?? `turn-recovery:${recovery.eventId}`, sessionId: recovery.sessionId, text: TURN_RETRY_NOTICE,
        runner: attempt?.runner ?? this.cfg.runtime.backend, model: attempt?.model ?? "", durationMs: 0,
      } satisfies RunnerTurnResult, { retryScheduled: true, retryAt: recovery.nextAt, eventId: recovery.eventId });
    }
  }

  /**
   * Arm the durable-retry timer from the earliest *claimable* retry. `notBefore` is the minimum re-arm floor
   * after a pass that claimed nothing, so a row that is due but not claimable can never spin the timer at 0 ms.
   */
  private scheduleTurnRecovery(notBefore = 0): void {
    if (!this.workersRunning) return;
    let next: number | null;
    try { next = this.engine.nextTurnRecoveryAt(); }
    catch (err) { console.warn("[turn recovery] could not schedule:", errorMessage(err)); return; }
    if (next === null) return;
    next = Math.max(next, notBefore);
    if (this.recoveryTimer && this.recoveryTimer.at <= next) return;
    this.recoveryTimer?.cancel();
    const at = next;
    const cancel = startTimer(Math.max(0, at - Date.now()), () => {
      if (this.recoveryTimer?.at === at) this.recoveryTimer = undefined;
      this.runDueTurnRecoveries();
    });
    this.recoveryTimer = { at, cancel };
  }

  /**
   * Replay every due durable retry. A recovered answer settles atomically with its `turn:<eventId>:final` outbox
   * row (delivery-only retry); every terminal non-settled outcome tells the user, and a review hold tells the owner.
   */
  runDueTurnRecoveries(now = Date.now()): Promise<unknown> {
    // Maintenance holds the queue; the tick or unquiesce re-arms it.
    if (!this.workersRunning || this.isQuiesced()) return Promise.resolve([]);
    this.activeTurnRecoveries++;
    let claimedNothing = true;
    return this.trackWorker(this.engine.processDueTurnRecoveries(now, (delivery) => this.recoveredTurnDelivery(delivery))
      .then((outcomes) => {
        claimedNothing = outcomes.length === 0;
        for (const outcome of outcomes) this.noticeTerminalTurnRecovery(outcome);
        return outcomes;
      })
      .catch((err: unknown) => { console.error("[turn recovery]", err); return []; })
      .finally(() => {
        this.activeTurnRecoveries--;
        this.scheduleTurnRecovery(claimedNothing ? Date.now() + TURN_RECOVERY_MIN_REARM_MS : 0);
        this.scheduleDeliveries();
      }));
  }

  /** The conversation-level reply target for a durable turn, or null when it has no native channel to answer in. */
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

  /**
   * The recovered final reply as a delivery plan: the engine settles the turn and enqueues it in one transaction.
   * Enqueued even while the medium is not loaded; the delivery worker sends it once the medium is back.
   */
  private recoveredTurnDelivery({ record, admission, result }: TurnRecoveryDelivery): EnqueuePendingDeliveryInput | null {
    return this.turnReplyPlan(record, admission.conversationId, { kind: "turn_final", text: result.text }, result.runId);
  }

  /** Terminal outcomes that leave a user who saw TURN_RETRY_NOTICE without an answer. */
  private static readonly NOTIFIED_CANCEL_REASONS = new Set(["session_unavailable", "retry_disabled", "ineligible", "ingress_unavailable"]);

  /**
   * A durable retry that ended without an answer (exhausted, needs_review, replay_failed, session_unavailable)
   * gets a fixed-text `turn:<eventId>:final` notice so nobody is left waiting; a review hold also alerts the owner
   * (zero-model). Superseded / already-answered / user-cancelled turns stay silent.
   */
  private noticeTerminalTurnRecovery(outcome: Pick<TurnRecoveryOutcome, "eventId" | "sessionId" | "status" | "reason" | "recovery">): void {
    const state = outcome.recovery?.state ?? outcome.status;
    const reason = outcome.recovery?.reason ?? outcome.reason;
    const review = state === "needs_review";
    if (!review && state !== "exhausted"
      && !(state === "cancelled" && reason !== undefined && reason !== null && OodaDaemon.NOTIFIED_CANCEL_REASONS.has(reason))) return;
    this.enqueueTurnFailureNotice({ eventId: outcome.eventId, sessionId: outcome.sessionId, admission: outcome.recovery?.admission }, review);
  }

  private enqueueTurnFailureNotice({ eventId, sessionId, admission }: { eventId: string; sessionId: string; admission?: unknown },
    review: boolean, { userNotice = true }: { userNotice?: boolean } = {}): void {
    const now = Date.now();
    try {
      const conversationId = admission && typeof admission === "object" && typeof Reflect.get(admission, "conversationId") === "string"
        ? Reflect.get(admission, "conversationId") as string
        : this.db.getSessionById(sessionId)?.conversationId;
      // A background wake (Steward check / Ledger reminder) has nobody waiting on it: the owner hears, never a user.
      const background = parseTurnRecoveryAdmission(admission)?.background === true;
      const plan = userNotice && !background ? this.turnReplyPlan({ eventId, sessionId }, conversationId,
        { kind: "turn_notice", text: review ? TURN_RETRY_REVIEW_NOTICE : TURN_RETRY_FAILED_NOTICE }) : null;
      if (plan) this.db.enqueuePendingDelivery(plan);
      if (review) {
        this.enqueueOwnerAlert(`turn:${eventId}:needs_review`,
          `OODA held a retried turn for review (event ${eventId}): it may already have taken an action, so it was not `
          + "replayed automatically. The user was told it was not retried.", now, "owner_notice");
      }
      this.scheduleDeliveries(now);
    } catch (err) {
      console.warn("[turn recovery] could not enqueue failure notice", { eventId, error: errorMessage(err) });
    }
  }

  // --- Single logical delivery ---

  private scheduleDeliveries(now = Date.now()): void {
    if (!this.workersRunning) return;
    let next: number | null = null;
    for (const { nextAt } of this.db.listPendingDeliveries({ states: ["pending"] })) {
      const at = nextAt ?? now;
      if (next === null || at < next) next = at;
    }
    if (next === null) return;
    if (this.deliveryTimer && this.deliveryTimer.at <= next) return;
    this.deliveryTimer?.cancel();
    const at = next;
    const cancel = startTimer(Math.max(0, at - Date.now()), () => {
      if (this.deliveryTimer?.at === at) this.deliveryTimer = undefined;
      void this.processDueDeliveries();
    });
    this.deliveryTimer = { at, cancel };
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

  private deliveryRetryAt(delivery: PendingDeliveryRecord, now: number): number {
    const delay = turnRetryDelayMs(Math.max(0, delivery.attempts - 1), this.cfg.runtime.turnRetry);
    return now + (delay > 0 ? delay : DAEMON_TICK_MS);
  }

  /** `turnRetry.maxRetries` / `maxAgeSec` bound delivery retries too (0 = unlimited). */
  private deliveryExhausted(delivery: PendingDeliveryRecord, now: number): boolean {
    const { maxRetries } = this.cfg.runtime.turnRetry;
    return (maxRetries > 0 && delivery.attempts > maxRetries) || this.deliveryExpired(delivery, now);
  }

  /** Older than `turnRetry.maxAgeSec` (0 = unlimited): too stale to send at all. */
  private deliveryExpired(delivery: PendingDeliveryRecord, now: number): boolean {
    const { maxAgeSec } = this.cfg.runtime.turnRetry;
    return maxAgeSec > 0 && now - delivery.createdAt >= maxAgeSec * 1000;
  }

  private async sendPendingDelivery(delivery: PendingDeliveryRecord): Promise<void> {
    const { operationId } = delivery;
    const now = Date.now();
    const payload = delivery.payload && typeof delivery.payload === "object" ? delivery.payload as { text?: unknown; kind?: unknown } : {};
    const text = typeof payload.text === "string" ? payload.text : "";
    const settle = (state: "failed" | "unknown" | "cancelled" | "delivered", error?: string) =>
      this.db.settlePendingDelivery(operationId, state, null, { error: error ?? null, now: Date.now() });
    // Provably unsent (or safely re-sendable): retry within the turnRetry bounds, else settle as failed.
    const retry = (error: string) => this.deliveryExhausted(delivery, now)
      ? settle("failed", error)
      : this.db.settlePendingDelivery(operationId, "pending", this.deliveryRetryAt(delivery, now), { error, now });
    try {
      if (!text.trim()) { settle("cancelled", "empty_payload"); return; }
      // Checked before any send, not only after a failure: an expired reply is settled without invoking the adapter.
      if (this.deliveryExpired(delivery, now)) { settle("failed", "max_age"); return; }
      let medium = delivery.medium;
      let target = delivery.target;
      // Routed by explicit delivery kind, never by medium name: a plugin medium named `owner-dm` keeps its replies.
      if (typeof payload.kind === "string" && OWNER_DELIVERY_KINDS.has(payload.kind)) {
        const owner = this.findOwnerDirectTarget();
        if (!owner) { retry("owner_unreachable"); return; }
        ({ medium, target } = owner);
      }
      const adapter = this.mediums.get(medium);
      if (!adapter) { retry("medium_unavailable"); return; }
      const idempotent = adapter.supportsIdempotentDelivery === true;
      const intent = { operationId, sessionId: delivery.sessionId, ...(delivery.runId && { runId: delivery.runId }), medium, target };
      // Whether *this* send is deduplicable is recorded with the intent itself, before the adapter is invoked.
      const reserved = this.db.reserveOutboundIntentIfAbsent(intent, { idempotentSend: idempotent });
      if (reserved === "already_committed") { settle("delivered"); return; }
      if (reserved !== "reserved") {
        // An earlier send may have landed. Resending is safe only when BOTH the original send was recorded as
        // idempotent (the platform can dedupe it by operationId) AND the current adapter dedupes: an ambiguity left
        // by a non-idempotent adapter is never resent after a swap to an idempotent one (that adapter cannot dedupe a
        // post it never made), nor one left by an idempotent adapter after a swap to a non-idempotent one.
        if (!idempotent || this.db.getOutboundIntent(operationId)?.idempotentSend !== true) {
          settle("unknown", `outbound_${reserved}`);
          return;
        }
        this.db.recordOutboundIntent({ ...intent, status: "in_flight" });
      }
      let receipt: Awaited<ReturnType<OodaMedium["deliver"]>>;
      try {
        receipt = await adapter.deliver(target, text, { operationId, ...(delivery.runId && { runId: delivery.runId }) });
      } catch (err) {
        const error = errorMessage(err).slice(0, 200);
        if (idempotent) {
          // The medium dedupes by operationId, so a retry under the same ID never posts twice. The throw is still
          // ambiguous (the post may have landed): record `unknown`, never `failed`, so the ambiguity survives an
          // adapter swap and only an idempotent adapter may ever resend it.
          this.db.recordOutboundIntent({ ...intent, status: "unknown" });
          retry(error);
          return;
        }
        // Ambiguous: the post may have been accepted. Never retry (that could duplicate it); surface it instead.
        this.db.recordOutboundIntent({ ...intent, status: "unknown" });
        settle("unknown", error);
        console.warn("[delivery] outcome unknown; not retried", { operationId, medium });
        return;
      }
      this.db.recordOutboundIntent({ ...intent, status: "committed", platformReceipt: receipt });
      settle("delivered");
    } catch (err) {
      const error = errorMessage(err).slice(0, 200);
      console.warn("[delivery]", { operationId, error });
      // A conflicting outbound intent is permanent: retrying can never succeed.
      try { if (OUTBOUND_INTENT_CONFLICT.test(error)) settle("failed", error); else retry(error); }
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
