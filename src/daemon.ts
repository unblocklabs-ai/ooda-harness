import { randomUUID } from "node:crypto";
import { existsSync, realpathSync, watch, type FSWatcher } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import { SDK_API_VERSION, SDK_MINOR_VERSION } from "@unblocklabs/ooda-sdk";
import type {
  MediumDeliveryTarget, OodaHostContext, OodaLogger, OodaMedium, OodaPluginApi, OodaService,
} from "@unblocklabs/ooda-sdk";
import { LocalApiServer } from "./api/server.ts";
import { defaultCodemodeSpillRetentionSec, ensureHarnessDirs, getPackageVersion, loadConfig, resolveConfigPath, stateDbPath } from "./config.ts";
import { loadAuthoritySnapshot } from "./control-bundle.ts";
import { OodaEngine } from "./core/engine.ts";
import { errorMessage } from "./core/errors.ts";
import { HarnessEventBus } from "./core/events.ts";
import { isDuration, startTimer } from "./core/timer.ts";
import { CronScheduler, DaemonDrainingError } from "./cron/scheduler.ts";
import { validateCronPolicyReferences } from "./cron/read.ts";
import { createCronTools } from "./cron/tools.ts";
import type { IdentitySnapshot } from "./identities.ts";
import { loadPlugin, type PluginSkillDir } from "./plugins/loader.ts";
import { PiRunner } from "./runners/pi-runner.ts";
import { startPiSpillCleanup } from "./runners/pi-spills.ts";
import { StateDb } from "./store/db.ts";
import { OodaTranscriptReader } from "./store/transcript-reader.ts";
import { SubagentManager } from "./subagents/manager.ts";
import { createSubagentAndSessionTools } from "./subagents/tools.ts";
import { createBuiltinTools, ProcessManager } from "./tools/builtins.ts";
import { createEventTools } from "./tools/event-tools.ts";
import { ToolPolicyResolver } from "./tool-policy.ts";
import { ToolRegistry } from "./tools/registry.ts";
import type { CronJobRecord, CronRunRecord, OodaConfig, PluginConfig, TurnResult } from "./types.ts";

export interface OodaDaemonOptions {
  configPath?: string;
  configFingerprint?: string | null;
  localOnly?: boolean;
  onCliWake?: (reply: TurnResult) => void;
}

type Reload = NonNullable<OodaService["onConfigReload"]>;
type Bound = { apiPort: number | null; apiSocket: string | null };
type ReloadResult = { reloaded: string[]; restartRequired: string[]; failedPlugins: string[] };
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
    this.cron = new CronScheduler(cfg, this.db, this.engine, (job, run, text, signal, turnRunId) =>
      this.deliverCron(job, run, text, signal, turnRunId), this.bus,
      async (id, target, signal) => this.cronMedium(id).previewDelivery?.(target, { signal }), () => this.isQuiesced());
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
      getStatus: () => this.status(),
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
    };
  }

  private backgroundWork() {
    return {
      runningChildRuns: this.db.countRunningChildRuns(),
      runningCronRuns: this.cron.runningCount(),
      pendingIngress: this.engine.pendingAdmissions,
      activeRpcs: this.activeRpcs.size,
      activeReloads: this.activeReloads,
      pendingWakes: this.subagents.pendingWakeCount,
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
      dispatchTurn: (input) => engine.dispatchTurn(input),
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
      service: next.service, update: next.update,
      controlBundle: next.controlBundle, identities: next.identities, toolPolicies: next.toolPolicies,
      toolAccess: next.toolAccess, surfaceCeilings: next.surfaceCeilings,
    };
    const candidatePolicy = this.policyResolver(applied, identities);
    candidatePolicy.validateCatalog();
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
    Object.assign(cfg, applied);
    this.identities = identities;
    this.controlBundle = bundle;
    this.configFingerprint = configFingerprint;
    this.engine.updateToolPolicy(this.policyResolver());
    for (const warning of candidatePolicy.diagnostics(true)) console.warn(`[policy] ${warning}`);
    if (retentionChanged && this.piSpillCleanup) await this.configurePiSpillCleanup();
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
    policy.validateCatalog();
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
    this.started = true;
    this.watchConfig();
    return { apiPort: bound.port, apiSocket: bound.socketPath };
  }

  stop(): Promise<void> {
    return this.stopPromise ??= this.shutdown();
  }

  private async shutdown(): Promise<void> {
    this.admission = { kind: "stopping" };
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
    await Promise.allSettled([mediaStopped, rpcsDrained, this.api.stop(), this.subagents.dispose(), this.engine.dispose(),
      cronDrained, this.processes.stop()]);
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
}
