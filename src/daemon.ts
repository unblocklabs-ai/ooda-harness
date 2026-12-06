import { realpathSync, watch, type FSWatcher } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import { SDK_API_VERSION, SDK_MINOR_VERSION } from "@unblocklabs/ooda-sdk";
import type {
  MediumDeliveryTarget, OodaHostContext, OodaLogger, OodaMedium, OodaPluginApi, OodaService,
} from "@unblocklabs/ooda-sdk";
import { LocalApiServer } from "./api/server.ts";
import { defaultCodemodeSpillRetentionSec, ensureHarnessDirs, getPackageVersion, loadConfig, resolveConfigPath, stateDbPath } from "./config.ts";
import { OodaEngine } from "./core/engine.ts";
import { HarnessEventBus } from "./core/events.ts";
import { CronScheduler, DaemonDrainingError } from "./cron/scheduler.ts";
import { createCronTools } from "./cron/tools.ts";
import { loadPlugin, type PluginSkillDir } from "./plugins/loader.ts";
import { PiRunner } from "./runners/pi-runner.ts";
import { startPiSpillCleanup } from "./runners/pi-spills.ts";
import { StateDb } from "./store/db.ts";
import { OodaTranscriptReader } from "./store/transcript-reader.ts";
import { SubagentManager } from "./subagents/manager.ts";
import { createSubagentAndSessionTools } from "./subagents/tools.ts";
import { createBuiltinTools, ProcessManager } from "./tools/builtins.ts";
import { createEventTools } from "./tools/event-tools.ts";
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
type PluginStatus = { id: string; package: string; version: string | null; enabled: boolean; loaded: boolean };
type RpcHandler = Parameters<OodaHostContext["registerRpc"]>[1];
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

  override commitIngress(input: Parameters<OodaEngine["commitIngress"]>[0]) {
    this.admit();
    return super.commitIngress(input);
  }

  override async dispatchTurn(input: Parameters<OodaEngine["dispatchTurn"]>[0]) {
    this.admit();
    return super.dispatchTurn(input);
  }

  override async runTurn(input: Parameters<OodaEngine["runTurn"]>[0]) {
    this.admit();
    return super.runTurn(input);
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
  private readonly startedAt = Date.now();
  private restartRequired: string[] = [];
  private failedPlugins: string[] = [];
  private readonly loadedPlugins: PluginStatus[] = [];
  private readonly pluginSkillDirs: PluginSkillDir[] = [];
  private readonly capabilities = new Map<string, { pluginId: string; impl: unknown }>();
  private readonly pluginRpcs = new Map<string, RpcRegistrations>();
  private readonly activeRpcs = new Set<AbortController>();
  private readonly closeEventTools: () => void;
  private readonly processes = new ProcessManager();
  private releaseLock?: () => void;
  private readonly mediums = new Map<string, OodaMedium>();
  private readonly services = new Map<string, OodaService>();
  private readonly cleanups: (() => Promise<void>)[] = [];
  private readonly reloadHandlers = new Map<string, Set<Reload>>();
  private reloadTail: Promise<unknown> = Promise.resolve();
  private startPromise?: Promise<Bound>;
  private stopPromise?: Promise<void>;
  private started = false;
  private quiescing = false;
  private quiescedUntil: number | null = null;
  private configWatcher?: FSWatcher;
  private reloadTimer?: ReturnType<typeof setTimeout>;
  private piSpillCleanup?: ReturnType<typeof startPiSpillCleanup>;

  constructor(cfg: OodaConfig, options: OodaDaemonOptions = {}) {
    this.cfg = cfg;
    this.options = options;
    this.configPath = options.configPath;
    this.bootConfig = structuredClone(cfg);
    this.configFingerprint = options.configFingerprint ?? null;
    ensureHarnessDirs(cfg);
    this.db = new StateDb(stateDbPath(cfg), this.bus, { deferMigrate: true });
    this.transcripts = new OodaTranscriptReader(this.db.dbPath, cfg.agent.id, this.bus);
    this.tools = new ToolRegistry(cfg);
    this.engine = new DaemonEngine(() => this.assertAdmission(), cfg, this.db, this.transcripts, this.tools);
    this.engine.registerRunner(new PiRunner(cfg, this.db, this.tools));
    this.tools.registerMany(createBuiltinTools(cfg, this.processes, this.pluginSkillDirs));
    const l2 = createEventTools(this.db.dbPath);
    this.closeEventTools = l2.close;
    this.tools.registerMany(l2.tools);
    this.subagents = new SubagentManager(cfg, this.db, this.engine, this.bus, async (medium, target, text, { sessionId, runId }) => {
      const adapter = this.mediums.get(medium);
      if (!adapter) return;
      // Record the logical wake delivery even when an adapter doesn't track its own sends.
      const intent = { operationId: `wake:${runId}`, sessionId, runId, medium, target };
      this.db.recordOutboundIntent({ ...intent, status: "in_flight" });
      let receipt: Awaited<ReturnType<OodaMedium["deliver"]>>;
      try {
        receipt = await adapter.deliver(target, text, { runId });
      } catch (err) {
        this.db.recordOutboundIntent({ ...intent, status: "unknown" });
        throw err;
      }
      this.db.recordOutboundIntent({ ...intent, status: "committed", platformReceipt: receipt });
      return receipt;
    }, options.localOnly ? options.onCliWake : undefined);
    this.tools.registerMany(createSubagentAndSessionTools(this.subagents, this.engine, this.transcripts, cfg));
    this.cron = new CronScheduler(cfg, this.db, this.engine, (job, run, text) => this.deliverCron(job, run, text), this.bus,
      async (id, target) => this.cronMedium(id).previewDelivery?.(target), () => this.isQuiesced());
    if (cfg.cron.enabled) this.tools.registerMany(createCronTools(this.cron, cfg));
    this.api = new LocalApiServer(cfg, this.engine, this.db, this.transcripts, {
      reloadConfig: options.configPath ? () => this.reloadConfig() : undefined,
      quiesce: (options) => this.quiesce(options),
      unquiesce: () => this.unquiesce(),
      cron: this.cron,
      subagents: { sweepLedger: () => {
        this.assertAdmission();
        return this.subagents.sweepLedger();
      } },
      getStatus: () => this.status(),
      invokePluginRpc: (pluginId, method, params, requestSignal) => this.invokePluginRpc(pluginId, method, params, requestSignal),
    });
    this.wireChildObservations();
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
    };
  }

  private isQuiesced(): boolean {
    if (this.quiescedUntil !== null && Date.now() >= this.quiescedUntil) {
      this.quiescing = false;
      this.quiescedUntil = null;
    }
    return this.quiescing;
  }

  private assertAdmission(): void {
    if (this.isQuiesced()) throw new DaemonDrainingError();
  }

  quiesce({ leaseMs = 30_000 }: { leaseMs?: number } = {}) {
    if (this.stopPromise) throw new DaemonDrainingError();
    const work = this.backgroundWork();
    const activeTurns = this.engine.listActiveTurns().length;
    if (activeTurns || work.runningChildRuns || work.runningCronRuns || work.pendingIngress || work.activeRpcs) {
      return { ok: false, busy: true, activeTurns, ...work } as const;
    }
    this.quiescing = true;
    this.quiescedUntil = leaseMs > 0 ? Date.now() + leaseMs : null;
    return { ok: true, quiesced: true, leaseMs } as const;
  }

  unquiesce() {
    if (this.stopPromise) throw new DaemonDrainingError();
    this.quiescing = false;
    this.quiescedUntil = null;
    return { ok: true, quiesced: false } as const;
  }

  private async invokePluginRpc(pluginId: string, method: string, params: unknown, requestSignal?: AbortSignal) {
    this.assertAdmission();
    const registrations = this.pluginRpcs.get(pluginId);
    const handler = registrations?.reloaded?.get(method) ?? registrations?.base.get(method);
    if (!handler) return;
    const controller = new AbortController();
    const signal = requestSignal ? AbortSignal.any([controller.signal, requestSignal]) : controller.signal;
    signal.throwIfAborted();
    this.activeRpcs.add(controller);
    try { return { result: await handler(params, { signal }) }; }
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

  private async deliverCron(job: CronJobRecord, run: CronRunRecord, text: string): Promise<void> {
    if (!job.deliveryMedium || !job.deliveryChannel) throw new Error("Cron announcement requires a medium and channel");
    const target: MediumDeliveryTarget = { channelId: job.deliveryChannel, threadId: job.deliveryThreadTs };
    const receipt = {
      operationId: `cron:${run.id}`, sessionId: run.sessionId ?? this.db.ensureSession({
        sessionKey: `cron:${job.id}:deliveries`, lane: "cron", principal: { medium: "cron", chatType: "internal" },
      }).sessionId,
      runId: run.id, medium: job.deliveryMedium, target,
    };
    this.db.recordOutboundIntent({ ...receipt, status: "in_flight" });
    let message: { messageId?: string };
    try {
      message = await this.cronMedium(job.deliveryMedium).deliver(target, text);
    } catch (err) {
      this.db.recordOutboundIntent({ ...receipt, status: "unknown" });
      throw err;
    }
    this.db.recordOutboundIntent({ ...receipt, status: "committed", platformReceipt: message });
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
      listTools: (allowedNames) => tools.list(allowedNames).map(({ name, label, description, parameters, outputSchema }) => ({
        name, label, description, parameters: structuredClone(parameters),
        ...(outputSchema && { outputSchema: structuredClone(outputSchema) }),
      })),
      recordOutboundIntent: (intent) => this.db.recordOutboundIntent(intent),
    };
    return {
      host,
      registerTool: (tool) => tools.register(tool),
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
        register(this.services, service);
        this.cleanups.push(() => service.stop());
        if (service.onConfigReload) addReload((next) => service.onConfigReload?.(next));
      },
    };
  }

  reloadConfig(): Promise<ReloadResult> {
    if (this.stopPromise) return Promise.reject(new Error("Daemon closed"));
    const reload = this.reloadTail.then(() => this.applyReload());
    this.reloadTail = reload.catch(() => {});
    return reload;
  }

  private async applyReload(): Promise<ReloadResult> {
    const { configPath } = this;
    if (!configPath) throw new Error("No config file was configured for this daemon");
    const { config: next, configFingerprint } = loadConfig(configPath, { required: true });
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
    };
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
    if (retentionChanged && this.piSpillCleanup) await this.configurePiSpillCleanup();
    this.restartRequired = restartRequired;
    this.failedPlugins = failedPlugins;
    this.configFingerprint = configFingerprint;
    this.watchConfig();
    return { reloaded, restartRequired: [...restartRequired], failedPlugins: [...failedPlugins] };
  }

  private watchConfig(): void {
    const { configPath } = this;
    if (!this.started || !configPath || !this.cfg.config.hotReload) {
      this.closeConfigWatcher();
      return;
    }
    if (this.configWatcher) return;
    this.configWatcher = watch(path.dirname(configPath), { persistent: false }, (_event, filename) => {
      if (filename !== null && filename !== path.basename(configPath)) return;
      clearTimeout(this.reloadTimer);
      this.reloadTimer = setTimeout(async () => {
        try {
          const { restartRequired } = await this.reloadConfig();
          if (restartRequired.length) console.warn("[config] restart required:", restartRequired.join(", "));
        } catch (err) {
          console.warn("[config] reload failed:", err);
        }
      }, this.cfg.config.reloadDebounceMs).unref();
    });
    this.configWatcher.on("error", (err) => {
      this.closeConfigWatcher();
      console.warn("[config] watcher failed:", err);
    });
  }

  private closeConfigWatcher(): void {
    clearTimeout(this.reloadTimer);
    this.configWatcher?.close();
    this.configWatcher = undefined;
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
    this.releaseLock = this.db.acquireDaemonLock();
    this.db.migrate();
    this.db.sweepInterruptedOnBoot();
    await this.configurePiSpillCleanup();
    const dir = this.configPath ? path.dirname(this.configPath) : this.cfg.agent.workspace;
    for (const plugin of this.cfg.plugins) {
      const enabled = plugin.enabled !== false;
      const loaded = enabled ? await loadPlugin(plugin, dir, this.pluginApi(plugin)) : null;
      if (loaded) this.pluginSkillDirs.push(...loaded.skillDirs);
      this.loadedPlugins.push({ id: plugin.id, package: plugin.package, version: loaded?.manifest.version ?? null,
        enabled, loaded: loaded !== null });
    }
    this.engine.getRunner();
    for (const service of this.services.values()) {
      await service.start();
    }
    if (this.options.localOnly) return { apiPort: null, apiSocket: null };
    for (const medium of this.mediums.values()) {
      this.cleanups.push(() => medium.stop());
      await medium.start();
    }
    const bound = await this.api.start();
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
    this.quiescing = true;
    this.quiescedUntil = null;
    for (const controller of this.activeRpcs) controller.abort(new DaemonDrainingError());
    await this.startPromise?.catch(() => {});
    this.started = false;
    this.closeConfigWatcher();
    await this.reloadTail;
    await this.piSpillCleanup?.stop();
    this.cron.stop();
    await Promise.allSettled([this.api.stop(), this.subagents.dispose(), this.engine.dispose(), this.cron.drain(), this.processes.stop()]);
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
