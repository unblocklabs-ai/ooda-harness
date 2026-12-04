import { watch, type FSWatcher } from "node:fs";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { SDK_API_VERSION, SDK_MINOR_VERSION } from "@unblocklabs/ooda-sdk";
import type {
  MediumDeliveryTarget, OodaHostContext, OodaLogger, OodaMedium, OodaPluginApi, OodaService,
} from "@unblocklabs/ooda-sdk";
import { LocalApiServer } from "./api/server.ts";
import { ensureHarnessDirs, loadConfig, stateDbPath } from "./config.ts";
import { OodaEngine } from "./core/engine.ts";
import { HarnessEventBus } from "./core/events.ts";
import { CronScheduler } from "./cron/scheduler.ts";
import { createCronTools } from "./cron/tools.ts";
import { loadPlugin } from "./plugins/loader.ts";
import { PiRunner } from "./runners/pi-runner.ts";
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
  localOnly?: boolean;
  onCliWake?: (reply: TurnResult) => void;
}

type Reload = NonNullable<OodaService["onConfigReload"]>;
type Bound = { apiPort: number | null; apiSocket: string | null };
type ReloadResult = { reloaded: string[]; restartRequired: string[]; failedPlugins: string[] };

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
  private configWatcher?: FSWatcher;
  private reloadTimer?: ReturnType<typeof setTimeout>;

  constructor(cfg: OodaConfig, options: OodaDaemonOptions = {}) {
    this.cfg = cfg;
    this.options = options;
    ensureHarnessDirs(cfg);
    this.db = new StateDb(stateDbPath(cfg), this.bus, { deferMigrate: true });
    this.transcripts = new OodaTranscriptReader(this.db.dbPath, cfg.agent.id, this.bus);
    this.tools = new ToolRegistry(cfg);
    this.engine = new OodaEngine(cfg, this.db, this.transcripts, this.tools);
    this.engine.registerRunner(new PiRunner(cfg, this.db, this.tools));
    this.tools.registerMany(createBuiltinTools(cfg, this.processes));
    const l2 = createEventTools(this.db.dbPath);
    this.closeEventTools = l2.close;
    this.tools.registerMany(l2.tools);
    this.subagents = new SubagentManager(cfg, this.db, this.engine, this.bus, async (medium, target, text) =>
      this.mediums.get(medium)?.deliver(target, text), options.localOnly ? options.onCliWake : undefined);
    this.tools.registerMany(createSubagentAndSessionTools(this.subagents, this.engine, this.transcripts, cfg));
    this.cron = new CronScheduler(cfg, this.db, this.engine, (job, run, text) => this.deliverCron(job, run, text), this.bus,
      async (id, target) => this.cronMedium(id).previewDelivery?.(target));
    if (cfg.cron.enabled) this.tools.registerMany(createCronTools(this.cron, cfg));
    this.api = new LocalApiServer(cfg, this.engine, this.db, {
      reloadConfig: options.configPath ? () => this.reloadConfig() : undefined,
      cron: this.cron,
      subagents: this.subagents,
      getExtraStatus: () => ({
        toolsRegistered: this.tools.list().length,
        mediums: [...this.mediums.keys()],
        cronEnabled: cfg.cron.enabled,
      }),
    });
    this.wireChildObservations();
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
    const host: OodaHostContext = {
      sdkApiVersion: SDK_API_VERSION,
      sdkMinorVersion: SDK_MINOR_VERSION,
      agentId: cfg.agent.id, agentName: cfg.agent.name, timezone: cfg.agent.timezone,
      workspace: cfg.agent.workspace, stateDir: cfg.agent.stateDir,
      get defaults() { return {
        provider: cfg.runtime.provider, model: cfg.runtime.model, thinkingLevel: cfg.runtime.thinkingLevel,
        autoApproveRunnerPrompts: cfg.permissions.autoApproveRunnerPrompts, claudeIdleTimeoutSec: cfg.runtime.claudeCli.idleTimeoutSec,
      }; },
      get pluginConfig() { return daemon.resolvedPluginConfig(cfg.plugins.find((item) => item.id === plugin.id) ?? plugin); },
      logger, transcripts: this.transcripts.pluginView(),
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
    const { configPath } = this.options;
    if (!configPath) throw new Error("No config file was configured for this daemon");
    const { config: next } = loadConfig(configPath, { required: true });
    const { cfg } = this;
    const { workspace, stateDir, id, name, timezone } = cfg.agent;
    const plugins = cfg.plugins.map((current) => {
      const same = next.plugins.find((item) => item.id === current.id && item.package === current.package &&
        (item.enabled ?? true) === (current.enabled ?? true));
      return same && (isDeepStrictEqual(same.config, current.config) || this.reloadHandlers.get(current.id)?.size)
        ? same : current;
    });
    const applied: OodaConfig = {
      ...cfg, config: next.config, agent: { ...next.agent, workspace, stateDir, id, name, timezone },
      runtime: next.runtime, prompt: next.prompt, permissions: next.permissions, tools: next.tools, plugins,
    };
    const restartRequired = (Object.keys(applied) as (keyof OodaConfig)[])
      .filter((section) => !isDeepStrictEqual(applied[section], next[section]));
    const reloaded: string[] = [];
    const failedPlugins: string[] = [];
    for (const [i, plugin] of plugins.entries()) {
      const handlers = this.reloadHandlers.get(plugin.id);
      if (!handlers?.size) continue;
      const previous = this.resolvedPluginConfig(cfg.plugins[i]);
      const updated = this.resolvedPluginConfig(plugin, next.runtime);
      if (isDeepStrictEqual(previous, updated)) continue;
      try {
        for (const listener of handlers) await listener(structuredClone(updated));
        reloaded.push(plugin.id);
      } catch (err) {
        plugins[i] = cfg.plugins[i];
        if (plugin.id === "ooda-runner-claude") applied.runtime = { ...applied.runtime, claudeCli: cfg.runtime.claudeCli };
        if (plugin.id === "ooda-runner-codex") applied.runtime = { ...applied.runtime, codexCli: cfg.runtime.codexCli };
        failedPlugins.push(plugin.id);
        console.warn(`[reload:${plugin.id}]`, err);
      }
    }
    Object.assign(cfg, applied);
    this.watchConfig();
    return { reloaded, restartRequired, failedPlugins };
  }

  private watchConfig(): void {
    const { configPath } = this.options;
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
    const dir = this.options.configPath ? path.dirname(this.options.configPath) : this.cfg.agent.workspace;
    for (const plugin of this.cfg.plugins) {
      if (plugin.enabled !== false) await loadPlugin(plugin, dir, this.pluginApi(plugin));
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
    await this.startPromise?.catch(() => {});
    this.started = false;
    this.closeConfigWatcher();
    await this.reloadTail;
    this.cron.stop();
    await Promise.allSettled([this.api.stop(), this.subagents.dispose(), this.engine.dispose(), this.cron.drain(), this.processes.stop()]);
    for (const stop of this.cleanups.reverse()) {
      try { await stop(); } catch (err) { console.warn("[plugin stop]", err); }
    }
    this.closeEventTools();
    this.transcripts.close();
    try { this.releaseLock?.(); }
    finally { this.db.close(); }
  }
}
