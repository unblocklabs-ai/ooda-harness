import { watch, type FSWatcher } from "node:fs";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { SDK_API_VERSION } from "@unblocklabs/ooda-sdk";
import type {
  ChildRunInfo, OodaCronApi, OodaHostContext, OodaLogger, OodaMedium, OodaPluginApi, OodaService,
} from "@unblocklabs/ooda-sdk";
import { LocalApiServer } from "./api/server.ts";
import { ensureHarnessDirs, loadConfig } from "./config.ts";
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
import { createBuiltinTools } from "./tools/builtins.ts";
import { createEventTools } from "./tools/event-tools.ts";
import { ToolRegistry } from "./tools/registry.ts";
import type { OodaConfig, PluginConfig } from "./types.ts";

export interface OodaDaemonOptions {
  configPath?: string;
  localOnly?: boolean;
}

type Reload = Parameters<OodaHostContext["onConfigReload"]>[0];
type Bound = { apiPort: number | null; apiSocket: string | null };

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
  private readonly mediums = new Map<string, OodaMedium>();
  private readonly services = new Map<string, OodaService>();
  private readonly cleanups: (() => Promise<void>)[] = [];
  private readonly reloadHandlers = new Map<string, Set<Reload>>();
  private startPromise?: Promise<Bound>;
  private stopPromise?: Promise<void>;
  private started = false;
  private configWatcher?: FSWatcher;
  private reloadTimer?: ReturnType<typeof setTimeout>;

  constructor(cfg: OodaConfig, options: OodaDaemonOptions = {}) {
    this.cfg = cfg;
    this.options = options;
    ensureHarnessDirs(cfg);
    this.db = new StateDb(path.join(cfg.agent.stateDir, "ooda.db"));
    this.transcripts = new OodaTranscriptReader(this.db.dbPath, cfg.agent.id);
    this.tools = new ToolRegistry(cfg);
    this.engine = new OodaEngine(cfg, this.db, this.transcripts, this.tools, this.bus);
    this.engine.registerRunner(new PiRunner(cfg, this.db, this.tools));
    this.tools.registerMany(createBuiltinTools(cfg));
    const l2 = createEventTools(this.db.dbPath);
    this.closeEventTools = l2.close;
    this.tools.registerMany(l2.tools);
    this.subagents = new SubagentManager(cfg, this.db, this.engine, this.bus);
    this.tools.registerMany(createSubagentAndSessionTools(this.subagents, this.engine, this.transcripts, cfg));
    this.cron = new CronScheduler(cfg, this.db, this.engine, this.bus, async (job, run, text) => {
      if (!job.deliveryMedium || !job.deliveryChannel) throw new Error("Cron announcement requires a medium and channel");
      const target = { channelId: job.deliveryChannel, threadTs: job.deliveryThreadTs };
      const receipt = {
        operationId: `cron:${run.id}`, sessionId: run.sessionId ?? this.db.ensureSession({
          sessionKey: `cron:${job.id}:deliveries`, lane: "cron", principal: { medium: "cron", chatType: "internal" },
        }).sessionId,
        runId: run.id, medium: job.deliveryMedium, target,
      };
      this.db.recordOutboundIntent({ ...receipt, status: "in_flight" });
      let message: { messageId?: string };
      try {
        message = await this.deliver(job.deliveryMedium, target, text);
      } catch (err) {
        this.db.recordOutboundIntent({ ...receipt, status: "unknown" });
        throw err;
      }
      this.db.recordOutboundIntent({ ...receipt, status: "committed", platformReceipt: message });
    });
    if (cfg.cron.enabled) this.tools.registerMany(createCronTools(this.cron, cfg));
    this.api = new LocalApiServer(cfg, this.engine, this.db, {
      reloadConfig: options.configPath ? () => this.reloadConfig() : undefined,
      getExtraStatus: () => ({
        toolsRegistered: this.tools.list().length,
        mediums: [...this.mediums.keys()],
        cronEnabled: cfg.cron.enabled,
      }),
    });
    const observeChild = (child: ChildRunInfo, phase: "spawned" | "completed" | "failed" | "killed") => {
      this.engine.observe({
        kind: "child_run", phase, agentId: cfg.agent.id, runId: child.runId,
        childSessionId: child.childSessionId, parentSessionId: child.parentSessionId, label: "subagent",
        durationMs: child.endedAt === null ? undefined : child.endedAt - child.startedAt,
        isError: phase === "failed", timestampMs: Date.now(),
      });
    };
    this.bus.on("child.spawned", ({ child }) => observeChild(child, "spawned"));
    this.bus.on("child.ended", ({ child }) => {
      if (child.status !== "running") observeChild(child, child.status);
    });
    this.bus.on("child.progress", ({ runId, childSessionId, parentSessionId, toolName, isError, durationMs }) => {
      this.engine.observe({
        kind: "child_run", phase: "progress", agentId: cfg.agent.id, runId, childSessionId, parentSessionId,
        label: "subagent", toolName, isError, durationMs, timestampMs: Date.now(),
      });
    });
  }

  private deliver: OodaHostContext["deliverToMedium"] = async (id, target, text, opts) => {
    const medium = this.mediums.get(id);
    if (!medium) throw new Error(`No medium registered: ${id}`);
    return medium.deliver(target, text, opts);
  };

  private pluginApi(plugin: PluginConfig): OodaPluginApi {
    const { cfg, engine, tools } = this;
    const register = <T extends { id: string }>(map: Map<string, T>, item: T) => {
      if (map.has(item.id)) throw new Error(`Duplicate plugin registration: ${item.id}`);
      map.set(item.id, item);
    };
    const logger: OodaLogger = {
      debug: (msg, meta) => console.debug(`[${plugin.id}] ${msg}`, meta ?? ""),
      info: (msg, meta) => console.info(`[${plugin.id}] ${msg}`, meta ?? ""),
      warn: (msg, meta) => console.warn(`[${plugin.id}] ${msg}`, meta ?? ""),
      error: (msg, meta) => console.error(`[${plugin.id}] ${msg}`, meta ?? ""),
    };
    const cron: OodaCronApi = {
      list: (includeDisabled) => this.cron.listJobs(includeDisabled),
      get: (id) => this.cron.getJob(id),
      upsert: (spec) => {
        const existing = spec.id ? this.cron.getJob(spec.id) : null;
        if (existing && existing.ownerPluginId !== plugin.id) throw new Error(`Cron job not owned by ${plugin.id}: ${spec.id}`);
        return this.cron.upsertJob({ ...spec, ownerPluginId: plugin.id });
      },
      remove: (id) => this.cron.getJob(id)?.ownerPluginId === plugin.id && this.cron.removeJob(id),
      runNow: async (id) => ({ ...await this.cron.runNow(id) }),
      onReconciled: (listener) => this.bus.on("cron.reconciled", ({ jobs }) => listener(jobs)),
    };
    const daemon = this;
    const host: OodaHostContext = {
      sdkApiVersion: SDK_API_VERSION,
      agentId: cfg.agent.id, agentName: cfg.agent.name, timezone: cfg.agent.timezone,
      workspace: cfg.agent.workspace, stateDir: cfg.agent.stateDir,
      get config() { return { ...cfg }; },
      get pluginConfig() { return cfg.plugins.find((item) => item.id === plugin.id)?.config ?? {}; },
      logger, transcripts: this.transcripts, cron,
      children: {
        onSpawned: (listener) => this.bus.on("child.spawned", ({ child }) => listener(child)),
        onProgress: (listener) => this.bus.on("child.progress", listener),
        onEnded: (listener) => this.bus.on("child.ended", ({ child }) => listener(child)),
        setCardMessageId: (id, messageId) => this.db.setChildCardMessageId(id, messageId),
      },
      commitIngress: (input) => engine.commitIngress(input),
      ingestHistoricalEvent: (input) => engine.commitIngress(input),
      dispatchTurn: (input) => engine.dispatchTurn(input),
      isSessionRunning: (id) => engine.isRunning(id),
      steerSession: (id, text) => engine.steer(id, text),
      abortSession: (id) => engine.abort(id),
      executeTool: (name, params, ctx) => tools.execute(name, params, ctx),
      listTools: (allowedNames) => tools.list(allowedNames),
      deliverToMedium: this.deliver,
      recordOutboundIntent: (intent) => this.db.recordOutboundIntent(intent),
      onTurnEnded: (listener) => engine.onTurnEnded(listener),
      onMessageCommitted: (listener) => engine.onMessageCommitted(listener),
      onConfigReload(listener) {
        const handlers = daemon.reloadHandlers.get(plugin.id) ?? new Set<Reload>();
        daemon.reloadHandlers.set(plugin.id, handlers);
        handlers.add(listener);
        return () => { handlers.delete(listener); };
      },
    };
    return {
      host,
      registerTool: (tool) => tools.register(tool),
      registerTools: (items) => tools.registerMany(items),
      registerMedium: (medium) => {
        register(this.mediums, medium);
        if (medium.onConfigReload) host.onConfigReload((_cfg, next) => medium.onConfigReload?.(next));
      },
      registerRunner: (runner) => engine.registerRunner(runner),
      registerWakeContributor: (contributor) => engine.registerWakeContributor(contributor),
      registerObserver: (observer) => engine.registerObserver(observer),
      registerService: (service) => {
        register(this.services, service);
        this.cleanups.push(() => service.stop());
        if (service.onConfigReload) host.onConfigReload((_cfg, next) => service.onConfigReload?.(next));
      },
    };
  }

  reloadConfig(): { restartRequired: string[] } {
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
      runtime: next.runtime, permissions: next.permissions, plugins,
    };
    const restartRequired = (Object.keys(applied) as (keyof OodaConfig)[])
      .filter((section) => !isDeepStrictEqual(applied[section], next[section]));
    Object.assign(cfg, applied);
    for (const plugin of plugins) {
      for (const listener of this.reloadHandlers.get(plugin.id) ?? []) {
        void Promise.resolve().then(() => listener({ ...cfg }, plugin.config ?? {}))
          .catch((err: unknown) => console.warn(`[reload:${plugin.id}]`, err));
      }
    }
    this.watchConfig();
    return { restartRequired };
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
      this.reloadTimer = setTimeout(() => {
        try {
          const { restartRequired } = this.reloadConfig();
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
    this.cron.stop();
    await Promise.allSettled([this.api.stop(), this.subagents.dispose(), this.engine.dispose(), this.cron.drain()]);
    for (const stop of this.cleanups.reverse()) {
      try { await stop(); } catch (err) { console.warn("[plugin stop]", err); }
    }
    this.closeEventTools();
    this.transcripts.close();
    this.db.close();
  }
}
