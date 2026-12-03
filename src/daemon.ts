import { watch, type FSWatcher } from "node:fs";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { SDK_API_VERSION, SDK_MINOR_VERSION } from "@unblocklabs/ooda-sdk";
import type {
  MediumDeliveryTarget, OodaHostContext, OodaLogger, OodaMedium, OodaPluginApi, OodaService,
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
import type { CronJobRecord, CronRunRecord, OodaConfig, PluginConfig } from "./types.ts";

export interface OodaDaemonOptions {
  configPath?: string;
  localOnly?: boolean;
}

type Reload = NonNullable<OodaService["onConfigReload"]>;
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
    this.db = new StateDb(path.join(cfg.agent.stateDir, "ooda.db"), this.bus);
    this.transcripts = new OodaTranscriptReader(this.db.dbPath, cfg.agent.id, this.bus);
    this.tools = new ToolRegistry(cfg);
    this.engine = new OodaEngine(cfg, this.db, this.transcripts, this.tools, this.bus);
    this.engine.registerRunner(new PiRunner(cfg, this.db, this.tools));
    this.tools.registerMany(createBuiltinTools(cfg));
    const l2 = createEventTools(this.db.dbPath);
    this.closeEventTools = l2.close;
    this.tools.registerMany(l2.tools);
    this.subagents = new SubagentManager(cfg, this.db, this.engine, this.bus);
    this.tools.registerMany(createSubagentAndSessionTools(this.subagents, this.engine, this.transcripts, cfg));
    this.cron = new CronScheduler(cfg, this.db, this.engine, this.bus, (job, run, text) => this.deliverCron(job, run, text));
    if (cfg.cron.enabled) this.tools.registerMany(createCronTools(this.cron, cfg));
    this.api = new LocalApiServer(cfg, this.engine, this.db, {
      reloadConfig: options.configPath ? () => this.reloadConfig() : undefined,
      getExtraStatus: () => ({
        toolsRegistered: this.tools.list().length,
        mediums: [...this.mediums.keys()],
        cronEnabled: cfg.cron.enabled,
      }),
    });
    this.wireChildObservations();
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
      const medium = this.mediums.get(job.deliveryMedium);
      if (!medium) throw new Error(`No medium registered: ${job.deliveryMedium}`);
      message = await medium.deliver(target, text);
    } catch (err) {
      this.db.recordOutboundIntent({ ...receipt, status: "unknown" });
      throw err;
    }
    this.db.recordOutboundIntent({ ...receipt, status: "committed", platformReceipt: message });
  }

  private resolvedPluginConfig(plugin: PluginConfig): Record<string, unknown> {
    // Preserve legacy CLI settings only for the matching runner plugin.
    const runtime = this.cfg.runtime;
    const runnerConfig = plugin.id === "ooda-runner-claude" ? runtime.claudeCli
      : plugin.id === "ooda-runner-codex" ? runtime.codexCli : {};
    const current = this.cfg.plugins.find((item) => item.id === plugin.id);
    return structuredClone({ ...runnerConfig, ...current?.config });
  }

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
      get pluginConfig() { return daemon.resolvedPluginConfig(plugin); },
      logger, transcripts: this.transcripts.pluginView(),
      children: {
        onEvent: (listener) => this.bus.on("child.lifecycle", (event) => listener(structuredClone(event))),
        setCardMessageId: (id, messageId) => this.db.setChildCardMessageId(id, messageId),
      },
      commitIngress: (input) => engine.commitIngress(input),
      dispatchTurn: (input) => engine.dispatchTurn(input),
      isSessionRunning: (id) => engine.isRunning(id),
      steerSession: (id, text) => engine.steer(id, text),
      abortSession: (id) => engine.abort(id),
      executeTool: (name, params, call) => engine.executeTool(name, params, call),
      listTools: (allowedNames) => tools.list(allowedNames).map(({ name, label, description, parameters }) => ({
        name, label, description, parameters: structuredClone(parameters),
      })),
      recordOutboundIntent: (intent) => this.db.recordOutboundIntent(intent),
    };
    return {
      host,
      registerTool: (tool) => tools.register(tool),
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

  reloadConfig(): Promise<{ restartRequired: string[] }> {
    if (this.stopPromise) return Promise.reject(new Error("Daemon closed"));
    const reload = this.reloadTail.then(() => this.applyReload());
    this.reloadTail = reload.catch(() => {});
    return reload;
  }

  private async applyReload(): Promise<{ restartRequired: string[] }> {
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
      runtime: next.runtime, permissions: next.permissions, tools: next.tools, plugins,
    };
    const restartRequired = (Object.keys(applied) as (keyof OodaConfig)[])
      .filter((section) => !isDeepStrictEqual(applied[section], next[section]));
    Object.assign(cfg, applied);
    for (const plugin of plugins) {
      for (const listener of this.reloadHandlers.get(plugin.id) ?? []) {
        try { await listener(this.resolvedPluginConfig(plugin)); }
        catch (err) { console.warn(`[reload:${plugin.id}]`, err); }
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
    await this.reloadTail;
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
