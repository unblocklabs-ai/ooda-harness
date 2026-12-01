import { watch } from "node:fs";
import type { FSWatcher } from "node:fs";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { LocalApiServer } from "./api/server.ts";
import { BrowserManager } from "./browser/manager.ts";
import { createBrowserTool } from "./browser/tool.ts";
import { ensureHarnessDirs, loadConfig } from "./config.ts";
import { OodaEngine } from "./core/engine.ts";
import { HarnessEventBus } from "./core/events.ts";
import { CronScheduler } from "./cron/scheduler.ts";
import { createCronTools } from "./cron/tools.ts";
import { McpManager } from "./mcp/client.ts";
import { MemoryManager } from "./memory/manager.ts";
import { createMemoryTools } from "./memory/tools.ts";
import { OtelExporter } from "./otel/exporter.ts";
import { ClaudeCliRunner } from "./runners/claude-cli-runner.ts";
import { CodexCliRunner } from "./runners/codex-cli-runner.ts";
import { PiRunner } from "./runners/pi-runner.ts";
import { StateDb } from "./store/db.ts";
import { SubagentManager } from "./subagents/manager.ts";
import { createSubagentAndSessionTools } from "./subagents/tools.ts";
import { SlackAdapter } from "./surfaces/slack/adapter.ts";
import { createSlackTools } from "./surfaces/slack/tools.ts";
import { createBuiltinTools } from "./tools/builtins.ts";
import { ToolRegistry } from "./tools/registry.ts";
import type { OodaConfig } from "./types.ts";

export interface OodaDaemonOptions {
  skipSlackStart?: boolean;
  configPath?: string;
}

export class OodaDaemon {
  readonly cfg: OodaConfig;
  readonly db: StateDb;
  readonly bus: HarnessEventBus;
  readonly tools: ToolRegistry;
  readonly engine: OodaEngine;
  readonly browser: BrowserManager;
  readonly memory: MemoryManager;
  readonly mcp: McpManager;
  readonly otel: OtelExporter;
  readonly subagents: SubagentManager;
  readonly cron: CronScheduler;
  readonly slack: SlackAdapter | null;
  readonly api: LocalApiServer;

  private started = false;
  private configWatcher?: FSWatcher;
  private reloadTimer?: ReturnType<typeof setTimeout>;
  private unsubMemorySync: (() => void) | null = null;
  private readonly memoryTools: ReturnType<typeof createMemoryTools>;
  private readonly options: OodaDaemonOptions;

  constructor(cfg: OodaConfig, options: OodaDaemonOptions = {}) {
    this.cfg = cfg;
    this.options = options;
    ensureHarnessDirs(cfg);

    this.db = new StateDb(path.join(cfg.agent.stateDir, "ooda.db"));
    this.bus = new HarnessEventBus();
    this.tools = new ToolRegistry();
    this.engine = new OodaEngine(cfg, this.db, this.bus);

    // 1. Telemetry
    this.otel = new OtelExporter(cfg, this.bus);

    // 2. Register all 3 first-class turn runners
    this.engine.registerRunner(new PiRunner(cfg, this.db, this.tools));
    this.engine.registerRunner(new ClaudeCliRunner(cfg, this.db, this.tools));
    this.engine.registerRunner(new CodexCliRunner(cfg, this.db, this.tools));

    // 3. Built-in tools (process, web_search, web_fetch, skills_search, skills_read)
    this.tools.registerMany(createBuiltinTools(cfg));

    // 4. Browser manager & tool
    this.browser = new BrowserManager(cfg, this.db);
    if (cfg.browser.enabled) {
      this.tools.register(createBrowserTool(this.browser));
    }

    // 5. Memory manager & tools + auto-recall hook
    this.memory = new MemoryManager(cfg, this.db);
    this.memoryTools = createMemoryTools(this.memory);
    this.engine.setMemoryHook(this.memory);
    if (cfg.memory.enabled) {
      this.tools.registerMany(this.memoryTools);
    }

    // 6. Subagents & cross-session tools
    this.subagents = new SubagentManager(cfg, this.db, this.engine, this.bus);
    this.tools.registerMany(createSubagentAndSessionTools(this.subagents, this.engine, this.db, cfg));

    // 7. Slack adapter & tools
    const slackConfigured =
      cfg.slack.enabled && Boolean(cfg.slack.botToken?.trim()) && Boolean(cfg.slack.appToken?.trim());
    this.slack = slackConfigured ? new SlackAdapter(cfg, this.db, this.engine, this.bus) : null;
    if (this.slack) {
      this.tools.registerMany(createSlackTools(this.slack.webClient, cfg, this.db));
    }

    // 8. Cron & heartbeat scheduler + cron/automations tools
    this.cron = new CronScheduler(
      cfg,
      this.db,
      this.engine,
      this.bus,
      async (channel, text, threadTs) => {
        if (this.slack) {
          await this.slack.postMessage(channel, text, threadTs);
        } else {
          console.log(`[cron:deliver:${channel}${threadTs ? `/${threadTs}` : ""}] ${text}`);
        }
      },
    );
    if (cfg.cron.enabled) {
      this.tools.registerMany(createCronTools(this.cron, cfg));
    }

    // 9. MCP client manager
    this.mcp = new McpManager(cfg, this.tools);

    // 10. Loopback HTTP + Unix socket API
    this.api = new LocalApiServer(cfg, this.engine, this.db, {
      reloadConfig: options.configPath ? () => this.reloadConfig() : undefined,
      getExtraStatus: () => ({
        toolsRegistered: this.tools.names().length,
        slackConnected: Boolean(this.slack && !this.options.skipSlackStart),
        cronEnabled: cfg.cron.enabled,
        browserEnabled: cfg.browser.enabled,
        memoryEnabled: cfg.memory.enabled,
        otelEnabled: cfg.otel.enabled,
      }),
    });
  }

  reloadConfig(): { restartRequired: string[] } {
    if (!this.options.configPath) throw new Error("No config file was configured for this daemon");
    const { config: next } = loadConfig(this.options.configPath, { required: true });
    const { cfg } = this;
    const { workspace, stateDir, sessionsDir, id, name, timezone } = cfg.agent;
    const { enabled, botToken, appToken } = cfg.slack;
    const memoryChanged = !isDeepStrictEqual(cfg.memory, next.memory);
    const memoryEnabled = cfg.memory.enabled;
    const applied: OodaConfig = {
      ...cfg,
      config: next.config,
      agent: { ...next.agent, workspace, stateDir, sessionsDir, id, name, timezone },
      runtime: next.runtime,
      slack: { ...next.slack, enabled, botToken, appToken },
      permissions: next.permissions,
      memory: memoryChanged ? next.memory : cfg.memory,
    };
    const restartRequired = (Object.keys(applied) as Array<keyof OodaConfig>)
      .filter((section) => !isDeepStrictEqual(applied[section], next[section]));
    Object.assign(cfg, applied);

    if (memoryEnabled !== cfg.memory.enabled) {
      if (cfg.memory.enabled) this.tools.registerMany(this.memoryTools);
      else for (const tool of this.memoryTools) this.tools.unregister(tool.name);
    }
    if (memoryChanged && cfg.memory.enabled && this.started) {
      void this.memory.sync().catch((err: unknown) => console.error("[memory] reload sync failed:", err));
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
    try {
      // Watch the directory so atomic editor renames don't detach the watcher from the file.
      this.configWatcher = watch(path.dirname(configPath), { persistent: false }, (_event, filename) => {
        if (filename !== null && filename !== path.basename(configPath)) return;
        clearTimeout(this.reloadTimer);
        this.reloadTimer = setTimeout(() => {
          this.reloadTimer = undefined;
          try {
            const { restartRequired } = this.reloadConfig();
            if (restartRequired.length) console.warn("[config] restart required:", restartRequired.join(", "));
          } catch (err) {
            console.error("[config] reload failed:", err);
          }
        }, this.cfg.config.reloadDebounceMs);
        this.reloadTimer.unref();
      });
      this.configWatcher.on("error", (err) => {
        this.closeConfigWatcher();
        console.error("[config] watcher failed:", err);
      });
    } catch (err) {
      console.error("[config] could not watch config:", err);
    }
  }

  private closeConfigWatcher(): void {
    clearTimeout(this.reloadTimer);
    this.reloadTimer = undefined;
    this.configWatcher?.close();
    this.configWatcher = undefined;
  }

  async start(): Promise<{ apiPort: number | null; apiSocket: string | null }> {
    if (this.started) {
      return { apiPort: this.cfg.api.port, apiSocket: this.cfg.api.socketPath };
    }
    this.started = true;

    if (this.cfg.memory.enabled) {
      await this.memory.sync().catch((err) => {
        console.error("[memory] initial sync failed:", err);
      });
    }
    this.unsubMemorySync = this.bus.on("turn.ended", () => {
      if (this.cfg.memory.enabled) void this.memory.sync().catch(() => {});
    });

    await this.mcp.start().catch((err) => {
      console.error("[mcp] startup warning:", err);
    });

    if (this.cfg.cron.enabled) {
      this.cron.start();
    }

    if (this.slack && !this.options.skipSlackStart) {
      await this.slack.start();
    }

    const bound = await this.api.start();
    this.watchConfig();
    this.bus.emit("daemon.start", { startedAt: Date.now() });
    return { apiPort: bound.port, apiSocket: bound.socketPath };
  }

  async stop(): Promise<void> {
    if (!this.started) return;
    this.started = false;
    this.closeConfigWatcher();
    this.bus.emit("daemon.stop", { stoppedAt: Date.now() });

    this.unsubMemorySync?.();
    this.unsubMemorySync = null;

    this.cron.stop();
    await this.api.stop().catch(() => {});
    if (this.slack) {
      await this.slack.stop().catch(() => {});
    }
    await this.engine.dispose().catch(() => {});
    await this.mcp.dispose().catch(() => {});
    await this.browser.dispose().catch(() => {});
    await this.memory.dispose().catch(() => {});
    await this.otel.dispose().catch(() => {});
    this.db.close();
  }
}
