import path from "node:path";
import { LocalApiServer } from "./api/server.ts";
import { BrowserManager } from "./browser/manager.ts";
import { createBrowserTool } from "./browser/tool.ts";
import { ensureHarnessDirs } from "./config.ts";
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
  private unsubMemorySync: (() => void) | null = null;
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
    if (cfg.memory.enabled) {
      this.tools.registerMany(createMemoryTools(this.memory));
      this.engine.setMemoryHook(this.memory);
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

  async start(): Promise<{ apiPort: number | null; apiSocket: string | null }> {
    if (this.started) {
      return { apiPort: this.cfg.api.port, apiSocket: this.cfg.api.socketPath };
    }
    this.started = true;

    if (this.cfg.memory.enabled) {
      await this.memory.sync().catch((err) => {
        console.error("[memory] initial sync failed:", err);
      });
      this.unsubMemorySync = this.bus.on("turn.ended", () => {
        void this.memory.sync().catch(() => {});
      });
    }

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
    this.bus.emit("daemon.start", { startedAt: Date.now() });
    return { apiPort: bound.port, apiSocket: bound.socketPath };
  }

  async stop(): Promise<void> {
    if (!this.started) return;
    this.started = false;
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
