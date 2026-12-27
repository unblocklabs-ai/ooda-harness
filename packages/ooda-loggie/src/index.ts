import { readFileSync } from "node:fs";
import { isDeepStrictEqual } from "node:util";
import { defineOodaPlugin } from "@unblocklabs/ooda-sdk";
import type { OodaHostContext, OodaPluginApi } from "@unblocklabs/ooda-sdk";
import { ActionLogs } from "./action-logs.ts";
import { Approvals } from "./approvals.ts";
import { resolveAuth } from "./auth.ts";
import type { LoggieClient } from "./auth.ts";
import { parseConfig } from "./config.ts";
import type { LoggieConfig } from "./config.ts";
import { ControlBundle, ControlBundleRollbackError } from "./control-bundle.ts";
import { createLinearClient } from "./linear/client.ts";
import { createLinearDispatcher } from "./linear/dispatch.ts";
import { LinearRuns } from "./linear/run-context.ts";
import { createLinearRunner, type LinearRunner } from "./linear/runner.ts";
import { ingestMeeting } from "./meetings.ts";
import { emitLoggieSignal } from "./signals.ts";
import { LoggieSocket } from "./socket.ts";
import { record } from "./state.ts";
import { ToolCatalog } from "./tool-catalog.ts";
import { createLoggieTools } from "./tools.ts";

function createCoalescedTask(signal: AbortSignal, run: () => Promise<void>) {
  let task: Promise<void> | undefined;
  let wanted = false;
  const trigger = () => {
    if (signal.aborted) return;
    wanted = true;
    if (task) return;
    task = (async () => {
      while (wanted && !signal.aborted) {
        wanted = false;
        await run();
      }
    })().finally(() => {
      task = undefined;
      if (wanted) trigger();
    });
  };
  return { trigger, get current() { return task; } };
}

class LoggieRuntime {
  readonly approvals?: Approvals;
  readonly audit?: ActionLogs;
  readonly client: LoggieClient;
  readonly config: LoggieConfig;
  readonly linearRuns = new LinearRuns();
  #linear?: LinearRunner;
  readonly #bundleSync?: ReturnType<typeof createCoalescedTask>;
  readonly #catalogSync?: ReturnType<typeof createCoalescedTask>;
  readonly #controller = new AbortController();
  readonly #signal = this.#controller.signal;
  readonly #config: LoggieConfig;
  readonly #host: OodaHostContext;
  readonly #socket?: LoggieSocket;
  #socketTask?: Promise<void>;
  #reloading = false;
  #poll?: NodeJS.Timeout;
  #retry?: NodeJS.Timeout;
  #retryMs: number;

  constructor(config: LoggieConfig, client: LoggieClient, host: OodaHostContext) {
    this.config = config;
    this.client = client;
    this.#config = config;
    this.#host = host;
    this.#retryMs = config.reconnectMinMs;
    if (config.approvals.enabled) this.approvals = new Approvals(client, config.approvals, this.#signal);
    if (config.actionLogs.enabled) this.audit = new ActionLogs(client, config.actionLogs, host.logger, this.#signal);
    if (config.controlBundle.enabled) {
      const bundle = new ControlBundle(config.controlBundle, client);
      this.#bundleSync = createCoalescedTask(this.#signal, async () => {
        clearTimeout(this.#retry);
        this.#retry = undefined;
        try {
          const changed = await bundle.sync(this.#signal, async () => {
            this.#reloading = true;
            try { return await this.#host.requestReload?.(); }
            finally { this.#reloading = false; }
          });
          this.#retryMs = this.#config.reconnectMinMs;
          if (changed) this.refreshCatalog();
        } catch (error) {
          if (error instanceof ControlBundleRollbackError) this.#host.logger.error(error.message);
          if (!this.#signal.aborted) {
            this.#host.logger.warn("Loggie control bundle sync failed; retrying");
            this.#scheduleBundleRetry();
          }
        }
      });
    }
    if (config.toolCatalog.enabled) {
      const catalog = new ToolCatalog(client, host, config.toolCatalog.timeoutMs);
      this.#catalogSync = createCoalescedTask(this.#signal, async () => {
        try { await catalog.sync(this.#signal); }
        catch { if (!this.#signal.aborted) this.#host.logger.warn("Loggie tool catalog sync failed"); }
      });
    }
    if (config.meetings.enabled || config.linear.enabled || this.#bundleSync || this.approvals) {
      this.#socket = new LoggieSocket(config, client, host.logger,
        (event, signal) => event.type === "meeting.transcript.ready" ? ingestMeeting(event, config, client, host, signal)
          : emitLoggieSignal(host, client, event),
        (payload, aggregateId) => this.approvals?.resolved(payload, aggregateId),
        () => this.refreshBundle(),
        config.linear.enabled ? (event) => this.#linear?.handleEvent(event) : undefined);
    }
  }

  /** Aborted when this runtime stops, so in-flight tool requests and approval polls end with it. */
  get signal(): AbortSignal {
    return this.#signal;
  }

  get toolsEnabled(): boolean {
    return this.#config.tools.enabled && !this.#signal.aborted;
  }

  async start(): Promise<void> {
    try { await this.audit?.start(); }
    catch { this.#host.logger.warn("Loggie action audit queue is unavailable"); }
    if (this.#signal.aborted) return;
    if (this.#config.linear.enabled) {
      const { client, config } = this;
      this.#linear = createLinearRunner({
        client: createLinearClient(client, config.linear), config: config.linear, profileId: client.profileId, logger: this.#host.logger,
        canAccept: () => this.#host.isAcceptingIngress?.() ?? true,
        dispatch: createLinearDispatcher({ client, config: config.linear, host: this.#host, runs: this.linearRuns }),
      });
    }
    this.#socketTask = this.#socket?.run(this.#signal).catch(() => {
      if (!this.#signal.aborted) this.#host.logger.warn("Loggie event monitor stopped unexpectedly");
    });
    this.refreshCatalog();
    this.refreshBundle();
    const interval = this.#config.controlBundle.pollIntervalMs;
    if (this.#bundleSync && interval > 0) {
      this.#poll = setInterval(() => this.refreshBundle(), interval);
      this.#poll.unref();
    }
  }

  async stop(): Promise<void> {
    this.#controller.abort();
    clearInterval(this.#poll);
    clearTimeout(this.#retry);
    // requestReload can itself call onConfigReload and stop this runtime.
    await Promise.allSettled([this.#socketTask, this.#linear?.stop(), this.#reloading ? undefined : this.#bundleSync?.current, this.#catalogSync?.current, this.audit?.stop()]);
  }

  refreshCatalog(): void {
    this.#catalogSync?.trigger();
  }

  refreshBundle(): void {
    this.#bundleSync?.trigger();
  }

  #scheduleBundleRetry(): void {
    if (this.#signal.aborted || this.#retry) return;
    this.#retry = setTimeout(() => {
      this.#retry = undefined;
      this.refreshBundle();
    }, this.#retryMs);
    this.#retry.unref();
    this.#retryMs = Math.min(this.#retryMs * 2, this.#config.reconnectMaxMs);
  }
}

function capabilitySummary({ approvals, linear, meetings }: LoggieConfig): string {
  return ["Call connected third-party APIs as yourself without ever handling raw credentials: `loggie_discover` lists connections and allowed operations, `loggie_call` runs one under your profile's permissions and approvals.",
    approvals.enabled && "Guarded tool calls wait for a human approval.",
    linear.enabled && "Linear issues delegated to you arrive as runs, and your reply is posted back.",
    meetings.enabled && "Finished meeting transcripts arrive as turns.",
  ].filter(Boolean).join(" ");
}

function register({ host, registerService, registerObservationSink, registerTool, registerAgentCapability }: OodaPluginApi): void {
  let raw = host.pluginConfig;
  let runtime: LoggieRuntime | undefined;
  let disposeGuard: (() => void) | undefined;
  let disposeCapability: (() => void) | undefined;
  let sinkRegistered = false;
  let started = false;
  let tail = Promise.resolve();
  const tools = createLoggieTools(() => runtime);
  for (const tool of tools) registerTool(tool);
  const serialize = (work: () => Promise<void>) => {
    const result = tail.then(work);
    tail = result.catch(() => {});
    return result;
  };

  function configureGuard(enabled: boolean) {
    if (enabled && !disposeGuard) {
      disposeGuard = host.registerToolGuard?.((input) => {
        if (!input.guarded) return;
        return runtime?.approvals?.guard(input) ?? { allow: false, reason: "Loggie approvals are unavailable" };
      });
      if (!disposeGuard) host.logger.warn("This OODA host does not support Loggie's approval hook");
    } else if (!enabled && disposeGuard) {
      disposeGuard();
      disposeGuard = undefined;
    }
  }

  function configureCapability(config?: LoggieConfig) {
    if (config?.tools.enabled) {
      disposeCapability = registerAgentCapability?.({ title: "Loggie", summary: capabilitySummary(config), tools: tools.map(({ name }) => name) });
    } else {
      disposeCapability?.();
      disposeCapability = undefined;
    }
  }

  async function activate(config: LoggieConfig) {
    configureGuard(config.approvals.enabled);
    configureCapability(config);
    if (!config.meetings.enabled && !config.linear.enabled && !config.tools.enabled && !config.controlBundle.enabled &&
        !config.toolCatalog.enabled && !config.actionLogs.enabled && !config.approvals.enabled) return;
    let client: LoggieClient;
    try { client = await resolveAuth(config); }
    catch (error) {
      // resolveAuth only emits fixed diagnostics, never the underlying error or credentials.
      host.logger.warn(error instanceof Error ? error.message : "Loggie authentication is unavailable");
      return;
    }
    if (!started) return;
    runtime = new LoggieRuntime(config, client, host);
    await runtime.start();
    if (config.actionLogs.enabled && !sinkRegistered) {
      registerObservationSink({
        id: "ooda-loggie",
        offer: (signal) => runtime?.audit?.offer(signal),
        dispose: async () => { await runtime?.audit?.stop(); },
      });
      sinkRegistered = true;
    }
  }

  registerService({
    id: "ooda-loggie",
    start: () => serialize(async () => {
      if (started) return;
      started = true;
      let config: LoggieConfig;
      try { config = parseConfig(raw); }
      catch {
        configureGuard(record(raw.approvals)?.enabled === true);
        host.logger.warn("Loggie plugin configuration is invalid");
        return;
      }
      await activate(config);
    }),
    stop: () => {
      started = false;
      return serialize(async () => {
        started = false;
        const previous = runtime;
        runtime = undefined;
        await previous?.stop();
        configureGuard(false);
        configureCapability();
      });
    },
    onConfigReload: (next) => serialize(async () => {
      if (!started) { raw = next; return; }
      const config = parseConfig(next);
      if (runtime && isDeepStrictEqual(raw, next)) {
        runtime.refreshCatalog();
        return;
      }
      const previous = runtime;
      runtime = undefined;
      await previous?.stop();
      raw = next;
      await activate(config);
    }),
  });
}

export default defineOodaPlugin({
  manifest: JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8")),
  register,
});
