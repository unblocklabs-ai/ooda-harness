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
import { ingestMeeting } from "./meetings.ts";
import { LoggieSocket } from "./socket.ts";
import { record } from "./state.ts";
import { ToolCatalog } from "./tool-catalog.ts";

class LoggieRuntime {
  readonly approvals?: Approvals;
  readonly audit?: ActionLogs;
  readonly #bundle?: ControlBundle;
  readonly #catalog?: ToolCatalog;
  readonly #controller = new AbortController();
  readonly #signal = this.#controller.signal;
  readonly #config: LoggieConfig;
  readonly #host: OodaHostContext;
  readonly #socket?: LoggieSocket;
  #socketTask?: Promise<void>;
  #bundleTask?: Promise<void>;
  #catalogTask?: Promise<void>;
  #reloading = false;
  #bundleWanted = false;
  #catalogWanted = false;
  #poll?: NodeJS.Timeout;
  #retry?: NodeJS.Timeout;
  #retryMs: number;

  constructor(config: LoggieConfig, client: LoggieClient, host: OodaHostContext) {
    this.#config = config;
    this.#host = host;
    this.#retryMs = config.reconnectMinMs;
    if (config.approvals.enabled) this.approvals = new Approvals(client, config.approvals, this.#signal);
    if (config.actionLogs.enabled) this.audit = new ActionLogs(client, config.actionLogs, host.logger, this.#signal);
    if (config.controlBundle.enabled) this.#bundle = new ControlBundle(config.controlBundle, client);
    if (config.toolCatalog.enabled) this.#catalog = new ToolCatalog(client, host, config.toolCatalog.timeoutMs);
    if (config.meetings.enabled || this.#bundle || this.approvals) {
      this.#socket = new LoggieSocket(config, client, host.logger,
        (event, signal) => ingestMeeting(event, config, client, host, signal),
        (payload, aggregateId) => this.approvals?.resolved(payload, aggregateId),
        () => this.refreshBundle());
    }
  }

  async start(): Promise<void> {
    try { await this.audit?.start(); }
    catch { this.#host.logger.warn("Loggie action audit queue is unavailable"); }
    if (this.#signal.aborted) return;
    this.#socketTask = this.#socket?.run(this.#signal).catch(() => {
      if (!this.#signal.aborted) this.#host.logger.warn("Loggie event monitor stopped unexpectedly");
    });
    this.refreshCatalog();
    this.refreshBundle();
    const interval = this.#config.controlBundle.pollIntervalMs;
    if (this.#bundle && interval > 0) {
      this.#poll = setInterval(() => this.refreshBundle(), interval);
      this.#poll.unref();
    }
  }

  async stop(): Promise<void> {
    this.#controller.abort();
    clearInterval(this.#poll);
    clearTimeout(this.#retry);
    // requestReload can itself call onConfigReload and stop this runtime.
    await Promise.allSettled([this.#socketTask, this.#reloading ? undefined : this.#bundleTask, this.#catalogTask, this.audit?.stop()]);
  }

  refreshCatalog(): void {
    const catalog = this.#catalog;
    if (!catalog || this.#signal.aborted) return;
    this.#catalogWanted = true;
    if (this.#catalogTask) return;
    this.#catalogTask = (async () => {
      while (this.#catalogWanted && !this.#signal.aborted) {
        this.#catalogWanted = false;
        try { await catalog.sync(this.#signal); }
        catch { if (!this.#signal.aborted) this.#host.logger.warn("Loggie tool catalog sync failed"); }
      }
    })().finally(() => {
      this.#catalogTask = undefined;
      if (this.#catalogWanted) this.refreshCatalog();
    });
  }

  refreshBundle(): void {
    const bundle = this.#bundle;
    if (!bundle || this.#signal.aborted) return;
    this.#bundleWanted = true;
    if (this.#bundleTask) return;
    clearTimeout(this.#retry);
    this.#retry = undefined;
    this.#bundleTask = (async () => {
      while (this.#bundleWanted && !this.#signal.aborted) {
        this.#bundleWanted = false;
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
      }
    })().finally(() => {
      this.#bundleTask = undefined;
      if (this.#bundleWanted) this.refreshBundle();
    });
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

function register({ host, registerService, registerObservationSink }: OodaPluginApi): void {
  let raw = host.pluginConfig;
  let runtime: LoggieRuntime | undefined;
  let disposeGuard: (() => void) | undefined;
  let sinkRegistered = false;
  let started = false;
  let tail = Promise.resolve();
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

  async function activate(config: LoggieConfig) {
    configureGuard(config.approvals.enabled);
    if (!config.meetings.enabled && !config.controlBundle.enabled && !config.toolCatalog.enabled &&
        !config.actionLogs.enabled && !config.approvals.enabled) return;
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
        disposeGuard?.();
        disposeGuard = undefined;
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
