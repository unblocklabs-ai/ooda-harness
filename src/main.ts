#!/usr/bin/env node
import path from "node:path";
import { inspect } from "node:util";
import { loadConfig, loadEnvFileIfExists, resolveConfigPath } from "./config.ts";
import { startTimer } from "./core/timer.ts";
import { OodaDaemon } from "./daemon.ts";

function parseConfigFlag(argv: string[]): string | undefined {
  const idx = argv.indexOf("--config");
  if (idx >= 0 && argv[idx + 1]) return argv[idx + 1];
  return undefined;
}

async function main(): Promise<void> {
  const explicit = parseConfigFlag(process.argv.slice(2));
  const configFile = resolveConfigPath(explicit);
  loadEnvFileIfExists(path.join(path.dirname(configFile), ".env"));
  const { config, configPath, configFingerprint } = loadConfig(configFile);
  const daemon = new OodaDaemon(config, { configPath, configFingerprint });
  let shuttingDown = false;
  const shutdown = (signal: string) => {
    if (shuttingDown) fatal("second shutdown signal", signal);
    shuttingDown = true;
    console.log(JSON.stringify({ event: "ooda_daemon_stopping", ts: new Date().toISOString(), pid: process.pid, signal }));
    const { shutdownTimeoutMs } = daemon.cfg.runtime;
    const cancel = shutdownTimeoutMs > 0
      ? startTimer(shutdownTimeoutMs, () => fatal("shutdown timed out", signal)) : undefined;
    void daemon.stop().then(() => {
      cancel?.();
      process.exit(0);
    }, (error: unknown) => fatal("shutdown failed", error));
  };

  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));
  process.on("unhandledRejection", (error) => fatal("unhandled rejection", error));
  process.on("uncaughtException", (error) => fatal("uncaught exception", error));
  process.on("SIGHUP", async () => {
    if (shuttingDown) return;
    try {
      const result = await daemon.reloadConfig();
      console.log(JSON.stringify({ event: "ooda_config_reloaded", ts: new Date().toISOString(), pid: process.pid, ...result }));
    } catch (err) {
      console.error(JSON.stringify({ event: "ooda_config_reload_failed", ts: new Date().toISOString(), pid: process.pid, error: formatError(err) }));
    }
  });

  let bound: Awaited<ReturnType<OodaDaemon["start"]>>;
  try { bound = await daemon.start(); }
  catch (error) {
    if (shuttingDown) return;
    throw error;
  }
  if (shuttingDown) return;
  const { version, pluginVersions, toolsRegistered } = daemon.startupSummary();
  console.log(JSON.stringify({
    event: "ooda_daemon_started",
    ts: new Date().toISOString(),
    version,
    pluginVersions,
    agent: config.agent.id,
    backend: config.runtime.backend,
    model: config.runtime.model,
    configPath,
    tools: toolsRegistered,
    apiPort: bound.apiPort,
    apiSocket: bound.apiSocket,
    pid: process.pid,
  }));
}

function formatError(error: unknown): string {
  const raw = typeof error === "string" ? error : inspect(error, { depth: 4, breakLength: Infinity });
  return raw
    .replace(/\b(Bearer\s+)[^\s"',;]+/gi, "$1[REDACTED]")
    .replace(/\b(xox[a-z]-[A-Za-z0-9-]+|sk-[A-Za-z0-9_-]{12,})\b/g, "[REDACTED]");
}

function fatal(reason: string, error: unknown): never {
  console.error(JSON.stringify({ event: "ooda_daemon_fatal", ts: new Date().toISOString(), pid: process.pid,
    reason, error: formatError(error) }));
  process.exit(1);
}

main().catch((err) => fatal("startup failed", err));
