#!/usr/bin/env node
import path from "node:path";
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
    console.log(JSON.stringify({ event: "ooda_daemon_stopping", signal }));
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
      console.log(JSON.stringify({ event: "ooda_config_reloaded", ...result }));
    } catch (err) {
      console.error("[config] reload failed:", err);
    }
  });

  let bound: Awaited<ReturnType<OodaDaemon["start"]>>;
  try { bound = await daemon.start(); }
  catch (error) {
    if (shuttingDown) return;
    throw error;
  }
  if (shuttingDown) return;
  console.log(JSON.stringify({
    event: "ooda_daemon_started",
    agent: config.agent.id,
    backend: config.runtime.backend,
    model: config.runtime.model,
    configPath,
    tools: daemon.tools.list().length,
    apiPort: bound.apiPort,
    apiSocket: bound.apiSocket,
    pid: process.pid,
  }));
}

function fatal(reason: string, error: unknown): never {
  console.error(`[ooda-harness] fatal: ${reason}:`, error);
  process.exit(1);
}

main().catch((err) => fatal("startup failed", err));
