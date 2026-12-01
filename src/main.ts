import { loadConfig } from "./config.ts";
import { OodaDaemon } from "./daemon.ts";

function parseConfigFlag(argv: string[]): string | undefined {
  const idx = argv.indexOf("--config");
  if (idx >= 0 && argv[idx + 1]) return argv[idx + 1];
  return undefined;
}

async function main(): Promise<void> {
  const { config, configPath } = loadConfig(parseConfigFlag(process.argv.slice(2)));
  const daemon = new OodaDaemon(config, { configPath });
  const bound = await daemon.start();

  console.log(
    JSON.stringify({
      event: "ooda_daemon_started",
      agent: config.agent.id,
      backend: config.runtime.backend,
      model: config.runtime.model,
      configPath,
      tools: daemon.tools.names().length,
      slackEnabled: Boolean(daemon.slack),
      apiPort: bound.apiPort,
      apiSocket: bound.apiSocket,
      pid: process.pid,
    }),
  );

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(JSON.stringify({ event: "ooda_daemon_stopping", signal }));
    await daemon.stop();
    process.exit(0);
  };

  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
  process.on("SIGHUP", () => {
    if (shuttingDown) return;
    try {
      const { restartRequired } = daemon.reloadConfig();
      console.log(JSON.stringify({ event: "ooda_config_reloaded", restartRequired }));
    } catch (err) {
      console.error("[config] reload failed:", err);
    }
  });
}

main().catch((err) => {
  console.error("[ooda-harness] fatal startup error:", err);
  process.exit(1);
});
