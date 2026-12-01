#!/usr/bin/env node
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { installLinuxDesktopLauncher } from "./browser/manager.ts";
import { loadConfig } from "./config.ts";
import { OodaDaemon } from "./daemon.ts";
import type { BackendKind, CronDeliveryMode, CronPayloadKind, CronScheduleKind } from "./types.ts";

function argValue(args: string[], flag: string): string | undefined {
  const idx = args.indexOf(flag);
  if (idx >= 0 && args[idx + 1]) return args[idx + 1];
  return undefined;
}

function checkBin(cmd: string): string | null {
  const res = spawnSync("which", [cmd], { encoding: "utf8" });
  return res.status === 0 ? res.stdout.trim() : null;
}

async function cmdDoctor(configPathArg?: string): Promise<void> {
  const { config, configPath } = loadConfig(configPathArg);
  const report = {
    nodeVersion: process.version,
    platform: process.platform,
    configPath,
    configExists: fs.existsSync(configPath),
    agent: config.agent.id,
    backend: config.runtime.backend,
    provider: config.runtime.provider,
    model: config.runtime.model,
    binaries: {
      claude: checkBin(config.runtime.claudeCli.command),
      codex: checkBin(config.runtime.codexCli.command),
      chrome:
        checkBin("google-chrome-stable") ??
        checkBin("google-chrome") ??
        checkBin("chromium") ??
        (fs.existsSync("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")
          ? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
          : null),
    },
    slackConfigured:
      config.slack.enabled && Boolean(config.slack.botToken) && Boolean(config.slack.appToken),
    codexLbKeySet: Boolean(process.env.CODEX_LB_API_KEY),
    anthropicKeySet: Boolean(process.env.ANTHROPIC_API_KEY),
    geminiKeySet: Boolean(process.env.GEMINI_API_KEY),
    browserMainProfile: config.browser.profiles[config.browser.defaultProfile]?.userDataDir ?? null,
    mcpServers: Object.keys(config.mcp.servers),
    otelEnabled: config.otel.enabled,
  };
  console.log(JSON.stringify(report, null, 2));
}

async function cmdStatus(configPathArg?: string): Promise<void> {
  const { config } = loadConfig(configPathArg);
  const url = `http://${config.api.host}:${config.api.port}/status`;
  const headers: Record<string, string> = {};
  if (config.api.token) headers.authorization = `Bearer ${config.api.token}`;
  const res = await fetch(url, { headers });
  const text = await res.text();
  if (!res.ok) {
    console.error(`HTTP ${res.status}: ${text}`);
    process.exit(1);
  }
  console.log(JSON.stringify(JSON.parse(text), null, 2));
}

async function cmdChat(args: string[], configPathArg?: string): Promise<void> {
  const prompt = args.filter((a) => !a.startsWith("--")).join(" ").trim() || argValue(args, "--prompt");
  if (!prompt) {
    console.error("Usage: ooda chat [--backend pi|claude-cli|codex-cli] [--model <id>] [--session <key>] <prompt>");
    process.exit(1);
  }
  const { config } = loadConfig(configPathArg);
  const backend = argValue(args, "--backend") as BackendKind | undefined;
  const model = argValue(args, "--model");
  const sessionKey = argValue(args, "--session") ?? "cli:default";

  const daemon = new OodaDaemon(config, { skipSlackStart: true });
  await daemon.start();
  try {
    const result = await daemon.engine.runTurn({
      conversationKey: sessionKey,
      prompt,
      principal: { channel: "cli", userId: process.env.USER ?? "cli", chatType: "direct" },
      backend,
      model,
      onEvent(ev) {
        if (ev.type === "delta") process.stdout.write(ev.text);
      },
    });
    if (!result.text.endsWith("\n")) process.stdout.write("\n");
  } finally {
    await daemon.stop();
  }
}

async function cmdCron(args: string[], configPathArg?: string): Promise<void> {
  const sub = args[0] ?? "list";
  const { config } = loadConfig(configPathArg);
  const daemon = new OodaDaemon(config, { skipSlackStart: true });
  try {
    if (sub === "list") {
      console.log(JSON.stringify(daemon.cron.listJobs(true), null, 2));
      return;
    }
    if (sub === "add") {
      const name = argValue(args, "--name") ?? `job-${Date.now().toString(36)}`;
      const scheduleKind = (argValue(args, "--kind") ?? "cron") as CronScheduleKind;
      const scheduleExpr = argValue(args, "--expr") ?? "0 * * * *";
      const payloadKind = (argValue(args, "--payload-kind") ?? "agentTurn") as CronPayloadKind;
      const payloadText = argValue(args, "--payload") ?? "";
      const deliveryMode = (argValue(args, "--delivery") ?? "none") as CronDeliveryMode;
      const deliveryChannel = argValue(args, "--channel") ?? null;
      if (!payloadText) {
        console.error("--payload is required");
        process.exit(1);
      }
      const job = daemon.cron.upsertJob({
        name,
        scheduleKind,
        scheduleExpr,
        payloadKind,
        payloadText,
        deliveryMode,
        deliveryChannel,
        createdBy: process.env.USER ?? "cli",
      });
      console.log(JSON.stringify(job, null, 2));
      return;
    }
    if (sub === "run") {
      const id = args[1];
      if (!id) {
        console.error("Usage: ooda cron run <jobId>");
        process.exit(1);
      }
      await daemon.start();
      const run = await daemon.cron.runNow(id);
      console.log(JSON.stringify(run, null, 2));
      return;
    }
    console.error(`Unknown cron subcommand: ${sub}`);
    process.exit(1);
  } finally {
    await daemon.stop();
  }
}

async function cmdBrowser(args: string[], configPathArg?: string): Promise<void> {
  const sub = args[0] ?? "status";
  const { config } = loadConfig(configPathArg);
  if (sub === "install-desktop") {
    const file = await installLinuxDesktopLauncher(config);
    console.log(JSON.stringify({ installed: file }, null, 2));
    return;
  }
  const daemon = new OodaDaemon(config, { skipSlackStart: true });
  try {
    const tool = daemon.tools.get("browser");
    if (!tool) {
      console.error("Browser tool is disabled in config");
      process.exit(1);
    }
    const res = await tool.execute(
      { action: sub, profile: argValue(args, "--profile"), url: argValue(args, "--url") },
      {
        sessionId: "cli",
        conversationKey: "cli:browser",
        runId: "cli",
        principal: { channel: "cli", chatType: "direct" },
        workspace: config.agent.workspace,
      },
    );
    for (const item of res.content) {
      if (item.type === "text") console.log(item.text);
      else console.log(`[image ${item.mimeType}, ${item.data.length} base64 chars]`);
    }
  } finally {
    await daemon.stop();
  }
}

async function main(): Promise<void> {
  const rawArgs = process.argv.slice(2);
  const configPathArg = argValue(rawArgs, "--config");
  const filtered: string[] = [];
  for (let i = 0; i < rawArgs.length; i++) {
    if (rawArgs[i] === "--config") {
      i++;
      continue;
    }
    filtered.push(rawArgs[i]);
  }
  const cmd = filtered[0] ?? "help";
  const rest = filtered.slice(1);

  if (cmd === "doctor") return cmdDoctor(configPathArg);
  if (cmd === "status") return cmdStatus(configPathArg);
  if (cmd === "chat") return cmdChat(rest, configPathArg);
  if (cmd === "cron") return cmdCron(rest, configPathArg);
  if (cmd === "browser") return cmdBrowser(rest, configPathArg);
  if (cmd === "init-config") {
    const target = path.resolve(rest[0] ?? "ooda.json");
    const example = path.resolve(import.meta.dirname, "../ooda.example.json");
    if (fs.existsSync(target)) {
      console.error(`Refusing to overwrite existing ${target}`);
      process.exit(1);
    }
    fs.copyFileSync(example, target);
    console.log(`Created ${target}`);
    return;
  }

  console.log(`ooda-harness CLI

Commands:
  ooda doctor [--config path]            Check binaries, keys, config, and Chrome profile
  ooda status [--config path]            Query running daemon /status
  ooda chat [--backend ...] <prompt>     Run a single turn locally (pi | claude-cli | codex-cli)
  ooda cron list|add|run [...]           Inspect, create, or trigger cron jobs
  ooda browser status|start|install-desktop
  ooda init-config [ooda.json]           Copy ooda.example.json to target path`);
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
