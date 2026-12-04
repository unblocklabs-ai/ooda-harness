#!/usr/bin/env node
import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { parseArgs } from "node:util";
import { applyConfigPreset, configPresets, loadConfig, stateDbPath, thinkingLevels } from "./config.ts";
import { errorMessage } from "./core/errors.ts";
import { isDuration } from "./core/timer.ts";
import { readCronJobs } from "./cron/read.ts";
import { parseCronJobPatch, serializeCronJob, type CronJobPatch } from "./cron/schema.ts";
import { OodaDaemon } from "./daemon.ts";
import { StateDb } from "./store/db.ts";
import { cronDeliveryModes, cronPayloadKinds, cronScheduleKinds, cronTriggerErrorModes, orchestratorResolutions, type TurnResult } from "./types.ts";

function printJson(value: unknown, pretty = true): void {
  console.log(JSON.stringify(value, null, pretty ? 2 : undefined));
}

async function unixRequest<T>(socketPath: string | null, endpoint: string, body?: object): Promise<T | undefined> {
  if (!socketPath) return undefined;
  const payload = body === undefined ? undefined : JSON.stringify(body);
  return new Promise((resolve, reject) => {
    const req = http.request({
      socketPath, path: endpoint, method: payload === undefined ? "GET" : "POST",
      headers: payload === undefined ? undefined : {
        "content-type": "application/json", "content-length": Buffer.byteLength(payload),
      },
    }, async (res) => {
      try {
        let text = "";
        res.setEncoding("utf8");
        for await (const chunk of res) text += chunk;
        if (res.statusCode !== 200) throw new Error(`HTTP ${res.statusCode}: ${text}`);
        resolve(JSON.parse(text) as T);
      } catch (err) { reject(err); }
    });
    req.once("error", (err: NodeJS.ErrnoException) => {
      if (err.syscall === "connect" && (err.code === "ENOENT" || err.code === "ECONNREFUSED")) resolve(undefined);
      else reject(err);
    });
    req.end(payload);
  });
}

function argValue(args: string[], flag: string): string | undefined {
  const idx = args.indexOf(flag);
  if (idx >= 0 && args[idx + 1]) return args[idx + 1];
  return undefined;
}

function checkBin(cmd: string): string | null {
  const res = spawnSync("which", [cmd], { encoding: "utf8" });
  return res.status === 0 ? res.stdout.trim() : null;
}

async function cmdDoctor(configPathArg?: string, permissions = false): Promise<void> {
  const { config, configPath } = loadConfig(configPathArg);
  if (permissions) {
    printJson(config.permissions);
    return;
  }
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
    plugins: config.plugins.filter((plugin) => plugin.enabled !== false).map(({ id, package: specifier }) => ({ id, package: specifier })),
    codexLbKeySet: Boolean(process.env.CODEX_LB_API_KEY),
    anthropicKeySet: Boolean(process.env.ANTHROPIC_API_KEY),
    geminiKeySet: Boolean(process.env.GEMINI_API_KEY),
  };
  printJson(report);
}

async function cmdStatus(configPathArg?: string): Promise<void> {
  const { config } = loadConfig(configPathArg);
  if (!config.api.enabled) {
    console.log("API disabled");
    return;
  }
  const local = await unixRequest(config.api.socketPath, "/status");
  if (local !== undefined) {
    printJson(local);
    return;
  }
  const url = `http://${config.api.host}:${config.api.port}/status`;
  const headers: Record<string, string> = {};
  if (config.api.token) headers.authorization = `Bearer ${config.api.token}`;
  const res = await fetch(url, { headers });
  const text = await res.text();
  if (!res.ok) {
    console.error(`HTTP ${res.status}: ${text}`);
    process.exit(1);
  }
  printJson(JSON.parse(text));
}

async function cmdChat(args: string[], configPathArg?: string): Promise<void> {
  const { values, positionals } = parseArgs({
    args, allowPositionals: true, options: {
      runner: { type: "string" }, backend: { type: "string" }, model: { type: "string" },
      session: { type: "string" }, prompt: { type: "string" }, message: { type: "string" },
      thinking: { type: "string" }, user: { type: "string" }, timeout: { type: "string" },
      new: { type: "boolean" }, json: { type: "boolean" },
    },
  });
  const prompt = values.prompt ?? values.message ?? positionals.join(" ").trim();
  if (!prompt.trim()) throw new Error("Usage: ooda chat [options] <prompt> (or --message <prompt>)");
  const thinkingLevel = thinkingLevels.find((level) => level === values.thinking);
  if (values.thinking !== undefined && !thinkingLevel) throw new Error(`Invalid --thinking: use ${thinkingLevels.join(", ")}`);
  const timeoutSec = values.timeout === undefined ? undefined : Number(values.timeout);
  if (values.timeout?.trim() === "" || (timeoutSec !== undefined && !isDuration(timeoutSec, 1000))) {
    throw new Error("--timeout must be a non-negative number of seconds (0 = no timeout)");
  }
  const { config, configPath } = loadConfig(configPathArg);
  const runner = values.runner ?? values.backend;
  const { model } = values;
  const sessionKey = values.session ?? (values.new ? `cli:${Date.now()}-${randomUUID()}` : "cli:default");
  const userId = values.user ?? process.env.USER ?? "cli";
  const remote = config.api.enabled ? await unixRequest<TurnResult>(config.api.socketPath, "/v1/turns", {
    sessionKey, lane: "cli", prompt, userId, runner, model, thinkingLevel, timeoutSec,
  }) : undefined;
  const print = (result: TurnResult) => {
    if (values.json) printJson(result, false);
    else if (!result.noReply) process.stdout.write(result.text + (result.text.endsWith("\n") ? "" : "\n"));
  };
  if (remote) return print(remote);

  const replies: TurnResult[] = [];
  const daemon = new OodaDaemon(config, { configPath, localOnly: true, onCliWake: (reply) => { replies.push(reply); } });
  await daemon.start();
  try {
    const first = await daemon.engine.runTurn({
      sessionKey,
      lane: "cli",
      prompt,
      principal: { medium: "cli", userId, chatType: "direct" },
      runner,
      model,
      thinkingLevel,
      timeoutSec,
    });
    if (!values.json) print(first);
    await daemon.subagents.settleSession(first.sessionId);
    if (values.json) print(replies.at(-1) ?? first);
    else for (const reply of replies) print(reply);
  } finally {
    await daemon.stop();
  }
}

function cliChoice<T extends string>(flag: string, value: string | undefined, choices: readonly T[]): T | undefined {
  if (value === undefined) return undefined;
  const choice = choices.find((candidate) => candidate === value);
  if (choice === undefined) throw new Error(`--${flag} must be one of: ${choices.join(", ")}`);
  return choice;
}

async function cmdLedger([sub = "list", ...args]: string[], configPathArg?: string): Promise<void> {
  if (sub !== "list" && sub !== "clear" && sub !== "sweep") throw new Error(`Unknown ledger subcommand: ${sub}`);
  const { values, positionals } = parseArgs({ args, allowPositionals: true, options: {
    ...(sub === "list" && { unresolved: { type: "boolean" } }),
    ...(sub === "clear" && { resolution: { type: "string" }, note: { type: "string" } }),
  } as const });
  if (positionals.length !== Number(sub === "clear") || (sub === "clear" && !positionals[0]?.trim())) {
    throw new Error(`Usage: ooda ledger ${sub}${sub === "clear" ? " <runId>" : ""}`);
  }
  const { config } = loadConfig(configPathArg);
  const unresolvedOnly = values.unresolved === true;
  const runId = positionals[0];
  const resolution = cliChoice("resolution", typeof values.resolution === "string" ? values.resolution : undefined,
    orchestratorResolutions) ?? "dismissed";
  const note = typeof values.note === "string" ? values.note : undefined;
  const endpoint = sub === "clear" ? "/v1/ledger/resolve" : sub === "sweep" ? "/v1/ledger/sweep"
    : `/v1/ledger${unresolvedOnly ? "?unresolved=1" : ""}`;
  if (config.api.enabled) {
    const remote = await unixRequest(config.api.socketPath, endpoint,
      sub === "clear" ? { runId, resolution, note } : sub === "sweep" ? {} : undefined);
    if (remote !== undefined) return printJson(remote);
  }
  if (sub === "sweep") throw new Error("Ledger sweep requires a running daemon with a Unix socket");
  const dbPath = stateDbPath(config);
  if (sub === "list") {
    return printJson({ entries: fs.existsSync(dbPath) ? StateDb.readOrchestratorLedger(dbPath, { unresolvedOnly }) : [] });
  }
  if (!fs.existsSync(dbPath)) throw new Error(`Run not found: ${runId}`);
  const db = new StateDb(dbPath, undefined, { deferMigrate: true });
  try {
    const release = db.acquireDaemonLock();
    try {
      db.migrate();
      const receipt = db.resolveLedgerEntry(runId, resolution, note);
      if (!receipt) throw new Error(`Run not found: ${runId}`);
      printJson(receipt);
    } finally { release(); }
  } finally { db.close(); }
}

async function cmdCron(args: string[], configPathArg?: string): Promise<void> {
  const sub = args[0] ?? "list";
  const editing = sub === "add" || sub === "update";
  const needsId = sub === "run" || sub === "test" || sub === "update";
  if (!editing && !needsId && sub !== "list") throw new Error(`Unknown cron subcommand: ${sub}`);
  const string = { type: "string" } as const;
  const parser = { args: args.slice(1), allowPositionals: true };
  const edit = editing ? parseArgs({ ...parser, options: {
    name: string, kind: string, expr: string, "payload-kind": string, payload: string,
      delivery: string, medium: string, channel: string, "thread-id": string, "thread-ts": string, thinking: string,
    trigger: string, "trigger-script": string, "trigger-on-error": string, "timeout-sec": string,
    timezone: string, "session-target": string, runner: string, model: string,
    enabled: { type: "boolean" }, disabled: { type: "boolean" },
  } }) : undefined;
  const test = sub === "test" ? parseArgs({ ...parser, options: {
    "persist-state": { type: "boolean" }, "sample-text": string,
  } }) : undefined;
  const { positionals } = edit ?? test ?? parseArgs(parser);
  if (positionals.length !== Number(needsId)) {
    throw new Error(`Usage: ooda cron ${sub}${needsId ? " <jobId>" : ""}`);
  }
  const [jobId] = positionals;
  const testOptions = { persistState: test?.values["persist-state"], sampleText: test?.values["sample-text"] };
  const values = edit?.values;
  if (values?.enabled && values.disabled) throw new Error("Use only one of --enabled and --disabled");
  const timeout = values?.["timeout-sec"];
  const nullable = (value: string | undefined) => value === "null" ? null : value;
  const job: CronJobPatch | undefined = values ? parseCronJobPatch({
    id: jobId, name: values.name, scheduleKind: cliChoice("kind", values.kind, cronScheduleKinds), scheduleExpr: values.expr,
    payloadKind: cliChoice("payload-kind", values["payload-kind"], cronPayloadKinds), payloadText: values.payload,
    deliveryMode: cliChoice("delivery", values.delivery, cronDeliveryModes), deliveryMedium: nullable(values.medium),
    deliveryChannel: nullable(values.channel), deliveryThreadId: nullable(values["thread-id"]), deliveryThreadTs: nullable(values["thread-ts"]),
    trigger: nullable(values.trigger), triggerScript: nullable(values["trigger-script"]),
    triggerOnError: cliChoice("trigger-on-error", values["trigger-on-error"], cronTriggerErrorModes),
    timeoutSec: timeout === "null" ? null : timeout === undefined ? undefined : timeout.trim() ? Number(timeout) : NaN,
    enabled: values.disabled ? false : values.enabled, timezone: values.timezone, sessionTarget: values["session-target"],
    runner: nullable(values.runner), model: nullable(values.model),
    thinking: values.thinking === "null" ? null : cliChoice("thinking", values.thinking, thinkingLevels),
    createdBy: sub === "add" ? process.env.USER ?? "cli" : undefined,
  }) : undefined;
  const { config, configPath } = loadConfig(configPathArg);
  if (config.api.enabled) {
    const path = job ? "/v1/cron/upsert" : sub === "run" ? "/v1/cron/run"
      : sub === "test" ? `/v1/cron/${encodeURIComponent(jobId)}/test` : "/v1/cron";
    const remote = await unixRequest(config.api.socketPath, path,
      job ?? (sub === "run" ? { jobId } : sub === "test" ? testOptions : undefined));
    if (remote !== undefined) return printJson(remote);
  }
  if (sub === "list") return printJson(readCronJobs(stateDbPath(config)).map(serializeCronJob));
  if (sub === "test" && !fs.existsSync(stateDbPath(config))) throw new Error(`Cron job not found: ${jobId}`);
  const daemon = new OodaDaemon(config, { configPath, localOnly: true });
  try {
    if (sub === "run") {
      await daemon.start();
      return printJson(await daemon.cron.runNow(jobId));
    }
    const release = job || testOptions.persistState ? daemon.db.acquireDaemonLock() : undefined;
    try {
      if (release) daemon.db.migrate();
      return printJson(job ? serializeCronJob(daemon.cron.saveCliJob(job)) : await daemon.cron.testJob(jobId, testOptions));
    } finally { release?.(); }
  } finally {
    await daemon.stop();
  }
}

function cmdBackup(destPath: string | undefined, configPathArg?: string): void {
  if (!destPath) throw new Error("Usage: ooda backup <destPath>");
  const { config } = loadConfig(configPathArg);
  const compressed = destPath.endsWith(".zst");
  const zstd = compressed ? checkBin("zstd") : null;
  const raw = compressed ? destPath.slice(0, -4) : destPath;
  const dest = path.resolve(compressed && !zstd ? (raw.endsWith(".db") ? raw : raw + ".db") : destPath);
  const temp = fs.mkdtempSync(path.join(path.dirname(dest), ".ooda-backup-"));
  try {
    const snapshot = path.join(temp, "snapshot.db");
    const db = new DatabaseSync(stateDbPath(config), { readOnly: true });
    try {
      db.exec("PRAGMA busy_timeout = 5000");
      db.prepare("VACUUM INTO ?").run(snapshot);
    } finally { db.close(); }
    fs.chmodSync(snapshot, 0o600);
    let output = snapshot;
    if (zstd) {
      output = path.join(temp, "snapshot.db.zst");
      const result = spawnSync(zstd, ["-q", "-o", output, snapshot], { stdio: "inherit" });
      if (result.error) throw result.error;
      if (result.status !== 0) throw new Error("zstd could not compress the backup");
      fs.chmodSync(output, 0o600);
    }
    // Publish a complete snapshot atomically without overwriting an existing file.
    fs.linkSync(output, dest);
    console.log(dest);
  } finally { fs.rmSync(temp, { recursive: true, force: true }); }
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

  if (cmd === "doctor") return cmdDoctor(configPathArg, rest.includes("--permissions"));
  if (cmd === "status") return cmdStatus(configPathArg);
  if (cmd === "chat" || cmd === "ask" || cmd === "agent") return cmdChat(rest, configPathArg);
  if (cmd === "cron") return cmdCron(rest, configPathArg);
  if (cmd === "ledger") return cmdLedger(rest, configPathArg);
  if (cmd === "backup") return cmdBackup(rest[0], configPathArg);
  if (cmd === "init-config") {
    const presetIndex = rest.indexOf("--preset");
    const name = rest[presetIndex + 1];
    const preset = presetIndex < 0 ? undefined : configPresets.find((entry) => entry === name);
    if (presetIndex >= 0 && !preset) {
      const problem = name && !name.startsWith("--") ? `Unknown preset: ${name}` : "Missing preset name";
      throw new Error(`${problem}. Valid presets: ${configPresets.join(", ")}`);
    }
    if (preset) rest.splice(presetIndex, 2);
    const target = path.resolve(rest[0] ?? "ooda.json");
    const example = path.resolve(import.meta.dirname, "../ooda.example.json");
    try {
      if (preset) {
        const config = applyConfigPreset(JSON.parse(fs.readFileSync(example, "utf8")), preset);
        fs.writeFileSync(target, JSON.stringify(config, null, 2) + "\n", { flag: "wx" });
      } else {
        fs.copyFileSync(example, target, fs.constants.COPYFILE_EXCL);
      }
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "EEXIST") throw new Error(`Refusing to overwrite existing ${target}`);
      throw err;
    }
    console.log(`Created ${target}`);
    return;
  }

  console.log(`ooda-harness CLI

Commands:
  ooda doctor [--permissions]          Check runtime configuration or show effective permissions
  ooda status [--config path]            Query running daemon /status
  ooda chat|ask|agent [options] <prompt>  Send a message to OODA
    --message <prompt> (alias --prompt), --thinking <level>, --user <id>
    --session <key> or --new, --runner <id>, --model <id>, --json, --timeout <sec> (0 = no turn timeout)
  ooda cron list|add|update|run [...]    Manage cron jobs
    --timeout-sec <seconds|null>, --trigger <script|null>, --thread-id <id>, --thinking <level|null>
  ooda cron test <id> [--persist-state] [--sample-text <text>]  Test a gate and preview delivery
  ooda ledger list [--unresolved]       List orchestrator runs
  ooda ledger clear <runId> [--resolution dismissed|resolved|retried] [--note <text>]
  ooda ledger sweep                    Run the reminder sweep on the live daemon
  ooda backup <destPath>                 Back up the live SQLite database
  ooda init-config [path] [--preset <name>]  Write a starter config
    Presets: ${configPresets.join(", ")}`);
}

main().catch((err) => {
  console.error(errorMessage(err));
  process.exit(1);
});
