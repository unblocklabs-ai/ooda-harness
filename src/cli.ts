#!/usr/bin/env node
import path from "node:path";
import { configPresets, loadEnvFileIfExists, resolveConfigPath } from "./config.ts";
import { init } from "./cli/commands/init.ts";
import { doctor, status, version } from "./cli/commands/status-doctor.ts";
import { usage, type CommandContext } from "./cli/context.ts";
import { EXIT, formatError } from "./cli/errors.ts";

type Command = (args: string[], context: CommandContext) => void | number | Promise<void | number>;
const lazy = <K extends string>(load: () => Promise<Record<K, Command>>, key: K): Command =>
  async (...args) => (await load())[key](...args);
const chat = lazy(() => import("./cli/commands/chat.ts"), "chat");
const data = () => import("./cli/commands/data.ts");
const lifecycle = () => import("./cli/commands/lifecycle.ts");
const authority = () => import("./cli/commands/authority.ts");
const health = () => import("./cli/commands/health.ts");
const commands = new Map<string, Command>(Object.entries({
  doctor, status, version, init, "init-config": init, chat, ask: chat, agent: chat,
  auth: lazy(() => import("./cli/commands/auth.ts"), "auth"),
  backup: lazy(data, "backup"), restore: lazy(data, "restore"),
  start: lazy(lifecycle, "start"), stop: lazy(lifecycle, "stop"), restart: lazy(lifecycle, "restart"),
  reload: lazy(lifecycle, "reload"), logs: lazy(lifecycle, "logs"), service: lazy(lifecycle, "service"),
  config: lazy(() => import("./cli/commands/config.ts"), "configCommand"),
  identity: lazy(authority, "identity"),
  tools: lazy(authority, "tools"),
  cron: lazy(() => import("./cli/commands/cron.ts"), "cron"),
  message: lazy(() => import("./cli/commands/message.ts"), "message"),
  migrate: lazy(() => import("./cli/commands/migrate.ts"), "migrate"),
  health: lazy(health, "health"),
  deliveries: lazy(health, "deliveries"),
  objectives: lazy(() => import("./cli/commands/objectives.ts"), "objectives"),
  plugin: lazy(() => import("./cli/commands/plugin.ts"), "plugin"),
  sessions: lazy(() => import("./cli/commands/sessions.ts"), "sessions"),
  update: lazy(() => import("./cli/commands/update.ts"), "update"),
}));

function help(json: boolean): void {
  const usage = "ooda [--config <path>] [--json] <command>";
  const help = `

  status [--offline]                 Show supervisor and daemon state
  doctor [--preflight|--permissions] Check the installation
    --auth-timeout <sec>             Runner login probe timeout (default 5; 0 = skip the probes)
  auth status [--provider <id>]      Show stored Pi credentials (never secrets) and provider auth
  auth login <provider> [--type oauth|api_key] | logout <provider>
  version, --version, -v             Print the CLI version
  init [path] [--preset <name>]       Write a starter config (alias: init-config)
    Presets: ${configPresets.join(", ")}
  service install|uninstall|status|print
  start | stop | restart [--wait[=sec]|--force]
  reload [--signal] | logs [-n <lines>] [-f]
  update [--version <ver>|--tag <tag>] [--all] [--dry-run] [--no-restart]
  update status | update --rollback | update --discard-staged
  plugin list|add|remove|enable|disable|update
  config path|validate|get|set|unset
  identity list | resolve <handle> [--unverified]
  tools [--handle <handle> | --person <id> | --cron <id> | --profile <name>]
  sessions list|show|tail|abort
  backup [dest] | restore <file>
  migrate openclaw [--from <dir>] [--apply] [--update-existing]
    [--owner-medium <m> --owner-channel <id>] [--owner-user <id>] [--owner-account <id>]
    [--config-mode fill|replace|off] [--slack-workspace <T...>] [--session-recall all|audience|thread]
    [--no-sessions] [--no-browser-profiles] [--offline]
                                     Audit OpenClaw (default ~/.openclaw, never modified); --apply imports settings, cron jobs, transcripts and browser profiles
  chat|ask|agent [options] <prompt>
    --message <prompt> (alias --prompt), --thinking <level>, --user <id>
    --session <key> or --new, --runner <id>, --model <id>, --timeout <sec> (0 = unlimited)
  cron list|runs|add|update|run|test
    cron runs [jobId] [--limit <N>] (0 = unlimited, default 50)
    --timeout-sec <seconds|null>, --trigger <script|null>, --thread-id <id>, --thinking <level|null>
    --no-output-timeout <seconds|null>, --output-max-bytes <n|null> (command jobs; 0 = no limit)
  objectives list [--all] [--limit <N>] | show <id> | sweep
  objectives close <id> [--status achieved|cancelled|parked] [--note <text>]
  message send --medium <id> --target <channelId> [--thread <id>] [--account <id>] [--operation-id <id>]
    [--message <text> | <text>]       Post once through a registered medium (a reused operation ID is never resent)
  health                                      Show medium readiness and unknown or failed deliveries
  health incidents [--open] | close <scopeKey> [--reason <text>]
  deliveries list [--state <state>]... [--limit <N>] (0 = unlimited, the default)
  deliveries resolve <operationId> --resolution delivered|cancelled [--note <text>]`;
  if (json) console.log(JSON.stringify({ usage, commands: [...commands.keys()], help: help.trim() }));
  else console.log(`Usage: ${usage}\n${help}`);
}

const raw = process.argv.slice(2);
const endGlobals = raw.indexOf("--");
const json = raw.slice(0, endGlobals === -1 ? undefined : endGlobals).includes("--json");
if (json) {
  // Node 22 emits this notice on import, even when a command fails before using SQLite.
  const emit = process.emitWarning;
  process.emitWarning = (warning, ...options) => {
    if (warning === "SQLite is an experimental feature and might change at any time" && options[0] === "ExperimentalWarning") return;
    Reflect.apply(emit, process, [warning, ...options]);
  };
}

async function main(): Promise<number> {
  const args: string[] = [];
  let explicitConfig: string | undefined;
  let global = true;
  let showHelp = false;
  for (let i = 0; i < raw.length; i++) {
    const arg = raw[i];
    if (arg === "--") global = false;
    if (global && (arg === "--config" || arg.startsWith("--config="))) {
      explicitConfig = arg === "--config" ? raw[++i] : arg.slice(9);
      if (!explicitConfig || explicitConfig.startsWith("--")) throw usage("--config requires a path");
    } else if (global && arg === "--json") continue;
    else if (global && (arg === "--help" || arg === "-h")) showHelp = true;
    else args.push(arg);
  }
  const [command = "help", ...rest] = args;
  if (showHelp || command === "help") {
    help(json);
    return EXIT.OK;
  }
  const name = command === "--version" || command === "-v" ? "version" : command;
  const handler = commands.get(name);
  if (!handler) throw usage(`Unknown command: ${command}`);
  const configPath = resolveConfigPath(explicitConfig);
  loadEnvFileIfExists(path.join(path.dirname(configPath), ".env"));
  return await handler(rest, { configPath, explicitConfig, json }) ?? EXIT.OK;
}

main().then((exitCode) => { process.exitCode = exitCode; }, (err: unknown) => {
  const result = formatError(err, json);
  console.error(result.text);
  process.exitCode = result.exitCode;
});
