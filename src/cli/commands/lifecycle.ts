import fs from "node:fs";
import path from "node:path";
import { expandHome, stateDbPath } from "../../config.ts";
import { CURRENT_SCHEMA_VERSION } from "../../store/db.ts";
import { loadCliConfig as loadConfig, readAuthored } from "../authored.ts";
import { count, parseArgs, printJson, str, usage, wasNotConnected, type CommandContext } from "../context.ts";
import { CliError, EXIT } from "../errors.ts";
import { assertLegacyWorkingDirectory, installedVersion, launcherFallback, prepareLauncher, requireSocket, runtimeEntry, serviceFor, socketPath } from "../host.ts";
import { reloadDaemon } from "../ipc.ts";
import { followLogs, readLogs, type LogEntry } from "../logs.ts";
import { Releases, takeGuardFlags } from "../releases.ts";
import { systemdUnitName } from "../service.ts";
import { assertRestoreSettled } from "../snapshots.ts";

export async function start(args: string[], { configPath }: CommandContext): Promise<void> {
  parseArgs({ args });
  const manager = new Releases(configPath, loadConfig(configPath).config);
  await manager.locked(async () => {
    const state = await manager.recover();
    manager.assertStartCompatible(state);
    const { config } = manager;
    requireSocket(config);
    const version = installedVersion(manager.home);
    await manager.service.start();
    printJson(await manager.health(config, version, null, readAuthored(configPath)));
  });
}

export async function stop(args: string[], { configPath }: CommandContext): Promise<void> {
  parseArgs({ args });
  const { config } = loadConfig(configPath);
  const manager = new Releases(configPath, config);
  await manager.locked(() => manager.service.stop());
  printJson({ stopped: true });
}

export async function restart(raw: string[], { configPath }: CommandContext): Promise<void> {
  const { args, guard } = takeGuardFlags(raw);
  parseArgs({ args });
  printJson(await new Releases(configPath, loadConfig(configPath).config).restart(guard));
}

export async function reload(args: string[], { configPath }: CommandContext): Promise<number> {
  const { values } = parseArgs({ args, options: { signal: { type: "boolean" } } });
  const { config } = loadConfig(configPath);
  const manager = serviceFor(config, configPath);
  if (!values.signal) {
    if (fs.lstatSync(manager.unitPath(), { throwIfNoEntry: false }) && !(await manager.status()).owned) {
      throw new CliError("SERVICE_OWNERSHIP_CONFLICT", `Service is not owned by ${configPath}: ${manager.unitPath()}`, EXIT.BUSY);
    }
    try {
      const result = await reloadDaemon(socketPath(config));
      const { reloaded, restartRequired, failedPlugins } = result;
      printJson({ reloaded, restartRequired, failedPlugins });
      return restartRequired.length || failedPlugins.length ? EXIT.ATTENTION : EXIT.OK;
    } catch (err) {
      if (!wasNotConnected(err)) throw err;
      const status = await manager.status().catch(() => undefined);
      if (!status?.pid) throw err;
      await manager.reloadSignal();
    }
  } else await manager.reloadSignal();
  printJson({ signalled: true });
  return EXIT.OK;
}

export async function logs(args: string[], { configPath, json }: CommandContext): Promise<void> {
  const { values } = parseArgs({ args, options: { lines: { type: "string", short: "n" }, follow: { type: "boolean", short: "f" } } });
  const options = { lines: count(values.lines, 50), logsDir: path.join(path.dirname(configPath), "logs"),
    unit: systemdUnitName(loadConfig(configPath).config.service.label) };
  const onLine = (entry: LogEntry) => {
    if (json) printJson(entry, false);
    else console.log(entry.line);
  };
  if (!values.follow) {
    const entries = await readLogs(options);
    if (json) printJson(entries);
    else entries.forEach(onLine);
    return;
  }
  const abort = new AbortController();
  const cancel = () => abort.abort();
  process.on("SIGINT", cancel).on("SIGTERM", cancel);
  try { await followLogs({ ...options, signal: abort.signal, onLine }); }
  finally { process.off("SIGINT", cancel).off("SIGTERM", cancel); }
}

export async function service([sub = "status", ...args]: string[], { configPath, json }: CommandContext): Promise<void> {
  if (!["install", "uninstall", "status", "print"].includes(sub)) throw usage(`Unknown service subcommand: ${sub}`);
  const { values } = parseArgs({ args, options: {
    ...(sub === "install" && {
      node: { type: "string" }, xvfb: { type: "string" }, replace: { type: "boolean" }, "no-start": { type: "boolean" },
    }),
  } as const });
  const { config } = loadConfig(configPath);
  const node = typeof values.node === "string" ? path.resolve(expandHome(values.node)) : undefined;
  const xvfb = str(values.xvfb);
  const manager = serviceFor(config, configPath, { node, xvfb });
  if (sub === "status") return printJson(await manager.status());
  if (sub === "print") {
    if (json) printJson({ unitPath: manager.unitPath(), unit: manager.render() });
    else process.stdout.write(manager.render());
    return;
  }
  const releases = new Releases(configPath, config);
  await releases.locked(async () => {
    const state = releases.state();
    releases.assertNoPendingTransaction(state);
    if (sub === "uninstall") return printJson(await manager.uninstall());
    const start = values["no-start"] !== true;
    const authored = readAuthored(configPath);
    if (start) {
      assertRestoreSettled(stateDbPath(config));
      releases.assertStartCompatible(state);
      requireSocket(config);
    }
    const replace = values.replace === true;
    if (replace) await assertLegacyWorkingDirectory(manager, configPath, authored);
    const launcher = await prepareLauncher(releases.home, configPath, replace, CURRENT_SCHEMA_VERSION);
    const result = await manager.install({ replace, start, launcher, beforeWrite: () => releases.bindHome(),
      verifyStarted: (previousPid, inspectRestartRequired) =>
        releases.health(config, installedVersion(releases.home), previousPid, authored, undefined, inspectRestartRequired),
    });
    const cached = !fs.existsSync(runtimeEntry(releases.home)) && launcherFallback(releases.home).includes("/_npx/");
    const runtimeWarning = cached ? "The service falls back to the npx cache until a managed runtime is installed. Run ooda update before clearing the cache." : undefined;
    if (runtimeWarning && !json) console.error(runtimeWarning);
    printJson({ ...result, runtimeWarning });
  });
}
