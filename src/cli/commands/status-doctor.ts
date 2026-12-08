import path from "node:path";
import { getPackageVersion } from "../../config.ts";
import { loadAuthoritySnapshot } from "../../control-bundle.ts";
import { authoredObject, loadCliConfig as loadConfig, readAuthored } from "../authored.ts";
import { errorMessage } from "../../core/errors.ts";
import { parseArgs, printJson, usage, type CommandContext } from "../context.ts";
import { CliError, EXIT } from "../errors.ts";
import { daemonStatus, installedVersion, serviceFor, type DaemonStatus } from "../host.ts";

export function version(args: string[], { json }: CommandContext): void {
  parseArgs({ args });
  if (json) printJson({ version: getPackageVersion() });
  else console.log(getPackageVersion());
}

export async function status(args: string[], { configPath }: CommandContext): Promise<void> {
  const { values } = parseArgs({ args, options: { offline: { type: "boolean" } } });
  const { config } = loadConfig(configPath);
  const service = await (async () => {
    try {
      const supervisor = serviceFor(config, configPath);
      try { return await supervisor.status(); }
      catch (err) { return { unitPath: supervisor.unitPath(), error: errorMessage(err) }; }
    }
    catch (err) { return { error: errorMessage(err) }; }
  })();
  let live: DaemonStatus | undefined;
  if (!values.offline && config.api.enabled) {
    live = await daemonStatus(config);
    // Preserve HTTP-only (and legacy TCP fallback) status configurations.
    if (!live && config.api.port > 0) {
      const host = config.api.host === "::1" ? "[::1]" : config.api.host;
      try {
        const res = await fetch(`http://${host}:${config.api.port}/status`, {
          headers: config.api.token ? { authorization: `Bearer ${config.api.token}` } : {},
          signal: AbortSignal.timeout(1_000),
        });
        if (!res.ok) throw new CliError(`HTTP_${res.status}`, `HTTP ${res.status}: ${await res.text()}`);
        live = await res.json() as DaemonStatus;
      } catch (err) {
        if (err instanceof CliError) throw err;
        if (err instanceof Error && err.name === "TimeoutError") {
          throw new CliError("DAEMON_TIMEOUT", "The OODA daemon did not respond over HTTP");
        }
      }
    }
  }
  const report = { ...live, installedVersion: installedVersion(path.dirname(configPath)), service, daemon: live ?? null };
  if (!values.offline && !live) throw new CliError("DAEMON_UNREACHABLE",
    config.api.enabled ? "Cannot reach the OODA daemon" : "Daemon API is disabled", EXIT.UNREACHABLE, report);
  printJson(report);
}

export async function doctor(args: string[], { configPath }: CommandContext): Promise<number> {
  const { values } = parseArgs({ args, options: { preflight: { type: "boolean" }, permissions: { type: "boolean" } } });
  if (values.permissions && values.preflight) throw usage("Use either --preflight or --permissions");
  if (values.permissions) {
    const { config } = loadConfig(configPath);
    printJson((config.controlBundle ? loadAuthoritySnapshot(config, configPath).config : config).permissions);
    return EXIT.OK;
  }
  authoredObject(configPath, readAuthored(configPath));
  const { doctorReport } = await import("../checks.ts");
  const report = await doctorReport(configPath, Boolean(values.preflight));
  printJson(report);
  return report.ok ? EXIT.OK : EXIT.ATTENTION;
}
