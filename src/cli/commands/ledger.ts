import fs from "node:fs";
import { stateDbPath } from "../../config.ts";
import { loadCliConfig as loadConfig } from "../authored.ts";
import { StateDb } from "../../store/db.ts";
import { orchestratorResolutions } from "../../types.ts";
import { cliChoice, parseArgs, printJson, unixRequest, usage, type CommandContext } from "../context.ts";
import { CliError, EXIT } from "../errors.ts";

export async function ledger([sub = "list", ...args]: string[], { configPath: configPathArg }: CommandContext): Promise<void> {
  if (sub !== "list" && sub !== "clear" && sub !== "sweep") throw usage(`Unknown ledger subcommand: ${sub}`);
  const { values, positionals } = parseArgs({ args, allowPositionals: true, options: {
    ...(sub === "list" && { unresolved: { type: "boolean" } }),
    ...(sub === "clear" && { resolution: { type: "string" }, note: { type: "string" } }),
  } as const });
  if (positionals.length !== Number(sub === "clear") || (sub === "clear" && !positionals[0]?.trim())) {
    throw usage(`Usage: ooda ledger ${sub}${sub === "clear" ? " <runId>" : ""}`);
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
  if (sub === "sweep") throw new CliError("DAEMON_UNREACHABLE", "Ledger sweep requires a running daemon with a Unix socket", EXIT.UNREACHABLE);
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
