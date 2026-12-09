import fs from "node:fs";
import { stateDbPath } from "../../config.ts";
import { loadCliConfig as loadConfig } from "../authored.ts";
import { StateDb } from "../../store/db.ts";
import { orchestratorResolutions } from "../../types.ts";
import { cliChoice, parseArgs, printJson, unixRequest, usage, type CommandContext } from "../context.ts";
import { CliError, EXIT } from "../errors.ts";

export async function ledger([sub = "list", ...args]: string[], { configPath: configPathArg }: CommandContext): Promise<void> {
  if (sub !== "list" && sub !== "clear" && sub !== "sweep" && sub !== "adopt") throw usage(`Unknown ledger subcommand: ${sub}`);
  const needsId = sub === "clear" || sub === "adopt";
  const { values, positionals } = parseArgs({ args, allowPositionals: true, options: {
    ...(sub === "list" && { unresolved: { type: "boolean" }, unlinked: { type: "boolean" } }),
    ...(sub === "clear" && { resolution: { type: "string" }, note: { type: "string" } }),
    ...(sub === "adopt" && {
      title: { type: "string" }, objective: { type: "string" },
      // Explicit operator overrides for a legacy run without provable provenance (validated by the daemon).
      "origin-conversation": { type: "string" }, "tool-ceiling": { type: "string" }, "guard-tools": { type: "string" },
    }),
  } as const });
  if (positionals.length !== Number(needsId) || (needsId && !positionals[0]?.trim())) {
    throw usage(`Usage: ooda ledger ${sub}${needsId ? " <runId>" : ""}`);
  }
  const { config } = loadConfig(configPathArg);
  const unlinked = values.unlinked === true;
  const unresolvedOnly = unlinked || values.unresolved === true;
  const runId = positionals[0];
  const resolution = cliChoice("resolution", typeof values.resolution === "string" ? values.resolution : undefined,
    orchestratorResolutions) ?? "dismissed";
  const note = typeof values.note === "string" ? values.note : undefined;
  // Comma-separated, non-blank tool names. No arbitrary count or length cap: the daemon validates every name
  // against durable state (only known tools may be named).
  const toolList = (value: unknown): string[] | undefined => typeof value === "string"
    ? [...new Set(value.split(",").map((name) => name.trim()).filter(Boolean))] : undefined;
  const originConversationId = typeof values["origin-conversation"] === "string" ? values["origin-conversation"].trim() : undefined;
  if (originConversationId === "") throw usage("--origin-conversation must not be blank");
  const toolCeiling = toolList(values["tool-ceiling"]);
  const guardTools = toolList(values["guard-tools"]);
  if (guardTools && !toolCeiling) throw usage("--guard-tools requires --tool-ceiling");
  const endpoint = sub === "clear" ? "/v1/ledger/resolve" : sub === "sweep" ? "/v1/ledger/sweep"
    : sub === "adopt" ? "/v1/ledger/adopt"
    : `/v1/ledger${unlinked ? "?unresolved=1&unlinked=1" : unresolvedOnly ? "?unresolved=1" : ""}`;
  if (config.api.enabled) {
    const remote = await unixRequest(config.api.socketPath, endpoint,
      sub === "clear" ? { runId, resolution, note } : sub === "sweep" ? {}
        : sub === "adopt" ? {
          runId, title: values.title, objective: values.objective,
          ...(originConversationId !== undefined && { originConversationId }),
          ...(toolCeiling !== undefined && { toolCeiling }), ...(guardTools !== undefined && { guardTools }),
        } : undefined);
    if (remote !== undefined) return printJson(remote);
  }
  if (sub === "sweep" || sub === "adopt") {
    throw new CliError("DAEMON_UNREACHABLE", `Ledger ${sub} requires a running daemon with a Unix socket`, EXIT.UNREACHABLE);
  }
  const dbPath = stateDbPath(config);
  if (sub === "list") {
    const entries = fs.existsSync(dbPath) ? StateDb.readOrchestratorLedger(dbPath, { unresolvedOnly }) : [];
    return printJson({ entries: unlinked ? entries.filter(({ objectiveId }) => objectiveId == null) : entries });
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
