import fs from "node:fs";
import { stateDbPath } from "../../config.ts";
import { loadCliConfig as loadConfig } from "../authored.ts";
import { createObjectivesOperatorApi, objectiveCloseStatuses, type ObjectiveDetail } from "../../objectives/tools.ts";
import { StateDb } from "../../store/db.ts";
import * as store from "../../store/objectives.ts";
import { openReadOnly } from "../../store/records.ts";
import type { ObjectiveRecord } from "../../types.ts";
import { cliChoice, count, parseArgs, printJson, unixRequest, usage, type CommandContext } from "../context.ts";
import { CliError, EXIT } from "../errors.ts";

const subcommands = ["list", "show", "sweep", "close"] as const;
const usages: Record<typeof subcommands[number], string> = {
  list: "ooda objectives list [--all] [--limit <N>] [--json]",
  show: "ooda objectives show <id> [--json]",
  sweep: "ooda objectives sweep [--json]",
  close: `ooda objectives close <id> [--status ${objectiveCloseStatuses.join("|")}] [--note <text>]`,
};

function isNotFound(err: unknown): boolean {
  return err instanceof CliError && err.code === "HTTP_404" && err.message === "HTTP 404: not_found";
}

/** Read without migrating; a database from before objectives simply has none. */
function readOffline<T>(dbPath: string, read: (db: ReturnType<typeof openReadOnly>) => T, empty: T): T {
  if (!fs.existsSync(dbPath)) return empty;
  const db = openReadOnly(dbPath);
  try {
    if (!db.prepare("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'objectives'").get()) return empty;
    return read(db);
  } finally { db.close(); }
}

const time = (ms: number | null) => ms === null ? "-" : new Date(ms).toISOString().replace(/\.\d{3}Z$/, "Z");

function printList(objectives: readonly ObjectiveRecord[]): void {
  if (!objectives.length) {
    console.log("No objectives.");
    return;
  }
  for (const objective of objectives) {
    const status = objective.parkedAt === null ? objective.status : `${objective.status}/parked`;
    const blocker = objective.blockerSummary ? `  blocker: ${objective.blockerSummary}` : "";
    console.log(`${objective.objectiveId}  ${status.padEnd(14)} ${objective.originMedium ?? "-"}  next ${time(objective.nextCheckAt)}  ${objective.title}${blocker}`);
  }
}

function printDetail({ objective, notes, conversations }: ObjectiveDetail): void {
  const rows: [string, unknown][] = [
    ["id", objective.objectiveId], ["title", objective.title], ["status", objective.status],
    ["parked", time(objective.parkedAt)], ["source", objective.source], ["version", objective.version], ["episode", objective.episode],
    ["objective", objective.objective], ["blocker", objective.blockerKind ? `${objective.blockerKind}: ${objective.blockerSummary ?? ""}` : "-"],
    ["waiting on", objective.waitingOn ?? "-"], ["unblock hint", objective.unblockHint ?? "-"],
    ["origin", `${objective.originMedium ?? "-"} ${objective.originChatType} ${objective.originConversationId}`],
    ["latest run", objective.latestRunId ?? "-"], ["auto attempts", objective.autoAttemptCount],
    ["last progress", time(objective.lastProgressAt)], ["next check", time(objective.nextCheckAt)],
    ["last checked", time(objective.lastCheckedAt)], ["outreach", `${objective.outreachCount} (last ${time(objective.lastOutreachAt)})`],
    ["created", time(objective.createdAt)], ["closed", time(objective.closedAt)],
  ];
  for (const [label, value] of rows) console.log(`${label.padEnd(14)} ${String(value)}`);
  console.log(`\nConversations (${conversations.length}):`);
  for (const link of conversations) console.log(`  ${link.role.padEnd(8)} ${link.conversationId}  ${time(link.linkedAt)}`);
  console.log(`\nNotes (${notes.length}):`);
  for (const note of notes) console.log(`  ${time(note.createdAt)}  ${note.kind.padEnd(24)} ${note.author}: ${note.summary}`);
}

export async function objectives([sub = "list", ...args]: string[], { configPath: configPathArg, json }: CommandContext): Promise<void> {
  const name = subcommands.find((candidate) => candidate === sub);
  if (!name) throw usage(`Unknown objectives subcommand: ${sub}`);
  const { values, positionals } = parseArgs({ args, allowPositionals: true, options: {
    ...(name === "list" && { all: { type: "boolean" }, limit: { type: "string" } }),
    ...(name === "close" && { status: { type: "string" }, note: { type: "string" } }),
  } as const });
  const needsId = name === "show" || name === "close";
  if (positionals.length !== Number(needsId) || (needsId && !positionals[0]?.trim())) throw usage(`Usage: ${usages[name]}`);
  const [objectiveId] = positionals;
  const all = values.all === true;
  const limit = count(typeof values.limit === "string" ? values.limit : undefined, 0);
  const status = cliChoice("status", typeof values.status === "string" ? values.status : undefined, objectiveCloseStatuses);
  const note = typeof values.note === "string" && values.note.trim() ? values.note : undefined;
  const { config } = loadConfig(configPathArg);
  const dbPath = stateDbPath(config);
  const output = <T>(value: T, human?: (value: T) => void) => json || !human ? printJson(value) : human(value);

  const routeId = objectiveId && encodeURIComponent(objectiveId);
  if (config.api.enabled) {
    const query = new URLSearchParams({ ...(all && { all: "1" }), ...(limit > 0 && { limit: String(limit) }) }).toString();
    const endpoint = name === "list" ? `/v1/objectives${query ? `?${query}` : ""}` : name === "show" ? `/v1/objectives/${routeId}`
      : name === "sweep" ? "/v1/objectives/sweep" : `/v1/objectives/${routeId}/close`;
    try {
      const remote = await unixRequest<unknown>(config.api.socketPath, endpoint,
        name === "sweep" ? {} : name === "close" ? { ...(status && { status }), ...(note && { note }) } : undefined);
      if (remote !== undefined) {
        if (name === "list") return output(remote as { objectives: ObjectiveRecord[] }, ({ objectives }) => printList(objectives));
        if (name === "show") return output(remote as ObjectiveDetail, printDetail);
        return printJson(remote);
      }
    } catch (err) {
      // An older or objectives-less daemon: fall back to reading the database directly.
      if (!isNotFound(err) || name === "sweep" || name === "close") throw err;
    }
  }

  if (name === "sweep") {
    throw new CliError("DAEMON_UNREACHABLE", "Objective sweep requires a running daemon with a Unix socket", EXIT.UNREACHABLE);
  }
  if (name === "list") {
    const rows = readOffline(dbPath, (db) => store.listObjectives(db, { ...(!all && { statuses: ["open", "blocked"] as const }), limit }), []);
    return output({ objectives: rows }, ({ objectives: list }) => printList(list));
  }
  if (name === "show") {
    const detail = readOffline<ObjectiveDetail | null>(dbPath, (db) => {
      const objective = store.getObjective(db, objectiveId);
      return objective && {
        objective, notes: store.listObjectiveNotes(db, objectiveId), conversations: store.listObjectiveConversations(db, objectiveId),
      };
    }, null);
    if (!detail) throw new Error(`Objective not found: ${objectiveId}`);
    return output(detail, printDetail);
  }
  // close, with no daemon running: no attempt can be live, so there is nothing to stop.
  if (!fs.existsSync(dbPath)) throw new Error(`Objective not found: ${objectiveId}`);
  const db = new StateDb(dbPath, undefined, { deferMigrate: true });
  try {
    const release = db.acquireDaemonLock();
    try {
      db.migrate();
      const api = createObjectivesOperatorApi({ db, sweep: () => Promise.reject(new Error("Sweep requires a running daemon")) });
      printJson(await api.close(objectiveId, { status, note }));
    } finally { release(); }
  } finally { db.close(); }
}
