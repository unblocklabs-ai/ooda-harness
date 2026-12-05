import fs from "node:fs";
import type { ActiveBranchSnapshot } from "@unblocklabs/ooda-sdk";
import { stateDbPath } from "../../config.ts";
import { loadCliConfig as loadConfig } from "../authored.ts";
import { OodaTranscriptReader } from "../../store/transcript-reader.ts";
import { count, optionalIpc, parseArgs, printJson, usage, type CommandContext } from "../context.ts";
import { CliError, EXIT } from "../errors.ts";
import { socketPath } from "../host.ts";
import { ipcJson } from "../ipc.ts";

export async function sessions([sub = "list", ...args]: string[], { configPath, json }: CommandContext): Promise<void> {
  if (!["list", "show", "tail", "abort"].includes(sub)) throw usage(`Unknown sessions subcommand: ${sub}`);
  const { values, positionals: [id, ...extra] } = parseArgs({ args, allowPositionals: true, options: {
    ...(sub !== "abort" && { offline: { type: "boolean" }, limit: { type: "string", ...(sub === "tail" && { short: "n" }) } }),
  } as const });
  if (Boolean(id) !== (sub !== "list") || extra.length) throw usage(`Usage: ooda sessions ${sub}${sub === "list" ? "" : " <id|key>"}`);
  const { config } = loadConfig(configPath);
  const limit = count(typeof values.limit === "string" ? values.limit : undefined, sub === "tail" ? 20 : 50);
  const socket = socketPath(config);
  const query = new URLSearchParams({ limit: String(sub === "abort" ? 1 : limit) });
  const endpoint = id ? `/v1/sessions/${encodeURIComponent(id)}?${query}` : `/v1/sessions?${query}`;
  const byKey = id && (id.includes("/") || id === "." || id === ".." || id === "by-key");
  const notFound = () => new CliError("SESSION_NOT_FOUND", `Session not found: ${id}`, EXIT.ATTENTION);
  async function readRemote<T>(): Promise<T> {
    const read = (url: string) => ipcJson<T>(socket, "GET", url, undefined, { timeoutMs: 1_000 });
    try {
      if (byKey) {
        try { return await read(`/v1/sessions/by-key?key=${encodeURIComponent(id)}&${query}`); }
        catch (err) {
          // Older daemons accept encoded slashes via the ID route. Dot segments
          // cannot safely use that route because URL parsing normalizes them.
          if (!(err instanceof CliError && err.code === "HTTP_404" && id.includes("/"))) throw err;
        }
      }
      return await read(endpoint);
    } catch (err) {
      if (id && err instanceof CliError && err.code === "HTTP_404") throw notFound();
      throw err;
    }
  }
  if (sub === "abort") {
    const { session } = await readRemote<ActiveBranchSnapshot>();
    return printJson(await ipcJson(socket, "POST", "/v1/abort", { sessionId: session.sessionId }));
  }
  const remote = values.offline ? undefined : await optionalIpc(readRemote<ActiveBranchSnapshot | { sessions: unknown[] }>());
  if (sub === "list" && remote) return printJson(remote);
  let snapshot = remote && "session" in remote ? remote : undefined;
  if (!remote) {
    const db = stateDbPath(config);
    if (!fs.existsSync(db)) {
      if (sub === "list") return printJson({ sessions: [] });
    } else {
      const reader = new OodaTranscriptReader(db, config.agent.id);
      try {
        if (sub === "list") return printJson({ sessions: reader.listSessions({ limit }) });
        const session = reader.getSession(id) ?? reader.getSessionByKey(id);
        snapshot = session ? reader.readActiveBranch(session.sessionId, { limit, tail: true, forContext: true }) ?? undefined : undefined;
      } finally { reader.close(); }
    }
  }
  if (!snapshot) throw notFound();
  if (sub !== "tail" || json) return printJson(snapshot);
  for (const { kind, payload } of snapshot.events) console.log(`${kind}: ${payload.text ?? payload.prompt ?? JSON.stringify(payload)}`);
}
