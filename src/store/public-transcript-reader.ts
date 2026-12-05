import { existsSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";
import type { PublicOodaTranscriptReader } from "@unblocklabs/ooda-sdk";
import { OodaTranscriptReader } from "./transcript-reader.ts";

export type { PublicOodaTranscriptReader } from "@unblocklabs/ooda-sdk";

/** Open one connection per worker. Reopen a checkpointed snapshot after daemon startup. */
export function openOodaTranscriptReader({ dbPath }: { dbPath: string }): PublicOodaTranscriptReader {
  const url = pathToFileURL(dbPath);
  const walPath = `${dbPath}-wal`;
  const open = (live: boolean) => {
    // A normal read-only SQLite open can still create sidecars on a stopped WAL database.
    url.search = live ? "readonly_shm=1" : "immutable=1";
    if (live && !existsSync(`${dbPath}-shm`)) throw new Error(`WAL needs SQLite recovery before reading: ${dbPath}`);
    const db = new DatabaseSync(url.href, { readOnly: true });
    try {
      db.exec("PRAGMA query_only = ON; PRAGMA temp_store = MEMORY;");
      if (live) db.exec("PRAGMA busy_timeout = 5000;");
      db.prepare("PRAGMA schema_version").get(); // Open and validate the snapshot before returning the handle.
      return db;
    } catch (error) {
      db.close();
      throw error;
    }
  };
  let db = open(existsSync(walPath));
  if (url.searchParams.has("immutable") && existsSync(walPath)) {
    db.close();
    db = open(true);
  }
  const reader = new OodaTranscriptReader(dbPath, "", undefined, db);
  const { listSessions, getSession, getSessionByKey, readActiveBranch, readVisibleDelta, eventsSince, listOutboundIntents } = reader.pluginView();
  let closed = false;
  return {
    listSessions, getSession, getSessionByKey, readBranch: readActiveBranch, readVisibleDelta, eventsSince, listOutboundIntents,
    getSessionMeta: (id) => reader.getSessionMeta(id),
    close: () => {
      if (closed) return;
      reader.close();
      closed = true;
    },
  };
}
