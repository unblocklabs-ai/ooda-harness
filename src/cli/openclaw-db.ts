import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";
import { isPathInside } from "../core/paths.ts";

function identity(name: string) {
  const stat = fs.statSync(name, { bigint: true, throwIfNoEntry: false });
  if (stat) return [stat.dev, stat.ino, stat.size, stat.mtimeNs, stat.ctimeNs].join(":");
}

function stagingDirectory(root: string, stateDir: string) {
  // A dry run need not create OODA state. Prefer its existing parent over a tmpfs.
  const source = fs.realpathSync(root);
  let nearest = path.resolve(stateDir);
  while (!fs.existsSync(nearest) && path.dirname(nearest) !== nearest) nearest = path.dirname(nearest);
  for (const parent of [nearest, path.dirname(nearest), os.tmpdir()]) {
    if (!fs.existsSync(parent) || isPathInside(source, fs.realpathSync(parent))) continue;
    try { return fs.mkdtempSync(path.join(parent, "ooda-openclaw-")); }
    catch (error) {
      if (!(error instanceof Error && "code" in error && ["EACCES", "EROFS"].includes(String(error.code)))) throw error;
    }
  }
  throw new Error("No writable staging directory outside OpenClaw");
}

/** A normal read-only WAL connection writes reader marks in the source -shm. Recover a private copy instead. */
export function inspectOpenClawDb<T>(root: string, file: string, stateDir: string, inspect: (db: DatabaseSync) => T): T {
  const wal = file + "-wal";
  const read = (name: string) => {
    const db = new DatabaseSync(name, { readOnly: true });
    try {
      db.exec("PRAGMA query_only = ON; PRAGMA temp_store = MEMORY");
      return inspect(db);
    } finally { db.close(); }
  };
  const configured = Number(process.env.OODA_MIGRATE_SNAPSHOT_ATTEMPTS?.trim() || 3);
  const attempts = Number.isSafeInteger(configured) && configured >= 0 ? configured : 3;
  for (let attempt = 0; !attempts || attempt < attempts; attempt++) {
    if (attempt) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 10);
    const before = identity(file);
    const log = identity(wal);
    if (!log) {
      const result = read(`${pathToFileURL(file).href}?immutable=1`);
      if (before === identity(file) && !identity(wal)) return result;
      continue;
    }
    const dir = stagingDirectory(root, stateDir);
    try {
      const snapshot = path.join(dir, "snapshot.sqlite");
      try {
        fs.copyFileSync(file, snapshot, fs.constants.COPYFILE_FICLONE);
        fs.copyFileSync(wal, snapshot + "-wal", fs.constants.COPYFILE_FICLONE);
      } catch (error) {
        if (error instanceof Error && "code" in error && error.code === "ENOENT" && !identity(wal)) continue;
        throw error;
      }
      if (before === identity(file) && log === identity(wal)) return read(snapshot);
    } finally { fs.rmSync(dir, { recursive: true }); }
  }
  throw new Error(`${file} changed during inspection; stop OpenClaw and retry`);
}
