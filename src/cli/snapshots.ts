import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { errorMessage } from "../core/errors.ts";
import { CURRENT_SCHEMA_VERSION, restoreJournalPath, StateDb } from "../store/db.ts";
import { inspectReadOnly } from "../store/records.ts";
import { pinBackupImages, snapshotImages } from "../store/pi-assets.ts";
import { syncDirectory, writeJsonAtomic } from "./config-file.ts";
import { CliError, EXIT } from "./errors.ts";
import { checkBin } from "./host.ts";

export function timestamp(now = Date.now()): string {
  return new Date(now).toISOString().slice(0, 19).replaceAll("-", "").replaceAll(":", "").replace("T", "-");
}

export function decompressSnapshot(source: string, dest: string): void {
  const zstd = checkBin("zstd");
  if (!zstd) throw new CliError("ZSTD_NOT_FOUND", "Install zstd to restore a compressed snapshot", EXIT.ATTENTION);
  const fd = fs.openSync(dest, "wx", 0o600);
  try {
    const result = spawnSync(zstd, ["-dqc", "--", source], { encoding: "utf8", stdio: ["ignore", fd, "pipe"] });
    if (result.error) throw result.error;
    if (result.status !== 0) throw new Error(result.stderr.trim() || "zstd could not decompress the snapshot");
  } finally { fs.closeSync(fd); }
}

export function isCompressedSnapshot(source: string): boolean {
  if (source.endsWith(".zst")) return true;
  const fd = fs.openSync(source, "r");
  try {
    const header = Buffer.alloc(4);
    return fs.readSync(fd, header) === header.length && header.readUInt32LE() === 0xfd2fb528;
  } finally { fs.closeSync(fd); }
}

export function validateSnapshot(file: string): void {
  const check = StateDb.inspectDatabase(file);
  if (!check.quickCheck?.ok) throw new Error(check.quickCheck?.detail ?? "Missing database");
  if (check.schemaVersion === null || check.schemaVersion < 0 || check.schemaVersion > CURRENT_SCHEMA_VERSION) {
    throw new Error(`Unsupported database schema ${check.schemaVersion}`);
  }
  if (!check.validOodaSchema) throw new Error(check.error ?? "Not an OODA database");
}

const sidecars = ["-wal", "-shm", "-journal"];

export function assertRestoreSettled(db: string): void {
  if (fs.lstatSync(restoreJournalPath(db), { throwIfNoEntry: false })) {
    throw new CliError("RESTORE_RECOVERY_REQUIRED", "An offline restore was interrupted. Re-run ooda restore <file> before starting OODA.", EXIT.ATTENTION);
  }
}

/** Run under both lifecycle and database restore locks, with no live daemon. Returns whether cutover was authorized. */
export function reconcileRestore(db: string): boolean {
  const journal = restoreJournalPath(db);
  const stat = fs.lstatSync(journal, { throwIfNoEntry: false });
  if (!stat) return false;
  if (!stat.isFile()) throw new Error(`Invalid restore journal: ${journal}`);
  const { managedBy, temp, ready } = JSON.parse(fs.readFileSync(journal, "utf8")) as {
    managedBy?: unknown; temp?: unknown; ready?: unknown;
  };
  if (managedBy !== "ooda" || typeof temp !== "string" || !/^\.ooda-restore-[\da-f-]{36}$/.test(temp) ||
    typeof ready !== "boolean") throw new Error(`Invalid restore journal: ${journal}`);
  const directory = path.join(path.dirname(db), temp);
  const info = fs.lstatSync(directory, { throwIfNoEntry: false });
  if (info && !info.isDirectory()) throw new Error(`Invalid restore workspace: ${directory}`);
  const staged = path.join(directory, "snapshot.db");
  if (ready && fs.lstatSync(staged, { throwIfNoEntry: false })) {
    // Complete a cutover once the old DB and every sidecar have a durable copy.
    if (!fs.lstatSync(staged).isFile()) throw new Error(`Invalid restore snapshot: ${staged}`);
    for (const suffix of sidecars) fs.rmSync(db + suffix, { force: true });
    fs.renameSync(staged, db);
    syncDirectory(path.dirname(db));
  }
  if (info) fs.rmSync(directory, { recursive: true });
  fs.unlinkSync(journal);
  syncDirectory(path.dirname(db));
  return ready;
}

function vacuumInto(source: string, snapshot: string) {
  const db = new DatabaseSync(source, { readOnly: true });
  try {
    db.exec("PRAGMA busy_timeout = 5000");
    // VACUUM INTO writes a pending vacuum mode into the copy only, so `ooda backup` + `ooda restore` converts an older
    // file. Where SQLite would apply it to the read-only source instead (empty or already-converted files), it refuses
    // and the copy keeps the source's mode.
    try { db.exec("PRAGMA auto_vacuum = INCREMENTAL"); } catch { /* keep the source's mode */ }
    db.prepare("VACUUM INTO ?").run(snapshot);
  } finally { db.close(); }
  fs.chmodSync(snapshot, 0o600);
}

// SQLite exposes extended result codes. Keep filesystem and SQLite I/O, FULL,
// READONLY and CANTOPEN failures distinct from a malformed source snapshot.
function isStorageError(err: unknown) {
  if (!(err instanceof Error)) return false;
  if ("code" in err && typeof err.code === "string" && /^E[A-Z]+$/.test(err.code)) return true;
  return "errcode" in err && typeof err.errcode === "number" && [8, 10, 13, 14].includes(err.errcode & 255);
}

export function restoreSnapshot(db: string, source: string): string | null {
  const temp = `.ooda-restore-${randomUUID()}`;
  const directory = path.join(path.dirname(db), temp);
  const journal = restoreJournalPath(db);
  const record = { managedBy: "ooda", temp, ready: false };
  const snapshot = path.join(directory, "snapshot.db");
  const decompressed = path.join(directory, "decompressed.db");
  writeJsonAtomic(journal, record);
  const published: string[] = [];
  let ready = false;
  try {
    fs.mkdirSync(directory, { mode: 0o700 });
    try {
      const compressed = isCompressedSnapshot(source);
      if (compressed) decompressSnapshot(source, decompressed);
      vacuumInto(compressed ? decompressed : source, snapshot);
      validateSnapshot(snapshot);
      snapshotImages(snapshot, db, "unpack");
    } catch (err) {
      if (err instanceof CliError || isStorageError(err)) throw err;
      throw new CliError("INVALID_SNAPSHOT", `${source}: ${errorMessage(err)}`, EXIT.ATTENTION);
    }
    const aside = `${db}.pre-restore-${timestamp()}-${randomUUID()}`;
    const existing = ["", ...sidecars].filter((suffix) => fs.lstatSync(db + suffix, { throwIfNoEntry: false }));
    // Stage the old DB and sidecars under the restore journal so a failed copy is cleaned up.
    const previous = path.join(directory, "previous.db");
    for (const suffix of existing) {
      fs.copyFileSync(db + suffix, previous + suffix, fs.constants.COPYFILE_EXCL);
      fs.chmodSync(previous + suffix, 0o600);
    }
    if (existing.includes("")) {
      try {
        const images = inspectReadOnly(previous, sql =>
          sql.prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pi_assets'").get() &&
          sql.prepare("SELECT 1 FROM pi_assets WHERE extension IS NOT NULL LIMIT 1").get());
        if (images) snapshotImages(previous, db, "pack");
      } catch (error) {
        console.warn("[restore] Could not pack previous database images " + JSON.stringify({ error: errorMessage(error) }));
      }
    }
    // SQLite may have checkpointed the copied WAL during packing.
    for (const suffix of ["", ...sidecars]) {
      if (!fs.existsSync(previous + suffix)) continue;
      const fd = fs.openSync(previous + suffix, "r");
      try { fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
      fs.linkSync(previous + suffix, aside + suffix);
      published.push(aside + suffix);
    }
    syncDirectory(directory);
    writeJsonAtomic(journal, { ...record, ready: true });
    ready = true;
    reconcileRestore(db);
    return existing.length ? aside : null;
  } finally {
    // A directory fsync may fail after the ready journal was already renamed.
    if (!ready && !reconcileRestore(db)) {
      for (const file of published) fs.rmSync(file, { force: true });
    }
  }
}

/**
 * VACUUM INTO publishes a standalone snapshot including committed WAL frames. `compress` (default: a `.zst` name)
 * writes zstd when it is installed; without it a `.zst` name falls back to an uncompressed `.db`.
 */
export function snapshotDatabase(source: string, destPath: string, { compress = destPath.endsWith(".zst") } = {}): string {
  const zstd = compress ? checkBin("zstd") : null;
  const raw = destPath.endsWith(".zst") ? destPath.slice(0, -4) : destPath;
  const dest = path.resolve(compress && !zstd ? (raw.endsWith(".db") ? raw : raw + ".db") : destPath);
  const temp = fs.mkdtempSync(path.join(path.dirname(dest), ".ooda-backup-"));
  const snapshot = path.join(temp, "snapshot.db");
  const archive = path.join(temp, "snapshot.db.zst");
  try {
    const release = pinBackupImages(source);
    try {
      vacuumInto(source, snapshot);
      snapshotImages(snapshot, source, "pack");
    } finally { release(); }
    if (zstd) {
      const result = spawnSync(zstd, ["-q", "-o", archive, snapshot], { encoding: "utf8" });
      if (result.error) throw result.error;
      if (result.status !== 0) throw new Error(result.stderr.trim() || "zstd could not compress the backup");
      fs.chmodSync(archive, 0o600);
    }
    const output = zstd ? archive : snapshot;
    const fd = fs.openSync(output, "r");
    try { fs.fsyncSync(fd); }
    finally { fs.closeSync(fd); }
    fs.linkSync(output, dest);
    syncDirectory(path.dirname(dest));
    return dest;
  } finally {
    fs.rmSync(snapshot, { force: true });
    fs.rmSync(archive, { force: true });
    fs.rmdirSync(temp);
  }
}
