import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { errorMessage } from "../core/errors.ts";
import { CURRENT_SCHEMA_VERSION, restoreJournalPath, StateDb } from "../store/db.ts";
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

/** Run under both lifecycle and database restore locks, with no live daemon. */
export function reconcileRestore(db: string): void {
  const journal = restoreJournalPath(db);
  const stat = fs.lstatSync(journal, { throwIfNoEntry: false });
  if (!stat) return;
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
}

export function restoreSnapshot(db: string, source: string): string | null {
  const temp = `.ooda-restore-${randomUUID()}`;
  const directory = path.join(path.dirname(db), temp);
  const journal = restoreJournalPath(db);
  const record = { managedBy: "ooda", temp, ready: false };
  const snapshot = path.join(directory, "snapshot.db");
  const decompressed = path.join(directory, "decompressed.db");
  writeJsonAtomic(journal, record);
  let ready = false;
  try {
    fs.mkdirSync(directory, { mode: 0o700 });
    try {
      const compressed = isCompressedSnapshot(source);
      if (compressed) decompressSnapshot(source, decompressed);
      snapshotDatabase(compressed ? decompressed : source, snapshot);
      validateSnapshot(snapshot);
    } catch (err) {
      if (err instanceof CliError) throw err;
      throw new CliError("INVALID_SNAPSHOT", `${source}: ${errorMessage(err)}`, EXIT.ATTENTION);
    }
    const aside = `${db}.pre-restore-${timestamp()}-${randomUUID()}`;
    const existing = ["", ...sidecars].filter((suffix) => fs.lstatSync(db + suffix, { throwIfNoEntry: false }));
    for (const suffix of existing) {
      fs.copyFileSync(db + suffix, aside + suffix, fs.constants.COPYFILE_EXCL);
      const fd = fs.openSync(aside + suffix, "r");
      try { fs.fchmodSync(fd, 0o600); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
    }
    syncDirectory(directory);
    writeJsonAtomic(journal, { ...record, ready: true });
    ready = true;
    reconcileRestore(db);
    return existing.length ? aside : null;
  } finally {
    if (!ready) reconcileRestore(db);
  }
}

/** VACUUM INTO publishes a standalone snapshot including committed WAL frames. */
export function snapshotDatabase(source: string, destPath: string): string {
  const compressed = destPath.endsWith(".zst");
  const zstd = compressed ? checkBin("zstd") : null;
  const raw = compressed ? destPath.slice(0, -4) : destPath;
  const dest = path.resolve(compressed && !zstd ? (raw.endsWith(".db") ? raw : raw + ".db") : destPath);
  const temp = fs.mkdtempSync(path.join(path.dirname(dest), ".ooda-backup-"));
  const snapshot = path.join(temp, "snapshot.db");
  const archive = path.join(temp, "snapshot.db.zst");
  try {
    const db = new DatabaseSync(source, { readOnly: true });
    try {
      db.exec("PRAGMA busy_timeout = 5000");
      db.prepare("VACUUM INTO ?").run(snapshot);
    } finally { db.close(); }
    fs.chmodSync(snapshot, 0o600);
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
