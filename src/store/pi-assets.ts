import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { errorMessage, isRecord } from "@unblocklabs/ooda-sdk";
import { pidIsLive } from "../core/pid-lock.ts";

type ObjectValue = Record<string, unknown>;
// NULL denotes a live external file. A portable copy has verified bytes or an explicit absence.
const missing = "missing";
const deleteOrphans = "DELETE FROM pi_assets WHERE NOT EXISTS (SELECT 1 FROM pi_blob_assets WHERE asset_hash = pi_assets.sha256)";
const digest = (data: Uint8Array | string) => createHash("sha256").update(data).digest("hex");
const extensions = new Map([["image/jpeg", "jpg"], ["image/png", "png"], ["image/webp", "webp"],
  ["image/gif", "gif"], ["image/avif", "avif"], ["image/heic", "heic"]]);

function imageDir(dbPath: string, create = false) {
  let dir = path.dirname(dbPath);
  for (const part of ["blobs", "images"]) {
    dir = path.join(dir, part);
    if (create && !fs.existsSync(dir)) fs.mkdirSync(dir, { mode: 0o700 });
    const stat = fs.lstatSync(dir, { throwIfNoEntry: false });
    if (stat && !stat.isDirectory()) throw new Error(`Invalid Pi image directory: ${dir}`);
  }
  return dir;
}

function filename(hash: string, ext: string) {
  if (!/^[a-f0-9]{64}$/.test(hash) || !/^[a-z]+$/.test(ext)) throw new Error("Invalid Pi image reference");
  return `${hash}.${ext}`;
}

function readImage(dbPath: string, hash: string, ext: string): Buffer | undefined {
  try {
    const file = path.join(imageDir(dbPath), filename(hash, ext));
    const fd = fs.openSync(file, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK);
    try {
      if (!fs.fstatSync(fd).isFile()) throw new Error("Not a regular file");
      const data = fs.readFileSync(fd);
      if (digest(data) !== hash) throw new Error("SHA-256 mismatch");
      return data;
    } finally { fs.closeSync(fd); }
  } catch (err) {
    console.warn("[storage] Pi image unavailable " + JSON.stringify({ sha256: hash, error: errorMessage(err) }));
    return undefined;
  }
}

/** The DB writer lock serializes publication and GC. Publish durable bytes before committing a reference. */
function publish(dbPath: string, hash: string, ext: string, data: Buffer) {
  const dir = imageDir(dbPath, true);
  const file = path.join(dir, filename(hash, ext));
  const existing = fs.lstatSync(file, { throwIfNoEntry: false });
  if (existing?.isFile() && existing.size === data.length && fs.readFileSync(file).equals(data)) return;
  if (existing && !existing.isFile()) throw new Error(`Invalid Pi image file: ${file}`);
  const temp = path.join(dir, `.ooda-image-${randomUUID()}`);
  try {
    fs.writeFileSync(temp, data, { flag: "wx", mode: 0o600, flush: true });
    fs.renameSync(temp, file);
  } finally { fs.rmSync(temp, { force: true }); }
  const fd = fs.openSync(dir, "r");
  try { fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
}

// Restrict the codec to native Pi content arrays. Never walk arbitrary tool arguments or details.
function mapImages(body: ObjectValue, map: (part: ObjectValue) => ObjectValue) {
  const parts = (items: unknown[]) => items.map(item => isRecord(item) ? map(item) : item);
  const msg = body.message;
  if (isRecord(msg) && Array.isArray(msg.content) && (msg.role === "user" || msg.role === "toolResult")) {
    body.message = { ...msg, content: parts(msg.content) };
  }
  if (Array.isArray(body.oodaOriginalImages)) body.oodaOriginalImages = parts(body.oodaOriginalImages);
}

export function storePiAssets(db: DatabaseSync, dbPath: string, body: ObjectValue) {
  const refs = new Set<string>();
  mapImages(body, part => {
    if (part.type !== "image" || typeof part.data !== "string" || typeof part.mimeType !== "string") return part;
    const { type: _type, data, mimeType, ...extra } = part;
    const bytes = Buffer.from(data, "base64");
    if (bytes.toString("base64") !== data) return part; // Preserve non-canonical input byte-for-byte.
    const sha256 = digest(bytes);
    if (!refs.has(sha256)) {
      const ext = extensions.get(mimeType.toLowerCase()) ?? "bin";
      db.prepare("INSERT OR IGNORE INTO pi_assets(sha256, extension) VALUES (?, ?)").run(sha256, ext);
      const stored = db.prepare("SELECT extension FROM pi_assets WHERE sha256 = ?").get(sha256)!;
      publish(dbPath, sha256, String(stored.extension), bytes);
      refs.add(sha256);
    }
    return { type: "image_ref", __oodaImageRef: true, sha256, bytes: bytes.length, mimeType,
      ...(Object.keys(extra).length && { extra }) };
  });
  if (body.type === "compaction" && typeof body.summary === "string" && body.summary.startsWith("Objective (verbatim):\n")) {
    const end = body.summary.indexOf("\n\n# Shadow Lab Notebook (");
    if (end > 0) {
      const prefix = JSON.stringify(body.summary.slice(0, end));
      const sha256 = "objective:" + digest(prefix);
      db.prepare("INSERT OR IGNORE INTO pi_assets(sha256, data) VALUES (?, ?)").run(sha256, prefix);
      refs.add(sha256);
      body.summary = { objectiveHash: sha256, tail: body.summary.slice(end) };
    }
  }
  return refs;
}

export function hydratePiAssets(db: DatabaseSync, dbPath: string, body: ObjectValue) {
  mapImages(body, part => {
    if (part.type !== "image_ref" || part.__oodaImageRef !== true || typeof part.sha256 !== "string") return part;
    const { sha256, bytes, mimeType, extra } = part;
    const asset = db.prepare("SELECT extension, data FROM pi_assets WHERE sha256 = ?").get(sha256);
    const data = asset?.data instanceof Uint8Array ? Buffer.from(asset.data)
      : asset?.extension && asset.data === null ? readImage(dbPath, sha256, String(asset.extension)) : undefined;
    if (!data || data.length !== bytes || (asset?.data !== null && digest(data) !== sha256)) {
      if (data || asset?.data !== null) console.warn(`[storage] Pi image unavailable: ${sha256}`);
      return { type: "text", text: `[Image unavailable: ${sha256}]` };
    }
    return { type: "image", mimeType, data: data.toString("base64"), ...(isRecord(extra) && extra) };
  });
  if (body.type === "compaction" && isRecord(body.summary) && typeof body.summary.objectiveHash === "string") {
    const row = db.prepare("SELECT data FROM pi_assets WHERE sha256 = ?").get(body.summary.objectiveHash);
    if (typeof row?.data !== "string") throw new Error("Missing notebook objective");
    // The original format stored plain text. JSON preserves even an unpaired UTF-16 surrogate.
    const prefix = row.data.startsWith('"') ? JSON.parse(row.data) : row.data;
    body.summary = prefix + body.summary.tail;
  }
}

// Publish before VACUUM INTO. A collector already inside the writer lock can only remove
// files unreferenced before the copy starts. Concurrent backups each own a separate pin.
export function pinBackupImages(dbPath: string) {
  const file = path.join(path.dirname(dbPath), `.ooda-image-backup-${process.pid}-${randomUUID()}`);
  try { fs.writeFileSync(file, "", { flag: "wx", mode: 0o600 }); }
  catch (err) {
    // Still allow a copy from a read-only source. Packing records any concurrent disappearance.
    if (!isRecord(err) || !["EACCES", "EPERM", "EROFS"].includes(String(err.code))) throw err;
    console.warn("[storage] Read-only source, backing up without an image pin");
    return () => {};
  }
  return () => fs.rmSync(file, { force: true });
}

function backupActive(dbPath: string): boolean {
  const dir = path.dirname(dbPath);
  for (const name of fs.readdirSync(dir)) {
    const match = /^\.ooda-image-backup-(\d+)-[a-f0-9-]{36}$/.exec(name);
    if (!match) continue;
    if (pidIsLive(Number(match[1]))) return true;
    fs.rmSync(path.join(dir, name), { force: true });
  }
  return false;
}

/** Run in a separate writer transaction after session pruning commits. A crash can only leave orphans. */
export function prunePiAssets(db: DatabaseSync, dbPath: string) {
  db.exec(deleteOrphans);
  const dir = imageDir(dbPath);
  if (!fs.existsSync(dir) || backupActive(dbPath)) return;
  const live = db.prepare("SELECT 1 FROM pi_assets WHERE sha256 = ? AND extension = ?");
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (!entry.isFile()) continue;
    const match = /^([a-f0-9]{64})\.([a-z]+)$/.exec(entry.name);
    if ((match && !live.get(match[1], match[2])) || /^\.ooda-image-[a-f0-9-]{36}$/.test(entry.name)) fs.unlinkSync(path.join(dir, entry.name));
  }
}

/** Snapshot copies carry each binary once. Restore verifies and publishes it before the journaled cutover. */
export function snapshotImages(copy: string, dbPath: string, mode: "pack" | "unpack") {
  const db = new DatabaseSync(copy);
  try {
    if (!db.prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pi_assets'").get()) return;
    db.exec("BEGIN IMMEDIATE");
    db.exec(deleteOrphans);
    const select = db.prepare("SELECT data FROM pi_assets WHERE sha256 = ?");
    const update = db.prepare("UPDATE pi_assets SET data = ? WHERE sha256 = ?");
    for (const row of db.prepare("SELECT sha256, extension FROM pi_assets WHERE extension IS NOT NULL").all()) {
      const hash = String(row.sha256), ext = String(row.extension);
      const packed = select.get(hash)?.data;
      if (mode === "unpack") {
        if (packed !== null && packed !== missing) {
          if (!(packed instanceof Uint8Array) || digest(packed) !== hash) throw new Error(`Invalid snapshot image: ${hash}`);
          publish(dbPath, hash, ext, Buffer.from(packed));
        }
        if (packed !== null) update.run(null, hash);
      } else if (packed === null) update.run(readImage(dbPath, hash, ext) ?? missing, hash);
    }
    db.exec("COMMIT");
    if (mode === "unpack") db.exec("PRAGMA incremental_vacuum");
  } finally { db.close(); }
}
