import { lstatSync, promises as fs, unlinkSync } from "node:fs";
import path from "node:path";
import type { StorageConfig } from "../types.ts";

/** Expire by mtime first, then evict oldest downloads until the remaining bytes fit. */
export async function pruneDownloads(stateDir: string, cfg: StorageConfig, now: number): Promise<number> {
  const { downloadsRetentionDays: days, downloadsMaxBytes: limit } = cfg;
  if (!days && !limit) return 0;
  const dir = path.resolve(stateDir, "downloads");
  const root = lstatSync(dir, { throwIfNoEntry: false });
  if (!root?.isDirectory()) return 0;
  const files = [];
  let bytes = 0;
  for (const entry of await fs.readdir(dir, { withFileTypes: true })) {
    if (!entry.isFile() || entry.name.startsWith(".ooda-write-")) continue;
    const file = path.join(dir, entry.name);
    const stat = await fs.lstat(file).catch(error => {
      if (error.code !== "ENOENT") throw error;
    });
    if (!stat?.isFile()) continue;
    bytes += stat.size;
    files.push({ file, stat });
  }
  files.sort((a, b) => a.stat.mtimeMs - b.stat.mtimeMs || a.file.localeCompare(b.file));
  let deleted = 0;
  for (const { file, stat } of files) {
    const expired = days > 0 && stat.mtimeMs < now - days * 86_400_000;
    const protectedByAge = cfg.downloadsMinAgeSec > 0 && stat.mtimeMs > now - cfg.downloadsMinAgeSec * 1000;
    if (!expired && (!limit || bytes <= limit || protectedByAge)) break;
    // No asynchronous gap between rechecking the directory/file identities and unlink.
    const parent = lstatSync(dir, { throwIfNoEntry: false });
    if (!parent?.isDirectory() || parent.dev !== root.dev || parent.ino !== root.ino) break;
    const current = lstatSync(file, { throwIfNoEntry: false });
    if (current?.isFile() && current.dev === stat.dev && current.ino === stat.ino && current.mtimeMs === stat.mtimeMs) {
      unlinkSync(file);
      deleted++;
    }
    bytes -= stat.size;
  }
  return deleted;
}
