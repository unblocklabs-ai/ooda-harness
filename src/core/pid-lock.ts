import childProcess from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";

function validPid(pid: unknown): pid is number {
  return typeof pid === "number" && Number.isInteger(pid) && pid > 0 && pid <= 0x7fffffff;
}

function getProcessStartId(pid: number): string | null {
  try {
    if (process.platform === "linux") {
      const bootId = fs.readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim();
      const stat = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
      const end = stat.lastIndexOf(")");
      // comm can contain spaces and ')'. The first field after it is field 3.
      const start = end < 0 ? undefined : stat.slice(end + 1).trim().split(/\s+/)[19];
      return bootId && start && /^\d+$/.test(start) ? `${bootId}:${start}` : null;
    }
    if (process.platform === "darwin") {
      return childProcess.execFileSync("/bin/ps", ["-o", "lstart=", "-p", String(pid)], {
        encoding: "utf8", env: { ...process.env, LC_ALL: "C", TZ: "UTC" }, stdio: ["ignore", "pipe", "ignore"], timeout: 1000,
      }).trim() || null;
    }
  } catch {
    // Unavailable identity must not invalidate a live PID.
  }
  return null;
}

export class PidLockBusyError extends Error {
  readonly lockPath: string;
  readonly pid: number;

  constructor(lockPath: string, pid: number, message: string) {
    super(`${message} (PID ${pid}): ${lockPath}`);
    this.name = "PidLockBusyError";
    this.lockPath = lockPath;
    this.pid = pid;
  }
}

function writeAtomic(file: string, contents: string): fs.Stats {
  const candidate = `${file}.${process.pid}.${randomUUID()}.tmp`;
  const fd = fs.openSync(candidate, "wx", 0o600);
  try {
    let owner: fs.Stats;
    try {
      fs.writeFileSync(fd, contents);
      fs.fsyncSync(fd);
      owner = fs.fstatSync(fd);
    } finally { fs.closeSync(fd); }
    fs.renameSync(candidate, file);
    return owner;
  } catch (error) {
    fs.unlinkSync(candidate);
    throw error;
  }
}

export function removeDaemonLock(file: string): void {
  fs.rmSync(`${file}.meta`, { force: true });
  fs.unlinkSync(file);
}

/** Caller serializes acquisition and release with the SQLite writer lock. */
export function publishDaemonLock(file: string): () => void {
  const meta = `${file}.meta`;
  // Publish identity first; a crash before publishing the PID leaves only an
  // orphan sidecar. Legacy daemons must see Number(contents) === process.pid.
  writeAtomic(meta, JSON.stringify({ pid: process.pid, startId: getProcessStartId(process.pid) }) + "\n");
  let owner: fs.Stats;
  try { owner = writeAtomic(file, `${process.pid}\n`); }
  catch (error) { fs.unlinkSync(meta); throw error; }
  return () => {
    const current = fs.lstatSync(file, { throwIfNoEntry: false });
    if (current?.ino === owner.ino && current.dev === owner.dev) removeDaemonLock(file);
  };
}

export function pidIsLive(pid: number): boolean {
  if (!validPid(pid)) return false;
  try { process.kill(pid, 0); return true; }
  catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ESRCH") return false;
    if ((err as NodeJS.ErrnoException).code === "EPERM") return true;
    throw err;
  }
}

function reusedPid(pid: number, meta: unknown): boolean {
  if (!meta || typeof meta !== "object" || !("pid" in meta) || meta.pid !== pid ||
      !("startId" in meta) || typeof meta.startId !== "string" || !meta.startId.trim()) return false;
  const current = getProcessStartId(pid);
  return current !== null && current !== meta.startId;
}

function readMeta(file: string): unknown {
  try { return JSON.parse(fs.readFileSync(`${file}.meta`, "utf8")); }
  catch (err) {
    if (err instanceof SyntaxError || (err as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw err;
  }
}

export function readLockPid(file: string, { reclaimTorn = false } = {}): number | null {
  let contents: string;
  try {
    if (!fs.lstatSync(file).isFile()) throw new Error(`Invalid PID lock: ${file}`);
    contents = fs.readFileSync(file, "utf8").trim();
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
    return null;
  }
  const pid = /^\d+$/.test(contents) ? Number(contents) : NaN;
  if (validPid(pid)) return reusedPid(pid, readMeta(file)) ? null : pid;
  if (!reclaimTorn) {
    // Restore and release operations use self-contained exclusive locks.
    let lock: unknown;
    try { lock = JSON.parse(contents); }
    catch { throw new Error(`Invalid PID lock: ${file}`); }
    if (lock && typeof lock === "object" && "pid" in lock && validPid(lock.pid)) {
      return reusedPid(lock.pid, lock) ? null : lock.pid;
    }
    throw new Error(`Invalid PID lock: ${file}`);
  }
  return null;
}

export function readLiveLockPid(file: string, options?: Parameters<typeof readLockPid>[1]): number | null {
  const pid = readLockPid(file, options);
  return pid !== null && pidIsLive(pid) ? pid : null;
}

/** Publish a complete PID with an exclusive link. Elect exactly one reaper per stale inode. */
export function tryPidLock(file: string): (() => void) | undefined {
  const candidate = `${file}.${process.pid}.${randomUUID()}`;
  const owner = fs.openSync(candidate, "wx", 0o600);
  try {
    try {
      fs.writeFileSync(owner, JSON.stringify({ pid: process.pid, startId: getProcessStartId(process.pid) }) + "\n");
      fs.fsyncSync(owner);
    }
    finally { fs.closeSync(owner); }
    while (true) {
      try {
        fs.linkSync(candidate, file);
        const inode = fs.lstatSync(candidate);
        return () => {
          const current = fs.lstatSync(file, { throwIfNoEntry: false });
          if (current?.ino === inode.ino && current.dev === inode.dev) fs.unlinkSync(file);
        };
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== "EEXIST") throw err;
      }
      const before = fs.lstatSync(file, { throwIfNoEntry: false });
      if (!before) continue;
      if (readLiveLockPid(file) !== null) return;
      const reaper = `${file}.reap-${before.dev}-${before.ino}`;
      const releaseReaper = tryPidLock(reaper);
      if (!releaseReaper) return;
      try {
        const current = fs.lstatSync(file, { throwIfNoEntry: false });
        if (current?.ino === before.ino && current.dev === before.dev) fs.unlinkSync(file);
      } finally { releaseReaper(); }
    }
  } finally { fs.unlinkSync(candidate); }
}
