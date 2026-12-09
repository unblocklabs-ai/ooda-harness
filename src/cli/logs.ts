import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { StringDecoder } from "node:string_decoder";
import { CliError, EXIT } from "./errors.ts";

export interface LogEntry { stream: string; line: string }
export interface LogOptions {
  lines: number;
  platform?: NodeJS.Platform;
  logsDir?: string;
  unit?: string;
  env?: NodeJS.ProcessEnv;
  signal?: AbortSignal;
}
type FollowOptions = { lines: number; signal: AbortSignal; onLine: (entry: LogEntry) => void };
const blockSize = 64 * 1024;
const missing = (err: unknown) => (err as NodeJS.ErrnoException).code === "ENOENT";

export function rotateLogIfNeeded(filePath: string, maxBytes: number): boolean {
  if (!(maxBytes > 0)) return false;
  try {
    const stat = fs.lstatSync(filePath);
    if (!stat.isFile() || stat.size <= maxBytes) return false;
    fs.renameSync(filePath, `${filePath}.1`);
    return true;
  } catch (err) {
    if (missing(err)) return false;
    throw err;
  }
}

function withLogFile(filePath: string, read: (fd: number, stat: fs.Stats) => void): void {
  let fd: number;
  try { fd = fs.openSync(filePath, fs.constants.O_RDONLY | fs.constants.O_NONBLOCK); }
  catch (err) { if (missing(err)) return; throw err; }
  try {
    const stat = fs.fstatSync(fd);
    if (stat.isFile()) read(fd, stat);
  } finally { fs.closeSync(fd); }
}

function readBlock(fd: number, position: number, length: number): Buffer {
  const block = Buffer.allocUnsafe(length);
  let offset = 0;
  while (offset < length) {
    const size = fs.readSync(fd, block, offset, length - offset, position + offset);
    if (size === 0) break;
    offset += size;
  }
  return block.subarray(0, offset);
}

// Find the last N lines without loading earlier parts of a large log.
function tail(fd: number, size: number, lines: number): Buffer {
  const chunks: Buffer[] = [];
  for (let end = size; end > 0 && lines > 0;) {
    const start = Math.max(0, end - blockSize);
    const block = readBlock(fd, start, end - start);
    let offset = block.length - (start + block.length === size && block.at(-1) === 10 ? 2 : 1);
    for (; offset >= 0; offset--) {
      if (block[offset] === 10 && --lines === 0) break;
    }
    chunks.push(block.subarray(offset + 1));
    end = start;
  }
  return Buffer.concat(chunks.reverse());
}

function validateLines(lines: number): void {
  if (!Number.isSafeInteger(lines) || lines < 0) {
    throw new CliError("INVALID_LOG_LINES", "Log line count must be a non-negative integer", EXIT.USAGE);
  }
}

function logLine(line: string): string { return line.endsWith("\r") ? line.slice(0, -1) : line; }

/** Line count is per file; separate streams have no reliable chronological ordering. */
export function readTailLines(filePaths: string[], lines: number): LogEntry[] {
  validateLines(lines);
  if (lines === 0) return [];
  const entries: LogEntry[] = [];
  for (const filePath of filePaths) {
    withLogFile(filePath, (fd, stat) => {
      const text = tail(fd, stat.size, lines).toString("utf8");
      if (!text) return;
      const stream = path.basename(filePath);
      const content = text.endsWith("\n") ? text.slice(0, -1) : text;
      for (const line of content.split("\n")) entries.push({ stream, line: logLine(line) });
    });
  }
  return entries;
}

/** Follows by name across replacement/rotation. Incomplete lines wait for a newline. */
export async function followLogFiles(filePaths: string[], { lines, signal, onLine }: FollowOptions): Promise<void> {
  validateLines(lines);
  if (signal.aborted || !filePaths.length) return;
  const states = [...new Set(filePaths)].map((filePath) => ({
    filePath, stream: path.basename(filePath), dev: 0, ino: 0, fd: undefined as number | undefined,
    offset: 0, decoder: new StringDecoder("utf8"), pending: "",
  }));
  await new Promise<void>((resolve, reject) => {
    let initial = true;
    let done = false;
    const watchers: fs.FSWatcher[] = [];
    const finish = (error?: unknown) => {
      if (done) return;
      done = true;
      clearInterval(timer);
      signal.removeEventListener("abort", abort);
      for (const watcher of watchers) watcher.close();
      for (const state of states) if (state.fd !== undefined) fs.closeSync(state.fd);
      if (error === undefined) resolve(); else reject(error);
    };

    function poll() {
      if (done) return;
      try {
        for (const state of states) {
          if (done) return;
          const emit = (block: Buffer) => {
            const parts = (state.pending + state.decoder.write(block)).split("\n");
            state.pending = parts.pop()!;
            for (const line of parts) {
              if (done) break;
              onLine({ stream: state.stream, line: logLine(line) });
            }
          };
          const drain = (fd: number, size: number) => {
            if (size < state.offset) {
              state.offset = 0;
              state.decoder = new StringDecoder("utf8");
              state.pending = "";
            }
            while (!done && state.offset < size) {
              const block = readBlock(fd, state.offset, Math.min(blockSize, size - state.offset));
              if (!block.length) break;
              state.offset += block.length;
              emit(block);
            }
          };
          let fd: number | undefined;
          try {
            try { fd = fs.openSync(state.filePath, fs.constants.O_RDONLY | fs.constants.O_NONBLOCK); }
            catch (err) { if (!missing(err)) throw err; }
            if (state.fd !== undefined) drain(state.fd, fs.fstatSync(state.fd).size);
            if (done || fd === undefined) continue;
            const stat = fs.fstatSync(fd);
            if (!stat.isFile() || (state.fd !== undefined && state.dev === stat.dev && state.ino === stat.ino)) continue;
            if (state.fd !== undefined) fs.closeSync(state.fd);
            const current = fd;
            fd = undefined; // The state owns the descriptor until rotation or abort.
            Object.assign(state, { fd: current, dev: stat.dev, ino: stat.ino, offset: 0, pending: "", decoder: new StringDecoder("utf8") });
            if (initial) {
              state.offset = stat.size;
              emit(tail(current, stat.size, lines));
            } else drain(current, stat.size);
          } finally {
            if (fd !== undefined) fs.closeSync(fd);
          }
        }
        initial = false;
      } catch (err) { finish(err); }
    }

    const timer = setInterval(poll, 250);
    const abort = () => finish();
    signal.addEventListener("abort", abort, { once: true });
    // Watch directories so creating or replacing a file doesn't strand its watcher.
    for (const dir of new Set(filePaths.map((filePath) => path.dirname(filePath)))) {
      try {
        const watcher = fs.watch(dir, poll);
        watcher.on("error", () => watcher.close()); // Periodic stat checks remain active.
        watchers.push(watcher);
      } catch (err) { if (!missing(err)) { finish(err); return; } }
    }
    poll();
  });
}

export const serviceLogNames = ["ooda.stdout.log", "ooda.stderr.log", "oodad.log"] as const;

function logFiles({ logsDir = path.join(os.homedir(), ".ooda", "logs") }: LogOptions): string[] {
  return serviceLogNames.map((name) => path.join(logsDir, name));
}

async function journal(options: LogOptions, follow: boolean, onLine: FollowOptions["onLine"]): Promise<void> {
  const { lines, env, signal } = options;
  validateLines(lines);
  if (signal?.aborted || (!follow && lines === 0)) return;
  const child = spawn("journalctl", ["--user", "-u", options.unit ?? "ooda-harness.service", "-o", "cat", "--no-pager", "-n", String(lines),
    ...(follow ? ["--follow"] : [])], { env, signal, stdio: ["ignore", "pipe", "pipe"] });
  let stderr = "";
  let error: Error | undefined;
  child.stderr.setEncoding("utf8").on("data", (chunk: string) => { stderr += chunk; });
  child.on("error", (err) => { error = err; });
  const closed = new Promise<number | null>((resolve) => child.once("close", resolve));
  const reader = createInterface({ input: child.stdout, crlfDelay: Infinity });
  try {
    for await (const line of reader) {
      if (signal?.aborted) break;
      onLine({ stream: "journal", line });
    }
  } catch (err) {
    child.kill();
    throw err;
  } finally {
    reader.close();
    await closed;
  }
  if (signal?.aborted) return;
  if (error) throw error;
  const code = await closed;
  if (code !== 0) throw new CliError("JOURNAL_FAILED", stderr.trim() || `journalctl exited with ${code}`);
}

export async function readLogs(options: LogOptions): Promise<LogEntry[]> {
  const platform = options.platform ?? process.platform;
  if (platform === "darwin") return options.signal?.aborted ? [] : readTailLines(logFiles(options), options.lines);
  if (platform !== "linux") throw new CliError("UNSUPPORTED_PLATFORM", `No OODA log reader for ${platform}`, EXIT.USAGE);
  const entries: LogEntry[] = [];
  await journal(options, false, (entry) => entries.push(entry));
  return entries;
}

export async function followLogs(options: LogOptions & FollowOptions): Promise<void> {
  const platform = options.platform ?? process.platform;
  if (platform === "darwin") return followLogFiles(logFiles(options), options);
  if (platform !== "linux") throw new CliError("UNSUPPORTED_PLATFORM", `No OODA log reader for ${platform}`, EXIT.USAGE);
  return journal(options, true, options.onLine);
}
