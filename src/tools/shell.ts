import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import { startTimer } from "../core/timer.ts";

function signalProcessGroup(child: ChildProcess, signal: NodeJS.Signals, completed: boolean): boolean {
  if (!child.pid) return false;
  try {
    return process.platform === "win32" ? child.kill(signal) : process.kill(-child.pid, signal);
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code === "ESRCH" || (code === "EPERM" && completed)) return false;
    throw err;
  }
}

export async function terminateProcessGroup(child: ChildProcess, killGraceMs: number, completed = false): Promise<void> {
  if (killGraceMs > 0) {
    if (!signalProcessGroup(child, "SIGTERM", completed)) return;
    await new Promise<void>((resolve) => { startTimer(killGraceMs, resolve); });
  }
  signalProcessGroup(child, "SIGKILL", completed || child.exitCode !== null || child.signalCode !== null);
}

export function deadline(seconds: number, label: string, ...parents: AbortSignal[]) {
  const timeout = new AbortController();
  const stop = seconds > 0
    ? startTimer(seconds * 1000, () => timeout.abort(new Error(`${label} timed out after ${seconds}s`)))
    : undefined;
  return {
    signal: AbortSignal.any([...parents, timeout.signal]),
    timedOut: () => timeout.signal.aborted,
    clear: () => stop?.(),
  };
}

/** Aborts once `seconds` pass without a `touch()`; 0 = no limit. */
export function idleDeadline(seconds: number, label: string, parent: AbortSignal) {
  const idle = new AbortController();
  let last = performance.now();
  let stop: (() => void) | undefined;
  const arm = (ms: number) => {
    stop = startTimer(ms, () => {
      const left = seconds * 1000 - (performance.now() - last);
      if (left > 0) arm(left);
      else idle.abort(new Error(`${label} produced no output for ${seconds}s`));
    });
  };
  if (seconds > 0) arm(seconds * 1000);
  return {
    signal: AbortSignal.any([parent, idle.signal]),
    touch: () => { last = performance.now(); },
    clear: () => stop?.(),
  };
}

/** The last `maxBytes` UTF-8 bytes of `text`, starting on a character boundary; 0 keeps all of it. */
export function tailBytes(text: string, maxBytes: number): string {
  if (!maxBytes) return text;
  const bytes = Buffer.from(text);
  if (bytes.length <= maxBytes) return text;
  let start = bytes.length - maxBytes;
  while ((bytes[start] & 0xc0) === 0x80) start++;
  return bytes.toString("utf8", start);
}

/**
 * Default `tools.childEnvStrip`: harness and d1 credentials a child shell rarely needs (`env` inside `process` would
 * print them into the transcript). A node whose shelled-out `codex` CLI authenticates with one opts out via config.
 */
export const defaultChildEnvStrip = ["CODEX_LB_API_KEY", "OODA_DECISIONS_API_KEY", "DECISION_MODEL_API_KEY"];

/** `env` without the stripped keys; every other variable (PATH, HOME, task credentials) passes through. */
export function sanitizedChildEnv(strip: readonly string[] = defaultChildEnvStrip, env: NodeJS.ProcessEnv = process.env): NodeJS.ProcessEnv {
  const clean = { ...env };
  for (const key of strip) delete clean[key];
  return clean;
}

/**
 * Runs in the login shell between its profile and the command: appends each `OODA_INHERITED_PATH` entry the profile
 * dropped (profile entries keep precedence; empty entries are skipped), then unsets the variable. Uses only builtins
 * and no other name, so nothing leaks into the command.
 */
const RESTORE_PATH = 'while [ -n "${OODA_INHERITED_PATH-}" ]; do ' +
  'case "::${PATH-}:" in *":${OODA_INHERITED_PATH%%:*}:"*) ;; *) PATH="${PATH:+$PATH:}${OODA_INHERITED_PATH%%:*}" ;; esac; ' +
  'case "$OODA_INHERITED_PATH" in *:*) OODA_INHERITED_PATH="${OODA_INHERITED_PATH#*:}" ;; *) OODA_INHERITED_PATH= ;; esac; ' +
  "done; unset OODA_INHERITED_PATH";

/**
 * `bash -lc <command>` arguments and environment. The login profile is needed under macOS LaunchAgents, but on Debian
 * `/etc/profile` resets PATH and would lose inherited entries such as `/usr/local/go/bin`; those are restored.
 * The command runs unquoted on its own lines of the same shell (no `eval` or second bash), so `$0`, `$@`, stdin, exit
 * codes, signals, and profile functions are unchanged. Only bash's reported line numbers shift, by one.
 */
export function loginShell(command: string, envStrip?: readonly string[]): { args: string[]; env: NodeJS.ProcessEnv } {
  const env = sanitizedChildEnv(envStrip);
  if (!env.PATH || process.platform === "win32") return { args: ["-lc", command], env };
  return { args: ["-lc", `${RESTORE_PATH}\n${command}`], env: { ...env, OODA_INHERITED_PATH: env.PATH } };
}

export interface ProcessOutput {
  output: string;
  droppedChars: number;
  /** Full output, written once retention first drops text and a spill file was requested. */
  fullOutputPath?: string;
  spillFd?: number;
}

function writeSpill(tail: ProcessOutput, text: string): void {
  try {
    fs.writeSync(tail.spillFd!, text);
  } catch (error) {
    console.warn("[process output spill]", error);
    closeProcessOutput(tail);
    tail.fullOutputPath = undefined;
  }
}

class TailBuffer {
  private chunks: string[] = [];
  private head = 0;
  private totalLen = 0;
  private cached?: string;

  constructor(initial = "") {
    if (initial) {
      this.chunks.push(initial);
      this.totalLen = initial.length;
      this.cached = initial;
    }
  }

  get length(): number {
    return this.totalLen;
  }

  append(chunk: string): void {
    if (!chunk) return;
    this.chunks.push(chunk);
    this.totalLen += chunk.length;
    this.cached = undefined;
  }

  set(value: string): void {
    this.chunks = value ? [value] : [];
    this.head = 0;
    this.totalLen = value.length;
    this.cached = value;
  }

  trimTo(max: number): number {
    if (!(max > 0) || this.totalLen <= max) return 0;
    const excess = this.totalLen - max;
    let toDrop = excess;
    while (toDrop > 0 && this.head < this.chunks.length) {
      const first = this.chunks[this.head];
      if (first.length <= toDrop) {
        toDrop -= first.length;
        this.chunks[this.head] = "";
        this.head++;
      } else {
        this.chunks[this.head] = first.slice(toDrop);
        toDrop = 0;
      }
    }
    this.totalLen = max;
    this.cached = undefined;
    if (this.head >= 64 && this.head * 2 >= this.chunks.length) {
      this.chunks = this.chunks.slice(this.head);
      this.head = 0;
    }
    return excess;
  }

  toString(): string {
    if (this.cached !== undefined) return this.cached;
    if (this.head >= this.chunks.length) {
      this.cached = "";
      return "";
    }
    const text = this.head === 0 && this.chunks.length === 1
      ? this.chunks[0]
      : this.chunks.slice(this.head).join("");
    this.chunks = text ? [text] : [];
    this.head = 0;
    this.cached = text;
    return text;
  }
}

const outputBuffers = new WeakMap<ProcessOutput, TailBuffer>();

function getTailBuffer(tail: ProcessOutput): TailBuffer {
  let buf = outputBuffers.get(tail);
  if (buf) return buf;
  buf = new TailBuffer(tail.output);
  outputBuffers.set(tail, buf);
  Object.defineProperty(tail, "output", {
    enumerable: true,
    configurable: true,
    get: () => buf!.toString(),
    set: (value: string) => { buf!.set(value); },
  });
  return buf;
}

/**
 * Retention is measured in UTF-16 code units; zero keeps all output. When `spill` is given and retention first drops
 * text, the full output so far and every later chunk also stream to the file `spill()` names.
 */
export function appendProcessOutput(tail: ProcessOutput, chunk: string, max: number, spill?: () => string): void {
  if (tail.spillFd !== undefined) writeSpill(tail, chunk);
  const buf = getTailBuffer(tail);
  buf.append(chunk);
  if (max > 0 && buf.length > max) {
    if (spill && !tail.droppedChars) {
      try {
        tail.fullOutputPath = spill();
        tail.spillFd = fs.openSync(tail.fullOutputPath, "wx", 0o600);
        writeSpill(tail, buf.toString());
      } catch (error) {
        console.warn("[process output spill]", error);
        tail.fullOutputPath = undefined;
      }
    }
    tail.droppedChars += buf.trimTo(max);
  }
}

export function closeProcessOutput(tail: ProcessOutput): void {
  if (tail.spillFd === undefined) return;
  try { fs.closeSync(tail.spillFd); } catch { /* Already closed. */ }
  tail.spillFd = undefined;
}

/**
 * Bounds process output to at most `maxChars` UTF-16 code units while preserving both head
 * (summary headers / command banners) and tail (latest errors / final status): 35% head +
 * marker + 65% tail. Zero keeps all text. Below the marker's own length, keeps the tail.
 */
export function sliceProcessOutput(text: string, maxChars: number): { output: string; droppedChars: number } {
  if (!maxChars || text.length <= maxChars) return { output: text, droppedChars: 0 };
  const marker = (omitted: number) => `\n... [truncated ${omitted} chars] ...\n`;
  const room = maxChars - marker(text.length).length;
  if (room < 2) {
    return { output: text.slice(-maxChars), droppedChars: text.length - maxChars };
  }
  const head = Math.max(1, Math.floor(room * 0.35));
  const tail = room - head;
  const droppedChars = text.length - (head + tail);
  return {
    output: text.slice(0, head) + marker(droppedChars) + text.slice(-tail),
    droppedChars,
  };
}

export function runShell(command: string, cwd: string, signal: AbortSignal,
  { maxOutputChars, killGraceMs, spill, envStrip, input, captureStreams = true, onOutput, onClose }:
    { maxOutputChars: number; killGraceMs: number; spill?: () => string; envStrip?: readonly string[]; input?: string; captureStreams?: boolean; onOutput?: () => void; onClose?: () => void },
) {
  signal.throwIfAborted();
  if (!fs.existsSync(cwd)) return Promise.reject(new Error(`Working directory does not exist: ${cwd}`));
  return new Promise<{
    stdout: string; stderr: string; output: string;
    truncated: boolean; droppedChars: number; fullOutputPath?: string;
    exitCode: number | null; signal: NodeJS.Signals | null;
  }>((resolve, reject) => {
    const hasInput = typeof input === "string" && input.length > 0;
    const { args, env } = loginShell(command, envStrip);
    const child = spawn("bash", args, {
      cwd, env, stdio: [hasInput ? "pipe" : "ignore", "pipe", "pipe"], detached: process.platform !== "win32",
    });
    if (hasInput && child.stdin) {
      child.stdin.on("error", () => { /* Ignore EPIPE / write-after-close when the command exits before reading stdin. */ });
      child.stdin.write(input);
      child.stdin.end();
    }
    const stdoutBuf = captureStreams ? new TailBuffer() : undefined;
    const stderrBuf = captureStreams ? new TailBuffer() : undefined;
    const tail: ProcessOutput = { output: "", droppedChars: 0 };
    child.stdout!.setEncoding("utf8").on("data", (chunk: string) => {
      onOutput?.();
      if (stdoutBuf) {
        stdoutBuf.append(chunk);
        if (maxOutputChars > 0) stdoutBuf.trimTo(maxOutputChars);
      }
      appendProcessOutput(tail, chunk, maxOutputChars, spill);
    });
    child.stderr!.setEncoding("utf8").on("data", (chunk: string) => {
      onOutput?.();
      if (stderrBuf) {
        stderrBuf.append(chunk);
        if (maxOutputChars > 0) stderrBuf.trimTo(maxOutputChars);
      }
      appendProcessOutput(tail, chunk, maxOutputChars, spill);
    });
    let termination: Promise<void> | undefined;
    const abort = () => { void (termination ??= terminateProcessGroup(child, killGraceMs)).catch(reject); };
    signal.addEventListener("abort", abort, { once: true });
    child.once("error", (error) => {
      closeProcessOutput(tail);
      reject(error);
    });
    child.once("close", (exitCode, childSignal) => {
      signal.removeEventListener("abort", abort);
      closeProcessOutput(tail);
      onClose?.();
      // Clean up descendants that redirected their pipes and outlived the shell.
      void (termination ??= terminateProcessGroup(child, killGraceMs, true)).then(
        () => resolve({ stdout: stdoutBuf?.toString() ?? "", stderr: stderrBuf?.toString() ?? "", output: tail.output, truncated: tail.droppedChars > 0,
          droppedChars: tail.droppedChars, ...(tail.fullOutputPath && { fullOutputPath: tail.fullOutputPath }),
          exitCode, signal: childSignal }), reject,
      );
    });
  });
}
