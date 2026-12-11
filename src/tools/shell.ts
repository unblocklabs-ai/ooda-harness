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

/**
 * Retention is measured in UTF-16 code units; zero keeps all output. When `spill` is given and retention first drops
 * text, the full output so far and every later chunk also stream to the file `spill()` names.
 */
export function appendProcessOutput(tail: ProcessOutput, chunk: string, max: number, spill?: () => string): void {
  if (tail.spillFd !== undefined) writeSpill(tail, chunk);
  tail.output += chunk;
  if (max > 0 && tail.output.length > max) {
    if (spill && !tail.droppedChars) {
      try {
        tail.fullOutputPath = spill();
        tail.spillFd = fs.openSync(tail.fullOutputPath, "wx", 0o600);
        writeSpill(tail, tail.output);
      } catch (error) {
        console.warn("[process output spill]", error);
        tail.fullOutputPath = undefined;
      }
    }
    tail.droppedChars += tail.output.length - max;
    tail.output = tail.output.slice(-max);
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
  { maxOutputChars, killGraceMs, spill, envStrip, input }:
    { maxOutputChars: number; killGraceMs: number; spill?: () => string; envStrip?: readonly string[]; input?: string },
) {
  signal.throwIfAborted();
  if (!fs.existsSync(cwd)) return Promise.reject(new Error(`Working directory does not exist: ${cwd}`));
  return new Promise<{
    stdout: string; stderr: string; output: string;
    truncated: boolean; droppedChars: number; fullOutputPath?: string;
    exitCode: number | null; signal: NodeJS.Signals | null;
  }>((resolve, reject) => {
    const hasInput = typeof input === "string" && input.length > 0;
    const child = spawn("bash", ["-lc", command], {
      cwd, env: sanitizedChildEnv(envStrip), stdio: [hasInput ? "pipe" : "ignore", "pipe", "pipe"], detached: process.platform !== "win32",
    });
    if (hasInput && child.stdin) {
      child.stdin.on("error", () => { /* Ignore EPIPE / write-after-close when the command exits before reading stdin. */ });
      child.stdin.write(input);
      child.stdin.end();
    }
    let stdout = "";
    let stderr = "";
    const tail: ProcessOutput = { output: "", droppedChars: 0 };
    const retain = (text: string) => maxOutputChars > 0 ? text.slice(-maxOutputChars) : text;
    child.stdout!.setEncoding("utf8").on("data", (chunk: string) => {
      stdout = retain(stdout + chunk);
      appendProcessOutput(tail, chunk, maxOutputChars, spill);
    });
    child.stderr!.setEncoding("utf8").on("data", (chunk: string) => {
      stderr = retain(stderr + chunk);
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
      // Clean up descendants that redirected their pipes and outlived the shell.
      void (termination ??= terminateProcessGroup(child, killGraceMs, true)).then(
        () => resolve({ stdout, stderr, output: tail.output, truncated: tail.droppedChars > 0,
          droppedChars: tail.droppedChars, ...(tail.fullOutputPath && { fullOutputPath: tail.fullOutputPath }),
          exitCode, signal: childSignal }), reject,
      );
    });
  });
}
