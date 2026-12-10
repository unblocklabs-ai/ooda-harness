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

// Retention is measured in UTF-16 code units; zero keeps all output.
export function appendProcessOutput(tail: { output: string; droppedChars: number }, chunk: string, max: number): void {
  tail.output += chunk;
  if (max > 0 && tail.output.length > max) {
    tail.droppedChars += tail.output.length - max;
    tail.output = tail.output.slice(-max);
  }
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
  { maxOutputChars, killGraceMs }: { maxOutputChars: number; killGraceMs: number },
) {
  signal.throwIfAborted();
  if (!fs.existsSync(cwd)) return Promise.reject(new Error(`Working directory does not exist: ${cwd}`));
  return new Promise<{
    stdout: string; stderr: string; output: string;
    truncated: boolean; droppedChars: number;
    exitCode: number | null; signal: NodeJS.Signals | null;
  }>((resolve, reject) => {
    const child = spawn("bash", ["-lc", command], {
      cwd, stdio: ["ignore", "pipe", "pipe"], detached: process.platform !== "win32",
    });
    let stdout = "";
    let stderr = "";
    const tail = { output: "", droppedChars: 0 };
    const retain = (text: string) => maxOutputChars > 0 ? text.slice(-maxOutputChars) : text;
    child.stdout.setEncoding("utf8").on("data", (chunk: string) => {
      stdout = retain(stdout + chunk);
      appendProcessOutput(tail, chunk, maxOutputChars);
    });
    child.stderr.setEncoding("utf8").on("data", (chunk: string) => {
      stderr = retain(stderr + chunk);
      appendProcessOutput(tail, chunk, maxOutputChars);
    });
    let termination: Promise<void> | undefined;
    const abort = () => { void (termination ??= terminateProcessGroup(child, killGraceMs)).catch(reject); };
    signal.addEventListener("abort", abort, { once: true });
    child.once("error", reject);
    child.once("close", (exitCode, childSignal) => {
      signal.removeEventListener("abort", abort);
      // Clean up descendants that redirected their pipes and outlived the shell.
      void (termination ??= terminateProcessGroup(child, killGraceMs, true)).then(
        () => resolve({ stdout, stderr, output: tail.output, truncated: tail.droppedChars > 0,
          droppedChars: tail.droppedChars, exitCode, signal: childSignal }), reject,
      );
    });
  });
}
