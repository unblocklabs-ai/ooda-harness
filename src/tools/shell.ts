import { spawn, type ChildProcess } from "node:child_process";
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

export function runShell(command: string, cwd: string, signal: AbortSignal,
  { retentionChars = 0, killGraceMs }: { retentionChars?: number; killGraceMs: number },
) {
  signal.throwIfAborted();
  return new Promise<{
    stdout: string; stderr: string; output: string; exitCode: number | null; signal: NodeJS.Signals | null;
  }>((resolve, reject) => {
    const child = spawn("bash", ["-lc", command], {
      cwd, stdio: ["ignore", "pipe", "pipe"], detached: process.platform !== "win32",
    });
    let stdout = "";
    let stderr = "";
    let output = "";
    const retain = (text: string) => retentionChars > 0 ? text.slice(-retentionChars) : text;
    child.stdout.setEncoding("utf8").on("data", (chunk: string) => {
      stdout = retain(stdout + chunk);
      output = retain(output + chunk);
    });
    child.stderr.setEncoding("utf8").on("data", (chunk: string) => {
      stderr = retain(stderr + chunk);
      output = retain(output + chunk);
    });
    let termination: Promise<void> | undefined;
    const abort = () => { void (termination ??= terminateProcessGroup(child, killGraceMs)).catch(reject); };
    signal.addEventListener("abort", abort, { once: true });
    child.once("error", reject);
    child.once("close", (exitCode, childSignal) => {
      signal.removeEventListener("abort", abort);
      // Clean up descendants that redirected their pipes and outlived the shell.
      void (termination ??= terminateProcessGroup(child, killGraceMs, true)).then(
        () => resolve({ stdout, stderr, output, exitCode, signal: childSignal }), reject,
      );
    });
  });
}
