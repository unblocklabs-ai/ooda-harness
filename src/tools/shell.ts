import { spawn, type ChildProcess } from "node:child_process";

export function signalProcessGroup(child: ChildProcess, signal: NodeJS.Signals): void {
  if (!child.pid) return;
  if (process.platform === "win32") {
    child.kill(signal);
    return;
  }
  try { process.kill(-child.pid, signal); }
  catch (err) { if ((err as NodeJS.ErrnoException).code !== "ESRCH") throw err; }
}

export function deadline(seconds: number, label: string, ...parents: AbortSignal[]) {
  const timeout = new AbortController();
  const timer = seconds > 0
    ? setTimeout(() => timeout.abort(new Error(`${label} timed out after ${seconds}s`)), seconds * 1000)
    : undefined;
  return {
    signal: AbortSignal.any([...parents, timeout.signal]),
    timedOut: () => timeout.signal.aborted,
    clear: () => clearTimeout(timer),
  };
}

export function runShell(command: string, cwd: string, signal: AbortSignal, retentionChars = 0) {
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
    const kill = () => {
      try { signalProcessGroup(child, "SIGKILL"); }
      catch (err) { reject(err); }
    };
    signal.addEventListener("abort", kill, { once: true });
    child.once("error", reject);
    child.once("close", (exitCode, childSignal) => {
      signal.removeEventListener("abort", kill);
      // Clean up descendants that redirected their pipes and outlived the shell.
      kill();
      resolve({ stdout, stderr, output, exitCode, signal: childSignal });
    });
  });
}
