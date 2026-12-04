import { resolve } from "node:path";
import { Worker } from "node:worker_threads";
import { deadline, runShell } from "../tools/shell.ts";

type TriggerResult = { fire: boolean; message?: string; stateJson?: string };
type TriggerMessage =
  | { id: number; args: { command?: unknown; cwd?: unknown; timeoutSeconds?: unknown } | undefined }
  | { result: TriggerResult }
  | { error: string };

// A timer on the scheduler thread can stop even a script that never yields.
// This is an execution boundary, not a sandbox for untrusted code.
const workerSource = `
  const { parentPort, workerData: { script, trigger } } = require("node:worker_threads");
  const pending = new Map();
  let seq = 0;
  const exec = (args) => new Promise((resolve, reject) => {
    const id = ++seq;
    pending.set(id, { resolve, reject });
    parentPort.postMessage({ id, args });
  });
  parentPort.on("message", ({ id, result, error }) => {
    const call = pending.get(id);
    pending.delete(id);
    if (error === undefined) call.resolve(result);
    else call.reject(new Error(error));
  });
  (async () => {
    const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
    const res = await new AsyncFunction("trigger", "exec", script)(trigger, exec);
    if (!res || typeof res !== "object" || typeof res.fire !== "boolean" ||
        (res.message != null && typeof res.message !== "string")) {
      throw new Error("Expected a trigger result with boolean fire and optional string message");
    }
    const stateJson = res.state !== null && typeof res.state === "object" ? JSON.stringify(res.state) : undefined;
    if (stateJson !== undefined) {
      const state = JSON.parse(stateJson);
      if (state === null || typeof state !== "object") throw new Error("Trigger state must serialize to a JSON object");
    }
    parentPort.postMessage({ result: { fire: res.fire, message: res.message ?? undefined, stateJson } });
  })().catch((err) => parentPort.postMessage({ error: err instanceof Error ? err.message : String(err) }));
`;

async function triggerExec(args: Extract<TriggerMessage, { id: number }>["args"], workspace: string, signal: AbortSignal) {
  const { command, cwd, timeoutSeconds = 0 } = args ?? {};
  if (typeof command !== "string" || !command.trim()) throw new Error("exec command is required");
  if (cwd !== undefined && typeof cwd !== "string") throw new Error("exec cwd must be a string");
  if (typeof timeoutSeconds !== "number" || !Number.isFinite(timeoutSeconds) || timeoutSeconds < 0 || timeoutSeconds > 2_147_483.647) {
    throw new Error("Invalid exec timeoutSeconds");
  }
  const timer = deadline(timeoutSeconds, "Trigger command", signal);
  try {
    // Like process.run, exec always waits for the result; yieldMs does not detach the command.
    const { stdout, stderr, output, exitCode } = await runShell(command, resolve(workspace, cwd ?? "."), timer.signal);
    return { stdout, stderr, aggregated: output, exitCode };
  } finally {
    timer.clear();
  }
}

export async function runTrigger(
  script: string, trigger: { state: Record<string, unknown>; jobId: string; now: number },
  workspace: string, timeoutSec: number, shutdown: AbortSignal,
): Promise<TriggerResult> {
  shutdown.throwIfAborted();
  const scope = new AbortController();
  const timer = deadline(timeoutSec, "Trigger", shutdown, scope.signal);
  const commands = new Set<Promise<void>>();
  let worker: Worker | undefined;
  try {
    worker = new Worker(workerSource, { eval: true, workerData: { script, trigger } });
    const running = worker;
    return await new Promise<TriggerResult>((resolve, reject) => {
      timer.signal.addEventListener("abort", () => reject(timer.signal.reason), { once: true });
      running.once("error", reject);
      running.once("exit", (code) => reject(new Error(`Trigger worker exited before returning a result (code ${code})`)));
      running.on("message", (message: TriggerMessage) => {
        if (timer.signal.aborted) return;
        if ("result" in message) resolve(message.result);
        else if ("error" in message) reject(new Error(message.error));
        else {
          const { id, args } = message;
          const task = triggerExec(args, workspace, timer.signal).then(
            (result) => { if (!timer.signal.aborted) running.postMessage({ id, result }); },
            (err: unknown) => { if (!timer.signal.aborted) running.postMessage({ id, error: err instanceof Error ? err.message : String(err) }); },
          );
          commands.add(task);
          void task.then(() => commands.delete(task), reject);
        }
      });
    });
  } finally {
    timer.clear();
    scope.abort();
    await Promise.allSettled([worker?.terminate(), ...commands]);
  }
}
