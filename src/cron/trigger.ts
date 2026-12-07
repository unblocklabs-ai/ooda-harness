import { resolve } from "node:path";
import { Worker } from "node:worker_threads";
import { expandHome } from "../config.ts";
import { errorMessage } from "../core/errors.ts";
import { isDuration } from "../core/timer.ts";
import { deadline, runShell } from "../tools/shell.ts";

type TriggerResult = { fire: boolean; message?: string; stateJson?: string };
type TriggerMessage =
  | { id: number; args: { command?: unknown; cwd?: unknown; timeoutSeconds?: unknown } | undefined }
  | { result: TriggerResult }
  | { error: string };

function compileTrigger(script: string) {
  const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
  return new AsyncFunction("trigger", "exec", script);
}

export function validateTriggerScript(script: string): void {
  try { compileTrigger(script); }
  catch (err) { throw new Error(`Invalid triggerScript: ${errorMessage(err)}`); }
}

// A timer on the scheduler thread can stop even a script that never yields.
// This is an execution boundary, not a sandbox for untrusted code.
const workerSource = `
  ${compileTrigger.toString()}
  ${errorMessage.toString()}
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
    const res = await compileTrigger(script)(trigger, exec);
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
  })().catch((err) => parentPort.postMessage({ error: errorMessage(err) }));
`;

async function triggerExec(args: Extract<TriggerMessage, { id: number }>["args"], workspace: string, signal: AbortSignal, killGraceMs: number) {
  const { command, cwd, timeoutSeconds = 0 } = args ?? {};
  if (typeof command !== "string" || !command.trim()) throw new Error("exec command is required");
  if (cwd !== undefined && typeof cwd !== "string") throw new Error("exec cwd must be a string");
  if (!isDuration(timeoutSeconds, 1000)) {
    throw new Error("Invalid exec timeoutSeconds");
  }
  const timer = deadline(timeoutSeconds, "Trigger command", signal);
  try {
    const { stdout, stderr, output, exitCode } = await runShell(command, resolve(workspace, expandHome(cwd ?? ".")), timer.signal,
      { maxOutputChars: 0, killGraceMs });
    return { stdout, stderr, aggregated: output, exitCode };
  } finally {
    timer.clear();
  }
}

type TriggerCommand = Awaited<ReturnType<typeof triggerExec>>;
type TriggerCommandResult = { result: TriggerCommand } | { error: unknown };
type DispatchTriggerExec = (params: Record<string, unknown>, signal: AbortSignal,
  execute: () => Promise<TriggerCommandResult>) => Promise<TriggerCommandResult>;

export async function runTrigger(
  script: string, trigger: { state: Record<string, unknown>; jobId: string; now: number },
  workspace: string, timeoutSec: number, shutdown: AbortSignal, killGraceMs: number, dispatchExec?: DispatchTriggerExec,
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
          const execute = () => triggerExec(args, workspace, timer.signal, killGraceMs)
            .then((result) => ({ result }), (error: unknown) => ({ error }));
          const task = (dispatchExec ? dispatchExec({ command: args?.command, cwd: args?.cwd, timeoutSeconds: args?.timeoutSeconds },
            timer.signal, execute) : execute()).then((outcome) => {
            if (!timer.signal.aborted) running.postMessage("result" in outcome
              ? { id, result: outcome.result } : { id, error: errorMessage(outcome.error) });
          });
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
