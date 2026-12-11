import { resolve } from "node:path";
import { Worker } from "node:worker_threads";
import { expandHome } from "../config.ts";
import { deadline, runShell } from "../tools/shell.ts";
import { errorMessage } from "./errors.ts";
import { isDuration } from "./timer.ts";

// Owner-configured probe scripts shared by cron triggers (`src/cron/trigger.ts`) and `script` sensors: the script is
// the body of `async (<inputName>, exec) => ...`, run in a worker thread so a timer on the calling thread can stop even
// a script that never yields. This is an execution boundary, not a sandbox for untrusted code.

type ExecArgs = { command?: unknown; cwd?: unknown; timeoutSeconds?: unknown } | undefined;
type ProbeMessage = { id: number; args: ExecArgs } | { resultJson: string } | { error: string };

function compileProbe(script: string, inputName: string) {
  const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
  return new AsyncFunction(inputName, "exec", script);
}

/** Throws `Invalid <label>: ...` when the script does not compile. */
export function validateProbeScript(script: string, label: string, inputName: string): void {
  try { compileProbe(script, inputName); }
  catch (err) { throw new Error(`Invalid ${label}: ${errorMessage(err)}`); }
}

const workerSource = `
  ${compileProbe.toString()}
  ${errorMessage.toString()}
  const { parentPort, workerData: { script, inputName, input } } = require("node:worker_threads");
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
    const res = await compileProbe(script, inputName)(input, exec);
    parentPort.postMessage({ resultJson: JSON.stringify(res === undefined ? null : res) ?? "null" });
  })().catch((err) => parentPort.postMessage({ error: errorMessage(err) }));
`;

async function probeExec(args: ExecArgs, workspace: string, signal: AbortSignal, killGraceMs: number, label: string,
  envStrip?: readonly string[]) {
  const { command, cwd, timeoutSeconds = 0 } = args ?? {};
  if (typeof command !== "string" || !command.trim()) throw new Error("exec command is required");
  if (cwd !== undefined && typeof cwd !== "string") throw new Error("exec cwd must be a string");
  if (!isDuration(timeoutSeconds, 1000)) {
    throw new Error("Invalid exec timeoutSeconds");
  }
  const timer = deadline(timeoutSeconds, `${label} command`, signal);
  try {
    const { stdout, stderr, output, exitCode } = await runShell(command, resolve(workspace, expandHome(cwd ?? ".")), timer.signal,
      { maxOutputChars: 0, killGraceMs, envStrip });
    return { stdout, stderr, aggregated: output, exitCode };
  } finally {
    timer.clear();
  }
}

type ProbeCommandResult = { result: Awaited<ReturnType<typeof probeExec>> } | { error: unknown };
/** Optional interposer for `exec(...)` (e.g. a tool guard); must call `execute` to run the command. */
export type DispatchProbeExec = (params: Record<string, unknown>, signal: AbortSignal,
  execute: () => Promise<ProbeCommandResult>) => Promise<ProbeCommandResult>;

export interface ScriptProbeOptions {
  script: string;
  /** The script's first parameter name (`trigger` for cron, `sensor` for sensors) and its JSON-cloneable value. */
  inputName: string;
  input: unknown;
  /** Error label, e.g. `Trigger timed out after 5s`. */
  label: string;
  workspace: string;
  timeoutSec: number; // 0 = unlimited (still stopped by `shutdown`)
  shutdown: AbortSignal;
  killGraceMs: number;
  dispatchExec?: DispatchProbeExec;
  /** `tools.childEnvStrip` for `exec` children. */
  envStrip?: readonly string[];
}

/** Run a probe script to completion; resolves its JSON-decoded return value (`null` for `undefined`). */
export async function runScriptProbe(opts: ScriptProbeOptions): Promise<unknown> {
  const { script, inputName, input, label, workspace, timeoutSec, shutdown, killGraceMs, dispatchExec, envStrip } = opts;
  shutdown.throwIfAborted();
  const scope = new AbortController();
  const timer = deadline(timeoutSec, label, shutdown, scope.signal);
  const commands = new Set<Promise<void>>();
  let worker: Worker | undefined;
  try {
    worker = new Worker(workerSource, { eval: true, workerData: { script, inputName, input } });
    const running = worker;
    return await new Promise<unknown>((resolve, reject) => {
      timer.signal.addEventListener("abort", () => reject(timer.signal.reason), { once: true });
      running.once("error", reject);
      running.once("exit", (code) => reject(new Error(`${label} worker exited before returning a result (code ${code})`)));
      running.on("message", (message: ProbeMessage) => {
        if (timer.signal.aborted) return;
        if ("resultJson" in message) resolve(JSON.parse(message.resultJson));
        else if ("error" in message) reject(new Error(message.error));
        else {
          const { id, args } = message;
          const execute = () => probeExec(args, workspace, timer.signal, killGraceMs, label, envStrip)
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
