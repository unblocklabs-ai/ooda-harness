import { inspect } from "node:util";
import vm from "node:vm";
import { parentPort, workerData } from "node:worker_threads";
import type { MacosConfig } from "./config.ts";
import { startDeadline } from "./deadline.ts";
import type { WindowFrameError } from "./errors.ts";

export interface ScriptError extends Partial<WindowFrameError["detail"]> {
  message: string;
  code?: string;
  retrySafe?: boolean;
  mutationDispatched?: boolean;
}

export type RpcReply = { id: number } & ({ value: unknown } | { error: ScriptError });
export type ExecResult = { state?: string; value?: unknown; error?: ScriptError };
export type WorkerMessage =
  | { kind: "rpc"; id: number; op: string; args: unknown[] }
  | { kind: "log"; line: string }
  | { kind: "done"; result: ExecResult };

type WaitConfig = Pick<MacosConfig, "waitForTimeoutMs" | "waitForPollMs" | "waitForMinPollMs">;
export interface ExecWorkerData {
  code: string;
  state: string;
  operations: string[];
  config: WaitConfig & Pick<MacosConfig, "inspectDepth" | "inspectMaxStringLength" | "inspectMaxArrayLength" | "inspectBreakLength">;
}

// Installed inside the VM realm. The model sees only realm-local functions and data;
// the trusted worker callbacks stay in this closure and never return host objects to it.
function install(send: (msg: WorkerMessage) => boolean, format: (value: unknown) => string, now: () => number,
  timer: typeof startDeadline, seed: string, operations: string[], config: WaitConfig) {
  const { parse, stringify } = JSON;
  const { waitForTimeoutMs, waitForPollMs, waitForMinPollMs } = config;
  const then = Function.prototype.call.bind(Promise.prototype.then);
  const pending = new Map<number, { resolve: (value: unknown) => void; reject: (err: Error) => void }>();
  const driverErrors = new WeakMap<Error, ScriptError>();
  const state = Object.assign(Object.create(null), parse(seed));
  let nextId = 0;

  const rpc = (op: string, args: unknown[]) => new Promise<unknown>((resolve, reject) => {
    const id = ++nextId;
    if (!send({ kind: "rpc", id, op, args })) return reject(new Error(`${op} arguments must be cloneable data`));
    pending.set(id, { resolve, reject });
  });
  const logLine = (prefix: string, args: unknown[]) => {
    let line = prefix;
    for (let i = 0; i < args.length; i++) line += (i ? " " : "") + format(args[i]);
    send({ kind: "log", line });
  };
  const log = (...args: unknown[]) => { logLine("", args); };
  const waitFor = async (fn: () => unknown, timeoutMs = waitForTimeoutMs, pollMs = waitForPollMs) => {
    const deadline = timeoutMs > 0 && Number.isFinite(timeoutMs) ? now() + timeoutMs : Infinity;
    const interval = Math.max(waitForMinPollMs, pollMs);
    const timedOut = () => new Error(`waitFor timed out after ${timeoutMs}ms`);
    let cancel = () => {};
    const timeout = new Promise<never>((_, reject) => { cancel = timer(deadline - now(), () => reject(timedOut())); });
    const poll = async () => {
      while (now() < deadline) {
        const value = await fn();
        if (value) return value;
        const remaining = deadline - now();
        if (remaining <= 0) break;
        await rpc("sleep", [Math.min(interval, remaining)]);
      }
      throw timedOut();
    };
    try { return await Promise.race([timeout, poll()]); }
    finally { cancel(); }
  };
  const bindings = { state, log, waitFor, console: {
    log, warn: (...args: unknown[]) => { logLine("[warn] ", args); },
    error: (...args: unknown[]) => { logLine("[error] ", args); },
  } };
  for (const op of operations) Object.defineProperty(globalThis, op, { value: (...args: unknown[]) => rpc(op, args) });
  Object.assign(globalThis, bindings);

  const finish = (result: ExecResult) => {
    try { result.state = stringify(state); } catch { /* Keep the last serializable session state. */ }
    send({ kind: "done", result });
  };
  return {
    reply(json: string) {
      const response = parse(json) as RpcReply;
      const waiter = pending.get(response.id);
      if (!waiter) return;
      pending.delete(response.id);
      if ("error" in response) {
        const err = Object.assign(new Error(response.error.message), response.error);
        driverErrors.set(err, response.error);
        waiter.reject(err);
      } else waiter.resolve(response.value);
    },
    complete(promise: unknown) {
      // Attach callbacks from this realm; never await a model-controlled thenable in the worker host.
      then(promise, (value: unknown) => {
        if (value !== undefined) {
          try { value = parse(stringify(value)); }
          catch { value = format(value); }
        }
        finish({ value });
      }, (err: unknown) => {
        let message: string;
        try { message = String(err instanceof Error ? err.message : err); }
        catch { message = "Script threw an unstringifiable error"; }
        finish({ error: { ...driverErrors.get(err as Error), message } });
      });
    },
  };
}

const { code, state, operations, config } = workerData as ExecWorkerData;
const port = parentPort!;
const context = vm.createContext(Object.create(null), { codeGeneration: { strings: false, wasm: false } });
const setup = vm.compileFunction(`"use strict"; return (${install.toString()})(send, format, now, timer, state, operations, config);`,
  ["send", "format", "now", "timer", "state", "operations", "config"], { parsingContext: context });
const send = (msg: WorkerMessage) => {
  try { port.postMessage(msg); return true; } catch { return false; }
};
const format = (value: unknown) => {
  if (typeof value === "string") return value;
  try {
    return inspect(value, {
      customInspect: false,
      depth: config.inspectDepth || null,
      maxStringLength: config.inspectMaxStringLength || null,
      maxArrayLength: config.inspectMaxArrayLength || null,
      breakLength: config.inspectBreakLength || Infinity,
    });
  } catch { return "[uninspectable value]"; }
};
const sandbox: ReturnType<typeof install> = setup(send, format, () => performance.now(), startDeadline, state, operations, config);
port.on("message", (json: string) => sandbox.reply(json));
sandbox.complete(new vm.Script(`(async () => {\n${code}\n})()`, { filename: "macos_exec.js" }).runInContext(context));
