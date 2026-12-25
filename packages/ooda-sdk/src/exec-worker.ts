/**
 * @unblocklabs/ooda-sdk/exec-worker — Shared VM-sandboxed script worker runtime and safe
 * inspection formatter for `worker_threads` script executors (`ooda-browser`, `ooda-macos`).
 */
import { inspect } from "node:util";
import vm from "node:vm";
import { parentPort, workerData } from "node:worker_threads";
import { startTimer } from "./index.js";

export interface ExecScriptError {
  message: string;
  code?: string;
  retrySafe?: boolean;
  mutationDispatched?: boolean;
}

export type ExecRpcReply<E extends ExecScriptError = ExecScriptError> =
  { id: number } & ({ value: unknown } | { error: E });
export type ExecResult<E extends ExecScriptError = ExecScriptError> =
  { state?: string; value?: unknown; error?: E };
export type ExecWorkerMessage<E extends ExecScriptError = ExecScriptError> =
  | { kind: "rpc"; id: number; op: string; args: unknown[] }
  | { kind: "log"; line: string }
  | { kind: "done"; result: ExecResult<E> };

export interface ExecWaitConfig {
  waitForTimeoutMs: number;
  waitForPollMs: number;
  waitForMinPollMs: number;
}

export interface ExecInspectConfig {
  inspectDepth: number;
  inspectMaxStringLength: number;
  inspectMaxArrayLength: number;
  inspectBreakLength: number;
}

export type ExecWorkerConfig = ExecWaitConfig & ExecInspectConfig;

export interface ExecWorkerData {
  code: string;
  state: string;
  operations: string[];
  config: ExecWorkerConfig;
}

export interface ExecRuntimePolicy {
  /** Deep-clone RPC arguments via `JSON.parse(JSON.stringify(args))` inside the VM realm before posting. Defaults to `true`. */
  jsonCloneArgs?: boolean;
  /** Sanitize non-string log values via JSON round-trip inside the VM realm before formatting. Defaults to `true`. */
  jsonSanitizeLogs?: boolean;
  /** Operations whose first argument, if a function, is converted to `.toString()` before RPC dispatch. */
  functionSourceOps?: string[];
}

export interface RunExecWorkerOptions {
  filename: string;
  startDeadline?: (ms: number, onExpire: () => void) => () => void;
  policy?: ExecRuntimePolicy;
}

/**
 * Safe value formatter with `customInspect: false` and zero-as-unlimited depth/length semantics.
 */
function createInspectFormatter(config: ExecInspectConfig): (value: unknown) => string {
  return (value: unknown) => {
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
}

/**
 * Self-contained VM-evaluable runtime installer. MUST NOT reference any module-scope bindings
 * because callers serialize it via `.toString()` and compile it inside a fresh VM realm.
 */
function installExecRuntime<E extends ExecScriptError = ExecScriptError>(
  rawSend: (msg: ExecWorkerMessage<E>) => boolean,
  rawFormat: (value: unknown) => string,
  rawNow: () => number,
  rawTimer: (ms: number, onExpire: () => void) => () => void,
  seed: string,
  operations: string[],
  config: ExecWaitConfig,
  policy: ExecRuntimePolicy = {},
) {
  const { parse, stringify } = JSON;
  const { waitForTimeoutMs, waitForPollMs, waitForMinPollMs } = config;
  const jsonCloneArgs = policy.jsonCloneArgs ?? true;
  const jsonSanitizeLogs = policy.jsonSanitizeLogs ?? true;
  const fnSourceOps = new Set(policy.functionSourceOps ?? []);
  const then = Function.prototype.call.bind(Promise.prototype.then);
  const wrapHost = <A extends unknown[], R>(fn: (...args: A) => R, fallback: string) =>
    (...args: A): R => {
      try {
        return fn(...args);
      } catch (err) {
        // Never leak a host-realm error object into the VM sandbox (prevents prototype-chain escape).
        let msg = fallback;
        try {
          if (typeof err === "string") msg = err;
          else if (err && typeof err === "object" && typeof (err as { message?: unknown }).message === "string") {
            msg = (err as { message: string }).message;
          }
        } catch { /* ignore unstringifiable host error or tight stack */ }
        throw new Error(msg);
      }
    };
  const send = wrapHost(rawSend, "Worker host send failed");
  const format = wrapHost(rawFormat, "Worker host format failed");
  const now = wrapHost(rawNow, "Worker host clock failed");
  const timer = (ms: number, onExpire: () => void): (() => void) => {
    const cancel = wrapHost(rawTimer, "Worker host timer failed")(ms, onExpire);
    return wrapHost(cancel, "Worker host timer cancellation failed");
  };
  const pending = new Map<number, { resolve: (value: unknown) => void; reject: (err: Error) => void }>();
  const driverErrors = new WeakMap<Error, E>();
  const state = Object.assign(Object.create(null), parse(seed));
  let nextId = 0;

  const rpc = (op: string, args: unknown[]) => new Promise<unknown>((resolve, reject) => {
    const id = ++nextId;
    let payloadArgs = args;
    if (jsonCloneArgs) {
      // Deep-clone RPC args via JSON inside the VM realm so host postMessage never invokes script getters.
      try {
        const serialized = stringify(args);
        payloadArgs = serialized === undefined ? [] : parse(serialized) as unknown[];
      } catch {
        return reject(new Error(`${op} arguments must be JSON-serializable data`));
      }
    }
    if (!send({ kind: "rpc", id, op, args: payloadArgs })) return reject(new Error(`${op} arguments must be cloneable data`));
    pending.set(id, { resolve, reject });
  });
  const logLine = (prefix: string, args: unknown[]) => {
    let line = prefix;
    for (let i = 0; i < args.length; i++) {
      let item: unknown = args[i];
      if (jsonSanitizeLogs && typeof item !== "string") {
        try {
          const s = stringify(item);
          item = s === undefined ? String(item) : parse(s);
        } catch {
          item = "[unserializable value]";
        }
      }
      line += (i ? " " : "") + format(item);
    }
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

  for (const op of operations) {
    if (fnSourceOps.has(op)) {
      Object.defineProperty(globalThis, op, {
        value: (fn: unknown, ...rest: unknown[]) => {
          const source = typeof fn === "function" ? fn.toString() : fn;
          return rpc(op, [source, ...rest]);
        },
      });
    } else {
      Object.defineProperty(globalThis, op, { value: (...args: unknown[]) => rpc(op, args) });
    }
  }
  Object.assign(globalThis, {
    state,
    log,
    waitFor,
    console: {
      log,
      warn: (...args: unknown[]) => { logLine("[warn] ", args); },
      error: (...args: unknown[]) => { logLine("[error] ", args); },
    },
  });

  const finish = (result: ExecResult<E>) => {
    try { result.state = stringify(state); } catch { /* Keep the last serializable session state. */ }
    send({ kind: "done", result });
  };
  return {
    reply(json: string) {
      const response = parse(json) as ExecRpcReply<E>;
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
        finish({ error: { ...driverErrors.get(err as Error), message } as E });
      });
    },
  };
}

function defaultStartDeadline(ms: number, onExpire: () => void): () => void {
  if (!(ms > 0) || !Number.isFinite(ms)) return () => {};
  const clamped = Math.min(Math.ceil(ms), Number.MAX_SAFE_INTEGER);
  return startTimer(clamped, onExpire);
}

/**
 * Bootstraps a `worker_threads` VM-sandboxed exec worker from `workerData` and `parentPort`.
 */
export function runExecWorker<E extends ExecScriptError = ExecScriptError>(options: RunExecWorkerOptions): void {
  const { code, state, operations, config } = workerData as ExecWorkerData;
  const port = parentPort!;
  const context = vm.createContext(Object.create(null), { codeGeneration: { strings: false, wasm: false } });
  const setup = vm.compileFunction(
    `"use strict"; return (${installExecRuntime.toString()})(send, format, now, timer, state, operations, config, policy);`,
    ["send", "format", "now", "timer", "state", "operations", "config", "policy"],
    { parsingContext: context },
  );
  const send = (msg: ExecWorkerMessage<E>) => {
    try { port.postMessage(msg); return true; } catch { return false; }
  };
  const format = createInspectFormatter(config);
  const startDeadline = options.startDeadline ?? defaultStartDeadline;
  const sandbox: ReturnType<typeof installExecRuntime<E>> = setup(
    send,
    format,
    () => performance.now(),
    startDeadline,
    state,
    operations,
    config,
    options.policy ?? {},
  );
  port.on("message", (json: string) => sandbox.reply(json));
  sandbox.complete(new vm.Script(`(async () => {\n${code}\n})()`, { filename: options.filename }).runInContext(context));
}
