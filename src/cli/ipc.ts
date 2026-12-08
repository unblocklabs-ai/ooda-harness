import http from "node:http";
import { reloadIpc, type ReloadResponse } from "../api/reload.ts";
import { errorMessage } from "../core/errors.ts";
import { CliError, EXIT } from "./errors.ts";

export interface IpcOptions {
  /** Socket inactivity timeout; zero disables it. */
  timeoutMs?: number;
  signal?: AbortSignal;
}

const disconnected = new Set(["ENOENT", "ECONNREFUSED", "ECONNRESET", "EPIPE"]);

function unreachable(socketPath: string | null): CliError {
  return new CliError("DAEMON_UNREACHABLE", socketPath
    ? `Cannot reach the OODA daemon at ${socketPath}`
    : "No OODA daemon socket is configured", EXIT.UNREACHABLE);
}

function decode(text: string): unknown {
  if (!text) return undefined;
  try { return JSON.parse(text); }
  catch { return text; }
}

export async function ipcRequest(
  socketPath: string | null, method: string, urlPath: string, body?: unknown, opts: IpcOptions = {},
): Promise<{ status: number; body: unknown }> {
  if (!socketPath) throw unreachable(socketPath);
  const payload = body === undefined ? undefined : JSON.stringify(body);
  return new Promise((resolve, reject) => {
    const fail = (err: NodeJS.ErrnoException) => {
      reject(disconnected.has(err.code ?? "") ? Object.assign(unreachable(socketPath), { cause: err }) : err);
    };
    const req = http.request({
      socketPath, path: urlPath, method, signal: opts.signal,
      headers: payload === undefined ? undefined : {
        "content-type": "application/json", "content-length": Buffer.byteLength(payload),
      },
    }, async (res) => {
      try {
        res.setEncoding("utf8");
        let text = "";
        for await (const chunk of res) text += chunk;
        resolve({ status: res.statusCode!, body: decode(text) });
      } catch (err) { fail(err as NodeJS.ErrnoException); }
    });
    req.once("error", fail);
    if (opts.timeoutMs !== undefined && opts.timeoutMs !== 0) {
      req.setTimeout(opts.timeoutMs, () => req.destroy(new CliError(
        "DAEMON_TIMEOUT", `The OODA daemon did not respond at ${socketPath}`, EXIT.ERROR,
      )));
    }
    req.end(payload);
  });
}

export async function ipcJson<T>(
  socketPath: string | null, method: string, urlPath: string, body?: unknown, opts?: IpcOptions,
): Promise<T> {
  const response = await ipcRequest(socketPath, method, urlPath, body, opts);
  if (response.status >= 200 && response.status < 300) return response.body as T;

  const data = response.body;
  const error = data && typeof data === "object" && "error" in data ? data.error : data;
  const message = error && typeof error === "object" && "message" in error ? error.message : error;
  throw new CliError(`HTTP_${response.status}`, typeof message === "string" && message.trim()
    ? message.trim() : `OODA daemon returned HTTP ${response.status}`, EXIT.ERROR, { status: response.status });
}

export async function isDaemonReachable(socketPath: string | null): Promise<boolean> {
  try {
    await ipcRequest(socketPath, "GET", "/status", undefined, { timeoutMs: 1_000 });
    return true;
  } catch (err) {
    if (err instanceof CliError && err.exitCode === EXIT.UNREACHABLE) return false;
    throw err;
  }
}

export function reloadDaemon(socketPath: string | null): Promise<ReloadResponse> {
  const { method, path, body, timeoutMs } = reloadIpc;
  return ipcJson(socketPath, method, path, body, { timeoutMs });
}

export async function unquiesceDaemon(socketPath: string | null, leaseToken?: string): Promise<void> {
  const body = await ipcJson<unknown>(socketPath, "POST", "/v1/unquiesce", { leaseToken }, { timeoutMs: 1_000 });
  if (body && typeof body === "object" && "ok" in body && body.ok === true &&
    "quiesced" in body && body.quiesced === false) return;
  throw new CliError("UNQUIESCE_FAILED", "Daemon did not confirm admission reopened", EXIT.UNREACHABLE);
}

export async function quiesceDaemon(socketPath: string | null, legacy: boolean, leaseToken: string,
  { stopPid, timeoutMs = 1_000, signal }: IpcOptions & { stopPid?: number } = {}): Promise<boolean> {
  try {
    const { status, body } = await ipcRequest(socketPath, "POST", "/v1/quiesce",
      { leaseMs: stopPid === undefined ? 30_000 : 0, leaseToken, stopPid }, { timeoutMs, signal });
    if (status === 409) throw new CliError("DAEMON_BUSY", "Work arrived before shutdown; use --wait or --force", EXIT.BUSY, body);
    if ((status === 404 || status === 415) && legacy) return false;
    if (status === 200 && body && typeof body === "object" && "quiesced" in body && body.quiesced === true &&
      (!("leaseToken" in body) || body.leaseToken === leaseToken)) {
      if (stopPid === undefined) return true;
      const fence = "stopFence" in body ? body.stopFence : undefined;
      if ("ok" in body && body.ok === true && "leaseMs" in body && body.leaseMs === 0 && fence && typeof fence === "object" &&
        "pid" in fence && fence.pid === stopPid && "token" in fence && fence.token === leaseToken) return true;
    }
    throw new CliError("QUIESCE_FAILED", stopPid === undefined ? `Unexpected daemon response to quiesce (HTTP ${status})`
      : `Daemon did not acknowledge the stop fence (HTTP ${status})`, EXIT.UNREACHABLE);
  } catch (err) {
    // A timeout or a lost reply can mean the daemon already closed admission.
    if (stopPid === undefined && !(err instanceof CliError && err.code === "DAEMON_BUSY")) {
      try { await unquiesceDaemon(socketPath, leaseToken); }
      catch (cleanupError) {
        throw new CliError("UNQUIESCE_FAILED",
          `Quiesce failed: ${errorMessage(err)}; could not confirm admission reopened: ${errorMessage(cleanupError)}`, EXIT.UNREACHABLE);
      }
    }
    throw err;
  }
}
