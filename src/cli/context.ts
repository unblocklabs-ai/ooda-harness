import { parseArgs as nodeParseArgs, type ParseArgsConfig } from "node:util";
import { errorMessage } from "../core/errors.ts";
import { isDuration } from "../core/timer.ts";
import type { StateDb } from "../store/db.ts";
import { ipcJson } from "./ipc.ts";
import { CliError, EXIT } from "./errors.ts";

export interface CommandContext {
  configPath: string;
  explicitConfig?: string;
  json: boolean;
}

export function printJson(value: unknown, pretty = true): void {
  console.log(JSON.stringify(value ?? null, null, pretty ? 2 : undefined));
}

export function usage(message: string): CliError {
  return new CliError("USAGE", message, EXIT.USAGE);
}

export function parseArgs<T extends ParseArgsConfig>(config: T) {
  try { return nodeParseArgs(config); }
  catch (err) { throw usage(errorMessage(err)); }
}

export function cliChoice<T extends string>(flag: string, value: string | undefined, choices: readonly T[]): T | undefined {
  if (value === undefined) return undefined;
  const choice = choices.find((candidate) => candidate === value);
  if (choice === undefined) throw usage(`--${flag} must be one of: ${choices.join(", ")}`);
  return choice;
}

export function count(raw: string | undefined, fallback: number): number {
  if (raw === undefined) return fallback;
  const n = Number(raw);
  if (!raw.trim() || !Number.isSafeInteger(n) || n < 0) throw usage("Expected a non-negative integer");
  return n;
}

export function seconds(raw: string | undefined, message: string): number | undefined {
  if (raw === undefined) return undefined;
  const n = Number(raw);
  if (!raw.trim() || !isDuration(n, 1000)) throw usage(message);
  return n;
}

export const str = (value: unknown): string | undefined => typeof value === "string" ? value : undefined;

export function isUnreachable(err: unknown): boolean {
  return err instanceof CliError && err.code === "DAEMON_UNREACHABLE";
}

export function wasNotConnected(err: unknown): boolean {
  return err instanceof CliError && isUnreachable(err) && err.details === undefined &&
    (err.cause === undefined || ["ENOENT", "ECONNREFUSED"].includes((err.cause as NodeJS.ErrnoException).code ?? ""));
}

export function isNotFound(err: unknown): boolean {
  return err instanceof CliError && err.code === "HTTP_404" && err.message === "HTTP 404: not_found";
}

/** Run an offline write under the daemon lock; loads SQLite only when a command needs it. */
export async function withOfflineDb<T>(dbPath: string, run: (db: StateDb) => T | Promise<T>): Promise<T> {
  const db = new (await import("../store/db.ts")).StateDb(dbPath, undefined, { deferMigrate: true });
  try {
    const release = db.acquireDaemonLock();
    try {
      db.migrate();
      return await run(db);
    } finally { release(); }
  } finally { db.close(); }
}

export async function optionalIpc<T>(request: Promise<T>): Promise<T | undefined> {
  try { return await request; }
  catch (err) { if (!isUnreachable(err)) throw err; }
}

/** Legacy turn/cron behavior: fall back only if the socket cannot be reached. */
export async function unixRequest<T>(socket: string | null, endpoint: string, body?: object): Promise<T | undefined> {
  try { return await ipcJson<T>(socket, body === undefined ? "GET" : "POST", endpoint, body); }
  catch (err) {
    // Don't start a second turn if a resident daemon died after receiving the request.
    if (wasNotConnected(err)) return;
    if (err instanceof CliError && err.code.startsWith("HTTP_")) {
      throw new CliError(err.code, `HTTP ${err.code.slice(5)}: ${err.message}`, err.exitCode, err.details);
    }
    throw err;
  }
}

/** A daemon-only operator command: `DAEMON_UNREACHABLE` (never an offline fallback) when the socket cannot be reached. */
export async function requireDaemon<T>(socket: string | null, endpoint: string, body: object | undefined, action: string): Promise<T> {
  const remote = await unixRequest<T>(socket, endpoint, body);
  if (remote === undefined) throw new CliError("DAEMON_UNREACHABLE", `${action} requires a running daemon with a Unix socket`, EXIT.UNREACHABLE);
  return remote;
}
