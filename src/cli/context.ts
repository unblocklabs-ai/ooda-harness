import { parseArgs as nodeParseArgs, type ParseArgsConfig } from "node:util";
import { errorMessage } from "../core/errors.ts";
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

export function isUnreachable(err: unknown): boolean {
  return err instanceof CliError && err.code === "DAEMON_UNREACHABLE";
}

export function wasNotConnected(err: unknown): boolean {
  return err instanceof CliError && isUnreachable(err) && err.details === undefined &&
    (err.cause === undefined || ["ENOENT", "ECONNREFUSED"].includes((err.cause as NodeJS.ErrnoException).code ?? ""));
}

export async function optionalIpc<T>(request: Promise<T>): Promise<T | undefined> {
  try { return await request; }
  catch (err) { if (!isUnreachable(err)) throw err; }
}

/** Legacy turn/cron/ledger behavior: fall back only if the socket cannot be reached. */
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
