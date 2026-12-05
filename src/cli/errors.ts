import { errorMessage } from "../core/errors.ts";
import { PidLockBusyError } from "../core/pid-lock.ts";

export const EXIT = { OK: 0, ERROR: 1, USAGE: 2, UNREACHABLE: 3, ATTENTION: 4, BUSY: 5 } as const;

export class CliError extends Error {
  readonly code: string;
  readonly exitCode: number;
  readonly details?: unknown;

  constructor(code: string, message: string, exitCode: number = EXIT.ERROR, details?: unknown) {
    super(message);
    this.name = "CliError";
    this.code = code;
    this.exitCode = exitCode;
    this.details = details;
  }
}

export function formatError(err: unknown, json: boolean): { text: string; exitCode: number } {
  const message = errorMessage(err);
  const cli = err instanceof CliError ? err : err instanceof PidLockBusyError
    ? new CliError("DAEMON_BUSY", message, EXIT.BUSY, { pid: err.pid, lockPath: err.lockPath })
    // Keep SQLite out of the CLI's static import graph so --json can suppress its startup warning.
    : err instanceof Error && err.name === "RestorePendingError" && "journalPath" in err
      ? new CliError("RESTORE_PENDING", message, EXIT.ATTENTION) : undefined;
  return {
    text: json
      ? JSON.stringify({ error: { code: cli?.code ?? "ERROR", message, details: cli?.details } })
      : `Error: ${message}`,
    exitCode: cli?.exitCode ?? EXIT.ERROR,
  };
}
