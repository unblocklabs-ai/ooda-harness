import type { OodaLogger } from "@unblocklabs/ooda-sdk";
import type { OodaConfig } from "../types.ts";

const levels = { debug: 0, info: 1, warn: 2, error: 3 };

function enabled(cfg: OodaConfig, level: keyof typeof levels) {
  return levels[level] >= levels[cfg.service.logLevel ?? "info"];
}

function compact(meta: Record<string, unknown>): string {
  try {
    return JSON.stringify(meta, (_, value) => typeof value === "bigint" ? String(value)
      : value instanceof Error ? { name: value.name, message: value.message, stack: value.stack, cause: value.cause } : value);
  } catch { return '{"error":"unserializable log metadata"}'; }
}

/** Read the live service config on each call. Keep standalone CLI stdout reserved for answers. */
export function createLogger(cfg: OodaConfig, scope?: string, stderrOnly = false): OodaLogger {
  const writer = (level: keyof typeof levels): OodaLogger["info"] => (message, meta) => {
    if (!enabled(cfg, level)) return;
    const prefix = scope ? `[${scope}] ${message}` : message;
    const line = [prefix, meta && compact(meta)].filter(Boolean).join(" ").replaceAll("\r", "\\r").replaceAll("\n", "\\n");
    const sink = stderrOnly && levels[level] < levels.warn ? "error" : level;
    console[sink](line);
  };
  return { debug: writer("debug"), info: writer("info"), warn: writer("warn"), error: writer("error") };
}

/** Preserve the JSON telemetry stream on stderr, including in standalone CLI mode. */
export function logTelemetry(cfg: OodaConfig, level: "debug" | "warn", kind: string, meta: Record<string, unknown>) {
  if (!enabled(cfg, level)) return;
  const line = compact({ kind, ts: new Date().toISOString(), ...meta });
  if (level === "warn") console.warn(line);
  else console.error(line);
}
