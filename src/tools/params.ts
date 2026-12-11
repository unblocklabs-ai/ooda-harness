import type { JsonSchemaObject, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import type { TObject } from "typebox";

/** The `process` tool's fixed operation names (its schema enum and the action-summary allowlist). */
export const PROCESS_ACTIONS = ["run", "start", "wait", "list", "log", "write", "kill"] as const;

export function jsonResult(value: Record<string, unknown> | unknown[], opts?: {
  structuredContent?: Record<string, unknown>;
  isError?: boolean;
  pretty?: boolean;
}): ToolExecutionResult {
  return { content: [{ type: "text", text: JSON.stringify(value, null, opts?.pretty ? 2 : undefined) }],
    ...(!Array.isArray(value) && { details: value }),
    ...(opts?.structuredContent && { structuredContent: opts.structuredContent }),
    ...(opts?.isError !== undefined && { isError: opts.isError }) };
}

/** The model-facing text of `process` run/log/wait results: raw output under at most one compact status line. */
export function processResultText(details: {
  action: string; id?: string; running?: boolean; exitCode: number | null; signal?: string | null;
  timedOut?: boolean; timeoutSec?: number; output: string; truncated?: boolean; droppedChars?: number; fullOutputPath?: string;
}): string {
  const { action, exitCode, signal, timedOut, output, truncated, droppedChars, fullOutputPath } = details;
  const clipped = truncated ? `truncated ${droppedChars ?? 0} chars${fullOutputPath ? `; full output: ${fullOutputPath}` : ""}` : "";
  if (timedOut && details.timeoutSec !== undefined) {
    const state = action === "wait" ? `process ${details.id} running` : signal && `signal ${signal}`;
    const status = [`timedOut after ${details.timeoutSec}s`, state, clipped].filter(Boolean).join(", ");
    const hint = action === "wait" ? 'retry "wait" with higher timeoutSec (0 = unlimited)'
      : 'retry with higher timeoutSec (0 = unlimited) or action: "start" + "wait"';
    return `[${status} — ${hint}]\n${output}`;
  }
  if (action === "log" || action === "wait") {
    const state = details.running ? "running" : `exit ${exitCode}`;
    const status = [state, timedOut && "timedOut", clipped].filter(Boolean).join(", ");
    return `[process ${details.id} ${status}]\n${output}`;
  }
  if (exitCode === 0 && !signal && !timedOut && !truncated) return output || "(no output)";
  const status = [timedOut ? "timedOut" : `exit ${exitCode}`, signal && `signal ${signal}`, clipped]
    .filter(Boolean).join(", ");
  return `[${status}]\n${output}`;
}

export function toolFailure(text: string): ToolExecutionResult {
  return { content: [{ type: "text", text }], isError: true };
}

/** Omit blank optional arguments, without trimming meaningful text. */
export function omitBlankOptionalStrings(
  params: Record<string, unknown>, preserveBlanks: readonly string[] = [],
): Record<string, unknown> {
  return Object.fromEntries(Object.entries(params).filter(([key, value]) =>
    typeof value !== "string" || value.trim() || preserveBlanks.includes(key)));
}
/** Advertise blank optional strings so callers can omit them during execution. */
export function toolParameters(parameters: TObject): JsonSchemaObject {
  const schema: JsonSchemaObject = JSON.parse(JSON.stringify(parameters));
  const { properties = {}, required = [] } = schema;
  const blank = { type: "string", pattern: "^\\s*$" } as const;
  for (const [name, prop] of Object.entries(properties)) {
    if (required.includes(name)) continue;
    if ((prop.type === "string" && prop.minLength) || prop.anyOf?.some((choice) => choice.type === "string")) {
      properties[name] = { anyOf: [prop, blank] };
    }
  }
  return schema;
}
