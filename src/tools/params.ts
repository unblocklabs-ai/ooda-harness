import type { JsonSchemaObject, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import type { TObject } from "typebox";

/** The `process` tool's fixed operation names (its schema enum and the action-summary allowlist). */
export const PROCESS_ACTIONS = ["run", "start", "list", "log", "write", "kill"] as const;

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
