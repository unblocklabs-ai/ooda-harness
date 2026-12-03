import type { JsonSchemaObject } from "@unblocklabs/ooda-sdk";
import type { TObject } from "typebox";

/** Omit blank optional arguments, without trimming meaningful text. */
export function omitBlankOptionalStrings(
  params: Record<string, unknown>, required: readonly string[] = [],
): Record<string, unknown> {
  return Object.fromEntries(Object.entries(params).filter(([key, value]) =>
    typeof value !== "string" || value.trim() || required.includes(key)));
}
/** Runner bridges validate the advertised schema before core normalizes the arguments. */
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
