import { Type } from "typebox";
import type { HarnessTool, ToolExecutionResult } from "../types.ts";
import type { MemoryManager } from "./manager.ts";

function json(value: unknown): ToolExecutionResult {
  return { content: [{ type: "text", text: JSON.stringify(value) }] };
}

function requiredString(value: unknown, name: string): string {
  if (typeof value !== "string") throw new Error(`${name} is required`);
  return value;
}

function optionalStrings(value: unknown, name: string): string[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || !value.every((item) => typeof item === "string")) throw new Error(`${name} must be a string array`);
  return value;
}

function optionalNumber(value: unknown, name: string): number | undefined {
  if (value === undefined || typeof value === "number") return value;
  throw new Error(`${name} must be a number`);
}

export function createMemoryTools(memory: MemoryManager): HarnessTool[] {
  return [
    {
      name: "memory_search",
      label: "Search Memory",
      description: "Search configured memory, knowledge, and session transcripts. Returns paths, snippets, and line ranges.",
      parameters: Type.Object({
        query: Type.String(),
        corpora: Type.Optional(Type.Array(Type.String())),
        scopes: Type.Optional(Type.Array(Type.String())),
        maxResults: Type.Optional(Type.Integer({ minimum: 0 })),
      }),
      async execute(params) {
        return json(await memory.search({
          query: requiredString(params.query, "query"), corpora: optionalStrings(params.corpora, "corpora"),
          scopes: optionalStrings(params.scopes, "scopes"), maxResults: optionalNumber(params.maxResults, "maxResults"),
        }));
      },
    },
    {
      name: "memory_get",
      label: "Read Memory",
      description: "Read lines from an indexed memory path. Pass nextFrom as from to read the next page.",
      parameters: Type.Object({
        path: Type.String(), from: Type.Optional(Type.Integer({ minimum: 1 })), lines: Type.Optional(Type.Integer({ minimum: 1 })),
      }),
      async execute(params) {
        return json(await memory.get({
          path: requiredString(params.path, "path"), from: optionalNumber(params.from, "from"), lines: optionalNumber(params.lines, "lines"),
        }));
      },
    },
    {
      name: "memory_sync",
      label: "Sync Memory",
      description: "Refresh the local memory index.",
      parameters: Type.Object({}),
      async execute() { return json(await memory.sync()); },
    },
    {
      name: "memory_status",
      label: "Memory Status",
      description: "Report the current memory index status.",
      parameters: Type.Object({}),
      async execute() { return json(memory.status()); },
    },
  ];
}
