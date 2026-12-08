import { createHash, randomBytes } from "node:crypto";
import { mkdtemp, rmdir, unlink, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Check, Errors } from "typebox/value";
import type { OodaHostContext, OodaToolDescriptor } from "@unblocklabs/ooda-sdk";

export const HARNESS_MCP_NAME = "ooda";

/** Snapshot tools with names usable by model APIs, including when a CLI resumes saved tool definitions. */
export function wireTools(tools: OodaToolDescriptor[]): Map<string, OodaToolDescriptor> {
  const prefix = "ooda_tool_";
  const exposed = new Map<string, OodaToolDescriptor>();
  for (const tool of tools) {
    if (/^[A-Za-z0-9_-]{1,64}$/.test(tool.name) && !tool.name.startsWith(prefix)) {
      exposed.set(tool.name, tool);
    } else {
      const hash = createHash("sha256").update(tool.name).digest("hex").slice(0, 24);
      const stem = tool.name.replace(/[^A-Za-z0-9_-]/g, "_").slice(0, 29);
      exposed.set(`${prefix}${stem}_${hash}`, tool);
    }
  }
  return exposed;
}

/** Validation issues reported per failed call; the rest are counted. */
const MAX_ARGUMENT_ISSUES = 4;

type SchemaNode = Record<string, unknown>;

function isSchemaNode(value: unknown): value is SchemaNode {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

const unescapePointer = (segment: string) => segment.replaceAll("~1", "/").replaceAll("~0", "~");

function schemaAt(root: unknown, schemaPath: string): SchemaNode | undefined {
  let node = root;
  for (const segment of schemaPath.replace(/^#\/?/, "").split("/").filter(Boolean)) {
    node = node && typeof node === "object" ? (node as Record<string, unknown>)[unescapePointer(segment)] : undefined;
  }
  return isSchemaNode(node) ? node : undefined;
}

/** Keywords whose next schema-path segment names a map entry or an array index, not a keyword. */
const SCHEMA_MAPS = new Set(["properties", "patternProperties", "$defs", "definitions", "dependentSchemas", "dependencies"]);
const SCHEMA_LISTS = new Set(["allOf", "anyOf", "oneOf", "prefixItems"]);

/** Whether `schemaPath` points inside a `propertyNames` subschema, whose failures concern input keys. */
function withinPropertyNames(root: unknown, schemaPath: string): boolean {
  const segments = schemaPath.replace(/^#\/?/, "").split("/").filter(Boolean).map(unescapePointer);
  let node: unknown = root;
  for (let i = 0; i < segments.length; i++) {
    const keyword = segments[i];
    if (keyword === "propertyNames") return true;
    const container = isSchemaNode(node) ? node[keyword] : undefined;
    if ((SCHEMA_MAPS.has(keyword) || SCHEMA_LISTS.has(keyword) || (keyword === "items" && Array.isArray(container))) && i + 1 < segments.length) {
      node = (container as Record<string, unknown> | undefined)?.[segments[++i]];
    } else node = container;
  }
  return false;
}

/** Local `$ref` targets: JSON pointers, and `$id`s or `$defs` names as TypeBox emits for cyclic types. */
function refTargets(root: unknown): Map<string, SchemaNode> {
  const targets = new Map<string, SchemaNode>();
  const seen = new Set<object>();
  const visit = (node: unknown) => {
    if (!node || typeof node !== "object" || seen.has(node)) return;
    seen.add(node);
    if (isSchemaNode(node)) {
      if (typeof node.$id === "string") targets.set(node.$id, node);
      for (const key of ["$defs", "definitions"]) {
        const defs = node[key];
        if (isSchemaNode(defs)) for (const [name, def] of Object.entries(defs)) if (isSchemaNode(def) && !targets.has(name)) targets.set(name, def);
      }
    }
    for (const child of Object.values(node)) visit(child);
  };
  visit(root);
  return targets;
}

/** The schema node and every subschema that applies to the same instance (`$ref`, `allOf`, `anyOf`, `oneOf`). */
function applicable(root: unknown, refs: Map<string, SchemaNode>, nodes: Iterable<unknown>): Set<SchemaNode> {
  const out = new Set<SchemaNode>();
  const add = (node: unknown) => {
    if (!isSchemaNode(node) || out.has(node)) return;
    out.add(node);
    if (typeof node.$ref === "string") add(node.$ref.startsWith("#") ? schemaAt(root, node.$ref) : refs.get(node.$ref));
    for (const keyword of ["allOf", "anyOf", "oneOf"]) {
      const branches = node[keyword];
      if (Array.isArray(branches)) for (const branch of branches) add(branch);
    }
  };
  for (const node of nodes) add(node);
  return out;
}

function isArraySchema(node: SchemaNode): boolean {
  const { type } = node;
  return type === "array" || (Array.isArray(type) && type.includes("array")) || "items" in node || "prefixItems" in node;
}

function patternMatches(pattern: string, key: string): boolean {
  for (const flags of ["u", ""]) {
    try { return new RegExp(pattern, flags).test(key); } catch { /* Try without Unicode mode. */ }
  }
  return false;
}

/**
 * Renders `pointer` (an instance path into `value`) by walking `schema` alongside it. An array index is kept only
 * where the instance is an array that an `array`/tuple schema describes; an object key is kept only where a schema
 * applying to that object declares it under `properties`. Every other segment — record and pattern keys, unexpected
 * properties, all-digit object keys — comes from the input and shows as `*`.
 */
function redactedPath(root: unknown, refs: Map<string, SchemaNode>, value: unknown, pointer: string): string {
  let nodes = applicable(root, refs, [root]);
  let instance = value;
  const out: string[] = [];
  for (const segment of pointer.split("/").slice(1)) {
    const key = unescapePointer(segment);
    const next: unknown[] = [];
    let declared = false;
    if (Array.isArray(instance) && /^(?:0|[1-9]\d*)$/.test(key)) {
      const index = Number(key);
      for (const node of nodes) {
        if (!isArraySchema(node)) continue;
        declared = true;
        const prefix = Array.isArray(node.prefixItems) ? node.prefixItems : Array.isArray(node.items) ? node.items : undefined;
        if (!prefix) next.push(node.items);
        else if (index < prefix.length) next.push(prefix[index]);
        else next.push(Array.isArray(node.prefixItems) ? node.items : node.additionalItems);
      }
    } else if (isSchemaNode(instance)) {
      for (const node of nodes) {
        if (isSchemaNode(node.properties) && Object.hasOwn(node.properties, key)) {
          declared = true;
          next.push(node.properties[key]);
          continue;
        }
        const patterns = isSchemaNode(node.patternProperties) ? Object.entries(node.patternProperties).filter(([pattern]) => patternMatches(pattern, key)) : [];
        if (patterns.length) next.push(...patterns.map(([, child]) => child));
        else next.push(node.additionalProperties);
      }
    }
    out.push(declared ? segment : "*");
    nodes = applicable(root, refs, next);
    instance = instance && typeof instance === "object" && Object.hasOwn(instance, key) ? (instance as Record<string, unknown>)[key] : undefined;
  }
  return "/" + out.join("/");
}

function instanceAt(value: unknown, pointer: string): unknown {
  let instance = value;
  for (const segment of pointer.split("/").slice(1)) {
    const key = unescapePointer(segment);
    instance = instance && typeof instance === "object" && Object.hasOwn(instance, key) ? (instance as Record<string, unknown>)[key] : undefined;
  }
  return instance;
}

const quoted = (values: unknown[]) => values.map((option) => JSON.stringify(option)).join(", ");
const isNumber = (value: unknown): value is number => typeof value === "number" && Number.isFinite(value);

/** What a schema expects of a string, for the property names it constrains. Never renders the input. */
function stringConstraints(node: unknown): string {
  if (!isSchemaNode(node)) return "";
  const parts: string[] = [];
  if (Array.isArray(node.enum)) parts.push(`one of ${quoted(node.enum)}`);
  if ("const" in node) parts.push(`equal to ${JSON.stringify(node.const)}`);
  if (typeof node.pattern === "string") parts.push(`matching pattern "${node.pattern}"`);
  if (typeof node.format === "string") parts.push(`in format "${node.format}"`);
  if (isNumber(node.minLength)) parts.push(`at least ${node.minLength} characters`);
  if (isNumber(node.maxLength)) parts.push(`at most ${node.maxLength} characters`);
  return parts.length ? ` (must be ${parts.join(", ")})` : "";
}

/**
 * The expectation that `keyword` failed, rendered only from trusted schema metadata — never from validator messages
 * or params, which can embed input keys (`propertyNames`, `additionalProperties`) or custom text (`~refine`).
 */
function expectation(keyword: string, node: SchemaNode | undefined, instance: unknown): string {
  const limit = (name: string, render: (value: number) => string, fallback: string) => isNumber(node?.[name]) ? render(node[name] as number) : fallback;
  const keys = (list: unknown) => Array.isArray(list) ? list.filter((name): name is string => typeof name === "string") : [];
  const present = (name: string) => isSchemaNode(instance) && Object.hasOwn(instance, name);
  switch (keyword) {
    case "additionalProperties": {
      const allowed = isSchemaNode(node?.properties) ? Object.keys(node.properties) : [];
      return `has unexpected properties${allowed.length ? ` (allowed: ${allowed.join(", ")})` : ""}`;
    }
    case "anyOf":
    case "oneOf": {
      const branches = node?.[keyword];
      if (Array.isArray(branches) && branches.length && branches.every((branch) => isSchemaNode(branch) && "const" in branch)) {
        return `must be one of ${quoted(branches.map((branch: SchemaNode) => branch.const))}`;
      }
      return keyword === "anyOf" ? "must match a schema in anyOf" : "must match exactly one schema in oneOf";
    }
    case "boolean": return "is not allowed";
    case "const": return node && "const" in node ? `must be ${JSON.stringify(node.const)}` : "must be equal to constant";
    case "contains": return "must contain at least 1 valid item";
    case "dependencies":
    case "dependentRequired": {
      const rules = node?.[keyword];
      for (const [name, required] of isSchemaNode(rules) ? Object.entries(rules) : []) {
        const missing = keys(required).filter((dependency) => !present(dependency));
        if (present(name) && missing.length) return `must have properties ${missing.join(", ")} when property ${name} is present`;
      }
      return "must have the properties its present properties depend on";
    }
    case "enum": return Array.isArray(node?.enum) ? `must be one of ${quoted(node.enum)}` : "must be equal to one of the allowed values";
    case "exclusiveMaximum": return limit(keyword, (value) => `must be < ${value}`, "is too large");
    case "exclusiveMinimum": return limit(keyword, (value) => `must be > ${value}`, "is too small");
    case "maximum": return limit(keyword, (value) => `must be ${node?.exclusiveMaximum === true ? "<" : "<="} ${value}`, "is too large");
    case "minimum": return limit(keyword, (value) => `must be ${node?.exclusiveMinimum === true ? ">" : ">="} ${value}`, "is too small");
    case "format": return typeof node?.format === "string" ? `must match format "${node.format}"` : "must match its format";
    case "if": return "must match its conditional schema";
    case "maxItems": return limit(keyword, (value) => `must not have more than ${value} items`, "has too many items");
    case "minItems": return limit(keyword, (value) => `must not have fewer than ${value} items`, "has too few items");
    case "maxLength": return limit(keyword, (value) => `must not have more than ${value} characters`, "is too long");
    case "minLength": return limit(keyword, (value) => `must not have fewer than ${value} characters`, "is too short");
    case "maxProperties": return limit(keyword, (value) => `must not have more than ${value} properties`, "has too many properties");
    case "minProperties": return limit(keyword, (value) => `must not have fewer than ${value} properties`, "has too few properties");
    case "multipleOf": return limit(keyword, (value) => `must be multiple of ${value}`, "must be a multiple of its step");
    case "not": return "must not be valid";
    case "pattern": return typeof node?.pattern === "string" ? `must match pattern "${node.pattern}"` : "must match its pattern";
    case "propertyNames": return `has invalid property names${stringConstraints(node?.propertyNames)}`;
    case "required": {
      const required = keys(node?.required);
      const missing = required.filter((name) => !present(name));
      return `must have required properties ${(missing.length ? missing : required).join(", ")}`;
    }
    case "type": {
      const { type } = node ?? {};
      if (typeof type === "string") return `must be ${type}`;
      const types = keys(type);
      return types.length ? `must be either ${types.join(" or ")}` : "has the wrong type";
    }
    case "unevaluatedItems": return "must not have unevaluated items";
    case "unevaluatedProperties": return "must not have unevaluated properties";
    case "uniqueItems": return "must not have duplicate items";
    default: return "is invalid";
  }
}

/**
 * Explains why `value` fails `schema` as field paths and schema expectations, e.g.
 * `/action must be one of "list", "get"`. Never echoes input: the schema is walked alongside each path, so only
 * declared property names and array indices are shown — record keys, pattern keys, and unexpected properties
 * (all-digit keys included) are `*` — and every expectation is rendered from the schema, never from validator
 * messages. The first {@link MAX_ARGUMENT_ISSUES} issues are listed. Kept in lockstep with the core registry's
 * describeInvalidArguments(), which plugins cannot import.
 */
export function describeInvalidArguments(schema: unknown, value: unknown): string {
  const refs = refTargets(schema);
  const errors = [...Errors(schema as Parameters<typeof Errors>[0], value)];
  // A union reports once; the failures of each of its branches are noise.
  const unions = errors.flatMap(({ keyword, schemaPath }) => keyword === "anyOf" || keyword === "oneOf" ? [`${schemaPath}/${keyword}/`] : []);
  const issues = new Set<string>();
  for (const { keyword, schemaPath, instancePath } of errors) {
    if (unions.some((prefix) => schemaPath.startsWith(prefix))) continue;
    if (keyword === "boolean" && schemaPath.endsWith("/additionalProperties")) continue; // Reported by its object.
    if (withinPropertyNames(schema, schemaPath)) continue; // Reported by its object, without the offending key.
    const expected = expectation(keyword, schemaAt(schema, schemaPath), instanceAt(value, instancePath));
    issues.add(`${redactedPath(schema, refs, value, instancePath)} ${expected}`);
  }
  const listed = [...issues];
  return listed.slice(0, MAX_ARGUMENT_ISSUES).join("; ") +
    (listed.length > MAX_ARGUMENT_ISSUES ? `; and ${listed.length - MAX_ARGUMENT_ISSUES} more` : "");
}

export interface McpBridge {
  url: string;
  token: string;
  writeClaudeMcpConfigFile(): Promise<string>;
  seal(): void;
  close(): Promise<void>;
}

type TurnTools =
  | { phase: "accepting"; calls: Set<Promise<void>> }
  | { phase: "draining"; calls: Set<Promise<void>>; done: Promise<void> }
  | { phase: "closed" };

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

const versions = ["2025-11-25", "2025-06-18", "2025-03-26"];

export async function startMcpBridge(registry: Map<string, OodaToolDescriptor>,
  { runId, signal: parentSignal }: { runId: string; signal?: AbortSignal },
  execute: OodaHostContext["executeTool"],
): Promise<McpBridge> {
  const token = randomBytes(32).toString("base64url");
  const authorization = `Bearer ${token}`;
  const abort = new AbortController();
  let tools: TurnTools = { phase: "accepting", calls: new Set() };

  function seal(): void {
    if (tools.phase !== "accepting") return;
    const { calls } = tools;
    tools = { phase: "draining", calls, done: Promise.allSettled(calls).then(() => undefined) };
    abort.abort(parentSignal?.reason);
  }

  async function handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const send = (status: number, body?: unknown): void => {
      if (res.destroyed) return;
      res.statusCode = status;
      if (body !== undefined) res.setHeader("content-type", "application/json");
      res.end(body === undefined ? undefined : JSON.stringify(body));
    };
    if (req.headers.authorization !== authorization) {
      res.setHeader("www-authenticate", "Bearer");
      send(401);
      return;
    }
    if (req.url !== "/mcp") return send(404);
    if (req.headers.origin && req.headers.origin !== new URL(url).origin) return send(403);
    if (req.method !== "POST") {
      res.setHeader("allow", "POST");
      return send(405);
    }
    if (req.headers["mcp-protocol-version"] && !versions.some((v) => v === req.headers["mcp-protocol-version"])) {
      return send(400);
    }
    let message: unknown;
    let id: string | number | null = null;
    const result = (value: unknown) => send(200, { jsonrpc: "2.0", id, result: value });
    const error = (code: number, message: string) => send(200, { jsonrpc: "2.0", id, error: { code, message } });
    req.setEncoding("utf8");
    let body = "";
    for await (const chunk of req) body += chunk;
    try {
      message = JSON.parse(body);
    } catch {
      return error(-32700, "Parse error");
    }
    if (!isObject(message) || message.jsonrpc !== "2.0" || typeof message.method !== "string") {
      return error(-32600, "Invalid Request");
    }
    if (message.id === undefined) return send(202);
    if (typeof message.id !== "string" && typeof message.id !== "number") return error(-32600, "Invalid request ID");
    id = message.id;
    const params = isObject(message.params) ? message.params : {};
    switch (message.method) {
      case "initialize":
        return result({
          protocolVersion: versions.find((v) => v === params.protocolVersion) ?? versions[0],
          capabilities: { tools: {} },
          serverInfo: { name: HARNESS_MCP_NAME, version: "0.1.0" },
        });
      case "ping":
        return result({});
      case "tools/list":
        return result({ tools: [...registry].map(([name, tool]) => ({
          name, description: tool.description, inputSchema: tool.parameters,
        })) });
      case "tools/call": {
        if (tools.phase !== "accepting") return error(-32000, "Turn is no longer accepting tool calls");
        const args = params.arguments ?? {};
        const tool = typeof params.name === "string" ? registry.get(params.name) : undefined;
        if (!tool) return error(-32602, "Unknown tool");
        if (!isObject(args)) return error(-32602, "Invalid tool arguments: / must be object");
        // The listed tools are a turn-start snapshot, and the run's grant can narrow mid-turn. Schema
        // diagnostics disclose the tool's schema, so the bridge never produces them from the snapshot:
        // an invalid call goes to the host, which authorizes the run first (live policy, deny list, job
        // scope) and only then validates; its refusal or redacted diagnostics become the RPC error.
        const invalid = !Check(tool.parameters, args);
        const { calls } = tools;
        const call = Promise.resolve().then(async () => {
          try {
            abort.signal.throwIfAborted();
            // MCP does not carry the provider's tool-use ID; the RPC ID identifies this bridge call.
            const { content, isError } = await execute(tool.name, args, { runId, toolCallId: String(id), signal: abort.signal });
            if (invalid && isError) {
              const text = content.flatMap((part) => part.type === "text" ? [part.text] : []).join("\n");
              return error(-32602, text || "Invalid tool arguments");
            }
            result({ content, isError: isError ?? false });
          } catch {
            send(500);
          }
        });
        calls.add(call);
        try { await call; } finally { calls.delete(call); }
        break;
      }
      default:
        return error(-32601, "Method not found");
    }
  }

  const server = createServer((req, res) => {
    void handle(req, res).catch(() => {
      if (!res.destroyed && !res.headersSent) res.writeHead(500).end();
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.off("error", reject);
      resolve();
    });
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("MCP bridge did not bind a TCP port");
  const url = `http://127.0.0.1:${address.port}/mcp`;
  if (parentSignal?.aborted) seal();
  else parentSignal?.addEventListener("abort", seal, { once: true });
  let configFile: Promise<string> | undefined;
  let configDir: string | undefined;
  let configPath: string | undefined;
  let closing: Promise<void> | undefined;

  return {
    url,
    token,
    async writeClaudeMcpConfigFile() {
      if (tools.phase !== "accepting") throw new Error("MCP bridge is closed");
      return configFile ??= (async () => {
        configDir = await mkdtemp(join(tmpdir(), "ooda-mcp-"));
        configPath = join(configDir, "config.json");
        await writeFile(configPath, JSON.stringify({
          mcpServers: { [HARNESS_MCP_NAME]: { type: "http", url, headers: { Authorization: authorization } } },
        }), { mode: 0o600, flag: "wx" });
        return configPath;
      })();
    },
    seal,
    close() {
      seal();
      return closing ??= (async () => {
        if (tools.phase === "draining") await tools.done;
        tools = { phase: "closed" };
        parentSignal?.removeEventListener("abort", seal);
        const closed = new Promise<void>((resolve, reject) => server.close((err) => err ? reject(err) : resolve()));
        server.closeAllConnections();
        try {
          await closed;
        } finally {
          await configFile?.catch(() => undefined);
          if (configPath) await unlink(configPath).catch((err: NodeJS.ErrnoException) => {
            if (err.code !== "ENOENT") throw err;
          });
          if (configDir) await rmdir(configDir);
        }
      })();
    },
  };
}
