import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport, StreamableHTTPError } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import type { RequestOptions } from "@modelcontextprotocol/sdk/shared/protocol.js";
import { ErrorCode, CallToolResultSchema, ListToolsResultSchema, McpError, ToolListChangedNotificationSchema } from "@modelcontextprotocol/sdk/types.js";
import { AjvJsonSchemaValidator } from "@modelcontextprotocol/sdk/validation/ajv";
import Ajv from "ajv";
import addFormats from "ajv-formats";
import { defineOodaPlugin, errorMessage, isRecord, MAX_TIMER_MS, raceAbort, withTimeoutSignal } from "@unblocklabs/ooda-sdk";
import type { JsonSchemaObject, OodaPluginApi, OodaTool, ToolContentItem, ToolExecutionResult } from "@unblocklabs/ooda-sdk";

const DEFAULT_STARTUP_TIMEOUT_MS = 15_000;
const DEFAULT_CALL_TIMEOUT_MS = 300_000;
const DEFAULT_MAX_TOTAL_TIMEOUT_MS = 0;
const DEFAULT_RESET_TIMEOUT_ON_PROGRESS = true;

const UNKNOWN_RESPONSE_PREFIX = "Received a response for an unknown message ID:";
const UNKNOWN_PROGRESS_PREFIX = "Received a progress notification for an unknown token:";
const UNKNOWN_MESSAGE_PREFIX = "Unknown message type:";
const MAX_ERROR_MESSAGE_BYTES = 1024;
const ERROR_PREVIEW_CHARS = 256;
const PREFIX_SCAN_CHARS = 512;
const BASE64_RUN_RE = /(?:data:[^;\s]+;base64,)?[A-Za-z0-9+/]{128,}={0,2}/g;
const JSON_ID_RE = /"id"\s*:\s*(-?\d+|"(?:[^"\\]|\\.){0,128}"|null)/;
const JSON_PROGRESS_TOKEN_RE = /"progressToken"\s*:\s*(-?\d+|"(?:[^"\\]|\\.){0,128}"|null)/;
const JSON_METHOD_RE = /"method"\s*:\s*"((?:[^"\\]|\\.){0,64})"/;
const JSON_ERROR_KEY_RE = /"error"\s*:/;
const JSON_RESULT_KEY_RE = /"result"\s*:/;
const JSON_ERROR_CODE_RE = /"error"\s*:\s*\{[^{}]{0,256}"code"\s*:\s*(-?\d+)/;

function configObject(value: unknown): Record<string, unknown> {
  if (isRecord(value)) return Object.fromEntries(Object.entries(value));
  throw new Error("Expected an MCP configuration object");
}

function stringMap(value: unknown): Record<string, string> | undefined {
  if (value === undefined) return undefined;
  return Object.fromEntries(Object.entries(configObject(value)).map(([key, entry]) => {
    if (typeof entry !== "string") throw new Error("MCP environment and headers must contain strings");
    return [key, entry];
  }));
}

interface ToolFilter {
  include?: string[];
  exclude?: string[];
}

function stringArray(value: unknown, field: string): string[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || !value.every((entry): entry is string => typeof entry === "string")) {
    throw new Error(`MCP ${field} must contain strings`);
  }
  return value;
}

function parseToolFilter(value: unknown): ToolFilter {
  if (value === undefined) return {};
  const { include, exclude } = configObject(value);
  return {
    include: stringArray(include, "toolFilter.include"),
    exclude: stringArray(exclude, "toolFilter.exclude"),
  };
}

function parseTimeoutMs(value: unknown, fallback: number, field: string): number {
  const resolved = value === undefined ? fallback : value;
  if (typeof resolved !== "number" || !Number.isInteger(resolved) || resolved < 0 || resolved > MAX_TIMER_MS) {
    throw new Error(`MCP ${field} must be a non-negative integer within the Node timer range`);
  }
  return resolved;
}

function parseBoolean(value: unknown, fallback: boolean, field: string): boolean {
  const resolved = value === undefined ? fallback : value;
  if (typeof resolved !== "boolean") {
    throw new Error(`MCP ${field} must be a boolean`);
  }
  return resolved;
}

/**
 * MCP SDK treats `timeout: 0` as immediate expiration and `undefined` as 60s.
 * Map `0` (unlimited) to Node's maximum signed 32-bit timer duration.
 */
function sdkTimeoutMs(timeoutMs: number): number {
  return timeoutMs === 0 ? MAX_TIMER_MS : timeoutMs;
}

function safeIdentifier(value: unknown): string | number | null | undefined {
  if (value === null || typeof value === "number") return value;
  if (typeof value === "string") return value.length <= 64 ? value : `${value.slice(0, 64)}...`;
  return undefined;
}

function parseBoundedJsonScalar(rawToken: string): string | number | null | undefined {
  if (rawToken === "null") return null;
  if (/^-?\d+$/.test(rawToken)) {
    const num = Number(rawToken);
    return Number.isSafeInteger(num) ? num : safeIdentifier(rawToken);
  }
  if (rawToken.startsWith("\"") && rawToken.endsWith("\"")) {
    if (!rawToken.includes("\\")) return safeIdentifier(rawToken.slice(1, -1));
    try {
      return safeIdentifier(JSON.parse(rawToken));
    } catch {
      return undefined;
    }
  }
  return undefined;
}

function scanBounded<T>(raw: string, scan: (slice: string) => T | null | undefined): T | undefined {
  const head = scan(raw.slice(0, PREFIX_SCAN_CHARS));
  if (head !== null && head !== undefined) return head;
  if (raw.length > PREFIX_SCAN_CHARS) {
    return scan(raw.slice(-PREFIX_SCAN_CHARS)) ?? undefined;
  }
  return undefined;
}

function matchBounded(raw: string, pattern: RegExp): RegExpMatchArray | null {
  return scanBounded(raw, slice => slice.match(pattern)) ?? null;
}

function extractBoundedJsonId(raw: string): string | number | null | undefined {
  const match = matchBounded(raw, JSON_ID_RE);
  return match ? parseBoundedJsonScalar(match[1]) : undefined;
}

function detectBoundedResponseKind(raw: string): "error" | "result" | "unknown" {
  return scanBounded(raw, (slice): "error" | "result" | undefined => {
    const errIdx = slice.search(JSON_ERROR_KEY_RE);
    const resIdx = slice.search(JSON_RESULT_KEY_RE);
    if (errIdx >= 0 && (resIdx < 0 || errIdx < resIdx)) return "error";
    if (resIdx >= 0) return "result";
    return undefined;
  }) ?? "unknown";
}

function formatClientError(namespace: string, error: unknown): { message: string; meta?: Record<string, unknown> } {
  const server = namespace || "unnamed";
  const prefix = `[mcp:${server}]`;
  const errorClass = error instanceof Error ? (error.name || error.constructor.name || "Error") : typeof error;
  const rawMessage = errorMessage(error);
  const baseMeta = { server, errorClass };
  const stripPrefix = (lead: string) => {
    if (!rawMessage.startsWith(lead)) return undefined;
    const rawPayload = rawMessage.slice(lead.length).trim();
    return { rawPayload, bytes: Buffer.byteLength(rawPayload, "utf8") };
  };

  const unknownResponse = stripPrefix(UNKNOWN_RESPONSE_PREFIX);
  if (unknownResponse) {
    const { rawPayload, bytes: responseBytes } = unknownResponse;
    const messageId = extractBoundedJsonId(rawPayload);
    const responseKind = detectBoundedResponseKind(rawPayload);
    const errorCodeMatch = responseKind === "error" ? matchBounded(rawPayload, JSON_ERROR_CODE_RE) : null;
    const errorCode = errorCodeMatch ? Number(errorCodeMatch[1]) : undefined;
    const idLabel = messageId === undefined ? "unknown" : String(messageId);
    return {
      message: `${prefix} Late response for unknown message ID (id=${idLabel}, kind=${responseKind}, bytes=${responseBytes}, error=${errorClass})`,
      meta: {
        ...baseMeta,
        messageId: messageId ?? null,
        responseKind,
        responseBytes,
        ...(errorCode !== undefined && Number.isFinite(errorCode) ? { errorCode } : {}),
      },
    };
  }

  const unknownProgress = stripPrefix(UNKNOWN_PROGRESS_PREFIX);
  if (unknownProgress) {
    const { rawPayload, bytes: payloadBytes } = unknownProgress;
    const tokenMatch = matchBounded(rawPayload, JSON_PROGRESS_TOKEN_RE);
    const progressToken = tokenMatch ? parseBoundedJsonScalar(tokenMatch[1]) : undefined;
    const tokenLabel = progressToken === undefined ? "unknown" : String(progressToken);
    return {
      message: `${prefix} Progress notification for unknown token (token=${tokenLabel}, bytes=${payloadBytes}, error=${errorClass})`,
      meta: { ...baseMeta, progressToken: progressToken ?? null, payloadBytes },
    };
  }

  const unknownMessage = stripPrefix(UNKNOWN_MESSAGE_PREFIX);
  if (unknownMessage) {
    const { rawPayload, bytes: payloadBytes } = unknownMessage;
    const messageId = extractBoundedJsonId(rawPayload);
    const methodMatch = matchBounded(rawPayload, JSON_METHOD_RE);
    const method = methodMatch && methodMatch[1].length <= 64 ? methodMatch[1] : undefined;
    return {
      message: `${prefix} Unknown MCP message (bytes=${payloadBytes}, error=${errorClass}${method ? `, method=${method}` : ""}${messageId !== undefined ? `, id=${String(messageId)}` : ""})`,
      meta: {
        ...baseMeta,
        payloadBytes,
        ...(method ? { method } : {}),
        ...(messageId !== undefined ? { messageId } : {}),
      },
    };
  }

  const totalBytes = Buffer.byteLength(rawMessage, "utf8");
  const redacted = rawMessage.replace(BASE64_RUN_RE, match => `[base64 omitted: ${Buffer.byteLength(match, "utf8")} bytes]`);
  const redactedBytes = Buffer.byteLength(redacted, "utf8");
  if (redactedBytes > MAX_ERROR_MESSAGE_BYTES) {
    const preview = redacted.slice(0, ERROR_PREVIEW_CHARS).replace(/\s+/g, " ").trim();
    return {
      message: `${prefix} ${preview}... [truncated, ${totalBytes} bytes, error=${errorClass}]`,
      meta: { ...baseMeta, messageBytes: totalBytes, truncated: true },
    };
  }
  if (redacted !== rawMessage) {
    return {
      message: `${prefix} ${redacted}`,
      meta: { ...baseMeta, messageBytes: totalBytes, redacted: true },
    };
  }
  return { message: `${prefix} ${rawMessage}` };
}

function createToolSchemaValidator(): AjvJsonSchemaValidator {
  const AjvCtor = ((Ajv as unknown as { default?: typeof Ajv.default }).default ?? (Ajv as unknown as typeof Ajv.default));
  const applyFormats = ((addFormats as unknown as { default?: typeof addFormats.default }).default ?? (addFormats as unknown as typeof addFormats.default));
  const ajv = new AjvCtor({
    strict: false,
    validateFormats: true,
    validateSchema: false,
    allErrors: true,
    logger: {
      log() {},
      warn(...args: unknown[]) {
        if (typeof args[0] === "string" && /^unknown format ".*" ignored in schema\b/.test(args[0])) return;
        console.warn(...args);
      },
      error(...args: unknown[]) {
        console.error(...args);
      },
    },
  });
  applyFormats(ajv);
  ajv.addFormat("path", true);
  return new AjvJsonSchemaValidator(ajv);
}

type SchemaValidator = NonNullable<NonNullable<ConstructorParameters<typeof Client>[1]>["jsonSchemaValidator"]>;

function createLazyToolSchemaValidator(): SchemaValidator {
  let validator: AjvJsonSchemaValidator | undefined;
  return {
    getValidator(schema) {
      return (validator ??= createToolSchemaValidator()).getValidator(schema);
    },
  };
}

type OutputValidator = (input: unknown) => { valid: boolean; data?: unknown; errorMessage?: string };

function compileCatalogOutputValidators(catalog: ReadonlyMap<string, RemoteTool>): ReadonlyMap<string, OutputValidator> {
  const validators = new Map<string, OutputValidator>();
  let schemaValidator: AjvJsonSchemaValidator | undefined;
  for (const tool of catalog.values()) {
    if (!tool.outputSchema) continue;
    schemaValidator ??= createToolSchemaValidator();
    validators.set(tool.name, schemaValidator.getValidator(tool.outputSchema));
  }
  return validators;
}

function validateToolOutput(
  toolName: string,
  result: RemoteResult,
  validator: OutputValidator | undefined,
): void {
  if (!validator) return;
  if (!result.structuredContent && !result.isError) {
    throw new McpError(
      ErrorCode.InvalidRequest,
      `Tool ${toolName} has an output schema but did not return structured content`,
    );
  }
  if (result.structuredContent) {
    let validationResult: { valid: boolean; errorMessage?: string };
    try {
      validationResult = validator(result.structuredContent);
    } catch (error) {
      if (error instanceof McpError) throw error;
      throw new McpError(
        ErrorCode.InvalidParams,
        `Failed to validate structured content: ${errorMessage(error)}`,
      );
    }
    if (!validationResult.valid) {
      throw new McpError(
        ErrorCode.InvalidParams,
        `Structured content does not match the tool's output schema: ${validationResult.errorMessage}`,
      );
    }
  }
}

interface ProtocolRequestInternals {
  _requestMessageId?: number;
  _responseHandlers?: Map<number, unknown>;
  _progressHandlers?: Map<number, unknown>;
  _cleanupTimeout?: (messageId: number) => void;
}

/**
 * Wraps `client.request()` so that if `transport.send()` rejects (where MCP SDK
 * only clears the timeout and leaves `_responseHandlers` / `_progressHandlers`
 * entries behind), those entries are removed immediately without leaking callbacks.
 */
async function sendClientRequest<T>(
  client: Client,
  request: Parameters<Client["request"]>[0],
  resultSchema: Parameters<Client["request"]>[1],
  options: RequestOptions,
): Promise<T> {
  const internal = client as unknown as ProtocolRequestInternals;
  const beforeId = typeof internal._requestMessageId === "number" ? internal._requestMessageId : undefined;
  const pending = client.request(request, resultSchema, options) as Promise<T>;
  const assignedId =
    beforeId !== undefined
    && typeof internal._requestMessageId === "number"
    && internal._requestMessageId === beforeId + 1
      ? beforeId
      : undefined;
  try {
    return await pending;
  } catch (error) {
    if (assignedId !== undefined) {
      internal._responseHandlers?.delete(assignedId);
      internal._progressHandlers?.delete(assignedId);
      internal._cleanupTimeout?.(assignedId);
    }
    throw error;
  }
}

/**
 * Isolates each MCP SDK request with its own AbortController so completing a request
 * detaches from long-lived parent signals (avoiding SDK abort listener leaks and stale
 * `notifications/cancelled` emissions) while also enforcing hard `maxTotalTimeoutMs`.
 */
function withRequestSignal<T>(parentSignal: AbortSignal | undefined, maxTotalTimeoutMs: number, run: (signal: AbortSignal) => Promise<T>): Promise<T> {
  return withTimeoutSignal(
    maxTotalTimeoutMs, parentSignal,
    () => new McpError(ErrorCode.RequestTimeout, "Maximum total timeout exceeded", { maxTotalTimeout: maxTotalTimeoutMs }),
    run,
  );
}

class StdioTransport extends StdioClientTransport {
  private closing?: Promise<void>;

  override close(): Promise<void> {
    return this.closing ??= super.close();
  }
}

function transportFor(server: Record<string, unknown>) {
  const { command, args, url, transport = typeof command === "string" && command.trim() ? "stdio" : "http" } = server;
  if (transport === "stdio") {
    if (typeof command !== "string" || !command) throw new Error("stdio transport requires a command");
    return new StdioTransport({ command, args: stringArray(args, "command args"), env: stringMap(server.env) });
  }
  if (transport !== "http" || typeof url !== "string") throw new Error("http transport requires a URL");
  return new StreamableHTTPClientTransport(new URL(url), { requestInit: { headers: stringMap(server.headers) } });
}

type RemoteTool = Awaited<ReturnType<Client["listTools"]>>["tools"][number];
type RemoteResult = Awaited<ReturnType<Client["callTool"]>>;
interface ReadyConnection {
  connection: Connection;
  revision: number;
  generation: number;
  catalog: ReadonlyMap<string, RemoteTool>;
  outputValidators: ReadonlyMap<string, OutputValidator>;
}

interface CallPolicy {
  callTimeoutMs: number;
  maxTotalTimeoutMs: number;
  resetTimeoutOnProgress: boolean;
}

interface ServerTimings {
  startupTimeoutMs: number;
  callPolicy: CallPolicy;
}

const DEFAULT_SERVER_TIMINGS: ServerTimings = {
  startupTimeoutMs: DEFAULT_STARTUP_TIMEOUT_MS,
  callPolicy: {
    callTimeoutMs: DEFAULT_CALL_TIMEOUT_MS,
    maxTotalTimeoutMs: DEFAULT_MAX_TOTAL_TIMEOUT_MS,
    resetTimeoutOnProgress: DEFAULT_RESET_TIMEOUT_ON_PROGRESS,
  },
};

function parseServerTimings(raw: Record<string, unknown>, defaults: ServerTimings): ServerTimings {
  return {
    startupTimeoutMs: parseTimeoutMs(raw.startupTimeoutMs, defaults.startupTimeoutMs, "startupTimeoutMs"),
    callPolicy: {
      callTimeoutMs: parseTimeoutMs(raw.callTimeoutMs, defaults.callPolicy.callTimeoutMs, "callTimeoutMs"),
      maxTotalTimeoutMs: parseTimeoutMs(raw.maxTotalTimeoutMs, defaults.callPolicy.maxTotalTimeoutMs, "maxTotalTimeoutMs"),
      resetTimeoutOnProgress: parseBoolean(
        raw.resetTimeoutOnProgress,
        defaults.callPolicy.resetTimeoutOnProgress,
        "resetTimeoutOnProgress",
      ),
    },
  };
}

interface Connection {
  client: Client;
  transport: ReturnType<typeof transportFor>;
  filter: ToolFilter;
  startupTimeoutMs: number;
  callPolicy: CallPolicy;
  initialized: boolean;
  revision: number;
  catalogRevision?: number;
  ready?: Promise<ReadyConnection>;
  closing?: Promise<void>;
}

type Service =
  | { kind: "idle" }
  | { kind: "starting"; ready: Promise<void> }
  | { kind: "running" }
  | { kind: "stopping"; drain: Promise<void> }
  | { kind: "stopped" };

function convertResult(response: RemoteResult): ToolExecutionResult {
  if (!Array.isArray(response.content)) {
    return { content: [{ type: "text", text: JSON.stringify(response.toolResult) ?? "null" }] };
  }
  const content: ToolContentItem[] = response.content.map((item): ToolContentItem => {
    switch (item.type) {
      case "text": return { type: "text", text: item.text };
      case "image": return { type: "image", data: item.data, mimeType: item.mimeType };
      case "resource": return { type: "text", text: "text" in item.resource ? item.resource.text : item.resource.uri };
      case "resource_link": return { type: "text", text: item.uri };
      default: return { type: "text", text: `Unsupported MCP content: ${item.type}` };
    }
  });
  const structuredContent = response.structuredContent;
  // The SDK's return type also allows a legacy result with unknown extension fields.
  if (isRecord(structuredContent)) {
    if (!content.length) content.push({ type: "text", text: JSON.stringify(structuredContent) });
    return { content, isError: response.isError === true, structuredContent };
  }
  return { content, isError: response.isError === true };
}

function wireName(namespace: string, remote: string): string {
  const safe = (part: string) => part.replace(/[^A-Za-z0-9_-]/g, "_");
  const tool = safe(remote) || "_";
  const prefix = safe(namespace).slice(0, Math.max(31, 62 - tool.length));
  return prefix ? `${prefix}__${tool.slice(0, 62 - prefix.length)}` : tool.slice(0, 64);
}

function wrapTool(ready: () => Promise<ReadyConnection>, generation: number, name: string, remote: RemoteTool): OodaTool {
  return {
    name,
    label: remote.title || name,
    description: remote.description || `Call the ${name} MCP tool.`,
    // The MCP SDK already parsed this JSON object; its properties are typed as
    // opaque objects. Keep the wire schema intact instead of reconstructing it.
    parameters: remote.inputSchema as JsonSchemaObject,
    ...(remote.outputSchema && { outputSchema: remote.outputSchema as JsonSchemaObject }),
    async execute(params, ctx) {
      ctx.signal?.throwIfAborted();
      for (;;) {
        const snapshot = await raceAbort(ready(), ctx.signal, () => ctx.signal?.reason);
        ctx.signal?.throwIfAborted();
        const { connection, revision } = snapshot;
        // Awaiting even a cached catalog lets list_changed run. Verify and dispatch without yielding again.
        if (connection.closing || connection.catalogRevision !== revision || connection.revision !== revision) continue;
        if (snapshot.generation !== generation) {
          // The daemon has already published this descriptor; don't dispatch against a different contract.
          const current = snapshot.catalog.get(remote.name);
          if (!current || !isDeepStrictEqual(current.inputSchema, remote.inputSchema)
            || !isDeepStrictEqual(current.outputSchema, remote.outputSchema)) {
            throw new Error(`MCP tool ${name} changed or is unavailable`);
          }
        }
        const dispatchedTool = snapshot.catalog.get(remote.name) ?? remote;
        if (dispatchedTool.execution?.taskSupport === "required") {
          throw new McpError(
            ErrorCode.InvalidRequest,
            `Tool "${remote.name}" requires task-based execution. Use client.experimental.tasks.callToolStream() instead.`,
          );
        }
        // Pin this catalog snapshot's compiled validator before awaiting the RPC so a
        // mid-flight tools/list_changed refresh cannot swap or delete it under us.
        const outputValidator = snapshot.outputValidators.get(remote.name);
        const { callTimeoutMs, maxTotalTimeoutMs, resetTimeoutOnProgress } = connection.callPolicy;
        const result = await withRequestSignal(ctx.signal, maxTotalTimeoutMs, requestSignal => {
          const requestOptions: RequestOptions = {
            timeout: sdkTimeoutMs(callTimeoutMs),
            signal: requestSignal,
            resetTimeoutOnProgress,
            // MCP SDK only attaches `_meta.progressToken` when `onprogress` is also provided.
            ...(resetTimeoutOnProgress ? { onprogress: () => {} } : {}),
            ...(maxTotalTimeoutMs > 0 ? { maxTotalTimeout: maxTotalTimeoutMs } : {}),
          };
          return sendClientRequest<RemoteResult>(
            connection.client,
            { method: "tools/call", params: { name: remote.name, arguments: params } },
            CallToolResultSchema,
            requestOptions,
          );
        });
        validateToolOutput(remote.name, result, outputValidator);
        return convertResult(result);
      }
    },
  };
}

class McpManager {
  private readonly api: OodaPluginApi;
  private readonly servers: Record<string, unknown>;
  private readonly timings: ServerTimings;
  private readonly connections = new Map<string, Connection>();
  private generation = 0;
  private readonly closing = new Set<Promise<void>>();
  private readonly shutdown = new AbortController();
  private service: Service = { kind: "idle" };

  constructor(api: OodaPluginApi) {
    this.api = api;
    const cfg = api.host.pluginConfig;
    this.servers = configObject(cfg.servers ?? {});
    this.timings = parseServerTimings(cfg, DEFAULT_SERVER_TIMINGS);
  }

  start(): Promise<void> {
    if (this.service.kind === "starting") return this.service.ready;
    if (this.service.kind !== "idle") return Promise.resolve();
    const ready = Promise.resolve().then(() => this.discoverAndRegister()).then(() => {
      if (this.service.kind === "starting") this.service = { kind: "running" };
    }, async (error: unknown) => {
      // If stop already owns the drain, it is waiting for this promise to settle.
      if (this.service.kind === "starting") await this.beginStop();
      throw error;
    });
    this.service = { kind: "starting", ready };
    return ready;
  }

  private async discoverAndRegister(): Promise<void> {
    const discovered = await Promise.all(Object.entries(this.servers).map(async ([namespace, input]) => {
      try {
        if (configObject(input).enabled === false) return [];
        const { generation, catalog } = await this.connect(namespace);
        return Array.from(catalog.values(), remote => ({
          namespace, generation, remote, base: wireName(namespace, remote.name), identity: JSON.stringify([namespace, remote.name]),
        }));
      } catch (err) { this.warn(namespace, err); return []; }
    }));
    if (this.shutdown.signal.aborted) return;
    const occupied = new Set(this.api.host.listTools().map(tool => tool.name));
    const counts = new Map<string, number>();
    const tools = discovered.flat();
    for (const { base } of tools) counts.set(base, (counts.get(base) ?? 0) + 1);
    // Reserve natural names before assigning aliases, independent of network, config or page order.
    const direct: typeof tools = [];
    const aliases: typeof tools = [];
    for (const tool of tools) {
      (counts.get(tool.base) === 1 && !occupied.has(tool.base) ? direct : aliases).push(tool);
    }
    const publish = (name: string, { namespace, generation, remote }: typeof tools[number]) => {
      occupied.add(name);
      try { this.api.registerTool(wrapTool(() => this.connect(namespace), generation, name, remote), { mcpServer: namespace }); }
      catch (error) { this.warn(namespace, error); }
    };
    for (const tool of direct) publish(tool.base, tool);
    aliases.sort((a, b) => a.identity < b.identity ? -1 : a.identity > b.identity ? 1 : 0);
    for (const tool of aliases) {
      for (let attempt = 0; ; attempt++) {
        const hash = createHash("sha256").update(tool.identity).update(`:${attempt}`).digest("hex").slice(0, 12);
        const name = `${tool.base.slice(0, 51)}_${hash}`;
        if (!occupied.has(name)) { publish(name, tool); break; }
      }
    }
  }

  private warn(namespace: string, error: unknown): void {
    if (!this.shutdown.signal.aborted) {
      this.api.host.logger.warn(`[mcp:${namespace || "unnamed"}] ${errorMessage(error)}`);
    }
  }

  private warnClientError(namespace: string, error: unknown): void {
    if (!this.shutdown.signal.aborted) {
      const formatted = formatClientError(namespace, error);
      if (formatted.meta) {
        this.api.host.logger.warn(formatted.message, formatted.meta);
      } else {
        this.api.host.logger.warn(formatted.message);
      }
    }
  }

  private close(namespace: string, connection: Connection): void {
    if (connection.closing) return;
    if (this.connections.get(namespace) === connection) this.connections.delete(namespace);
    const { client, transport } = connection;
    const closing = connection.closing = Promise.resolve().then(async () => {
      try {
        if (this.shutdown.signal.aborted && connection.initialized && transport instanceof StreamableHTTPClientTransport && transport.sessionId) {
          const deadline = AbortSignal.timeout(1_000);
          await raceAbort(transport.terminateSession(), deadline, () => deadline.reason);
        }
      } finally {
        try { await client.close(); }
        finally {
          // The SDK can already have started stdio close on a failed handshake.
          if (transport instanceof StdioTransport) await transport.close();
        }
      }
    }).catch((error: unknown) => {
      this.api.host.logger.warn(`[mcp:${namespace || "unnamed"}] shutdown failed`, { error: String(error) });
    });
    this.closing.add(closing);
    const forget = () => this.closing.delete(closing);
    void closing.then(forget, forget);
  }

  private async discover(
    client: Client,
    filter: ToolFilter,
    signal: AbortSignal,
    startupTimeoutMs: number,
  ): Promise<ReadonlyMap<string, RemoteTool>> {
    const tools = new Map<string, RemoteTool>();
    if (!client.getServerCapabilities()?.tools) return tools;
    const timeout = sdkTimeoutMs(startupTimeoutMs);
    const seen = new Set<string>();
    let cursor: string | undefined;
    do {
      // Request pages directly instead of `client.listTools()` so MCP SDK does not wipe
      // earlier pages' cached output validators on every page; metadata is synced atomically
      // once the full catalog is assembled in `open()`.
      const page = await withRequestSignal(signal, 0, requestSignal =>
        sendClientRequest<Awaited<ReturnType<Client["listTools"]>>>(
          client,
          { method: "tools/list", params: cursor !== undefined ? { cursor } : {} },
          ListToolsResultSchema,
          { timeout, signal: requestSignal },
        ),
      );
      signal.throwIfAborted();
      for (const tool of page.tools) {
        if (filter.include?.length && !filter.include.includes(tool.name)) continue;
        if (filter.exclude?.includes(tool.name)) continue;
        if (!tools.has(tool.name)) tools.set(tool.name, tool);
      }
      cursor = page.nextCursor;
      if (cursor !== undefined) {
        if (seen.has(cursor)) throw new Error("listTools returned a repeated pagination cursor");
        seen.add(cursor);
      }
    } while (cursor !== undefined);
    return tools;
  }

  private connect(namespace: string): Promise<ReadyConnection> {
    this.shutdown.signal.throwIfAborted();
    let connection = this.connections.get(namespace);
    if (!connection) {
      const client = new Client(
        { name: "ooda-harness", version: "0.1.0" },
        { jsonSchemaValidator: createLazyToolSchemaValidator() },
      );
      const server = configObject(this.servers[namespace]);
      const transport = transportFor(server);
      const created = {
        client,
        filter: parseToolFilter(server.toolFilter),
        transport,
        ...parseServerTimings(server, this.timings),
        initialized: false,
        revision: 0,
      } satisfies Connection;
      client.setNotificationHandler(ToolListChangedNotificationSchema, () => { created.revision++; });
      client.onerror = (error) => {
        this.warnClientError(namespace, error);
        if (created.initialized && transport instanceof StreamableHTTPClientTransport && transport.sessionId &&
            error instanceof StreamableHTTPError && error.code === 404 && this.connections.get(namespace) === created) {
          // Expiry can arrive over the standalone SSE stream or after caller cancellation.
          // Let the SDK deliver the transport error before closing its pending requests. Never replay them.
          queueMicrotask(() => this.close(namespace, created));
        }
      };
      client.onclose = () => {
        if (this.connections.get(namespace) === created) this.close(namespace, created);
      };
      this.connections.set(namespace, connection = created);
    }
    if (connection.catalogRevision !== undefined && connection.catalogRevision !== connection.revision) {
      connection.ready = undefined;
      connection.catalogRevision = undefined;
    }
    return connection.ready ??= this.open(namespace, connection);
  }

  private async open(namespace: string, connection: Connection): Promise<ReadyConnection> {
    const { client, transport, filter, startupTimeoutMs: timeout } = connection;
    try {
      return await withTimeoutSignal(timeout, this.shutdown.signal, () => new Error(`MCP startup timed out after ${timeout} ms`), async (signal) => {
        signal.throwIfAborted();
        // The transport startup and initialized notification are not covered by MCP request timeouts.
        return await raceAbort((async () => {
          if (!connection.initialized) {
            await withRequestSignal(signal, 0, requestSignal =>
              client.connect(transport, { timeout: sdkTimeoutMs(timeout), signal: requestSignal }),
            );
            connection.initialized = true;
          }
          for (;;) {
            signal.throwIfAborted();
            const revision = connection.revision;
            const catalog = await this.discover(client, filter, signal, timeout);
            signal.throwIfAborted();
            if (this.connections.get(namespace) !== connection) throw new Error("MCP connection closed during discovery");
            if (revision !== connection.revision) continue;
            const outputValidators = compileCatalogOutputValidators(catalog);
            connection.catalogRevision = revision;
            return { connection, revision, generation: ++this.generation, catalog, outputValidators };
          }
        })(), signal, () => signal.reason);
      });
    } catch (error) {
      this.close(namespace, connection);
      throw error;
    }
  }

  stop(): Promise<void> {
    if (this.service.kind === "stopping") return this.service.drain;
    if (this.service.kind === "stopped") return Promise.resolve();
    return this.beginStop(this.service.kind === "starting" ? this.service.ready : undefined);
  }

  private beginStop(starting?: Promise<void>): Promise<void> {
    const drain = Promise.resolve().then(() => this.shutdownClients(starting)).finally(() => {
      this.service = { kind: "stopped" };
    });
    this.service = { kind: "stopping", drain };
    this.shutdown.abort();
    return drain;
  }

  private async shutdownClients(starting?: Promise<void>): Promise<void> {
    try {
      await Promise.allSettled([
        ...(starting ? [starting] : []),
        ...Array.from(this.connections.values(), ({ ready }) => ready),
      ]);
    } finally {
      for (const [namespace, connection] of this.connections) this.close(namespace, connection);
      await Promise.allSettled(this.closing);
    }
  }
}

export default defineOodaPlugin({
  manifest: JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8")),
  register(api) {
    const manager = new McpManager(api);
    api.registerService({ id: "ooda-mcp", start: () => manager.start(), stop: () => manager.stop() });
  },
});
