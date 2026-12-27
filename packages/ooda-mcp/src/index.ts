import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import timers from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport, StreamableHTTPError } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import type { RequestOptions } from "@modelcontextprotocol/sdk/shared/protocol.js";
import {
  ErrorCode, CallToolResultSchema, ListResourcesResultSchema, ListResourceTemplatesResultSchema, ListToolsResultSchema,
  LoggingMessageNotificationSchema, McpError, ReadResourceResultSchema, ResourceUpdatedNotificationSchema, ToolListChangedNotificationSchema,
} from "@modelcontextprotocol/sdk/types.js";
import type { ListResourcesResult, ListResourceTemplatesResult, ReadResourceResult } from "@modelcontextprotocol/sdk/types.js";
import { AjvJsonSchemaValidator } from "@modelcontextprotocol/sdk/validation/ajv";
import Ajv from "ajv";
import addFormats from "ajv-formats";
import { defineOodaPlugin, errorMessage, isRecord, MAX_TIMER_MS, raceAbort, redactSecretText, withTimeoutSignal } from "@unblocklabs/ooda-sdk";
import type { JsonSchemaObject, OodaPluginApi, OodaService, OodaTool, SignalInput, ToolContentItem, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import { FileOAuthProvider, McpOAuthRequiredError, parseOAuthConfig, type McpOAuthConfig, type McpOAuthStatus } from "./oauth.ts";

export { McpOAuthRequiredError } from "./oauth.ts";

const DEFAULT_STARTUP_TIMEOUT_MS = 15_000;
const DEFAULT_CALL_TIMEOUT_MS = 300_000;
const DEFAULT_MAX_TOTAL_TIMEOUT_MS = 0;
const DEFAULT_RESET_TIMEOUT_ON_PROGRESS = true;
const DEFAULT_REDISCOVERY_BASE_SEC = 30;
const DEFAULT_REDISCOVERY_MAX_SEC = 600;

/** Backoff for servers that were down at daemon boot. baseSec 0 = off; maxSec 0 = uncapped. */
export interface RediscoveryConfig {
  baseSec: number;
  maxSec: number;
}

function parseSeconds(value: unknown, fallback: number, field: string): number {
  const resolved = value === undefined ? fallback : value;
  if (typeof resolved !== "number" || !Number.isFinite(resolved) || resolved < 0 || resolved * 1000 > Number.MAX_SAFE_INTEGER) {
    throw new Error(`MCP ${field} must be a non-negative representable duration in seconds`);
  }
  return resolved;
}

export function parseRediscoveryConfig(raw: Record<string, unknown>): RediscoveryConfig {
  return {
    baseSec: parseSeconds(raw.rediscoveryBaseSec, DEFAULT_REDISCOVERY_BASE_SEC, "rediscoveryBaseSec"),
    maxSec: parseSeconds(raw.rediscoveryMaxSec, DEFAULT_REDISCOVERY_MAX_SEC, "rediscoveryMaxSec"),
  };
}

/** Delay before rediscovery attempt `attempt` (1-based); null when rediscovery is off. */
export function rediscoveryDelayMs({ baseSec, maxSec }: RediscoveryConfig, attempt: number): number | null {
  if (baseSec === 0) return null;
  let ms = baseSec * 1000 * 2 ** Math.min(Math.max(attempt - 1, 0), 1023);
  if (maxSec > 0) ms = Math.min(ms, maxSec * 1000);
  return Math.min(ms, Number.MAX_SAFE_INTEGER);
}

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

/** Log prefix for a server namespace. */
function tag(namespace: string): string {
  return `[mcp:${namespace || "unnamed"}]`;
}

function isDisabled(server: unknown): boolean {
  return isRecord(server) && server.enabled === false;
}

/** Log-safe error text: tokens, client secrets, and Authorization headers are redacted. */
function safeErrorMessage(error: unknown): string {
  return redactSecretText(errorMessage(error));
}

function formatClientError(namespace: string, error: unknown): { message: string; meta?: Record<string, unknown> } {
  const server = namespace || "unnamed";
  const prefix = tag(namespace);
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
  const redacted = redactSecretText(rawMessage).replace(BASE64_RUN_RE, match => `[base64 omitted: ${Buffer.byteLength(match, "utf8")} bytes]`);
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

/** `streamable-http` (OpenClaw's name) is an alias for `http`. */
function transportKind(server: Record<string, unknown>): unknown {
  const { command, transport = typeof command === "string" && command.trim() ? "stdio" : "http" } = server;
  return transport === "streamable-http" ? "http" : transport;
}

const MAX_LEAD_CHARS = 240;

/** The first sentence of a server's instructions: headings, fences, angle brackets and later paragraphs are left out, capped for prompt hygiene. */
function leadSentence(instructions: string): string {
  const lines = instructions.split(/\r?\n/).map(line => line.trim());
  const skipped = (line: string) => !line || /^(?:#|```|~~~|[-=*_]{3,}$|<[^>]*>$)/.test(line);
  const listItem = /^(?:[-*+]|\d+[.)])\s+/;
  const start = lines.findIndex(line => !skipped(line));
  if (start < 0) return "";
  const end = lines.findIndex((line, i) => i > start && (skipped(line) || listItem.test(line)));
  const clean = (text: string) => text.replace(listItem, "").replace(/[<>]/g, "").replace(/\s+/g, " ").trim();
  const paragraph = clean(lines.slice(start, end < 0 ? undefined : end).join(" "));
  if (!paragraph) return "";
  const first = /^.*?(?<!\b(?:e\.g|i\.e|vs))[.!?](?=\s+[^a-z\s]|$)/.exec(paragraph)?.[0] ?? clean(lines[start]!);
  return first.length > MAX_LEAD_CHARS ? `${first.slice(0, MAX_LEAD_CHARS - 1).trimEnd()}…` : first;
}

const CAPABILITY_SAMPLE_TOOLS = 5;

function capabilitySummary(namespace: string, tools: readonly string[], instructions = ""): string {
  const lead = leadSentence(instructions);
  const count = `${tools.length} tool${tools.length === 1 ? "" : "s"}: \`${toolPrefix(namespace)}*\``;
  if (lead) return `${lead.replace(/[^.!?]$/, end => end === ":" ? "." : `${end}.`)} ${count}.`;
  return `${count} (${tools.length > CAPABILITY_SAMPLE_TOOLS ? "e.g. " : ""}${tools.slice(0, CAPABILITY_SAMPLE_TOOLS).join(", ")}).`;
}

/** Reload identity: transport aliases and `auth: "oauth"` (= an empty `oauth` object) compare by meaning; `capability` only affects the prompt. */
function serverFingerprint(server: unknown): unknown {
  if (!isRecord(server)) return server;
  const { auth, capability: _, ...rest } = server;
  return { ...rest, transport: transportKind(server), ...(auth === "oauth" ? { oauth: rest.oauth ?? {} } : auth !== undefined && { auth }) };
}

/** Resolved OAuth settings; `key` changes whenever the URL or any OAuth setting does. Transport errors win over config errors. */
function oauthSettings(namespace: string, server: Record<string, unknown>, stateDir: string | undefined):
  { key: string; url: string; config: McpOAuthConfig } | undefined {
  if (transportKind(server) === "stdio" && (server.auth !== undefined || server.oauth !== undefined)) {
    throw new Error("MCP auth/oauth is only supported on http or streamable-http servers");
  }
  const config = parseOAuthConfig(server, namespace, stateDir);
  if (!config || transportKind(server) !== "http" || typeof server.url !== "string") return undefined;
  return { key: JSON.stringify([server.url, config]), url: server.url, config };
}

function transportFor(server: Record<string, unknown>, authProvider?: FileOAuthProvider) {
  const { command, args, url } = server;
  const transport = transportKind(server);
  if (transport === "stdio") {
    if (typeof command !== "string" || !command) throw new Error("stdio transport requires a command");
    return new StdioTransport({ command, args: stringArray(args, "command args"), env: stringMap(server.env) });
  }
  if (transport !== "http" || typeof url !== "string") throw new Error("http transport requires a URL");
  const serverUrl = new URL(url);
  const headers = stringMap(server.headers);
  if (authProvider) {
    if (headers && Object.keys(headers).some((name) => name.toLowerCase() === "authorization")) {
      throw new Error("MCP headers cannot specify Authorization when OAuth is enabled");
    }
    const mcpFetch = (input: string | URL, init?: RequestInit): Promise<Response> => {
      if (!headers || !Object.keys(headers).length) return authProvider.fetch(input, init);
      const targetUrl = input instanceof URL ? input : new URL(input);
      if (targetUrl.origin !== serverUrl.origin) return authProvider.fetch(input, init);
      const merged = new Headers(init?.headers);
      for (const [k, v] of Object.entries(headers)) if (!merged.has(k)) merged.set(k, v);
      return authProvider.fetch(input, { ...init, headers: merged });
    };
    return new StreamableHTTPClientTransport(serverUrl, { authProvider, fetch: mcpFetch });
  }
  return new StreamableHTTPClientTransport(serverUrl, { requestInit: { headers } });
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

export const MCP_HEALTH_CAPABILITY = "mcp.health";
export interface McpHealth {
  degradedNamespaces(): Array<{ namespace: string; error: string; toolPrefix: string }>;
  /** Absent = removed/disabled, never evidence of recovery. */
  namespaceStatuses(): Array<{ namespace: string; toolPrefix: string; status: "pending" | "healthy" | "unreachable" | "registration_error"; error?: string }>;
}

type Catalog = Pick<ReadyConnection, "generation" | "catalog" | "connection">;

function matchesStructuredJson(text: string, structured: Record<string, unknown>, serialized: string): boolean {
  const trimmed = text.trim();
  if (trimmed === serialized) return true;
  if (!trimmed.startsWith("{") || !trimmed.endsWith("}")) return false;
  try {
    return isDeepStrictEqual(JSON.parse(trimmed), structured);
  } catch {
    return false;
  }
}

function convertResult(response: RemoteResult, hasOutputSchema = false): ToolExecutionResult {
  if (!Array.isArray(response.content)) {
    return { content: [{ type: "text", text: JSON.stringify(response.toolResult) ?? "null" }] };
  }
  const content: ToolContentItem[] = response.content.map((item): ToolContentItem => {
    switch (item.type) {
      case "text": return { type: "text", text: item.text };
      case "image": return { type: "image", data: item.data, mimeType: item.mimeType };
      case "resource": {
        if ("text" in item.resource) return { type: "text", text: item.resource.text };
        const mime = item.resource.mimeType ?? "application/octet-stream";
        const bytes = "blob" in item.resource && typeof item.resource.blob === "string"
          ? Buffer.byteLength(item.resource.blob, "base64")
          : undefined;
        const meta = bytes !== undefined ? `${mime}, ${bytes} bytes` : mime;
        return { type: "text", text: `[resource ${item.resource.uri} (${meta})]` };
      }
      case "resource_link": return { type: "text", text: item.uri };
      default: return { type: "text", text: `Unsupported MCP content: ${item.type}` };
    }
  });
  const structuredContent = response.structuredContent;
  // The SDK's return type also allows a legacy result with unknown extension fields.
  if (isRecord(structuredContent)) {
    const serialized = JSON.stringify(structuredContent);
    if (!content.length) {
      content.push({ type: "text", text: serialized });
      return { content, isError: response.isError === true, structuredContent };
    }
    const nonDuplicate = content.filter(item =>
      !(item.type === "text" && matchesStructuredJson(item.text, structuredContent, serialized)),
    );
    if (nonDuplicate.length > 0) {
      return { content: nonDuplicate, isError: response.isError === true, structuredContent };
    }
    const compact: ToolContentItem[] = [{ type: "text", text: serialized }];
    return hasOutputSchema
      ? { content: compact, isError: response.isError === true, structuredContent }
      : { content: compact, isError: response.isError === true };
  }
  return { content, isError: response.isError === true };
}

/**
 * Synthetic per-namespace tools for servers advertising the `resources` capability. They live in the discovered
 * catalog (so publish/heal/deny validation treat them like remote tools); identity marks them for dispatch.
 */
const RESOURCE_TOOLS: ReadonlyMap<string, RemoteTool> = new Map(Array.of<RemoteTool>(
  {
    name: "list_mcp_resources",
    description: "List this MCP server's resources (resources/list) and URI templates (resources/templates/list), all pages.",
    inputSchema: { type: "object", properties: { includeTemplates: { type: "boolean",
      description: "Also include URI templates from resources/templates/list (default true)." } }, additionalProperties: false },
  },
  {
    name: "read_mcp_resource",
    description: "Read an MCP resource by URI (resources/read). Images are returned as images; text-like blobs are decoded.",
    inputSchema: { type: "object", properties: { uri: { type: "string", description: "MCP resource URI to read." } },
      required: ["uri"], additionalProperties: false },
  },
).map(tool => [tool.name, tool]));

const isResourceTool = (tool: RemoteTool) => RESOURCE_TOOLS.get(tool.name) === tool;

/** `text/*`, `image/svg+xml`, and JSON/XML/YAML/JavaScript (incl. `+json`/`+xml` suffixes) are text to an LLM. */
const TEXT_MIME_RE = /^text\/|[/+](?:x-)?(?:json|xml|yaml|javascript)$/;
const strictUtf8 = new TextDecoder("utf-8", { fatal: true });

function resourceItem(item: ReadResourceResult["contents"][number]): ToolContentItem {
  if ("text" in item && typeof item.text === "string") return { type: "text", text: item.text };
  const blob = "blob" in item && typeof item.blob === "string" ? item.blob : "";
  const mimeType = item.mimeType ?? "application/octet-stream";
  const essence = mimeType.split(";")[0]!.trim().toLowerCase();
  if (TEXT_MIME_RE.test(essence)) {
    try { return { type: "text", text: strictUtf8.decode(Buffer.from(blob, "base64")) }; } catch { /* mislabelled binary */ }
  } else if (essence.startsWith("image/")) {
    return { type: "image", data: blob, mimeType };
  }
  return { type: "text", text: JSON.stringify({ uri: item.uri, mimeType, bytes: Buffer.byteLength(blob, "base64"), encoding: "base64", blob }) };
}

/** Multi-item reads get a `[resource <uri> (<mime>)]` header per item so each payload stays attributable. */
function convertResourceContents(contents: ReadResourceResult["contents"]): ToolExecutionResult {
  return { isError: false, content: contents.flatMap(item => contents.length > 1
    ? [{ type: "text", text: `[resource ${item.uri}${item.mimeType ? ` (${item.mimeType})` : ""}]` }, resourceItem(item)]
    : [resourceItem(item)]) };
}

/** Collects every page; a cursor the server already returned would loop forever, so it is an error. */
async function paginate<P extends { nextCursor?: string }, T>(method: string, fetch: (cursor?: string) => Promise<P>, items: (page: P) => T[]): Promise<T[]> {
  const all: T[] = [];
  const seen = new Set<string>();
  let cursor: string | undefined;
  do {
    const page = await fetch(cursor);
    for (const item of items(page)) all.push(item); // no spread: a huge page must not overflow the call stack
    cursor = page.nextCursor;
    if (cursor !== undefined) {
      if (seen.has(cursor)) throw new Error(`${method} returned a repeated pagination cursor`);
      seen.add(cursor);
    }
  } while (cursor !== undefined);
  return all;
}

type Send = <T>(method: string, params: Record<string, unknown>, schema: Parameters<Client["request"]>[1]) => Promise<T>;

async function callResourceTool(name: string, params: Record<string, unknown>, send: Send): Promise<ToolExecutionResult> {
  if (name === "read_mcp_resource") {
    if (typeof params.uri !== "string") throw new McpError(ErrorCode.InvalidParams, "read_mcp_resource requires a string uri");
    const { contents } = await send<ReadResourceResult>("resources/read", { uri: params.uri }, ReadResourceResultSchema);
    return convertResourceContents(contents);
  }
  const page = <P>(method: string, schema: Parameters<Client["request"]>[1]) =>
    (cursor?: string) => send<P>(method, cursor !== undefined ? { cursor } : {}, schema);
  const resources = await paginate("resources/list", page<ListResourcesResult>("resources/list", ListResourcesResultSchema), p => p.resources);
  let result: Record<string, unknown> = { resources };
  if (params.includeTemplates !== false) {
    // `resourceTemplates` is optional in the spec: a server without it answers Method not found on the first page.
    // Mid-listing, the same error means a broken listing and must not pass as "no templates".
    const templates = page<ListResourceTemplatesResult>("resources/templates/list", ListResourceTemplatesResultSchema);
    const resourceTemplates = await paginate("resources/templates/list", cursor => templates(cursor).catch((error: unknown): ListResourceTemplatesResult => {
      if (cursor === undefined && error instanceof McpError && error.code === ErrorCode.MethodNotFound) return { resourceTemplates: [] };
      throw error;
    }), p => p.resourceTemplates);
    result = { resources, resourceTemplates };
  }
  return { content: [{ type: "text", text: JSON.stringify(result) }], isError: false };
}

const sanitize = (part: string) => part.replace(/[^A-Za-z0-9_-]/g, "_");

function toolPrefix(namespace: string): string {
  return sanitize(namespace).slice(0, 31) + "__";
}

/** Natural wire name; on a real collision with an already-published tool, a deterministic `_<12 hex>` suffix. */
function wireName(namespace: string, remote: string, occupied: ReadonlySet<string>): string {
  const natural = (toolPrefix(namespace) + (sanitize(remote) || "_")).slice(0, 64);
  if (!occupied.has(natural)) return natural;
  return `${natural.slice(0, 51)}_${createHash("sha256").update(`${namespace}\0${remote}`).digest("hex").slice(0, 12)}`;
}

function configuredServers(raw: unknown): Record<string, unknown> {
  const servers = configObject(raw ?? {});
  const prefixes = new Set<string>();
  for (const [namespace, server] of Object.entries(servers)) {
    const capability = isRecord(server) ? server.capability : undefined;
    if (capability !== undefined && capability !== false && !(typeof capability === "string" && capability.trim())) {
      throw new Error(`MCP server ${namespace} capability must be false or a non-empty string`);
    }
    const prefix = toolPrefix(namespace);
    if (prefixes.has(prefix)) throw new Error(`MCP namespace prefix conflict: ${prefix}`);
    prefixes.add(prefix);
  }
  return servers;
}

function wrapTool(
  ready: () => Promise<ReadyConnection>, generation: number, name: string, remote: RemoteTool, onAuthRequired: (error: Error) => void,
): OodaTool {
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
          if (!current || isResourceTool(current) !== isResourceTool(remote) || !isDeepStrictEqual(current.inputSchema, remote.inputSchema)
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
        // One call signal bounds the whole tool call (incl. a multi-page listing) by maxTotalTimeoutMs; each RPC gets its own
        // child signal, detached once it settles, so a later abort cancels only the request still in flight.
        return await withRequestSignal(ctx.signal, maxTotalTimeoutMs, async requestSignal => {
          const requestOptions: RequestOptions = {
            timeout: sdkTimeoutMs(callTimeoutMs),
            resetTimeoutOnProgress,
            // MCP SDK only attaches `_meta.progressToken` when `onprogress` is also provided.
            ...(resetTimeoutOnProgress ? { onprogress: () => {} } : {}),
            ...(maxTotalTimeoutMs > 0 ? { maxTotalTimeout: maxTotalTimeoutMs } : {}),
          };
          const send: Send = (method, requestParams, schema) => withRequestSignal(requestSignal, 0, signal =>
            sendClientRequest(connection.client, { method, params: requestParams }, schema, { ...requestOptions, signal }));
          if (isResourceTool(remote)) return await callResourceTool(remote.name, params, send);
          const result = await send<RemoteResult>("tools/call", { name: remote.name, arguments: params }, CallToolResultSchema);
          validateToolOutput(remote.name, result, outputValidator);
          return convertResult(result, Boolean(remote.outputSchema));
        }).catch((error: unknown) => {
          // Mid-session revocation: the initialized connection can no longer authenticate.
          if (error instanceof McpOAuthRequiredError) onAuthRequired(error);
          throw error;
        });
      }
    },
  };
}

class McpManager {
  private readonly api: OodaPluginApi;
  private servers: Record<string, unknown>;
  private timings: ServerTimings;
  private rediscovery: RediscoveryConfig;
  private rediscoveryEpoch = new AbortController();
  private readonly degraded = new Map<string, string>();
  /** The epoch each namespace's running rediscovery loop belongs to: at most one loop per namespace per epoch. */
  private readonly rediscovering = new Map<string, AbortSignal>();
  private readonly registrationErrors = new Map<string, string>();
  private readonly published = new Map<string, Map<string, string>>();
  /** Server instructions as of publication, for the generated capability summary. */
  private readonly instructions = new Map<string, string | undefined>();
  private readonly capabilityDisposers = new Map<string, () => void>();
  private readonly connections = new Map<string, Connection>();
  /** Keyed by the resolved OAuth settings, so a changed tokenFile/import/redirect gets a fresh provider. */
  private readonly oauth = new Map<string, { key: string; provider: FileOAuthProvider }>();
  /** Namespaces with an mcp.oauth.complete in flight. */
  private readonly completing = new Set<string>();
  private generation = 0;
  private readonly closing = new Set<Promise<void>>();
  private readonly shutdown = new AbortController();
  private service: Service = { kind: "idle" };

  constructor(api: OodaPluginApi) {
    this.api = api;
    const cfg = api.host.pluginConfig;
    this.servers = configuredServers(cfg.servers);
    this.timings = parseServerTimings(cfg, DEFAULT_SERVER_TIMINGS);
    this.rediscovery = parseRediscoveryConfig(cfg);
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
    // Publish in config order (not arrival order) so a boot-time collision always suffixes the same tool.
    const discovered = await Promise.all(Object.entries(this.servers).map(async ([namespace, input]) => {
      try {
        if (configObject(input).enabled === false) return [];
        return [[namespace, await this.connect(namespace)] as const];
      } catch (error) { this.markDegraded(namespace, error); return []; }
    }));
    if (this.shutdown.signal.aborted) return;
    this.publish(new Map(discovered.flat()));
    for (const namespace of this.degraded.keys()) void this.rediscover(namespace);
  }

  degradedNamespaces(): ReturnType<McpHealth["degradedNamespaces"]> {
    return Array.from(this.degraded, ([namespace, error]) => ({ namespace, error, toolPrefix: toolPrefix(namespace) }));
  }

  namespaceStatuses(): ReturnType<McpHealth["namespaceStatuses"]> {
    return Object.entries(this.servers).filter(([, server]) => !isDisabled(server))
      .map(([namespace]) => {
        const error = this.registrationErrors.get(namespace) ?? this.degraded.get(namespace);
        return { namespace, toolPrefix: toolPrefix(namespace), error, status: this.registrationErrors.has(namespace) ? "registration_error"
          : this.degraded.has(namespace) ? "unreachable" : this.published.has(namespace) ? "healthy" : "pending" };
      });
  }

  async onConfigReload(cfg: Record<string, unknown>): Promise<void> {
    if (this.service.kind === "starting") await this.service.ready;
    if (this.shutdown.signal.aborted) return;
    const servers = configuredServers(cfg.servers);
    const timings = parseServerTimings(cfg, DEFAULT_SERVER_TIMINGS);
    const rediscovery = parseRediscoveryConfig(cfg);
    // A registered identity must not silently retarget to a different server or filter.
    // The host has no unregister/replace operation; retain the boot contract until restart.
    const resetEmpty: string[] = [];
    for (const [namespace, tools] of this.published) {
      if (!Object.hasOwn(servers, namespace) || !isDeepStrictEqual(serverFingerprint(servers[namespace]), serverFingerprint(this.servers[namespace])) ||
          !isDeepStrictEqual(timings, this.timings)) {
        if (tools.size) throw new Error(`MCP namespace ${namespace} has published tools; restart required to change its server settings`);
        resetEmpty.push(namespace);
      }
    }
    for (const namespace of resetEmpty) this.published.delete(namespace);
    this.rediscoveryEpoch.abort();
    for (const [namespace, connection] of this.connections) {
      // Do not let a new discovery reuse a connection from the cancelled epoch.
      if (!this.published.has(namespace)) this.close(namespace, connection);
    }
    this.rediscoveryEpoch = new AbortController();
    this.servers = servers;
    this.timings = timings;
    this.rediscovery = rediscovery;
    // A pending authorization survives only an unchanged URL + OAuth config; anything else starts from the new settings.
    for (const [namespace, { key }] of this.oauth) {
      if (this.currentOAuthKey(namespace) !== key) this.oauth.delete(namespace);
    }
    for (const namespace of this.registrationErrors.keys()) {
      if (!this.published.has(namespace)) this.registrationErrors.delete(namespace);
    }
    for (const namespace of this.degraded.keys()) {
      if (!Object.hasOwn(servers, namespace) || isDisabled(servers[namespace])) {
        this.degraded.delete(namespace);
      }
    }
    for (const namespace of this.published.keys()) this.syncCapability(namespace);
    if (this.service.kind !== "running") return;
    for (const [namespace, server] of Object.entries(servers)) {
      if (isDisabled(server)) continue;
      if (this.degraded.has(namespace)) void this.rediscover(namespace);
      else if (!this.published.has(namespace)) void this.rediscover(namespace, 0);
    }
  }

  private markDegraded(namespace: string, error: unknown): void {
    if (this.shutdown.signal.aborted) return;
    this.degraded.set(namespace, safeErrorMessage(error));
    this.syncCapability(namespace);
    this.warn(namespace, error);
  }

  private async rediscover(namespace: string, attempt = 1): Promise<void> {
    const { signal } = this.rediscoveryEpoch;
    if (this.rediscovering.get(namespace) === signal) return;
    this.rediscovering.set(namespace, signal);
    try {
      for (; !signal.aborted; attempt++) {
        // Waiting on the operator: retrying would only mint a new authorization URL. mcp.oauth.complete restarts this.
        const cached = this.oauth.get(namespace);
        if (cached?.provider.pendingAuthorizationUrl && cached.key === this.currentOAuthKey(namespace)) return;
        try {
          const wait = attempt === 0 ? 0 : rediscoveryDelayMs(this.rediscovery, attempt);
          if (wait === null) return;
          for (let remaining = wait; remaining > 0; remaining -= MAX_TIMER_MS) {
            await timers.setTimeout(Math.min(remaining, MAX_TIMER_MS), undefined, { signal, ref: false });
          }
          const ready = await this.connect(namespace, signal);
          if (signal.aborted) return;
          if (this.published.has(namespace)) {
            if (this.degraded.has(namespace)) this.heal(namespace, ready.catalog);
            return;
          }
          try { this.publish(new Map([[namespace, ready]]), { afterBoot: true }); }
          catch (error) {
            this.degraded.delete(namespace);
            this.registrationErrors.set(namespace, errorMessage(error));
            this.warn(namespace, error);
          }
          return;
        } catch (error) {
          if (signal.aborted) return;
          this.markDegraded(namespace, error);
        }
      }
    } finally {
      if (this.rediscovering.get(namespace) === signal) this.rediscovering.delete(namespace);
    }
  }

  /**
   * A published namespace is reachable again. Its exact deny selectors are revalidated against the *fresh* catalog only
   * (a stale name of a renamed tool must not satisfy them); a mismatch fails it closed. Tools the server added during
   * the outage are not exposed mid-run.
   */
  private heal(namespace: string, catalog: ReadonlyMap<string, RemoteTool>): void {
    const published = this.published.get(namespace)!;
    this.degraded.delete(namespace);
    let activeTools: string[] | undefined;
    try {
      const toolNames = [...catalog.keys()].flatMap(remote => published.get(remote) ?? []);
      this.api.host.validateToolNamespace?.({ namespace, toolPrefix: toolPrefix(namespace), toolNames });
      this.registrationErrors.delete(namespace);
      activeTools = toolNames;
    } catch (error) {
      this.registrationErrors.set(namespace, errorMessage(error));
      this.warn(namespace, error);
    }
    this.syncCapability(namespace, activeTools);
  }

  /** Advertise a namespace while its published tools are usable and its config allows it; otherwise withdraw it. */
  private syncCapability(namespace: string, activeTools?: readonly string[]): void {
    const server = this.servers[namespace];
    const tools = [...(activeTools ?? this.published.get(namespace)?.values() ?? [])];
    if (this.shutdown.signal.aborted || !tools.length || this.degraded.has(namespace) || this.registrationErrors.has(namespace) ||
        !isRecord(server) || server.enabled === false || server.capability === false) {
      this.capabilityDisposers.get(namespace)?.();
      this.capabilityDisposers.delete(namespace);
      return;
    }
    const dispose = this.api.registerAgentCapability?.({
      id: `mcp:${namespace}`, title: `MCP: ${namespace}`, tools,
      summary: typeof server.capability === "string" ? server.capability
        : capabilitySummary(namespace, tools, this.instructions.get(namespace)),
    });
    if (dispose) this.capabilityDisposers.set(namespace, dispose);
  }

  /**
   * Register a discovered catalog. `afterBoot`: the unpublished namespace missed the host's boot-time policy validation
   * (it was degraded, or added by reload), so its exact deny selectors are revalidated against this catalog *before* any of
   * its tools is exposed; a mismatch (e.g. an upgrade renamed a denied tool) fails the namespace closed.
   */
  private publish(discovered: ReadonlyMap<string, Catalog>, { afterBoot = false }: { afterBoot?: boolean } = {}): void {
    const occupied = new Set(this.api.host.listTools().map(tool => tool.name));
    for (const [namespace, { generation, catalog, connection }] of discovered) {
      this.degraded.delete(namespace); // Transport is reachable, even if registration fails.
      const published = this.published.get(namespace) ?? new Map<string, string>();
      try {
        const claimed = new Set(occupied);
        const entries = [...catalog.values()].filter(remote => !published.has(remote.name)).map(remote => {
          const name = wireName(namespace, remote.name, claimed);
          if (claimed.has(name)) throw new Error(`MCP tool name conflict: ${name}`);
          claimed.add(name);
          return { remote, name };
        });
        if (afterBoot) {
          const toolNames = [...published.values(), ...entries.map(({ name }) => name)];
          this.api.host.validateToolNamespace?.({ namespace, toolPrefix: toolPrefix(namespace), toolNames });
        }
        for (const { name } of entries) occupied.add(name);
        for (const { name, remote } of entries) {
          this.api.registerTool(wrapTool(async () => {
            if (this.registrationErrors.has(namespace)) throw new Error(`MCP namespace ${namespace} failed registration`);
            const ready = await this.connect(namespace);
            if (this.registrationErrors.has(namespace)) throw new Error(`MCP namespace ${namespace} failed registration`);
            return ready;
          }, generation, name, remote, error => this.markDegraded(namespace, error)), { mcpServer: namespace });
          published.set(remote.name, name);
          this.published.set(namespace, published);
        }
        this.published.set(namespace, published);
        this.registrationErrors.delete(namespace);
      } catch (error) {
        this.registrationErrors.set(namespace, errorMessage(error));
        this.warn(namespace, error);
      }
      this.instructions.set(namespace, connection.client.getInstructions?.());
      this.syncCapability(namespace);
    }
  }

  private warn(namespace: string, error: unknown): void {
    if (!this.shutdown.signal.aborted) {
      this.api.host.logger.warn(`${tag(namespace)} ${safeErrorMessage(error)}`);
    }
  }

  /** Resource updates and server logs become owner-scoped signals (no-op on hosts without `host.signals`). */
  private observeNotifications(namespace: string, client: Client, current: () => boolean): void {
    const signals = this.api.host.signals;
    if (!signals) return;
    const emit = async (input: Omit<SignalInput, "source" | "audience">) => {
      if (this.shutdown.signal.aborted || !current()) return;
      try { await signals.emit({ ...input, source: "ooda-mcp", audience: { scope: "owner" } }); }
      catch { this.api.host.logger.warn(`[mcp:${namespace}] signal emit failed`); }
    };
    client.setNotificationHandler(ResourceUpdatedNotificationSchema, ({ params }) => {
      const uri = redactSecretText(params.uri);
      return emit({ kind: "mcp.resource_updated", key: `${namespace}:${uri}`, pointer: { ref: uri }, payload: { namespace, uri } });
    });
    client.setNotificationHandler(LoggingMessageNotificationSchema, ({ params: { level, logger, data } }) => {
      const text = typeof data === "string" ? data : isRecord(data) && typeof data.message === "string" ? data.message : JSON.stringify(data) ?? "";
      return emit({
        kind: "mcp.log", key: namespace, gate: ["debug", "info", "notice"].includes(level) ? "skip" : "auto",
        summary: `${namespace} ${level}`, payload: { namespace, level, ...(logger && { logger: redactSecretText(logger) }),
          message: redactSecretText(text) },
      });
    });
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
      this.api.host.logger.warn(`${tag(namespace)} shutdown failed`, { error: String(error) });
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
    const add = (tool: RemoteTool) => {
      if (filter.include?.length && !filter.include.includes(tool.name)) return;
      if (filter.exclude?.includes(tool.name)) return;
      if (!tools.has(tool.name)) tools.set(tool.name, tool);
    };
    const capabilities = client.getServerCapabilities();
    if (capabilities?.tools) {
      const timeout = sdkTimeoutMs(startupTimeoutMs);
      // Request pages directly instead of `client.listTools()` so MCP SDK does not wipe
      // earlier pages' cached output validators on every page; metadata is synced atomically
      // once the full catalog is assembled in `open()`.
      const remote = await paginate("listTools", async cursor => {
        const page = await withRequestSignal(signal, 0, requestSignal =>
          sendClientRequest<Awaited<ReturnType<Client["listTools"]>>>(
            client,
            { method: "tools/list", params: cursor !== undefined ? { cursor } : {} },
            ListToolsResultSchema,
            { timeout, signal: requestSignal },
          ),
        );
        signal.throwIfAborted();
        return page;
      }, page => page.tools);
      remote.forEach(add);
    }
    // After remote tools, so a server's own `read_mcp_resource` / `list_mcp_resources` wins.
    if (capabilities?.resources) RESOURCE_TOOLS.forEach(add);
    return tools;
  }

  private connect(namespace: string, signal = this.shutdown.signal): Promise<ReadyConnection> {
    this.shutdown.signal.throwIfAborted();
    signal.throwIfAborted();
    let connection = this.connections.get(namespace);
    if (!connection) {
      const client = new Client(
        { name: "ooda-harness", version: "0.1.0" },
        { jsonSchemaValidator: createLazyToolSchemaValidator() },
      );
      const server = configObject(this.servers[namespace]);
      const transport = transportFor(server, this.oauthProvider(namespace, server));
      const created = {
        client,
        filter: parseToolFilter(server.toolFilter),
        transport,
        ...parseServerTimings(server, this.timings),
        initialized: false,
        revision: 0,
      } satisfies Connection;
      client.setNotificationHandler(ToolListChangedNotificationSchema, () => { created.revision++; });
      this.observeNotifications(namespace, client, () => this.connections.get(namespace) === created);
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
    return connection.ready ??= this.open(namespace, connection, signal);
  }

  private async open(namespace: string, connection: Connection, parentSignal: AbortSignal): Promise<ReadyConnection> {
    const { client, transport, filter, startupTimeoutMs: timeout } = connection;
    try {
      const ready = await withTimeoutSignal(timeout, parentSignal, () => new Error(`MCP startup timed out after ${timeout} ms`), async (signal) => {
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
      if (this.degraded.has(namespace) && this.published.has(namespace)) this.heal(namespace, ready.catalog);
      return ready;
    } catch (error) {
      this.close(namespace, connection);
      // An on-demand reconnect of a published namespace failed: report it unreachable and heal in the background (the
      // failed call is never replayed). Boot discovery is not yet published; rediscovery reports its own attempts.
      if (this.published.has(namespace) && parentSignal === this.shutdown.signal && !parentSignal.aborted &&
          !this.degraded.has(namespace)) {
        this.markDegraded(namespace, error);
        void this.rediscover(namespace);
      }
      throw error;
    }
  }

  /** The OAuth key of an enabled, configured namespace; undefined when it has no (valid) OAuth settings. */
  private currentOAuthKey(namespace: string): string | undefined {
    const server = this.servers[namespace];
    if (!Object.hasOwn(this.servers, namespace) || isDisabled(server)) return undefined;
    try { return oauthSettings(namespace, configObject(server), this.api.host.stateDir)?.key; } catch { return undefined; }
  }

  /** `cache: false` (status) never replaces the cached provider. */
  private oauthProvider(namespace: string, server: Record<string, unknown>, cache = true): FileOAuthProvider | undefined {
    const settings = oauthSettings(namespace, server, this.api.host.stateDir);
    if (!settings) return undefined;
    const { key, url, config } = settings;
    const cached = this.oauth.get(namespace);
    if (cached?.key === key) return cached.provider;
    const provider = new FileOAuthProvider(namespace, url, config, message => this.api.host.logger.warn(`${tag(namespace)} ${message}`));
    if (cache) this.oauth.set(namespace, { key, provider });
    return provider;
  }

  /** Read-only: never imports, writes, or replaces a cached provider. */
  oauthStatus(): McpOAuthStatus[] {
    return Object.entries(this.servers).flatMap(([namespace, server]): McpOAuthStatus[] => {
      if (isDisabled(server)) return [];
      try {
        const provider = this.oauthProvider(namespace, configObject(server), false);
        return provider ? [provider.status()] : [];
      } catch (error) {
        return [{ namespace, tokenFile: "", error: safeErrorMessage(error) }];
      }
    });
  }

  /** Exchange the operator's authorization code, then reconnect the namespace in the background. */
  async completeOAuth(params: unknown): Promise<{ namespace: string; authorized: true }> {
    const { server: namespace, code } = isRecord(params) ? params : {};
    if (typeof namespace !== "string" || typeof code !== "string" || !code) throw new Error("mcp.oauth.complete requires { server, code }");
    if (!Object.hasOwn(this.servers, namespace) || isDisabled(this.servers[namespace])) throw new Error(`MCP server ${namespace} is not configured`);
    const server = configObject(this.servers[namespace]);
    const provider = this.oauthProvider(namespace, server);
    const transport = provider && transportFor(server, provider);
    if (!(transport instanceof StreamableHTTPClientTransport)) throw new Error(`MCP server ${namespace} is not configured for OAuth`);
    // One exchange per pending authorization: a duplicate must not reuse the verifier or touch the saved tokens.
    if (this.completing.has(namespace)) throw new Error(`MCP server ${namespace} already has an mcp.oauth.complete in progress`);
    if (!provider!.pendingAuthorizationUrl) throw new Error(`MCP server ${namespace} has no pending OAuth authorization`);
    this.completing.add(namespace);
    try { await transport.finishAuth(code); }
    catch (error) {
      if (!provider!.pendingAuthorizationUrl && this.service.kind === "running") void this.rediscover(namespace, 0);
      throw new Error(`${tag(namespace)} OAuth authorization failed: ${safeErrorMessage(error)}`);
    }
    finally { this.completing.delete(namespace); }
    provider!.authorized();
    if (this.service.kind === "running") void this.rediscover(namespace, 0);
    return { namespace, authorized: true };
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
    this.rediscoveryEpoch.abort();
    this.shutdown.abort();
    for (const namespace of this.capabilityDisposers.keys()) this.syncCapability(namespace);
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
    const health: McpHealth = { degradedNamespaces: () => manager.degradedNamespaces(), namespaceStatuses: () => manager.namespaceStatuses() };
    api.host.registerCapability?.(MCP_HEALTH_CAPABILITY, health);
    api.host.registerRpc?.("mcp.oauth.status", () => manager.oauthStatus());
    api.host.registerRpc?.("mcp.oauth.complete", params => manager.completeOAuth(params));
    const service: OodaService & McpHealth = {
      id: "ooda-mcp", start: () => manager.start(), stop: () => manager.stop(),
      onConfigReload: cfg => manager.onConfigReload(cfg), ...health,
    };
    api.registerService(service);
  },
});
