import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport, StreamableHTTPError } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { ToolListChangedNotificationSchema } from "@modelcontextprotocol/sdk/types.js";
import { defineOodaPlugin, MAX_TIMER_MS, raceAbort, startTimer } from "@unblocklabs/ooda-sdk";
import type { JsonSchemaObject, OodaPluginApi, OodaTool, ToolContentItem, ToolExecutionResult } from "@unblocklabs/ooda-sdk";

function configObject(value: unknown): Record<string, unknown> {
  if (value && typeof value === "object" && !Array.isArray(value)) return Object.fromEntries(Object.entries(value));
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
}

interface Connection {
  client: Client;
  transport: ReturnType<typeof transportFor>;
  filter: ToolFilter;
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
  if (structuredContent && typeof structuredContent === "object" && !Array.isArray(structuredContent)) {
    if (!content.length) content.push({ type: "text", text: JSON.stringify(structuredContent) });
    return { content, isError: response.isError === true, structuredContent: structuredContent as Record<string, unknown> };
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
        return convertResult(await connection.client.callTool({ name: remote.name, arguments: params }, undefined, { signal: ctx.signal }));
      }
    },
  };
}

class McpManager {
  private readonly api: OodaPluginApi;
  private readonly servers: Record<string, unknown>;
  private readonly startupTimeoutMs: number;
  private readonly connections = new Map<string, Connection>();
  private generation = 0;
  private readonly closing = new Set<Promise<void>>();
  private readonly shutdown = new AbortController();
  private service: Service = { kind: "idle" };

  constructor(api: OodaPluginApi) {
    this.api = api;
    this.servers = configObject(api.host.pluginConfig.servers ?? {});
    const { startupTimeoutMs = 15_000 } = api.host.pluginConfig;
    if (typeof startupTimeoutMs !== "number" || !Number.isInteger(startupTimeoutMs) || startupTimeoutMs < 0 || startupTimeoutMs > MAX_TIMER_MS) {
      throw new Error("MCP startupTimeoutMs must be a non-negative integer within the Node timer range");
    }
    this.startupTimeoutMs = startupTimeoutMs;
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
    const aliases = tools.filter(({ base }) => counts.get(base) !== 1 || occupied.has(base));
    const publish = (name: string, { namespace, generation, remote }: typeof tools[number]) => {
      occupied.add(name);
      try { this.api.registerTool(wrapTool(() => this.connect(namespace), generation, name, remote), { mcpServer: namespace }); }
      catch (error) { this.warn(namespace, error); }
    };
    for (const tool of tools) {
      if (counts.get(tool.base) === 1 && !occupied.has(tool.base)) publish(tool.base, tool);
    }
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
      this.api.host.logger.warn(`[mcp:${namespace || "unnamed"}] ${error instanceof Error ? error.message : String(error)}`);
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

  private async discover(client: Client, filter: ToolFilter, signal: AbortSignal): Promise<ReadonlyMap<string, RemoteTool>> {
    // Zero disables our total deadline; the MCP SDK still has its own per-request timeout.
    const options = { timeout: this.startupTimeoutMs || undefined, signal };
    const tools = new Map<string, RemoteTool>();
    if (!client.getServerCapabilities()?.tools) return tools;
    const seen = new Set<string>();
    let cursor: string | undefined;
    do {
      const page = await client.listTools({ cursor }, options);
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
      const client = new Client({ name: "ooda-harness", version: "0.1.0" });
      const server = configObject(this.servers[namespace]);
      const created = {
        client, filter: parseToolFilter(server.toolFilter), transport: transportFor(server), initialized: false, revision: 0,
      } satisfies Connection;
      client.setNotificationHandler(ToolListChangedNotificationSchema, () => { created.revision++; });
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
    const { client, transport, filter } = connection;
    const timeout = this.startupTimeoutMs;
    const deadline = new AbortController();
    const signal = AbortSignal.any([this.shutdown.signal, deadline.signal]);
    const cancel = timeout ? startTimer(timeout, () => deadline.abort(new Error(`MCP startup timed out after ${timeout} ms`))) : undefined;
    try {
      signal.throwIfAborted();
      // The transport startup and initialized notification are not covered by MCP request timeouts.
      return await raceAbort((async () => {
        if (!connection.initialized) {
          await client.connect(transport, { timeout: timeout || undefined });
          connection.initialized = true;
          client.onerror = (error) => {
            this.warn(namespace, error);
            if (transport instanceof StreamableHTTPClientTransport && transport.sessionId &&
                error instanceof StreamableHTTPError && error.code === 404 && this.connections.get(namespace) === connection) {
              // Expiry can arrive over the standalone SSE stream or after caller cancellation.
              // Let the SDK deliver the transport error before closing its pending requests. Never replay them.
              queueMicrotask(() => this.close(namespace, connection));
            }
          };
        }
        for (;;) {
          signal.throwIfAborted();
          const revision = connection.revision;
          const catalog = await this.discover(client, filter, signal);
          signal.throwIfAborted();
          if (this.connections.get(namespace) !== connection) throw new Error("MCP connection closed during discovery");
          if (revision !== connection.revision) continue;
          connection.catalogRevision = revision;
          return { connection, revision, generation: ++this.generation, catalog };
        }
      })(), signal, () => signal.reason);
    } catch (error) {
      this.close(namespace, connection);
      throw error;
    } finally {
      cancel?.();
      deadline.abort();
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
