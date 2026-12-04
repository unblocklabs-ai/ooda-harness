import { readFileSync } from "node:fs";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { defineOodaPlugin } from "@unblocklabs/ooda-sdk";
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

function transportFor(server: Record<string, unknown>) {
  const { command, args, url, transport = typeof command === "string" && command.trim() ? "stdio" : "http" } = server;
  if (transport === "stdio") {
    if (typeof command !== "string" || !command) throw new Error("stdio transport requires a command");
    return new StdioClientTransport({ command, args: stringArray(args, "command args"), env: stringMap(server.env) });
  }
  if (transport !== "http" || typeof url !== "string") throw new Error("http transport requires a URL");
  return new StreamableHTTPClientTransport(new URL(url), { requestInit: { headers: stringMap(server.headers) } });
}

type RemoteTool = Awaited<ReturnType<Client["listTools"]>>["tools"][number];
type RemoteResult = Awaited<ReturnType<Client["callTool"]>>;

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

function wrapTool(getClient: () => Promise<Client>, namespace: string, remote: RemoteTool): OodaTool {
  const name = wireName(namespace, remote.name);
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
      const client = await getClient();
      const response = await client.callTool({ name: remote.name, arguments: params }, undefined, { signal: ctx.signal });
      return convertResult(response);
    },
  };
}

class McpManager {
  private readonly api: OodaPluginApi;
  private readonly servers: Record<string, unknown>;
  private readonly startupTimeoutMs: number;
  private readonly connections = new Map<string, { client: Client; ready: Promise<Client> }>();
  private readonly closing = new Set<Promise<void>>();
  private readonly shutdown = new AbortController();
  private starting?: Promise<void>;
  private disposing?: Promise<void>;

  constructor(api: OodaPluginApi) {
    this.api = api;
    this.servers = configObject(api.host.pluginConfig.servers ?? {});
    const { startupTimeoutMs = 15_000 } = api.host.pluginConfig;
    if (typeof startupTimeoutMs !== "number" || !Number.isInteger(startupTimeoutMs) || startupTimeoutMs < 0 || startupTimeoutMs > 2_147_483_647) {
      throw new Error("MCP startupTimeoutMs must be a non-negative integer within the Node timer range");
    }
    this.startupTimeoutMs = startupTimeoutMs;
  }

  start(): Promise<void> {
    if (this.shutdown.signal.aborted) return Promise.resolve();
    return this.starting ??= Promise.all(Object.entries(this.servers).map(async ([namespace, input]) => {
      try {
        if (configObject(input).enabled !== false) await this.connect(namespace, true);
      } catch (err) { this.warn(namespace, err); }
    })).then(() => undefined);
  }

  private warn(namespace: string, error: unknown): void {
    if (!this.shutdown.signal.aborted) {
      this.api.host.logger.warn(`[mcp:${namespace || "unnamed"}] ${error instanceof Error ? error.message : String(error)}`);
    }
  }

  private close(namespace: string, client: Client): void {
    if (this.connections.get(namespace)?.client === client) this.connections.delete(namespace);
    const closing = client.close().catch((error: unknown) => {
      this.api.host.logger.warn(`[mcp:${namespace || "unnamed"}] shutdown failed`, { error: String(error) });
    }).finally(() => { this.closing.delete(closing); });
    this.closing.add(closing);
  }

  private async discover(client: Client, namespace: string, filter: ToolFilter, signal: AbortSignal): Promise<OodaTool[]> {
    // Zero disables our total deadline; the MCP SDK still has its own per-request timeout.
    const options = { timeout: this.startupTimeoutMs || undefined };
    if (!client.getServerCapabilities()?.tools) return [];
    const tools: OodaTool[] = [];
    const seen = new Set<string>();
    let cursor: string | undefined;
    do {
      const page = await client.listTools({ cursor }, options);
      signal.throwIfAborted();
      for (const tool of page.tools) {
        if (filter.include?.length && !filter.include.includes(tool.name)) continue;
        if (filter.exclude?.includes(tool.name)) continue;
        tools.push(wrapTool(() => this.connect(namespace), namespace, tool));
      }
      cursor = page.nextCursor;
      if (cursor !== undefined) {
        if (seen.has(cursor)) throw new Error("listTools returned a repeated pagination cursor");
        seen.add(cursor);
      }
    } while (cursor !== undefined);
    return tools;
  }

  private connect(namespace: string, discover = false): Promise<Client> {
    this.shutdown.signal.throwIfAborted();
    const existing = this.connections.get(namespace);
    if (existing) return existing.ready;
    const client = new Client({ name: "ooda-harness", version: "0.1.0" });
    client.onclose = () => {
      if (this.connections.get(namespace)?.client === client) this.connections.delete(namespace);
    };
    const ready = Promise.resolve().then(() => this.open(client, namespace, discover));
    this.connections.set(namespace, { client, ready });
    return ready;
  }

  private async open(client: Client, namespace: string, discover: boolean): Promise<Client> {
    const deadline = new AbortController();
    const signal = AbortSignal.any([this.shutdown.signal, deadline.signal]);
    const timeout = this.startupTimeoutMs;
    const timer = timeout > 0 ? setTimeout(() => deadline.abort(new Error(`MCP startup timed out after ${timeout} ms`)), timeout) : undefined;
    try {
      signal.throwIfAborted();
      const server = configObject(this.servers[namespace]);
      const filter = parseToolFilter(server.toolFilter);
      const transport = transportFor(server);
      // The transport startup and initialized notification are not covered by MCP request timeouts.
      const tools = await Promise.race([
        (async () => {
          await client.connect(transport, { timeout: timeout || undefined });
          signal.throwIfAborted();
          return discover ? this.discover(client, namespace, filter, signal) : [];
        })(),
        new Promise<never>((_, reject) => signal.addEventListener("abort", () => reject(signal.reason), { once: true })),
      ]);
      signal.throwIfAborted();
      if (this.connections.get(namespace)?.client !== client) throw new Error("MCP connection closed during startup");
      client.onerror = (error) => this.warn(namespace, error);
      const registered = new Set(this.api.host.listTools().map((tool) => tool.name));
      for (const tool of tools) {
        if (registered.has(tool.name)) {
          this.warn(namespace, `tool name already registered: ${tool.name}`);
          continue;
        }
        this.api.registerTool(tool);
        registered.add(tool.name);
      }
      return client;
    } catch (error) {
      this.close(namespace, client);
      throw error;
    } finally {
      clearTimeout(timer);
      deadline.abort();
    }
  }

  dispose(): Promise<void> {
    return this.disposing ??= this.shutdownClients();
  }

  private async shutdownClients(): Promise<void> {
    this.shutdown.abort();
    await this.starting;
    await Promise.allSettled([...this.connections.values()].map(({ ready }) => ready));
    for (const [namespace, { client }] of this.connections) this.close(namespace, client);
    await Promise.all(this.closing);
  }
}

export default defineOodaPlugin({
  manifest: JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8")),
  register(api) {
    const manager = new McpManager(api);
    api.registerService({ id: "ooda-mcp", start: () => manager.start(), stop: () => manager.dispose() });
  },
});
