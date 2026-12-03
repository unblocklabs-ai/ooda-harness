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

function transportFor(server: Record<string, unknown>) {
  if (server.transport === "stdio") {
    const { command, args } = server;
    if (typeof command !== "string" || !command) throw new Error("stdio transport requires a command");
    if (args !== undefined && (!Array.isArray(args) || !args.every((arg): arg is string => typeof arg === "string"))) {
      throw new Error("MCP command args must contain strings");
    }
    return new StdioClientTransport({ command, args, env: stringMap(server.env) });
  }
  if (server.transport !== "http" || typeof server.url !== "string") throw new Error("http transport requires a URL");
  return new StreamableHTTPClientTransport(new URL(server.url), { requestInit: { headers: stringMap(server.headers) } });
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
  if (!content.length && response.structuredContent !== undefined) {
    content.push({ type: "text", text: JSON.stringify(response.structuredContent) });
  }
  return { content, isError: response.isError === true };
}

function wrapTool(client: Client, namespace: string, remote: RemoteTool): OodaTool {
  const name = namespace ? `${namespace}.${remote.name}` : remote.name;
  return {
    name,
    label: remote.title || name,
    description: remote.description || `Call the ${name} MCP tool.`,
    // The MCP SDK already parsed this JSON object; its properties are typed as
    // opaque objects. Keep the wire schema intact instead of reconstructing it.
    parameters: remote.inputSchema as JsonSchemaObject,
    async execute(params, ctx) {
      const response = await client.callTool({ name: remote.name, arguments: params }, undefined, { signal: ctx.signal });
      return convertResult(response);
    },
  };
}

class McpManager {
  private readonly api: OodaPluginApi;
  private readonly servers: Record<string, unknown>;
  private readonly startupTimeoutMs: number;
  private readonly connections = new Map<Client, string>();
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
    return this.starting ??= Promise.all(Object.entries(this.servers)
      .map(([namespace, server]) => this.connect(namespace, server))).then(() => undefined);
  }

  private close(client: Client, label: string): void {
    this.connections.delete(client);
    const closing = client.close().catch((error: unknown) => {
      this.api.host.logger.warn(`[mcp:${label}] shutdown failed`, { error: String(error) });
    }).finally(() => { this.closing.delete(closing); });
    this.closing.add(closing);
  }

  private async discover(client: Client, transport: ReturnType<typeof transportFor>, namespace: string, signal: AbortSignal): Promise<OodaTool[]> {
    // Zero disables our total deadline; the MCP SDK still has its own per-request timeout.
    const options = { timeout: this.startupTimeoutMs || undefined };
    await client.connect(transport, options);
    signal.throwIfAborted();
    if (!client.getServerCapabilities()?.tools) return [];
    const tools: OodaTool[] = [];
    const seen = new Set<string>();
    let cursor: string | undefined;
    do {
      const page = await client.listTools({ cursor }, options);
      signal.throwIfAborted();
      tools.push(...page.tools.map((tool) => wrapTool(client, namespace, tool)));
      cursor = page.nextCursor;
      if (cursor !== undefined) {
        if (seen.has(cursor)) throw new Error("listTools returned a repeated pagination cursor");
        seen.add(cursor);
      }
    } while (cursor !== undefined);
    return tools;
  }

  private async connect(namespace: string, input: unknown): Promise<void> {
    const label = namespace || "unnamed";
    const client = new Client({ name: "ooda-harness", version: "0.1.0" });
    const warn = (error: unknown) => {
      if (!this.shutdown.signal.aborted) {
        this.api.host.logger.warn(`[mcp:${label}] ${error instanceof Error ? error.message : String(error)}`);
      }
    };
    client.onclose = () => { this.connections.delete(client); };
    const deadline = new AbortController();
    const signal = AbortSignal.any([this.shutdown.signal, deadline.signal]);
    const timeout = this.startupTimeoutMs;
    const timer = timeout > 0 ? setTimeout(() => deadline.abort(new Error(`MCP startup timed out after ${timeout} ms`)), timeout) : undefined;
    try {
      const server = configObject(input);
      if (server.enabled === false) return;
      const transport = transportFor(server);
      signal.throwIfAborted();
      this.connections.set(client, label);
      // The transport startup and initialized notification are not covered by MCP request timeouts.
      const tools = await Promise.race([
        this.discover(client, transport, namespace, signal),
        new Promise<never>((_, reject) => signal.addEventListener("abort", () => reject(signal.reason), { once: true })),
      ]);
      signal.throwIfAborted();
      client.onerror = warn;
      if (!this.connections.has(client)) return;
      const registered = new Set(this.api.host.listTools().map((tool) => tool.name));
      for (const tool of tools) {
        if (registered.has(tool.name)) {
          warn(`tool name already registered: ${tool.name}`);
          continue;
        }
        this.api.registerTool(tool);
        registered.add(tool.name);
      }
    } catch (error) {
      warn(error);
      this.close(client, label);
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
    for (const [client, label] of this.connections) this.close(client, label);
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
