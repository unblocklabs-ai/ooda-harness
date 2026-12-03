import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { defineOodaPlugin, SDK_API_VERSION } from "@unblocklabs/ooda-sdk";
import type { JsonSchemaObject, OodaPluginApi, OodaTool, ToolContentItem } from "@unblocklabs/ooda-sdk";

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
    },
  };
}

class McpManager {
  private readonly api: OodaPluginApi;
  private readonly servers: Record<string, unknown>;
  private readonly connections = new Map<Client, string>();
  private readonly shutdown = new AbortController();
  private starting?: Promise<void>;
  private disposing?: Promise<void>;

  constructor(api: OodaPluginApi) {
    this.api = api;
    this.servers = configObject(api.host.pluginConfig.servers ?? {});
  }

  start(): Promise<void> {
    if (this.shutdown.signal.aborted) return Promise.resolve();
    return this.starting ??= Promise.all(Object.entries(this.servers)
      .map(([namespace, server]) => this.connect(namespace, server))).then(() => undefined);
  }

  private async close(client: Client, label: string): Promise<void> {
    try {
      await client.close();
    } catch (error) {
      this.api.host.logger.warn(`[mcp:${label}] shutdown failed`, { error: String(error) });
    } finally {
      this.connections.delete(client);
    }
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
    const options = { signal: this.shutdown.signal, timeout: 10_000 };
    try {
      const server = configObject(input);
      if (server.enabled === false) return;
      this.connections.set(client, label);
      await client.connect(transportFor(server), options);
      client.onerror = warn;
      if (!client.getServerCapabilities()?.tools) return;
      const tools: OodaTool[] = [];
      const seen = new Set<string>();
      let cursor: string | undefined;
      do {
        const page = await client.listTools({ cursor }, options);
        tools.push(...page.tools.map((tool) => wrapTool(client, namespace, tool)));
        cursor = page.nextCursor;
        if (cursor !== undefined) {
          if (seen.has(cursor)) throw new Error("listTools returned a repeated pagination cursor");
          seen.add(cursor);
        }
      } while (cursor !== undefined);
      this.shutdown.signal.throwIfAborted();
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
      await this.close(client, label);
    }
  }

  dispose(): Promise<void> {
    return this.disposing ??= this.shutdownClients();
  }

  private async shutdownClients(): Promise<void> {
    this.shutdown.abort();
    await this.starting;
    await Promise.all([...this.connections].map(([client, label]) => this.close(client, label)));
  }
}

export default defineOodaPlugin({
  manifest: { id: "ooda-mcp", name: "OODA MCP", version: "0.1.0", sdkApiVersion: SDK_API_VERSION, entry: "./dist/index.js" },
  register(api) {
    const manager = new McpManager(api);
    api.registerService({ id: "ooda-mcp", start: () => manager.start(), stop: () => manager.dispose() });
  },
});
