import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { Type } from "typebox";
import type { ToolRegistry } from "../tools/registry.ts";
import type { HarnessTool, McpServerConfig, OodaConfig, ToolContentItem } from "../types.ts";

function transportFor(server: McpServerConfig) {
  if (server.transport === "stdio") {
    if (!server.command) throw new Error("stdio transport requires a command");
    return new StdioClientTransport({ command: server.command, args: server.args, env: server.env });
  }
  if (!server.url) throw new Error("http transport requires a URL");
  return new StreamableHTTPClientTransport(new URL(server.url), { requestInit: { headers: server.headers } });
}

type RemoteTool = Awaited<ReturnType<Client["listTools"]>>["tools"][number];

function wrapTool(client: Client, namespace: string, remote: RemoteTool): HarnessTool {
  const name = namespace ? `${namespace}.${remote.name}` : remote.name;
  return {
    name,
    label: remote.title || name,
    description: remote.description || `Call the ${name} MCP tool.`,
    parameters: Type.Unsafe<Record<string, unknown>>(remote.inputSchema),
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

interface Connection {
  label: string;
  client: Client;
  tools: HarnessTool[];
}

export class McpManager {
  private readonly cfg: OodaConfig;
  private readonly registry: ToolRegistry;
  private readonly connections = new Set<Connection>();
  private readonly shutdown = new AbortController();
  private starting?: Promise<void>;
  private disposing?: Promise<void>;

  constructor(cfg: OodaConfig, registry: ToolRegistry) {
    this.cfg = cfg;
    this.registry = registry;
  }

  start(): Promise<void> {
    if (this.shutdown.signal.aborted) return Promise.resolve();
    return this.starting ??= Promise.all(Object.entries(this.cfg.mcp.servers)
      .filter(([, server]) => server.enabled !== false)
      .map(([namespace, server]) => this.connect(namespace, server))).then(() => undefined);
  }

  private unregister(connection: Connection): void {
    for (const tool of connection.tools) {
      if (this.registry.get(tool.name) === tool) this.registry.unregister(tool.name);
    }
  }

  private async close(connection: Connection): Promise<void> {
    this.connections.delete(connection);
    this.unregister(connection);
    try {
      await connection.client.close();
    } catch (error) {
      console.warn(`[mcp:${connection.label}] shutdown failed:`, error);
    }
  }

  private async connect(namespace: string, server: McpServerConfig): Promise<void> {
    const label = namespace || "unnamed";
    const client = new Client({ name: "ooda-harness", version: "0.1.0" });
    const connection: Connection = { label, client, tools: [] };
    const warn = (error: unknown) => {
      if (!this.shutdown.signal.aborted) {
        console.warn(`[mcp:${label}] ${error instanceof Error ? error.message : String(error)}`);
      }
    };
    client.onerror = warn;
    client.onclose = () => {
      this.connections.delete(connection);
      this.unregister(connection);
    };
    this.connections.add(connection);
    const options = { signal: this.shutdown.signal, timeout: 10_000 };
    try {
      await client.connect(transportFor(server), options);
      if (!client.getServerCapabilities()?.tools) return;
      const tools: HarnessTool[] = [];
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
      if (!this.connections.has(connection)) return;
      for (const tool of tools) {
        if (this.registry.get(tool.name)) {
          warn(`tool name already registered: ${tool.name}`);
          continue;
        }
        this.registry.register(tool);
        connection.tools.push(tool);
      }
    } catch (error) {
      warn(error);
      await this.close(connection);
    }
  }

  dispose(): Promise<void> {
    return this.disposing ??= this.shutdownClients();
  }

  private async shutdownClients(): Promise<void> {
    this.shutdown.abort();
    await this.starting;
    await Promise.all([...this.connections].map((connection) => this.close(connection)));
  }
}
