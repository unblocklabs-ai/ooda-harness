import { createHash, randomBytes } from "node:crypto";
import { mkdtemp, rmdir, unlink, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Check } from "typebox/value";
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
