import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer, type RequestListener } from "node:http";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createCodemodeExtension, type ExtensionAPI, type ExtensionToolContext, type ToolDefinition } from "@earendil-works/pi-coding-agent";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { CallToolRequestSchema, ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import type { OodaPluginApi, OodaService, OodaTool, ToolCallContext } from "@unblocklabs/ooda-sdk";
import plugin from "../dist/index.js";

const ctx: ToolCallContext = {
  agentId: "agent", sessionId: "session", sessionKey: "session", conversationId: "conversation",
  runId: "run", lane: "api", principal: { medium: "test", chatType: "direct" }, workspace: import.meta.dirname,
  isCodemodeNested: true,
};

async function registerMcp(t: TestContext, servers: Record<string, unknown>) {
  const tools = new Map<string, OodaTool>();
  const warnings: string[] = [];
  let service: OodaService | undefined;
  await plugin.register({
    host: {
      pluginConfig: { servers },
      listTools: () => [...tools.values()],
      logger: { warn: (message: string) => warnings.push(message) },
    } as OodaPluginApi["host"],
    registerTool: tool => {
      assert(!tools.has(tool.name), `duplicate tool: ${tool.name}`);
      tools.set(tool.name, tool);
    },
    registerService: value => { service = value; },
    registerMedium() {}, registerRunner() {}, registerWakeContributor() {}, registerObservationSink() {},
  });
  assert(service);
  const running = service;
  t.after(() => running.stop());
  await running.start();
  return { tools, warnings, stop: () => running.stop() };
}

async function listen(t: TestContext, handle: RequestListener) {
  const server = createServer(handle).listen(0, "127.0.0.1");
  t.after(() => new Promise<void>((resolve, reject) => {
    server.close(error => error ? reject(error) : resolve());
    server.closeAllConnections();
  }));
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");
  return `http://127.0.0.1:${address.port}`;
}

test("URL-only HTTP MCP exposes the server's schema and returns objects in QuickJS", async t => {
  const outputSchema = {
    type: "object" as const,
    properties: { rows: { type: "array", items: { type: "object", properties: { count: { type: "integer" } } } } },
    required: ["rows"],
  };
  const structuredContent = { rows: [{ count: 7 }] };
  const mcp = new Server({ name: "fixture", version: "1.0.0" }, { capabilities: { tools: {} } });
  mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: [
    { name: "lookup", inputSchema: { type: "object" }, outputSchema },
    { name: "plain", inputSchema: { type: "object" } },
  ] }));
  mcp.setRequestHandler(CallToolRequestSchema, async ({ params }) => params.name === "lookup"
    ? { content: [], structuredContent }
    : { content: [{ type: "text", text: "not structured" }], isError: true });
  const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: randomUUID, enableJsonResponse: true });
  await mcp.connect(transport);
  t.after(() => mcp.close());
  const endpoint = await listen(t, (req, res) => { void transport.handleRequest(req, res); });
  const { tools, warnings } = await registerMcp(t, { fixture: { url: `${endpoint}/mcp` } });
  const lookup = tools.get("fixture__lookup");
  const plain = tools.get("fixture__plain");
  assert(lookup && plain, warnings.join("\n"));
  assert.deepEqual(lookup.outputSchema, outputSchema);
  assert.equal(plain.outputSchema, undefined);
  assert.deepEqual(await plain.execute({}, ctx), {
    content: [{ type: "text", text: "not structured" }], isError: true,
  });

  let codemode: ToolDefinition | undefined;
  await createCodemodeExtension({ mode: "on", models: false })({
    getAllTools: () => [lookup],
    registerTool(tool) { codemode = tool; },
  } as ExtensionAPI);
  assert(codemode);
  const output = await codemode.execute("script", { code: `
    const result = await tools.fixture__lookup({});
    return "row count + 1 = " + (result.rows[0].count + 1);
  ` }, undefined, undefined, {
    tools: [lookup],
    sessionManager: { getBranch: () => [] },
    async executeTool(name, args, options) {
      assert.equal(name, lookup.name);
      assert.deepEqual(args, {});
      const result = await lookup.execute({}, { ...ctx, signal: options?.signal });
      assert.deepEqual(result.content, [{ type: "text", text: JSON.stringify(structuredContent) }]);
      return { toolCall: { id: "script/1" }, result, isError: result.isError === true };
    },
  } as ExtensionToolContext);
  const text = output.content.flatMap(item => item.type === "text" ? [item.text] : []).join("\n");
  assert(!output.isError, text);
  assert.match(text, /row count \+ 1 = 8/);
});

test("HTTP MCP aliases preserve colliding raw tools across discovery orders", async t => {
  const long = "x".repeat(70);
  const firstNames = ["find.item", "find_item", long + "a", long + "b", "plain", "filtered"];
  const secondNames = ["find_item"];
  let reverse = false;
  const endpoint = await listen(t, async (req, res) => {
    const primary = req.url === "/first";
    const names = primary ? firstNames : secondNames;
    const mcp = new Server({ name: "collision-fixture", version: "1" }, { capabilities: { tools: {} } });
    mcp.setRequestHandler(ListToolsRequestSchema, async () => {
      if (primary !== reverse) await delay(35);
      return { tools: (reverse ? names.toReversed() : names).map(name => ({ name, inputSchema: { type: "object" } })) };
    });
    mcp.setRequestHandler(CallToolRequestSchema, async ({ params }) => ({
      content: [{ type: "text", text: `${req.url}:${params.name}` }],
    }));
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    res.once("close", () => { void mcp.close(); });
    await mcp.connect(transport);
    await transport.handleRequest(req, res);
  });
  const servers = {
    "same.name": { url: `${endpoint}/first`, toolFilter: { exclude: ["filtered"] } },
    same_name: { url: `${endpoint}/second`, toolFilter: { include: ["find_item"] } },
  };
  const discover = async (config: typeof servers) => {
    const { tools, warnings, stop } = await registerMcp(t, config);
    try {
      assert.equal(tools.size, 6, warnings.join("\n"));
      const aliases = new Map<string, string>();
      for (const tool of tools.values()) {
        assert.match(tool.name, /^[A-Za-z0-9_-]{1,64}$/);
        const { content: [item] } = await tool.execute({}, ctx);
        assert(item?.type === "text");
        aliases.set(item.text, tool.name);
      }
      assert.deepEqual([...aliases.keys()].sort(), [
        ...firstNames.filter(name => name !== "filtered").map(name => `/first:${name}`), "/second:find_item",
      ].sort());
      assert.equal(aliases.get("/first:plain"), "same_name__plain");
      return aliases;
    } finally { await stop(); }
  };
  const aliases = await discover(servers);
  reverse = true;
  assert.deepEqual(await discover({ same_name: servers.same_name, "same.name": servers["same.name"] }), aliases);
});
