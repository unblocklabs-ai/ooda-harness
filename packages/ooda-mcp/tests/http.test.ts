import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { test } from "node:test";
import { createCodemodeExtension, type ExtensionAPI, type ExtensionToolContext, type ToolDefinition } from "@earendil-works/pi-coding-agent";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { CallToolRequestSchema, ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import type { OodaPluginApi, OodaService, OodaTool, ToolCallContext } from "@unblocklabs/ooda-sdk";
import plugin from "../dist/index.js";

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
  const server = createServer((req, res) => { void transport.handleRequest(req, res); });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");

  const tools = new Map<string, OodaTool>();
  const warnings: string[] = [];
  let service: OodaService | undefined;
  t.after(async () => {
    await service?.stop();
    await mcp.close();
    const closed = once(server, "close");
    server.close();
    server.closeAllConnections();
    await closed;
  });
  await plugin.register({
    host: {
      pluginConfig: { servers: { fixture: { url: `http://127.0.0.1:${address.port}/mcp` } } },
      listTools: () => [...tools.values()],
      logger: { warn: (message: string) => warnings.push(message) },
    } as OodaPluginApi["host"],
    registerTool: tool => tools.set(tool.name, tool),
    registerService: value => { service = value; },
    registerMedium() {}, registerRunner() {}, registerWakeContributor() {}, registerObservationSink() {},
  });
  assert(service);
  await service.start();
  const lookup = tools.get("fixture__lookup");
  const plain = tools.get("fixture__plain");
  assert(lookup && plain, warnings.join("\n"));
  assert.deepEqual(lookup.outputSchema, outputSchema);
  assert.equal(plain.outputSchema, undefined);
  const ctx: ToolCallContext = {
    agentId: "agent", sessionId: "session", sessionKey: "session", conversationId: "conversation",
    runId: "run", lane: "api", principal: { medium: "test", chatType: "direct" }, workspace: import.meta.dirname,
    isCodemodeNested: true,
  };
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
