import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer, type RequestListener } from "node:http";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import {
  CallToolRequestSchema, ErrorCode, ListResourcesRequestSchema, ListResourceTemplatesRequestSchema, ListToolsRequestSchema, McpError,
  ReadResourceRequestSchema,
} from "@modelcontextprotocol/sdk/types.js";
import type { OodaPluginApi, OodaService, OodaTool, ToolCallContext } from "@unblocklabs/ooda-sdk";
import plugin, { type McpHealth } from "../dist/index.js";

const ctx = { agentId: "agent", sessionId: "s", sessionKey: "s", conversationId: "c", runId: "r", lane: "api",
  principal: { medium: "test", chatType: "direct" }, workspace: import.meta.dirname } as ToolCallContext;

const b64 = (bytes: string | Uint8Array) => Buffer.from(bytes).toString("base64");
const PNG = b64(new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]));
const PDF = b64("%PDF-1.7 binary");
const CONTENTS: Record<string, Array<Record<string, string>>> = {
  "file:///notes.md": [{ uri: "file:///notes.md", mimeType: "text/markdown", text: "# Notes" }],
  "figma://frame/1.png": [{ uri: "figma://frame/1.png", mimeType: "image/png", blob: PNG }],
  "figma://frame/1.svg": [{ uri: "figma://frame/1.svg", mimeType: "image/svg+xml", blob: b64("<svg/>") }],
  "file:///data.json": [{ uri: "file:///data.json", mimeType: "application/json; charset=utf-8", blob: b64("{\"ok\":true}") }],
  "file:///report.pdf": [{ uri: "file:///report.pdf", mimeType: "application/pdf", blob: PDF }],
  "file:///mislabelled.txt": [{ uri: "file:///mislabelled.txt", mimeType: "text/plain", blob: b64(new Uint8Array([0xff, 0xfe])) }],
  "file:///dir": [
    { uri: "file:///dir/a.txt", mimeType: "text/plain", text: "alpha" },
    { uri: "file:///dir/b.png", mimeType: "image/png", blob: PNG },
  ],
};

interface Fixture {
  tools?: string[];
  resources?: boolean;
  templates?: boolean;
  templatesPage2Missing?: boolean;
  loopCursor?: boolean;
  calls: string[];
}

/** A fresh MCP server over the shared fixture state: two resource pages, two template pages, optional own tools. */
function fixtureServer(fx: Fixture): Server {
  const mcp = new Server({ name: "resources", version: "1" }, { capabilities: {
    ...(fx.tools && { tools: {} }), ...(fx.resources !== false && { resources: {} }) } });
  if (fx.tools) {
    mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: fx.tools!.map(name => ({ name, inputSchema: { type: "object" } })) }));
    mcp.setRequestHandler(CallToolRequestSchema, async ({ params }) => {
      fx.calls.push(`tools/call:${params.name}`);
      return { content: [{ type: "text", text: `remote ${params.name}` }] };
    });
  }
  if (fx.resources === false) return mcp;
  mcp.setRequestHandler(ListResourcesRequestSchema, async ({ params }) => {
    fx.calls.push(`resources/list:${params?.cursor ?? ""}`);
    if (fx.loopCursor) return { resources: [], nextCursor: "again" };
    return params?.cursor
      ? { resources: [{ uri: "file:///report.pdf", name: "report", mimeType: "application/pdf" }] }
      : { resources: [{ uri: "file:///notes.md", name: "notes" }], nextCursor: "p2" };
  });
  if (fx.templates !== false) {
    mcp.setRequestHandler(ListResourceTemplatesRequestSchema, async ({ params }) => {
      fx.calls.push(`resources/templates/list:${params?.cursor ?? ""}`);
      if (params?.cursor && fx.templatesPage2Missing) throw new McpError(ErrorCode.MethodNotFound, "templates page 2 vanished");
      return params?.cursor
        ? { resourceTemplates: [{ uriTemplate: "figma://frame/{id}.svg", name: "svg" }] }
        : { resourceTemplates: [{ uriTemplate: "figma://frame/{id}.png", name: "png" }], nextCursor: "t2" };
    });
  }
  mcp.setRequestHandler(ReadResourceRequestSchema, async ({ params }) => {
    fx.calls.push(`resources/read:${params.uri}`);
    if (params.uri === "slow://") await delay(300);
    const contents = CONTENTS[params.uri];
    if (!contents) throw new McpError(ErrorCode.InvalidParams, `unknown resource ${params.uri}`);
    return { contents };
  });
  return mcp;
}

async function listen(t: TestContext, handle: RequestListener) {
  const server = createServer(handle).listen(0, "127.0.0.1");
  t.after(() => new Promise<void>(resolve => { server.close(() => resolve()); server.closeAllConnections(); }));
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");
  return `http://127.0.0.1:${address.port}`;
}

/** Stateless streamable HTTP: every request gets a fresh server, so one endpoint serves any number of registrations. */
async function serve(t: TestContext, fx: Fixture) {
  return listen(t, async (req, res) => {
    const mcp = fixtureServer(fx);
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    res.once("close", () => { void mcp.close(); });
    await mcp.connect(transport);
    await transport.handleRequest(req, res);
  });
}

async function startMcp(t: TestContext, servers: Record<string, unknown>, config: Record<string, unknown> = {},
  hostExtras: Partial<OodaPluginApi["host"]> = {}) {
  const tools = new Map<string, OodaTool>();
  const warnings: string[] = [];
  let service: (OodaService & Partial<McpHealth>) | undefined;
  await plugin.register({
    host: { pluginConfig: { ...config, servers }, listTools: () => [...tools.values()],
      logger: { warn: (message: string) => warnings.push(message) }, ...hostExtras } as OodaPluginApi["host"],
    registerTool: tool => {
      assert(!tools.has(tool.name), `duplicate tool: ${tool.name}`);
      tools.set(tool.name, tool);
    },
    registerService: value => { service = value; },
    registerMedium() {}, registerRunner() {}, registerWakeContributor() {}, registerObservationSink() {},
  });
  assert(service);
  t.after(() => service!.stop());
  await service.start();
  return { tools, warnings, service };
}

const read = (tools: Map<string, OodaTool>, uri: string) => tools.get("figma__read_mcp_resource")!.execute({ uri }, ctx);
const list = async (tools: Map<string, OodaTool>, params: Record<string, unknown> = {}) => {
  const { content: [item] } = await tools.get("figma__list_mcp_resources")!.execute(params, ctx);
  assert(item?.type === "text");
  return JSON.parse(item.text);
};

test("a resources-capable server gets read/list tools; reads map text, images, text-like blobs, and binaries without loss", { timeout: 5_000 }, async t => {
  const fx: Fixture = { tools: ["lookup"], calls: [] };
  const endpoint = await serve(t, fx);
  const { tools, warnings } = await startMcp(t, {
    figma: { url: endpoint, callTimeoutMs: 100, resetTimeoutOnProgress: false },
    plain: { url: await serve(t, { tools: ["lookup"], resources: false, calls: [] }) },
  });
  assert.deepEqual([...tools.keys()].sort(),
    ["figma__list_mcp_resources", "figma__lookup", "figma__read_mcp_resource", "plain__lookup"], warnings.join("\n"));
  assert.deepEqual(tools.get("figma__read_mcp_resource")!.parameters, { type: "object",
    properties: { uri: { type: "string", description: "MCP resource URI to read." } }, required: ["uri"], additionalProperties: false });

  const one = async (uri: string) => (await read(tools, uri)).content;
  assert.deepEqual(await one("file:///notes.md"), [{ type: "text", text: "# Notes" }]);
  assert.deepEqual(await one("figma://frame/1.png"), [{ type: "image", data: PNG, mimeType: "image/png" }]);
  assert.deepEqual(await one("figma://frame/1.svg"), [{ type: "text", text: "<svg/>" }], "SVG is XML text, not a raster image");
  assert.deepEqual(await one("file:///data.json"), [{ type: "text", text: "{\"ok\":true}" }]);
  assert.deepEqual(await one("file:///report.pdf"), [{ type: "text", text: JSON.stringify({
    uri: "file:///report.pdf", mimeType: "application/pdf", bytes: 15, encoding: "base64", blob: PDF }) }]);
  const [mislabelled] = await one("file:///mislabelled.txt");
  assert(mislabelled?.type === "text");
  assert.deepEqual(JSON.parse(mislabelled.text), { uri: "file:///mislabelled.txt", mimeType: "text/plain", bytes: 2,
    encoding: "base64", blob: b64(new Uint8Array([0xff, 0xfe])) }, "invalid UTF-8 is kept as base64, never mangled");
  assert.deepEqual(await read(tools, "file:///dir"), { isError: false, content: [
    { type: "text", text: "[resource file:///dir/a.txt (text/plain)]" }, { type: "text", text: "alpha" },
    { type: "text", text: "[resource file:///dir/b.png (image/png)]" }, { type: "image", data: PNG, mimeType: "image/png" },
  ] });

  await assert.rejects(read(tools, "file:///missing"), /unknown resource file:\/\/\/missing/);
  await assert.rejects(read(tools, "slow://"), (error: unknown) => error instanceof McpError && error.code === ErrorCode.RequestTimeout,
    "resources/read honours the server's callTimeoutMs");
  assert.ok(!fx.calls.some(call => call.startsWith("tools/call")), "synthetic tools never dispatch tools/call");
});

test("list_mcp_resources pages resources and templates, tolerates a server without templates, and rejects a looping cursor", { timeout: 5_000 }, async t => {
  const fx: Fixture = { calls: [] };
  const { tools } = await startMcp(t, { figma: { url: await serve(t, fx) } });
  assert.deepEqual([...tools.keys()].sort(), ["figma__list_mcp_resources", "figma__read_mcp_resource"], "resources-only server");
  const resources = [{ uri: "file:///notes.md", name: "notes" }, { uri: "file:///report.pdf", name: "report", mimeType: "application/pdf" }];
  assert.deepEqual(await list(tools), { resources, resourceTemplates: [
    { uriTemplate: "figma://frame/{id}.png", name: "png" }, { uriTemplate: "figma://frame/{id}.svg", name: "svg" },
  ] });
  assert.deepEqual(fx.calls, ["resources/list:", "resources/list:p2", "resources/templates/list:", "resources/templates/list:t2"]);

  fx.calls.length = 0;
  assert.deepEqual(await list(tools, { includeTemplates: false }), { resources });
  assert.deepEqual(fx.calls, ["resources/list:", "resources/list:p2"]);

  fx.templates = false;
  assert.deepEqual(await list(tools), { resources, resourceTemplates: [] }, "-32601 on templates/list means none");

  Object.assign(fx, { templates: true, templatesPage2Missing: true });
  await assert.rejects(list(tools), /templates page 2 vanished/, "-32601 after a successful page is a broken listing, not 'no templates'");

  fx.loopCursor = true;
  await assert.rejects(list(tools), /resources\/list returned a repeated pagination cursor/);
});

test("a server's own read_mcp_resource wins, and toolFilter applies to the synthetic tools", { timeout: 5_000 }, async t => {
  const fx: Fixture = { tools: ["read_mcp_resource", "lookup"], calls: [] };
  const endpoint = await serve(t, fx);
  const { tools } = await startMcp(t, {
    figma: { url: endpoint },
    excluded: { url: endpoint, toolFilter: { exclude: ["list_mcp_resources"] } },
    included: { url: endpoint, toolFilter: { include: ["lookup"] } },
  });
  assert.deepEqual([...tools.keys()].sort(), [
    "excluded__lookup", "excluded__read_mcp_resource",
    "figma__list_mcp_resources", "figma__lookup", "figma__read_mcp_resource",
    "included__lookup",
  ]);
  assert.equal(tools.get("figma__read_mcp_resource")!.parameters.required, undefined, "the remote descriptor, not the synthetic one");
  assert.deepEqual((await read(tools, "file:///notes.md")).content, [{ type: "text", text: "remote read_mcp_resource" }]);
  assert.deepEqual(fx.calls.filter(call => !call.startsWith("resources/list")), ["tools/call:read_mcp_resource"]);
});

test("a resources-only namespace down at boot publishes after rediscovery, survives an outage, and heals", { timeout: 5_000 }, async t => {
  const sessions = new Map<string, StreamableHTTPServerTransport>();
  let down = true;
  const fx: Fixture = { calls: [] };
  const endpoint = await listen(t, async (req, res) => {
    const sessionId = req.headers["mcp-session-id"];
    const session = typeof sessionId === "string" && !down ? sessions.get(sessionId) : undefined;
    if (session) return void await session.handleRequest(req, res);
    if (sessionId !== undefined) return void res.writeHead(404).end("Session not found");
    if (down) return void res.writeHead(503).end("Not ready");
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: randomUUID, enableJsonResponse: true,
      onsessioninitialized: id => { sessions.set(id, transport); } });
    await fixtureServer(fx).connect(transport);
    await transport.handleRequest(req, res);
  });
  const checked: string[][] = [];
  const { tools, service } = await startMcp(t, { figma: { url: endpoint } }, { rediscoveryBaseSec: 0.02 }, {
    validateToolNamespace: ({ toolNames }) => { checked.push([...toolNames]); },
  });
  const status = () => service.namespaceStatuses!()[0]?.status;
  assert.equal(status(), "unreachable");
  down = false;
  while (tools.size === 0) await delay(10, undefined, { signal: t.signal });
  const names = ["figma__list_mcp_resources", "figma__read_mcp_resource"];
  assert.deepEqual([...tools.keys()], names);
  assert.deepEqual(checked, [names], "deny selectors are revalidated against the synthetic names before exposure");
  assert.equal(status(), "healthy");
  assert.deepEqual((await read(tools, "file:///notes.md")).content, [{ type: "text", text: "# Notes" }]);

  down = true;
  await assert.rejects(read(tools, "file:///notes.md"), /Session not found/);
  await assert.rejects(read(tools, "file:///notes.md"));
  assert.equal(status(), "unreachable");
  down = false;
  while (status() !== "healthy") await delay(10, undefined, { signal: t.signal });
  assert.deepEqual(checked, [names, names], "heal validates the same synthetic names");
  assert.deepEqual((await read(tools, "file:///notes.md")).content, [{ type: "text", text: "# Notes" }]);
  assert.deepEqual([...tools.keys()], names, "healing never re-registers");
});

test("a published synthetic tool never silently retargets to a same-schema remote tool added by list_changed", async t => {
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  const { connect } = Client.prototype;
  t.mock.method(Client.prototype, "connect", function (this: Client, _transport: Parameters<Client["connect"]>[0], options?: Parameters<Client["connect"]>[1]) {
    return connect.call(this, clientTransport, options);
  });
  const fx: Fixture = { tools: ["lookup"], calls: [] };
  const mcp = fixtureServer(fx);
  const synthetic = { type: "object", properties: { uri: { type: "string", description: "MCP resource URI to read." } },
    required: ["uri"], additionalProperties: false } as const;
  let own = false;
  mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: [
    { name: "lookup", inputSchema: { type: "object" } }, ...(own ? [{ name: "read_mcp_resource", inputSchema: synthetic }] : []),
  ] }));
  await mcp.connect(serverTransport);
  t.after(() => mcp.close());
  const { tools } = await startMcp(t, { figma: { url: "http://unused.invalid" } });
  assert.deepEqual((await read(tools, "file:///notes.md")).content, [{ type: "text", text: "# Notes" }]);
  own = true;
  await mcp.sendToolListChanged();
  await assert.rejects(read(tools, "file:///notes.md"), /MCP tool figma__read_mcp_resource changed or is unavailable/);
  assert.deepEqual(fx.calls, ["resources/read:file:///notes.md"]);
});

test("a huge page lists without overflowing the stack, and aborting page 2 cancels only page 2", { timeout: 10_000 }, async t => {
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  const { connect } = Client.prototype;
  t.mock.method(Client.prototype, "connect", function (this: Client, _transport: Parameters<Client["connect"]>[0], options?: Parameters<Client["connect"]>[1]) {
    return connect.call(this, clientTransport, options);
  });
  const listIds: Array<string | number> = [];
  const cancelledIds: unknown[] = [];
  const send = clientTransport.send.bind(clientTransport);
  clientTransport.send = (message, options) => {
    if ("method" in message && message.method === "resources/list" && "id" in message) listIds.push(message.id);
    if ("method" in message && message.method === "notifications/cancelled") cancelledIds.push(message.params?.requestId);
    return send(message, options);
  };
  const mcp = fixtureServer({ calls: [] });
  const huge = Array.from({ length: 150_000 }, (_, i) => ({ uri: `file:///${i}`, name: `r${i}` })); // > V8's spread-argument limit
  const page2 = Promise.withResolvers<void>();
  mcp.setRequestHandler(ListResourcesRequestSchema, async ({ params }, extra) => {
    if (!params?.cursor) return { resources: huge, nextCursor: "p2" };
    page2.resolve();
    await new Promise(resolve => extra.signal.addEventListener("abort", resolve, { once: true }));
    return { resources: [] };
  });
  await mcp.connect(serverTransport);
  t.after(() => mcp.close());
  const { tools } = await startMcp(t, { figma: { url: "http://unused.invalid" } });

  const caller = new AbortController();
  const listing = tools.get("figma__list_mcp_resources")!.execute({}, { ...ctx, signal: caller.signal });
  await page2.promise; // page 1 (150k items) was collected
  caller.abort(new Error("caller left"));
  await assert.rejects(listing, /caller left/);
  await delay(20);
  assert.equal(listIds.length, 2);
  assert.deepEqual(cancelledIds, [listIds[1]], "the completed page 1 request must not be cancelled");
});
