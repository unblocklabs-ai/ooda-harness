import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type RequestListener } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createCodemodeExtension, type ExtensionAPI, type ExtensionToolContext, type ToolDefinition } from "@earendil-works/pi-coding-agent";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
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

async function setupMcp(servers: Record<string, unknown>, listTools?: () => OodaTool[]) {
  const tools = new Map<string, OodaTool>();
  const warnings: string[] = [];
  let service: OodaService | undefined;
  await plugin.register({
    host: {
      pluginConfig: { servers },
      listTools: listTools ?? (() => [...tools.values()]),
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
  return { tools, warnings, service };
}

async function registerMcp(t: TestContext, servers: Record<string, unknown>) {
  const { tools, warnings, service } = await setupMcp(servers);
  t.after(() => service.stop());
  await service.start();
  return { tools, warnings, stop: () => service.stop() };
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

function stdioFixture(t: TestContext) {
  const dir = mkdtempSync(join(tmpdir(), "ooda-mcp-lifecycle-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const replacement = join(dir, "replacement");
  const block = join(dir, "block");
  const pidFile = join(dir, "pid");
  const source = `
    import { existsSync, writeFileSync } from "node:fs";
    import { setTimeout as delay } from "node:timers/promises";
    import { Server } from ${JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/index.js"))};
    import { StdioServerTransport } from ${JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/stdio.js"))};
    import { ListToolsRequestSchema, CallToolRequestSchema } from ${JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/types.js"))};
    const { REPLACEMENT, BLOCK, PID_FILE } = process.env;
    const replaced = existsSync(REPLACEMENT);
    writeFileSync(replaced ? REPLACEMENT : PID_FILE, String(process.pid));
    while (replaced && existsSync(BLOCK)) await delay(5);
    const server = new Server({ name: "lifecycle", version: "1" }, { capabilities: { tools: {} } });
    const empty = { type: "object" };
    const schema = type => ({ type: "object", properties: { value: { type } } });
    const inputSchema = schema(replaced ? "number" : "string");
    const stable = { type: "object", properties: { a: { type: "string" }, b: { type: "number" } } };
    server.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: [
      { name: "disconnect", inputSchema: empty },
      { name: "stable", inputSchema: replaced ? { properties: { b: stable.properties.b, a: stable.properties.a }, type: "object" } : stable },
      { name: "input_changed", inputSchema },
      { name: "output_changed", inputSchema: empty, outputSchema: inputSchema },
      ...(!replaced ? [{ name: "removed", inputSchema: empty }] : []),
    ] }));
    server.setRequestHandler(CallToolRequestSchema, async ({ params }) => {
      if (params.name === "disconnect") process.exit(0);
      return { content: [{ type: "text", text: String(process.pid) }], structuredContent: { value: 9 } };
    });
    await server.connect(new StdioServerTransport());
  `;
  return {
    config: { command: process.execPath, args: ["--input-type=module", "-e", source],
      env: { REPLACEMENT: replacement, BLOCK: block, PID_FILE: pidFile } },
    pid: () => Number(readFileSync(pidFile, "utf8")),
    replacementPid: () => Number(readFileSync(replacement, "utf8")),
    replace: () => writeFileSync(replacement, ""),
    block: () => writeFileSync(block, ""),
    release: () => rmSync(block, { force: true }),
  };
}

test("MCP stops every client after host-side startup failure even if a close rejects", async t => {
  const first = stdioFixture(t);
  const second = stdioFixture(t);
  const startupFailure = new Error("host catalog unavailable");
  const clients = new Set<Client>();
  const { connect, close } = Client.prototype;
  t.mock.method(Client.prototype, "connect", function (this: Client, ...args: Parameters<Client["connect"]>) {
    clients.add(this);
    return connect.apply(this, args);
  });
  let failedClose = false;
  t.mock.method(Client.prototype, "close", async function (this: Client) {
    const fail = !failedClose;
    failedClose = true;
    await close.call(this);
    if (fail) throw new Error("fixture close failure");
  });
  const { service, warnings } = await setupMcp({ first: first.config, second: second.config }, () => {
    throw startupFailure;
  });
  try {
    await assert.rejects(Promise.resolve(service.start()), error => error === startupFailure);
    await service.stop();
    assert(warnings.some(message => message.includes("shutdown failed")));
    for (const pid of [first.pid(), second.pid()]) {
      assert.throws(() => process.kill(pid, 0), { code: "ESRCH" });
    }
  } finally {
    // Also reap the fixture if the service regresses and stop leaks it.
    await Promise.allSettled([...clients].map(client => close.call(client)));
  }
});

test("MCP reconnect permits unchanged contracts and rejects changed or missing tools", async t => {
  const fixture = stdioFixture(t);
  const { tools } = await registerMcp(t, { local: fixture.config });
  fixture.replace();
  const disconnect = tools.get("local__disconnect");
  const stable = tools.get("local__stable");
  assert(disconnect && stable);
  await assert.rejects(disconnect.execute({}, ctx), /connection closed/i);
  const replacementResult = await stable.execute({}, ctx);
  assert.notEqual(fixture.replacementPid(), fixture.pid());
  assert.deepEqual(replacementResult.content, [{ type: "text", text: String(fixture.replacementPid()) }]);
  for (const name of ["input_changed", "output_changed", "removed"]) {
    const tool = tools.get(`local__${name}`);
    assert(tool);
    await assert.rejects(tool.execute({}, ctx), /MCP tool .* changed or is unavailable/);
  }
});

test("MCP caller cancellation detaches without aborting shared reconnect", async t => {
  const fixture = stdioFixture(t);
  const { tools } = await registerMcp(t, { local: fixture.config });
  fixture.replace();
  fixture.block();
  const disconnect = tools.get("local__disconnect");
  const stable = tools.get("local__stable");
  assert(disconnect && stable);
  try {
    await assert.rejects(disconnect.execute({}, ctx), /connection closed/i);
    const controller = new AbortController();
    const reason = new Error("caller left");
    const cancelled = stable.execute({}, { ...ctx, signal: controller.signal });
    const outcome = cancelled.then(() => "completed", error => error);
    const live = stable.execute({}, ctx);
    void live.catch(() => {});
    // Wait for the replacement process to enter its deliberate handshake block.
    const deadline = AbortSignal.timeout(5_000);
    while (!fixture.replacementPid()) await delay(10, undefined, { signal: deadline });
    controller.abort(reason);
    assert.equal(await Promise.race([outcome, delay(1_000, "still waiting", { ref: false })]), reason);
    fixture.release();
    const result = await live;
    assert.deepEqual(result.content, [{ type: "text", text: String(fixture.replacementPid()) }]);
  } finally { fixture.release(); }
});
