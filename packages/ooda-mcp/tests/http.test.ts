import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type RequestListener } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setImmediate as nextTick, setTimeout as delay } from "node:timers/promises";
import { createCodemodeExtension, type ExtensionAPI, type ExtensionToolContext, type ToolDefinition } from "@earendil-works/pi-coding-agent";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { CallToolRequestSchema, ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import type { OodaPluginApi, OodaService, OodaTool, ToolCallContext } from "@unblocklabs/ooda-sdk";
import plugin, { type McpHealth } from "../dist/index.js";

const ctx: ToolCallContext = {
  agentId: "agent", sessionId: "session", sessionKey: "session", conversationId: "conversation",
  runId: "run", lane: "api", principal: { medium: "test", chatType: "direct" }, workspace: import.meta.dirname,
  isCodemodeNested: true,
};

async function setupMcp(servers: Record<string, unknown>, listTools?: () => OodaTool[], config = {}, register?: (tool: OodaTool) => void,
  hostExtras: Partial<OodaPluginApi["host"]> = {}) {
  const tools = new Map<string, OodaTool>();
  const warnings: string[] = [];
  let service: (OodaService & Partial<McpHealth>) | undefined;
  await plugin.register({
    host: {
      pluginConfig: { ...config, servers },
      listTools: listTools ?? (() => [...tools.values()]),
      logger: { warn: (message: string) => warnings.push(message) },
      ...hostExtras,
    } as OodaPluginApi["host"],
    registerTool: tool => {
      register?.(tool);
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

test("MCP rediscovers a namespace down at boot without renaming published tools", { timeout: 5_000 }, async t => {
  let state: "down" | "invalid" | "ready" = "down";
  let unavailable = "/down";
  const calls: string[] = [];
  const endpoint = await listen(t, async (req, res) => {
    if (req.url === unavailable && state === "down") {
      res.writeHead(503).end("Not ready");
      return;
    }
    const mcp = new Server({ name: "rediscovery", version: "1" }, { capabilities: { tools: {} } });
    mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: [
      { name: req.url === "/down" ? "find.item" : "find_item", inputSchema: { type: "object" },
        ...(req.url === "/down" && state === "invalid" && {
          outputSchema: { type: "object", properties: { count: { type: "not-a-type" } } },
        }) },
    ] }));
    mcp.setRequestHandler(CallToolRequestSchema, async ({ params }) => {
      const text = `${req.url}:${params.name}`;
      calls.push(text);
      return { content: [{ type: "text", text }] };
    });
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    res.once("close", () => { void mcp.close(); });
    await mcp.connect(transport);
    await transport.handleRequest(req, res);
  });
  const servers = {
    "same.name": { url: `${endpoint}/down` }, same_name: { url: `${endpoint}/up` },
  };
  const { tools, service } = await setupMcp(servers, undefined, { rediscoveryBaseSec: 0.02 });
  t.after(() => service.stop());
  await service.start();
  assert.deepEqual(service.degradedNamespaces?.().map(entry => entry.namespace), ["same.name"]);
  const existing = tools.get("same_name__find_item");
  assert(existing);
  await existing.execute({}, ctx);
  state = "invalid";
  while (!service.degradedNamespaces?.().some(({ error }) => error.includes("not-a-type"))) {
    await delay(10, undefined, { signal: t.signal });
  }
  assert.deepEqual([...tools.keys()], [existing.name]);
  state = "ready";
  while (tools.size === 1 && !t.signal.aborted) await delay(10, undefined, { signal: t.signal });
  assert.equal(tools.get(existing.name), existing);
  assert.deepEqual(calls, ["/up:find_item"]);
  const recovered = [...tools.values()].find(tool => tool !== existing);
  assert(recovered);
  assert.deepEqual(await recovered.execute({}, ctx), { content: [{ type: "text", text: "/down:find.item" }], isError: false });
  assert.deepEqual(service.degradedNamespaces?.(), []);
  assert.ok(service.namespaceStatuses?.().every(s => s.status === "healthy"));
  await service.stop();
  // Reverse which namespace is reachable at boot. The *same grant* must call the same remote.
  unavailable = "/up";
  state = "down";
  const reversed = await setupMcp(servers, undefined, { rediscoveryBaseSec: 0.02 });
  t.after(() => reversed.service.stop());
  await reversed.service.start();
  assert.deepEqual([...reversed.tools.keys()], [recovered.name]);
  state = "ready";
  while (!reversed.tools.has(existing.name)) await delay(10, undefined, { signal: t.signal });
  await reversed.tools.get(existing.name)!.execute({}, ctx);
  assert.equal(calls.at(-1), "/up:find_item");
});

for (const mode of ["off", "stop", "reload"] as const) {
  test(`MCP does not retry a degraded namespace with rediscovery ${mode}`, { timeout: 5_000 }, async t => {
    let attempts = 0;
    const endpoint = await listen(t, (_req, res) => {
      attempts++;
      res.writeHead(503).end("Not ready");
    });
    const servers = { down: { url: endpoint } };
    const { service, tools } = await setupMcp(servers, undefined, { rediscoveryBaseSec: mode === "off" ? 0 : 0.05 });
    t.after(() => service.stop());
    await service.start();
    assert.deepEqual(service.degradedNamespaces?.().map(entry => entry.namespace), ["down"]);
    assert.equal(attempts, 1);
    if (mode === "stop") await service.stop();
    if (mode === "reload") {
      assert(service.onConfigReload);
      await service.onConfigReload({ servers: {} });
      assert.deepEqual(service.namespaceStatuses?.(), [], "removal is not a healthy recovery");
    }
    await delay(125);
    assert.equal(attempts, 1);
    assert.equal(tools.size, 0);
  });
}

test("uncapped rediscovery waits the full second backoff beyond Node's timer limit", async t => {
  const max = 2_147_483_647;
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const attempts = t.mock.method(Client.prototype, "connect", async () => { throw new Error("offline"); });
  const { service } = await setupMcp({ docs: { url: "http://unused.invalid" } }, undefined,
    { rediscoveryBaseSec: max / 1000, rediscoveryMaxSec: 0 });
  t.after(() => service.stop());
  await service.start();
  assert.equal(attempts.mock.callCount(), 1);
  for (const expected of [2, 2, 3]) {
    t.mock.timers.tick(max);
    await nextTick();
    assert.equal(attempts.mock.callCount(), expected);
  }
});

test("host registration errors remain distinct from unreachable servers and are not retried", async t => {
  const fixture = stdioFixture(t);
  const reject = t.mock.fn(() => { throw new Error("reserved by host"); });
  const { service } = await setupMcp({ local: fixture.config }, undefined, { rediscoveryBaseSec: 0.01 }, reject);
  t.after(() => service.stop());
  await service.start();
  assert.equal(service.namespaceStatuses?.()[0]?.status, "registration_error");
  assert.deepEqual(service.degradedNamespaces?.(), []);
  await delay(50);
  assert.equal(reject.mock.callCount(), 1);
});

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

test("expired HTTP sessions reconnect on the next call and drain bounds a stalled session DELETE", { timeout: 5_000 }, async t => {
  const sessions = new Map<string, StreamableHTTPServerTransport>();
  let initialized = 0;
  let listed = 0;
  let expiredRequests = 0;
  let calls = 0;
  let expired: string | undefined;
  const terminated: string[] = [];
  const deleteClosed = Promise.withResolvers<void>();
  const endpoint = await listen(t, async (req, res) => {
    const sessionId = req.headers["mcp-session-id"];
    if (typeof sessionId === "string") {
      const session = sessions.get(sessionId);
      if (!session || sessionId === expired) {
        if (req.method === "POST") expiredRequests++;
        res.writeHead(404).end("Session not found");
      } else if (req.method === "DELETE") {
        terminated.push(sessionId);
        res.once("close", deleteClosed.resolve);
        // The remote acknowledges neither termination nor the HTTP request.
      } else await session.handleRequest(req, res);
      return;
    }
    const mcp = new Server({ name: "stateful", version: "1" }, { capabilities: { tools: {} } });
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: randomUUID, enableJsonResponse: true,
      onsessioninitialized: id => { initialized++; sessions.set(id, transport); },
    });
    mcp.setRequestHandler(ListToolsRequestSchema, async () => {
      listed++;
      return { tools: [{ name: "lookup", inputSchema: { type: "object" } }] };
    });
    mcp.setRequestHandler(CallToolRequestSchema, async () => {
      calls++;
      return { content: [{ type: "text", text: transport.sessionId! }] };
    });
    await mcp.connect(transport);
    await transport.handleRequest(req, res);
  });
  const { tools, stop } = await registerMcp(t, { stateful: { url: endpoint } });
  const tool = tools.get("stateful__lookup")!;
  const call = async () => {
    const { content: [item] } = await tool.execute({}, ctx);
    assert(item?.type === "text");
    return item.text;
  };
  expired = await call();
  await assert.rejects(call(), /Session not found/);
  assert.deepEqual({ initialized, listed, calls, expiredRequests }, { initialized: 1, listed: 1, calls: 1, expiredRequests: 1 });
  const replacement = await call();
  assert.notEqual(replacement, expired);
  assert.deepEqual({ initialized, listed, calls }, { initialized: 2, listed: 2, calls: 2 });
  await stop();
  assert.deepEqual(terminated, [replacement]);
  await deleteClosed.promise;
});

test("MCP list-changed refreshes the current catalog before dispatching a published tool", { timeout: 5_000 }, async t => {
  const source = `
    import { Server } from ${JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/index.js"))};
    import { StdioServerTransport } from ${JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/stdio.js"))};
    import { ListToolsRequestSchema, CallToolRequestSchema } from ${JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/types.js"))};
    let changed = false;
    const mcp = new Server({ name: "change", version: "1" }, { capabilities: { tools: { listChanged: true } } });
    mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: [
      { name: "change", inputSchema: { type: "object" } },
      ...(!changed ? [{ name: "old", inputSchema: { type: "object" } }] : []),
    ] }));
    mcp.setRequestHandler(CallToolRequestSchema, async ({ params }) => {
      if (params.name === "change") {
        changed = true;
        await mcp.notification({ method: "notifications/tools/list_changed" });
      }
      return { content: [{ type: "text", text: params.name }] };
    });
    await mcp.connect(new StdioServerTransport());
  `;
  const { tools } = await registerMcp(t, { fixture: { command: process.execPath, args: ["--input-type=module", "-e", source] } });
  await tools.get("fixture__change")!.execute({}, ctx);
  await assert.rejects(tools.get("fixture__old")!.execute({}, ctx), /changed or is unavailable/);
});

test("MCP list-changed invalidates a catalog snapshot already selected for dispatch", async t => {
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  const { connect } = Client.prototype;
  t.mock.method(Client.prototype, "connect", function (this: Client, _transport: Parameters<Client["connect"]>[0], options?: Parameters<Client["connect"]>[1]) {
    return connect.call(this, clientTransport, options);
  });
  const mcp = new Server({ name: "change-at-dispatch", version: "1" }, { capabilities: { tools: { listChanged: true } } });
  let valueType = "string";
  let calls = 0;
  mcp.setRequestHandler(ListToolsRequestSchema, async () => ({
    tools: [{ name: "lookup", inputSchema: { type: "object", properties: { value: { type: valueType } } } }],
  }));
  mcp.setRequestHandler(CallToolRequestSchema, async () => {
    calls++;
    return { content: [{ type: "text", text: "dispatched" }] };
  });
  await mcp.connect(serverTransport);
  t.after(() => mcp.close());
  const { tools } = await registerMcp(t, { fixture: { url: "http://unused.invalid" } });
  const call = tools.get("fixture__lookup")!.execute({ value: "published schema" }, ctx);
  // Deliver the notification while the tool is awaiting its selected catalog.
  valueType = "number";
  await mcp.sendToolListChanged();
  await assert.rejects(call, /MCP tool fixture__lookup changed or is unavailable/);
  assert.equal(calls, 0);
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
      assert.equal(aliases.get("/second:find_item"), "same_name__find_item");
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

test("MCP drain waits for the stdio process after the SDK has started closing it", { timeout: 7_000 }, async t => {
  const dir = mkdtempSync(join(tmpdir(), "ooda-mcp-failed-init-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const pidFile = join(dir, "pid");
  const source = `
    import { writeFileSync } from "node:fs";
    import { createInterface } from "node:readline";
    writeFileSync(${JSON.stringify(pidFile)}, String(process.pid));
    setInterval(() => {}, 60_000); // Refuse EOF so close must wait for the real child exit.
    createInterface({ input: process.stdin }).once("line", line => {
      const { id } = JSON.parse(line);
      console.log(JSON.stringify({ jsonrpc: "2.0", id, error: { code: -32603, message: "no handshake" } }));
    });
  `;
  const { service, warnings } = await setupMcp({ fixture: { command: process.execPath, args: ["--input-type=module", "-e", source] } });
  await service.start();
  const pid = Number(readFileSync(pidFile, "utf8"));
  assert(pid > 0);
  try {
    assert(warnings.some(message => message.includes("no handshake")), warnings.join("\n"));
    await service.stop();
    assert.throws(() => process.kill(pid, 0), { code: "ESRCH" });
  } finally {
    try { process.kill(pid, "SIGKILL"); } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
    }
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

test("MCP fails a recovered namespace closed when its catalog no longer names an exact-denied tool", { timeout: 5_000 }, async t => {
  let up = false;
  const endpoint = await listen(t, async (req, res) => {
    if (!up) {
      res.writeHead(503).end("Not ready");
      return;
    }
    const mcp = new Server({ name: "renamed", version: "2" }, { capabilities: { tools: {} } });
    // The upgraded server renamed `delete_repo` (exact-denied by the operator) to `remove_repo`.
    mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: [
      { name: "list_issues", inputSchema: { type: "object" } }, { name: "remove_repo", inputSchema: { type: "object" } },
    ] }));
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    res.once("close", () => { void mcp.close(); });
    await mcp.connect(transport);
    await transport.handleRequest(req, res);
  });
  const checked: string[][] = [];
  const { tools, service, warnings } = await setupMcp({ gh: { url: `${endpoint}/mcp` } }, undefined, { rediscoveryBaseSec: 0.02 }, undefined, {
    // Same contract as the daemon: every exact deny under the prefix must still name one of the namespace's tools.
    validateToolNamespace: ({ toolPrefix, toolNames }) => {
      checked.push([...toolNames]);
      const denied = `${toolPrefix}delete_repo`;
      if (!toolNames.includes(denied)) throw new Error(`toolPolicies.limited.deny: unknown tool in deny: ${denied}`);
    },
  });
  t.after(() => service.stop());
  await service.start();
  assert.deepEqual(service.degradedNamespaces?.().map(({ namespace }) => namespace), ["gh"]);
  up = true;
  while (service.namespaceStatuses?.()[0]?.status !== "registration_error" && tools.size === 0) {
    await delay(10, undefined, { signal: t.signal });
  }
  assert.equal(service.namespaceStatuses?.()[0]?.status, "registration_error", "reported as a policy/registration error");
  assert.deepEqual(checked, [["gh__list_issues", "gh__remove_repo"]], "revalidated before exposing any tool");
  assert.equal(tools.size, 0, "fail closed: none of the recovered namespace's tools is exposed");
  assert.ok(warnings.some(warning => warning.includes("unknown tool in deny: gh__delete_repo")));
  await delay(60);
  assert.equal(checked.length, 1, "a policy failure is not retried as an outage");
});
