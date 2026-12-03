import assert from "node:assert/strict";
import { EventEmitter, once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { chromium, type Browser } from "playwright-core";
import type { OodaRunner, ToolCallContext, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import { BrowserManager, installLinuxDesktopLauncher } from "../packages/ooda-browser/src/manager.ts";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";

async function fixture(t: TestContext) {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-workspace-plugins-"));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir: dir, skillsDirs: [] });
  cfg.cron.enabled = false;
  cfg.api.enabled = false;
  cfg.api.socketPath = null;
  t.after(() => rm(dir, { recursive: true, force: true }));
  const context = (sessionId: string): ToolCallContext => ({
    agentId: cfg.agent.id, sessionId, sessionKey: `cli:${sessionId}`, conversationId: sessionId,
    runId: "run-test", lane: "cli", principal: { medium: "cli", chatType: "internal" }, workspace: dir,
  });
  return { cfg, dir, context };
}

function text(result: ToolExecutionResult): string {
  assert.notEqual(result.isError, true, JSON.stringify(result.content));
  const item = result.content[0];
  assert.equal(item?.type, "text");
  return item.text;
}

test("browser's named-profile setting leaves the desktop launcher on the dedicated main profile", async (t) => {
  const { dir } = await fixture(t);
  const cfg = {
    profiles: { work: { userDataDir: path.join(dir, "work profile"), cdpPort: 19223 } },
    defaultProfile: "work",
    executablePath: process.execPath,
  };
  const manager = new BrowserManager(cfg, path.join(dir, "unused.db"));
  assert.equal(manager.profiles().find((profile) => profile.default)?.name, "work");
  const previous = process.env.XDG_DATA_HOME;
  process.env.XDG_DATA_HOME = dir;
  try {
    const launcher = await installLinuxDesktopLauncher(cfg);
    assert.equal(launcher, path.join(dir, "applications", "ooda-chrome.desktop"));
    const exec = (await readFile(launcher, "utf8")).split("\n").find((line) => line.startsWith("Exec="));
    assert.ok(exec);
    assert.ok(exec.includes(`"--user-data-dir=${path.join(os.homedir(), ".ooda", "chrome-profile")}"`));
    assert.ok(exec.includes('"--remote-debugging-port=18800"'));
  } finally {
    if (previous === undefined) delete process.env.XDG_DATA_HOME;
    else process.env.XDG_DATA_HOME = previous;
    await manager.dispose();
  }
});

test("browser sessions cannot target each other's tabs on a shared Chrome profile, including after reconnect", async (t) => {
  const { cfg, dir, context } = await fixture(t);
  // The CDP surrogate represents one shared profile and has no concept of OODA ownership.
  const pages = new Map<string, CdpPage>();
  class CdpPage extends EventEmitter {
    readonly id = String(pages.size + 1);
    private currentUrl = "about:blank";
    url = () => this.currentUrl;
    title = async () => this.currentUrl;
    goto = async (url: string) => { this.currentUrl = url; };
    bringToFront = async () => {};
    setDefaultTimeout = () => {};
    isClosed = () => !pages.has(this.id);
    close = async () => {
      pages.delete(this.id);
      this.emit("close");
    };
  }
  const chrome = {
    pages: () => [...pages.values()],
    newPage: async () => {
      const page = new CdpPage();
      pages.set(page.id, page);
      return page;
    },
    newCDPSession: async (page: CdpPage) => ({
      send: async () => ({ targetInfo: { targetId: page.id } }),
      detach: async () => {},
    }),
  };
  t.mock.method(chromium, "connectOverCDP", async () => {
    const connection = new EventEmitter();
    let connected = true;
    return Object.assign(connection, {
      contexts: () => [chrome],
      isConnected: () => connected,
      close: async () => { connected = false; connection.emit("disconnected"); },
    }) as unknown as Browser;
  });

  const browserConfig = { mode: "attach", profiles: { main: { cdpUrl: "http://127.0.0.1:1", userDataDir: dir } } };
  cfg.plugins = [{ id: "ooda-browser", package: "@unblocklabs/ooda-browser", config: browserConfig }];
  let daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const exec = async (session: string, params: Record<string, unknown>) =>
    JSON.parse(text(await daemon.tools.execute("browser", params, context(session))));
  const [first, second] = await Promise.all([
    exec("session-a", { action: "navigate", url: "data:text/plain,A" }),
    exec("session-b", { action: "navigate", url: "data:text/plain,B" }),
  ]);
  assert.notEqual(first.targetId, second.targetId);
  const navigated = await exec("session-a", { action: "navigate", url: "data:text/plain,A2" });
  assert.equal(navigated.targetId, first.targetId);
  for (const [session, other] of [["session-a", second], ["session-b", first]] as const) {
    for (const action of ["focus", "close", "navigate"]) {
      await assert.rejects(exec(session, { action, targetId: other.targetId, url: "data:text/plain,wrong" }), /Unknown browser tab/);
    }
  }
  await daemon.stop();
  const coreDb = new DatabaseSync(path.join(dir, "ooda.db"), { readOnly: true });
  try {
    assert.equal(coreDb.prepare("SELECT name FROM sqlite_schema WHERE name = 'browser_state'").get(), undefined);
  } finally {
    coreDb.close();
  }
  const browserDb = new DatabaseSync(path.join(dir, "browser-state.db"), { readOnly: true });
  try {
    const row = browserDb.prepare("SELECT owned_tabs_json FROM browser_state WHERE profile = 'main'").get();
    assert.ok(typeof row?.owned_tabs_json === "string");
    assert.deepEqual(JSON.parse(row.owned_tabs_json), [
      { id: first.targetId, owner: "session-a", active: true },
      { id: second.targetId, owner: "session-b", active: true },
    ]);
  } finally {
    browserDb.close();
  }
  daemon = new OodaDaemon(cfg);
  await daemon.start();
  assert.deepEqual(await exec("session-a", { action: "tabs" }), [
    { targetId: first.targetId, url: "data:text/plain,A2", title: "data:text/plain,A2", active: true },
  ]);
  await exec("session-a", { action: "stop" });
  assert.deepEqual(await exec("session-b", { action: "tabs" }), [
    { targetId: second.targetId, url: "data:text/plain,B", title: "data:text/plain,B", active: true },
  ]);
  assert.deepEqual(await exec("session-a", { action: "tabs" }), []);
});

test("compiled MCP plugin discovers tools over stdio, preserves the input schema and stops its child", async (t) => {
  const { cfg, dir, context } = await fixture(t);
  const sdk = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/index.js"));
  const stdio = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/stdio.js"));
  const schemas = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/types.js"));
  const server = `
    import { Server } from ${sdk};
    import { StdioServerTransport } from ${stdio};
    import { ListToolsRequestSchema, CallToolRequestSchema } from ${schemas};
    const server = new Server({ name: "inline", version: "1" }, { capabilities: { tools: {} } });
    const echo = { name: "echo", inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] } };
    server.setRequestHandler(ListToolsRequestSchema, ({ params }) => params?.cursor
      ? { tools: [echo] }
      : { tools: [], nextCursor: "more" });
    server.setRequestHandler(CallToolRequestSchema, ({ params }) => ({
      content: [{ type: "text", text: JSON.stringify({ echoed: params.arguments.text, pid: process.pid }) }],
    }));
    await server.connect(new StdioServerTransport());
  `;
  cfg.plugins = [{ id: "ooda-mcp", package: "@unblocklabs/ooda-mcp", config: { startupTimeoutMs: 0, servers: {
    missing: { transport: "stdio", command: path.join(dir, "does-not-exist") },
    local: { transport: "stdio", command: process.execPath, args: ["--input-type=module", "-e", server] },
  } } }];
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const tool = daemon.tools.list().find((entry) => entry.name === "local.echo");
  assert.ok(tool);
  assert.deepEqual(tool.parameters, { type: "object", properties: { text: { type: "string" } }, required: ["text"] });
  const result = JSON.parse(text(await daemon.tools.execute("local.echo", { text: "hello MCP" }, context("session-a"))));
  assert.equal(result.echoed, "hello MCP");
  assert.ok(Number.isInteger(result.pid));
  await daemon.stop();
  assert.throws(() => process.kill(result.pid, 0), { code: "ESRCH" });
});

test("MCP startup deadline spans all discovery pages and does not publish partial results", async (t) => {
  const { cfg } = await fixture(t);
  const sdk = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/index.js"));
  const stdio = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/stdio.js"));
  const schemas = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/types.js"));
  const server = `
    import { setTimeout as delay } from "node:timers/promises";
    import { Server } from ${sdk};
    import { StdioServerTransport } from ${stdio};
    import { ListToolsRequestSchema } from ${schemas};
    const server = new Server({ name: "paged", version: "1" }, { capabilities: { tools: {} } });
    server.setRequestHandler(ListToolsRequestSchema, async ({ params }) => {
      const page = Number(params?.cursor ?? 0);
      await delay(300);
      return {
        tools: [{ name: 'page' + page, inputSchema: { type: 'object' } }],
        nextCursor: page < 4 ? String(page + 1) : undefined,
      };
    });
    await server.connect(new StdioServerTransport());
  `;
  cfg.plugins = [{ id: "ooda-mcp", package: "@unblocklabs/ooda-mcp", config: {
    startupTimeoutMs: 1100,
    servers: { paged: { transport: "stdio", command: process.execPath, args: ["--input-type=module", "-e", server] } },
  } }];
  const warn = t.mock.method(console, "warn", () => {});
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  assert.deepEqual(daemon.tools.list().filter(({ name }) => name.startsWith("paged.")), []);
  assert.ok(warn.mock.calls.some(({ arguments: [message] }) => /MCP startup timed out after 1100 ms/.test(String(message))));
  await daemon.stop();
});

interface OtlpSpan {
  name: string;
  traceId: string;
  spanId: string;
  parentSpanId?: string;
  attributes: Array<{ key: string; value: Record<string, string | boolean> }>;
  status: { code: number };
}

test("compiled OTLP observer posts related spans without content and reports collector failures", async (t) => {
  const { cfg, context } = await fixture(t);
  const packets: Array<{ body: string; url?: string; method?: string; token?: string | string[] }> = [];
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    packets.push({ body: Buffer.concat(chunks).toString("utf8"), url: req.url, method: req.method, token: req.headers["x-test-token"] });
    res.writeHead(503, { "content-type": "application/json" }).end("{}");
  }).listen(0, "127.0.0.1");
  t.after(() => new Promise<void>((resolve, reject) => { server.close((error) => error ? reject(error) : resolve()); }));
  await once(server, "listening");
  const addr = server.address();
  assert.ok(addr && typeof addr !== "string");
  cfg.plugins = [{ id: "ooda-otel", package: "@unblocklabs/ooda-otel", config: {
    endpoint: `http://127.0.0.1:${addr.port}/otlp/?tenant=fixture`, serviceName: "test-harness", headers: { "x-test-token": "token" },
  } }];
  const warn = t.mock.method(console, "warn", () => {});
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const runner: OodaRunner = {
    id: "otel-fixture",
    capabilities: {
      supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false,
      enforcesHarnessToolList: true, supportsImages: false,
    },
    async runTurn(req) {
      req.onEvent?.({ type: "tool_start", toolCallId: "tool1", toolName: "event_search", args: { query: "SENSITIVE_ARGS" } });
      req.onEvent?.({ type: "tool_end", toolCallId: "tool1", toolName: "event_search", isError: true, durationMs: 7, summary: "SENSITIVE_SUMMARY" });
      const child = { agentId: req.agentId, runId: "child1", childSessionId: "child-session", parentSessionId: req.sessionId, label: "SENSITIVE_LABEL" };
      daemon.engine.observe({ kind: "child_run", phase: "spawned", ...child, timestampMs: Date.now() });
      daemon.engine.observe({ kind: "child_run", phase: "completed", ...child, timestampMs: Date.now() });
      return {
        runId: req.runId, sessionId: req.sessionId, text: "SENSITIVE_RESULT", runner: this.id,
        model: "model", durationMs: 10, usage: { inputTokens: 23, outputTokens: 9, cacheReadTokens: 2 },
      };
    },
    async steer() { return false; },
    async abort() { return false; },
    async dispose() {},
  };
  daemon.engine.registerRunner(runner);
  const { principal, sessionKey } = context("session-a");
  await daemon.engine.runTurn({ sessionKey, principal, prompt: "SENSITIVE_PROMPT", runner: runner.id });
  await daemon.stop();

  assert.equal(packets.length, 1);
  const packet = packets[0];
  assert.equal(packet.method, "POST");
  assert.equal(packet.url, "/otlp/v1/traces?tenant=fixture");
  assert.equal(packet.token, "token");
  assert.doesNotMatch(packet.body, /SENSITIVE_/);
  const { resource, scopeSpans } = JSON.parse(packet.body).resourceSpans[0];
  assert.deepEqual(resource.attributes, [{ key: "service.name", value: { stringValue: "test-harness" } }]);
  const spans: OtlpSpan[] = scopeSpans[0].spans;
  const value = (span: OtlpSpan, key: string) => span.attributes.find((attribute) => attribute.key === key)?.value;
  const turn = spans.find((span) => span.name === "ooda.turn");
  const model = spans.find((span) => span.name === "ooda.model");
  const tool = spans.find((span) => span.name === "ooda.tool");
  const child = spans.find((span) => span.name === "ooda.child");
  assert.ok(turn && model && tool && child);
  for (const span of [model, tool, child]) {
    assert.equal(span.traceId, turn.traceId);
    assert.equal(span.parentSpanId, turn.spanId);
  }
  assert.deepEqual(value(model, "ooda.input_tokens"), { intValue: "23" });
  assert.deepEqual(value(tool, "ooda.tool_name"), { stringValue: "event_search" });
  assert.equal(tool.status.code, 2);
  const failure = warn.mock.calls.find(({ arguments: [message] }) => String(message).includes("OTLP export failed"));
  assert.deepEqual(failure?.arguments[1], { failedExports: 1, droppedSpans: 4, error: "HTTP 503" });
});

test("invalid OTLP config warns instead of preventing daemon startup", async (t) => {
  const { cfg } = await fixture(t);
  cfg.plugins = [{ id: "ooda-otel", package: "@unblocklabs/ooda-otel", config: { endpoint: "not a URL" } }];
  const warn = t.mock.method(console, "warn", () => {});
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  assert.ok(warn.mock.calls.some(({ arguments: [message] }) => /invalid config/i.test(String(message))));
  await daemon.stop();
});
