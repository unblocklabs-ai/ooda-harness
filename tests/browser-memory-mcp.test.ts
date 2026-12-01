import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import os from "node:os";
import path from "node:path";
import { test, type TestContext } from "node:test";
import { BrowserManager, installLinuxDesktopLauncher } from "../src/browser/manager.ts";
import { createBrowserTool } from "../src/browser/tool.ts";
import { defaultConfig } from "../src/config.ts";
import { HarnessEventBus } from "../src/core/events.ts";
import { McpManager } from "../src/mcp/client.ts";
import { MemoryManager } from "../src/memory/manager.ts";
import { createMemoryTools } from "../src/memory/tools.ts";
import { OtelExporter } from "../src/otel/exporter.ts";
import { StateDb } from "../src/store/db.ts";
import { ToolRegistry } from "../src/tools/registry.ts";
import type { ChildRunRecord, SessionRecord, ToolCallContext, ToolExecutionResult } from "../src/types.ts";

async function fixture(t: TestContext) {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-browser-memory-mcp-"));
  const cfg = defaultConfig();
  cfg.agent.workspace = path.join(dir, "workspace");
  cfg.agent.stateDir = path.join(dir, "state");
  cfg.agent.sessionsDir = path.join(dir, "sessions");
  await mkdir(cfg.agent.workspace);
  await mkdir(cfg.agent.sessionsDir);
  const ctx: ToolCallContext = {
    sessionId: "s-test", conversationKey: "cli:test", runId: "run-test",
    principal: { channel: "cli" }, workspace: cfg.agent.workspace,
  };
  t.after(() => rm(dir, { recursive: true, force: true }));
  return { cfg, dir, ctx };
}

function json(result: ToolExecutionResult) {
  assert.notEqual(result.isError, true, JSON.stringify(result.content));
  const item = result.content[0];
  assert.equal(item?.type, "text");
  return JSON.parse(item.text);
}

test("browser tool resolves main and named profiles, and the desktop shortcut shares main's profile", async (t) => {
  const { cfg, dir, ctx } = await fixture(t);
  const db = new StateDb(":memory:");
  cfg.browser.profiles = { work: { userDataDir: path.join(dir, "work profile"), cdpPort: 19223 } };
  cfg.browser.defaultProfile = "work";
  cfg.browser.mode = "attach";
  cfg.browser.enabled = false; // Status must not start or contact Chrome when disabled.
  cfg.browser.executablePath = process.execPath;
  const browser = new BrowserManager(cfg, db);
  t.after(async () => { await browser.dispose(); db.close(); });
  const registry = new ToolRegistry();
  registry.register(createBrowserTool(browser));

  const profiles = json(await registry.execute("browser", { action: "profiles" }, ctx));
  assert.deepEqual(profiles, [
    { name: "main", userDataDir: path.join(os.homedir(), ".ooda", "chrome-profile"), cdpPort: 18800, cdpUrl: "http://127.0.0.1:18800", default: false },
    { name: "work", userDataDir: path.join(dir, "work profile"), cdpPort: 19223, cdpUrl: "http://127.0.0.1:19223", default: true },
  ]);
  const status = json(await registry.execute("browser", { action: "status" }, ctx));
  assert.equal(status.profile, "work");
  assert.equal(status.mode, "attach");
  assert.equal(status.running, false);
  assert.equal(status.connected, false);

  const xdg = process.env.XDG_DATA_HOME;
  process.env.XDG_DATA_HOME = dir;
  try {
    const launcher = await installLinuxDesktopLauncher(cfg);
    assert.equal(launcher, path.join(dir, "applications", "ooda-chrome.desktop"));
    const contents = await readFile(launcher, "utf8");
    assert.ok(contents.startsWith("[Desktop Entry]\n"));
    const exec = contents.split("\n").find((line) => line.startsWith("Exec="));
    assert.ok(exec);
    assert.ok(exec.startsWith(`Exec="${process.execPath}" `));
    assert.ok(exec.includes(`"--user-data-dir=${path.join(os.homedir(), ".ooda", "chrome-profile")}"`));
    assert.ok(exec.includes('"--remote-debugging-port=18800"'));
  } finally {
    if (xdg === undefined) delete process.env.XDG_DATA_HOME;
    else process.env.XDG_DATA_HOME = xdg;
  }
});

test("memory tools rank documents, paginate reads and apply transcript scopes to both search and recall", async (t) => {
  const { cfg, dir, ctx } = await fixture(t);
  const db = new StateDb(":memory:");
  cfg.memory.workspaceFiles.push("knowledge/**/*.md");
  const memory = new MemoryManager(cfg, db);
  t.after(async () => { await memory.dispose(); db.close(); });
  const workspace = cfg.agent.workspace;
  await mkdir(path.join(workspace, "memory"));
  await mkdir(path.join(workspace, "knowledge"));
  await Promise.all([
    writeFile(path.join(workspace, "MEMORY.md"), "# Index\nOrchid.\nGeneral material of various ages; follow the references.\n"),
    writeFile(path.join(workspace, "memory", "notes.md"), "Orchid orchid orchid.\nSecond orchid note.\n"),
    writeFile(path.join(workspace, "knowledge", "facts.md"), "Catasetum <cultivation> reference.\n"),
    writeFile(path.join(dir, "outside.md"), "External sentinel\n"),
  ]);
  await symlink(path.join(dir, "outside.md"), path.join(workspace, "memory", "external.md"));

  async function session(id: string, chatType: string, text: string, parentSessionId: string | null = null) {
    const file = path.join(cfg.agent.sessionsDir, `${id}.jsonl`);
    await writeFile(file, [
      JSON.stringify({ type: "session", version: 3, id, cwd: workspace }),
      JSON.stringify({ type: "message", message: { role: "user", content: [{ type: "text", text }] } }),
      "{incomplete",
    ].join("\n"));
    const now = Date.now();
    const record: SessionRecord = {
      sessionId: id, conversationKey: `test:${id}`, sessionFile: file, backend: "pi", nativeSessionId: null,
      parentSessionId, channel: parentSessionId ? "subagent" : "slack", channelId: `C-${id}`, chatType,
      threadTs: null, title: null, createdAt: now, updatedAt: now,
    };
    db.upsertSession(record);
    return file;
  }
  const direct = await session("private", "direct", "Private dendrobium notes.");
  await session("child", "internal", "Dendrobium observations from a child", "private");
  const group = await session("group", "group", "Group dendrobium notes.");

  const registry = new ToolRegistry();
  registry.registerMany(createMemoryTools(memory));
  const exec = (name: string, params: Record<string, unknown> = {}) => registry.execute(`memory_${name}`, params, ctx);
  assert.equal(json(await exec("sync")).documents, 6);
  assert.equal(json(await exec("status")).documents, 6);
  const ranked = json(await exec("search", { query: "orchid" }));
  assert.deepEqual(ranked.map(({ path }: { path: string }) => path), ["memory/notes.md", "MEMORY.md"]);
  assert.match(ranked[0].snippet, /\[orchid\]/i);
  assert.ok(ranked[0].score > ranked[1].score);
  assert.equal(ranked[0].from, 1);
  assert.equal(ranked[0].to, 2);

  const first = json(await exec("get", { path: "MEMORY.md", lines: 2 }));
  assert.equal(first.text, "# Index\nOrchid.");
  assert.equal(first.nextFrom, 3);
  const second = json(await exec("get", { path: "MEMORY.md", from: first.nextFrom, lines: 2 }));
  assert.match(second.text, /^General material/);
  assert.equal(second.nextFrom, null);
  assert.equal((await exec("get", { path: "../outside.md" })).isError, true);
  assert.equal((await exec("get", { path: "memory/external.md" })).isError, true);

  const directHits = json(await exec("search", { query: "dendrobium", corpora: ["sessions"], scopes: ["direct"] }));
  assert.equal(directHits.length, 2);
  assert.ok(directHits.some((hit: { path: string; from: number; to: number }) => hit.path === direct && hit.from === 2 && hit.to === 2));
  assert.equal(json(await exec("get", { path: direct, from: 2, lines: 1 })).text, "user: Private dendrobium notes.");
  const recall = await memory.recallForPrompt("Catasetum horticulture?", ctx.principal);
  assert.match(recall ?? "", /^<memory_recall>\nknowledge\/facts\.md:1-1\n.*&lt;cultivation&gt;.*\n<\/memory_recall>$/);
  assert.match(await memory.recallForPrompt("dendrobium", ctx.principal) ?? "", /Private \[dendrobium\]/);

  cfg.memory.includeChannelScopes = ["workspace", "channel", "group"];
  assert.deepEqual(json(await exec("search", { query: "dendrobium", scopes: ["direct"] })), []);
  const remaining = json(await exec("search", { query: "dendrobium" }));
  assert.equal(remaining.length, 1);
  assert.equal(remaining[0].path, group);
  assert.equal((await exec("get", { path: direct })).isError, true);
  const filteredRecall = await memory.recallForPrompt("dendrobium", ctx.principal);
  assert.match(filteredRecall ?? "", /Group \[dendrobium\]/);
  assert.doesNotMatch(filteredRecall ?? "", /Private|observations/);
});

test("stdio MCP discovers namespaced tools over the protocol, executes and stops its server", async (t) => {
  const { cfg, dir, ctx } = await fixture(t);
  const SDK = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/index.js"));
  const stdio = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/stdio.js"));
  const schemas = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/types.js"));
  const server = `
    import { Server } from ${SDK};
    import { StdioServerTransport } from ${stdio};
    import { ListToolsRequestSchema, CallToolRequestSchema } from ${schemas};
    const server = new Server({ name: "inline", version: "1" }, { capabilities: { tools: {} } });
    const echo = { name: "echo", inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] } };
    server.setRequestHandler(ListToolsRequestSchema, () => ({ tools: [echo] }));
    server.setRequestHandler(CallToolRequestSchema, ({ params }) => ({
      content: [{ type: "text", text: JSON.stringify({ echoed: params.arguments.text, pid: process.pid }) }],
    }));
    await server.connect(new StdioServerTransport());
  `;
  cfg.mcp.servers = {
    missing: { transport: "stdio", command: path.join(dir, "does-not-exist") },
    local: { transport: "stdio", command: process.execPath, args: ["--input-type=module", "-e", server] },
  };
  const warning = t.mock.method(console, "warn", () => {});
  const registry = new ToolRegistry();
  const manager = new McpManager(cfg, registry);
  t.after(() => manager.dispose());
  await manager.start();
  assert.ok(warning.mock.calls.some(({ arguments: [message] }) => String(message).includes("[mcp:missing]")));
  assert.deepEqual(registry.names(), ["local.echo"]);
  const schema = registry.get("local.echo")?.parameters;
  assert.ok(schema && "required" in schema);
  assert.deepEqual(schema.required, ["text"]);
  const result = json(await registry.execute("local.echo", { text: "hello MCP" }, ctx));
  assert.equal(result.echoed, "hello MCP");
  assert.ok(Number.isInteger(result.pid));
  await manager.dispose();
  assert.equal(registry.get("local.echo"), undefined);
  assert.throws(() => process.kill(result.pid, 0), { code: "ESRCH" });
});

interface OtlpSpan {
  name: string;
  traceId: string;
  spanId: string;
  parentSpanId?: string;
  startTimeUnixNano: string;
  endTimeUnixNano: string;
  attributes: Array<{ key: string; value: Record<string, string | boolean> }>;
  status: { code: number };
}

test("OTLP sends related turn, tool and child spans without transcript content", async (t) => {
  const cfg = defaultConfig();
  const packets: Array<{ body: string; url?: string; method?: string; token?: string | string[] }> = [];
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    packets.push({ body: Buffer.concat(chunks).toString("utf8"), url: req.url, method: req.method, token: req.headers["x-test-token"] });
    res.writeHead(200, { "content-type": "application/json" }).end("{}");
  }).listen(0, "127.0.0.1");
  t.after(() => new Promise<void>((resolve, reject) => { server.close((error) => error ? reject(error) : resolve()); }));
  await once(server, "listening");
  const addr = server.address();
  assert.ok(addr && typeof addr !== "string");
  cfg.otel = { enabled: true, endpoint: `http://127.0.0.1:${addr.port}/`, serviceName: "test-harness", headers: { "x-test-token": "token" } };
  const bus = new HarnessEventBus();
  const exporter = new OtelExporter(cfg, bus);
  const principal = { channel: "cli" } as const;
  const runId = "r1", sessionId = "s1", conversationKey = "SENSITIVE_CONVERSATION";
  bus.emit("turn.started", { runId, sessionId, conversationKey, principal });
  bus.emit("turn.event", { runId, sessionId, event: { type: "delta", text: "SENSITIVE_DELTA" } });
  bus.emit("turn.event", { runId, sessionId, event: { type: "tool_start", toolCallId: "t1", toolName: "memory_search", args: { query: "SENSITIVE_ARGS" } } });
  const child: ChildRunRecord = {
    runId: "child1", childSessionId: "s2", parentSessionId: sessionId, label: "SENSITIVE_LABEL", task: "SENSITIVE_TASK",
    backend: "pi", model: "model", status: "running", slackChannel: null, slackThreadTs: null, slackCardTs: null,
    startedAt: Date.now(), endedAt: null, resultText: null, error: null,
  };
  bus.emit("child.spawned", { child });
  bus.emit("turn.started", { runId: "r2", sessionId: child.childSessionId, conversationKey, principal });
  bus.emit("turn.ended", { conversationKey, result: { runId: "r2", sessionId: child.childSessionId, text: "SENSITIVE_CHILD_TEXT", backend: "pi", model: "model", durationMs: 2 } });
  bus.emit("child.ended", { child: { ...child, endedAt: Date.now(), status: "completed", resultText: "SENSITIVE_CHILD_RESULT" } });
  bus.emit("turn.event", { runId, sessionId, event: { type: "tool_end", toolCallId: "t1", toolName: "memory_search", durationMs: 7, isError: true, summary: "SENSITIVE_SUMMARY" } });
  bus.emit("turn.ended", { conversationKey, result: {
    runId, sessionId, text: "SENSITIVE_RESULT", backend: "pi", model: "model", durationMs: 10,
    usage: { inputTokens: 23, outputTokens: 9, cacheReadTokens: 2 },
  } });
  await exporter.dispose();

  assert.equal(packets.length, 1);
  const packet = packets[0];
  assert.equal(packet.method, "POST");
  assert.equal(packet.url, "/v1/traces");
  assert.equal(packet.token, "token");
  assert.doesNotMatch(packet.body, /SENSITIVE_/);
  const { resource, scopeSpans } = JSON.parse(packet.body).resourceSpans[0];
  assert.deepEqual(resource.attributes, [{ key: "service.name", value: { stringValue: "test-harness" } }]);
  const spans: OtlpSpan[] = scopeSpans[0].spans;
  const value = (span: OtlpSpan, key: string) => span.attributes.find((attribute) => attribute.key === key)?.value;
  const turn = spans.find((span) => span.name === "ooda.turn" && value(span, "ooda.session_id")?.stringValue === "s1");
  const childTurn = spans.find((span) => span.name === "ooda.turn" && value(span, "ooda.session_id")?.stringValue === "s2");
  const tool = spans.find((span) => span.name === "ooda.tool");
  const childSpan = spans.find((span) => span.name === "ooda.child");
  assert.ok(turn && tool && childSpan && childTurn);
  assert.match(turn.traceId, /^[0-9a-f]{32}$/);
  assert.match(turn.spanId, /^[0-9a-f]{16}$/);
  assert.equal(tool.traceId, turn.traceId);
  assert.equal(tool.parentSpanId, turn.spanId);
  assert.equal(childSpan.parentSpanId, turn.spanId);
  assert.equal(childTurn.parentSpanId, childSpan.spanId);
  assert.equal(childTurn.traceId, turn.traceId);
  assert.ok(BigInt(tool.startTimeUnixNano) <= BigInt(tool.endTimeUnixNano));
  assert.deepEqual(value(turn, "ooda.backend"), { stringValue: "pi" });
  assert.deepEqual(value(turn, "ooda.input_tokens"), { intValue: "23" });
  assert.deepEqual(value(tool, "ooda.tool_name"), { stringValue: "memory_search" });
  assert.deepEqual(value(tool, "ooda.duration_ms"), { intValue: "7" });
  assert.deepEqual(value(tool, "ooda.is_error"), { boolValue: true });
  assert.equal(tool.status.code, 2);
});
