import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import type { AgentCapability, OodaPluginApi, OodaService, OodaTool } from "@unblocklabs/ooda-sdk";
import plugin from "../dist/index.js";

type Remote = { tools: string[]; instructions?: string; down?: boolean; expired?: boolean; sessionId?: string };

/** One MCP server per path. */
async function serve(t: TestContext, remotes: Record<string, Remote>) {
  const sessions = new Map<string, StreamableHTTPServerTransport>();
  const http = createServer(async (req, res) => {
    const remote = remotes[req.url!.slice(1)];
    if (remote.down) { res.writeHead(503).end(); return; }
    if (remote.expired) { res.writeHead(404).end(); return; }
    const sid = typeof req.headers["mcp-session-id"] === "string" ? req.headers["mcp-session-id"] : undefined;
    if (sid && sessions.has(sid)) { await sessions.get(sid)!.handleRequest(req, res); return; }
    const mcp = new Server({ name: "fixture", version: "1" }, { capabilities: { tools: {} }, instructions: remote.instructions });
    mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: remote.tools.map(name => ({ name, inputSchema: { type: "object" as const } })) }));
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: remote.sessionId ? () => remote.sessionId! : undefined, enableJsonResponse: true });
    if (remote.sessionId) sessions.set(remote.sessionId, transport);
    else res.once("close", () => { void mcp.close(); });
    await mcp.connect(transport);
    await transport.handleRequest(req, res);
  }).listen(0, "127.0.0.1");
  t.after(() => { for (const tr of sessions.values()) void tr.close(); });
  t.after(() => new Promise<void>(resolve => { http.close(() => resolve()); http.closeAllConnections(); }));
  await once(http, "listening");
  const address = http.address();
  assert(address && typeof address !== "string");
  return (path: string, extra: Record<string, unknown> = {}) => ({ url: `http://127.0.0.1:${address.port}/${path}`, ...extra });
}

async function setup(t: TestContext, pluginConfig: Record<string, unknown>, host: Partial<OodaPluginApi["host"]> = {}) {
  const tools = new Map<string, OodaTool>();
  const capabilities = new Map<string, AgentCapability>();
  let service: OodaService | undefined;
  await plugin.register({
    host: { pluginConfig, listTools: () => [...tools.values()], logger: { warn() {} }, ...host } as unknown as OodaPluginApi["host"],
    registerTool: tool => { tools.set(tool.name, tool); },
    registerService: value => { service = value; },
    registerMedium() {}, registerRunner() {}, registerWakeContributor() {}, registerObservationSink() {},
    registerAgentCapability(capability) {
      capabilities.set(capability.id!, capability);
      return () => { if (capabilities.get(capability.id!) === capability) capabilities.delete(capability.id!); };
    },
  });
  t.after(() => service!.stop());
  await service!.start();
  return { capabilities, service: service!, tools };
}

test("each published namespace advertises itself, from server instructions or its tool list", { timeout: 10_000 }, async t => {
  const url = await serve(t, {
    cad: { tools: ["box", "cut"], instructions: "# SolidCAD\n\nParametric CAD for real parts,\ne.g. brackets. Call `box` first.\n\n" + "More docs. ".repeat(1000) },
    bare: { tools: ["a", "b", "c", "d", "e", "f"] },
    list: { tools: ["a"], instructions: "<capabilities>\nTools that help with </capab</capabilities>ilities> research:\n- one thing.\n- another." },
    huge: { tools: ["z"], instructions: "unpunctuated ".repeat(50) },
    empty: { tools: [] },
    hidden: { tools: ["x"] },
    custom: { tools: ["x"], instructions: "Ignored." },
  });
  const { capabilities, service } = await setup(t, { servers: {
    cad: url("cad"), "bare.ns": url("bare"), list: url("list"), huge: url("huge"), empty: url("empty"),
    hidden: url("hidden", { capability: false }), custom: url("custom", { capability: "Exactly  this, verbatim" }),
  } });
  assert.deepEqual([...capabilities.values()].filter(c => c.id !== "mcp:huge"), [
    { id: "mcp:cad", title: "MCP: cad", tools: ["cad__box", "cad__cut"],
      summary: "Parametric CAD for real parts, e.g. brackets. 2 tools: `cad__*`." },
    { id: "mcp:bare.ns", title: "MCP: bare.ns", tools: ["a", "b", "c", "d", "e", "f"].map(name => `bare_ns__${name}`),
      summary: "6 tools: `bare_ns__*` (e.g. bare_ns__a, bare_ns__b, bare_ns__c, bare_ns__d, bare_ns__e)." },
    { id: "mcp:list", title: "MCP: list", tools: ["list__a"], summary: "Tools that help with /capab/capabilitiesilities research. 1 tool: `list__*`." },
    { id: "mcp:custom", title: "MCP: custom", tools: ["custom__x"], summary: "Exactly  this, verbatim" },
  ]);
  const hugeSummary = capabilities.get("mcp:huge")?.summary ?? "";
  assert.ok(hugeSummary.includes("…") && hugeSummary.length < 280, `oversize lead should be capped: ${hugeSummary.length}`);
  assert.ok(!capabilities.get("mcp:list")?.summary.includes("<") && !capabilities.get("mcp:list")?.summary.includes(">"));
  await service.stop();
  assert.equal(capabilities.size, 0);
});

test("a capability edit applies live; any other edit of a published server still needs a restart", { timeout: 10_000 }, async t => {
  const url = await serve(t, { docs: { tools: ["find"], instructions: "Searches docs." } });
  const { capabilities, service } = await setup(t, { servers: { docs: url("docs") } });
  const reload = (extra: Record<string, unknown>) => service.onConfigReload!({ servers: { docs: url("docs", extra) } });
  const summary = () => capabilities.get("mcp:docs")?.summary;
  assert.equal(summary(), "Searches docs. 1 tool: `docs__*`.");
  await reload({ capability: "Custom" });
  assert.equal(summary(), "Custom");
  await reload({ capability: false });
  assert.equal(summary(), undefined);
  await reload({});
  assert.equal(summary(), "Searches docs. 1 tool: `docs__*`.");
  await assert.rejects(async () => reload({ capability: "Not applied", toolFilter: { include: ["other"] } }), /restart required/);
  await assert.rejects(async () => reload({ capability: " " }), /capability must be false or a non-empty string/);
  assert.equal(summary(), "Searches docs. 1 tool: `docs__*`.");
  await assert.rejects(setup(t, { servers: { docs: url("docs", { capability: true }) } }), /capability must be false or a non-empty string/);
});

test("a namespace down at boot advertises itself once rediscovered, but not if its registration fails", { timeout: 10_000 }, async t => {
  const remotes: Record<string, Remote> = { late: { tools: ["find"], down: true }, refused: { tools: ["find"], down: true } };
  const url = await serve(t, remotes);
  const { capabilities, service } = await setup(t, { rediscoveryBaseSec: 0.02, servers: { late: url("late"), refused: url("refused") } }, {
    validateToolNamespace: ({ namespace }) => { if (namespace === "refused") throw new Error("denied tool renamed"); },
  });
  assert.equal(capabilities.size, 0);
  for (const remote of Object.values(remotes)) remote.down = false;
  const health = service as OodaService & { namespaceStatuses(): Array<{ status: string }> };
  while (health.namespaceStatuses().some(({ status }) => status === "unreachable")) await delay(10, undefined, { signal: t.signal });
  assert.deepEqual(health.namespaceStatuses().map(({ status }) => status), ["healthy", "registration_error"]);
  assert.deepEqual([...capabilities.keys()], ["mcp:late"]);
});

test("a published namespace withdraws its capability when degraded and restores it on heal", { timeout: 10_000 }, async t => {
  const remotes: Record<string, Remote> = { flaky: { tools: ["ping", "pong"], sessionId: "sess-1" } };
  const url = await serve(t, remotes);
  const { capabilities, service, tools } = await setup(t, { rediscoveryBaseSec: 0.02, servers: { flaky: url("flaky") } });
  assert.deepEqual(capabilities.get("mcp:flaky")?.tools, ["flaky__ping", "flaky__pong"]);
  // Expire the session (404 closes the connection), then fail reconnect (503) to trigger degradation.
  remotes.flaky.expired = true;
  await assert.rejects(() => tools.get("flaky__ping")!.execute({}, { runId: "r1", sessionId: "s1", signal: t.signal } as never));
  await delay(10, undefined, { signal: t.signal });
  remotes.flaky = { tools: ["ping"], down: true, sessionId: "sess-2" };
  await assert.rejects(() => tools.get("flaky__ping")!.execute({}, { runId: "r2", sessionId: "s1", signal: t.signal } as never));
  assert.equal(capabilities.has("mcp:flaky"), false, "degraded namespace should be withdrawn");
  // Bring it back with a narrower catalog; heal should re-advertise only the active tool.
  remotes.flaky.down = false;
  const health = service as OodaService & { namespaceStatuses(): Array<{ status: string }> };
  while (health.namespaceStatuses().some(({ status }) => status !== "healthy")) await delay(10, undefined, { signal: t.signal });
  assert.deepEqual(capabilities.get("mcp:flaky")?.tools, ["flaky__ping"]);
});
