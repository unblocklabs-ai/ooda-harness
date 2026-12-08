import assert from "node:assert/strict";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import {
  CallToolRequestSchema,
  ErrorCode,
  ListToolsRequestSchema,
  McpError,
} from "@modelcontextprotocol/sdk/types.js";
import { MAX_TIMER_MS } from "@unblocklabs/ooda-sdk";
import type { OodaPluginApi, OodaService, OodaTool, ToolCallContext } from "@unblocklabs/ooda-sdk";
import plugin from "../dist/index.js";

const ctx: ToolCallContext = {
  agentId: "agent",
  sessionId: "session",
  sessionKey: "session",
  conversationId: "conversation",
  runId: "run",
  lane: "api",
  principal: { medium: "test", chatType: "direct" },
  workspace: import.meta.dirname,
  isCodemodeNested: true,
};

interface WarningEntry {
  message: string;
  meta?: Record<string, unknown>;
}

async function setupMcpPlugin(pluginConfig: Record<string, unknown>) {
  const tools = new Map<string, OodaTool>();
  const warnings: WarningEntry[] = [];
  let service: OodaService | undefined;
  await plugin.register({
    host: {
      pluginConfig,
      listTools: () => [...tools.values()],
      logger: {
        debug() {},
        info() {},
        warn(message: string, meta?: Record<string, unknown>) {
          warnings.push({ message, meta });
        },
        error() {},
      },
    } as unknown as OodaPluginApi["host"],
    registerTool(tool) {
      assert(!tools.has(tool.name), `duplicate tool: ${tool.name}`);
      tools.set(tool.name, tool);
    },
    registerService(value) {
      service = value;
    },
    registerMedium() {},
    registerRunner() {},
    registerWakeContributor() {},
    registerObservationSink() {},
  });
  assert(service);
  return { tools, warnings, service };
}

async function registerInMemoryServer(
  t: TestContext,
  mcp: Server,
  pluginConfig: Record<string, unknown>,
  serverNamespace = "fixture",
) {
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  const { connect } = Client.prototype;
  let capturedClient: Client | undefined;
  t.mock.method(
    Client.prototype,
    "connect",
    function (
      this: Client,
      _transport: Parameters<Client["connect"]>[0],
      options?: Parameters<Client["connect"]>[1],
    ) {
      capturedClient = this;
      return connect.call(this, clientTransport, options);
    },
  );
  await mcp.connect(serverTransport);
  t.after(() => mcp.close());

  const servers = (pluginConfig.servers as Record<string, unknown> | undefined) ?? {
    [serverNamespace]: { url: "http://unused.invalid" },
  };
  const { tools, warnings, service } = await setupMcpPlugin({ ...pluginConfig, servers });
  t.after(() => service.stop());
  await service.start();
  return { tools, warnings, service, client: capturedClient!, clientTransport, serverTransport };
}

test("callTimeoutMs: 0 and startupTimeoutMs: 0 map to MAX_TIMER_MS, complete delayed calls, and honor ctx.signal abort", async t => {
  const observedTimeouts = new Map<string, number | undefined>();
  const { request } = Client.prototype;
  t.mock.method(
    Client.prototype,
    "request",
    function (
      this: Client,
      req: Parameters<Client["request"]>[0],
      schema: Parameters<Client["request"]>[1],
      options?: Parameters<Client["request"]>[2],
    ) {
      observedTimeouts.set(req.method, options?.timeout);
      return request.call(this, req, schema, options);
    },
  );

  let callCount = 0;
  const cancelledIds: Array<string | number> = [];
  const serverAborted = Promise.withResolvers<void>();

  const mcp = new Server({ name: "unlimited-fixture", version: "1.0.0" }, { capabilities: { tools: {} } });
  mcp.setRequestHandler(ListToolsRequestSchema, async () => ({
    tools: [
      { name: "slow_ok", inputSchema: { type: "object" } },
      { name: "wait_forever", inputSchema: { type: "object" } },
    ],
  }));
  mcp.setRequestHandler(CallToolRequestSchema, async ({ params }, extra) => {
    callCount++;
    if (params.name === "slow_ok") {
      await delay(60);
      return { content: [{ type: "text", text: "completed-after-delay" }] };
    }
    extra.signal.addEventListener("abort", () => serverAborted.resolve(), { once: true });
    await new Promise<void>(() => {});
    return { content: [] };
  });

  const { tools, clientTransport } = await registerInMemoryServer(t, mcp, {
    startupTimeoutMs: 0,
    callTimeoutMs: 0,
    servers: { fixture: { url: "http://unused.invalid" } },
  });
  const origSend = clientTransport.send.bind(clientTransport);
  clientTransport.send = (message, options) => {
    if ("method" in message && message.method === "notifications/cancelled") {
      const reqId = (message.params as { requestId?: string | number } | undefined)?.requestId;
      if (reqId !== undefined) cancelledIds.push(reqId);
    }
    return origSend(message, options);
  };

  // Startup initialize + tools/list must use MAX_TIMER_MS (not 60_000ms fallback, not 0).
  assert.equal(observedTimeouts.get("initialize"), MAX_TIMER_MS);
  assert.equal(observedTimeouts.get("tools/list"), MAX_TIMER_MS);

  // Delayed call with callTimeoutMs: 0 does NOT time out immediately and completes.
  const slowOk = tools.get("fixture__slow_ok")!;
  const completedTurnSignal = new AbortController();
  const res = await slowOk.execute({}, { ...ctx, signal: completedTurnSignal.signal });
  assert.equal(observedTimeouts.get("tools/call"), MAX_TIMER_MS);
  assert.deepEqual(res, { content: [{ type: "text", text: "completed-after-delay" }], isError: false });

  // Aborting a turn signal AFTER a call already completed must NOT send stale notifications/cancelled.
  completedTurnSignal.abort(new Error("later turn ended"));
  await delay(20);
  assert.deepEqual(cancelledIds, []);

  // Aborting ctx.signal while a callTimeoutMs: 0 call is in flight aborts promptly and cancels on server.
  const waitForever = tools.get("fixture__wait_forever")!;
  const callAbort = new AbortController();
  const inFlight = waitForever.execute({}, { ...ctx, signal: callAbort.signal });
  await delay(30);
  callAbort.abort(new Error("user cancelled"));

  await assert.rejects(inFlight, error => {
    assert(error instanceof McpError);
    assert.match(error.message, /user cancelled/);
    return true;
  });
  await Promise.race([
    serverAborted.promise,
    delay(1_000).then(() => { throw new Error("server never received abort/cancellation"); }),
  ]);
  assert.equal(callCount, 2, "aborted call must not be resent");
  assert.equal(cancelledIds.length, 1);
});

test("resetTimeoutOnProgress sends progressToken, resets timeout on progress notifications, and completes past callTimeoutMs", async t => {
  const seenTokens: Array<string | number | undefined> = [];
  const mcp = new Server({ name: "progress-fixture", version: "1.0.0" }, { capabilities: { tools: {} } });
  mcp.setRequestHandler(ListToolsRequestSchema, async () => ({
    tools: [{ name: "long_with_progress", inputSchema: { type: "object" } }],
  }));
  mcp.setRequestHandler(CallToolRequestSchema, async (_req, extra) => {
    const progressToken = extra._meta?.progressToken;
    seenTokens.push(progressToken);
    assert(progressToken !== undefined, "MCP client must attach _meta.progressToken when resetTimeoutOnProgress is true");
    // Total runtime ~200ms > callTimeoutMs (80ms), kept alive by progress ticks every 40ms.
    for (let step = 1; step <= 5; step++) {
      await delay(40);
      await extra.sendNotification({
        method: "notifications/progress",
        params: { progressToken, progress: step, total: 5 },
      });
    }
    return { content: [{ type: "text", text: "finished-with-progress" }] };
  });

  const { tools } = await registerInMemoryServer(t, mcp, {
    callTimeoutMs: 80,
    resetTimeoutOnProgress: true,
    servers: { fixture: { url: "http://unused.invalid" } },
  });

  const result = await tools.get("fixture__long_with_progress")!.execute({}, ctx);
  assert.deepEqual(result, { content: [{ type: "text", text: "finished-with-progress" }], isError: false });
  assert.equal(seenTokens.length, 1);
  assert.notEqual(seenTokens[0], undefined);
});

test("resetTimeoutOnProgress: false omits progressToken and times out at callTimeoutMs", async t => {
  let sawProgressToken: string | number | undefined = "sentinel";
  const mcp = new Server({ name: "no-progress-fixture", version: "1.0.0" }, { capabilities: { tools: {} } });
  mcp.setRequestHandler(ListToolsRequestSchema, async () => ({
    tools: [{ name: "slow", inputSchema: { type: "object" } }],
  }));
  mcp.setRequestHandler(CallToolRequestSchema, async (_req, extra) => {
    sawProgressToken = extra._meta?.progressToken;
    await delay(200);
    return { content: [{ type: "text", text: "too-late" }] };
  });

  // Verify per-server overrides take precedence over plugin-level defaults.
  const { tools } = await registerInMemoryServer(t, mcp, {
    callTimeoutMs: 10_000,
    resetTimeoutOnProgress: true,
    servers: {
      fixture: {
        url: "http://unused.invalid",
        callTimeoutMs: 60,
        resetTimeoutOnProgress: false,
      },
    },
  });

  await assert.rejects(tools.get("fixture__slow")!.execute({}, ctx), error => {
    assert(error instanceof McpError);
    assert.equal(error.code, ErrorCode.RequestTimeout);
    return true;
  });
  assert.equal(sawProgressToken, undefined);
});

test("maxTotalTimeoutMs caps a call even while progress notifications keep arriving", async t => {
  let callCount = 0;
  const serverCancelled = Promise.withResolvers<void>();
  const mcp = new Server({ name: "max-total-fixture", version: "1.0.0" }, { capabilities: { tools: {} } });
  mcp.setRequestHandler(ListToolsRequestSchema, async () => ({
    tools: [{ name: "endless_progress", inputSchema: { type: "object" } }],
  }));
  mcp.setRequestHandler(CallToolRequestSchema, async (_req, extra) => {
    callCount++;
    const progressToken = extra._meta?.progressToken;
    assert(progressToken !== undefined);
    extra.signal.addEventListener("abort", () => serverCancelled.resolve(), { once: true });
    for (let step = 1; step <= 40; step++) {
      if (extra.signal.aborted) return { content: [] };
      await delay(25);
      if (extra.signal.aborted) return { content: [] };
      await extra.sendNotification({
        method: "notifications/progress",
        params: { progressToken, progress: step },
      });
    }
    return { content: [{ type: "text", text: "should-not-finish" }] };
  });

  const { tools } = await registerInMemoryServer(t, mcp, {
    callTimeoutMs: 80,
    maxTotalTimeoutMs: 160,
    resetTimeoutOnProgress: true,
    servers: { fixture: { url: "http://unused.invalid" } },
  });

  const startedAt = performance.now();
  await assert.rejects(tools.get("fixture__endless_progress")!.execute({}, ctx), error => {
    assert(error instanceof McpError);
    assert.equal(error.code, ErrorCode.RequestTimeout);
    assert.match(error.message, /Maximum total timeout exceeded/);
    return true;
  });
  const elapsedMs = performance.now() - startedAt;
  assert(elapsedMs < 600, `expected maxTotalTimeoutMs to cap promptly, took ${elapsedMs}ms`);
  await Promise.race([
    serverCancelled.promise,
    delay(500).then(() => { throw new Error("server did not receive cancellation on maxTotalTimeoutMs"); }),
  ]);
  assert.equal(callCount, 1, "timed-out call must not be retried");
});

test("late response after timeout logs compact metadata only without leaking base64 or response body", async t => {
  const secretSentinel = "SECRET_SCREENSHOT_SENTINEL_DO_NOT_LOG";
  const fakePngBase64 = `iVBORw0KGgoAAAANSUhEUg${"A".repeat(120_000)}${secretSentinel}`;

  const mcp = new Server({ name: "late-response-fixture", version: "1.0.0" }, { capabilities: { tools: {} } });
  mcp.setRequestHandler(ListToolsRequestSchema, async () => ({
    tools: [{ name: "capture", inputSchema: { type: "object" } }],
  }));
  mcp.setRequestHandler(CallToolRequestSchema, async () => {
    // Wait until after the client times out; server ignores abort because we'll send raw response below.
    await delay(200);
    return { content: [{ type: "image", mimeType: "image/png", data: fakePngBase64 }] };
  });

  const { tools, warnings, serverTransport } = await registerInMemoryServer(
    t,
    mcp,
    {
      callTimeoutMs: 50,
      resetTimeoutOnProgress: false,
      servers: { desktop: { url: "http://unused.invalid" } },
    },
    "desktop",
  );

  await assert.rejects(tools.get("desktop__capture")!.execute({}, ctx), error => {
    assert(error instanceof McpError);
    assert.equal(error.code, ErrorCode.RequestTimeout);
    return true;
  });

  // Simulate a server that ignores notifications/cancelled and sends a huge late JSON-RPC response anyway.
  // Verify fast bounded prefix extraction never calls JSON.parse on the multi-hundred-KB payload.
  const origJsonParse = JSON.parse;
  const largeParseArgs: number[] = [];
  t.mock.method(JSON, "parse", (text: string, reviver?: Parameters<typeof JSON.parse>[1]) => {
    if (typeof text === "string" && text.length > 512) largeParseArgs.push(text.length);
    return origJsonParse(text, reviver);
  });

  await serverTransport.send({
    jsonrpc: "2.0",
    id: 42,
    result: {
      content: [{ type: "image", mimeType: "image/png", data: fakePngBase64 }],
    },
  });
  await delay(20);

  assert.deepEqual(largeParseArgs, [], "late-response formatting must not JSON.parse large payloads");

  const lateWarning = warnings.find(entry => entry.message.includes("Late response for unknown message ID"));
  assert(lateWarning, `expected sanitized late-response warning, got: ${JSON.stringify(warnings)}`);
  assert.match(lateWarning.message, /\[mcp:desktop\]/);
  assert.match(lateWarning.message, /id=42/);
  assert.match(lateWarning.message, /kind=result/);
  assert.match(lateWarning.message, /bytes=\d+/);
  assert.match(lateWarning.message, /error=Error/);
  assert(lateWarning.message.length < 256, `warning must be compact, got ${lateWarning.message.length} chars`);
  assert(!lateWarning.message.includes(secretSentinel), "warning leaked response sentinel");
  assert(!lateWarning.message.includes("iVBORw0KGgo"), "warning leaked base64 payload");

  const serializedMeta = JSON.stringify(lateWarning.meta ?? {});
  assert(!serializedMeta.includes(secretSentinel), "warning metadata leaked response sentinel");
  assert(!serializedMeta.includes("iVBORw0KGgo"), "warning metadata leaked base64 payload");
  assert.equal(lateWarning.meta?.server, "desktop");
  assert.equal(lateWarning.meta?.messageId, 42);
  assert.equal(lateWarning.meta?.responseKind, "result");
  assert(typeof lateWarning.meta?.responseBytes === "number" && lateWarning.meta.responseBytes > 120_000);
});

test("multi-page listTools retains output validators across all pages, supports format 'path' cleanly, and never mutates console.warn", async t => {
  const consoleWarnings: string[] = [];
  t.mock.method(console, "warn", (...args: unknown[]) => {
    consoleWarnings.push(args.map(String).join(" "));
  });
  const warnBeforeConnect = console.warn;

  const page1OutputSchema = {
    type: "object" as const,
    properties: {
      filePath: { type: "string", format: "path" },
      contact: { type: "string", format: "email" },
      count: { type: "integer" },
    },
    required: ["filePath", "contact", "count"],
  };
  const page2OutputSchema = {
    type: "object" as const,
    properties: {
      status: { type: "string" },
    },
    required: ["status"],
  };

  let revision = 1;
  const mcp = new Server(
    { name: "paged-validators", version: "1.0.0" },
    { capabilities: { tools: { listChanged: true } } },
  );
  mcp.setRequestHandler(ListToolsRequestSchema, async ({ params }) => {
    if (revision === 1) {
      if (!params?.cursor) {
        return {
          tools: [{ name: "page1_tool", inputSchema: { type: "object" }, outputSchema: page1OutputSchema }],
          nextCursor: "page-2",
        };
      }
      return {
        tools: [{ name: "page2_tool", inputSchema: { type: "object" }, outputSchema: page2OutputSchema }],
      };
    }
    // Revision 2 removes page1_tool and keeps page2_tool across 2 pages.
    if (!params?.cursor) {
      return {
        tools: [{ name: "page2_tool", inputSchema: { type: "object" }, outputSchema: page2OutputSchema }],
        nextCursor: "rev2-page-2",
      };
    }
    return {
      tools: [{ name: "page3_tool", inputSchema: { type: "object" }, outputSchema: page2OutputSchema }],
    };
  });

  mcp.setRequestHandler(CallToolRequestSchema, async ({ params }) => {
    const mode = (params.arguments as { mode?: string } | undefined)?.mode;
    if (params.name === "page1_tool") {
      if (mode === "valid") {
        return { content: [], structuredContent: { filePath: "/tmp/out.txt", contact: "a@b.com", count: 3 } };
      }
      if (mode === "bad-email") {
        return { content: [], structuredContent: { filePath: "/tmp/out.txt", contact: "not-an-email", count: 3 } };
      }
      return { content: [], structuredContent: { filePath: "/tmp/out.txt", contact: "a@b.com", count: "wrong-type" } };
    }
    if (mode === "valid") {
      return { content: [], structuredContent: { status: "ok" } };
    }
    return { content: [], structuredContent: { status: 999 } };
  });

  const { tools } = await registerInMemoryServer(t, mcp, {
    servers: { fixture: { url: "http://unused.invalid" } },
  });

  // Global console.warn must NEVER be mutated by AJV setup.
  assert.equal(console.warn, warnBeforeConnect, "createToolSchemaValidator must never mutate global console.warn");

  // Standard AJV warning for format: "path" must be suppressed cleanly.
  assert.deepEqual(
    consoleWarnings.filter(msg => msg.includes('unknown format "path"')),
    [],
    `unexpected AJV format warning: ${consoleWarnings.join("\n")}`,
  );

  const page1Tool = tools.get("fixture__page1_tool")!;
  const page2Tool = tools.get("fixture__page2_tool")!;
  assert(page1Tool && page2Tool);

  // Valid structured outputs pass on BOTH page 1 and page 2.
  const ok1 = await page1Tool.execute({ mode: "valid" }, ctx);
  assert.deepEqual(ok1.structuredContent, { filePath: "/tmp/out.txt", contact: "a@b.com", count: 3 });
  const ok2 = await page2Tool.execute({ mode: "valid" }, ctx);
  assert.deepEqual(ok2.structuredContent, { status: "ok" });

  // Invalid structured output on PAGE 1 MUST STILL BE REJECTED (would have been wiped by page 2 before fix!).
  await assert.rejects(page1Tool.execute({ mode: "bad-count" }, ctx), error => {
    assert(error instanceof McpError);
    assert.equal(error.code, ErrorCode.InvalidParams);
    assert.match(error.message, /Structured content does not match/);
    return true;
  });

  // Standard format checks (like "email") remain active on page 1 even with "path" registered.
  await assert.rejects(page1Tool.execute({ mode: "bad-email" }, ctx), error => {
    assert(error instanceof McpError);
    assert.equal(error.code, ErrorCode.InvalidParams);
    assert.match(error.message, /format "email"/);
    return true;
  });

  // Invalid structured output on PAGE 2 is also rejected.
  await assert.rejects(page2Tool.execute({ mode: "bad" }, ctx), error => {
    assert(error instanceof McpError);
    assert.equal(error.code, ErrorCode.InvalidParams);
    assert.match(error.message, /Structured content does not match/);
    return true;
  });

  // Trigger list_changed refresh: page1_tool is removed, page2_tool keeps validating cleanly, and console.warn stays untouched.
  revision = 2;
  await mcp.sendToolListChanged();
  await delay(10);

  const okAfterRefresh = await page2Tool.execute({ mode: "valid" }, ctx);
  assert.deepEqual(okAfterRefresh.structuredContent, { status: "ok" });
  await assert.rejects(page2Tool.execute({ mode: "bad" }, ctx), error => {
    assert(error instanceof McpError);
    assert.equal(error.code, ErrorCode.InvalidParams);
    assert.match(error.message, /Structured content does not match/);
    return true;
  });
  await assert.rejects(page1Tool.execute({ mode: "valid" }, ctx), /changed or is unavailable/);
  assert.equal(console.warn, warnBeforeConnect, "console.warn must remain untouched after refresh");
});

test("in-flight tool call validates against its dispatched v1 outputSchema even after list_changed refreshes to v2 mid-flight", async t => {
  const origConsoleWarn = console.warn;
  const v1Schema = {
    type: "object" as const,
    properties: {
      version: { const: "v1" },
      count: { type: "integer" },
    },
    required: ["version", "count"],
  };
  const v2Schema = {
    type: "object" as const,
    properties: {
      version: { const: "v2" },
      label: { type: "string" },
    },
    required: ["version", "label"],
  };
  const helperSchema = {
    type: "object" as const,
    properties: { ok: { type: "boolean" } },
    required: ["ok"],
  };

  let revision = 1;
  const validInFlightStarted = Promise.withResolvers<void>();
  const releaseValidInFlight = Promise.withResolvers<void>();
  const invalidInFlightStarted = Promise.withResolvers<void>();
  const releaseInvalidInFlight = Promise.withResolvers<void>();

  const mcp = new Server(
    { name: "pinned-validator-fixture", version: "1.0.0" },
    { capabilities: { tools: { listChanged: true } } },
  );
  mcp.setRequestHandler(ListToolsRequestSchema, async () => ({
    tools: [
      {
        name: "evolving",
        inputSchema: { type: "object" },
        outputSchema: revision === 1 ? v1Schema : v2Schema,
      },
      {
        name: "helper",
        inputSchema: { type: "object" },
        outputSchema: helperSchema,
      },
    ],
  }));
  mcp.setRequestHandler(CallToolRequestSchema, async ({ params }) => {
    if (params.name === "helper") {
      return { content: [], structuredContent: { ok: true } };
    }
    const mode = (params.arguments as { mode?: string } | undefined)?.mode;
    if (mode === "v1-valid") {
      validInFlightStarted.resolve();
      await releaseValidInFlight.promise;
      return { content: [], structuredContent: { version: "v1", count: 7 } };
    }
    invalidInFlightStarted.resolve();
    await releaseInvalidInFlight.promise;
    // Matches v2Schema, NOT v1Schema! Must still be rejected by pinned v1 validator.
    return { content: [], structuredContent: { version: "v2", label: "wrong-for-v1" } };
  });

  const { tools } = await registerInMemoryServer(t, mcp, {
    servers: { fixture: { url: "http://unused.invalid" } },
  });

  const evolving = tools.get("fixture__evolving")!;
  const helper = tools.get("fixture__helper")!;

  // Start two in-flight calls under catalog v1 before list_changed arrives.
  const validCall = evolving.execute({ mode: "v1-valid" }, ctx);
  const invalidCall = evolving.execute({ mode: "v1-invalid" }, ctx);
  await Promise.all([validInFlightStarted.promise, invalidInFlightStarted.promise]);

  // Switch server catalog to v2 and force refresh via helper tool while both calls are still in flight.
  revision = 2;
  await mcp.sendToolListChanged();
  await delay(10);
  const helperResult = await helper.execute({}, ctx);
  assert.deepEqual(helperResult.structuredContent, { ok: true });

  // Release both v1 in-flight responses now that catalog v2 is active.
  releaseValidInFlight.resolve();
  releaseInvalidInFlight.resolve();

  // v1-valid response succeeds even though v2 requires { version: "v2", label: string }.
  const validResult = await validCall;
  assert.deepEqual(validResult.structuredContent, { version: "v1", count: 7 });

  // v2-shaped response to a v1-dispatched call is REJECTED by the pinned v1 validator.
  await assert.rejects(invalidCall, error => {
    assert(error instanceof McpError);
    assert.equal(error.code, ErrorCode.InvalidParams);
    assert.match(error.message, /Structured content does not match/);
    return true;
  });

  // Subsequent dispatch rejects because evolving's outputSchema changed in v2.
  await assert.rejects(evolving.execute({ mode: "v1-valid" }, ctx), /changed or is unavailable/);
  assert.equal(console.warn, origConsoleWarn, "console.warn must never be mutated across reconnects/refreshes");
});

test("transport send rejections clean up Client _responseHandlers and _progressHandlers without leaking", async t => {
  const mcp = new Server({ name: "send-failure-fixture", version: "1.0.0" }, { capabilities: { tools: {} } });
  mcp.setRequestHandler(ListToolsRequestSchema, async () => ({
    tools: [{ name: "flaky", inputSchema: { type: "object" } }],
  }));
  mcp.setRequestHandler(CallToolRequestSchema, async () => ({
    content: [{ type: "text", text: "ok" }],
  }));

  const { tools, client, clientTransport } = await registerInMemoryServer(t, mcp, {
    resetTimeoutOnProgress: true,
    servers: { fixture: { url: "http://unused.invalid" } },
  });

  const flaky = tools.get("fixture__flaky")!;
  const origSend = clientTransport.send.bind(clientTransport);
  let failSend = true;
  clientTransport.send = (message, options) => {
    if (failSend && "method" in message && message.method === "tools/call") {
      return Promise.reject(new Error("simulated transport write failure"));
    }
    return origSend(message, options);
  };

  for (let i = 0; i < 5; i++) {
    await assert.rejects(flaky.execute({}, ctx), /simulated transport write failure/);
  }

  const internal = client as unknown as {
    _responseHandlers: Map<number, unknown>;
    _progressHandlers: Map<number, unknown>;
  };
  assert.equal(internal._responseHandlers.size, 0, "failed transport sends must not leak _responseHandlers");
  assert.equal(internal._progressHandlers.size, 0, "failed transport sends must not leak _progressHandlers");

  // Subsequent call once transport recovers still works cleanly.
  failSend = false;
  const recovered = await flaky.execute({}, ctx);
  assert.deepEqual(recovered, { content: [{ type: "text", text: "ok" }], isError: false });
});

test("rejects invalid timeout and resetTimeoutOnProgress config values", async () => {
  await assert.rejects(
    setupMcpPlugin({ callTimeoutMs: -1, servers: {} }),
    /callTimeoutMs must be a non-negative integer/,
  );
  await assert.rejects(
    setupMcpPlugin({ maxTotalTimeoutMs: 1.5, servers: {} }),
    /maxTotalTimeoutMs must be a non-negative integer/,
  );
  await assert.rejects(
    setupMcpPlugin({ resetTimeoutOnProgress: "true", servers: {} }),
    /resetTimeoutOnProgress must be a boolean/,
  );
});
