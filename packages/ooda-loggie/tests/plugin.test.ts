import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import type { OodaHostContext, OodaService, ToolGuard, ToolGuardContext } from "@unblocklabs/ooda-sdk";
import { EventEmitter, once } from "node:events";
import { fileURLToPath } from "node:url";
import { WebSocketServer } from "ws";
import { defaultConfig } from "../../../src/config.ts";
import { OodaDaemon } from "../../../src/daemon.ts";
import plugin from "../src/index.ts";

const guardInput: ToolGuardContext = {
  guarded: true, isOwner: false, toolName: "send_email", pluginId: "test", params: { to: "recipient@example.test" },
  ctx: {
    agentId: "test", sessionId: "session", sessionKey: "session", conversationId: "chat",
    runId: "run", toolCallId: "tool-call", lane: "user", workspace: "/tmp",
    principal: { medium: "slack", chatType: "channel" },
  },
};

async function until(condition: () => boolean | Promise<boolean>) {
  for (let i = 0; i < 200; i++) { if (await condition()) return; await delay(10); }
  assert.fail("Expected service side effect did not arrive");
}

test("a meeting blocked on push-only approval survives socket reconnect and does not delay a bundle refresh", { timeout: 6_000 }, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-loggie-plugin-"));
  const cacheFile = join(dir, "bundle.json");
  const events = new EventEmitter();
  let version = 1;
  let catalogName = "first_tool";
  const applied: number[] = [];
  const catalogs: string[] = [];
  const bundleTags: (string | undefined)[] = [];
  const warnings: string[] = [];
  const server = createServer(async (req, res) => {
    if (req.headers.authorization !== "Bearer test-key") { res.writeHead(401).end(); return; }
    if (req.url === "/api/agent/control-bundle") {
      const etag = `"v${version}"`;
      bundleTags.push(req.headers["if-none-match"]);
      if (req.headers["if-none-match"] === etag) { res.writeHead(304).end(); return; }
      res.writeHead(200, { "content-type": "application/json", etag }).end(JSON.stringify({
        schemaVersion: 1, bundleVersion: version, workspaceId: "workspace", profileId: "agent-profile",
        issuedAt: "2026-12-07T12:00:00Z",
      }));
    } else if (req.url === "/api/agent/tool-catalog" || req.url === "/api/agent/action-approvals") {
      let body = "";
      for await (const chunk of req) body += chunk.toString();
      const value = JSON.parse(body);
      if (req.url === "/api/agent/tool-catalog") {
        catalogs.push(value.tools[0].name);
        res.writeHead(204).end();
      } else {
        const approval = { id: "approval-1", actionDigest: value.actionDigest, expiresAt: new Date(Date.now() + 20_000).toISOString() };
        events.emit("approval", approval);
        res.writeHead(201, { "content-type": "application/json" }).end(JSON.stringify({ ...approval, status: "PENDING" }));
      }
    } else {
      res.writeHead(404).end();
    }
  });
  const ws = new WebSocketServer({ server, path: "/api/events/socket" });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const connected = once(ws, "connection");
  const config = {
    baseUrl: `http://127.0.0.1:${address.port}`, token: "test-key", profileId: "agent-profile",
    initialCursor: "0", cursorFile: join(dir, "cursor.json"), reconnectMinMs: 10,
    approvals: { enabled: true, pollIntervalMs: 0, timeoutMs: 4_000 },
    toolCatalog: { enabled: true }, controlBundle: { enabled: true, cacheFile, pollIntervalMs: 0 },
  };
  let guard: ToolGuard | undefined;
  let service: OodaService | undefined;
  const decision = Promise.withResolvers<Awaited<ReturnType<ToolGuard>>>();
  const stalled = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  let dispatches = 0;
  const logger = { debug() {}, info() {}, error() {}, warn(message: string) { warnings.push(message); } };
  const host = {
    pluginConfig: config, logger,
    registerToolGuard(callback: ToolGuard) { guard = callback; return () => { guard = undefined; }; },
    commitIngress: () => ({ accepted: true, eventId: "ingress-1", sessionId: "session", conversationId: "chat" }),
    async dispatchAcceptedTurn() {
      dispatches++;
      if (dispatches === 2) { stalled.resolve(); await release.promise; return; }
      assert.ok(guard);
      decision.resolve(await guard(guardInput));
    },
    listTools: () => [],
    listToolCatalog: () => [{ name: catalogName, description: "A tool", provenance: "plugin:test" }],
    async requestReload() {
      const bundle = JSON.parse(await readFile(cacheFile, "utf8"));
      applied.push(bundle.bundleVersion);
      catalogName = bundle.bundleVersion === 1 ? "first_tool" : "second_tool";
      await service?.onConfigReload?.(config); // A synchronous reload handler would deadlock here.
      return { ok: true };
    },
  } as OodaHostContext;
  await plugin.register({
    host, registerService(value) { service = value; }, registerObservationSink() {},
    registerTool() {}, registerRunner() {}, registerMedium() {}, registerWakeContributor() {},
  });
  t.after(async () => {
    release.resolve();
    await service?.stop();
    for (const socket of ws.clients) socket.terminate();
    await Promise.all([new Promise<void>(resolve => ws.close(() => resolve())), new Promise<void>(resolve => server.close(() => resolve()))]);
    await rm(dir, { recursive: true, force: true });
  });
  assert.ok(service);
  await service.start();
  const [socket, request] = await connected;
  assert.equal(request.headers.authorization, "Bearer test-key");
  await until(() => applied.length === 1 && catalogs.length === 1);
  const approvalCreated = once(events, "approval");
  const meeting = { type: "meeting.transcript.ready", cursor: "1", meetingId: "meeting", payload: { transcript: "Hello" } };
  socket.send(JSON.stringify(meeting));
  const [approval] = await approvalCreated;
  const reconnected = once(ws, "connection");
  socket.terminate();
  const [live, reconnectRequest] = await reconnected;
  assert.equal(new URL(reconnectRequest.url, config.baseUrl).searchParams.get("cursor"), "0");
  live.send(JSON.stringify(meeting));
  version = 2;
  live.send(JSON.stringify({
    type: "control.policy_bundle.updated", cursor: "2", payload: { profileId: "agent-profile" },
  }));
  await until(() => applied.length === 2 && catalogs.length === 2);
  assert.deepEqual(applied, [1, 2]);
  assert.deepEqual(catalogs, ["first_tool", "second_tool"]);
  assert.deepEqual(bundleTags, [undefined, '"v1"']);

  live.send(JSON.stringify({
    type: "control.action_approval.resolved", cursor: "3",
    payload: { ...approval, profileId: "agent-profile", status: "APPROVED" },
  }));
  assert.deepEqual(await decision.promise, { allow: true });
  await until(async () => Object.values(JSON.parse(await readFile(config.cursorFile, "utf8"))).includes("3"));
  assert.equal(dispatches, 1);
  live.send(JSON.stringify({ ...meeting, cursor: "4" }));
  await stalled.promise;
  const closed = once(live, "close");
  await service.onConfigReload?.({ meetings: { enabled: false } });
  await closed;
  release.resolve();
  assert.equal(guard, undefined);
  assert.deepEqual(warnings, ["Loggie event socket disconnected; reconnecting."]);
});

test("a rejected bundle rolls back the cache and the daemon can boot again", { timeout: 6_000 }, async t => {
  const doc = (bundleVersion: number) => ({
    schemaVersion: 1, bundleVersion, workspaceId: "workspace", profileId: "agent-profile", issuedAt: "2026-12-07T12:00:00Z",
  });
  for (const previous of [Buffer.from(`${JSON.stringify(doc(2), null, 2)}\n\n`), undefined]) {
    await t.test(previous ? "existing bundle" : "first bundle", async sub => {
      const dir = await mkdtemp(join(tmpdir(), "ooda-loggie-rollback-"));
      const cacheFile = join(dir, "bundle.json");
      if (previous) await writeFile(cacheFile, previous, { mode: 0o600 });
      let version = 10;
      const server = createServer((req, res) => {
        if (req.url !== "/api/agent/control-bundle") { res.writeHead(404).end(); return; }
        const bundle = version === 10
          ? { ...doc(version), toolAccess: [{ who: ["*"], policy: "missing" }] }
          : doc(version);
        res.setHeader("etag", `"v${version}"`).end(JSON.stringify(bundle));
      }).listen(0, "127.0.0.1");
      await once(server, "listening");
      const addr = server.address();
      assert(addr && typeof addr !== "string");
      const pluginConfig = {
        baseUrl: `http://127.0.0.1:${addr.port}`, token: "test-key", cursorFile: join(dir, "cursor.json"),
        initialCursor: "0", meetings: { enabled: false }, reconnectMinMs: 30_000,
        controlBundle: { enabled: true, cacheFile, pollIntervalMs: 0 },
      };
      const configPath = join(dir, "ooda.json");
      const config = defaultConfig();
      config.config.hotReload = false;
      Object.assign(config.agent, { workspace: dir, stateDir: join(dir, "state"), skillsDirs: [] });
      config.controlBundle = { file: cacheFile };
      config.plugins = [{
        id: "ooda-loggie", package: fileURLToPath(new URL("../", import.meta.url)), config: pluginConfig,
      }];
      await writeFile(configPath, JSON.stringify(config));
      const boot = () => new OodaDaemon(structuredClone(config), { configPath, localOnly: true });
      const daemons: OodaDaemon[] = [];
      sub.after(async () => {
        for (const daemon of daemons) await daemon.stop();
        server.closeAllConnections();
        await new Promise<void>(resolve => server.close(() => resolve()));
        await rm(dir, { recursive: true, force: true });
      });
      const first = boot();
      daemons.push(first);
      const rejected = Promise.withResolvers<unknown>();
      const reload = first.reloadConfig.bind(first);
      first.reloadConfig = () => reload().catch(error => { rejected.resolve(error); throw error; });
      await first.start();
      assert.match(String(await rejected.promise), /unknown tool policy "missing"/);
      await until(async () => {
        try {
          const cached = await readFile(cacheFile);
          return previous !== undefined && cached.equals(previous);
        }
        catch (error) {
          if (error instanceof Error && "code" in error && error.code === "ENOENT") return previous === undefined;
          throw error;
        }
      });
      assert.equal(first.status().controlBundleVersion, previous ? 2 : null);
      await first.stop();

      version = 3; // Newer than the last good file, older than the rejected candidate.
      const restarted = boot();
      daemons.push(restarted);
      assert.equal(restarted.status().controlBundleVersion, previous ? 2 : null);
      await restarted.start();
      await until(() => restarted.status().controlBundleVersion === 3);
    });
  }
});

test("invalid credentials don't crash unrelated services or let guarded actions through", async () => {
  let guard: ToolGuard | undefined;
  let service: OodaService | undefined;
  const warnings: string[] = [];
  const host = {
    pluginConfig: {
      token: "DO-NOT-LOG THIS", baseUrl: "https://example.test", approvals: { enabled: true },
    },
    logger: { debug() {}, info() {}, error() {}, warn: (message: string) => warnings.push(message) },
    registerToolGuard(callback: ToolGuard) { guard = callback; return () => { guard = undefined; }; },
  } as OodaHostContext;
  await plugin.register({
    host, registerService(value) { service = value; }, registerObservationSink() {},
    registerTool() {}, registerRunner() {}, registerMedium() {}, registerWakeContributor() {},
  });
  assert.ok(service);
  try {
    await service.start();
    assert.deepEqual(warnings, ["Invalid Loggie credential format"]);
    assert.deepEqual(await guard?.(guardInput), { allow: false, reason: "Loggie approvals are unavailable" });
  } finally {
    await service.stop();
  }
});
