import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { OodaLogger, ToolGuardContext } from "@unblocklabs/ooda-sdk";
import { WebSocketServer, type WebSocket } from "ws";
import { Approvals } from "../src/approvals.ts";
import { resolveAuth } from "../src/auth.ts";
import { parseConfig } from "../src/config.ts";
import { LoggieSocket } from "../src/socket.ts";

const token = "numericTestCredential123";
const logger: OodaLogger = { debug() {}, info() {}, warn() {}, error() {} };
const endpoint = "/api/agent/action-approvals";
const expiresSoon = () => new Date(Date.now() + 10_000).toISOString();

function guardedCall(params: Record<string, unknown> = {}, signal?: AbortSignal): ToolGuardContext {
  return {
    toolName: "notify", pluginId: "test", params, guarded: true, isOwner: false, policyName: "external",
    ctx: {
      agentId: "agent", sessionId: "session", sessionKey: "session", conversationId: "conv",
      runId: "run", toolCallId: "call", lane: "user", workspace: "/tmp", signal,
      principal: { medium: "slack", chatType: "channel", personId: "person" },
    },
  };
}

async function fixture(
  t: TestContext, handler: (req: IncomingMessage, res: ServerResponse) => Promise<void>,
  settings: Record<string, unknown> = {},
) {
  const home = await mkdtemp(join(tmpdir(), "ooda-loggie-approval-test-"));
  const errors: unknown[] = [];
  const server = createServer((req, res) => {
    void handler(req, res).catch((error) => {
      errors.push(error);
      res.destroy();
    });
  });
  const abort = new AbortController();
  t.after(async () => {
    abort.abort();
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await rm(home, { recursive: true, force: true });
    assert.deepEqual(errors, []);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");
  const config = parseConfig({
    token, baseUrl: `http://127.0.0.1:${address.port}`, initialCursor: "0",
    approvals: { enabled: true, pollIntervalMs: 10, timeoutMs: 2_000, ...settings },
  }, home);
  const client = await resolveAuth(config, { home, env: {} });
  const approvals = new Approvals(client, config.approvals, abort.signal);
  return { approvals, server, config, client, abort };
}

async function posted(req: IncomingMessage): Promise<Record<string, unknown>> {
  assert.equal(req.url, endpoint);
  assert.equal(req.headers.authorization, `Bearer ${token}`);
  assert.equal(req.method, "POST");
  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(chunk);
  const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  assert.equal(body.idempotencyKey, req.headers["idempotency-key"]);
  return body;
}

function json(res: ServerResponse, value: unknown): void {
  res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(value));
}

test("socket approval received before the POST reply authorizes only the exact action once", { timeout: 5_000 }, async t => {
  const pushed = Promise.withResolvers<void>();
  let socket: WebSocket;
  let requestCount = 0;
  const data = {
    command: "/usr/bin/notify --script private-script-body",
    to: "safe@example.test",
    url: "https://user:pass@example.test/path/private-query?secret=private-query",
    text: "private-paste",
    fileContents: "private-file",
    z: { password: "a private password", key: "safe name" },
    nested: [`Bearer opaqueBearer password='password with spaces' loggie_sk_secret ${token}`, { subject: "Review" }],
  };
  // The service must see the complete canonical digest without receiving the raw parameters.
  const canonical = `{"params":${JSON.stringify({
    command: data.command, fileContents: data.fileContents, nested: data.nested, text: data.text,
    to: data.to, url: data.url, z: { key: data.z.key, password: data.z.password },
  })},"toolName":"notify"}`;
  const expectedDigest = createHash("sha256").update(canonical).digest("hex");
  const keys = new Set<unknown>();
  const { approvals, server, config, client, abort } = await fixture(t, async (req, res) => {
    const body = await posted(req);
    keys.add(body.idempotencyKey);
    requestCount++;
    assert.equal(body.actionDigest, expectedDigest);
    assert.deepEqual(body.previewMetadata, {
      toolName: "notify", policyName: "external", medium: "slack",
      command: "notify", to: "safe@example.test", url: "https://example.test",
    });
    assert.doesNotMatch(JSON.stringify(body), /opaqueBearer|password with spaces|loggie_sk_secret|private[- ]|numericTestCredential123|safe name/);
    const result = { actionDigest: expectedDigest, id: "approval-one", expiresAt: expiresSoon() };
    if (requestCount === 1) {
      socket.send(JSON.stringify({
        eventType: "control.action_approval.resolved", cursor: "1", eventId: "event-1",
        aggregateId: result.id, payload: { actionDigest: expectedDigest, status: "APPROVED", expiresAt: result.expiresAt },
      }));
      await pushed.promise;
      json(res, { ...result, status: "PENDING" });
    } else {
      // Even an already-resolved id returned for another request cannot
      // authorize the same invocation twice.
      json(res, { ...result, status: "APPROVED" });
    }
  }, { pollIntervalMs: 0 });
  const ws = new WebSocketServer({ server, path: "/api/events/socket" });
  const ready = once(ws, "connection").then(([connected]) => { socket = connected; });
  const monitor = new LoggieSocket(config, client, logger, async () => {}, (payload, id) => {
    approvals.resolved(payload, id);
    pushed.resolve();
  });
  const running = monitor.run(abort.signal);
  t.after(async () => {
    abort.abort();
    await running;
    await new Promise<void>((resolve) => ws.close(() => resolve()));
  });
  await ready;
  assert.deepEqual(await approvals.guard({ ...guardedCall(data), guarded: false }), undefined);
  assert.deepEqual(await approvals.guard(guardedCall(data)), { allow: true });
  assert.match((await approvals.guard(guardedCall(data)))?.reason ?? "", /already claimed/);
  assert.equal(requestCount, 2);
  assert.equal(keys.size, 2);
});

test("an action that cannot be represented exactly as JSON is denied before creating an approval", async t => {
  let requests = 0;
  const { approvals } = await fixture(t, async (req, res) => {
    requests++;
    const { actionDigest } = await posted(req);
    json(res, { id: "wrongly-approved", actionDigest, status: "APPROVED", expiresAt: expiresSoon() });
  });
  for (const target of [new Map([["operation", "one"]]), undefined]) {
    assert.equal((await approvals.guard(guardedCall({ target })))?.allow, false);
  }
  assert.equal(requests, 0);
});

test("approval HTTP fallback checks status, expiry, digest and ID at the decision boundary", { timeout: 5_000 }, async t => {
  const cases = [
    { name: "approved after transient responses", response: { status: "APPROVED" }, allow: true, transient: true },
    { name: "rejected", response: { status: "REJECTED" }, reason: /rejected/ },
    { name: "expired", response: { status: "APPROVED", expiresAt: "2020-01-01T00:00:00Z" }, reason: /expired/ },
    { name: "digest", response: { status: "APPROVED", actionDigest: "not-the-action" }, reason: /digest mismatch/ },
    { name: "id", response: { status: "APPROVED", id: "different-call" }, reason: /ID mismatch/ },
    ...[401, 403, 404].map(status => ({ name: `HTTP ${status}`, response: {}, httpStatus: status })),
  ];
  for (const item of cases) {
    await t.test(item.name, async sub => {
      let created: Record<string, unknown> | undefined;
      let polls = 0;
      const { approvals } = await fixture(sub, async (req, res) => {
        if (req.method === "POST") {
          const { actionDigest } = await posted(req);
          created = { id: "approval", actionDigest, expiresAt: expiresSoon(), status: "PENDING" };
          json(res, created);
        } else {
          assert.equal(req.method, "GET");
          assert.equal(req.url, `${endpoint}/approval`);
          assert(created);
          polls++;
          if (item.transient && polls <= 3) {
            if (polls === 1) res.destroy();
            else res.writeHead(polls === 2 ? 503 : 429).end();
            return;
          }
          if (item.httpStatus) { res.writeHead(item.httpStatus).end(); return; }
          json(res, { ...created, ...item.response });
        }
      });
      const decision = await approvals.guard(guardedCall({ target: "person" }));
      assert.equal(polls, item.transient ? 4 : 1);
      assert.equal(decision?.allow, item.allow === true);
      if (item.reason) assert.match(decision?.reason ?? "", item.reason);
    });
  }
});

test("pending approval rejects a changed action and exits on abort during a hung poll", { timeout: 5_000 }, async t => {
  for (const mode of ["mutation", "abort"] as const) {
    await t.test(mode, async sub => {
      const ctxAbort = new AbortController();
      const params = { target: "original" };
      let actionDigest: unknown;
      let polled = false;
      const { approvals } = await fixture(sub, async (req, res) => {
        if (req.method === "POST") {
          ({ actionDigest } = await posted(req));
          json(res, { id: "approval", actionDigest, expiresAt: expiresSoon(), status: "PENDING" });
          return;
        }
        polled = true;
        if (mode === "abort") {
          ctxAbort.abort(new Error("password=abort-secret"));
          return; // Deliberately leave the HTTP response open.
        }
        params.target = "changed";
        json(res, { id: "approval", actionDigest, expiresAt: expiresSoon(), status: "APPROVED" });
      });
      const decision = await approvals.guard(guardedCall(params, ctxAbort.signal));
      assert(polled);
      assert.equal(decision?.allow, false);
      assert.match(decision?.reason ?? "", mode === "abort" ? /cancelled/ : /Action changed/);
      assert.doesNotMatch(decision?.reason ?? "", /abort-secret/);
    });
  }
});

test("approval previewMetadata sheds largest low-priority fields iteratively while keeping core tool/action metadata", async t => {
  let seenPreview: Record<string, unknown> | undefined;
  const { approvals } = await fixture(t, async (req, res) => {
    const body = await posted(req);
    seenPreview = body.previewMetadata as Record<string, unknown>;
    json(res, { id: "approval-trim", actionDigest: body.actionDigest, status: "APPROVED", expiresAt: expiresSoon() });
  }, { maxPreviewBytes: 180 });

  const params = {
    action: "send",
    command: "/usr/bin/mailer",
    url: "https://mail.example.test/api/v1/send",
    path: "/very/long/directory/structure/for/the/attachment/report-2026-q4.pdf",
    recipients: [
      "alice.smith@example.test",
      "bob.johnson@example.test",
      "carol.williams@example.test",
      "dave.brown@example.test",
    ],
  };
  const decision = await approvals.guard(guardedCall(params));
  assert.deepEqual(decision, { allow: true });
  assert.ok(seenPreview);
  assert.ok(Buffer.byteLength(JSON.stringify(seenPreview)) <= 180, `preview exceeded 180 bytes: ${JSON.stringify(seenPreview)}`);
  assert.equal(seenPreview.truncated, true);
  assert.equal(seenPreview.toolName, "notify");
  assert.equal(seenPreview.action, "send");
  assert.equal(seenPreview.policyName, "external");
  assert.equal(seenPreview.command, "mailer");
  assert.equal(seenPreview.medium, "slack");
  assert.equal(seenPreview.recipients, undefined, "largest non-core field should be dropped first");
});
