import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, readFile, rm, stat } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import type { ObservationSignal, OodaLogger } from "@unblocklabs/ooda-sdk";
import { ActionLogs } from "../src/action-logs.ts";
import { resolveAuth } from "../src/auth.ts";
import { parseConfig } from "../src/config.ts";

type Action = Extract<ObservationSignal, { kind: "action" }>;
type Meta = { [key: string]: unknown };
const signal = new AbortController().signal;
const credential = "plainCredential2468";
const blocked = (toolName: string, fields: Meta = {}): Action & Meta => ({
  kind: "action",
  agentId: "agent",
  runId: "run",
  sessionId: "session",
  toolName,
  disposition: "blocked",
  isError: true,
  durationMs: 10,
  timestampMs: Date.now(),
  ...fields,
});

async function listen(
  t: TestContext, handler: (req: IncomingMessage, res: ServerResponse) => Promise<void>,
) {
  const home = await mkdtemp(join(tmpdir(), "ooda-loggie-audit-test-"));
  const errors: unknown[] = [];
  const server = createServer((req, res) => {
    void handler(req, res).catch((error) => {
      errors.push(error);
      res.destroy();
    });
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");
  const queueFile = join(home, "action-logs.jsonl");
  const warnings: string[] = [];
  const errorsLogged: string[] = [];
  const logger: OodaLogger = { debug() {}, info() {}, warn(message) { warnings.push(message); }, error(message) { errorsLogged.push(message); } };
  const instances = new Set<ActionLogs>();
  t.after(async () => {
    for (const instance of instances) await instance.stop();
    await new Promise<void>((resolve) => {
      server.close(() => resolve());
      server.closeAllConnections();
    });
    await rm(home, { recursive: true, force: true });
    assert.deepEqual(errors, []);
  });
  return {
    queueFile, warnings, errorsLogged,
    async start(token: string, settings: Record<string, unknown>) {
      const config = parseConfig({
        baseUrl: `http://127.0.0.1:${address.port}`, token,
        actionLogs: { enabled: true, queueFile, batchSize: 2, flushIntervalMs: 50, ...settings },
      }, home);
      const client = await resolveAuth(config, { home, env: {} });
      const logs = new ActionLogs(client, config.actionLogs, logger, signal);
      instances.add(logs);
      await logs.start();
      return logs;
    },
  };
}

async function waitUntil(predicate: () => boolean | Promise<boolean>): Promise<void> {
  for (let elapsed = 0; elapsed < 2_000; elapsed += 10) {
    if (await predicate()) return;
    await delay(10);
  }
  assert.fail("Timed out waiting for audit upload");
}

async function readUpload(req: IncomingMessage) {
  assert.equal(req.method, "POST");
  assert.equal(req.url, "/api/agent/action-logs");
  assert(req.headers["idempotency-key"]);
  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(chunk);
  const entries: Array<{ idempotencyKey: string; toolName: string; disposition: string }> =
    JSON.parse(Buffer.concat(chunks).toString());
  assert(Array.isArray(entries) && entries.every((entry) => entry.idempotencyKey && entry.toolName));
  return { entries, key: req.headers["idempotency-key"], authorization: req.headers.authorization };
}

test("failed action batches survive restart, preserve IDs, and never upload under another credential", { timeout: 8_000 }, async t => {
  const uploads: Awaited<ReturnType<typeof readUpload>>[] = [];
  let online = false;
  const { queueFile, warnings, start } = await listen(t, async (req, res) => {
    const upload = await readUpload(req);
    uploads.push(upload);
    res.writeHead(online ? 204 : 503).end(online ? undefined : "password=unsafe-response");
  });
  const settings = { verbosity: "blocked_only", maxQueueEntries: 0, retryMinMs: 1_000 };
  const logs = await start(credential, settings);
  logs.offer(blocked("ignored-execution", { disposition: "executed" }));
  logs.offer(blocked("guard-denial", {
    blockSource: "guard",
    guardReason: "Bearer opaqueBearer_123; sk-generic; xoxb-slack; loggie_sk_service; password='long phrase'",
    targetSummary: { isExternalRecipient: true, apiKey: "hidden field", operation: `read ${credential}` },
  }));
  logs.offer(blocked("policy-denial", { blockSource: "policy", targetSummary: "reviewed target" }));
  logs.offer(blocked("third-denial", { blockSource: "guard" }));
  await waitUntil(() => uploads.length >= 1);
  await logs.stop();
  const before = await readFile(queueFile, "utf8");
  assert.equal((await stat(queueFile)).mode & 0o777, 0o600);
  assert.equal(before.trim().split("\n").length, 3);
  assert.match(before, /reviewed target/);
  assert.doesNotMatch(before, /ignored-execution|opaqueBearer_123|sk-generic|xoxb-slack|loggie_sk_service|long phrase|hidden field|plainCredential2468/);
  assert.doesNotMatch(warnings.join(" "), /unsafe-response/);
  const failed = uploads[0];

  online = true;
  const other = await start("anotherTenantCredential", settings);
  other.offer(blocked("other-tenant-action"));
  await waitUntil(async () => uploads.length === 2 && await readFile(queueFile, "utf8") === before);
  await other.stop();
  assert.equal(uploads[1].authorization, "Bearer anotherTenantCredential");
  assert.deepEqual(uploads[1].entries.map(({ toolName }) => toolName), ["other-tenant-action"]);

  const restarted = await start(credential, settings);
  await waitUntil(async () => uploads.length === 4 && await readFile(queueFile, "utf8") === "");
  await restarted.stop();
  assert.deepEqual(uploads[2], failed);
  assert.deepEqual(uploads.slice(2).flatMap(({ entries }) => entries.map(({ toolName, disposition }) => [toolName, disposition])), [
    ["guard-denial", "GUARD_BLOCKED"], ["policy-denial", "POLICY_DENIED"], ["third-denial", "GUARD_BLOCKED"],
  ]);
});

test("action verbosity and queue bounds apply before persistence", { timeout: 5_000 }, async t => {
  const { queueFile, warnings, start } = await listen(t, async (_req, res) => { res.writeHead(500).end(); });
  const logs = await start(credential, {
    verbosity: "guarded_and_external", maxQueueEntries: 2, flushIntervalMs: 30_000,
  });
  logs.offer({ kind: "turn", phase: "end", agentId: "agent", runId: "run", sessionId: "sid", lane: "user", timestampMs: Date.now() });
  logs.offer(blocked("routine", { disposition: "executed", isError: false, policyName: "owner" }));
  logs.offer(blocked("guarded-execution", { disposition: "executed", isError: false, guarded: true }));
  logs.offer(blocked("external-execution", { disposition: "executed", isError: false, medium: "slack", personId: null, targetSummary: "send" }));
  logs.offer(blocked("over-capacity"));
  await logs.stop();
  const content = await readFile(queueFile, "utf8");
  assert.equal(content.trim().split("\n").length, 2);
  assert.match(content, /guarded-execution/);
  assert.match(content, /external-execution/);
  assert.doesNotMatch(content, /routine|over-capacity/);
  assert.equal(warnings.filter((message) => message.includes("queue full")).length, 1);
});

test("permanent HTTP rejections are retired without starving newer audit events", { timeout: 5_000 }, async t => {
  const uploads: string[] = [];
  const statuses = [400, 413, 422, 408, 429, 204];
  const { queueFile, errorsLogged, start } = await listen(t, async (req, res) => {
    const { entries } = await readUpload(req);
    uploads.push(entries[0]!.toolName);
    res.writeHead(statuses[uploads.length - 1] ?? 500).end();
  });
  const logs = await start(credential, { batchSize: 1, retryMinMs: 10 });
  for (const name of ["bad", "oversized", "invalid", "newer"]) logs.offer(blocked(name));
  await waitUntil(async () => uploads.length >= statuses.length && await readFile(queueFile, "utf8") === "");
  assert.deepEqual(uploads, ["bad", "oversized", "invalid", "newer", "newer", "newer"]);
  for (const status of statuses.slice(0, 3)) assert(errorsLogged.some(message => message.includes(String(status))));
});
