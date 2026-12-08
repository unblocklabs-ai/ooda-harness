import assert from "node:assert/strict";
import { createHash, generateKeyPairSync, sign } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, stat } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { OodaHostContext } from "@unblocklabs/ooda-sdk";
import { resolveAuth } from "../src/auth.ts";
import { parseConfig } from "../src/config.ts";
import { ControlBundle } from "../src/control-bundle.ts";
import { ToolCatalog } from "../src/tool-catalog.ts";

type Request = { method: string | undefined; path: string | undefined; etag: string | undefined;
  authorization: string | undefined; idempotencyKey: string | string[] | undefined; body: unknown };
type Reply = { status?: number; etag?: string; body?: unknown };

async function fixture(t: TestContext, reply: (request: Request) => Reply) {
  const directory = await mkdtemp(join(tmpdir(), "ooda-loggie-control-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const requests: Request[] = [];
  let handlerError: unknown;
  const server = createServer(async (incoming, response) => {
    try {
      const chunks: Uint8Array[] = [];
      for await (const data of incoming) chunks.push(data);
      const json = Buffer.concat(chunks).toString("utf8");
      const request = {
        method: incoming.method,
        path: incoming.url,
        etag: incoming.headers["if-none-match"],
        authorization: incoming.headers.authorization,
        idempotencyKey: incoming.headers["idempotency-key"],
        body: json ? JSON.parse(json) as unknown : undefined,
      };
      requests.push(request);
      const next = reply(request);
      response.writeHead(next.status ?? 200, {
        "content-type": "application/json",
        ...(next.etag ? { etag: next.etag } : {}),
      }).end(next.body === undefined ? undefined : JSON.stringify(next.body));
    } catch (error) {
      handlerError = error;
      response.writeHead(500).end();
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  let stopped: Promise<void> | undefined;
  function stop() {
    return stopped ??= new Promise<void>((resolve, reject) => {
      server.close(error => error ? reject(error) : resolve());
      server.closeAllConnections();
    });
  }
  t.after(async () => { await stop(); if (handlerError) throw handlerError; });
  const address = server.address();
  assert(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const cacheFile = join(directory, "control-bundle.json");
  const config = parseConfig({ baseUrl, token: "control-test-key", profileId: "profile-1", requestTimeoutMs: 1_000 });
  const client = await resolveAuth(config, { home: directory, env: {} });
  return { cacheFile, client, config, requests, stop };
}

// Independent wire encoder: object fixtures use alphabetically sorted keys for the signing bytes.
function signer() {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  function unsigned(bundleVersion: number, policy = "read", profileId = "profile-1", schemaVersion = 1) {
    return {
      bundleVersion, identities: { groups: {}, people: {}, version: 1 }, issuedAt: "2026-12-07T07:30:00Z",
      permissions: { admin: [], deny: [] }, profileId, schemaVersion,
      toolAccess: [{ policy, who: ["*"] }], toolPolicies: { [policy]: { allow: ["read_file"] } }, workspaceId: "workspace-1",
    };
  }
  function signed(doc: ReturnType<typeof unsigned>, digestValue?: string) {
    const digest = digestValue ?? `sha256:${createHash("sha256").update(JSON.stringify(doc)).digest("hex")}`;
    // Wire order deliberately differs from signing order.
    const { bundleVersion, ...fields } = doc;
    const signature = sign(null, Buffer.from(JSON.stringify({ bundleVersion, digest, ...fields })), privateKey).toString("base64");
    return { ...fields, signature: `ed25519:${signature}`, digest, bundleVersion };
  }
  return { publicKeyPem: publicKey.export({ type: "spki", format: "pem" }).toString(), unsigned, signed };
}

test("control bundle persists a verified snapshot, negotiates ETag, and preserves it offline", async t => {
  const key = signer();
  const bundle = key.signed(key.unsigned(1));
  const server = await fixture(t, request => request.etag === '"v1"' ? { status: 304 } : { body: bundle, etag: '"v1"' });
  const config = { ...server.config.controlBundle, enabled: true, cacheFile: server.cacheFile,
    publicKeyPem: key.publicKeyPem, requireSignature: true };
  const sync = new ControlBundle(config, server.client);
  const signal = t.signal;
  assert.equal(await sync.sync(signal), true);
  assert.equal((await stat(server.cacheFile)).mode & 0o777, 0o600);
  const saved = await readFile(server.cacheFile, "utf8");
  assert.deepEqual(JSON.parse(saved), bundle);
  assert.equal(await sync.sync(signal), false);
  assert.equal(await sync.sync(signal), false);
  assert.deepEqual(server.requests.map(({ method, path, etag, authorization }) => [method, path, etag, authorization]), [
    ["GET", "/api/agent/control-bundle", undefined, "Bearer control-test-key"],
    ["GET", "/api/agent/control-bundle", '"v1"', "Bearer control-test-key"],
    ["GET", "/api/agent/control-bundle", '"v1"', "Bearer control-test-key"],
  ]);
  await server.stop();
  const restarted = new ControlBundle(config, server.client);
  await assert.rejects(restarted.sync(signal), /request failed/i);
  assert.equal(await readFile(server.cacheFile, "utf8"), saved);
});

test("invalid, tampered, cross-profile, and stale bundles cannot replace the last verified revision", async t => {
  const key = signer();
  const baseline = key.signed(key.unsigned(2));
  let body: unknown = baseline;
  const server = await fixture(t, () => ({ body }));
  const { controlBundle } = parseConfig({ controlBundle: {
    enabled: true, cacheFile: server.cacheFile, publicKeyPem: key.publicKeyPem,
  } });
  const sync = new ControlBundle(controlBundle, server.client);
  assert.equal(await sync.sync(t.signal), true);
  const saved = await readFile(server.cacheFile, "utf8");
  const next = key.signed(key.unsigned(3));
  const tampered = { ...key.signed(key.unsigned(3, "write")), signature: next.signature };
  const { signature: _signature, ...noSignature } = next;
  for (const [candidate, error] of [
    [tampered, /invalid .*signature/i],
    [noSignature, /signature required/i],
    [key.signed(key.unsigned(3), `sha256:${"f".repeat(64)}`), /invalid .*bundle/i],
    [key.signed(key.unsigned(3, "read", "another-profile")), /invalid .*bundle/i],
    [key.signed(key.unsigned(3, "read", "profile-1", 2)), /invalid .*bundle/i],
    [key.signed(key.unsigned(1)), /roll back/i],
    [key.signed(key.unsigned(2, "write")), /replace .*revision/i],
  ] as const) {
    body = candidate;
    await assert.rejects(sync.sync(t.signal), error);
    assert.equal(await readFile(server.cacheFile, "utf8"), saved);
  }
  body = next;
  assert.equal(await sync.sync(t.signal), true);
  assert.deepEqual(JSON.parse(await readFile(server.cacheFile, "utf8")), next);
});

test("tool catalog retries failed writes, skips reorder-only changes, and reports a changed descriptor", async t => {
  let attempts = 0;
  const server = await fixture(t, () => ({ status: ++attempts === 1 ? 503 : 204 }));
  const local = { name: "read_file", provenance: "plugin:core", description: "Read text" };
  const external = { name: "calendar", provenance: "mcp:calendar", description: "Read events" };
  let entries = [local, external];
  const missingHook = new ToolCatalog(server.client, {} as OodaHostContext);
  await missingHook.sync(t.signal);
  assert.equal(server.requests.length, 0);

  const catalog = new ToolCatalog(server.client, {
    listToolCatalog: () => entries.map(tool => ({ ...tool, label: tool.name })),
  } as OodaHostContext);
  await assert.rejects(catalog.sync(t.signal), /HTTP 503/);
  await catalog.sync(t.signal);
  entries = [external, local];
  await catalog.sync(t.signal);
  assert.equal(server.requests.length, 2);
  const [failed, success] = server.requests;
  assert.equal(success.method, "PUT");
  assert.equal(success.path, "/api/agent/tool-catalog");
  assert.equal(success.authorization, "Bearer control-test-key");
  assert.match(String(success.idempotencyKey), /^sha256:[0-9a-f]{64}$/);
  assert.deepEqual(success.body, { digest: success.idempotencyKey, tools: [external, local] });
  assert.equal(failed.idempotencyKey, success.idempotencyKey);
  entries = [external, { ...local, description: "Read plain text" }];
  await catalog.sync(t.signal);
  assert.equal(server.requests.length, 3);
  assert.notEqual(server.requests[2].idempotencyKey, success.idempotencyKey);
});
