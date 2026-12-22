import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { createServer, type IncomingMessage } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { CallToolRequestSchema, ListToolsRequestSchema, ReadResourceRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import type { OodaPluginApi, OodaService, OodaTool, ToolCallContext } from "@unblocklabs/ooda-sdk";
import plugin, { type McpHealth } from "../dist/index.js";
import { FileOAuthProvider, parseOAuthConfig } from "../dist/oauth.js";

const ctx = { agentId: "agent", sessionId: "s", sessionKey: "s", conversationId: "c", runId: "r", lane: "api",
  principal: { medium: "test", chatType: "direct" }, workspace: import.meta.dirname } as ToolCallContext;

function tempDir(t: TestContext): string {
  const dir = mkdtempSync(join(tmpdir(), "ooda-mcp-oauth-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

const readJson = (file: string) => JSON.parse(readFileSync(file, "utf8"));
const mode = (path: string) => statSync(path).mode & 0o777;

async function body(req: IncomingMessage): Promise<string> {
  let text = "";
  for await (const chunk of req) text += chunk;
  return text;
}

/** MCP resource server + OAuth AS (RFC 9728 PRM, RFC 8414 metadata, PKCE-checked /token) on one origin. */
async function oauthFixture(t: TestContext) {
  const state = { access: "access-1", refresh: "refresh-1", challenge: undefined as string | undefined, tokenDelayMs: 0 };
  const bearers: string[] = [];
  const grants: string[] = [];
  const server = createServer(async (req, res) => {
    const json = (status: number, value: unknown) => res.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(value));
    const path = new URL(req.url!, base).pathname;
    if (path.startsWith("/.well-known/oauth-protected-resource")) return json(200, { resource: `${base}/mcp`, authorization_servers: [base] });
    if (path === "/.well-known/oauth-authorization-server") {
      return json(200, { issuer: base, authorization_endpoint: `${base}/authorize`, token_endpoint: `${base}/token`,
        response_types_supported: ["code"], code_challenge_methods_supported: ["S256"], token_endpoint_auth_methods_supported: ["none"] });
    }
    if (path === "/token") {
      const form = new URLSearchParams(await body(req));
      if (state.tokenDelayMs > 0) await delay(state.tokenDelayMs);
      grants.push(form.get("grant_type")!);
      const verifier = form.get("code_verifier") ?? "";
      const ok = form.get("grant_type") === "refresh_token" ? form.get("refresh_token") === state.refresh
        : form.get("code") === "good-code" && createHash("sha256").update(verifier).digest("base64url") === state.challenge;
      if (!ok) return json(400, { error: "invalid_grant" });
      state.access = `access-${grants.length + 1}`;
      state.refresh = `refresh-${grants.length + 1}`;
      return json(200, { access_token: state.access, refresh_token: state.refresh, token_type: "Bearer", expires_in: 3600 });
    }
    bearers.push(req.headers.authorization ?? "");
    if (req.headers.authorization !== `Bearer ${state.access}`) {
      res.writeHead(401, { "www-authenticate": `Bearer resource_metadata="${base}/.well-known/oauth-protected-resource/mcp"` }).end();
      return;
    }
    const mcp = new Server({ name: "oauth", version: "1" }, { capabilities: { tools: {}, resources: {} } });
    mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: [{ name: "whoami", inputSchema: { type: "object" } }] }));
    mcp.setRequestHandler(CallToolRequestSchema, async () => ({ content: [{ type: "text", text: req.headers.authorization! }] }));
    mcp.setRequestHandler(ReadResourceRequestSchema, async ({ params: { uri } }) => ({ contents: [{ uri, text: req.headers.authorization! }] }));
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    res.once("close", () => { void mcp.close(); });
    await mcp.connect(transport);
    await transport.handleRequest(req, res);
  }).listen(0, "127.0.0.1");
  t.after(() => new Promise<void>(resolve => { server.close(() => resolve()); server.closeAllConnections(); }));
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");
  const base = `http://127.0.0.1:${address.port}`;
  return { base, url: `${base}/mcp`, state, bearers, grants };
}

async function startMcp(t: TestContext, servers: Record<string, unknown>, stateDir: string | undefined) {
  const tools = new Map<string, OodaTool>();
  const warnings: string[] = [];
  const rpcs = new Map<string, (params: unknown) => unknown>();
  let service: (OodaService & Partial<McpHealth>) | undefined;
  await plugin.register({
    host: {
      pluginConfig: { servers, rediscoveryBaseSec: 0.02 }, stateDir, listTools: () => [...tools.values()],
      logger: { warn: (message: string) => warnings.push(message) },
      registerRpc: (method: string, handler: (params: unknown) => unknown) => { rpcs.set(method, handler); },
    } as unknown as OodaPluginApi["host"],
    registerTool: tool => { tools.set(tool.name, tool); },
    registerService: value => { service = value; },
    registerMedium() {}, registerRunner() {}, registerWakeContributor() {}, registerObservationSink() {},
  });
  assert(service);
  t.after(() => service!.stop());
  await service.start();
  return { tools, warnings, rpcs, service };
}

const text = async (tool: OodaTool | undefined) => {
  assert(tool);
  const { content: [item] } = await tool.execute({}, ctx);
  assert(item?.type === "text");
  return item.text;
};

test("a saved OAuth token connects over streamable-http and calls tools with its bearer", { timeout: 5_000 }, async t => {
  const fx = await oauthFixture(t);
  const dir = tempDir(t);
  const tokenFile = join(dir, "docs.json");
  writeFileSync(tokenFile, JSON.stringify({ format_version: 1, tokens: { access_token: "access-1", token_type: "Bearer" } }));
  const { tools, warnings } = await startMcp(t, { docs: { transport: "streamable-http", url: fx.url, oauth: { tokenFile } } }, dir);
  assert.equal(await text(tools.get("docs__whoami")), "Bearer access-1", warnings.join("\n"));
  assert.deepEqual(fx.grants, []);
});

test("a 401 on an expired token refreshes, persists rotated tokens 0600, and retries", { timeout: 5_000 }, async t => {
  const fx = await oauthFixture(t);
  const dir = tempDir(t);
  const tokenFile = parseOAuthConfig({ auth: "oauth" }, "team.docs", dir)!.tokenFile;
  assert.notEqual(tokenFile, parseOAuthConfig({ auth: "oauth" }, "team_docs", dir)!.tokenFile, "default token files never collide");
  mkdirSync(dirname(tokenFile), { recursive: true });
  writeFileSync(tokenFile, JSON.stringify({ format_version: 1, clientInformation: { client_id: "c1", issuer: fx.base },
    tokens: { access_token: "stale", refresh_token: "refresh-1", token_type: "Bearer", issuer: fx.base } }));
  const { tools, warnings } = await startMcp(t, { "team.docs": { transport: "streamable-http", url: fx.url, auth: "oauth" } }, dir);
  assert.equal(await text(tools.get("team_docs__whoami")), "Bearer access-2", warnings.join("\n"));
  assert.deepEqual(fx.grants, ["refresh_token"]);
  assert.equal(fx.bearers[0], "Bearer stale");
  const saved = readJson(tokenFile);
  assert.equal(mode(tokenFile), 0o600);
  assert.deepEqual([saved.format_version, saved.tokens.access_token, saved.tokens.refresh_token], [1, "access-2", "refresh-2"]);
  assert.ok(Math.abs(saved.tokenExpiresAt - (Date.now() + 3_600_000)) < 10_000);
});

test("a token-less namespace is imported once from OpenClaw's mcp_oauth_stores and connects without re-auth", { timeout: 5_000 }, async t => {
  const fx = await oauthFixture(t);
  const dir = tempDir(t);
  const sqlite = join(dir, "openclaw.sqlite");
  const db = new DatabaseSync(sqlite);
  db.exec("CREATE TABLE mcp_oauth_stores (store_key TEXT NOT NULL PRIMARY KEY, format_version INTEGER NOT NULL, store_json TEXT NOT NULL, updated_at INTEGER NOT NULL)");
  const imported = {
    discoveryState: { authorizationServerUrl: fx.base, resourceMetadata: { resource: `${fx.url}/`, authorization_servers: [fx.base] } },
    clientInformation: { client_id: "c1", redirect_uris: ["http://127.0.0.1:9/cb"] },
    tokens: { access_token: "access-1", refresh_token: "refresh-1", token_type: "Bearer" },
  };
  const insert = db.prepare("INSERT INTO mcp_oauth_stores VALUES (?, 1, ?, ?)");
  insert.run("docs-newer", JSON.stringify({ tokens: { access_token: "prefix-only", token_type: "Bearer" } }), 3); // rule 3 loses to rule 2
  insert.run("openclaw-name-0123", JSON.stringify(imported), 2);
  db.close();
  const { tools, warnings } = await startMcp(t, { docs: { transport: "streamable-http", url: fx.url, oauth: { importOpenClawSqlite: sqlite } } }, dir);
  assert.equal(await text(tools.get("docs__whoami")), "Bearer access-1", warnings.join("\n"));
  assert.deepEqual(fx.grants, []);
  const tokenFile = parseOAuthConfig({ auth: "oauth" }, "docs", dir)!.tokenFile;
  assert.equal(mode(tokenFile), 0o600);
  assert.equal(mode(dirname(tokenFile)), 0o700);
  const { discoveryState, clientInformation, tokens } = readJson(tokenFile);
  assert.deepEqual({ discoveryState, clientInformation, tokens }, imported);
  rmSync(sqlite);
  const reread = new FileOAuthProvider("docs", fx.url, { tokenFile, importOpenClawSqlite: sqlite, clientName: "x" }, () => {});
  assert.equal(reread.tokens()?.access_token, "access-1", "later runs read only the token file");
  assert.equal(reread.redirectUrl, "http://127.0.0.1:9/cb", "defaults to the registered redirect URI");
});

test("a revoked refresh degrades the namespace, exposes only safe status, and mcp.oauth.complete recovers it", { timeout: 5_000 }, async t => {
  const fx = await oauthFixture(t);
  const dir = tempDir(t);
  const tokenFile = join(dir, "docs.json");
  const secrets = ["revoked-access", "revoked-refresh", "client-secret-xyz"];
  writeFileSync(tokenFile, JSON.stringify({ format_version: 1,
    clientInformation: { client_id: "c1", client_secret: "client-secret-xyz", issuer: fx.base, redirect_uris: ["http://127.0.0.1:9/cb"] },
    tokens: { access_token: "revoked-access", refresh_token: "revoked-refresh", token_type: "Bearer", issuer: fx.base } }));
  const { tools, warnings, rpcs, service } = await startMcp(t, { docs: { url: fx.url, oauth: { tokenFile } } }, dir);
  assert.equal(tools.size, 0);
  assert.match(service.degradedNamespaces!()[0]!.error, /docs needs OAuth authorization/);
  const [status] = await rpcs.get("mcp.oauth.status")!(undefined) as Array<Record<string, unknown>>;
  assert.deepEqual({ ...status, pendingAuthorizationUrl: undefined }, { namespace: "docs", tokenFile, hasTokens: false,
    hasRefreshToken: false, tokenExpiresAt: null, pendingAuthorizationUrl: undefined });
  const pending = new URL(String(status!.pendingAuthorizationUrl));
  assert.equal(pending.origin + pending.pathname, `${fx.base}/authorize`);
  fx.state.challenge = pending.searchParams.get("code_challenge")!;
  await delay(100); // rediscovery must not mint a new authorization URL (and verifier) while the operator acts
  assert.deepEqual(fx.grants, ["refresh_token"]);
  const { codeVerifier } = readJson(tokenFile);
  for (const secret of [...secrets, codeVerifier]) {
    assert.ok(!JSON.stringify(status).includes(secret) && !warnings.join("\n").includes(secret), "no secret leaks");
  }
  assert.deepEqual(await rpcs.get("mcp.oauth.complete")!({ server: "docs", code: "good-code" }), { namespace: "docs", authorized: true });
  while (!tools.has("docs__whoami")) await delay(10, undefined, { signal: t.signal });
  assert.equal(await text(tools.get("docs__whoami")), "Bearer access-3");
  assert.deepEqual(service.degradedNamespaces!(), []);
  const [after] = await rpcs.get("mcp.oauth.status")!(undefined) as Array<Record<string, unknown>>;
  assert.deepEqual([after!.hasTokens, after!.hasRefreshToken, after!.pendingAuthorizationUrl], [true, true, null]);
  assert.equal(readJson(tokenFile).codeVerifier, undefined);
});

test("invalidateCredentials clears exactly the requested scope on disk", t => {
  const dir = tempDir(t);
  const full = { discoveryState: { authorizationServerUrl: "http://as.invalid" }, clientInformation: { client_id: "c1" },
    tokens: { access_token: "a", token_type: "Bearer" }, tokenExpiresAt: 1, codeVerifier: "v" };
  const remaining = {
    all: [],
    tokens: ["clientInformation", "codeVerifier", "discoveryState"],
    client: ["codeVerifier", "discoveryState", "tokenExpiresAt", "tokens"],
    discovery: ["clientInformation", "codeVerifier", "tokenExpiresAt", "tokens"],
    verifier: ["clientInformation", "discoveryState", "tokenExpiresAt", "tokens"],
  } as const;
  for (const [scope, keys] of Object.entries(remaining)) {
    const tokenFile = join(dir, `${scope}.json`);
    writeFileSync(tokenFile, JSON.stringify({ format_version: 1, ...full }));
    new FileOAuthProvider("docs", "http://mcp.invalid", { tokenFile, clientName: "x" }, () => {})
      .invalidateCredentials(scope as keyof typeof remaining);
    const { format_version, updatedAt, ...rest } = readJson(tokenFile);
    assert.deepEqual([format_version, typeof updatedAt, Object.keys(rest).sort()], [1, "number", keys], scope);
  }
});

test("OAuth on a stdio server is a clear validation error", { timeout: 5_000 }, async t => {
  const { service } = await startMcp(t, { local: { command: process.execPath, auth: "oauth" } }, undefined); // even without a stateDir
  assert.match(service.degradedNamespaces!()[0]!.error, /auth\/oauth is only supported on http or streamable-http servers/);
});

const tokenStore = (base: string, access: string, refresh: string) => JSON.stringify({ format_version: 1,
  clientInformation: { client_id: "c1", issuer: base, redirect_uris: ["http://127.0.0.1:9/cb"] },
  tokens: { access_token: access, refresh_token: refresh, token_type: "Bearer", issuer: base } });

test("a config reload away from a pending authorization clears it and recovers the namespace", { timeout: 5_000 }, async t => {
  const fx = await oauthFixture(t);
  const dir = tempDir(t);
  writeFileSync(join(dir, "revoked.json"), tokenStore(fx.base, "revoked", "revoked"));
  const { tools, rpcs, service } = await startMcp(t, { docs: { url: fx.url, oauth: { tokenFile: join(dir, "revoked.json") } } }, dir);
  const status = async () => (await rpcs.get("mcp.oauth.status")!(undefined) as Array<Record<string, unknown>>)[0]!;
  assert.ok((await status()).pendingAuthorizationUrl);
  const tokenFile = join(dir, "good.json");
  writeFileSync(tokenFile, tokenStore(fx.base, "access-1", "refresh-1"));
  await service.onConfigReload!({ servers: { docs: { url: fx.url, oauth: { tokenFile } } }, rediscoveryBaseSec: 0.02 });
  assert.equal((await status()).pendingAuthorizationUrl, null);
  while (!tools.has("docs__whoami")) await delay(10, undefined, { signal: t.signal });
  assert.equal(await text(tools.get("docs__whoami")), "Bearer access-1");
  assert.deepEqual(service.degradedNamespaces!(), []);
});

test("concurrent 401s share one refresh POST against a rotating refresh-token server", { timeout: 5_000 }, async t => {
  const fx = await oauthFixture(t);
  const dir = tempDir(t);
  const tokenFile = join(dir, "docs.json");
  writeFileSync(tokenFile, tokenStore(fx.base, "access-1", "refresh-1"));
  const { tools, warnings } = await startMcp(t, { docs: { url: fx.url, oauth: { tokenFile } } }, dir);
  fx.state.access = "expired-server-side";
  fx.state.tokenDelayMs = 30;
  const tool = tools.get("docs__whoami");
  assert.deepEqual(await Promise.all([text(tool), text(tool)]), ["Bearer access-2", "Bearer access-2"], warnings.join("\n"));
  assert.deepEqual(fx.grants, ["refresh_token"]);
  assert.equal(readJson(tokenFile).tokens.refresh_token, "refresh-2");
});

test("a lost refresh race keeps the newer on-disk tokens, and external token file updates are picked up", async t => {
  const dir = tempDir(t);
  const tokenFile = join(dir, "docs.json");
  writeFileSync(tokenFile, tokenStore("http://as.invalid", "access-1", "refresh-1"));
  const provider = new FileOAuthProvider("docs", "http://mcp.invalid", { tokenFile, clientName: "x" }, () => {});
  assert.equal(provider.tokens()?.refresh_token, "refresh-1");
  const realFetch = globalThis.fetch;
  globalThis.fetch = async () => new Response(JSON.stringify({ error: "invalid_grant" }), { status: 400 });
  t.after(() => { globalThis.fetch = realFetch; });
  const form = new URLSearchParams({ grant_type: "refresh_token", refresh_token: "refresh-1" });
  assert.equal((await provider.fetch("http://as.invalid/token", { method: "POST", body: form })).status, 400);
  writeFileSync(tokenFile, tokenStore("http://as.invalid", "access-from-elsewhere", "refresh-2")); // another process rotated
  assert.equal(provider.tokens()?.access_token, "access-from-elsewhere");
  provider.invalidateCredentials("tokens");
  assert.equal(readJson(tokenFile).tokens.refresh_token, "refresh-2");
});

test("OpenClaw import skips a prefix-matching row for another resource and survives an unreadable database", t => {
  const dir = tempDir(t);
  const sqlite = join(dir, "openclaw.sqlite");
  const db = new DatabaseSync(sqlite);
  db.exec("CREATE TABLE mcp_oauth_stores (store_key TEXT NOT NULL PRIMARY KEY, format_version INTEGER NOT NULL, store_json TEXT NOT NULL, updated_at INTEGER NOT NULL)");
  const row = (access: string, resource?: string) => JSON.stringify({ tokens: { access_token: access, token_type: "Bearer" },
    ...(resource && { discoveryState: { authorizationServerUrl: "http://as.invalid", resourceMetadata: { resource } } }) });
  const insert = db.prepare("INSERT INTO mcp_oauth_stores VALUES (?, 1, ?, ?)");
  insert.run("docs-foreign", row("foreign-token", "http://other.invalid/mcp"), 3);
  insert.run("docs-staging-0123456789abcdef", row("sibling-token"), 2);
  insert.run("docs-0123456789abcdef", row("legacy-token"), 1);
  db.close();
  const provider = (file: string, warn: (message: string) => void = () => {}) =>
    new FileOAuthProvider("docs", "http://mcp.invalid/mcp", { tokenFile: join(dir, `${file}.json`), importOpenClawSqlite: file, clientName: "x" }, warn);
  assert.equal(provider(sqlite).tokens()?.access_token, "legacy-token");
  const garbage = join(dir, "garbage.sqlite");
  writeFileSync(garbage, "not a database");
  const warnings: string[] = [];
  assert.equal(provider(garbage, message => warnings.push(message)).tokens(), undefined);
  assert.match(warnings.join("\n"), /OpenClaw OAuth import skipped: .*garbage\.sqlite is not a readable OpenClaw database/);
});

test("mid-session revocation degrades the namespace; status is read-only; a duplicate complete is rejected", { timeout: 5_000 }, async t => {
  const fx = await oauthFixture(t);
  const dir = tempDir(t);
  const tokenFile = join(dir, "docs.json");
  writeFileSync(tokenFile, tokenStore(fx.base, "access-1", "refresh-1"));
  const { tools, rpcs, service } = await startMcp(t, { docs: { url: fx.url, oauth: { tokenFile } } }, dir);
  const health = () => service.namespaceStatuses!().map(({ namespace, status }) => ({ namespace, status }));
  assert.deepEqual(health(), [{ namespace: "docs", status: "healthy" }]);
  Object.assign(fx.state, { access: "revoked", refresh: "revoked" });
  await assert.rejects(text(tools.get("docs__whoami")), { name: "McpOAuthRequiredError" });
  assert.deepEqual(health(), [{ namespace: "docs", status: "unreachable" }]);
  assert.match(service.degradedNamespaces!()[0]!.error, /docs needs OAuth authorization/);

  const before = readFileSync(tokenFile, "utf8");
  const status = async () => (await rpcs.get("mcp.oauth.status")!(undefined) as Array<Record<string, unknown>>)[0]!;
  const pending = String((await status()).pendingAuthorizationUrl);
  assert.equal(String((await status()).pendingAuthorizationUrl), pending, "status never replaces the provider");
  assert.equal(readFileSync(tokenFile, "utf8"), before, "status never writes");
  const unimported = join(dir, "unimported.json");
  new FileOAuthProvider("x", fx.url, { tokenFile: unimported, importOpenClawSqlite: join(dir, "missing.sqlite"), clientName: "x" }, () => {}).status();
  assert.throws(() => statSync(unimported), { code: "ENOENT" });

  fx.state.challenge = new URL(pending).searchParams.get("code_challenge")!;
  const complete = (code: string) => rpcs.get("mcp.oauth.complete")!({ server: "docs", code }) as Promise<unknown>;
  const [first, duplicate] = await Promise.allSettled([complete("good-code"), complete("good-code")]);
  assert.deepEqual(first, { status: "fulfilled", value: { namespace: "docs", authorized: true } });
  assert.match(String((duplicate as PromiseRejectedResult).reason), /already has an mcp.oauth.complete in progress/);
  await assert.rejects(complete("good-code"), /no pending OAuth authorization/);
  assert.deepEqual(fx.grants, ["refresh_token", "authorization_code"]);
  assert.equal(readJson(tokenFile).tokens.access_token, fx.state.access, "the duplicate did not wipe the new tokens");
  while (service.degradedNamespaces!().length) await delay(10, undefined, { signal: t.signal });
  assert.deepEqual(health(), [{ namespace: "docs", status: "healthy" }]);
  assert.equal(await text(tools.get("docs__whoami")), `Bearer ${fx.state.access}`);
});

test("a revocation surfacing on resources/read degrades the namespace exactly like tools/call", { timeout: 5_000 }, async t => {
  const fx = await oauthFixture(t);
  const dir = tempDir(t);
  const tokenFile = join(dir, "docs.json");
  writeFileSync(tokenFile, tokenStore(fx.base, "access-1", "refresh-1"));
  const { tools, service } = await startMcp(t, { docs: { url: fx.url, oauth: { tokenFile } } }, dir);
  const readResource = tools.get("docs__read_mcp_resource");
  assert(readResource);
  assert.deepEqual((await readResource.execute({ uri: "docs://me" }, ctx)).content, [{ type: "text", text: "Bearer access-1" }]);
  Object.assign(fx.state, { access: "revoked", refresh: "revoked" });
  await assert.rejects(readResource.execute({ uri: "docs://me" }, ctx), { name: "McpOAuthRequiredError" });
  assert.deepEqual(service.namespaceStatuses!().map(({ status }) => status), ["unreachable"]);
  assert.match(service.degradedNamespaces!()[0]!.error, /docs needs OAuth authorization/);
});

test("OpenClaw import disambiguates multi-account same-URL stores by namespace and rejects ambiguous matches", t => {
  const dir = tempDir(t);
  const sqlite = join(dir, "openclaw-multi.sqlite");
  const db = new DatabaseSync(sqlite);
  db.exec("CREATE TABLE mcp_oauth_stores (store_key TEXT NOT NULL PRIMARY KEY, format_version INTEGER NOT NULL, store_json TEXT NOT NULL, updated_at INTEGER NOT NULL)");
  const row = (access: string, resource: string) => JSON.stringify({
    tokens: { access_token: access, token_type: "Bearer" },
    discoveryState: { authorizationServerUrl: "http://as.invalid", resourceMetadata: { resource } },
  });
  const insert = db.prepare("INSERT INTO mcp_oauth_stores VALUES (?, 1, ?, ?)");
  insert.run("acct_a-0123456789abcdef", row("token-a", "https://saas.invalid/mcp"), 1);
  insert.run("acct_b-fedcba9876543210", row("token-b", "https://saas.invalid/mcp"), 2);
  db.close();
  const make = (ns: string, warn: (m: string) => void = () => {}) =>
    new FileOAuthProvider(ns, "https://saas.invalid/mcp", { tokenFile: join(dir, `${ns}.json`), importOpenClawSqlite: sqlite, clientName: "x" }, warn);
  assert.equal(make("acct_a").tokens()?.access_token, "token-a", "acct_a gets its own older token, not acct_b's newer token");
  assert.equal(make("acct_b").tokens()?.access_token, "token-b");
  const warnings: string[] = [];
  assert.equal(make("other", m => warnings.push(m)).tokens(), undefined, "unrelated namespace refuses ambiguous multi-account URL");
  assert.match(warnings.join("\n"), /multiple stores match resource/);

  // Mixed legacy (acct_c without resource) + explicit URL store (acct_a with resource): must not give acct_c acct_a's token!
  const mixedSqlite = join(dir, "openclaw-mixed.sqlite");
  const db2 = new DatabaseSync(mixedSqlite);
  db2.exec("CREATE TABLE mcp_oauth_stores (store_key TEXT NOT NULL PRIMARY KEY, format_version INTEGER NOT NULL, store_json TEXT NOT NULL, updated_at INTEGER NOT NULL)");
  db2.prepare("INSERT INTO mcp_oauth_stores VALUES (?, 1, ?, ?)").run("acct_a-0123456789abcdef", row("token-a", "https://saas.invalid/mcp"), 2);
  db2.prepare("INSERT INTO mcp_oauth_stores VALUES (?, 1, ?, ?)").run("acct_c-1111111111111111", JSON.stringify({ tokens: { access_token: "token-c-legacy", token_type: "Bearer" } }), 1);
  db2.close();
  const mixedWarnings: string[] = [];
  const mixedProvider = new FileOAuthProvider("acct_c", "https://saas.invalid/mcp",
    { tokenFile: join(dir, "acct_c.json"), importOpenClawSqlite: mixedSqlite, clientName: "x" }, m => mixedWarnings.push(m));
  assert.equal(mixedProvider.tokens(), undefined, "mixed legacy + another account's URL store refuses ambiguous import");
  assert.match(mixedWarnings.join("\n"), /legacy store alongside another account/);
});

test("transient OAuth refresh HTTP 503 preserves tokens and does not latch pendingAuthorizationUrl across concurrent callers", async t => {
  const dir = tempDir(t);
  const tokenFile = join(dir, "transient.json");
  writeFileSync(tokenFile, tokenStore("http://as.invalid", "old-access", "keep-me-refresh"));
  const origFetch = globalThis.fetch;
  globalThis.fetch = (async () => new Response("Service Unavailable", { status: 503 })) as typeof fetch;
  t.after(() => { globalThis.fetch = origFetch; });
  const provider = new FileOAuthProvider("svc", "https://mcp.invalid/mcp", { tokenFile, clientName: "x" }, () => {});
  const [r1, r2] = await Promise.all([
    provider.fetch("https://as.invalid/token", { method: "POST", body: new URLSearchParams({ grant_type: "refresh_token", refresh_token: "keep-me-refresh" }) }),
    provider.fetch("https://as.invalid/token", { method: "POST", body: new URLSearchParams({ grant_type: "refresh_token", refresh_token: "keep-me-refresh" }) }),
  ]);
  assert.deepEqual([r1.status, r2.status], [503, 503]);
  provider.invalidateCredentials("tokens");
  assert.equal(readJson(tokenFile).tokens.refresh_token, "keep-me-refresh", "503 must not delete valid tokens");
  // Both concurrent callers hitting redirectToAuthorization must throw transient error without latching pendingAuthorizationUrl.
  assert.throws(() => provider.redirectToAuthorization(new URL("https://as.invalid/authorize?state=1")), /temporarily unavailable/);
  assert.throws(() => provider.redirectToAuthorization(new URL("https://as.invalid/authorize?state=2")), /temporarily unavailable/);
  assert.equal(provider.pendingAuthorizationUrl, undefined, "concurrent 503 must not latch pendingAuthorizationUrl");
});
