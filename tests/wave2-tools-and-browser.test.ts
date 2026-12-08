import assert from "node:assert/strict";
import { chmod, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { existsSync } from "node:fs";
import { createServer } from "node:http";
import { once } from "node:events";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { chromium } from "playwright-core";
import type { OodaRunner, Principal, ToolCallContext, TurnEvent } from "@unblocklabs/ooda-sdk";
import codexPlugin, { formatInvalidToolArguments } from "@unblocklabs/ooda-runner-codex";
import { BrowserManager } from "../packages/ooda-browser/src/manager.ts";
import { createBrowserTool } from "../packages/ooda-browser/src/tool.ts";
import { defaultConfig } from "../src/config.ts";
import { HarnessEventBus } from "../src/core/events.ts";
import { StateDb } from "../src/store/db.ts";
import { createBuiltinTools, decodeHtmlEntities, ProcessManager, readableHtml, unwrapDuckDuckGoUrl } from "../src/tools/builtins.ts";
import { createEventTools } from "../src/tools/event-tools.ts";
import { ToolRegistry } from "../src/tools/registry.ts";

const principal: Principal = { medium: "cli", chatType: "internal", userId: "tester", userName: "Tester" };

function toolContext(workspace: string, sessionId = "session-1", signal?: AbortSignal): ToolCallContext {
  return {
    agentId: "ooda",
    sessionId,
    sessionKey: `cli:${sessionId}`,
    conversationId: `conv:${sessionId}`,
    runId: "run-1",
    lane: "cli",
    principal,
    workspace,
    ...(signal ? { signal } : {}),
  };
}

async function builtinFixture(t: TestContext, overrides?: Partial<ReturnType<typeof defaultConfig>["tools"]>) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), "ooda-wave2-builtins-"));
  t.after(() => rm(workspace, { recursive: true, force: true }));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace, stateDir: path.join(workspace, "state"), skillsDirs: [path.join(workspace, "skills")] });
  if (overrides) Object.assign(cfg.tools, overrides);
  const processes = new ProcessManager();
  t.after(() => processes.stop());
  const registry = new ToolRegistry(cfg);
  registry.registerMany(createBuiltinTools(cfg, processes));
  return {
    cfg,
    workspace,
    call: (name: string, params: Record<string, unknown>, signal?: AbortSignal) =>
      registry.execute(name, params, toolContext(workspace, "session-1", signal)),
  };
}

async function writeExecutable(dir: string, name: string, source: string): Promise<string> {
  const file = path.join(dir, name);
  await writeFile(file, `#!/usr/bin/env node\n${source}\n`, "utf8");
  await chmod(file, 0o755);
  return file;
}

function registerCodexRunner(
  dir: string,
  pluginConfig: Record<string, unknown>,
  tools: Array<{ name: string; label: string; description: string; parameters: Record<string, unknown> }>,
  executeTool: (name: string, args: Record<string, unknown>) => Promise<{ content: Array<{ type: "text"; text: string }>; isError?: boolean }>,
): OodaRunner {
  let runner: OodaRunner | undefined;
  const host = {
    sdkApiVersion: 1,
    sdkMinorVersion: 6,
    agentId: "agent",
    agent: "agent",
    configPath: path.join(dir, "ooda.json"),
    workspace: dir,
    stateDir: path.join(dir, "state"),
    pluginConfig,
    defaults: { autoApproveRunnerPrompts: false, claudeIdleTimeoutSec: 0, thinkingLevel: "off" as const },
    logger: { debug() {}, info() {}, warn() {}, error() {} },
    listTools: () => tools,
    executeTool,
  };
  codexPlugin.register({
    host: host as never,
    registerRunner(value: OodaRunner) { runner = value; },
    registerTool() {},
    registerService() {},
    registerMedium() {},
    registerWakeContributor() {},
    registerObservationSink() {},
    registerToolGuard() {},
    registerToolResultTransform() {},
  } as never);
  assert.ok(runner, "codexPlugin did not register a runner");
  return runner;
}

// =============================================================================
// 1. web_fetch & web_search Hardening
// =============================================================================

test("readableHtml strips <!doctype ...> and decodes HTML entities once without double-decoding", () => {
  const html = [
    "<!doctype html>",
    '<!DOCTYPE HTML PUBLIC "-//W3C//DTD HTML 4.01//EN" "http://www.w3.org/TR/html4/strict.dtd">',
    "<html><head><title>Example &amp; Demo</title><style>body{color:red}</style></head>",
    "<body><main>",
    "<h1>Example Domain &mdash; Q&amp;A &ndash; &ldquo;Quoted&rdquo; &lsquo;Single&rsquo;</h1>",
    "<p>Use &lt;div&gt; and keep &amp;lt;escaped&amp;gt; intact; it&apos;s &#39;quoted&#39; &amp;amp; &#x27;hex&#x27; &nbsp; &#8212; &#x2013;.</p>",
    "</main></body></html>",
  ].join("\n");
  const text = readableHtml(html);
  assert.ok(!/doctype/i.test(text), `doctype leaked: ${text}`);
  assert.ok(text.includes("Example & Demo"));
  assert.ok(text.includes("Example Domain \u2014 Q&A \u2013 \u201CQuoted\u201D \u2018Single\u2019"));
  assert.ok(text.includes("Use <div> and keep &lt;escaped&gt; intact; it's 'quoted' &amp; 'hex' \u2014 \u2013."));
  assert.equal(decodeHtmlEntities("&amp;lt;&amp;amp;&#39;&#x27;&mdash;&ndash;&rsquo;&lsquo;&rdquo;&ldquo;"), "&lt;&amp;''\u2014\u2013\u2019\u2018\u201D\u201C");
  // Prototype properties must stay literal rather than resolving Object.prototype methods.
  assert.equal(decodeHtmlEntities("&constructor; &toString; &valueOf; &__proto__; &amp;"), "&constructor; &toString; &valueOf; &__proto__; &");
  assert.equal(readableHtml("<p>&constructor; &toString; &__proto__;</p>"), "&constructor; &toString; &__proto__;");
});

test("unwrapDuckDuckGoUrl unwraps tracking redirects once and leaves ordinary URLs untouched", () => {
  assert.equal(
    unwrapDuckDuckGoUrl("//duckduckgo.com/l/?uddg=https%3A%2F%2Fexample.com%2Fdocs%3Fa%3D1%26b%3D2&amp;rut=abc123"),
    "https://example.com/docs?a=1&b=2",
  );
  assert.equal(
    unwrapDuckDuckGoUrl("https://duckduckgo.com/l/?uddg=https%3A%2F%2Fexample.com%2Fpath%2520encoded"),
    "https://example.com/path%20encoded",
  );
  assert.equal(
    unwrapDuckDuckGoUrl("https://example.com/ordinary?uddg=keepme&amp;x=1"),
    "https://example.com/ordinary?uddg=keepme&x=1",
  );
});

test("web_fetch enforces streaming webFetchMaxDownloadBytes and supports 0 = unlimited", async (t) => {
  await t.test("finite cap aborts chunked stream early without consuming remaining chunks", async (t2) => {
    const { call } = await builtinFixture(t2, { webFetchMaxDownloadBytes: 100 });
    let chunksPulled = 0;
    let cancelled = false;
    t2.mock.method(globalThis, "fetch", async () => {
      const stream = new ReadableStream<Uint8Array>({
        pull(controller) {
          chunksPulled++;
          if (chunksPulled > 20) {
            controller.close();
            return;
          }
          controller.enqueue(new Uint8Array(60).fill(0x61));
        },
        cancel() {
          cancelled = true;
        },
      });
      return new Response(stream, { status: 200, headers: { "content-type": "text/plain" } });
    });

    const result = await call("web_fetch", { url: "https://example.test/huge" });
    assert.equal(result.isError, true);
    const msg = result.content[0]?.type === "text" ? result.content[0].text : "";
    assert.match(msg, /webFetchMaxDownloadBytes/i);
    assert.match(msg, /100 bytes/);
    assert.equal(cancelled, true, "oversized stream should be cancelled immediately");
    assert.ok(chunksPulled <= 3, `expected early abort, pulled ${chunksPulled} chunks`);
  });

  await t.test("finite cap rejects early on declared Content-Length header", async (t2) => {
    const { call } = await builtinFixture(t2, { webFetchMaxDownloadBytes: 64 });
    let cancelled = false;
    t2.mock.method(globalThis, "fetch", async () => {
      const stream = new ReadableStream<Uint8Array>({
        cancel() {
          cancelled = true;
        },
      });
      return new Response(stream, { status: 200, headers: { "content-type": "application/octet-stream", "content-length": "128" } });
    });

    const result = await call("web_fetch", { url: "https://example.test/declared-large.bin" });
    assert.equal(result.isError, true);
    assert.equal(cancelled, true);
    const msg = result.content[0]?.type === "text" ? result.content[0].text : "";
    assert.match(msg, /128 > 64 bytes/);
  });

  await t.test("webFetchMaxDownloadBytes = 0 allows large streamed binary downloads to disk", async (t2) => {
    const { call } = await builtinFixture(t2, { webFetchMaxDownloadBytes: 0 });
    const payload = Buffer.concat([Buffer.from("%PDF-1.7\n"), Buffer.alloc(4096, 0x42)]);
    t2.mock.method(globalThis, "fetch", async () => {
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(payload.subarray(0, 1024));
          controller.enqueue(payload.subarray(1024));
          controller.close();
        },
      });
      return new Response(stream, { status: 200, headers: { "content-type": "application/pdf" } });
    });

    const result = await call("web_fetch", { url: "https://example.test/doc.pdf" });
    assert.notEqual(result.isError, true);
    assert.equal(result.structuredContent?.binary, true);
    assert.equal(result.structuredContent?.bytes, payload.length);
    const savedPath = String(result.structuredContent?.savedPath);
    assert.deepEqual(await readFile(savedPath), payload);
  });

  await t.test("web_fetch cleans <!doctype html> and decodes entities once", async (t2) => {
    const { call } = await builtinFixture(t2);
    t2.mock.method(globalThis, "fetch", async () => new Response(
      "<!doctype html><html><body><h1>Example &amp; Co.</h1><p>&amp;lt;literal&amp;gt; &mdash; works&rsquo;!</p></body></html>",
      { status: 200, headers: { "content-type": "text/html; charset=utf-8" } },
    ));
    const result = await call("web_fetch", { url: "https://example.test/" });
    assert.notEqual(result.isError, true);
    const text = String(result.structuredContent?.text ?? "");
    assert.ok(!/doctype/i.test(text), text);
    assert.ok(text.includes("Example & Co."));
    assert.ok(text.includes("&lt;literal&gt; \u2014 works\u2019!"));
  });
});

test("web_search hardens DuckDuckGo fallback: status checks, captcha detection, entity decoding, uddg unwrapping, and timeout", async (t) => {
  const prevBrave = process.env.BRAVE_API_KEY;
  delete process.env.BRAVE_API_KEY;
  t.after(() => {
    if (prevBrave !== undefined) process.env.BRAVE_API_KEY = prevBrave;
    else delete process.env.BRAVE_API_KEY;
  });

  await t.test("unwraps uddg redirects and decodes entities once in titles and snippets", async (t2) => {
    const { call } = await builtinFixture(t2);
    const ddgHtml = `<!doctype html><html><body>
      <div class="result">
        <a rel="nofollow" class="result__a" href="//duckduckgo.com/l/?uddg=https%3A%2F%2Fexample.com%2Farticle%3Fq%3Da%26p%3D1&amp;rut=deadbeef">
          Rock &amp; Roll &mdash; &amp;lt;Guide&amp;gt;
        </a>
        <a class="result__snippet" href="//duckduckgo.com/l/?uddg=https%3A%2F%2Fexample.com">
          It&#39;s a &ldquo;great&rdquo; &amp;amp; clean read &ndash; <b>today</b>.
        </a>
      </div>
      <div class="result">
        <a href="https://docs.example.org/plain?a=1&amp;b=2" class="result__a">Plain Link</a>
      </div>
    </body></html>`;
    t2.mock.method(globalThis, "fetch", async () => new Response(ddgHtml, { status: 200, headers: { "content-type": "text/html" } }));

    const result = await call("web_search", { query: "rock guide" });
    assert.notEqual(result.isError, true);
    assert.deepEqual(result.structuredContent, {
      query: "rock guide",
      count: 2,
      results: [
        {
          title: "Rock & Roll \u2014 &lt;Guide&gt;",
          url: "https://example.com/article?q=a&p=1",
          snippet: "It's a \u201Cgreat\u201D &amp; clean read \u2013 today.",
        },
        {
          title: "Plain Link",
          url: "https://docs.example.org/plain?a=1&b=2",
          snippet: "",
        },
      ],
    });
  });

  await t.test("returns isError diagnostic on DDG HTTP 429, 403, 202, and captcha challenge pages", async (t2) => {
    const { call } = await builtinFixture(t2);
    let nextResponse: () => Response = () => new Response("rate limited", { status: 429 });
    t2.mock.method(globalThis, "fetch", async () => nextResponse());
    for (const status of [429, 403, 202]) {
      nextResponse = () => new Response("rate limited", { status });
      const res = await call("web_search", { query: "test" });
      assert.equal(res.isError, true, `expected isError for HTTP ${status}`);
      const text = res.content[0]?.type === "text" ? res.content[0].text : "";
      assert.match(text, new RegExp(`DuckDuckGo search rate-limited / HTTP ${status}`));
      assert.ok(!text.includes("No results found"));
    }

    nextResponse = () => new Response(
      '<html><body><div class="anomaly-modal">Unfortunately, bots use DuckDuckGo too. Please complete the following challenge.</div></body></html>',
      { status: 200, headers: { "content-type": "text/html" } },
    );
    const captchaRes = await call("web_search", { query: "test" });
    assert.equal(captchaRes.isError, true);
    const captchaText = captchaRes.content[0]?.type === "text" ? captchaRes.content[0].text : "";
    assert.match(captchaText, /DuckDuckGo search rate-limited/i);
    assert.ok(!captchaText.includes("No results found"));

    // Structural captcha form/class markers still trigger rate-limit diagnostics.
    nextResponse = () => new Response(
      '<html><body><form class="captcha-form" action="/verify"><div class="g-recaptcha"></div></form></body></html>',
      { status: 200, headers: { "content-type": "text/html" } },
    );
    const structCaptchaRes = await call("web_search", { query: "test" });
    assert.equal(structCaptchaRes.isError, true);

    // Ordinary HTTP 200 no-results page echoing the word "captcha" must NOT be misclassified as rate-limited.
    nextResponse = () => new Response(
      '<!doctype html><html><body><form action="/html/"><input name="q" value="captcha" /></form><div class="no-results">No results for captcha</div></body></html>',
      { status: 200, headers: { "content-type": "text/html" } },
    );
    const noResultsCaptcha = await call("web_search", { query: "captcha" });
    assert.notEqual(noResultsCaptcha.isError, true);
    const noResultsText = noResultsCaptcha.content[0]?.type === "text" ? noResultsCaptcha.content[0].text : "";
    assert.equal(noResultsText, "No results found.");
    assert.deepEqual(noResultsCaptcha.structuredContent, { query: "captcha", count: 0, results: [] });
  });

  await t.test("respects webSearchTimeoutSec finite timeout and 0 = unlimited", async (t2) => {
    let handler: (_url: unknown, init?: RequestInit) => Promise<Response> = async () => new Response("ok");
    t2.mock.method(globalThis, "fetch", (url: unknown, init?: RequestInit) => handler(url, init));

    const { call } = await builtinFixture(t2, { webSearchTimeoutSec: 0.05 });
    handler = async (_url, init) => {
      await delay(500, undefined, { signal: init?.signal ?? undefined });
      return new Response("ok", { status: 200 });
    };
    const timedOut = await call("web_search", { query: "slow" });
    assert.equal(timedOut.isError, true);
    const errText = timedOut.content[0]?.type === "text" ? timedOut.content[0].text : "";
    assert.match(errText, /Web search timed out after 0\.05s/);

    const { call: callUnlimited } = await builtinFixture(t2, { webSearchTimeoutSec: 0 });
    handler = async (_url, init) => {
      await delay(80, undefined, { signal: init?.signal ?? undefined });
      return new Response('<a class="result__a" href="https://example.test/ok">OK</a>', { status: 200 });
    };
    const okRes = await callUnlimited("web_search", { query: "patient" });
    assert.notEqual(okRes.isError, true);
    assert.equal(okRes.structuredContent?.count, 1);
  });
});

// =============================================================================
// 2. events_query Schema Clarity
// =============================================================================

test("events_query exposes actual SQL tables/columns in description and SQLite errors", async (t) => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-wave2-events-"));
  const bus = new HarnessEventBus();
  const db = new StateDb(path.join(dir, "ooda.db"), bus);
  const { tools, close } = createEventTools(db.dbPath);
  t.after(async () => {
    close();
    db.close();
    await rm(dir, { recursive: true, force: true });
  });

  db.commitIngress({
    eventKey: "e-1",
    sessionKey: "chat-1",
    prompt: "hello canonical events",
    principal: { medium: "cli", chatType: "internal", userId: "u1", userName: "Bek" },
    occurredAt: 1000,
  });

  const eventsQuery = tools.find((tool) => tool.name === "events_query");
  assert.ok(eventsQuery);
  assert.match(eventsQuery.description, /events\([^)]*searchable_text[^)]*\)/);
  assert.match(eventsQuery.description, /events\([^)]*payload_json[^)]*\)/);
  assert.match(eventsQuery.description, /sessions\([^)]*session_key[^)]*\)/);
  assert.match(eventsQuery.description, /SELECT\b.*FROM events/i);

  const ctx = toolContext(dir);
  const badCol = await eventsQuery.execute({ sql: "SELECT content FROM events" }, ctx);
  assert.equal(badCol.isError, true);
  const errText = badCol.content[0]?.type === "text" ? badCol.content[0].text : "";
  assert.match(errText, /no such column: content/i);
  assert.match(errText, /searchable_text/);
  assert.match(errText, /payload_json/);
  assert.match(errText, /sessions\(/);

  const okQuery = await eventsQuery.execute({ sql: "SELECT seq, role, searchable_text, payload_json FROM events" }, ctx);
  assert.notEqual(okQuery.isError, true);
  assert.equal((okQuery.details?.rows as unknown[]).length, 1);
});

// =============================================================================
// 3. @unblocklabs/ooda-browser WAL, JPEG screenshots, and safe same-tab act batching
// =============================================================================

test("ooda-browser enables WAL on browser-state.db, supports JPEG screenshots, and safely batches same-tab act requests", { timeout: 45_000 }, async (t) => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-wave2-browser-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  const profileDir = path.join(dir, "chrome");
  const bundled = chromium.executablePath();
  const systemChrome = existsSync(bundled) ? undefined : [
    "/usr/bin/google-chrome",
    "/usr/bin/chromium",
    "/usr/bin/chromium-browser",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  ].find((candidate) => existsSync(candidate));
  assert.ok(existsSync(bundled) || systemChrome, "Chrome/Chromium binary required for ooda-browser test");

  const chrome = await chromium.launchPersistentContext(profileDir, {
    headless: true,
    timeout: 25_000,
    ...(systemChrome ? { executablePath: systemChrome, args: ["--remote-debugging-port=0"] }
      : { args: ["--remote-debugging-port=0", "--single-process", "--no-zygote"] }),
  });
  chrome.on("dialog", () => {});

  const server = createServer((req, res) => {
    if (req.url === "/next") {
      res.writeHead(200, { "content-type": "text/html" }).end(`<!doctype html><html><body>
        <h1>Page Two</h1>
        <button id="only-on-next" onclick="window.__NEXT_CLICKED = true; document.getElementById('out').textContent = 'next-clicked'">Only Next</button>
        <output id="out">page2</output>
      </body></html>`);
      return;
    }
    res.writeHead(200, { "content-type": "text/html" }).end(`<!doctype html><html><body>
      <h1>Batch Fixture</h1>
      <input id="first" aria-label="First" />
      <input id="second" aria-label="Second" />
      <button id="combine" onclick="document.getElementById('out').textContent = document.getElementById('first').value + '+' + document.getElementById('second').value">Combine</button>
      <button id="go-next" onclick="window.location.href = '/next'">Go Next</button>
      <button id="spa-nav" onclick="history.pushState({}, '', '/spa-from-click'); document.getElementById('out').textContent = 'spa-clicked'">SPA Nav</button>
      <button id="open-alert" onclick="alert('stop now')">Open Alert</button>
      <output id="out">initial</output>
    </body></html>`);
  }).listen(0, "127.0.0.1");

  await once(server, "listening");
  const addr = server.address();
  assert.ok(addr && typeof addr !== "string");
  const baseUrl = `http://127.0.0.1:${addr.port}`;
  const [port] = (await readFile(path.join(profileDir, "DevToolsActivePort"), "utf8")).split("\n");

  const dbPath = path.join(dir, "browser-state.db");
  const manager = new BrowserManager({
    mode: "attach",
    screenshotFormat: "png",
    screenshotQuality: 80,
    profiles: { main: { cdpPort: Number(port), userDataDir: profileDir } },
  }, dbPath);
  const browserTool = createBrowserTool(manager);

  t.after(async () => {
    await manager.dispose();
    await chrome.close().catch(() => undefined);
    server.close();
  });

  const ctx = toolContext(dir, "browser-session");
  const exec = (params: Record<string, unknown>, signal?: AbortSignal) =>
    browserTool.execute(params, signal ? { ...ctx, signal } : ctx);

  // Open tab -> persists state in browser-state.db -> verify WAL mode
  const opened = await exec({ action: "open", url: `${baseUrl}/` });
  const targetId = JSON.parse(opened.content[0].type === "text" ? opened.content[0].text : "{}").targetId as string;
  assert.ok(targetId);

  const inspectDb = new DatabaseSync(dbPath, { readOnly: true });
  try {
    const mode = inspectDb.prepare("PRAGMA journal_mode").get()?.journal_mode;
    assert.equal(mode, "wal", `expected browser-state.db journal_mode=wal, got ${String(mode)}`);
  } finally {
    inspectDb.close();
  }

  // Screenshots: PNG default + explicit JPEG with quality
  const pngRes = await exec({ action: "screenshot", targetId });
  assert.equal(pngRes.content[0]?.type, "image");
  assert.equal(pngRes.content[0].mimeType, "image/png");
  const pngBytes = Buffer.from(pngRes.content[0].data, "base64");
  assert.deepEqual(pngBytes.subarray(0, 4), Buffer.from([0x89, 0x50, 0x4e, 0x47]));

  const jpegRes = await exec({ action: "screenshot", targetId, format: "jpeg", quality: 60 });
  assert.equal(jpegRes.content[0]?.type, "image");
  assert.equal(jpegRes.content[0].mimeType, "image/jpeg");
  const jpegBytes = Buffer.from(jpegRes.content[0].data, "base64");
  assert.deepEqual(jpegBytes.subarray(0, 3), Buffer.from([0xff, 0xd8, 0xff]));

  // Plugin-level screenshotFormat: "jpeg" default works without per-call format
  const jpegDefaultManager = new BrowserManager({
    mode: "attach",
    screenshotFormat: "jpeg",
    screenshotQuality: 70,
    profiles: { main: { cdpPort: Number(port), userDataDir: profileDir } },
  }, path.join(dir, "browser-state-jpeg.db"));
  t.after(() => jpegDefaultManager.dispose());
  const jpegDefaultTool = createBrowserTool(jpegDefaultManager);
  await jpegDefaultTool.execute({ action: "open", url: `${baseUrl}/` }, toolContext(dir, "jpeg-session"));
  const defaultJpegRes = await jpegDefaultTool.execute({ action: "screenshot" }, toolContext(dir, "jpeg-session"));
  assert.equal(defaultJpegRes.content[0]?.type, "image");
  assert.equal(defaultJpegRes.content[0].mimeType, "image/jpeg");

  // Take snapshot and extract refs
  const snapRes = await exec({ action: "snapshot", targetId });
  const snapText = snapRes.content[0]?.type === "text" ? snapRes.content[0].text : "";
  const refFor = (label: string) => {
    const m = new RegExp(`"${label}"[^\\n]*\\[ref=([^\\]]+)\\]`).exec(snapText);
    assert.ok(m, `Missing ref for ${label} in:\n${snapText}`);
    return m[1];
  };
  const firstRef = refFor("First");
  const secondRef = refFor("Second");
  const combineRef = refFor("Combine");

  // Backwards-compatible single-step act
  const singleRes = await exec({ action: "act", targetId, request: { kind: "fill", ref: firstRef, text: "solo" } });
  assert.notEqual(singleRes.isError, true);
  assert.equal(JSON.parse(singleRes.content[0].type === "text" ? singleRes.content[0].text : "{}").ok, true);

  // Successful multi-step batch under ONE queue acquisition
  const batchOk = await exec({
    action: "act",
    targetId,
    requests: [
      { kind: "fill", ref: firstRef, text: "alpha" },
      { kind: "fill", ref: secondRef, text: "beta" },
      { kind: "click", ref: combineRef },
      { kind: "evaluate", fn: "() => document.getElementById('out').textContent" },
    ],
  });
  assert.notEqual(batchOk.isError, true);
  const okReceipt = JSON.parse(batchOk.content[0].type === "text" ? batchOk.content[0].text : "{}") as {
    ok: boolean; completedSteps: number; totalSteps: number; results: Array<{ value?: unknown }>; stoppedReason?: string; url: string;
  };
  assert.equal(okReceipt.ok, true);
  assert.equal(okReceipt.completedSteps, 4);
  assert.equal(okReceipt.totalSteps, 4);
  assert.equal(okReceipt.stoppedReason, undefined);
  assert.equal(okReceipt.results[3]?.value, "alpha+beta");
  assert.equal(okReceipt.url, `${baseUrl}/`);

  // Step error mid-batch (step 3 of 5 has missing element ref on the same tab) -> exact completed-prefix receipt, steps 4 & 5 never execute
  const missingSameTabRef = firstRef.replace(/_[^_]+$/, "_e999");
  const batchErr = await exec({
    action: "act",
    targetId,
    requests: [
      { kind: "fill", ref: firstRef, text: "one" },
      { kind: "fill", ref: secondRef, text: "two" },
      { kind: "click", ref: missingSameTabRef },
      { kind: "click", ref: combineRef },
      { kind: "evaluate", fn: "() => { window.__SHOULD_NOT_RUN = true; }" },
    ],
  });
  assert.equal(batchErr.isError, true);
  const errReceipt = JSON.parse(batchErr.content[0].type === "text" ? batchErr.content[0].text : "{}") as {
    ok: boolean; completedSteps: number; totalSteps: number; results: unknown[]; stoppedReason?: string; url: string;
  };
  assert.equal(errReceipt.ok, false);
  assert.equal(errReceipt.completedSteps, 2);
  assert.equal(errReceipt.totalSteps, 5);
  assert.equal(errReceipt.results.length, 2);
  assert.match(String(errReceipt.stoppedReason), /Step 3.*stale browser ref/i);

  // Verify step 5 never ran
  const checkNotRun = await exec({ action: "act", targetId, request: { kind: "evaluate", fn: "() => Boolean(window.__SHOULD_NOT_RUN)" } });
  assert.equal(checkNotRun.content[0].type === "text" ? checkNotRun.content[0].text : "", "false");

  // Mid-batch navigation/document change -> stops immediately before subsequent step
  const batchNav = await exec({
    action: "act",
    targetId,
    requests: [
      { kind: "fill", ref: firstRef, text: "nav-test" },
      { kind: "evaluate", fn: "() => { history.pushState({}, '', '/spa-next'); return location.pathname; }" },
      { kind: "evaluate", fn: "() => { window.__AFTER_NAV = true; return 'bad'; }" },
      { kind: "click", selector: "#combine" },
    ],
  });
  assert.equal(batchNav.isError, true);
  const navReceipt = JSON.parse(batchNav.content[0].type === "text" ? batchNav.content[0].text : "{}") as {
    ok: boolean; completedSteps: number; totalSteps: number; results: unknown[]; stoppedReason?: string; url: string;
  };
  assert.equal(navReceipt.ok, false);
  assert.equal(navReceipt.completedSteps, 2);
  assert.equal(navReceipt.totalSteps, 4);
  assert.equal(navReceipt.results.length, 2);
  assert.match(String(navReceipt.stoppedReason), /navigation|document change/i);
  assert.equal(navReceipt.url, `${baseUrl}/spa-next`);

  // Navigate back and test dialog stopping mid-batch
  await exec({ action: "navigate", targetId, url: `${baseUrl}/` });
  const batchDialog = await exec({
    action: "act",
    targetId,
    requests: [
      { kind: "fill", selector: "#first", text: "before-dialog" },
      { kind: "click", selector: "#open-alert" },
      { kind: "fill", selector: "#second", text: "after-dialog" },
    ],
  });
  assert.equal(batchDialog.isError, true);
  const dialogReceipt = JSON.parse(batchDialog.content[0].type === "text" ? batchDialog.content[0].text : "{}") as {
    ok: boolean; completedSteps: number; totalSteps: number; results: unknown[]; stoppedReason?: string;
  };
  assert.equal(dialogReceipt.ok, false);
  assert.equal(dialogReceipt.completedSteps, 1);
  assert.equal(dialogReceipt.totalSteps, 3);
  assert.match(String(dialogReceipt.stoppedReason), /dialog pending/i);
  // Dismiss pending dialog cleanly
  await exec({ action: "dialog", targetId, accept: true });

  // Cancellation mid-batch via ctx.signal -> exact completed prefix
  const abortController = new AbortController();
  const batchCancelPromise = exec({
    action: "act",
    targetId,
    requests: [
      { kind: "fill", selector: "#first", text: "step1-done" },
      { kind: "wait", timeoutMs: 2000 },
      { kind: "fill", selector: "#second", text: "never-runs" },
    ],
  }, abortController.signal);
  await delay(100);
  abortController.abort(new Error("user cancelled"));
  const batchCancel = await batchCancelPromise;
  assert.equal(batchCancel.isError, true);
  const cancelReceipt = JSON.parse(batchCancel.content[0].type === "text" ? batchCancel.content[0].text : "{}") as {
    ok: boolean; completedSteps: number; totalSteps: number; results: unknown[]; stoppedReason?: string;
  };
  assert.equal(cancelReceipt.ok, false);
  assert.equal(cancelReceipt.completedSteps, 1);
  assert.equal(cancelReceipt.totalSteps, 3);
  assert.match(String(cancelReceipt.stoppedReason), /cancelled/i);

  // P0 #1: Batch [click(selector), click(refFromClosedTabA)] must fail BEFORE step 1 and NEVER click Tab B!
  const openedA = await exec({ action: "open", url: `${baseUrl}/` });
  const tabAId = JSON.parse(openedA.content[0].type === "text" ? openedA.content[0].text : "{}").targetId as string;
  const snapA = await exec({ action: "snapshot", targetId: tabAId });
  const snapAText = snapA.content[0]?.type === "text" ? snapA.content[0].text : "";
  const refA = /"Combine"[^\n]*\[ref=([^\]]+)\]/.exec(snapAText)?.[1];
  assert.ok(refA, `Missing Combine ref for Tab A in:\n${snapAText}`);

  const openedB = await exec({ action: "open", url: `${baseUrl}/` });
  const tabBId = JSON.parse(openedB.content[0].type === "text" ? openedB.content[0].text : "{}").targetId as string;
  // Close Tab A so refA belongs to a retired tab while Tab B is active.
  await exec({ action: "close", targetId: tabAId });

  await assert.rejects(
    exec({
      action: "act",
      requests: [
        { kind: "click", selector: "#combine" },
        { kind: "click", ref: refA },
      ],
    }),
    /Missing or stale browser ref/i,
  );
  // Tab B must NOT have been clicked!
  const tabBOut = await exec({ action: "act", targetId: tabBId, request: { kind: "evaluate", fn: "() => document.getElementById('out').textContent" } });
  assert.equal(tabBOut.content[0]?.type === "text" ? tabBOut.content[0].text : "", "initial");

  // Multiple refs belonging to different live tabs must also fail BEFORE step 1.
  const snapB = await exec({ action: "snapshot", targetId: tabBId });
  const snapBText = snapB.content[0]?.type === "text" ? snapB.content[0].text : "";
  const refB = /"Combine"[^\n]*\[ref=([^\]]+)\]/.exec(snapBText)?.[1];
  assert.ok(refB);
  const snapMain = await exec({ action: "snapshot", targetId });
  const snapMainText = snapMain.content[0]?.type === "text" ? snapMain.content[0].text : "";
  const refMain = /"Combine"[^\n]*\[ref=([^\]]+)\]/.exec(snapMainText)?.[1];
  assert.ok(refMain);
  await assert.rejects(
    exec({
      action: "act",
      requests: [
        { kind: "click", ref: refB },
        { kind: "click", ref: refMain },
      ],
    }),
    /belongs to a different tab/i,
  );
  const tabBOutAfterMix = await exec({ action: "act", targetId: tabBId, request: { kind: "evaluate", fn: "() => document.getElementById('out').textContent" } });
  assert.equal(tabBOutAfterMix.content[0]?.type === "text" ? tabBOutAfterMix.content[0].text : "", "initial");
  await exec({ action: "close", targetId: tabBId });

  // P1 #3b: Non-serializable evaluate(() => 1n) fails at step 1 and NEVER executes step 2!
  await exec({ action: "navigate", targetId, url: `${baseUrl}/` });
  const batchBigInt = await exec({
    action: "act",
    targetId,
    requests: [
      { kind: "evaluate", fn: "() => 1n" },
      { kind: "click", selector: "#combine" },
      { kind: "evaluate", fn: "() => { window.__AFTER_BIGINT = true; }" },
    ],
  });
  assert.equal(batchBigInt.isError, true);
  const bigIntReceipt = JSON.parse(batchBigInt.content[0]?.type === "text" ? batchBigInt.content[0].text : "{}") as {
    ok: boolean; completedSteps: number; totalSteps: number; results: unknown[]; stoppedReason?: string;
  };
  assert.equal(bigIntReceipt.ok, false);
  assert.equal(bigIntReceipt.completedSteps, 0);
  assert.equal(bigIntReceipt.totalSteps, 3);
  assert.equal(bigIntReceipt.results.length, 0);
  assert.match(String(bigIntReceipt.stoppedReason), /Step 1 \(evaluate\).*non-JSON-serializable/i);
  const afterBigIntCheck = await exec({
    action: "act",
    targetId,
    request: { kind: "evaluate", fn: "() => ({ out: document.getElementById('out').textContent, ran: Boolean(window.__AFTER_BIGINT) })" },
  });
  assert.deepEqual(
    JSON.parse(afterBigIntCheck.content[0]?.type === "text" ? afterBigIntCheck.content[0].text : "{}"),
    { out: "initial", ran: false },
  );

  // P0 #2a: Waiting locator aborts immediately on mid-step navigation and NEVER clicks the element on the new document!
  await exec({ action: "navigate", targetId, url: `${baseUrl}/` });
  await exec({
    action: "act",
    targetId,
    request: { kind: "evaluate", fn: "() => { setTimeout(() => { window.location.href = '/next'; }, 120); return true; }" },
  });
  const navAbortStart = Date.now();
  const batchReplacedDoc = await exec({
    action: "act",
    targetId,
    requests: [
      { kind: "click", selector: "#only-on-next", timeoutMs: 5_000 },
      { kind: "evaluate", fn: "() => { window.__SHOULD_NOT_RUN_NEXT = true; }" },
    ],
  });
  const navAbortElapsed = Date.now() - navAbortStart;
  assert.ok(navAbortElapsed < 3_000, `expected fast navigation abort, took ${navAbortElapsed}ms`);
  assert.equal(batchReplacedDoc.isError, true);
  const replacedReceipt = JSON.parse(batchReplacedDoc.content[0]?.type === "text" ? batchReplacedDoc.content[0].text : "{}") as {
    ok: boolean; completedSteps: number; totalSteps: number; results: unknown[]; stoppedReason?: string;
  };
  assert.equal(replacedReceipt.ok, false);
  assert.equal(replacedReceipt.completedSteps, 0);
  assert.equal(replacedReceipt.totalSteps, 2);
  assert.match(String(replacedReceipt.stoppedReason), /navigation|document change/i);
  await delay(100);
  const nextClickedCheck = await exec({
    action: "act",
    targetId,
    request: { kind: "evaluate", fn: "() => ({ out: document.getElementById('out')?.textContent ?? '', clicked: Boolean(window.__NEXT_CLICKED) })" },
  });
  assert.deepEqual(
    JSON.parse(nextClickedCheck.content[0]?.type === "text" ? nextClickedCheck.content[0].text : "{}"),
    { out: "page2", clicked: false },
  );

  // P0 #2b: Click that triggers navigation completes step 1 cleanly and stops batch before step 2!
  await exec({ action: "navigate", targetId, url: `${baseUrl}/` });
  const batchSpaClick = await exec({
    action: "act",
    targetId,
    requests: [
      { kind: "click", selector: "#spa-nav" },
      { kind: "evaluate", fn: "() => { window.__AFTER_SPA_CLICK = true; }" },
    ],
  });
  assert.equal(batchSpaClick.isError, true);
  const spaClickReceipt = JSON.parse(batchSpaClick.content[0]?.type === "text" ? batchSpaClick.content[0].text : "{}") as {
    ok: boolean; completedSteps: number; totalSteps: number; results: unknown[]; stoppedReason?: string; url: string;
  };
  assert.equal(spaClickReceipt.ok, false);
  assert.equal(spaClickReceipt.completedSteps, 1);
  assert.equal(spaClickReceipt.totalSteps, 2);
  assert.match(String(spaClickReceipt.stoppedReason), /navigation|document change/i);
  assert.equal(spaClickReceipt.url, `${baseUrl}/spa-from-click`);
  const spaAfterCheck = await exec({
    action: "act",
    targetId,
    request: { kind: "evaluate", fn: "() => Boolean(window.__AFTER_SPA_CLICK)" },
  });
  assert.equal(spaAfterCheck.content[0]?.type === "text" ? spaAfterCheck.content[0].text : "", "false");
});

test("ooda-browser in-flight clickCoords and unscoped press honor abort and never return ok: true", async () => {
  const hangingMouse = new Promise<void>(() => {});
  const hangingKey = new Promise<void>(() => {});
  const fakePage = {
    url: () => "https://example.test/",
    mouse: { click: () => hangingMouse },
    keyboard: { press: () => hangingKey },
  };
  const fakeTab = {
    kind: "live" as const,
    id: "tab-fake",
    owner: "sess-abort",
    page: fakePage,
    refKey: "t1.0.0",
    revision: 0,
    revisionListeners: new Set<() => void>(),
    lifetime: new AbortController(),
    latestRefs: new Set<string>(),
    snapshotBaselines: new Map(),
    messages: [],
    downloads: [],
  };
  const fakeManager = {
    actionTimeoutMs: 10_000,
    screenshotFormat: "png" as const,
    screenshotQuality: 80,
    async withTab(_owner: string, _name: string | undefined, _id: string | undefined, signal: AbortSignal | undefined, run: (tab: typeof fakeTab, sig: AbortSignal) => Promise<unknown>) {
      const sig = signal ?? new AbortController().signal;
      return run(fakeTab, sig);
    },
    async withTabBatch(_owner: string, _name: string | undefined, _id: string | undefined, _refs: readonly string[], signal: AbortSignal | undefined, run: (tab: typeof fakeTab, sig: AbortSignal, validateRef: (r: string) => string) => Promise<unknown>) {
      const sig = signal ?? new AbortController().signal;
      return run(fakeTab, sig, () => "");
    },
  };
  const tool = createBrowserTool(fakeManager as unknown as BrowserManager);

  // Single-step clickCoords aborts promptly while in-flight
  const ac1 = new AbortController();
  const p1 = tool.execute({ action: "act", request: { kind: "clickCoords", x: 10, y: 20 } }, toolContext("/tmp", "sess-abort", ac1.signal));
  await delay(20);
  ac1.abort(new Error("stop clickCoords"));
  await assert.rejects(p1, /stop clickCoords/);

  // Single-step unscoped press aborts promptly while in-flight
  const ac2 = new AbortController();
  const p2 = tool.execute({ action: "act", request: { kind: "press", key: "Enter" } }, toolContext("/tmp", "sess-abort", ac2.signal));
  await delay(20);
  ac2.abort(new Error("stop press"));
  await assert.rejects(p2, /stop press/);

  // Batched clickCoords & unscoped press abort promptly and return isError: true, ok: false
  const ac3 = new AbortController();
  const p3 = tool.execute({
    action: "act",
    requests: [{ kind: "clickCoords", x: 5, y: 5 }, { kind: "press", key: "Enter" }],
  }, toolContext("/tmp", "sess-abort", ac3.signal));
  await delay(20);
  ac3.abort(new Error("batch abort"));
  const res3 = await p3;
  assert.equal(res3.isError, true);
  const receipt3 = JSON.parse(res3.content[0]?.type === "text" ? res3.content[0].text : "{}") as { ok: boolean; completedSteps: number; stoppedReason?: string };
  assert.equal(receipt3.ok, false);
  assert.equal(receipt3.completedSteps, 0);
  assert.match(String(receipt3.stoppedReason), /cancelled/i);

  const ac4 = new AbortController();
  const p4 = tool.execute({
    action: "act",
    requests: [{ kind: "press", key: "Escape" }],
  }, toolContext("/tmp", "sess-abort", ac4.signal));
  await delay(20);
  ac4.abort(new Error("batch key abort"));
  const res4 = await p4;
  assert.equal(res4.isError, true);
  const receipt4 = JSON.parse(res4.content[0]?.type === "text" ? res4.content[0].text : "{}") as { ok: boolean; completedSteps: number; stoppedReason?: string };
  assert.equal(receipt4.ok, false);
  assert.equal(receipt4.completedSteps, 0);
  assert.match(String(receipt4.stoppedReason), /cancelled/i);
});

// =============================================================================
// 4. @unblocklabs/ooda-runner-codex Post-turn/start Idle Watchdog & Field Validation
// =============================================================================

test("Codex post-turn/start idle watchdog fires on silence, resets on notifications, pauses during host tools, and disables at 0", { timeout: 20_000 }, async (t) => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-wave2-codex-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  const turnRequest = (prompt: string) => ({
    agentId: "agent",
    sessionId: `sess-${prompt}`,
    sessionKey: `sess-${prompt}`,
    conversationId: "conv",
    runId: `run-${prompt}`,
    lane: "api" as const,
    contextStrategy: "append" as const,
    principal,
    prompt,
    systemPrompt: "",
    wakeContextBlocks: [],
    signal: t.signal,
  });

  // Shared mock Codex app-server script driven by prompt mode:
  // - "silent": acks turn/start and goes completely silent forever
  // - "streaming": sends periodic deltas every 80ms for 400ms (total > idleTimeoutSec=0.2s), then completes
  // - "host-tool": calls slow_tool (takes 400ms > idleTimeoutSec=0.2s), then completes cleanly
  // - "host-tool-then-stall": calls slow_tool (takes 350ms), receives result, then goes silent -> must stall!
  // - "slow-once": waits 350ms silently then completes (used with idleTimeoutSec: 0)
  const mockCodex = await writeExecutable(dir, "mock-codex.mjs", `
    import { createInterface } from "node:readline";
    const send = (msg) => console.log(JSON.stringify(msg));
    const threadId = "th-1";
    const turnId = "tu-1";
    let mode = "";
    let toolName = "slow_tool";
    for await (const line of createInterface({ input: process.stdin })) {
      const msg = JSON.parse(line);
      if (msg.method === "initialize") {
        send({ id: msg.id, result: {} });
      } else if (msg.method === "thread/start") {
        if (msg.params?.dynamicTools?.[0]?.name) toolName = msg.params.dynamicTools[0].name;
        send({ id: msg.id, result: { thread: { id: threadId } } });
      } else if (msg.method === "turn/start") {
        mode = msg.params?.input?.[0]?.text ?? "";
        send({ id: msg.id, result: { turn: { id: turnId, status: "inProgress" } } });
        if (mode === "silent") {
          // Intentionally silent after ack
        } else if (mode === "streaming") {
          let step = 0;
          const timer = setInterval(() => {
            step++;
            send({ method: "item/agentMessage/delta", params: { threadId, turnId, itemId: "m1", delta: "chunk" + step + " " } });
            if (step >= 5) {
              clearInterval(timer);
              send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed", items: [{ type: "agentMessage", id: "m1", text: "streamed ok" }] } } });
            }
          }, 80);
        } else if (mode === "host-tool" || mode === "host-tool-then-stall") {
          send({ id: "tc-1", method: "item/tool/call", params: { threadId, turnId, callId: "tc-1", tool: toolName, arguments: { ms: 380 } } });
        } else if (mode === "slow-once") {
          setTimeout(() => {
            send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed", items: [{ type: "agentMessage", id: "m1", text: "finished without watchdog" }] } } });
          }, 350);
        } else if (mode === "native-cmd" || mode === "native-cmd-then-stall") {
          send({ method: "item/started", params: { threadId, turnId, item: { id: "cmd-1", type: "commandExecution", command: "cargo build" } } });
          setTimeout(() => {
            send({ method: "item/completed", params: { threadId, turnId, item: { id: "cmd-1", type: "commandExecution", command: "cargo build", status: "completed", exitCode: 0, aggregatedOutput: "built" } } });
            if (mode === "native-cmd") {
              send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed", items: [{ type: "agentMessage", id: "m1", text: "after native command" }] } } });
            }
          }, 360);
        } else if (mode === "native-mcp") {
          send({ method: "item/started", params: { threadId, turnId, item: { id: "mcp-1", type: "mcpToolCall", server: "db", tool: "query", arguments: {} } } });
          setTimeout(() => {
            send({ method: "item/completed", params: { threadId, turnId, item: { id: "mcp-1", type: "mcpToolCall", server: "db", tool: "query", status: "completed", result: "rows" } } });
            send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed", items: [{ type: "agentMessage", id: "m1", text: "after native mcp" }] } } });
          }, 360);
        }
      } else if (msg.id === "tc-1") {
        if (mode === "host-tool") {
          send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed", items: [{ type: "agentMessage", id: "m1", text: "after slow tool: " + msg.result.contentItems[0].text }] } } });
        }
        // In host-tool-then-stall, stay silent after receiving tool result!
      }
    }
  `);

  const slowTools = [{
    name: "slow_tool",
    label: "Slow Tool",
    description: "Waits for ms",
    parameters: { type: "object", required: ["ms"], properties: { ms: { type: "integer", minimum: 1 } } },
  }];
  const executeSlowTool = async (_name: string, args: Record<string, unknown>) => {
    await delay(Number(args.ms ?? 350));
    return { content: [{ type: "text" as const, text: "tool-done" }] };
  };

  // 1) Silent peer stalls with "Codex turn stalled for 0.2s"
  const runnerWatchdog = registerCodexRunner(dir, { command: mockCodex, idleTimeoutSec: 0.2, killGraceMs: 100 }, slowTools, executeSlowTool);
  t.after(() => runnerWatchdog.dispose());

  const t0 = Date.now();
  await assert.rejects(
    runnerWatchdog.runTurn(turnRequest("silent")),
    (err: unknown) => err instanceof Error && err.message === "Codex turn stalled for 0.2s",
  );
  const elapsed = Date.now() - t0;
  assert.ok(elapsed >= 150 && elapsed < 2500, `expected stall near 200ms, got ${elapsed}ms`);

  // 2) Streaming notifications reset the watchdog so 400ms total > 200ms idle completes cleanly
  const deltas: string[] = [];
  const streamed = await runnerWatchdog.runTurn({
    ...turnRequest("streaming"),
    onEvent(ev: TurnEvent) { if (ev.type === "delta") deltas.push(ev.text); },
  });
  assert.equal(streamed.text, "streamed ok");
  assert.ok(deltas.length >= 5);

  // 3) Active OODA host tool pauses the watchdog (380ms > 200ms idle succeeds!)
  const afterTool = await runnerWatchdog.runTurn(turnRequest("host-tool"));
  assert.equal(afterTool.text, "after slow tool: tool-done");

  // 4) After host tool finishes, watchdog resumes fresh and catches subsequent peer silence
  await assert.rejects(
    runnerWatchdog.runTurn(turnRequest("host-tool-then-stall")),
    (err: unknown) => err instanceof Error && err.message === "Codex turn stalled for 0.2s",
  );

  // 5) idleTimeoutSec: 0 cleanly disables the watchdog
  const runnerDisabled = registerCodexRunner(dir, { command: mockCodex, idleTimeoutSec: 0, killGraceMs: 100 }, slowTools, executeSlowTool);
  t.after(() => runnerDisabled.dispose());
  const noWatchdog = await runnerDisabled.runTurn(turnRequest("slow-once"));
  assert.equal(noWatchdog.text, "finished without watchdog");

  // 6) Active Codex-native commandExecution and mcpToolCall items pause the idle watchdog
  const afterNativeCmd = await runnerWatchdog.runTurn(turnRequest("native-cmd"));
  assert.equal(afterNativeCmd.text, "after native command");
  const afterNativeMcp = await runnerWatchdog.runTurn(turnRequest("native-mcp"));
  assert.equal(afterNativeMcp.text, "after native mcp");

  // 7) After Codex-native item/completed, watchdog resumes fresh and catches subsequent peer silence
  await assert.rejects(
    runnerWatchdog.runTurn(turnRequest("native-cmd-then-stall")),
    (err: unknown) => err instanceof Error && err.message === "Codex turn stalled for 0.2s",
  );

  // 8) Long idleTimeoutSec > 24.85 days (MAX_TIMER_MS) uses startTimer chaining without clamping to 24.85d
  const thirtyDaysSec = 30 * 86_400; // 2,592,000s = 2,592,000,000ms > MAX_TIMER_MS (2,147,483,647ms)
  const MAX_TIMER_MS = 2_147_483_647;
  const realSetTimeout = globalThis.setTimeout;
  const realPerfNow = performance.now.bind(performance);
  let virtualOffsetMs = 0;
  let capturedLongTimers: Array<{ ms: number; cb: () => void }> = [];
  t.mock.method(performance, "now", () => realPerfNow() + virtualOffsetMs);
  t.mock.method(globalThis, "setTimeout", ((cb: (...args: unknown[]) => void, ms?: number, ...rest: unknown[]) => {
    if (typeof ms === "number" && ms >= 400_000_000) {
      capturedLongTimers.push({ ms, cb: () => cb(...rest) });
      return realSetTimeout(() => {}, 60_000).unref();
    }
    return realSetTimeout(cb, ms, ...rest);
  }) as typeof setTimeout);
  const runnerLongIdle = registerCodexRunner(dir, { command: mockCodex, idleTimeoutSec: thirtyDaysSec, killGraceMs: 100 }, slowTools, executeSlowTool);
  t.after(() => runnerLongIdle.dispose());
  const longTurnPromise = runnerLongIdle.runTurn(turnRequest("silent"));
  // Wait for turn/start ack to arm the first MAX_TIMER_MS chunk
  for (let attempt = 0; attempt < 100 && capturedLongTimers.length === 0; attempt++) {
    await delay(10);
  }
  assert.equal(capturedLongTimers.length, 1, "expected startTimer to schedule initial MAX_TIMER_MS chunk");
  assert.equal(capturedLongTimers[0].ms, MAX_TIMER_MS);
  // Advance past 24.85 days (MAX_TIMER_MS) -> must NOT fire watchdog yet, must re-arm remaining ~5.15 days!
  virtualOffsetMs += MAX_TIMER_MS;
  capturedLongTimers[0].cb();
  assert.equal(capturedLongTimers.length, 2, "expected startTimer to re-arm remaining duration instead of clamping to 24.85d");
  assert.ok(capturedLongTimers[1].ms > 400_000_000 && capturedLongTimers[1].ms < 500_000_000, `unexpected remainder chunk: ${capturedLongTimers[1].ms}`);
  // Advance remaining ~5.15 days -> NOW watchdog fires at 30 days!
  virtualOffsetMs += capturedLongTimers[1].ms + 1;
  capturedLongTimers[1].cb();
  await assert.rejects(
    longTurnPromise,
    (err: unknown) => err instanceof Error && err.message === `Codex turn stalled for ${thirtyDaysSec}s`,
  );
});

test("Codex returns actionable TypeBox field-path diagnostics without leaking secrets and strictly after authorization", { timeout: 10_000 }, async (t) => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-wave2-codex-val-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  // Unit check: schema-aware redaction (never echoes undeclared/map keys or secret values),
  // preserves array/tuple indices, and reports all issues/enum values without arbitrary truncation.
  const manyEnums = Array.from({ length: 15 }, (_, idx) => `opt_${idx + 1}`);
  const schema = {
    type: "object" as const,
    required: ["query", "token"],
    additionalProperties: false,
    properties: {
      query: { type: "string" as const },
      token: { type: "string" as const },
      limit: { type: "integer" as const, minimum: 1 },
      mode: { type: "string" as const, enum: ["fast", "deep"] },
      choice: { type: "string" as const, enum: manyEnums },
      env: {
        type: "object" as const,
        additionalProperties: { type: "string" as const },
      },
      items: {
        type: "array" as const,
        items: {
          type: "object" as const,
          required: ["count"],
          properties: { count: { type: "integer" as const } },
        },
      },
      pair: {
        type: "array" as const,
        prefixItems: [{ type: "string" as const }, { type: "number" as const }],
      },
      nested: {
        type: "object" as const,
        properties: {
          retries: { type: "integer" as const, minimum: 0 },
          tag: { type: "string" as const },
        },
      },
    },
  };
  const secretValue = "sk-SUPER_SECRET_DO_NOT_ECHO_12345";
  // Test >4 issues and >12 enum values without arbitrary truncation + redaction of SECRET_EXTRA and numeric map keys
  const diagnostic = formatInvalidToolArguments("search_api", schema, {
    limit: 0,
    mode: secretValue,
    choice: "bad_choice",
    env: { "4111111111111111": 123, SECRET_MAP_KEY: false },
    nested: { retries: -5, tag: 999 },
    SECRET_EXTRA: secretValue,
  });
  assert.ok(diagnostic.startsWith("Invalid arguments for search_api:"), diagnostic);
  assert.ok(!diagnostic.includes(secretValue), `secret value leaked into diagnostic: ${diagnostic}`);
  assert.ok(!diagnostic.includes("SECRET_EXTRA"), `undeclared property key leaked into diagnostic: ${diagnostic}`);
  assert.ok(!diagnostic.includes("4111111111111111"), `numeric map key leaked into diagnostic: ${diagnostic}`);
  assert.ok(!diagnostic.includes("SECRET_MAP_KEY"), `string map key leaked into diagnostic: ${diagnostic}`);
  assert.match(diagnostic, /missing required fields query, token/);
  assert.match(diagnostic, /unexpected additional properties/);
  assert.match(diagnostic, /limit: must be >= 1/);
  assert.match(diagnostic, /mode: must be one of \["fast", "deep"\]/);
  assert.match(diagnostic, /env\.\*: must be string/);
  // All 15 enum values and >4 issues must be shown without arbitrary 12-item or 4-issue caps.
  assert.ok(diagnostic.includes('"opt_15"'), `expected all 15 enum options without truncation: ${diagnostic}`);
  assert.ok(!/\(\+\d+ more\)$/.test(diagnostic), `expected no arbitrary issue cap: ${diagnostic}`);

  // Array and tuple numeric indices are preserved while sibling map numeric keys are redacted to "*"
  const collectionDiag = formatInvalidToolArguments("search_api", schema, {
    query: "ok",
    token: "ok",
    env: { "4111111111111111": 123 },
    items: [{ count: "nope" }],
    pair: ["ok", "not-a-number"],
    nested: { retries: -5, tag: 999 },
  });
  assert.ok(!collectionDiag.includes("4111111111111111"), `numeric map key leaked: ${collectionDiag}`);
  assert.match(collectionDiag, /env\.\*: must be string/);
  assert.match(collectionDiag, /items\.0\.count: must be integer/);
  assert.match(collectionDiag, /pair\.1: must be number/);
  assert.match(collectionDiag, /nested\.retries: must be >= 0/);
  assert.match(collectionDiag, /nested\.tag: must be string/);

  // propertyNames schema must also never echo the offending user key
  const propNameSchema = {
    type: "object" as const,
    propertyNames: { pattern: "^[a-z]+$" },
  };
  const propNameDiag = formatInvalidToolArguments("env_set", propNameSchema, { SECRET_BAD_KEY_999: "val" });
  assert.ok(!propNameDiag.includes("SECRET_BAD_KEY_999"), `propertyNames leaked raw key: ${propNameDiag}`);
  assert.match(propNameDiag, /invalid property name|must match pattern/);

  // End-to-end RPC check via Codex runner
  const capturedFailures: Record<string, string> = {};
  const mockCodex = await writeExecutable(dir, "mock-codex-validation.mjs", `
    import { createInterface } from "node:readline";
    const send = (msg) => console.log(JSON.stringify(msg));
    const threadId = "th-v";
    const turnId = "tu-v";
    const results = {};
    for await (const line of createInterface({ input: process.stdin })) {
      const msg = JSON.parse(line);
      if (msg.method === "initialize") send({ id: msg.id, result: {} });
      else if (msg.method === "thread/start") send({ id: msg.id, result: { thread: { id: threadId } } });
      else if (msg.method === "turn/start") {
        send({ id: msg.id, result: { turn: { id: turnId, status: "inProgress" } } });
        // 1. Unauthorized/unknown tool with invalid args must fail authorization ("Unknown tool") BEFORE schema diagnostics
        send({ id: "unauth", method: "item/tool/call", params: { threadId, turnId, callId: "unauth", tool: "secret_admin_tool", arguments: { key: 123 } } });
      } else if (msg.id === "unauth") {
        results.unauth = msg.result.contentItems[0].text;
        // 2. Authorized tool with invalid nested args + secret value
        send({ id: "bad-args", method: "item/tool/call", params: { threadId, turnId, callId: "bad-args", tool: "search_api", arguments: { mode: "sk-SECRET_VAL_999", limit: 0 } } });
      } else if (msg.id === "bad-args") {
        results.badArgs = msg.result.contentItems[0].text;
        send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed", items: [{ type: "agentMessage", id: "m1", text: JSON.stringify(results) }] } } });
      }
    }
  `);

  let executed = false;
  const runner = registerCodexRunner(
    dir,
    { command: mockCodex, idleTimeoutSec: 5, killGraceMs: 100 },
    [{ name: "search_api", label: "Search API", description: "Search", parameters: schema }],
    async () => {
      executed = true;
      return { content: [{ type: "text", text: "should not run" }] };
    },
  );
  t.after(() => runner.dispose());

  const turn = await runner.runTurn({
    agentId: "agent",
    sessionId: "sess-val",
    sessionKey: "sess-val",
    conversationId: "conv",
    runId: "run-val",
    lane: "api",
    contextStrategy: "append",
    principal,
    prompt: "validate",
    systemPrompt: "",
    wakeContextBlocks: [],
    signal: t.signal,
  });
  assert.equal(executed, false, "invalid or unauthorized tool calls must never reach host.executeTool");
  Object.assign(capturedFailures, JSON.parse(turn.text));
  assert.equal(capturedFailures.unauth, "Unknown tool: secret_admin_tool");
  assert.match(capturedFailures.badArgs, /Invalid arguments for search_api:/);
  assert.match(capturedFailures.badArgs, /query/);
  assert.match(capturedFailures.badArgs, /limit/);
  assert.match(capturedFailures.badArgs, /mode/);
  assert.ok(!capturedFailures.badArgs.includes("sk-SECRET_VAL_999"), capturedFailures.badArgs);
});
