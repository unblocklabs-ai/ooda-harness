import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { once } from "node:events";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import { chromium } from "playwright-core";
import type { ToolCallContext } from "@unblocklabs/ooda-sdk";
import { BrowserManager, readTabConsole, type BrowserTab } from "../src/manager.ts";
import { createBrowserTool } from "../src/tool.ts";

function makeCtx(workspace: string, sessionId = "s1"): ToolCallContext {
  return {
    agentId: "ooda",
    sessionId,
    sessionKey: `cli:${sessionId}`,
    conversationId: `conv:${sessionId}`,
    runId: "run-1",
    lane: "cli",
    principal: { medium: "cli", chatType: "internal", userId: "tester", userName: "Tester" },
    workspace,
  };
}

test("browser tool declares focus and all parameters and defaults snapshot diff to true when baseline exists", () => {
  const calls: Array<{ selector?: string; diff: boolean }> = [];
  const fakeManager = {
    actionTimeoutMs: 5_000,
    screenshotFormat: "png" as const,
    screenshotQuality: 80,
    async snapshot(_owner: string, _id: string | undefined, _profile: string | undefined, selector: string | undefined, diff: boolean) {
      calls.push({ selector, diff });
      return diff ? "(no changes)" : "full-tree";
    },
  };
  const tool = createBrowserTool(fakeManager as unknown as BrowserManager);
  const props = tool.parameters.properties as Record<string, { type?: string }>;
  assert.equal(props.focus?.type, "string");
  assert.equal(props.all?.type, "boolean");

  return (async () => {
    const ctx = makeCtx(os.tmpdir());
    await tool.execute({ action: "snapshot", focus: "pricing table" }, ctx);
    await tool.execute({ action: "snapshot", diff: false }, ctx);
    await tool.execute({ action: "snapshot", diff: true, selector: "main" }, ctx);
    assert.deepEqual(calls, [
      { selector: undefined, diff: true },
      { selector: undefined, diff: false },
      { selector: "main", diff: true },
    ]);
  })();
});

test("readTabConsole returns unread entries by default, supports all:true and since overrides, and preserves separate buffers", () => {
  const tab = {
    consoleMessages: [
      { type: "error", text: "TypeError: boom", timestamp: 100 },
      { type: "warn", text: "deprecation", timestamp: 300 },
    ],
    networkFailures: [
      { type: "http-error", url: "https://example.test/a", method: "GET", status: 404, failure: null, timestamp: 200 },
    ],
    lastDiagnosticTimestamp: 300,
    consoleReadCursor: 0,
  } as unknown as BrowserTab;

  const first = readTabConsole(tab);
  assert.deepEqual(first.map((e) => e.timestamp), [100, 200, 300]);
  assert.equal(tab.consoleReadCursor, 300);

  // Subsequent default read returns only unread (none yet).
  assert.deepEqual(readTabConsole(tab), []);

  // Explicit all:true returns full merged ring.
  assert.deepEqual(readTabConsole(tab, { all: true }).map((e) => e.timestamp), [100, 200, 300]);

  // Explicit since filters strictly after timestamp without losing unread state.
  assert.deepEqual(readTabConsole(tab, { since: 150 }).map((e) => e.timestamp), [200, 300]);

  // New arrival shows up on next default unread read.
  tab.consoleMessages.push({ type: "error", text: "second error", timestamp: 400 });
  assert.deepEqual(readTabConsole(tab).map((e) => e.timestamp), [400]);
  assert.deepEqual(readTabConsole(tab), []);
});

test("ooda-browser integration: default snapshot diff, split console/network rings, unread console cursor, and slim act batch receipt", { timeout: 30_000 }, async (t) => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-browser-v028-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  const profileDir = path.join(dir, "chrome");
  const bundled = chromium.executablePath();
  const systemChrome = existsSync(bundled) ? undefined : [
    "/usr/bin/google-chrome",
    "/usr/bin/chromium",
    "/usr/bin/chromium-browser",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  ].find((candidate) => existsSync(candidate));
  assert.ok(existsSync(bundled) || systemChrome, "Chrome/Chromium binary required");

  const chrome = await chromium.launchPersistentContext(profileDir, {
    headless: true,
    timeout: 25_000,
    ...(systemChrome ? { executablePath: systemChrome, args: ["--remote-debugging-port=0"] }
      : { args: ["--remote-debugging-port=0", "--single-process", "--no-zygote"] }),
  });

  const server = createServer((req, res) => {
    if (req.url?.startsWith("/missing")) {
      res.writeHead(404).end("not found");
      return;
    }
    res.writeHead(200, { "content-type": "text/html" }).end(`<!doctype html><html><body>
      <h1 id="title">Initial</h1>
      <input id="box" aria-label="Box" />
      <output id="out">0</output>
    </body></html>`);
  }).listen(0, "127.0.0.1");

  await once(server, "listening");
  const addr = server.address();
  assert.ok(addr && typeof addr !== "string");
  const baseUrl = `http://127.0.0.1:${addr.port}`;
  const [port] = (await readFile(path.join(profileDir, "DevToolsActivePort"), "utf8")).split("\n");

  const manager = new BrowserManager({
    mode: "attach",
    maxConsoleMessages: 5,
    maxNetworkFailures: 3,
    profiles: { main: { cdpPort: Number(port), userDataDir: profileDir } },
  }, path.join(dir, "browser.db"));
  const tool = createBrowserTool(manager);

  t.after(async () => {
    await manager.dispose();
    await chrome.close().catch(() => undefined);
    server.close();
  });

  const ctx = makeCtx(dir, "s-v028");
  const exec = async (params: Record<string, unknown>) => {
    const res = await tool.execute(params, ctx);
    const text = res.content[0]?.type === "text" ? res.content[0].text : "";
    return { res, text };
  };

  const opened = await exec({ action: "open", url: `${baseUrl}/` });
  const targetId = JSON.parse(opened.text).targetId as string;

  // 1. First snapshot returns full tree and records baseline.
  const snap1 = await exec({ action: "snapshot", targetId });
  assert.match(snap1.text, /Initial/);

  // 2. Second snapshot without diff param defaults to diff=true -> "(no changes — pass diff:false for full snapshot)".
  const snap2 = await exec({ action: "snapshot", targetId });
  assert.match(snap2.text, /^\(no changes/);
  assert.match(snap2.text, /diff:false/);

  // 3. Mutate DOM -> default snapshot returns unified diff only.
  await exec({
    action: "act",
    targetId,
    request: { kind: "evaluate", fn: "() => { document.getElementById('out').textContent = '42'; }" },
  });
  const snap3 = await exec({ action: "snapshot", targetId });
  assert.match(snap3.text, /^@@ /);
  assert.match(snap3.text, /\+.*42/);
  assert.doesNotMatch(snap3.text, /Initial/);

  // 4. Explicit diff:false returns full snapshot again.
  const snap4 = await exec({ action: "snapshot", targetId, diff: false });
  assert.match(snap4.text, /Initial/);
  assert.match(snap4.text, /42/);

  // 5. Split console & network rings: burst of 404s does NOT evict JS console error; unread cursor advances.
  await exec({
    action: "act",
    targetId,
    request: {
      kind: "evaluate",
      fn: `async () => {
        console.error("REAL_JS_ERROR");
        for (let i = 0; i < 6; i++) await fetch('/missing-' + i);
      }`,
    },
  });
  const unread1 = JSON.parse((await exec({ action: "console", targetId })).text) as Array<{ type: string; text?: string; status?: number }>;
  assert.ok(unread1.some((e) => e.type === "error" && e.text === "REAL_JS_ERROR"), "JS error must survive 404 burst");
  assert.equal(unread1.filter((e) => e.type === "http-error").length, 3, "network ring bounded independently to 3");

  // Second console call without new logs returns empty unread list.
  const unread2 = JSON.parse((await exec({ action: "console", targetId })).text) as unknown[];
  assert.deepEqual(unread2, []);

  // all:true returns the buffered ring again.
  const allLogs = JSON.parse((await exec({ action: "console", targetId, all: true })).text) as Array<{ type: string; text?: string }>;
  assert.ok(allLogs.some((e) => e.type === "error" && e.text === "REAL_JS_ERROR"));

  // 6. Slim act batch receipt omits unchanged step url and retains final receipt.url.
  const batch = await exec({
    action: "act",
    targetId,
    requests: [
      { kind: "fill", selector: "#box", text: "hello" },
      { kind: "evaluate", fn: "() => document.getElementById('box').value" },
    ],
  });
  const receipt = JSON.parse(batch.text) as {
    ok: boolean; url: string; results: Array<{ step: number; kind: string; value?: unknown; url?: string }>;
  };
  assert.equal(receipt.ok, true);
  assert.equal(receipt.url, `${baseUrl}/`);
  assert.equal(receipt.results[0]?.url, undefined);
  assert.equal(receipt.results[1]?.url, undefined);
  assert.equal(receipt.results[1]?.value, "hello");
});
