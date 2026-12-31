import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, readdir, rm, stat, writeFile, unlink, symlink, utimes, rename } from "node:fs/promises";
import { createServer, type IncomingMessage } from "node:http";
import os from "node:os";
import path from "node:path";
import type { Duplex } from "node:stream";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { chromium, type Browser, type ConnectOverCDPTransport } from "playwright-core";
import { WebSocketServer } from "ws";
import type { ChildLifecycleEvent, EphemeralSessionEndedEvent, OodaHostContext, OodaRunner, OodaService, OodaTool, ToolCallContext, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import browserPlugin from "@unblocklabs/ooda-browser";
import { BrowserManager, installLinuxDesktopLauncher } from "../packages/ooda-browser/src/manager.ts";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";

async function fixture(t: TestContext) {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-workspace-plugins-"));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir: dir, skillsDirs: [] });
  cfg.cron.enabled = false;
  cfg.api.enabled = false;
  cfg.api.socketPath = null;
  t.after(() => rm(dir, { recursive: true, force: true }));
  const context = (sessionId: string): ToolCallContext => ({
    agentId: cfg.agent.id, sessionId, sessionKey: `cli:${sessionId}`, conversationId: sessionId,
    runId: "run-test", lane: "cli", principal: { medium: "cli", chatType: "internal" }, workspace: dir,
  });
  return { cfg, dir, context };
}

function text(result: ToolExecutionResult): string {
  assert.notEqual(result.isError, true, JSON.stringify(result.content));
  const item = result.content[0];
  assert.equal(item?.type, "text");
  return item.text;
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => { resolve = done; });
  return { promise, resolve };
}

test("browser's named-profile setting leaves the desktop launcher on the dedicated main profile", async (t) => {
  const { dir } = await fixture(t);
  const cfg = {
    profiles: { work: { userDataDir: path.join(dir, "work profile"), cdpPort: 19223 } },
    defaultProfile: "work",
    executablePath: process.execPath,
  };
  const manager = new BrowserManager(cfg, path.join(dir, "unused.db"));
  assert.equal(manager.profiles().find((profile) => profile.default)?.name, "work");
  const previous = process.env.XDG_DATA_HOME;
  process.env.XDG_DATA_HOME = dir;
  try {
    const launcher = await installLinuxDesktopLauncher(cfg);
    assert.equal(launcher, path.join(dir, "applications", "ooda-chrome.desktop"));
    const exec = (await readFile(launcher, "utf8")).split("\n").find((line) => line.startsWith("Exec="));
    assert.ok(exec);
    assert.ok(exec.includes(`"--user-data-dir=${path.join(os.homedir(), ".ooda", "chrome-profile")}"`));
    assert.ok(exec.includes('"--remote-debugging-port=18800"'));
  } finally {
    if (previous === undefined) delete process.env.XDG_DATA_HOME;
    else process.env.XDG_DATA_HOME = previous;
    await manager.dispose();
  }
});

for (const startupTimeoutMs of [0, 30_000]) test(
  `caller and shutdown abort browser startup with timeout ${startupTimeoutMs}`, { timeout: 5000 }, async (t) => {
  const { dir } = await fixture(t);
  const server = createServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); return new Promise<void>((resolve) => server.close(() => resolve())); });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const manager = new BrowserManager({
    mode: "attach", startupTimeoutMs, profiles: {
      main: { cdpUrl: `http://127.0.0.1:${address.port}` }, cdp: { cdpUrl: `ws://127.0.0.1:${address.port}` },
    },
  }, path.join(dir, "browser.db"));
  let socket: Duplex | undefined;
  try {
    const caller = new AbortController();
    const arrived = once(server, "request", { signal: t.signal });
    const rejected = assert.rejects(manager.start(undefined, caller.signal), /cancel startup/);
    const [, response] = await arrived;
    const disconnected = once(response, "close", { signal: t.signal });
    caller.abort(new Error("cancel startup"));
    await Promise.all([rejected, disconnected]);
    const retried = once(server, "request", { signal: t.signal });
    const retry = assert.rejects(manager.start(), /HTTP 503/);
    const [, retryResponse] = await retried;
    retryResponse.writeHead(503).end();
    await retry;

    const upgraded = once(server, "upgrade", { signal: t.signal });
    const stopping = assert.rejects(manager.start("cdp"), /shutting down/);
    const [request, transport] = await upgraded as [IncomingMessage, Duplex];
    socket = transport;
    const accept = createHash("sha1").update(request.headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
    socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);
    await once(socket, "data", { signal: t.signal }); // Leave the CDP command unanswered.
    await Promise.all([once(socket, "end", { signal: t.signal }), stopping, manager.dispose()]);
  } finally {
    socket?.destroy();
    server.closeAllConnections();
    await manager.dispose();
  }
});

test("browser shutdown detaches an external CDP client with an unanswered new page", { timeout: 5000 }, async (t) => {
  const { dir } = await fixture(t);
  const cdp = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(cdp, "listening");
  const address = cdp.address();
  assert.ok(address && typeof address === "object");
  const manager = new BrowserManager({ mode: "attach", startupTimeoutMs: 0, settleTimeoutMs: 0, profiles: {
    main: { cdpUrl: `ws://127.0.0.1:${address.port}` },
  } }, path.join(dir, "browser.db"));
  const created = deferred<void>();
  const detached = deferred<void>();
  const methods: string[] = [];
  cdp.on("connection", (socket) => {
    socket.on("close", () => detached.resolve());
    socket.on("message", (data) => {
      const { id, method } = JSON.parse(data.toString()) as { id: number; method: string };
      methods.push(method);
      if (method === "Target.createTarget") { created.resolve(); return; }
      const result = method === "Browser.getVersion" ? { product: "Chrome/145", revision: "test", userAgent: "Chrome/145" } : {};
      socket.send(JSON.stringify({ id, result }));
    });
  });
  try {
    const rejects = assert.rejects(manager.open("opening"), /shutting down/);
    void rejects.catch(() => undefined);
    await created.promise;
    await Promise.race([
      Promise.all([manager.dispose(), rejects, detached.promise]),
      delay(350, undefined, { ref: false }).then(() => assert.fail("shutdown remained behind Target.createTarget")),
    ]);
    assert.ok(!methods.includes("Browser.close"), "closing the client must not close the external browser");
  } finally {
    for (const socket of cdp.clients) socket.terminate();
    await manager.dispose();
    await new Promise<void>((resolve) => cdp.close(() => resolve()));
  }
});

test("browser sessions cannot target each other's tabs on a shared Chrome profile, including after reconnect", async (t) => {
  const { cfg, dir, context } = await fixture(t);
  // The CDP surrogate represents one shared profile and has no concept of OODA ownership.
  const pages = new Map<string, CdpPage>();
  let nextId = 1;
  let rejectClose: string | undefined;
  class CdpPage extends EventEmitter {
    readonly id = String(nextId++);
    parent?: CdpPage;
    private currentUrl = "about:blank";
    url = () => this.currentUrl;
    title = async () => this.currentUrl;
    goto = async (url: string) => { this.currentUrl = url; };
    bringToFront = async () => {};
    setDefaultTimeout = () => {};
    isClosed = () => !pages.has(this.id);
    opener = async () => this.parent?.isClosed() ? null : this.parent ?? null;
    close = async () => {
      if (rejectClose === this.id) throw new Error("CDP rejected close");
      this.emit("closing");
      pages.delete(this.id);
      this.emit("close");
    };
  }
  let missTarget: string | undefined;
  let holdCreation: ((page: CdpPage) => Promise<void>) | undefined;
  let holdLookup: ((page: CdpPage) => Promise<void>) | undefined;
  const chrome = Object.assign(new EventEmitter(), {
    pages: () => [...pages.values()],
    newPage: async () => {
      const page = new CdpPage();
      pages.set(page.id, page);
      await holdCreation?.(page);
      return page;
    },
    newCDPSession: async (page: CdpPage) => ({
      send: async () => {
        await holdLookup?.(page);
        if (missTarget === page.id) throw new Error("Transient CDP target lookup failure");
        return { targetInfo: { targetId: page.id } };
      },
      detach: async () => {},
    }),
  });
  const cdp = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(cdp, "listening");
  t.after(() => {
    for (const socket of cdp.clients) socket.terminate();
    return new Promise<void>((resolve) => cdp.close(() => resolve()));
  });
  t.mock.method(chromium, "connectOverCDP", async (transport: ConnectOverCDPTransport) => {
    const connection = new EventEmitter();
    let connected = true;
    return Object.assign(connection, {
      contexts: () => [chrome],
      isConnected: () => connected,
      newBrowserCDPSession: async () => ({ send: async () => ({
        targetInfos: [...pages.keys()].map((targetId) => ({ targetId })),
      }), detach: async () => {} }),
      close: async () => { connected = false; transport.close?.(); connection.emit("disconnected"); },
    }) as unknown as Browser;
  });

  const address = cdp.address();
  assert.ok(typeof address === "object" && address);
  const browserConfig = { mode: "attach", profiles: { main: { cdpUrl: `ws://127.0.0.1:${address.port}`, userDataDir: dir } } };
  cfg.plugins = [{ id: "ooda-browser", package: "@unblocklabs/ooda-browser", config: browserConfig }];
  let daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const exec = async (session: string, params: Record<string, unknown>) =>
    JSON.parse(text(await daemon.tools.execute("browser", params, context(session))));
  const [first, second] = await Promise.all([
    exec("session-a", { action: "navigate", url: "data:text/plain,A" }),
    exec("session-b", { action: "navigate", url: "data:text/plain,B" }),
  ]);
  assert.notEqual(first.targetId, second.targetId);
  const navigated = await exec("session-a", { action: "navigate", url: "data:text/plain,A2" });
  assert.equal(navigated.targetId, first.targetId);
  for (const [session, other] of [["session-a", second], ["session-b", first]] as const) {
    for (const action of ["focus", "close", "navigate"]) {
      await assert.rejects(exec(session, { action, targetId: other.targetId, url: "data:text/plain,wrong" }), /Unknown browser tab/);
    }
  }
  await daemon.stop();
  const coreDb = new DatabaseSync(path.join(dir, "ooda.db"), { readOnly: true });
  try {
    assert.equal(coreDb.prepare("SELECT name FROM sqlite_schema WHERE name = 'browser_state'").get(), undefined);
  } finally {
    coreDb.close();
  }
  const browserDb = new DatabaseSync(path.join(dir, "browser-state.db"), { readOnly: true });
  try {
    const row = browserDb.prepare("SELECT owned_tabs_json FROM browser_state WHERE profile = 'main'").get();
    assert.ok(typeof row?.owned_tabs_json === "string");
    assert.deepEqual(JSON.parse(row.owned_tabs_json), [
      { id: first.targetId, owner: "session-a", active: true },
      { id: second.targetId, owner: "session-b", active: true },
    ]);
  } finally {
    browserDb.close();
  }
  daemon = new OodaDaemon(cfg);
  await daemon.start();
  missTarget = first.targetId;
  await exec("session-a", { action: "start" });
  assert.deepEqual(await exec("session-a", { action: "tabs" }), []);
  missTarget = undefined;
  assert.deepEqual(await exec("session-a", { action: "tabs" }), [
    { targetId: first.targetId, url: "data:text/plain,A2", title: "data:text/plain,A2", active: true },
  ]);
  const parent = pages.get(first.targetId);
  assert.ok(parent);
  const popup = new CdpPage();
  popup.parent = parent;
  parent.once("closing", () => {
    pages.set(popup.id, popup);
    chrome.emit("page", popup);
  });
  await exec("session-a", { action: "stop" });
  assert.deepEqual(await exec("session-b", { action: "tabs" }), [
    { targetId: second.targetId, url: "data:text/plain,B", title: "data:text/plain,B", active: true },
  ]);
  assert.deepEqual(await exec("session-a", { action: "tabs" }), []);
  assert.ok(popup.isClosed(), "a popup arriving during session teardown must not be orphaned");

  const dbPath = path.join(dir, "browser-state.db");
  const ownedTabs = () => {
    const db = new DatabaseSync(dbPath, { readOnly: true });
    try {
      const row = db.prepare("SELECT owned_tabs_json FROM browser_state WHERE profile = 'main'").get();
      assert.ok(typeof row?.owned_tabs_json === "string");
      return JSON.parse(row.owned_tabs_json) as Array<{ owner: string; id: string; active: boolean; close?: true }>;
    } finally { db.close(); }
  };
  const owner = "terminal-session";
  const fallback = await exec(owner, { action: "open" });
  const unresolved = await exec(owner, { action: "open" });
  await daemon.stop();
  const reaper = new BrowserManager(browserConfig, dbPath);
  try {
    missTarget = unresolved.targetId;
    assert.deepEqual((await reaper.tabs(owner)).map(({ targetId, active }) => ({ targetId, active })), [
      { targetId: fallback.targetId, active: true },
    ]);
    assert.deepEqual(ownedTabs().filter((tab) => tab.owner === owner && tab.active).map((tab) => tab.id), [fallback.targetId]);
    await reaper.endSession(owner);
    assert.ok(!pages.has(fallback.targetId));
    assert.ok(pages.has(unresolved.targetId), "the failed lookup has not made the target disappear");
    assert.ok(ownedTabs().some((tab) => tab.id === unresolved.targetId && tab.close && !tab.active));
    await assert.rejects(reaper.open(owner), /session already ended/);
  } finally { await reaper.dispose(); }
  const restored = new BrowserManager(browserConfig, dbPath);
  try {
    missTarget = undefined;
    assert.deepEqual(await restored.tabs(owner), []);
    assert.ok(!pages.has(unresolved.targetId), "an unresolved ended tab must be closed, not restored");
    await assert.rejects(restored.navigate(owner, "about:blank"), /session already ended/);

    const failed = await restored.open("close-retry");
    rejectClose = failed.targetId;
    await assert.rejects(restored.close("close-retry", failed.targetId), /CDP rejected close/);
    await assert.rejects(restored.focus("close-retry", failed.targetId), /Unknown browser tab/);
    assert.ok(ownedTabs().some((tab) => tab.id === failed.targetId && tab.close && !tab.active));
    assert.deepEqual(await restored.tabs("close-retry"), []);
    assert.ok(pages.has(failed.targetId));
    rejectClose = undefined;
    assert.deepEqual(await restored.tabs("close-retry"), []);
    assert.ok(!pages.has(failed.targetId));

    await t.test("crashed targets are immediately unselectable and retain a close record", async () => {
      const crashed = await restored.open("crash");
      rejectClose = crashed.targetId;
      try {
        pages.get(crashed.targetId)!.emit("crash");
        await assert.rejects(restored.focus("crash", crashed.targetId), /Unknown browser tab/);
        assert.deepEqual(await restored.tabs("crash"), []);
        assert.ok(ownedTabs().some((tab) => tab.id === crashed.targetId && tab.close && !tab.active));
      } finally { rejectClose = undefined; }
      await restored.close("crash", crashed.targetId);
      assert.ok(!pages.has(crashed.targetId));
    });

    await t.test("failed tombstone writes still close owner admission and allow durable retry", async () => {
      const owner = "tombstone-retry";
      const fenced = await restored.open(owner);
      const db = new DatabaseSync(dbPath);
      const release = new AbortController();
      try {
        db.exec(`CREATE TRIGGER fail_tombstone BEFORE INSERT ON browser_ended_owner
          BEGIN SELECT RAISE(FAIL, 'tombstone unavailable'); END`);
        const entered = deferred<void>();
        const active = restored.withTab(owner, undefined, fenced.targetId, release.signal, async (_tab, signal) => {
          entered.resolve();
          await delay(10_000, undefined, { signal });
        });
        const interrupted = assert.rejects(active, /session ended/);
        void interrupted.catch(() => undefined);
        await entered.promise;
        await assert.rejects(restored.endSession(owner), /tombstone unavailable/);
        await assert.rejects(restored.open(owner), /session already ended/);
        await interrupted;
        db.exec("DROP TRIGGER fail_tombstone");
        await restored.endSession(owner);
        assert.ok(!pages.has(fenced.targetId));
        assert.ok(db.prepare("SELECT 1 FROM browser_ended_owner WHERE owner = ?").get(owner));
      } finally {
        release.abort();
        db.exec("DROP TRIGGER IF EXISTS fail_tombstone");
        db.close();
      }
    });

    for (const stage of ["creation", "target lookup"]) await t.test(`ending a session cancels a stalled page ${stage}`, async () => {
      const entered = deferred<CdpPage>();
      const response = deferred<void>();
      const hold = (page: CdpPage) => { entered.resolve(page); return response.promise; };
      if (stage === "creation") holdCreation = hold;
      else holdLookup = hold;
      const owner = `cancel-${stage}`;
      const interrupted = assert.rejects(restored.open(owner), /session ended/);
      void interrupted.catch(() => undefined);
      const page = await entered.promise;
      try {
        await Promise.race([
          Promise.all([restored.endSession(owner), interrupted]),
          delay(350, undefined, { ref: false }).then(() => assert.fail(`session end waited for the missing ${stage} response`)),
        ]);
        const closed = !page.isClosed() && once(page, "close", { signal: AbortSignal.timeout(1000) });
        response.resolve();
        await closed;
        assert.ok(!pages.has(page.id));
        assert.ok(!ownedTabs().some((tab) => tab.id === page.id));
      } finally {
        holdCreation = holdLookup = undefined;
        response.resolve();
      }
    });

    await t.test("offline stop records close intent and authoritative absence discharges it", async () => {
      const offline = await restored.open("offline-stop");
      await restored.dispose();
      const disconnected = new BrowserManager(browserConfig, dbPath);
      try {
        await disconnected.closeSession("offline-stop"); // The WS-only fixture cannot answer the HTTP probe.
        assert.ok(pages.has(offline.targetId));
        assert.ok(ownedTabs().some((tab) => tab.id === offline.targetId && tab.close && !tab.active));
        await pages.get(offline.targetId)!.close(); // Human closes the recorded target while OODA is offline.
        assert.deepEqual(await disconnected.tabs("offline-stop"), []);
        assert.ok(!ownedTabs().some((tab) => tab.id === offline.targetId));
      } finally { await disconnected.dispose(); }
    });
  } finally { await restored.dispose(); }
});

test("compiled browser plugin on isolated Chromium", { timeout: 45_000 }, async (t) => {
  const { cfg, dir, context } = await fixture(t);
  const profileDir = path.join(dir, "chrome");
  const bundled = chromium.executablePath();
  const systemChrome = existsSync(bundled) ? undefined : [
    "/usr/bin/google-chrome",
    "/usr/bin/chromium",
    "/usr/bin/chromium-browser",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  ].find((candidate) => existsSync(candidate));
  const launchOpts = {
    timeout: 25_000,
    ...(systemChrome ? { executablePath: systemChrome, args: ["--remote-debugging-port=0"] }
      : { args: ["--remote-debugging-port=0", "--single-process", "--no-zygote"] }),
  };
  const chrome = await chromium.launchPersistentContext(profileDir, launchOpts);
  // Leave dialogs for the CDP client under test, not the fixture's launcher connection.
  chrome.on("dialog", () => {});
  let arrive!: () => void;
  const gateReached = new Promise<void>((resolve) => { arrive = resolve; });
  let release!: () => void;
  const releaseGate = new Promise<void>((resolve) => { release = resolve; });
  const server = createServer(async (req, res) => {
    if (req.url === "/gate") {
      arrive();
      await releaseGate;
      res.end("released");
    } else if (req.url === "/file") {
      res.writeHead(200, { "content-disposition": 'attachment; filename="report.txt"' }).end("download contents");
    } else if (req.url?.startsWith("/missing")) res.writeHead(404).end("missing");
    else if (req.url === "/failed") req.socket.destroy();
    else res.writeHead(200, { "content-type": "text/html" }).end(`
      <main><h1>Fixture page ${req.url}</h1><p>Stable content before</p>
      <button onclick="document.querySelector('output').textContent = 'clicked'">Count: clicks</button>
      <output>untouched</output><p>Stable content after</p></main><footer>Outside scope</footer>
      <button id="modal" onclick="document.querySelector('output').textContent = prompt('Name?', 'default')">Prompt</button>
      <a href="/file">Download</a>
      ${req.url === "/opens-popup" ? "<script>window.open('/popup')</script>" : ""}`);
  }).listen(0, "127.0.0.1");
  let daemon: OodaDaemon | undefined;
  try {
    await once(server, "listening");
    const addr = server.address();
    assert.ok(addr && typeof addr !== "string");
    const base = `http://127.0.0.1:${addr.port}`;
    const poll = async <T>(read: () => Promise<T | undefined>): Promise<T> => {
      const signal = AbortSignal.timeout(3000);
      while (true) {
        const value = await read();
        if (value !== undefined) return value;
        await delay(20, undefined, { signal });
      }
    };
    const devToolsPort = (profile: string) => poll(async () => {
      const data = await readFile(path.join(profile, "DevToolsActivePort"), "utf8").catch(error => {
        if (error.code !== "ENOENT") throw error;
      });
      const port = data?.match(/^(\d+)\r?\n/)?.[1];
      return port ? Number(port) : undefined;
    });
    const port = await devToolsPort(profileDir);
    cfg.plugins = [{ id: "ooda-browser", package: "@unblocklabs/ooda-browser", config: {
      mode: "managed-main", profiles: { main: { cdpPort: port, userDataDir: profileDir } },
      maxConsoleMessages: 0, maxDownloads: 0, maxBaselines: 0,
      maxDiagnosticTextChars: 0, maxDiagnosticPreviewChars: 0,
    } }];
    daemon = new OodaDaemon(cfg);
    await daemon.start();
    const exec = async (session: string, params: Record<string, unknown>, signal?: AbortSignal) => {
      assert.ok(daemon);
      return text(await daemon.tools.execute("browser", params, { ...context(session), signal }));
    };
    const open = async (owner: string, route: string): Promise<string> =>
      JSON.parse(await exec(owner, { action: "open", url: base + route })).targetId;
    const refOf = (snapshot: string) => {
      const match = /Count: clicks"'? \[ref=([^\]]+)\]/.exec(snapshot);
      assert.ok(match, snapshot);
      return match[1];
    };
    const deadline = async <T>(operation: Promise<T>, message: string): Promise<T> => {
      const timer = new AbortController();
      try {
        return await Promise.race([operation, delay(3000, undefined, { signal: timer.signal }).then(() => assert.fail(message))]);
      } finally { timer.abort(); }
    };

    await t.test("an incumbent that appears after spawn keeps its browser and download routing", async () => {
      const incumbent = await fetch(`http://127.0.0.1:${port}/json/version`).then((response) => response.text());
      let probes = 0;
      const bridge = createServer((_req, res) => {
        if (++probes <= 2) res.writeHead(503).end();
        else res.writeHead(200, { "content-type": "application/json" }).end(incumbent);
      }).listen(0, "127.0.0.1");
      await once(bridge, "listening");
      const address = bridge.address();
      assert.ok(address && typeof address !== "string");
      const executablePath = path.join(dir, "incumbent-race.sh");
      await writeFile(executablePath, "#!/bin/sh\nexec /bin/sleep 30\n", { mode: 0o700 });
      const manager = new BrowserManager({ executablePath, profiles: {
        main: { cdpPort: address.port, userDataDir: path.join(dir, "incumbent-race") },
      } }, path.join(dir, "incumbent-race.db"));
      try {
        assert.ok((await manager.start()).pid, "a local child must exist without proving this attachment");
        const human = await chrome.newPage();
        await human.goto(`${base}/incumbent-download`);
        const [download] = await Promise.all([
          human.waitForEvent("download", { timeout: 3000 }), human.getByRole("link", { name: "Download" }).click(),
        ]);
        assert.equal(await readFile(await download.path(), "utf8"), "download contents");
        await manager.dispose();
        assert.equal(await human.title(), "");
        await human.close();
      } finally {
        await manager.dispose();
        bridge.closeAllConnections();
        await new Promise<void>((resolve) => bridge.close(() => resolve()));
      }
    });

    await t.test("a proven child survives a cancelled reattach and staging is retried after the last transfer", async (t) => {
      function gate() {
        let resolve!: () => void;
        const promise = new Promise<void>((done) => { resolve = done; });
        return { promise, resolve };
      }
      const reservation = createServer().listen(0, "127.0.0.1");
      await once(reservation, "listening");
      const address = reservation.address();
      assert.ok(address && typeof address !== "string");
      await new Promise<void>((resolve) => reservation.close(() => resolve()));
      const cdpPort = address.port;
      // Match the isolated Playwright fixture's process flags, while letting the
      // manager itself spawn Chrome and read the child's DevTools announcement.
      let executable = systemChrome;
      if (!executable) {
        const headless = await chromium.launchServer(launchOpts);
        try { executable = headless.process().spawnfile; }
        finally { await headless.close(); }
      }
      const chromeBin = executable.replaceAll("'", "'\\''");
      const extraFlags = systemChrome
        ? "--disable-breakpad --no-sandbox"
        : "--disable-breakpad --no-sandbox --single-process --no-zygote";
      const executablePath = path.join(dir, "test-chrome.sh");
      await writeFile(executablePath,
        `#!/bin/sh\nexec '${chromeBin}' ${extraFlags} "$@"\n`, { mode: 0o700 });
      const stateDir = path.join(dir, "owned-browser");
      await mkdir(stateDir);
      const manager = new BrowserManager({ executablePath, headless: true, settleTimeoutMs: 75, profiles: {
        main: { cdpPort, userDataDir: path.join(stateDir, "profile") },
      } }, path.join(stateDir, "browser.db"));
      let attached: Browser | undefined;
      const connect = chromium.connectOverCDP.bind(chromium);
      t.mock.method(chromium, "connectOverCDP", async (...args: Parameters<typeof connect>) => {
        return attached = await connect(...args);
      });
      const transfer = gate();
      try {
        const { pid } = await manager.start();
        assert.ok(pid && attached);
        const owner = "managed-download";
        const { targetId } = await manager.open(owner, `${base}/managed-download`);
        await manager.withTab(owner, undefined, targetId, undefined, ({ page }, signal) =>
          page.getByRole("link", { name: "Download" }).click({ signal }));
        const saved = await poll(() => manager.withTab(owner, undefined, targetId, undefined, async ({ downloads }) => downloads[0]));
        assert.equal(saved.path, path.join(stateDir, "browser-downloads", owner, "report.txt"));
        assert.equal(await readFile(saved.path, "utf8"), "download contents");
        const downloadDir = path.join(stateDir, "browser-downloads");
        const oldStaging = new Set(await readdir(downloadDir));
        await attached.close();

        const abort = new AbortController();
        const observed = gate();
        let unavailable = true;
        let probes = 0;
        const fetchReal = globalThis.fetch;
        t.mock.method(globalThis, "fetch", (input: RequestInfo | URL, init?: RequestInit) => {
          if (unavailable && String(input) === `http://127.0.0.1:${cdpPort}/json/version`) {
            if (++probes === 2) observed.resolve();
            return Promise.resolve(new Response(null, { status: 503 }));
          }
          return fetchReal(input, init);
        });
        const cancelled = assert.rejects(manager.start(undefined, abort.signal), /cancel reattach/);
        await deadline(observed.promise, "the second port probe did not start");
        abort.abort(new Error("cancel reattach"));
        await cancelled;
        unavailable = false;
        assert.equal((await manager.start()).pid, pid, "failed reattach must not kill and relaunch the existing child");

        const stagingName = (await readdir(downloadDir)).find((entry) => entry.startsWith(".staging-") && !oldStaging.has(entry));
        assert.ok(stagingName);
        const staging = path.join(downloadDir, stagingName);
        const pending = path.join(staging, "pending-download");
        const saving = gate();
        await writeFile(pending, "pending");
        await manager.withTab(owner, undefined, targetId, undefined, async ({ page }) => {
          assert.ok("emit" in page && typeof page.emit === "function");
          page.emit("download", {
            suggestedFilename: () => "pending.txt", url: () => `${base}/file`,
            saveAs: async () => { saving.resolve(); await transfer.promise; },
            delete: () => unlink(pending),
          });
        });
        await deadline(saving.promise, "the pending transfer did not start");
        await manager.dispose();
        assert.ok(existsSync(staging), "shutdown cannot remove a non-empty staging directory");
        transfer.resolve();
        await poll(async () => !existsSync(staging) || undefined);
      } finally {
        transfer.resolve();
        await manager.dispose();
      }
    });

    await t.test("only the latest scope authorizes refs, while diffs keep separate baselines", async () => {
      const owner = "latest-snapshot";
      const targetId = await open(owner, "/latest-snapshot");
      const call = (action: string, extra: Record<string, unknown> = {}, signal?: AbortSignal) =>
        exec(owner, { action, targetId, ...extra }, signal);
      const click = (ref: string) => call("act", { request: { kind: "click", ref, timeoutMs: 0 } }, AbortSignal.timeout(4000));
      const full = await call("snapshot");
      assert.match(await call("snapshot", { selector: "footer" }), /Outside scope/);
      await deadline(assert.rejects(click(refOf(full)), /stale browser ref/), "stale ref reached Playwright's locator wait");
      await call("act", { request: { kind: "evaluate", fn: "() => { document.querySelector('footer').textContent = 'Updated footer'; }" } });
      const footer = await call("snapshot", { selector: "footer", diff: true });
      assert.match(footer, /^@@ /);
      assert.match(footer, /\+.*Updated footer/);
      assert.doesNotMatch(footer, /Count: clicks/);
      const diff = await call("snapshot", { diff: true });
      assert.match(diff, /^@@ /);
      assert.match(diff, /\+.*Updated footer/);
      assert.doesNotMatch(diff, /Count: clicks/);

      const ref = refOf(await call("snapshot", { diff: false }));
      await assert.rejects(call("snapshot", { selector: ":invalid-pseudo-for-snapshot" }), /pseudo|selector/i);
      await deadline(assert.rejects(click(ref), /stale browser ref/), "failed snapshot left its predecessor's refs actionable");
    });

    await t.test("native refs bind to their owning tab, session, document, and connection; scoped diffs reset on navigation", async () => {
      const first = await open("alice", "/one");
      const second = await open("alice", "/two");
      const snapshot = { action: "snapshot", selector: "main" };
      const a = await exec("alice", { ...snapshot, targetId: first });
      const b = await exec("alice", { action: "snapshot", targetId: second });
      const ref = refOf(a);
      assert.notEqual(refOf(b), ref);
      assert.doesNotMatch(a, /Outside scope/);
      const click = { action: "act", request: { kind: "click", ref, timeoutMs: 1000 } };
      await assert.rejects(exec("alice", { ...click, targetId: second }), /different tab/);
      await assert.rejects(exec("bob", click), /another session/);
      await exec("alice", click); // Tab 2 is active; the ref must still click Tab 1.
      assert.match(await exec("alice", { action: "text", targetId: first }), /clicked/);
      assert.match(await exec("alice", { action: "text", targetId: second }), /untouched/);
      const diff = await exec("alice", { ...snapshot, targetId: first, diff: true });
      assert.match(diff, /^@@ /);
      assert.match(diff, /\+.*clicked/);
      assert.doesNotMatch(diff, /Stable content|Fixture page/);
      await exec("alice", { action: "act", targetId: first, request: { kind: "evaluate", fn:
        "() => { document.querySelector('h1').textContent = 'Updated heading'; document.querySelector('output').textContent = 'Updated output'; }" } });
      const disjoint = await exec("alice", { ...snapshot, targetId: first, diff: true });
      assert.match(disjoint, /\+.*Updated heading/);
      assert.match(disjoint, /\+.*Updated output/);
      assert.doesNotMatch(disjoint, /Stable content/);
      await exec("alice", { action: "navigate", targetId: first, url: base + "/three" });
      await assert.rejects(exec("alice", click), /stale browser ref/);
      const full = await exec("alice", { ...snapshot, targetId: first, diff: true });
      assert.match(full, /Fixture page \/three/);
      assert.doesNotMatch(full, /^@@ /);
      await daemon?.stop();
      daemon = new OodaDaemon(cfg);
      await daemon.start();
      await assert.rejects(exec("alice", { ...click, request: { ...click.request, ref: refOf(full) } }), /stale browser ref/);
    });

    await t.test("queued abort never clicks; a slow tab does not block another session or same-tab work after cancellation", async () => {
      const first = await open("queue-a", "/queue-a");
      const second = await open("queue-b", "/queue-b");
      const controller = new AbortController();
      const running = exec("queue-a", { action: "act", targetId: first,
        request: { kind: "evaluate", fn: "async () => (await fetch('/gate')).text()", timeoutMs: 0 } }, controller.signal);
      void running.catch(() => undefined);
      const queued = new AbortController();
      try {
        await deadline(gateReached, "the browser never reached the held response");
        const pending = exec("queue-a", { action: "act", targetId: first,
          request: { kind: "click", selector: "main button" } }, queued.signal);
        const rejected = assert.rejects(pending, /cancel queued action/);
        await delay(25);
        queued.abort(new Error("cancel queued action"));
        await deadline(rejected, "queued action did not reject promptly");
        assert.match(await deadline(exec("queue-b", { action: "text", targetId: second }), "another session's tab was blocked"), /queue-b/);
        controller.abort(new Error("interrupt running action"));
        await assert.rejects(running, /interrupt running action/);
        assert.match(await deadline(exec("queue-a", { action: "text", targetId: first }), "cancelled action still held the tab"), /untouched/);
      } finally {
        release();
        controller.abort(new Error("interrupt running action"));
        queued.abort(new Error("cancel queued action"));
      }
    });

    await t.test("initial-navigation popups inherit ownership; unrelated tabs stay unowned", async () => {
      const human = await chrome.newPage();
      await human.goto(base + "/human");
      await open("popups", "/opens-popup");
      const tabs = () => exec("popups", { action: "tabs" }).then((value) => JSON.parse(value) as Array<{ url: string }>);
      const owned = await poll(async () => {
        const current = await tabs();
        return current.some(({ url }) => url === base + "/popup") ? current : undefined;
      });
      assert.deepEqual(owned.map(({ url }) => url).sort(), [base + "/opens-popup", base + "/popup"]);
      assert.deepEqual(JSON.parse(await exec("other", { action: "tabs" })), []);
    });

    await t.test("an owned modal can be resolved and request failures are observable", async () => {
      const owner = "diagnostics";
      const targetId = await open(owner, "/diagnostics");
      const call = (action: string, extra: Record<string, unknown> = {}) => exec(owner, { action, targetId, ...extra });
      await assert.rejects(call("act", { request: { kind: "click", selector: "#modal" } }), /dialog pending/);
      const info = JSON.parse(await call("dialog"));
      assert.deepEqual(info.dialog, { type: "prompt", message: "Name?", defaultValue: "default" });
      await call("dialog", { accept: true, promptText: "answered" });
      assert.match(await call("text"), /answered/);
      const since = Date.now() - 1;
      await call("act", { request: { kind: "evaluate", fn: "() => Promise.allSettled([fetch('/missing?token=secret'), fetch('/failed')])" } });
      const logs = JSON.parse(await call("console", { since })) as Array<{ type: string; url: string; method: string; status: number | null; failure: string | null; timestamp: number }>;
      assert.ok(logs.some((entry) => entry.status === 404 && entry.url === base + "/missing" && entry.method === "GET"));
      assert.ok(logs.some((entry) => entry.type === "requestfailed" && entry.url === base + "/failed" && entry.failure));
      assert.deepEqual(JSON.parse(await call("console", { since: logs.at(-1)?.timestamp })), []);
    });

    await t.test("external attachment leaves human prompts and beforeunload dialogs untouched", async () => {
      const human = await chrome.newPage();
      await human.goto(`${base}/human-dialog`);
      await exec("dialog-observer", { action: "start" });
      const opened = human.waitForEvent("dialog", { timeout: 3000 });
      const pending = human.locator("#modal").click();
      void pending.catch(() => undefined);
      const prompt = await opened;
      try {
        // Give the second CDP client time to act; accepting a dialog whose peer already handled it fails.
        await delay(100);
        await prompt.accept("human answer");
        await pending;
        assert.equal(await human.locator("output").innerText(), "human answer");

        await human.evaluate(() => { window.onbeforeunload = (event) => { event.preventDefault(); event.returnValue = true; }; });
        const unloading = human.waitForEvent("dialog", { timeout: 3000 });
        const closing = human.close({ runBeforeUnload: true });
        void closing.catch(() => undefined);
        const beforeUnload = await unloading;
        assert.equal(beforeUnload.type(), "beforeunload");
        await delay(100);
        await beforeUnload.dismiss();
        await deadline(closing, "human beforeunload request did not settle after dismissal");
        assert.ok(!human.isClosed());
      } finally { await human.close(); }
    });

    await t.test("daemon shutdown dismisses a modal and interrupts a tab wait", async () => {
      const waiting = await open("shutdown-wait", "/shutdown-wait");
      const modal = await open("shutdown-modal", "/shutdown-modal");
      const blocked = exec("shutdown-wait", { action: "act", targetId: waiting,
        request: { kind: "wait", selector: "#never-visible", timeoutMs: 0 } });
      const interrupted = assert.rejects(blocked, /shutting down|disconnected/);
      void interrupted.catch(() => undefined);
      await assert.rejects(exec("shutdown-modal", { action: "act", targetId: modal,
        request: { kind: "click", selector: "#modal" } }), /dialog pending/);
      const page = chrome.pages().find((candidate) => candidate.url() === base + "/shutdown-modal");
      assert.ok(page);
      assert.ok(daemon);
      await deadline(daemon.stop(), "daemon shutdown waited for a browser action");
      await interrupted;
      assert.equal(await page.locator("output").innerText({ timeout: 1000 }), "");
    });

    await t.test("snapshot diffs honor maxDiffCells, with zero allowing larger diffs", async () => {
      // The larger gap puts the unlimited case above the default cell budget.
      for (const { maxDiffCells, gap } of [{ maxDiffCells: 1, gap: 1 }, { maxDiffCells: 0, gap: 320 }]) {
        cfg.plugins[0].config = { ...cfg.plugins[0].config, maxDiffCells };
        daemon = new OodaDaemon(cfg);
        try {
          await daemon.start();
          const call = (params: Record<string, unknown>) => exec(`diff-budget-${maxDiffCells}`, params);
          const middle = Array.from({ length: gap }, (_, i) => `<p>Preserved line ${i}</p>`).join("");
          const html = `<main><p id="first">First before</p>${middle}<p id="last">Last before</p></main>`;
          await call({ action: "open", url: `data:text/html,${encodeURIComponent(html)}` });
          await call({ action: "snapshot", selector: "main" });
          await call({ action: "act", request: { kind: "evaluate", fn: `() => {
            document.getElementById('first').textContent = 'First after';
            document.getElementById('last').textContent = 'Last after';
          }` } });
          const diff = await call({ action: "snapshot", selector: "main", diff: true });
          assert.match(diff, /^\+.*First after/m);
          assert.match(diff, /^\+.*Last after/m);
          if (maxDiffCells) {
            assert.match(diff, /^-.*Preserved line 0/m);
            assert.match(diff, /^\+.*Preserved line 0/m);
          } else {
            assert.doesNotMatch(diff, /Preserved line/);
          }
        } finally {
          await daemon.stop();
        }
      }
    });

    await t.test("terminal SDK events reap both profiles and leave idle Slack tabs alone", async () => {
      const secondProfile = path.join(dir, "chrome-secondary");
      const secondary = await chromium.launchPersistentContext(secondProfile, launchOpts);
      let service: OodaService | undefined;
      try {
        const secondPort = await devToolsPort(secondProfile);
        const stateDir = path.join(dir, "lifecycle");
        await mkdir(stateDir);
        const children = new Set<(ev: ChildLifecycleEvent) => void | Promise<void>>();
        const ephemeral = new Set<(ev: EphemeralSessionEndedEvent) => void | Promise<void>>();
        const host: Pick<OodaHostContext, "stateDir" | "pluginConfig" | "logger" | "children" | "onEphemeralSessionEnded" | "isSessionRunning"> = {
          stateDir,
          pluginConfig: { mode: "attach", profiles: {
            main: { cdpUrl: `http://127.0.0.1:${port}`, userDataDir: profileDir },
            secondary: { cdpUrl: `http://127.0.0.1:${secondPort}`, userDataDir: secondProfile },
          } },
          logger: { debug() {}, info() {}, warn: console.warn, error: console.error },
          children: {
            onEvent(listener) { children.add(listener); return () => children.delete(listener); },
            setCardMessageId() {},
          },
          onEphemeralSessionEnded(listener) { ephemeral.add(listener); return () => ephemeral.delete(listener); },
          isSessionRunning: () => false,
        };
        let tool: OodaTool | undefined;
        await browserPlugin.register({
          host: host as OodaHostContext, registerService: (value) => { service = value; },
          registerTool: (value) => { if (value.name === "browser") tool = value; },
          registerMedium() {}, registerRunner() {}, registerWakeContributor() {}, registerObservationSink() {},
        });
        assert.ok(service && tool);
        await service.start();
        const sessions = [
          { ...context("child"), sessionKey: "subagent:child", lane: "subagent" },
          { ...context("isolated-cron"), sessionKey: "cron:job:isolated", lane: "cron" },
          { ...context("slack-idle"), sessionKey: "slack:channel:thread", lane: "user", principal: { medium: "slack", chatType: "channel" } },
        ] satisfies ToolCallContext[];
        for (const [profile, browser] of [["main", chrome], ["secondary", secondary]] as const) {
          assert.ok(tool);
          for (const session of sessions) {
            text(await tool.execute({ action: "open", profile, url: `${base}/${session.sessionId}` }, session));
            assert.ok(browser.pages().some((page) => page.url() === `${base}/${session.sessionId}`));
          }
        }
        const child = {
          runId: "child-run", childSessionId: sessions[0].sessionId, parentSessionId: sessions[2].sessionId,
          label: "Child", task: "Test", runner: "test", model: null, status: "completed", medium: null,
          channelId: null, threadId: null, cardMessageId: null, startedAt: 1, endedAt: 2, resultText: null, error: null,
        } as const;
        const expectClosed = async (owner: string) => {
          await poll(async () => [chrome, secondary].every((browser) =>
            browser.pages().every((page) => page.url() !== `${base}/${owner}`)) || undefined);
          for (const browser of [chrome, secondary]) {
            assert.ok(browser.pages().some((page) => page.url() === `${base}/slack-idle`));
          }
        };
        assert.equal(children.size, 0, "modern hosts must not subscribe to both terminal events");
        assert.equal(ephemeral.size, 1);
        for (const notify of children) void notify({ type: "ended", child });
        for (const notify of ephemeral) await notify(sessions[0]);
        await expectClosed("child");
        for (const notify of ephemeral) void notify(sessions[1]);
        await expectClosed("isolated-cron");

        // This attach profile already has a download destination set by the fixture's client.
        const human = await secondary.newPage();
        await human.goto(`${base}/human-download`);
        const [download] = await Promise.all([
          human.waitForEvent("download", { timeout: 3000 }), human.getByRole("link", { name: "Download" }).click(),
        ]);
        assert.equal(await readFile(await download.path(), "utf8"), "download contents");
        await service.stop();
        service = undefined;
        assert.equal(children.size + ephemeral.size, 0);
      } finally {
        try { await service?.stop(); }
        finally { await secondary.close(); }
      }
    });
  } finally {
    release();
    try { await daemon?.stop(); }
    finally {
      await chrome.close().catch(() => undefined);
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  }
});

test("process run returns exit and output in one call and reports timeouts", { timeout: 5000 }, async (t) => {
  const { cfg, dir, context } = await fixture(t);
  cfg.tools.processRunTimeoutSec = 0.5;
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const ctx = context("session-a");
  const run = async (args: Record<string, unknown>) => {
    const result = await daemon.tools.execute("process", { action: "run", ...args }, ctx);
    const { action, ...direct } = result.structuredContent ?? {};
    assert.equal(action, "run");
    assert.deepEqual(result.details, direct);
    return [text(result), direct];
  };
  assert.deepEqual(await run({ command: 'printf "%s" "$(basename "$PWD")"; exit 7', timeoutSec: 0 }), [`[exit 7]\n${path.basename(dir)}`, {
    exitCode: 7, signal: null, timedOut: false, output: path.basename(dir), truncated: false,
  }]);
  cfg.tools.killGraceMs = 25;
  const schema = daemon.tools.list(["process"])[0].parameters;
  assert.match(schema.properties?.timeoutSec.description ?? "", /0\.5s.*0 = unlimited/);
  assert.deepEqual(await run({ command: "trap '' TERM; printf started >&2; exec sleep 3" }), [
    '[timedOut after 0.5s, signal SIGKILL — retry with higher timeoutSec (0 = unlimited) or action: "start" + "wait"]\nstarted',
    { exitCode: null, signal: "SIGKILL", timedOut: true, timeoutSec: 0.5, output: "started", truncated: false },
  ]);
});

test("web_fetch preserves article headers, transforms HTTP errors, and times out reading the body", { timeout: 5000 }, async (t) => {
  const { cfg, context } = await fixture(t);
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  const html = "<header><h1>Article title</h1></header><p>Useful error evidence.</p>" + "<script>raw-script".repeat(1000);
  const server = createServer((req, res) => {
    if (req.url === "/slow") {
      res.writeHead(200, { "content-type": "text/plain" });
      res.write("unfinished");
      return;
    }
    if (req.url === "/plain") {
      res.writeHead(200, { "content-type": "text/plain" });
      res.end("Plain text\n  preserved ☃");
      return;
    }
    res.writeHead(req.url === "/blocked" ? 403 : req.url === "/article" ? 200 : 404, { "content-type": "text/html" });
    res.end(html);
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  t.after(() => {
    server.closeAllConnections();
    return new Promise<void>((resolve) => server.close(() => resolve()));
  });
  const addr = server.address();
  assert.ok(addr && typeof addr !== "string");
  const url = `http://127.0.0.1:${addr.port}`;
  cfg.tools.webFetchMaxChars = 13;
  await daemon.start();
  const execute = (path: string, maxChars?: number) => daemon.tools.execute("web_fetch",
    { url: url + path, ...(maxChars !== undefined && { maxChars }) }, context("web-fetch"));
  const capped = await execute("/missing");
  assert.equal(capped.structuredContent?.truncated, true);
  assert.equal(capped.structuredContent?.text, "Article title");
  assert.equal(capped.structuredContent?.blocked, false);
  const blocked = await execute("/blocked", 0);
  assert.equal(blocked.isError, true);
  assert.equal(blocked.structuredContent?.ok, false);
  assert.equal(blocked.structuredContent?.status, 403);
  assert.equal(blocked.structuredContent?.blocked, true);
  assert.equal((await execute("/article", 0)).structuredContent?.text, "Article title\n\nUseful error evidence.");
  assert.equal((await execute("/plain", 0)).structuredContent?.text, "Plain text\n  preserved ☃");
  daemon.tools.registerResultTransform(({ result }) => result.structuredContent?.status === 404
    ? { ...result, isError: false, content: [{ type: "text", text: String(result.structuredContent.text) }] } : result);
  const transformed = await execute("/missing", 0);
  assert.equal(transformed.isError, true);
  assert.deepEqual(transformed.content, [{ type: "text", text: "Article title\n\nUseful error evidence." }]);
  cfg.tools.webFetchTimeoutSec = 0.1;
  const slow = await execute("/slow");
  assert.equal(slow.isError, true);
  assert.match(JSON.stringify(slow.content), /timed out|aborted/i);
});

test("web_fetch saves typed and sniffed binary bodies privately without putting bytes in context", { timeout: 5000 }, async (t) => {
  const { cfg, context } = await fixture(t);
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  const pdf = Buffer.from("%PDF-1.7\nraw PDF objects");
  const fixtures = [
    ["/report.pdf", Buffer.from("Declared PDF body"), ".pdf", "Application/PDF; version=1.7"],
    ["/mislabelled?name=../../escape", pdf, ".pdf", "text/plain"],
    ["/binary", Buffer.from([1, 0, 255]), ".bin", "text/plain"],
    ["/cbor", Buffer.from([0xa1, 0x61, 0x6b, 0x01]), ".bin", "application/cbor"],
  ] as const;
  const server = createServer((req, res) => {
    const fixture = fixtures.find(([route]) => route === req.url);
    if (!fixture) { res.writeHead(404).end(); return; }
    const [, body, , contentType] = fixture;
    res.writeHead(200, { "content-type": contentType });
    res.end(body);
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); return new Promise<void>((resolve) => server.close(() => resolve())); });
  const addr = server.address();
  assert.ok(addr && typeof addr !== "string");
  await daemon.start();
  const saved: string[] = [];
  for (const [route, body, ext, contentType] of fixtures) {
    const url: string = `http://127.0.0.1:${addr.port}${route}`;
    const result = await daemon.tools.execute("web_fetch", { url, maxChars: 1 }, context("web-download"));
    const { savedPath, ...summary } = result.structuredContent ?? {};
    assert.ok(typeof savedPath === "string", `Expected a download for ${contentType}`);
    assert.equal(path.dirname(savedPath), path.join(cfg.agent.stateDir, "downloads"));
    assert.equal(path.extname(savedPath), ext);
    assert.deepEqual(summary, {
      ok: true, status: 200, url, contentType,
      binary: true, bytes: body.byteLength,
      hint: "Use process to inspect the download (e.g. pdftotext for PDFs or Python for other formats).",
    });
    assert.deepEqual(JSON.parse(text(result)), result.structuredContent);
    assert.deepEqual(await readFile(savedPath), body);
    assert.equal((await stat(savedPath)).mode & 0o777, 0o600);
    saved.push(savedPath);
  }
  const dir = path.dirname(saved[0]);
  const sweep = daemon as unknown as { workerTasks: Set<Promise<unknown>>; pruneStorage(now: number): void };
  let now = Date.now();
  const prune = async () => {
    now += (cfg.storage.pruneIntervalSec + 1) * 1000;
    sweep.pruneStorage(now);
    await Promise.all(sweep.workerTasks);
  };
  await mkdir(path.join(dir, "folder"));
  await symlink(saved[3], path.join(dir, "link"));
  for (const [i, file] of saved.entries()) {
    const when = new Date(now - [20, 5, 2, 1][i] * 86400000);
    await utimes(file, when, when);
  }
  const info = t.mock.method(console, "info", () => {});
  cfg.storage.downloadsRetentionDays = 0;
  await prune();
  assert.ok(saved.every(file => existsSync(file)));
  cfg.storage.downloadsRetentionDays = 14;
  await prune();
  assert.deepEqual(saved.map(file => existsSync(file)), [false, true, true, true]);
  cfg.storage.downloadsMaxBytes = fixtures[3][1].length;
  await prune();
  assert.deepEqual(saved.map(file => existsSync(file)), [false, false, false, true]);
  assert.ok((await readdir(dir)).includes("link"));
  assert.ok((await stat(path.join(dir, "folder"))).isDirectory());
  assert.match(JSON.stringify(info.mock.calls.map(call => call.arguments)), /deletedDownloads.*2/);
  cfg.storage.downloadsMaxBytes = 1;
  const recent = new Date(now + cfg.storage.pruneIntervalSec * 1000);
  await utimes(saved[3], recent, recent);
  await prune();
  assert.deepEqual(await readFile(saved[3]), fixtures[3][1], "the byte limit spares a new download");
  cfg.storage.downloadsMinAgeSec = 0;
  await rename(dir, dir + "-old");
  await symlink(dir + "-old", dir);
  await prune();
  assert.deepEqual(await readFile(saved[3]), fixtures[3][1]);
  await unlink(dir);
  await rename(dir + "-old", dir);
  const newest = new Date(now + cfg.storage.pruneIntervalSec * 1000);
  await utimes(saved[3], newest, newest);
  await prune();
  assert.ok(!existsSync(saved[3]), "zero grace allows immediate byte-limit eviction");
});

test("compiled MCP plugin infers stdio, filters paginated discovery by raw tool name, and stops its child", async (t) => {
  const { cfg, dir, context } = await fixture(t);
  const sdk = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/index.js"));
  const stdio = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/stdio.js"));
  const schemas = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/types.js"));
  const server = `
    import { Server } from ${sdk};
    import { StdioServerTransport } from ${stdio};
    import { ListToolsRequestSchema, CallToolRequestSchema } from ${schemas};
    const server = new Server({ name: "inline", version: "1" }, { capabilities: { tools: {} } });
    const echo = { name: "echo", inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] } };
    const other = { name: "inbox.check", inputSchema: { type: "object" } };
    server.setRequestHandler(ListToolsRequestSchema, ({ params }) => params?.cursor
      ? { tools: [echo] }
      : { tools: [other], nextCursor: "more" });
    server.setRequestHandler(CallToolRequestSchema, ({ params }) => ({
      content: [{ type: "text", text: JSON.stringify({ echoed: params.arguments.text, pid: process.pid }) }],
    }));
    await server.connect(new StdioServerTransport());
  `;
  const local = { transport: "stdio", command: process.execPath, args: ["--input-type=module", "-e", server] };
  cfg.plugins = [{ id: "ooda-mcp", package: "@unblocklabs/ooda-mcp", config: { startupTimeoutMs: 0, servers: {
    missing: { transport: "stdio", command: path.join(dir, "does-not-exist") },
    local: { command: local.command, args: local.args },
    include: { ...local, toolFilter: { include: ["inbox.check"] } },
    exclude: { ...local, toolFilter: { exclude: ["inbox.check"] } },
    both: { ...local, toolFilter: { include: ["echo"], exclude: ["echo"] } },
    empty: { ...local, toolFilter: { include: [] } },
    malformed: { ...local, toolFilter: { include: [42] } },
  } } }];
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const tools = daemon.tools.list();
  // Natural sanitized names: a remote name outside [A-Za-z0-9_-] keeps its readable form.
  assert.deepEqual(tools.map(({ name }) => name).filter((name) => name.includes("__")).sort(), [
    "empty__echo", "empty__inbox_check", "exclude__echo", "include__inbox_check", "local__echo", "local__inbox_check",
  ].sort());
  const tool = tools.find((entry) => entry.name === "local__echo");
  assert.ok(tool);
  assert.deepEqual(tool.parameters, { type: "object", properties: { text: { type: "string" } }, required: ["text"] });
  const result = JSON.parse(text(await daemon.tools.execute("local__echo", { text: "hello MCP" }, context("session-a"))));
  assert.equal(result.echoed, "hello MCP");
  assert.ok(Number.isInteger(result.pid));
  await daemon.stop();
  assert.throws(() => process.kill(result.pid, 0), { code: "ESRCH" });
});

test("MCP startup deadline spans all discovery pages and does not publish partial results", async (t) => {
  const { cfg } = await fixture(t);
  const sdk = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/index.js"));
  const stdio = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/stdio.js"));
  const schemas = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/types.js"));
  const server = `
    import { setTimeout as delay } from "node:timers/promises";
    import { Server } from ${sdk};
    import { StdioServerTransport } from ${stdio};
    import { ListToolsRequestSchema } from ${schemas};
    const server = new Server({ name: "paged", version: "1" }, { capabilities: { tools: {} } });
    server.setRequestHandler(ListToolsRequestSchema, async ({ params }) => {
      const page = Number(params?.cursor ?? 0);
      await delay(300);
      return {
        tools: [{ name: 'page' + page, inputSchema: { type: 'object' } }],
        nextCursor: page < 4 ? String(page + 1) : undefined,
      };
    });
    await server.connect(new StdioServerTransport());
  `;
  cfg.plugins = [{ id: "ooda-mcp", package: "@unblocklabs/ooda-mcp", config: {
    startupTimeoutMs: 1100,
    servers: { paged: { transport: "stdio", command: process.execPath, args: ["--input-type=module", "-e", server] } },
  } }];
  const warn = t.mock.method(console, "warn", () => {});
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  assert.deepEqual(daemon.tools.list().filter(({ name }) => name.startsWith("paged__")), []);
  assert.ok(warn.mock.calls.some(({ arguments: [message] }) => /MCP startup timed out after 1100 ms/.test(String(message))));
  await daemon.stop();
});

interface OtlpAttributes {
  attributes: Array<{ key: string; value: { stringValue: string } }>;
}

interface OtlpSpan extends OtlpAttributes {
  name: string;
  traceId: string;
  spanId: string;
  parentSpanId?: string;
  events?: Array<OtlpAttributes & { name: string }>;
  status: { code: number };
}

interface OtlpPoint extends OtlpAttributes {
  asInt?: string;
  count?: string;
  sum?: number;
  explicitBounds?: number[];
  bucketCounts?: string[];
  startTimeUnixNano?: string;
  timeUnixNano: string;
}

interface OtlpMetric {
  name: string;
  sum?: { aggregationTemporality: number; isMonotonic: boolean; dataPoints: OtlpPoint[] };
  histogram?: { aggregationTemporality: number; dataPoints: OtlpPoint[] };
  gauge?: { dataPoints: OtlpPoint[] };
}

const otlpLabels = ({ attributes }: OtlpAttributes) =>
  Object.fromEntries(attributes.map(({ key, value }) => [key, value.stringValue]));

async function otlpReceiver(t: TestContext, reply: (url?: string) => [status: number, body: string] = () => [200, "{}"]) {
  const packets: Array<{ body: string; url?: string; method?: string; token?: string | string[]; contentType?: string }> = [];
  const received = new EventEmitter();
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    packets.push({
      body: Buffer.concat(chunks).toString("utf8"), url: req.url, method: req.method,
      token: req.headers["x-test-token"], contentType: req.headers["content-type"],
    });
    const [status, body] = reply(req.url);
    res.writeHead(status, { "content-type": "application/json" }).end(body);
    received.emit("packet");
  }).listen(0, "127.0.0.1");
  t.after(() => new Promise<void>((resolve, reject) => {
    server.close((error) => error ? reject(error) : resolve());
    server.closeAllConnections();
  }));
  await once(server, "listening");
  const addr = server.address();
  assert.ok(addr && typeof addr !== "string");
  return {
    endpoint: `http://127.0.0.1:${addr.port}`, packets,
    async waitFor(count: number) {
      const signal = AbortSignal.timeout(3000);
      while (packets.length < count) await once(received, "packet", { signal });
    },
  };
}

test("compiled OTLP observer exports correlated, content-free traces, metrics, and logs despite collector rejection", async (t) => {
  const { cfg, context } = await fixture(t);
  const { endpoint, packets } = await otlpReceiver(t, (url) => [url?.includes("/v1/traces") ? 503 : 200, "{}"]);
  cfg.plugins = [{ id: "ooda-otel", package: "@unblocklabs/ooda-otel", config: {
    endpoint: `${endpoint}/otlp/v1/traces/?tenant=fixture`, serviceName: "test-harness", node: "test-node",
    headers: { "x-test-token": "token", "Content-Type": "text/plain" }, flushIntervalMs: 60_000, queueMaxSize: 0,
  } }];
  const warn = t.mock.method(console, "warn", () => {});
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const runner: OodaRunner = {
    id: "otel-fixture",
    capabilities: {
      supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false,
      enforcesHarnessToolList: true, supportsImages: false,
    },
    async runTurn(req) {
      req.onEvent?.({ type: "tool_start", toolCallId: "script", toolName: "codemode", args: {} });
      const nested = { toolCallId: "tool1", toolName: "event_search", parentToolCallId: "script", nested: true };
      req.onEvent?.({ type: "tool_start", ...nested, args: { query: "SENSITIVE_ARGS" } });
      req.onEvent?.({ type: "tool_end", ...nested, isError: true, durationMs: 7, summary: "SENSITIVE_SUMMARY" });
      req.onEvent?.({ type: "tool_end", toolCallId: "script", toolName: "codemode", isError: false, durationMs: 10 });
      const child = { agentId: req.agentId, runId: "child1", childSessionId: "child-session", parentSessionId: req.sessionId, label: "SENSITIVE_LABEL" };
      daemon.engine.observe({ kind: "child_run", phase: "spawned", ...child, timestampMs: Date.now() });
      daemon.engine.observe({ kind: "child_run", phase: "completed", ...child, timestampMs: Date.now() });
      daemon.engine.observe({
        kind: "child_run", ...child, phase: "killed", runId: "child2", childSessionId: "killed-session", timestampMs: Date.now(),
      });
      return {
        runId: req.runId, sessionId: req.sessionId, text: "SENSITIVE_RESULT", runner: this.id,
        model: "model", durationMs: 1100, usage: { inputTokens: 23, outputTokens: 9, cacheReadTokens: 2, cacheWriteTokens: 3 },
      };
    },
    async steer() { return false; },
    async abort() { return false; },
    async dispose() {},
  };
  daemon.engine.registerRunner(runner);
  const { principal, sessionKey } = context("session-a");
  const turnResult = await daemon.engine.runTurn({ sessionKey, principal, prompt: "SENSITIVE_PROMPT", runner: runner.id });
  assert.equal(turnResult.text, "SENSITIVE_RESULT");
  await daemon.stop();

  assert.equal(packets.length, 3);
  const read = (signal: string, resourceKey: string, scopeKey: string) => {
    const packet = packets.find(({ url }) => url === `/otlp/v1/${signal}?tenant=fixture`);
    assert.ok(packet, `missing ${signal} payload`);
    assert.equal(packet.method, "POST");
    assert.equal(packet.token, "token");
    assert.equal(packet.contentType, "application/json");
    assert.doesNotMatch(packet.body, /SENSITIVE_/);
    const envelope = JSON.parse(packet.body)[resourceKey][0];
    assert.deepEqual(otlpLabels(envelope.resource), {
      "service.name": "test-harness", agent_id: cfg.agent.id, "openclaw.harness.id": "ooda", node: "test-node",
    });
    assert.equal(envelope[scopeKey][0].scope.name, "ooda-otel");
    return envelope[scopeKey][0];
  };
  const spans: OtlpSpan[] = read("traces", "resourceSpans", "scopeSpans").spans;
  const metrics: OtlpMetric[] = read("metrics", "resourceMetrics", "scopeMetrics").metrics;
  const logs: Array<OtlpAttributes & {
    traceId: string; spanId: string; severityNumber: number; severityText: string; timeUnixNano: string; body: { stringValue: string };
  }> = read("logs", "resourceLogs", "scopeLogs").logRecords;
  const allowlist = new Set([
    "agent_id", "status", "operation", "result", "error_type", "openclaw.harness.id", "openclaw.agent", "openclaw.lane",
    "openclaw.provider", "openclaw.model", "openclaw.toolName", "openclaw.outcome", "gen_ai.operation.name",
    "gen_ai.provider.name", "gen_ai.request.model", "gen_ai.token.type", "gen_ai.tool.name", "error.type",
  ]);
  for (const { attributes } of [
    ...spans, ...spans.flatMap(({ events }) => events ?? []), ...logs,
    ...metrics.flatMap((metric) => (metric.sum ?? metric.histogram ?? metric.gauge)?.dataPoints ?? []),
  ]) {
    for (const { key } of attributes) assert.ok(allowlist.has(key), `unexpected attribute: ${key}`);
  }
  const turn = spans.find((span) => span.name === "ooda.turn");
  const model = spans.find((span) => span.name === "ooda.model");
  const tool = spans.find((span) => span.name === "ooda.tool" && otlpLabels(span)["gen_ai.tool.name"] === "event_search");
  const script = spans.find((span) => span.name === "ooda.tool" && otlpLabels(span)["gen_ai.tool.name"] === "codemode");
  assert.ok(turn && model && tool && script);
  assert.match(turn.traceId, /^[0-9a-f]{32}$/);
  assert.equal(turn.parentSpanId, undefined);
  assert.equal(spans.length, 6);
  for (const span of spans.filter((span) => span !== turn)) {
    assert.equal(span.traceId, turn.traceId);
    assert.equal(span.parentSpanId, span === tool ? script.spanId : turn.spanId);
    assert.match(span.spanId, /^[0-9a-f]{16}$/);
  }
  assert.equal(otlpLabels(turn)["openclaw.lane"], "cli");
  assert.equal(otlpLabels(model)["openclaw.provider"], runner.id);
  assert.equal(otlpLabels(model)["openclaw.model"], "model");
  assert.ok(model.events?.some((event) => event.name === "gen_ai.token.count=23" && otlpLabels(event)["gen_ai.token.type"] === "input"));
  assert.equal(otlpLabels(tool)["openclaw.toolName"], "event_search");
  assert.equal(otlpLabels(tool).status, "error");
  assert.equal(tool.status.code, 2);

  const counter = (name: string) => {
    const sum = metrics.find((metric) => metric.name === name)?.sum;
    assert.ok(sum);
    assert.equal(sum.aggregationTemporality, 2);
    assert.equal(sum.isMonotonic, true);
    return sum.dataPoints;
  };
  const [turnCount] = counter("ooda_turns_total");
  assert.equal(turnCount.asInt, "1");
  assert.deepEqual(otlpLabels(turnCount), {
    agent_id: cfg.agent.id, "openclaw.harness.id": "ooda", "openclaw.lane": "cli",
    "openclaw.provider": runner.id, "gen_ai.request.model": "model", status: "ok",
  });
  const tokens = counter("ooda_model_tokens_total");
  assert.deepEqual(Object.fromEntries(tokens.map((point) => [otlpLabels(point)["gen_ai.token.type"], point.asInt])), {
    input: "23", output: "9", cache_read: "2", cache_write: "3",
  });
  const toolCounts = counter("ooda_tool_calls_total");
  assert.deepEqual(Object.fromEntries(toolCounts.map((point) => [otlpLabels(point)["gen_ai.tool.name"], point.asInt])),
    { codemode: "1", event_search: "1" });
  const toolCount = toolCounts.find((point) => otlpLabels(point)["gen_ai.tool.name"] === "event_search")!;
  assert.equal(otlpLabels(toolCount).result, "executed");
  assert.deepEqual(Object.fromEntries(counter("ooda_child_runs_total").map((point) => [otlpLabels(point).status, point.asInt])),
    { ok: "1", aborted: "1" });
  for (const [name, bounds, duration] of [
    ["ooda_turn_duration_ms", [100, 500, 1000, 2500, 5000, 10000, 30000, 60000, 180000], undefined],
    ["ooda_model_duration_ms", [100, 500, 1000, 2500, 5000, 15000, 60000], 1100],
    ["ooda_tool_duration_ms", [10, 50, 200, 1000, 5000, 30000], 7],
  ] as const) {
    const histogram = metrics.find((metric) => metric.name === name)?.histogram;
    assert.ok(histogram);
    assert.equal(histogram.aggregationTemporality, 2);
    const point = name === "ooda_tool_duration_ms"
      ? histogram.dataPoints.find((point) => otlpLabels(point)["gen_ai.tool.name"] === "event_search")!
      : histogram.dataPoints[0];
    assert.equal(point.count, "1");
    assert.deepEqual(point.explicitBounds, bounds);
    assert.equal(typeof point.sum, "number");
    if (duration !== undefined) assert.equal(point.sum, duration);
    const bucket = bounds.findIndex((bound) => point.sum! <= bound);
    assert.deepEqual(point.bucketCounts, Array.from({ length: bounds.length + 1 }, (_, i) =>
      i === (bucket < 0 ? bounds.length : bucket) ? "1" : "0"));
  }
  assert.equal(metrics.find((metric) => metric.name === "ooda_active_turns")?.gauge?.dataPoints[0].asInt, "0");

  for (const log of logs) {
    assert.match(log.timeUnixNano, /^[0-9]+$/);
    assert.equal(log.traceId, turn.traceId);
    assert.ok(spans.some((span) => span.spanId === log.spanId));
  }
  const logFor = (kind: string, phase?: string, toolName?: string) => {
    const log = logs.find(({ body }) => {
      const summary = JSON.parse(body.stringValue);
      return summary.kind === kind && summary.phase === phase && (!toolName || summary.toolName === toolName);
    });
    assert.ok(log, `missing ${kind} ${phase ?? ""} log`);
    return { log, summary: JSON.parse(log.body.stringValue) };
  };
  const modelLog = logFor("model");
  assert.equal(modelLog.log.spanId, model.spanId);
  assert.equal(modelLog.log.severityNumber, 9);
  assert.equal(modelLog.log.severityText, "INFO");
  assert.deepEqual(modelLog.summary, {
    kind: "model", agentId: cfg.agent.id, runId: turnResult.runId, sessionId: turnResult.sessionId, lane: "cli",
    runner: runner.id, model: "model", durationMs: 1100, inputTokens: 23, outputTokens: 9,
    cacheReadTokens: 2, cacheWriteTokens: 3, cacheHitPct: 2 / 28 * 100, status: "ok",
  });
  const actionLog = logFor("action", undefined, "event_search");
  assert.equal(actionLog.log.spanId, tool.spanId);
  assert.equal(actionLog.log.severityNumber, 17);
  assert.equal(actionLog.log.severityText, "ERROR");
  assert.equal(actionLog.summary.toolName, "event_search");
  assert.equal(actionLog.summary.status, "error");
  const aborted = logFor("child_run", "killed");
  assert.equal(aborted.log.severityNumber, 13);
  assert.equal(aborted.log.severityText, "WARN");
  assert.equal(aborted.summary.status, "aborted");
  const failure = warn.mock.calls.find(({ arguments: [message] }) => String(message).includes("OTLP export failed"));
  assert.ok(failure);
  assert.deepEqual(JSON.parse(String(failure.arguments[0]).split("OTLP export failed ")[1]),
    { failedExports: 1, droppedSpans: 6, error: "HTTP 503" });
});

test("OTLP periodically exports cumulative metrics while active or dirty and stays quiet when unchanged", async (t) => {
  const { cfg } = await fixture(t);
  const { endpoint, packets, waitFor } = await otlpReceiver(t);
  const interval = 40;
  cfg.plugins = [{ id: "ooda-otel", package: "@unblocklabs/ooda-otel", config: {
    endpoint, flushIntervalMs: interval, activeSpanTtlMs: 0,
    exportTimeoutMs: 0, traces: false, logs: false,
  } }];
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const turn = { kind: "turn", agentId: cfg.agent.id, sessionId: "test-session", lane: "cli", runner: "pi", model: "test-model" } as const;
  const start = (runId: string) => daemon.engine.observe({ ...turn, runId, phase: "start", timestampMs: Date.now() });
  const end = (runId: string) => daemon.engine.observe({ ...turn, runId, phase: "end", durationMs: 100, timestampMs: Date.now() });
  const snapshot = (index: number): OtlpMetric[] => {
    assert.equal(packets[index].url, "/v1/metrics");
    const { resource, scopeMetrics } = JSON.parse(packets[index].body).resourceMetrics[0];
    assert.deepEqual(otlpLabels(resource), { "service.name": "ooda-harness", agent_id: cfg.agent.id, "openclaw.harness.id": "ooda" });
    return scopeMetrics[0].metrics;
  };
  const active = (index: number) => snapshot(index).find((metric) => metric.name === "ooda_active_turns")?.gauge?.dataPoints[0];
  const count = (index: number) => snapshot(index).find((metric) => metric.name === "ooda_turns_total")?.sum?.dataPoints[0];
  start("first");
  await waitFor(1);
  assert.equal(active(0)?.asInt, "1");
  await waitFor(2);
  assert.equal(active(1)?.asInt, "1");
  end("first");
  await waitFor(3);
  assert.equal(active(2)?.asInt, "0");
  assert.equal(count(2)?.asInt, "1");
  await delay(3 * interval);
  assert.equal(packets.length, 3);
  start("second");
  end("second");
  await daemon.stop();
  assert.equal(packets.length, 4);
  assert.equal(count(3)?.asInt, "2");
  assert.match(count(2)?.startTimeUnixNano ?? "", /^[0-9]+$/);
  assert.equal(count(3)?.startTimeUnixNano, count(2)?.startTimeUnixNano);
});

test("OTLP drops stale turns from the active gauge and stops exporting unchanged metrics", async (t) => {
  const { cfg } = await fixture(t);
  const { endpoint, packets, waitFor } = await otlpReceiver(t);
  const interval = 40;
  // Control span age independently of HTTP and scheduling latency.
  t.mock.timers.enable({ apis: ["Date"], now: 1000 });
  cfg.plugins = [{ id: "ooda-otel", package: "@unblocklabs/ooda-otel", config: {
    endpoint, flushIntervalMs: interval, activeSpanTtlMs: 100, traces: false, logs: false,
  } }];
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  daemon.engine.observe({
    kind: "turn", phase: "start", agentId: cfg.agent.id, runId: "stale", sessionId: "otel",
    lane: "cli", runner: "pi", timestampMs: Date.now(),
  });
  await waitFor(1);
  assert.equal(otlpActiveTurns(packets[0].body), "1");
  t.mock.timers.setTime(1100);
  await waitFor(2);
  assert.equal(otlpActiveTurns(packets[1].body), "0");
  await delay(3 * interval);
  assert.equal(packets.length, 2);
});

function otlpActiveTurns(body: string): string | undefined {
  const metrics: OtlpMetric[] = JSON.parse(body).resourceMetrics[0].scopeMetrics[0].metrics;
  return metrics.find(({ name }) => name === "ooda_active_turns")?.gauge?.dataPoints[0].asInt;
}

test("OTLP does not accumulate work during a stalled export and shuts down with a zero gauge", { timeout: 5000 }, async (t) => {
  const { cfg } = await fixture(t);
  const gauges: Array<string | undefined> = [];
  const requests = new EventEmitter();
  const server = createServer(async (req, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    gauges.push(otlpActiveTurns(Buffer.concat(chunks).toString()));
    if (gauges.length === 1) requests.emit("stalled", response);
    else response.end("{}");
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); return new Promise<void>((resolve) => server.close(() => resolve())); });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  cfg.plugins = [{ id: "ooda-otel", package: "@unblocklabs/ooda-otel", config: {
    endpoint: `http://127.0.0.1:${address.port}`, flushIntervalMs: 20, exportTimeoutMs: 0, traces: false, logs: false,
  } }];
  t.mock.timers.enable({ apis: ["setInterval"] });
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const arrived = once(requests, "stalled", { signal: t.signal });
  daemon.engine.observe({
    kind: "turn", phase: "start", agentId: cfg.agent.id, runId: "waiting", sessionId: "otel",
    lane: "cli", runner: "pi", timestampMs: Date.now(),
  });
  await new Promise<void>((resolve) => setImmediate(resolve));
  t.mock.timers.tick(20);
  const [response] = await arrived;
  // Count promise allocations during repeated polls while the HTTP response remains pending.
  const { createHook } = await import("node:async_hooks");
  let queuedPromises = 0;
  const hook = createHook({ init(_id, type) { if (type === "PROMISE") queuedPromises++; } });
  hook.enable();
  try { t.mock.timers.tick(20_000); }
  finally { hook.disable(); }
  await Promise.all([once(response, "close", { signal: t.signal }), daemon.stop()]);
  assert.deepEqual({ queuedPromises, gauges }, { queuedPromises: 0, gauges: ["1", "0"] });
});

test("OTLP cache-hit percentages use the usage hint before the legacy runner fallback", async (t) => {
  const { cfg } = await fixture(t);
  const { endpoint, packets } = await otlpReceiver(t);
  cfg.plugins = [{ id: "ooda-otel", package: "@unblocklabs/ooda-otel", config: {
    endpoint, traces: false, metrics: false, flushIntervalMs: 60_000,
  } }];
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  for (const [runId, runner, cacheReadIncludedInInput] of [
    ["opt-in", "custom-cli", true], ["legacy", "codex-cli", undefined], ["opt-out", "codex-cli", false],
    ["warmed", "pi", undefined],
  ] as const) {
    const model = {
      kind: "model", agentId: cfg.agent.id, runId, sessionId: "session", runner, model: "model",
      timestampMs: Date.now(), durationMs: 10, inputTokens: 100, cacheReadTokens: 50,
      usage: { cacheReadIncludedInInput },
      // Two pings read 30 cached tokens and 40 fresh ones: the conversation itself reused 20 of 80.
      ...(runId === "warmed" && { cacheWarm: { count: 2, inputTokens: 40, outputTokens: 2, cacheReadTokens: 30, cacheWriteTokens: 0, cost: 0.1 } }),
    } as const;
    daemon.engine.observe(model);
  }
  await daemon.stop();
  assert.equal(packets.length, 1);
  const logs = JSON.parse(packets[0].body).resourceLogs[0].scopeLogs[0].logRecords as Array<{ body: { stringValue: string } }>;
  const summaries = logs.map(({ body }) => JSON.parse(body.stringValue));
  assert.deepEqual(Object.fromEntries(summaries.map(({ runId, cacheHitPct }) => [runId, cacheHitPct])),
    { "opt-in": 50, legacy: 50, "opt-out": 50 / 150 * 100, warmed: 20 / 80 * 100 });
});

test("invalid OTLP config warns instead of preventing daemon startup", async (t) => {
  const { cfg } = await fixture(t);
  cfg.plugins = [{ id: "ooda-otel", package: "@unblocklabs/ooda-otel", config: { endpoint: "not a URL" } }];
  const warn = t.mock.method(console, "warn", () => {});
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  assert.ok(warn.mock.calls.some(({ arguments: [message] }) => /invalid config/i.test(String(message))));
  await daemon.stop();
});

test("OTLP reports partial collector rejections without replaying accepted telemetry", async (t) => {
  const { cfg } = await fixture(t);
  const interval = 30;
  const { endpoint, packets, waitFor } = await otlpReceiver(t, (url) => {
    const partialSuccess = url === "/v1/traces" ? { rejectedSpans: "1" }
      : url === "/v1/logs" ? { rejectedLogRecords: 1 }
      : { rejectedDataPoints: "1", errorMessage: "do not echo collector text" };
    return [200, JSON.stringify({ partialSuccess })];
  });
  cfg.plugins = [{ id: "ooda-otel", package: "@unblocklabs/ooda-otel", config: { endpoint, flushIntervalMs: interval } }];
  const warn = t.mock.method(console, "warn", () => {});
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  daemon.engine.observe({
    kind: "turn", phase: "end", agentId: cfg.agent.id, runId: "rejected", sessionId: "otel",
    lane: "cli", runner: "pi", timestampMs: Date.now(),
  });
  await waitFor(3);
  await delay(3 * interval);
  daemon.engine.observe({
    kind: "turn", phase: "end", agentId: cfg.agent.id, runId: "rejected-on-stop", sessionId: "otel",
    lane: "cli", runner: "pi", timestampMs: Date.now(),
  });
  await daemon.stop();
  assert.deepEqual(packets.map(({ url }) => url).sort(), ["/v1/logs", "/v1/logs", "/v1/metrics", "/v1/metrics", "/v1/traces", "/v1/traces"]);
  const partial = warn.mock.calls.filter(({ arguments: [message] }) => String(message).includes("OTLP partial success"));
  const losses = {
    partialExports: 3, droppedSpans: 1, droppedLogs: 1, rejectedDataPoints: 1,
  };
  assert.deepEqual(partial.map(call => JSON.parse(String(call.arguments[0]).split("OTLP partial success ")[1])),
    [losses, losses], "shutdown bypasses the warning cooldown exactly once");
});
