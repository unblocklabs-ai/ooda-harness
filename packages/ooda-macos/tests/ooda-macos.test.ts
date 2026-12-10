import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import type { OodaPluginApi, ToolCallContext } from "@unblocklabs/ooda-sdk";
import { workspaceOutput } from "../src/capture-output.ts";
import { resolveMacosConfig, resolveVncConfig, type MacosConfig } from "../src/config.ts";
import { inspectDesktop } from "../src/desktop.ts";
import { DesktopLease } from "../src/desktop-lease.ts";
import {
  FrameStore,
  PeekabooDriver,
  PeekabooError,
  SessionFrameRegistry,
  imageDimensions,
  type AppQuitOptions,
  type CaptureOptions,
  type CapturedScreen,
  type ClickOptions,
  type DragOptions,
  type LogicalBounds,
  type MacDriver,
  type ScrollOptions,
  type Transport,
  type UiReadout,
} from "../src/driver.ts";
import plugin, { MacosExecRuntime, createMacosExecTool } from "../src/index.ts";
import { createMacosTools } from "../src/tools.ts";

// Minimal 1x1 PNG header + valid dimensions helper
function makePng(width: number, height: number): Buffer {
  const buf = Buffer.alloc(33);
  Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]).copy(buf, 0);
  buf.writeUInt32BE(13, 8);
  buf.write("IHDR", 12, "ascii");
  buf.writeUInt32BE(width, 16);
  buf.writeUInt32BE(height, 20);
  return buf;
}

function makeJpeg(width: number, height: number): Buffer {
  // SOI + APP0 (length 4) + SOF0 (length 11, precision 8, height, width) + EOI
  const buf = Buffer.from([
    0xff, 0xd8,
    0xff, 0xe0, 0x00, 0x04, 0x00, 0x00,
    0xff, 0xc0, 0x00, 0x0b, 0x08,
    (height >> 8) & 0xff, height & 0xff,
    (width >> 8) & 0xff, width & 0xff,
    0x01, 0x01, 0x11, 0x00,
    0xff, 0xd9,
  ]);
  return buf;
}

class FakeDriver implements MacDriver {
  calls: Array<{ method: string; args: unknown; via?: Transport }> = [];
  appsData: unknown = {
    apps: [
      { name: "Microsoft Excel", bundle_id: "com.microsoft.Excel", pid: 101, process_start_identity_decimal: "9001", is_active: true, is_hidden: false },
      { name: "Google Chrome", bundle_id: "com.google.Chrome", pid: 202, process_start_identity_decimal: "9002", is_active: false, is_hidden: false },
    ],
  };
  dialogData: unknown = null;
  dialogError?: Error;
  windowsByApp = new Map<string, unknown>();
  windowsErrorByApp = new Map<string, Error>();
  uiReadout: UiReadout = {
    app: "Microsoft Excel",
    windowId: 500,
    windowTitle: "npv.xlsx",
    elements: [
      { id: "e1", role: "AXStaticText", label: "NPV", value: "$480.33" },
      { id: "e2", role: "AXTextField", identifier: "formula_bar", value: "=NPV(B2,B4:B8)+B3", focused: true },
    ],
    totalElements: 2,
  };
  nextFrame: Partial<CapturedScreen["frame"]> = {
    mode: "frontmost",
    app: "Microsoft Excel",
    bundleId: "com.microsoft.Excel",
    pid: 101,
    windowId: 500,
    windowTitle: "Book1",
    logicalBounds: { x: 100, y: 50, width: 2000, height: 1000 },
    imageWidth: 1000,
    imageHeight: 500,
  };

  setActiveWindow(windowId: number, bounds = this.nextFrame.logicalBounds!) {
    this.windowsByApp.set("Microsoft Excel", {
      target_application_info: { name: "Microsoft Excel", pid: 101 },
      windows: [
        { window_id: 500, is_key: windowId === 500, bounds: windowId === 500 ? bounds : this.nextFrame.logicalBounds },
        { window_id: 501, is_key: windowId === 501, bounds },
      ],
    });
  }

  constructor() { this.setActiveWindow(500); }

  failFrontmostCapture = false;
  failOnStep?: { method: string; error: Error };

  async captureFrame(opts: CaptureOptions): Promise<CapturedScreen> {
    this.calls.push({ method: "captureFrame", args: opts, ...(opts.via ? { via: opts.via } : {}) });
    if (this.failFrontmostCapture && (opts.mode ?? "frontmost") === "frontmost") {
      throw new PeekabooError("No frontmost window");
    }
    const imageWidth = this.nextFrame.imageWidth ?? 1000;
    const imageHeight = this.nextFrame.imageHeight ?? 500;
    if (opts.via === "vnc") {
      // Screen Sharing sees the whole composited display (system sheets included), not one app window.
      return {
        frame: {
          frameId: "",
          mode: opts.region ? "region" : "screen",
          logicalBounds: { x: 0, y: 0, width: 1440, height: 900 },
          imageWidth: 1440,
          imageHeight: 900,
          capturedAt: Date.now(),
          composited: true,
          source: "vnc",
        },
        bytes: makePng(1440, 900),
        mimeType: "image/png",
      };
    }
    return {
      frame: {
        frameId: "",
        mode: opts.mode ?? this.nextFrame.mode ?? "frontmost",
        app: this.nextFrame.app,
        bundleId: this.nextFrame.bundleId,
        pid: this.nextFrame.pid,
        windowId: this.nextFrame.windowId,
        windowTitle: this.nextFrame.windowTitle,
        logicalBounds: this.nextFrame.logicalBounds ?? { x: 0, y: 0, width: imageWidth, height: imageHeight },
        imageWidth,
        imageHeight,
        capturedAt: Date.now(),
      },
      bytes: makeJpeg(imageWidth, imageHeight),
      mimeType: "image/jpeg",
    };
  }

  private maybeFail(method: string) {
    if (this.failOnStep?.method === method) throw this.failOnStep.error;
  }

  async clickGlobal(opts: ClickOptions) { this.calls.push({ method: "clickGlobal", args: opts }); this.maybeFail("clickGlobal"); return { ok: true }; }
  async dragGlobal(opts: DragOptions) { this.calls.push({ method: "dragGlobal", args: opts }); this.maybeFail("dragGlobal"); return { ok: true }; }
  async scrollGlobal(opts: ScrollOptions) { this.calls.push({ method: "scrollGlobal", args: opts }); this.maybeFail("scrollGlobal"); return { ok: true }; }
  async pressKeys(keys: string[], opts?: { delayMs?: number; holdMs?: number }) { this.calls.push({ method: "pressKeys", args: { keys, opts } }); this.maybeFail("pressKeys"); return { ok: true }; }
  async typeText(text: string, _signal?: AbortSignal, opts?: { via?: Transport }) {
    this.calls.push({ method: "typeText", args: text, ...(opts?.via ? { via: opts.via } : {}) });
    this.maybeFail("typeText");
    return { ok: true };
  }
  async pasteText(text: string, _signal?: AbortSignal, opts?: { via?: Transport }) {
    this.calls.push({ method: "pasteText", args: text, ...(opts?.via ? { via: opts.via } : {}) });
    this.maybeFail("pasteText");
    return { ok: true };
  }
  async appFocus(app: string) { this.calls.push({ method: "appFocus", args: app }); this.maybeFail("appFocus"); return { ok: true }; }
  async appLaunch(opts: { app: string; openPaths?: string[]; newInstance?: boolean }) { this.calls.push({ method: "appLaunch", args: opts }); return { ok: true }; }
  async appQuit(opts: AppQuitOptions) { this.calls.push({ method: "appQuit", args: opts }); return { ok: true }; }
  async listApps() { this.calls.push({ method: "listApps", args: null }); return this.appsData; }
  async listWindows(target: { app?: string; pid?: number }) {
    this.calls.push({ method: "listWindows", args: target });
    const app = target.app ?? (target.pid === 101 ? "Microsoft Excel" : undefined);
    if (app && this.windowsErrorByApp.has(app)) throw this.windowsErrorByApp.get(app);
    return (app && this.windowsByApp.get(app)) ?? { windows: [] };
  }
  async listDialog() {
    this.calls.push({ method: "listDialog", args: null });
    if (this.dialogError) throw this.dialogError;
    return this.dialogData;
  }
  async readUi(opts: { app?: string; pid?: number; windowId?: number }) {
    this.calls.push({ method: "readUi", args: opts });
    return this.uiReadout;
  }
}

function makeCtx(workspace = os.tmpdir(), sessionId = "s1"): ToolCallContext {
  return {
    agentId: "agent",
    sessionId,
    sessionKey: sessionId,
    conversationId: "conversation",
    runId: "run",
    lane: "cli",
    principal: { medium: "cli", chatType: "internal" },
    workspace,
    signal: new AbortController().signal,
  };
}

function parseToolPayload(result: { content: Array<{ type: string; text?: string; data?: string }> }) {
  const textPart = result.content.find((c) => c.type === "text")?.text ?? "";
  const lines = textPart.split("\n");
  const headers: string[] = [];
  let idx = 0;
  while (idx < lines.length && lines[idx]?.startsWith("[frame=")) {
    headers.push(lines[idx]);
    idx += 1;
  }
  const jsonText = lines.slice(idx).join("\n");
  return {
    header: headers[0],
    headers,
    payload: JSON.parse(jsonText),
    image: result.content.find((c) => c.type === "image"),
    images: result.content.filter((c) => c.type === "image"),
  };
}

describe("config & image utilities", () => {
  it("resolves defaults and supports unlimited 0 caps", () => {
    const def = resolveMacosConfig(undefined);
    assert.equal(def.remoteMode, "auto");
    assert.equal(def.captureEngine, "cg");
    assert.equal(def.screenshotMaxDim, 1440);
    assert.equal(def.maxUiElements, 0);
    assert.ok(def.protectedAuthApps.includes("SecurityAgent"));
    assert.deepEqual(def.vnc, {
      enabled: false,
      mode: "off",
      host: "127.0.0.1",
      allowRemoteHost: false,
      port: 5900,
      usernameEnv: "MACOS_VNC_USERNAME",
      passwordEnv: "MACOS_VNC_PASSWORD",
      auth: "auto",
      timeoutMs: 15_000,
      idleDisconnectMs: 30_000,
      pasteViaType: true,
      keyMapping: "apple",
    });
    assert.equal(resolveVncConfig({ enabled: true, keyMapping: "x11" }).keyMapping, "x11");
    assert.equal(resolveVncConfig({ enabled: true, keyMapping: "bogus" }).keyMapping, "apple");
    assert.equal(resolveVncConfig({ enabled: true }).mode, "fallback");
    assert.equal(resolveVncConfig({ enabled: true, mode: "always", timeoutMs: 0, idleDisconnectMs: 0 }).mode, "always");
    assert.equal(resolveVncConfig({ enabled: true, timeoutMs: 0 }).timeoutMs, 0);
    assert.equal(resolveVncConfig({ enabled: false, mode: "always" }).mode, "off");
    assert.equal(resolveVncConfig({ enabled: true, port: 70_000, auth: "bogus" }).port, 5900);
    assert.equal(resolveVncConfig({ enabled: true, auth: "bogus" }).auth, "auto");

    const custom = resolveMacosConfig({
      remoteMode: "local",
      screenshotMaxDim: 0,
      commandTimeoutMs: 0,
      leaseTimeoutMs: 0,
      maxFrames: 0,
      postActionSettleMs: 0,
      pasteSettleMs: 0,
      maxBufferBytes: 0,
      inspectDepth: 0,
      inspectMaxStringLength: 0,
      maxExecImages: 0,
      fileDialogDelaysMs: { open: 0, afterPaste: 0, beforeSubmit: 0, afterSubmit: 0 },
      execTimeoutMs: 1e30, // huge finite clamped safely to MAX_SAFE_INTEGER
      allowedApps: ["Microsoft Excel"],
    });
    assert.equal(custom.remoteMode, "local");
    assert.equal(custom.screenshotMaxDim, 0);
    assert.equal(custom.commandTimeoutMs, 0);
    assert.equal(custom.maxFrames, 0);
    assert.equal(custom.pasteSettleMs, 0);
    assert.equal(custom.execTimeoutMs, Number.MAX_SAFE_INTEGER);
    assert.deepEqual(custom.fileDialogDelaysMs, { open: 0, afterPaste: 0, beforeSubmit: 0, afterSubmit: 0 });
    assert.deepEqual(custom.allowedApps, ["Microsoft Excel"]);
  });

  it("parses exact dimensions from PNG and JPEG buffers", () => {
    assert.deepEqual(imageDimensions(makePng(1920, 1080)), { width: 1920, height: 1080 });
    assert.deepEqual(imageDimensions(makeJpeg(1440, 603)), { width: 1440, height: 603 });
    assert.equal(imageDimensions(Buffer.from("not-an-image")), undefined);
  });

});

describe("FrameStore coordinate mapping", () => {
  it("maps downscaled multi-monitor image pixels to exact global screen points", () => {
    const store = new FrameStore(2);
    // Display 2 at x=3440, 2x Retina window 1920x1080 logical -> resized to 960x540 image
    const f1 = store.record({
      mode: "window",
      app: "Google Chrome",
      windowId: 19298,
      logicalBounds: { x: 3440, y: 30, width: 1920, height: 1080 },
      imageWidth: 960,
      imageHeight: 540,
      capturedAt: Date.now(),
    });
    assert.equal(f1.frameId, "f1");
    const mapped = store.resolvePoint(480, 270);
    assert.equal(mapped.globalX, 3440 + 960);
    assert.equal(mapped.globalY, 30 + 540);

    // Out-of-bounds rejected
    assert.throws(() => store.resolvePoint(961, 100), /outside frame f1/);
    assert.throws(() => store.resolvePoint(-1, 100), /outside frame f1/);

    // Ring buffer eviction
    store.record({ mode: "screen", logicalBounds: { x: 0, y: 0, width: 100, height: 100 }, imageWidth: 100, imageHeight: 100, capturedAt: Date.now() });
    store.record({ mode: "screen", logicalBounds: { x: 0, y: 0, width: 100, height: 100 }, imageWidth: 100, imageHeight: 100, capturedAt: Date.now() });
    assert.throws(() => store.resolvePoint(10, 10, "f1"), /Unknown frameId/);
  });
});

describe("capture-output workspace safety", () => {
  it("rejects absolute paths, .., and symlink escapes", async () => {
    const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-macos-v2-"));
    try {
      const link = path.join(dir, "escape");
      await symlink(path.dirname(dir), link);
      await assert.rejects(() => workspaceOutput(dir, path.join(dir, "shot.jpg")));
      await assert.rejects(() => workspaceOutput(dir, "../shot.jpg"));
      await assert.rejects(() => workspaceOutput(dir, "escape/shot.jpg"));
      const ok = await workspaceOutput(dir, "shot.jpg");
      assert.equal(path.basename(ok.file), "shot.jpg");
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});

describe("DesktopLease serialization", () => {
  it("serializes overlapping sessions FIFO and releases cleanly", async () => {
    const lease = new DesktopLease(5_000);
    const order: string[] = [];
    const p1 = lease.withLease("s1", { reason: "first" }, async () => {
      order.push("s1-start");
      await new Promise((r) => setTimeout(r, 40));
      order.push("s1-end");
    });
    const p2 = lease.withLease("s2", { reason: "second" }, async () => {
      order.push("s2-start");
      order.push("s2-end");
    });
    await Promise.all([p1, p2]);
    assert.deepEqual(order, ["s1-start", "s1-end", "s2-start", "s2-end"]);
    await lease.dispose();
  });
});

describe("inspectDesktop fleet diagnostics", () => {
  it("distinguishes an offscreen backing window from a visible or frontmost SecurityAgent prompt", async () => {
    const driver = new FakeDriver();
    const config = resolveMacosConfig(undefined);
    const securityAgent = { name: "SecurityAgent", pid: 999, is_active: false };
    const backingWindow = { window_id: 9, is_on_screen: false };
    driver.appsData = { apps: [securityAgent, { name: "Finder", pid: 500, is_active: true }] };
    driver.windowsByApp.set("SecurityAgent", { windows: [backingWindow] });

    const background = await inspectDesktop(driver, config);
    assert.deepEqual(background.osPopups, []);
    assert.equal(background.hasBlockers, false);
    // An undiscoverable floating prompt is still possible while the owner is running.
    assert.equal(background.protectedAuth, true);

    driver.windowsByApp.set("SecurityAgent", { windows: [backingWindow, { window_id: 10, layer: 8, is_on_screen: true }] });
    const visible = await inspectDesktop(driver, config);
    assert.deepEqual(visible.osPopups.map(({ windowId, isOnScreen }) => [windowId, isOnScreen]), [[10, true]]);
    assert.equal(visible.protectedAuth, true);
    assert.equal(visible.hasBlockers, true);

    driver.windowsByApp.set("SecurityAgent", { windows: [backingWindow] });
    driver.appsData = { apps: [{ ...securityAgent, is_active: true }] };
    const frontmost = await inspectDesktop(driver, config);
    assert.equal(frontmost.frontmost?.protectedAuth, true);
    assert.equal(frontmost.osPopups[0]?.windowId, undefined);
    assert.equal(frontmost.hasBlockers, true);
  });

  it("counts multi-instance apps with exact PIDs and surfaces probe errors honestly", async () => {
    const driver = new FakeDriver();
    const config = resolveMacosConfig(undefined);
    driver.appsData = {
      apps: [
        { name: "Palmier Pro", bundle_id: "com.palmier.pro", pid: 1001, process_start_identity_decimal: "id-1", is_active: false, is_hidden: false },
        { name: "Palmier Pro", bundle_id: "com.palmier.pro", pid: 1002, process_start_identity_decimal: "id-2", is_active: true, is_hidden: false },
        { name: "Palmier Pro", bundle_id: "com.palmier.pro", pid: 1003, process_start_identity_decimal: "id-3", is_active: false, is_hidden: false },
        { name: "Finder", bundle_id: "com.apple.finder", pid: 500, is_active: false, is_hidden: false },
      ],
    };
    // Simulate incomplete dialog discovery (must NOT be silently swallowed!)
    driver.dialogError = new PeekabooError("No active dialog found in incomplete discovery.");
    driver.windowsByApp.set("CoreServicesUIAgent", {
      target_application_info: { name: "CoreServicesUIAgent", bundle_id: "com.apple.coreservices.uiagent", pid: 888 },
      windows: [{ window_id: 99, title: "Antigravity wants access to control System Events" }],
    });

    const snap = await inspectDesktop(driver, config);
    assert.equal(snap.totalUniqueApps, 2);
    assert.equal(snap.totalAppInstances, 4);
    assert.equal("multiInstanceApps" in snap, false);
    const palmier = snap.apps.find((a) => a.name === "Palmier Pro");
    const finder = snap.apps.find((a) => a.name === "Finder");
    assert.ok(palmier && finder);
    assert.equal(palmier.instances, 3);
    assert.equal("pids" in palmier, false);
    assert.deepEqual(palmier.processes?.map((p) => p.pid), [1001, 1002, 1003]);
    assert.equal(finder.instances, 1);
    assert.equal(finder.pid, 500);
    assert.equal(finder.processes, undefined);
    assert.equal("pids" in finder, false);
    assert.equal(snap.osPopups.length, 1);
    assert.equal(snap.osPopups[0].protectedAuth, true);
    assert.equal(snap.protectedAuth, true);
    assert.equal(snap.complete, false);
    assert.equal(snap.probeErrors.length, 1);
    assert.match(snap.probeErrors[0], /incomplete discovery/);
  });
});

describe("Simple Computer Use v2 tools", () => {
  function setup(overrides: Partial<MacosConfig> = {}) {
    const config = {
      ...resolveMacosConfig({
        postActionSettleMs: 0,
        fileDialogDelaysMs: { open: 0, afterPaste: 0, beforeSubmit: 0, afterSubmit: 0 },
      }),
      ...overrides,
    };
    const driver = new FakeDriver();
    const frameRegistry = new SessionFrameRegistry(config.maxFrames);
    const lease = new DesktopLease(config.leaseTimeoutMs);
    const tools = createMacosTools({
      driver,
      config,
      getFrames: (sid) => frameRegistry.forSession(sid),
      getLease: () => lease,
    });
    const byName = new Map(tools.map((t) => [t.name, t]));
    return { config, driver, frameRegistry, lease, byName };
  }

  it("macos_screen returns frame header + image pixels and falls back to screen mode", async () => {
    const { driver, byName, lease } = setup();
    driver.failFrontmostCapture = true;
    const res = await byName.get("macos_screen")!.execute({}, makeCtx());
    const { header, payload, image } = parseToolPayload(res);
    assert.ok(header?.startsWith("[frame=f1 | 1000x500 px | mode=screen"));
    assert.equal(payload.ok, true);
    assert.equal(payload.frame.frameId, "f1");
    assert.equal(image?.type, "image");
    assert.ok(image?.data && image.data.length > 10);
    await lease.dispose();
  });

  it("macos_app quit passes exact PID + processStartIdentity", async () => {
    const { driver, byName, lease } = setup();
    driver.appsData = {
      apps: [
        { name: "Palmier Pro", pid: 4001, process_start_identity_decimal: "psi-4001", is_active: false },
        { name: "Palmier Pro", pid: 4002, process_start_identity_decimal: "psi-4002", is_active: true },
      ],
    };
    await byName.get("macos_app")!.execute({ action: "quit", pid: 4001, force: true }, makeCtx());
    const quitCall = driver.calls.find((c) => c.method === "appQuit");
    assert.deepEqual(quitCall?.args, {
      app: undefined,
      pid: 4001,
      expectedProcessStartIdentity: "psi-4001",
      force: true,
    });
    await lease.dispose();
  });

  it("macos_act executes a full Excel batch in 1 call and returns ONE post-action screenshot", async () => {
    const { driver, byName, lease } = setup();
    const res = await byName.get("macos_act")!.execute({
      steps: [
        { kind: "focus_app", app: "Microsoft Excel" },
        { kind: "key", keys: "cmd+n" },
        { kind: "paste", text: "NPV\t=NPV(B2,B4:B8)+B3" },
        { kind: "wait", durationMs: 1 },
        { kind: "key", keys: "cmd+s" },
        { kind: "file_dialog", path: "/Users/bek/Desktop/npv-v2.xlsx", submit: false },
      ],
    }, makeCtx());

    const { header, payload, image } = parseToolPayload(res);
    assert.equal(payload.ok, true);
    assert.equal(payload.completed, 6);
    assert.equal(payload.total, 6);
    assert.ok(header?.includes("frame=f1"));
    assert.equal(image?.type, "image");
    // Only 1 screenshot taken at the very end!
    assert.equal(driver.calls.filter((c) => c.method === "captureFrame").length, 1);
    // Paste received the literal tab formula verbatim
    const pasteCalls = driver.calls.filter((c) => c.method === "pasteText").map((c) => c.args);
    assert.deepEqual(pasteCalls, ["NPV\t=NPV(B2,B4:B8)+B3", "/Users/bek/Desktop/npv-v2.xlsx"]);
    await lease.dispose();
  });

  it("macos_act rejects wait step missing both ms and durationMs", async () => {
    const { byName, lease } = setup();
    await assert.rejects(
      () => byName.get("macos_act")!.execute({ steps: [{ kind: "wait" }] }, makeCtx()),
      /wait requires non-negative n\/ms/,
    );
    await lease.dispose();
  });

  it("macos_act maps coordinates and probes focus only once before its first click", async () => {
    const { driver, byName, lease } = setup();
    // Capture frame for Excel: bounds (100, 50, 2000x1000), image 1000x500 -> scale 2x
    await byName.get("macos_screen")!.execute({}, makeCtx());

    // Valid click when Excel is still frontmost
    const okRes = await byName.get("macos_act")!.execute({
      steps: [{ kind: "click", x: 250, y: 100, count: 2 }],
    }, makeCtx());
    assert.equal(parseToolPayload(okRes).payload.ok, true);
    const clickCall = driver.calls.find((c) => c.method === "clickGlobal");
    assert.deepEqual(clickCall?.args, { x: 100 + 500, y: 50 + 200, button: "left", count: 2 });
    assert.equal(driver.calls.slice(0, driver.calls.indexOf(clickCall!)).filter((c) => c.method === "listApps").length, 1);

    // Now simulate Chrome stealing focus before the next click on Excel's frame f1!
    driver.appsData = {
      apps: [{ name: "Google Chrome", pid: 202, is_active: true }],
    };
    const stopped = await byName.get("macos_act")!.execute({
      steps: [{ kind: "click", x: 250, y: 100, frameId: "f1" }],
    }, makeCtx());
    const parsed = parseToolPayload(stopped);
    assert.equal(stopped.isError, true);
    assert.equal(parsed.payload.stopReason, "WINDOW_CHANGED");
    assert.equal(parsed.payload.completed, 0);
    // Did NOT dispatch a second click!
    assert.equal(driver.calls.filter((c) => c.method === "clickGlobal").length, 1);
    await lease.dispose();
  });

  it("macos_act rechecks the active window after a key step switches to a same-app decoy", async (t) => {
    const { driver, byName, lease } = setup({ vnc: resolveVncConfig({ enabled: true }) });
    t.after(() => lease.dispose());
    const ctx = makeCtx();
    const before = parseToolPayload(await byName.get("macos_screen")!.execute({}, ctx)).payload.frame;
    const press = driver.pressKeys.bind(driver);
    driver.pressKeys = async (keys, opts) => {
      const result = await press(keys, opts);
      driver.setActiveWindow(501);
      return result;
    };
    driver.calls = [];
    const result = await byName.get("macos_act")!.execute({
      steps: [{ kind: "key", keys: "cmd+`" }, { kind: "click", x: 250, y: 100, frameId: before.frameId }],
    }, ctx);
    const { payload } = parseToolPayload(result);
    assert.equal(result.isError, true);
    assert.equal(payload.stopReason, "WINDOW_CHANGED");
    assert.equal(payload.completed, 1);
    assert.equal(payload.steps[1].mutationDispatched, false);
    assert.deepEqual(payload.steps[1].detail, {
      dispatched: false,
      previous: { app: "Microsoft Excel", pid: 101, windowId: 500, bounds: before.logicalBounds },
      current: { app: "Microsoft Excel", pid: 101, windowId: 501, bounds: before.logicalBounds },
    });
    assert.deepEqual(driver.calls.slice(0, 3).map((c) => c.method), ["listApps", "pressKeys", "listApps"]);
    assert.ok(!driver.calls.some((c) => c.method === "clickGlobal"));
  });

  it("macos_act refuses ID-less window frames but accepts screen coordinates", async (t) => {
    const { driver, byName, lease } = setup();
    t.after(() => lease.dispose());
    const ctx = makeCtx();
    driver.nextFrame.windowId = undefined;
    for (const mode of ["window", "frontmost", "screen"]) {
      await t.test(mode, async () => {
        const { payload: { frame } } = parseToolPayload(await byName.get("macos_screen")!.execute({ mode }, ctx));
        assert.equal(frame.mode, mode);
        driver.calls = [];
        const { payload } = parseToolPayload(await byName.get("macos_act")!.execute({
          steps: [{ kind: "click", x: 10, y: 10, frameId: frame.frameId }],
          screenshot: false,
        }, ctx));
        const clicks = driver.calls.filter((c) => c.method === "clickGlobal");
        if (mode === "window" || mode === "frontmost") {
          assert.equal(payload.stopReason, "WINDOW_UNVERIFIABLE");
          assert.equal(payload.steps[0].detail.dispatched, false);
          assert.equal(clicks.length, 0);
        } else {
          assert.equal(payload.ok, true);
          assert.equal(clicks.length, 1);
        }
      });
    }
  });

  it("macos_act requires a complete inventory and unambiguous window focus", async (t) => {
    const { driver, byName, lease } = setup();
    t.after(() => lease.dispose());
    const ctx = makeCtx();
    const { payload: { frame } } = parseToolPayload(await byName.get("macos_screen")!.execute({ mode: "window" }, ctx));
    const bounds = driver.nextFrame.logicalBounds!;
    const target = { window_id: 500, is_on_screen: true, bounds };
    const decoy = { ...target, window_id: 501 };
    const complete = { inventory_completeness: "complete" };
    const cases = [
      { name: "key wins over frontmost", windows: [{ ...decoy, is_frontmost: true }, { ...target, is_key: true }] },
      { name: "frontmost wins without a key window", windows: [decoy, { ...target, is_frontmost: true }] },
      { name: "one onscreen window without active flags", windows: [target], inventory: complete },
      { name: "offscreen window does not make focus ambiguous", windows: [{ ...decoy, is_on_screen: false }, target], inventory: complete },
      { name: "two onscreen windows without active flags", windows: [decoy, target], inventory: complete, code: "WINDOW_CHANGED" },
      { name: "same-app key decoy", windows: [target, { ...decoy, is_key: true }], code: "WINDOW_CHANGED" },
      { name: "same-app frontmost decoy", windows: [target, { ...decoy, is_frontmost: true }], code: "WINDOW_CHANGED" },
      { name: "ambiguous key windows", windows: [{ ...target, is_key: true }, { ...decoy, is_key: true }], code: "WINDOW_CHANGED" },
      { name: "exact ID moved", windows: [{ ...target, bounds: { ...bounds, x: bounds.x + 10 } }], code: "WINDOW_MOVED" },
      { name: "partial inventory without an active window", windows: [target], inventory: { inventory_completeness: "partial" }, code: "WINDOW_UNVERIFIABLE" },
      { name: "partial inventory with the unique key window", windows: [{ ...target, is_key: true }], inventory: { inventory_completeness: "partial" }, code: "WINDOW_UNVERIFIABLE" },
      { name: "incomplete inventory with the unique frontmost window", windows: [{ ...target, is_frontmost: true }], inventory: { isComplete: false }, code: "WINDOW_UNVERIFIABLE" },
      { name: "legacy incomplete discovery", windows: [target], inventory: { discovery: { isComplete: false } }, code: "WINDOW_UNVERIFIABLE" },
    ];
    for (const { name, windows, inventory, code } of cases) {
      await t.test(name, async () => {
        driver.windowsByApp.set("Microsoft Excel", { windows, ...inventory });
        driver.calls = [];
        const { payload } = parseToolPayload(await byName.get("macos_act")!.execute({
          steps: [{ kind: "click", x: 10, y: 10, frameId: frame.frameId }],
          screenshot: false,
        }, ctx));
        assert.equal(payload.stopReason, code);
        assert.equal(payload.ok, code === undefined);
        assert.equal(driver.calls.filter((c) => c.method === "clickGlobal").length, code ? 0 : 1);
        if (code) {
          assert.equal(payload.steps[0].detail.dispatched, false);
          assert.match(payload.message, /recapture or use mode: 'screen'/i);
        }
      });
    }
  });

  it("macos_act checks the latest frame for an explicit scroll at (0, 0)", async (t) => {
    const { driver, byName, lease } = setup();
    t.after(() => lease.dispose());
    const ctx = makeCtx();
    await byName.get("macos_screen")!.execute({}, ctx);
    driver.setActiveWindow(501);
    const { payload } = parseToolPayload(await byName.get("macos_act")!.execute({
      steps: [{ kind: "scroll", direction: "down", x: 0, y: 0 }],
    }, ctx));
    assert.equal(payload.stopReason, "WINDOW_CHANGED");
    assert.equal(payload.steps[0].detail.dispatched, false);
    assert.ok(!driver.calls.some((c) => c.method === "scrollGlobal"));
  });

  it("macos_act reports a pre-switch frame before checking its old window", async (t) => {
    const { driver, byName, lease } = setup();
    t.after(() => lease.dispose());
    const ctx = makeCtx();
    const { payload: { frame } } = parseToolPayload(await byName.get("macos_screen")!.execute({}, ctx));
    const focus = driver.appFocus.bind(driver);
    driver.appFocus = async (app) => {
      const result = await focus(app);
      driver.appsData = { apps: [{ name: app, pid: 202, is_active: true }] };
      return result;
    };
    const { payload } = parseToolPayload(await byName.get("macos_act")!.execute({
      steps: [{ kind: "focus_app", app: "Google Chrome" }, { kind: "click", x: 10, y: 10, frameId: frame.frameId }],
    }, ctx));
    assert.equal(payload.stopReason, "stale_frame_after_app_switch");
    assert.equal(payload.completed, 1);
    assert.ok(!driver.calls.some((c) => c.method === "clickGlobal"));
  });

  it("macos_act stops immediately on protected_auth and preserves partial receipts on errors", async () => {
    const { driver, byName, lease } = setup();
    driver.appsData = {
      apps: [{ name: "SecurityAgent", bundle_id: "com.apple.SecurityAgent", pid: 999, is_active: true }],
    };
    const authBlocked = await byName.get("macos_act")!.execute({
      steps: [{ kind: "key", keys: "Return" }],
    }, makeCtx());
    assert.equal(authBlocked.isError, true);
    assert.equal(parseToolPayload(authBlocked).payload.stopReason, "protected_auth");
    assert.equal(driver.calls.filter((c) => c.method === "pressKeys").length, 0);

    // Restore Excel and simulate error on step 1 (after step 0 succeeded)
    driver.appsData = { apps: [{ name: "Microsoft Excel", pid: 101, is_active: true }] };
    driver.failOnStep = {
      method: "typeText",
      error: new PeekabooError("Dispatch uncertain", { code: "DISPATCH_UNKNOWN", retrySafe: false, mutationDispatched: true }),
    };
    const partial = await byName.get("macos_act")!.execute({
      steps: [{ kind: "key", keys: "cmd+n" }, { kind: "type", text: "abc" }, { kind: "key", keys: "Return" }],
    }, makeCtx());
    const parsed = parseToolPayload(partial);
    assert.equal(partial.isError, true);
    assert.equal(parsed.payload.completed, 1);
    assert.equal(parsed.payload.stoppedAt, 1);
    assert.equal(parsed.payload.steps[0].ok, true);
    assert.equal(parsed.payload.steps[1].retrySafe, false);
    assert.equal(parsed.payload.steps[1].mutationDispatched, true);
    await lease.dispose();
  });

  it("macos_act auto-routes through Screen Sharing when protectedAuth is active and vnc is enabled", async () => {
    const securityAgent = { apps: [{ name: "SecurityAgent", bundle_id: "com.apple.SecurityAgent", pid: 999, is_active: true }] };
    const vnc = resolveVncConfig({ enabled: true });
    const { driver, byName, lease, config } = setup({ vnc });
    driver.appsData = securityAgent;

    // macos_screen observes the prompt over VNC.
    const screen = parseToolPayload(await byName.get("macos_screen")!.execute({}, makeCtx()));
    assert.equal(screen.payload.frame.source, "vnc");
    assert.match(screen.header!, /\| source=vnc \| protectedAuth=true\]$/);

    const res = await byName.get("macos_act")!.execute({
      steps: [
        { kind: "click", x: 720, y: 450 },
        { kind: "type", value: "P@ss!123" },
        { kind: "paste", value: "one-time-token" },
        { kind: "key", value: "cmd+a return" },
      ],
    }, makeCtx());
    const parsed = parseToolPayload(res);
    assert.equal(res.isError, undefined);
    assert.equal(parsed.payload.ok, true);
    assert.equal(parsed.payload.stopReason, undefined);
    assert.equal(parsed.payload.transport, "vnc");
    assert.deepEqual(parsed.payload.steps.map((r: { detail: { via?: string } }) => r.detail.via), ["vnc", "vnc", "vnc", "vnc"]);
    assert.equal(parsed.payload.steps[2].detail.typed, true);
    assert.deepEqual(driver.calls.find((c) => c.method === "clickGlobal")?.args, { x: 720, y: 450, button: "left", count: 1, via: "vnc" });
    // pasteViaType: the paste is typed over VNC KeyEvents, never via the clipboard.
    assert.deepEqual(driver.calls.filter((c) => c.method === "typeText").map((c) => [c.args, c.via]), [["P@ss!123", "vnc"], ["one-time-token", "vnc"]]);
    assert.equal(driver.calls.filter((c) => c.method === "pasteText").length, 0);
    assert.deepEqual(driver.calls.find((c) => c.method === "pressKeys")?.args, { keys: ["cmd+a", "return"], opts: { via: "vnc" } });
    // Post-action screenshot also comes from Screen Sharing.
    assert.deepEqual(driver.calls.filter((c) => c.method === "captureFrame").map((c) => c.via), ["vnc", "vnc"]);
    assert.equal(parsed.payload.frame.source, "vnc");
    assert.match(parsed.header!, /source=vnc \| protectedAuth=true/);

    // pasteViaType=false keeps clipboard paste but still over Screen Sharing.
    config.vnc = { ...vnc, pasteViaType: false };
    await byName.get("macos_act")!.execute({ steps: [{ kind: "paste", value: "tok" }] }, makeCtx());
    assert.deepEqual(driver.calls.filter((c) => c.method === "pasteText").map((c) => [c.args, c.via]), [["tok", "vnc"]]);

    // Explicit via='peekaboo' opts out and keeps the protected_auth stop.
    const optOut = await byName.get("macos_act")!.execute({ via: "peekaboo", steps: [{ kind: "key", value: "Return" }] }, makeCtx());
    assert.equal(optOut.isError, true);
    assert.equal(parseToolPayload(optOut).payload.stopReason, "protected_auth");
    await lease.dispose();
  });

  it("macos_act stops a blind pre-prompt batch with a VNC screenshot instead of typing into a surprise prompt", async () => {
    const securityAgent = { apps: [{ name: "SecurityAgent", bundle_id: "com.apple.SecurityAgent", pid: 999, is_active: true }] };
    const { driver, byName, lease } = setup({ vnc: resolveVncConfig({ enabled: true }) });
    const act = byName.get("macos_act")!;
    // The model looked at Excel (a Peekaboo frame)...
    const excel = parseToolPayload(await byName.get("macos_screen")!.execute({}, makeCtx()));
    assert.equal(excel.payload.frame.source, undefined);
    const inputCalls = () => driver.calls.filter((c) => ["clickGlobal", "typeText", "pasteText", "pressKeys", "dragGlobal", "scrollGlobal"].includes(c.method));

    // (a1) ...then SecurityAgent took focus BEFORE the batch: clicking/typing on the Excel frame would be blind.
    driver.appsData = securityAgent;
    driver.calls = [];
    const pre = await act.execute({ steps: [{ kind: "click", x: 250, y: 100, frameId: excel.payload.frame.frameId }, { kind: "type", value: "hunter2" }] }, makeCtx());
    const preParsed = parseToolPayload(pre);
    assert.equal(pre.isError, true);
    assert.equal(preParsed.payload.stopReason, "protected_auth");
    assert.equal(preParsed.payload.stoppedAt, 0);
    assert.equal(preParsed.payload.completed, 0);
    assert.match(preParsed.payload.message, /SecurityAgent.*No input was sent/s);
    assert.equal(inputCalls().length, 0);
    assert.deepEqual(driver.calls.filter((c) => c.method === "captureFrame").map((c) => c.via), ["vnc"]);
    assert.equal(preParsed.payload.frame.source, "vnc");
    assert.equal(preParsed.payload.transport, "vnc");
    assert.match(preParsed.header!, /source=vnc \| protectedAuth=true\]$/);
    assert.equal(preParsed.image?.type, "image");

    // (a2) Frame-less keyboard steps are gated too. The batch starts with Excel frontmost and cmd+s surfaces a prompt
    // mid-batch: even though the latest frame is a source=vnc frame, it predates THIS prompt, so the type step stops.
    driver.appsData = { apps: [{ name: "Microsoft Excel", bundle_id: "com.microsoft.Excel", pid: 101, is_active: true }] };
    const origPress = driver.pressKeys.bind(driver);
    driver.pressKeys = async (keys, opts) => {
      const res = await origPress(keys, opts);
      driver.appsData = securityAgent; // cmd+s surfaced an auth prompt
      return res;
    };
    driver.calls = [];
    const mid = await act.execute({ steps: [{ kind: "key", value: "cmd+s" }, { kind: "type", value: "hunter2" }, { kind: "key", value: "Return" }] }, makeCtx());
    driver.pressKeys = origPress;
    const midParsed = parseToolPayload(mid);
    assert.equal(mid.isError, true);
    assert.equal(midParsed.payload.stopReason, "protected_auth");
    assert.equal(midParsed.payload.stoppedAt, 1);
    assert.equal(midParsed.payload.completed, 1);
    assert.deepEqual(driver.calls.filter((c) => c.method === "pressKeys").map((c) => c.args), [{ keys: ["cmd+s"], opts: undefined }]);
    assert.equal(driver.calls.filter((c) => c.method === "typeText").length, 0);
    assert.deepEqual(driver.calls.filter((c) => c.method === "captureFrame").map((c) => c.via), ["vnc"]);
    const promptFrame = midParsed.payload.frame.frameId as string;
    assert.equal(midParsed.payload.frame.source, "vnc");

    // (b1) Acting on the returned source=vnc frame (the model has seen the prompt) routes cleanly over VNC.
    driver.calls = [];
    const seen = await act.execute({ steps: [
      { kind: "click", x: 720, y: 450, frameId: promptFrame },
      { kind: "type", value: "hunter2" },
      { kind: "paste", value: "otp-123" },
      { kind: "key", value: "Return" },
    ] }, makeCtx());
    const seenParsed = parseToolPayload(seen);
    assert.equal(seen.isError, undefined, JSON.stringify(seenParsed.payload));
    assert.deepEqual(seenParsed.payload.steps.map((r: { detail: { via?: string } }) => r.detail.via), ["vnc", "vnc", "vnc", "vnc"]);
    assert.equal(seenParsed.payload.steps[2].detail.typed, true);
    assert.deepEqual(driver.calls.find((c) => c.method === "clickGlobal")?.args, { x: 720, y: 450, button: "left", count: 1, via: "vnc" });
    assert.deepEqual(driver.calls.filter((c) => c.method === "typeText").map((c) => [c.args, c.via]), [["hunter2", "vnc"], ["otp-123", "vnc"]]);

    // Explicit VNC selects the transport, but cannot bypass a stale window target.
    driver.calls = [];
    const stale = await act.execute({ via: "vnc", steps: [{ kind: "click", x: 250, y: 100, frameId: excel.payload.frame.frameId }] }, makeCtx());
    assert.equal(parseToolPayload(stale).payload.stopReason, "WINDOW_CHANGED");
    assert.deepEqual(inputCalls(), []);

    const explicit = await act.execute({ via: "vnc", steps: [{ kind: "click", x: 720, y: 450, frameId: promptFrame }, { kind: "type", value: "pw" }] }, makeCtx());
    assert.equal(explicit.isError, undefined, JSON.stringify(parseToolPayload(explicit).payload));
    assert.deepEqual(driver.calls.find((c) => c.method === "clickGlobal")?.args, { x: 720, y: 450, button: "left", count: 1, via: "vnc" });
    assert.deepEqual(driver.calls.filter((c) => c.method === "typeText").map((c) => [c.args, c.via]), [["pw", "vnc"]]);
    await lease.dispose();
  });

  it("mode=always: macos_screen reports protectedAuth accurately and plain pastes keep the clipboard path", async () => {
    const { driver, byName, lease } = setup({ vnc: resolveVncConfig({ enabled: true, mode: "always" }) });
    driver.appsData = { apps: [{ name: "SecurityAgent", bundle_id: "com.apple.SecurityAgent", pid: 999, is_active: true }] };
    // The FakeDriver only returns VNC frames when asked via:'vnc'; the real driver routes "always" itself.
    const prompt = parseToolPayload(await byName.get("macos_screen")!.execute({ via: "vnc" }, makeCtx()));
    assert.match(prompt.header!, /protectedAuth=true\]$/);

    driver.appsData = { apps: [{ name: "Microsoft Excel", bundle_id: "com.microsoft.Excel", pid: 101, is_active: true }] };
    const clear = parseToolPayload(await byName.get("macos_screen")!.execute({ via: "vnc" }, makeCtx()));
    assert.match(clear.header!, /protectedAuth=false\]$/);

    driver.calls = [];
    const res = await byName.get("macos_act")!.execute({ steps: [{ kind: "click", x: 10, y: 10 }, { kind: "paste", value: "a\tb" }] }, makeCtx());
    const parsed = parseToolPayload(res);
    assert.equal(res.isError, undefined, JSON.stringify(parsed.payload));
    assert.equal(parsed.payload.steps[1].detail.typed, undefined);
    assert.deepEqual(driver.calls.filter((c) => c.method === "pasteText").map((c) => [c.args, c.via]), [["a\tb", "vnc"]]);
    assert.equal(driver.calls.filter((c) => c.method === "typeText").length, 0);
    await lease.dispose();
  });

  it("macos_act keeps the exact protected_auth stop when vnc is disabled", async () => {
    const { driver, byName, lease, config } = setup();
    assert.equal(config.vnc.enabled, false);
    driver.appsData = { apps: [{ name: "SecurityAgent", bundle_id: "com.apple.SecurityAgent", pid: 999, is_active: true }] };
    const res = await byName.get("macos_act")!.execute({ steps: [{ kind: "type", value: "P@ss!123" }] }, makeCtx());
    const parsed = parseToolPayload(res);
    assert.equal(res.isError, true);
    assert.equal(parsed.payload.stopReason, "protected_auth");
    assert.equal(parsed.payload.transport, undefined);
    assert.equal(driver.calls.filter((c) => c.method === "typeText").length, 0);
    assert.equal(driver.calls.filter((c) => c.via !== undefined).length, 0);
    assert.ok(!byName.get("macos_act")!.description.includes("Screen Sharing"));
    await lease.dispose();
  });

  it("macos_app observes a protected prompt over VNC instead of stopping when vnc is enabled", async () => {
    const { driver, byName, lease } = setup({ vnc: resolveVncConfig({ enabled: true }) });
    driver.appsData = { apps: [{ name: "SecurityAgent", pid: 999, is_active: true }] };
    const res = await byName.get("macos_app")!.execute({ action: "focus", app: "Microsoft Excel" }, makeCtx());
    const parsed = parseToolPayload(res);
    assert.equal(parsed.payload.ok, true);
    assert.equal(parsed.payload.transport, "vnc");
    assert.equal(driver.calls.filter((c) => c.method === "appFocus").length, 1);
    assert.deepEqual(driver.calls.filter((c) => c.method === "captureFrame").map((c) => c.via), ["vnc"]);
    assert.ok(byName.get("macos_desktop")!.description.includes("Screen Sharing"));
    assert.ok(byName.get("macos_act")!.description.includes("Screen Sharing"));
    await lease.dispose();
  });

  it("macos_read_ui returns uncapped AX readout with optional query filter", async () => {
    const { byName, lease } = setup();
    const res = await byName.get("macos_read_ui")!.execute({ query: "480.33" }, makeCtx());
    const { payload } = parseToolPayload(res);
    assert.equal(payload.totalElements, 2);
    assert.equal(payload.returnedElements, 1);
    assert.equal(payload.elements[0].value, "$480.33");
    await lease.dispose();
  });
});

describe("PeekabooDriver subprocess & plugin registration", () => {
  it("uses the 4.9.11 app switch flags and caches the 4.0.0 foreground rejection", async (t) => {
    for (const version of ["4.9.11", "4.0.0"]) {
      await t.test(version, async (t) => {
        const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-pb-switch-"));
        t.after(() => rm(dir, { recursive: true, force: true }));
        const stub = path.join(dir, "peekaboo");
        const invocations = path.join(dir, "argv.jsonl");
        const modern = version === "4.9.11";
        await writeFile(stub, `#!/usr/bin/env node
const args = process.argv.slice(2);
require("node:fs").appendFileSync(${JSON.stringify(invocations)}, JSON.stringify(args) + "\\n");
if (args.includes("--foreground") !== ${modern}) {
  console.error(${JSON.stringify(modern ? "Error: Missing required option '--foreground'" : "Error: Unknown option '--foreground'")});
  process.exit(1);
}
console.log(JSON.stringify({ success: true, data: { focused: true } }));
`, { mode: 0o755 });
        const driver = new PeekabooDriver(resolveMacosConfig({ peekabooPath: stub, remoteMode: "bridge" }));
        await driver.appFocus("Microsoft Excel");
        await driver.appFocus("Finder");
        const switchArgs = (app: string, foreground: boolean) =>
          ["app", "switch", "--to", app, ...(foreground ? ["--foreground"] : []), "--verify", "--json"];
        assert.deepEqual((await readFile(invocations, "utf8")).trim().split("\n").map((line) => JSON.parse(line)), [
          switchArgs("Microsoft Excel", true),
          ...(!modern ? [switchArgs("Microsoft Excel", false)] : []),
          switchArgs("Finder", modern),
        ]);
      });
    }
  });

  it("reuses the VNC-fallback probe within a capture but observes focus afresh on the next capture", async (t) => {
    const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-pb-focus-"));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const stub = path.join(dir, "peekaboo");
    const shot = makePng(120, 80);
    await writeFile(stub, `#!/usr/bin/env node
const { readFileSync, writeFileSync } = require("node:fs");
const args = process.argv.slice(2);
if (args[0] !== "see") process.exit(1);
const id = Number(readFileSync(${JSON.stringify(path.join(dir, "active"))}, "utf8"));
writeFileSync(args[args.indexOf("--path") + 1], Buffer.from("${shot.toString("hex")}", "hex"));
console.log(JSON.stringify({ success: true, data: { window_id: id, application_name: "Editor",
  observations: [{ coordinates: { logical_bounds: { x: 25, y: 50, width: 120, height: 80 } } }] } }));
`, { mode: 0o755 });
    const config = resolveMacosConfig({ peekabooPath: stub, remoteMode: "bridge", screenshotFormat: "png", vnc: { enabled: true } });
    const driver = new PeekabooDriver(config);
    t.after(() => driver.dispose());
    let pid = 101;
    let appProbes = 0;
    driver.listApps = async () => {
      appProbes++;
      return { apps: [{ name: "Editor", pid, is_active: true }] };
    };
    driver.listWindows = async (target) => {
      assert.equal(target.pid, pid);
      return { windows: [{ window_id: pid + 1000, is_key: true, bounds: { x: 25, y: 50, width: 120, height: 80 } }] };
    };
    const frames = new FrameStore();
    const lease = new DesktopLease();
    t.after(() => lease.dispose());
    const tool = createMacosExecTool({ driver, config, getFrames: () => frames, getLease: () => lease });
    for (const nextPid of [101, 202]) {
      pid = nextPid;
      await writeFile(path.join(dir, "active"), String(pid + 1000));
      const oldProbes = appProbes;
      const { payload } = parseToolPayload(await tool.execute({ code: "return await display();" }, makeCtx(dir)));
      assert.equal(payload.ok, true, JSON.stringify(payload));
      assert.equal(appProbes - oldProbes, 1);
      assert.equal(payload.result.pid, pid);
      assert.equal(payload.result.windowId, pid + 1000);
    }
  });

  it("captures the full screen when the requested window has no usable onscreen bounds", async (t) => {
    const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-pb-offscreen-"));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const stub = path.join(dir, "peekaboo");
    const shot = makePng(1280, 720);
    const backing = { window_id: 99, layer: 0, bounds: { x: 0, y: 580, width: 500, height: 500 } };
    const windows = {
      SecurityAgent: [{ ...backing, is_on_screen: false }, { ...backing, window_id: 100, layer: 8, is_on_screen: true }],
      CamelCase: [{ ...backing, isOnScreen: false }],
      Minimized: [{ ...backing, isMinimized: true }],
      Exact: [{ ...backing, is_on_screen: false }, { ...backing, window_id: 101, is_on_screen: true }],
    };
    await writeFile(stub, `#!/usr/bin/env node
const { writeFileSync } = require("node:fs");
const args = process.argv.slice(2);
const flag = (name) => args[args.indexOf(name) + 1];
let data;
if (args[0] === "window" && args[1] === "list") {
  data = { windows: ${JSON.stringify(windows)}[flag("--app")] };
} else if (args[0] === "see" && flag("--mode") === "screen" && !args.includes("--app") && !args.includes("--window-id")) {
  writeFileSync(flag("--path"), Buffer.from("${shot.toString("hex")}", "hex"));
  data = {};
} else if (args[0] === "see" && flag("--mode") === "window" && flag("--window-id") === "101") {
  writeFileSync(flag("--path"), Buffer.from("${shot.toString("hex")}", "hex"));
  data = { window_id: 101 };
} else {
  console.error("Unexpected capture scope: " + args.slice(0, 5).join(" "));
  process.exit(1);
}
console.log(JSON.stringify({ success: true, data }));
`, { mode: 0o755 });

    const driver = new PeekabooDriver(resolveMacosConfig({ peekabooPath: stub, remoteMode: "bridge", screenshotFormat: "png" }));
    for (const opts of [{ app: "SecurityAgent" }, { app: "CamelCase" }, { app: "Minimized" }, { app: "Exact", windowId: 99 }]) {
      const capture = await driver.captureFrame(opts);
      assert.equal(capture.frame.mode, "screen", opts.app);
      assert.equal(capture.frame.windowId, undefined, opts.app);
      assert.equal(capture.frame.app, undefined, opts.app);
      assert.deepEqual(capture.frame.logicalBounds, { x: 0, y: 0, width: 1280, height: 720 }, opts.app);
      assert.deepEqual(capture.bytes, shot, opts.app);
    }
    const visible = await driver.captureFrame({ app: "Exact", windowId: 101 });
    assert.equal(visible.frame.mode, "window");
    assert.equal(visible.frame.windowId, 101);
  });

  it("auto-selects --no-remote when local permissions pass and parses strict envelopes", async () => {
    const tmpDir = await mkdtemp(path.join(os.tmpdir(), "ooda-pb-stub-"));
    try {
      const stub = path.join(tmpDir, "peekaboo");
      const shot = makePng(120, 80);
      await writeFile(stub, `#!/usr/bin/env node
const args = process.argv.slice(2);
if (args[0] === "permissions") {
  console.log(JSON.stringify({ success: true, data: { permissions: [{ name: "Accessibility", isRequired: true, isGranted: true }] } }));
  process.exit(0);
}
if (args[0] === "click") {
  console.log(JSON.stringify({ success: true, data: { receivedArgs: args } }));
  process.exit(0);
}
if (args[0] === "see" && args.includes("--tree")) {
  console.log(JSON.stringify({ success: true, data: { application_name: "Excel", ui_elements: [{ role: "AXStaticText", value: "$480.33" }] } }));
  process.exit(0);
}
if (args[0] === "see" && args.includes("--no-elements")) {
  const { writeFileSync } = await import("node:fs");
  writeFileSync(args[args.indexOf("--path") + 1], Buffer.from("${shot.toString("hex")}", "hex"));
  console.log(JSON.stringify({ success: true, data: {} }));
  process.exit(0);
}
console.log(JSON.stringify({ success: false, error: { code: "BAD", message: "boom", retry_safe: false, mutation_dispatched: true } }));
process.exit(1);
`, { mode: 0o755 });

      const driver = new PeekabooDriver(resolveMacosConfig({ peekabooPath: stub, remoteMode: "auto" }));
      const clicked = await driver.clickGlobal({ x: -10, y: 20, count: 2 }) as { receivedArgs: string[] };
      assert.ok(clicked.receivedArgs.includes("--at=-10,20"));
      assert.ok(clicked.receivedArgs.includes("--global"));
      assert.ok(clicked.receivedArgs.includes("--foreground"));
      assert.ok(clicked.receivedArgs.includes("--no-remote"));
      assert.ok(clicked.receivedArgs.includes("synthOnly"));

      const ui = await driver.readUi({});
      assert.equal(ui.app, "Excel");
      assert.equal(ui.elements[0].value, "$480.33");

      // Bridge mode keeps capture on the stub; no local macOS executables or GUI permissions needed.
      const bridge = new PeekabooDriver(resolveMacosConfig({ peekabooPath: stub, remoteMode: "bridge", screenshotFormat: "png" }));
      const output = await workspaceOutput(tmpDir, "capture.png");
      const capture = await bridge.captureFrame({ mode: "screen", output });
      assert.deepEqual(capture.bytes, shot);
      assert.deepEqual(await readFile(output.file), shot);

      await assert.rejects(() => driver.listApps(), (err: unknown) => {
        assert.ok(err instanceof PeekabooError);
        assert.equal(err.code, "BAD");
        assert.equal(err.retrySafe, false);
        assert.equal(err.mutationDispatched, true);
        return true;
      });
    } finally {
      await rm(tmpDir, { recursive: true, force: true });
    }
  });

  it("kills and reaps an uncooperative Peekaboo mutation before the next desktop lease", { timeout: 8_000 }, async (t) => {
    const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-pb-drain-"));
    const stub = path.join(dir, "peekaboo");
    const ready = path.join(dir, "ready");
    await writeFile(stub, `#!/usr/bin/env node
const { writeFileSync } = require("node:fs");
process.on("SIGTERM", () => {});
writeFileSync(${JSON.stringify(ready)}, String(process.pid));
setInterval(() => {}, 1000);
`, { mode: 0o755 });
    const config = resolveMacosConfig({ peekabooPath: stub, remoteMode: "bridge", commandTimeoutMs: 0,
      killGraceMs: 2_000, drainTimeoutMs: 50 });
    const lease = new DesktopLease();
    const driver = new PeekabooDriver(config);
    const tool = createMacosExecTool({ driver, config, getFrames: () => new FrameStore(), getLease: () => lease });
    const abort = new AbortController();
    const running = tool.execute({ code: `await type("first session");` }, { ...makeCtx(dir), signal: abort.signal });
    let pid: number | undefined;
    try {
      while (!pid) {
        const value = await readFile(ready, "utf8").catch((err: NodeJS.ErrnoException) => {
          if (err.code !== "ENOENT") throw err;
        });
        pid = Number(value);
        if (!pid) await delay(10, undefined, { signal: t.signal });
      }
      const next = lease.withLease("next", { reason: "check prior mutation drained" }, async () => {
        assert.throws(() => process.kill(pid!, 0), { code: "ESRCH" });
      });
      abort.abort(new Error("test stopped first session"));
      await next;
      pid = undefined;
      const { payload } = parseToolPayload(await running);
      assert.match(payload.error, /test stopped first session/);
      assert.equal(payload.actions, 1);
      assert.equal(payload.retrySafe, false);
      assert.equal(payload.mutationDispatched, true);
    } finally {
      abort.abort();
      if (pid) {
        try { process.kill(pid, "SIGKILL"); } catch (err) { if ((err as NodeJS.ErrnoException).code !== "ESRCH") throw err; }
      }
      await running;
      await lease.dispose();
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("caps combined Peekaboo output from stdout and stderr, with 0 allowing all output", async (t) => {
    const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-pb-output-"));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const stub = path.join(dir, "peekaboo");
    await writeFile(stub, `#!/usr/bin/env node
console.log(JSON.stringify({ success: true, data: "o".repeat(80) }));
console.error("e".repeat(80));
`, { mode: 0o755 });
    const driver = (maxOutputBytes: number) => new PeekabooDriver(resolveMacosConfig({ peekabooPath: stub, remoteMode: "bridge", maxOutputBytes }));
    await assert.rejects(driver(150).listApps(), { code: "OUTPUT_LIMIT" });
    assert.equal(await driver(0).listApps(), "o".repeat(80));
  });

  it("registers the selected tool mode and desktop service on macOS", { skip: process.platform !== "darwin" }, async () => {
    const structured = ["macos_desktop", "macos_app", "macos_screen", "macos_act", "macos_read_ui"];
    for (const [toolMode, expected] of [
      [undefined, ["macos_desktop", "macos_exec"]],
      ["both", [...structured, "macos_exec"]],
      ["tools", structured],
    ] as const) {
      const registeredTools: string[] = [];
      const registeredServices: string[] = [];
      const api = {
        host: { pluginConfig: { toolMode } },
        registerTool(tool) { registeredTools.push(tool.name); },
        registerService(svc) { registeredServices.push(svc.id); },
      } satisfies Pick<OodaPluginApi, "registerTool" | "registerService"> & { host: Pick<OodaPluginApi["host"], "pluginConfig"> };
      await plugin.register(api as unknown as OodaPluginApi);
      assert.deepEqual(registeredTools, expected);
      assert.deepEqual(registeredServices, ["ooda-macos"]);
    }
  });

  it("skips the live desktop plugin on unsupported platforms", async () => {
    const messages: string[] = [];
    const api = {
      host: { pluginConfig: {}, logger: { info: (message: string) => messages.push(message) } },
      registerTool: () => assert.fail("registered a live macOS tool"),
      registerService: () => assert.fail("registered a live macOS service"),
    };
    const platform = Object.getOwnPropertyDescriptor(process, "platform")!;
    Object.defineProperty(process, "platform", { value: "linux" });
    try { await plugin.register(api as unknown as OodaPluginApi); }
    finally { Object.defineProperty(process, "platform", platform); }
    assert.match(messages.join("\n"), /requires macOS/i);
  });
});

describe("macos_exec persistent code-CUA REPL", () => {
  function setupExec(overrides: Partial<MacosConfig> = {}) {
    const config = {
      ...resolveMacosConfig({
        postActionSettleMs: 0,
        fileDialogDelaysMs: { open: 0, afterPaste: 0, beforeSubmit: 0, afterSubmit: 0 },
      }),
      ...overrides,
    };
    const driver = new FakeDriver();
    const frameRegistry = new SessionFrameRegistry(config.maxFrames);
    const lease = new DesktopLease(config.leaseTimeoutMs);
    const runtime = new MacosExecRuntime();
    const tool = createMacosExecTool(
      { driver, config, getFrames: (sid) => frameRegistry.forSession(sid), getLease: () => lease },
      runtime,
    );
    return { config, driver, frameRegistry, lease, runtime, tool };
  }

  it("macos_exec preserves Enter dispatch when a subsequent click is stale", async (t) => {
    const { driver, lease, tool } = setupExec();
    t.after(() => lease.dispose());
    const press = driver.pressKeys.bind(driver);
    driver.pressKeys = async (keys, opts) => {
      const result = await press(keys, opts);
      driver.setActiveWindow(501);
      return result;
    };
    const { payload } = parseToolPayload(await tool.execute({
      code: `const frame = await display({ mode: "window" });
        await key("Return");
        await click(10, 10, { frameId: frame.frameId });`,
    }, makeCtx()));
    assert.equal(payload.code, "WINDOW_CHANGED");
    assert.equal(payload.actions, 1);
    assert.equal(payload.dispatched, false);
    assert.equal(payload.mutationDispatched, true);
    assert.equal(payload.retrySafe, false);
    assert.doesNotMatch(payload.error, /no input was sent/i);
    assert.deepEqual(driver.calls.filter((c) => c.method === "pressKeys" || c.method === "clickGlobal"), [
      { method: "pressKeys", args: { keys: ["Return"], opts: undefined } },
    ]);
  });

  it("macos_exec is not safe to retry after Enter opens a protected prompt", async (t) => {
    const { driver, lease, tool } = setupExec({ vnc: resolveVncConfig({ enabled: true }) });
    t.after(() => lease.dispose());
    const press = driver.pressKeys.bind(driver);
    driver.pressKeys = async (keys, opts) => {
      const result = await press(keys, opts);
      driver.appsData = { apps: [{ name: "SecurityAgent", pid: 999, is_active: true }] };
      return result;
    };
    const result = await tool.execute({ code: `await key("Return"); await type("blocked");` }, makeCtx());
    const { payload } = parseToolPayload(result);
    assert.equal(result.isError, true);
    assert.equal(payload.actions, 1);
    assert.equal(payload.code, "PROTECTED_AUTH");
    assert.deepEqual(driver.calls.filter((c) => c.method === "pressKeys" || c.method === "typeText"), [
      { method: "pressKeys", args: { keys: ["Return"], opts: undefined } },
    ]);
    assert.equal(payload.dispatched, false);
    assert.equal(payload.retrySafe, false);
    assert.equal(payload.mutationDispatched, true);
  });

  it("macos_exec refuses stale geometry for pointer actions and clicks correctly after recapture", async (t) => {
    const { driver, lease, tool } = setupExec();
    t.after(() => lease.dispose());
    const ctx = makeCtx();
    const display = async () => parseToolPayload(await tool.execute({ code: "return await display({ mode: 'window' });" }, ctx)).payload.result;
    const before = await display();
    const bounds: LogicalBounds = { x: -100, y: 200, width: 1600, height: 1000 };
    driver.setActiveWindow(500, bounds);
    const opts = JSON.stringify({ frameId: before.frameId });
    for (const code of [
      `await click(250, 100, ${opts})`,
      `await doubleClick(250, 100, ${opts})`,
      `await rightClick(250, 100, ${opts})`,
      `await drag(250, 100, 500, 200, ${opts})`,
      `await scroll("down", 2, { x: 250, y: 100, frameId: ${JSON.stringify(before.frameId)} })`,
    ]) {
      const { payload } = parseToolPayload(await tool.execute({ code }, ctx));
      assert.equal(payload.code, "WINDOW_MOVED", code);
      assert.equal(payload.actions, 0);
      assert.equal(payload.dispatched, false);
      assert.deepEqual(payload.previous.bounds, before.logicalBounds);
      assert.deepEqual(payload.current.bounds, bounds);
      assert.match(payload.error, /recapture/i);
    }
    const pointerCalls = () => driver.calls.filter((c) => ["clickGlobal", "dragGlobal", "scrollGlobal"].includes(c.method));
    assert.deepEqual(pointerCalls(), []);

    driver.nextFrame.logicalBounds = bounds;
    const fresh = await display();
    const listWindows = driver.listWindows.bind(driver);
    driver.listWindows = async (target) => {
      const result = await listWindows(target);
      await delay(1); // Let an overlapping worker RPC arrive while the check is still in flight.
      return result;
    };
    const { payload } = parseToolPayload(await tool.execute({
      code: `return await Promise.all([
        click(250, 100, { frameId: ${JSON.stringify(fresh.frameId)} }), focus("Finder")
      ]);`,
    }, ctx));
    assert.equal(payload.ok, true);
    assert.deepEqual(pointerCalls().map((c) => c.args), [
      { x: 300, y: 400, button: "left", count: 1, modifiers: undefined },
    ]);
    assert.deepEqual(driver.calls.filter((c) => ["clickGlobal", "appFocus"].includes(c.method)).map((c) => c.method),
      ["clickGlobal", "appFocus"]);
  });

  it("persists state across turns, runs waitFor, maps click pixels, and returns displayed screenshots", async () => {
    const { lease, tool } = setupExec();
    const res1 = await tool.execute({
      code: `
        await focus("Microsoft Excel");
        await key("cmd+n");
        await paste("NPV\\t=NPV(B2,B4:B8)+B3");
        let polls = 0;
        const ready = await waitFor(() => (++polls >= 2 ? "ready" : false), 2000, 10);
        state.savedPolls = polls;
        const f = await display();
        log("captured", f.frameId);
        return { ready, frameId: f.frameId };
      `,
    }, makeCtx("/tmp", "sess-a"));

    const p1 = parseToolPayload(res1);
    assert.equal(p1.payload.ok, true);
    assert.deepEqual(p1.payload.result, { ready: "ready", frameId: "f1" });
    assert.deepEqual(p1.payload.logs, ["captured f1"]);
    assert.equal(p1.image?.type, "image");
    assert.ok(p1.header?.includes("frame=f1"));

    // Second turn in same session reads persistent state & clicks using f1 pixel coordinates (scale 2x + offset 100,50)
    const res2 = await tool.execute({
      code: `
        const hit = await click(250, 100);
        return { prevPolls: state.savedPolls, hit };
      `,
    }, makeCtx("/tmp", "sess-a"));
    const p2 = parseToolPayload(res2);
    assert.equal(p2.payload.ok, true);
    assert.equal(p2.payload.result.prevPolls, 2);
    assert.deepEqual(p2.payload.result.hit.globalXY, [600, 250]);
    // Auto-captured final screenshot after mutation even though script didn't call display()!
    assert.equal(p2.image?.type, "image");
    await lease.dispose();
  });

  it("does not expose the daemon PID or environment to model code or its RPC stubs", async () => {
    const { lease, tool } = setupExec();
    try {
      const res = await tool.execute({ code: `
        let pid, inheritedEnvironment;
        try {
          const runtime = log.constructor.constructor("return typeof process === 'undefined' ? undefined : process")();
          pid = runtime?.pid;
          inheritedEnvironment = runtime ? Object.keys(runtime.env).length > 0 : false;
        } catch { /* String code generation is disabled. */ }
        return { processType: typeof process, pid, inheritedEnvironment: inheritedEnvironment ?? false };
      ` }, makeCtx());
      assert.deepEqual(parseToolPayload(res).payload.result, { processType: "undefined", inheritedEnvironment: false });
    } finally { await lease.dispose(); }
  });

  it("terminates a loop after an await without blocking the daemon event loop", { timeout: 8_000 }, async () => {
    // Bound the outer process as well: a regression to in-process execution must fail rather than hang the test runner.
    const script = `
      import assert from 'node:assert/strict';
      import { createMacosExecTool, DesktopLease, FrameStore, resolveMacosConfig } from './packages/ooda-macos/src/index.ts';
      const lease = new DesktopLease();
      const tool = createMacosExecTool({
        config: resolveMacosConfig({ execTimeoutMs: 500, postActionSettleMs: 0 }),
        driver: { captureFrame: async () => { throw new Error('no desktop in fixture'); } },
        getFrames: () => new FrameStore(), getLease: () => lease,
      });
      const ctx = { sessionId: 'first', workspace: process.cwd() };
      let ticked = false;
      setTimeout(() => { ticked = true; }, 100);
      const result = await tool.execute({ code: 'log("started"); await 0; while (true) {}' }, ctx);
      assert.equal(result.isError, true);
      assert.match(result.content[0].text, /timed out/);
      assert.match(result.content[0].text, /started/);
      assert.equal(ticked, true);
      const next = await tool.execute({ code: 'return "next";' }, { ...ctx, sessionId: 'next' });
      assert.equal(JSON.parse(next.content[0].text).result, 'next');
      await lease.dispose();
    `;
    await promisify(execFile)(process.execPath, ["--input-type=module", "-e", script], {
      cwd: new URL("../../../", import.meta.url), timeout: 5_000, killSignal: "SIGKILL",
    });
  });

  it("captures an automatic screenshot on script error and honors execTimeoutMs", async () => {
    const { lease, tool } = setupExec({ execTimeoutMs: 250 });
    const errRes = await tool.execute({
      code: `await sleep(500);`,
    }, makeCtx("/tmp", "sess-timeout"));

    const parsed = parseToolPayload(errRes);
    assert.equal(errRes.isError, true);
    assert.equal(parsed.payload.ok, false);
    assert.match(parsed.payload.error, /timed out|Aborted/i);
    // Still attached a post-timeout screen capture!
    assert.equal(parsed.image?.type, "image");
    await lease.dispose();
  });

  it("flags discovery.isComplete === false in inspectDesktop even on success JSON", async () => {
    const driver = new FakeDriver();
    const config = resolveMacosConfig(undefined);
    driver.dialogData = {
      subrole: "AXDialog",
      textElements: ["Save changes?"],
      buttons: ["Save", "Cancel"],
      discovery: { isComplete: false },
    };
    const snap = await inspectDesktop(driver, config);
    assert.equal(snap.complete, false);
    assert.ok(snap.probeErrors.some((e) => e.includes("isComplete=false")));
  });

  it("enforces execTimeoutMs on non-cooperative async hangs and synchronous infinite loops, releasing the lease", async () => {
    const { lease, tool } = setupExec({ execTimeoutMs: 500 });

    // Non-cooperative never-settling promise
    const asyncHang = await tool.execute({
      code: `await new Promise(() => {});`,
    }, makeCtx("/tmp", "sess-hang"));
    assert.equal(asyncHang.isError, true);
    assert.match(parseToolPayload(asyncHang).payload.error, /timed out|Aborted/i);

    // Synchronous infinite loop
    const syncLoop = await tool.execute({
      code: `for (;;) {}`,
    }, makeCtx("/tmp", "sess-sync"));
    assert.equal(syncLoop.isError, true);
    assert.match(parseToolPayload(syncLoop).payload.error, /timed out/i);

    // Lease was released cleanly; next call succeeds immediately!
    const after = await tool.execute({
      code: `return "ok-after-timeout";`,
    }, makeCtx("/tmp", "sess-next"));
    assert.equal(parseToolPayload(after).payload.ok, true);
    assert.equal(parseToolPayload(after).payload.result, "ok-after-timeout");
    await lease.dispose();
  });

  it("isolates FrameStore per session so session B cannot hijack session A's latest frame", async () => {
    const { driver, lease, tool } = setupExec();
    const a = makeCtx("/tmp", "sess-A");
    const b = makeCtx("/tmp", "sess-B");
    const captureA = await tool.execute({ code: "return await display();" }, a);
    assert.equal(parseToolPayload(captureA).payload.result.windowId, 500);

    driver.nextFrame = {
      app: "Google Chrome",
      bundleId: "com.google.Chrome",
      pid: 202,
      windowId: 600,
      logicalBounds: { x: 3440, y: 0, width: 1920, height: 1080 },
      imageWidth: 960,
      imageHeight: 540,
    };
    const captureB = await tool.execute({ code: 'return await display({ app: "Google Chrome" });' }, b);
    assert.equal(parseToolPayload(captureB).payload.result.windowId, 600);

    // Session A clicking without frameId MUST still map against Session A's Excel frame!
    const { payload } = parseToolPayload(await tool.execute({ code: "return await click(250, 100);" }, a));
    assert.equal(payload.ok, true, payload.error);
    assert.deepEqual(payload.result.globalXY, [600, 250]);
    await lease.dispose();
  });

  it("supports unlimited inspectDepth/maxStringLength (0) and configurable maxExecImages", async () => {
    const { lease, tool } = setupExec({ inspectDepth: 0, inspectMaxStringLength: 0, maxExecImages: 1 });
    const res = await tool.execute({
      code: `
        const deep = { a: { b: { c: { d: { e: "x".repeat(12000) } } } } };
        log(deep);
        await display();
        await display();
        return "done";
      `,
    }, makeCtx("/tmp", "sess-caps"));
    const parsed = parseToolPayload(res);
    assert.equal(parsed.payload.ok, true);
    assert.ok(parsed.payload.logs[0].includes("x".repeat(12000)), "must not truncate 12k string when inspectMaxStringLength=0");
    assert.equal(parsed.images.length, 1, "maxExecImages=1 keeps only the latest image");
    await lease.dispose();
  });

  it("macos_exec auto-routes display/input through Screen Sharing on protectedAuth and source=vnc frames", async () => {
    const { driver, lease, tool } = setupExec({ vnc: resolveVncConfig({ enabled: true }) });
    assert.match(tool.description, /Screen Sharing/);
    assert.match(tool.description, /via: 'auto'\|'peekaboo'\|'vnc'/);
    driver.appsData = { apps: [{ name: "SecurityAgent", bundle_id: "com.apple.SecurityAgent", pid: 999, is_active: true }] };
    const res = await tool.execute({
      code: `
        const f = await display();
        const hit = await click(720, 450);
        await doubleClick(10, 10, { via: "peekaboo" });
        await rightClick(20, 20, f.frameId);
        await scroll("down", 2, { x: 100, y: 100 });
        await type("P@ss!123");
        const pasted = await paste("secret-token");
        await key("cmd+a return");
        return { source: f.source, hitVia: hit.via, pasted };
      `,
    }, makeCtx("/tmp", "vnc-a"));
    const p = parseToolPayload(res);
    assert.equal(p.payload.ok, true, JSON.stringify(p.payload));
    assert.deepEqual(p.payload.result, { source: "vnc", hitVia: "vnc", pasted: { chars: 12, via: "vnc", typed: true } });
    assert.match(p.headers[0], /source=vnc \| protectedAuth=true/);
    const clicks = driver.calls.filter((c) => c.method === "clickGlobal").map((c) => (c.args as ClickOptions).via);
    assert.deepEqual(clicks, ["vnc", "peekaboo", "vnc"]);
    assert.equal((driver.calls.find((c) => c.method === "scrollGlobal")?.args as ScrollOptions).via, "vnc");
    assert.deepEqual(driver.calls.filter((c) => c.method === "typeText").map((c) => [c.args, c.via]), [["P@ss!123", "vnc"], ["secret-token", "vnc"]]);
    assert.equal(driver.calls.filter((c) => c.method === "pasteText").length, 0);
    assert.deepEqual(driver.calls.find((c) => c.method === "pressKeys")?.args, { keys: ["cmd+a", "return"], opts: { via: "vnc" } });
    // Auto post-capture after the final mutation also uses Screen Sharing.
    assert.deepEqual(driver.calls.filter((c) => c.method === "captureFrame").map((c) => c.via), ["vnc", "vnc"]);

    // Prompt dismissed: auto routing returns to Peekaboo for fresh non-VNC frames...
    driver.calls = [];
    driver.appsData = { apps: [{ name: "Microsoft Excel", pid: 101, is_active: true }] };
    const back = parseToolPayload(await tool.execute({
      code: `
        const f = await display();
        await click(10, 10, { frameId: f.frameId });
        const prompt = await display({ app: "SecurityAgent" });
        const d = await desktop();
        await key("Return");
        return { normal: f.source ?? "peekaboo", prompt: prompt.source, desktopProtected: d.protectedAuth };
      `,
    }, makeCtx("/tmp", "vnc-a")));
    assert.equal(back.payload.ok, true, JSON.stringify(back.payload));
    assert.deepEqual(back.payload.result, { normal: "peekaboo", prompt: "vnc", desktopProtected: false });
    assert.equal((driver.calls.find((c) => c.method === "clickGlobal")?.args as ClickOptions).via, undefined);
    // ...but keyboard input right after a VNC frame of the prompt still goes over Screen Sharing.
    assert.deepEqual(driver.calls.find((c) => c.method === "pressKeys")?.args, { keys: ["Return"], opts: { via: "vnc" } });

    // desktop() reporting a protected prompt while the latest frame is a non-VNC frame: typing under auto would be
    // blind, so nothing is sent and a fresh Screen Sharing screenshot of the prompt is attached instead.
    driver.calls = [];
    driver.appsData = { apps: [{ name: "Microsoft Excel", pid: 101, is_active: true }, { name: "SecurityAgent", pid: 999, is_active: false }] };
    const viaDesktop = parseToolPayload(await tool.execute({
      code: `const f = await display({ via: "peekaboo" }); const d = await desktop(); state.d = d.protectedAuth; await type("x");`,
    }, makeCtx("/tmp", "vnc-b")));
    assert.equal(viaDesktop.payload.ok, false);
    assert.equal(viaDesktop.payload.code, "PROTECTED_AUTH");
    assert.equal(viaDesktop.payload.mutationDispatched, false);
    assert.equal(viaDesktop.payload.retrySafe, true);
    assert.match(viaDesktop.payload.error, /No input was sent/);
    assert.equal(driver.calls.filter((c) => c.method === "typeText").length, 0);
    assert.deepEqual(driver.calls.filter((c) => c.method === "captureFrame").map((c) => c.via), ["peekaboo", "vnc"]);
    assert.equal(viaDesktop.payload.frames, undefined);
    assert.equal(viaDesktop.payload.frameIds.length, 2);
    assert.doesNotMatch(viaDesktop.headers[0], /source=vnc/);
    assert.match(viaDesktop.headers[1], /source=vnc \| protectedAuth=true/);
    assert.equal(viaDesktop.images.length, 2);

    // Next turn (the model has now seen the prompt): input on the latest = Screen Sharing frame goes over VNC.
    driver.calls = [];
    const seen = parseToolPayload(await tool.execute({ code: `await type("x"); return "typed";` }, makeCtx("/tmp", "vnc-b")));
    assert.equal(seen.payload.ok, true, JSON.stringify(seen.payload));
    assert.deepEqual(driver.calls.filter((c) => c.method === "typeText").map((c) => c.via), ["vnc"]);
    await lease.dispose();
  });

  it("macos_exec never sends blind auto input into a surprise protected prompt; explicit/seen VNC input works", async () => {
    const { driver, lease, tool, config } = setupExec({ vnc: resolveVncConfig({ enabled: true }) });
    const securityAgent = { apps: [{ name: "SecurityAgent", bundle_id: "com.apple.SecurityAgent", pid: 999, is_active: true }] };
    // Excel frontmost: a normal Peekaboo frame.
    const first = parseToolPayload(await tool.execute({ code: `const f = await display(); return f.frameId;` }, makeCtx("/tmp", "vnc-c")));
    const excelFrame = first.payload.result as string;

    // The prompt steals focus; a script still aimed at the pre-prompt Excel frame must not click/type into it, and a
    // same-script retry on the guard screenshot is still refused (the model has not seen it yet).
    driver.appsData = securityAgent;
    driver.calls = [];
    const blind = parseToolPayload(await tool.execute({
      code: `
        try { await click(500, 250, { frameId: ${JSON.stringify(excelFrame)} }); } catch (err) { state.firstError = err.code; }
        await type("hunter2");
      `,
    }, makeCtx("/tmp", "vnc-c")));
    assert.equal(blind.payload.ok, false);
    assert.equal(blind.payload.code, "PROTECTED_AUTH");
    assert.match(blind.payload.error, /SecurityAgent/);
    assert.equal(driver.calls.filter((c) => ["clickGlobal", "typeText", "pasteText", "pressKeys"].includes(c.method)).length, 0);
    assert.deepEqual(driver.calls.filter((c) => c.method === "captureFrame").map((c) => c.via), ["vnc", "vnc"]);
    assert.ok(blind.headers.every((h) => /source=vnc \| protectedAuth=true/.test(h)));
    assert.equal(blind.payload.frames, undefined);
    const guardFrame = blind.payload.frameIds.at(-1) as string;

    // Explicit via:'vnc' does not waive the window check; the observed screen frame still works.
    driver.calls = [];
    const stale = parseToolPayload(await tool.execute({
      code: `await click(500, 250, { frameId: ${JSON.stringify(excelFrame)}, via: "vnc" });`,
    }, makeCtx("/tmp", "vnc-c")));
    assert.equal(stale.payload.code, "WINDOW_CHANGED");
    assert.equal(stale.payload.dispatched, false);
    assert.ok(!driver.calls.some((c) => c.method === "clickGlobal"));

    const explicit = parseToolPayload(await tool.execute({
      code: `await click(720, 450, { frameId: ${JSON.stringify(guardFrame)}, via: "vnc" }); await fileDialog("/tmp/x.txt", { submit: false, via: "vnc" }); return "ok";`,
    }, makeCtx("/tmp", "vnc-c")));
    assert.equal(explicit.payload.ok, true, JSON.stringify(explicit.payload));
    assert.equal((driver.calls.find((c) => c.method === "clickGlobal")?.args as ClickOptions).via, "vnc");
    // fileDialog passes via through: Cmd+Shift+G and Return over VNC, path typed (explicit vnc + pasteViaType).
    assert.deepEqual(driver.calls.filter((c) => c.method === "pressKeys").map((c) => c.args), [
      { keys: ["cmd+shift+g"], opts: { via: "vnc" } },
      { keys: ["Return"], opts: { via: "vnc" } },
    ]);
    assert.deepEqual(driver.calls.filter((c) => c.method === "typeText").map((c) => [c.args, c.via]), [["/tmp/x.txt", "vnc"]]);

    // (b') Next turn: acting on the (now seen) source=vnc guard frame under auto routes over VNC.
    driver.calls = [];
    const confirmed = parseToolPayload(await tool.execute({
      code: `await click(720, 450, { frameId: ${JSON.stringify(guardFrame)} }); await type("hunter2"); return "ok";`,
    }, makeCtx("/tmp", "vnc-c")));
    assert.equal(confirmed.payload.ok, true, JSON.stringify(confirmed.payload));
    assert.deepEqual(driver.calls.filter((c) => c.method === "clickGlobal").map((c) => (c.args as ClickOptions).via), ["vnc"]);
    assert.deepEqual(driver.calls.filter((c) => c.method === "typeText").map((c) => [c.args, c.via]), [["hunter2", "vnc"]]);

    // mode "always" without a prompt: paste keeps the atomic clipboard path (over VNC), it is not typed.
    config.vnc = { ...config.vnc, mode: "always" };
    driver.appsData = { apps: [{ name: "Microsoft Excel", pid: 101, is_active: true }] };
    driver.calls = [];
    const always = parseToolPayload(await tool.execute({ code: `return await paste("a\tb");` }, makeCtx("/tmp", "vnc-c")));
    assert.equal(always.payload.ok, true, JSON.stringify(always.payload));
    assert.deepEqual(always.payload.result, { chars: 3, via: "vnc" });
    assert.deepEqual(driver.calls.filter((c) => c.method === "pasteText").map((c) => [c.args, c.via]), [["a\tb", "vnc"]]);
    assert.equal(driver.calls.filter((c) => c.method === "typeText").length, 0);
    await lease.dispose();
  });

  it("macos_exec keeps Peekaboo routing when vnc is disabled and rejects explicit via='vnc'", async () => {
    const { driver, lease, tool } = setupExec();
    assert.doesNotMatch(tool.description, /Screen Sharing/);
    driver.appsData = { apps: [{ name: "SecurityAgent", pid: 999, is_active: true }] };
    const res = parseToolPayload(await tool.execute({
      code: `await display(); await paste("abc"); await click(1, 1, { via: "vnc" });`,
    }, makeCtx("/tmp", "vnc-off")));
    assert.equal(res.payload.ok, false);
    assert.equal(res.payload.code, "VNC_DISABLED");
    assert.deepEqual(driver.calls.filter((c) => c.method === "pasteText").map((c) => [c.args, c.via]), [["abc", undefined]]);
    assert.equal(driver.calls.filter((c) => c.method === "clickGlobal").length, 0);
    assert.equal(driver.calls.filter((c) => c.via !== undefined).length, 0);
    await lease.dispose();
  });

  it("rejects mismatched PID/app in quitWithIdentity", async () => {
    const { driver, lease, tool } = setupExec();
    driver.appsData = {
      apps: [{ name: "Palmier Pro", pid: 4001, process_start_identity_decimal: "psi-4001", is_active: false }],
    };
    const res = await tool.execute({
      code: `await quit({ app: "Finder", pid: 4001 });`,
    }, makeCtx("/tmp", "sess-quit"));
    assert.equal(res.isError, true);
    assert.match(parseToolPayload(res).payload.error, /belongs to "Palmier Pro"/);
    await lease.dispose();
  });

  it("macos_read_ui declares optional focus parameter for output shielding", async () => {
    const config = resolveMacosConfig(undefined);
    const driver = new FakeDriver();
    const frameRegistry = new SessionFrameRegistry(config.maxFrames);
    const lease = new DesktopLease();
    const tools = createMacosTools({ driver, config, getFrames: (id) => frameRegistry.forSession(id), getLease: () => lease });
    const readUi = tools.find((t) => t.name === "macos_read_ui");
    assert.ok(readUi);
    const props = readUi.parameters.properties as Record<string, { type?: string }>;
    assert.equal(props.focus?.type, "string");
    const res = await readUi.execute({ focus: "find the NPV value" }, makeCtx());
    assert.equal(res.isError, undefined);
    const parsed = JSON.parse(res.content[0]?.type === "text" ? res.content[0].text : "{}");
    assert.equal(parsed.returnedElements, 2);
    await lease.dispose();
  });
});
