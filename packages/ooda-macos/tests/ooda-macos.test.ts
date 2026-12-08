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
import { resolveMacosConfig, type MacosConfig } from "../src/config.ts";
import { inspectDesktop } from "../src/desktop.ts";
import { DesktopLease } from "../src/desktop-lease.ts";
import {
  FrameStore,
  PeekabooDriver,
  PeekabooError,
  SessionFrameRegistry,
  flagOpt,
  imageDimensions,
  parseUiReadout,
  type AppQuitOptions,
  type CaptureOptions,
  type CapturedScreen,
  type ClickOptions,
  type DragOptions,
  type MacDriver,
  type ScrollOptions,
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
  calls: Array<{ method: string; args: unknown }> = [];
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
    windowId: 500,
    windowTitle: "Book1",
    logicalBounds: { x: 100, y: 50, width: 2000, height: 1000 },
    imageWidth: 1000,
    imageHeight: 500,
  };
  failFrontmostCapture = false;
  failOnStep?: { method: string; error: Error };

  async captureFrame(opts: CaptureOptions): Promise<CapturedScreen> {
    this.calls.push({ method: "captureFrame", args: opts });
    if (this.failFrontmostCapture && (opts.mode ?? "frontmost") === "frontmost") {
      throw new PeekabooError("No frontmost window");
    }
    const imageWidth = this.nextFrame.imageWidth ?? 1000;
    const imageHeight = this.nextFrame.imageHeight ?? 500;
    return {
      frame: {
        frameId: "",
        mode: opts.mode ?? this.nextFrame.mode ?? "frontmost",
        app: this.nextFrame.app,
        bundleId: this.nextFrame.bundleId,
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
  async typeText(text: string) { this.calls.push({ method: "typeText", args: text }); this.maybeFail("typeText"); return { ok: true }; }
  async pasteText(text: string) { this.calls.push({ method: "pasteText", args: text }); this.maybeFail("pasteText"); return { ok: true }; }
  async appFocus(app: string) { this.calls.push({ method: "appFocus", args: app }); this.maybeFail("appFocus"); return { ok: true }; }
  async appLaunch(opts: { app: string; openPaths?: string[]; newInstance?: boolean }) { this.calls.push({ method: "appLaunch", args: opts }); return { ok: true }; }
  async appQuit(opts: AppQuitOptions) { this.calls.push({ method: "appQuit", args: opts }); return { ok: true }; }
  async listApps() { this.calls.push({ method: "listApps", args: null }); return this.appsData; }
  async listWindows(target: { app?: string; pid?: number }) {
    this.calls.push({ method: "listWindows", args: target });
    if (target.app && this.windowsErrorByApp.has(target.app)) throw this.windowsErrorByApp.get(target.app);
    return (target.app && this.windowsByApp.get(target.app)) ?? { windows: [] };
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

  it("formats dash-prefixed CLI values with --flag=value", () => {
    assert.deepEqual(flagOpt("--text", "-1000"), ["--text=-1000"]);
    assert.deepEqual(flagOpt("--at", "-200,300"), ["--at=-200,300"]);
    assert.deepEqual(flagOpt("--app", "Finder"), ["--app", "Finder"]);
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
    assert.equal(snap.multiInstanceApps.length, 1);
    assert.equal(snap.multiInstanceApps[0].name, "Palmier Pro");
    assert.deepEqual(snap.multiInstanceApps[0].pids, [1001, 1002, 1003]);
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

  it("macos_act maps click coordinates from FrameStore and stops on target_changed", async () => {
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

    // Now simulate Chrome stealing focus before the next click on Excel's frame f1!
    driver.appsData = {
      apps: [{ name: "Google Chrome", pid: 202, is_active: true }],
    };
    const stopped = await byName.get("macos_act")!.execute({
      steps: [{ kind: "click", x: 250, y: 100, frameId: "f1" }],
    }, makeCtx());
    const parsed = parseToolPayload(stopped);
    assert.equal(stopped.isError, true);
    assert.equal(parsed.payload.stopReason, "target_changed");
    assert.equal(parsed.payload.completed, 0);
    // Did NOT dispatch a second click!
    assert.equal(driver.calls.filter((c) => c.method === "clickGlobal").length, 1);
    await lease.dispose();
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
      assert.match(parseToolPayload(await running).payload.error, /test stopped first session/);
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
    const readout = parseUiReadout({ application_name: "Finder", window_title: "Desktop", ui_elements: [] });
    assert.equal(readout.app, "Finder");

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
    driver.nextFrame = {
      mode: "frontmost",
      app: "Microsoft Excel",
      logicalBounds: { x: 100, y: 50, width: 2000, height: 1000 },
      imageWidth: 1000,
      imageHeight: 500,
    };
    await tool.execute({ code: `await display();` }, makeCtx("/tmp", "sess-A"));

    driver.nextFrame = {
      mode: "frontmost",
      app: "Google Chrome",
      logicalBounds: { x: 3440, y: 0, width: 1920, height: 1080 },
      imageWidth: 960,
      imageHeight: 540,
    };
    await tool.execute({ code: `await display();` }, makeCtx("/tmp", "sess-B"));

    // Session A clicking without frameId MUST still map against Session A's Excel frame!
    const resA = await tool.execute({ code: `return await click(250, 100);` }, makeCtx("/tmp", "sess-A"));
    assert.deepEqual(parseToolPayload(resA).payload.result.globalXY, [600, 250]);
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
});
