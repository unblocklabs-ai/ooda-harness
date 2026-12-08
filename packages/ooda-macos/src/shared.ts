import { workspaceOutput } from "./capture-output.ts";
import type { MacosConfig } from "./config.ts";
import { sleep } from "./deadline.ts";
import { isProtectedOwner, parseRunningApps } from "./desktop.ts";
import type { CaptureFrame, CapturedScreen, FrameStore, LogicalBounds, MacDriver, UiReadout } from "./driver.ts";

export function checkAppPolicy(config: MacosConfig, app?: string): void {
  if (!app) return;
  const lower = app.trim().toLowerCase();
  if (config.deniedApps.some((d) => d.toLowerCase() === lower)) {
    throw new Error(`Application "${app}" is blocked by deniedApps policy`);
  }
  if (config.allowedApps.length > 0 && !config.allowedApps.some((a) => a.toLowerCase() === lower)) {
    throw new Error(`Application "${app}" is not in allowedApps policy`);
  }
}

export function formatFrameHeader(frame: CaptureFrame, protectedAuth: boolean): string {
  const b = frame.logicalBounds;
  const winPart = frame.windowId !== undefined
    ? `win=${frame.windowId}${frame.windowTitle ? ` ${JSON.stringify(frame.windowTitle)}` : ""}`
    : frame.windowTitle
      ? `win=${JSON.stringify(frame.windowTitle)}`
      : "win=none";
  return [
    `[frame=${frame.frameId}`,
    `${frame.imageWidth}x${frame.imageHeight} px`,
    `mode=${frame.mode}`,
    `app=${JSON.stringify(frame.app ?? "unknown")}`,
    winPart,
    `bounds=(${b.x},${b.y} ${b.width}x${b.height})`,
    `composited=${Boolean(frame.composited)}`,
    `protectedAuth=${protectedAuth}]`,
  ].join(" | ");
}

export function splitKeys(raw: string | string[]): string[] {
  const list = Array.isArray(raw) ? raw : raw.trim().split(/\s+/u);
  const parts = list.map((s) => String(s).trim()).filter(Boolean);
  if (!parts.length) throw new Error("keys must contain at least one key chord");
  return parts;
}

export async function runFileDialog(
  driver: MacDriver,
  config: MacosConfig,
  targetPath: string,
  submit: boolean,
  signal?: AbortSignal,
): Promise<{ path: string; submit: boolean }> {
  const d = config.fileDialogDelaysMs;
  await driver.pressKeys(["cmd+shift+g"], undefined, signal);
  if (d.open > 0) await sleep(d.open, signal);
  await driver.pasteText(targetPath, signal);
  if (d.afterPaste > 0) await sleep(d.afterPaste, signal);
  await driver.pressKeys(["Return"], undefined, signal);
  if (submit) {
    if (d.beforeSubmit > 0) await sleep(d.beforeSubmit, signal);
    await driver.pressKeys(["Return"], undefined, signal);
    if (d.afterSubmit > 0) await sleep(d.afterSubmit, signal);
  }
  return { path: targetPath, submit };
}

export async function quitWithIdentity(
  driver: MacDriver,
  config: MacosConfig,
  target: { app?: string; pid?: number; force?: boolean },
  signal?: AbortSignal,
): Promise<unknown> {
  checkAppPolicy(config, target.app);
  let expectedProcessStartIdentity: string | undefined;
  if (target.pid !== undefined) {
    const rawApps = await driver.listApps(signal);
    const { pidMap } = parseRunningApps(rawApps, config.protectedAuthApps);
    const proc = pidMap.get(target.pid);
    if (!proc) {
      throw new Error(`No running application found with pid ${target.pid}`);
    }
    checkAppPolicy(config, proc.name);
    if (target.app && proc.name.toLowerCase() !== target.app.trim().toLowerCase()) {
      throw new Error(`PID ${target.pid} belongs to "${proc.name}", not "${target.app}"`);
    }
    expectedProcessStartIdentity = proc.processStartIdentity;
  }
  return driver.appQuit({
    app: target.pid !== undefined ? undefined : target.app,
    pid: target.pid,
    expectedProcessStartIdentity,
    force: target.force === true,
  }, signal);
}

export async function captureAndRecord(
  driver: MacDriver,
  config: MacosConfig,
  frames: FrameStore,
  opts: {
    mode?: "frontmost" | "window" | "screen" | "region";
    app?: string;
    pid?: number;
    windowId?: number;
    screenIndex?: number;
    region?: LogicalBounds;
    savePath?: string;
    workspace?: string;
  },
  signal?: AbortSignal,
): Promise<{ captured: CapturedScreen; protectedAuth: boolean; savedPath?: string }> {
  if (opts.savePath && !opts.workspace) {
    throw new Error("savePath requires a workspace directory");
  }
  const output = opts.savePath && opts.workspace
    ? await workspaceOutput(opts.workspace, opts.savePath)
    : undefined;

  let captured: CapturedScreen;
  try {
    captured = await driver.captureFrame({
      mode: opts.mode,
      app: opts.app,
      pid: opts.pid,
      windowId: opts.windowId,
      screenIndex: opts.screenIndex,
      region: opts.region,
      output,
    }, signal);
  } catch (err) {
    if (signal?.aborted) throw err;
    if (err instanceof Error && /workspace-relative|Could not publish macOS capture/i.test(err.message)) throw err;
    const effMode = opts.region
      ? "region"
      : opts.mode ?? (opts.windowId !== undefined || opts.app || opts.pid !== undefined ? "window" : config.defaultCaptureMode);
    if (effMode === "frontmost" && !opts.app && opts.windowId === undefined && opts.pid === undefined) {
      captured = await driver.captureFrame({ mode: "screen", output }, signal);
    } else {
      throw err;
    }
  }

  const recorded = frames.record(captured.frame);
  const protectedAuth = isProtectedOwner(config.protectedAuthApps, recorded.app, recorded.bundleId);
  return {
    captured: { ...captured, frame: recorded },
    protectedAuth,
    ...(opts.savePath ? { savedPath: opts.savePath } : {}),
  };
}

export function filterUiReadout(
  readout: UiReadout,
  config: MacosConfig,
  opts: { query?: string; maxElements?: number } = {},
) {
  const query = opts.query?.trim().toLowerCase();
  let filtered = query
    ? readout.elements.filter((el) =>
        [el.role, el.label, el.value, el.identifier].some((v) => v?.toLowerCase().includes(query)),
      )
    : readout.elements;

  let cap = config.maxUiElements;
  if (typeof opts.maxElements === "number" && Number.isFinite(opts.maxElements)) {
    if (opts.maxElements === 0) cap = 0;
    else if (opts.maxElements >= 1) cap = Math.trunc(opts.maxElements);
  }

  const truncated = cap > 0 && filtered.length > cap;
  if (truncated) filtered = filtered.slice(0, cap);

  return {
    app: readout.app,
    bundleId: readout.bundleId,
    windowId: readout.windowId,
    windowTitle: readout.windowTitle,
    focusedElement: readout.focusedElement,
    totalElements: readout.totalElements,
    returnedElements: filtered.length,
    truncated,
    elements: filtered,
  };
}
