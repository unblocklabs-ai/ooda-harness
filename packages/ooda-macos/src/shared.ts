import type { ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import { isCapturePublicationError, workspaceOutput } from "./capture-output.ts";
import type { MacosConfig } from "./config.ts";
import { sleep } from "./deadline.ts";
import { isProtectedOwner, parseRunningApps } from "./desktop.ts";
import type { DesktopLease } from "./desktop-lease.ts";
import { effectiveCaptureMode, type CaptureFrame, type CapturedScreen, type CaptureOptions, type FrameStore, type MacDriver, type Transport, type UiReadout } from "./driver.ts";

export interface MacosToolDeps {
  driver: MacDriver;
  config: MacosConfig;
  getFrames: (sessionId: string) => FrameStore;
  getLease: () => DesktopLease;
}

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

/** Tool result carrying one header line + image per captured frame, then the JSON payload. */
export function framesToolResult(
  shots: ReadonlyArray<{ captured: CapturedScreen; protectedAuth: boolean }>,
  payload: Record<string, unknown>,
  isError = false,
): ToolExecutionResult {
  const headers = shots.map((shot) => `${formatFrameHeader(shot.captured.frame, shot.protectedAuth)}\n`).join("");
  return {
    ...(isError ? { isError: true } : {}),
    content: [
      { type: "text", text: headers + JSON.stringify(payload) },
      ...shots.map(({ captured }) => ({ type: "image" as const, data: captured.bytes.toString("base64"), mimeType: captured.mimeType })),
    ],
  };
}

export function screenToolResult(
  captured: CapturedScreen,
  protectedAuth: boolean,
  payload: Record<string, unknown>,
  isError = false,
): ToolExecutionResult {
  return framesToolResult([{ captured, protectedAuth }], payload, isError);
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
    ...(frame.source === "vnc" ? ["source=vnc"] : []),
    `protectedAuth=${protectedAuth}]`,
  ].join(" | ");
}

export function splitKeys(raw: string | string[]): string[] {
  const list = Array.isArray(raw) ? raw : raw.trim().split(/\s+/u);
  const parts = list.map((s) => String(s).trim()).filter(Boolean);
  if (!parts.length) throw new Error("keys must contain at least one key chord");
  return parts;
}

/** Validate a model-supplied transport selector. */
export function parseTransport(value: unknown, field = "via"): Transport | undefined {
  if (value === undefined || value === null) return undefined;
  if (value === "auto" || value === "peekaboo" || value === "vnc") return value;
  throw new Error(`${field} must be "auto", "peekaboo", or "vnc"`);
}

/** An explicitly selected transport; "auto" and unset both mean "let the driver route". */
export function explicitVia(via?: Transport): Transport | undefined {
  return via && via !== "auto" ? via : undefined;
}

/** Driver option fragment for an explicit transport (omitted entirely for auto so call shapes stay unchanged). */
export function viaOpt(via?: Transport): { via?: Transport } {
  const explicit = explicitVia(via);
  return explicit ? { via: explicit } : {};
}

/** pressKeys options: undefined (not `{}`) when there is neither timing nor an explicit transport to forward. */
export function keyOptsFor<T extends object>(via: Transport | undefined, timing?: T): (T & { via?: Transport }) | undefined {
  return timing === undefined && !explicitVia(via) ? undefined : { ...timing, ...viaOpt(via) } as T & { via?: Transport };
}

/** Result detail fragment recording that input went over Screen Sharing. */
export function viaDetail(via?: Transport): { via?: "vnc" } {
  return via === "vnc" ? { via } : {};
}

/** Type text over the resolved transport (the options argument is omitted entirely under auto). */
export function typeWithTransport(driver: MacDriver, text: string, via: Transport | undefined, signal: AbortSignal | undefined): Promise<unknown> {
  const explicit = explicitVia(via);
  return explicit ? driver.typeText(text, signal, { via: explicit }) : driver.typeText(text, signal);
}

/**
 * Whether a paste routed over Screen Sharing should be typed as KeyEvents (`vnc.pasteViaType`) instead of clipboard
 * Cmd+V. Only while a protected auth prompt is active or via:'vnc' was explicitly requested: secure fields block the
 * clipboard, but ordinary pastes (e.g. in mode "always") keep the atomic, layout-independent clipboard path.
 */
export function pasteTypesOverVnc(config: MacosConfig, via: Transport | undefined, protectedOrExplicit: boolean): boolean {
  return via === "vnc" && config.vnc.pasteViaType && protectedOrExplicit;
}

/** Paste text over the resolved transport; `typeOverVnc` (see pasteTypesOverVnc) selects KeyEvent typing over VNC. */
export function pasteWithTransport(
  driver: MacDriver,
  text: string,
  via: Transport | undefined,
  signal: AbortSignal | undefined,
  typeOverVnc: boolean,
): Promise<unknown> {
  if (via === "vnc" && typeOverVnc) return driver.typeText(text, signal, { via });
  if (via === "vnc") return driver.pasteText(text, signal, { via, typeOverVnc: false });
  const explicit = explicitVia(via);
  return explicit ? driver.pasteText(text, signal, { via: explicit }) : driver.pasteText(text, signal);
}

export async function runFileDialog(
  driver: MacDriver,
  config: MacosConfig,
  targetPath: string,
  submit: boolean,
  signal: AbortSignal | undefined,
  via: Transport | undefined,
  typeOverVnc: boolean,
): Promise<{ path: string; submit: boolean }> {
  const d = config.fileDialogDelaysMs;
  const keyOpts = keyOptsFor(via);
  await driver.pressKeys(["cmd+shift+g"], keyOpts, signal);
  if (d.open > 0) await sleep(d.open, signal);
  await pasteWithTransport(driver, targetPath, via, signal, typeOverVnc);
  if (d.afterPaste > 0) await sleep(d.afterPaste, signal);
  await driver.pressKeys(["Return"], keyOpts, signal);
  if (submit) {
    if (d.beforeSubmit > 0) await sleep(d.beforeSubmit, signal);
    await driver.pressKeys(["Return"], keyOpts, signal);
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
  opts: Omit<CaptureOptions, "output"> & {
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
      ...(opts.observedFrontmost !== undefined ? { observedFrontmost: opts.observedFrontmost } : {}),
      ...viaOpt(opts.via),
    }, signal);
  } catch (err) {
    if (signal?.aborted) throw err;
    if (isCapturePublicationError(err)) throw err;
    const effMode = effectiveCaptureMode(opts, config);
    if (effMode === "frontmost" && !opts.app && opts.windowId === undefined && opts.pid === undefined) {
      captured = await driver.captureFrame({ mode: "screen", output, ...viaOpt(opts.via) }, signal);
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
