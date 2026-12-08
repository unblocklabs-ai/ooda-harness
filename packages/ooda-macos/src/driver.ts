import { spawn } from "node:child_process";
import { mkdtemp, open, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import type { MacosConfig, ScreenshotFormat } from "./config.ts";
import { captureBytes, type WorkspaceOutput } from "./capture-output.ts";
import { sleep, startDeadline } from "./deadline.ts";
import type { FrontmostInfo } from "./desktop.ts";
import { PeekabooError } from "./errors.ts";
import { VncClient, type VncDisplayInfo, type VncProcessedImage } from "./vnc.ts";

export { PeekabooError };

export interface LogicalBounds {
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface CaptureFrame {
  frameId: string;
  mode: "frontmost" | "window" | "screen" | "region";
  app?: string;
  bundleId?: string;
  pid?: number;
  windowId?: number;
  windowTitle?: string;
  screenIndex?: number;
  scaleFactor?: number;
  logicalBounds: LogicalBounds;
  imageWidth: number;
  imageHeight: number;
  capturedAt: number;
  composited?: boolean;
  /** Which transport produced the pixels. Absent on frames from older/mock drivers (treated as "peekaboo"). */
  source?: "peekaboo" | "vnc";
}

/** Capture/input transport selector. "auto" lets config + protected-auth detection decide. */
export type Transport = "auto" | "peekaboo" | "vnc";

export interface CapturedScreen {
  frame: CaptureFrame;
  bytes: Buffer;
  mimeType: "image/jpeg" | "image/png";
}

export interface UiElement {
  id?: string;
  identifier?: string;
  role: string;
  label?: string;
  value?: string;
  enabled?: boolean;
  focused?: boolean;
}

export interface UiReadout {
  app?: string;
  bundleId?: string;
  windowId?: number;
  windowTitle?: string;
  focusedElement?: UiElement;
  elements: UiElement[];
  totalElements: number;
}

export interface DisplayInfo {
  index: number;
  name?: string;
  isPrimary: boolean;
  scaleFactor?: number;
  bounds: LogicalBounds;
}

export interface CaptureOptions {
  mode?: "frontmost" | "window" | "screen" | "region";
  app?: string;
  pid?: number;
  windowId?: number;
  screenIndex?: number;
  region?: LogicalBounds;
  output?: WorkspaceOutput;
  via?: Transport;
  /** A probe made by the caller for this capture only (null means no active app was observed). */
  observedFrontmost?: FrontmostInfo | null;
}

export interface ClickOptions {
  x: number;
  y: number;
  button?: "left" | "right" | "middle";
  count?: 1 | 2 | 3;
  modifiers?: string[];
  via?: Transport;
}

export interface DragOptions {
  fromX: number;
  fromY: number;
  toX: number;
  toY: number;
  durationMs?: number;
  modifiers?: string[];
  via?: Transport;
}

export interface ScrollOptions {
  direction: "up" | "down" | "left" | "right";
  amount?: number;
  x?: number;
  y?: number;
  via?: Transport;
}

export interface KeyOptions {
  delayMs?: number;
  holdMs?: number;
  via?: Transport;
}

export interface AppQuitOptions {
  app?: string;
  pid?: number;
  expectedProcessStartIdentity?: string;
  force?: boolean;
}

export interface MacDriver {
  captureFrame(opts: CaptureOptions, signal?: AbortSignal): Promise<CapturedScreen>;
  clickGlobal(opts: ClickOptions, signal?: AbortSignal): Promise<unknown>;
  dragGlobal(opts: DragOptions, signal?: AbortSignal): Promise<unknown>;
  scrollGlobal(opts: ScrollOptions, signal?: AbortSignal): Promise<unknown>;
  pressKeys(keys: string[], opts?: KeyOptions, signal?: AbortSignal): Promise<unknown>;
  typeText(text: string, signal?: AbortSignal, opts?: { via?: Transport }): Promise<unknown>;
  /**
   * Paste text. Over Screen Sharing, `typeOverVnc` (default: explicit via:'vnc' && vnc.pasteViaType) types it as
   * KeyEvents instead of clipboard Cmd+V; pass `typeOverVnc: false` to force the clipboard path over VNC.
   */
  pasteText(text: string, signal?: AbortSignal, opts?: { via?: Transport; typeOverVnc?: boolean }): Promise<unknown>;
  appFocus(app: string, signal?: AbortSignal): Promise<unknown>;
  appLaunch(opts: { app: string; openPaths?: string[]; newInstance?: boolean }, signal?: AbortSignal): Promise<unknown>;
  appQuit(opts: AppQuitOptions, signal?: AbortSignal): Promise<unknown>;
  listApps(signal?: AbortSignal): Promise<unknown>;
  listWindows(target: { app?: string; pid?: number }, signal?: AbortSignal): Promise<unknown>;
  listDialog(signal?: AbortSignal): Promise<unknown>;
  listScreens?(signal?: AbortSignal): Promise<DisplayInfo[]>;
  readUi(opts: { app?: string; pid?: number; windowId?: number }, signal?: AbortSignal): Promise<UiReadout>;
  /** Release transport resources (e.g. the Screen Sharing session). Optional for mock drivers. */
  dispose?(): Promise<void> | void;
}

export function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value && typeof value === "object" && !Array.isArray(value) ? (value as Record<string, unknown>) : undefined;
}

export function str(value: unknown): string | undefined {
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

export function num(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

export function bool(value: unknown): boolean | undefined {
  return typeof value === "boolean" ? value : undefined;
}

export function windowOnScreen(window: Record<string, unknown>): boolean | undefined {
  if (window.is_on_screen === false || window.isOnScreen === false || window.isMinimized === true || window.is_minimized === true) {
    return false;
  }
  return bool(window.is_on_screen) ?? bool(window.isOnScreen);
}

/** Format CLI option cleanly, using `--flag=value` when value starts with `-` so Peekaboo doesn't misparse it as a flag. */
export function flagOpt(flag: string, value: string | number): string[] {
  const s = String(value);
  return s.startsWith("-") ? [`${flag}=${s}`] : [flag, s];
}

/** Cancel a subprocess without letting it outlive the desktop lease. */
function runSubprocess(file: string, args: string[], config: MacosConfig, {
  signal, input, label = file, maxOutputBytes = config.maxBufferBytes,
}: { signal?: AbortSignal; input?: string; label?: string; maxOutputBytes?: number } = {}) {
  return new Promise<{ stdout: string; stderr: string; exitCode: number | null; termSignal: NodeJS.Signals | null }>((resolve, reject) => {
    signal?.throwIfAborted();
    const child = spawn(file, args);
    const stdout: Buffer[] = [];
    const stderr: Buffer[] = [];
    let bytes = 0;
    let failure: { error: unknown } | undefined;
    let cancelKill = () => {};
    let cancelDrain = () => {};

    const kill = (how: NodeJS.Signals) => {
      if (child.exitCode === null && child.signalCode === null) child.kill(how);
    };
    const terminate = (error: unknown) => {
      if (failure) return;
      failure = { error };
      if (config.killGraceMs === 0) kill("SIGKILL");
      else {
        kill("SIGTERM");
        cancelKill = startDeadline(config.killGraceMs, () => kill("SIGKILL"));
      }
      cancelDrain = startDeadline(config.drainTimeoutMs, () => {
        // If the drain deadline wins, escalate now. Destroying inherited pipes
        // doesn't establish process exit; only `close` can release the caller.
        kill("SIGKILL");
        child.stdout.destroy();
        child.stderr.destroy();
        child.stdin.destroy();
      });
    };
    const onAbort = () => terminate(signal?.reason ?? new Error("Aborted"));
    const collect = (chunks: Buffer[]) => (chunk: Buffer) => {
      if (failure) return;
      bytes += chunk.length;
      if (maxOutputBytes > 0 && bytes > maxOutputBytes) {
        terminate(new PeekabooError(`${label} exceeded the ${maxOutputBytes}-byte output limit`, { code: "OUTPUT_LIMIT" }));
      } else chunks.push(chunk);
    };

    child.stdout.on("data", collect(stdout));
    child.stderr.on("data", collect(stderr));
    child.on("error", (err) => {
      failure ??= { error: new PeekabooError(`Failed to run ${label}: ${err.message}`, { code: "SPAWN_ERROR" }) };
    });
    child.once("close", (exitCode, termSignal) => {
      cancelKill();
      cancelDrain();
      cancelDeadline();
      signal?.removeEventListener("abort", onAbort);
      if (failure) reject(failure.error);
      else resolve({ stdout: Buffer.concat(stdout).toString("utf8"), stderr: Buffer.concat(stderr).toString("utf8"), exitCode, termSignal });
    });
    signal?.addEventListener("abort", onAbort, { once: true });
    const cancelDeadline = startDeadline(config.commandTimeoutMs, () => {
      terminate(new PeekabooError(`${label} timed out after ${config.commandTimeoutMs}ms`, { code: "TIMEOUT" }));
    });
    child.stdin.on("error", terminate).end(input, "utf8");
  });
}

export async function auxiliaryOutput(file: string, args: string[], config: MacosConfig, signal?: AbortSignal, input?: string) {
  const { stdout, stderr, exitCode, termSignal } = await runSubprocess(file, args, config, { signal, input });
  if (exitCode !== 0) throw new Error(`${file} failed: ${stderr.trim() || exitCode || termSignal}`);
  return stdout;
}

/** Pure-JS PNG & JPEG header parser: returns exact pixel width & height from the image bytes sent to the model. */
export function imageDimensions(bytes: Buffer): { width: number; height: number } | undefined {
  if (bytes.length >= 24 && bytes[0] === 0x89 && bytes[1] === 0x50 && bytes[2] === 0x4e && bytes[3] === 0x47) {
    return { width: bytes.readUInt32BE(16), height: bytes.readUInt32BE(20) };
  }
  if (bytes.length >= 4 && bytes[0] === 0xff && bytes[1] === 0xd8) {
    let offset = 2;
    while (offset + 4 <= bytes.length) {
      while (offset < bytes.length && bytes[offset] !== 0xff) offset += 1;
      while (offset < bytes.length && bytes[offset] === 0xff) offset += 1;
      if (offset >= bytes.length) break;
      const marker = bytes[offset++];
      if (marker === 0xd8 || marker === 0xd9 || marker === 0x01 || (marker >= 0xd0 && marker <= 0xd7)) continue;
      if (offset + 2 > bytes.length) break;
      const segLen = bytes.readUInt16BE(offset);
      if (segLen < 2 || offset + segLen > bytes.length) break;
      if (marker >= 0xc0 && marker <= 0xcf && marker !== 0xc4 && marker !== 0xc8 && marker !== 0xcc) {
        if (segLen >= 7) {
          return { height: bytes.readUInt16BE(offset + 3), width: bytes.readUInt16BE(offset + 5) };
        }
      }
      offset += segLen;
    }
  }
  return undefined;
}

/** Read only the leading header chunk to inspect PNG/JPEG dimensions before resizing. */
async function readImageHeaderDims(filePath: string, signal?: AbortSignal): Promise<{ width: number; height: number } | undefined> {
  signal?.throwIfAborted();
  const fd = await open(filePath, "r");
  try {
    const buf = Buffer.allocUnsafe(65_536);
    const { bytesRead } = await fd.read(buf, 0, buf.length, 0);
    return imageDimensions(buf.subarray(0, bytesRead));
  } finally {
    await fd.close();
  }
}

export function parseLogicalBounds(raw: unknown): LogicalBounds | undefined {
  if (Array.isArray(raw) && raw.length === 2 && Array.isArray(raw[0]) && Array.isArray(raw[1])) {
    const x = num(raw[0][0]);
    const y = num(raw[0][1]);
    const width = num(raw[1][0]);
    const height = num(raw[1][1]);
    if (x !== undefined && y !== undefined && width !== undefined && height !== undefined && width > 0 && height > 0) {
      return { x, y, width, height };
    }
  }
  const rec = asRecord(raw);
  if (rec) {
    const x = num(rec.x);
    const y = num(rec.y);
    const width = num(rec.width);
    const height = num(rec.height);
    if (x !== undefined && y !== undefined && width !== undefined && height !== undefined && width > 0 && height > 0) {
      return { x, y, width, height };
    }
  }
  return undefined;
}

async function compositedCapture(
  bounds: LogicalBounds,
  format: ScreenshotFormat,
  filePath: string,
  config: MacosConfig,
  signal?: AbortSignal,
): Promise<void> {
  const rect = `${Math.round(bounds.x)},${Math.round(bounds.y)},${Math.round(bounds.width)},${Math.round(bounds.height)}`;
  await auxiliaryOutput("/usr/sbin/screencapture", ["-x", "-t", format, "-R", rect, filePath], config, signal);
}

async function downscaleWithSips(filePath: string, maxDim: number, config: MacosConfig, signal?: AbortSignal): Promise<void> {
  await auxiliaryOutput("/usr/bin/sips", ["-Z", String(maxDim), filePath], config, signal);
}

function needsDownscale(dims: { width: number; height: number }, maxDim: number): boolean {
  return maxDim > 0 && Math.max(dims.width, dims.height) > maxDim;
}

/** Convert/downscale an in-memory PNG with `sips` (macOS only). Returns the input on failure. */
async function convertPngWithSips(
  png: Buffer,
  dims: { width: number; height: number },
  config: MacosConfig,
  signal?: AbortSignal,
): Promise<VncProcessedImage> {
  const toJpeg = config.screenshotFormat === "jpg";
  const resize = needsDownscale(dims, config.screenshotMaxDim);
  const unchanged: VncProcessedImage = { bytes: png, mimeType: "image/png", ...dims };
  let dir: string | undefined;
  try {
    dir = await mkdtemp(path.join(os.tmpdir(), "ooda-macos-vnc-"));
    const src = path.join(dir, "vnc.png");
    const out = path.join(dir, toJpeg ? "out.jpg" : "out.png");
    await writeFile(src, png, { mode: 0o600 });
    const args = [...(toJpeg ? ["-s", "format", "jpeg"] : []), ...(resize ? ["-Z", String(config.screenshotMaxDim)] : []), src, "--out", out];
    await auxiliaryOutput("/usr/bin/sips", args, config, signal);
    const bytes = await readFile(out);
    const finalDims = imageDimensions(bytes);
    if (!finalDims) return unchanged;
    return { bytes, mimeType: toJpeg ? "image/jpeg" : "image/png", ...finalDims };
  } catch (err) {
    if (signal?.aborted) throw err;
    return unchanged; // Best effort: a lossless PNG is always a valid fallback.
  } finally {
    if (dir) await rm(dir, { recursive: true, force: true }).catch(() => undefined);
  }
}

function readClipboardText(config: MacosConfig, signal?: AbortSignal): Promise<string | undefined> {
  return auxiliaryOutput("/usr/bin/pbpaste", [], config, signal).catch(() => undefined);
}

async function writeClipboardText(text: string, config: MacosConfig, signal?: AbortSignal): Promise<void> {
  try { await auxiliaryOutput("/usr/bin/pbcopy", [], config, signal, text); }
  catch (err) {
    signal?.throwIfAborted();
    throw new PeekabooError(`pbcopy failed: ${err instanceof Error ? err.message : String(err)}`, { code: "CLIPBOARD_ERROR" });
  }
}

function isAbortLike(err: unknown, signal?: AbortSignal): boolean {
  if (signal?.aborted) return true;
  if (err && typeof err === "object" && "name" in err && (err as { name?: unknown }).name === "AbortError") return true;
  return false;
}

function cloneFrame(frame: CaptureFrame): CaptureFrame {
  return { ...frame, logicalBounds: { ...frame.logicalBounds } };
}

export class FrameStore {
  private readonly frames: CaptureFrame[] = [];
  private seq = 0;
  private readonly maxFrames: number;

  constructor(maxFrames = 32) {
    this.maxFrames = maxFrames;
  }

  record(frame: Omit<CaptureFrame, "frameId">): CaptureFrame {
    const stored: CaptureFrame = cloneFrame({ ...frame, frameId: `f${++this.seq}` });
    this.frames.push(stored);
    if (this.maxFrames > 0 && this.frames.length > this.maxFrames) {
      this.frames.splice(0, this.frames.length - this.maxFrames);
    }
    return cloneFrame(stored);
  }

  latest(): CaptureFrame | undefined {
    const f = this.frames.at(-1);
    return f ? cloneFrame(f) : undefined;
  }

  get(frameId?: string): CaptureFrame | undefined {
    if (!frameId) return this.latest();
    const f = this.frames.find((entry) => entry.frameId === frameId);
    return f ? cloneFrame(f) : undefined;
  }

  /** Convert screenshot-pixel coordinates (x, y) into exact screen-global logical points clamped inside frame bounds. */
  resolvePoint(x: number, y: number, frameId?: string): { frame: CaptureFrame; globalX: number; globalY: number } {
    const frame = this.get(frameId);
    if (!frame) {
      throw new Error(
        frameId
          ? `Unknown frameId "${frameId}". Capture a fresh screenshot first.`
          : "No screenshot frame captured yet for this session. Capture a screenshot before clicking coordinates.",
      );
    }
    if (!Number.isFinite(x) || !Number.isFinite(y)) {
      throw new Error("Coordinates x and y must be finite numbers");
    }
    if (x < 0 || y < 0 || x > frame.imageWidth || y > frame.imageHeight) {
      throw new Error(
        `Coordinates (${x}, ${y}) are outside frame ${frame.frameId} (${frame.imageWidth}x${frame.imageHeight} px)`,
      );
    }
    const rawX = Math.round(frame.logicalBounds.x + (x / frame.imageWidth) * frame.logicalBounds.width);
    const rawY = Math.round(frame.logicalBounds.y + (y / frame.imageHeight) * frame.logicalBounds.height);
    const maxX = Math.round(frame.logicalBounds.x + frame.logicalBounds.width - 1);
    const maxY = Math.round(frame.logicalBounds.y + frame.logicalBounds.height - 1);
    const globalX = Math.min(Math.max(rawX, Math.round(frame.logicalBounds.x)), maxX);
    const globalY = Math.min(Math.max(rawY, Math.round(frame.logicalBounds.y)), maxY);
    return { frame, globalX, globalY };
  }
}

/** Per-session FrameStore registry so concurrent sessions never overwrite each other's latest frame. */
export class SessionFrameRegistry {
  private readonly stores = new Map<string, FrameStore>();
  private readonly maxFrames: number;

  constructor(maxFrames: number) {
    this.maxFrames = maxFrames;
  }

  forSession(sessionId: string): FrameStore {
    let store = this.stores.get(sessionId);
    if (!store) {
      store = new FrameStore(this.maxFrames);
      this.stores.set(sessionId, store);
    }
    return store;
  }

  clearSession(sessionId: string): void {
    this.stores.delete(sessionId);
  }

  clearAll(): void {
    this.stores.clear();
  }
}

export function parseUiReadout(raw: unknown): UiReadout {
  const data = asRecord(raw) ?? {};
  const rawList = Array.isArray(data.ui_elements)
    ? data.ui_elements
    : Array.isArray(data.elements)
      ? data.elements
      : [];

  const elements: UiElement[] = [];
  let focusedElement: UiElement | undefined;

  for (const item of rawList) {
    const el = asRecord(item);
    if (!el) continue;
    const role = str(el.role) ?? "AXUnknown";
    const label = str(el.label) ?? str(el.title) ?? str(el.description);
    const value = typeof el.value === "string" ? el.value : num(el.value) !== undefined ? String(el.value) : undefined;
    const focused = bool(el.is_focused ?? el.focused);
    const parsed: UiElement = {
      ...(str(el.id) ? { id: str(el.id) } : {}),
      ...(str(el.identifier) ? { identifier: str(el.identifier) } : {}),
      role,
      ...(label ? { label } : {}),
      ...(value !== undefined ? { value } : {}),
      ...(bool(el.is_enabled ?? el.enabled) !== undefined ? { enabled: bool(el.is_enabled ?? el.enabled) } : {}),
      ...(focused !== undefined ? { focused } : {}),
    };
    if (parsed.focused && !focusedElement) focusedElement = parsed;
    elements.push(parsed);
  }

  return {
    ...(str(data.application_name ?? data.app) ? { app: str(data.application_name ?? data.app) } : {}),
    ...(str(data.bundle_id ?? data.bundleId) ? { bundleId: str(data.bundle_id ?? data.bundleId) } : {}),
    ...(num(data.window_id ?? data.windowId) !== undefined ? { windowId: num(data.window_id ?? data.windowId) } : {}),
    ...(str(data.window_title ?? data.windowTitle) ? { windowTitle: str(data.window_title ?? data.windowTitle) } : {}),
    ...(focusedElement ? { focusedElement } : {}),
    elements,
    totalElements: elements.length,
  };
}

/** Bounding box (global logical points) of every display, with the largest known backing scale factor. */
export function unionDisplayBounds(displays: DisplayInfo[]): VncDisplayInfo | undefined {
  const valid = displays.filter((d) => [d.bounds.x, d.bounds.y, d.bounds.width, d.bounds.height].every(Number.isFinite)
    && d.bounds.width > 0 && d.bounds.height > 0);
  if (!valid.length) return undefined;
  const x0 = Math.min(...valid.map((d) => d.bounds.x));
  const y0 = Math.min(...valid.map((d) => d.bounds.y));
  const x1 = Math.max(...valid.map((d) => d.bounds.x + d.bounds.width));
  const y1 = Math.max(...valid.map((d) => d.bounds.y + d.bounds.height));
  const scales = valid.map((d) => d.scaleFactor).filter((f): f is number => f !== undefined && Number.isFinite(f) && f > 0);
  return {
    bounds: { x: x0, y: y0, width: x1 - x0, height: y1 - y0 },
    ...(scales.length ? { scaleFactor: Math.max(...scales) } : {}),
  };
}

export class PeekabooDriver implements MacDriver {
  private readonly config: MacosConfig;
  private resolvedNoRemote?: boolean;
  private resolvingRemote?: Promise<boolean>;
  private appSwitchSupportsForeground = true;
  private vncClient?: VncClient;

  constructor(config: MacosConfig) {
    this.config = config;
    this.vncClient = this.createVncClient();
  }

  /** Opt-in authenticated localhost Screen Sharing transport (only when vnc.enabled && vnc.mode !== "off"). */
  get vnc(): VncClient | undefined {
    return this.vncClient;
  }

  private createVncClient(): VncClient | undefined {
    if (!this.config.vnc.enabled || this.config.vnc.mode === "off") return undefined;
    return new VncClient(this.config.vnc, {
      resolveDisplay: (signal) => this.sharedDisplayBounds(signal),
      shouldTranscode: (dims) => process.platform === "darwin"
        && (this.config.screenshotFormat === "jpg" || needsDownscale(dims, this.config.screenshotMaxDim)),
      processImage: (png, dims, signal) => convertPngWithSips(png, dims, this.config, signal),
    });
  }

  /**
   * Close the Screen Sharing session, if any. The disposed client rejects anything still queued on it (no reconnect
   * after disposal); a fresh client takes its place so the transport works again if the service restarts.
   * Safe to call repeatedly.
   */
  async dispose(): Promise<void> {
    const old = this.vncClient;
    if (!old) return;
    this.vncClient = this.createVncClient();
    await old.dispose();
  }

  /** Decide whether an operation goes over Screen Sharing. Throws when VNC is explicitly requested but disabled. */
  private routeVnc(via?: Transport): VncClient | undefined {
    if (via === "vnc") {
      if (!this.vnc) {
        throw new PeekabooError("Screen Sharing (vnc) transport is not enabled; set vnc.enabled in the ooda-macos config", {
          code: "VNC_DISABLED",
          retrySafe: false,
          mutationDispatched: false,
        });
      }
      return this.vnc;
    }
    if (via === "peekaboo" || !this.vnc) return undefined;
    return this.config.vnc.mode === "always" ? this.vnc : undefined;
  }

  /** In "fallback" mode, offscreen/unshareable windows and failed Peekaboo captures fall back to Screen Sharing. */
  private vncFallback(via?: Transport): VncClient | undefined {
    return this.vnc && via !== "peekaboo" && this.config.vnc.mode === "fallback" ? this.vnc : undefined;
  }

  /**
   * Logical bounds of the Screen Sharing framebuffer: Apple Screen Sharing shares the union of ALL attached displays
   * (global coordinates, possibly negative origins), not just the primary one.
   */
  private async sharedDisplayBounds(signal: AbortSignal): Promise<VncDisplayInfo | undefined> {
    return unionDisplayBounds(await this.listScreens(signal));
  }

  private async captureViaVnc(vnc: VncClient, opts: CaptureOptions, signal?: AbortSignal): Promise<CapturedScreen> {
    const region = opts.region && opts.region.width > 0 && opts.region.height > 0 ? opts.region : undefined;
    if (!opts.output) return vnc.captureScreen({ region }, signal);
    const { observation } = await captureBytes(
      async (filePath) => {
        const shot = await vnc.captureScreen({ region }, signal);
        await writeFile(filePath, shot.bytes, { mode: 0o600 });
        return shot;
      },
      signal ?? new AbortController().signal,
      opts.output,
      ".png",
    );
    return observation;
  }

  /** Probe local TCC grants once without tying the shared cache to any single caller's abort signal. */
  private async useNoRemote(signal?: AbortSignal): Promise<boolean> {
    if (this.config.remoteMode === "local") return true;
    if (this.config.remoteMode === "bridge") return false;
    if (this.resolvedNoRemote !== undefined) return this.resolvedNoRemote;
    signal?.throwIfAborted();

    this.resolvingRemote ??= this.execRaw(["permissions", "--no-remote", "--json"])
      .then((data) => {
        const rec = asRecord(data);
        const perms = Array.isArray(rec?.permissions) ? rec.permissions : [];
        if (!perms.length) return false;
        const valid = perms.every((p) => {
          const item = asRecord(p);
          return Boolean(item && typeof item.isGranted === "boolean");
        });
        if (!valid) return false;
        const requiredOk = perms.every((p) => {
          const item = asRecord(p)!;
          return item.isRequired !== true || item.isGranted === true;
        });
        // Only cache a definitive permissions response (never poison on transient/aborted errors).
        this.resolvedNoRemote = requiredOk;
        return requiredOk;
      })
      .catch(() => false)
      .finally(() => {
        this.resolvingRemote = undefined;
      });

    const result = await this.resolvingRemote;
    signal?.throwIfAborted();
    return result;
  }

  private async execRaw(args: string[], signal?: AbortSignal): Promise<unknown> {
    const label = `peekaboo ${args[0] ?? ""}`;
    const { stdout, stderr, exitCode, termSignal } = await runSubprocess(this.config.peekabooPath, args, this.config, {
      signal, label, maxOutputBytes: this.config.maxOutputBytes,
    });
    let parsed: Record<string, unknown> | undefined;
    try { parsed = asRecord(JSON.parse(stdout)); } catch { /* Fall back to plain-text errors. */ }
    if (exitCode === 0 && parsed?.success === true) return parsed.data;

    const errObj = asRecord(parsed?.error);
    const outcome = asRecord(parsed?.outcome);
    const message = str(errObj?.message)
      ?? (stderr.trim() || stdout.trim() || `${label} exited with code ${exitCode ?? termSignal ?? "unknown"}`);
    throw new PeekabooError(message, {
      code: str(errObj?.code),
      exitCode,
      retrySafe: bool(errObj?.retry_safe ?? outcome?.retry_safe),
      mutationDispatched: bool(errObj?.mutation_dispatched ?? outcome?.mutation_dispatched),
    });
  }

  private async run(args: string[], signal?: AbortSignal, positional: string[] = []): Promise<unknown> {
    const noRemote = await this.useNoRemote(signal);
    const fullArgs = noRemote ? [...args, "--no-remote", "--json"] : [...args, "--json"];
    if (positional.length) fullArgs.push("--", ...positional);
    return this.execRaw(fullArgs, signal);
  }

  private async resolveCompositedTarget(
    opts: CaptureOptions,
    mode: "frontmost" | "window" | "screen" | "region",
    signal?: AbortSignal,
  ): Promise<{
    logicalBounds: LogicalBounds;
    app?: string;
    bundleId?: string;
    pid?: number;
    windowId?: number;
    windowTitle?: string;
    screenIndex?: number;
    scaleFactor?: number;
  } | "screen" | undefined> {
    if (mode === "region") {
      return opts.region && opts.region.width > 0 && opts.region.height > 0
        ? { logicalBounds: opts.region }
        : undefined;
    }
    if (mode === "screen") {
      const displays = await this.listScreens(signal).catch(() => []);
      if (!displays.length) return undefined;
      if (opts.screenIndex !== undefined) {
        const targetScreen = displays.find((s) => s.index === opts.screenIndex);
        if (!targetScreen) {
          throw new PeekabooError(
            `Display index ${opts.screenIndex} not found (available: ${displays.map((d) => d.index).join(", ")})`,
            { code: "INVALID_SCREEN" },
          );
        }
        return {
          logicalBounds: targetScreen.bounds,
          screenIndex: targetScreen.index,
          scaleFactor: targetScreen.scaleFactor,
        };
      }
      const primary = displays.find((s) => s.isPrimary) ?? displays[0];
      return { logicalBounds: primary.bounds, screenIndex: primary.index, scaleFactor: primary.scaleFactor };
    }

    let app = opts.app;
    let bundleId: string | undefined;
    let pid = opts.pid;

    if (!app && pid === undefined) {
      if (opts.observedFrontmost !== undefined) {
        app = opts.observedFrontmost?.app;
        bundleId = opts.observedFrontmost?.bundleId;
        pid = opts.observedFrontmost?.pid;
      } else {
        const rawApps = await this.listApps(signal);
        const list = asRecord(rawApps)?.apps;
        const active = Array.isArray(list) && list.map(asRecord).find((a) => bool(a?.is_active ?? a?.isActive) === true);
        if (!active) return undefined;
        app = str(active.name);
        bundleId = str(active.bundle_id ?? active.bundleId);
        pid = num(active.pid);
      }
    }

    if (!app && pid === undefined) return undefined;
    const rawWin = await this.listWindows(pid !== undefined ? { pid } : { app }, signal).catch(() => undefined);
    const winList = asRecord(rawWin)?.windows;
    if (!Array.isArray(winList)) return undefined;
    const parsedWins = winList.map(asRecord).filter((w) => w !== undefined);
    const eligible = parsedWins.filter((w) =>
      windowOnScreen(w) !== false && (num(w.layer) ?? 0) === 0 && parseLogicalBounds(w.bounds));

    let chosen: Record<string, unknown> | undefined;
    if (opts.windowId !== undefined) {
      const exact = parsedWins.find((w) => num(w.window_id ?? w.windowId) === opts.windowId);
      if (!exact) {
        // With no owner selector, discovery only searched the frontmost app. Let Peekaboo resolve the ID.
        return (opts.app || opts.pid !== undefined) && !eligible.length ? "screen" : undefined;
      }
      chosen = eligible.includes(exact) ? exact : undefined;
    } else {
      chosen = eligible.find((w) => w.is_key === true)
        ?? eligible.find((w) => w.is_frontmost === true)
        ?? eligible.find((w) => windowOnScreen(w) === true && w.subrole === "AXStandardWindow")
        ?? eligible.find((w) => windowOnScreen(w) === true)
        ?? eligible[0];
    }

    const bounds = chosen ? parseLogicalBounds(chosen.bounds) : undefined;
    // WindowServer may have drawn a floating dialog even if no eligible backing window exists.
    if (!bounds) return "screen";

    const owner = asRecord(asRecord(rawWin)?.target_application_info);
    return {
      logicalBounds: bounds,
      app: str(owner?.app_name ?? owner?.name) ?? app,
      bundleId: str(owner?.bundle_id ?? owner?.bundleId) ?? bundleId,
      pid: num(chosen?.pid ?? chosen?.owner_pid) ?? num(owner?.pid) ?? pid,
      windowId: num(chosen?.window_id ?? chosen?.windowId),
      windowTitle: str(chosen?.window_title ?? chosen?.title),
    };
  }

  async captureFrame(opts: CaptureOptions, signal?: AbortSignal): Promise<CapturedScreen> {
    const direct = this.routeVnc(opts.via);
    if (direct) return this.captureViaVnc(direct, opts, signal);
    const fallback = this.vncFallback(opts.via);
    let captured: CapturedScreen | "vnc";
    try {
      captured = await this.captureWithPeekaboo(opts, signal, Boolean(fallback));
    } catch (err) {
      if (!fallback || isAbortLike(err, signal)) throw err;
      if (err instanceof Error && /workspace-relative|Could not publish macOS capture/i.test(err.message)) throw err;
      if (err instanceof PeekabooError && err.code === "INVALID_SCREEN") throw err;
      captured = "vnc";
    }
    if (captured !== "vnc") return captured;
    // Offscreen/unshareable target or failed Peekaboo capture: Screen Sharing sees the true composited display.
    return this.captureViaVnc(fallback!, opts, signal);
  }

  /** Returns "vnc" when the target window is offscreen/unshareable and a Screen Sharing hand-off is allowed. */
  private async captureWithPeekaboo(opts: CaptureOptions, signal?: AbortSignal, vncHandoff = false): Promise<CapturedScreen | "vnc"> {
    const format: ScreenshotFormat = this.config.screenshotFormat;
    const ext = format === "png" ? ".png" : ".jpg";
    const mimeType = format === "png" ? "image/png" : "image/jpeg";
    let mode: "frontmost" | "window" | "screen" | "region" = opts.region
      ? "region"
      : opts.mode ?? (opts.windowId !== undefined || opts.app || opts.pid !== undefined ? "window" : this.config.defaultCaptureMode);

    const local = process.platform === "darwin" && await this.useNoRemote(signal);
    const resolveTarget = (targetMode: CaptureFrame["mode"]) => this.resolveCompositedTarget(opts, targetMode, signal).catch((err) => {
      if (isAbortLike(err, signal)) throw err;
      if (err instanceof PeekabooError && err.code === "INVALID_SCREEN") throw err;
      return undefined;
    });
    const requestedTarget = local || mode === "frontmost" || mode === "window" ? await resolveTarget(mode) : undefined;
    signal?.throwIfAborted();
    const screenFallback = requestedTarget === "screen";
    if (screenFallback) mode = "screen";
    if (screenFallback && vncHandoff) return "vnc";

    // Prefer WindowServer composited capture (`screencapture -R`) when local permissions are available:
    // ~125ms AND preserves modals, Save/Open sheets, dropdowns, and OS alerts floating over the window.
    if (local) {
      const target = screenFallback ? await resolveTarget("screen") : requestedTarget;
      if (target && target !== "screen") {
        try {
          const { bytes } = await captureBytes(
            async (filePath) => {
              await compositedCapture(target.logicalBounds, format, filePath, this.config, signal);
              if (this.config.screenshotMaxDim > 0) {
                const rawDims = await readImageHeaderDims(filePath, signal);
                if (rawDims && Math.max(rawDims.width, rawDims.height) > this.config.screenshotMaxDim) {
                  await downscaleWithSips(filePath, this.config.screenshotMaxDim, this.config, signal);
                }
              }
              return target;
            },
            signal ?? new AbortController().signal,
            opts.output,
            ext,
          );
          const finalDims = imageDimensions(bytes);
          if (finalDims?.width && finalDims?.height) {
            return {
              frame: {
                frameId: "",
                mode,
                ...(target.app ? { app: target.app } : {}),
                ...(target.bundleId ? { bundleId: target.bundleId } : {}),
                ...(target.pid !== undefined ? { pid: target.pid } : {}),
                ...(target.windowId !== undefined ? { windowId: target.windowId } : {}),
                ...(target.windowTitle ? { windowTitle: target.windowTitle } : {}),
                ...(target.screenIndex !== undefined ? { screenIndex: target.screenIndex } : {}),
                ...(target.scaleFactor !== undefined ? { scaleFactor: target.scaleFactor } : {}),
                logicalBounds: target.logicalBounds,
                imageWidth: finalDims.width,
                imageHeight: finalDims.height,
                capturedAt: Date.now(),
                composited: true,
                source: "peekaboo",
              },
              bytes,
              mimeType,
            };
          }
        } catch (err) {
          // Never swallow caller aborts or workspace publish/path rejections.
          if (isAbortLike(err, signal)) throw err;
          if (err instanceof Error && /workspace-relative|Could not publish macOS capture/i.test(err.message)) throw err;
          // Otherwise fall through cleanly to Peekaboo capture (e.g. headless/bridge-only Mac Mini).
        }
      }
    }

    const buildArgs = (filePath: string): string[] => {
      const pbMode = mode === "region" ? "area" : mode;
      const args = ["see", "--no-elements", "--mode", pbMode, "--format", format, ...flagOpt("--path", filePath)];
      if (this.config.captureEngine !== "auto") {
        args.push("--capture-engine", this.config.captureEngine);
      }
      if (mode === "region" && opts.region) {
        args.push(...flagOpt("--region", `${Math.round(opts.region.x)},${Math.round(opts.region.y)},${Math.round(opts.region.width)},${Math.round(opts.region.height)}`));
      } else if (mode === "screen") {
        if (opts.screenIndex !== undefined) args.push(...flagOpt("--screen-index", opts.screenIndex));
      } else if (mode === "window") {
        if (opts.windowId !== undefined) args.push(...flagOpt("--window-id", opts.windowId));
        else if (opts.pid !== undefined) args.push(...flagOpt("--pid", opts.pid));
        else if (opts.app) args.push(...flagOpt("--app", opts.app));
      }
      return args;
    };

    const { observation, bytes } = await captureBytes(
      async (filePath) => {
        const data = await this.run(buildArgs(filePath), signal);
        if (process.platform === "darwin" && this.config.screenshotMaxDim > 0) {
          const rawDims = await readImageHeaderDims(filePath, signal);
          if (rawDims && Math.max(rawDims.width, rawDims.height) > this.config.screenshotMaxDim) {
            await downscaleWithSips(filePath, this.config.screenshotMaxDim, this.config, signal);
          }
        }
        return data;
      },
      signal ?? new AbortController().signal,
      opts.output,
      ext,
    );

    const data = asRecord(observation) ?? {};
    const firstObs = Array.isArray(data.observations) ? asRecord(data.observations[0]) : undefined;
    const firstFile = Array.isArray(data.files) ? asRecord(data.files[0]) : undefined;
    const coords = asRecord(firstObs?.coordinates);
    const state = asRecord(firstObs?.state_snapshot);
    const target = asRecord(firstObs?.target);

    const finalDims = imageDimensions(bytes);
    const rawImgSize = asRecord(coords?.image_size_pixels);
    const imageWidth = finalDims?.width ?? num(rawImgSize?.width) ?? 0;
    const imageHeight = finalDims?.height ?? num(rawImgSize?.height) ?? 0;
    if (!imageWidth || !imageHeight) {
      throw new PeekabooError("Captured screenshot did not have readable image dimensions");
    }

    const logicalBounds = parseLogicalBounds(coords?.logical_bounds)
      ?? parseLogicalBounds(target?.bounds)
      ?? { x: 0, y: 0, width: imageWidth, height: imageHeight };

    const windowId = screenFallback ? undefined : num(firstFile?.window_id ?? target?.window_id ?? data.window_id) ?? opts.windowId;
    // Discovery preceded capture. Use its owner metadata only when the captured window ID agrees.
    const owner = windowId !== undefined && requestedTarget && requestedTarget !== "screen" && requestedTarget.windowId === windowId
      ? requestedTarget : undefined;
    const frontIsTarget = windowId === undefined || num(state?.frontmost_window_id) === windowId;
    const app = owner?.app ?? str(data.application_name) ?? (screenFallback ? undefined : opts.app)
      ?? (frontIsTarget ? str(state?.frontmost_application_name) : undefined);
    const bundleId = owner?.bundleId ?? (frontIsTarget ? str(state?.frontmost_bundle_identifier) : undefined);
    const pid = windowId !== undefined ? num(target?.pid ?? target?.owner_pid) ?? owner?.pid : undefined;
    const windowTitle = screenFallback ? undefined : str(firstFile?.window_title ?? data.window_title);

    const frame: CaptureFrame = {
      frameId: "",
      mode,
      ...(app ? { app } : {}),
      ...(bundleId ? { bundleId } : {}),
      ...(pid !== undefined ? { pid } : {}),
      ...(windowId !== undefined ? { windowId } : {}),
      ...(windowTitle ? { windowTitle } : {}),
      ...(num(coords?.screen_index) !== undefined ? { screenIndex: num(coords?.screen_index) } : {}),
      ...(num(coords?.scale_factor) !== undefined ? { scaleFactor: num(coords?.scale_factor) } : {}),
      logicalBounds,
      imageWidth,
      imageHeight,
      capturedAt: Date.now(),
      composited: mode === "screen" || mode === "region",
      source: "peekaboo",
    };

    return { frame, bytes, mimeType };
  }

  async clickGlobal(opts: ClickOptions, signal?: AbortSignal): Promise<unknown> {
    const vnc = this.routeVnc(opts.via);
    if (vnc) return vnc.click(opts.x, opts.y, { button: opts.button, count: opts.count, modifiers: opts.modifiers }, signal);
    const args = [
      "click",
      ...flagOpt("--at", `${Math.round(opts.x)},${Math.round(opts.y)}`),
      "--global",
      "--foreground",
      "--input-strategy", "synthOnly",
    ];
    if (opts.button === "right") args.push("--right");
    else if (opts.button === "middle") args.push("--middle");
    if (opts.count === 2) args.push("--double");
    else if (opts.count === 3) args.push("--triple");
    if (opts.modifiers?.length) args.push("--modifiers", opts.modifiers.join(","));
    return this.run(args, signal);
  }

  async dragGlobal(opts: DragOptions, signal?: AbortSignal): Promise<unknown> {
    const vnc = this.routeVnc(opts.via);
    if (vnc) return vnc.drag(opts.fromX, opts.fromY, opts.toX, opts.toY, { durationMs: opts.durationMs, modifiers: opts.modifiers }, signal);
    const args = [
      "drag",
      ...flagOpt("--from", `${Math.round(opts.fromX)},${Math.round(opts.fromY)}`),
      ...flagOpt("--to", `${Math.round(opts.toX)},${Math.round(opts.toY)}`),
      "--foreground",
      "--input-strategy", "synthOnly",
    ];
    if (opts.durationMs !== undefined) args.push("--duration", String(Math.round(opts.durationMs)));
    if (opts.modifiers?.length) args.push("--modifiers", opts.modifiers.join(","));
    return this.run(args, signal);
  }

  async scrollGlobal(opts: ScrollOptions, signal?: AbortSignal): Promise<unknown> {
    const vnc = this.routeVnc(opts.via);
    if (vnc) return vnc.scroll(opts.x, opts.y, opts.direction, opts.amount ?? this.config.defaultScrollAmount, signal);
    if (opts.x !== undefined && opts.y !== undefined) {
      await this.run([
        "move",
        ...flagOpt("--at", `${Math.round(opts.x)},${Math.round(opts.y)}`),
        "--global",
        "--foreground",
      ], signal);
    }
    const args = [
      "scroll",
      "--direction", opts.direction,
      "--foreground",
      "--input-strategy", "synthOnly",
    ];
    if (opts.amount !== undefined) args.push("--amount", String(Math.max(1, Math.round(opts.amount))));
    return this.run(args, signal);
  }

  async pressKeys(keys: string[], opts: KeyOptions = {}, signal?: AbortSignal): Promise<unknown> {
    const vnc = this.routeVnc(opts.via);
    if (vnc) return vnc.key(keys, { delayMs: opts.delayMs, holdMs: opts.holdMs }, signal);
    const args = ["press", "--foreground", "--input-strategy", "synthOnly"];
    if (opts.delayMs !== undefined) args.push("--delay", String(Math.round(opts.delayMs)));
    if (opts.holdMs !== undefined) args.push("--hold", String(Math.round(opts.holdMs)));
    for (const k of keys) args.push(...flagOpt("--key", k));
    return this.run(args, signal);
  }

  async typeText(text: string, signal?: AbortSignal, opts: { via?: Transport } = {}): Promise<unknown> {
    const vnc = this.routeVnc(opts.via);
    if (vnc) return vnc.type(text, signal);
    return this.run([
      "type",
      ...flagOpt("--text", text),
      "--foreground",
      "--input-strategy", "synthOnly",
      "--accept-dispatched",
    ], signal);
  }

  async pasteText(text: string, signal?: AbortSignal, opts: { via?: Transport; typeOverVnc?: boolean } = {}): Promise<unknown> {
    signal?.throwIfAborted();
    const vnc = this.routeVnc(opts.via);
    // Typing works in secure/password fields where clipboard paste is blocked, but it is slower and not atomic, so
    // only do it when explicitly routed over Screen Sharing (protected prompt / via:'vnc'), never merely because
    // mode "always" sends all input over VNC.
    const typeOverVnc = opts.typeOverVnc ?? (opts.via === "vnc" && this.config.vnc.pasteViaType);
    if (vnc && typeOverVnc) return vnc.type(text, signal);
    if (process.platform !== "darwin") {
      throw new PeekabooError("Clipboard paste requires macOS", { code: "UNSUPPORTED_PLATFORM", retrySafe: false, mutationDispatched: false });
    }
    const prior = this.config.restoreClipboard ? await readClipboardText(this.config, signal) : undefined;
    await writeClipboardText(text, this.config, signal);
    try {
      const res = await this.pressKeys(["cmd+v"], vnc ? { via: "vnc" } : undefined, signal);
      if (this.config.pasteSettleMs > 0) await sleep(this.config.pasteSettleMs, signal);
      return res;
    } finally {
      // Only restore non-empty plain text so an image/rich clipboard (where pbpaste returns "") is never overwritten with "".
      if (this.config.restoreClipboard && prior !== undefined && prior.length > 0 && !signal?.aborted) {
        const current = await readClipboardText(this.config);
        if (current === text) await writeClipboardText(prior, this.config).catch(() => undefined);
      }
    }
  }

  async appFocus(app: string, signal?: AbortSignal): Promise<unknown> {
    const args = ["app", "switch", ...flagOpt("--to", app)];
    try {
      if (this.appSwitchSupportsForeground) {
        try {
          return await this.run([...args, "--foreground", "--verify"], signal);
        } catch (err) {
          if (isAbortLike(err, signal) || !(err instanceof PeekabooError)
            || !/\bunknown option[:\s]+['"]?--foreground(?=$|[\s'".,])/i.test(err.message)) {
            throw err;
          }
          this.appSwitchSupportsForeground = false;
        }
      }
      return await this.run([...args, "--verify"], signal);
    } catch (err) {
      if (isAbortLike(err, signal)) throw err;
      if (err instanceof PeekabooError && err.code === "TIMEOUT") throw err;
      const msg = err instanceof Error ? err.message.toLowerCase() : "";
      if (msg.includes("not running") || msg.includes("not found") || msg.includes("no running") || msg.includes("could not find")) {
        return this.appLaunch({ app }, signal);
      }
      throw err;
    }
  }

  appLaunch(opts: { app: string; openPaths?: string[]; newInstance?: boolean }, signal?: AbortSignal): Promise<unknown> {
    const args = ["app", "launch", "--foreground", "--wait-for-window"];
    if (opts.newInstance) args.push("--new-instance");
    for (const p of opts.openPaths ?? []) args.push(...flagOpt("--open", p));
    return this.run(args, signal, [opts.app]);
  }

  appQuit(opts: AppQuitOptions, signal?: AbortSignal): Promise<unknown> {
    const args = ["app", "quit"];
    if (opts.pid !== undefined) {
      args.push(...flagOpt("--pid", opts.pid));
      if (opts.expectedProcessStartIdentity) {
        args.push(...flagOpt("--expected-process-start-identity", opts.expectedProcessStartIdentity));
      }
    } else if (opts.app) {
      args.push(...flagOpt("--app", opts.app));
    } else {
      throw new Error("appQuit requires either pid or app");
    }
    if (opts.force) args.push("--force");
    return this.run(args, signal);
  }

  listApps(signal?: AbortSignal): Promise<unknown> {
    return this.run(["app", "list"], signal);
  }

  listWindows(target: { app?: string; pid?: number }, signal?: AbortSignal): Promise<unknown> {
    const args = ["window", "list"];
    if (target.pid !== undefined) args.push(...flagOpt("--pid", target.pid));
    else if (target.app) args.push(...flagOpt("--app", target.app));
    else throw new Error("listWindows requires app or pid");
    return this.run(args, signal);
  }

  listDialog(signal?: AbortSignal): Promise<unknown> {
    return this.run(["dialog", "list"], signal);
  }

  async listScreens(signal?: AbortSignal): Promise<DisplayInfo[]> {
    const raw = await this.run(["screen", "list"], signal);
    const screens = Array.isArray(asRecord(raw)?.screens) ? (asRecord(raw)!.screens as unknown[]) : [];
    const out: DisplayInfo[] = [];
    for (let i = 0; i < screens.length; i += 1) {
      const s = asRecord(screens[i]);
      const bounds = parseLogicalBounds(s?.bounds);
      if (!bounds) continue;
      out.push({
        index: num(s?.index) ?? i,
        ...(str(s?.name) ? { name: str(s?.name) } : {}),
        isPrimary: bool(s?.isPrimary) ?? i === 0,
        ...(num(s?.scaleFactor) !== undefined ? { scaleFactor: num(s?.scaleFactor) } : {}),
        bounds,
      });
    }
    return out;
  }

  async readUi(opts: { app?: string; pid?: number; windowId?: number }, signal?: AbortSignal): Promise<UiReadout> {
    const args = ["see", "--no-screenshot", "--tree"];
    if (opts.windowId !== undefined) args.push("--mode", "window", ...flagOpt("--window-id", opts.windowId));
    else if (opts.pid !== undefined) args.push("--mode", "window", ...flagOpt("--pid", opts.pid));
    else if (opts.app) args.push("--mode", "window", ...flagOpt("--app", opts.app));
    else args.push("--mode", "frontmost");
    const raw = await this.run(args, signal);
    return parseUiReadout(raw);
  }
}
