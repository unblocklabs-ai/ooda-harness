type RemoteMode = "auto" | "local" | "bridge";
type CaptureEngine = "cg" | "sckit" | "auto";
export type ScreenshotFormat = "jpg" | "png";
type ToolMode = "exec" | "tools" | "both";

interface FileDialogDelaysMs {
  open: number;
  afterPaste: number;
  beforeSubmit: number;
  afterSubmit: number;
}

export interface MacosConfig {
  peekabooPath: string;
  remoteMode: RemoteMode;
  captureEngine: CaptureEngine;
  screenshotFormat: ScreenshotFormat;
  /** Which tools to register: 'exec' (macos_desktop + macos_exec), 'tools' (5 structured tools), or 'both'. */
  toolMode: ToolMode;
  /** Default capture mode when omitted: 'frontmost' or 'screen'. */
  defaultCaptureMode: "frontmost" | "screen";
  /** Max pixel width/height sent to the model. 0 = original resolution. Defaults to 1440 (below Pi's 2000px auto-resize). */
  screenshotMaxDim: number;
  /** Delay after mutating actions before taking the post-action screenshot. 0 = immediate. */
  postActionSettleMs: number;
  /** Delay after Cmd+V paste before continuing/restoring clipboard. 0 = immediate. */
  pasteSettleMs: number;
  /** Best-effort text clipboard restore after pasteText (default false to avoid clobbering rich/image clipboards). */
  restoreClipboard: boolean;
  /** Configurable delays for deterministic Cmd+Shift+G Save/Open file dialog sequence (ms; 0 = skip). */
  fileDialogDelaysMs: FileDialogDelaysMs;
  /** Per-command subprocess timeout in ms (Peekaboo, screencapture, sips, pbcopy/pbpaste, ps). 0 = unlimited. */
  commandTimeoutMs: number;
  /** Timeout for a single macos_exec script run in ms. 0 = unlimited. */
  execTimeoutMs: number;
  /** Max time waiting for the internal desktop lease in ms. 0 = wait indefinitely. */
  leaseTimeoutMs: number;
  /** SIGTERM -> SIGKILL grace period in ms for timed-out/aborted subprocesses. 0 = immediate SIGKILL. */
  killGraceMs: number;
  /** After cancellation, force-kill and close output pipes at this deadline. Always wait for child exit. 0 = wait for pipes to drain. */
  drainTimeoutMs: number;
  /** Default timeout for waitFor() in macos_exec (ms). 0 = unlimited. */
  waitForTimeoutMs: number;
  /** Default poll interval for waitFor() in macos_exec (ms). */
  waitForPollMs: number;
  /** Minimum poll interval floor for waitFor() in macos_exec (ms). 0 = no floor. */
  waitForMinPollMs: number;
  /** Default scroll wheel ticks when amount is omitted. */
  defaultScrollAmount: number;
  /** Combined stdout/stderr limit for subprocesses. 0 = unlimited. */
  maxOutputBytes: number;
  /** Optional override for auxiliary subprocesses (pbpaste/ps/screencapture/sips). 0 = unlimited. */
  maxBufferBytes: number;
  /** util.inspect depth in macos_exec logs/returns. 0 = unlimited (null). */
  inspectDepth: number;
  /** util.inspect maxStringLength in macos_exec logs/returns. 0 = unlimited (null). */
  inspectMaxStringLength: number;
  /** util.inspect maxArrayLength in macos_exec logs/returns. 0 = unlimited (null). */
  inspectMaxArrayLength: number;
  /** util.inspect breakLength in macos_exec logs/returns. 0 = Infinity (no soft wrap). */
  inspectBreakLength: number;
  /** Max recent capture frames kept per session for frameId coordinate resolution. 0 = unlimited. */
  maxFrames: number;
  /** Default element cap for macos_read_ui / readUi(). 0 = unlimited. */
  maxUiElements: number;
  /** Max images attached to a single macos_exec result. 0 = unlimited. */
  maxExecImages: number;
  allowedApps: string[];
  deniedApps: string[];
  protectedAuthApps: string[];
}

const DEFAULT_PROTECTED_AUTH_APPS = [
  "SecurityAgent",
  "com.apple.SecurityAgent",
  "CoreServicesUIAgent",
  "com.apple.CoreServicesUIAgent",
  "AuthorizationHost",
  "com.apple.AuthorizationHost",
  "com.apple.LocalAuthentication.UI",
  "UniversalAccessAuthWarn",
  "com.apple.UniversalAccessAuthWarn",
];

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value && typeof value === "object" && !Array.isArray(value) ? (value as Record<string, unknown>) : undefined;
}

/** Parse a non-negative integer clamped to MAX_SAFE_INTEGER. Positive fractions < 1 are rejected instead of truncating to 0 (unlimited). */
function nonNegInt(value: unknown, fallback: number): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) return fallback;
  if (value > 0 && value < 1) return fallback;
  return Math.min(Math.trunc(value), Number.MAX_SAFE_INTEGER);
}

function posInt(value: unknown, fallback: number): number {
  const n = nonNegInt(value, fallback);
  return n > 0 ? n : fallback;
}

function strList(value: unknown, fallback: string[] = []): string[] {
  if (!Array.isArray(value)) return [...fallback];
  return value.filter((item): item is string => typeof item === "string" && item.trim().length > 0).map((s) => s.trim());
}

export function resolveMacosConfig(raw: unknown): MacosConfig {
  const cfg = asRecord(raw) ?? {};
  const peekabooPath = typeof cfg.peekabooPath === "string" && cfg.peekabooPath.trim() ? cfg.peekabooPath.trim() : "peekaboo";
  const remoteMode: RemoteMode = cfg.remoteMode === "local" || cfg.remoteMode === "bridge" || cfg.remoteMode === "auto"
    ? cfg.remoteMode
    : "auto";
  const captureEngine: CaptureEngine = cfg.captureEngine === "cg" || cfg.captureEngine === "sckit" || cfg.captureEngine === "auto"
    ? cfg.captureEngine
    : "cg";
  const screenshotFormat: ScreenshotFormat = cfg.screenshotFormat === "png" || cfg.screenshotFormat === "jpg"
    ? cfg.screenshotFormat
    : "jpg";
  const toolMode: ToolMode = cfg.toolMode === "exec" || cfg.toolMode === "tools" || cfg.toolMode === "both"
    ? cfg.toolMode
    : "exec";
  const defaultCaptureMode = cfg.defaultCaptureMode === "screen" ? "screen" : "frontmost";
  const maxOutputBytes = nonNegInt(cfg.maxOutputBytes, 16 * 1024 * 1024);

  const rawDialogDelays = asRecord(cfg.fileDialogDelaysMs);
  const fileDialogDelaysMs: FileDialogDelaysMs = {
    open: nonNegInt(rawDialogDelays?.open, 350),
    afterPaste: nonNegInt(rawDialogDelays?.afterPaste, 200),
    beforeSubmit: nonNegInt(rawDialogDelays?.beforeSubmit, 450),
    afterSubmit: nonNegInt(rawDialogDelays?.afterSubmit, 300),
  };

  return {
    peekabooPath,
    remoteMode,
    captureEngine,
    screenshotFormat,
    toolMode,
    defaultCaptureMode,
    screenshotMaxDim: nonNegInt(cfg.screenshotMaxDim, 1440),
    postActionSettleMs: nonNegInt(cfg.postActionSettleMs, 250),
    pasteSettleMs: nonNegInt(cfg.pasteSettleMs, 150),
    restoreClipboard: cfg.restoreClipboard === true,
    fileDialogDelaysMs,
    commandTimeoutMs: nonNegInt(cfg.commandTimeoutMs, 30_000),
    execTimeoutMs: nonNegInt(cfg.execTimeoutMs, 120_000),
    leaseTimeoutMs: nonNegInt(cfg.leaseTimeoutMs, 120_000),
    killGraceMs: nonNegInt(cfg.killGraceMs, 1_000),
    drainTimeoutMs: nonNegInt(cfg.drainTimeoutMs, 2_000),
    waitForTimeoutMs: nonNegInt(cfg.waitForTimeoutMs, 5_000),
    waitForPollMs: nonNegInt(cfg.waitForPollMs, 150),
    waitForMinPollMs: nonNegInt(cfg.waitForMinPollMs, 25),
    defaultScrollAmount: posInt(cfg.defaultScrollAmount, 5),
    maxOutputBytes,
    maxBufferBytes: nonNegInt(cfg.maxBufferBytes, maxOutputBytes),
    inspectDepth: nonNegInt(cfg.inspectDepth, 0),
    inspectMaxStringLength: nonNegInt(cfg.inspectMaxStringLength, 0),
    inspectMaxArrayLength: nonNegInt(cfg.inspectMaxArrayLength, 0),
    inspectBreakLength: nonNegInt(cfg.inspectBreakLength, 0),
    maxFrames: nonNegInt(cfg.maxFrames, 32),
    maxUiElements: nonNegInt(cfg.maxUiElements, 0),
    maxExecImages: nonNegInt(cfg.maxExecImages, 0),
    allowedApps: strList(cfg.allowedApps),
    deniedApps: strList(cfg.deniedApps),
    protectedAuthApps: cfg.protectedAuthApps !== undefined
      ? strList(cfg.protectedAuthApps)
      : [...DEFAULT_PROTECTED_AUTH_APPS],
  };
}
