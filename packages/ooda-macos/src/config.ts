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

export type VncMode = "fallback" | "always" | "off";
export type VncAuth = "auto" | "ard" | "vnc";
/**
 * Modifier keysym convention. "apple" (default) matches Apple's built-in Screen Sharing server (screensharingd),
 * where XK_Alt_L (0xffe9) is Command and XK_Meta_L (0xffe7) is Option. "x11" uses the standard X11 convention
 * (Meta_L = Command/Super, Alt_L = Option/Alt) for third-party VNC servers.
 */
export type VncKeyMapping = "apple" | "x11";

/** Opt-in authenticated localhost Apple Screen Sharing (RFB 3.8) transport. */
export interface MacosVncConfig {
  /** Default false (opt-in). */
  enabled: boolean;
  /** Default "fallback" when enabled, else "off". "always" routes every capture/input through Screen Sharing. */
  mode: VncMode;
  /** Default "127.0.0.1". Non-loopback hosts are refused unless allowRemoteHost is true. */
  host: string;
  /** Default false. */
  allowRemoteHost: boolean;
  /** Default 5900. */
  port: number;
  /** Explicit username; falls back to process.env[usernameEnv], then os.userInfo().username. */
  username?: string;
  /** Default "MACOS_VNC_USERNAME". */
  usernameEnv: string;
  /** Optional literal password (prefer passwordEnv / passwordFile). Precedence: password > passwordFile > passwordEnv. */
  password?: string;
  /** Default "MACOS_VNC_PASSWORD". */
  passwordEnv: string;
  /** Optional owner-only (0600) regular file containing the password. Symlinks and group/world-accessible files are refused. */
  passwordFile?: string;
  /** Default "auto": Apple ARD (type 30) when username+password are available, else standard VNC (type 2). */
  auth: VncAuth;
  /** Per-operation timeout (connect + handshake + capture/input) in ms. Default 15000. 0 = unlimited. */
  timeoutMs: number;
  /** Close the idle Screen Sharing connection after this many ms. Default 30000. 0 = keep open until service stop. */
  idleDisconnectMs: number;
  /**
   * Default true: paste() over VNC types text via KeyEvent instead of clipboard Cmd+V (works in secure/password fields).
   * Only applies while a protected auth prompt is active or when via:'vnc' is explicitly requested; ordinary pastes
   * (e.g. in mode "always") keep the atomic clipboard Cmd+V path.
   */
  pasteViaType: boolean;
  /** Default "apple" (Apple screensharingd: Alt_L = Command, Meta_L = Option). "x11" for standard X11 VNC servers. */
  keyMapping: VncKeyMapping;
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
  /** Opt-in authenticated localhost Screen Sharing (RFB 3.8) transport. */
  vnc: MacosVncConfig;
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

function optStr(value: unknown): string | undefined {
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

export function resolveVncConfig(raw: unknown): MacosVncConfig {
  const cfg = asRecord(raw) ?? {};
  const enabled = cfg.enabled === true;
  const mode: VncMode = !enabled
    ? "off"
    : cfg.mode === "always" || cfg.mode === "off" || cfg.mode === "fallback"
      ? cfg.mode
      : "fallback";
  const host = typeof cfg.host === "string" && cfg.host.trim() ? cfg.host.trim() : "127.0.0.1";
  const rawPort = nonNegInt(cfg.port, 5900);
  const port = rawPort >= 1 && rawPort <= 65_535 ? rawPort : 5900;
  const username = optStr(typeof cfg.username === "string" ? cfg.username.trim() : undefined);
  const password = optStr(cfg.password);
  const passwordFile = optStr(typeof cfg.passwordFile === "string" ? cfg.passwordFile.trim() : undefined);
  return {
    enabled,
    mode,
    host,
    allowRemoteHost: cfg.allowRemoteHost === true,
    port,
    ...(username ? { username } : {}),
    usernameEnv: typeof cfg.usernameEnv === "string" && cfg.usernameEnv.trim() ? cfg.usernameEnv.trim() : "MACOS_VNC_USERNAME",
    ...(password ? { password } : {}),
    passwordEnv: typeof cfg.passwordEnv === "string" && cfg.passwordEnv.trim() ? cfg.passwordEnv.trim() : "MACOS_VNC_PASSWORD",
    ...(passwordFile ? { passwordFile } : {}),
    auth: cfg.auth === "ard" || cfg.auth === "vnc" || cfg.auth === "auto" ? cfg.auth : "auto",
    timeoutMs: nonNegInt(cfg.timeoutMs, 15_000),
    idleDisconnectMs: nonNegInt(cfg.idleDisconnectMs, 30_000),
    pasteViaType: cfg.pasteViaType !== false,
    keyMapping: cfg.keyMapping === "x11" ? "x11" : "apple",
  };
}

/** True when the operator explicitly enabled the Screen Sharing transport. */
export function vncActive(config: Pick<MacosConfig, "vnc">): boolean {
  return config.vnc.enabled && config.vnc.mode !== "off";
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
    vnc: resolveVncConfig(cfg.vnc),
  };
}
