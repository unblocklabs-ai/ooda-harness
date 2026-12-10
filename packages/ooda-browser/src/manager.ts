import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { constants } from "node:fs";
import { access, mkdir, mkdtemp, open, rm, rmdir, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";
import { errorMessage, MAX_TIMER_MS, raceAbort, startTimer } from "@unblocklabs/ooda-sdk";
import { chromium, type Browser, type BrowserContext, type CDPSession, type ConnectOverCDPTransport, type Dialog, type Download, type Page, type Request } from "playwright-core";
import WebSocket from "ws";
import { lineDiff, scopeRefs } from "./snapshot.ts";

const budgetDefaults = {
  startupTimeoutMs: 15_000,
  actionTimeoutMs: 10_000,
  settleTimeoutMs: 1_500,
  maxConsoleMessages: 100,
  maxNetworkFailures: 100,
  maxDownloads: 25,
  maxBaselines: 16,
  maxDiffCells: 100_000,
  maxDiagnosticTextChars: 4096,
  maxDiagnosticPreviewChars: 512,
};

export type ScreenshotFormat = "png" | "jpeg";

interface BrowserConfig extends Record<keyof typeof budgetDefaults, number> {
  mode: "managed-main" | "attach";
  defaultProfile: string;
  executablePath?: string;
  headless: boolean;
  screenshotFormat: ScreenshotFormat;
  screenshotQuality: number;
  profiles: Record<string, { userDataDir?: string; cdpPort?: number; cdpUrl?: string }>;
}

function object(value: unknown): Record<string, unknown> {
  if (value == null) return {};
  if (typeof value !== "object" || Array.isArray(value)) throw new Error("Browser configuration must be an object");
  return Object.fromEntries(Object.entries(value));
}

function optionalString(value: unknown, name: string): string | undefined {
  if (value == null) return undefined;
  if (typeof value !== "string" || !value) throw new Error(`Invalid browser ${name}`);
  return value;
}

function parseConfig(input: Record<string, unknown>): BrowserConfig {
  const { mode = "managed-main", headless = false, screenshotFormat = "png", screenshotQuality = 82 } = input;
  if (mode !== "managed-main" && mode !== "attach") throw new Error("Invalid browser mode");
  if (typeof headless !== "boolean") throw new Error("Invalid browser headless setting");
  if (screenshotFormat !== "png" && screenshotFormat !== "jpeg") throw new Error("Invalid browser screenshotFormat");
  if (typeof screenshotQuality !== "number" || !Number.isSafeInteger(screenshotQuality) || screenshotQuality < 1 || screenshotQuality > 100) {
    throw new Error("Invalid browser screenshotQuality");
  }
  const profiles = Object.fromEntries(Object.entries(object(input.profiles)).map(([name, value]) => {
    const { cdpPort, cdpUrl, userDataDir } = object(value);
    if (cdpPort != null && typeof cdpPort !== "number") throw new Error(`Invalid CDP port for browser profile ${name}`);
    return [name, { cdpPort: cdpPort ?? undefined, cdpUrl: optionalString(cdpUrl, "cdpUrl"), userDataDir: optionalString(userDataDir, "userDataDir") }];
  }));
  const budgets = { ...budgetDefaults };
  for (const key of Object.keys(budgets) as Array<keyof typeof budgets>) {
    const value = input[key];
    if (value === undefined) continue;
    const max = key.endsWith("TimeoutMs") ? MAX_TIMER_MS : Number.MAX_SAFE_INTEGER;
    if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0 || value > max) {
      throw new Error(`Invalid browser ${key}`);
    }
    budgets[key] = value;
  }
  if (input.maxNetworkFailures === undefined) budgets.maxNetworkFailures = budgets.maxConsoleMessages;
  return {
    ...budgets,
    mode,
    headless,
    screenshotFormat,
    screenshotQuality,
    defaultProfile: optionalString(input.defaultProfile, "defaultProfile") ?? "main",
    executablePath: optionalString(input.executablePath, "executablePath"),
    profiles,
  };
}

function expandHome(input: string): string {
  if (input === "~") return os.homedir();
  return input.startsWith("~/") ? path.join(os.homedir(), input.slice(2)) : input;
}

class Queue {
  private readonly tails = new Map<string, Promise<unknown>>();

  enqueue<T>(
    key: string,
    run: (hold: (pending: Promise<unknown>) => void) => Promise<T>,
    signal?: AbortSignal,
  ): Promise<T> {
    const holds: Promise<unknown>[] = [];
    const hold = (pending: Promise<unknown>) => {
      holds.push(pending.then(() => undefined, () => undefined));
    };
    const result = (this.tails.get(key) ?? Promise.resolve()).catch(() => undefined).then(() => {
      signal?.throwIfAborted();
      return run(hold);
    });
    const drain = () => (holds.length ? Promise.all(holds).then(() => undefined) : undefined);
    const tail = result.then(drain, drain).finally(() => {
      if (this.tails.get(key) === tail) this.tails.delete(key);
    });
    this.tails.set(key, tail);
    return raceAbort(result, signal, () => signal?.reason);
  }
}

interface BrowserProfile {
  name: string;
  userDataDir: string;
  cdpPort: number;
  cdpUrl: string;
  launchLocal: boolean;
}

const mainPort = 18800;

function resolveProfiles(cfg: BrowserConfig): Map<string, BrowserProfile> {
  const names = [...new Set(["main", cfg.defaultProfile, ...Object.keys(cfg.profiles).sort()])];
  const reserved = new Set([mainPort, ...Object.values(cfg.profiles).map((profile) => profile.cdpPort)]);
  const profiles = new Map<string, BrowserProfile>();
  const localPorts = new Set<number>();
  const localDirs = new Set<string>();
  let nextPort = mainPort + 1;
  for (const name of names) {
    if (!/^[\w-]+$/.test(name)) throw new Error(`Invalid browser profile name: ${name}`);
    const profile = Object.hasOwn(cfg.profiles, name) ? cfg.profiles[name] : undefined;
    while (reserved.has(nextPort)) nextPort++;
    const cdpPort = profile?.cdpPort ?? (name === "main" ? mainPort : nextPort++);
    if (!Number.isInteger(cdpPort) || cdpPort < 1 || cdpPort > 65535) {
      throw new Error(`Invalid CDP port for browser profile ${name}`);
    }
    const userDataDir = path.resolve(expandHome(profile?.userDataDir ?? (name === "main"
      ? "~/.ooda/chrome-profile" : `~/.ooda/chrome-profiles/${name}`)));
    const cdpUrl = profile?.cdpUrl ?? `http://127.0.0.1:${cdpPort}`;
    // An explicit endpoint can point at a browser managed outside this process.
    const launchLocal = cfg.mode === "managed-main" && !profile?.cdpUrl;
    if (launchLocal && (localPorts.has(cdpPort) || localDirs.has(userDataDir))) {
      throw new Error(`Browser profile ${name} reuses another profile's CDP port or user data directory`);
    }
    if (launchLocal) {
      localPorts.add(cdpPort);
      localDirs.add(userDataDir);
    }
    profiles.set(name, { name, userDataDir, cdpPort, cdpUrl, launchLocal });
  }
  return profiles;
}

async function chromeExecutable(cfg: BrowserConfig): Promise<string> {
  if (cfg.executablePath) return path.resolve(expandHome(cfg.executablePath));
  const binaries = ["google-chrome", "google-chrome-stable", "chromium", "chromium-browser"];
  const candidates = [
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    ...[...(process.env.PATH ?? "").split(path.delimiter), "/usr/bin", "/snap/bin"].filter(Boolean)
      .flatMap((dir) => binaries.map((binary) => path.resolve(dir, binary))),
  ];
  for (const candidate of candidates) {
    try {
      await access(candidate, constants.X_OK);
      return candidate;
    } catch { /* Try the next executable. */ }
  }
  throw new Error("Chrome/Chromium not found; configure browser.executablePath");
}

function chromeArgs(profile: BrowserProfile): string[] {
  return [
    `--user-data-dir=${profile.userDataDir}`, `--remote-debugging-port=${profile.cdpPort}`,
    "--remote-debugging-address=127.0.0.1", "--no-first-run", "--no-default-browser-check",
  ];
}

function desktopArg(arg: string): string {
  if (/[\r\n\0]/.test(arg)) throw new Error("Invalid desktop launcher argument");
  return `"${arg.replaceAll("\\", "\\\\\\\\").replace(/(["`$])/g, "\\\\$1").replaceAll("%", "%%")}"`;
}

export async function installLinuxDesktopLauncher(input: Record<string, unknown>): Promise<string> {
  const cfg = parseConfig(input);
  const main = resolveProfiles(cfg).get("main")!;
  const executable = await chromeExecutable(cfg);
  const dir = path.join(process.env.XDG_DATA_HOME || expandHome("~/.local/share"), "applications");
  const file = path.join(dir, "ooda-chrome.desktop");
  await mkdir(dir, { recursive: true });
  await writeFile(file, [
    "[Desktop Entry]", "Type=Application", "Name=OODA Chrome",
    `Exec=${[executable, ...chromeArgs(main), "%U"].map((arg) => arg === "%U" ? arg : desktopArg(arg)).join(" ")}`,
    "Terminal=false", "Icon=google-chrome", "Categories=Network;WebBrowser;", "",
  ].join("\n"));
  return file;
}

async function endpointReady(url: string, signal?: AbortSignal): Promise<string | undefined> {
  try {
    const endpoint = new URL(url);
    if (endpoint.protocol === "ws:" || endpoint.protocol === "wss:") {
      endpoint.protocol = endpoint.protocol === "ws:" ? "http:" : "https:";
      endpoint.pathname = "/";
    }
    endpoint.pathname = endpoint.pathname.replace(/\/$/, "") + "/json/version";
    // A listening devtools endpoint is sufficient; never launch in response to an attach failure.
    const timeout = AbortSignal.timeout(800);
    const res = await fetch(endpoint, { signal: signal ? AbortSignal.any([timeout, signal]) : timeout });
    if (!res.ok) { await res.body?.cancel(); return; }
    const version: { webSocketDebuggerUrl?: unknown } | null = await res.json();
    return typeof version?.webSocketDebuggerUrl === "string" ? version.webSocketDebuggerUrl : undefined;
  } catch {
    signal?.throwIfAborted();
    return undefined;
  }
}

interface CdpAttachment {
  browser: Browser;
  terminate(): void;
  ownTarget(id: string): void;
  releaseTarget(id: string): void;
}

interface CdpMessage {
  method?: string;
  sessionId?: string;
  params?: { sessionId?: string; targetInfo?: { targetId: string; type: string } };
}

async function attachCDP(url: string, artifactsDir: string | undefined, signal: AbortSignal): Promise<CdpAttachment> {
  const endpoint = new URL(url);
  let websocketUrl = endpoint.href;
  if (endpoint.protocol === "http:" || endpoint.protocol === "https:") {
    endpoint.pathname = endpoint.pathname.replace(/\/$/, "") + "/json/version/";
    const response = await fetch(endpoint, { signal });
    if (!response.ok) {
      await response.body?.cancel();
      throw new Error(`DevTools endpoint returned HTTP ${response.status}: ${endpoint}`);
    }
    const version = await response.json() as { webSocketDebuggerUrl?: unknown } | null;
    if (typeof version?.webSocketDebuggerUrl !== "string") throw new Error(`Missing DevTools WebSocket URL: ${endpoint}`);
    websocketUrl = version.webSocketDebuggerUrl;
  }
  signal.throwIfAborted();
  // Playwright's URL overload has no abort signal; own the socket so we can
  // interrupt both the upgrade and unanswered CDP commands.
  const socket = new WebSocket(websocketUrl, { followRedirects: !artifactsDir });
  let closed = false;
  let onclose: ConnectOverCDPTransport["onclose"];
  const notifyClose = () => {
    if (closed) return;
    closed = true;
    onclose?.();
  };
  const close = () => { socket.terminate(); notifyClose(); };
  const transport: ConnectOverCDPTransport = {
    send: (message) => socket.send(JSON.stringify(message)),
    close,
    get onclose() { return onclose; },
    set onclose(fn) {
      onclose = fn;
      if (closed && fn) queueMicrotask(() => onclose?.());
    },
  };
  const targetBySession = new Map<string, string>();
  const ownedTargets = new Set<string>();
  const pendingDialogs = new Map<string, CdpMessage>();
  socket.on("message", (data, isBinary) => {
    if (isBinary) return;
    let message: CdpMessage;
    try { message = JSON.parse(data.toString()); }
    catch { close(); return; }
    const session = message.sessionId;
    const child = message.params?.sessionId;
    if (message.method === "Target.attachedToTarget" && child) {
      const info = message.params?.targetInfo;
      const target = info?.type === "page" ? info.targetId : session && targetBySession.get(session);
      if (target) targetBySession.set(child, target);
    } else if (message.method === "Target.detachedFromTarget" && child) {
      targetBySession.delete(child);
      pendingDialogs.delete(child);
    } else if (message.method === "Page.javascriptDialogOpening" || message.method === "Page.javascriptDialogClosed") {
      // Playwright auto-dismisses unhandled dialogs (and accepts beforeunload),
      // even while connecting. Only deliver dialogs for positively owned targets.
      if (!session) return;
      const target = targetBySession.get(session);
      if (message.method === "Page.javascriptDialogClosed") pendingDialogs.delete(session);
      if (!target || !ownedTargets.has(target)) {
        if (target && message.method === "Page.javascriptDialogOpening") pendingDialogs.set(session, message);
        return;
      }
    }
    transport.onmessage?.(message);
  });
  socket.once("close", notifyClose);
  socket.on("error", notifyClose);
  signal.addEventListener("abort", close, { once: true });
  try {
    await once(socket, "open", { signal });
    const browser = await chromium.connectOverCDP(transport, {
      timeout: 0, ...(artifactsDir ? { artifactsDir } : { noDefaults: true }),
    });
    return {
      browser, terminate: close,
      ownTarget(id) {
        ownedTargets.add(id);
        for (const [session, dialog] of pendingDialogs) {
          if (targetBySession.get(session) !== id) continue;
          pendingDialogs.delete(session);
          transport.onmessage?.(dialog);
        }
      },
      releaseTarget: (id) => { ownedTargets.delete(id); },
    };
  } catch (error) {
    close();
    signal.throwIfAborted();
    throw error;
  } finally {
    signal.removeEventListener("abort", close);
  }
}

interface Launch {
  child: ChildProcess;
  exited: Promise<void>;
  announced: Promise<void>;
  done: boolean;
  error?: Error;
  endpoint?: string;
}

function launchChrome(executable: string, args: string[]): Launch {
  const child = spawn(executable, [...args, "about:blank"], { stdio: ["ignore", "ignore", "pipe"] });
  let resolveAnnounced!: () => void;
  const announced = new Promise<void>((resolve) => { resolveAnnounced = resolve; });
  const launch: Launch = { child, exited: Promise.resolve(), announced, done: false };
  createInterface({ input: child.stderr }).on("line", (line) => {
    // Chrome emits this only after binding its own DevTools socket. A PID or a
    // successful port probe alone cannot distinguish a child from an incumbent.
    const endpoint = /^DevTools listening on (ws:\/\/\S+)$/.exec(line)?.[1];
    if (endpoint) {
      launch.endpoint = endpoint;
      resolveAnnounced();
    }
  });
  launch.exited = new Promise((resolve) => {
    child.once("error", (error) => { launch.error = error; });
    child.once("close", () => { launch.done = true; resolveAnnounced(); resolve(); });
  });
  return launch;
}

async function stopChrome(launch: Launch): Promise<void> {
  if (launch.done) return;
  launch.child.kill("SIGTERM");
  await Promise.race([launch.exited, delay(3000, undefined, { ref: false })]);
  if (!launch.done) launch.child.kill("SIGKILL");
  await launch.exited;
}

export type ConsoleDiagnostic = { type: string; text: string; timestamp: number };
export type NetworkDiagnostic = {
  type: "requestfailed" | "http-error"; url: string; method: string;
  status: number | null; failure: string | null; timestamp: number;
};
export type Diagnostic = ConsoleDiagnostic | NetworkDiagnostic;

interface SavedDownload {
  filename: string;
  url: string;
  timestamp: number;
  path?: string;
  failure?: string;
}

export interface BrowserTab {
  kind: "live" | "closing" | "closeFailed" | "retired";
  id: string;
  owner: string;
  page: Page;
  refKey: string;
  revision: number;
  revisionListeners: Set<() => void>;
  lifetime: AbortController;
  latestRefs: Set<string>;
  snapshotBaselines: Map<string | undefined, string>;
  dialog?: Dialog;
  interrupt?: AbortController;
  queuedWaiters: Set<AbortController>;
  consoleMessages: ConsoleDiagnostic[];
  networkFailures: NetworkDiagnostic[];
  lastDiagnosticTimestamp: number;
  consoleReadCursor: number;
  downloads: SavedDownload[];
}

export function readTabConsole(tab: BrowserTab, opts: { since?: number; all?: boolean } = {}): Diagnostic[] {
  const merged: Diagnostic[] = [...tab.consoleMessages, ...tab.networkFailures]
    .sort((a, b) => a.timestamp - b.timestamp);
  if (opts.since !== undefined) {
    return merged.filter(({ timestamp }) => timestamp > opts.since!);
  }
  if (opts.all === true) {
    const latest = merged.at(-1)?.timestamp;
    if (latest !== undefined && latest > tab.consoleReadCursor) tab.consoleReadCursor = latest;
    return merged;
  }
  const unread = merged.filter(({ timestamp }) => timestamp > tab.consoleReadCursor);
  const latest = unread.at(-1)?.timestamp;
  if (latest !== undefined) tab.consoleReadCursor = latest;
  return unread;
}

interface TabRecord { id: string; owner: string; active: boolean; close?: true }
type Tab = BrowserTab | { kind: "unresolved"; id: string; owner: string; close: boolean };
type OpenOwner = { kind: "open"; activeId?: string };
const endedOwner = { kind: "ended" } as const;
type Ownership = { kind: "external" } | { kind: "provenChild"; child: Launch };
interface ProfileSlot {
  attachment?: { connection: Connection; ownership: Ownership };
  // Process lifetime is independent of the CDP connection lifetime.
  child?: Launch;
}

interface Connection extends CdpAttachment {
  context: BrowserContext;
  epoch: number;
  tabs: Map<string, Tab>;
  tabsByPage: WeakMap<Page, BrowserTab>;
  owners: Map<string, OpenOwner>;
  closing: boolean;
  downloads: Set<Promise<void>>;
  artifactsDir?: string;
}

function boundedPush<T>(entries: T[], entry: T, limit: number): void {
  entries.push(entry);
  if (limit && entries.length > limit) entries.shift();
}

function cappedText(text: string, limit: number): string {
  return limit ? text.slice(0, limit) : text;
}

function diagnosticUrl(value: string): string {
  const url = new URL(value);
  return /^https?:$/.test(url.protocol) ? `${url.origin}${url.pathname}`.slice(0, 2048) : url.protocol;
}

function describeDialog(dialog?: Dialog) {
  return dialog ? { type: dialog.type(), message: dialog.message(), defaultValue: dialog.defaultValue() } : null;
}

function parseScopedRef(ref: string) {
  const match = /^(t[^_]+)g(\d+)_((?:f\d+)?e\d+)$/.exec(ref);
  return match ? { refKey: match[1], revision: Number(match[2]), pwRef: match[3] } : undefined;
}

function staleRef(ref: string): Error {
  return new Error(`Missing or stale browser ref ${ref}; take a new snapshot`);
}

function currentSnapshotRef(tab: BrowserTab, ref: string, { revision, pwRef }: NonNullable<ReturnType<typeof parseScopedRef>>): string {
  if (tab.revision !== revision || !tab.latestRefs.has(pwRef)) throw staleRef(ref);
  return pwRef;
}

export function dialogPending(id: string): Error {
  return new Error(`Browser dialog pending in tab ${id}; use action "dialog" to handle it`);
}

function safeFilename(suggested: string): string {
  const base = suggested.split(/[/\\]/).at(-1)?.replace(/[^a-zA-Z0-9._ -]/g, "_").replace(/^[. ]+|[. ]+$/g, "");
  return base?.slice(0, 160) || "download";
}

async function reserveDownloadPath(dir: string, filename: string): Promise<string> {
  const first = path.join(dir, filename);
  try {
    await (await open(first, "wx", 0o600)).close();
    return first;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
    const alternate = path.join(dir, `${randomUUID()}-${filename}`);
    await (await open(alternate, "wx", 0o600)).close();
    return alternate;
  }
}

async function queryTargetSession<T>(session: Promise<CDPSession>, signal: AbortSignal, query: (cdp: CDPSession) => Promise<T>): Promise<T> {
  try {
    const cdp = await raceAbort(session, signal, () => signal.reason);
    return await raceAbort(query(cdp), signal, () => signal.reason);
  } finally {
    void session.then((cdp) => cdp.detach()).catch(() => undefined);
  }
}

async function targetId(context: BrowserContext, page: Page, signal: AbortSignal): Promise<string> {
  signal.throwIfAborted();
  const { targetInfo } = await queryTargetSession(context.newCDPSession(page), signal,
    (cdp) => cdp.send("Target.getTargetInfo", {}, { signal }));
  return targetInfo.targetId;
}

export class BrowserManager {
  private readonly cfg: BrowserConfig;
  private readonly dbPath: string;
  private stateDb?: DatabaseSync;
  private readonly configured: Map<string, BrowserProfile>;
  private readonly profilesQueue = new Queue();
  private readonly tabsQueue = new Queue();
  private readonly slots = new Map<string, ProfileSlot>();
  private readonly openingTabs = new Map<string, Set<AbortController>>();
  private readonly pendingEnds = new Map<string, { drain?: Promise<void> }>();
  private nextEpoch = 1;
  private nextTab = 1;
  private readonly refNamespace = randomUUID().slice(0, 18);
  private readonly lifetime = new AbortController();
  private disposed = false;
  private disposal?: Promise<void>;

  constructor(input: Record<string, unknown>, dbPath: string) {
    this.cfg = parseConfig(input);
    this.dbPath = dbPath;
    this.configured = resolveProfiles(this.cfg);
    for (const name of this.configured.keys()) this.slots.set(name, {});
  }

  get actionTimeoutMs(): number { return this.cfg.actionTimeoutMs; }
  get screenshotFormat(): ScreenshotFormat { return this.cfg.screenshotFormat; }
  get screenshotQuality(): number { return this.cfg.screenshotQuality; }

  private async settle<T>(work: Promise<T>): Promise<T | undefined> {
    const { settleTimeoutMs } = this.cfg;
    if (!settleTimeoutMs) return work;
    const controller = new AbortController();
    const cancel = startTimer(settleTimeoutMs, () => controller.abort());
    try {
      return await raceAbort(work, controller.signal);
    } catch (error) {
      if (!controller.signal.aborted) throw error;
    } finally {
      cancel();
    }
  }

  private get db(): DatabaseSync {
    if (!this.stateDb) {
      const db = new DatabaseSync(this.dbPath);
      try {
        db.exec(`
          PRAGMA busy_timeout = 5000;
          PRAGMA journal_mode = WAL;
          CREATE TABLE IF NOT EXISTS browser_state (
            profile TEXT PRIMARY KEY NOT NULL,
            pid INTEGER,
            cdp_url TEXT,
            user_data_dir TEXT,
            owned_tabs_json TEXT NOT NULL DEFAULT '[]',
            updated_at INTEGER NOT NULL
          );
          CREATE TABLE IF NOT EXISTS browser_ended_owner (owner TEXT PRIMARY KEY NOT NULL);
        `);
      } catch (error) {
        db.close();
        throw error;
      }
      this.stateDb = db;
    }
    return this.stateDb;
  }

  private profile(name = this.cfg.defaultProfile): BrowserProfile {
    const profile = this.configured.get(name);
    if (!profile) throw new Error(`Unknown browser profile: ${name}`);
    return profile;
  }

  profiles() {
    return [...this.configured.values()].map(({ name, userDataDir, cdpPort, cdpUrl }) => ({
      name, userDataDir, cdpPort, cdpUrl, default: name === this.cfg.defaultProfile,
    }));
  }

  private slot(profile: BrowserProfile): ProfileSlot { return this.slots.get(profile.name)!; }

  private attached(profile: BrowserProfile): Connection | undefined {
    const connection = this.slot(profile).attachment?.connection;
    return connection?.browser.isConnected() ? connection : undefined;
  }

  private signal(caller?: AbortSignal): AbortSignal {
    return caller ? AbortSignal.any([this.lifetime.signal, caller]) : this.lifetime.signal;
  }

  async status(name?: string, caller?: AbortSignal) {
    const profile = this.profile(name);
    const signal = this.signal(caller);
    signal.throwIfAborted();
    const connected = this.attached(profile) !== undefined;
    return {
      mode: this.cfg.mode, profile: profile.name, userDataDir: profile.userDataDir,
      cdpPort: profile.cdpPort, cdpUrl: profile.cdpUrl, connected,
      running: connected || !!await endpointReady(profile.cdpUrl, signal),
      pid: this.slot(profile).child?.child.pid ?? null,
    };
  }

  private persist(profile: BrowserProfile, tabs: TabRecord[]): void {
    this.db.prepare(`
      INSERT INTO browser_state (profile, pid, cdp_url, user_data_dir, owned_tabs_json, updated_at)
      VALUES (?, ?, ?, ?, ?, ?)
      ON CONFLICT(profile) DO UPDATE SET pid = excluded.pid, cdp_url = excluded.cdp_url,
        user_data_dir = excluded.user_data_dir, owned_tabs_json = excluded.owned_tabs_json, updated_at = excluded.updated_at
    `).run(profile.name, this.slot(profile).child?.child.pid ?? null, profile.cdpUrl,
      profile.userDataDir, JSON.stringify(tabs), Date.now());
  }

  private recordedTabs(profile: BrowserProfile): TabRecord[] {
    const row = this.db.prepare("SELECT cdp_url, user_data_dir, owned_tabs_json FROM browser_state WHERE profile = ?").get(profile.name);
    if (row?.cdp_url !== profile.cdpUrl || row.user_data_dir !== profile.userDataDir || typeof row.owned_tabs_json !== "string") return [];
    const records: unknown = JSON.parse(row.owned_tabs_json);
    // The pilot stored unscoped IDs. Never assign an unknown owner's tab to a session.
    return Array.isArray(records) ? records.flatMap((record): TabRecord[] =>
      record && typeof record.id === "string" && typeof record.owner === "string"
        ? [{ id: record.id, owner: record.owner, active: record.active === true, ...(record.close === true && { close: true }) }]
        : []) : [];
  }

  private async connect(profile: BrowserProfile, caller?: AbortSignal): Promise<Connection> {
    const lifetime = this.signal(caller);
    lifetime.throwIfAborted();
    const current = this.attached(profile);
    if (current) return current;
    const slot = this.slot(profile);
    const attempt: { spawned?: Launch } = {};
    slot.attachment = undefined;
    const deadline = new AbortController();
    const cancel = this.cfg.startupTimeoutMs
      ? startTimer(this.cfg.startupTimeoutMs, () => deadline.abort(new Error(`Browser startup timed out for ${profile.name}`)))
      : undefined;
    const signal = cancel ? AbortSignal.any([lifetime, deadline.signal]) : lifetime;
    let artifactsDir: string | undefined;
    let attachment: CdpAttachment | undefined;
    try {
      const { url, ownership } = await this.endpointFor(profile, slot, attempt, signal);
      if (ownership.kind === "provenChild") {
        await mkdir(this.downloadsRoot, { recursive: true, mode: 0o700 });
        artifactsDir = await mkdtemp(path.join(this.downloadsRoot, ".staging-"));
      }
      attachment = await attachCDP(url, artifactsDir, signal);
      signal.throwIfAborted();
      const { browser } = attachment;
      const context = browser.contexts()[0];
      if (!context) throw new Error(`Browser profile ${profile.name} has no persistent context`);
      const connection: Connection = {
        ...attachment, context, artifactsDir, epoch: this.nextEpoch++, tabs: new Map(), tabsByPage: new WeakMap(),
        owners: new Map(), closing: false, downloads: new Set(),
      };
      context.on("page", (page) => {
        // Playwright's opener() returns null after the parent closes, even if it opened this page.
        const openerPromise = page.opener().catch(() => null);
        void this.profilesQueue.enqueue(profile.name, async () => {
          if (!this.isCurrent(profile, connection) || this.disposed) return;
          const opener = await openerPromise;
          const parent = opener && connection.tabsByPage.get(opener);
          if (!parent || page.isClosed()) return;
          const lifecycle = AbortSignal.any([this.lifetime.signal, parent.lifetime.signal]);
          const id = await targetId(context, page, lifecycle).catch((error) => {
            if (!lifecycle.aborted) throw error;
            void page.close().catch(() => undefined);
          });
          if (!id) return;
          if (!this.isCurrent(profile, connection) || page.isClosed() || connection.tabs.has(id)) return;
          const tab = this.track(profile, connection, id, page, parent.owner);
          const owner = this.owner(connection, parent.owner);
          if (owner.kind !== "open" || parent.lifetime.signal.aborted) await this.closeTab(profile, connection, tab);
          else this.saveTabs(profile, connection);
        }).catch((error) => {
          if (!page.isClosed() && this.isCurrent(profile, connection)) console.warn("[browser] could not track popup:", error);
        });
      });
      for (const record of this.recordedTabs(profile)) {
        connection.tabs.set(record.id, { kind: "unresolved", id: record.id, owner: record.owner, close: record.close === true });
        const owner = this.owner(connection, record.owner);
        if (owner.kind === "open" && !record.close && record.active) owner.activeId = record.id;
      }
      await this.restoreTabs(profile, connection, signal);
      signal.throwIfAborted();
      if (!browser.isConnected()) throw new Error(`Lost CDP connection for profile ${profile.name}`);
      this.saveTabs(profile, connection);
      slot.attachment = { connection, ownership };
      browser.once("disconnected", () => {
        if (slot.attachment?.connection !== connection) return;
        slot.attachment = undefined;
        this.stopTabWork(connection);
        void this.cleanArtifacts(connection).catch((error) => console.warn("[browser] artifact cleanup failed:", error));
      });
      return connection;
    } catch (error) {
      try {
        if (artifactsDir && attachment?.browser.isConnected() && !attempt.spawned) {
          await raceAbort(this.restoreDownloadBehavior(attachment.browser), AbortSignal.timeout(2000)).catch(() => undefined);
        }
      } finally {
        attachment?.terminate();
        slot.attachment = undefined;
        if (attempt.spawned) await stopChrome(attempt.spawned);
        if (artifactsDir) await this.removeEmptyArtifacts(artifactsDir);
      }
      throw signal.aborted ? signal.reason : error;
    } finally {
      cancel?.();
    }
  }

  private isCurrent(profile: BrowserProfile, connection: Connection): boolean {
    return this.attached(profile) === connection;
  }

  private async restoreTabs(profile: BrowserProfile, connection: Connection, signal: AbortSignal): Promise<void> {
    const pending = [...connection.tabs.values()].filter((tab) => tab.kind === "unresolved");
    const reap = [...connection.tabs.values()].filter((tab): tab is BrowserTab => tab.kind === "closeFailed");
    const { context } = connection;
    if (pending.length) await raceAbort(Promise.all(context.pages().map(async (page) => {
      if (connection.tabsByPage.has(page)) return;
      const id = await targetId(context, page, signal).catch(() => undefined);
      if (signal.aborted || page.isClosed() || !id) return;
      const record = connection.tabs.get(id);
      if (record?.kind !== "unresolved") return;
      const tab = this.track(profile, connection, id, page, record.owner);
      if (record.close || this.owner(connection, record.owner).kind !== "open") {
        tab.kind = "closeFailed";
        reap.push(tab);
      }
    })), signal, () => signal.reason);
    signal.throwIfAborted();
    const unresolved = pending.filter((record) => connection.tabs.get(record.id) === record);
    if (unresolved.length) {
      // A missing Playwright Page (or a failed page probe) is not evidence of a missing Chrome target.
      const targets = await this.targetIds(connection.browser, signal).catch(() => undefined);
      signal.throwIfAborted();
      if (targets) for (const record of unresolved) {
        if (!targets.has(record.id)) connection.tabs.delete(record.id);
      }
    }
    await Promise.allSettled(reap.map((tab) => this.closeTab(profile, connection, tab, signal)));
    signal.throwIfAborted();
  }

  private async targetIds(browser: Browser, signal: AbortSignal): Promise<Set<string>> {
    const { targetInfos } = await queryTargetSession(browser.newBrowserCDPSession(), signal,
      (cdp) => cdp.send("Target.getTargets", {}, { signal }));
    return new Set(targetInfos.map(({ targetId }) => targetId));
  }

  private async endpointFor(profile: BrowserProfile, slot: ProfileSlot, attempt: { spawned?: Launch },
    signal: AbortSignal): Promise<{ url: string; ownership: Ownership }> {
    const external = { url: profile.cdpUrl, ownership: { kind: "external" } as const };
    signal.throwIfAborted();
    if (!profile.launchLocal) return external;
    let launch = slot.child;
    const attachment = async (url: string): Promise<{ url: string; ownership: Ownership }> => {
      if (launch && !launch.done && !launch.endpoint) {
        // Chrome prints "DevTools listening on ..." right after binding its socket;
        // let a racing stderr line arrive before falling back to external ownership.
        const settle = new AbortController();
        try {
          await Promise.race([
            launch.announced,
            delay(100, undefined, { ref: false, signal: AbortSignal.any([signal, settle.signal]) })
              .catch((error) => { if (!settle.signal.aborted) throw error; }),
          ]);
        } finally {
          settle.abort();
        }
      }
      return launch && !launch.done && launch.endpoint === url ? { url, ownership: { kind: "provenChild", child: launch } } : external;
    };
    const incumbent = await endpointReady(profile.cdpUrl, signal);
    if (incumbent) return attachment(incumbent);
    if (!launch) {
      const executable = await chromeExecutable(this.cfg);
      await mkdir(profile.userDataDir, { recursive: true });
      if (await endpointReady(profile.cdpUrl, signal)) return external;
      signal.throwIfAborted();
      launch = launchChrome(executable, [...chromeArgs(profile), ...(this.cfg.headless ? ["--headless=new"] : [])]);
      slot.child = attempt.spawned = launch;
      const owned = launch;
      void owned.exited.then(() => {
        if (slot.child === owned) slot.child = undefined;
      });
    }
    while (true) {
      const endpoint = await endpointReady(profile.cdpUrl, signal);
      if (endpoint) return attachment(endpoint);
      if (launch.done) {
        const reason = launch.child.signalCode ?? `exit ${launch.child.exitCode}`;
        throw launch.error ?? new Error(`Chrome exited before CDP was ready for ${profile.name} (${reason})`);
      }
      await delay(100, undefined, { signal });
    }
  }

  private async restoreDownloadBehavior(browser: Browser): Promise<void> {
    const cdp = await browser.newBrowserCDPSession();
    try {
      await cdp.send("Browser.setDownloadBehavior", { behavior: "default" }, { timeout: 2000 });
    } finally {
      await cdp.detach().catch(() => undefined);
    }
  }

  private terminalOwner(id: string): boolean {
    return this.pendingEnds.has(id) || !!this.db.prepare("SELECT 1 FROM browser_ended_owner WHERE owner = ?").get(id);
  }

  private requireOpenOwner(id: string): void {
    this.lifetime.signal.throwIfAborted();
    if (this.terminalOwner(id)) throw new Error(`Browser session already ended: ${id}`);
  }

  private owner(connection: Connection, id: string): OpenOwner | typeof endedOwner {
    if (this.terminalOwner(id)) return endedOwner;
    let owner = connection.owners.get(id);
    if (!owner) connection.owners.set(id, owner = { kind: "open" });
    return owner;
  }

  private activeTab(connection: Connection, id: string): BrowserTab | undefined {
    const owner = this.owner(connection, id);
    if (owner.kind !== "open") return;
    const active = owner.activeId === undefined ? undefined : connection.tabs.get(owner.activeId);
    if (active?.kind === "live" && !active.page.isClosed()) return active;
    const fallback = [...connection.tabs.values()].find((tab) => tab.owner === id && tab.kind === "live" && !tab.page.isClosed());
    if (fallback?.kind === "live") {
      owner.activeId = fallback.id;
      return fallback;
    }
    if (active?.kind !== "unresolved") owner.activeId = undefined;
  }

  private setActive(connection: Connection, tab: BrowserTab): void {
    const owner = this.owner(connection, tab.owner);
    if (owner.kind === "open") owner.activeId = tab.id;
  }

  private saveTabs(profile: BrowserProfile, connection: Connection): void {
    if (!connection.browser.isConnected()) return;
    for (const id of connection.owners.keys()) this.activeTab(connection, id);
    this.persist(profile, [...connection.tabs.values()].flatMap((tab): TabRecord[] => {
      if (tab.kind === "retired") return [];
      const owner = this.owner(connection, tab.owner);
      const close = owner.kind !== "open" || tab.kind === "closing" || tab.kind === "closeFailed" ||
        (tab.kind === "unresolved" && tab.close);
      return [{ id: tab.id, owner: tab.owner, active: !close && owner.kind === "open" && owner.activeId === tab.id,
        ...(close && { close: true }) }];
    }));
  }

  private track(profile: BrowserProfile, connection: Connection, id: string, page: Page, owner: string): BrowserTab {
    const tab: BrowserTab = {
      kind: "live", id, page, owner, revision: 0, revisionListeners: new Set(), queuedWaiters: new Set(), lifetime: new AbortController(), latestRefs: new Set(), snapshotBaselines: new Map(),
      consoleMessages: [], networkFailures: [], lastDiagnosticTimestamp: 0, consoleReadCursor: 0, downloads: [],
      refKey: `t${this.refNamespace}.${connection.epoch}.${this.nextTab++}`,
    };
    connection.tabs.set(id, tab);
    // Keep ownership available to already-captured popups even after the parent is retired.
    connection.tabsByPage.set(page, tab);
    const { actionTimeoutMs, maxConsoleMessages, maxNetworkFailures, maxDiagnosticTextChars, maxDiagnosticPreviewChars } = this.cfg;
    page.setDefaultTimeout(actionTimeoutMs);
    const invalidateRefs = () => {
      tab.revision++;
      tab.latestRefs.clear();
      tab.snapshotBaselines.clear();
      for (const listener of [...tab.revisionListeners]) {
        try { listener(); } catch { /* ignore listener errors */ }
      }
    };
    page.on("framenavigated", invalidateRefs);
    page.on("framedetached", invalidateRefs);
    const timestamp = () => {
      const next = Math.max(Date.now(), tab.lastDiagnosticTimestamp + 1);
      tab.lastDiagnosticTimestamp = next;
      return next;
    };
    const recordMessage = (type: string, text: string) => {
      boundedPush(tab.consoleMessages, { type, text: cappedText(text, maxDiagnosticTextChars), timestamp: timestamp() }, maxConsoleMessages);
    };
    const isNetworkConsoleEcho = (type: string, text: string) =>
      type === "error" && /^Failed to load resource:/i.test(text);
    page.on("console", (message) => {
      const type = message.type();
      const text = message.text();
      if (isNetworkConsoleEcho(type, text)) return;
      recordMessage(type, text);
    });
    page.on("pageerror", (error) => recordMessage("error", error.message));
    const recordRequest = (type: "requestfailed" | "http-error", request: Request, status: number | null) => {
      const failure = request.failure()?.errorText;
      boundedPush(tab.networkFailures, {
        type, url: diagnosticUrl(request.url()), method: request.method(), status,
        failure: failure === undefined ? null : cappedText(failure, maxDiagnosticPreviewChars), timestamp: timestamp(),
      }, maxNetworkFailures);
    };
    page.on("requestfailed", (request) => recordRequest("requestfailed", request, null));
    page.on("response", (response) => {
      if (response.status() >= 400) recordRequest("http-error", response.request(), response.status());
    });
    page.on("dialog", (dialog) => {
      if (tab.lifetime.signal.aborted || this.disposed) {
        void dialog.dismiss().catch(() => undefined);
        return;
      }
      tab.dialog = dialog;
      const pending = dialogPending(id);
      tab.interrupt?.abort(pending);
      for (const waiter of [...tab.queuedWaiters]) waiter.abort(pending);
    });
    page.on("dialogclosed", (dialog) => { if (tab.dialog === dialog) tab.dialog = undefined; });
    if (connection.artifactsDir) page.on("download", (download) => {
      if (this.disposed || tab.lifetime.signal.aborted) return;
      const saved = this.saveDownload(tab, download);
      connection.downloads.add(saved);
      void saved.finally(async () => {
        connection.downloads.delete(saved);
        if (connection.closing && !connection.downloads.size) await this.cleanArtifacts(connection);
      }).catch((error) => console.warn("[browser] artifact cleanup failed:", error));
    });
    const retireTab = () => {
      tab.lifetime.abort(new Error(`Browser tab ${id} closed or disconnected`));
      // Playwright emits page close events on disconnect too; only persist a real target close.
      setImmediate(() => {
        if (this.isCurrent(profile, connection) && tab.kind === "live") {
          try { this.retire(connection, tab); this.saveTabs(profile, connection); }
          catch (error) { console.warn("[browser] could not save tab close:", error); }
        }
      });
    };
    page.once("close", retireTab);
    page.once("crash", () => {
      if (tab.kind !== "live") return;
      // A crash ends actions but does not remove Chrome's target.
      tab.kind = "closeFailed";
      tab.lifetime.abort(new Error(`Browser tab ${id} crashed`));
      try { this.saveTabs(profile, connection); }
      catch (error) { console.warn("[browser] could not save crashed tab:", error); }
    });
    connection.ownTarget(id);
    return tab;
  }

  private retire(connection: Connection, tab: BrowserTab): void {
    tab.kind = "retired";
    if (connection.tabs.get(tab.id) === tab) {
      connection.tabs.delete(tab.id);
      connection.releaseTarget(tab.id);
    }
  }

  private async saveDownload(tab: BrowserTab, download: Download): Promise<void> {
    const filename = safeFilename(download.suggestedFilename());
    const entry = { filename, url: diagnosticUrl(download.url()), timestamp: Date.now() };
    const owner = tab.owner === "." || tab.owner === ".." ? tab.owner.replaceAll(".", "%2E") : encodeURIComponent(tab.owner);
    const dir = path.join(this.downloadsRoot, owner);
    let destination: string | undefined;
    try {
      await mkdir(dir, { recursive: true, mode: 0o700 });
      destination = await reserveDownloadPath(dir, filename);
      await download.saveAs(destination);
      boundedPush(tab.downloads, { ...entry, filename: path.basename(destination), path: destination }, this.cfg.maxDownloads);
    } catch (error) {
      if (destination) await rm(destination, { force: true }).catch(() => undefined);
      boundedPush(tab.downloads, { ...entry, failure: errorMessage(error) }, this.cfg.maxDownloads);
    } finally {
      await download.delete().catch(() => undefined);
    }
  }

  private stopTabWork(connection: Connection): void {
    connection.closing = true;
    for (const tab of connection.tabs.values()) {
      if (tab.kind !== "unresolved") tab.lifetime.abort(new Error("Browser disconnected"));
    }
  }

  private async cleanArtifacts(connection: Connection): Promise<void> {
    if (!connection.artifactsDir) return;
    await this.settle(Promise.allSettled(connection.downloads));
    await this.removeEmptyArtifacts(connection.artifactsDir);
  }

  private async removeEmptyArtifacts(dir: string): Promise<void> {
    // Download staging is browser-wide. Never delete an artifact from an unowned tab.
    await rmdir(dir).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== "ENOENT" && error.code !== "ENOTEMPTY") throw error;
    });
  }

  start(name?: string, signal?: AbortSignal) {
    const profile = this.profile(name);
    return this.profilesQueue.enqueue(profile.name, async () => {
      await this.connect(profile, signal);
      return this.status(profile.name, signal);
    }, signal);
  }

  private async disconnect(profile: BrowserProfile): Promise<void> {
    const slot = this.slot(profile);
    const { attachment } = slot;
    if (attachment) {
      const { connection, ownership } = attachment;
      this.stopTabWork(connection);
      try {
        const deadline = AbortSignal.timeout(2000);
        await raceAbort(Promise.all([...connection.tabs.values()].flatMap((tab) =>
          tab.kind === "unresolved" ? [] : [this.dismiss(tab)])), deadline);
        if (ownership.kind === "provenChild" && connection.browser.isConnected()) {
          // Give the identified child a chance to flush its profile before SIGTERM.
          const cdp = await raceAbort(connection.browser.newBrowserCDPSession(), deadline);
          await raceAbort(cdp.send("Browser.close", {}, { signal: deadline }), deadline);
          await raceAbort(ownership.child.exited, deadline);
        }
      } catch { /* fall through to transport termination */ }
      finally {
        slot.attachment = undefined;
        // The profile lane may be waiting for an unanswered CDP request.
        // Ending our socket does not send Browser.close to an external Chrome.
        connection.terminate();
      }
    }
    await this.profilesQueue.enqueue(profile.name, async () => {});
    if (slot.child) await stopChrome(slot.child);
    if (attachment) await this.cleanArtifacts(attachment.connection);
  }

  async tabs(owner: string, name?: string, signal?: AbortSignal) {
    const profile = this.profile(name);
    const state = await this.profilesQueue.enqueue(profile.name, async () => {
      const connection = await this.connect(profile, signal);
      await this.restoreTabs(profile, connection, this.signal(signal));
      this.saveTabs(profile, connection);
      return {
        tabs: [...connection.tabs.values()].filter((tab): tab is BrowserTab => tab.kind === "live" && tab.owner === owner &&
          !tab.page.isClosed() && this.owner(connection, owner).kind === "open"),
        active: this.activeTab(connection, owner)?.id,
      };
    }, signal);
    return Promise.all(state.tabs.map(async ({ id, page, dialog }) => ({
      targetId: id, url: page.url(), active: id === state.active,
      ...(dialog && { dialog: describeDialog(dialog) }),
      title: dialog ? "" : await raceAbort(page.title(), AbortSignal.any([
        AbortSignal.timeout(500), this.lifetime.signal, ...(signal ? [signal] : []),
      ])).catch(() => { signal?.throwIfAborted(); return ""; }),
    })));
  }

  async open(owner: string, url = "about:blank", name?: string, signal?: AbortSignal) {
    const profile = this.profile(name);
    const tab = await this.profilesQueue.enqueue(profile.name, async () => {
      this.requireOpenOwner(owner);
      const connection = await this.connect(profile, signal);
      signal?.throwIfAborted();
      return this.openTab(profile, connection, owner, signal);
    }, signal);
    return this.navigateTab(tab, url, signal);
  }

  private async openTab(profile: BrowserProfile, connection: Connection, owner: string, signal?: AbortSignal) {
    this.requireOpenOwner(owner);
    const controller = new AbortController();
    const lifecycle = AbortSignal.any([this.signal(signal), controller.signal]);
    lifecycle.throwIfAborted();
    let openings = this.openingTabs.get(owner);
    if (!openings) this.openingTabs.set(owner, openings = new Set());
    openings.add(controller);
    const creation = connection.context.newPage();
    let tab: BrowserTab | undefined;
    try {
      const page = await raceAbort(creation, lifecycle, () => lifecycle.reason);
      const id = await targetId(connection.context, page, lifecycle);
      lifecycle.throwIfAborted();
      tab = this.track(profile, connection, id, page, owner);
      this.setActive(connection, tab);
      this.saveTabs(profile, connection);
      return tab;
    } catch (error) {
      if (tab) await this.closeTab(profile, connection, tab).catch(() => undefined);
      else void creation.then((page) => page.close()).catch(() => undefined);
      throw error;
    } finally {
      openings.delete(controller);
      if (!openings.size) this.openingTabs.delete(owner);
    }
  }

  async navigate(owner: string, url: string, id?: string, name?: string, signal?: AbortSignal) {
    this.requireOpenOwner(owner);
    const profile = this.profile(name);
    const connection = await this.connectionFor(profile, signal);
    if (id || this.activeTab(connection, owner)) return this.navigateTab(this.select(connection, owner, id), url, signal);
    const tab = await this.profilesQueue.enqueue(profile.name, async () => {
      const current = await this.connect(profile, signal);
      signal?.throwIfAborted();
      return this.activeTab(current, owner) ?? this.openTab(profile, current, owner, signal);
    }, signal);
    return this.navigateTab(tab, url, signal);
  }

  private navigateTab(tab: BrowserTab, url: string, signal?: AbortSignal) {
    return this.runTab(tab, signal, async (actionSignal) => {
      await tab.page.goto(url, { waitUntil: "domcontentloaded", signal: actionSignal });
      return { targetId: tab.id, url: tab.page.url() };
    });
  }

  private select(connection: Connection, owner: string, id: string | undefined): BrowserTab {
    this.requireOpenOwner(owner);
    const tab = id ? connection.tabs.get(id) : this.activeTab(connection, owner);
    if (tab?.kind !== "live" || tab.owner !== owner || tab.page.isClosed()) {
      throw new Error(id ? `Unknown browser tab: ${id}` : "No browser tab; use open first");
    }
    return tab;
  }

  private connectionFor(profile: BrowserProfile, signal?: AbortSignal): Promise<Connection> {
    signal?.throwIfAborted();
    this.lifetime.signal.throwIfAborted();
    const connection = this.attached(profile);
    return connection ? Promise.resolve(connection)
      : this.profilesQueue.enqueue(profile.name, () => this.connect(profile, signal), signal);
  }

  private get downloadsRoot(): string {
    return path.join(path.dirname(this.dbPath), "browser-downloads");
  }

  /** Manager lifetime, tab lifetime, then any extra signals, in that order. */
  private tabSignal(tab: BrowserTab, ...extra: (AbortSignal | undefined)[]): AbortSignal {
    return AbortSignal.any([this.lifetime.signal, tab.lifetime.signal, ...extra.filter((s): s is AbortSignal => s !== undefined)]);
  }

  /** Resolves a scoped ref to its live, open tab; refKey includes the connection epoch and is never reused. */
  private liveTabForRef(connection: Connection, owner: string, ref: string, expectedTabId?: string) {
    const scoped = parseScopedRef(ref);
    const tab = scoped && [...connection.tabs.values()].find(
      (candidate) => candidate.kind === "live" && !candidate.page.isClosed() && candidate.refKey === scoped.refKey,
    );
    if (tab?.kind !== "live" || !scoped) throw staleRef(ref);
    if (tab.owner !== owner) throw new Error(`Browser ref ${ref} belongs to another session`);
    if (expectedTabId !== undefined && tab.id !== expectedTabId) {
      throw new Error(`Browser ref ${ref} belongs to a different tab than ${expectedTabId}`);
    }
    return { tab, scoped };
  }

  private async runTab<T>(
    tab: BrowserTab,
    signal: AbortSignal | undefined,
    run: (signal: AbortSignal, holdLane: (pending: Promise<unknown>) => void) => Promise<T>,
  ): Promise<T> {
    if (tab.dialog) throw dialogPending(tab.id);
    const interrupt = new AbortController();
    const waiter = new AbortController();
    tab.queuedWaiters.add(waiter);
    const queueSignal = this.tabSignal(tab, interrupt.signal, waiter.signal, signal);
    const actionSignal = this.tabSignal(tab, interrupt.signal, signal);
    // Keep the lane occupied until the actual command settles, even if the caller is already cancelled.
    try {
      return await this.tabsQueue.enqueue(`tab:${tab.refKey}`, async (hold) => {
        tab.queuedWaiters.delete(waiter);
        if (tab.dialog) throw dialogPending(tab.id);
        tab.interrupt = interrupt;
        try { return await run(actionSignal, hold); }
        finally { tab.interrupt = undefined; }
      }, queueSignal);
    } finally {
      tab.queuedWaiters.delete(waiter);
    }
  }

  async withTab<T>(owner: string, name: string | undefined, id: string | undefined, signal: AbortSignal | undefined,
    run: (tab: BrowserTab, signal: AbortSignal, holdLane: (pending: Promise<unknown>) => void) => Promise<T>): Promise<T> {
    const connection = await this.connectionFor(this.profile(name), signal);
    const tab = this.select(connection, owner, id);
    return this.runTab(tab, signal, (actionSignal, holdLane) => run(tab, actionSignal, holdLane));
  }

  async withRef<T>(owner: string, name: string | undefined, id: string | undefined, ref: string,
    signal: AbortSignal | undefined, run: (tab: BrowserTab, signal: AbortSignal, pwRef: string, holdLane: (pending: Promise<unknown>) => void) => Promise<T>): Promise<T> {
    const connection = await this.connectionFor(this.profile(name), signal);
    this.requireOpenOwner(owner);
    const { tab, scoped } = this.liveTabForRef(connection, owner, ref, id);
    return this.runTab(tab, signal, (actionSignal, holdLane) =>
      run(tab, actionSignal, currentSnapshotRef(tab, ref, scoped), holdLane));
  }

  async withTabBatch<T>(
    owner: string,
    name: string | undefined,
    id: string | undefined,
    refs: readonly string[],
    signal: AbortSignal | undefined,
    run: (
      tab: BrowserTab,
      stepSignal: AbortSignal,
      validateRef: (ref: string) => string,
      holdLane: (pending: Promise<unknown>) => void,
    ) => Promise<T>,
  ): Promise<T> {
    const connection = await this.connectionFor(this.profile(name), signal);
    this.requireOpenOwner(owner);
    let resolvedTab: BrowserTab | undefined = id !== undefined ? this.select(connection, owner, id) : undefined;
    for (const ref of refs) {
      const { tab: matched } = this.liveTabForRef(connection, owner, ref, resolvedTab?.id);
      resolvedTab ??= matched;
    }
    const tab = resolvedTab ?? this.select(connection, owner, undefined);
    if (tab.dialog) throw dialogPending(tab.id);
    const validateRef = (ref: string): string => {
      const scoped = parseScopedRef(ref);
      if (!scoped) throw staleRef(ref);
      if (tab.refKey !== scoped.refKey) {
        // Throws stale/another-session/different-tab for any ref outside this tab.
        this.liveTabForRef(connection, owner, ref, tab.id);
        throw new Error(`Browser ref ${ref} belongs to a different tab than ${tab.id}`);
      }
      return currentSnapshotRef(tab, ref, scoped);
    };
    const interrupt = new AbortController();
    const stepSignal = this.tabSignal(tab, interrupt.signal, signal);
    // Pre-start caller cancellation aborts queue admission; once inside the lane,
    // the batch loop observes stepSignal and returns exact completed-prefix receipts.
    let started = false;
    const queueCancel = new AbortController();
    tab.queuedWaiters.add(queueCancel);
    const onCallerAbort = () => { if (!started) queueCancel.abort(signal?.reason); };
    if (signal) {
      if (signal.aborted) queueCancel.abort(signal.reason);
      else signal.addEventListener("abort", onCallerAbort, { once: true });
    }
    const queueSignal = this.tabSignal(tab, queueCancel.signal);
    try {
      return await this.tabsQueue.enqueue(`tab:${tab.refKey}`, async (hold) => {
        started = true;
        tab.queuedWaiters.delete(queueCancel);
        signal?.removeEventListener("abort", onCallerAbort);
        if (tab.dialog) throw dialogPending(tab.id);
        if (tab.kind !== "live" || tab.page.isClosed()) {
          throw new Error(`Browser tab ${tab.id} closed`);
        }
        // Validate every ref against the tab's current revision and latestRefs
        // inside the tab lock BEFORE step 1 mutates the document.
        for (const ref of refs) validateRef(ref);
        tab.interrupt = interrupt;
        try { return await run(tab, stepSignal, validateRef, hold); }
        finally { tab.interrupt = undefined; }
      }, queueSignal);
    } finally {
      tab.queuedWaiters.delete(queueCancel);
      signal?.removeEventListener("abort", onCallerAbort);
    }
  }

  async focus(owner: string, id?: string, name?: string, signal?: AbortSignal) {
    const profile = this.profile(name);
    const connection = await this.connectionFor(profile, signal);
    const tab = this.select(connection, owner, id);
    return this.runTab(tab, signal, async (actionSignal) => {
      await tab.page.bringToFront();
      actionSignal.throwIfAborted();
      this.setActive(connection, tab);
      this.saveTabs(profile, connection);
      return { targetId: tab.id, url: tab.page.url() };
    });
  }

  private async dismiss(tab: BrowserTab): Promise<void> {
    if (!tab.dialog) return;
    await this.settle(tab.dialog.dismiss()).catch(() => undefined);
  }

  async dialog(owner: string, id: string | undefined, name: string | undefined, accept: boolean | undefined,
    promptText: string | undefined, signal?: AbortSignal) {
    const connection = await this.connectionFor(this.profile(name), signal);
    const tab = this.select(connection, owner, id);
    // Dialog resolution cannot sit behind the operation that opened the modal.
    return this.tabsQueue.enqueue(`dialog:${tab.refKey}`, async () => {
      const pending = tab.dialog;
      const dialog = describeDialog(pending);
      if (pending && accept !== undefined) {
        if (accept) await pending.accept(promptText);
        else await pending.dismiss();
        if (tab.dialog === pending) tab.dialog = undefined;
      }
      return { targetId: tab.id, dialog };
    }, this.tabSignal(tab, signal));
  }

  close(owner: string, id?: string, name?: string, signal?: AbortSignal) {
    const profile = this.profile(name);
    return this.profilesQueue.enqueue(profile.name, async () => {
      const connection = await this.connect(profile, signal);
      signal?.throwIfAborted();
      const failed = id ? connection.tabs.get(id) : undefined;
      const tab = failed?.kind === "closeFailed" && failed.owner === owner ? failed : this.select(connection, owner, id);
      await this.closeTab(profile, connection, tab, this.signal(signal));
      return { targetId: tab.id };
    }, signal);
  }

  private async closeTab(profile: BrowserProfile, connection: Connection, tab: BrowserTab, signal = this.lifetime.signal): Promise<void> {
    tab.kind = "closing";
    tab.lifetime.abort(new Error(`Browser tab ${tab.id} closing`));
    try {
      this.saveTabs(profile, connection);
      await raceAbort(this.dismiss(tab), signal, () => signal.reason);
      if (!tab.page.isClosed()) {
        await raceAbort(this.settle(tab.page.close()), signal, () => signal.reason);
      }
      if (!connection.browser.isConnected() || !tab.page.isClosed()) throw new Error(`Browser tab ${tab.id} did not close`);
      this.retire(connection, tab);
    } finally {
      if (tab.kind === "closing") tab.kind = "closeFailed";
      this.saveTabs(profile, connection);
    }
  }

  closeSession(owner: string, name?: string, signal?: AbortSignal): Promise<void> {
    const profile = this.profile(name);
    const lifecycle = this.signal(signal);
    return this.profilesQueue.enqueue(profile.name, async () => {
      if (!this.attached(profile)) {
        const records = this.recordedTabs(profile);
        if (!records.some((tab) => tab.owner === owner)) return;
        this.persist(profile, records.map((tab) => tab.owner === owner ? { ...tab, close: true, active: false } : tab));
        if (!await endpointReady(profile.cdpUrl, lifecycle)) return;
      }
      const connection = await this.connect(profile, lifecycle);
      const owned = [...connection.tabs.values()].filter((tab) => tab.owner === owner);
      if (!owned.length) return;
      const tabs = owned.flatMap((tab) => {
        if (tab.kind === "unresolved") { tab.close = true; return []; }
        tab.kind = "closeFailed";
        return [tab];
      });
      this.saveTabs(profile, connection);
      const outcomes = await Promise.allSettled(tabs.map((tab) => this.closeTab(profile, connection, tab, lifecycle)));
      await this.restoreTabs(profile, connection, lifecycle);
      const failure = outcomes.find((outcome) => outcome.status === "rejected");
      if (failure) throw failure.reason;
    }, lifecycle);
  }

  async endSession(owner: string): Promise<void> {
    if (this.disposed) return;
    let pending = this.pendingEnds.get(owner);
    if (pending?.drain) return pending.drain;
    if (!pending) this.pendingEnds.set(owner, pending = {});
    const obligation = pending;
    // Fence admission first, even if SQLite cannot record the tombstone yet.
    obligation.drain = Promise.resolve().then(async () => {
      this.persistEnd(owner);
      const drains = [...this.configured.values()].flatMap((profile) => {
        const tabs = this.attached(profile)?.tabs.values() ?? this.recordedTabs(profile);
        return [...tabs].some((tab) => tab.owner === owner) ? [this.closeSession(owner, profile.name)] : [];
      });
      const outcomes = await Promise.allSettled(drains);
      const failures = outcomes.flatMap((outcome) => outcome.status === "rejected" ? [outcome.reason] : []);
      if (failures.length) throw new AggregateError(failures, `Could not close all browser tabs for ${owner}`);
      this.pendingEnds.delete(owner);
    }).finally(() => { obligation.drain = undefined; });
    const reason = new Error(`Browser session ended: ${owner}`);
    for (const opening of this.openingTabs.get(owner) ?? []) opening.abort(reason);
    for (const profile of this.configured.values()) {
      const connection = this.attached(profile);
      if (!connection) continue;
      connection.owners.delete(owner);
      for (const tab of connection.tabs.values()) {
        if (tab.owner === owner && tab.kind !== "unresolved") tab.lifetime.abort(reason);
      }
    }
    return obligation.drain;
  }

  private persistEnd(owner: string): void {
    this.db.prepare("INSERT OR IGNORE INTO browser_ended_owner (owner) VALUES (?)").run(owner);
  }

  snapshot(owner: string, id: string | undefined, name: string | undefined,
    selector: string | undefined, diff = true, signal?: AbortSignal) {
    return this.withTab(owner, name, id, signal, async (tab, actionSignal) => {
      const { page, revision } = tab;
      const options = { mode: "ai", signal: actionSignal } as const;
      // ariaSnapshot can replace Playwright's ref lookup before failing or being aborted.
      tab.latestRefs.clear();
      const snapshot = selector === undefined ? await page.ariaSnapshot(options) : await page.locator(selector).ariaSnapshot(options);
      actionSignal.throwIfAborted();
      if (revision !== tab.revision) throw new Error("Page navigated while taking a snapshot; retry");
      const current = scopeRefs(snapshot, `${tab.refKey}g${revision}`);
      const baseline = diff ? tab.snapshotBaselines.get(selector) : undefined;
      const text = baseline === undefined ? current.text : lineDiff(baseline, current.text, this.cfg.maxDiffCells);
      tab.snapshotBaselines.delete(selector);
      tab.snapshotBaselines.set(selector, current.text);
      const { maxBaselines } = this.cfg;
      if (maxBaselines && tab.snapshotBaselines.size > maxBaselines) tab.snapshotBaselines.delete(tab.snapshotBaselines.keys().next().value);
      tab.latestRefs = current.refs;
      return text;
    });
  }

  dispose(): Promise<void> {
    if (!this.disposal) {
      this.disposed = true;
      this.disposal = Promise.resolve().then(() => this.shutdown());
      this.lifetime.abort(new Error("Browser manager shutting down"));
    }
    return this.disposal;
  }

  private async shutdown(): Promise<void> {
    const outcomes = await Promise.allSettled([...this.configured.values()].map((profile) => this.disconnect(profile)));
    await Promise.allSettled([...this.pendingEnds.values()].map(({ drain }) => drain));
    // A failed end remains fenced in memory until its durable obligation can be written.
    for (const owner of this.pendingEnds.keys()) {
      try { this.persistEnd(owner); }
      catch (error) { console.error("[browser] could not persist ended session:", error); }
    }
    this.stateDb?.close();
    this.stateDb = undefined;
    for (const outcome of outcomes) {
      if (outcome.status === "rejected") console.error("[browser] shutdown failed:", outcome.reason);
    }
  }
}
