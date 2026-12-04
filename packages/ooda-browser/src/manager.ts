import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { access, mkdir, mkdtemp, open, rm, rmdir, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";
import { chromium, type Browser, type BrowserContext, type Dialog, type Download, type Page, type Request } from "playwright-core";
import { lineDiff, scopeRefs } from "./snapshot.ts";

interface BrowserConfig {
  mode: "managed-main" | "attach";
  defaultProfile: string;
  executablePath?: string;
  headless: boolean;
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
  const { mode = "managed-main", headless = false } = input;
  if (mode !== "managed-main" && mode !== "attach") throw new Error("Invalid browser mode");
  if (typeof headless !== "boolean") throw new Error("Invalid browser headless setting");
  const profiles = Object.fromEntries(Object.entries(object(input.profiles)).map(([name, value]) => {
    const { cdpPort, cdpUrl, userDataDir } = object(value);
    if (cdpPort != null && typeof cdpPort !== "number") throw new Error(`Invalid CDP port for browser profile ${name}`);
    return [name, { cdpPort: cdpPort ?? undefined, cdpUrl: optionalString(cdpUrl, "cdpUrl"), userDataDir: optionalString(userDataDir, "userDataDir") }];
  }));
  return { mode, headless, defaultProfile: optionalString(input.defaultProfile, "defaultProfile") ?? "main", executablePath: optionalString(input.executablePath, "executablePath"), profiles };
}

function expandHome(input: string): string {
  if (input === "~") return os.homedir();
  return input.startsWith("~/") ? path.join(os.homedir(), input.slice(2)) : input;
}

function abortable<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return operation;
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason);
    operation.then(resolve, reject).finally(() => signal.removeEventListener("abort", abort));
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
  });
}

class Queue {
  private readonly tails = new Map<string, Promise<unknown>>();

  enqueue<T>(key: string, run: () => Promise<T>, signal?: AbortSignal): Promise<T> {
    const result = (this.tails.get(key) ?? Promise.resolve()).catch(() => undefined).then(() => {
      signal?.throwIfAborted();
      return run();
    });
    this.tails.set(key, result);
    return abortable(result.finally(() => {
      if (this.tails.get(key) === result) this.tails.delete(key);
    }), signal);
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
const startupTimeoutMs = 15_000;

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

async function endpointReady(url: string): Promise<boolean> {
  try {
    const endpoint = new URL(url);
    if (endpoint.protocol === "ws:" || endpoint.protocol === "wss:") {
      endpoint.protocol = endpoint.protocol === "ws:" ? "http:" : "https:";
      endpoint.pathname = "/";
    }
    endpoint.pathname = endpoint.pathname.replace(/\/$/, "") + "/json/version";
    // A listening devtools endpoint is sufficient; never launch in response to an attach failure.
    const res = await fetch(endpoint, { signal: AbortSignal.timeout(800) });
    if (!res.ok) return false;
    const version: { webSocketDebuggerUrl?: unknown } | null = await res.json();
    return typeof version?.webSocketDebuggerUrl === "string";
  } catch {
    return false;
  }
}

interface Launch {
  child: ChildProcess;
  exited: Promise<void>;
  done: boolean;
  error?: Error;
}

function launchChrome(executable: string, args: string[]): Launch {
  const child = spawn(executable, [...args, "about:blank"], { stdio: "ignore" });
  const launch: Launch = { child, exited: Promise.resolve(), done: false };
  launch.exited = new Promise((resolve) => {
    child.once("error", (error) => { launch.error = error; });
    child.once("close", () => { launch.done = true; resolve(); });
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

type Diagnostic = { type: string; text: string; timestamp: number } | {
  type: "requestfailed" | "http-error"; url: string; method: string;
  status: number | null; failure: string | null; timestamp: number;
};

interface SavedDownload {
  filename: string;
  url: string;
  timestamp: number;
  path?: string;
  failure?: string;
}

interface BrowserTab {
  id: string;
  owner: string;
  page: Page;
  refKey: string;
  revision: number;
  lifetime: AbortController;
  latestRefs: Set<string>;
  snapshotBaselines: Map<string | undefined, string>;
  dialog?: Dialog;
  interrupt?: AbortController;
  messages: Diagnostic[];
  downloads: SavedDownload[];
}

interface TabRecord { id: string; owner: string; active: boolean }

interface Connection {
  browser: Browser;
  context: BrowserContext;
  epoch: number;
  tabs: Map<string, BrowserTab>;
  tabsByPage: WeakMap<Page, BrowserTab>;
  active: Map<string, string>;
  unresolved: Map<string, TabRecord>;
  downloads: Set<Promise<void>>;
  artifactsDir?: string;
}

function boundedPush<T>(entries: T[], entry: T, limit: number): void {
  entries.push(entry);
  if (entries.length > limit) entries.shift();
}

function diagnosticUrl(value: string): string {
  const url = new URL(value);
  return /^https?:$/.test(url.protocol) ? `${url.origin}${url.pathname}`.slice(0, 2048) : url.protocol;
}

function describeDialog(dialog?: Dialog) {
  return dialog ? { type: dialog.type(), message: dialog.message(), defaultValue: dialog.defaultValue() } : null;
}

function dialogPending(id: string): Error {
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

async function targetId(context: BrowserContext, page: Page): Promise<string> {
  const cdp = await context.newCDPSession(page);
  try {
    const { targetInfo } = await cdp.send("Target.getTargetInfo");
    return targetInfo.targetId;
  } finally {
    await cdp.detach().catch(() => undefined);
  }
}

export class BrowserManager {
  private readonly cfg: BrowserConfig;
  private readonly dbPath: string;
  private stateDb?: DatabaseSync;
  private readonly configured: Map<string, BrowserProfile>;
  private readonly profilesQueue = new Queue();
  private readonly tabsQueue = new Queue();
  private readonly connections = new Map<string, Connection>();
  private readonly launches = new Map<string, Launch>();
  private nextEpoch = 1;
  private nextTab = 1;
  private readonly refNamespace = randomUUID().slice(0, 18);
  private readonly lifetime = new AbortController();
  private disposed = false;

  constructor(input: Record<string, unknown>, dbPath: string) {
    this.cfg = parseConfig(input);
    this.dbPath = dbPath;
    this.configured = resolveProfiles(this.cfg);
  }

  private get db(): DatabaseSync {
    if (!this.stateDb) {
      const db = new DatabaseSync(this.dbPath);
      try {
        db.exec(`
          PRAGMA busy_timeout = 5000;
          CREATE TABLE IF NOT EXISTS browser_state (
            profile TEXT PRIMARY KEY NOT NULL,
            pid INTEGER,
            cdp_url TEXT,
            user_data_dir TEXT,
            owned_tabs_json TEXT NOT NULL DEFAULT '[]',
            updated_at INTEGER NOT NULL
          );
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

  async status(name?: string) {
    const profile = this.profile(name);
    const connected = this.connections.get(profile.name)?.browser.isConnected() ?? false;
    return {
      mode: this.cfg.mode, profile: profile.name, userDataDir: profile.userDataDir,
      cdpPort: profile.cdpPort, cdpUrl: profile.cdpUrl, connected,
      running: connected || await endpointReady(profile.cdpUrl),
      pid: this.launches.get(profile.name)?.child.pid ?? null,
    };
  }

  private persist(profile: BrowserProfile, tabs: TabRecord[]): void {
    this.db.prepare(`
      INSERT INTO browser_state (profile, pid, cdp_url, user_data_dir, owned_tabs_json, updated_at)
      VALUES (?, ?, ?, ?, ?, ?)
      ON CONFLICT(profile) DO UPDATE SET pid = excluded.pid, cdp_url = excluded.cdp_url,
        user_data_dir = excluded.user_data_dir, owned_tabs_json = excluded.owned_tabs_json, updated_at = excluded.updated_at
    `).run(profile.name, this.launches.get(profile.name)?.child.pid ?? null, profile.cdpUrl,
      profile.userDataDir, JSON.stringify(tabs), Date.now());
  }

  private async connect(profile: BrowserProfile): Promise<Connection> {
    if (this.disposed) throw new Error("Browser manager is not available");
    const current = this.connections.get(profile.name);
    if (current?.browser.isConnected()) return current;
    let artifactsDir: string | undefined;
    let browser: Browser | undefined;
    try {
      if (profile.launchLocal) {
        const downloadsDir = path.join(path.dirname(this.dbPath), "browser-downloads");
        await mkdir(downloadsDir, { recursive: true, mode: 0o700 });
        artifactsDir = await mkdtemp(path.join(downloadsDir, ".staging-"));
      }
      browser = await this.connectBrowser(profile, artifactsDir);
      const context = browser.contexts()[0];
      if (!context) throw new Error(`Browser profile ${profile.name} has no persistent context`);
      const connection: Connection = {
        browser, context, artifactsDir, epoch: this.nextEpoch++, tabs: new Map(), tabsByPage: new WeakMap(), active: new Map(),
        unresolved: new Map(), downloads: new Set(),
      };
      context.on("page", (page) => {
        // Playwright's opener() returns null after the parent closes, even if it opened this page.
        const openerPromise = page.opener().catch(() => null);
        void this.profilesQueue.enqueue(profile.name, async () => {
          if (!this.isCurrent(profile, connection) || this.disposed) return;
          const opener = await openerPromise;
          const parent = opener && connection.tabsByPage.get(opener);
          if (!parent || page.isClosed()) return;
          if (parent.lifetime.signal.aborted) {
            await page.close();
            return;
          }
          const id = await targetId(context, page);
          if (!this.isCurrent(profile, connection) || page.isClosed() || connection.tabs.has(id)) return;
          if (parent.lifetime.signal.aborted) {
            await page.close();
            return;
          }
          this.track(profile, connection, id, page, parent.owner);
          if (!connection.active.has(parent.owner)) connection.active.set(parent.owner, id);
          this.saveTabs(profile, connection);
        }).catch((error) => {
          if (!page.isClosed() && this.isCurrent(profile, connection)) console.warn("[browser] could not track popup:", error);
        });
      });
      const stored = this.db.prepare("SELECT cdp_url, user_data_dir, owned_tabs_json FROM browser_state WHERE profile = ?").get(profile.name);
      if (stored?.cdp_url === profile.cdpUrl && stored.user_data_dir === profile.userDataDir && typeof stored.owned_tabs_json === "string") {
        const records: unknown = JSON.parse(stored.owned_tabs_json);
        if (Array.isArray(records)) {
          // The pilot stored unscoped IDs. Never assign an unknown owner's tab to a session.
          for (const record of records) {
            if (record && typeof record.id === "string" && typeof record.owner === "string") {
              connection.unresolved.set(record.id, { id: record.id, owner: record.owner, active: record.active === true });
            }
          }
        }
        await this.restoreTabs(profile, connection);
      }
      if (!browser.isConnected()) throw new Error(`Lost CDP connection for profile ${profile.name}`);
      this.saveTabs(profile, connection);
      this.connections.set(profile.name, connection);
      browser.once("disconnected", () => {
        if (this.connections.get(profile.name) !== connection) return;
        this.connections.delete(profile.name);
        this.stopTabWork(connection);
        void this.cleanArtifacts(connection).catch((error) => console.warn("[browser] artifact cleanup failed:", error));
      });
      return connection;
    } catch (error) {
      if (artifactsDir && browser?.isConnected()) await this.restoreDownloadBehavior(browser).catch(() => undefined);
      await browser?.close().catch(() => undefined);
      if (artifactsDir) await this.removeEmptyArtifacts(artifactsDir);
      throw error;
    }
  }

  private isCurrent(profile: BrowserProfile, connection: Connection): boolean {
    return this.connections.get(profile.name) === connection && connection.browser.isConnected();
  }

  private async restoreTabs(profile: BrowserProfile, connection: Connection): Promise<void> {
    if (!connection.unresolved.size) return;
    const { context } = connection;
    let incomplete = false;
    await Promise.all(context.pages().map(async (page) => {
      if ([...connection.tabs.values()].some((tab) => tab.page === page)) return;
      const id = await targetId(context, page).catch(() => undefined);
      if (page.isClosed()) return;
      if (!id) { incomplete = true; return; }
      const record = connection.unresolved.get(id);
      if (!record) return;
      this.track(profile, connection, id, page, record.owner);
      if (record.active || !connection.active.has(record.owner)) connection.active.set(record.owner, id);
    }));
    if (!incomplete && connection.browser.isConnected()) connection.unresolved.clear();
  }

  private async connectBrowser(profile: BrowserProfile, artifactsDir?: string): Promise<Browser> {
    if (!profile.launchLocal || await endpointReady(profile.cdpUrl)) {
      return this.attach(profile, artifactsDir);
    }
    const existing = this.launches.get(profile.name);
    let launch = existing?.done ? undefined : existing;
    if (!launch) {
      const executable = await chromeExecutable(this.cfg);
      await mkdir(profile.userDataDir, { recursive: true });
      if (await endpointReady(profile.cdpUrl)) {
        return this.attach(profile, artifactsDir);
      }
      launch = launchChrome(executable, [...chromeArgs(profile), ...(this.cfg.headless ? ["--headless=new"] : [])]);
      this.launches.set(profile.name, launch);
      const owned = launch;
      void owned.exited.then(() => {
        if (this.launches.get(profile.name) === owned) this.launches.delete(profile.name);
      });
    }
    try {
      const deadline = Date.now() + startupTimeoutMs;
      while (Date.now() < deadline) {
        if (await endpointReady(profile.cdpUrl)) {
          return await this.attach(profile, artifactsDir);
        }
        if (launch.done) {
          const reason = launch.child.signalCode ?? `exit ${launch.child.exitCode}`;
          throw launch.error ?? new Error(`Chrome exited before CDP was ready for ${profile.name} (${reason})`);
        }
        await delay(100);
      }
      throw new Error(`Chrome CDP did not become ready at ${profile.cdpUrl}`);
    } catch (error) {
      await stopChrome(launch);
      throw error;
    }
  }

  private attach(profile: BrowserProfile, artifactsDir?: string): Promise<Browser> {
    // Download behavior is browser-wide. Leave it untouched on external profiles.
    return chromium.connectOverCDP(profile.cdpUrl, {
      timeout: startupTimeoutMs, ...(artifactsDir ? { artifactsDir } : { noDefaults: true }),
    });
  }

  private async restoreDownloadBehavior(browser: Browser): Promise<void> {
    const cdp = await browser.newBrowserCDPSession();
    try {
      await cdp.send("Browser.setDownloadBehavior", { behavior: "default" }, { timeout: 2000 });
    } finally {
      await cdp.detach().catch(() => undefined);
    }
  }

  private saveTabs(profile: BrowserProfile, connection: Connection): void {
    this.persist(profile, [...connection.unresolved.values(), ...[...connection.tabs.values()].map(({ id, owner }) => ({
      id, owner, active: connection.active.get(owner) === id,
    }))]);
  }

  private track(profile: BrowserProfile, connection: Connection, id: string, page: Page, owner: string): BrowserTab {
    const tab: BrowserTab = {
      id, page, owner, revision: 0, lifetime: new AbortController(), latestRefs: new Set(), snapshotBaselines: new Map(),
      messages: [], downloads: [],
      refKey: `t${this.refNamespace}.${connection.epoch}.${this.nextTab++}`,
    };
    connection.unresolved.delete(id);
    connection.tabs.set(id, tab);
    // Keep ownership available to already-captured popups even after the parent is retired.
    connection.tabsByPage.set(page, tab);
    page.setDefaultTimeout(10_000);
    const invalidateRefs = () => {
      tab.revision++;
      tab.latestRefs.clear();
      tab.snapshotBaselines.clear();
    };
    page.on("framenavigated", invalidateRefs);
    page.on("framedetached", invalidateRefs);
    const timestamp = () => Math.max(Date.now(), (tab.messages.at(-1)?.timestamp ?? 0) + 1);
    const recordMessage = (type: string, text: string) => {
      boundedPush(tab.messages, { type, text: text.slice(0, 4096), timestamp: timestamp() }, 100);
    };
    page.on("console", (message) => recordMessage(message.type(), message.text()));
    page.on("pageerror", (error) => recordMessage("error", error.message));
    const recordRequest = (type: "requestfailed" | "http-error", request: Request, status: number | null) => {
      boundedPush(tab.messages, {
        type, url: diagnosticUrl(request.url()), method: request.method(), status,
        failure: request.failure()?.errorText.slice(0, 512) ?? null, timestamp: timestamp(),
      }, 100);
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
      tab.interrupt?.abort(dialogPending(id));
    });
    page.on("dialogclosed", (dialog) => { if (tab.dialog === dialog) tab.dialog = undefined; });
    if (connection.artifactsDir) page.on("download", (download) => {
      if (this.disposed || tab.lifetime.signal.aborted) return;
      const saved = this.saveDownload(tab, download);
      connection.downloads.add(saved);
      void saved.finally(() => connection.downloads.delete(saved));
    });
    const retireTab = () => {
      tab.lifetime.abort(new Error(`Browser tab ${id} closed or disconnected`));
      if (connection.tabs.get(id) !== tab) return;
      if (!connection.tabs.delete(id)) return;
      if (connection.active.get(owner) === id) {
        const next = [...connection.tabs.values()].find((candidate) => candidate.owner === owner);
        if (next) connection.active.set(owner, next.id);
        else connection.active.delete(owner);
      }
      // Playwright emits page close events on disconnect too; only persist a real target close/crash.
      setImmediate(() => {
        if (this.connections.get(profile.name) === connection && connection.browser.isConnected()) {
          try { this.saveTabs(profile, connection); }
          catch (error) { console.warn("[browser] could not save tab close:", error); }
        }
      });
    };
    page.once("close", retireTab);
    page.once("crash", retireTab);
    return tab;
  }

  private async saveDownload(tab: BrowserTab, download: Download): Promise<void> {
    const filename = safeFilename(download.suggestedFilename());
    const entry = { filename, url: diagnosticUrl(download.url()), timestamp: Date.now() };
    const owner = tab.owner === "." || tab.owner === ".." ? tab.owner.replaceAll(".", "%2E") : encodeURIComponent(tab.owner);
    const dir = path.join(path.dirname(this.dbPath), "browser-downloads", owner);
    let destination: string | undefined;
    try {
      await mkdir(dir, { recursive: true, mode: 0o700 });
      destination = await reserveDownloadPath(dir, filename);
      await download.saveAs(destination);
      boundedPush(tab.downloads, { ...entry, filename: path.basename(destination), path: destination }, 25);
    } catch (error) {
      if (destination) await rm(destination, { force: true }).catch(() => undefined);
      boundedPush(tab.downloads, { ...entry, failure: error instanceof Error ? error.message : String(error) }, 25);
    } finally {
      await download.delete().catch(() => undefined);
    }
  }

  private stopTabWork(connection: Connection): void {
    for (const tab of connection.tabs.values()) tab.lifetime.abort(new Error("Browser disconnected"));
  }

  private async cleanArtifacts(connection: Connection): Promise<void> {
    if (!connection.artifactsDir) return;
    await abortable(Promise.allSettled(connection.downloads), AbortSignal.timeout(1500)).catch(() => undefined);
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
      await this.connect(profile);
      return this.status(profile.name);
    }, signal);
  }

  private disconnect(name: string): Promise<void> {
    const profile = this.profile(name);
    return this.profilesQueue.enqueue(profile.name, async () => {
      const owned = this.launches.get(profile.name);
      const connection = this.connections.get(profile.name);
      if (connection) this.connections.delete(profile.name);
      try {
        if (connection) {
          this.stopTabWork(connection);
          await Promise.all([...connection.tabs.values()].map((tab) => this.dismiss(tab)));
        }
        if (owned && connection?.browser.isConnected()) {
          // Ask Chrome to exit cleanly via CDP first so Cookies/LocalStorage flush to disk before SIGTERM.
          try {
            const cdp = await connection.browser.newBrowserCDPSession();
            await Promise.race([cdp.send("Browser.close"), delay(1500, undefined, { ref: false })]);
            await Promise.race([owned.exited, delay(2000, undefined, { ref: false })]);
          } catch { /* fall through to stopChrome */ }
        }
        if (owned) await stopChrome(owned);
      } finally {
        if (!owned && connection?.artifactsDir && connection.browser.isConnected()) {
          await this.restoreDownloadBehavior(connection.browser).catch(() => undefined);
        }
        await connection?.browser.close().catch(() => undefined);
        if (connection) await this.cleanArtifacts(connection);
        if (owned) this.persist(profile, []);
      }
    });
  }

  async tabs(owner: string, name?: string, signal?: AbortSignal) {
    const profile = this.profile(name);
    const state = await this.profilesQueue.enqueue(profile.name, async () => {
      const connection = await this.connect(profile);
      if (connection.unresolved.size) {
        await this.restoreTabs(profile, connection);
        this.saveTabs(profile, connection);
      }
      return { tabs: [...connection.tabs.values()].filter((tab) => tab.owner === owner), active: connection.active.get(owner) };
    }, signal);
    return Promise.all(state.tabs.map(async ({ id, page, dialog }) => ({
      targetId: id, url: page.url(), active: id === state.active,
      ...(dialog && { dialog: describeDialog(dialog) }),
      title: dialog ? "" : await abortable(page.title(), AbortSignal.any([
        AbortSignal.timeout(500), this.lifetime.signal, ...(signal ? [signal] : []),
      ])).catch(() => { signal?.throwIfAborted(); return ""; }),
    })));
  }

  async open(owner: string, url = "about:blank", name?: string, signal?: AbortSignal) {
    const profile = this.profile(name);
    const tab = await this.profilesQueue.enqueue(profile.name, async () => {
      const connection = await this.connect(profile);
      signal?.throwIfAborted();
      return this.openTab(profile, connection, owner, signal);
    }, signal);
    return this.navigateTab(tab, url, signal);
  }

  private async openTab(profile: BrowserProfile, connection: Connection, owner: string, signal?: AbortSignal) {
    const page = await connection.context.newPage();
    try {
      const id = await targetId(connection.context, page);
      signal?.throwIfAborted();
      const tab = this.track(profile, connection, id, page, owner);
      connection.active.set(owner, id);
      this.saveTabs(profile, connection);
      return tab;
    } catch (error) {
      await page.close().catch(() => undefined);
      throw error;
    }
  }

  async navigate(owner: string, url: string, id?: string, name?: string, signal?: AbortSignal) {
    const profile = this.profile(name);
    const connection = await this.connectionFor(profile, signal);
    if (id || connection.active.has(owner)) return this.navigateTab(this.select(connection, owner, id), url, signal);
    const tab = await this.profilesQueue.enqueue(profile.name, async () => {
      const current = await this.connect(profile);
      signal?.throwIfAborted();
      return current.active.has(owner) ? this.select(current, owner, undefined) : this.openTab(profile, current, owner, signal);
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
    const selected = id ?? connection.active.get(owner);
    const tab = selected ? connection.tabs.get(selected) : undefined;
    if (tab?.owner !== owner || tab.page.isClosed()) throw new Error(id ? `Unknown browser tab: ${id}` : "No browser tab; use open first");
    return tab;
  }

  private connectionFor(profile: BrowserProfile, signal?: AbortSignal): Promise<Connection> {
    signal?.throwIfAborted();
    this.lifetime.signal.throwIfAborted();
    const connection = this.connections.get(profile.name);
    return connection?.browser.isConnected() ? Promise.resolve(connection)
      : this.profilesQueue.enqueue(profile.name, () => this.connect(profile), signal);
  }

  private runTab<T>(tab: BrowserTab, signal: AbortSignal | undefined, run: (signal: AbortSignal) => Promise<T>): Promise<T> {
    const interrupt = new AbortController();
    const actionSignal = AbortSignal.any([this.lifetime.signal, tab.lifetime.signal, interrupt.signal, ...(signal ? [signal] : [])]);
    // Keep the lane occupied until the actual command settles, even if the caller is already cancelled.
    return this.tabsQueue.enqueue(`tab:${tab.refKey}`, async () => {
      if (tab.dialog) throw dialogPending(tab.id);
      tab.interrupt = interrupt;
      try { return await run(actionSignal); }
      finally { tab.interrupt = undefined; }
    }, actionSignal);
  }

  async withTab<T>(owner: string, name: string | undefined, id: string | undefined, signal: AbortSignal | undefined,
    run: (tab: BrowserTab, signal: AbortSignal) => Promise<T>): Promise<T> {
    const connection = await this.connectionFor(this.profile(name), signal);
    const tab = this.select(connection, owner, id);
    return this.runTab(tab, signal, (actionSignal) => run(tab, actionSignal));
  }

  async withRef<T>(owner: string, name: string | undefined, id: string | undefined, ref: string,
    signal: AbortSignal | undefined, run: (tab: BrowserTab, signal: AbortSignal, pwRef: string) => Promise<T>): Promise<T> {
    const connection = await this.connectionFor(this.profile(name), signal);
    const stale = () => new Error(`Missing or stale browser ref ${ref}; take a new snapshot`);
    const match = /^(t[^_]+)g(\d+)_((?:f\d+)?e\d+)$/.exec(ref);
    const tab = match && [...connection.tabs.values()].find((candidate) => candidate.refKey === match[1]);
    if (!tab || !match) throw stale(); // refKey includes the connection epoch and is never reused.
    if (tab.owner !== owner) throw new Error(`Browser ref ${ref} belongs to another session`);
    if (id !== undefined && tab.id !== id) throw new Error(`Browser ref ${ref} belongs to a different tab than ${id}`);
    const pwRef = match[3];
    return this.runTab(tab, signal, (actionSignal) => {
      if (tab.revision !== Number(match[2]) || !tab.latestRefs.has(pwRef)) throw stale();
      return run(tab, actionSignal, pwRef);
    });
  }

  async focus(owner: string, id?: string, name?: string, signal?: AbortSignal) {
    const profile = this.profile(name);
    const connection = await this.connectionFor(profile, signal);
    const tab = this.select(connection, owner, id);
    return this.runTab(tab, signal, async (actionSignal) => {
      await tab.page.bringToFront();
      actionSignal.throwIfAborted();
      connection.active.set(owner, tab.id);
      this.saveTabs(profile, connection);
      return { targetId: tab.id, url: tab.page.url() };
    });
  }

  private async dismiss(tab: BrowserTab): Promise<void> {
    if (!tab.dialog) return;
    await abortable(tab.dialog.dismiss(), AbortSignal.timeout(1500)).catch(() => undefined);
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
    }, AbortSignal.any([this.lifetime.signal, tab.lifetime.signal, ...(signal ? [signal] : [])]));
  }

  close(owner: string, id?: string, name?: string, signal?: AbortSignal) {
    const profile = this.profile(name);
    return this.profilesQueue.enqueue(profile.name, async () => {
      const connection = await this.connect(profile);
      signal?.throwIfAborted();
      const tab = this.select(connection, owner, id);
      await this.closeTab(tab);
      this.saveTabs(profile, connection);
      return { targetId: tab.id };
    }, signal);
  }

  private async closeTab(tab: BrowserTab): Promise<void> {
    tab.lifetime.abort(new Error(`Browser tab ${tab.id} closing`));
    await this.dismiss(tab);
    if (!tab.page.isClosed()) await tab.page.close();
  }

  closeSession(owner: string, name?: string, signal?: AbortSignal): Promise<void> {
    const profile = this.profile(name);
    return this.profilesQueue.enqueue(profile.name, async () => {
      if (!this.connections.has(profile.name) && !await endpointReady(profile.cdpUrl)) return;
      const connection = await this.connect(profile);
      await this.restoreTabs(profile, connection);
      signal?.throwIfAborted();
      const tabs = [...connection.tabs.values()].filter((tab) => tab.owner === owner);
      const outcomes = await Promise.allSettled(tabs.map((tab) => this.closeTab(tab)));
      this.saveTabs(profile, connection);
      const failure = outcomes.find((outcome) => outcome.status === "rejected");
      if (failure) throw failure.reason;
    }, signal);
  }

  async closeSessionAllProfiles(owner: string): Promise<void> {
    if (this.disposed) return;
    const outcomes = await Promise.allSettled([...this.configured.keys()].map((name) => this.closeSession(owner, name)));
    const failures = outcomes.flatMap((outcome) => outcome.status === "rejected" ? [outcome.reason] : []);
    if (failures.length) throw new AggregateError(failures, `Could not close all browser tabs for ${owner}`);
  }

  snapshot(owner: string, id: string | undefined, name: string | undefined,
    selector: string | undefined, diff: boolean, signal?: AbortSignal) {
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
      const text = baseline === undefined ? current.text : lineDiff(baseline, current.text);
      tab.snapshotBaselines.delete(selector);
      tab.snapshotBaselines.set(selector, current.text);
      if (tab.snapshotBaselines.size > 16) tab.snapshotBaselines.delete(tab.snapshotBaselines.keys().next().value);
      tab.latestRefs = current.refs;
      return text;
    });
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    this.lifetime.abort(new Error("Browser manager shutting down"));
    const outcomes = await Promise.allSettled([...this.configured.keys()].map((name) => this.disconnect(name)));
    this.stateDb?.close();
    this.stateDb = undefined;
    for (const outcome of outcomes) {
      if (outcome.status === "rejected") console.error("[browser] shutdown failed:", outcome.reason);
    }
  }
}
