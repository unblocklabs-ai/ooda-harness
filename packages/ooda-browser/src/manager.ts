import { spawn, type ChildProcess } from "node:child_process";
import { constants } from "node:fs";
import { access, mkdir, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";
import { chromium, type Browser, type BrowserContext, type Page } from "playwright-core";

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

class ProfileQueue {
  private readonly tails = new Map<string, Promise<unknown>>();

  enqueue<T>(key: string, run: () => Promise<T>): Promise<T> {
    const result = (this.tails.get(key) ?? Promise.resolve()).catch(() => undefined).then(run);
    this.tails.set(key, result);
    return result.finally(() => {
      if (this.tails.get(key) === result) this.tails.delete(key);
    });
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

const interactiveRole = /^(button|link|textbox|combobox|checkbox|tab|menuitem|menuitemcheckbox|menuitemradio|radio|switch|searchbox|slider|spinbutton|option)(?= |:|$)(?: ("(?:[^"\\]|\\.)*"))?/;
type InteractiveRole = Extract<Parameters<Page["getByRole"]>[0], string>;

interface BrowserRef {
  role: InteractiveRole;
  name: string;
  nth: number;
  url: string;
}

interface BrowserTab {
  id: string;
  owner: string;
  page: Page;
  refs: Map<string, BrowserRef>;
  revision: number;
  nextRef: number;
  messages: Array<{ type: string; text: string }>;
}

interface Connection {
  browser: Browser;
  context: BrowserContext;
  epoch: number;
  tabs: Map<string, BrowserTab>;
  active: Map<string, string>;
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
  private readonly queue = new ProfileQueue();
  private readonly connections = new Map<string, Connection>();
  private readonly launches = new Map<string, Launch>();
  private nextEpoch = 1;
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

  private persist(profile: BrowserProfile, tabs: Array<{ id: string; owner: string; active: boolean }>): void {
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
    const browser = await this.connectBrowser(profile);
    const context = browser.contexts()[0];
    if (!context) {
      await browser.close();
      throw new Error(`Browser profile ${profile.name} has no persistent context`);
    }
    const connection: Connection = { browser, context, epoch: this.nextEpoch++, tabs: new Map(), active: new Map() };
    try {
      const stored = this.db.prepare("SELECT cdp_url, user_data_dir, owned_tabs_json FROM browser_state WHERE profile = ?").get(profile.name);
      if (stored?.cdp_url === profile.cdpUrl && stored.user_data_dir === profile.userDataDir && typeof stored.owned_tabs_json === "string") {
        const records: unknown = JSON.parse(stored.owned_tabs_json);
        const owners = new Map<string, { sessionId: string; active: boolean }>();
        if (Array.isArray(records)) {
          // The pilot stored unscoped IDs. Never assign an unknown owner's tab to a session.
          for (const record of records) {
            if (record && typeof record.id === "string" && typeof record.owner === "string") {
              owners.set(record.id, { sessionId: record.owner, active: record.active === true });
            }
          }
        }
        if (owners.size) {
          await Promise.all(context.pages().map(async (page) => {
            const id = await targetId(context, page).catch(() => undefined);
            const owner = id ? owners.get(id) : undefined;
            if (id && owner && !page.isClosed()) {
              this.track(profile, connection, id, page, owner.sessionId);
              if (owner.active || !connection.active.has(owner.sessionId)) connection.active.set(owner.sessionId, id);
            }
          }));
        }
      }
      if (!browser.isConnected()) throw new Error(`Lost CDP connection for profile ${profile.name}`);
      this.saveTabs(profile, connection);
      this.connections.set(profile.name, connection);
      browser.once("disconnected", () => {
        if (this.connections.get(profile.name) === connection) this.connections.delete(profile.name);
      });
      return connection;
    } catch (error) {
      await browser.close().catch(() => undefined);
      throw error;
    }
  }

  private async connectBrowser(profile: BrowserProfile): Promise<Browser> {
    if (!profile.launchLocal || await endpointReady(profile.cdpUrl)) {
      return this.attach(profile);
    }
    const existing = this.launches.get(profile.name);
    let launch = existing?.done ? undefined : existing;
    if (!launch) {
      const executable = await chromeExecutable(this.cfg);
      await mkdir(profile.userDataDir, { recursive: true });
      if (await endpointReady(profile.cdpUrl)) {
        return this.attach(profile);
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
          return await this.attach(profile);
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

  private attach(profile: BrowserProfile): Promise<Browser> {
    return chromium.connectOverCDP(profile.cdpUrl, { timeout: startupTimeoutMs, noDefaults: true });
  }

  private saveTabs(profile: BrowserProfile, connection: Connection): void {
    this.persist(profile, [...connection.tabs.values()].map(({ id, owner }) => ({
      id, owner, active: connection.active.get(owner) === id,
    })));
  }

  private track(profile: BrowserProfile, connection: Connection, id: string, page: Page, owner: string): BrowserTab {
    const tab: BrowserTab = { id, page, owner, refs: new Map(), nextRef: 1, revision: 0, messages: [] };
    connection.tabs.set(id, tab);
    page.setDefaultTimeout(10_000);
    page.on("framenavigated", (frame) => {
      if (frame !== page.mainFrame()) return;
      tab.revision++;
      tab.refs.clear();
    });
    const recordMessage = (type: string, text: string) => {
      tab.messages.push({ type, text });
      if (tab.messages.length > 100) tab.messages.shift();
    };
    page.on("console", (message) => recordMessage(message.type(), message.text()));
    page.on("pageerror", (error) => recordMessage("error", error.message));
    const retireTab = () => {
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

  start(name?: string) {
    const profile = this.profile(name);
    return this.queue.enqueue(profile.name, async () => {
      await this.connect(profile);
      return this.status(profile.name);
    });
  }

  private disconnect(name: string): Promise<void> {
    const profile = this.profile(name);
    return this.queue.enqueue(profile.name, async () => {
      const owned = this.launches.get(profile.name);
      const connection = this.connections.get(profile.name);
      if (connection) this.connections.delete(profile.name);
      try {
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
        await connection?.browser.close().catch(() => undefined);
        if (owned) this.persist(profile, []);
      }
    });
  }

  async tabs(owner: string, name?: string) {
    const profile = this.profile(name);
    return this.queue.enqueue(profile.name, async () => {
      const connection = await this.connect(profile);
      return Promise.all([...connection.tabs.values()].filter((tab) => tab.owner === owner)
        .map(async ({ id, page }) => ({
          targetId: id, url: page.url(), title: await page.title().catch(() => ""), active: id === connection.active.get(owner),
        })));
    });
  }

  open(owner: string, url = "about:blank", name?: string) {
    const profile = this.profile(name);
    return this.queue.enqueue(profile.name, async () => {
      const connection = await this.connect(profile);
      return this.openTab(profile, connection, owner, url);
    });
  }

  private async openTab(profile: BrowserProfile, connection: Connection, owner: string, url: string) {
    const page = await connection.context.newPage();
    try {
      const id = await targetId(connection.context, page);
      if (url !== "about:blank") await page.goto(url, { waitUntil: "domcontentloaded" });
      this.track(profile, connection, id, page, owner);
      connection.active.set(owner, id);
      this.saveTabs(profile, connection);
      return { targetId: id, url: page.url() };
    } catch (error) {
      await page.close().catch(() => undefined);
      throw error;
    }
  }

  navigate(owner: string, url: string, id?: string, name?: string) {
    const profile = this.profile(name);
    return this.queue.enqueue(profile.name, async () => {
      const connection = await this.connect(profile);
      if (!id && !connection.active.has(owner)) return this.openTab(profile, connection, owner, url);
      const tab = this.select(connection, owner, id);
      await tab.page.goto(url, { waitUntil: "domcontentloaded" });
      return { targetId: tab.id, url: tab.page.url() };
    });
  }

  private select(connection: Connection, owner: string, id: string | undefined): BrowserTab {
    const selected = id ?? connection.active.get(owner);
    const tab = selected ? connection.tabs.get(selected) : undefined;
    if (tab?.owner !== owner || tab.page.isClosed()) throw new Error(id ? `Unknown browser tab: ${id}` : "No browser tab; use open first");
    return tab;
  }

  withTab<T>(owner: string, name: string | undefined, id: string | undefined, run: (tab: BrowserTab) => Promise<T>): Promise<T> {
    const profile = this.profile(name);
    return this.queue.enqueue(profile.name, async () => {
      const connection = await this.connect(profile);
      return run(this.select(connection, owner, id));
    });
  }

  focus(owner: string, id?: string, name?: string) {
    const profile = this.profile(name);
    return this.withTab(owner, profile.name, id, async ({ page, id }) => {
      await page.bringToFront();
      const connection = this.connections.get(profile.name);
      if (connection) {
        connection.active.set(owner, id);
        this.saveTabs(profile, connection);
      }
      return { targetId: id, url: page.url() };
    });
  }

  close(owner: string, id?: string, name?: string) {
    return this.withTab(owner, name, id, async ({ id, page }) => {
      await page.close();
      const profile = this.profile(name);
      const connection = this.connections.get(profile.name);
      if (connection) this.saveTabs(profile, connection);
      return { targetId: id };
    });
  }

  closeSession(owner: string, name?: string): Promise<void> {
    const profile = this.profile(name);
    return this.queue.enqueue(profile.name, async () => {
      if (!this.connections.has(profile.name) && !await endpointReady(profile.cdpUrl)) return;
      const connection = await this.connect(profile);
      for (const tab of connection.tabs.values()) {
        if (tab.owner === owner) await tab.page.close();
      }
      this.saveTabs(profile, connection);
    });
  }

  snapshot(owner: string, id?: string, name?: string) {
    const profileName = this.profile(name).name;
    return this.withTab(owner, name, id, async (tab) => {
      const { page, revision } = tab;
      const url = page.url();
      const snapshot = await page.locator("body").ariaSnapshot();
      if (revision !== tab.revision || url !== page.url()) throw new Error("Page navigated while taking a snapshot; retry");
      const connEpoch = this.connections.get(profileName)?.epoch ?? 1;
      const refPrefix = connEpoch === 1 ? "e" : `c${connEpoch}e`;
      const identity = (ref: BrowserRef) => JSON.stringify([ref.role, ref.name, ref.nth]);
      const previous = new Map([...tab.refs].map(([id, ref]) => [identity(ref), id]));
      const seen = new Map<string, number>();
      tab.refs.clear();
      return snapshot.split("\n").map((line) => {
        let key = line.trimStart().slice(2);
        // Playwright single-quotes YAML keys containing punctuation such as a colon followed by a space.
        const quoted = /^'((?:[^']|'')*)'(?=:|$)/.exec(key);
        if (quoted) key = quoted[1].replaceAll("''", "'");
        const match = interactiveRole.exec(key);
        if (!match) return line;
        const role = match[1] as InteractiveRole;
        const name: string = match[2] ? JSON.parse(match[2]) : "";
        const group = JSON.stringify([role, name]);
        const nth = seen.get(group) ?? 0;
        seen.set(group, nth + 1);
        const ref = { role, name, nth, url };
        const id = previous.get(identity(ref)) ?? `${refPrefix}${tab.nextRef++}`;
        tab.refs.set(id, ref);
        return `${line} [ref=${id}]`;
      }).join("\n");
    });
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    const outcomes = await Promise.allSettled([...this.configured.keys()].map((name) => this.disconnect(name)));
    this.stateDb?.close();
    this.stateDb = undefined;
    for (const outcome of outcomes) {
      if (outcome.status === "rejected") console.error("[browser] shutdown failed:", outcome.reason);
    }
  }
}
