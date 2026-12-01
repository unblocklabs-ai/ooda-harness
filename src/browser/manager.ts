import { spawn, type ChildProcess } from "node:child_process";
import { constants } from "node:fs";
import { access, mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { chromium, type Browser, type BrowserContext, type Page } from "playwright-core";
import { expandHome } from "../config.ts";
import { KeyedQueue } from "../core/queue.ts";
import type { StateDb } from "../store/db.ts";
import type { OodaConfig } from "../types.ts";

interface BrowserProfile {
  name: string;
  userDataDir: string;
  cdpPort: number;
  cdpUrl: string;
  launchLocal: boolean;
}

const mainPort = 18800;
const startupTimeoutMs = 15_000;

function resolveProfiles(cfg: OodaConfig): Map<string, BrowserProfile> {
  const names = [...new Set(["main", cfg.browser.defaultProfile, ...Object.keys(cfg.browser.profiles).sort()])];
  const reserved = new Set([mainPort, ...Object.values(cfg.browser.profiles).map((profile) => profile.cdpPort)]);
  const profiles = new Map<string, BrowserProfile>();
  const localPorts = new Set<number>();
  const localDirs = new Set<string>();
  let nextPort = mainPort + 1;
  for (const name of names) {
    if (!/^[\w-]+$/.test(name)) throw new Error(`Invalid browser profile name: ${name}`);
    const profile = Object.hasOwn(cfg.browser.profiles, name) ? cfg.browser.profiles[name] : undefined;
    while (reserved.has(nextPort)) nextPort++;
    const cdpPort = profile?.cdpPort ?? (name === "main" ? mainPort : nextPort++);
    if (!Number.isInteger(cdpPort) || cdpPort < 1 || cdpPort > 65535) {
      throw new Error(`Invalid CDP port for browser profile ${name}`);
    }
    const userDataDir = path.resolve(expandHome(profile?.userDataDir ?? (name === "main"
      ? "~/.ooda/chrome-profile" : `~/.ooda/chrome-profiles/${name}`)));
    const cdpUrl = profile?.cdpUrl ?? `http://127.0.0.1:${cdpPort}`;
    // An explicit endpoint can point at a browser managed outside this process.
    const launchLocal = cfg.browser.mode === "managed-main" && !profile?.cdpUrl;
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

async function chromeExecutable(cfg: OodaConfig): Promise<string> {
  if (cfg.browser.executablePath) return path.resolve(expandHome(cfg.browser.executablePath));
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

export async function installLinuxDesktopLauncher(cfg: OodaConfig): Promise<string> {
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
  page: Page;
  refs: Map<string, BrowserRef>;
  revision: number;
  nextRef: number;
  messages: Array<{ type: string; text: string }>;
}

interface Connection {
  browser: Browser;
  context: BrowserContext;
  tabs: Map<string, BrowserTab>;
  active?: string;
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
  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly configured: Map<string, BrowserProfile>;
  private readonly queue = new KeyedQueue();
  private readonly connections = new Map<string, Connection>();
  private readonly launches = new Map<string, Launch>();
  private disposed = false;

  constructor(cfg: OodaConfig, db: StateDb) {
    this.cfg = cfg;
    this.db = db;
    this.configured = resolveProfiles(cfg);
  }

  private profile(name = this.cfg.browser.defaultProfile): BrowserProfile {
    const profile = this.configured.get(name);
    if (!profile) throw new Error(`Unknown browser profile: ${name}`);
    return profile;
  }

  profiles() {
    return [...this.configured.values()].map(({ name, userDataDir, cdpPort, cdpUrl }) => ({
      name, userDataDir, cdpPort, cdpUrl, default: name === this.cfg.browser.defaultProfile,
    }));
  }

  async status(name?: string) {
    const profile = this.profile(name);
    const connected = this.connections.get(profile.name)?.browser.isConnected() ?? false;
    const enabled = this.cfg.browser.enabled;
    return {
      enabled, mode: this.cfg.browser.mode, profile: profile.name, userDataDir: profile.userDataDir,
      cdpPort: profile.cdpPort, cdpUrl: profile.cdpUrl, connected,
      running: connected || (enabled && await endpointReady(profile.cdpUrl)),
      pid: this.launches.get(profile.name)?.child.pid ?? null,
    };
  }

  private persist(profile: BrowserProfile, ids: string[]): void {
    this.db.upsertBrowserState({
      profile: profile.name,
      pid: this.launches.get(profile.name)?.child.pid ?? null,
      cdpUrl: profile.cdpUrl,
      userDataDir: profile.userDataDir,
      ownedTabsJson: JSON.stringify(ids),
      updatedAt: Date.now(),
    });
  }

  private async connect(profile: BrowserProfile): Promise<Connection> {
    if (!this.cfg.browser.enabled || this.disposed) throw new Error("Browser manager is not available");
    const current = this.connections.get(profile.name);
    if (current?.browser.isConnected()) return current;
    const browser = await this.connectBrowser(profile);
    const context = browser.contexts()[0];
    if (!context) {
      await browser.close();
      throw new Error(`Browser profile ${profile.name} has no persistent context`);
    }
    const connection: Connection = { browser, context, tabs: new Map() };
    try {
      const stored = this.db.getBrowserState(profile.name);
      if (stored?.cdpUrl === profile.cdpUrl && stored.userDataDir === profile.userDataDir) {
        const ids: unknown = JSON.parse(stored.ownedTabsJson);
        if (Array.isArray(ids) && ids.length) {
          await Promise.all(context.pages().map(async (page) => {
            const id = await targetId(context, page).catch(() => undefined);
            if (id && !page.isClosed() && ids.includes(id)) this.track(profile, connection, id, page);
          }));
          connection.active = ids.find((id): id is string => typeof id === "string" && connection.tabs.has(id));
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
      launch = launchChrome(executable, [...chromeArgs(profile), ...(this.cfg.browser.headless ? ["--headless=new"] : [])]);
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
    const ids = [...connection.tabs.keys()].filter((id) => id !== connection.active);
    if (connection.active) ids.unshift(connection.active);
    this.persist(profile, ids);
  }

  private track(profile: BrowserProfile, connection: Connection, id: string, page: Page): BrowserTab {
    const tab: BrowserTab = { id, page, refs: new Map(), nextRef: 1, revision: 0, messages: [] };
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
    page.once("close", () => {
      connection.tabs.delete(id);
      if (connection.active === id) connection.active = connection.tabs.keys().next().value;
      // Playwright emits page close events on disconnect too; only persist a real target close.
      setImmediate(() => {
        if (this.connections.get(profile.name) === connection && connection.browser.isConnected()) {
          this.saveTabs(profile, connection);
        }
      });
    });
    return tab;
  }

  start(name?: string) {
    const profile = this.profile(name);
    return this.queue.enqueue(profile.name, async () => {
      await this.connect(profile);
      return this.status(profile.name);
    });
  }

  stop(name?: string, options: { force?: boolean } = {}): Promise<void> {
    const profile = this.profile(name);
    return this.queue.enqueue(profile.name, async () => {
      const owned = this.launches.get(profile.name);
      const connection = this.connections.get(profile.name);
      if (connection) this.connections.delete(profile.name);
      const browser = connection?.browser ?? (options.force && !owned && await endpointReady(profile.cdpUrl)
        ? await this.attach(profile) : undefined);
      try {
        if (owned) await stopChrome(owned);
        else if (options.force && browser?.isConnected()) {
          const cdp = await browser.newBrowserCDPSession();
          try {
            await cdp.send("Browser.close");
          } catch (error) {
            if (browser.isConnected()) throw error;
          }
        }
      } finally {
        await browser?.close();
        if (owned || options.force) this.persist(profile, []);
      }
    });
  }

  async tabs(name?: string) {
    const profile = this.profile(name);
    return this.queue.enqueue(profile.name, async () => {
      const connection = await this.connect(profile);
      return Promise.all([...connection.tabs.values()].map(async ({ id, page }) => ({
        targetId: id, url: page.url(), title: await page.title().catch(() => ""), active: id === connection.active,
      })));
    });
  }

  async open(url = "about:blank", name?: string) {
    const profile = this.profile(name);
    return this.queue.enqueue(profile.name, async () => {
      const connection = await this.connect(profile);
      const page = await connection.context.newPage();
      try {
        const id = await targetId(connection.context, page);
        this.track(profile, connection, id, page);
        connection.active = id;
        this.saveTabs(profile, connection);
        if (url !== "about:blank") await page.goto(url, { waitUntil: "domcontentloaded" });
        return { targetId: id, url: page.url() };
      } catch (error) {
        await page.close().catch(() => undefined);
        throw error;
      }
    });
  }

  withTab<T>(name: string | undefined, id: string | undefined, run: (tab: BrowserTab) => Promise<T>): Promise<T> {
    const profile = this.profile(name);
    return this.queue.enqueue(profile.name, async () => {
      const connection = await this.connect(profile);
      const selected = id ?? connection.active;
      const tab = selected && connection.tabs.get(selected);
      if (!tab || tab.page.isClosed()) throw new Error(id ? `Unknown browser tab: ${id}` : "No browser tab; use open first");
      return run(tab);
    });
  }

  focus(id?: string, name?: string) {
    const profile = this.profile(name);
    return this.withTab(profile.name, id, async ({ page, id }) => {
      await page.bringToFront();
      const connection = this.connections.get(profile.name);
      if (connection) {
        connection.active = id;
        this.saveTabs(profile, connection);
      }
      return { targetId: id, url: page.url() };
    });
  }

  close(id?: string, name?: string) {
    return this.withTab(name, id, async ({ id, page }) => {
      await page.close();
      const profile = this.profile(name);
      const connection = this.connections.get(profile.name);
      if (connection) this.saveTabs(profile, connection);
      return { targetId: id };
    });
  }

  snapshot(id?: string, name?: string) {
    return this.withTab(name, id, async (tab) => {
      const { page, revision } = tab;
      const url = page.url();
      const snapshot = await page.locator("body").ariaSnapshot();
      if (revision !== tab.revision || url !== page.url()) throw new Error("Page navigated while taking a snapshot; retry");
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
        const id = previous.get(identity(ref)) ?? `e${tab.nextRef++}`;
        tab.refs.set(id, ref);
        return `${line} [ref=${id}]`;
      }).join("\n");
    });
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    const outcomes = await Promise.allSettled([...this.configured.keys()].map((name) => this.stop(name)));
    for (const outcome of outcomes) {
      if (outcome.status === "rejected") console.error("[browser] shutdown failed:", outcome.reason);
    }
  }
}
