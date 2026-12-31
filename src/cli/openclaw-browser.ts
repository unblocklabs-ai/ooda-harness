import fs from "node:fs";
import path from "node:path";
import { expandHome } from "../config.ts";
import { errorMessage } from "../core/errors.ts";
import { isPathInside } from "../core/paths.ts";
import type { OodaConfig } from "../types.ts";
import type { Check } from "./checks.ts";
import { realpath } from "./config-file.ts";
import { obj, str, type Raw } from "./openclaw-config.ts";

type Profile = {
  name: string; targetName: string; source: string; target: string; cookies: boolean; exists: boolean; skip?: string;
};

const stat = (file: string) => fs.lstatSync(file, { throwIfNoEntry: false });
const validName = (name: string) => /^[\w-]+$/.test(name) && name !== "__proto__";

// Matches ooda-browser's resolveProfiles. An omitted cdpPort lets the runtime allocate a free one.
export function planBrowserProfiles(root: string, config: Raw | undefined, plugins: OodaConfig["plugins"]) {
  const profiles: Profile[] = [];
  const settings: Raw = {};
  const check: Check = { id: "openclaw-browser-profiles", status: "pass", detail: "" };
  const warnings: string[] = [];
  try {
    const dir = path.join(root, "browser");
    const browser = obj(config?.browser);
    const fromDefault = str(browser.defaultProfile) ?? "openclaw";
    const plugin = plugins.find(p => p.id === "ooda-browser" || p.package.endsWith("/ooda-browser"));
    const target = obj(plugin?.config);
    const toDefault = str(target.defaultProfile) ?? "main";
    const configured = obj(target.profiles);
    const ports = new Map<unknown, string>([[18800, "main"]]);
    for (const [name, value] of Object.entries(configured)) {
      const port = obj(value).cdpPort;
      if (port != null) ports.set(port, name);
    }
    if (stat(dir)?.isDirectory()) for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const name = entry.name;
      const source = path.join(dir, name, "user-data");
      if (!entry.isDirectory() || !stat(source)?.isDirectory()) continue;
      if (stat(path.join(source, "SingletonLock"))) {
        warnings.push(`${name}: SingletonLock present; Chrome may still be running and copied cookies may be inconsistent`);
      }
      const targetName = name === fromDefault ? toDefault : name;
      if (!validName(name) || !validName(targetName) || (name !== fromDefault && targetName === toDefault)) {
        warnings.push(`Skipping invalid or conflicting browser profile ${name}`);
        continue;
      }
      const profile = obj(configured[targetName]);
      const userDataDir = str(profile.userDataDir) ?? (targetName === "main" ? "~/.ooda/chrome-profile" : `~/.ooda/chrome-profiles/${targetName}`);
      const destination = path.resolve(expandHome(userDataDir));
      const exists = !!stat(destination);
      const cookies = fs.readdirSync(source, { withFileTypes: true }).some(item => item.isDirectory() &&
        (stat(path.join(source, item.name, "Cookies"))?.isFile() || stat(path.join(source, item.name, "Network", "Cookies"))?.isFile()));
      const skip = exists ? "target exists" : target.mode === "attach" || profile.cdpUrl ? "externally managed browser"
        : isPathInside(realpath(root), realpath(destination)) ? "target inside OpenClaw" : undefined;
      profiles.push({ name, targetName, source, target: destination, cookies, exists, skip });
      if (skip) warnings.push(`${name}: skipped (${skip})`);
      if (name === fromDefault || skip && !exists) continue;
      const port = obj(obj(browser.profiles)[name]).cdpPort;
      if (typeof port === "number" && Number.isInteger(port) && port > 0 && port <= 65535 && (!ports.has(port) || ports.get(port) === targetName)) {
        settings[targetName] = { cdpPort: port };
        ports.set(port, targetName);
      } else {
        settings[targetName] = {};
        if (port != null) warnings.push(`${name}: invalid or conflicting cdpPort; using OODA port allocation`);
      }
    }
    if (warnings.length) check.status = "warn";
    check.detail = [`${profiles.length} browser profile(s) found`, ...warnings].join("\n");
  } catch (err) {
    check.status = "fail";
    check.detail = errorMessage(err);
  }
  return { profiles, check, settings: check.status !== "fail" && Object.keys(settings).length ? settings : undefined };
}

export function copyBrowserProfile(root: string, profile: Profile) {
  if (profile.skip) return profile.skip;
  const { source, target } = profile;
  if (stat(target)) return "target exists";
  if (isPathInside(realpath(root), realpath(target)) || !stat(source)?.isDirectory()
    || !isPathInside(realpath(root), realpath(source))) throw new Error("Unsafe browser profile path");
  fs.mkdirSync(path.dirname(target), { recursive: true, mode: 0o700 });
  // Stage alongside the destination. A failed copy must not leave a partial profile that blocks the next run.
  const tmpParent = fs.mkdtempSync(`${target}.migrate-`);
  const staging = path.join(tmpParent, "profile");
  try {
    fs.cpSync(source, staging, { recursive: true, mode: fs.constants.COPYFILE_FICLONE, force: false, errorOnExist: true, filter: file => {
      if (path.basename(file).startsWith("Singleton")) return false;
      const entry = fs.lstatSync(file);
      return entry.isFile() || entry.isDirectory();
    } });
    fs.chmodSync(staging, 0o700);
    if (stat(target)) return "target exists";
    fs.renameSync(staging, target);
  } finally {
    fs.rmSync(tmpParent, { recursive: true, force: true });
  }
}
