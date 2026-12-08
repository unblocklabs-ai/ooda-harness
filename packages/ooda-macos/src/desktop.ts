import path from "node:path";
import type { MacosConfig } from "./config.ts";
import {
  PeekabooDriver,
  PeekabooError,
  asRecord,
  bool,
  auxiliaryOutput,
  num,
  str,
  type DisplayInfo,
  type MacDriver,
} from "./driver.ts";

const OS_ALERT_OWNERS = [
  "UserNotificationCenter",
  "CoreServicesUIAgent",
  "SecurityAgent",
  "ProblemReporter",
  "NotificationCenter",
  "UniversalAccessAuthWarn",
  "SoftwareUpdateNotificationManager",
] as const;

const DIALOG_ROLES = new Set(["AXDialog", "AXSheet", "AXSystemDialog", "AXFloatingWindow"]);

const AUTH_TEXT_RE = /\b(password|passcode|touch id|keychain|wants access to control|would like to access|enter your password|authenticate|two-factor|verification code)\b/iu;

export interface DesktopAppInstance {
  pid: number;
  processStartIdentity?: string;
  active: boolean;
  hidden: boolean;
}

export interface DesktopAppGroup {
  name: string;
  bundleId?: string;
  instances: number;
  pids: number[];
  processes: DesktopAppInstance[];
  active: boolean;
  hidden: boolean;
}

interface DesktopPopup {
  owner: string;
  bundleId?: string;
  pid?: number;
  windowId?: number;
  title?: string;
  protectedAuth: boolean;
}

interface DesktopDialog {
  role?: string;
  subrole?: string;
  title?: string;
  buttons: string[];
  textElements: string[];
  textFieldCount: number;
}

export interface FrontmostInfo {
  app: string;
  bundleId?: string;
  pid?: number;
  processStartIdentity?: string;
  protectedAuth: boolean;
}

export interface DesktopSnapshot {
  totalUniqueApps: number;
  totalAppInstances: number;
  displays: DisplayInfo[];
  frontmost: FrontmostInfo | null;
  apps: DesktopAppGroup[];
  multiInstanceApps: DesktopAppGroup[];
  frontmostDialog: DesktopDialog | null;
  osPopups: DesktopPopup[];
  protectedAuth: boolean;
  hasBlockers: boolean;
  /** False when any dialog/window probe failed or returned incomplete discovery. */
  complete: boolean;
  probeErrors: string[];
}

export function isProtectedOwner(protectedApps: readonly string[], name?: string, bundleId?: string): boolean {
  const set = new Set(protectedApps.map((s) => s.trim().toLowerCase()));
  return [name, bundleId].some((v) => v != null && set.has(v.trim().toLowerCase()));
}

export function parseRunningApps(
  raw: unknown,
  protectedApps: readonly string[],
): { apps: DesktopAppGroup[]; totalInstances: number; frontmost: FrontmostInfo | null; pidMap: Map<number, DesktopAppInstance & { name: string }> } {
  const rec = asRecord(raw);
  const list = Array.isArray(rec?.apps) ? rec.apps : Array.isArray(raw) ? raw : [];
  const grouped = new Map<string, DesktopAppGroup>();
  const pidMap = new Map<number, DesktopAppInstance & { name: string }>();
  let totalInstances = 0;
  let frontmost: FrontmostInfo | null = null;

  for (const item of list) {
    const row = asRecord(item);
    const name = str(row?.name);
    if (!name) continue;
    totalInstances += 1;
    const bundleId = str(row?.bundle_id ?? row?.bundleId);
    const pid = num(row?.pid);
    const processStartIdentity = str(row?.process_start_identity_decimal ?? row?.processStartIdentity)
      ?? (num(row?.process_start_identity) !== undefined ? String(row?.process_start_identity) : undefined);
    const active = bool(row?.is_active ?? row?.isActive) ?? false;
    const hidden = bool(row?.is_hidden ?? row?.isHidden) ?? false;
    const protectedAuth = isProtectedOwner(protectedApps, name, bundleId);

    if (active && !frontmost) {
      frontmost = {
        app: name,
        ...(bundleId ? { bundleId } : {}),
        ...(pid !== undefined ? { pid } : {}),
        ...(processStartIdentity ? { processStartIdentity } : {}),
        protectedAuth,
      };
    }

    const proc: DesktopAppInstance | undefined = pid !== undefined
      ? { pid, ...(processStartIdentity ? { processStartIdentity } : {}), active, hidden }
      : undefined;
    if (proc) pidMap.set(proc.pid, { ...proc, name });

    const key = (bundleId ?? name).toLowerCase();
    const existing = grouped.get(key);
    if (existing) {
      existing.instances += 1;
      if (proc) {
        existing.pids.push(proc.pid);
        existing.processes.push(proc);
      }
      existing.active ||= active;
      existing.hidden &&= hidden;
    } else {
      grouped.set(key, {
        name,
        ...(bundleId ? { bundleId } : {}),
        instances: 1,
        pids: proc ? [proc.pid] : [],
        processes: proc ? [proc] : [],
        active,
        hidden,
      });
    }
  }

  const apps = [...grouped.values()].sort((a, b) =>
    b.instances - a.instances || Number(b.active) - Number(a.active) || a.name.localeCompare(b.name),
  );
  return { apps, totalInstances, frontmost, pidMap };
}

function parseDialog(raw: unknown): DesktopDialog | null {
  const rec = asRecord(raw);
  if (!rec) return null;
  const role = str(rec.role);
  const subrole = str(rec.subrole);
  const title = str(rec.displayTitle ?? rec.title);
  const buttons = Array.isArray(rec.buttons) ? rec.buttons.filter((b): b is string => typeof b === "string" && b.length > 0) : [];
  const textElements = Array.isArray(rec.textElements)
    ? rec.textElements.filter((t): t is string => typeof t === "string" && t.length > 0)
    : [];
  const textFieldCount = Array.isArray(rec.textFields) ? rec.textFields.length : 0;
  const isDialog = (role != null && DIALOG_ROLES.has(role)) ||
    (subrole != null && DIALOG_ROLES.has(subrole)) ||
    (subrole !== "AXStandardWindow" && (buttons.length > 0 || textFieldCount > 0));
  if (!isDialog) return null;
  return { ...(role ? { role } : {}), ...(subrole ? { subrole } : {}), ...(title ? { title } : {}), buttons, textElements, textFieldCount };
}

function parseOwnerPopups(owner: string, raw: unknown, protectedApps: readonly string[]): DesktopPopup[] {
  const rec = asRecord(raw);
  const windows = Array.isArray(rec?.windows) ? rec.windows : [];
  if (!windows.length) return [];
  const info = asRecord(rec?.target_application_info);
  const appName = str(info?.name) ?? owner;
  const bundleId = str(info?.bundle_id ?? info?.bundleId);
  const appPid = num(info?.pid);
  const out: DesktopPopup[] = [];
  for (const item of windows) {
    const win = asRecord(item);
    if (!win) continue;
    const windowId = num(win.window_id ?? win.windowId ?? win.id);
    const title = str(win.title ?? win.window_title);
    const pid = num(win.pid) ?? appPid;
    out.push({
      owner: appName,
      ...(bundleId ? { bundleId } : {}),
      ...(pid !== undefined ? { pid } : {}),
      ...(windowId !== undefined ? { windowId } : {}),
      ...(title ? { title } : {}),
      protectedAuth: isProtectedOwner(protectedApps, appName, bundleId),
    });
  }
  return out;
}

async function runningProcessNames(config: MacosConfig, signal?: AbortSignal): Promise<Set<string> | undefined> {
  const stdout = await auxiliaryOutput("/bin/ps", ["-Ao", "comm="], config, signal).catch(() => undefined);
  if (!stdout) return undefined;
  const names = new Set<string>();
  for (const line of stdout.split(/\r?\n/u)) {
    const trimmed = line.trim();
    if (trimmed) names.add(path.basename(trimmed).toLowerCase());
  }
  return names;
}

function isBenignNoDialogError(error: unknown): boolean {
  if (!(error instanceof PeekabooError)) return false;
  const msg = error.message.toLowerCase();
  return msg.includes("no active dialog") && !msg.includes("incomplete");
}

function isBenignMissingAppError(error: unknown): boolean {
  if (!(error instanceof PeekabooError)) return false;
  const msg = error.message.toLowerCase();
  return msg.includes("not found") || msg.includes("not running") || msg.includes("no windows");
}

/** Fast (~140ms) pre-action check for frontmost app and protected macOS auth/TCC prompts. */
export async function getFrontmostState(
  driver: MacDriver,
  config: MacosConfig,
  signal?: AbortSignal,
): Promise<FrontmostInfo | null> {
  const rawApps = await driver.listApps(signal);
  return parseRunningApps(rawApps, config.protectedAuthApps).frontmost;
}

/** Read-only whole-desktop snapshot: app counts, multi-instance PIDs, active dialog, OS popups, and explicit probe health. */
export async function inspectDesktop(
  driver: MacDriver,
  config: MacosConfig,
  signal?: AbortSignal,
): Promise<DesktopSnapshot> {
  signal?.throwIfAborted();
  const running = process.platform === "darwin" && driver instanceof PeekabooDriver && config.remoteMode !== "bridge"
    ? await runningProcessNames(config, signal)
    : undefined;
  signal?.throwIfAborted();
  const ownersToProbe = running
    ? OS_ALERT_OWNERS.filter((owner) => running.has(owner.toLowerCase()))
    : [...OS_ALERT_OWNERS];

  const probeErrors: string[] = [];

  const [rawApps, rawDialog, displays, ...rawOwnerWindows] = await Promise.all([
    driver.listApps(signal),
    driver.listDialog(signal).catch((err: unknown) => {
      if (!isBenignNoDialogError(err)) {
        probeErrors.push(`dialog: ${err instanceof Error ? err.message : String(err)}`);
      }
      return undefined;
    }),
    driver.listScreens
      ? driver.listScreens(signal).catch((err: unknown) => {
          probeErrors.push(`screens: ${err instanceof Error ? err.message : String(err)}`);
          return [] as DisplayInfo[];
        })
      : Promise.resolve([] as DisplayInfo[]),
    ...ownersToProbe.map((app) =>
      driver.listWindows({ app }, signal).catch((err: unknown) => {
        if (!isBenignMissingAppError(err)) {
          probeErrors.push(`windows(${app}): ${err instanceof Error ? err.message : String(err)}`);
        }
        return undefined;
      }),
    ),
  ]);
  signal?.throwIfAborted();

  // Honor Peekaboo's `discovery.isComplete === false` even when dialog discovery returns success JSON.
  const dialogDiscovery = asRecord(asRecord(rawDialog)?.discovery);
  if (dialogDiscovery && bool(dialogDiscovery.isComplete) === false) {
    probeErrors.push("dialog: Peekaboo reported discovery.isComplete=false");
  }

  const { apps, totalInstances, frontmost } = parseRunningApps(rawApps, config.protectedAuthApps);
  const frontmostDialog = parseDialog(rawDialog);
  const osPopups: DesktopPopup[] = [];
  const seenOwners = new Set<string>();

  for (let i = 0; i < ownersToProbe.length; i += 1) {
    const popups = parseOwnerPopups(ownersToProbe[i], rawOwnerWindows[i], config.protectedAuthApps);
    for (const p of popups) {
      seenOwners.add(p.owner.toLowerCase());
      osPopups.push(p);
    }
  }
  for (const app of apps) {
    if (isProtectedOwner(config.protectedAuthApps, app.name, app.bundleId) && !seenOwners.has(app.name.toLowerCase())) {
      osPopups.push({
        owner: app.name,
        ...(app.bundleId ? { bundleId: app.bundleId } : {}),
        ...(app.pids[0] !== undefined ? { pid: app.pids[0] } : {}),
        protectedAuth: true,
      });
    }
  }

  const dialogAuth = frontmostDialog
    ? AUTH_TEXT_RE.test([frontmostDialog.title ?? "", ...frontmostDialog.textElements].join(" "))
    : false;
  const protectedAuth = Boolean(frontmost?.protectedAuth || osPopups.some((p) => p.protectedAuth) || dialogAuth);
  const complete = probeErrors.length === 0;

  return {
    totalUniqueApps: apps.length,
    totalAppInstances: totalInstances,
    displays,
    frontmost,
    apps,
    multiInstanceApps: apps.filter((a) => a.instances > 1),
    frontmostDialog,
    osPopups,
    protectedAuth,
    hasBlockers: Boolean(frontmostDialog || osPopups.length > 0),
    complete,
    probeErrors,
  };
}
