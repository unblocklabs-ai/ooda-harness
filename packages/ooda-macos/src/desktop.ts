import path from "node:path";
import { errorMessage } from "@unblocklabs/ooda-sdk";
import type { MacosConfig } from "./config.ts";
import {
  PeekabooDriver,
  PeekabooError,
  asRecord,
  auxiliaryOutput,
  parseLogicalBounds,
  windowOnScreen,
  type DisplayInfo,
  type CaptureFrame,
  type MacDriver,
} from "./driver.ts";
import { WindowFrameError } from "./errors.ts";
import { bool, num, str } from "./values.ts";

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
  pid?: number;
  processes?: DesktopAppInstance[];
  active: boolean;
  hidden: boolean;
}

interface DesktopPopup {
  owner: string;
  bundleId?: string;
  pid?: number;
  windowId?: number;
  title?: string;
  isOnScreen?: boolean;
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
  const grouped = new Map<string, {
    name: string;
    bundleId?: string;
    instances: number;
    processes: DesktopAppInstance[];
    active: boolean;
    hidden: boolean;
  }>();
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
      if (proc) existing.processes.push(proc);
      existing.active ||= active;
      existing.hidden &&= hidden;
    } else {
      grouped.set(key, {
        name,
        ...(bundleId ? { bundleId } : {}),
        instances: 1,
        processes: proc ? [proc] : [],
        active,
        hidden,
      });
    }
  }

  const apps: DesktopAppGroup[] = [...grouped.values()]
    .map(({ name, bundleId, instances, processes, active, hidden }): DesktopAppGroup => ({
      name,
      ...(bundleId ? { bundleId } : {}),
      instances,
      ...(instances > 1
        ? { processes }
        : processes[0] !== undefined
          ? { pid: processes[0].pid }
          : {}),
      active,
      hidden,
    }))
    .sort((a, b) =>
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
    const isOnScreen = windowOnScreen(win);
    out.push({
      owner: appName,
      ...(bundleId ? { bundleId } : {}),
      ...(pid !== undefined ? { pid } : {}),
      ...(windowId !== undefined ? { windowId } : {}),
      ...(title ? { title } : {}),
      ...(isOnScreen !== undefined ? { isOnScreen } : {}),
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

export function probeFrontmostState(driver: MacDriver, config: MacosConfig, signal?: AbortSignal): Promise<FrontmostInfo | null> {
  return getFrontmostState(driver, config, signal).catch((err: unknown) => {
    if (signal?.aborted) throw err;
    return null;
  });
}

export function isWindowFrame(frame: CaptureFrame): boolean {
  return frame.mode === "frontmost" || frame.mode === "window";
}

/** Called immediately before pointer dispatch under the desktop lease. Never infer focus from window list order. */
export async function assertWindowFrameCurrent(
  driver: MacDriver,
  frame: CaptureFrame,
  front: FrontmostInfo | null,
  signal: AbortSignal,
): Promise<void> {
  const { windowId } = frame;
  const previous = { app: frame.app, pid: frame.pid, windowId: windowId ?? null, bounds: frame.logicalBounds };
  const unverified = { app: front?.app, pid: front?.pid, windowId: null, bounds: null };
  if (windowId === undefined || !Number.isInteger(windowId) || windowId <= 0) {
    throw new WindowFrameError(frame.frameId, "WINDOW_UNVERIFIABLE", previous, unverified);
  }
  const raw = front ? await driver.listWindows(front.pid !== undefined ? { pid: front.pid } : { app: front.app }, signal)
    .catch(() => undefined) : undefined;
  signal.throwIfAborted();
  const data = asRecord(raw);
  const incomplete = (data?.inventory_completeness !== undefined && data.inventory_completeness !== "complete")
    || data?.isComplete === false || asRecord(data?.discovery)?.isComplete === false;
  if (incomplete) {
    throw new WindowFrameError(frame.frameId, "WINDOW_UNVERIFIABLE", previous, unverified);
  }
  const windows = Array.isArray(data?.windows) ? data.windows.map(asRecord).filter((w) => w !== undefined) : [];
  const key = windows.filter((w) => bool(w.is_key ?? w.isKey) === true);
  const active = key.length ? key : windows.filter((w) => bool(w.is_frontmost ?? w.isFrontmost) === true);
  // Without an active flag, require exactly one visible window and no other potentially visible windows.
  const candidates = active.length ? active : windows.filter((w) => windowOnScreen(w) !== false);
  const candidate = candidates.length === 1 ? candidates[0] : undefined;
  const window = candidate && (active.length > 0 || windowOnScreen(candidate) === true) ? candidate : undefined;
  const pid = num(window?.pid ?? window?.owner_pid) ?? num(asRecord(data?.target_application_info)?.pid) ?? front?.pid;
  const current = { app: front?.app, pid, windowId: num(window?.window_id ?? window?.windowId) ?? null, bounds: parseLogicalBounds(window?.bounds) ?? null };
  const app = frame.app?.toLowerCase();
  const matchesOwner = frame.pid !== undefined ? frame.pid === front?.pid && frame.pid === pid
    : frame.bundleId && front?.bundleId ? frame.bundleId.toLowerCase() === front.bundleId.toLowerCase()
      : !app || app === front?.app.toLowerCase() || app === front?.bundleId?.toLowerCase();
  if (!matchesOwner || (front?.pid !== undefined && pid !== front.pid) || current.windowId !== windowId
    || !current.bounds || !window || windowOnScreen(window) === false) {
    throw new WindowFrameError(frame.frameId, "WINDOW_CHANGED", previous, current);
  }
  const bounds = current.bounds;
  // Peekaboo window list truncates CGRect components to integer points; see can report fractions.
  if ((["x", "y", "width", "height"] as const).some((k) => Math.abs(bounds[k] - previous.bounds[k]) >= 1)) {
    throw new WindowFrameError(frame.frameId, "WINDOW_MOVED", previous, current);
  }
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
        probeErrors.push(`dialog: ${errorMessage(err)}`);
      }
      return undefined;
    }),
    driver.listScreens
      ? driver.listScreens(signal).catch((err: unknown) => {
          probeErrors.push(`screens: ${errorMessage(err)}`);
          return [] as DisplayInfo[];
        })
      : Promise.resolve([] as DisplayInfo[]),
    ...ownersToProbe.map((app) =>
      driver.listWindows({ app }, signal).catch((err: unknown) => {
        if (!isBenignMissingAppError(err)) {
          probeErrors.push(`windows(${app}): ${errorMessage(err)}`);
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
  // A protected owner may be present even when window discovery misses its floating prompt.
  let protectedOwnerPresent = apps.some((app) => isProtectedOwner(config.protectedAuthApps, app.name, app.bundleId));

  for (let i = 0; i < ownersToProbe.length; i += 1) {
    const popups = parseOwnerPopups(ownersToProbe[i], rawOwnerWindows[i], config.protectedAuthApps);
    for (const p of popups) {
      protectedOwnerPresent ||= p.protectedAuth;
      if (p.isOnScreen !== false) osPopups.push(p);
    }
  }

  const dialogAuth = frontmostDialog
    ? AUTH_TEXT_RE.test([frontmostDialog.title ?? "", ...frontmostDialog.textElements].join(" "))
    : false;
  const protectedAuth = frontmost?.protectedAuth === true || protectedOwnerPresent || dialogAuth;
  const complete = probeErrors.length === 0;

  return {
    totalUniqueApps: apps.length,
    totalAppInstances: totalInstances,
    displays,
    frontmost,
    apps,
    frontmostDialog,
    osPopups,
    protectedAuth,
    hasBlockers: Boolean(frontmost?.protectedAuth || frontmostDialog || osPopups.length > 0),
    complete,
    probeErrors,
  };
}
