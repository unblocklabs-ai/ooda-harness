import { readFile, realpath, stat } from "node:fs/promises";
import { basename, isAbsolute, relative, resolve, sep } from "node:path";
import { raceAbort, type TurnLane } from "@unblocklabs/ooda-sdk";
import { defaultBootstrapLanes } from "../config.ts";
import type { OodaConfig, Principal, ProfileBootstrapFile } from "../types.ts";
import { startTimer } from "./timer.ts";

async function existing<T>(read: Promise<T>): Promise<T | undefined> {
  try {
    return await read;
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code !== "ENOENT" && code !== "ENOTDIR") throw err;
  }
}

const fleetCache = new WeakMap<OodaConfig, {
  url: string; text: string; lastAttempt?: { at: number; failed: boolean }; pending?: Promise<string>;
}>();

const mouthDirective = "Mouth role: Answer conversation and recall directly. Delegate work with spawn_orchestrator and acknowledge without waiting. Use orchestrator_status for progress, message_orchestrator for corrections, terminate_orchestrator to cancel, and resolve_orchestrator to clear the ledger.";

function fleetPrompt(cfg: OodaConfig, signal?: AbortSignal): Promise<string> | string {
  const url = cfg.agent.fleetPromptUrl;
  if (!url) return "";
  let cache = fleetCache.get(cfg);
  if (cache?.url !== url) {
    cache = { url, text: "" };
    fleetCache.set(cfg, cache);
  }
  const { fleetFetchTimeoutMs, fleetCacheTtlMs, fleetErrorBackoffMs } = cfg.prompt;
  const attempt = cache.lastAttempt;
  if (attempt && attempt.at + (attempt.failed ? fleetErrorBackoffMs : fleetCacheTtlMs) > Date.now()) return cache.text;
  const entry = cache;
  signal?.throwIfAborted();
  const pending = entry.pending ??= (async () => {
    const deadline = fleetFetchTimeoutMs > 0 ? new AbortController() : undefined;
    const cancel = deadline && startTimer(fleetFetchTimeoutMs, () => deadline.abort());
    const fetchSignal = signal && deadline ? AbortSignal.any([signal, deadline.signal]) : signal ?? deadline?.signal;
    try {
      const response = await fetch(url, { signal: fetchSignal });
      if (!response.ok) {
        await response.body?.cancel();
        throw new Error(`Fleet prompt returned HTTP ${response.status}`);
      }
      entry.text = await response.text();
      entry.lastAttempt = { at: Date.now(), failed: false };
    } catch {
      if (!signal?.aborted) entry.lastAttempt = { at: Date.now(), failed: true };
    } finally {
      cancel?.();
      entry.pending = undefined;
    }
    return entry.text;
  })();
  return pending;
}

export async function buildSystemPrompt(
  cfg: OodaConfig, principal: Principal, override?: string, lane: TurnLane = "user", signal?: AbortSignal,
  extraBootstrapFiles?: readonly ProfileBootstrapFile[], role: "full" | "mouth" = "full",
): Promise<string> {
  const { workspace, bootstrapFiles, systemPrompt } = cfg.agent;
  const base = override ?? (role === "mouth" ? cfg.runtime.mouthPrompt ?? mouthDirective : systemPrompt);
  const shared = principal.chatType === "channel" || principal.chatType === "group";
  const selected = bootstrapFiles.filter((file) => (file.lanes ?? defaultBootstrapLanes).includes(lane) && (!shared || !file.privateOnly));
  const seen = new Set(selected.map(({ path: file }) => file));
  const extras = (extraBootstrapFiles ?? [])
    .map((entry) => typeof entry === "string" ? { path: entry } : entry)
    .filter((file) => (!shared || !file.privateOnly) && !seen.has(file.path) && (seen.add(file.path), true));
  const files = [...selected, ...extras].filter(({ path }) => role !== "mouth" || !["AGENTS.md", "TOOLS.md"].includes(basename(path)));
  const fleet = role === "mouth" ? "" : fleetPrompt(cfg, signal);
  const root = files.length ? await existing(realpath(workspace)) : undefined;

  const sections = root ? await Promise.all(files.map(async ({ path: file }) => {
    if (isAbsolute(file)) return;
    const target = await existing(realpath(resolve(root, file)));
    if (!target) return;
    const rel = relative(root, target);
    if (!rel || rel === ".." || rel.startsWith(".." + sep) || isAbsolute(rel)) return;
    if (!(await existing(stat(target)))?.isFile()) return;
    const text = (await existing(readFile(target, "utf8")))?.trim();
    if (text) return "## " + file + "\n\n" + text;
  })) : [];
  const fleetText = await raceAbort(Promise.resolve(fleet), signal, () => signal?.reason);
  return [base, ...sections, fleetText].filter(Boolean).join("\n\n");
}
