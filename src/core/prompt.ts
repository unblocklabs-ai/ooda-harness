import { createHash } from "node:crypto";
import { readFile, realpath, stat } from "node:fs/promises";
import { isAbsolute, resolve } from "node:path";
import { isPathInside } from "./paths.ts";
import { raceAbort, type MessageAddressing, type TurnLane } from "@unblocklabs/ooda-sdk";
import { defaultBootstrapLanes, isSharedAudience } from "../config.ts";
import type { OodaConfig, Principal, ProfileBootstrapFile } from "../types.ts";
import { executionStyle, observeFirst, shieldDiscipline } from "./roles.ts";
import { startTimer } from "./timer.ts";

export { executionStyle, observeFirst, shieldDiscipline };

/** Lanes and mediums with no interactive user mid-turn. */
export function isHeadlessTurn(lane?: TurnLane, medium?: string): boolean {
  return lane === "subagent" || lane === "cron" || medium === "cli";
}

/**
 * `prompt.style` plus the `prompt.modelStyles` that match the model, both opt-in: a chat turn has neither by default, so
 * its voice comes from SOUL.md. Headless turns get a short context note where `prompt.style` is unset.
 */
export function styleDirectives(cfg: OodaConfig, model?: string, lane?: TurnLane, medium?: string): string[] {
  const id = model?.slice(model.lastIndexOf("/") + 1).trim();
  const matched = id ? (cfg.prompt.modelStyles ?? []).flatMap(({ match, text }) => new RegExp(match, "i").test(id) ? [text] : []) : [];
  return [cfg.prompt.style ?? (isHeadlessTurn(lane, medium) ? executionStyle : undefined), ...matched].filter((text): text is string => !!text);
}

async function existing<T>(read: Promise<T>): Promise<T | undefined> {
  try {
    return await read;
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code !== "ENOENT" && code !== "ENOTDIR") throw err;
  }
}

const fleetCache = new WeakMap<OodaConfig, {
  url: string; text: string; lastAttempt?: { at: number; failed: boolean };
  pending?: { controller: AbortController; waiters: number; result: Promise<string> };
}>();

/**
 * Turn-scoped shared-conversation norm rendered by core on fresh shared user turns only (never on Director wakes,
 * forked workers, crons, or DMs). Adapts to factual `addressing` metadata supplied by medium adapters.
 */
export function sharedChatContext(addressing?: MessageAddressing): string {
  const parts = [
    addressing?.selfMention ? `Your mention tag here is ${addressing.selfMention}.` : undefined,
    "Participants can read this conversation directly. Don't relay or parrot their messages, and don't tag someone to repeat what they already saw. Recognize replies to your own questions even without a mention.",
    addressing && !addressing.mentioned && addressing.allowSilentReply
      ? "On this message, you were not directly addressed. If others are talking to each other, reply with exactly NO_REPLY unless you have something genuinely useful to contribute."
      : undefined,
  ].filter(Boolean);
  return `<shared_chat>\n${parts.join(" ")}\n</shared_chat>`;
}

async function fleetPrompt(cfg: OodaConfig, signal?: AbortSignal): Promise<string> {
  signal?.throwIfAborted();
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
  const pending = entry.pending ??= (() => {
    const controller = new AbortController();
    const cancel = fleetFetchTimeoutMs > 0 ? startTimer(fleetFetchTimeoutMs, () => controller.abort()) : undefined;
    const current = () => entry.pending?.controller === controller;
    const result = (async () => {
      try {
        const response = await fetch(url, { signal: controller.signal });
        if (!response.ok) {
          await response.body?.cancel();
          throw new Error(`Fleet prompt returned HTTP ${response.status}`);
        }
        const text = await response.text();
        if (current()) {
          entry.text = text;
          entry.lastAttempt = { at: Date.now(), failed: false };
        }
      } catch {
        if (current()) entry.lastAttempt = { at: Date.now(), failed: true };
      } finally {
        cancel?.();
        if (current()) entry.pending = undefined;
      }
      return entry.text;
    })();
    return { controller, result, waiters: 0 };
  })();
  pending.waiters++;
  try {
    return await raceAbort(pending.result, signal, () => signal?.reason);
  } finally {
    if (--pending.waiters === 0 && entry.pending === pending) {
      entry.pending = undefined;
      pending.controller.abort();
    }
  }
}

export async function buildSystemPrompt(
  cfg: OodaConfig, principal: Principal, override?: string, lane: TurnLane = "user", signal?: AbortSignal,
  extraBootstrapFiles?: readonly ProfileBootstrapFile[], outputShield = false, capabilities?: string,
): Promise<{ text: string; bootstrapPaths: string[] }> {
  const { workspace, systemPrompt } = cfg.agent;
  signal?.throwIfAborted();
  const [bootstrap, fleetText] = await raceAbort(Promise.all([
    readBootstrapPrompt(workspace, principal, [...bootstrapForLane(cfg, lane), ...(extraBootstrapFiles ?? [])]),
    fleetPrompt(cfg, signal),
  ]), signal, () => signal?.reason);
  // Main / CLI turns get observe-first too (subagents carry it in their own run discipline).
  const observe = lane === "subagent" ? undefined : observeFirst;
  return { text: [override ?? systemPrompt, observe, outputShield ? shieldDiscipline : undefined, bootstrap.text, capabilities, fleetText].filter(Boolean).join("\n\n"),
    bootstrapPaths: bootstrap.bootstrapPaths };
}

function fleetPromptSettled(cfg: OodaConfig): boolean {
  const url = cfg.agent.fleetPromptUrl;
  if (!url) return true;
  const cache = fleetCache.get(cfg);
  return cache?.url === url && cache.lastAttempt?.failed === false;
}

type BuiltPrompt = Awaited<ReturnType<typeof buildSystemPrompt>>;

/**
 * Per-session snapshot of the assembled static prompt prefix (base prompt, capabilities, bootstrap files, fleet prompt). Built on a
 * session's first turn and reused after, so a mid-session bootstrap edit or fleet refetch never rewrites the cached
 * prefix of a live conversation. Callers forget a session on archive, ephemeral end, or compaction, and clear all
 * snapshots on config reload, so new sessions and intentional reloads pick up edits. A failed fleet fetch is never
 * frozen into a snapshot.
 */
type StoredPromptSnapshot = { text: string; textHash?: string; bootstrapPaths: string[] };

export class SessionPromptSnapshots {
  private readonly sessions = new Map<string, Map<string, StoredPromptSnapshot>>();
  // Reference-counted interning pool so thousands of sessions sharing the same static prompt keep 1 string copy.
  private readonly textPool = new Map<string, { text: string; refs: number }>();

  private intern(text: string): { text: string; textHash?: string } {
    const hash = createHash("sha256").update(text).digest("hex");
    const existing = this.textPool.get(hash);
    if (existing) {
      if (existing.text !== text) return { text };
      existing.refs++;
      return { text: existing.text, textHash: hash };
    }
    this.textPool.set(hash, { text, refs: 1 });
    return { text, textHash: hash };
  }

  private release(textHash?: string): void {
    if (!textHash) return;
    const entry = this.textPool.get(textHash);
    if (!entry) return;
    if (--entry.refs <= 0) this.textPool.delete(textHash);
  }

  async build(sessionId: string, cfg: OodaConfig, principal: Principal, lane: TurnLane = "user", signal?: AbortSignal,
    extraBootstrapFiles?: readonly ProfileBootstrapFile[], outputShield = false, capabilities?: string): Promise<BuiltPrompt> {
    const { systemPrompt, workspace, fleetPromptUrl } = cfg.agent;
    const key = createHash("sha256").update(JSON.stringify([systemPrompt, workspace, fleetPromptUrl ?? null,
      isSharedAudience(principal.chatType), lane, bootstrapForLane(cfg, lane), extraBootstrapFiles ?? [], outputShield, capabilities ?? null])).digest("hex");
    const hit = this.sessions.get(sessionId)?.get(key);
    if (hit) return { text: hit.text, bootstrapPaths: [...hit.bootstrapPaths] };
    const built = await buildSystemPrompt(cfg, principal, undefined, lane, signal, extraBootstrapFiles, outputShield, capabilities);
    if (fleetPromptSettled(cfg)) {
      let snapshots = this.sessions.get(sessionId);
      if (!snapshots) this.sessions.set(sessionId, snapshots = new Map());
      const prev = snapshots.get(key);
      if (prev) this.release(prev.textHash);
      const interned = this.intern(built.text);
      snapshots.set(key, { text: interned.text, textHash: interned.textHash, bootstrapPaths: [...built.bootstrapPaths] });
      return { text: interned.text, bootstrapPaths: [...built.bootstrapPaths] };
    }
    return built;
  }

  forget(sessionId: string): void {
    const snapshots = this.sessions.get(sessionId);
    if (!snapshots) return;
    for (const snap of snapshots.values()) this.release(snap.textHash);
    this.sessions.delete(sessionId);
  }

  clear(): void {
    this.sessions.clear();
    this.textPool.clear();
  }

  has(sessionId: string): boolean { return this.sessions.has(sessionId); }
}

export function bootstrapForLane(cfg: OodaConfig, lane: TurnLane) {
  return cfg.agent.bootstrapFiles.filter((file) => (file.lanes ?? defaultBootstrapLanes).includes(lane));
}

export async function readBootstrapPrompt(workspace: string, principal: Principal, bootstrapFiles: readonly ProfileBootstrapFile[],
  inheritedPaths: readonly string[] = []) {
  const shared = isSharedAudience(principal.chatType);
  const seen = new Set(inheritedPaths);
  const files: string[] = [];
  for (const entry of bootstrapFiles) {
    const file = typeof entry === "string" ? { path: entry } : entry;
    if (shared && file.privateOnly) continue;
    if (seen.has(file.path)) continue;
    seen.add(file.path);
    files.push(file.path);
  }
  const root = files.length ? await existing(realpath(workspace)) : undefined;

  const sections = root ? await Promise.all(files.map(async (file) => {
    if (isAbsolute(file)) return;
    const target = await existing(realpath(resolve(root, file)));
    if (!target) return;
    if (!isPathInside(root, target, { allowRoot: false })) return;
    if (!(await existing(stat(target)))?.isFile()) return;
    const text = (await existing(readFile(target, "utf8")))?.trim();
    if (text) return { file, section: "## " + file + "\n\n" + text };
  })) : [];
  const loaded = sections.filter((section) => section !== undefined);
  return { text: loaded.map(({ section }) => section).join("\n\n"), bootstrapPaths: loaded.map(({ file }) => file) };
}
