import { createHash } from "node:crypto";
import { readFile, realpath, stat } from "node:fs/promises";
import { isAbsolute, resolve } from "node:path";
import { isPathInside } from "./paths.ts";
import { isRecord, raceAbort, type MessageAddressing, type TurnLane } from "@unblocklabs/ooda-sdk";
import { defaultBootstrapLanes, isSharedAudience } from "../config.ts";
import type { OodaConfig, Principal, ProfileBootstrapFile } from "../types.ts";
import { errorMessage } from "./errors.ts";
import { audienceMode } from "./visibility.ts";
import { executionStyle, observeFirst, shieldDiscipline } from "./roles.ts";
import { startTimer } from "./timer.ts";

export { executionStyle, observeFirst, shieldDiscipline };

export type FleetModelDirective = { readonly match: string; readonly text: string };

export type FleetPromptOverlays = {
  readonly models?: readonly FleetModelDirective[];
  readonly runners?: Readonly<Record<string, string>>;
};

export type FleetPromptBundle = FleetPromptOverlays & {
  readonly base: string;
};

/**
 * Frozen prompt snapshot shared across attempts and inherited by Pi forks: keeps the static prefix and pinned fleet
 * overlays intact while allowing each attempt (model/runner/failover) to select only its own overlays.
 */
export type PromptSnapshot = {
  readonly prefix: string;
  readonly bootstrapPaths?: readonly string[];
  readonly fleet?: FleetPromptOverlays;
  readonly headlessStyle?: boolean;
  readonly staticAdditions?: readonly string[];
};

const EMPTY_FLEET_BUNDLE: FleetPromptBundle = { base: "" };

/** Lanes and mediums with no interactive user mid-turn. */
export function isHeadlessTurn(lane?: TurnLane, medium?: string): boolean {
  return lane === "subagent" || lane === "cron" || medium === "cli";
}

function matchModelDirectives(directives: readonly FleetModelDirective[] | undefined, model?: string): string[] {
  const id = model?.slice(model.lastIndexOf("/") + 1).trim();
  if (!id || !directives?.length) return [];
  const matched: string[] = [];
  for (const { match, text } of directives) {
    if (!text) continue;
    try {
      if (new RegExp(match, "i").test(id)) matched.push(text);
    } catch {
      // Ignore malformed remote regex patterns so one bad rule never breaks turns.
    }
  }
  return matched;
}

/**
 * `prompt.style` plus the `prompt.modelStyles` that match the model, both opt-in: a chat turn has neither by default, so
 * its voice comes from SOUL.md. Headless turns get a short context note where `prompt.style` is unset.
 */
export function styleDirectives(cfg: OodaConfig, model?: string, lane?: TurnLane, medium?: string): string[] {
  const matched = matchModelDirectives(cfg.prompt.modelStyles, model);
  return [cfg.prompt.style ?? (isHeadlessTurn(lane, medium) ? executionStyle : undefined), ...matched].filter((text): text is string => !!text);
}

/** Per-attempt model and runner overlays from a pinned remote fleet bundle. */
export function fleetDirectives(bundle?: FleetPromptOverlays, model?: string, runnerId?: string): string[] {
  if (!bundle) return [];
  const runner = runnerId && bundle.runners && Object.hasOwn(bundle.runners, runnerId) ? bundle.runners[runnerId] : undefined;
  return [...matchModelDirectives(bundle.models, model), ...(runner ? [runner] : [])];
}

/** Extract only the per-attempt overlays worth persisting on a fork snapshot (omitting `base`, already in `prefix`). */
export function fleetOverlays(bundle?: FleetPromptOverlays): FleetPromptOverlays | undefined {
  if (!bundle) return undefined;
  const models = bundle.models?.length ? bundle.models : undefined;
  const runners = bundle.runners && Object.keys(bundle.runners).length ? bundle.runners : undefined;
  return models || runners ? { ...(models && { models }), ...(runners && { runners }) } : undefined;
}

/**
 * Parse a `fleetPromptUrl` payload: accepts plain text (exact bytes preserved as `base`) or a structured JSON bundle
 * (`{ base?, models?, runners? }`). Declared JSON that is malformed, or any JSON object lacking bundle fields
 * (such as an HTTP 200 error envelope), throws so callers retain the previous valid bundle.
 */
export function parseFleetPromptPayload(raw: string, contentType?: string | null): FleetPromptBundle {
  const declaresJson = typeof contentType === "string" && /\bjson\b/i.test(contentType);
  const looksLikeJsonObject = raw.trimStart().startsWith("{");
  if (!declaresJson && !looksLikeJsonObject) return { base: raw };
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (err) {
    if (!declaresJson) return { base: raw };
    throw new Error(`Invalid fleet prompt JSON: ${err instanceof Error ? err.message : String(err)}`);
  }
  if (!isRecord(parsed)) throw new Error("Fleet prompt JSON must be an object");
  const hasBundleField = Object.hasOwn(parsed, "base") || Object.hasOwn(parsed, "models") || Object.hasOwn(parsed, "runners");
  if (!hasBundleField) {
    if (!declaresJson) return { base: raw };
    throw new Error("Fleet prompt JSON must define at least one of base, models, or runners");
  }
  if (parsed.base !== undefined && typeof parsed.base !== "string") throw new Error("Fleet prompt JSON field 'base' must be a string");
  if (parsed.models !== undefined && !Array.isArray(parsed.models)) throw new Error("Fleet prompt JSON field 'models' must be an array");
  if (parsed.runners !== undefined && !isRecord(parsed.runners)) throw new Error("Fleet prompt JSON field 'runners' must be an object");
  const base = typeof parsed.base === "string" ? parsed.base : "";
  const models: FleetModelDirective[] = [];
  if (Array.isArray(parsed.models)) {
    for (const item of parsed.models) {
      if (!isRecord(item) || typeof item.match !== "string" || !item.match.length || typeof item.text !== "string" || !item.text.length) {
        console.warn("[fleet-prompt] skipping malformed model directive entry");
        continue;
      }
      try {
        new RegExp(item.match, "i");
      } catch (err) {
        console.warn(`[fleet-prompt] skipping invalid model regex ${JSON.stringify(item.match)}: ${errorMessage(err)}`);
        continue;
      }
      models.push({ match: item.match, text: item.text });
    }
  }
  const runners: Record<string, string> = {};
  if (isRecord(parsed.runners)) {
    for (const [key, value] of Object.entries(parsed.runners)) {
      if (key && typeof value === "string" && value.length > 0) runners[key] = value;
    }
  }
  return {
    base,
    ...(models.length && { models }),
    ...(Object.keys(runners).length && { runners }),
  };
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
  url: string; bundle: FleetPromptBundle; etag?: string; lastAttempt?: { at: number; failed: boolean };
  pending?: { controller: AbortController; waiters: number; result: Promise<FleetPromptBundle> };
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

async function fleetPrompt(cfg: OodaConfig, signal?: AbortSignal): Promise<FleetPromptBundle> {
  signal?.throwIfAborted();
  const url = cfg.agent.fleetPromptUrl;
  if (!url) return EMPTY_FLEET_BUNDLE;
  let cache = fleetCache.get(cfg);
  if (cache?.url !== url) {
    cache = { url, bundle: EMPTY_FLEET_BUNDLE };
    fleetCache.set(cfg, cache);
  }
  const { fleetFetchTimeoutMs, fleetCacheTtlMs, fleetErrorBackoffMs } = cfg.prompt;
  const attempt = cache.lastAttempt;
  if (attempt && attempt.at + (attempt.failed ? fleetErrorBackoffMs : fleetCacheTtlMs) > Date.now()) return cache.bundle;
  const entry = cache;
  const pending = entry.pending ??= (() => {
    const controller = new AbortController();
    const cancel = fleetFetchTimeoutMs > 0 ? startTimer(fleetFetchTimeoutMs, () => controller.abort()) : undefined;
    const current = () => entry.pending?.controller === controller;
    const result = (async () => {
      try {
        const headers = entry.etag ? { "If-None-Match": entry.etag } : undefined;
        const response = await fetch(url, { signal: controller.signal, ...(headers && { headers }) });
        if (response.status === 304) {
          await response.body?.cancel();
          if (!entry.etag) throw new Error("Fleet prompt returned unexpected HTTP 304");
          if (current()) {
            const nextEtag = response.headers.get("etag");
            if (nextEtag) entry.etag = nextEtag;
            entry.lastAttempt = { at: Date.now(), failed: false };
          }
          return entry.bundle;
        }
        if (!response.ok) {
          await response.body?.cancel();
          throw new Error(`Fleet prompt returned HTTP ${response.status}`);
        }
        const raw = await response.text();
        const bundle = parseFleetPromptPayload(raw, response.headers.get("content-type"));
        if (current()) {
          entry.bundle = bundle;
          entry.etag = response.headers.get("etag") ?? undefined;
          entry.lastAttempt = { at: Date.now(), failed: false };
        }
      } catch (err) {
        if (current()) {
          entry.lastAttempt = { at: Date.now(), failed: true };
          let label = url;
          try { const parsed = new URL(url); label = `${parsed.origin}${parsed.pathname}`; } catch { /* non-hierarchical URL */ }
          console.warn(`[fleet-prompt] fetch/parse failed for ${label}: ${errorMessage(err)}`);
        }
      } finally {
        cancel?.();
        if (current()) entry.pending = undefined;
      }
      return entry.bundle;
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
  allowPrivate?: boolean,
): Promise<{ text: string; bootstrapPaths: string[]; fleet: FleetPromptBundle }> {
  const { workspace, systemPrompt } = cfg.agent;
  const includePrivate = allowPrivate ?? (audienceMode(cfg) !== "strict" || !isSharedAudience(principal.chatType));
  signal?.throwIfAborted();
  const [bootstrap, fleet] = await raceAbort(Promise.all([
    readBootstrapPrompt(workspace, principal, [...bootstrapForLane(cfg, lane), ...(extraBootstrapFiles ?? [])], [], includePrivate),
    fleetPrompt(cfg, signal),
  ]), signal, () => signal?.reason);
  // Main / CLI turns get observe-first too (subagents carry it in their own run discipline).
  const observe = lane === "subagent" ? undefined : observeFirst;
  return {
    text: [override ?? systemPrompt, observe, outputShield ? shieldDiscipline : undefined, bootstrap.text, capabilities, fleet.base].filter(Boolean).join("\n\n"),
    bootstrapPaths: bootstrap.bootstrapPaths,
    fleet,
  };
}

function fleetPromptSettled(cfg: OodaConfig): boolean {
  const url = cfg.agent.fleetPromptUrl;
  if (!url) return true;
  const cache = fleetCache.get(cfg);
  return cache?.url === url && cache.lastAttempt?.failed === false;
}

/**
 * Per-session snapshot of the assembled static prompt prefix (base prompt, capabilities, bootstrap files, fleet bundle).
 * Built on a session's first turn and reused after, so a mid-session bootstrap edit or fleet refetch never rewrites the
 * cached prefix of a live conversation. Callers forget a session on archive, ephemeral end, or compaction, and clear all
 * snapshots on config reload, so new sessions and intentional reloads pick up edits. A failed fleet fetch is never
 * frozen into a snapshot.
 */
type StoredPromptSnapshot = { text: string; textHash?: string; bootstrapPaths: string[]; fleet?: FleetPromptOverlays };
type SessionPromptResult = { text: string; bootstrapPaths: string[]; fleet?: FleetPromptOverlays };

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
    extraBootstrapFiles?: readonly ProfileBootstrapFile[], outputShield = false, capabilities?: string,
    allowPrivate?: boolean): Promise<SessionPromptResult> {
    const { systemPrompt, workspace, fleetPromptUrl } = cfg.agent;
    const includePrivate = allowPrivate ?? (audienceMode(cfg) !== "strict" || !isSharedAudience(principal.chatType));
    const key = createHash("sha256").update(JSON.stringify([systemPrompt, workspace, fleetPromptUrl ?? null,
      includePrivate, lane, bootstrapForLane(cfg, lane), extraBootstrapFiles ?? [], outputShield, capabilities ?? null])).digest("hex");
    const hit = this.sessions.get(sessionId)?.get(key);
    if (hit) return { text: hit.text, bootstrapPaths: [...hit.bootstrapPaths], ...(hit.fleet && { fleet: hit.fleet }) };
    const built = await buildSystemPrompt(cfg, principal, undefined, lane, signal, extraBootstrapFiles, outputShield, capabilities, includePrivate);
    const overlays = fleetOverlays(built.fleet);
    if (fleetPromptSettled(cfg)) {
      let snapshots = this.sessions.get(sessionId);
      if (!snapshots) this.sessions.set(sessionId, snapshots = new Map());
      const prev = snapshots.get(key);
      if (prev) this.release(prev.textHash);
      const interned = this.intern(built.text);
      snapshots.set(key, { text: interned.text, textHash: interned.textHash, bootstrapPaths: [...built.bootstrapPaths], ...(overlays && { fleet: overlays }) });
      return { text: interned.text, bootstrapPaths: [...built.bootstrapPaths], ...(overlays && { fleet: overlays }) };
    }
    return { text: built.text, bootstrapPaths: built.bootstrapPaths, ...(overlays && { fleet: overlays }) };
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
  inheritedPaths: readonly string[] = [], allowPrivate?: boolean) {
  const skipPrivate = allowPrivate === undefined ? isSharedAudience(principal.chatType) : !allowPrivate;
  const seen = new Set(inheritedPaths);
  const files: string[] = [];
  for (const entry of bootstrapFiles) {
    const file = typeof entry === "string" ? { path: entry } : entry;
    if (skipPrivate && file.privateOnly) continue;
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
