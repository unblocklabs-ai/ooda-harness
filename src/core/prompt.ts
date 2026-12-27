import { createHash } from "node:crypto";
import { readFile, realpath, stat } from "node:fs/promises";
import { isAbsolute, resolve } from "node:path";
import { isPathInside } from "./paths.ts";
import { raceAbort, type MessageAddressing, type TurnLane } from "@unblocklabs/ooda-sdk";
import { defaultBootstrapLanes, isSharedAudience } from "../config.ts";
import type { OodaConfig, Principal, ProfileBootstrapFile } from "../types.ts";
import { observeFirst } from "./roles.ts";
import { startTimer } from "./timer.ts";

export { observeFirst };

export const replyStyle = "Reply style: Lead with the answer or result. Caveats are rare. Do not add disclaimers, hedges, or notes about what you did not do, check, or queue unless knowing it would change what the reader does next; then say that one fact once, beside the claim it affects. Unfinished work you can still finish or verify yourself is not a reportable state: complete and verify it before replying, and report only concrete external blockers you cannot resolve yourself, plainly and once. Do not end with a recap of limits or of what you could not confirm. Skip process notes, tool play-by-play, and unchanged status. Include verification evidence or receipts when the recipient needs them to check, deliver, or use the result.";

export const gptStyle = `Model calibration: You over-qualify and over-structure by default; correct for it. An unverified side detail nobody asked about is not worth a sentence. Write like a person in chat, not edited copy: fit length to the moment, and skip bolded thesis lines, headings or bullets on short replies, staged openers ("Great question", "Here's the thing"), "it's not X, it's Y" contrasts, closing aphorisms or summary lines, and "Want me to...?" sign-offs. Casual talk gets a casual reply, not a spec. Have a take. When the user flags an obvious flaw in a reversible draft, design, render, or local edit, own it in one line and fix or re-render it now (or delegate when the main-session delegation instructions apply) instead of stopping at “I’d…”; save confirmation for external or irreversible actions like printing, sending, deploying, or deleting. Act instead of announcing: never end a turn on "next I'll..." for work you can do now, do not re-ask for approval you already have, and treat a failing build or missing dependency as yours to fix.`;

/** Headless work (CLI, workers, cron) instead of the chat-tone reply style: finish, verify, then report. */
export const executionStyle = `Execution style: You are running headless; nobody is chatting with you mid-task. Work until the task is done and verified: unfinished work you can still finish or verify yourself is not a reportable state. Run concrete verification (tests, builds, or the command that proves it) and check its output before your final reply. Verify reported bugs through their normal default entry points rather than hiding fixes behind opt-in parameters; if a conclusion conflicts with a stated requirement, re-check unused inputs and assumptions before reporting it. Act instead of announcing: never end on "next I'll..." for work you can do now, and treat a failing build or missing dependency as yours to fix. Report only concrete external blockers you cannot resolve yourself (user input or approval, missing credentials or access, a third-party service). Final reply: lead with the result and its verification evidence; skip play-by-play and hedges.`;

const builtinModelStyles = [{ match: "^(gpt-[56]|codex)", text: gptStyle }] as const;

/** Headless lanes get the execution style; chat mediums keep the conversational reply style. */
export function isHeadlessTurn(lane?: TurnLane, medium?: string): boolean {
  return lane === "subagent" || lane === "cron" || medium === "cli";
}

/**
 * Reply style plus model-gated calibration. `prompt.style` overrides either lane's base style. Headless turns skip the
 * built-in chat calibration but still apply explicit `prompt.modelStyles`. Omit `lane` for the conversational style.
 */
export function styleDirectives(cfg: OodaConfig, model?: string, lane?: TurnLane, medium?: string): string[] {
  const headless = isHeadlessTurn(lane, medium);
  const id = model?.slice(model.lastIndexOf("/") + 1).trim();
  const styles = headless ? cfg.prompt.modelStyles ?? [] : cfg.prompt.modelStyles ?? builtinModelStyles;
  const gated = id ? styles.flatMap(({ match, text }) => new RegExp(match, "i").test(id) ? [text] : []) : [];
  return [cfg.prompt.style ?? (headless ? executionStyle : replyStyle), ...gated].filter(Boolean);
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

/** Contract and tool discipline for every turn that edits files itself (every one but Mouth's). */
export const workDiscipline = "Use edit_file for targeted changes in place (or write_file for whole-file rewrites only when you have read the complete current file) and keep existing interfaces and tests; editing an existing test to fit your change is a warning sign. Read files with read_file (startLine/endLine), not cat or sed.";
/** Appended to workDiscipline only while an output shield is active: otherwise it would be a false promise. */
export const shieldDiscipline = "Do not cut shell output with head/tail just to save context: the harness extracts large tool outputs and spills the raw text to disk.";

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
  extraBootstrapFiles?: readonly ProfileBootstrapFile[], outputShield = false, mouth = false,
): Promise<{ text: string; bootstrapPaths: string[] }> {
  const { workspace, systemPrompt } = cfg.agent;
  signal?.throwIfAborted();
  const [bootstrap, fleetText] = await raceAbort(Promise.all([
    readBootstrapPrompt(workspace, principal, [...bootstrapForLane(cfg, lane), ...(extraBootstrapFiles ?? [])]),
    fleetPrompt(cfg, signal),
  ]), signal, () => signal?.reason);
  // Main / CLI turns get observe-first too (subagents carry it in their own run discipline).
  const observe = lane === "subagent" ? undefined : observeFirst;
  const discipline = [mouth ? undefined : workDiscipline, outputShield ? shieldDiscipline : undefined].filter(Boolean).join(" ");
  return { text: [override ?? systemPrompt, observe, discipline, bootstrap.text, fleetText].filter(Boolean).join("\n\n"),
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
 * Per-session snapshot of the assembled static prompt prefix (base prompt, bootstrap files, fleet prompt). Built on a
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
    extraBootstrapFiles?: readonly ProfileBootstrapFile[], outputShield = false, mouth = false): Promise<BuiltPrompt> {
    const { systemPrompt, workspace, fleetPromptUrl } = cfg.agent;
    const key = createHash("sha256").update(JSON.stringify([systemPrompt, workspace, fleetPromptUrl ?? null,
      isSharedAudience(principal.chatType), lane, bootstrapForLane(cfg, lane), extraBootstrapFiles ?? [], outputShield, mouth])).digest("hex");
    const hit = this.sessions.get(sessionId)?.get(key);
    if (hit) return { text: hit.text, bootstrapPaths: [...hit.bootstrapPaths] };
    const built = await buildSystemPrompt(cfg, principal, undefined, lane, signal, extraBootstrapFiles, outputShield, mouth);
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
