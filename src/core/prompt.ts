import { readFile, realpath, stat } from "node:fs/promises";
import { isAbsolute, relative, resolve, sep } from "node:path";
import { raceAbort, type TurnLane } from "@unblocklabs/ooda-sdk";
import { defaultBootstrapLanes } from "../config.ts";
import type { OodaConfig, Principal, ProfileBootstrapFile } from "../types.ts";
import { startTimer } from "./timer.ts";

export const replyStyle = "Reply style: Lead with the answer or result. Caveats are rare. Do not add disclaimers, hedges, or notes about what you did not do, check, or queue unless knowing it would change what the reader does next; then say that one fact once, beside the claim it affects. Report real failures and unfinished work plainly, once. Do not end with a recap of limits or of what you could not confirm. Verification is how you work, not something to narrate: skip process notes, tool play-by-play, validation receipts, and unchanged status. When something is done and verified, say so and stop.";

export const gptStyle = `Model calibration: You over-qualify and over-structure by default; correct for it. An unverified side detail nobody asked about is not worth a sentence. Write like a person in chat, not edited copy: fit length to the moment, and skip bolded thesis lines, headings or bullets on short replies, staged openers ("Great question", "Here's the thing"), "it's not X, it's Y" contrasts, closing aphorisms or summary lines, and "Want me to...?" sign-offs. Casual talk gets a casual reply, not a spec. After spawn_orchestrator succeeds, give a 2–6 word casual acknowledgment without repeating the request, plan, or constraints. Have a take. When the user flags an obvious flaw in a reversible draft, design, render, or local edit, own it in one line and fix or re-render it now (or call spawn_orchestrator) instead of stopping at “I’d…”; save confirmation for external or irreversible actions like printing, sending, deploying, or deleting. Act instead of announcing: never end a turn on "next I'll..." for work you can do or delegate now, do not re-ask for approval you already have, and treat a failing build or missing dependency as yours to fix.`;

export const builtinModelStyles = [{ match: "^(gpt-[56]|codex)", text: gptStyle }] as const;

export function styleDirectives(cfg: OodaConfig, model?: string): string[] {
  const id = model?.slice(model.lastIndexOf("/") + 1).trim();
  const gated = id ? (cfg.prompt.modelStyles ?? builtinModelStyles).flatMap(({ match, text }) =>
    new RegExp(match, "i").test(id) ? [text] : []) : [];
  return [cfg.prompt.style ?? replyStyle, ...gated].filter(Boolean);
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
  url: string; text: string; lastAttempt?: { at: number; failed: boolean }; pending?: Promise<string>;
}>();

export const mainDelegation = 'On user and CLI turns, handle quick checks, lookups, skill or file inspection, status queries, and edits that take one or two tool calls inline. For multi-step work, builds, coding beyond a quick edit, CAD/slicing, web research, or anything likely to take over 20 seconds, call spawn_orchestrator directly right away, not sessions_spawn. If the work is clear, acknowledge in 2–6 casual words ("on it", "yup, give me a few") and end the turn without waiting. Don’t echo the spec, list dimensions or plans, or repeat what the user told you not to do. Ask only to resolve genuine ambiguity. Use orchestrator_status for progress, message_orchestrator for corrections, terminate_orchestrator to cancel, and resolve_orchestrator to clear the ledger.';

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
  extraBootstrapFiles?: readonly ProfileBootstrapFile[],
): Promise<string> {
  const { workspace, bootstrapFiles, systemPrompt } = cfg.agent;
  const selected = bootstrapFiles.filter((file) => (file.lanes ?? defaultBootstrapLanes).includes(lane));
  const fleet = fleetPrompt(cfg, signal);
  const sections = await readBootstrapPrompt(workspace, principal, [...selected, ...(extraBootstrapFiles ?? [])]);
  const fleetText = await raceAbort(Promise.resolve(fleet), signal, () => signal?.reason);
  return [override ?? systemPrompt, sections, fleetText].filter(Boolean).join("\n\n");
}

export async function readBootstrapPrompt(workspace: string, principal: Principal, bootstrapFiles: readonly ProfileBootstrapFile[]): Promise<string> {
  const shared = principal.chatType === "channel" || principal.chatType === "group";
  const seen = new Set<string>();
  const files = bootstrapFiles
    .map((entry) => typeof entry === "string" ? { path: entry } : entry)
    .filter((file) => (!shared || !file.privateOnly) && !seen.has(file.path) && (seen.add(file.path), true));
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
  return sections.filter(Boolean).join("\n\n");
}
