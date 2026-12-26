import { renderDeclarations } from "@earendil-works/pi-codemode/declarations";
import { raceAbort, withTimeoutSignal } from "@unblocklabs/ooda-sdk";
import type { CanonicalEvent, OodaTool, ToolRelevanceCandidate, ToolRelevanceInput, ToolRelevanceScorer, WakeContribution, WakeContributor } from "@unblocklabs/ooda-sdk";
import { directToolNames, isSharedAudience } from "../config.ts";
import { redundantCronAliases } from "../cron/tools.ts";
import { lifecycleAliases, redundantLifecycleAliases } from "../subagents/tool-names.ts";
import { inlinedCodemodeTools, pinnedToolNames } from "../runners/pi-history.ts";
import type { CodemodeConfig, OodaConfig } from "../types.ts";
import { rankToolsBm25 } from "./bm25.ts";
import type { ToolRegistry } from "./registry.ts";

export const TOOL_WHISPERER_WAKE_ID = "ooda-tool-whisperer";

export interface ToolWhispererDeps {
  cfg: () => OodaConfig;
  tools: ToolRegistry;
  getScorer: () => ToolRelevanceScorer | undefined;
  getRunCodemode: (runId: string) => CodemodeConfig | undefined;
  getRunRunner: (runId: string) => string | undefined;
  /** The parent's tools a forked run lists in codemode instead of its own; absent = the run lists what it may call. */
  getRunDeclaredTools?: (runId: string) => readonly string[] | undefined;
  /** Wake blocks the session's transcript still replays, so a restarted daemon does not whisper the same tools again. */
  persistedBlocks?: (sessionId: string) => readonly string[];
}

export interface ToolWhispererWakeContributor extends WakeContributor {
  confirm(sessionId: string, runId?: string): void;
  forget(sessionId: string): void;
}

const noopExecute = () => undefined;

const isTimeout = (err: unknown): boolean => err instanceof Error && err.name === "TimeoutError";

function truncateDescription(description: string, maxChars: number): string {
  return maxChars > 0 && description.length > maxChars ? description.slice(0, maxChars) : description;
}

/** The identifier a tool is declared under in codemode; whispered tools are remembered by it. */
const declaredName = (name: string) => name.replace(/[^A-Za-z0-9_$]/gu, "_");

/** Tools declared by every `<relevant_tools>` block in persisted wake context. */
function whisperedTools(blocks: readonly string[]): Set<string> {
  const names = new Set<string>();
  for (const block of blocks) for (const [, body] of block.matchAll(/<relevant_tools>\n([\s\S]*?)\n<\/relevant_tools>/gu)) {
    for (const [, name] of body!.matchAll(/^ {2}([A-Za-z_$][\w$]*)\(/gmu)) names.add(name!);
  }
  return names;
}

/** The last `maxTurns` visible user turns before this one, with the replies to them. */
function recentConversation(events: readonly CanonicalEvent[], currentEventId: string | undefined, maxTurns: number, maxChars: number) {
  const turns: { role: "user" | "assistant"; text: string }[] = [];
  let users = 0;
  for (let i = events.length - 1; i >= 0 && users < maxTurns; i--) {
    const { eventId, kind, role, visibility, payload } = events[i]!;
    if (eventId === currentEventId || visibility.isHidden || visibility.isSynthetic || payload.internalWake) continue;
    if ((kind !== "user" && kind !== "assistant") || (role !== "user" && role !== "assistant")) continue;
    const text = (visibility.display ?? (typeof payload.text === "string" ? payload.text : "")).trim();
    if (!text) continue;
    // A long reply usually ends with the question a short prompt answers: keep both ends.
    const half = Math.floor(maxChars / 2);
    turns.push({ role, text: maxChars > 0 && text.length > maxChars ? `${text.slice(0, maxChars - half)} … ${half ? text.slice(-half) : ""}` : text });
    if (role === "user") users++;
  }
  return turns.reverse();
}

const GENERIC_TOOL_STEMS = new Set([
  "tool", "tools", "core", "agent", "exec", "live", "read", "write", "list", "send",
  "find", "open", "close", "file", "files", "text", "data", "json", "code", "task",
  "test", "fixture", "admin", "plugin", "helper", "utils", "main", "default",
]);

// Basic built-in direct tools often accompany another hidden tool in multi-step prompts
// (e.g. "use read_file on the invoice then email it"), so naming them alone must NOT skip scoring.
const BASIC_DIRECT_TOOLS = new Set([
  "read_file", "write_file", "edit_file", "apply_patch", "bash", "shell", "exec",
  "ls", "find", "grep", "glob", "codemode", "process", "sleep",
  // Lifecycle tools are prompted by role; their names are also everyday words in chat ("report", "objectives").
  "subagents", "report", "objectives", ...Object.keys(lifecycleAliases),
]);

// Common action/domain cues that frequently map to hidden tools whose prefix differs from the English word
// (e.g. "email" -> gmail_*, "calendar" -> gcal_*, "ticket" -> linear_*, "pr" -> github_*).
const EXTRA_HIDDEN_DOMAIN_CUES_RE = /\b(?:e-?mail|emails|calendar|calendars|invite|meeting|slack|dm|imessage|sms|text message|tweet|ticket|issue|jira|linear|notion|github|pull request|invoice|billing|stripe|shopify|sheet|spreadsheet|google doc|drive)\b/iu;

function escapeRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");
}

const MAX_WHISPERER_REGEX_CACHE = 4_096;

interface ToolNamePatterns {
  readonly backtick: RegExp;
  readonly toolsDot: RegExp;
  readonly bare?: RegExp;
}

const toolNamePatternCache = new Map<string, ToolNamePatterns>();
const stemPatternCache = new Map<string, RegExp>();
const candidateStemsCache = new Map<string, readonly { stem: string; re: RegExp }[]>();

function getToolNamePatterns(toolName: string): ToolNamePatterns {
  const cached = toolNamePatternCache.get(toolName);
  if (cached) return cached;
  const escaped = escapeRegex(toolName);
  const patterns: ToolNamePatterns = {
    backtick: new RegExp("`" + escaped + "`", "iu"),
    toolsDot: new RegExp(`(?<![A-Za-z0-9_])tools\\.${escaped}(?![A-Za-z0-9_\\-/]|\\.\\w)`, "iu"),
    // Exclude file paths and extensions like "/tmp/stripe_invoices.csv" or "send_email.py".
    ...(toolName.includes("_") || toolName.includes("-")
      ? { bare: new RegExp(`(?<![A-Za-z0-9_\\-/.])${escaped}(?![A-Za-z0-9_\\-/]|\\.\\w)`, "iu") }
      : {}),
  };
  if (toolNamePatternCache.size >= MAX_WHISPERER_REGEX_CACHE) toolNamePatternCache.clear();
  toolNamePatternCache.set(toolName, patterns);
  return patterns;
}

function getStemPattern(stem: string): RegExp {
  const cached = stemPatternCache.get(stem);
  if (cached) return cached;
  const re = new RegExp(`(?<![A-Za-z0-9_])${escapeRegex(stem)}(?![A-Za-z0-9_])`, "iu");
  if (stemPatternCache.size >= MAX_WHISPERER_REGEX_CACHE) stemPatternCache.clear();
  stemPatternCache.set(stem, re);
  return re;
}

/** True when the prompt explicitly references a tool by exact identifier (underscored/hyphenated, backticked, or tools.<name>). */
function promptExplicitlyNamesTool(prompt: string, toolName: string): boolean {
  const patterns = getToolNamePatterns(toolName);
  if (patterns.backtick.test(prompt)) return true;
  if (patterns.toolsDot.test(prompt)) return true;
  if (patterns.bare?.test(prompt)) return true;
  return false;
}

function candidateDomainStemEntries(candidate: ToolRelevanceCandidate): readonly { stem: string; re: RegExp }[] {
  const key = `${candidate.name}\0${candidate.namespace ?? ""}`;
  const cached = candidateStemsCache.get(key);
  if (cached) return cached;
  const stems = new Set<string>();
  const lowerName = candidate.name.toLowerCase();
  const sep = lowerName.search(/[_-]/u);
  if (sep >= 2) {
    const prefix = lowerName.slice(0, sep);
    if (!GENERIC_TOOL_STEMS.has(prefix)) stems.add(prefix);
  } else if (sep === -1 && lowerName.length >= 5 && !GENERIC_TOOL_STEMS.has(lowerName)) {
    stems.add(lowerName);
  }
  if (candidate.namespace) {
    const ns = candidate.namespace
      .toLowerCase()
      .replace(/^(?:mcp|plugin):/u, "")
      .replace(/^@[^/]+\//u, "")
      .replace(/^(?:ooda|unblock)-/u, "");
    const nsFirst = ns.split(/[_-]/u)[0] ?? "";
    if (nsFirst.length >= 3 && !GENERIC_TOOL_STEMS.has(nsFirst)) stems.add(nsFirst);
    if (ns.length >= 3 && !ns.includes("-") && !GENERIC_TOOL_STEMS.has(ns)) stems.add(ns);
  }
  const entries = [...stems].map((stem) => ({ stem, re: getStemPattern(stem) }));
  if (candidateStemsCache.size >= MAX_WHISPERER_REGEX_CACHE) candidateStemsCache.clear();
  candidateStemsCache.set(key, entries);
  return entries;
}

function promptHintsOtherHiddenCandidate(
  prompt: string,
  candidates: ToolRelevanceCandidate[],
  excludedNames: Set<string>,
): boolean {
  const checked = new Set<string>();
  for (const candidate of candidates) {
    if (excludedNames.has(candidate.name)) continue;
    for (const { stem, re } of candidateDomainStemEntries(candidate)) {
      if (checked.has(stem)) continue;
      checked.add(stem);
      if (re.test(prompt)) {
        return true;
      }
    }
  }
  return false;
}

export function createToolWhisperer(deps: ToolWhispererDeps): ToolWhispererWakeContributor {
  const committed = new Map<string, Set<string>>();
  const pending = new Map<string, { runId: string; names: string[] }>();
  const known = (sessionId: string): Set<string> => {
    let names = committed.get(sessionId);
    if (!names) committed.set(sessionId, names = whisperedTools(deps.persistedBlocks?.(sessionId) ?? []));
    return names;
  };

  return {
    id: TOOL_WHISPERER_WAKE_ID,
    deadlineMs: 0,
    confirm(sessionId: string, runId?: string): void {
      const entry = pending.get(sessionId);
      if (!entry || (runId !== undefined && entry.runId !== runId)) return;
      pending.delete(sessionId);
      const seen = known(sessionId);
      for (const name of entry.names) seen.add(declaredName(name));
    },
    /** The blocks are no longer replayed, whatever the stored transcript still holds: whisper from scratch. */
    onWakeContextReset(sessionId: string): void {
      pending.delete(sessionId);
      committed.set(sessionId, new Set());
    },
    forget(sessionId: string): void {
      pending.delete(sessionId);
      committed.delete(sessionId);
    },
    async contribute(ctx): Promise<WakeContribution | null> {
      try {
        const cfg = deps.cfg();
        const settings = cfg.runtime.toolWhisperer;
        if (!settings.enabled || ctx.signal?.aborted) return null;
        // Child-completion and reminder wakes carry their own instructions; no tool hints for them.
        if (ctx.internalWake) return null;
        if (settings.lanes && !settings.lanes.includes(ctx.lane)) return null;
        const fallbackEnabled = settings.fallback === "bm25";
        const scorer = deps.getScorer();
        if (!scorer && !fallbackEnabled) return null;
        if (deps.getRunRunner(ctx.runId) !== "pi") return null;
        const codemode = deps.getRunCodemode(ctx.runId) ?? cfg.runtime.codemode;
        if (codemode.mode !== "only") return null;
        if (!ctx.prompt.trim()) return null;
        const prompt = (ctx.cleanUserText?.trim() ? ctx.cleanUserText : ctx.prompt).trim();

        const { agentId, sessionId, sessionKey, conversationId, lane, principal, jobId } = ctx;
        const allowedNames = ctx.allowedToolNames
          ?? deps.tools.available(principal, jobId, { agentId, sessionId, sessionKey, conversationId, lane, principal, jobId });
        const authorized = deps.tools.list(allowedNames).filter((tool) => deps.tools.runAllows(ctx.runId, tool.name));
        if (!authorized.length) return null;

        const direct = new Set(directToolNames(codemode));
        const declared = deps.getRunDeclaredTools?.(ctx.runId);
        const listed = declared ? deps.tools.list([...declared]) : authorized;
        const granted = [...listed, ...authorized].map((tool) => tool.name);
        const deferred = new Set([...redundantCronAliases(granted), ...redundantLifecycleAliases(granted)]);
        // Tools the prompt already declares in full need no hint: only those left out of `inlineBudget` are candidates.
        // Pinned tools stay in this list because they spend that budget too.
        const inlined = inlinedCodemodeTools(listed
          .filter(({ name }) => name !== "codemode" && !direct.has(name) && !deferred.has(name))
          .map(({ name, description, parameters, outputSchema }) =>
            ({ name, description, parameters, outputSchema, namespace: { name: deps.tools.source(name) } })), codemode);
        // A forked run's prompt shows direct and pinned tools only if the parent declared them.
        const directOrPinned = (name: string) => direct.has(name) || pinnedToolNames.has(name);
        const visible = (name: string) => inlined.has(name) || (directOrPinned(name) && (!declared || declared.includes(name)));
        const hiddenByName = new Map<string, OodaTool>();
        const candidates: ToolRelevanceCandidate[] = [];
        for (const tool of authorized) {
          if (tool.name === "codemode" || deferred.has(tool.name) || visible(tool.name)) continue;
          hiddenByName.set(tool.name, tool);
          candidates.push({
            name: tool.name,
            namespace: deps.tools.source(tool.name),
            description: truncateDescription(tool.description, settings.maxDescriptionChars),
          });
        }
        if (!candidates.length) return null;

        const replayed = ctx.contextStrategy === "append" && cfg.runtime.persistWakeContext && !isSharedAudience(ctx.principal.chatType);
        const alreadyEmitted = replayed ? known(ctx.sessionId) : undefined;
        if (alreadyEmitted?.size && candidates.every((candidate) => alreadyEmitted.has(declaredName(candidate.name)))) return null;

        const namedHidden = new Set<string>();
        const namedDomainDirect = new Set<string>();
        if (settings.namedToolFastPath !== false) {
          for (const candidate of candidates) {
            if (promptExplicitlyNamesTool(prompt, candidate.name)) namedHidden.add(candidate.name);
          }
          for (const tool of authorized) {
            if ((visible(tool.name) || directOrPinned(tool.name))
              && !BASIC_DIRECT_TOOLS.has(tool.name)
              && promptExplicitlyNamesTool(prompt, tool.name)) {
              namedDomainDirect.add(tool.name);
            }
          }
        }

        const otherHiddenStemHinted = promptHintsOtherHiddenCandidate(prompt, candidates, namedHidden);
        const canShortCircuit = !otherHiddenStemHinted && (
          // Every fork handoff names `report`: an undeclared direct tool must not skip scoring any more than a visible one.
          [...namedHidden].some((name) => !directOrPinned(name))
          || (namedDomainDirect.size > 0 && !EXTRA_HIDDEN_DOMAIN_CUES_RE.test(prompt))
        );

        const allowedNamedHidden = [...namedHidden]
          .filter((name) => deps.tools.runAllows(ctx.runId, name))
          .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));

        let rankedNames: string[];
        if (canShortCircuit) {
          rankedNames = allowedNamedHidden;
        } else {
          let useBm25Fallback = !scorer;
          const best = new Map<string, number>();
          for (const name of allowedNamedHidden) best.set(name, 1);

          if (scorer) {
            const recentTurns = recentConversation(ctx.recentEvents ?? [], ctx.ingressEventId,
              settings.recentTurns ?? 4, settings.recentTurnMaxChars ?? 500);
            const input: ToolRelevanceInput = { prompt, lane: ctx.lane, medium: ctx.principal.medium, candidates,
              ...(recentTurns.length && { recentTurns }) };
            const run = (signal: AbortSignal) => raceAbort(scorer.score(input, { signal }), signal, () => signal.reason);
            let scores: Awaited<ReturnType<ToolRelevanceScorer["score"]>> | undefined;
            try {
              scores = settings.timeoutMs > 0
                ? await withTimeoutSignal(settings.timeoutMs, ctx.signal, () => new DOMException("Tool whisperer timed out", "TimeoutError"), run)
                : await run(ctx.signal ?? new AbortController().signal);
            } catch (err) {
              if (ctx.signal?.aborted) return null;
              // Without a hint to fall back on, the timeout is rethrown and the engine logs the wake as `timeout`.
              if (isTimeout(err) && (fallbackEnabled || best.size)) {
                console.warn(`[tool-whisperer] scorer timed out; using ${fallbackEnabled ? "bm25" : "tools named in the prompt"}`,
                  { runId: ctx.runId, candidates: candidates.length });
              }
              if (fallbackEnabled) {
                useBm25Fallback = true;
              } else if (!best.size) {
                // If explicitly named hidden tools already matched, keep them even if the remote scorer fails/times out.
                throw err;
              }
            }

            if (!useBm25Fallback) {
              for (const item of scores ?? []) {
                if (!item || typeof item.name !== "string" || typeof item.score !== "number" || !Number.isFinite(item.score)) continue;
                if (!hiddenByName.has(item.name) || item.score < settings.minScore) continue;
                if (!deps.tools.runAllows(ctx.runId, item.name)) continue;
                const prev = best.get(item.name);
                if (prev === undefined || item.score > prev) best.set(item.name, item.score);
              }
            }
          }

          if (useBm25Fallback) {
            const bm25MinScore = settings.bm25MinScore ?? 0;
            const bm25TopK = settings.bm25FallbackTopK ?? 0;
            const bm25Filtered = rankToolsBm25(prompt, candidates).filter(
              (match) =>
                match.score > 0
                && match.score >= bm25MinScore
                && hiddenByName.has(match.name)
                && deps.tools.runAllows(ctx.runId, match.name),
            );
            const bm25Selected = bm25TopK > 0 ? bm25Filtered.slice(0, bm25TopK) : bm25Filtered;
            const merged = [...allowedNamedHidden];
            const seen = new Set(merged);
            for (const match of bm25Selected) {
              if (!seen.has(match.name)) {
                seen.add(match.name);
                merged.push(match.name);
              }
            }
            rankedNames = merged;
          } else {
            rankedNames = [...best.entries()]
              .sort(([aName, aScore], [bName, bScore]) => bScore - aScore || (aName < bName ? -1 : aName > bName ? 1 : 0))
              .map(([name]) => name);
          }
        }
        if (!rankedNames.length) return null;

        const selected = settings.maxTools > 0 ? rankedNames.slice(0, settings.maxTools) : rankedNames;
        const fresh = alreadyEmitted ? selected.filter((name) => !alreadyEmitted.has(declaredName(name))) : selected;
        if (!fresh.length) return null;

        if (replayed) pending.set(ctx.sessionId, { runId: ctx.runId, names: fresh });
        const declarations = renderDeclarations({
          tools: fresh.map((name) => {
            const tool = hiddenByName.get(name)!;
            return {
              name: tool.name,
              description: tool.description,
              inputSchema: tool.parameters,
              outputSchema: tool.outputSchema,
              execute: noopExecute,
            };
          }),
        }).replace(/<\/relevant_tools>/giu, "<\\/relevant_tools>");
        return {
          contextBlocks: [
            `<relevant_tools>\nRelevant hidden tools for this turn (call via codemode as tools.<name>(args)):\n${declarations}\n</relevant_tools>`,
          ],
        };
      } catch (err) {
        if (isTimeout(err)) throw err;
        return null;
      }
    },
  };
}
