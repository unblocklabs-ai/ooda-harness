import { renderDeclarations } from "@earendil-works/pi-codemode/declarations";
import { raceAbort, withTimeoutSignal } from "@unblocklabs/ooda-sdk";
import type { OodaTool, ToolRelevanceCandidate, ToolRelevanceScorer, WakeContribution, WakeContributor } from "@unblocklabs/ooda-sdk";
import { directToolNames, isSharedAudience } from "../config.ts";
import { redundantCronAliases } from "../cron/tools.ts";
import { pinnedToolNames } from "../runners/pi-history.ts";
import type { CodemodeConfig, OodaConfig } from "../types.ts";
import type { ToolRegistry } from "./registry.ts";

export const TOOL_WHISPERER_WAKE_ID = "ooda-tool-whisperer";

export interface ToolWhispererDeps {
  cfg: () => OodaConfig;
  tools: ToolRegistry;
  getScorer: () => ToolRelevanceScorer | undefined;
  getRunCodemode: (runId: string) => CodemodeConfig | undefined;
  getRunRunner: (runId: string) => string | undefined;
}

export interface ToolWhispererWakeContributor extends WakeContributor {
  confirm(sessionId: string, runId?: string): void;
  forget(sessionId: string): void;
}

const noopExecute = () => undefined;

function truncateDescription(description: string, maxChars: number): string {
  return maxChars > 0 && description.length > maxChars ? description.slice(0, maxChars) : description;
}

export function createToolWhisperer(deps: ToolWhispererDeps): ToolWhispererWakeContributor {
  const committed = new Map<string, Set<string>>();
  const pending = new Map<string, { runId: string; names: string[] }>();

  return {
    id: TOOL_WHISPERER_WAKE_ID,
    deadlineMs: 0,
    confirm(sessionId: string, runId?: string): void {
      const entry = pending.get(sessionId);
      if (!entry || (runId !== undefined && entry.runId !== runId)) return;
      pending.delete(sessionId);
      const seen = committed.get(sessionId) ?? new Set<string>();
      for (const name of entry.names) seen.add(name);
      committed.set(sessionId, seen);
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
        const scorer = deps.getScorer();
        if (!scorer) return null;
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
        const deferred = redundantCronAliases(authorized.map((tool) => tool.name));
        const hiddenByName = new Map<string, OodaTool>();
        const candidates: ToolRelevanceCandidate[] = [];
        for (const tool of authorized) {
          if (tool.name === "codemode" || direct.has(tool.name) || deferred.has(tool.name) || pinnedToolNames.has(tool.name)) continue;
          hiddenByName.set(tool.name, tool);
          candidates.push({
            name: tool.name,
            namespace: deps.tools.source(tool.name),
            description: truncateDescription(tool.description, settings.maxDescriptionChars),
          });
        }
        if (!candidates.length) return null;

        const replayed = ctx.contextStrategy === "append" && cfg.runtime.persistWakeContext && !isSharedAudience(ctx.principal.chatType);
        const alreadyEmitted = replayed ? committed.get(ctx.sessionId) : undefined;
        if (alreadyEmitted?.size && candidates.every((candidate) => alreadyEmitted.has(candidate.name))) return null;

        const input = { prompt, lane: ctx.lane, candidates };
        const run = (signal: AbortSignal) => raceAbort(scorer.score(input, { signal }), signal);
        const scores = settings.timeoutMs > 0
          ? await withTimeoutSignal(settings.timeoutMs, ctx.signal, () => new DOMException("Tool whisperer timed out", "TimeoutError"), run)
          : await run(ctx.signal ?? new AbortController().signal);

        const best = new Map<string, number>();
        for (const item of scores ?? []) {
          if (!item || typeof item.name !== "string" || typeof item.score !== "number" || !Number.isFinite(item.score)) continue;
          if (!hiddenByName.has(item.name) || item.score < settings.minScore) continue;
          if (!deps.tools.runAllows(ctx.runId, item.name)) continue;
          const prev = best.get(item.name);
          if (prev === undefined || item.score > prev) best.set(item.name, item.score);
        }
        if (!best.size) return null;

        const ranked = [...best.entries()]
          .sort(([aName, aScore], [bName, bScore]) => bScore - aScore || (aName < bName ? -1 : aName > bName ? 1 : 0));
        const selected = settings.maxTools > 0 ? ranked.slice(0, settings.maxTools) : ranked;
        const fresh = alreadyEmitted ? selected.filter(([name]) => !alreadyEmitted.has(name)) : selected;
        if (!fresh.length) return null;

        if (replayed) pending.set(ctx.sessionId, { runId: ctx.runId, names: fresh.map(([name]) => name) });
        const declarations = renderDeclarations({
          tools: fresh.map(([name]) => {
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
      } catch {
        return null;
      }
    },
  };
}
