import {
  raceAbort, withTimeoutSignal, type RunnerRecordedToolCall, type TurnCompletionGate, type TurnCompletionGateResult,
  type TurnCompletionGateVerdict, type TurnLane, type WorkerHarnessFacts,
} from "@unblocklabs/ooda-sdk";
import { orchestratorTools } from "../subagents/tool-names.ts";
import type { CompletionGateConfig } from "../types.ts";

/** Custom message that continues a gated turn. It stays in history: a pure tail append keeps the cached prefix. */
export const COMPLETION_GATE_BOUNCE = "ooda-completion-gate";

const delegationTools: ReadonlySet<string> = new Set([orchestratorTools.spawn, "sessions_spawn"]);

/** The turn handed its work off: a successful spawn_orchestrator, or it ended right after a successful spawn. */
export function onlyDelegated(calls: readonly RunnerRecordedToolCall[]): boolean {
  const ok = calls.filter(({ isError }) => !isError);
  return ok.some(({ toolName }) => toolName === orchestratorTools.spawn) || delegationTools.has(ok.at(-1)?.toolName ?? "");
}

export function completionBounceText(result: TurnCompletionGateResult, minConfidence: number): string {
  const reasons = [
    result.notAchievedProb >= minConfidence && "a requirement of the objective still looks unfinished or unverified",
    result.flags.some(({ kind }) => kind === "gave_up_early") && "it looks like you stopped early, without enough inspection",
    result.flags.some(({ kind }) => kind === "unverified_claim") &&
      "your reply claims completion or verification that the harness facts do not support",
  ].filter(Boolean);
  return `[Completion check] This turn is not done yet: ${reasons.join("; ") || "the objective does not look achieved"}. `
    + "List each explicit requirement and constraint of the objective that is not yet met or verified. Finish what you can do "
    + "yourself, then run concrete verification (tests, builds, or commands) and check its output. Stop only on a genuine "
    + "external blocker you cannot resolve yourself (user input or approval, missing credentials or access, a third-party "
    + "service), and name it. End with a complete final reply; it replaces your previous one.";
}

export interface CompletionGateRunOptions {
  /** Read on every check, so a hot-reloaded `completionGate` applies to the next decision. */
  config: () => CompletionGateConfig;
  gate: () => TurnCompletionGate | undefined;
  lane: TurnLane;
  objective: string;
  /** The turn's live top-level tool calls. */
  toolCalls: readonly RunnerRecordedToolCall[];
  facts: () => WorkerHarnessFacts;
  signal: AbortSignal;
}

/**
 * The completion gate for one runner turn. `check` runs when the model finished cleanly and returns the next bounce
 * text, or `undefined` to release. Skips (no d1 call): plain chat, a delegation ack, a bounce that ran no new tool
 * calls, and an exhausted `maxBounces`. Any gate failure or timeout releases.
 */
export function completionGateRun(options: CompletionGateRunOptions) {
  const { toolCalls, signal } = options;
  let bounces = 0;
  let toolsAtBounce = 0;
  let verdict: TurnCompletionGateVerdict | undefined;
  const release = (reason: string): undefined => {
    if (verdict?.verdict === "bounce") verdict = { ...verdict, verdict: "release", reason };
    return undefined;
  };
  return {
    get verdict() { return verdict; },
    async check(finalText: string): Promise<string | undefined> {
      const cfg = options.config();
      const gate = options.gate();
      if (!gate || !cfg.enabled || !cfg.lanes.includes(options.lane)) return release("gate_off");
      if (bounces && toolCalls.length === toolsAtBounce) return release("no_progress_after_bounce");
      if (cfg.maxBounces > 0 && bounces >= cfg.maxBounces) return release("max_bounces");
      if (toolCalls.length < cfg.minToolCalls) return release("chat");
      if (onlyDelegated(toolCalls)) return release("delegated");
      const input = { objective: options.objective, finalText, harnessFacts: options.facts(), lane: options.lane,
        minConfidence: cfg.minConfidence };
      const judged = await withTimeoutSignal(cfg.timeoutMs, signal, () => new DOMException("Completion gate timed out", "TimeoutError"),
        (gateSignal) => raceAbort(gate(input, { signal: gateSignal }), gateSignal)).catch(() => null);
      if (signal.aborted) return;
      if (!judged) return release("gate_unavailable");
      verdict = { ...judged, bounces };
      if (judged.verdict !== "bounce") return;
      verdict.bounces = ++bounces;
      toolsAtBounce = toolCalls.length;
      return completionBounceText(judged, cfg.minConfidence);
    },
  };
}
