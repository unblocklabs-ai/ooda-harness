import {
  raceAbort, withTimeoutSignal, type CompletionGateRemediationMode, type RunnerRecordedToolCall, type TurnCompletionGate,
  type TurnCompletionGateResult, type TurnCompletionGateVerdict, type TurnLane, type WorkerHarnessFacts,
} from "@unblocklabs/ooda-sdk";
import { orchestratorTools } from "../subagents/tool-names.ts";
import type { CompletionGateConfig } from "../types.ts";

/** Custom message that continues a gated turn. It stays in history: a pure tail append keeps the cached prefix. */
export const COMPLETION_GATE_BOUNCE = "ooda-completion-gate";

const startsOrchestrator = ({ toolName, args }: RunnerRecordedToolCall) => toolName === orchestratorTools.spawn
  || (toolName === "objectives" && ["start", "continue", "resume"].includes(String(args?.action)));
/** Action-aware: `subagents` and `objectives` also wait, inspect, and steer, which hand nothing off. */
const delegates = (call: RunnerRecordedToolCall) => startsOrchestrator(call) || call.toolName === "sessions_spawn"
  || (call.toolName === "subagents" && call.args?.action === "spawn");

const REMEDIATION_GUIDANCE: Readonly<Record<Exclude<CompletionGateRemediationMode, "complete">, string>> = {
  unverified_work:
    "Run concrete verification (tests, builds, or live commands) on what you changed and inspect its output before replying.",
  opt_in_default_broken:
    "A reported symptom appears fixed only behind an opt-in parameter, flag, or new API while default behavior remains broken. Make the normal default path fix the symptom for existing callers (unless the objective explicitly asked for opt-in behavior), then verify it.",
  premature_infeasible:
    "Before concluding a stated requirement is impossible or infeasible, re-check unused inputs, constraints, and assumptions once. If it genuinely holds, reply with the exact decisive proof.",
  unfinished_steps:
    "List each explicit requirement and constraint of the objective that is still unfinished, complete what you can locally with available tools, and verify the result.",
};

/**
 * The turn handed its work off: it started an orchestrator, it ended right after a successful spawn, or it spawned
 * and its children are still running (it never waited for them).
 */
function onlyDelegated(calls: readonly RunnerRecordedToolCall[], childrenRunning = false): boolean {
  const ok = calls.filter(({ isError }) => !isError);
  const last = ok.at(-1);
  return ok.some(startsOrchestrator) || (last !== undefined && delegates(last)) || (childrenRunning && ok.some(delegates));
}

function completionBounceText(result: TurnCompletionGateResult, minConfidence: number): string {
  const { remediation } = result;
  // A low-confidence mode is a guess: it neither names a reason nor steers the retry.
  const mode = remediation && remediation.choice !== "complete" && remediation.confidence >= minConfidence
    ? remediation.choice : undefined;
  const reasons = [
    result.notAchievedProb >= minConfidence && "a requirement of the objective still looks unfinished or unverified",
    result.flags.some(({ kind }) => kind === "gave_up_early") && "it looks like you stopped early, without enough inspection",
    result.flags.some(({ kind }) => kind === "unverified_claim") &&
      "your reply claims completion or verification that the harness facts do not support",
    mode && `classified as ${mode}`,
  ].filter(Boolean);
  const body = mode ? REMEDIATION_GUIDANCE[mode] :
    "List each explicit requirement and constraint of the objective that is not yet met or verified. Finish what you can do " +
    "yourself, then run concrete verification (tests, builds, or commands) and check its output.";
  return `[Completion check] This turn is not done yet: ${reasons.join("; ") || "the objective does not look achieved"}. `
    + `${body} Stop only on a genuine external blocker you cannot resolve yourself (user input or approval, missing `
    + "credentials or access, a third-party service), and name it. End with a complete final reply; it replaces your previous one.";
}

/** An orchestrator's final turn ends its run and orphans whatever it left running, so it must settle them first. */
const CHILDREN_RUNNING = "[Completion check] Your child agents are still running, so this assignment is not finished. Call "
  + 'subagents({ action: "wait" }) once, directly, and use their results, or subagents({ action: "kill" }) the ones you no longer need. '
  + "Then end with a complete final reply; it replaces your previous one.";

/** Sanitized per-check telemetry record (numbers and codes only — never objective or reply text). */
export interface CompletionGateLogEntry {
  lane: TurnLane;
  verdict: "skip" | "release" | "bounce" | "unavailable";
  reason?: string;
  bounces: number;
  toolCalls: number;
  durationMs: number;
  outcome?: TurnCompletionGateResult["outcome"];
  notAchievedProb?: number;
  externalBlockerProb?: number;
  remediation?: CompletionGateRemediationMode;
  /** Same value as `remediation`. */
  remediationChoice?: CompletionGateRemediationMode;
  remediationConfidence?: number;
  flags?: readonly string[];
}

export interface CompletionGateRunOptions {
  /** Read on every check, so a hot-reloaded `completionGate` applies to the next decision. */
  config: () => CompletionGateConfig;
  gate: () => TurnCompletionGate | undefined;
  lane: TurnLane;
  /** `null`: no real objective (e.g. an internal wake); the gate is skipped. */
  objective: string | null;
  /** The turn's live top-level tool calls. */
  toolCalls: readonly RunnerRecordedToolCall[];
  facts: () => WorkerHarnessFacts;
  signal: AbortSignal;
  /** Whether a child this turn's session spawned is still running. */
  childrenRunning?: () => boolean;
  /** Optional sanitized telemetry sink invoked on every gate check (including skips, timeouts, and errors). */
  onCheck?: (entry: CompletionGateLogEntry) => void;
}

/**
 * The deterministic anti-orphan check for a child run, independent of the opt-in gate below: the bounce text while a child
 * it spawned is still running, or `undefined` to let it finish. A bounce that ran no new tool calls is not repeated, and a
 * turn gets at most `maxBounces` (2 when that is 0) of them.
 */
export function settleChildrenCheck(
  { config, lane, toolCalls, childrenRunning, onCheck }: Pick<CompletionGateRunOptions, "config" | "lane" | "toolCalls" | "onCheck"> & { childrenRunning: () => boolean },
): () => string | undefined {
  let bounces = 0;
  let toolsAtBounce = -1;
  return () => {
    if (bounces >= (config().maxBounces || 2) || toolCalls.length === toolsAtBounce || !childrenRunning()) return;
    toolsAtBounce = toolCalls.length;
    bounces++;
    try { onCheck?.({ lane, verdict: "bounce", reason: "children_running", bounces, toolCalls: toolCalls.length, durationMs: 0 }); }
    catch { /* telemetry must never break turn release */ }
    return CHILDREN_RUNNING;
  };
}

/**
 * The completion gate for one runner turn. `check` runs when the model finished cleanly and returns the next bounce
 * text, or `undefined` to release. Skips (no d1 call): no objective, plain chat, a delegation ack, a bounce that ran no
 * new tool calls, and an exhausted `maxBounces`. Any gate failure or timeout releases.
 */
export function completionGateRun(options: CompletionGateRunOptions) {
  const { toolCalls, signal, onCheck } = options;
  let bounces = 0;
  let toolsAtBounce = 0;
  let verdict: TurnCompletionGateVerdict | undefined;
  const emit = (entry: CompletionGateLogEntry) => {
    try { onCheck?.(entry); } catch { /* telemetry must never break turn release */ }
  };
  const release = (verdictReason: string, startedAt: number, kind: "skip" | "unavailable" = "skip", logReason = verdictReason): undefined => {
    emit({ lane: options.lane, verdict: kind, reason: logReason, bounces, toolCalls: toolCalls.length, durationMs: Date.now() - startedAt });
    if (verdict?.verdict === "bounce") verdict = { ...verdict, verdict: "release", reason: verdictReason };
    return undefined;
  };
  return {
    get verdict() { return verdict; },
    async check(finalText: string): Promise<string | undefined> {
      const startedAt = Date.now();
      const cfg = options.config();
      const gate = options.gate();
      const stalled = bounces > 0 && toolCalls.length === toolsAtBounce;
      const exhausted = cfg.maxBounces > 0 && bounces >= cfg.maxBounces;
      if (!gate || !cfg.enabled || !cfg.lanes.includes(options.lane)) return release("gate_off", startedAt);
      const { objective } = options;
      if (objective === null) return release("no_objective", startedAt);
      if (stalled) return release("no_progress_after_bounce", startedAt);
      if (exhausted) return release("max_bounces", startedAt);
      if (toolCalls.length < cfg.minToolCalls) return release("chat", startedAt);
      if (onlyDelegated(toolCalls, options.childrenRunning?.())) return release("delegated", startedAt);
      const input = { objective, finalText, harnessFacts: options.facts(), lane: options.lane,
        minConfidence: cfg.minConfidence };
      let timedOut = false;
      let errored = false;
      const judged = await withTimeoutSignal(cfg.timeoutMs, signal, () => {
        timedOut = true;
        return new DOMException("Completion gate timed out", "TimeoutError");
      }, (gateSignal) => raceAbort(gate(input, { signal: gateSignal }), gateSignal)).catch(() => {
        errored = true;
        return null;
      });
      if (signal.aborted) return;
      if (!judged) {
        const logReason = timedOut ? "gate_timeout" : errored ? "gate_error" : "gate_unavailable";
        return release("gate_unavailable", startedAt, "unavailable", logReason);
      }
      const nextBounces = judged.verdict === "bounce" ? bounces + 1 : bounces;
      emit({
        lane: options.lane,
        verdict: judged.verdict,
        ...(judged.reason ? { reason: judged.reason } : {}),
        bounces: nextBounces,
        toolCalls: toolCalls.length,
        durationMs: Date.now() - startedAt,
        outcome: judged.outcome,
        notAchievedProb: Number(judged.notAchievedProb.toFixed(4)),
        externalBlockerProb: Number(judged.externalBlockerProb.toFixed(4)),
        ...(judged.remediation ? {
          remediation: judged.remediation.choice,
          remediationChoice: judged.remediation.choice,
          remediationConfidence: Number(judged.remediation.confidence.toFixed(4)),
        } : {}),
        flags: judged.flags.map((f) => `${f.kind}=${f.confidence.toFixed(2)}`),
      });
      verdict = { ...judged, bounces };
      if (judged.verdict !== "bounce") return;
      verdict.bounces = ++bounces;
      toolsAtBounce = toolCalls.length;
      return completionBounceText(judged, cfg.minConfidence);
    },
  };
}
