import type { CanonicalEvent } from "@unblocklabs/ooda-sdk";
import { Type, type Static, type TObject } from "typebox";
import { defaultHistoryMaxEntryChars, isSharedAudience, literals, thinkingLevelSchema } from "../config.ts";
import { TurnNotAdmittedError, type OodaEngine } from "../core/engine.ts";
import { internalIdentityMedia } from "../identities.ts";
import type { OodaTranscriptReader } from "../store/transcript-reader.ts";
import { jsonResult as result, omitBlankOptionalStrings, toolFailure as fail, toolParameters } from "../tools/params.ts";
import {
  objectiveStatuses, orchestratorResolutions, reportOutcomes, type HarnessTool, type OodaConfig, type SessionRecord, type ToolAvailabilityContext,
  type ToolCallContext, type ToolExecutionResult,
} from "../types.ts";
import type { SpawnInput, SubagentManager } from "./manager.ts";
import { wakeCompletion } from "./parent-wake.ts";
import { orchestratorTools } from "./tool-names.ts";

const names = {
  ...orchestratorTools, progress: "report_progress", report: "report",
  worker: "sessions_spawn", subagents: "subagents", sessions: "sessions_list", history: "sessions_history",
  send: "sessions_send", search: "sessions_search", sessionStatus: "session_status",
} as const;
export const subagentToolNames = Object.values(names);

function tool<T extends TObject>(
  name: string, description: string, parameters: T,
  execute: (params: Static<T>, ctx: ToolCallContext, raw: Record<string, unknown>) => Promise<ToolExecutionResult> | ToolExecutionResult,
  output?: TObject,
): HarnessTool {
  return {
    name, label: name, description, parameters: toolParameters(parameters),
    ...(output && { outputSchema: JSON.parse(JSON.stringify(output)) }),
    async execute(raw, ctx) {
      const params = omitBlankOptionalStrings(raw, parameters.required) as Static<T>;
      const value = await execute(params, ctx, raw);
      return output && !value.isError ? { ...value, structuredContent: value.details } : value;
    },
  };
}

const text = Type.String({ minLength: 1 });
export const runnerField = Type.String({ minLength: 1,
  description: "Optional runner override (e.g. 'pi', 'claude-cli', 'codex-cli', 'agy-cli'). Omit to inherit the profile default." });
const limit = Type.Optional(Type.Integer({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER }));
const targetFields = { sessionId: Type.Optional(text), sessionKey: Type.Optional(text) };
const nullableText = Type.Union([Type.String(), Type.Null()]);
export const orchestratorResolutionSchema = Type.Enum(orchestratorResolutions, { default: "dismissed" });
const nullableTime = Type.Union([Type.Number(), Type.Null()]);
const count = Type.Integer({ minimum: 0 });
const status = Type.String(); // The SDK's child status is open.
const childRef = { runId: text, childSessionId: text, status };
const objectiveIdField = Type.Optional(text);
const progressStep = Type.Object({
  id: Type.Optional(text), title: text, details: Type.Optional(Type.String()),
  status: literals(["pending", "in_progress", "complete", "error"]),
});
const planFields = { steps: Type.Optional(Type.Array(progressStep)), planTitle: Type.Optional(Type.String()) };
const milestone = Type.Object({ ts: Type.Number(), phase: Type.String(), summary: Type.String() });
const childTelemetry = Type.Object({
  depth: count, profile: nullableText, isOrchestrator: Type.Boolean(), phase: nullableText,
  progressNote: nullableText, lastActivityAt: Type.Number(), lastTool: nullableText, ...planFields, milestones: Type.Optional(Type.Array(milestone)),
  parentUserId: Type.Optional(Type.String()), wakeOnComplete: Type.Optional(Type.Boolean()),
  parentAccountId: Type.Optional(nullableText),
  provider: Type.Optional(text), thinkingLevel: Type.Optional(thinkingLevelSchema),
  forked: Type.Optional(Type.Boolean()), turnRunId: Type.Optional(text),
  unconsumedParentMessages: Type.Optional(Type.Array(Type.String())),
});
const childRecord = Type.Object({
  ...childRef, objectiveId: objectiveIdField, parentSessionId: text, label: Type.String(), task: Type.String(), runner: text, model: nullableText,
  medium: nullableText, accountId: Type.Optional(nullableText), channelId: nullableText, threadId: nullableText, cardMessageId: nullableText,
  startedAt: Type.Number(), endedAt: Type.Union([Type.Number(), Type.Null()]),
  resultText: nullableText, error: nullableText, telemetry: Type.Optional(childTelemetry),
  resolution: Type.Optional(Type.Union([orchestratorResolutionSchema, Type.Null()])),
  resolutionNote: Type.Optional(nullableText), resolvedAt: Type.Optional(nullableTime),
  wakeDelivered: Type.Optional(Type.Boolean()), lastRemindedAt: Type.Optional(nullableTime), remindCount: Type.Optional(count),
});
const childCounts = Type.Object({ running: count, completed: count, failed: count, killed: count });
const summaryFields = {
  ...childRef, label: Type.String(), runner: text, model: nullableText,
  /** Harness-counted facts (and completion-audit flags), shown before the worker's own prose. */
  trustedReceipt: Type.Optional(Type.String()),
  resultText: nullableText, error: nullableText,
  depth: Type.Union([count, Type.Null()]), profile: nullableText, phase: nullableText,
  progressNote: nullableText, lastTool: nullableText, elapsedSec: Type.Number(), lastActivitySec: Type.Number(),
  unconsumedParentMessageCount: count, ...planFields,
  /** Active health alerts of a running worker (STALL / ERROR_LOOP badges). */
  alerts: Type.Optional(Type.Array(Type.String())),
  /** The child's structured `report` result. */
  report: Type.Optional(Type.Object({ outcome: literals(reportOutcomes), summary: Type.String() }, { additionalProperties: true })),
  /** Live harness counts of a run that is still going; `trustedReceipt` is their terminal form. */
  harnessFacts: Type.Optional(Type.Object({ turns: count, toolsOk: count, toolsErr: count, filesEdited: Type.Array(Type.String()),
    shellOk: Type.Optional(count) }, { additionalProperties: true })),
  /** A running orchestrator's direct workers. */
  childCounts: Type.Optional(childCounts), activeWorkers: Type.Optional(Type.Array(Type.String())),
  /** Progress reports, oldest first: all of them in a full view, the most recent in a list. */
  milestones: Type.Optional(Type.Array(milestone)),
  /** A preview was clipped to `subagents.statusPreviewChars`; `status` returns the full text. */
  truncated: Type.Optional(Type.Literal(true)),
};
export const childSummary = Type.Object(summaryFields);
const delivery = {
  accepted: Type.Literal(true),
  delivery: literals(["immediate", "queued"]),
  delivered: Type.Boolean(),
  mode: literals(["woke_wait", "steered", "queued"]),
};
const terminalDelivery = {
  ok: Type.Literal(true), alreadyTerminal: Type.Literal(true), delivered: Type.Literal(false),
  runId: text, status, label: Type.String(), resultText: nullableText, error: nullableText,
};
const messageReceipt = Type.Object({ delivered: Type.Boolean() }, {
  anyOf: [Type.Object(delivery), Type.Object(terminalDelivery)],
});
const runningSummary = Type.Object({
  runId: text, label: Type.String(), status, depth: Type.Optional(count),
  phase: Type.Optional(Type.String()), progressNote: Type.Optional(Type.String()), lastTool: Type.Optional(Type.String()),
  elapsedSec: Type.Number(), lastActivitySec: Type.Number(), alerts: Type.Optional(Type.Array(Type.String())),
});
const wakeOn = literals(["all", "any", "first_error"]);
const wakeReason = literals(["completed", "any", "first_error", "parent_message", "check_in", "aborted"]);

/** Maps every string leaf of a JSON-like value, in a stable walk order. */
function mapStrings(value: unknown, fn: (text: string) => string): unknown {
  if (typeof value === "string") return fn(value);
  if (Array.isArray(value)) return value.map((item) => mapStrings(item, fn));
  if (value && typeof value === "object") {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, mapStrings(item, fn)]));
  }
  return value;
}

/** The least of a clipped text that is shown: a marker alone tells the reader nothing. */
const MIN_CLIPPED_CHARS = 40;

/**
 * Head + tail of `text` within about `allotted` chars, with a marker naming what was cut; never longer than `text`. When
 * the marker would take most of the room, the head alone with a short one.
 */
function clipHistoryText(text: string, allotted: number): string {
  if (text.length <= allotted) return text;
  const marker = (omitted: number) => `\n…[truncated ${omitted} chars; pass maxEntryChars: 0 for full]…\n`;
  const room = Math.max(0, allotted - marker(text.length).length);
  if (room < allotted / 2) {
    const short = (omitted: number) => `…[truncated ${omitted} chars]`;
    const kept = Math.max(MIN_CLIPPED_CHARS, allotted - short(text.length).length);
    const clipped = text.slice(0, kept) + short(text.length - kept);
    return clipped.length < text.length ? clipped : text;
  }
  const head = Math.ceil(room / 2);
  const tail = room - head;
  const clipped = text.slice(0, head) + marker(text.length - room) + (tail ? text.slice(-tail) : "");
  return clipped.length < text.length ? clipped : text;
}

/**
 * Bounds one history entry to about `maxChars` serialized chars by clipping the string leaves of its free-text
 * fields (`payload` and `visibility` of a raw event). Short leaves keep their full length and long ones share the
 * rest equally; event metadata is never changed.
 */
export function boundHistoryEntry<T extends { payload: Record<string, unknown>; visibility?: unknown }>(entry: T, maxChars: number): T {
  return boundTextFields(entry, ["payload", "visibility"], maxChars);
}

function boundTextFields<T extends object>(entry: T, fields: readonly (keyof T & string)[], maxChars: number): T {
  if (!maxChars || JSON.stringify(entry).length <= maxChars) return entry;
  const text = Object.fromEntries(fields.map((field) => [field, entry[field]]));
  const lengths: number[] = [];
  mapStrings(text, (leaf) => { lengths.push(leaf.length); return ""; });
  const skeleton = JSON.stringify({ ...entry, ...mapStrings(text, () => "") as object }).length;
  let budget = Math.max(0, maxChars - skeleton);
  let bounded = entry;
  // JSON escapes can push a clipped entry past its budget; shrink by the overshoot and clip again.
  for (let attempt = 0; attempt < 3; attempt++) {
    const allotted = lengths.map(() => 0);
    let remaining = budget;
    const order = lengths.map((length, index) => ({ length, index })).sort((a, b) => a.length - b.length);
    for (const [rank, { length, index }] of order.entries()) {
      allotted[index] = Math.min(length, Math.floor(remaining / (order.length - rank)));
      remaining -= allotted[index];
    }
    let next = 0;
    bounded = { ...entry, ...mapStrings(text, (leaf) => clipHistoryText(leaf, allotted[next++])) as object };
    const overshoot = JSON.stringify(bounded).length - maxChars;
    if (overshoot <= 0 || !budget) break;
    budget = Math.max(0, budget - overshoot);
  }
  return bounded;
}

/** One `sessions_history` row: the event's single text, without the raw row's duplicated copies of it. */
export type CompactHistoryEntry = {
  seq: number; role: CanonicalEvent["kind"]; ts: number;
  toolName?: string; isError?: true; timedOut?: true; signal?: string; text: string;
};

/** A compact row, or with `includeRaw` a canonical event row (which has `kind`, `payload`, and the rest instead). */
const historyEntry = Type.Object({
  seq: count, role: Type.String(), ts: Type.Optional(Type.Number()), text: Type.Optional(Type.String()), toolName: Type.Optional(Type.String()),
  isError: Type.Optional(Type.Literal(true)), timedOut: Type.Optional(Type.Literal(true)), signal: Type.Optional(Type.String()),
  eventId: Type.Optional(Type.String()), kind: Type.Optional(Type.String()), payload: Type.Optional(Type.Object({}, { additionalProperties: true })),
  occurredAt: Type.Optional(Type.Number()),
}, { additionalProperties: true });

const stringField = (value: unknown): string | undefined => typeof value === "string" ? value : undefined;
const recordField = (value: unknown): Record<string, unknown> | undefined =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;

const messageTextParts = (value: unknown): string | undefined => {
  if (typeof value === "string") return value || undefined;
  if (!Array.isArray(value)) return undefined;
  const parts = value.flatMap((part) => {
    const obj = recordField(part);
    return obj?.type === "text" && typeof obj.text === "string" && obj.text ? [obj.text] : [];
  });
  return parts.length ? parts.join("\n") : undefined;
};

/**
 * The compact view of a canonical event. Raw rows repeat the same text up to three times (`visibility.display`,
 * `payload.text`, and `payload.prompt` or the native message); this keeps one: what the agent saw for a user turn,
 * the reply for an assistant turn, the arguments of a tool call, and the output of a tool result.
 */
export function compactHistoryEntry(event: CanonicalEvent): CompactHistoryEntry {
  const { payload, visibility } = event;
  const message = recordField(payload.message);
  const details = recordField(payload.details) ?? recordField(message?.details);
  const toolName = stringField(payload.toolName) ?? stringField(message?.toolName)
    ?? (event.kind === "tool_call" || event.kind === "tool_result" ? stringField(visibility.sourceTool) : undefined);
  const flag = (name: string) => payload[name] === true || details?.[name] === true;
  const signal = stringField(payload.signal) ?? stringField(details?.signal);
  const rawText = stringField(payload.text);
  const text = event.kind === "tool_call" ? JSON.stringify(payload.args ?? {})
    : (event.kind === "user" ? stringField(payload.prompt) : undefined)
      ?? (rawText || undefined)
      ?? messageTextParts(message?.content)
      ?? (stringField(visibility.display) || undefined)
      ?? (rawText ?? JSON.stringify(payload));
  return {
    seq: event.seq, role: event.kind, ts: event.occurredAt,
    ...(toolName && { toolName }), ...(flag("isError") && { isError: true as const }),
    ...(flag("timedOut") && { timedOut: true as const }), ...(signal && { signal }), text,
  };
}

const taskDescription = "The worker's slice: the goal, hard constraints and do-not-touch files, the paths it owns, and what done looks like, including how to verify it. Without fork: true it must be self-contained (the worker sees nothing else from this conversation).";
const workerTask = Type.String({ description: taskDescription });
/** Plain text or a list of it: models send either. */
export const textList = Type.Union([Type.String(), Type.Array(Type.String())]);
export const toTextList = (value: string | string[] | undefined): string[] | undefined => {
  const items = (typeof value === "string" ? [value] : value)?.map((item) => item.trim()).filter(Boolean);
  return items?.length ? items : undefined;
};

export type OrchestratorStart = Pick<SpawnInput, "fork" | "focus" | "objective" | "objectiveTitle" | "objectiveId" | "context" | "label" | "constraints"
  | "profile" | "backend" | "model" | "thinkingLevel" | "assignment" | "commitment" | "dedupeKey">
  & { /** Alias for `backend`; wins when both are set. */ runner?: SpawnInput["backend"] };
export type StartOrchestrator = (params: OrchestratorStart, ctx: ToolCallContext) => ReturnType<SubagentManager["spawn"]>;

/** The one way a turn starts an orchestrator, whichever tool asked. */
export function orchestratorStarter(subagents: SubagentManager, cfg: OodaConfig): StartOrchestrator {
  return ({ runner, backend, model, thinkingLevel, profile = "orchestrator", ...params }, ctx) => {
    return subagents.spawn({
      ...params, backend: runner ?? backend, model, thinkingLevel,
      profile: profile === "default" && !cfg.subagents.profiles?.default ? "orchestrator" : profile,
      parentSessionId: ctx.sessionId, principal: ctx.principal, caller: ctx,
      parentRunId: ctx.runId, parentToolCallId: ctx.parentToolCallId ?? ctx.toolCallId,
      originPrincipal: ctx.originPrincipal, isOrchestrator: true, wakeOnComplete: true,
    });
  };
}

export function createSubagentAndSessionTools(
  subagents: SubagentManager, engine: OodaEngine, db: OodaTranscriptReader, cfg: OodaConfig,
): HarnessTool[] {
  function target(params: { sessionId?: string; sessionKey?: string }, ctx: ToolCallContext): SessionRecord | null {
    if (params.sessionId) return db.getSession(params.sessionId);
    if (params.sessionKey) return db.getSessionByKey(params.sessionKey);
    return db.getSession(ctx.sessionId);
  }

  const subagentsEnabled = () => cfg.subagents.enabled !== false;
  // Mirrors the engine's spawn_orchestrator gate: a CLI main turn delegates only when Mouth → Orchestrator is opted
  // into and can report back. Without spawn_orchestrator, its control tools have nothing to control.
  const orchestrationAvailable = ({ lane, principal }: ToolAvailabilityContext) => subagentsEnabled() &&
    (principal.medium !== "cli" || lane === "subagent" ||
      ((lane === "user" || lane === "cli") && cfg.subagents.cliOrchestration === true && engine.hasCompletionSink(principal)));
  const startOrchestrator = orchestratorStarter(subagents, cfg);
  const workerFields = {
    objective: Type.Optional(Type.String({ minLength: 1, description: "Optional done criteria the worker's final turn is checked against. Defaults to task." })),
    fork: Type.Optional(Type.Boolean({ description: `true: continue from this conversation (scout once, then batch-spawn forked workers so none cold-reads the repo). false: start fresh, for a long/noisy thread, an unrelated subtask, or clean-room verification. Default: ${cfg.subagents.workerForkDefault === true}.` })),
    label: Type.Optional(text), model: Type.Optional(text),
    backend: Type.Optional(text), runner: Type.Optional(runnerField), profile: Type.Optional(text), provider: Type.Optional(text),
    thinkingLevel: Type.Optional(thinkingLevelSchema), wakeOnComplete: Type.Optional(Type.Boolean()),
  };
  const spawnWorker = (params: Static<TObject<typeof workerFields>> & { task?: string }, ctx: ToolCallContext) => {
    if (params.profile === "orchestrator") return fail("A worker cannot use the orchestrator profile: start one with objectives start (or spawn_orchestrator)");
    // Explicit allowlist: a worker can never inject caller, objectiveId, or isOrchestrator.
    const { task, objective, fork, label, model, backend, runner, profile, provider, thinkingLevel, wakeOnComplete } = params;
    const { runId, childSessionId, status, telemetry } = subagents.spawn({
      task, objective, fork, label, model, backend: runner ?? backend, profile, provider, thinkingLevel, wakeOnComplete, caller: ctx,
      isOrchestrator: false, parentSessionId: ctx.sessionId, parentRunId: ctx.runId,
      parentToolCallId: ctx.parentToolCallId ?? ctx.toolCallId, principal: ctx.principal, originPrincipal: ctx.originPrincipal,
    });
    return result({ runId, childSessionId, status, forked: telemetry?.forked === true });
  };
  const reportProgress = ({ phase, summary, steps }: { phase: string; summary: string; steps?: Static<typeof progressStep>[] },
    ctx: ToolCallContext, raw: Record<string, unknown>) => {
    // Inspect raw input because omitBlankOptionalStrings strips "" from optional strings; "" explicitly clears planTitle.
    const rawTitle = typeof raw.planTitle === "string" ? raw.planTitle : undefined;
    subagents.reportProgress(ctx.sessionId, phase, summary, steps && { steps, ...(rawTitle !== undefined && { planTitle: rawTitle }) });
    return result({ reported: true });
  };
  const orchestratorControl = (control: HarnessTool): HarnessTool => ({ ...control, isAvailable: orchestrationAvailable });

  return [
    tool(names.spawn, "Start a background orchestrator and return immediately. Pass objectiveId to resume an existing goal. Use focus to name this pass's assignment. fork: true continues from this conversation instead of starting fresh. Supply an objective when starting from an internal wake or without a user request; the orchestrator's finished turn is checked against it.", Type.Object({
      fork: Type.Optional(Type.Boolean({ default: false })),
      focus: Type.Optional(text),
      objective: Type.Optional(Type.String({ minLength: 1, description: "The goal and acceptance criteria the orchestrator owns; its final turn is checked against it." })), objectiveId: objectiveIdField, context: Type.Optional(Type.String()),
      label: Type.Optional(Type.String({ minLength: 1, description: "Short human-readable task title shown on the live Slack task card (e.g., 'Check Valhalla storage')" })),
      constraints: Type.Optional(text),
      profile: Type.Optional(text), backend: Type.Optional(text), runner: Type.Optional(runnerField), model: Type.Optional(text), thinkingLevel: Type.Optional(Type.Union(thinkingLevelSchema.anyOf, {
        description: "Optional override. Omit to inherit the profile default; pass only when intentionally overriding.",
      })),
    }), ({ fork, focus, objective, objectiveId, context, label, constraints, profile, backend, runner, model, thinkingLevel }, ctx) => {
      // Explicit allowlist: no model-supplied field outside the schema can reach the spawn input.
      const run = startOrchestrator({ fork, focus, objective, objectiveId, context, label, constraints, profile, backend, runner, model, thinkingLevel }, ctx);
      return result({ runId: run.runId, childSessionId: run.childSessionId, status: run.status, ...(run.objectiveId && { objectiveId: run.objectiveId }) });
    }, Type.Object({ ...childRef, objectiveId: objectiveIdField })),
    orchestratorControl(tool(names.status, "Inspect your orchestrators and their active workers.", Type.Object({
      runId: Type.Optional(text),
    }), ({ runId }, ctx) => result({ orchestrators: subagents.getStatus(ctx.sessionId, runId) }), Type.Object({
      orchestrators: Type.Array(Type.Object({
        ...summaryFields, childCounts,
        workers: Type.Array(childSummary),
      })),
    }))),
    orchestratorControl(tool(names.message, "Accept a correction into the orchestrator mailbox, or return its outcome if it already finished. Queued does not mean read.", Type.Object({
      runId: text, message: text,
    }), async ({ runId, message }, ctx) => result(await subagents.message(runId, message, ctx.sessionId, true, ctx)), messageReceipt)),
    orchestratorControl(tool(names.terminate, "Cancel your orchestrator and all its active or queued descendants.", Type.Object({
      runId: text, reason: Type.Optional(text),
    }), ({ runId, reason }, ctx) => result({
      terminated: true, killedCount: subagents.terminate(ctx.sessionId, runId, reason, ctx),
    }), Type.Object({ terminated: Type.Literal(true), killedCount: count }))),
    orchestratorControl(tool(names.resolve, "Clear one of your orchestrators from the unresolved ledger without stopping or restarting it.", Type.Object({
      runId: text, resolution: Type.Optional(orchestratorResolutionSchema), note: Type.Optional(Type.String()),
    }), ({ runId, resolution, note }, ctx) => result(subagents.resolve(ctx.sessionId, runId, resolution ?? "dismissed", note, ctx)),
    Type.Object({ resolved: Type.Literal(true), runId: text, resolution: orchestratorResolutionSchema, note: nullableText }))),
    { ...tool(names.progress, "Update live progress without waking your parent. `steps` is optional and replaces the plan shown. `planTitle` (with `steps`) is preserved across updates unless cleared with \"\".", Type.Object({
      phase: text, summary: text, ...planFields,
    }), ({ phase, summary, steps }, ctx, raw) => {
      if (ctx.lane !== "subagent") return fail("report_progress is only available in a subagent turn");
      return reportProgress({ phase, summary, steps }, ctx, raw);
    }, Type.Object({ reported: Type.Literal(true) })), isAvailable: ({ lane }) => lane === "subagent" },
    { ...tool(names.report, "Report to your parent. kind: \"progress\" updates the live card without waking it (phase and summary; optional `steps` replaces the plan shown; `planTitle` is preserved unless cleared with \"\"). kind: \"result\" declares this assignment's outcome once, just before finishing: satisfied, partial, blocked (say exactly what blocks it and what you tried), or failed. kind: \"checkpoint\" wakes your parent while you keep running, when a criterion proves infeasible or over-constrained or the direction needs a call: summary (the evidence), question, and options (concrete pivots). It does not end your turn: go on with whatever does not depend on the answer, which arrives as a parent message; if nothing is left, report a result and return.", Type.Object({
      kind: literals(["progress", "result", "checkpoint"]), summary: text,
      phase: Type.Optional(Type.String({ minLength: 1, description: "Progress only: short name of the current phase." })), ...planFields,
      outcome: Type.Optional(literals(reportOutcomes, { description: "Result only." })),
      evidence: Type.Optional(textList), artifacts: Type.Optional(textList), remaining: Type.Optional(textList),
      recommendedNextStep: Type.Optional(text), blocker: Type.Optional(text),
      question: Type.Optional(Type.String({ minLength: 1, description: "Checkpoint only: the decision you need." })),
      options: Type.Optional(textList),
      wakeParent: Type.Optional(Type.Boolean({ description: "Checkpoint only. false records it without waking your parent. Default true." })),
    }), ({ kind, summary, phase, steps, outcome, evidence, artifacts, remaining, recommendedNextStep, blocker, question, options, wakeParent = true }, ctx, raw) => {
      if (ctx.lane !== "subagent") return fail("report is only available in a subagent turn");
      if (kind === "progress") {
        return phase ? reportProgress({ phase, summary, steps }, ctx, raw) : fail("A progress report requires phase");
      }
      if (kind === "checkpoint") {
        const { woken } = subagents.reportCheckpoint(ctx.sessionId, ctx.runId, { summary, question, options: toTextList(options), wakeParent });
        return result({ reported: true, parentWoken: woken });
      }
      if (!outcome) return fail("A result report requires outcome");
      subagents.reportResult(ctx.sessionId, ctx.runId, { outcome, summary, evidence: toTextList(evidence), artifacts: toTextList(artifacts),
        remaining: toTextList(remaining), recommendedNextStep, blocker });
      return result({ reported: true });
    }, Type.Object({ reported: Type.Literal(true), parentWoken: Type.Optional(Type.Boolean()) })), isAvailable: ({ lane }) => lane === "subagent" },
    { ...tool(names.worker, `Start a background worker for one independently verifiable slice. fork: true continues from this conversation: the worker inherits everything read and found so far through the shared cached prefix, so \`task\` only needs the slice, owned paths, do-not-touch files, and done criteria. fork: false${cfg.subagents.workerForkDefault ? "" : " (default)"} starts completely fresh and cannot see this conversation, so \`task\` must be self-contained. Workers run to completion: never ask one to wait mid-run for a later signal — let it finish and return, or spawn a verifier once the work is ready.`, Type.Object({
      task: workerTask, ...workerFields,
    }), spawnWorker, Type.Object({ ...childRef, forked: Type.Boolean() })), isAvailable: subagentsEnabled },
    { ...tool(names.subagents, "Start, list, inspect, wait for, steer, or kill your worker agents. spawn starts a background worker for one independently verifiable slice (task): fork: true continues from this conversation, so the worker inherits everything read and found so far through the shared cached prefix and task only needs the slice, owned paths, do-not-touch files, and done criteria; a fresh worker cannot see this conversation, so task must be self-contained. Workers run to completion: never ask one to wait mid-run for a later signal — let it finish and return, or spawn a verifier once the work is ready. Do independent work first, then call wait once, directly (not in codemode). Omit runIds to wait for active children and collect unread results. Steer delivers a correction after the child's current step finishes (interrupt: true cuts off its in-flight response instead), or returns the outcome if the child already finished.", Type.Object({
      action: literals(["spawn", "list", "status", "wait", "steer", "kill"]),
      task: Type.Optional(Type.String({ minLength: 1, description: `Spawn only. ${taskDescription}` })), ...workerFields,
      runId: Type.Optional(text), text: Type.Optional(text),
      interrupt: Type.Optional(Type.Boolean({ description: "Steer only: urgent correction. Abort the child's in-flight model response and resume it with this text right away, skipping any not-yet-started mutating tool call. Default false: let the current step and its tools finish first." })),
      runIds: Type.Optional(Type.Array(text)), wakeOn: Type.Optional(wakeOn),
      limit: Type.Optional(Type.Integer({ minimum: 0, description: "List only: maximum terminal history rows (uses configured limit; 0 = unlimited)." })),
      checkInSec: Type.Optional(Type.Number({ minimum: 0, description: "Optional check-in in seconds. Omit to use the configured default; 0 parks without a timer. Never poll in 1–2s loops." })),
    }), async (params, ctx, raw) => {
      const { action, runId, runIds, wakeOn, checkInSec, text, limit, interrupt } = params;
      if (action === "spawn") {
        if (!params.task) return fail("spawn requires task");
        const denial = await engine.actionDenial(names.worker, params, ctx);
        return denial ? fail(denial) : spawnWorker(params, ctx);
      }
      if (action === "list") {
        if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 0)) return fail("limit must be a non-negative integer");
        return result(subagents.listStatus(ctx.sessionId, limit));
      }
      if (action === "wait") {
        if (ctx.isCodemodeNested) return fail("Call subagents wait directly so it does not hold a codemode worker");
        if (runId && runIds?.some(id => id !== runId)) return fail("Use runIds: [...] (do not pass a conflicting runId)");
        const timeoutMs = checkInSec === undefined ? raw.timeoutMs : undefined;
        if (timeoutMs !== undefined && (typeof timeoutMs !== "number" || !Number.isSafeInteger(timeoutMs) || timeoutMs < 0)) {
          return fail("timeoutMs must be a non-negative integer");
        }
        const waited = await subagents.waitMany({
          requesterSessionId: ctx.sessionId, runId, runIds, caller: ctx, wakeOn, checkInSec, timeoutMs, signal: ctx.signal,
        });
        if (waited.wakeReason === "check_in" && !waited.completed.length) {
          const { wakeReason, completed, stillRunning, child } = waited;
          return result({ wakeReason, completed, stillRunning, ...(child && { child }) });
        }
        return result(waited);
      }
      if (!runId) return fail("runId is required");
      if (action === "steer") {
        if (!text?.trim()) return fail("Steering requires nonempty text");
        const receipt = await subagents.message(runId, text, ctx.sessionId, false, ctx, { interrupt: interrupt === true });
        return result("alreadyTerminal" in receipt ? receipt : { steered: receipt.delivered, ...receipt });
      }
      const child = subagents.get(runId);
      if (!child || child.parentSessionId !== ctx.sessionId) return fail(`Child run not found: ${runId}`);
      switch (action) {
        case "status": return result({ child: subagents.statusSummary(child) });
        case "kill": return subagents.kill(runId, ctx) ? result({ killed: true }) : fail("Child is not running");
      }
    }, Type.Object({
      childSessionId: Type.Optional(text), forked: Type.Optional(Type.Boolean()),
      child: Type.Optional(Type.Union([childRecord, childSummary])), children: Type.Optional(Type.Array(childSummary)), totalCount: Type.Optional(count),
      conflicts: Type.Optional(Type.Array(Type.String())), steered: Type.Optional(Type.Boolean()), killed: Type.Optional(Type.Literal(true)),
      accepted: Type.Optional(delivery.accepted), delivery: Type.Optional(delivery.delivery),
      delivered: Type.Optional(delivery.delivered), mode: Type.Optional(delivery.mode),
      ok: Type.Optional(terminalDelivery.ok), alreadyTerminal: Type.Optional(terminalDelivery.alreadyTerminal),
      runId: Type.Optional(text), status: Type.Optional(status), label: Type.Optional(terminalDelivery.label),
      resultText: Type.Optional(nullableText), error: Type.Optional(nullableText),
      wakeReason: Type.Optional(wakeReason), interruptedByParent: Type.Optional(Type.Boolean()),
      parentMessages: Type.Optional(Type.Array(text)),
      completed: Type.Optional(Type.Array(Type.Object({
        ...summaryFields, objectiveId: objectiveIdField, objectiveStatus: Type.Optional(Type.Enum(objectiveStatuses)),
        blockerSummary: Type.Optional(nullableText), unblockHint: Type.Optional(nullableText),
      }))), stillRunning: Type.Optional(Type.Array(runningSummary)),
    })), isAvailable: subagentsEnabled },
    tool(names.sessions, "List recent sessions and whether a turn is active.", Type.Object({
      channel: Type.Optional(text), limit,
    }), ({ channel, limit }, ctx) => {
      // Authorize before limiting so hidden sessions never consume the caller's page.
      const canDiscover = subagents.createSessionDiscoveryFilter(ctx);
      const bounded = limit !== undefined && limit > 0 ? limit : 0;
      const page: SessionRecord[] = [];
      for (const session of db.listSessions({ limit: 0, medium: channel })) {
        if (!canDiscover(session)) continue;
        page.push(session);
        if (bounded > 0 && page.length >= bounded) break;
      }
      return result({ sessions: page.map((session) => ({ ...session, running: engine.isRunning(session.sessionId) })) });
    }),
    tool(names.history, "Read recent events on the active session branch as compact { seq, role, ts, toolName?, isError?, text } entries. Long text is clipped per entry; pass maxEntryChars: 0 for full entries, includeRaw: true for full canonical event rows.", Type.Object({
      ...targetFields, limit,
      maxEntryChars: Type.Optional(Type.Integer({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER,
        description: "Approximate serialized size cap per entry (uses configured default; 0 = unlimited)." })),
      includeRaw: Type.Optional(Type.Boolean({ description: "Return full canonical event rows (payload, visibility, IDs) instead of compact entries." })),
    }), async (params, ctx) => {
      const session = target(params, ctx);
      if (!session) return fail("Session not found");
      subagents.assertSessionAccess(ctx, session);
      if (!subagents.canDiscoverSession(ctx, session)) return fail("Session not found");
      const events = db.readActiveBranch(session.sessionId, { tail: true, limit: params.limit ?? cfg.subagents.historyDefaultLimit ?? 50 })?.events ?? [];
      const maxEntryChars = params.maxEntryChars ?? cfg.subagents.historyMaxEntryChars ?? defaultHistoryMaxEntryChars;
      // The envelope names the session once; each entry drops its redundant session and conversation IDs.
      const entries = params.includeRaw
        ? events.map(({ sessionId: _sessionId, conversationId: _conversationId, ...entry }: typeof events[number] & { conversationId?: string }) =>
          boundHistoryEntry(entry, maxEntryChars))
        : events.map((event) => boundTextFields(compactHistoryEntry(event), ["text"], maxEntryChars));
      return result({ sessionId: session.sessionId, entries });
    }, Type.Object({ sessionId: text, entries: Type.Array(historyEntry) })),
    { ...tool(names.send, "Queue a prompt in another session, or steer its active turn with mode=steer.", Type.Object({
      ...targetFields, text: Type.Optional(text), message: Type.Optional(text),
      mode: Type.Optional(literals(["prompt", "steer"])),
    }), async (params, ctx) => {
      if (!params.sessionId && !params.sessionKey) return fail("sessionId or sessionKey is required");
      const session = target(params, ctx);
      if (!session) return fail("Session not found");
      subagents.assertSessionAccess(ctx, session);
      // A child's sessions_send into an ancestor is a ghost turn: its reply never reaches the user.
      const seen = new Set<string>();
      for (let id = db.getSession(ctx.sessionId)?.parentSessionId; id && !seen.has(id); id = db.getSession(id)?.parentSessionId) {
        if (id === session.sessionId) {
          return fail(`Do not use sessions_send to message a parent or ancestor session — return your result or blocker normally${
            cfg.objectives.enabled ? " (or call report)" : ""} so the harness wakes your parent and delivers to the user.`);
        }
        seen.add(id);
      }
      const prompt = params.text ?? params.message;
      if (!prompt?.trim()) return fail("text is required");
      if (session.status === "archived") return fail("Target session is archived");
      const child = session.parentSessionId ? db.getChildRunBySession(session.sessionId) : null;
      if (child?.telemetry?.forked) {
        const audience = db.getConversation(session.conversationId);
        const senderAudience = db.getConversation(ctx.conversationId);
        if (!isSharedAudience(audience?.chatType)
          && [ctx.principal.chatType, ctx.originPrincipal?.chatType, senderAudience?.chatType].some(isSharedAudience)) {
          return fail("A shared sender cannot access a private fork");
        }
      }
      // A finished subagent has no one left to read the prompt; queuing it would only revive a dead worker.
      if (child && child.status !== "running") {
        return fail(`Subagent run already ${child.status === "completed" ? "completed" : `ended (${child.status})`}; it cannot receive new prompts`);
      }
      if (params.mode === "steer") {
        const canDeliver = subagents.assertSessionControl(ctx, session.sessionId, "sessions_send");
        return await engine.steer(session.sessionId, prompt, undefined, canDeliver)
          ? result({ sessionId: session.sessionId, status: "steered" }) : fail("Session is not accepting steering");
      }
      // No ingress path delivers this turn's reply, so a medium-backed target gets it through the shared deliver path.
      const conversation = db.getConversation(session.conversationId);
      const channelId = conversation && !internalIdentityMedia.has(conversation.medium) ? conversation.nativeChannelId : null;
      const deliver = channelId && subagents.canDiscoverSession(ctx, session) ? subagents.deliver : undefined;
      // A subagent runs one turn: reject mid-run prompt sends up front (pointing to mode=steer), and keep `admit`
      // as the race backstop if the child starts/ends between this check and dequeue.
      if (child && engine.isRunning(session.sessionId)) {
        return fail("Subagent is mid-run; use mode=steer to reach its active turn");
      }
      const admit = child ? () => subagents.acceptsQueuedPrompt(session.sessionId) : undefined;
      const route = deliver && conversation && channelId ? { medium: conversation.medium, target: {
        channelId, threadId: conversation.threadId ?? undefined, accountId: conversation.accountId ?? undefined,
      } } : undefined;
      // Never hold the calling turn open while the target's keyed queue drains.
      void engine.runTurn({ originPrincipal: ctx.originPrincipal, ...subagents.queuedTurnOptions(ctx, session.sessionId),
        sessionKey: session.sessionKey, expectedSessionId: session.sessionId, lane: session.lane, prompt,
        principal: ctx.principal, suppressHumanIngress: true, completion: wakeCompletion(route), ...(admit && { admit }) }).then(async (reply) => {
        if (!deliver || !route || reply.aborted || reply.noReply || !reply.text.trim()) return;
        await deliver(route.medium, route.target, reply.text, reply);
      }).catch((err: unknown) => {
        if (err instanceof TurnNotAdmittedError) return;
        console.error(`[sessions_send] ${session.sessionId}:`, err);
      });
      const note = !deliver ? "The target's reply will not be delivered to any human channel." : undefined;
      return result({ sessionId: session.sessionId, status: "queued", ...(note && { note }) });
    }), isAvailable: (ctx) => subagents.hasSendTargets({ ...ctx, runId: "" }) },
    tool(names.search, "Search session metadata and active transcript text.", Type.Object({
      query: text, channel: Type.Optional(text), limit,
    }), async ({ query, channel, limit = 20 }, ctx) => {
      const needle = query.trim().toLowerCase();
      if (!needle) return fail("query is required");
      const canDiscover = subagents.createSessionDiscoveryFilter(ctx);
      return result({ results: db.searchSessions(needle, channel, limit, canDiscover) });
    }),
    tool(names.sessionStatus, "Inspect a session's backend, model, active state, and child count.", Type.Object(targetFields),
      async (params, ctx) => {
        const session = target(params, ctx);
        if (!session) return fail("Session not found");
        if (session.sessionId !== ctx.sessionId) {
          subagents.assertSessionAccess(ctx, session);
          if (!subagents.canDiscoverSession(ctx, session)) return fail("Session not found");
        }
        const child = session.parentSessionId ? db.getChildRunBySession(session.sessionId) : null;
        const backend = child?.runner ?? cfg.runtime.backend;
        return result({ session, backend, model: child?.model ?? cfg.runtime.model,
          running: engine.isRunning(session.sessionId), childCount: db.countChildStatuses(session.sessionId).reduce((n, { count }) => n + count, 0) });
      }),
  ];
}
