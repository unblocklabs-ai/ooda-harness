import path from "node:path";
import type { ToolExecutionResult, WorkerAuditFlag, WorkerHarnessFacts, WorkerHealthStep } from "@unblocklabs/ooda-sdk";
import type { OodaConfig } from "../types.ts";

type Monitor = OodaConfig["subagents"]["monitor"];
/** SDK harness facts plus the existing files `write_file` replaced whole (a subset of filesEdited, omitted when none). */
export type HarnessFacts = WorkerHarnessFacts & { filesOverwritten?: string[] };

/** In-memory harness telemetry for one live session's current run: counted from tool execution, never the model. */
export interface SessionFacts {
  runId?: string;
  filesRead: Set<string>;
  filesEdited: Set<string>;
  /** Existing files that `write_file` replaced whole (also in filesEdited). */
  filesOverwritten: Set<string>;
  toolOkCount: number;
  toolErrCount: number;
  /** Failed codemode scripts (their nested calls are counted in toolOk/toolErr on their own). */
  scriptsErr: number;
  /** `process` commands that exited 0 (direct or inside codemode). */
  shellOk: number;
  lastExitCode: number | null;
  turns: number;
  pollStreak: number;
  lastPollOutput: Map<string, string>;
  consecErr: number;
  lastErrorText: string | null;
  steps: WorkerHealthStep[];
  pendingText: string;
  monitorAlert?: string;
  monitorInFlight?: boolean;
  /** Bumped on every steer, so a health check started before the steer cannot latch an alert after it. */
  steerEpoch: number;
  /** Badge kinds (STALL / ERROR_LOOP) already announced to the parent; a kind re-announces only after it clears or a steer. */
  emittedBadges: Set<string>;
  /** The steerEpoch whose rabbit-hole alert was announced: at most one announcement per epoch. */
  emittedMonitorEpoch?: number;
}

export function createFacts(runId?: string): SessionFacts {
  return { runId, filesRead: new Set(), filesEdited: new Set(), filesOverwritten: new Set(), toolOkCount: 0, toolErrCount: 0, scriptsErr: 0, shellOk: 0, lastExitCode: null,
    turns: 0, pollStreak: 0, lastPollOutput: new Map(), consecErr: 0, lastErrorText: null, steps: [], pendingText: "", steerEpoch: 0, emittedBadges: new Set() };
}

const clip = (text: string, max: number) => max > 0 && text.length > max ? text.slice(0, max - 1) + "…" : text;
const resultText = (result: ToolExecutionResult) =>
  result.content.flatMap((item) => item.type === "text" ? [item.text] : []).join("\n").trim();

function processAction(params: Record<string, unknown>, result?: ToolExecutionResult): unknown {
  const details = (result?.structuredContent ?? result?.details) as { action?: unknown } | undefined;
  if (typeof details?.action === "string" && details.action) return details.action;
  if (typeof params.action === "string" && params.action) return params.action;
  if ((params.action === undefined || params.action === "") && typeof params.command === "string" && params.command.trim()
    && (params.id === undefined || params.id === "")) return "run";
  return params.action;
}

function isPoll(name: string, params: Record<string, unknown>, result?: ToolExecutionResult): boolean {
  if (name === "events_query") return true;
  if (name === "subagents") return params.action === "list" || params.action === "status";
  if (name !== "process") return false;
  const action = processAction(params, result);
  return action === "log" || (action === "run" && typeof params.command === "string" && /^\s*sleep\s+\d/.test(params.command));
}

/** Workspace-relative path inside the workspace, else absolute: one stable key for collision checks. */
function normalizePath(value: unknown, workspace: string): string | undefined {
  if (typeof value !== "string" || !value.trim()) return;
  const absolute = path.resolve(workspace, value.replace(/^~(?=$|\/)/, process.env.HOME ?? "~"));
  const relative = path.relative(workspace, absolute);
  return relative && !relative.startsWith("..") && !path.isAbsolute(relative) ? relative : absolute;
}

function pushStep(facts: SessionFacts, step: WorkerHealthStep, monitor: Monitor): void {
  facts.steps.push({ ...step, text: clip(step.text, monitor.excerptChars) });
  if (monitor.recentSteps > 0 && facts.steps.length > monitor.recentSteps) facts.steps.splice(0, facts.steps.length - monitor.recentSteps);
}

/** Buffers streamed assistant text as the next recent step. */
export function observeText(facts: SessionFacts, text: string, monitor: Monitor): void {
  facts.pendingText += text;
  // Keep only what a step can show.
  if (monitor.excerptChars > 0 && facts.pendingText.length > monitor.excerptChars * 2) {
    facts.pendingText = facts.pendingText.slice(-monitor.excerptChars);
  }
}

function flushText(facts: SessionFacts, monitor: Monitor): void {
  const text = facts.pendingText.trim();
  facts.pendingText = "";
  if (text) pushStep(facts, { role: "assistant", text }, monitor);
}

export function observeTool(facts: SessionFacts, name: string, params: Record<string, unknown>, result: ToolExecutionResult,
  workspace: string, monitor: Monitor): void {
  const failed = result.isError === true;
  const output = resultText(result);
  if (failed) {
    facts.toolErrCount++;
    facts.consecErr++;
    facts.lastErrorText = clip(output.split("\n")[0] ?? "", monitor.excerptChars) || "(no error text)";
  } else {
    facts.toolOkCount++;
    facts.consecErr = 0;
    const file = normalizePath(params.path, workspace);
    if (file && name === "read_file") facts.filesRead.add(file);
    if (file && (name === "write_file" || name === "edit_file")) facts.filesEdited.add(file);
    if (file && name === "write_file" && (result.structuredContent ?? result.details as Record<string, unknown> | undefined)?.overwrote === true) {
      facts.filesOverwritten.add(file);
    }
  }
  if (isPoll(name, params, result)) {
    const isLog = name === "process" && processAction(params, result) === "log" && !failed;
    const key = isLog ? String(params.id ?? "") : "";
    const tail = isLog ? output.slice(-2000) : "";
    const prev = isLog ? facts.lastPollOutput.get(key) : undefined;
    const advancingLog = isLog && prev !== undefined && tail !== prev;
    if (isLog) facts.lastPollOutput.set(key, tail);
    facts.pollStreak = advancingLog ? 0 : facts.pollStreak + 1;
  } else {
    facts.pollStreak = 0;
    facts.lastPollOutput.clear();
  }
  if (name === "process") {
    const details = (result.structuredContent ?? result.details) as { exitCode?: unknown } | undefined;
    const action = processAction(params, result);
    if (typeof details?.exitCode === "number") facts.lastExitCode = details.exitCode;
    if (!failed && details?.exitCode === 0 && (action === "run" || action === "wait")) facts.shellOk++;
  }
  flushText(facts, monitor);
  pushStep(facts, { role: "tool", toolName: name, ...(failed && { isError: true }), text: output }, monitor);
}

export function harnessFacts(facts: SessionFacts): HarnessFacts {
  return { turns: facts.turns, toolsOk: facts.toolOkCount, toolsErr: facts.toolErrCount, lastExitCode: facts.lastExitCode,
    filesReadCount: facts.filesRead.size, filesEdited: [...facts.filesEdited], shellOk: facts.shellOk,
    ...(facts.scriptsErr && { scriptsErr: facts.scriptsErr }),
    ...(facts.filesOverwritten.size && { filesOverwritten: [...facts.filesOverwritten] }) };
}

/** One line of harness-counted facts (plus audit flags) to show above a worker's own prose summary. */
export function trustedReceipt(facts: HarnessFacts | undefined, flags?: WorkerAuditFlag[]): string | undefined {
  if (!facts) return;
  const edited = facts.filesEdited.length ? ` [${facts.filesEdited.join(", ")}]` : "";
  return [`TrustedReceipt: turns=${facts.turns} toolsOk=${facts.toolsOk} toolsErr=${facts.toolsErr}`
    + (facts.scriptsErr ? ` scriptsErr=${facts.scriptsErr}` : "")
    + ` lastExit=${facts.lastExitCode ?? "none"} filesRead=${facts.filesReadCount} filesEdited=${facts.filesEdited.length}${edited}`
    + (facts.shellOk ? ` shellOk=${facts.shellOk}` : "")
    + (facts.filesOverwritten?.length ? ` filesOverwritten=${facts.filesOverwritten.length} [${facts.filesOverwritten.join(", ")}]` : ""),
  ...(flags ?? []).map(({ kind, confidence }) => `[Audit flag: ${kind} (${confidence.toFixed(2)})]`)].join(" ");
}

/** "STALL" or "ERROR_LOOP" of a badge from deterministicBadges(). */
export const badgeKind = (badge: string) => badge.slice(1, badge.indexOf(":"));

/** Deterministic STALL / ERROR_LOOP badges for a running worker (thresholds of 0 are off). */
export function deterministicBadges(facts: SessionFacts, monitor: Monitor): string[] {
  const badges: string[] = [];
  if (monitor.pollStreakThreshold > 0 && facts.pollStreak >= monitor.pollStreakThreshold) {
    badges.push(`[STALL: pollStreak=${facts.pollStreak}]`);
  }
  if (monitor.consecErrThreshold > 0 && facts.consecErr >= monitor.consecErrThreshold) {
    badges.push(`[ERROR_LOOP: consecErr=${facts.consecErr} — ${facts.lastErrorText ?? ""}]`);
  }
  return badges;
}
