import path from "node:path";
import { maskSecretCommand, type ToolExecutionResult, type WorkerAuditFlag, type WorkerHarnessFacts, type WorkerHealthStep } from "@unblocklabs/ooda-sdk";
import type { OodaConfig } from "../types.ts";

type Monitor = OodaConfig["subagents"]["monitor"];
/** SDK harness facts plus the existing files `write_file` replaced whole (a subset of filesEdited, omitted when none). */
export type HarnessFacts = WorkerHarnessFacts & { filesOverwritten?: string[] };

const MAX_SHELL_COMMANDS = 20;
const SHELL_COMMAND_CHARS = 200;

interface ShellRun {
  /** Background process id, so a later `wait` or `log` can report its exit. */
  id?: string;
  command: string;
  exitCode: number | null;
  timedOut: boolean;
  /** Position in the edit/command order (`0` = unknown, edit-only, or overlapped an edit). */
  at: number;
  /** Position of its last check segment (`0` = none). */
  checkAt: number;
}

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
  /** The last MAX_SHELL_COMMANDS `process` commands, oldest first. */
  shellRuns: ShellRun[];
  shellRunsDropped: number;
  /** Orders file edits against shell commands. */
  clock: number;
  lastEditAt: number;
  /** Last check command that exited 0. */
  lastCheckAt: number;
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
    shellRuns: [], shellRunsDropped: 0, clock: 0, lastEditAt: 0, lastCheckAt: 0, turns: 0, pollStreak: 0, lastPollOutput: new Map(), consecErr: 0, lastErrorText: null, steps: [], pendingText: "", steerEpoch: 0, emittedBadges: new Set() };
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

/** Scratch files and captured logs are not work products. */
const SCRATCH = /^(?:\/dev\/|(?:\/private)?\/(?:tmp|var\/folders)\/|\$\{?TMP)|\.(?:log|out)$/;
/** Keywords, assignments, and wrappers in front of the program that runs. */
const COMMAND_PREFIX = /^(?:[\s({!]+|(?:\w+=\S*|sudo|time|env|command|then|do|else|if|while|xargs(?:\s+-\S+)*)(?:\s+|$))+/;
/** Commands that only look, navigate, or prepare: they verify nothing. */
const NOT_A_CHECK = new RegExp(`^(?:${("pwd|ls|cat|head|tail|less|grep|egrep|rg|find|fd|tree|wc|sort|uniq|cut|tr|nl|sed|awk|jq|stat|file|which|type|echo|printf|"
  + "cd|pushd|popd|export|set|unset|source|sleep|wait|true|false|exit|date|whoami|uname|ps|kill|pkill|mkdir|rm|chmod|touch|cp|mv|ln|tee|gofmt|prettier|"
  + "for|done|fi|test|\\[\\[?|git|gh|\\.|(?:npm|pnpm|yarn|bun|pip3?) (?:i|ci|install|add)")})(?=\\s|$)`);
const EDITS_IN_PLACE = /^(?:(?:sed|perl)\s(?:.*\s)?(?:-[a-zA-Z]*i(?!\w)|--in-place)|patch\s|git\s+(?:apply|am|restore|revert|stash(?!\s+(?:list|show))|merge(?!-)|rebase|cherry-pick|pull|checkout\s(?:.*\s)?(?:--\s|\.$)))/;
const WRITES_LAST_OPERAND = /^(?:tee|cp|mv)\s(?:.*\s)?(\S+)$/;
const REDIRECT = /(?:^|[^\d&>])1?>{1,2}\|?\s*([^\s&]\S*)/;
const SCRIPT_WRITES = /\bopen\([^)]{0,500},\s*["'][wax]|\.write_(?:text|bytes)\(|\b(?:writeFile|appendFile)(?:Sync)?\(/;

/** A here-document operator and its delimiter (`<<EOF`, `<<-'END-SCRIPT'`), not a `<<<` here-string. */
const HEREDOC = /(?<!<)<<(?!<)(-?)[ \t]*(?:'([^'\n]+)'|"([^"\n]+)"|\\?([^\s'"<>;&|()`]+))/g;
/** A longer command line (without its here-document bodies) is not classified. */
const MAX_CLASSIFIED_CHARS = 20_000;

/**
 * Drops here-document bodies in one pass, stopping once the rest is too long to classify. An operator without a closing
 * line (`cout << x`) is left alone.
 */
function stripHeredocs(command: string): string {
  if (!command.includes("<<")) return command;
  const lines = command.split("\n");
  const untabbed = (line: string) => line.replace(/^\t+/, "");
  // Only scan for a delimiter that is known to follow, so every scanned line is consumed.
  const last = new Map(lines.map((line, index) => [line, index]));
  const lastUntabbed = new Map(command.includes("<<-") ? lines.map((line, index) => [untabbed(line), index]) : []);
  let kept = "";
  for (let i = 0; i < lines.length && kept.length <= MAX_CLASSIFIED_CHARS; i++) {
    let end = i;
    kept += lines[i]!.replace(HEREDOC, (operator, dash: string, single?: string, double?: string, bare?: string) => {
      const delimiter = single ?? double ?? bare!;
      if (((dash ? lastUntabbed : last).get(delimiter) ?? -1) <= end) return operator;
      do end++; while ((dash ? untabbed(lines[end]!) : lines[end]) !== delimiter);
      return "";
    }) + "\n";
    i = end;
  }
  return kept;
}

/**
 * What each part of a command line does, in order. A heuristic for ordering edits against checks, not a shell parser:
 * an unknown program counts as a check, so guesses lean towards "verified". The commands themselves are the evidence.
 */
function shellSegments(command: string): Array<"edit" | "check" | "other"> {
  const line = stripHeredocs(command.replace(/\\\n/g, " "));
  if (line.length > MAX_CLASSIFIED_CHARS) return [];
  const scriptWrites = SCRIPT_WRITES.test(command);
  let checkInPipeline = false;
  return line
    .replace(/^[ \t]*#.*$/gm, "")
    .replace(/'([^']*)'|"((?:\\[\s\S]|[^"\\])*)"/g, (_match, single?: string, double?: string) => {
      const text = single ?? double ?? "";
      return /^[\w./~${}@:=-]+$/.test(text) ? text : "QUOTED";
    })
    .replace(/\|&?\s*\n/g, "|")
    .split(/(?=&&|[;\n]|(?<!\|)\|)/)
    .flatMap((part) => {
      if (!/^\|(?!\|)/.test(part)) checkInPipeline = false;
      const segment = part.replace(/^(?:&&|\|\||\|&|[;\n|])/, "").replace(COMMAND_PREFIX, "").trim();
      if (!segment) return [];
      // `npm test | tee results.txt` captures the output of the check, like a redirect.
      if (checkInPipeline && /^tee\s/.test(segment)) return ["other"];
      const other = NOT_A_CHECK.test(segment);
      // A redirect of any other program captures its output (`npm test > report.txt`).
      const target = WRITES_LAST_OPERAND.exec(segment)?.[1] ?? (other ? REDIRECT.exec(segment)?.[1] : undefined);
      if ((target !== undefined && !SCRATCH.test(target)) || EDITS_IN_PLACE.test(segment)) return ["edit"];
      if (/^(?:python[\d.]*|node|ruby)(?=\s|$)/.test(segment) && scriptWrites) return ["edit"];
      if (!other) checkInPipeline = true;
      return [other ? "other" : "check"];
    });
}

/** Masks before cutting, and cuts at whitespace, so no part of a token survives a cut. */
function shortCommand(command: string): string {
  const masked = maskSecretCommand(command.trim());
  if (masked.length <= SHELL_COMMAND_CHARS) return masked;
  const half = SHELL_COMMAND_CHARS / 2 - 2;
  return `${masked.slice(0, half).replace(/\S+$/, "")}…${masked.slice(-half).replace(/^\S+/, "")}`;
}

function observeShell(facts: SessionFacts, action: unknown, params: Record<string, unknown>, details: Record<string, unknown>,
  startedAt: number): void {
  const id = String(details.id ?? params.id ?? "") || undefined;
  const exitCode = typeof details.exitCode === "number" ? details.exitCode : null;
  const timedOut = details.timedOut === true;
  let run: ShellRun | undefined;
  if (action === "wait" || action === "log") {
    run = facts.shellRuns.findLast((entry) => entry.id !== undefined && entry.id === id);
    if (run) Object.assign(run, { exitCode, timedOut });
  }
  if (!run) {
    const command = String(details.command ?? params.command ?? "");
    // `log` only peeks at a process this run did not start.
    if (!command.trim() || !["run", "start", "wait"].includes(String(action))) return;
    run = { command: shortCommand(command), exitCode, timedOut, at: 0, checkAt: 0, ...(action !== "run" && { id }) };
    // A process started before this run (or dropped from the list) has no known place in the order.
    if (action !== "wait") {
      // An edit that landed while this command ran may postdate what it tested: the order is unknown (`at` stays 0),
      // and the check, counted from its start, does not verify the edit.
      const raced = facts.lastEditAt > startedAt;
      for (const kind of shellSegments(command)) {
        const at = raced && kind !== "edit" ? startedAt : ++facts.clock;
        if (kind === "edit") facts.lastEditAt = at;
        else if (!raced) run.at = at;
        if (kind === "check") run.checkAt = at;
      }
    }
    facts.shellRuns.push(run);
    if (facts.shellRuns.length > MAX_SHELL_COMMANDS) {
      facts.shellRuns.shift();
      facts.shellRunsDropped++;
    }
  }
  if (run.exitCode === 0 && !run.timedOut) facts.lastCheckAt = Math.max(facts.lastCheckAt, run.checkAt);
}

/** `startedAt` is `facts.clock` when the call started; it matters only for calls that can overlap an edit. */
export function observeTool(facts: SessionFacts, name: string, params: Record<string, unknown>, result: ToolExecutionResult,
  workspace: string, monitor: Monitor, startedAt = facts.clock): void {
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
    if (file && (name === "write_file" || name === "edit_file")) {
      facts.filesEdited.add(file);
      facts.lastEditAt = ++facts.clock;
    }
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
    const details = (result.structuredContent ?? result.details) as Record<string, unknown> | undefined;
    const action = processAction(params, result);
    // A call without details never ran (rejected arguments, a denial, an abort).
    if (!failed && details) observeShell(facts, action, params, details, startedAt);
    if (typeof details?.exitCode === "number") facts.lastExitCode = details.exitCode;
    if (!failed && details?.exitCode === 0 && (action === "run" || action === "wait")) facts.shellOk++;
  }
  flushText(facts, monitor);
  pushStep(facts, { role: "tool", toolName: name, ...(failed && { isError: true }), text: output }, monitor);
}

/** `shellEvidence` adds the recent commands and their order against edits; without it the payload stays counts only. */
export function harnessFacts(facts: SessionFacts, { shellEvidence = false } = {}): HarnessFacts {
  const edited = facts.lastEditAt > 0;
  return { turns: facts.turns, toolsOk: facts.toolOkCount, toolsErr: facts.toolErrCount, lastExitCode: facts.lastExitCode,
    filesReadCount: facts.filesRead.size, filesEdited: [...facts.filesEdited], shellOk: facts.shellOk,
    ...(facts.scriptsErr && { scriptsErr: facts.scriptsErr }),
    ...(facts.filesOverwritten.size && { filesOverwritten: [...facts.filesOverwritten] }),
    ...(shellEvidence && facts.shellRuns.length && {
      shellCommands: facts.shellRuns.map(({ command, exitCode, timedOut, at }) => ({
        command, exitCode, ...(timedOut && { timedOut }), ...(edited && at > 0 && { afterLastEdit: at > facts.lastEditAt }) })),
    }),
    ...(shellEvidence && facts.shellRunsDropped && { shellCommandsOmitted: facts.shellRunsDropped }),
    ...(shellEvidence && edited && { editedAfterLastShellCheck: facts.lastEditAt > facts.lastCheckAt }) };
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
