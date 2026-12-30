import { randomUUID } from "node:crypto";
import { lstat, mkdir, open, readdir, rename, rmdir, unlink } from "node:fs/promises";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { maskSecretText, withTimeoutSignal, type ToolCallContext } from "@unblocklabs/ooda-sdk";
import { z } from "zod";
import { codemodeIntent, intent, isRawFileRead, isStandaloneLoad, merge, READ_TOOLS, shellIntent, type CallIntent } from "./command-intent.js";
import { capGiantLines } from "./line-guard.js";
import { previewSearchListing } from "./search-listing.js";
import { boundHeadTail, coveredChars, lineStarts, renderLines, spanLines, stripAnsi, type LineRange, type Span } from "./text.js";

export { stripAnsi };

export interface ShieldInput {
  text: string;
  toolName: string;
  stateDir: string;
  sessionId: string;
  isCodemodeNested?: boolean;
  /** Explicit per-call extraction focus (e.g. `params.focus`). Overrides read-intent skips and turn-goal composition. */
  focus?: string;
  /** Turn-level task goal (e.g. `ctx.objective`); combined with `hint` when `focus` is absent without overriding read-intent skips. */
  objective?: string;
  /** The call itself (e.g. its full command, code, query, or URL): the extraction request and the intent signal. */
  hint?: string;
  /** The tool call's arguments, used to recognize log intent (e.g. `process` with `action: "log"` or no command). */
  params?: Readonly<Record<string, unknown>>;
  /** The tool calls a Codemode script actually made, which its source may hide behind an alias or helper. */
  nestedCalls?: ToolCallContext["nestedToolCalls"];
  /** Structured outcome metadata (e.g. `exit 0`, `exit 1, timed out`) so escalated summaries never claim exit status is missing. */
  resultStatus?: string;
  signal?: AbortSignal;
}

/** How a `runner.escalate` call ended; `rejected` means its summary was empty or too long to be worth using. */
export type EscalationOutcome = "ok" | "timeout" | "aborted" | "http_error" | "rejected" | "error";

export interface ShieldResult {
  text: string;
  /** `escalated`: d1 rejected/failed and the fallback reader LLM summarized the masked output. `spill`: a local excerpt of the spill file. */
  strategy: "passthrough" | "d1" | "escalated" | "spill";
  spillPath?: string;
  adequacy?: number;
  escalatedModel?: string;
  /**
   * Why an eligible output was not extracted by d1 (e.g. `timeout`, `low-adequacy`, `spill-failed`), or which local
   * preview replaced it (`giant-line`, `search-listing`), or `direct-escalate` when its tool skips d1.
   */
  reason?: string;
  /** Lines shortened to `maxLineChars`. */
  giantLines?: number;
  /** Total shield wall time; absent when the output bypassed the shield untouched. */
  durationMs?: number;
  /** Wall time of the `runner.escalate` call, including one that failed or was discarded. */
  escalatedDurationMs?: number;
  /** Absent when no escalation was attempted. */
  escalationOutcome?: EscalationOutcome;
  /** What went wrong, e.g. `HTTP 503`; absent when the outcome is `ok`. */
  escalationError?: string;
  /** Wall time of the d1 extraction call, including one that failed or timed out. Absent when it was not made. */
  extractDurationMs?: number;
  /** Wall time of the d1 adequacy call, including one that failed or timed out. Absent when it was not made. */
  adequacyDurationMs?: number;
  /** Passages extraction returned, and how many of them were located in the output. */
  returnedSpans?: number;
  reconciledSpans?: number;
  /** Output chars the preview must quote whatever extraction returns: anchors, tail, and their context lines. */
  mandatoryChars?: number;
  /** Set when no extraction could have passed `maxExtractedRatio` or fit `d1MaxInputChars`, so d1 was never called. */
  preflightSkipped?: boolean;
}

export interface ShieldRequest {
  toolName: string;
  /** The call (or focus) the output answers. Already secret-masked. */
  request: string;
  /** Optional structured status line (e.g. `exit 0`, `exit 1, timed out`). */
  resultStatus?: string;
}

export type ShieldEscalationReason = "low-adequacy" | "max-ratio" | "no-preview" | "timeout" | "error" | "d1-input-limit" | "direct-escalate";

/**
 * The remote calls. Any rejection fails open (or escalates / spills per config). Every text a runner receives is
 * already secret-masked with same-length `*`, so offsets into it address the local output exactly.
 */
export interface ShieldRunner {
  /** Call 1 (`/v1/extractions`): verbatim `[start, end)` offsets into `text`, optionally with how many passages d1 returned. */
  extract(text: string, context: ShieldRequest, signal: AbortSignal): Promise<readonly Span[] | { spans: readonly Span[]; returned: number }>;
  /** Call 2 (`/v1/decisions` noul): probability that `extracted` suffices for `request`. */
  adequacy(text: string, context: ShieldRequest & { extracted: string }, signal: AbortSignal): Promise<number>;
  /** Optional Tier 2 fallback reader LLM (e.g. `gpt-6-luna` via `@unblocklabs/decisions` `client.escalate`). */
  escalate?(
    text: string,
    context: ShieldRequest & { reason: ShieldEscalationReason; adequacy?: number },
    signal: AbortSignal,
  ): Promise<{ text: string; model: string }>;
  /** Deadline used when `timeoutMs` is 0 (0 = unlimited). */
  timeoutMs?: number;
}

/**
 * Deliberate file/source/data reads; a preview would drop what the agent asked to see. This default selects the
 * command-aware classifier in `command-intent.ts`; any other pattern is matched against the call text instead.
 */
export const DEFAULT_READ_INTENT_PATTERN = String.raw`(^|[;&|(\x60{\s'])(cat\s+(?!>|<<)|sed\s+-n\s|head\s+-n?\s*\d+\s+(?!\S*\.log\b)|nl\s+-ba\b|jq\s+-[cr]*\s*'\.'|jq\s+-c\b|python3?\s+-m\s+json\.tool\b)|tools\.(read_file|web_fetch|sessions_history)\b|\bgit\s+(show\b|diff\b(?!\s+--check))`;
/** Test/build/lint runners. This default selects the command-aware classifier; any other pattern is matched against the call text instead. */
export const DEFAULT_RUNNER_PATTERN = String.raw`(^|[;&\x60(]\s*|\|\s+)(\w+=\S*\s+)*(\S*\/)?(pytest|python3?\s+-m\s+pytest|make|npm\s+(run|test)|pnpm|yarn|cargo|go\s+(test|build)|tsc|jest|vitest|ruff|mypy|verilator|gradle|mvn|mix|dune|credo|black|golangci-lint|eslint|biome)\b`;
/** Lines always kept in a preview, matched case-insensitively one line at a time. */
export const DEFAULT_ANCHOR_PATTERN = String.raw`\b(error|errors|fail(ed|ure|ures)?|traceback|exception|warning|not found|no such file|cannot|denied|assert(ion)?error)\b|^E\s{2,}|exit (code|status) [1-9]`;

const count = z.number().int().nonnegative();
const ratio = z.number().min(0).max(1);
const modelName = z.string().trim().min(1).optional();
/** `""` turns a pattern off. */
const pattern = z.string().refine(source => {
  try { new RegExp(source, "u"); return true; } catch { return false; }
}, "must be a valid regular expression");
// Default (strip) mode: legacy heuristic keys in existing configs are ignored, not rejected.
const shieldOptions = z.object({
  enabled: z.boolean().default(true),
  thresholdChars: count.default(12_000),
  /** Lower threshold for log-like calls (test/build runners, `process` log polls); `0` = off. */
  logIntentThresholdChars: count.default(4_000),
  /**
   * A longer line of shell or Codemode output is cut to its head + tail (this many chars) once the raw output is on disk,
   * at any output size and even in a `cat`. `read_file` results are never cut. `0` = unlimited.
   */
  maxLineChars: count.default(4_000),
  /**
   * Only the head + tail (this many chars) of a larger output is sent off-host.
   * `0` = unlimited. Formerly `maxChars`.
   */
  maxRemoteChars: count.default(180_000),
  /**
   * Longest d1 request, where Call 2 sends the text again next to its excerpt (up to ~1.85x the text). Past it d1 would
   * answer HTTP 422, so the output goes straight to escalation, wherever `escalateOn` allows `error`. `0` = unlimited.
   */
  d1MaxInputChars: count.default(90_000),
  /**
   * An output past this many chars that d1 does not shield is spilled to disk and replaced by a bounded head + tail
   * excerpt plus the spill path; if the spill fails, the raw output is kept. `0` = unlimited.
   */
  maxInlineChars: count.default(180_000),
  /**
   * When d1 rejects or cannot fit a non-read output and escalation is unavailable or fails, or an escalation times out
   * for any reason, spill to disk and return a head + tail excerpt from this raw length on. Default `48_000` stays above
   * `webFetchMaxChars` (`40_000`). `0` = disabled (pass raw up to `maxInlineChars`).
   */
  fallbackSpillChars: count.default(48_000),
  /**
   * Only outputs longer than this are escalated when d1 rejects or fails; shorter ones skip the slow reader LLM and fail
   * open. `0` = no floor.
   */
  escalateMinChars: count.default(16_000),
  /**
   * Tools whose output goes straight to the reader LLM, without d1 calls, when one is configured. Unlike `bypassTools`,
   * they stay shielded: reads, code-search listings, and local excerpts are handled first, and a failure falls back as usual.
   */
  directEscalateTools: z.array(z.string().min(1)).default([]),
  /** From this size `directEscalateTools` skip d1; smaller output takes the d1 path. Defaults to `escalateMinChars`; `0` = any shielded output. */
  directEscalateMinChars: count.optional(),
  /** From this size a rejected code-search listing gets a local preview instead. Defaults to `thresholdChars`; `0` = no floor. */
  searchListingMinChars: count.optional(),
  /** Which d1 rejection/failure reasons trigger optional LLM escalation when `runner.escalate` is configured. */
  escalateOn: z.array(z.enum(["low-adequacy", "max-ratio", "no-preview", "timeout", "error"])).default([
    "low-adequacy", "max-ratio", "no-preview", "timeout", "error",
  ]),
  /** Bound on the turn-level task goal quoted in auto-intent shield requests (`0` = unlimited). */
  maxGoalChars: count.default(400),
  /** Bound on the call text quoted in both requests (`0` = unlimited). */
  maxQueryChars: count.default(4_000),
  /** Verbatim passages extraction may return (Liquid's range is 1..64; `0` sends no `max`, i.e. Liquid's default of 16). */
  maxSpans: z.number().int().min(0).max(64).default(32),
  minAdequacy: ratio.default(0.5),
  contextLines: count.default(3),
  maxExtractedRatio: ratio.default(0.85),
  anchorPattern: pattern.default(DEFAULT_ANCHOR_PATTERN),
  anchorTailLines: count.default(30),
  skipReadIntents: z.boolean().default(true),
  readIntentPattern: pattern.default(DEFAULT_READ_INTENT_PATTERN),
  runnerPattern: pattern.default(DEFAULT_RUNNER_PATTERN),
  processLogActions: z.array(z.string().min(1)).default(["log", "poll"]),
  unwrapCodemodeJson: z.boolean().default(true),
  unwrapFields: z.array(z.string().min(1)).default(["output", "content", "text", "stdout", "stderr"]),
  timeoutMs: count.default(0),
  model: modelName,
  decisionModel: modelName,
  extractionModel: modelName,
  envelopeKeys: z.array(z.string().min(1)).default(["output", "text"]),
  spillDir: z.string().min(1).optional(),
  spillRetentionSec: count.default(86_400),
  bypassInsideCodemode: z.boolean().default(true),
  bypassTools: z.array(z.string()).default([
    "read", "read_file", "edit", "edit_file", "write", "write_file", "decide", "extract", "memory_search", "memory_get", "cron",
  ]),
  eligibleTools: z.array(z.string()).default(["*"]),
});
export type OutputShieldConfig = z.infer<typeof shieldOptions>;

export function resolveOutputShieldConfig(config: unknown = {}): OutputShieldConfig {
  // `maxChars` is the pre-v0.0.28 name of `maxRemoteChars`; inherit `maxInlineChars` when unset so legacy/0 bounds stick.
  if (config && typeof config === "object") {
    const raw = config as Record<string, unknown>;
    const next: Record<string, unknown> = { ...raw };
    if ("maxChars" in raw && !("maxRemoteChars" in raw)) next.maxRemoteChars = raw.maxChars;
    if (!("maxInlineChars" in raw) && "maxRemoteChars" in next) next.maxInlineChars = next.maxRemoteChars;
    config = next;
  }
  return shieldOptions.parse(config);
}

const regex = (source: string, flags = "u") => source ? new RegExp(source, flags) : undefined;
const escapeRegex = (value: string) => value.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");

interface CompiledShieldConfig {
  runnerPattern: string;
  readIntentPattern: string;
  anchorPattern: string;
  processLogActions: readonly string[];
  processLogActionsLen: number;
  bypassTools: readonly string[];
  bypassToolsLen: number;
  eligibleTools: readonly string[];
  eligibleToolsLen: number;
  runnerRe?: RegExp;
  readIntentRe?: RegExp;
  anchorRe?: RegExp;
  processLogActionSet: ReadonlySet<string>;
  processLogCallRe?: RegExp;
  bypassToolSet: ReadonlySet<string>;
  eligibleAll: boolean;
  eligibleToolSet: ReadonlySet<string>;
}

const compiledShieldCache = new WeakMap<OutputShieldConfig, CompiledShieldConfig>();

function compiledShield(config: OutputShieldConfig): CompiledShieldConfig {
  const cached = compiledShieldCache.get(config);
  if (
    cached &&
    cached.runnerPattern === config.runnerPattern &&
    cached.readIntentPattern === config.readIntentPattern &&
    cached.anchorPattern === config.anchorPattern &&
    cached.processLogActions === config.processLogActions &&
    cached.processLogActionsLen === config.processLogActions.length &&
    cached.bypassTools === config.bypassTools &&
    cached.bypassToolsLen === config.bypassTools.length &&
    cached.eligibleTools === config.eligibleTools &&
    cached.eligibleToolsLen === config.eligibleTools.length
  ) {
    return cached;
  }
  const actions = config.processLogActions.map(escapeRegex).join("|");
  const eligibleToolSet = new Set(config.eligibleTools);
  const compiled: CompiledShieldConfig = {
    runnerPattern: config.runnerPattern,
    readIntentPattern: config.readIntentPattern,
    anchorPattern: config.anchorPattern,
    processLogActions: config.processLogActions,
    processLogActionsLen: config.processLogActions.length,
    bypassTools: config.bypassTools,
    bypassToolsLen: config.bypassTools.length,
    eligibleTools: config.eligibleTools,
    eligibleToolsLen: config.eligibleTools.length,
    runnerRe: regex(config.runnerPattern, "mu"),
    readIntentRe: regex(config.readIntentPattern),
    anchorRe: regex(config.anchorPattern, "iu"),
    processLogActionSet: new Set(config.processLogActions),
    processLogCallRe: actions ? new RegExp(String.raw`\bprocess\s*\(\s*\{[^}]*\baction\s*:\s*["'\x60](?:${actions})["'\x60]`, "u") : undefined,
    bypassToolSet: new Set(config.bypassTools),
    eligibleAll: eligibleToolSet.has("*"),
    eligibleToolSet,
  };
  compiledShieldCache.set(config, compiled);
  return compiled;
}

const isCodemode = (toolName: string) => toolName === "codemode" || toolName === "code_mode";
const SHELL_TOOLS: ReadonlySet<string> = new Set(["process", "exec", "bash", "sh", "shell", "run_command"]);

/** Judges a shell or Codemode call by its commands; other tools' hints are URLs or queries, not commands. */
function callIntent(config: OutputShieldConfig, input: IntentInput): CallIntent | undefined {
  const { toolName, hint = "" } = input;
  if (SHELL_TOOLS.has(toolName)) return shellIntent(hint);
  if (!isCodemode(toolName)) return;
  // A nested `wait` returns process output just like the configured log actions.
  const { processLogActionSet } = compiledShield(config);
  const isLogAction = (action: string) => action === "wait" || processLogActionSet.has(action);
  const scripted = codemodeIntent(hint, isLogAction);
  if (!input.nestedCalls) return scripted;
  const distinct = new Map(input.nestedCalls.map(call => [JSON.stringify([call.name, call.action, call.command]), call]));
  const executed = [...distinct.values()].map(({ name, action, command }) => {
    if (name !== "process") return intent(READ_TOOLS.has(name) ? "read" : undefined);
    return merge([shellIntent(command ?? ""), intent(action !== undefined && isLogAction(action) ? "poll" : "quiet")]);
  });
  // The calls that ran decide what was read: one other producer and the output is no longer just a read.
  const read = executed.some(call => call.read) && executed.every(call => call.read || call.quiet);
  return { ...merge([scripted, ...executed]), read };
}

type IntentInput = Pick<ShieldInput, "toolName" | "hint" | "nestedCalls">;

/** Distinct commands a Codemode script ran, as executed. */
const nestedCommands = ({ nestedCalls = [] }: IntentInput): string[] =>
  [...new Set(nestedCalls.flatMap(({ name, command }) => name === "process" && command !== undefined ? [command] : []))];
const nestedPoll = ({ nestedCalls = [] }: IntentInput, isLogAction: (action: string) => boolean): boolean =>
  nestedCalls.some(({ name, action }) => name === "process" && action !== undefined && isLogAction(action));
/** Whether a Codemode script only read files, judged by the calls it made when the host supplies them. */
const onlyReadsFiles = ({ hint = "", nestedCalls }: IntentInput): boolean =>
  nestedCalls?.length ? nestedCalls.every(({ name }) => name === "read_file") : isRawFileRead(hint);

function runsTests(config: OutputShieldConfig, input: IntentInput): boolean {
  if (config.runnerPattern === DEFAULT_RUNNER_PATTERN) return Boolean(callIntent(config, input)?.runner);
  const { runnerRe } = compiledShield(config);
  return Boolean(runnerRe && [input.hint ?? "", ...nestedCommands(input)].some(command => runnerRe.test(command)));
}

/** A direct `process` call that polls output, whatever command its result names. */
function isProcessPoll(config: OutputShieldConfig, { toolName, params }: Pick<ShieldInput, "toolName" | "params">): boolean {
  if (toolName !== "process" || !params) return false;
  const { action, command } = params;
  return compiledShield(config).processLogActionSet.has(String(action)) || typeof command !== "string" || !command.trim();
}

/** A test/build runner, a `process` log poll (direct or via Codemode `tools.process`), or a `process` call with no command. */
export function hasLogIntent(config: OutputShieldConfig, input: IntentInput & Pick<ShieldInput, "params">): boolean {
  if (runsTests(config, input)) return true;
  if (input.toolName === "process" && input.params) return isProcessPoll(config, input);
  if (config.runnerPattern === DEFAULT_RUNNER_PATTERN) return Boolean(callIntent(config, input)?.poll);
  const { processLogCallRe, processLogActionSet } = compiledShield(config);
  return Boolean(processLogCallRe?.test(input.hint ?? "")) || nestedPoll(input, action => processLogActionSet.has(action));
}

/** Size above which an eligible output is shielded for this call. */
export function shieldThreshold(config: OutputShieldConfig, input: IntentInput & Pick<ShieldInput, "params">): number {
  const { thresholdChars, logIntentThresholdChars } = config;
  return thresholdChars && logIntentThresholdChars && logIntentThresholdChars < thresholdChars && hasLogIntent(config, input)
    ? logIntentThresholdChars : thresholdChars;
}

/** Builds the secret-masked request description sent to extraction and adequacy calls. */
function shieldRequest(
  input: Pick<ShieldInput, "toolName" | "focus" | "objective" | "hint">,
  config: Pick<OutputShieldConfig, "maxGoalChars" | "maxQueryChars">,
): string {
  const explicit = input.focus?.trim();
  if (explicit) return boundHeadTail(maskSecretText(explicit), config.maxQueryChars);
  const goal = input.objective?.trim();
  const hint = input.hint?.trim();
  const raw = goal
    ? (() => {
        const boundedGoal = boundHeadTail(maskSecretText(goal), config.maxGoalChars);
        return hint ? `Task goal: ${boundedGoal}\nCommand: ${maskSecretText(hint)}` : `Task goal: ${boundedGoal}`;
      })()
    : hint
      ? maskSecretText(hint)
      : `the key results, errors, identifiers, and decisive evidence from the ${input.toolName} output`;
  return boundHeadTail(raw, config.maxQueryChars);
}

/** A deliberate read without an explicit focus, unless the same call also runs a test/build runner or prints logs. */
function isReadIntent(config: OutputShieldConfig, input: ShieldInput): boolean {
  if (!config.skipReadIntents || input.focus?.trim() || runsTests(config, input)) return false;
  if (config.readIntentPattern !== DEFAULT_READ_INTENT_PATTERN) {
    const call = input.hint ?? "";
    return Boolean(compiledShield(config).readIntentRe?.test(call)) || (isCodemode(input.toolName) && isStandaloneLoad(call)
      && (!input.nestedCalls || Boolean(callIntent(config, input)?.read)));
  }
  if (isProcessPoll(config, input) || (input.toolName === "process" && input.params?.action === "wait")) return false;
  const call = callIntent(config, input);
  return Boolean(call?.read && !call.log && !call.poll);
}

/**
 * Codemode packs each sub-call result as one physical JSON line with escaped newlines. Renders such a line as its
 * remaining metadata JSON followed by each multi-line string field's raw text, so lines can be counted and quoted.
 */
function unwrapCodemode(text: string, fields: readonly string[]): string {
  return text.split("\n").map(line => {
    if (!/^\s*\{.*\}\s*$/u.test(line)) return line;
    try {
      const record = JSON.parse(line) as Record<string, unknown>;
      const keys = fields.filter(key => typeof record[key] === "string" && record[key].includes("\n"));
      if (!keys.length) return line;
      const meta = { ...record };
      for (const key of keys) delete meta[key];
      return `${JSON.stringify(meta)}\n${keys.map(key => `--- ${key} ---\n${String(record[key]).replace(/\n$/u, "")}`).join("\n")}`;
    } catch {
      return line;
    }
  }).join("\n");
}

export function expandHome(path: string): string {
  return path.startsWith("~/") ? join(homedir(), path.slice(2)) : path;
}

function spillRoot(stateDir: string, override?: string): string {
  if (override?.startsWith("~/")) return expandHome(override);
  return resolve(stateDir, override ?? "spills");
}

function sessionKey(sessionId: string): string {
  const session = encodeURIComponent(sessionId);
  return !session ? "%" : session === "." || session === ".." ? session.replaceAll(".", "%2E") : session;
}

// Not a possible encoded session key. A completed cleanup can forget its in-memory fence.
const terminalDir = "#ended";

export async function markSpillSessionEnded(stateDir: string, sessionId: string, override?: string): Promise<void> {
  await mkdir(join(spillRoot(stateDir, override), terminalDir, sessionKey(sessionId)), { recursive: true, mode: 0o700 });
}

const activeDirectories = new Map<string, number>();

export function holdSpillDirectory(stateDir: string, sessionId: string, override?: string): () => void {
  const dir = join(spillRoot(stateDir, override), sessionKey(sessionId));
  activeDirectories.set(dir, (activeDirectories.get(dir) ?? 0) + 1);
  return () => {
    const remaining = activeDirectories.get(dir)! - 1;
    if (remaining) activeDirectories.set(dir, remaining);
    else activeDirectories.delete(dir);
  };
}

function newSpillPath(input: ShieldInput, override?: string): string {
  const name = input.toolName.replace(/[^\p{L}\p{N}_.-]/gu, "_");
  return join(spillRoot(input.stateDir, override), sessionKey(input.sessionId), `${name}-${Date.now()}-${randomUUID()}.txt`);
}

async function spill(input: ShieldInput, path: string, override?: string, canPublish?: () => boolean): Promise<string | undefined> {
  const root = spillRoot(input.stateDir, override);
  const key = sessionKey(input.sessionId);
  if (canPublish && ((await lstat(join(root, terminalDir, key)).catch(ignoreMissing)) || !canPublish())) return;
  await mkdir(join(root, key), { recursive: true, mode: 0o700 });
  const temporary = `${path}.part`;
  const file = await open(temporary, "wx", 0o600);
  try {
    try {
      await file.chmod(0o600);
      await file.writeFile(input.text, "utf8");
    } finally {
      await file.close();
    }
    // Check and submit rename without yielding. An end observed before this point wins.
    if (canPublish && !canPublish()) {
      await unlink(temporary).catch(ignoreMissing);
      return;
    }
    await rename(temporary, path);
  } catch (error) {
    await unlink(temporary).catch(() => {});
    throw error;
  }
  return path;
}

// Leave unrelated files and symlinks alone, even when an operator overrides the spill root.
const spillName = /^[\p{L}\p{N}_.-]+-\d+-[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}\.txt(?:\.part)?$/u;
function ignoreMissing(error: NodeJS.ErrnoException): undefined {
  if (error.code !== "ENOENT") throw error;
}

async function cleanSessionDirectory(dir: string, expiresBefore: number, isActive: () => boolean): Promise<void> {
  if (isActive()) return;
  if (!(await lstat(dir).catch(ignoreMissing))?.isDirectory()) return;
  const entries = await readdir(dir, { withFileTypes: true }).catch(ignoreMissing);
  let removed = false;
  for (const entry of entries ?? []) {
    if (!entry.isFile() || !spillName.test(entry.name)) continue;
    const path = join(dir, entry.name);
    const file = await lstat(path).catch(ignoreMissing);
    if (!file?.isFile() || file.mtimeMs > expiresBefore || isActive()) continue;
    await unlink(path).catch(ignoreMissing);
    removed = true;
  }
  if (removed && !isActive()) await rmdir(dir).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== "ENOTEMPTY" && error.code !== "EEXIST") ignoreMissing(error);
  });
}

export async function pruneExpiredSpills(stateDir: string, retentionSec: number, override?: string): Promise<void> {
  if (!retentionSec) return;
  const root = spillRoot(stateDir, override);
  const entries = await readdir(root, { withFileTypes: true }).catch(ignoreMissing);
  const expiresBefore = Date.now() - retentionSec * 1_000;
  for (const entry of entries ?? []) {
    if (!entry.isDirectory() || entry.name === terminalDir) continue;
    const dir = join(root, entry.name);
    await cleanSessionDirectory(dir, expiresBefore, () => activeDirectories.has(dir));
  }
}

export function isShieldEligible(config: OutputShieldConfig, toolName: string, isCodemodeNested?: boolean): boolean {
  if (!config.enabled || config.thresholdChars === 0 || (isCodemodeNested && config.bypassInsideCodemode)) return false;
  const compiled = compiledShield(config);
  return !compiled.bypassToolSet.has(toolName) && (compiled.eligibleAll || compiled.eligibleToolSet.has(toolName));
}

/** Standalone entry point. Bypasses do no IO. */
export async function shieldToolOutput(input: ShieldInput, overrides?: Partial<OutputShieldConfig>, runner?: ShieldRunner): Promise<ShieldResult> {
  return shieldResolvedOutput(input, resolveOutputShieldConfig(overrides), runner);
}

/** Linear-time strip of oversized inline `data:<mime>;base64,...` URIs before sending text to d1/escalation. */
const SHIELD_DATA_URI_PREFIX = /data:([a-z0-9.+-]+\/[a-z0-9.+-]+)(?:;[a-z0-9.+-]+=[a-z0-9._+-]+)*;base64,/giu;
const SHIELD_INLINE_BASE64_MIN_CHARS = 2048;

function isBase64CharCode(code: number): boolean {
  return (code >= 65 && code <= 90) || (code >= 97 && code <= 122) ||
    (code >= 48 && code <= 57) || code === 43 || code === 47;
}

function stripInlineBase64DataUris(text: string): string {
  if (!text.includes(";base64,")) return text;
  SHIELD_DATA_URI_PREFIX.lastIndex = 0;
  let out = "";
  let cursor = 0;
  let changed = false;
  let match: RegExpExecArray | null;
  while ((match = SHIELD_DATA_URI_PREFIX.exec(text)) !== null) {
    const start = match.index + match[0].length;
    let end = start;
    while (end < text.length && isBase64CharCode(text.charCodeAt(end))) end++;
    if (end < text.length && text.charCodeAt(end) === 61) {
      end++;
      if (end < text.length && text.charCodeAt(end) === 61) end++;
    }
    const len = end - start;
    if (len >= SHIELD_INLINE_BASE64_MIN_CHARS) {
      out += text.slice(cursor, match.index) + `[base64 ${match[1]} omitted: ${len} chars]`;
      cursor = end;
      changed = true;
    }
    SHIELD_DATA_URI_PREFIX.lastIndex = Math.max(end, start);
  }
  return changed ? out + text.slice(cursor) : text;
}

const FALLBACK_SPILL_REASONS: ReadonlySet<string> = new Set(["low-adequacy", "max-ratio", "no-preview", "d1-input-limit", "direct-escalate"]);

/** Classifies a failed `runner.escalate` call. Decision errors are matched by shape: a host may bundle its own SDK copy. */
function escalationFailure(error: unknown, signal: AbortSignal | undefined): Pick<ShieldResult, "escalationOutcome" | "escalationError"> {
  const { name, code, status, message } = (error ?? {}) as { name?: unknown; code?: unknown; status?: unknown; message?: unknown };
  const escalationError = typeof status === "number" ? `HTTP ${status}`
    : maskSecretText(String(message || error)).split("\n", 1)[0]!;
  const escalationOutcome = signal?.aborted ? "aborted"
    : name === "TimeoutError" || code === "timeout" ? "timeout"
    : typeof status === "number" || code === "http_error" ? "http_error" : "error";
  return { escalationOutcome, escalationError };
}

/**
 * Cut giant lines; skip deliberate reads; mask secrets; extract verbatim spans plus error/tail anchors; then gate on adequacy and spill
 * only when every step passes. d1 is skipped when the anchors and tail alone already fail a gate, and for
 * `directEscalateTools`. When d1 rejects or fails on a non-read output past `escalateMinChars`, optionally escalates
 * via `runner.escalate` (always spilling full raw output to disk first), then falls back to `fallbackSpillChars` for
 * a d1 rejection or a timed-out escalation (keeping d1 `timeout`/`error` fail-open when escalation is unavailable).
 */
export async function shieldResolvedOutput(input: ShieldInput, config: OutputShieldConfig, runner?: ShieldRunner,
  canPublish?: () => boolean, precomputedThreshold?: number): Promise<ShieldResult> {
  const startedAt = performance.now();
  const timing: ShieldTiming = {};
  const result = await runShield(input, config, timing, runner, canPublish, precomputedThreshold);
  if (result.strategy === "passthrough" && !result.reason) return result;
  return { ...result, durationMs: Math.round(performance.now() - startedAt), ...timing };
}

type ShieldTiming = Pick<ShieldResult, "escalatedDurationMs" | "escalationOutcome" | "escalationError" | "giantLines" | "extractDurationMs"
  | "adequacyDurationMs" | "returnedSpans" | "reconciledSpans" | "mandatoryChars" | "preflightSkipped">;

async function runShield(input: ShieldInput, config: OutputShieldConfig, timing: ShieldTiming, runner?: ShieldRunner,
  canPublish?: () => boolean, precomputedThreshold?: number): Promise<ShieldResult> {
  const { toolName } = input;
  const { contextLines } = config;
  if (!isShieldEligible(config, toolName, input.isCodemodeNested) || input.signal?.aborted) {
    return { text: input.text, strategy: "passthrough" };
  }
  const spillPath = newSpillPath(input, config.spillDir);
  let saving: Promise<string | undefined> | undefined;
  /** Writes the untouched output to `spillPath`, once; undefined when it could not be written. */
  const save = () => saving ??= (async () => {
    const release = holdSpillDirectory(input.stateDir, input.sessionId, config.spillDir);
    return spill(input, spillPath, config.spillDir, canPublish).catch(() => undefined).finally(release);
  })();
  const total = input.text.length;
  let raw = input.text;
  if (config.maxLineChars > 0 && raw.length > config.maxLineChars && (SHELL_TOOLS.has(toolName) ||
      (isCodemode(toolName) && !onlyReadsFiles(input)))) {
    const capped = capGiantLines(raw, config.maxLineChars, spillPath, isCodemode(toolName));
    if (capped.count) {
      // Never cut a line the agent cannot re-read.
      if (!await save()) return { text: raw, strategy: "passthrough", reason: "spill-failed" };
      raw = capped.text;
      timing.giantLines = capped.count;
    }
  }
  /** `text` as the result: a plain passthrough, unless giant lines in it already point at the spill. */
  const keep = (text: string, reason?: string): ShieldResult => timing.giantLines
    ? { text, strategy: "spill", spillPath, reason: reason ?? "giant-line" }
    : { text, strategy: "passthrough", ...(reason && { reason }) };
  const threshold = precomputedThreshold ?? shieldThreshold(config, input);
  if (raw.length <= threshold) return keep(raw);
  // Strip ANSI escapes and oversized inline base64 data URIs (e.g. mirrored in structuredContent.output) before deciding
  // whether remote d1/escalation is needed. The spill file always keeps the untouched raw output.
  const plain = stripAnsi(raw);
  const sanitized = stripInlineBase64DataUris(plain);
  if (sanitized.length <= threshold) {
    return sanitized === plain
      ? keep(sanitized, "ansi-stripped")
      : keep(raw, "inline-base64");
  }
  const oversized = config.maxInlineChars > 0 && raw.length > config.maxInlineChars;
  const shouldFallbackSpill = (reason: string) =>
    oversized || (config.fallbackSpillChars > 0 && raw.length >= config.fallbackSpillChars
      && (FALLBACK_SPILL_REASONS.has(reason) || timing.escalationOutcome === "timeout"));
  const passthrough = async (reason: string, spillLocally = oversized): Promise<ShieldResult> => {
    if (!spillLocally) return keep(raw, reason);
    const headTail = boundHeadTail(raw, threshold, `\n… [${raw.length - threshold} chars omitted] …\n`);
    if (!oversized && (config.maxExtractedRatio > 0 ? headTail.length >= raw.length * config.maxExtractedRatio : headTail.length >= raw.length)) {
      return keep(raw, reason);
    }
    // Never drop output the agent cannot re-read: without a spill file, keep all of it.
    if (!await save()) return { text: raw, strategy: "passthrough", reason: "spill-failed" };
    return {
      text: `${headTail}\n\n[Full raw output saved to ${spillPath} (${total} chars)]`,
      strategy: "spill", spillPath, reason,
    };
  };
  if (!runner) return passthrough("no-runner");
  if (!oversized && isReadIntent(config, input)) return passthrough("read-intent");
  // Offsets address `text`; only its same-length mask leaves the host. An output past maxRemoteChars sends its head + tail.
  const remoteBase = sanitized;
  const source = config.maxRemoteChars > 0 && remoteBase.length > config.maxRemoteChars ? boundHeadTail(remoteBase, config.maxRemoteChars) : remoteBase;
  const text = config.unwrapCodemodeJson && toolName === "codemode" ? unwrapCodemode(source, config.unwrapFields) : source;
  const starts = lineStarts(text);
  // Too few lines for extraction can still mean a huge blob. Spill it locally without calling d1.
  if (starts.length <= 1 + 2 * contextLines) return passthrough("short-lines", config.maxInlineChars > 0);
  const masked = maskSecretText(text);
  const request = shieldRequest(input, config);
  const tryEscalate = async (reason: ShieldEscalationReason, adequacy?: number): Promise<ShieldResult | undefined> => {
    if (!runner.escalate || input.signal?.aborted) return undefined;
    // `directEscalateTools` and its own floor already admitted a direct escalation.
    if (reason !== "direct-escalate") {
      if (!config.escalateOn.includes(reason === "d1-input-limit" ? "error" : reason)) return undefined;
      if (config.escalateMinChars > 0 && raw.length <= config.escalateMinChars) return undefined;
    }
    const startedAt = performance.now();
    try {
      const escalated = await runner.escalate(masked, {
        toolName, request, reason, adequacy, ...(input.resultStatus && { resultStatus: input.resultStatus }),
      }, input.signal ?? new AbortController().signal)
        .finally(() => { timing.escalatedDurationMs = Math.round(performance.now() - startedAt); });
      const summary = escalated.text.trim();
      if (!summary || (config.maxExtractedRatio > 0 && summary.length >= raw.length * config.maxExtractedRatio)) {
        timing.escalationOutcome = "rejected";
        timing.escalationError = summary ? `summary too long (${summary.length} of ${raw.length} chars)` : "empty summary";
        return undefined;
      }
      // Write full raw output to disk only after escalation succeeds so failed escalations never leave orphan spills.
      if (!await save()) {
        timing.escalationOutcome = "error";
        timing.escalationError = "spill failed";
        return undefined;
      }
      timing.escalationOutcome = "ok";
      return {
        text: `${summary}\n\n[Full raw output saved to ${spillPath} (${total} chars) — escalated to ${escalated.model} ${reason === "direct-escalate" ? "directly" : `after d1 ${reason}`}]`,
        strategy: "escalated",
        spillPath,
        escalatedModel: escalated.model,
        reason,
        ...(adequacy !== undefined && { adequacy }),
      };
    } catch (error) {
      Object.assign(timing, escalationFailure(error, input.signal));
      return undefined;
    }
  };
  /** A rejected code-search listing needs no reader LLM, unless the agent asked a question about it. */
  const trySearchListing = async (): Promise<ShieldResult | undefined> => {
    if (raw.length < (config.searchListingMinChars ?? config.thresholdChars) || input.focus?.trim()) return;
    if (!callIntent(config, input)?.search || runsTests(config, input)) return;
    const listing = config.unwrapCodemodeJson && toolName === "codemode" ? unwrapCodemode(sanitized, config.unwrapFields) : sanitized;
    const preview = previewSearchListing(listing, threshold);
    if (!preview || (config.maxExtractedRatio > 0 && preview.length >= raw.length * config.maxExtractedRatio) || !await save()) return;
    return { text: `${preview}\n\n[Full raw output saved to ${spillPath} (${total} chars)]`, strategy: "spill", spillPath, reason: "search-listing" };
  };
  const exceedsD1 = (extractedChars: number) =>
    config.d1MaxInputChars > 0 && masked.length + extractedChars + request.length > config.d1MaxInputChars;
  /** Records a d1 call's wall time under `key`; `stopClock` closes one that a timeout abandoned. */
  let stopClock: (() => void) | undefined;
  const timed = async <T>(key: "extractDurationMs" | "adequacyDurationMs", call: () => Promise<T>): Promise<T> => {
    const startedAt = performance.now();
    const stop = stopClock = () => { timing[key] ??= Math.round(performance.now() - startedAt); };
    try { return await call(); } finally { stop(); }
  };
  let timedOut = false;
  try {
    if (runner.escalate && config.directEscalateTools.includes(toolName) && raw.length >= (config.directEscalateMinChars ?? config.escalateMinChars)) {
      return await trySearchListing() ?? await tryEscalate("direct-escalate")
        ?? await passthrough("direct-escalate", shouldFallbackSpill("direct-escalate"));
    }
    // Lines every preview keeps, whatever extraction returns.
    const mandatory: LineRange[] = [];
    // Never let extraction drop a `[process … exit N]` status header.
    if (/^\[(?:process|exit) /u.test(text)) mandatory.push([0, 0]);
    const anchor = compiledShield(config).anchorRe;
    if (anchor) for (let line = 0; line < starts.length; line++) {
      if (anchor.test(masked.slice(starts[line], starts[line + 1] ?? masked.length).replace(/(?:\r\n|\n|\r)$/u, ""))) mandatory.push([line, line]);
    }
    if (config.anchorTailLines) mandatory.push([Math.max(0, starts.length - config.anchorTailLines), starts.length - 1]);
    const mandatoryChars = timing.mandatoryChars = coveredChars(text, starts, mandatory, contextLines);
    // Any preview is at least this long: when that already fails a gate below, d1 cannot help.
    const impossible = exceedsD1(0) ? "d1-input-limit" as const
      : config.maxExtractedRatio > 0 && mandatoryChars >= source.length * config.maxExtractedRatio ? "max-ratio" as const
      : exceedsD1(mandatoryChars) ? "d1-input-limit" as const : undefined;
    if (impossible) timing.preflightSkipped = true;
    const gated = impossible ? { reason: impossible, adequacy: undefined } : await withTimeoutSignal(config.timeoutMs || runner.timeoutMs || 0, input.signal,
      () => { timedOut = true; return new DOMException("Shield timed out", "TimeoutError"); },
      async (signal): Promise<{ preview: string; adequacy: number } | { reason: ShieldEscalationReason; adequacy?: number }> => {
        const extraction = await timed("extractDurationMs", () => runner.extract(masked, { toolName, request }, signal));
        const { spans, returned } = "spans" in extraction ? extraction : { spans: extraction, returned: extraction.length };
        const located = spanLines(starts, text.length, spans);
        timing.returnedSpans = returned;
        timing.reconciledSpans = located.length;
        const ranges = [...located, ...mandatory];
        const preview = renderLines(text, starts, ranges, contextLines);
        if (!preview) return { reason: "no-preview" };
        if (config.maxExtractedRatio > 0 && preview.length >= source.length * config.maxExtractedRatio) return { reason: "max-ratio" };
        const extracted = renderLines(masked, starts, ranges, contextLines);
        if (exceedsD1(extracted.length)) return { reason: "d1-input-limit" };
        const adequacy = await timed("adequacyDurationMs", () => runner.adequacy(masked, { toolName, request, extracted }, signal));
        return adequacy >= config.minAdequacy ? { preview, adequacy } : { reason: "low-adequacy", adequacy };
      });
    if (!("preview" in gated)) {
      const replaced = await trySearchListing() ?? await tryEscalate(gated.reason, gated.adequacy)
        ?? await passthrough(gated.reason, shouldFallbackSpill(gated.reason));
      return { ...replaced, ...(gated.adequacy !== undefined && { adequacy: gated.adequacy }) };
    }
    if (!await save()) return passthrough("spill-failed");
    const { preview, adequacy } = gated;
    return {
      text: `${preview}\n\n[Full raw output saved to ${spillPath} (${total} chars) — extracted ${preview.length} chars (adequacy ${adequacy.toFixed(2)})]`,
      strategy: "d1", spillPath, adequacy,
    };
  } catch {
    stopClock?.();
    if (input.signal?.aborted) return passthrough("aborted");
    const failReason: ShieldEscalationReason = timedOut ? "timeout" : "error";
    const escalated = await tryEscalate(failReason);
    if (escalated) return escalated;
    return passthrough(failReason, shouldFallbackSpill(failReason));
  }
}
