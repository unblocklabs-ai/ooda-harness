import { randomUUID } from "node:crypto";
import { lstat, mkdir, open, readdir, rename, rmdir, unlink } from "node:fs/promises";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { maskSecretText, withTimeoutSignal } from "@unblocklabs/ooda-sdk";
import { z } from "zod";
import { boundHeadTail, lineStarts, renderLines, spanLines } from "./text.js";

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
  signal?: AbortSignal;
}

export interface ShieldResult {
  text: string;
  /** `spill`: a short-line or oversized output cut to a head + tail excerpt of its spill file. */
  strategy: "passthrough" | "d1" | "spill";
  spillPath?: string;
  adequacy?: number;
  /** Why an eligible output was not extracted (e.g. `timeout`, `low-adequacy`, `spill-failed`). */
  reason?: string;
}

export interface ShieldRequest {
  toolName: string;
  /** The call (or focus) the output answers. Already secret-masked. */
  request: string;
}

/**
 * The two remote calls. Any rejection fails open to the raw output. Every text a runner receives is already
 * secret-masked with same-length `*`, so offsets into it address the local output exactly.
 */
export interface ShieldRunner {
  /** Call 1 (`/v1/extractions`): verbatim `[start, end)` offsets into `text`. */
  extract(text: string, context: ShieldRequest, signal: AbortSignal): Promise<readonly (readonly [number, number])[]>;
  /** Call 2 (`/v1/decisions` noul): probability that `extracted` suffices for `request`. */
  adequacy(text: string, context: ShieldRequest & { extracted: string }, signal: AbortSignal): Promise<number>;
  /** Deadline used when `timeoutMs` is 0 (0 = unlimited). */
  timeoutMs?: number;
}

/** Deliberate file/source/data reads; a preview would drop what the agent asked to see. */
export const DEFAULT_READ_INTENT_PATTERN = String.raw`(^|[;&|(\x60{\s'])(cat\s+(?!>|<<)|sed\s+-n\s|head\s+-n?\s*\d+\s+(?!\S*\.log\b)|nl\s+-ba\b|jq\s+-[cr]*\s*'\.'|jq\s+-c\b|python3?\s+-m\s+json\.tool\b)|tools\.(read_file|web_fetch|sessions_history)\b|\bgit\s+(show\b|diff\b(?!\s+--check))`;
/** A test/build/lint runner at command position. A pipe needs trailing whitespace, so `grep -E "a|pytest"` is not a run. */
export const DEFAULT_RUNNER_PATTERN = String.raw`(^|[;&\x60(]\s*|\|\s+)(\w+=\S*\s+)*(\S*\/)?(pytest|python3?\s+-m\s+pytest|make|npm\s+(run|test)|pnpm|yarn|cargo|go\s+test|tsc|jest|vitest|ruff|mypy|verilator|gradle|mvn)\b`;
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
  logIntentThresholdChars: count.default(6_000),
  /**
   * Only the head + tail (this many chars) of a larger output is sent off-host, so it fits d1's context window.
   * The default fits d1's 64K-token window. `0` = unlimited. Formerly `maxChars`.
   */
  maxRemoteChars: count.default(180_000),
  /**
   * An output past this many chars that d1 does not shield is spilled to disk and replaced by a bounded head + tail
   * excerpt plus the spill path; if the spill fails, the raw output is kept. `0` = unlimited.
   */
  maxInlineChars: count.default(180_000),
  /** Bound on the turn-level task goal quoted in auto-intent shield requests (`0` = unlimited). */
  maxGoalChars: count.default(400),
  /** Bound on the call text quoted in both requests (`0` = unlimited). */
  maxQueryChars: count.default(0),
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

/** A test/build runner, a `process` log poll (direct or via Codemode `tools.process`), or a `process` call with no command. */
export function hasLogIntent(config: OutputShieldConfig, input: Pick<ShieldInput, "toolName" | "hint" | "params">): boolean {
  const call = input.hint ?? "";
  if (regex(config.runnerPattern, "mu")?.test(call)) return true;
  const { action, command } = input.params ?? {};
  if (input.toolName === "process" && input.params) {
    return config.processLogActions.includes(String(action)) || typeof command !== "string" || !command.trim();
  }
  const actions = config.processLogActions.map(escapeRegex).join("|");
  return Boolean(actions) && new RegExp(String.raw`\bprocess\s*\(\s*\{[^}]*\baction\s*:\s*["'\x60](?:${actions})["'\x60]`, "u").test(call);
}

/** Size above which an eligible output is shielded for this call. */
export function shieldThreshold(config: OutputShieldConfig, input: Pick<ShieldInput, "toolName" | "hint" | "params">): number {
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

/** A deliberate read without an explicit focus, unless the same call also runs a test/build runner. */
function isReadIntent(config: OutputShieldConfig, input: ShieldInput): boolean {
  const call = input.hint ?? "";
  return config.skipReadIntents && !input.focus?.trim() && Boolean(regex(config.readIntentPattern)?.test(call)) &&
    !regex(config.runnerPattern, "mu")?.test(call);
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

async function spill(input: ShieldInput, override?: string, canPublish?: () => boolean): Promise<string | undefined> {
  const root = spillRoot(input.stateDir, override);
  const key = sessionKey(input.sessionId);
  if (canPublish && ((await lstat(join(root, terminalDir, key)).catch(ignoreMissing)) || !canPublish())) return;
  const dir = join(root, key);
  await mkdir(dir, { recursive: true, mode: 0o700 });
  const name = input.toolName.replace(/[^\p{L}\p{N}_.-]/gu, "_");
  const path = join(dir, `${name}-${Date.now()}-${randomUUID()}.txt`);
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

async function cleanSessionDirectory(dir: string, expiresBefore: number, isActive: () => boolean = () => false): Promise<void> {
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
  if ((removed || expiresBefore === Infinity) && !isActive()) await rmdir(dir).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== "ENOTEMPTY" && error.code !== "EEXIST") ignoreMissing(error);
  });
}

export function removeSessionSpills(stateDir: string, sessionId: string, override?: string): Promise<void> {
  return cleanSessionDirectory(join(spillRoot(stateDir, override), sessionKey(sessionId)), Infinity);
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
  return config.enabled && config.thresholdChars !== 0 &&
    !(isCodemodeNested && config.bypassInsideCodemode) && !config.bypassTools.includes(toolName) &&
    (config.eligibleTools.includes("*") || config.eligibleTools.includes(toolName));
}

/** Standalone entry point. Bypasses do no IO. */
export async function shieldToolOutput(input: ShieldInput, overrides?: Partial<OutputShieldConfig>, runner?: ShieldRunner): Promise<ShieldResult> {
  return shieldResolvedOutput(input, resolveOutputShieldConfig(overrides), runner);
}

/**
 * Skip deliberate reads; mask secrets; extract verbatim spans plus error/tail anchors; then gate on adequacy and spill
 * only when every step passes. Never throws: any failure, low adequacy, or an insufficiently smaller preview returns
 * the raw output unchanged, except for oversized outputs or too few lines to extract. Those spill locally when
 * inline limits are enabled, falling back to the raw output if the spill fails.
 */
export async function shieldResolvedOutput(input: ShieldInput, config: OutputShieldConfig, runner?: ShieldRunner,
  canPublish?: () => boolean): Promise<ShieldResult> {
  const { toolName } = input;
  const { contextLines } = config;
  const raw = input.text;
  const threshold = shieldThreshold(config, input);
  if (!isShieldEligible(config, toolName, input.isCodemodeNested) || input.signal?.aborted || raw.length <= threshold) {
    return { text: raw, strategy: "passthrough" };
  }
  const oversized = config.maxInlineChars > 0 && raw.length > config.maxInlineChars;
  const passthrough = async (reason: string, spillLocally = oversized): Promise<ShieldResult> => {
    if (!spillLocally) return { text: raw, strategy: "passthrough", reason };
    const headTail = boundHeadTail(raw, threshold, `\n… [${raw.length - threshold} chars omitted] …\n`);
    if (!oversized && (config.maxExtractedRatio > 0 ? headTail.length >= raw.length * config.maxExtractedRatio : headTail.length >= raw.length)) {
      return { text: raw, strategy: "passthrough", reason };
    }
    const release = holdSpillDirectory(input.stateDir, input.sessionId, config.spillDir);
    const spillPath = await spill(input, config.spillDir, canPublish).catch(() => undefined).finally(release);
    // Never drop output the agent cannot re-read: without a spill file, keep all of it.
    if (!spillPath) return { text: raw, strategy: "passthrough", reason: "spill-failed" };
    return {
      text: `${headTail}\n\n[Full raw output saved to ${spillPath} (${raw.length} chars)]`,
      strategy: "spill", spillPath, reason,
    };
  };
  if (!runner) return passthrough("no-runner");
  if (!oversized && isReadIntent(config, input)) return passthrough("read-intent");
  // Offsets address `text`; only its same-length mask leaves the host. An output past maxRemoteChars sends its head + tail.
  const source = config.maxRemoteChars > 0 && raw.length > config.maxRemoteChars ? boundHeadTail(raw, config.maxRemoteChars) : raw;
  const text = config.unwrapCodemodeJson && toolName === "codemode" ? unwrapCodemode(source, config.unwrapFields) : source;
  const starts = lineStarts(text);
  // Too few lines for extraction can still mean a huge blob. Spill it locally without calling d1.
  if (starts.length <= 1 + 2 * contextLines) return passthrough("short-lines", config.maxInlineChars > 0);
  let timedOut = false;
  try {
    const masked = maskSecretText(text);
    const request = shieldRequest(input, config);
    const gated = await withTimeoutSignal(config.timeoutMs || runner.timeoutMs || 0, input.signal,
      () => { timedOut = true; return new DOMException("Shield timed out", "TimeoutError"); },
      async (signal): Promise<{ preview: string; adequacy: number } | { reason: string; adequacy?: number }> => {
        const ranges = spanLines(starts, text.length, await runner.extract(masked, { toolName, request }, signal));
        const anchor = regex(config.anchorPattern, "iu");
        if (anchor) for (let line = 0; line < starts.length; line++) {
          if (anchor.test(masked.slice(starts[line], starts[line + 1] ?? masked.length).replace(/(?:\r\n|\n|\r)$/u, ""))) ranges.push([line, line]);
        }
        if (config.anchorTailLines) ranges.push([Math.max(0, starts.length - config.anchorTailLines), starts.length - 1]);
        const preview = renderLines(text, starts, ranges, contextLines);
        if (!preview) return { reason: "no-preview" };
        if (config.maxExtractedRatio > 0 && preview.length >= source.length * config.maxExtractedRatio) return { reason: "max-ratio" };
        const extracted = renderLines(masked, starts, ranges, contextLines);
        const adequacy = await runner.adequacy(masked, { toolName, request, extracted }, signal);
        return adequacy >= config.minAdequacy ? { preview, adequacy } : { reason: "low-adequacy", adequacy };
      });
    if (!("preview" in gated)) return { ...await passthrough(gated.reason), ...(gated.adequacy !== undefined && { adequacy: gated.adequacy }) };
    const release = holdSpillDirectory(input.stateDir, input.sessionId, config.spillDir);
    const spillPath = await spill(input, config.spillDir, canPublish).catch(() => undefined).finally(release);
    if (!spillPath) return passthrough("spill-failed");
    const { preview, adequacy } = gated;
    return {
      text: `${preview}\n\n[Full raw output saved to ${spillPath} (${raw.length} chars) — extracted ${preview.length} chars (adequacy ${adequacy.toFixed(2)})]`,
      strategy: "d1", spillPath, adequacy,
    };
  } catch {
    return passthrough(timedOut ? "timeout" : input.signal?.aborted ? "aborted" : "error");
  }
}
