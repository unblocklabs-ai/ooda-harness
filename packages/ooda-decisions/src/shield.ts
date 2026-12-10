import { randomUUID } from "node:crypto";
import { lstat, mkdir, open, readdir, rename, rmdir, unlink } from "node:fs/promises";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { withTimeoutSignal } from "@unblocklabs/ooda-sdk";
import { z } from "zod";

export interface ShieldInput {
  text: string;
  toolName: string;
  stateDir: string;
  sessionId: string;
  isCodemodeNested?: boolean;
  focus?: string;
  /** E.g. a user prompt or the tool's query, used when focus is omitted. */
  hint?: string;
  signal?: AbortSignal;
}

export interface ShieldResult {
  text: string;
  strategy: "passthrough" | "d1";
  spillPath?: string;
  adequacy?: number;
}

/** The two remote calls. Any rejection fails open to the raw output. */
export interface ShieldRunner {
  /** Call 1 (`/v1/extractions`): verbatim `[start, end)` offsets into `text`. */
  extract(text: string, query: string, signal: AbortSignal): Promise<readonly (readonly [number, number])[]>;
  /** Call 2 (`/v1/decisions` noul): probability that `extracted` suffices for `query`. */
  adequacy(text: string, context: { toolName: string; request: string; extracted: string }, signal: AbortSignal): Promise<number>;
  /** Deadline used when `timeoutMs` is 0 (0 = unlimited). */
  timeoutMs?: number;
}

const count = z.number().int().nonnegative();
const ratio = z.number().min(0).max(1);
const modelName = z.string().trim().min(1).optional();
// Default (strip) mode: legacy heuristic keys in existing configs are ignored, not rejected.
const shieldOptions = z.object({
  enabled: z.boolean().default(true),
  thresholdChars: count.default(12_000),
  maxChars: count.default(0),
  minAdequacy: ratio.default(0.7),
  contextLines: count.default(3),
  maxExtractedRatio: ratio.default(0.85),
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
  return shieldOptions.parse(config);
}

function lineStarts(text: string): number[] {
  const starts = [0];
  for (const newline of text.matchAll(/\r\n|\n|\r/gu)) {
    const next = newline.index + newline[0].length;
    if (next < text.length) starts.push(next); // a trailing newline ends the last line, not a new empty one
  }
  return starts;
}

/** Zero-based index of the line containing offset. */
function lineAt(starts: number[], offset: number): number {
  let lo = 0;
  let hi = starts.length;
  while (lo + 1 < hi) {
    const mid = (lo + hi) >>> 1;
    if (starts[mid]! <= offset) lo = mid;
    else hi = mid;
  }
  return lo;
}

/** Expands valid spans to whole lines ± context, merges overlaps, and renders verbatim slices of `text`. */
function renderSpans(text: string, spans: readonly (readonly [number, number])[], contextLines: number): string {
  const starts = lineStarts(text);
  const ranges = spans
    .filter(([start, end]) => Number.isInteger(start) && Number.isInteger(end) && start >= 0 && start < end && end <= text.length)
    .map(([start, end]) => [Math.max(0, lineAt(starts, start) - contextLines),
      Math.min(starts.length - 1, lineAt(starts, end - 1) + contextLines)] as [number, number])
    .sort((a, b) => a[0] - b[0]);
  const merged: [number, number][] = [];
  for (const [first, last] of ranges) {
    const previous = merged.at(-1);
    if (previous && previous[1] + 1 >= first) previous[1] = Math.max(previous[1], last);
    else merged.push([first, last]);
  }
  return merged.map(([first, last]) =>
    `[lines ${first + 1}-${last + 1}]\n${text.slice(starts[first], starts[last + 1] ?? text.length).replace(/(?:\r\n|\n|\r)$/u, "")}`,
  ).join("\n…\n");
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
 * Extract verbatim spans, then gate on adequacy; spill only when both pass. Never throws: any failure, low adequacy,
 * or an insufficiently smaller preview returns the raw output unchanged.
 */
export async function shieldResolvedOutput(input: ShieldInput, config: OutputShieldConfig, runner?: ShieldRunner,
  canPublish?: () => boolean): Promise<ShieldResult> {
  const { text, toolName } = input;
  const passthrough: ShieldResult = { text, strategy: "passthrough" };
  if (!isShieldEligible(config, toolName, input.isCodemodeNested) || text.length <= config.thresholdChars ||
      (config.maxChars > 0 && text.length > config.maxChars) ||
      lineStarts(text).length <= 1 + 2 * config.contextLines ||
      !runner || input.signal?.aborted) return passthrough;
  try {
    const request = input.focus?.trim() || input.hint?.trim() ||
      `the key results, errors, identifiers, and decisive evidence from the ${toolName} output`;
    const gated = await withTimeoutSignal(config.timeoutMs || runner.timeoutMs || 0, input.signal,
      () => new DOMException("Shield timed out", "TimeoutError"), async (signal) => {
        const preview = renderSpans(text, await runner.extract(text, request, signal), config.contextLines);
        if (!preview || (config.maxExtractedRatio > 0 && preview.length >= text.length * config.maxExtractedRatio)) return;
        const adequacy = await runner.adequacy(text, { toolName, request, extracted: preview }, signal);
        return adequacy >= config.minAdequacy ? { preview, adequacy } : undefined;
      });
    if (!gated) return passthrough;
    const release = holdSpillDirectory(input.stateDir, input.sessionId, config.spillDir);
    const spillPath = await spill(input, config.spillDir, canPublish).finally(release);
    if (!spillPath) return passthrough;
    const { preview, adequacy } = gated;
    return {
      text: `${preview}\n\n[Full raw output saved to ${spillPath} (${text.length} chars) — extracted ${preview.length} chars (adequacy ${adequacy.toFixed(2)})]`,
      strategy: "d1", spillPath, adequacy,
    };
  } catch {
    return passthrough;
  }
}
