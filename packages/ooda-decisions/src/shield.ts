import { randomUUID } from "node:crypto";
import { lstat, mkdir, open, readdir, rename, rmdir, unlink } from "node:fs/promises";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { raceAbort, withTimeoutSignal } from "@unblocklabs/ooda-sdk";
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
  strategy: "passthrough" | "deterministic" | "d1";
  spillPath?: string;
}

export interface ShieldScoring {
  scoreChunk(text: string, context: { focus: string; signal: AbortSignal }): Promise<number>;
  /** A deadline for the entire scoring stage (0 = no additional deadline). */
  scoreTimeoutMs?: number;
}

const count = z.number().int().nonnegative();
const ratio = z.number().min(0).max(1);
const defaultTargetChars = 6_000;
const defaultBoxDrawingLineRatio = 0.3;
const defaultStructuredLineRatio = 0.5;
export const relevanceCriteria = ["Unrelated", "Tangential", "Useful evidence", "Direct answer or decisive evidence"] as const;
const maxRelevanceScore = relevanceCriteria.length - 1;
const shieldOptions = z.object({
  enabled: z.boolean().default(true),
  remoteScoring: z.boolean().default(false),
  thresholdChars: count.default(12_000),
  targetChars: count.default(defaultTargetChars),
  maxPassthroughChars: count.default(200_000),
  boxDrawingLineRatio: ratio.default(defaultBoxDrawingLineRatio),
  structuredLineRatio: ratio.default(defaultStructuredLineRatio),
  envelopeKeys: z.array(z.string().min(1)).default(["output", "text"]),
  spillDir: z.string().min(1).optional(),
  spillRetentionSec: count.default(86_400),
  bypassInsideCodemode: z.boolean().default(true),
  bypassTools: z.array(z.string()).default(["read", "edit", "write", "decide", "extract", "memory_search", "memory_get", "cron"]),
  eligibleTools: z.array(z.string()).default(["process", "web_fetch", "browser_snapshot", "browser"]),
  minD1Score: z.number().min(0).max(maxRelevanceScore).default(0.25),
  maxChunks: count.default(16),
  maxSelectedChunks: count.default(8),
  deterministicFirst: z.boolean().default(true),
  maxConcurrency: count.default(6),
});
export type OutputShieldConfig = z.infer<typeof shieldOptions>;

export function resolveOutputShieldConfig(config: unknown = {}): OutputShieldConfig {
  return shieldOptions.parse(config);
}

/** Conservative format guard: false positives cost context; false negatives can break exact layouts. */
export function isDenseStructuredOrArt(text: string, {
  boxDrawingLineRatio = defaultBoxDrawingLineRatio, structuredLineRatio = defaultStructuredLineRatio,
}: Partial<Pick<OutputShieldConfig, "boxDrawingLineRatio" | "structuredLineRatio">> = {}): boolean {
  const trimmed = text.trim();
  if (/^(?:```|~~~|#!)/u.test(trimmed)) return true;
  if (/^(?:\{|\[)/u.test(trimmed) && /[}\]]$/u.test(trimmed)) {
    try { JSON.parse(trimmed); return true; } catch { /* Not a complete JSON document. */ }
  }
  const lines = trimmed.split(/\r\n|\r|\n/u).filter(line => line.trim());
  if (!lines.length) return false;
  const boxDrawing = /[\u2500-\u259F]/u;
  const boxDensity = lines.length === 1
    ? lines[0]!.replace(/[^\u2500-\u259F]/gu, "").length / lines[0]!.length
    : lines.filter(line => boxDrawing.test(line)).length / lines.length;
  if (boxDrawingLineRatio > 0 && boxDensity >= boxDrawingLineRatio) return true;
  const jsonLine = /^\s*(?:\{\s*"[^"\r\n]+"\s*:|\[\s*(?:\{|"))/u;
  const codeLine = /^\s*(?:(?:(?:export|async|public|private|static)\s+)*(?:import|const|let|var|def|class|function|interface|struct|fn|package|return|func|type)\s+\S|[{}[\]]\s*[,;]?$|\/\/)|[;{}]\s*$/u;
  const artLine = /^\s*(?:(?:[+|/\\_=*#-]\s*){3,}|\+[-=]{2,}\+.*|\|.+\|)\s*$/u;
  if (structuredLineRatio > 0 &&
      [jsonLine, codeLine, artLine].some(pattern => lines.filter(line => pattern.test(line)).length / lines.length >= structuredLineRatio)) return true;
  if (lines.length < 2) return false;
  // Count separators outside quoted cells. Checking a consistent column count avoids treating prose commas as a table.
  return [",", "\t", ";", "|"].some(separator => {
    const columns = (line: string) => line.replace(/"(?:[^"]|"")*"/gu, '""').split(separator).length;
    const width = columns(lines[0]!);
    return width > 1 && lines.every(line => columns(line) === width);
  });
}

interface Range { start: number; end: number }

function lineStarts(text: string): number[] {
  const starts = [0];
  for (const newline of text.matchAll(/\r\n|\n|\r/gu)) starts.push(newline.index + newline[0].length);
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

function safeBreak(text: string, offset: number): number {
  const code = text.charCodeAt(offset);
  // Don't split a surrogate pair or a CRLF sequence.
  return (code >= 0xdc00 && code <= 0xdfff) ||
    (text[offset] === "\n" && text[offset - 1] === "\r") ? offset - 1 : offset;
}

function headAndTail(text: string, starts: number[], target: number): Range[] {
  const length = text.length;
  // Short orientation anchors reserve most of the preview budget for evidence.
  const allowance = target === 0 ? length : Math.floor(target / 6);
  if (allowance === 0) return [];
  const head = starts[3] ?? length;
  const tailLine = Math.max(0, lineAt(starts, length - 1) - 2);
  const tail = starts[tailLine]!;
  const headLine = starts[lineAt(starts, allowance)]!;
  const tailLimit = length - allowance;
  const tailIndex = lineAt(starts, tailLimit);
  const tailBoundary = starts[tailIndex] === tailLimit ? tailLimit : starts[tailIndex + 1];
  return [
    { start: 0, end: head <= allowance ? head : headLine || safeBreak(text, allowance) },
    { start: tail >= tailLimit ? tail : tailBoundary ?? safeBreak(text, tailLimit), end: length },
  ];
}

function render(text: string, starts: number[], ranges: Range[]): string {
  const merged: Range[] = [];
  for (const range of ranges.filter(({ start, end }) => start < end).sort((a, b) => a.start - b.start)) {
    const last = merged.at(-1);
    if (last && last.end >= range.start) last.end = Math.max(last.end, range.end);
    else merged.push({ ...range });
  }
  return merged.map(({ start, end }) => {
    const first = lineAt(starts, start) + 1;
    const last = lineAt(starts, end - 1) + 1;
    const partial = start !== starts[first - 1] || end !== (starts[last] ?? text.length);
    const label = first === last ? `line ${first}` : `lines ${first}-${last}`;
    return `[${label}${partial ? ", excerpt" : ""}]\n${text.slice(start, end)}`;
  }).join("\n…\n");
}

const failureSignal = /(?:\b(?:assertion(?:error| failed)?|traceback|fatal|failed|failing|failure|fail|error|exception)\b|\b\w+(?:Error|Exception)\b|\bnot ok\s+\d+)/iu;
const cleanLine = (line: string) => line.replace(/\x1b\[[0-?]*[ -/]*[@-~]/gu, "");

function failureRanges(text: string, starts: number[]): Range[] {
  const line = (i: number) => cleanLine(text.slice(starts[i], starts[i + 1] ?? text.length));
  const ranges: Range[] = [];
  for (let i = 0; i < starts.length; i++) {
    const candidate = line(i).replace(/\b(?:0|no)\s+(?:fail(?:ed|ures?)|errors?|exceptions?)\b/giu, "");
    if (!failureSignal.test(candidate)) continue;
    // Include the failure header and the start of indented traces, even when separated by a blank line.
    let end = i + 1;
    if (end < starts.length && !line(end).trim()) end++;
    while (end < starts.length && /^(?:[\t ]+\S|Caused by:)/u.test(line(end))) end++;
    ranges.push({ start: starts[Math.max(0, i - 1)]!, end: starts[end + 1] ?? text.length });
    i = end - 1;
  }
  return ranges;
}

function splitChunks(text: string, starts: number[], preferred: number, maxWidth: number, maxChunks: number): Range[] {
  const chunks: Range[] = [];
  for (let start = 0; start < text.length;) {
    const remaining = maxChunks === 0 ? Infinity : maxChunks - chunks.length;
    const width = Math.max(preferred, Math.ceil((text.length - start) / remaining));
    const boundary = Math.min(text.length, start + width);
    const line = lineAt(starts, boundary);
    const lineStart = starts[line]!;
    // Prefer a nearby heading/paragraph before the target, otherwise a nearby line boundary.
    const near = start + Math.floor(width / 2);
    let structural = lineStart;
    for (let i = line; i > 0 && starts[i]! > near; i--) {
      const raw = text.slice(starts[i], starts[i + 1] ?? text.length);
      const previous = text.slice(starts[i - 1], starts[i]);
      if (/^\s*$/u.test(previous) || /^#{1,6}\s|^<h[1-6]\b/iu.test(raw)) { structural = starts[i]!; break; }
    }
    let end = boundary === text.length ? boundary : structural > near ? structural : safeBreak(text, boundary);
    if (end <= start) end = start + 2; // a surrogate pair or CRLF when the nominal width is one
    // Keep samples distributed across the output even when entire partitions cannot fit.
    const core = end - start > maxWidth ? safeBreak(text, start + Math.floor((end - start - maxWidth) / 2)) : start;
    chunks.push({ start: core, end: safeBreak(text, Math.min(end, core + maxWidth)) });
    start = end;
  }
  return chunks;
}

async function scoreChunks(text: string, chunks: Range[], focus: string, concurrency: number,
  scoring: ShieldScoring, parent?: AbortSignal): Promise<number[]> {
  return withTimeoutSignal(scoring.scoreTimeoutMs ?? 0, parent, () => new DOMException("Shield scoring timed out", "TimeoutError"), async (timeoutSignal) => {
    const workersAbort = new AbortController();
    const signal = AbortSignal.any([timeoutSignal, workersAbort.signal]);
    signal.throwIfAborted();
    let next = 0;
    const scores: number[] = [];
    const workers = concurrency === 0 ? chunks.length : Math.min(concurrency, chunks.length);
    try {
      const work = Promise.all(Array.from({ length: workers }, async () => {
        while (next < chunks.length) {
          signal.throwIfAborted();
          const i = next++;
          const chunk = chunks[i]!;
          const score = await scoring.scoreChunk(text.slice(chunk.start, chunk.end), { focus, signal });
          if (!Number.isFinite(score) || score < 0 || score > maxRelevanceScore) throw new Error("Invalid shield relevance score");
          scores[i] = score;
        }
      }));
      await raceAbort(work, signal, () => signal.reason);
      return scores;
    } finally {
      workersAbort.abort();
    }
  });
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

/** No registry/global state. Bypasses do no IO; previews are verbatim and require a successful spill. */
export async function shieldToolOutput(input: ShieldInput, overrides?: Partial<OutputShieldConfig>, scoring?: ShieldScoring): Promise<ShieldResult> {
  return shieldResolvedOutput(input, resolveOutputShieldConfig(overrides), scoring);
}

export function isShieldEligible(config: OutputShieldConfig, toolName: string, isCodemodeNested?: boolean): boolean {
  return config.enabled && config.thresholdChars !== 0 &&
    !(isCodemodeNested && config.bypassInsideCodemode) && !config.bypassTools.includes(toolName) &&
    (config.eligibleTools.includes("*") || config.eligibleTools.includes(toolName));
}

/** Internal configured path: the plugin resolves policy once, at setup. */
export async function shieldResolvedOutput(input: ShieldInput, config: OutputShieldConfig, scoring?: ShieldScoring,
  canPublish?: () => boolean): Promise<ShieldResult> {
  const { text, toolName, isCodemodeNested } = input;
  const passthrough = { text, strategy: "passthrough" } as const;
  const overCeiling = config.maxPassthroughChars > 0 && text.length > config.maxPassthroughChars;
  if (!isShieldEligible(config, toolName, isCodemodeNested) || (!overCeiling && text.length <= config.thresholdChars) ||
      /[\uD800-\uDFFF]/u.test(text)) return passthrough;
  const structured = isDenseStructuredOrArt(text, config);
  if (structured && !overCeiling) return passthrough;

  const release = holdSpillDirectory(input.stateDir, input.sessionId, config.spillDir);
  try {
    const spillPath = await spill(input, config.spillDir, canPublish).catch(() => undefined);
    return spillPath ? await previewSpill(input, config, spillPath, structured, scoring) : passthrough;
  } finally {
    release();
  }
}

function fitRanges(
  text: string, starts: number[], anchors: Range[], headTail: string, candidates: Range[], targetChars: number, maxAdded = 0,
): { preview: string; added: number } {
  if (targetChars === 0) {
    const picked = maxAdded > 0 ? candidates.slice(0, maxAdded) : candidates;
    return { preview: picked.length ? render(text, starts, [...anchors, ...picked]) : headTail, added: picked.length };
  }
  const chosen = [...anchors];
  let preview = headTail;
  let added = 0;
  for (const range of candidates) {
    if (maxAdded > 0 && added >= maxAdded) break;
    const next = render(text, starts, [...chosen, range]);
    if (next.length > targetChars) continue;
    chosen.push(range);
    preview = next;
    added++;
  }
  return { preview, added };
}

async function previewSpill(input: ShieldInput, config: OutputShieldConfig, spillPath: string,
  structured: boolean, scoring?: ShieldScoring): Promise<ShieldResult> {
  const { text, toolName } = input;
  const pointer = `[Full raw output saved to ${spillPath} (${text.length} chars) — inspect via file/shell or codemode if available]`;
  const finish = (preview: string, strategy: ShieldResult["strategy"]): ShieldResult =>
    ({ text: preview ? `${preview}\n\n${pointer}` : pointer, strategy, spillPath });
  const starts = lineStarts(text);
  let anchors = headAndTail(text, starts, config.targetChars);
  let headTail = render(text, starts, anchors);
  if (config.targetChars > 0 && headTail.length > config.targetChars) { anchors = []; headTail = ""; }
  if (structured) return finish(headTail, "deterministic");

  let deterministic = headTail;
  if (toolName === "process") {
    const fitted = fitRanges(text, starts, anchors, headTail, failureRanges(text, starts), config.targetChars);
    deterministic = fitted.preview;
    if (config.deterministicFirst && fitted.added) return finish(deterministic, "deterministic");
  }

  const fallback = () => finish(deterministic, "deterministic");
  if (!config.remoteScoring || !scoring || input.signal?.aborted) return fallback();
  // Reserve space for the separator and the longest possible line label.
  const labelWidth = "\n…\n[lines -, excerpt]\n".length + 2 * String(starts.length).length;
  const maxWidth = config.targetChars === 0 ? Infinity : config.targetChars - headTail.length - labelWidth;
  if (maxWidth <= 0) return fallback();
  try {
    const preferred = Math.max(1, Math.min(maxWidth, Math.floor((config.targetChars || defaultTargetChars) / 2)));
    const chunks = splitChunks(text, starts, preferred, maxWidth, config.maxChunks)
      .filter(range => range.start < range.end &&
        !anchors.some(anchor => range.start >= anchor.start && range.end <= anchor.end));
    if (!chunks.length) return fallback();
    const focus = input.focus?.trim() || input.hint?.trim() || `Find the important information in the ${toolName} output.`;
    const scores = await scoreChunks(text, chunks, focus, config.maxConcurrency, scoring, input.signal);
    const ranked = chunks.map((range, i) => ({ range, score: scores[i]! }))
      .filter(({ score }) => score >= config.minD1Score)
      .sort((a, b) => b.score - a.score)
      .map(({ range }) => range);
    const fitted = fitRanges(text, starts, anchors, headTail, ranked, config.targetChars, config.maxSelectedChunks);
    if (fitted.added) return finish(fitted.preview, "d1");
  } catch {
    // Ranking is advisory. The persisted raw output and deterministic anchors are already available.
  }
  return fallback();
}
