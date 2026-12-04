import { randomUUID } from "node:crypto";
import { mkdir, open, unlink } from "node:fs/promises";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { z } from "zod";

export interface OutputShieldConfig {
  enabled: boolean;
  thresholdChars: number;
  targetChars: number;
  spillDir?: string;
  bypassInsideCodemode: boolean;
  bypassTools: string[];
  eligibleTools: string[];
  minD1Score: number;
  maxChunks: number;
  maxSelectedChunks: number;
  deterministicFirst: boolean;
  maxConcurrency?: number;
}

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
const shieldOptions = z.object({
  enabled: z.boolean().default(true),
  thresholdChars: count.default(12_000),
  targetChars: count.default(6_000),
  spillDir: z.string().min(1).optional(),
  bypassInsideCodemode: z.boolean().default(true),
  bypassTools: z.array(z.string()).default(["read", "edit", "write", "decide", "extract", "memory_search", "memory_get", "cron"]),
  eligibleTools: z.array(z.string()).default(["process", "web_fetch", "browser_snapshot", "browser"]),
  minD1Score: z.number().min(0).max(3).default(0.25),
  maxChunks: count.default(16),
  maxSelectedChunks: count.default(8),
  deterministicFirst: z.boolean().default(true),
  maxConcurrency: count.default(6),
});

export function resolveOutputShieldConfig(config: unknown = {}): OutputShieldConfig {
  return shieldOptions.parse(config);
}

/** Conservative format guard: false positives cost context; false negatives can break exact layouts. */
export function isDenseStructuredOrArt(text: string): boolean {
  if (/[\u2500-\u259F]/u.test(text)) return true;
  const trimmed = text.trim();
  if (/^(?:```|~~~|#!)/u.test(trimmed)) return true;
  if (/^(?:\{|\[)/u.test(trimmed) && /[}\]]$/u.test(trimmed)) {
    try { JSON.parse(trimmed); return true; } catch { /* Not a complete JSON document. */ }
  }
  const lines = trimmed.split(/\r\n|\r|\n/u).filter(line => line.trim());
  if (!lines.length) return false;
  const jsonLine = /^\s*(?:\{\s*"[^"\r\n]+"\s*:|\[\s*(?:\{|"))/u;
  const codeLine = /^\s*(?:(?:(?:export|async|public|private|static)\s+)*(?:import|const|let|var|def|class|function|interface|struct|fn|package|return|func|type)\s+\S|[{}[\]]\s*[,;]?$|\/\/)|[;{}]\s*$/u;
  const artLine = /^\s*(?:(?:[+|/\\_=*#-]\s*){3,}|\+[-=]{2,}\+.*|\|.+\|)\s*$/u;
  if ([jsonLine, codeLine, artLine].some(pattern => lines.filter(line => pattern.test(line)).length / lines.length >= 0.5)) return true;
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

function splitChunks(text: string, starts: number[], target: number, maxChunks: number): Range[] {
  const chunks: Range[] = [];
  const preferred = Math.max(1, Math.floor((target || 6_000) / 2));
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
    chunks.push({ start, end });
    start = end;
  }
  return chunks;
}

async function scoreChunks(text: string, chunks: Range[], focus: string, concurrency: number,
  scoring: ShieldScoring, parent?: AbortSignal): Promise<number[]> {
  const controller = new AbortController();
  const signals = [controller.signal];
  if (parent) signals.push(parent);
  if (scoring.scoreTimeoutMs) signals.push(AbortSignal.timeout(scoring.scoreTimeoutMs));
  const signal = AbortSignal.any(signals);
  signal.throwIfAborted();
  let next = 0;
  const scores: number[] = [];
  const workers = concurrency === 0 ? chunks.length : Math.min(concurrency, chunks.length);
  let onAbort: () => void = () => {};
  try {
    const aborted = new Promise<never>((_, reject) => {
      onAbort = () => reject(signal.reason);
      signal.addEventListener("abort", onAbort, { once: true });
    });
    const work = Promise.all(Array.from({ length: workers }, async () => {
      while (next < chunks.length) {
        signal.throwIfAborted();
        const i = next++;
        const chunk = chunks[i]!;
        const score = await scoring.scoreChunk(text.slice(chunk.start, chunk.end), { focus, signal });
        if (!Number.isFinite(score) || score < 0 || score > 3) throw new Error("Invalid shield relevance score");
        scores[i] = score;
      }
    }));
    await Promise.race([work, aborted]);
    return scores;
  } finally {
    signal.removeEventListener("abort", onAbort);
    controller.abort();
  }
}

function spillDirectory(input: ShieldInput, override?: string): string {
  if (override?.startsWith("~/")) return join(homedir(), override.slice(2));
  if (override) return resolve(input.stateDir, override);
  const session = encodeURIComponent(input.sessionId);
  const safeSession = !session || session === "." || session === ".." ? `session-${session}` : session;
  return resolve(input.stateDir, "spills", safeSession);
}

async function spill(input: ShieldInput, override?: string): Promise<string> {
  const dir = spillDirectory(input, override);
  await mkdir(dir, { recursive: true, mode: 0o700 });
  const name = input.toolName.replace(/[^\p{L}\p{N}_.-]/gu, "_");
  const path = join(dir, `${name}-${Date.now()}-${randomUUID()}.txt`);
  const file = await open(path, "wx", 0o600);
  try {
    try {
      await file.chmod(0o600);
      await file.writeFile(input.text, "utf8");
    } finally {
      await file.close();
    }
  } catch (error) {
    await unlink(path).catch(() => {});
    throw error;
  }
  return path;
}

/** No registry/global state. Bypasses do no IO; previews are verbatim and require a successful spill. */
export async function shieldToolOutput(input: ShieldInput, overrides?: Partial<OutputShieldConfig>, scoring?: ShieldScoring): Promise<ShieldResult> {
  const config = shieldOptions.parse(overrides ?? {});
  const { text, toolName, isCodemodeNested } = input;
  const passthrough = { text, strategy: "passthrough" } as const;
  if (!config.enabled || config.thresholdChars <= 0 || text.length <= config.thresholdChars ||
      (isCodemodeNested && config.bypassInsideCodemode) || config.bypassTools.includes(toolName) ||
      !(config.eligibleTools.includes("*") || config.eligibleTools.includes(toolName)) ||
      /[\uD800-\uDFFF]/u.test(text) || isDenseStructuredOrArt(text)) return passthrough;

  let spillPath: string;
  try { spillPath = await spill(input, config.spillDir); } catch { return passthrough; }
  const pointer = `[Full raw output saved to ${spillPath} (${text.length} chars) — use read or codemode to inspect exact lines]`;
  const finish = (preview: string, strategy: ShieldResult["strategy"]): ShieldResult =>
    ({ text: preview ? `${preview}\n\n${pointer}` : pointer, strategy, spillPath });
  const starts = lineStarts(text);
  const anchors = headAndTail(text, starts, config.targetChars);
  const fits = (preview: string) => config.targetChars === 0 || preview.length <= config.targetChars;
  const headTail = render(text, starts, anchors);
  const fallback = () => finish(fits(headTail) ? headTail : "", "deterministic");
  const focus = input.focus?.trim() || input.hint?.trim();
  if (config.deterministicFirst && toolName === "process") {
    const failures = failureRanges(text, starts);
    const preview = render(text, starts, [...anchors, ...failures]);
    if (fits(preview) && (failures.length || !focus)) return finish(preview, "deterministic");
  }

  if (!scoring || input.signal?.aborted) return fallback();
  try {
    const chunks = splitChunks(text, starts, config.targetChars, config.maxChunks);
    const scores = await scoreChunks(text, chunks, focus ?? `Find the important information in the ${toolName} output.`, config.maxConcurrency, scoring, input.signal);
    const ranked = chunks.map((range, i) => ({ range, score: scores[i]! }))
      .filter(({ range, score }) => score >= config.minD1Score &&
        !anchors.some(anchor => range.start >= anchor.start && range.end <= anchor.end))
      .sort((a, b) => b.score - a.score);
    if (ranked.length && config.targetChars === 0) {
      const selected = ranked.slice(0, config.maxSelectedChunks || ranked.length).map(({ range }) => range);
      return finish(render(text, starts, [...anchors, ...selected]), "d1");
    }
    const chosen = [...anchors];
    let preview = headTail;
    let selected = 0;
    for (const { range } of ranked) {
      if (config.maxSelectedChunks > 0 && selected >= config.maxSelectedChunks) break;
      const next = render(text, starts, [...chosen, range]);
      if (!fits(next)) continue;
      chosen.push(range);
      preview = next;
      selected++;
    }
    if (selected) return finish(preview, "d1");
  } catch {
    // Ranking is advisory. The persisted raw output and deterministic anchors are already available.
  }
  return fallback();
}
