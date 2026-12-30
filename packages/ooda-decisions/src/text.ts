/** Zero-based, inclusive `[first, last]` line indexes. */
export type LineRange = [number, number];
export type Span = readonly [number, number];

export function lineStarts(text: string): number[] {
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

/** Lines covered by each valid `[start, end)` span of a text of `length` chars; invalid spans are dropped. */
export function spanLines(starts: number[], length: number, spans: readonly Span[]): LineRange[] {
  return spans
    .filter(([start, end]) => Number.isInteger(start) && Number.isInteger(end) && start >= 0 && start < end && end <= length)
    .map(([start, end]) => [lineAt(starts, start), lineAt(starts, end - 1)]);
}

/** The verbatim slices of `text` that line ranges cover once expanded by ± `contextLines` and merged where they touch. */
function lineSlices(text: string, starts: number[], ranges: readonly LineRange[], contextLines: number) {
  const sorted = ranges
    .map(([first, last]) => [Math.max(0, first - contextLines), Math.min(starts.length - 1, last + contextLines)] as LineRange)
    .sort((a, b) => a[0] - b[0]);
  const merged: LineRange[] = [];
  for (const [first, last] of sorted) {
    const previous = merged.at(-1);
    if (previous && previous[1] + 1 >= first) previous[1] = Math.max(previous[1], last);
    else merged.push([first, last]);
  }
  return merged.map(([first, last]) => ({
    first, last, slice: text.slice(starts[first], starts[last + 1] ?? text.length).replace(/(?:\r\n|\n|\r)$/u, ""),
  }));
}

/** Expands line ranges by ± `contextLines`, merges overlaps, and renders verbatim `[lines X-Y]` slices of `text`. */
export function renderLines(text: string, starts: number[], ranges: readonly LineRange[], contextLines: number): string {
  return lineSlices(text, starts, ranges, contextLines)
    .map(({ first, last, slice }) => `[lines ${first + 1}-${last + 1}]\n${slice}`).join("\n…\n");
}

/**
 * Source characters `renderLines` quotes for these ranges, without its headers and separators: adding ranges can merge
 * those away, but never shrinks this, so it is a lower bound for any preview that includes the ranges.
 */
export function coveredChars(text: string, starts: number[], ranges: readonly LineRange[], contextLines: number): number {
  return lineSlices(text, starts, ranges, contextLines).reduce((sum, { slice }) => sum + slice.length, 0);
}

/** Renders `[start, end)` spans of `text` as whole lines ± `contextLines`. */
export function renderSpans(text: string, spans: readonly Span[], contextLines: number): string {
  const starts = lineStarts(text);
  return renderLines(text, starts, spanLines(starts, text.length, spans), contextLines);
}

/**
 * Validates returned offsets against their quoted values. A span whose slice differs (e.g. code-point vs UTF-16
 * drift) is relocated by searching for its verbatim value.
 */
export function reconcileSpans(text: string, spans: readonly Span[] | undefined, values: readonly unknown[] | null | undefined): [number, number][] {
  const out: [number, number][] = [];
  let cursor = 0;
  const count = Math.max(spans?.length ?? 0, values?.length ?? 0);
  for (let i = 0; i < count; i++) {
    const raw = spans?.[i];
    const rawValue = values?.[i];
    const value = typeof rawValue === "string" && rawValue.length > 0 ? rawValue : undefined;
    if (raw && raw[0] >= 0 && raw[0] < raw[1] && raw[1] <= text.length && (!value || text.slice(raw[0], raw[1]) === value)) {
      out.push([raw[0], raw[1]]);
      cursor = Math.max(cursor, raw[1]);
      continue;
    }
    if (value) {
      const idx = text.indexOf(value, cursor);
      const found = idx >= 0 ? idx : text.indexOf(value);
      if (found >= 0) {
        out.push([found, found + value.length]);
        cursor = Math.max(cursor, found + value.length);
      }
    }
  }
  return out;
}

/** Keeps the head and tail halves of `value` within `maxChars` (`0` = unlimited). */
export function boundHeadTail(value: string, maxChars: number, marker = "\n… [truncated] …\n"): string {
  if (maxChars <= 0 || value.length <= maxChars) return value;
  return `${value.slice(0, Math.ceil(maxChars / 2))}${marker}${value.slice(value.length - Math.floor(maxChars / 2))}`;
}

/** Strips CSI/OSC terminal escape sequences (colors, cursor moves, hyperlinks); a hyperlink keeps its label. */
export function stripAnsi(text: string): string {
  return text.includes("\x1b") ? text.replace(/\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)/gu, "") : text;
}
