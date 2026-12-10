// Scope Playwright's native ref attribute, without interpreting roles or accessible names.
export function scopeRefs(snapshot: string, prefix: string) {
  const refs = new Set<string>();
  const text = snapshot.replace(/^([ \t]*- '?[\w-]+(?: "(?:[^"\\]|\\.)*")?(?: \[[^\]\n]*\])*? \[ref=)((?:f\d+)?e\d+)\]/gm,
    (_, key: string, ref: string) => {
      refs.add(ref);
      return `${key}${prefix}_${ref}]`;
    });
  return { text, refs };
}

export function lineDiff(before: string, after: string, maxDiffCells: number): string {
  if (before === after) return "(no changes — pass diff:false for full snapshot)";
  const old = before ? before.split("\n") : [];
  const next = after ? after.split("\n") : [];
  let start = 0;
  let end = 0;
  while (start < old.length && start < next.length && old[start] === next[start]) start++;
  while (end < old.length - start && end < next.length - start && old.at(-1 - end) === next.at(-1 - end)) end++;
  const removed = old.slice(start, old.length - end);
  const added = next.slice(start, next.length - end);
  const cols = added.length + 1;
  const cells = (removed.length + 1) * cols;
  // Bound the work for large rewrites. A single replacement hunk is still a valid diff.
  if (!removed.length || !added.length || (maxDiffCells > 0 && cells > maxDiffCells)) {
    return hunk(start, start, removed, added).join("\n");
  }

  const common = new Uint32Array(cells);
  for (let i = removed.length - 1; i >= 0; i--) {
    for (let j = added.length - 1; j >= 0; j--) {
      const pos = i * cols + j;
      common[pos] = removed[i] === added[j] ? common[pos + cols + 1] + 1 : Math.max(common[pos + 1], common[pos + cols]);
    }
  }
  const lines: string[] = [];
  let i = 0, j = 0;
  while (i < removed.length || j < added.length) {
    if (i < removed.length && removed[i] === added[j]) { i++; j++; continue; }
    const oldStart = i, newStart = j;
    while (i < removed.length || j < added.length) {
      if (i < removed.length && removed[i] === added[j]) break;
      if (j === added.length || (i < removed.length && common[(i + 1) * cols + j] >= common[i * cols + j + 1])) i++;
      else j++;
    }
    lines.push(...hunk(start + oldStart, start + newStart, removed.slice(oldStart, i), added.slice(newStart, j)));
  }
  return lines.join("\n");
}

function hunk(oldStart: number, newStart: number, removed: string[], added: string[]): string[] {
  return [`@@ -${oldStart + Number(removed.length > 0)},${removed.length} +${newStart + Number(added.length > 0)},${added.length} @@`,
    ...removed.map((line) => `-${line}`), ...added.map((line) => `+${line}`)];
}
