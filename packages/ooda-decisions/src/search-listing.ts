/** `path:12:content`, as `grep -n` and `rg -n` print it (`rg --column` puts the column in the content). */
const MATCH = /^([^\s:]*[./][^\s:]*):(\d+):(.*)$/u;
/** Lines a harness, the search tool itself, or a leading `date` or `pwd` adds around matches. */
const FRAME = /^(?:\s*|--|\[(?:process|exit) [^\n]*\]|--- \w+ ---|\{.*\}|Script completed|Wall time .*|Output:|(?:grep|egrep|fgrep|rg|ag|ack|xargs): .*|(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)\w*,? [\w :]*\d{4}(?: [\w:]+)*|\d{4}-\d\d-\d\d(?:[T ][\d:.,]+ ?(?:Z|UTC|[+-][\d:]+)?)?|\d{10}|\/[^\s:]*)$/u;
/**
 * Match content that is itself a finding: a compiler or linter diagnostic (`a.c:3:9: error: ...`, `a.py:1:1: F401 ...`) or
 * a failure line from a searched report.
 */
const FINDING = /^(?:\d+:)?(?: (?:fatal )?(?:error|warning|note|info)\b| [A-Z]{1,4}\d{2,5}\b|(?:FAIL(?:ED|URE)?|ERROR|FATAL|PANIC|Traceback|E {2,})\b)/u;
const LOG_PATH = /\.log(?:\.\d+)?$/iu;

/**
 * Groups a pure code-search listing by file within about `maxChars`, or returns undefined when any line is something
 * else (an error, a diff, a stack frame, a heading): one unrecognized line is enough to leave the output alone.
 */
export function previewSearchListing(text: string, maxChars: number): string | undefined {
  const files = new Map<string, string[]>();
  const frame: string[] = [];
  let matches = 0;
  for (const line of text.split(/\r?\n/u)) {
    const match = MATCH.exec(line);
    if (!match) {
      if (!FRAME.test(line)) return;
      if (line.trim() && line !== "--") frame.push(line);
      continue;
    }
    const [, path, number, content] = match as unknown as [string, string, string, string];
    if (LOG_PATH.test(path) || FINDING.test(content)) return;
    const lines = files.get(path);
    if (lines) lines.push(`  ${number}:${content}`);
    else files.set(path, [`  ${number}:${content}`]);
    matches++;
  }
  if (!matches) return;

  const heading = [...frame, `[code search: ${matches} matches in ${files.size} files, grouped by file]`];
  if (heading.join("\n").length > maxChars) return;
  const groups = [...files].map(([path, lines]) => ({ title: `${path} (${lines.length})`, lines }));
  const render = (perFile: number) => [...heading, ...groups.flatMap(({ title, lines }) => [
    title, ...lines.slice(0, perFile), ...(perFile && lines.length > perFile ? [`  … ${lines.length - perFile} more`] : []),
  ])].join("\n");

  // The most matches per file that fit; every file is named, with its count, before any file shows a second match.
  let low = 0;
  let high = groups.reduce((most, { lines }) => Math.max(most, lines.length), 0);
  while (low < high) {
    const middle = Math.ceil((low + high) / 2);
    if (render(middle).length <= maxChars) low = middle;
    else high = middle - 1;
  }
  const preview = render(low);
  if (low || preview.length <= maxChars) return preview;
  const shown: string[] = [...heading];
  let size = shown.join("\n").length;
  for (const [i, { title }] of groups.entries()) {
    size += title.length + 1;
    if (size > maxChars) {
      shown.push(`… ${groups.length - i} more files`);
      break;
    }
    shown.push(title);
  }
  return shown.join("\n");
}
