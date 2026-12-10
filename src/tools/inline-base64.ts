import { savePiSpill } from "../runners/pi-spills.ts";

// Locate each `data:<mime>[;param=val]*;base64,` prefix; payload scanning is linear so multi-MB URIs never overflow V8's regex stack.
const DATA_URI_PREFIX = /data:([a-z0-9.+-]+\/[a-z0-9.+-]+)(?:;[a-z0-9.+-]+=[a-z0-9._+-]+)*;base64,/giu;

function isBase64Char(code: number): boolean {
  return (code >= 65 && code <= 90) || (code >= 97 && code <= 122)
    || (code >= 48 && code <= 57) || code === 43 || code === 47;
}

/** Linear scan of a base64 payload from `start`. Continues past a newline only onto a pure base64 continuation line. */
function scanBase64PayloadEnd(text: string, start: number): number {
  let i = start;
  let lineLen = 0;
  while (i < text.length) {
    while (i < text.length && isBase64Char(text.charCodeAt(i))) { i++; lineLen++; }
    if (i < text.length && text.charCodeAt(i) === 61) {
      i++;
      if (i < text.length && text.charCodeAt(i) === 61) i++;
      return i;
    }
    if (lineLen < 64) return i;
    const nl = text.charCodeAt(i) === 13 && text.charCodeAt(i + 1) === 10 ? 2 : text.charCodeAt(i) === 10 ? 1 : 0;
    if (!nl) return i;
    // Peek ahead: only join the next line if the whole line is pure base64 (never swallow a path like `/usr/...` or log text).
    const nextStart = i + nl;
    let j = nextStart;
    while (j < text.length && isBase64Char(text.charCodeAt(j))) j++;
    let pad = 0;
    while (pad < 2 && j < text.length && text.charCodeAt(j) === 61) { j++; pad++; }
    const nextLen = j - nextStart;
    const atLineEnd = j === text.length || text.charCodeAt(j) === 10 || text.charCodeAt(j) === 13;
    const startsWithSlash = nextStart < text.length && text.charCodeAt(nextStart) === 47;
    if (nextLen < (pad > 0 ? 4 : 16) || !atLineEnd || (startsWithSlash && nextLen !== lineLen && pad === 0)) return i;
    i = j;
    if (pad > 0) return i;
    lineLen = nextLen;
  }
  return i;
}

function findOversizedUris(text: string, maxChars: number): { start: number; end: number; mime: string; payloadLen: number }[] {
  if (!text.includes(";base64,")) return [];
  const hits: { start: number; end: number; mime: string; payloadLen: number }[] = [];
  DATA_URI_PREFIX.lastIndex = 0;
  let match: RegExpExecArray | null;
  while ((match = DATA_URI_PREFIX.exec(text)) !== null) {
    const payloadStart = match.index + match[0].length;
    const payloadEnd = scanBase64PayloadEnd(text, payloadStart);
    const payloadLen = payloadEnd - payloadStart;
    if (payloadLen >= maxChars) hits.push({ start: match.index, end: payloadEnd, mime: match[1], payloadLen });
    DATA_URI_PREFIX.lastIndex = Math.max(payloadEnd, payloadStart);
  }
  return hits;
}

function isText<T extends { type: string }>(part: T): part is T & { text: string } {
  return part.type === "text" && "text" in part && typeof part.text === "string";
}

function hasOversized(text: string, maxChars: number): boolean {
  if (!text.includes(";base64,")) return false;
  DATA_URI_PREFIX.lastIndex = 0;
  let match: RegExpExecArray | null;
  while ((match = DATA_URI_PREFIX.exec(text)) !== null) {
    const payloadStart = match.index + match[0].length;
    const payloadEnd = scanBase64PayloadEnd(text, payloadStart);
    if (payloadEnd - payloadStart >= maxChars) return true;
    DATA_URI_PREFIX.lastIndex = Math.max(payloadEnd, payloadStart);
  }
  return false;
}

/** Whether any text part carries an inline base64 payload of at least `maxChars` (0 = never). Synchronous fast path. */
export function hasOversizedInlineBase64(content: readonly { type: string }[], maxChars: number): boolean {
  return maxChars > 0 && content.some((part) => isText(part) && hasOversized(part.text, maxChars));
}

function replaceOversizedUris(text: string, maxChars: number, spillPath: string): string {
  const hits = findOversizedUris(text, maxChars);
  if (!hits.length) return text;
  let out = "";
  let cursor = 0;
  for (const hit of hits) {
    out += text.slice(cursor, hit.start);
    out += `[base64 ${hit.mime} omitted: ${hit.payloadLen} chars; full output saved to ${spillPath}]`;
    cursor = hit.end;
  }
  return out + text.slice(cursor);
}

/**
 * Replaces inline `data:<mime>;base64,<payload>` URIs whose payload is at least `maxChars` long in tool text with a
 * pointer to a spill of the full original text. Image parts are never touched. Fails open: when the spill cannot be
 * written the text stays as it is. `0` disables the scrubber. Returns undefined when nothing changed.
 */
export async function scrubInlineBase64<T extends { type: string }>(content: readonly T[], maxChars: number,
  stateDir: string, sessionId: string): Promise<T[] | undefined> {
  if (!hasOversizedInlineBase64(content, maxChars)) return;
  const texts = content.filter(isText);
  let spillPath: string;
  try {
    spillPath = (await savePiSpill(stateDir, sessionId, { text: texts.map(({ text }) => text).join("\n") })).path;
  } catch (error) {
    console.warn("[inline base64 spill]", error);
    return;
  }
  return content.map((part) => isText(part) ? { ...part, text: replaceOversizedUris(part.text, maxChars, spillPath) } : part);
}
