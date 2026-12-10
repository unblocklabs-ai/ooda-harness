import { savePiSpill } from "../runners/pi-spills.ts";

// A data URI's payload: base64 characters, optionally wrapped across lines that keep going in base64.
const DATA_URI = /data:([a-z0-9.+-]+\/[a-z0-9.+-]+);base64,((?:[A-Za-z0-9+/]|\r?\n(?=[A-Za-z0-9+/]{16}))+={0,2})/giu;

function isText<T extends { type: string }>(part: T): part is T & { text: string } {
  return part.type === "text" && "text" in part && typeof part.text === "string";
}

function hasOversized(text: string, maxChars: number): boolean {
  if (!text.includes(";base64,")) return false;
  for (const match of text.matchAll(DATA_URI)) if (match[2].length >= maxChars) return true;
  return false;
}

/** Whether any text part carries an inline base64 payload of at least `maxChars` (0 = never). Synchronous fast path. */
export function hasOversizedInlineBase64(content: readonly { type: string }[], maxChars: number): boolean {
  return maxChars > 0 && content.some((part) => isText(part) && hasOversized(part.text, maxChars));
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
  return content.map((part) => isText(part) ? { ...part, text: part.text.replace(DATA_URI, (uri, mime: string, payload: string) =>
    payload.length < maxChars ? uri : `[base64 ${mime} omitted: ${payload.length} chars; full output saved to ${spillPath}]`) } : part);
}
