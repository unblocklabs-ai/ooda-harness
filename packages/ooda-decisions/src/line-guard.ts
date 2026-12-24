import { maskSecretText } from "@unblocklabs/ooda-sdk";
import { stripAnsi } from "./text.js";

/** `==> text 1/2 <==` before each part of a multi-part Codemode result, and the tags around its console output. */
const FRAME = /^(==> text \d+\/\d+ <==|<\/?console_output>)$/mu;

/**
 * A line's head and tail halves around a note of what was cut; the line itself when that would not shorten it. `masked`
 * is its same-length secret mask: whatever is left of a secret must still be
 * recognizable as one, so a fragment that the cut would strip of its name or quotes is omitted too.
 */
function capLine(line: string, masked: string, maxChars: number, spillPath: string): string {
  let head = Math.ceil(maxChars / 2);
  let tail = line.length - Math.floor(maxChars / 2);
  // Escapes can hide a secret from the mask until they are stripped, which moves every offset: keep neither half.
  const plain = stripAnsi(line);
  if (plain !== line && maskSecretText(plain) !== plain) [head, tail] = [0, line.length];
  // Never split a surrogate pair.
  if (/[\uD800-\uDBFF]/u.test(line.charAt(head - 1))) head--;
  if (/[\uDC00-\uDFFF]/u.test(line.charAt(tail))) tail++;
  for (;;) {
    const capped = `${line.slice(0, head)} ... [${tail - head} chars omitted; full output: ${spillPath}] ... ${line.slice(tail)}`;
    if (capped.length >= line.length) return line;
    if (masked === line) return capped;
    const seen = maskSecretText(capped);
    const shift = capped.length - line.length;
    const leaks = (at: number) => masked[at] === "*" && seen[at < head ? at : at + shift] !== "*";
    let at = head ? 0 : tail;
    while (at < line.length && !leaks(at)) at = at + 1 === head ? tail : at + 1;
    if (at >= line.length) return capped;
    if (at < head) while (at > 0 && masked[at - 1] === "*") at--;
    else while (masked[at] === "*") at++;
    if (at < head) head = at;
    else tail = at;
  }
}

function mapLines(text: string, map: (line: string, start: number) => string): string {
  let start = 0;
  return text.split(/(\r\n|\n|\r)/u).map((part, i) => {
    const mapped = i % 2 ? part : map(part, start);
    start += part.length;
    return mapped;
  }).join("");
}

function isJson(text: string): boolean {
  try { JSON.parse(text); return true; } catch { return false; }
}

/** Caps the lines inside each string literal of valid JSON source, leaving every other byte (e.g. big numbers) as it is. */
function capJsonStrings(json: string, capLines: (text: string) => string, maxChars: number): string {
  let out = "";
  let copied = 0;
  for (let start = json.indexOf('"'); start >= 0; ) {
    let end = start + 1;
    while (json[end] !== '"') end += json[end] === "\\" ? 2 : 1;
    end++;
    if (end - start - 2 > maxChars) {
      const value = JSON.parse(json.slice(start, end)) as string;
      const capped = capLines(value);
      if (capped !== value) {
        out += json.slice(copied, start) + JSON.stringify(capped);
        copied = end;
      }
    }
    start = json.indexOf('"', end);
  }
  return copied ? out + json.slice(copied) : json;
}

/**
 * Shortens only the lines longer than `maxChars`, each pointing at the full output in `spillPath`. With `decodeJson`
 * (Codemode), JSON is judged by the lines its strings decode to: a payload packed on one physical line is not one giant
 * line, and stays valid JSON.
 */
export function capGiantLines(text: string, maxChars: number, spillPath: string, decodeJson: boolean): { text: string; count: number } {
  let count = 0;
  const capLines = (source: string, capPacked?: (line: string) => string | undefined): string => {
    let masked: string | undefined;
    return mapLines(source, (line, start) => {
      if (line.length <= maxChars) return line;
      const kept = capPacked?.(line);
      if (kept !== undefined) return kept;
      masked ??= maskSecretText(source);
      const capped = capLine(line, masked.slice(start, start + line.length), maxChars, spillPath);
      if (capped !== line) count++;
      return capped;
    });
  };
  const capJson = (json: string) => capJsonStrings(json, capLines, maxChars);
  const capBlock = (block: string): string => {
    if (block.length <= maxChars) return block;
    if (/^\s*[[{"]/u.test(block) && isJson(block)) return capJson(block);
    return capLines(block, line => {
      // A packed value, or one property or element of a pretty-printed payload.
      const value = line.trim().replace(/,$/u, "");
      return /^[[{"]/u.test(value) && (isJson(value) || isJson(`{${value}}`)) ? capJson(line) : undefined;
    });
  };
  if (text.length <= maxChars) return { text, count };
  return { text: decodeJson ? text.split(FRAME).map(capBlock).join("") : capLines(text), count };
}
