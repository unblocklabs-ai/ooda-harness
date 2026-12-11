import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { expandHome } from "../config.ts";
import type { HarnessTool } from "../types.ts";
import { jsonResult, toolFailure as failure } from "./params.ts";

/** Publish only a complete file; keep the temp file on the same filesystem. */
export async function writeAtomic(file: string, data: Buffer, mode?: number, signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  const temp = path.join(path.dirname(file), `.ooda-write-${randomUUID()}`);
  const handle = await fs.open(temp, "wx", 0o600);
  try {
    try {
      await handle.writeFile(data, { signal });
      await handle.chmod(mode ?? (0o666 & ~process.umask()));
    } finally {
      await handle.close();
    }
    signal?.throwIfAborted();
    await fs.rename(temp, file);
  } catch (error) {
    await fs.unlink(temp).catch(() => {});
    throw error;
  }
}

async function canonicalTarget(file: string): Promise<string> {
  try {
    return await fs.realpath(file);
  } catch (error) {
    const parent = path.dirname(file);
    if ((error as NodeJS.ErrnoException).code !== "ENOENT" || parent === file) throw error;
    // New files still share a key across aliases of their existing parent directories.
    return path.join(await canonicalTarget(parent), path.basename(file));
  }
}

const pendingWrites = new Map<string, Promise<void>>();

async function withFileWrite<T>(file: string, signal: AbortSignal | undefined,
  apply: (target: string, mode: number | undefined) => Promise<T>): Promise<T> {
  signal?.throwIfAborted();
  const target = await canonicalTarget(file);
  const done = (pendingWrites.get(target) ?? Promise.resolve()).then(async () => {
    signal?.throwIfAborted();
    // Check the current inode inside the queue. Reject dangling links rather than replacing them.
    const current = await fs.lstat(target).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== "ENOENT") throw error;
      return undefined;
    });
    if (current && !current.isFile()) throw new Error(`Not a regular file: ${file}`);
    return apply(target, current ? current.mode & 0o777 : undefined);
  });
  const tail = done.then(() => {}, () => {});
  pendingWrites.set(target, tail);
  try {
    return await done;
  } finally {
    if (pendingWrites.get(target) === tail) pendingWrites.delete(target);
  }
}

const DEFAULT_READ_FILE_MAX_CHARS = 32_768;
const DEFAULT_READ_FILE_MAX_BYTES = 10_485_760;
const DEFAULT_READ_FILE_MAX_IMAGE_BYTES = 10_485_760;
const BINARY_SNIFF_BYTES = 8_192;
const MAGIC_HEADER_BYTES = 16;
const STREAM_CHUNK_BYTES = 65_536;

export interface FileToolsOptions {
  readFileMaxChars?: number;
  readFileMaxBytes?: number;
  readFileMaxImageBytes?: number;
}

const imageSignatures = [
  ["image/png", [[0, "89504e470d0a1a0a"]]],
  ["image/jpeg", [[0, "ffd8ff"]]],
  ["image/webp", [[0, "52494646"], [8, "57454250"]]], // RIFF....WEBP
  ["image/gif", [[0, "474946383761"]]], // GIF87a
  ["image/gif", [[0, "474946383961"]]], // GIF89a
] as const;
const imageMagic = imageSignatures.map(([mime, parts]) => ({
  mime, parts: parts.map(([offset, hex]) => ({ offset, bytes: Buffer.from(hex, "hex") })),
}));

function detectImageMimeType(header: Buffer): string | undefined {
  return imageMagic.find(({ parts }) => parts.every(({ offset, bytes }) =>
    header.subarray(offset, offset + bytes.length).equals(bytes)))?.mime;
}

function splitLines(content: string): string[] {
  if (!content) return [];
  const lines = content.split(/\r\n?|\n/);
  if (/[\r\n]$/.test(content)) lines.pop();
  return lines;
}

function countLines(content: string): number {
  return splitLines(content).length;
}

/** The one-line range header that precedes raw `read_file` text when the model sees less than the whole file. */
export function readFileRangeHeader({ path, startLine, endLine, totalLines, truncated, nextStartLine }: {
  path: string; startLine: number; endLine: number; totalLines?: number; truncated: boolean; nextStartLine?: number;
}): string {
  return `[${path} lines ${startLine}-${endLine}/${totalLines ?? "?"}${truncated ? ` (truncated; nextStartLine=${nextStartLine})` : ""}]\n`;
}

export function createFileTools(options?: FileToolsOptions): HarnessTool[] {
  const defaultMaxChars = options?.readFileMaxChars ?? DEFAULT_READ_FILE_MAX_CHARS;
  const maxBytes = options?.readFileMaxBytes ?? DEFAULT_READ_FILE_MAX_BYTES;
  const maxImageBytes = options?.readFileMaxImageBytes ?? DEFAULT_READ_FILE_MAX_IMAGE_BYTES;

  return [
    {
      name: "read_file",
      label: "Read File",
      readOnly: true,
      description:
        "Read a UTF-8 text file (optionally sliced by 1-based startLine/endLine and maxChars, with 0 = unlimited) or a local image file (PNG, JPEG, WebP, GIF detected by magic bytes) directly as an image content block. Prefer this over cat/sed/head in process; use startLine/endLine for any part of a large file. Text is returned raw; partial reads start with a one-line `[path lines a-b/total]` header (with nextStartLine when truncated). Relative paths use the workspace.",
      parameters: {
        type: "object",
        required: ["path"],
        properties: {
          path: { type: "string", minLength: 1 },
          startLine: { type: "integer", minimum: 1, description: "1-based inclusive start line for text files." },
          endLine: { type: "integer", minimum: 1, description: "1-based inclusive end line for text files." },
          maxChars: {
            type: "integer",
            minimum: 0,
            default: defaultMaxChars,
            description: "Maximum characters to return for text files (0 = unlimited).",
          },
        },
      },
      outputSchema: {
        type: "object",
        required: ["path", "kind", "bytes"],
        properties: {
          path: { type: "string" },
          kind: { type: "string", enum: ["text", "image", "binary"] },
          bytes: { type: "integer" },
          mimeType: { type: "string" },
          startLine: { type: "integer" },
          endLine: { type: "integer" },
          totalLines: { type: "integer" },
          truncated: { type: "boolean" },
          nextStartLine: { type: "integer" },
          content: { type: "string" },
          error: { type: "string" },
        },
      },
      async execute(params, ctx) {
        ctx.signal?.throwIfAborted();
        const startLineParam = params.startLine !== undefined ? Number(params.startLine) : undefined;
        const endLineParam = params.endLine !== undefined ? Number(params.endLine) : undefined;
        const maxChars = params.maxChars !== undefined ? Number(params.maxChars) : defaultMaxChars;
        if (startLineParam !== undefined && (!Number.isSafeInteger(startLineParam) || startLineParam < 1)) {
          return failure("startLine must be an integer >= 1");
        }
        if (endLineParam !== undefined && (!Number.isSafeInteger(endLineParam) || endLineParam < 1)) {
          return failure("endLine must be an integer >= 1");
        }
        if (startLineParam !== undefined && endLineParam !== undefined && endLineParam < startLineParam) {
          return failure("endLine must be greater than or equal to startLine");
        }
        if (!Number.isSafeInteger(maxChars) || maxChars < 0) {
          return failure("maxChars must be an integer >= 0");
        }

        const file = path.resolve(ctx.workspace, expandHome(String(params.path)));
        let fh: fs.FileHandle;
        try {
          fh = await fs.open(file, "r");
        } catch (cause) {
          const error = cause as NodeJS.ErrnoException;
          if (error?.code === "ENOENT") return failure(`File does not exist: ${file}`);
          if (error?.code === "EISDIR") return failure(`Not a regular file: ${file}`);
          throw cause;
        }

        try {
          const info = await fh.stat();
          if (!info.isFile()) return failure(`Not a regular file: ${file}`);
          ctx.signal?.throwIfAborted();

          const headerBuf = Buffer.allocUnsafe(MAGIC_HEADER_BYTES);
          const { bytesRead: headerBytes } = await fh.read(headerBuf, 0, MAGIC_HEADER_BYTES, 0);
          if (headerBytes === 0) {
            const emptyResult = {
              path: file,
              kind: "text" as const,
              startLine: 0,
              endLine: 0,
              totalLines: 0,
              truncated: false,
              bytes: 0,
              content: "",
            };
            return { content: [{ type: "text", text: `[${file} lines 0-0/0]\n` }], details: emptyResult, structuredContent: emptyResult };
          }

          const header = headerBuf.subarray(0, headerBytes);
          const mimeType = detectImageMimeType(header);
          if (mimeType) {
            const imageTooLarge = (bytes: number) => {
              const meta = {
                path: file,
                kind: "image" as const,
                mimeType,
                bytes,
                error: `Image file exceeds readFileMaxImageBytes limit: ${file} (${bytes} bytes > ${maxImageBytes} bytes)`,
              };
              return jsonResult(meta, { structuredContent: meta, isError: true });
            };
            if (maxImageBytes > 0 && info.size > maxImageBytes) {
              return imageTooLarge(info.size);
            }

            const chunks: Buffer[] = [Buffer.from(header)];
            let totalRead = headerBytes;
            if (headerBytes === MAGIC_HEADER_BYTES || totalRead < info.size) {
              while (true) {
                ctx.signal?.throwIfAborted();
                const toRead = maxImageBytes > 0
                  ? Math.min(STREAM_CHUNK_BYTES, Math.max(1, maxImageBytes - totalRead + 1))
                  : STREAM_CHUNK_BYTES;
                const buf = Buffer.allocUnsafe(toRead);
                const { bytesRead } = await fh.read(buf, 0, toRead, totalRead);
                if (bytesRead === 0) break;
                totalRead += bytesRead;
                if (maxImageBytes > 0 && totalRead > maxImageBytes) {
                  return imageTooLarge(totalRead);
                }
                chunks.push(buf.subarray(0, bytesRead));
                if (bytesRead < toRead && totalRead >= info.size) break;
              }
            }
            const imageData = Buffer.concat(chunks, totalRead);
            const summary = { path: file, kind: "image" as const, mimeType, bytes: imageData.length };
            return {
              content: [
                { type: "text", text: JSON.stringify(summary) },
                { type: "image", data: imageData.toString("base64"), mimeType },
              ],
              details: summary,
              structuredContent: summary,
            };
          }

          const binaryResult = (bytes: number) => {
            const meta = {
              path: file,
              kind: "binary" as const,
              bytes,
              error: `Binary file cannot be read as text: ${file} (${bytes} bytes)`,
            };
            return jsonResult(meta, { structuredContent: meta, isError: true });
          };

          if (header.includes(0)) return binaryResult(info.size);

          const hasRange = startLineParam !== undefined || endLineParam !== undefined;
          const targetStart = hasRange ? (startLineParam ?? 1) : 1;
          const targetEnd = hasRange ? (endLineParam ?? Number.POSITIVE_INFINITY) : Number.POSITIVE_INFINITY;
          const isUnbounded = maxChars === 0 && endLineParam === undefined && (startLineParam === undefined || startLineParam === 1);

          const maxBytesExceeded = (observedBytes: number) => {
            const bytes = Math.max(info.size, observedBytes);
            const meta = {
              path: file,
              kind: "text" as const,
              bytes,
              error: `File exceeds readFileMaxBytes limit: ${file} (${bytes} bytes > ${maxBytes} bytes). Pass startLine/endLine or maxChars, or increase tools.readFileMaxBytes.`,
            };
            return jsonResult(meta, { structuredContent: meta, isError: true });
          };
          // A ranged read may scan past readFileMaxBytes to reach its lines; the limit applies to the returned slice.
          const scanMaxBytes = hasRange ? 0 : maxBytes;
          const rangeExceeded = (sliceBytes: number) => {
            const meta = {
              path: file,
              kind: "text" as const,
              bytes: info.size,
              error: `Requested lines exceed readFileMaxBytes limit: ${file} (${sliceBytes}+ bytes > ${maxBytes} bytes). Narrow startLine/endLine, pass maxChars, or increase tools.readFileMaxBytes.`,
            };
            return jsonResult(meta, { structuredContent: meta, isError: true });
          };

          if (isUnbounded && maxBytes > 0 && info.size > maxBytes) {
            if (headerBytes === MAGIC_HEADER_BYTES && info.size > MAGIC_HEADER_BYTES) {
              const sniffLen = Math.min(BINARY_SNIFF_BYTES - headerBytes, info.size - headerBytes);
              const sniffBuf = Buffer.allocUnsafe(sniffLen);
              const { bytesRead: sniffRead } = await fh.read(sniffBuf, 0, sniffLen, headerBytes);
              if (sniffBuf.subarray(0, sniffRead).includes(0)) return binaryResult(info.size);
            }
            return maxBytesExceeded(info.size);
          }

          let currentLine = 1;
          let atLineStart = true;
          let pendingCr = false;
          let pendingSeparator = "";
          const collected: string[] = [];
          let collectedLen = 0;
          let lastIncludedLine = 0;
          let truncated = false;
          let partialLine = false;
          let doneCollecting = false;

          const appendText = (str: string, line?: number): boolean => {
            if (!str) {
              if (line !== undefined) lastIncludedLine = line;
              return true;
            }
            const remaining = maxChars === 0 ? Infinity : maxChars - collectedLen;
            if (remaining > 0) {
              const included = str.length <= remaining ? str : str.slice(0, remaining);
              if (included.length < str.length && !/^[\r\n]+$/.test(str)) partialLine = true;
              collected.push(included);
              collectedLen += included.length;
              if (line !== undefined) lastIncludedLine = line;
            }
            if (str.length <= remaining) return true;
            truncated = doneCollecting = true;
            return false;
          };

          const inRange = () => currentLine >= targetStart && currentLine <= targetEnd;
          const finishLineEnding = (ending: string): void => {
            if (!doneCollecting && inRange()) {
              if (hasRange) pendingSeparator = ending;
              else appendText(ending, currentLine);
            }
            currentLine++;
            atLineStart = true;
            if (currentLine > targetEnd) doneCollecting = true;
          };

          const consumeText = (text: string, isFinal: boolean): void => {
            let pos = 0;
            if (pendingCr) {
              pendingCr = false;
              pos = text.charCodeAt(0) === 0x0a ? 1 : 0;
              finishLineEnding(pos ? "\r\n" : "\r");
            }
            const endings = /\r\n?|\n/g;
            endings.lastIndex = pos;
            while (pos < text.length) {
              const ending = endings.exec(text);
              const end = ending?.index ?? text.length;
              atLineStart = false;
              if (!doneCollecting && inRange()) {
                const separator = pendingSeparator;
                pendingSeparator = "";
                if ((!separator || appendText(separator)) &&
                    (end > pos || hasRange || maxChars === 0 || collectedLen < maxChars)) {
                  appendText(text.slice(pos, end), currentLine);
                }
              }
              if (!ending) break;
              pos = endings.lastIndex;
              if (ending[0] === "\r" && pos === text.length && !isFinal) pendingCr = true;
              else finishLineEnding(ending[0]);
            }
          };

          const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
          let chunk = header;
          let totalBytesRead = headerBytes;
          let eofReached = headerBytes < MAGIC_HEADER_BYTES && totalBytesRead >= info.size;

          while (true) {
            try {
              consumeText(decoder.decode(chunk, { stream: !eofReached }), eofReached);
            } catch {
              return binaryResult(info.size);
            }
            // UTF-16 code units never outnumber UTF-8 bytes, so this stops an oversized slice early.
            if (hasRange && maxBytes > 0 && collectedLen > maxBytes) return rangeExceeded(collectedLen);
            if (eofReached || (doneCollecting && (totalBytesRead >= BINARY_SNIFF_BYTES ||
                (scanMaxBytes > 0 && totalBytesRead >= scanMaxBytes)))) break;
            ctx.signal?.throwIfAborted();

            const available = scanMaxBytes > 0 ? scanMaxBytes - totalBytesRead : Infinity;
            const probing = available <= 0;
            const chunkSize = totalBytesRead < BINARY_SNIFF_BYTES ? BINARY_SNIFF_BYTES - totalBytesRead : STREAM_CHUNK_BYTES;
            const chunkLimit = probing ? 1 : Math.min(chunkSize, available);
            const buf = Buffer.allocUnsafe(chunkLimit);
            const { bytesRead } = await fh.read(buf, 0, chunkLimit, totalBytesRead);
            if (probing && bytesRead > 0) return maxBytesExceeded(totalBytesRead + bytesRead);
            chunk = buf.subarray(0, bytesRead);
            if (totalBytesRead < BINARY_SNIFF_BYTES &&
                chunk.subarray(0, BINARY_SNIFF_BYTES - totalBytesRead).includes(0)) return binaryResult(info.size);
            totalBytesRead += bytesRead;
            eofReached = bytesRead === 0 || (bytesRead < chunkLimit && totalBytesRead >= info.size);
          }

          const totalLines = eofReached ? (atLineStart ? currentLine - 1 : currentLine) : undefined;
          const content = collected.join("");
          if (hasRange && maxBytes > 0 && Buffer.byteLength(content) > maxBytes) return rangeExceeded(Buffer.byteLength(content));
          let startLine: number;
          let endLine: number;
          if (lastIncludedLine > 0) {
            startLine = targetStart;
            endLine = lastIncludedLine;
          } else if (totalLines === 0) {
            startLine = 0;
            endLine = 0;
          } else {
            startLine = targetStart;
            endLine = totalLines ?? 0;
          }

          // A clipped line restarts at itself; a fully included line continues on the next one.
          const nextStartLine = truncated ? Math.max(1, partialLine ? endLine : endLine + 1) : undefined;
          const result = {
            path: file,
            kind: "text" as const,
            startLine,
            endLine,
            ...(totalLines !== undefined && { totalLines }),
            truncated,
            ...(nextStartLine !== undefined && { nextStartLine }),
            bytes: info.size,
            content,
          };
          // Raw text for the model (no JSON escaping of the whole body); scripts get `structuredContent`.
          const partial = truncated || startLine > 1 || totalLines === undefined || endLine < totalLines;
          const rangeHeader = partial || !content ? readFileRangeHeader(result) : "";
          return { content: [{ type: "text", text: rangeHeader + content }], details: result, structuredContent: result };
        } finally {
          await fh.close();
        }
      },
    },
    {
      name: "write_file",
      label: "Write File",
      description: "Atomically write literal UTF-8 content to a file, replacing any existing content. To change part of an existing file, use edit_file instead of rewriting it whole. Relative paths use the workspace; parent directories are created by default.",
      parameters: { type: "object", required: ["path", "content"], properties: {
        path: { type: "string", minLength: 1 }, content: { type: "string" }, createDirs: { type: "boolean", default: true },
      } },
      outputSchema: { type: "object", required: ["ok", "path", "bytes", "lines", "overwrote"], properties: {
        ok: { type: "boolean" }, path: { type: "string" }, bytes: { type: "integer" }, lines: { type: "integer" },
        overwrote: { type: "boolean" },
      } },
      async execute(params, ctx) {
        const file = path.resolve(ctx.workspace, expandHome(String(params.path)));
        const content = String(params.content);
        const data = Buffer.from(content);
        return withFileWrite(file, ctx.signal, async (target, mode) => {
          if (params.createDirs !== false) await fs.mkdir(path.dirname(target), { recursive: true });
          try {
            await writeAtomic(target, data, mode, ctx.signal);
          } catch (cause) {
            const error = cause as NodeJS.ErrnoException;
            if (params.createDirs === false && error?.code === "ENOENT" && error.syscall === "open") {
              return failure(`Parent directory does not exist for ${file}`);
            }
            throw cause;
          }
          // `mode` is the existing file's: defined exactly when this write replaced one.
          const result = { ok: true, path: file, bytes: data.length, lines: countLines(content), overwrote: mode !== undefined };
          return jsonResult(result, { structuredContent: result });
        });
      },
    },
    {
      name: "edit_file",
      label: "Edit File",
      description:
        "Atomically replace exact literal text in a UTF-8 file; prefer this over write_file or sed for changing existing files. Pass oldText/newText for a single edit, or edits: [{ oldText, newText, replaceAll? }] to apply multiple non-overlapping edits against the original file in one atomic write. Multiple matches require replaceAll: true.",
      parameters: {
        type: "object",
        required: ["path"],
        properties: {
          path: { type: "string", minLength: 1 },
          oldText: { type: "string", description: "Exact literal text to replace (single-edit mode; omit when using edits)." },
          newText: { type: "string", description: "Replacement text (single-edit mode; omit when using edits)." },
          replaceAll: { type: "boolean", default: false, description: "Replace all occurrences in single-edit mode." },
          edits: {
            type: "array",
            description: "Batch of atomic edits to apply against the original file (mutually exclusive with oldText/newText).",
            items: {
              type: "object",
              required: ["oldText", "newText"],
              properties: {
                oldText: { type: "string" },
                newText: { type: "string" },
                replaceAll: { type: "boolean", default: false },
              },
            },
          },
        },
      },
      outputSchema: {
        type: "object",
        required: ["ok", "path", "replacements", "editsApplied", "bytes"],
        properties: {
          ok: { type: "boolean" },
          path: { type: "string" },
          replacements: { type: "integer" },
          editsApplied: { type: "integer" },
          bytes: { type: "integer" },
        },
      },
      async execute(params, ctx) {
        // Strict tool calling (e.g. OpenAI) fills omitted optional params with "" / []; treat those defaults as omitted.
        const textGiven = params.oldText !== undefined || params.newText !== undefined;
        const hasEdits = params.edits !== undefined && !(Array.isArray(params.edits) && params.edits.length === 0 && textGiven);
        const hasSingleText = hasEdits ? Boolean(params.oldText) || Boolean(params.newText) : textGiven;
        if (hasEdits && hasSingleText) {
          return failure("Provide either edits or oldText/newText, not both");
        }
        if (!hasEdits && !hasSingleText) {
          return failure("Provide either oldText and newText, or a non-empty edits array");
        }

        const singleMode = !hasEdits;
        const editSpecs: Array<{ oldText: string; newText: string; replaceAll: boolean }> = [];
        if (singleMode) {
          if (typeof params.oldText !== "string" || typeof params.newText !== "string") {
            return failure("oldText and newText are required when edits is not provided");
          }
          if (!params.oldText) return failure("oldText must not be empty");
          editSpecs.push({ oldText: params.oldText, newText: params.newText, replaceAll: params.replaceAll === true });
        } else {
          if (!Array.isArray(params.edits) || params.edits.length === 0) {
            return failure("edits must not be empty");
          }
          for (const [index, raw] of params.edits.entries()) {
            if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
              return failure(`edits[${index}] must be an object with oldText and newText`);
            }
            const item = raw as Record<string, unknown>;
            if (typeof item.oldText !== "string" || typeof item.newText !== "string") {
              return failure(`edits[${index}] must include string oldText and newText`);
            }
            if (!item.oldText) return failure(`edits[${index}].oldText must not be empty`);
            editSpecs.push({ oldText: item.oldText, newText: item.newText, replaceAll: item.replaceAll === true });
          }
        }

        const file = path.resolve(ctx.workspace, expandHome(String(params.path)));
        return withFileWrite(file, ctx.signal, async (target, mode) => {
          if (mode === undefined) return failure(`File does not exist: ${file}`);
          const original = await fs.readFile(target, { signal: ctx.signal });
          let content: string;
          try {
            content = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(original);
          } catch {
            return failure(`Invalid UTF-8 in ${file}`);
          }

          const spans: Array<{ start: number; end: number; newText: string; editIndex: number }> = [];
          const errors: string[] = [];
          for (const [editIndex, { oldText, newText, replaceAll }] of editSpecs.entries()) {
            const label = singleMode ? "oldText" : `edits[${editIndex}].oldText`;
            const first = content.indexOf(oldText);
            if (first < 0) {
              errors.push(`${label} not found in ${file}`);
              continue;
            }
            if (replaceAll) {
              let cursor = first;
              while (cursor >= 0) {
                spans.push({ start: cursor, end: cursor + oldText.length, newText, editIndex });
                cursor = content.indexOf(oldText, cursor + oldText.length);
              }
            } else {
              if (content.indexOf(oldText, first + 1) !== -1) {
                errors.push(`${label} matches multiple times in ${file}; use replaceAll: true or provide a unique match`);
                continue;
              }
              spans.push({ start: first, end: first + oldText.length, newText, editIndex });
            }
          }
          if (errors.length > 0) return failure(errors.join("; "));

          spans.sort((a, b) => a.start - b.start || a.end - b.end || a.editIndex - b.editIndex);
          for (let i = 1; i < spans.length; i++) {
            const prev = spans[i - 1];
            const curr = spans[i];
            if (curr.start < prev.end) {
              return failure(`Overlapping edits: edits[${prev.editIndex}] and edits[${curr.editIndex}] overlap in ${file}`);
            }
          }

          const parts: string[] = [];
          let cursor = 0;
          for (const span of spans) {
            parts.push(content.slice(cursor, span.start), span.newText);
            cursor = span.end;
          }
          parts.push(content.slice(cursor));
          const updated = parts.join("");

          const data = Buffer.from(updated);
          await writeAtomic(target, data, mode, ctx.signal);
          const result = { ok: true, path: file, replacements: spans.length, editsApplied: editSpecs.length, bytes: data.length };
          return jsonResult(result, { structuredContent: result });
        });
      },
    },
  ];
}

export const fileTools: HarnessTool[] = createFileTools();
