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

function detectImageMimeType(header: Buffer): string | undefined {
  if (
    header.length >= 8
    && header[0] === 0x89 && header[1] === 0x50 && header[2] === 0x4e && header[3] === 0x47
    && header[4] === 0x0d && header[5] === 0x0a && header[6] === 0x1a && header[7] === 0x0a
  ) {
    return "image/png";
  }
  if (header.length >= 3 && header[0] === 0xff && header[1] === 0xd8 && header[2] === 0xff) {
    return "image/jpeg";
  }
  if (
    header.length >= 12
    && header[0] === 0x52 && header[1] === 0x49 && header[2] === 0x46 && header[3] === 0x46
    && header[8] === 0x57 && header[9] === 0x45 && header[10] === 0x42 && header[11] === 0x50
  ) {
    return "image/webp";
  }
  if (
    header.length >= 6
    && header[0] === 0x47 && header[1] === 0x49 && header[2] === 0x46 && header[3] === 0x38
    && (header[4] === 0x37 || header[4] === 0x39) && header[5] === 0x61
  ) {
    return "image/gif";
  }
  return undefined;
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

export function createFileTools(options?: FileToolsOptions): HarnessTool[] {
  const defaultMaxChars = options?.readFileMaxChars ?? DEFAULT_READ_FILE_MAX_CHARS;
  const maxBytes = options?.readFileMaxBytes ?? DEFAULT_READ_FILE_MAX_BYTES;
  const maxImageBytes = options?.readFileMaxImageBytes ?? DEFAULT_READ_FILE_MAX_IMAGE_BYTES;

  return [
    {
      name: "read_file",
      label: "Read File",
      description:
        "Read a UTF-8 text file (optionally sliced by 1-based startLine/endLine and maxChars, with 0 = unlimited) or a local image file (PNG, JPEG, WebP, GIF detected by magic bytes) directly as an image content block. Relative paths use the workspace.",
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
            return jsonResult(emptyResult, { structuredContent: emptyResult });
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
          let doneCollecting = false;

          const appendText = (str: string, lineForEnd: number | undefined): boolean => {
            if (!str) {
              if (lineForEnd !== undefined) lastIncludedLine = lineForEnd;
              return true;
            }
            if (maxChars === 0) {
              collected.push(str);
              collectedLen += str.length;
              if (lineForEnd !== undefined) lastIncludedLine = lineForEnd;
              return true;
            }
            const remaining = maxChars - collectedLen;
            if (remaining <= 0) {
              truncated = true;
              doneCollecting = true;
              return false;
            }
            if (str.length <= remaining) {
              collected.push(str);
              collectedLen += str.length;
              if (lineForEnd !== undefined) lastIncludedLine = lineForEnd;
              return true;
            }
            collected.push(str.slice(0, remaining));
            collectedLen += remaining;
            if (lineForEnd !== undefined) lastIncludedLine = lineForEnd;
            truncated = true;
            doneCollecting = true;
            return false;
          };

          const finishLineEnding = (ending: string): void => {
            if (!doneCollecting && currentLine >= targetStart && currentLine <= targetEnd) {
              if (hasRange) {
                pendingSeparator = ending;
              } else {
                appendText(ending, currentLine);
              }
            }
            currentLine++;
            atLineStart = true;
            if (currentLine > targetEnd) {
              doneCollecting = true;
            }
          };

          const consumeText = (text: string, isFinal: boolean): void => {
            let pos = 0;
            if (pendingCr) {
              pendingCr = false;
              if (pos < text.length && text.charCodeAt(pos) === 0x0a) {
                pos++;
                finishLineEnding("\r\n");
              } else {
                finishLineEnding("\r");
              }
            }

            while (pos < text.length) {
              if (doneCollecting) {
                for (let i = pos; i < text.length; i++) {
                  const code = text.charCodeAt(i);
                  if (code === 0x0d) {
                    if (i + 1 < text.length) {
                      atLineStart = true;
                      currentLine++;
                      if (text.charCodeAt(i + 1) === 0x0a) i++;
                    } else if (isFinal) {
                      atLineStart = true;
                      currentLine++;
                    } else {
                      pendingCr = true;
                    }
                  } else if (code === 0x0a) {
                    atLineStart = true;
                    currentLine++;
                  } else {
                    atLineStart = false;
                  }
                }
                break;
              }

              let nl = -1;
              for (let i = pos; i < text.length; i++) {
                const code = text.charCodeAt(i);
                if (code === 0x0d || code === 0x0a) {
                  nl = i;
                  break;
                }
              }

              const segEnd = nl === -1 ? text.length : nl;
              const seg = text.slice(pos, segEnd);
              const hasEnding = nl !== -1;

              if (seg.length > 0 || hasEnding) {
                atLineStart = false;
                if (currentLine >= targetStart && currentLine <= targetEnd) {
                  if (hasRange && pendingSeparator) {
                    const sep = pendingSeparator;
                    pendingSeparator = "";
                    if (!appendText(sep, undefined)) continue;
                  }
                  if (seg.length > 0) {
                    if (!appendText(seg, currentLine)) continue;
                  } else if (hasRange) {
                    lastIncludedLine = currentLine;
                  } else if (maxChars === 0 || collectedLen < maxChars) {
                    lastIncludedLine = currentLine;
                  }
                }
              }

              if (!hasEnding) {
                pos = text.length;
                break;
              }

              const code = text.charCodeAt(nl);
              if (code === 0x0d) {
                if (nl + 1 < text.length) {
                  if (text.charCodeAt(nl + 1) === 0x0a) {
                    pos = nl + 2;
                    finishLineEnding("\r\n");
                  } else {
                    pos = nl + 1;
                    finishLineEnding("\r");
                  }
                } else if (isFinal) {
                  pos = nl + 1;
                  finishLineEnding("\r");
                } else {
                  pendingCr = true;
                  pos = nl + 1;
                }
              } else {
                pos = nl + 1;
                finishLineEnding("\n");
              }
            }

            if (isFinal && pendingCr) {
              pendingCr = false;
              finishLineEnding("\r");
            }
          };

          const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
          let totalBytesRead = headerBytes;
          let eofReached = headerBytes < MAGIC_HEADER_BYTES && totalBytesRead >= info.size;

          try {
            const decoded = decoder.decode(header, { stream: !eofReached });
            consumeText(decoded, eofReached);
          } catch {
            return binaryResult(info.size);
          }

          while (!eofReached) {
            if (doneCollecting && (totalBytesRead >= BINARY_SNIFF_BYTES || (maxBytes > 0 && totalBytesRead >= maxBytes))) {
              break;
            }
            ctx.signal?.throwIfAborted();

            let chunkLimit = totalBytesRead < BINARY_SNIFF_BYTES
              ? BINARY_SNIFF_BYTES - totalBytesRead
              : STREAM_CHUNK_BYTES;

            if (maxBytes > 0) {
              const remainingBytes = maxBytes - totalBytesRead;
              if (remainingBytes <= 0) {
                const probe = Buffer.allocUnsafe(1);
                const { bytesRead: probeRead } = await fh.read(probe, 0, 1, totalBytesRead);
                if (probeRead === 0) {
                  eofReached = true;
                  try {
                    const tail = decoder.decode();
                    consumeText(tail, true);
                  } catch {
                    return binaryResult(info.size);
                  }
                  break;
                }
                return maxBytesExceeded(totalBytesRead + probeRead);
              }
              chunkLimit = Math.min(chunkLimit, remainingBytes);
            }

            const buf = Buffer.allocUnsafe(chunkLimit);
            const { bytesRead } = await fh.read(buf, 0, chunkLimit, totalBytesRead);
            if (bytesRead === 0) {
              eofReached = true;
              try {
                const tail = decoder.decode();
                consumeText(tail, true);
              } catch {
                return binaryResult(info.size);
              }
              break;
            }

            const chunk = buf.subarray(0, bytesRead);
            const prevTotal = totalBytesRead;
            totalBytesRead += bytesRead;

            if (prevTotal < BINARY_SNIFF_BYTES) {
              const sniffSlice = chunk.subarray(0, Math.min(chunk.length, BINARY_SNIFF_BYTES - prevTotal));
              if (sniffSlice.includes(0)) return binaryResult(info.size);
            }

            if (bytesRead < chunkLimit && totalBytesRead >= info.size) {
              eofReached = true;
            }

            try {
              const decoded = decoder.decode(chunk, { stream: !eofReached });
              consumeText(decoded, eofReached);
            } catch {
              return binaryResult(info.size);
            }
          }

          const totalLines = eofReached ? (atLineStart ? currentLine - 1 : currentLine) : undefined;
          const content = collected.join("");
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

          const result = {
            path: file,
            kind: "text" as const,
            startLine,
            endLine,
            ...(totalLines !== undefined && { totalLines }),
            truncated,
            bytes: info.size,
            content,
          };
          return jsonResult(result, { structuredContent: result });
        } finally {
          await fh.close();
        }
      },
    },
    {
      name: "write_file",
      label: "Write File",
      description: "Atomically write literal UTF-8 content to a file. Relative paths use the workspace; parent directories are created by default.",
      parameters: { type: "object", required: ["path", "content"], properties: {
        path: { type: "string", minLength: 1 }, content: { type: "string" }, createDirs: { type: "boolean", default: true },
      } },
      outputSchema: { type: "object", required: ["ok", "path", "bytes", "lines"], properties: {
        ok: { type: "boolean" }, path: { type: "string" }, bytes: { type: "integer" }, lines: { type: "integer" },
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
          const result = { ok: true, path: file, bytes: data.length, lines: countLines(content) };
          return jsonResult(result, { structuredContent: result });
        });
      },
    },
    {
      name: "edit_file",
      label: "Edit File",
      description: "Atomically replace exact literal text in a UTF-8 file. Multiple matches require replaceAll: true.",
      parameters: { type: "object", required: ["path", "oldText", "newText"], properties: {
        path: { type: "string", minLength: 1 }, oldText: { type: "string" }, newText: { type: "string" },
        replaceAll: { type: "boolean", default: false },
      } },
      outputSchema: { type: "object", required: ["ok", "path", "replacements", "bytes"], properties: {
        ok: { type: "boolean" }, path: { type: "string" }, replacements: { type: "integer" }, bytes: { type: "integer" },
      } },
      async execute(params, ctx) {
        const oldText = String(params.oldText);
        if (!oldText) return failure("oldText must not be empty");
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
          const first = content.indexOf(oldText);
          if (first < 0) return failure(`oldText not found in ${file}`);
          const newText = String(params.newText);
          let replacements = 0;
          let updated: string;
          if (params.replaceAll === true) {
            updated = content.replaceAll(oldText, () => { replacements++; return newText; });
          } else {
            if (content.indexOf(oldText, first + 1) !== -1) return failure(`oldText matches multiple times in ${file}; use replaceAll: true or provide a unique match`);
            updated = content.slice(0, first) + newText + content.slice(first + oldText.length);
            replacements = 1;
          }
          const data = Buffer.from(updated);
          await writeAtomic(target, data, mode, ctx.signal);
          const result = { ok: true, path: file, replacements, bytes: data.length };
          return jsonResult(result, { structuredContent: result });
        });
      },
    },
  ];
}

export const fileTools: HarnessTool[] = createFileTools();
