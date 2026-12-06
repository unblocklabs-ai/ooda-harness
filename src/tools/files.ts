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

function countLines(content: string): number {
  if (!content) return 0;
  const lines = content.split(/\r\n?|\n/).length;
  return /[\r\n]$/.test(content) ? lines - 1 : lines;
}

export const fileTools: HarnessTool[] = [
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
