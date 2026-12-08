import { createHash, randomUUID } from "node:crypto";
import { constants, type Stats } from "node:fs";
import { mkdir, open, rename, unlink, type FileHandle } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { isRecord } from "@unblocklabs/ooda-sdk";

export { canonicalJson } from "@unblocklabs/ooda-sdk";

export function record(value: unknown): Record<string, unknown> | undefined {
  return isRecord(value) ? value : undefined;
}

export function string(value: unknown): string | undefined {
  return typeof value === "string" ? value.trim() || undefined : undefined;
}

export function isMissing(error: unknown): boolean {
  return error instanceof Error && "code" in error && error.code === "ENOENT";
}

export function sha256(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

const pathLocks = new Map<string, Promise<unknown>>();

export async function serializeByPath<T>(file: string, work: () => Promise<T>): Promise<T> {
  const key = resolve(file);
  const previous = pathLocks.get(key);
  const operation = (previous ?? Promise.resolve()).catch(() => undefined).then(work);
  pathLocks.set(key, operation);
  try {
    return await operation;
  } finally {
    if (pathLocks.get(key) === operation) pathLocks.delete(key);
  }
}

export class NonRegularFileError extends Error {
  constructor(message = "Expected a regular file") { super(message); }
}

export async function openRegularFile<T>(
  file: string, baseFlags: number, fn: (handle: FileHandle, stat: Stats) => Promise<T>, notRegularMessage?: string,
): Promise<T> {
  const flags = process.platform !== "win32" ? baseFlags | constants.O_NOFOLLOW | constants.O_NONBLOCK : baseFlags;
  const handle = await open(file, flags);
  try {
    const stat = await handle.stat();
    if (!stat.isFile()) throw new NonRegularFileError(notRegularMessage);
    return await fn(handle, stat);
  } finally {
    await handle.close();
  }
}

export async function atomicWrite(file: string, contents: string | Uint8Array): Promise<void> {
  const dir = dirname(file);
  await mkdir(dir, { recursive: true, mode: 0o700 });
  const temp = join(dir, `.ooda-loggie-${randomUUID()}.tmp`);
  const handle = await open(temp, "wx", 0o600);
  let renamed = false;
  try {
    try {
      await handle.writeFile(contents);
      await handle.sync();
    } finally {
      await handle.close();
    }
    await rename(temp, file);
    renamed = true;
    const directory = await open(dir, "r");
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  } finally {
    if (!renamed) await unlink(temp).catch(() => {});
  }
}
