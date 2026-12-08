import { createHash, randomUUID } from "node:crypto";
import { mkdir, open, rename, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";

export function record(value: unknown): Record<string, unknown> | undefined {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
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

export function canonicalJson(value: unknown): string {
  const serialize = (input: unknown): string => {
    if (Array.isArray(input)) return `[${input.map(serialize).join(",")}]`;
    const obj = record(input);
    if (obj) return `{${Object.keys(obj).sort().map(key => `${JSON.stringify(key)}:${serialize(obj[key])}`).join(",")}}`;
    const json = JSON.stringify(input);
    if (json === undefined) throw new Error("Invalid canonical JSON value");
    return json;
  };
  // Normalize as JSON first (omitted object fields, null array slots, toJSON).
  const json = JSON.stringify(value, (_key, item: unknown) => {
    if (typeof item === "number" && !Number.isFinite(item)) throw new Error("Invalid canonical JSON number");
    return item;
  });
  if (json === undefined) throw new Error("Invalid canonical JSON value");
  return serialize(JSON.parse(json));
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
