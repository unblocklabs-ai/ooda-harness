import { readFile } from "node:fs/promises";
import type { LoggieClient } from "./auth.ts";
import type { LoggieConfig } from "./config.ts";
import { atomicWrite, isMissing, record, string } from "./state.ts";

type CursorConfig = Pick<LoggieConfig, "cursorFile" | "importOpenClawCursorFile">;
type CursorIdentity = Pick<LoggieClient, "baseUrl" | "accountId" | "profileId" | "credentialId">;
const writes = new Map<string, Promise<unknown>>();

export function numericCursor(value: unknown): string | undefined {
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) return String(value);
  const candidate = string(value);
  return candidate && /^\d+$/.test(candidate) ? BigInt(candidate).toString() : undefined;
}

export function cursorScope(identity: CursorIdentity): string {
  return JSON.stringify([identity.baseUrl, identity.accountId, identity.profileId ?? identity.credentialId]);
}

async function readCursors(path: string): Promise<Record<string, unknown>> {
  let json: string;
  try { json = await readFile(path, "utf8"); }
  catch (error) { if (isMissing(error)) return {}; throw error; }
  const parsed: unknown = JSON.parse(json);
  const cursors = record(parsed);
  if (!cursors) throw new Error("Invalid Loggie cursor file");
  return cursors;
}

function storedCursor(cursors: Record<string, unknown>, key: string): string | undefined {
  if (!Object.hasOwn(cursors, key)) return;
  const cursor = numericCursor(cursors[key]);
  if (cursor === undefined) throw new Error("Invalid stored Loggie cursor");
  return cursor;
}

export async function loadCursor(config: CursorConfig, identity: CursorIdentity): Promise<string | undefined> {
  return storedCursor(await readCursors(config.cursorFile), cursorScope(identity));
}

export async function advanceCursor(config: CursorConfig, identity: CursorIdentity, next: string): Promise<string> {
  const value = numericCursor(next);
  if (value === undefined) throw new Error("Invalid Loggie cursor");
  const key = cursorScope(identity);
  const operation = (writes.get(config.cursorFile) ?? Promise.resolve()).catch(() => undefined).then(async () => {
    const cursors = await readCursors(config.cursorFile);
    const previous = storedCursor(cursors, key);
    if (previous !== undefined && BigInt(value) <= BigInt(previous)) return previous;
    await atomicWrite(config.cursorFile, `${JSON.stringify({ ...cursors, [key]: value })}\n`);
    return value;
  });
  writes.set(config.cursorFile, operation);
  try {
    return await operation;
  } finally {
    if (writes.get(config.cursorFile) === operation) writes.delete(config.cursorFile);
  }
}

export async function importOpenClawCursor(config: CursorConfig, identity: CursorIdentity): Promise<string | undefined> {
  if (!config.importOpenClawCursorFile) return;
  const cursors = await readCursors(config.importOpenClawCursorFile);
  const matches = Object.entries(cursors).flatMap(([key, value]) => {
    const entry = record(value);
    const profile = string(entry?.agentProfileId);
    return entry?.accountId === identity.accountId && profile && key === `${identity.accountId}:${profile}`
      && (identity.profileId === undefined || identity.profileId === profile) ? [entry] : [];
  });
  if (matches.length > 1) throw new Error("Set profileId to select an OpenClaw cursor");
  const matched = matches[0];
  if (!matched) return;
  const source = matched.lastCursor ?? matched.lastSequence;
  // An in-flight cursor is not a finished dispatch.
  if (source === undefined) return;
  const cursor = numericCursor(source);
  if (cursor === undefined) throw new Error("Invalid OpenClaw cursor");
  return cursor;
}
