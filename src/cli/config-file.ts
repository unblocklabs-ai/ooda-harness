import fs from "node:fs";
import { randomUUID } from "node:crypto";
import path from "node:path";
import { CliError, EXIT } from "./errors.ts";

type PathPart = string | number | { matchKey: string; matchValue: string };
const forbidden = new Set(["__proto__", "constructor", "prototype"]);

function invalidPath(expr: string): CliError {
  return new CliError("INVALID_CONFIG_PATH", `Invalid config path: ${expr}`, EXIT.USAGE);
}

export function parsePath(expr: string): PathPart[] {
  const parts: PathPart[] = [];
  const token = /(?:^|\.)([^.\[\]\s]+)|\[([^\[\]\s]+)\]/gy;
  let end = 0;
  for (let match = token.exec(expr); match; match = token.exec(expr)) {
    const [, key, selector] = match;
    if ((!parts.length && (key === undefined || expr.startsWith("."))) || forbidden.has(key ?? selector)) {
      throw invalidPath(expr);
    }
    if (key !== undefined) parts.push(key);
    else if (/^\d+$/.test(selector)) {
      const index = Number(selector);
      if (index >= 2 ** 32 - 1) throw invalidPath(expr);
      parts.push(index);
    } else parts.push({ matchKey: "id", matchValue: selector });
    end = token.lastIndex;
  }
  if (!parts.length || end !== expr.length) throw invalidPath(expr);
  return parts;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  if (!value || typeof value !== "object") return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

type Slot = { read(): unknown; write(value: unknown): void; remove(): boolean };

function slot(parent: unknown, part: PathPart): Slot | undefined {
  if (typeof part === "string") {
    if (!isRecord(parent)) return;
    return {
      read: () => Object.hasOwn(parent, part) ? parent[part] : undefined,
      write: (value) => { Object.defineProperty(parent, part, { value, writable: true, enumerable: true, configurable: true }); },
      remove: () => Object.hasOwn(parent, part) && delete parent[part],
    };
  }
  if (!Array.isArray(parent)) return;
  const index = typeof part === "number" ? part : parent.findIndex((item: unknown) =>
    isRecord(item) && Object.hasOwn(item, part.matchKey) && item[part.matchKey] === part.matchValue);
  if (index < 0 || index > parent.length) return;
  return {
    read: () => Object.hasOwn(parent, index) ? parent[index] : undefined,
    write: (value) => { parent[index] = value; },
    remove: () => {
      if (!Object.hasOwn(parent, index)) return false;
      parent.splice(index, 1);
      return true;
    },
  };
}

export function getAtPath(obj: unknown, expr: string): unknown {
  return parsePath(expr).reduce<unknown>((parent, part) => slot(parent, part)?.read(), obj);
}

export function setAtPath(obj: unknown, expr: string, value: unknown): void {
  const parts = parsePath(expr);
  const write = (parent: unknown, depth: number): void => {
    const current = slot(parent, parts[depth]);
    if (!current) throw new CliError("CONFIG_PATH_NOT_FOUND", `Cannot set config path: ${expr}`, EXIT.ATTENTION);
    const next = parts[depth + 1];
    if (next === undefined) {
      current.write(value);
      return;
    }
    const existing = current.read();
    if (existing !== undefined) write(existing, depth + 1);
    else {
      // Build missing branches off-tree so a failed lookup leaves the config unchanged.
      const branch = typeof next === "string" ? {} : [];
      write(branch, depth + 1);
      current.write(branch);
    }
  };
  write(obj, 0);
}

export function unsetAtPath(obj: unknown, expr: string): boolean {
  const parts = parsePath(expr);
  const last = parts.pop()!;
  const parent = parts.reduce<unknown>((current, part) => slot(current, part)?.read(), obj);
  return slot(parent, last)?.remove() ?? false;
}

export function parseCliValue(raw: string): unknown {
  try { return JSON.parse(raw); }
  catch { return raw; }
}

export function realpath(file: string): string {
  try { return fs.realpathSync(file); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    const absolute = path.resolve(file);
    const parent = path.dirname(absolute);
    return parent === absolute ? absolute : path.join(realpath(parent), path.basename(absolute));
  }
}

export function atomicWrite(filePath: string, data: string | Buffer, mode: number, beforeRename?: () => void): void {
  const temp = `${filePath}.tmp-${process.pid}-${randomUUID()}`;
  const fd = fs.openSync(temp, "wx", mode);
  let renamed = false;
  try {
    try {
      fs.writeFileSync(fd, data);
      fs.fchmodSync(fd, mode);
      fs.fsyncSync(fd);
    } finally { fs.closeSync(fd); }
    beforeRename?.();
    fs.renameSync(temp, filePath);
    renamed = true;
    syncDirectory(path.dirname(filePath));
  } finally {
    if (!renamed) fs.unlinkSync(temp);
  }
}

export function syncDirectory(directory: string): void {
  const fd = fs.openSync(directory, "r");
  try { fs.fsyncSync(fd); }
  finally { fs.closeSync(fd); }
}

export function writeJsonAtomic(filePath: string, data: unknown, backupPath?: string): void {
  const content = JSON.stringify(data, null, 2);
  if (content === undefined) throw new TypeError("Config must be JSON-serializable");
  let current: fs.Stats | undefined;
  try { current = fs.lstatSync(filePath); }
  catch (err) { if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err; }
  if (current && !current.isFile()) throw new Error(`Not a regular config file: ${filePath}`);
  if (backupPath && path.resolve(backupPath) === path.resolve(filePath)) {
    throw new Error("Backup path must differ from the config");
  }
  const mode = current ? current.mode & 0o777 : 0o600;
  atomicWrite(filePath, content + "\n", mode, current && backupPath
    ? () => atomicWrite(backupPath, fs.readFileSync(filePath), mode)
    : undefined);
}
