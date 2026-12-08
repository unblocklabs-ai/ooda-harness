import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { loadConfig } from "../config.ts";
import { loadAuthoritySnapshot } from "../control-bundle.ts";
import { errorMessage } from "../core/errors.ts";
import type { OodaConfig } from "../types.ts";
import { atomicWrite, syncDirectory } from "./config-file.ts";
import { CliError, EXIT } from "./errors.ts";

export function readAuthored(file: string): string | null {
  try { return fs.readFileSync(file, "utf8"); }
  catch (err) { if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err; return null; }
}

export function authoredObject(file: string, text: string | null): Record<string, unknown> {
  let raw: unknown;
  try { raw = JSON.parse(text ?? "{}"); }
  catch (err) {
    const message = errorMessage(err);
    const position = message.match(/ at position (\d+)(?: \(line \d+ column \d+\))?$/)?.[1];
    const offset = position ?? (message === "Unexpected end of JSON input" ? text?.length : invalidTokenOffset(text ?? ""));
    throw new CliError("INVALID_CONFIG", `${file} (offset ${offset ?? 0})`, EXIT.ATTENTION);
  }
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new CliError("INVALID_CONFIG", `${file}: OODA config must be an object`, EXIT.ATTENTION);
  }
  return raw as Record<string, unknown>;
}

// V8 reports a source excerpt instead of a position for some invalid tokens.
function invalidTokenOffset(text: string): number {
  const token = /[ \t\r\n{}\[\],:]|"(?:[^"\\]|\\.)*"|true|false|null|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/y;
  let offset = 0;
  while (token.test(text)) offset = token.lastIndex;
  return offset;
}

export function loadCliConfig(file: string, { required = false, authored = readAuthored(file) }:
  { required?: boolean; authored?: string | null } = {}) {
  if (required && authored === null) throw new CliError("INVALID_CONFIG", `Config file not found: ${file}`, EXIT.ATTENTION);
  authoredObject(file, authored);
  try { return loadConfig(file, { authored: authored ?? "{}" }); }
  catch (err) { throw new CliError("INVALID_CONFIG", `${file}: ${errorMessage(err)}`, EXIT.ATTENTION); }
}

export function validateAuthored(file: string, authored: string) {
  const { config, configPath } = loadCliConfig(file, { authored });
  if (!config.controlBundle) return config;
  return loadCliAuthority(config, configPath).config;
}

export function loadCliAuthority(config: OodaConfig, configPath: string) {
  try { return loadAuthoritySnapshot(config, configPath); }
  catch (err) { throw new CliError("INVALID_CONFIG", `${configPath}: ${errorMessage(err)}`, EXIT.ATTENTION); }
}

export async function withCandidateConfig<T>(file: string, text: string | undefined, run: (file: string) => Promise<T>): Promise<T> {
  if (text === undefined) return run(file);
  const temp = `${file}.candidate-${randomUUID()}.json`;
  fs.writeFileSync(temp, text, { flag: "wx", mode: 0o600 });
  try { return await run(temp); }
  finally { fs.unlinkSync(temp); }
}

export function configFingerprint(text: string | null): string | null {
  return text === null ? null : createHash("sha256").update(text).digest("hex");
}

export function replaceAuthored(file: string, before: string | null, after: string | null): void {
  const check = () => {
    if (readAuthored(file) !== before) throw new CliError("CONFIG_CHANGED", `Config changed; kept operator edits: ${file}`, EXIT.BUSY);
  };
  if (before === after) { check(); return; }
  const stat = fs.lstatSync(file, { throwIfNoEntry: false });
  if (stat && !stat.isFile()) throw new Error(`Not a regular config file: ${file}`);
  if (after === null) {
    check();
    fs.unlinkSync(file);
    syncDirectory(path.dirname(file));
  } else atomicWrite(file, after, (stat?.mode ?? 0o600) & 0o777, check);
}

export function backupAuthored(file: string, authored: string | null, register: (backup: string) => void): string | null {
  if (authored === null) return null;
  const backup = `${file}.bak-${randomUUID()}`;
  register(backup);
  atomicWrite(backup, authored, 0o600);
  return backup;
}
