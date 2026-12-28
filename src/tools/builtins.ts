import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { parseFrontmatter } from "@earendil-works/pi-coding-agent";
import { nonnegativeInteger, type JsonSchemaObject } from "@unblocklabs/ooda-sdk";
import { expandHome } from "../config.ts";
import { isPathInside } from "../core/paths.ts";
import { trackPending } from "../core/queue.ts";
import type { PluginSkillDir } from "../plugins/loader.ts";
import { piSpillPathSync } from "../runners/pi-spills.ts";
import { createFileTools, writeAtomic } from "./files.ts";
import { jsonResult, PROCESS_ACTIONS, processResultText, toolFailure as failure } from "./params.ts";
import {
  appendProcessOutput, closeProcessOutput, deadline, loginShell, runShell, sliceProcessOutput, terminateProcessGroup,
  type ProcessOutput,
} from "./shell.ts";
import type { HarnessTool, OodaConfig } from "../types.ts";

interface ManagedProcess extends ProcessOutput {
  id: string;
  command: string;
  pid: number | undefined;
  startedAt: number;
  exitedAt: number | null;
  exitCode: number | null;
  child: ChildProcess;
  closed: Promise<void>;
  /** `closed` resolved: exited and process-group cleanup finished. */
  settled?: boolean;
  killGraceMs: number;
  termination?: Promise<void>;
}

function stopProcess(rec: ManagedProcess, graceMs: number, completed = false): Promise<void> {
  return rec.termination ??= terminateProcessGroup(rec.child, graceMs, completed);
}

function parseOptionalTailChars(value: unknown): number | undefined | null {
  if (value === undefined) return undefined;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) return null;
  return value;
}

interface SkillFileEntry {
  name: string;
  file: string;
  resolved: string;
  updatedAt: string;
  dev: number;
  ino: number;
  mtimeMs: number;
  ctimeMs: number;
  size: number;
}

interface CachedSkillContent {
  dev: number;
  ino: number;
  mtimeMs: number;
  ctimeMs: number;
  size: number;
  description: string;
  declaredName: string;
  descriptionWords: readonly string[];
  bodyWords: readonly string[];
}

const rawOutput: JsonSchemaObject = { type: "boolean", description: "true returns this call's full output, skipping automatic extraction of large results." };
const MAX_SKILL_CACHE = 1_024;
const skillContentCache = new Map<string, CachedSkillContent>();

function tokenizeSkillText(value: string): string[] {
  return value.toLowerCase().match(/[\p{L}\p{N}]+/gu) ?? [];
}

function uniqueSortedWords(value: string): string[] {
  const words = [...new Set(tokenizeSkillText(value))];
  words.sort();
  return words;
}

function hasSortedWordPrefix(sortedWords: readonly string[], prefix: string): boolean {
  let lo = 0;
  let hi = sortedWords.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (sortedWords[mid] < prefix) lo = mid + 1;
    else hi = mid;
  }
  return lo < sortedWords.length && sortedWords[lo].startsWith(prefix);
}

function* walkSkillFiles(dirs: readonly { dir: string; packageRoot?: string }[]): Generator<SkillFileEntry> {
  const seen = new Set<string>();
  for (const { dir, packageRoot } of dirs) {
    if (!fs.existsSync(dir)) continue;
    const entries = fs.readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name, "en"));
    for (const entry of entries) {
      if (!entry.isDirectory() || seen.has(entry.name)) continue;
      const file = path.join(dir, entry.name, "SKILL.md");
      if (!fs.existsSync(file)) continue;
      const resolved = fs.realpathSync(file);
      if (packageRoot && !isPathInside(packageRoot, resolved)) continue;
      const stat = fs.statSync(resolved, { throwIfNoEntry: false });
      if (!stat?.isFile()) continue;
      seen.add(entry.name);
      yield {
        name: entry.name,
        file,
        resolved,
        updatedAt: stat.mtime.toISOString(),
        dev: stat.dev,
        ino: stat.ino,
        mtimeMs: stat.mtimeMs,
        ctimeMs: stat.ctimeMs,
        size: stat.size,
      };
    }
  }
}

function readSkill({ name, file, resolved, updatedAt, dev, ino, mtimeMs, ctimeMs, size }: SkillFileEntry) {
  let cached = skillContentCache.get(resolved);
  if (!cached || cached.dev !== dev || cached.ino !== ino || cached.mtimeMs !== mtimeMs || cached.ctimeMs !== ctimeMs || cached.size !== size) {
    const source = fs.readFileSync(resolved, "utf8");
    let body = source;
    let description = "";
    let declaredName = "";
    try {
      const parsed = parseFrontmatter(source);
      body = parsed.body;
      if (typeof parsed.frontmatter.name === "string") declaredName = parsed.frontmatter.name.trim().toLowerCase();
      if (typeof parsed.frontmatter.description === "string") description = parsed.frontmatter.description.trim();
      else if (!source.startsWith("---")) description = source.match(/^description:[ \t]*(.+)$/m)?.[1].trim() ?? "";
    } catch { /* A malformed skill should not prevent discovery of other skills. */ }
    cached = {
      dev,
      ino,
      mtimeMs,
      ctimeMs,
      size,
      description,
      declaredName,
      descriptionWords: uniqueSortedWords(description),
      bodyWords: uniqueSortedWords(body),
    };
    if (skillContentCache.size >= MAX_SKILL_CACHE) skillContentCache.clear();
    skillContentCache.set(resolved, cached);
  }
  return {
    summary: { name, file, description: cached.description, updatedAt },
    declaredName: cached.declaredName,
    descriptionWords: cached.descriptionWords,
    bodyWords: cached.bodyWords,
  };
}

function findExactSkill(files: ReturnType<typeof walkSkillFiles>, query: string) {
  const candidates = [];
  for (const file of files) {
    if (query && file.name.toLowerCase() === query) return { exact: readSkill(file).summary };
    candidates.push(file);
  }
  if (query) {
    const exact = candidates.find(({ resolved }) => {
      const filename = path.basename(resolved).toLowerCase();
      return filename !== "skill.md" && path.parse(filename).name === query;
    });
    if (exact) return { exact: readSkill(exact).summary };
  }
  const skills = [];
  for (const file of candidates) {
    const skill = readSkill(file);
    if (query && skill.declaredName === query) return { exact: skill.summary };
    skills.push(skill);
  }
  return { skills };
}

export class ProcessManager {
  private readonly processes = new Map<string, ManagedProcess>();
  get runningCount(): number {
    let running = 0;
    for (const rec of this.processes.values()) if (rec.exitedAt === null) running++;
    return running;
  }
  private readonly foreground = new Set<Promise<unknown>>();
  private seq = 0;
  private readonly shutdown = new AbortController();

  async stop(): Promise<void> {
    this.shutdown.abort(new Error("Process manager is stopping"));
    await Promise.allSettled(this.foreground);
    await Promise.all([...this.processes.values()].map(async (rec) => {
      if (rec.exitedAt === null) await stopProcess(rec, rec.killGraceMs);
      await rec.closed;
    }));
    this.processes.clear();
  }

  /** Evict the oldest settled records past `tools.maxExitedProcesses` (0 = unlimited); running ones are never evicted. */
  private evictExited(max: number): void {
    if (!(max > 0)) return;
    const settled = [...this.processes.values()].filter((rec) => rec.settled).sort((a, b) => a.exitedAt! - b.exitedAt!);
    for (const rec of settled.slice(0, Math.max(0, settled.length - max))) this.processes.delete(rec.id);
  }

  tool(cfg: OodaConfig): HarnessTool {
    const processes = this.processes;
    return {
      name: "process",
      label: "Process Manager",
      description:
        "Run a shell command and wait for its result, or start (optional custom id), wait for completion (wait), inspect (log), write to, list, or kill background processes. Prefer action: \"wait\" over polling \"log\" for background jobs. Use read_file to read files, edit_file for targeted edits, and write_file for new files or full rewrites of files you read in full — instead of cat/sed/heredocs.",
      parameters: {
        type: "object", properties: {
          action: { type: "string", enum: [...PROCESS_ACTIONS, ""], description: 'Defaults to "run" with command and no id.' },
          id: { type: "string", description: "Process ID (optional custom ID on start; required on wait, log, write, kill)." },
          command: { type: "string" }, cwd: { type: "string" },
          input: { type: "string", description: "Stdin input for run, or text to write to a running process on write." },
          timeoutSec: { type: "number", minimum: 0, description: cfg.tools.processRunTimeoutSec > 0
            ? `Timeout for run/wait in seconds (default: ${cfg.tools.processRunTimeoutSec}s; 0 = unlimited).`
            : "Timeout for run/wait in seconds (default: unlimited; 0 = unlimited)." },
          raw: rawOutput,
        },
      },
      outputSchema: {
        type: "object", required: ["action"], properties: {
          action: { type: "string" }, id: { type: "string" }, status: { type: "string" },
          pid: { type: "integer" }, cwd: { type: "string" }, command: { type: "string" }, running: { type: "boolean" },
          exitCode: { type: ["integer", "null"] }, signal: { type: ["string", "null"] },
          timedOut: { type: "boolean" }, timeoutSec: { type: "number" }, output: { type: "string" },
          truncated: { type: "boolean" }, droppedChars: { type: "integer" }, fullOutputPath: { type: "string" },
          processes: { type: "array", items: { type: "object" } },
        },
      },
      execute: async (params, ctx) => {
        const command = typeof params.command === "string" ? params.command.trim() : "";
        let id = String(params.id ?? "").trim();
        const action = String(params.action ?? "") || (command && !id ? "run" : undefined);
        if (!action) return failure("action is required unless command is provided without id");
        const timeoutSec = typeof params.timeoutSec === "number" ? params.timeoutSec : cfg.tools.processRunTimeoutSec;
        if (action === "run" || action === "start") {
          if (this.shutdown.signal.aborted) return failure("Process manager is stopping");
          if (!command) return failure("command is required");
          const givenCwd = typeof params.cwd === "string" && params.cwd.trim() ? params.cwd : undefined;
          const cwd = givenCwd ? path.resolve(ctx.workspace, expandHome(givenCwd)) : ctx.workspace;
          // Past retention, the full output streams to a spill file the result points to.
          const spill = () => piSpillPathSync(cfg.agent.stateDir, ctx.sessionId);
          if (action === "run") {
            const parents = ctx.signal ? [this.shutdown.signal, ctx.signal] : [this.shutdown.signal];
            const timer = deadline(timeoutSec, "Process", ...parents);
            try {
              const running = trackPending(this.foreground, runShell(command, cwd, timer.signal, {
                maxOutputChars: cfg.tools.processRetentionChars, killGraceMs: cfg.tools.killGraceMs, spill,
                envStrip: cfg.tools.childEnvStrip, input: typeof params.input === "string" ? params.input : undefined,
                captureStreams: false,
              }));
              // Full retained output (never sliced by a caller's tailChars) so d1 Shield sees all of it.
              const { exitCode, signal, output, truncated, droppedChars, fullOutputPath } = await running;
              const timedOut = timer.timedOut();
              const details = {
                exitCode, signal, timedOut, ...(timedOut && { timeoutSec }), output, truncated,
                ...(droppedChars > 0 && { droppedChars }), ...(fullOutputPath && { fullOutputPath }),
              };
              // Raw text for the model (no JSON escaping of the output); scripts get `structuredContent`.
              return { content: [{ type: "text", text: processResultText({ action, ...details }) }],
                details, structuredContent: { action, ...details } };
            } finally {
              timer.clear();
            }
          }
          const existing = processes.get(id);
          if (existing && existing.exitedAt === null) {
            return failure(`Process id already in use: ${id}`);
          }
          if (!fs.existsSync(cwd)) return failure(`Working directory does not exist: ${cwd}`);
          id ||= `proc_${++this.seq}_${Date.now().toString(36)}`;
          const { args, env } = loginShell(command, cfg.tools.childEnvStrip);
          const child = spawn("bash", args, { cwd, env, detached: process.platform !== "win32" });
          let close!: () => void;
          const closed = new Promise<void>((resolve) => { close = resolve; });
          const rec: ManagedProcess = {
            id,
            command,
            pid: child.pid,
            startedAt: Date.now(),
            exitedAt: null,
            exitCode: null,
            output: "",
            droppedChars: 0,
            child,
            closed,
            killGraceMs: cfg.tools.killGraceMs,
          };
          const appendOutput = (text: string) => appendProcessOutput(rec, text, cfg.tools.processRetentionChars, spill);
          child.stdout.setEncoding("utf8").on("data", appendOutput);
          child.stderr.setEncoding("utf8").on("data", appendOutput);
          const spawnError = new Promise<Error | undefined>((resolve) => {
            child.once("spawn", () => resolve(undefined));
            child.on("error", (err) => {
              appendOutput(`\n[process] ${err.message}\n`);
              resolve(err);
            });
          });
          child.stdin?.on("error", (err) => appendOutput(`\n[stdin] ${err.message}\n`));
          child.on("close", (code) => {
            // A shell can exit while a redirected background descendant still owns its group.
            rec.exitedAt = Date.now();
            rec.exitCode = code ?? -1;
            closeProcessOutput(rec);
            void stopProcess(rec, rec.killGraceMs, true)
              .catch((err: unknown) => appendOutput(`\n[process] ${String(err)}\n`)).finally(() => {
                rec.settled = true;
                close();
                this.evictExited(nonnegativeInteger(cfg.tools.maxExitedProcesses, 100));
              });
          });
          processes.set(id, rec);
          const error = await spawnError;
          if (error) {
            closeProcessOutput(rec);
            processes.delete(id);
            return failure(`Process failed to start: ${error.message}`);
          }
          return {
            content: [{ type: "text", text: JSON.stringify({ id, pid: rec.pid, cwd, command }) }],
            details: { id, pid: rec.pid },
            structuredContent: { action, id, pid: rec.pid, cwd, command, status: "started" },
          };
        }
        if (action === "list") {
          const list = Array.from(processes.values()).map((p) => ({
            id: p.id,
            pid: p.pid,
            command: p.command,
            running: p.exitedAt === null,
            exitCode: p.exitCode,
            startedAt: p.startedAt,
          }));
          return jsonResult(list, { structuredContent: { action, processes: list }, pretty: true });
        }
        const rec = processes.get(id);
        if (!rec) {
          return failure(`Process not found: ${id}`);
        }
        if (action === "wait") {
          if (!Number.isFinite(timeoutSec) || timeoutSec < 0) {
            return failure("timeoutSec must be a non-negative number");
          }
          let timedOut = false;
          if (rec.exitedAt === null) {
            const parents = ctx.signal ? [this.shutdown.signal, ctx.signal] : [this.shutdown.signal];
            const timer = deadline(timeoutSec, "Process wait", ...parents);
            try {
              if (timer.signal.aborted) {
                if (timer.timedOut()) timedOut = true;
                else timer.signal.throwIfAborted();
              } else {
                await new Promise<void>((resolve, reject) => {
                  const onAbort = () => {
                    if (timer.timedOut()) {
                      timedOut = true;
                      resolve();
                    } else {
                      reject(timer.signal.reason ?? new Error("Aborted"));
                    }
                  };
                  timer.signal.addEventListener("abort", onAbort, { once: true });
                  void rec.closed.then(() => {
                    timer.signal.removeEventListener("abort", onAbort);
                    resolve();
                  });
                });
              }
            } finally {
              timer.clear();
            }
          }
          const running = rec.exitedAt === null;
          timedOut = running && timedOut;
          // Full retained output (never sliced by a caller's tailChars) so d1 Shield sees all of it.
          const { droppedChars, fullOutputPath } = rec;
          const details = {
            id: rec.id, command: rec.command, running, exitCode: rec.exitCode, timedOut, ...(timedOut && { timeoutSec }),
            output: rec.output, truncated: droppedChars > 0,
            ...(droppedChars > 0 && { droppedChars }), ...(fullOutputPath && { fullOutputPath }),
          };
          return {
            content: [{ type: "text", text: processResultText({ action, ...details }) }],
            details,
            structuredContent: { action, ...details, status: running ? "running" : "exited" },
          };
        }
        if (action === "log") {
          const tailChars = parseOptionalTailChars(params.tailChars);
          if (tailChars === null) {
            return failure("tailChars must be a non-negative integer");
          }
          const limit = tailChars ?? nonnegativeInteger(cfg.tools.processLogTailChars, 0);
          const { output: snippet, droppedChars: sliceDropped } = sliceProcessOutput(rec.output, limit);
          const droppedChars = rec.droppedChars + sliceDropped;
          const truncated = droppedChars > 0;
          const details = {
            id: rec.id, command: rec.command, running: rec.exitedAt === null, exitCode: rec.exitCode, output: snippet, truncated,
            ...(droppedChars > 0 && { droppedChars }), ...(rec.fullOutputPath && { fullOutputPath: rec.fullOutputPath }),
          };
          return { content: [{ type: "text", text: processResultText({ action, ...details }) }],
            details, structuredContent: { action, ...details, status: details.running ? "running" : "exited" } };
        }
        if (action === "write") {
          const stdin = rec.child.stdin;
          if (!stdin?.writable || rec.exitedAt !== null) return failure(`Process stdin is closed: ${id}`);
          stdin.write(String(params.input ?? ""));
          return { content: [{ type: "text", text: `Sent input to ${id}` }],
            structuredContent: { action, id, status: "sent" } };
        }
        if (action === "kill") {
          if (rec.exitedAt === null) void stopProcess(rec, rec.killGraceMs).catch((err: unknown) => console.warn("[process kill]", err));
          const signal = rec.killGraceMs > 0 ? "SIGTERM" : "SIGKILL";
          return { content: [{ type: "text", text: `Sent ${signal} to ${id}` }],
            structuredContent: { action, id, status: "signaled", signal } };
        }
        return failure(`Unknown action: ${action}`);
      },
    };
  }
}

const textualApplicationTypes = new Set([
  "application/json", "application/xml", "application/javascript", "application/ecmascript",
  "application/x-www-form-urlencoded", "application/yaml", "application/x-yaml", "application/toml",
  "application/graphql", "application/sql", "application/x-ndjson",
]);

const pdfMagic = Buffer.from("%PDF-");

function isPdf(mediaType: string, data: Buffer): boolean {
  return mediaType === "application/pdf" || data.subarray(0, pdfMagic.length).equals(pdfMagic);
}

function downloadExtension(mediaType: string, data: Buffer, url: string): string {
  if (isPdf(mediaType, data)) return ".pdf";
  if (mediaType === "application/zip") return ".zip";
  const suffix = path.extname(new URL(url).pathname).toLowerCase();
  if (/^\.(avif|gif|heic|ico|jpe?g|png|svg|tiff?|webp|aac|flac|m4a|mp3|ogg|wav|m4v|mov|mp4|webm|pdf|zip)$/.test(suffix)) return suffix;
  return ".bin";
}

const namedHtmlEntities: Record<string, string> = Object.assign(Object.create(null), {
  amp: "&",
  lt: "<",
  gt: ">",
  quot: '"',
  apos: "'",
  nbsp: " ",
  mdash: "\u2014",
  ndash: "\u2013",
  rsquo: "\u2019",
  lsquo: "\u2018",
  rdquo: "\u201D",
  ldquo: "\u201C",
  hellip: "\u2026",
  copy: "\u00A9",
  reg: "\u00AE",
  trade: "\u2122",
});

function decodeHtmlEntities(input: string): string {
  return input.replace(/&(?:#(\d+)|#x([0-9a-f]+)|([a-z]+));/gi, (match, dec?: string, hex?: string, named?: string) => {
    const numeric = dec ?? hex;
    if (numeric !== undefined) {
      const code = Number.parseInt(numeric, dec === undefined ? 16 : 10);
      if (Number.isFinite(code) && code > 0 && code <= 0x10FFFF && !(code >= 0xD800 && code <= 0xDFFF)) {
        return String.fromCodePoint(code);
      }
      return match;
    }
    if (named !== undefined) {
      const key = named.toLowerCase();
      if (Object.hasOwn(namedHtmlEntities, key)) return namedHtmlEntities[key];
    }
    return match;
  });
}

function unwrapDuckDuckGoUrl(rawHref: string): string {
  const decodedHref = decodeHtmlEntities(rawHref).trim();
  let parsed: URL;
  try {
    parsed = decodedHref.startsWith("//")
      ? new URL(`https:${decodedHref}`)
      : decodedHref.startsWith("/")
        ? new URL(decodedHref, "https://duckduckgo.com")
        : new URL(decodedHref);
  } catch {
    return decodedHref;
  }
  const host = parsed.hostname.toLowerCase();
  if ((host === "duckduckgo.com" || host.endsWith(".duckduckgo.com")) && parsed.pathname === "/l/") {
    const target = parsed.searchParams.get("uddg");
    if (target) return target;
  }
  return decodedHref;
}

/** An HTML fragment as one line of decoded, tag-free text. */
function plainText(html: string): string {
  return decodeHtmlEntities(html.replace(/<[^>]+>/g, "")).replace(/\s+/g, " ").trim();
}

function isDuckDuckGoChallenge(html: string): boolean {
  return /anomaly-modal|anomaly\.js|challenge-form|bots use duckduckgo(?: too)?|complete the following challenge|confirm this search was made by a human|cc=botnet|g-recaptcha|h-captcha|cf-turnstile|<form\b[^>]*captcha|\b(?:id|class|name)\s*=\s*["'][^"']*captcha/i.test(html);
}

async function readResponseBytes(
  res: Response,
  maxBytes: number,
  signal: AbortSignal,
): Promise<{ ok: true; data: Buffer } | { ok: false; bytes: number }> {
  const contentLength = res.headers.get("content-length");
  if (maxBytes > 0 && contentLength) {
    const declared = Number(contentLength);
    if (Number.isFinite(declared) && declared > maxBytes) {
      await res.body?.cancel().catch(() => undefined);
      return { ok: false, bytes: declared };
    }
  }
  if (!res.body) {
    signal.throwIfAborted();
    const buf = Buffer.from(await res.arrayBuffer());
    if (maxBytes > 0 && buf.length > maxBytes) return { ok: false, bytes: buf.length };
    return { ok: true, data: buf };
  }
  const reader = res.body.getReader();
  const onAbort = () => { void reader.cancel(signal.reason).catch(() => undefined); };
  signal.addEventListener("abort", onAbort, { once: true });
  const chunks: Buffer[] = [];
  let total = 0;
  try {
    while (true) {
      signal.throwIfAborted();
      const { done, value } = await reader.read();
      if (done) break;
      if (!value || value.byteLength === 0) continue;
      total += value.byteLength;
      if (maxBytes > 0 && total > maxBytes) {
        await reader.cancel().catch(() => undefined);
        return { ok: false, bytes: total };
      }
      chunks.push(Buffer.from(value.buffer, value.byteOffset, value.byteLength));
    }
    signal.throwIfAborted();
    return { ok: true, data: Buffer.concat(chunks, total) };
  } finally {
    signal.removeEventListener("abort", onAbort);
    reader.releaseLock();
  }
}

function readableHtml(html: string): string {
  const tags = /<!--|<!doctype\b[^>]*>|<(\/?)([a-z][\w:-]*)\b[^<>]*>/gi;
  const skipped = /<\/(script|style|noscript|svg|nav|footer)\s*>/gi;
  const omit = new Set(["script", "style", "noscript", "svg", "nav", "footer"]);
  const block = /^(?:p|div|li|tr|section|article|main|aside|blockquote|pre|h[1-6]|br|hr)$/;
  const parts: string[] = [];
  let cursor = 0;
  for (let tag = tags.exec(html); tag; tag = tags.exec(html)) {
    parts.push(html.slice(cursor, tag.index));
    cursor = tags.lastIndex;
    if (tag[0] === "<!--") {
      const end = html.indexOf("-->", cursor);
      cursor = end < 0 ? html.length : end + 3;
    } else if (tag[2]) {
      const name = tag[2].toLowerCase();
      if (!tag[1] && omit.has(name) && !tag[0].endsWith("/>")) {
        skipped.lastIndex = cursor;
        let end = skipped.exec(html);
        while (end && end[1].toLowerCase() !== name) end = skipped.exec(html);
        cursor = end ? skipped.lastIndex : html.length;
      }
      parts.push(omit.has(name) || block.test(name) ? "\n" : " ");
    }
    tags.lastIndex = cursor;
  }
  return decodeHtmlEntities(parts.join("").concat(html.slice(cursor))).replace(/[ \t\f\v]+/g, " ")
    .replace(/ *\n */g, "\n").replace(/\n{3,}/g, "\n\n").trim();
}

export function createBuiltinTools(cfg: OodaConfig, processes: ProcessManager, pluginSkillDirs: readonly PluginSkillDir[] = []): HarnessTool[] {
  const skillFiles = () => walkSkillFiles([...cfg.agent.skillsDirs.map((dir) => ({ dir })), ...pluginSkillDirs]);
  const webFetchTool: HarnessTool = {
    name: "web_fetch",
    label: "Web Fetch",
    description: "Fetch readable text over HTTP(S), or save a binary/PDF response to disk and return its path.",
    parameters: { type: "object", required: ["url"], properties: {
      url: { type: "string" }, maxChars: { type: "number", description: "Maximum body characters; 0 keeps the full response." }, raw: rawOutput,
    } },
    outputSchema: {
      type: "object", required: ["ok", "url", "status", "contentType"], properties: {
        ok: { type: "boolean" }, blocked: { type: "boolean" },
        url: { type: "string" }, status: { type: "integer" }, contentType: { type: "string" },
        text: { type: "string" }, truncated: { type: "boolean" },
        binary: { type: "boolean" }, bytes: { type: "integer" }, savedPath: { type: "string" }, hint: { type: "string" },
      },
    },
    async execute(params, ctx) {
      const url = String(params.url);
      const timer = deadline(cfg.tools.webFetchTimeoutSec, "Web fetch", ...(ctx.signal ? [ctx.signal] : []));
      try {
        const res = await fetch(url, { headers: { "user-agent": "ooda-harness/0.1" }, signal: timer.signal });
        const contentType = res.headers.get("content-type") ?? "";
        const mediaType = contentType.split(";", 1)[0].trim().toLowerCase();
        const response = { ok: res.ok, status: res.status, url, contentType,
          ...(!res.ok && { blocked: [401, 403, 429].includes(res.status) }) };
        const maxDownloadBytes = cfg.tools.webFetchMaxDownloadBytes ?? 10_485_760;
        const bodyResult = await readResponseBytes(res, maxDownloadBytes, timer.signal);
        if (!bodyResult.ok) {
          return failure(
            `Web fetch response exceeded webFetchMaxDownloadBytes (${bodyResult.bytes} > ${maxDownloadBytes} bytes). ` +
            `Increase tools.webFetchMaxDownloadBytes or set it to 0 for unlimited.`,
          );
        }
        const { data } = bodyResult;
        const textual = !mediaType || mediaType.startsWith("text/") || mediaType.endsWith("+json")
          || mediaType.endsWith("+xml") || textualApplicationTypes.has(mediaType);
        let raw: string | undefined;
        if (textual && !isPdf(mediaType, data) && !data.includes(0)) {
          try {
            raw = new TextDecoder("utf-8", { fatal: !mediaType }).decode(data);
          } catch { /* Without a media type, invalid UTF-8 is a download. */ }
        }
        if (raw === undefined) {
          const extension = downloadExtension(mediaType, data, res.url || url);
          const dir = path.resolve(cfg.agent.stateDir, "downloads");
          await fs.promises.mkdir(dir, { recursive: true, mode: 0o700 });
          if (!(await fs.promises.lstat(dir)).isDirectory()) return failure("Unsafe downloads directory");
          const savedPath = path.join(dir, randomUUID() + extension);
          await writeAtomic(savedPath, data, 0o600, timer.signal);
          const summary = { ...response, binary: true, bytes: data.length, savedPath,
            hint: "Use process to inspect the download (e.g. pdftotext for PDFs or Python for other formats)." };
          return jsonResult(summary, { structuredContent: summary, isError: !res.ok });
        }
        const body = mediaType === "text/html" ? readableHtml(raw) : raw;
        const challengeHeader = Boolean(
          res.headers.get("x-amzn-waf-action") ||
          res.headers.get("cf-mitigated") ||
          res.headers.get("x-datadome") ||
          res.headers.get("x-sucuri-block"),
        );
        const rawTrimmed = raw.trim();
        const htmlChallenge = mediaType === "text/html" && rawTrimmed.length > 0 &&
          /(?:aws-waf-captcha|cf-browser-verification|challenge-platform|just a moment\.\.\.|enable javascript and cookies to continue|verify you are human)/iu.test(raw);
        if (challengeHeader || htmlChallenge) {
          const hint = "Response appears to be a bot/WAF challenge page; try fetching via process (curl) or browser tools.";
          return {
            content: [{ type: "text", text: `HTTP ${res.status} (${contentType}) [blocked: ${hint}]\n\n${body.slice(0, 500)}` }],
            structuredContent: { ...response, ok: false, blocked: true, text: body.slice(0, 500), truncated: body.length > 500, hint },
            isError: true,
          };
        }
        if (res.status === 202 && rawTrimmed.length === 0) {
          const hint = "Received HTTP 202 with an empty body (commonly a bot/WAF challenge or unready async endpoint); retry or fetch via process (curl).";
          return {
            content: [{ type: "text", text: `HTTP 202 (${contentType}) [empty response: ${hint}]` }],
            structuredContent: { ...response, ok: false, text: "", truncated: false, hint },
            isError: false,
          };
        }
        const emptyHtmlHint = mediaType === "text/html" && rawTrimmed.length > 0 && body.trim().length === 0
          ? "HTML response contained no readable text (likely JS-rendered or challenge shell); try browser tools or process (curl)."
          : undefined;
        const maxChars = typeof params.maxChars === "number" && params.maxChars >= 0 ? params.maxChars : cfg.tools.webFetchMaxChars;
        const truncated = maxChars > 0 && body.length > maxChars;
        const text = truncated ? body.slice(0, maxChars) : body;
        return {
          content: [{ type: "text", text: `HTTP ${res.status} (${contentType})${emptyHtmlHint ? ` [${emptyHtmlHint}]` : ""}\n\n${text}${truncated
            ? `\n\n[truncated: kept ${maxChars} of ${body.length} chars; pass a larger maxChars (0 = unlimited) for more]` : ""}` }],
          structuredContent: { ...response, text, truncated, ...(emptyHtmlHint ? { hint: emptyHtmlHint } : {}) },
          isError: !res.ok,
        };
      } finally {
        timer.clear();
      }
    },
  };

  const webSearchTool: HarnessTool = {
    name: "web_search",
    label: "Web Search",
    description: "Search the web using Brave Search API (BRAVE_API_KEY) or DuckDuckGo HTML fallback.",
    parameters: { type: "object", required: ["query"], properties: { query: { type: "string" }, count: { type: "number" } } },
    outputSchema: {
      type: "object", required: ["query", "count", "results"], properties: {
        query: { type: "string" }, count: { type: "integer" },
        results: { type: "array", items: {
          type: "object", required: ["title", "url", "snippet"], properties: {
            title: { type: "string" }, url: { type: "string" }, snippet: { type: "string" },
          },
        } },
      },
    },
    async execute(params, ctx) {
      const query = String(params.query ?? "").trim();
      if (!query) return failure("query is required");
      const { webSearchDefaultCount, webSearchMaxCount } = cfg.tools;
      const requested = nonnegativeInteger(params.count, webSearchDefaultCount);
      const count = webSearchMaxCount ? Math.min(requested || webSearchMaxCount, webSearchMaxCount) : requested;
      const braveKey = process.env.BRAVE_API_KEY;
      const timeoutSec = cfg.tools.webSearchTimeoutSec ?? 15;
      const timer = deadline(timeoutSec, "Web search", ...(ctx.signal ? [ctx.signal] : []));
      try {
        if (braveKey) {
          const u = new URL("https://api.search.brave.com/res/v1/web/search");
          u.searchParams.set("q", query);
          // Brave's single-request API maximum is 20, independent of the local ceiling.
          const braveCount = Math.min(count || 20, 20);
          u.searchParams.set("count", String(braveCount));
          const res = await fetch(u, {
            headers: { Accept: "application/json", "X-Subscription-Token": braveKey },
            signal: timer.signal,
          });
          if (!res.ok) return failure(`Brave search error: HTTP ${res.status}`);
          const json = (await res.json()) as {
            web?: { results?: Array<{ title?: string; url?: string; description?: string }> };
          };
          const rows = (json.web?.results ?? []).slice(0, braveCount);
          const results = rows.map(({ title, url, description }) => ({ title: title ?? "", url: url ?? "", snippet: description ?? "" }));
          const items = rows.map((r, i) => `${i + 1}. ${r.title}\n   ${r.url}\n   ${r.description ?? ""}`);
          return { content: [{ type: "text", text: items.join("\n\n") || "No results." }],
            structuredContent: { query, count: results.length, results } };
        }
        const u = new URL("https://html.duckduckgo.com/html/");
        u.searchParams.set("q", query);
        const res = await fetch(u, {
          headers: { "user-agent": "Mozilla/5.0 ooda-harness/0.1" },
          signal: timer.signal,
        });
        if (!res.ok || res.status === 202) {
          await res.body?.cancel().catch(() => undefined);
          return failure(
            res.status === 202 || res.status === 403 || res.status === 429
              ? `DuckDuckGo search rate-limited / HTTP ${res.status}`
              : `DuckDuckGo search error: HTTP ${res.status}`,
          );
        }
        const html = await res.text();
        const anchorMatches = [...html.matchAll(/<a\b([^>]*\bclass="[^"]*\bresult__a\b[^"]*"[^>]*)>([\s\S]*?)<\/a>/gi)];
        const parsedResults: Array<{ title: string; url: string; snippet: string }> = [];
        for (let i = 0; i < anchorMatches.length; i++) {
          if (count && parsedResults.length >= count) break;
          const m = anchorMatches[i];
          const hrefMatch = /\bhref="([^"]+)"/i.exec(m[1]);
          if (!hrefMatch) continue;
          const title = plainText(m[2]);
          const url = unwrapDuckDuckGoUrl(hrefMatch[1]);
          const blockStart = (m.index ?? 0) + m[0].length;
          const blockEnd = anchorMatches[i + 1]?.index ?? html.length;
          const block = html.slice(blockStart, blockEnd);
          const snippetMatch = /<(?:a|div|span)\b[^>]*\bclass="[^"]*\bresult__snippet\b[^"]*"[^>]*>([\s\S]*?)<\/(?:a|div|span)>/i.exec(block);
          const snippet = snippetMatch ? plainText(snippetMatch[1]) : "";
          parsedResults.push({ title, url, snippet });
        }
        if (parsedResults.length === 0 && isDuckDuckGoChallenge(html)) {
          return failure(`DuckDuckGo search rate-limited / HTTP ${res.status} (captcha/bot challenge)`);
        }
        const lines = parsedResults.map(({ title, url, snippet }, i) =>
          snippet ? `${i + 1}. ${title}\n   ${url}\n   ${snippet}` : `${i + 1}. ${title}\n   ${url}`);
        return { content: [{ type: "text", text: lines.join("\n\n") || "No results found." }],
          structuredContent: { query, count: parsedResults.length, results: parsedResults } };
      } catch (error) {
        if (timer.timedOut()) return failure(`Web search timed out after ${timeoutSec}s`);
        throw error;
      } finally {
        timer.clear();
      }
    },
  };

  const skillsSearchTool: HarnessTool = {
    name: "skills_search",
    label: "Search Skills",
    readOnly: true,
    description: "List or search installed SKILL.md files, including each file's last modification time.",
    parameters: { type: "object", properties: { query: { type: "string" } } },
    async execute(params) {
      const query = String(params.query ?? "").trim().toLowerCase();
      const match = findExactSkill(skillFiles(), query);
      if (match.exact) return jsonResult([match.exact]);
      const tokens = [...new Set(tokenizeSkillText(query))];
      const ranked = [];
      for (const { summary, descriptionWords, bodyWords } of match.skills) {
        const { name, description, updatedAt } = summary;
        if (!tokens.length) {
          ranked.push({ summary: { name, description, updatedAt }, coverage: 0, specificity: 0 });
          continue;
        }
        const fields = [uniqueSortedWords(name), descriptionWords, bodyWords];
        let coverage = 0;
        let specificity = 0;
        for (const token of tokens) {
          const index = fields.findIndex((words) => hasSortedWordPrefix(words, token));
          if (index === -1) continue;
          coverage++;
          specificity += fields.length - index;
        }
        ranked.push({ summary, coverage, specificity });
      }
      const filtered = tokens.length ? ranked.filter(({ coverage }) => coverage > 0)
        .sort((a, b) => b.coverage - a.coverage || b.specificity - a.specificity) : ranked;
      return jsonResult(filtered.map(({ summary }) => summary));
    },
  };

  const skillsReadTool: HarnessTool = {
    name: "skills_read",
    label: "Read Skill",
    readOnly: true,
    description: "Read the full contents of a skill's SKILL.md by name.",
    parameters: { type: "object", required: ["name"], properties: { name: { type: "string" } } },
    async execute(params) {
      const target = String(params.name ?? "").trim();
      for (const { name, resolved } of skillFiles()) {
        if (name !== target) continue;
        return {
          content: [{ type: "text", text: fs.readFileSync(resolved, "utf8") }],
          details: { skillName: name, skillPath: resolved },
        };
      }
      return failure(`Skill not found: ${target}`);
    },
  };

  return [processes.tool(cfg), ...createFileTools(cfg.tools), webFetchTool, webSearchTool, skillsSearchTool, skillsReadTool];
}
