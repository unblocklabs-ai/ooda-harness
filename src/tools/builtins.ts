import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { deadline, runShell, signalProcessGroup } from "./shell.ts";
import type { HarnessTool, OodaConfig, ToolExecutionResult } from "../types.ts";

interface ManagedProcess {
  id: string;
  command: string;
  pid: number | undefined;
  startedAt: number;
  exitedAt: number | null;
  exitCode: number | null;
  output: string;
  child: ChildProcess;
  closed: Promise<void>;
}

function signalProcess(rec: ManagedProcess, signal: NodeJS.Signals): void {
  if (rec.exitedAt === null) signalProcessGroup(rec.child, signal);
}

function failure(text: string): ToolExecutionResult {
  return { content: [{ type: "text", text }], isError: true };
}

function walkSkillFiles(dirs: string[]): Array<{ name: string; file: string; description: string }> {
  const results: Array<{ name: string; file: string; description: string }> = [];
  const seen = new Set<string>();
  for (const root of dirs) {
    if (!fs.existsSync(root)) continue;
    const entries = fs.readdirSync(root, { withFileTypes: true });
    for (const entry of entries) {
      if (!entry.isDirectory()) continue;
      const skillFile = path.join(root, entry.name, "SKILL.md");
      if (!fs.existsSync(skillFile) || seen.has(entry.name)) continue;
      seen.add(entry.name);
      const head = fs.readFileSync(skillFile, "utf8").slice(0, 1200);
      const descMatch = head.match(/^description:\s*(.+)$/m);
      results.push({
        name: entry.name,
        file: skillFile,
        description: descMatch ? descMatch[1].trim() : "",
      });
    }
  }
  return results;
}

export class ProcessManager {
  private readonly processes = new Map<string, ManagedProcess>();
  private readonly foreground = new Set<Promise<unknown>>();
  private seq = 0;
  private readonly shutdown = new AbortController();

  async stop(): Promise<void> {
    this.shutdown.abort(new Error("Process manager is stopping"));
    await Promise.allSettled(this.foreground);
    await Promise.all([...this.processes.values()].map(async (rec) => {
      signalProcess(rec, "SIGKILL");
      await rec.closed;
    }));
    this.processes.clear();
  }

  tool(cfg: OodaConfig): HarnessTool {
    const processes = this.processes;
    return {
      name: "process",
      label: "Process Manager",
      description:
        "Run a shell command and wait for its result (run), or start, inspect, write to, list, or kill background processes.",
      parameters: {
        type: "object", required: ["action"], properties: {
          action: { type: "string", enum: ["run", "start", "list", "log", "write", "kill"] },
          id: { type: "string" }, command: { type: "string" }, cwd: { type: "string" },
          input: { type: "string" }, tailChars: { type: "number" },
          timeoutSec: { type: "number", minimum: 0, maximum: 2_147_483.647, description: "Run timeout in seconds (default 30; 0 = unlimited)." },
        },
      },
      outputSchema: {
        type: "object", required: ["action"], properties: {
          action: { type: "string" }, id: { type: "string" }, status: { type: "string" },
          pid: { type: "integer" }, cwd: { type: "string" }, command: { type: "string" }, running: { type: "boolean" },
          exitCode: { type: ["integer", "null"] }, signal: { type: ["string", "null"] },
          timedOut: { type: "boolean" }, output: { type: "string" },
          processes: { type: "array", items: { type: "object" } },
        },
      },
      execute: async (params, ctx) => {
        const action = String(params.action);
        if (action === "run" || action === "start") {
          if (this.shutdown.signal.aborted) return failure("Process manager is stopping");
          const command = String(params.command ?? "").trim();
          if (!command) return failure("command is required");
          const givenCwd = typeof params.cwd === "string" && params.cwd.trim() ? params.cwd : undefined;
          const cwd = givenCwd ? path.resolve(ctx.workspace, givenCwd) : ctx.workspace;
          if (action === "run") {
            const parents = ctx.signal ? [this.shutdown.signal, ctx.signal] : [this.shutdown.signal];
            const timer = deadline(typeof params.timeoutSec === "number" ? params.timeoutSec : 30, "Process", ...parents);
            try {
              const running = runShell(command, cwd, timer.signal, cfg.tools.processRetentionChars);
              this.foreground.add(running);
              void running.then(() => this.foreground.delete(running), () => this.foreground.delete(running));
              const { exitCode, signal, output } = await running;
              const details = { exitCode, signal, timedOut: timer.timedOut(), output };
              return { content: [{ type: "text", text: JSON.stringify(details) }], details,
                structuredContent: { action, ...details } };
            } finally {
              timer.clear();
            }
          }
          const id = `proc_${++this.seq}_${Date.now().toString(36)}`;
          const child = spawn("bash", ["-lc", command], { cwd, env: process.env, detached: process.platform !== "win32" });
          const closed = new Promise<void>((resolve) => child.once("close", () => resolve()));
          const rec: ManagedProcess = {
            id,
            command,
            pid: child.pid,
            startedAt: Date.now(),
            exitedAt: null,
            exitCode: null,
            output: "",
            child,
            closed,
          };
          const appendOutput = (text: string) => {
            rec.output += text;
            // Retention is measured in UTF-16 code units; zero keeps all output.
            const max = cfg.tools.processRetentionChars;
            if (max > 0 && rec.output.length > max) rec.output = rec.output.slice(-max);
          };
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
            try { signalProcess(rec, "SIGKILL"); }
            catch (err) { appendOutput(`\n[process] ${String(err)}\n`); }
            rec.exitedAt = Date.now();
            rec.exitCode = code ?? -1;
          });
          processes.set(id, rec);
          const error = await spawnError;
          if (error) {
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
          return { content: [{ type: "text", text: JSON.stringify(list, null, 2) }],
            structuredContent: { action, processes: list } };
        }
        const id = String(params.id ?? "").trim();
        const rec = processes.get(id);
        if (!rec) {
          return failure(`Process not found: ${id}`);
        }
        if (action === "log") {
          const tail = typeof params.tailChars === "number" && Number.isSafeInteger(params.tailChars) && params.tailChars >= 0
            ? params.tailChars : 16_000;
          const snippet = tail ? rec.output.slice(-tail) : rec.output;
          const details = { id: rec.id, running: rec.exitedAt === null, exitCode: rec.exitCode, output: snippet };
          return {
            content: [{ type: "text", text: JSON.stringify(details, null, 2) }],
            structuredContent: { action, ...details, status: details.running ? "running" : "exited" },
          };
        }
        if (action === "write") {
          const stdin = rec.child.stdin;
          if (!stdin?.writable || rec.exitedAt !== null) return failure(`Process stdin is closed: ${id}`);
          stdin.write(String(params.input ?? ""));
          return { content: [{ type: "text", text: `Sent input to ${id}` }],
            structuredContent: { action, id, status: "sent" } };
        }
        if (action === "kill") {
          signalProcess(rec, "SIGTERM");
          return { content: [{ type: "text", text: `Sent SIGTERM to ${id}` }],
            structuredContent: { action, id, status: "signaled", signal: "SIGTERM" } };
        }
        return failure(`Unknown action: ${action}`);
      },
    };
  }
}

export function createBuiltinTools(cfg: OodaConfig, processes: ProcessManager): HarnessTool[] {
  const webFetchTool: HarnessTool = {
    name: "web_fetch",
    label: "Web Fetch",
    description: "Fetch a URL over HTTP(S) and return readable text or raw response body.",
    parameters: { type: "object", required: ["url"], properties: {
      url: { type: "string" }, maxChars: { type: "number", description: "Maximum body characters; 0 keeps the full response." },
    } },
    outputSchema: {
      type: "object", required: ["url", "status", "contentType", "text", "truncated"], properties: {
        url: { type: "string" }, status: { type: "integer" }, contentType: { type: "string" },
        text: { type: "string" }, truncated: { type: "boolean" },
      },
    },
    async execute(params, ctx) {
      const url = String(params.url);
      const res = await fetch(url, {
        headers: { "user-agent": "ooda-harness/0.1" },
        signal: ctx.signal,
      });
      const contentType = res.headers.get("content-type") ?? "";
      let body = await res.text();
      if (contentType.includes("text/html")) {
        body = body
          .replace(/<(script|style|noscript|svg|nav|header|footer)\b[\s\S]*?<\/\1>/gi, "\n")
          .replace(/<\/?(?:p|div|li|tr|section|article|main|aside|blockquote|pre|h[1-6]|br|hr)\b[^>]*>/gi, "\n")
          .replace(/<[^>]+>/g, " ")
          .replace(/[ \t\f\v]+/g, " ")
          .replace(/ *\n */g, "\n")
          .replace(/\n{3,}/g, "\n\n")
          .trim();
      }
      const maxChars = typeof params.maxChars === "number" && params.maxChars >= 0 ? params.maxChars : 40_000;
      const truncated = maxChars > 0 && body.length > maxChars;
      const text = truncated ? body.slice(0, maxChars) : body;
      return {
        content: [{ type: "text", text: `HTTP ${res.status} (${contentType})\n\n${text}${truncated ? "\n...[truncated]" : ""}` }],
        structuredContent: { url, status: res.status, contentType, text, truncated },
        isError: !res.ok,
      };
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
      const requested = typeof params.count === "number" && Number.isSafeInteger(params.count) && params.count >= 0
        ? params.count : webSearchDefaultCount;
      const count = webSearchMaxCount ? Math.min(requested || webSearchMaxCount, webSearchMaxCount) : requested;
      const braveKey = process.env.BRAVE_API_KEY;
      if (braveKey) {
        const u = new URL("https://api.search.brave.com/res/v1/web/search");
        u.searchParams.set("q", query);
        // Brave's single-request API maximum is 20, independent of the local ceiling.
        const braveCount = Math.min(count || 20, 20);
        u.searchParams.set("count", String(braveCount));
        const res = await fetch(u, {
          headers: { Accept: "application/json", "X-Subscription-Token": braveKey },
          signal: ctx.signal,
        });
        if (!res.ok) {
          return {
            content: [{ type: "text", text: `Brave search error: HTTP ${res.status}` }],
            isError: true,
          };
        }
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
        signal: ctx.signal,
      });
      const html = await res.text();
      const matches = [...html.matchAll(/<a[^>]+class="result__a"[^>]+href="([^"]+)"[^>]*>([\s\S]*?)<\/a>/gi)].slice(
        0,
        count || undefined,
      );
      const results = matches.map((m) => ({ title: m[2].replace(/<[^>]+>/g, "").trim(), url: m[1], snippet: "" }));
      const lines = results.map(({ title, url }, i) => `${i + 1}. ${title}\n   ${url}`);
      return { content: [{ type: "text", text: lines.join("\n\n") || "No results found." }],
        structuredContent: { query, count: results.length, results } };
    },
  };

  const skillsSearchTool: HarnessTool = {
    name: "skills_search",
    label: "Search Skills",
    description: "List or search installed SKILL.md files across configured skill directories.",
    parameters: { type: "object", properties: { query: { type: "string" } } },
    async execute(params) {
      const q = String(params.query ?? "").toLowerCase().trim();
      const all = walkSkillFiles(cfg.agent.skillsDirs);
      const filtered = q
        ? all.filter((s) => s.name.toLowerCase().includes(q) || s.description.toLowerCase().includes(q))
        : all;
      return {
        content: [{ type: "text", text: JSON.stringify(filtered, null, 2) }],
      };
    },
  };

  const skillsReadTool: HarnessTool = {
    name: "skills_read",
    label: "Read Skill",
    description: "Read the full contents of a skill's SKILL.md by name.",
    parameters: { type: "object", required: ["name"], properties: { name: { type: "string" } } },
    async execute(params) {
      const target = String(params.name ?? "").trim();
      const found = walkSkillFiles(cfg.agent.skillsDirs).find((s) => s.name === target);
      if (!found) {
        return { content: [{ type: "text", text: `Skill not found: ${target}` }], isError: true };
      }
      return {
        content: [{ type: "text", text: fs.readFileSync(found.file, "utf8") }],
      };
    },
  };

  return [processes.tool(cfg), webFetchTool, webSearchTool, skillsSearchTool, skillsReadTool];
}
