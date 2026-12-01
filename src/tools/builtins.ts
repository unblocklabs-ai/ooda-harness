import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { Type } from "typebox";
import type { HarnessTool, OodaConfig } from "../types.ts";

interface ManagedProcess {
  id: string;
  command: string;
  cwd: string;
  pid: number | undefined;
  startedAt: number;
  exitedAt: number | null;
  exitCode: number | null;
  output: string;
  child: ChildProcess;
}

const processes = new Map<string, ManagedProcess>();
let procSeq = 0;

function appendOutput(proc: ManagedProcess, chunk: Buffer | string): void {
  proc.output += chunk.toString();
  // Keep last 512 KB in memory per background process to prevent unbounded OOM
  if (proc.output.length > 512_000) {
    proc.output = proc.output.slice(-512_000);
  }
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

export function createBuiltinTools(cfg: OodaConfig): HarnessTool[] {
  const processTool: HarnessTool = {
    name: "process",
    label: "Process Manager",
    description:
      "Start, poll, inspect logs, send stdin, list, or kill long-running background shell processes.",
    parameters: Type.Object({
      action: Type.Union([
        Type.Literal("start"),
        Type.Literal("list"),
        Type.Literal("log"),
        Type.Literal("write"),
        Type.Literal("kill"),
      ]),
      id: Type.Optional(Type.String()),
      command: Type.Optional(Type.String()),
      cwd: Type.Optional(Type.String()),
      input: Type.Optional(Type.String()),
      tailChars: Type.Optional(Type.Number()),
    }),
    async execute(params, ctx) {
      const action = String(params.action);
      if (action === "start") {
        const command = String(params.command ?? "").trim();
        if (!command) {
          return { content: [{ type: "text", text: "command is required" }], isError: true };
        }
        const cwd = params.cwd ? path.resolve(ctx.workspace, String(params.cwd)) : ctx.workspace;
        const id = `proc_${++procSeq}_${Date.now().toString(36)}`;
        const child = spawn("bash", ["-lc", command], { cwd, env: process.env });
        const rec: ManagedProcess = {
          id,
          command,
          cwd,
          pid: child.pid,
          startedAt: Date.now(),
          exitedAt: null,
          exitCode: null,
          output: "",
          child,
        };
        child.stdout.on("data", (d) => appendOutput(rec, d));
        child.stderr.on("data", (d) => appendOutput(rec, d));
        child.on("close", (code) => {
          rec.exitedAt = Date.now();
          rec.exitCode = code ?? -1;
        });
        processes.set(id, rec);
        return {
          content: [{ type: "text", text: JSON.stringify({ id, pid: rec.pid, cwd, command }) }],
          details: { id, pid: rec.pid },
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
        return { content: [{ type: "text", text: JSON.stringify(list, null, 2) }] };
      }
      const id = String(params.id ?? "");
      const rec = processes.get(id);
      if (!rec) {
        return { content: [{ type: "text", text: `Process not found: ${id}` }], isError: true };
      }
      if (action === "log") {
        const tail = typeof params.tailChars === "number" && params.tailChars > 0 ? params.tailChars : 16_000;
        const snippet = rec.output.slice(-tail);
        return {
          content: [
            {
              type: "text",
              text: JSON.stringify(
                { id: rec.id, running: rec.exitedAt === null, exitCode: rec.exitCode, output: snippet },
                null,
                2,
              ),
            },
          ],
        };
      }
      if (action === "write") {
        rec.child.stdin?.write(String(params.input ?? ""));
        return { content: [{ type: "text", text: `Sent input to ${id}` }] };
      }
      if (action === "kill") {
        rec.child.kill("SIGTERM");
        return { content: [{ type: "text", text: `Sent SIGTERM to ${id}` }] };
      }
      return { content: [{ type: "text", text: `Unknown action: ${action}` }], isError: true };
    },
  };

  const webFetchTool: HarnessTool = {
    name: "web_fetch",
    label: "Web Fetch",
    description: "Fetch a URL over HTTP(S) and return readable text or raw response body.",
    parameters: Type.Object({
      url: Type.String(),
      maxChars: Type.Optional(Type.Number()),
    }),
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
          .replace(/<script[\s\S]*?<\/script>/gi, " ")
          .replace(/<style[\s\S]*?<\/style>/gi, " ")
          .replace(/<[^>]+>/g, " ")
          .replace(/\s+/g, " ")
          .trim();
      }
      const maxChars = typeof params.maxChars === "number" && params.maxChars > 0 ? params.maxChars : 40_000;
      const truncated = body.length > maxChars ? `${body.slice(0, maxChars)}\n...[truncated]` : body;
      return {
        content: [{ type: "text", text: `HTTP ${res.status} (${contentType})\n\n${truncated}` }],
        isError: !res.ok,
      };
    },
  };

  const webSearchTool: HarnessTool = {
    name: "web_search",
    label: "Web Search",
    description: "Search the web using Brave Search API (BRAVE_API_KEY) or DuckDuckGo HTML fallback.",
    parameters: Type.Object({
      query: Type.String(),
      count: Type.Optional(Type.Number()),
    }),
    async execute(params, ctx) {
      const query = String(params.query ?? "").trim();
      const count = typeof params.count === "number" && params.count > 0 ? Math.min(params.count, 20) : 8;
      const braveKey = process.env.BRAVE_API_KEY;
      if (braveKey) {
        const u = new URL("https://api.search.brave.com/res/v1/web/search");
        u.searchParams.set("q", query);
        u.searchParams.set("count", String(count));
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
        const items = (json.web?.results ?? []).map((r, i) => `${i + 1}. ${r.title}\n   ${r.url}\n   ${r.description ?? ""}`);
        return { content: [{ type: "text", text: items.join("\n\n") || "No results." }] };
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
        count,
      );
      const lines = matches.map((m, i) => {
        const title = m[2].replace(/<[^>]+>/g, "").trim();
        return `${i + 1}. ${title}\n   ${m[1]}`;
      });
      return { content: [{ type: "text", text: lines.join("\n\n") || "No results found." }] };
    },
  };

  const skillsSearchTool: HarnessTool = {
    name: "skills_search",
    label: "Search Skills",
    description: "List or search installed SKILL.md files across configured skill directories.",
    parameters: Type.Object({
      query: Type.Optional(Type.String()),
    }),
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
    parameters: Type.Object({
      name: Type.String(),
    }),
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

  return [processTool, webFetchTool, webSearchTool, skillsSearchTool, skillsReadTool];
}
