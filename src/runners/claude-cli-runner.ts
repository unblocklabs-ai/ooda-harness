import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { lstat, realpath } from "node:fs/promises";
import { dirname, isAbsolute, relative, resolve, sep } from "node:path";
import { createInterface } from "node:readline";
import type { StateDb } from "../store/db.ts";
import type { ToolRegistry } from "../tools/registry.ts";
import type { OodaConfig, TurnRequest, TurnResult, TurnRunner } from "../types.ts";
import { HARNESS_MCP_NAME, startMcpBridge, wireTools } from "./mcp-bridge.ts";

function object(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

async function workspaceTool(name: string, input: Record<string, unknown>, workspace: string): Promise<boolean> {
  const location = (() => {
    switch (name) {
      case "Read": case "Write": case "Edit": case "MultiEdit": return input.file_path;
      case "NotebookEdit": return input.notebook_path;
      case "Glob": case "Grep": {
        const pattern = name === "Glob" ? input.pattern : input.glob;
        if (typeof pattern === "string" && (isAbsolute(pattern) || pattern.includes(".."))) return undefined;
        return input.path ?? ".";
      }
      default: return undefined;
    }
  })();
  if (typeof location !== "string" || !location || location.split(/[\\/]/).includes("..")) return false;
  try {
    const root = await realpath(workspace);
    for (let candidate = resolve(workspace, location); ; candidate = dirname(candidate)) {
      try {
        const rel = relative(root, await realpath(candidate));
        return rel !== ".." && !rel.startsWith(`..${sep}`) && !isAbsolute(rel);
      } catch (err) {
        if (object(err).code !== "ENOENT" || dirname(candidate) === candidate) return false;
        // A dangling symlink is not a new workspace path.
        try {
          await lstat(candidate);
          return false;
        } catch (statError) {
          if (object(statError).code !== "ENOENT") return false;
        }
      }
    }
  } catch {
    return false;
  }
}

interface ActiveTurn {
  controller: AbortController;
  signal: AbortSignal;
  done: Promise<TurnResult>;
}

export class ClaudeCliRunner implements TurnRunner {
  readonly kind = "claude-cli";
  private readonly active = new Map<string, ActiveTurn>();
  private readonly queuedSteers = new Map<string, string[]>();
  private disposed = false;

  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly tools: ToolRegistry;

  constructor(cfg: OodaConfig, db: StateDb, tools: ToolRegistry) {
    this.cfg = cfg;
    this.db = db;
    this.tools = tools;
  }

  async runTurn(req: TurnRequest): Promise<TurnResult> {
    if (this.disposed) throw new Error("Claude CLI runner is disposed");
    if (this.active.has(req.sessionId)) throw new Error(`Claude turn already active for ${req.sessionId}`);
    const controller = new AbortController();
    const signal = req.signal ? AbortSignal.any([req.signal, controller.signal]) : controller.signal;
    const done = this.execute(req, signal);
    this.active.set(req.sessionId, { controller, signal, done });
    try {
      return await done;
    } finally {
      if (signal.aborted) this.queuedSteers.delete(req.sessionId);
      this.active.delete(req.sessionId);
    }
  }

  private async execute(req: TurnRequest, signal: AbortSignal): Promise<TurnResult> {
    const started = Date.now();
    const config = this.cfg.runtime.claudeCli;
    const workspace = this.cfg.agent.workspace;
    const model = req.model ?? config.model;
    const record = this.db.getSessionById(req.sessionId);
    if (!record) throw new Error(`Unknown session: ${req.sessionId}`);
    let nativeSessionId = record.backend === this.kind ? record.nativeSessionId ?? undefined : undefined;
    let text = "";
    let usage: TurnResult["usage"];
    const result = (): TurnResult => ({
      runId: req.runId, sessionId: req.sessionId, backend: this.kind, model, text, usage, nativeSessionId,
      durationMs: Date.now() - started, ...(signal.aborted && { aborted: true }),
    });
    if (signal.aborted) return result();
    const tools = wireTools(this.tools);
    const bridge = await startMcpBridge(tools, {
      sessionId: req.sessionId, conversationKey: req.conversationKey, runId: req.runId,
      principal: req.principal, workspace, signal,
    });
    try {
      const mcpConfig = await bridge.writeClaudeMcpConfigFile();
      if (signal.aborted) return result();
      const child = spawn(config.command, [
        "--print", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
        "--include-partial-messages", "--replay-user-messages", "--permission-prompt-tool", "stdio",
        "--permission-mode", config.permissionMode, "--model", model,
        ...(nativeSessionId ? ["--resume", nativeSessionId] : ["--session-id", randomUUID()]),
        ...(config.extraArgs ?? []), "--strict-mcp-config", "--mcp-config", mcpConfig,
      ], {
        cwd: workspace, stdio: "pipe", detached: process.platform !== "win32",
        env: { ...process.env, ...(config.configDir && { CLAUDE_CONFIG_DIR: config.configDir }) },
      });
      const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
      const closed = new Promise<void>((resolveClose) => child.once("close", () => resolveClose()));
      const kill = (sig: NodeJS.Signals): void => {
        if (child.pid && process.platform !== "win32") {
          try { process.kill(-child.pid, sig); } catch (err) { if (object(err).code !== "ESRCH") child.kill(sig); }
        } else child.kill(sig);
      };
      const write = (value: unknown) => child.stdin.write(`${JSON.stringify(value)}\n`);
      const initializeId = randomUUID();
      const toolStarts = new Map<string, { name: string; time: number }>();
      let streamedMessage = false;
      let sent = false;
      let finished = false;
      let stderr = "";
      child.stderr.setEncoding("utf8");
      child.stderr.on("data", (chunk: string) => { stderr = (stderr + chunk).slice(-4096); });
      const append = (delta: string) => {
        text += delta;
        req.onEvent?.({ type: "delta", text: delta });
      };
      let stop = (): void => {};
      try {
        await new Promise<void>((resolveTurn, reject) => {
          const settle = (err?: Error) => {
            if (finished) return;
            finished = true;
            if (err && !signal.aborted) reject(err);
            else resolveTurn();
          };
          stop = () => { if (!finished) { kill("SIGINT"); settle(); } };
          const fail = (err: unknown) => settle(err instanceof Error ? err : new Error(String(err)));
          child.on("error", fail);
          child.stdin.on("error", fail);
          lines.on("error", fail);
          child.on("close", (code, sig) => settle(new Error(`Claude CLI exited before result (${sig ?? code})${stderr ? `: ${stderr.trim()}` : ""}`)));
          signal.addEventListener("abort", stop, { once: true });

          const receive = async (line: string): Promise<void> => {
            if (finished || !line.trim()) return;
            const event = object(JSON.parse(line));
            if (typeof event.session_id === "string") nativeSessionId = event.session_id;
            switch (event.type) {
              case "control_response": {
                const response = object(event.response);
                if (sent || response.request_id !== initializeId) break;
                if (response.subtype !== "success") throw new Error(`Claude initialize failed: ${String(response.error ?? response.subtype)}`);
                const queued = this.queuedSteers.get(req.sessionId) ?? [];
                write({
                  type: "user", session_id: nativeSessionId ?? "", parent_tool_use_id: null,
                  message: { role: "user", content: [
                    { type: "text", text: [...queued, req.prompt].join("\n\n") },
                    ...(req.images ?? []).map((image) => ({
                      type: "image", source: { type: "base64", media_type: image.mimeType, data: image.data },
                    })),
                  ] },
                });
                sent = true;
                this.queuedSteers.delete(req.sessionId);
                break;
              }
              case "control_request": {
                if (typeof event.request_id !== "string") break;
                const request = object(event.request);
                if (request.subtype !== "can_use_tool" || typeof request.tool_name !== "string") {
                  write({ type: "control_response", response: { subtype: "error", request_id: event.request_id, error: "Unsupported control request" } });
                  break;
                }
                const name = request.tool_name;
                const prefix = `mcp__${HARNESS_MCP_NAME}__`;
                const input = object(request.input);
                const allowed = name.startsWith(prefix)
                  ? Boolean(tools.get(name.slice(prefix.length)))
                  : await workspaceTool(name, input, workspace);
                if (!finished) write({
                  type: "control_response", response: { subtype: "success", request_id: event.request_id, response: allowed
                    ? { behavior: "allow", updatedInput: input }
                    : { behavior: "deny", message: "Tool is not approved for this workspace" } },
                });
                break;
              }
              case "stream_event": {
                const stream = object(event.event);
                if (stream.type === "message_start") streamedMessage = false;
                if (stream.type !== "content_block_delta") break;
                const delta = object(stream.delta);
                if (delta.type === "text_delta" && typeof delta.text === "string") {
                  streamedMessage = true;
                  append(delta.text);
                } else if (delta.type === "thinking_delta" && typeof delta.thinking === "string") {
                  req.onEvent?.({ type: "thinking", text: delta.thinking });
                }
                break;
              }
              case "assistant": case "user": {
                const content = object(event.message).content;
                if (!Array.isArray(content)) break;
                for (const value of content) {
                  const part = object(value);
                  if (event.type === "assistant" && part.type === "text" && typeof part.text === "string" && !streamedMessage) append(part.text);
                  if (part.type === "tool_use" && typeof part.id === "string" && typeof part.name === "string" && !toolStarts.has(part.id)) {
                    toolStarts.set(part.id, { name: part.name, time: Date.now() });
                    req.onEvent?.({ type: "tool_start", toolCallId: part.id, toolName: part.name, args: object(part.input) });
                  }
                  if (part.type === "tool_result" && typeof part.tool_use_id === "string") {
                    const tool = toolStarts.get(part.tool_use_id);
                    if (!tool) continue;
                    toolStarts.delete(part.tool_use_id);
                    req.onEvent?.({ type: "tool_end", toolCallId: part.tool_use_id, toolName: tool.name,
                      durationMs: Date.now() - tool.time, isError: part.is_error === true });
                  }
                }
                if (event.type === "assistant") streamedMessage = false;
                break;
              }
              case "result": {
                if (event.is_error === true || event.subtype !== "success") {
                  const error = typeof event.result === "string" ? event.result : Array.isArray(event.errors) ? event.errors.join("\n") : event.subtype;
                  settle(new Error(`Claude turn failed: ${String(error)}`));
                  break;
                }
                if (typeof event.result === "string") {
                  if (!text && event.result) append(event.result);
                  text = event.result;
                }
                const tokens = object(event.usage);
                const count = (key: string) => typeof tokens[key] === "number" ? tokens[key] : undefined;
                usage = { inputTokens: count("input_tokens"), outputTokens: count("output_tokens"),
                  cacheReadTokens: count("cache_read_input_tokens"), cacheWriteTokens: count("cache_creation_input_tokens") };
                settle();
                break;
              }
            }
          };
          lines.on("line", (line) => { void receive(line).catch(fail); });
          if (signal.aborted) stop();
          else write({ type: "control_request", request_id: initializeId, request: {
            subtype: "initialize",
            appendSystemPrompt: [req.systemPromptOverride ?? this.cfg.agent.systemPrompt, req.prependContext].filter(Boolean).join("\n\n"),
          } });
        });
        return result();
      } finally {
        signal.removeEventListener("abort", stop);
        lines.close();
        child.stdin.end();
        const term = setTimeout(() => kill("SIGTERM"), 250);
        const force = setTimeout(() => kill("SIGKILL"), 1_250);
        try { await closed; } finally { clearTimeout(term); clearTimeout(force); }
      }
    } finally {
      await bridge.close();
    }
  }

  async steer(sessionId: string, text: string): Promise<boolean> {
    const turn = this.active.get(sessionId);
    if (!turn || turn.signal.aborted) return false;
    // A stream-json user message submitted mid-query can start another query after the result.
    // This per-turn process closes on that result, so retain steering for the next dispatch.
    this.queuedSteers.set(sessionId, [...(this.queuedSteers.get(sessionId) ?? []), text]);
    return true;
  }

  async abort(sessionId: string): Promise<boolean> {
    const turn = this.active.get(sessionId);
    if (!turn) return false;
    this.queuedSteers.delete(sessionId);
    turn.controller.abort();
    return true;
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    this.queuedSteers.clear();
    const turns = [...this.active.values()];
    for (const turn of turns) turn.controller.abort();
    await Promise.allSettled(turns.map((turn) => turn.done));
  }
}
