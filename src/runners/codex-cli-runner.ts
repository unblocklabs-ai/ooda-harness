import { spawn } from "node:child_process";
import type { ChildProcessWithoutNullStreams } from "node:child_process";
import { createInterface } from "node:readline";
import { Check } from "typebox/value";
import { buildSystemPrompt } from "../core/prompt.ts";
import type { StateDb } from "../store/db.ts";
import type { ToolRegistry } from "../tools/registry.ts";
import type { OodaConfig, TurnRequest, TurnResult, TurnRunner } from "../types.ts";
import { wireTools } from "./mcp-bridge.ts";

function object(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

const inputText = (text: string) => ({ type: "text", text, text_elements: [] });
type RpcId = string | number;

class AppServer {
  private readonly child: ChildProcessWithoutNullStreams;
  private readonly lines: ReturnType<typeof createInterface>;
  private readonly closed: Promise<void>;
  private readonly pending = new Map<number, { resolve(value: unknown): void; reject(error: Error): void }>();
  private nextId = 0;
  private failure?: Error;

  constructor(config: OodaConfig["runtime"]["codexCli"], cwd: string,
    receive: (message: Record<string, unknown>) => void, onFailure: (error: Error) => void) {
    this.child = spawn(config.command, ["app-server", "--listen", "stdio://"], {
      cwd, stdio: "pipe", detached: process.platform !== "win32",
      env: { ...process.env, ...(config.codexHome && { CODEX_HOME: config.codexHome }) },
    });
    this.closed = new Promise((resolve) => this.child.once("close", () => resolve()));
    let stderr = "";
    this.child.stderr.setEncoding("utf8");
    this.child.stderr.on("data", (chunk: string) => { stderr = (stderr + chunk).slice(-4096); });
    const fail = (error: Error) => {
      if (this.failure) return;
      this.failure = error;
      for (const request of this.pending.values()) request.reject(error);
      this.pending.clear();
      onFailure(error);
    };
    this.child.on("error", fail);
    this.child.stdin.on("error", fail);
    this.child.on("close", (code, sig) => fail(new Error(`Codex app-server exited (${sig ?? code})${stderr ? `: ${stderr.trim()}` : ""}`)));
    this.lines = createInterface({ input: this.child.stdout, crlfDelay: Infinity });
    this.lines.on("error", fail);
    this.lines.on("line", (line) => {
      if (!line.trim() || this.failure) return;
      try {
        const message = object(JSON.parse(line));
        if (typeof message.method === "string") return receive(message);
        if (typeof message.id !== "number") return;
        const request = this.pending.get(message.id);
        if (!request) return;
        this.pending.delete(message.id);
        if (message.error) request.reject(new Error(String(object(message.error).message ?? "Codex RPC error")));
        else request.resolve(message.result);
      } catch (err) {
        fail(err instanceof Error ? err : new Error(String(err)));
      }
    });
  }

  write(message: Record<string, unknown>): void {
    if (this.failure) throw this.failure;
    if (!this.child.stdin.writable) throw new Error("Codex stdin is closed");
    // Codex app-server's stdio dialect omits the jsonrpc version field.
    this.child.stdin.write(`${JSON.stringify(message)}\n`);
  }

  async request(method: string, params: Record<string, unknown>): Promise<Record<string, unknown>> {
    const id = ++this.nextId;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const value = await new Promise<unknown>((resolve, reject) => {
        this.pending.set(id, { resolve, reject });
        timer = setTimeout(() => reject(new Error(`Codex RPC timed out: ${method}`)), 30_000);
        this.write({ id, method, params });
      });
      return object(value);
    } finally {
      clearTimeout(timer);
      this.pending.delete(id);
    }
  }

  async close(): Promise<void> {
    const kill = (sig: NodeJS.Signals) => {
      if (this.child.pid && process.platform !== "win32") {
        try { process.kill(-this.child.pid, sig); } catch (err) {
          if (object(err).code !== "ESRCH") this.child.kill(sig);
        }
      } else this.child.kill(sig);
    };
    this.lines.close();
    this.child.stdin.end();
    const term = setTimeout(() => kill("SIGTERM"), 250);
    const force = setTimeout(() => kill("SIGKILL"), 1_250);
    try { await this.closed; } finally { clearTimeout(term); clearTimeout(force); }
  }
}

interface ActiveTurn {
  controller: AbortController;
  done: Promise<TurnResult>;
  steer?: (text: string) => Promise<boolean>;
}

function toolName(item: Record<string, unknown>): string | undefined {
  switch (item.type) {
    case "commandExecution": return "shell";
    case "fileChange": return "apply_patch";
    case "mcpToolCall": return `${item.server}/${item.tool}`;
    case "webSearch": return "web_search";
    case "collabAgentToolCall": return String(item.tool ?? "agent");
    // Dynamic calls are emitted at the registry boundary so retransmissions cannot duplicate events.
    default: return undefined;
  }
}

export class CodexCliRunner implements TurnRunner {
  readonly kind = "codex-cli";
  private readonly active = new Map<string, ActiveTurn>();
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
    if (this.disposed) throw new Error("Codex CLI runner is disposed");
    if (this.active.has(req.sessionId)) throw new Error(`Codex turn already active for ${req.sessionId}`);
    const controller = new AbortController();
    const signal = req.signal ? AbortSignal.any([req.signal, controller.signal]) : controller.signal;
    const done = this.execute(req, signal);
    this.active.set(req.sessionId, { controller, done });
    try {
      return await done;
    } finally {
      this.active.delete(req.sessionId);
    }
  }

  private async execute(req: TurnRequest, signal: AbortSignal): Promise<TurnResult> {
    const started = Date.now();
    const settings = this.cfg.runtime;
    const cfg = settings.codexCli;
    const workspace = this.cfg.agent.workspace;
    const model = req.model ?? cfg.model;
    const record = this.db.getSessionById(req.sessionId);
    if (!record) throw new Error(`Unknown session: ${req.sessionId}`);
    let nativeSessionId = record.backend === this.kind ? record.nativeSessionId ?? undefined : undefined;
    const messages = new Map<string, string>();
    const result = (aborted: boolean): TurnResult => ({
      runId: req.runId, sessionId: req.sessionId, backend: this.kind, model, nativeSessionId,
      text: [...messages.values()].filter(Boolean).join("\n\n"), durationMs: Date.now() - started,
      ...(aborted && { aborted: true }),
    });
    if (signal.aborted) return result(true);
    const systemPrompt = await buildSystemPrompt(this.cfg, req.principal, req.systemPromptOverride);
    if (signal.aborted) return result(true);
    const toolAbort = new AbortController();
    const toolSignal = AbortSignal.any([signal, toolAbort.signal]);
    const registry = wireTools(this.tools);
    const tools = new Map<string, Promise<unknown>>();
    const nativeTools = new Map<string, number>();
    const endedTools = new Set<string>();
    let threadId: string | undefined;
    let turnId: string | undefined;
    let turnRequested = false;
    let interruptSent = false;
    let finished = false;
    let interruptTimer: ReturnType<typeof setTimeout> | undefined;
    let settle!: (error?: Error, interrupted?: boolean) => void;
    const completion = new Promise<TurnResult>((resolve, reject) => {
      settle = (error, interrupted) => {
        if (finished) return;
        finished = true;
        toolAbort.abort();
        if (error && !signal.aborted) reject(error);
        else resolve(result(signal.aborted || interrupted === true));
      };
    });
    const fail = (err: unknown) => settle(err instanceof Error ? err : new Error(String(err)));

    const toolFailure = (text: string) => ({ success: false, contentItems: [{ type: "inputText", text }] });
    const callTool = async (callId: string, name: string, raw: unknown) => {
      const tool = registry.get(name);
      if (!tool) return toolFailure(`Unknown tool: ${name}`);
      if (raw === null || typeof raw !== "object" || Array.isArray(raw) || !Check(tool.parameters, raw)) {
        return toolFailure(`Invalid ${name} arguments`);
      }
      const args = object(raw);
      const time = Date.now();
      req.onEvent?.({ type: "tool_start", toolCallId: callId, toolName: name, args });
      toolSignal.throwIfAborted();
      const output = await registry.execute(name, args, {
        sessionId: req.sessionId, conversationKey: req.conversationKey, runId: req.runId,
        principal: req.principal, workspace, signal: toolSignal,
      });
      if (!finished) req.onEvent?.({ type: "tool_end", toolCallId: callId, toolName: name,
        isError: output.isError ?? false, durationMs: Date.now() - time });
      return {
        success: !output.isError,
        contentItems: output.content.map((part) => part.type === "text"
          ? { type: "inputText", text: part.text }
          : { type: "inputImage", imageUrl: `data:${part.mimeType};base64,${part.data}` }),
      };
    };

    const delta = (itemId: string, text: string) => {
      messages.set(itemId, (messages.get(itemId) ?? "") + text);
      req.onEvent?.({ type: "delta", text });
    };
    const handleItem = (item: Record<string, unknown>, complete: boolean) => {
      if (typeof item.id !== "string") return;
      if (item.type === "agentMessage") {
        if (complete && typeof item.text === "string") {
          const streamed = messages.get(item.id) ?? "";
          if (item.text.startsWith(streamed) && item.text.length > streamed.length) delta(item.id, item.text.slice(streamed.length));
          messages.set(item.id, item.text);
        }
        return;
      }
      const name = toolName(item);
      if (!name || endedTools.has(item.id)) return;
      if (!complete && !nativeTools.has(item.id)) {
        nativeTools.set(item.id, Date.now());
        req.onEvent?.({ type: "tool_start", toolCallId: item.id, toolName: name,
          args: item.type === "commandExecution" ? { command: item.command } : object(item.arguments) });
      } else if (complete) {
        const time = nativeTools.get(item.id);
        nativeTools.delete(item.id);
        endedTools.add(item.id);
        req.onEvent?.({ type: "tool_end", toolCallId: item.id, toolName: name,
          durationMs: time === undefined ? 0 : Date.now() - time,
          isError: ["failed", "declined", "interrupted"].includes(String(item.status)) ||
            Boolean(item.error) || (typeof item.exitCode === "number" && item.exitCode !== 0) });
      }
    };
    const completeTurn = (turn: Record<string, unknown>) => {
      if (Array.isArray(turn.items)) for (const item of turn.items) handleItem(object(item), true);
      if (turn.status === "interrupted") settle(undefined, true);
      else if (turn.status === "completed") settle();
      else settle(new Error(String(object(turn.error).message ?? `Codex turn ended with status ${String(turn.status)}`)));
    };

    const interrupt = () => {
      if (finished) return;
      if (!turnRequested) return settle();
      interruptTimer ??= setTimeout(() => settle(), 1_500);
      if (!threadId || !turnId || interruptSent) return;
      interruptSent = true;
      void peer.request("turn/interrupt", { threadId, turnId }).catch(fail);
    };
    const handleRequest = (id: RpcId, method: string, params: Record<string, unknown>) => {
      if (method !== "item/tool/call") {
        if (method === "item/commandExecution/requestApproval" || method === "item/fileChange/requestApproval") {
          peer.write({ id, result: { decision: "decline" } });
        } else peer.write({ id, error: { code: -32601, message: "Unsupported request" } });
        return;
      }
      const { callId, tool, namespace } = params;
      if (finished || signal.aborted || !turnRequested || params.threadId !== threadId ||
        typeof params.turnId !== "string" || (turnId && params.turnId !== turnId) ||
        typeof callId !== "string" || typeof tool !== "string" || namespace != null) {
        peer.write({ id, result: toolFailure("Tool call does not belong to the active Codex turn") });
        return;
      }
      turnId ??= params.turnId;
      let call = tools.get(callId);
      if (!call) {
        call = callTool(callId, tool, params.arguments).catch((err: unknown) => toolFailure(String(err)));
        tools.set(callId, call);
      }
      void call.then((output) => { if (!finished) peer.write({ id, result: output }); }).catch(fail);
    };
    const peer = new AppServer(cfg, workspace, (message) => {
      if (finished || typeof message.method !== "string") return;
      const method = message.method;
      const params = object(message.params);
      if (typeof message.id === "string" || typeof message.id === "number") return handleRequest(message.id, method, params);
      if (!turnRequested || params.threadId !== threadId) return;
      const turn = object(params.turn);
      const eventTurn = params.turnId ?? turn.id;
      if (typeof eventTurn !== "string" || (turnId && eventTurn !== turnId)) return;
      turnId ??= eventTurn;
      if (signal.aborted) interrupt();
      switch (method) {
        case "item/agentMessage/delta":
          if (typeof params.itemId === "string" && typeof params.delta === "string") delta(params.itemId, params.delta);
          break;
        case "item/reasoning/textDelta": case "item/reasoning/summaryTextDelta":
          if (typeof params.delta === "string") req.onEvent?.({ type: "thinking", text: params.delta });
          break;
        case "item/started": case "item/completed":
          handleItem(object(params.item), method === "item/completed");
          break;
        case "turn/completed":
          completeTurn(turn);
          break;
        case "error":
          if (params.willRetry !== true) settle(new Error(String(object(params.error).message ?? "Codex turn failed")));
          break;
      }
    }, fail);

    const start = async (): Promise<TurnResult> => {
      await peer.request("initialize", {
        clientInfo: { name: "ooda-harness", version: "0.1.0" }, capabilities: { experimentalApi: true },
      });
      if (finished) return completion;
      peer.write({ method: "initialized", params: {} });
      const common = { cwd: workspace, model, approvalPolicy: cfg.approvalPolicy, sandbox: cfg.sandboxMode,
        // The harness owns project instructions, including private-file filtering.
        developerInstructions: systemPrompt, config: { ...cfg.configOverrides, project_doc_max_bytes: 0 } };
      const thread = await (nativeSessionId
        ? peer.request("thread/resume", { ...common, threadId: nativeSessionId, excludeTurns: true })
        : peer.request("thread/start", { ...common, ephemeral: false, dynamicTools: registry.list().map((tool) => ({
          type: "function", name: tool.name, description: tool.description, inputSchema: tool.parameters,
        })) }));
      if (finished) return completion;
      const id = object(thread.thread).id;
      if (typeof id !== "string") throw new Error("Codex did not return a thread ID");
      threadId = nativeSessionId = id;
      turnRequested = true;
      const level = req.thinkingLevel ?? settings.thinkingLevel;
      const response = await peer.request("turn/start", {
        threadId, effort: level === "off" ? "none" : level === "max" ? "xhigh" : level,
        input: [inputText([req.prependContext, req.prompt].filter(Boolean).join("\n\n")),
          ...(req.images ?? []).map((image) => ({ type: "image", url: `data:${image.mimeType};base64,${image.data}` }))],
      });
      if (finished) return completion;
      const turn = object(response.turn);
      if (typeof turn.id !== "string" || (turnId && turnId !== turn.id)) throw new Error("Codex returned an unexpected turn ID");
      turnId = turn.id;
      if (signal.aborted) interrupt();
      if (turn.status !== "inProgress") completeTurn(turn);
      return completion;
    };
    try {
      signal.addEventListener("abort", interrupt, { once: true });
      // Let runTurn register the active turn before exposing its steer function.
      await Promise.resolve();
      const active = this.active.get(req.sessionId);
      if (active) active.steer = async (text) => {
        if (!threadId || !turnId || finished || signal.aborted) return false;
        try {
          await peer.request("turn/steer", { threadId, expectedTurnId: turnId, input: [inputText(text)] });
          return true;
        } catch { return false; }
      };
      if (signal.aborted) interrupt();
      return await Promise.race([completion, ...(finished ? [] : [start()])]);
    } catch (err) {
      if (signal.aborted) return result(true);
      throw err;
    } finally {
      finished = true;
      toolAbort.abort();
      signal.removeEventListener("abort", interrupt);
      clearTimeout(interruptTimer);
      await peer.close();
    }
  }

  async steer(sessionId: string, text: string): Promise<boolean> {
    return this.active.get(sessionId)?.steer?.(text) ?? false;
  }

  async abort(sessionId: string): Promise<boolean> {
    const turn = this.active.get(sessionId);
    if (!turn) return false;
    turn.controller.abort();
    return true;
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    const turns = [...this.active.values()];
    for (const turn of turns) turn.controller.abort();
    await Promise.allSettled(turns.map((turn) => turn.done));
  }
}
