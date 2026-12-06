import { spawn } from "node:child_process";
import type { ChildProcessWithoutNullStreams } from "node:child_process";
import { createInterface } from "node:readline";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { Check } from "typebox/value";
import { defineOodaPlugin, isSilentReply, MAX_TIMER_MS, startTimer } from "@unblocklabs/ooda-sdk";
import type { OodaHostContext, OodaPluginManifest, OodaRunner, OodaToolDescriptor, RunnerRecordedToolCall, RunnerTurnRequest, RunnerTurnResult } from "@unblocklabs/ooda-sdk";

type TurnRequest = RunnerTurnRequest;
type TurnResult = RunnerTurnResult;

function textSetting(value: unknown, fallback: string): string {
  return typeof value === "string" && value.length ? value : fallback;
}

const manifest: OodaPluginManifest = JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8"));

function nonnegativeInteger(value: unknown, max = Number.MAX_SAFE_INTEGER): number | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= max ? value : undefined;
}

function settings({ pluginConfig: config }: OodaHostContext) {
  return {
    command: textSetting(config.command, "codex"),
    codexHome: typeof config.codexHome === "string" ? config.codexHome : null,
    approvalPolicy: textSetting(config.approvalPolicy, "never"),
    sandboxMode: textSetting(config.sandboxMode, "danger-full-access"),
    configOverrides: object(config.configOverrides),
    allowAdditionalPermissions: config.allowAdditionalPermissions === true,
    killGraceMs: nonnegativeInteger(config.killGraceMs, MAX_TIMER_MS) ?? 1_250,
    rpcTimeoutMs: nonnegativeInteger(config.rpcTimeoutMs, MAX_TIMER_MS) ?? 30_000,
    stderrMaxChars: nonnegativeInteger(config.stderrMaxChars) ?? 4096,
    computerUseServers: Array.isArray(config.computerUseServers)
      ? config.computerUseServers.filter((server): server is string => typeof server === "string")
      : ["computer-use", "node_repl", "cua_repl"],
  };
}

function object(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

const inputText = (text: string) => ({ type: "text", text, text_elements: [] });
type RpcId = string | number;
const turnNotifications = new Set([
  "turn/started", "turn/completed", "item/agentMessage/delta", "item/reasoning/textDelta",
  "item/reasoning/summaryTextDelta", "item/started", "item/completed", "thread/tokenUsage/updated", "error",
]);

function killProcessGroup(child: ChildProcessWithoutNullStreams, signal: NodeJS.Signals): void {
  if (child.pid && process.platform !== "win32") {
    try {
      process.kill(-child.pid, signal);
      return;
    } catch (error) {
      if (object(error).code === "ESRCH") return;
    }
  }
  child.kill(signal);
}

class RpcError extends Error {}

class AppServer {
  private readonly child: ChildProcessWithoutNullStreams;
  private readonly lines: ReturnType<typeof createInterface>;
  private readonly closed: Promise<void>;
  private readonly pending = new Map<number, { resolve(value: unknown): void; reject(error: Error): void }>();
  private readonly config: ReturnType<typeof settings>;
  private childClosed = false;
  private nextId = 0;
  private failure?: Error;

  constructor(config: ReturnType<typeof settings>, cwd: string,
    receive: (message: Record<string, unknown>) => void, onFailure: (error: Error) => void) {
    this.config = config;
    this.child = spawn(config.command, ["app-server", "--listen", "stdio://"], {
      cwd, stdio: "pipe", detached: process.platform !== "win32",
      env: { ...process.env, ...(config.codexHome && { CODEX_HOME: config.codexHome }) },
    });
    this.closed = new Promise((resolve) => this.child.once("close", () => {
      this.childClosed = true;
      resolve();
    }));
    let stderr = "";
    this.child.stderr.setEncoding("utf8");
    this.child.stderr.on("data", (chunk: string) => {
      stderr += chunk;
      if (config.stderrMaxChars) stderr = stderr.slice(-config.stderrMaxChars);
    });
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
        if (message.error) request.reject(new RpcError(String(object(message.error).message ?? "Codex RPC error")));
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
    const { rpcTimeoutMs } = this.config;
    let cancel: (() => void) | undefined;
    try {
      const value = await new Promise<unknown>((resolve, reject) => {
        this.pending.set(id, { resolve, reject });
        if (rpcTimeoutMs) cancel = startTimer(rpcTimeoutMs, () => reject(new Error(`Codex RPC timed out: ${method}`)));
        this.write({ id, method, params });
      });
      return object(value);
    } finally {
      cancel?.();
      this.pending.delete(id);
    }
  }

  async close(): Promise<void> {
    this.lines.close();
    this.child.stdin.end();
    if (this.childClosed) return;
    const { killGraceMs } = this.config;
    if (killGraceMs === 0) {
      killProcessGroup(this.child, "SIGKILL");
      await this.closed;
      return;
    }
    const term = startTimer(Math.min(250, Math.floor(killGraceMs / 2)), () => killProcessGroup(this.child, "SIGTERM"));
    const force = startTimer(killGraceMs, () => killProcessGroup(this.child, "SIGKILL"));
    try { await this.closed; } finally { term(); force(); }
  }
}

function wireTools(tools: OodaToolDescriptor[]): Map<string, OodaToolDescriptor> {
  const valid = /^[A-Za-z0-9_-]{1,64}$/;
  const registry = new Map(tools.filter(({ name }) => valid.test(name)).map((tool) => [tool.name, tool]));
  for (const tool of tools) {
    if (valid.test(tool.name)) continue;
    const stem = tool.name.replace(/[^A-Za-z0-9_-]/g, "_").slice(0, 29);
    const hash = createHash("sha256").update(tool.name).digest("hex").slice(0, 24);
    const alias = `ooda_tool_${stem}_${hash}`;
    let wireName = alias;
    for (let suffix = 1; registry.has(wireName); suffix++) {
      const tail = `_${suffix}`;
      wireName = alias.slice(0, 64 - tail.length) + tail;
    }
    registry.set(wireName, tool);
  }
  return registry;
}

const tokenKeys = { inputTokens: "inputTokens", outputTokens: "outputTokens", cachedInputTokens: "cacheReadTokens" } as const;

class TurnTracker {
  readonly toolCalls: RunnerRecordedToolCall[] = [];
  private readonly messages = new Map<string, string>();
  private readonly baseline: NonNullable<TurnResult["usage"]> = {};
  private readonly resumed: boolean;
  private readonly onEvent: TurnRequest["onEvent"];
  private usage?: TurnResult["usage"];

  constructor(resumed: boolean, onEvent: TurnRequest["onEvent"]) {
    this.resumed = resumed;
    this.onEvent = onEvent;
  }

  startMessage(id: string): void {
    if (!this.messages.has(id)) this.messages.set(id, "");
  }

  appendMessage(id: string, delta: string): void {
    this.messages.set(id, (this.messages.get(id) ?? "") + delta);
    this.onEvent?.({ type: "delta", text: delta });
  }

  completeMessage(id: string, text: string): void {
    const streamed = this.messages.get(id) ?? "";
    if (text.startsWith(streamed) && text.length > streamed.length) this.appendMessage(id, text.slice(streamed.length));
    this.messages.set(id, text);
  }

  updateUsage(tokenUsage: unknown): void {
    const { total, last } = object(tokenUsage);
    const totals = object(total);
    const latest = object(last);
    for (const [wireKey, key] of Object.entries(tokenKeys)) {
      const count = totals[wireKey];
      const step = latest[wireKey];
      if (typeof count === "number") {
        // Metadata-only resume does not replay totals. The first live total minus
        // its last model request gives the cumulative baseline before this turn.
        const baseline = this.baseline[key] ??= this.resumed && typeof step === "number" ? Math.max(0, count - step) : 0;
        (this.usage ??= { cacheReadIncludedInInput: true })[key] = Math.max(0, count - baseline);
      } else if (typeof step === "number" && this.baseline[key] === undefined) {
        (this.usage ??= { cacheReadIncludedInInput: true })[key] = step;
      }
    }
  }

  result(lane: TurnRequest["lane"]): Pick<TurnResult, "text" | "noReply" | "usage" | "toolCalls"> {
    const messages = [...this.messages.values()];
    return {
      text: messages.filter(Boolean).join("\n\n"),
      ...(isSilentReply(messages.at(-1), lane) ? { noReply: true } : {}),
      ...(this.usage && { usage: this.usage }),
      toolCalls: this.toolCalls,
    };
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

class CodexCliRunner implements OodaRunner {
  readonly id = "codex-cli";
  readonly capabilities = {
    supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: true,
    enforcesHarnessToolList: false, supportsImages: true,
  };
  private readonly active = new Map<string, ActiveTurn>();
  private readonly activeThreads = new Set<string>();
  private disposed = false;
  private readonly host: OodaHostContext;

  constructor(host: OodaHostContext) { this.host = host; }

  get defaultModel(): string { return textSetting(this.host.pluginConfig.model, "gpt-6.2-sol"); }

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
    const cfg = settings(this.host);
    const workspace = this.host.workspace;
    const model = req.model ?? this.defaultModel;
    const autoApprove = req.autoApproveRunnerPrompts ?? this.host.defaults.autoApproveRunnerPrompts;
    const situated = req.contextStrategy === "situated";
    let nativeHandleId = situated ? undefined : req.nativeHandleId ?? undefined;
    const tracker = new TurnTracker(Boolean(nativeHandleId), req.onEvent);
    const result = (aborted: boolean): TurnResult => ({
      runId: req.runId, sessionId: req.sessionId, runner: this.id, model, nativeHandleId: situated ? undefined : nativeHandleId,
      ...tracker.result(req.lane), durationMs: Date.now() - started,
      ...(aborted && { aborted: true }),
    });
    if (signal.aborted) return result(true);
    const toolAbort = new AbortController();
    const toolSignal = AbortSignal.any([signal, toolAbort.signal]);
    const registry = wireTools(this.host.listTools(req.allowedToolNames));
    const tools = new Map<string, Promise<unknown>>();
    const nativeTools = new Map<string, { time: number; args: Record<string, unknown> }>();
    const endedTools = new Set<string>();
    let threadId: string | undefined;
    let turnId: string | undefined;
    let turnRequested = false;
    let interruptSent = false;
    let finished = false;
    let cancelInterrupt: (() => void) | undefined;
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
    const callTool = async (candidateTurnId: string, callId: string, wireName: string, raw: unknown) => {
      const tool = registry.get(wireName);
      if (!tool) return toolFailure(`Unknown tool: ${wireName}`);
      const { name } = tool;
      // Reject malformed RPC input before emitting a tool event or invoking the host.
      if (raw === null || typeof raw !== "object" || Array.isArray(raw) || !Check(tool.parameters, raw)) {
        return toolFailure(`Invalid ${name} arguments`);
      }
      turnId ??= candidateTurnId;
      const args = object(raw);
      const time = Date.now();
      req.onEvent?.({ type: "tool_start", toolCallId: callId, toolName: name, args });
      toolSignal.throwIfAborted();
      const output = await this.host.executeTool(name, args, {
        runId: req.runId, toolCallId: callId, signal: toolSignal,
      });
      const durationMs = Date.now() - time;
      const resultText = output.content.flatMap((part) => part.type === "text" ? [part.text] : []).join("\n");
      if (!finished) tracker.toolCalls.push({ toolCallId: callId, toolName: name, args, resultText, isError: output.isError ?? false, durationMs });
      if (!finished) req.onEvent?.({ type: "tool_end", toolCallId: callId, toolName: name,
        isError: output.isError ?? false, durationMs, summary: resultText });
      const contentItems = [];
      for (const item of output.content) {
        if (item.type === "text") contentItems.push({ type: "inputText", text: item.text });
        else if (item.type === "image") contentItems.push({ type: "inputImage", imageUrl: `data:${item.mimeType};base64,${item.data}` });
      }
      return { success: !output.isError, contentItems };
    };

    const handleItem = (item: Record<string, unknown>, complete: boolean) => {
      if (typeof item.id !== "string") return;
      if (item.type === "agentMessage") {
        if (complete && typeof item.text === "string") tracker.completeMessage(item.id, item.text);
        else if (!complete) tracker.startMessage(item.id);
        return;
      }
      const name = toolName(item);
      if (!name || endedTools.has(item.id)) return;
      const args = item.type === "commandExecution" ? { command: item.command } : object(item.arguments);
      if (!complete && !nativeTools.has(item.id)) {
        nativeTools.set(item.id, { time: Date.now(), args });
        req.onEvent?.({ type: "tool_start", toolCallId: item.id, toolName: name, args });
      } else if (complete) {
        const start = nativeTools.get(item.id);
        nativeTools.delete(item.id);
        endedTools.add(item.id);
        const durationMs = start ? Date.now() - start.time : 0;
        const isError = ["failed", "declined", "interrupted"].includes(String(item.status)) ||
          Boolean(item.error) || (typeof item.exitCode === "number" && item.exitCode !== 0);
        const output = item.aggregatedOutput ?? item.result ?? item.error ?? "";
        const resultText = typeof output === "string" ? output : JSON.stringify(output);
        tracker.toolCalls.push({ toolCallId: item.id, toolName: name, args: start?.args ?? args, resultText, isError, durationMs });
        req.onEvent?.({ type: "tool_end", toolCallId: item.id, toolName: name,
          durationMs, isError, summary: resultText });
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
      if (!turnRequested || cfg.killGraceMs === 0) return settle();
      cancelInterrupt ??= startTimer(1_500, () => settle());
      if (!threadId || !turnId || interruptSent) return;
      interruptSent = true;
      void peer.request("turn/interrupt", { threadId, turnId }).catch(fail);
    };
    const handleRequest = (id: RpcId, method: string, params: Record<string, unknown>) => {
      const reqTurnId = typeof params.turnId === "string" ? params.turnId : undefined;
      const inThread = !finished && !signal.aborted && turnRequested && params.threadId === threadId;
      const inTurn = inThread && reqTurnId !== undefined && (!turnId || reqTurnId === turnId);
      const inTurnOrNullTurn = inThread && (reqTurnId === undefined ? params.turnId === null : (!turnId || reqTurnId === turnId));
      const canApprove = inTurn && autoApprove;
      if (method !== "item/tool/call") {
        if (method === "item/commandExecution/requestApproval" || method === "item/fileChange/requestApproval") {
          const command = method === "item/commandExecution/requestApproval";
          const allowed = canApprove && typeof params.itemId === "string" && (command
            ? (params.kind === undefined || params.kind === "command") && params.networkApprovalContext == null &&
              (params.additionalPermissions == null || cfg.allowAdditionalPermissions) &&
              (!Array.isArray(params.availableDecisions) || params.availableDecisions.includes("accept"))
            : params.grantRoot == null);
          if (allowed) turnId ??= reqTurnId;
          peer.write({ id, result: { decision: allowed ? "accept" : "decline" } });
        } else if (method === "item/permissions/requestApproval") {
          const allowed = canApprove && cfg.allowAdditionalPermissions;
          if (allowed) turnId ??= reqTurnId;
          peer.write({ id, result: { permissions: allowed ? object(params.permissions) : {}, scope: "turn" } });
        } else if (method === "mcpServer/elicitation/request") {
          const serverName = typeof params.serverName === "string" ? params.serverName : "";
          const serverAllowed = cfg.computerUseServers.includes("*") || cfg.computerUseServers.includes(serverName);
          const modeAllowed = params.mode === "form" || params.mode === "openai/form" || params.mode === "openaiForm";
          const schema = object(params.requestedSchema);
          const properties = object(schema.properties);
          const names = Object.keys(properties);
          const field = names[0];
          const validForm = schema.type === "object" && schema.properties !== null && typeof schema.properties === "object" &&
            !Array.isArray(schema.properties) && (names.length === 0 || (names.length === 1 &&
              ["accept", "allow", "approve", "approved", "confirm", "confirmed"].includes(field) && object(properties[field]).type === "boolean")) &&
            (!Array.isArray(schema.required) || schema.required.every((key) => names.includes(key)));
          const allowed = inTurnOrNullTurn && autoApprove && serverAllowed && modeAllowed && validForm;
          if (allowed && reqTurnId) turnId ??= reqTurnId;
          const content = allowed ? (field ? { [field]: true } : {}) : null;
          peer.write({ id, result: { action: allowed ? "accept" : "decline", content, _meta: null } });
        } else peer.write({ id, error: { code: -32601, message: "Unsupported request" } });
        return;
      }
      const { callId, tool, namespace } = params;
      if (!inTurn || typeof callId !== "string" || typeof tool !== "string" || namespace != null) {
        peer.write({ id, result: toolFailure("Tool call does not belong to the active Codex turn") });
        return;
      }
      let call = tools.get(callId);
      if (!call) {
        call = callTool(reqTurnId, callId, tool, params.arguments).catch((err: unknown) => toolFailure(String(err)));
        tools.set(callId, call);
      }
      void call.then((output) => { if (!finished) peer.write({ id, result: output }); }).catch(fail);
    };
    const peer = new AppServer(cfg, workspace, (message) => {
      if (finished || typeof message.method !== "string") return;
      const method = message.method;
      const params = object(message.params);
      if (typeof message.id === "string" || typeof message.id === "number") return handleRequest(message.id, method, params);
      if (!turnNotifications.has(method) || !turnRequested || params.threadId !== threadId) return;
      const turn = object(params.turn);
      const eventTurn = params.turnId ?? turn.id;
      if (typeof eventTurn !== "string" || (turnId && eventTurn !== turnId)) return;
      turnId ??= eventTurn;
      if (signal.aborted) interrupt();
      switch (method) {
        case "item/agentMessage/delta":
          if (typeof params.itemId === "string" && typeof params.delta === "string") tracker.appendMessage(params.itemId, params.delta);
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
        case "thread/tokenUsage/updated":
          tracker.updateUsage(params.tokenUsage);
          break;
        case "error":
          if (params.willRetry !== true) settle(new Error(String(object(params.error).message ?? "Codex turn failed")));
          break;
      }
    }, fail);

    const start = async (): Promise<TurnResult> => {
      await peer.request("initialize", {
        clientInfo: { name: manifest.id, version: manifest.version }, capabilities: { experimentalApi: true },
      });
      if (finished) return completion;
      peer.write({ method: "initialized", params: {} });
      const common = { cwd: workspace, model, approvalPolicy: cfg.approvalPolicy, sandbox: cfg.sandboxMode,
        // The harness owns project instructions, including private-file filtering.
        developerInstructions: req.systemPrompt, config: { ...cfg.configOverrides, project_doc_max_bytes: 0, "memories.use_memories": false } };
      if (nativeHandleId) {
        if (this.activeThreads.has(nativeHandleId)) throw new Error("Codex thread already has an active turn");
        this.activeThreads.add(nativeHandleId);
        lockedThreadId = nativeHandleId;
      }
      const thread = await (nativeHandleId
        ? peer.request("thread/resume", { ...common, threadId: nativeHandleId, excludeTurns: true }).catch((error: unknown) => {
          if (error instanceof RpcError && /^(?:thread not found\s*(?::|$)|no rollout found for thread id\s+)/i.test(error.message)) {
            Object.assign(error, { code: "MISSING_NATIVE_HANDLE" });
          }
          throw error;
        })
        : peer.request("thread/start", { ...common, ephemeral: situated, dynamicTools: [...registry].map(([name, tool]) => ({
          type: "function", name, description: tool.description, inputSchema: tool.parameters,
        })) }));
      if (finished) return completion;
      const id = object(thread.thread).id;
      if (typeof id !== "string") throw new Error("Codex did not return a thread ID");
      if (lockedThreadId && id !== lockedThreadId) throw new Error("Codex resumed an unexpected thread");
      if (!lockedThreadId) {
        if (this.activeThreads.has(id)) throw new Error("Codex thread already has an active turn");
        this.activeThreads.add(id);
        lockedThreadId = id;
      }
      threadId = nativeHandleId = id;
      turnRequested = true;
      const level = req.thinkingLevel;
      const background = req.recentEvents?.flatMap((event) =>
        (!req.nativeHandleId || situated || event.seq > (req.coveredThroughSeq ?? 0)) && typeof event.payload.text === "string"
          ? [{ role: event.role, text: event.payload.text }] : []) ?? [];
      const response = await peer.request("turn/start", {
        threadId, effort: level === "off" ? "none" : level === "max" ? "xhigh" : level,
        input: [inputText([...req.wakeContextBlocks,
          ...(background.length ? [`Recent transcript (context only):\n${JSON.stringify(background)}`] : []), req.prompt].filter(Boolean).join("\n\n")),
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
    let lockedThreadId: string | undefined;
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
      if (err instanceof Error && tracker.toolCalls.length) Object.assign(err, { partialToolCalls: tracker.toolCalls });
      throw err;
    } finally {
      finished = true;
      toolAbort.abort();
      signal.removeEventListener("abort", interrupt);
      cancelInterrupt?.();
      try { await peer.close(); } finally {
        if (lockedThreadId) this.activeThreads.delete(lockedThreadId);
      }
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

export default defineOodaPlugin({
  manifest,
  register(api) { api.registerRunner(new CodexCliRunner(api.host)); },
});
