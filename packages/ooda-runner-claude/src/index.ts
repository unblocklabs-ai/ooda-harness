import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { lstat, realpath } from "node:fs/promises";
import { dirname, isAbsolute, relative, resolve, sep } from "node:path";
import { createInterface } from "node:readline";
import {
  createStreamIdleWatchdog, defineOodaPlugin, isRecord, MAX_TIMER_MS, nonnegativeInteger, OodaRunnerError,
  PRE_ASSISTANT_ADMISSION_FAILURES, typedRunnerFailure as typedFailure,
} from "@unblocklabs/ooda-sdk";
import type {
  OodaHostContext, OodaPluginManifest, OodaRunner, RunnerFailureStage, RunnerRecordedToolCall,
  RunnerTurnRequest as TurnRequest, RunnerTurnResult as TurnResult, TypedRunnerFailure,
} from "@unblocklabs/ooda-sdk";
import {
  buildRunnerPrompt, createStderrTail, killProcessGroup, recordHostToolCall, RunnerTurnSlots, stopChild, toError,
} from "@unblocklabs/ooda-sdk/runner";
import { HARNESS_MCP_NAME, startMcpBridge, wireTools } from "./mcp-bridge.ts";

function object(value: unknown): Record<string, unknown> {
  return isRecord(value) ? value : {};
}

function boundSummary(text: string, maxChars: number): string {
  if (maxChars === 0 || text.length <= maxChars) return text;
  return maxChars <= 1 ? text.slice(0, maxChars) : `${text.slice(0, maxChars - 1)}…`;
}

const mcpPrefix = `mcp__${HARNESS_MCP_NAME}__`;

/**
 * Classifies a Claude CLI turn error from its API envelope (`API Error: 529 {"type":"error","error":{...}}`).
 * Returns undefined when nothing structured identifies an outage; the host then classifies conservatively.
 */
export function claudeApiFailure(details: string, stage: RunnerFailureStage, now = Date.now()): TypedRunnerFailure | undefined {
  const status = Number(/\bAPI Error:?\s*(\d{3})\b/i.exec(details)?.[1] ?? NaN);
  let type: string | undefined;
  const jsonStart = details.indexOf("{");
  if (jsonStart >= 0) {
    try {
      const envelope = object(JSON.parse(details.slice(jsonStart)));
      const inner = object(envelope.error);
      type = typeof inner.type === "string" ? inner.type : typeof envelope.type === "string" && envelope.type !== "error" ? envelope.type : undefined;
    } catch { /* Not a JSON envelope. */ }
  }
  const httpStatus = Number.isInteger(status) ? status : undefined;
  const extra = { httpStatus, code: type };
  // Subscription limits name their reset as an epoch: `Claude AI usage limit reached|1767225600`.
  const reset = /usage limit reached\|(\d{9,})/i.exec(details)?.[1];
  if (reset) return typedFailure("rate_limit", "credential", true, stage, { code: "usage_limit", retryAfterMs: Math.max(0, Number(reset) * 1000 - now) });
  if (type === "rate_limit_error" || httpStatus === 429 || /^\s*rate_limit\s*$/i.test(details)) {
    return typedFailure("rate_limit", "endpoint", true, stage, extra.code ? extra : { ...extra, code: "rate_limit" });
  }
  if (type === "overloaded_error" || httpStatus === 529 || /^\s*overloaded_error\s*$/i.test(details)) {
    return typedFailure("overload", "endpoint", true, stage, extra.code ? extra : { ...extra, code: "overloaded_error" });
  }
  if (type === "authentication_error" || type === "permission_error" || httpStatus === 401 || httpStatus === 403
    || /^\s*authentication_failed\s*$/i.test(details)) {
    return typedFailure("auth_invalid", "credential", false, stage, extra.code ? extra : { ...extra, code: "authentication_failed" });
  }
  if (/^\s*(?:Error:\s*)?(?:Failed to authenticate\b|Not logged in\b|Invalid API key\b|OAuth (?:session|token) (?:expired|has expired)\b)/im.test(details)
    || /OAuth session expired and could not be refreshed/i.test(details)) {
    return typedFailure("auth_invalid", "credential", false, stage, { ...extra, code: extra.code ?? "cli_auth_error" });
  }
  if (type === "billing_error" || httpStatus === 402 || /credit balance is too low/i.test(details)
    || /^\s*billing_error\s*$/i.test(details)) {
    return typedFailure("billing", "credential", false, stage, extra.code ? extra : { ...extra, code: "billing_error" });
  }
  if (/prompt is too long|context (?:window|length)/i.test(details)) return typedFailure("context_overflow", "turn", false, stage, extra);
  if (type === "api_error" || (httpStatus !== undefined && httpStatus >= 500)) return typedFailure("server_error", "endpoint", true, stage, extra);
  if (type === "invalid_request_error" || (httpStatus !== undefined && httpStatus >= 400)) return typedFailure("bad_request", "turn", false, stage, extra);
  if (/\b(?:ECONNREFUSED|ECONNRESET|ENOTFOUND|ETIMEDOUT|fetch failed)\b/.test(details)) return typedFailure("network", "endpoint", true, stage, extra);
  return undefined;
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

class ClaudeCliRunner implements OodaRunner {
  readonly id = "claude-cli";
  readonly capabilities = {
    supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: false,
    enforcesHarnessToolList: false, supportsImages: true,
  };
  private readonly turns = new RunnerTurnSlots("Claude");
  private readonly host: OodaHostContext;

  constructor(host: OodaHostContext) { this.host = host; }

  get defaultModel(): string {
    const { model } = this.host.pluginConfig;
    return typeof model === "string" ? model : "claude-opus-5-6";
  }

  runTurn(req: TurnRequest): Promise<TurnResult> {
    return this.turns.run(req, (signal) => this.execute(req, signal));
  }

  private async execute(req: TurnRequest, turnSignal: AbortSignal): Promise<TurnResult> {
    const started = Date.now();
    const config = this.host.pluginConfig;
    const killGraceMs = nonnegativeInteger(config.killGraceMs, 1_250, MAX_TIMER_MS);
    const stderrMaxChars = nonnegativeInteger(config.stderrMaxChars, 4096);
    const toolSummaryMaxChars = nonnegativeInteger(config.toolSummaryMaxChars, 500);
    const idleTimeoutSec = typeof config.idleTimeoutSec === "number" && Number.isFinite(config.idleTimeoutSec) && config.idleTimeoutSec >= 0
      ? config.idleTimeoutSec : req.idleTimeoutSec ?? this.host.defaults.claudeIdleTimeoutSec;
    const idle = new AbortController();
    const signal = AbortSignal.any([turnSignal, idle.signal]);
    const autoApprove = req.autoApproveRunnerPrompts ?? this.host.defaults.autoApproveRunnerPrompts;
    const configuredMode = typeof config.permissionMode === "string" ? config.permissionMode : undefined;
    const permissionMode = !autoApprove && configuredMode === "bypassPermissions" ? "default"
      : configuredMode ?? (autoApprove ? "bypassPermissions" : "default");
    const workspace = this.host.workspace;
    const model = req.model ?? this.defaultModel;
    const effort = req.thinkingLevel === "minimal" ? "low" : req.thinkingLevel;
    const situated = req.contextStrategy === "situated";
    const nativeHandleId = situated ? undefined : req.nativeHandleId ?? undefined;
    const expectedHandleId = situated ? undefined : nativeHandleId ?? randomUUID();
    const resuming = Boolean(nativeHandleId);
    const prompt = buildRunnerPrompt(req);
    let text = "";
    let usage: TurnResult["usage"];
    let sent = false;
    const toolCalls: RunnerRecordedToolCall[] = [];
    let assistantStarted = false;
    let toolPermissionRequested = false;
    let foreignSessionEvent = false;
    let hookRan = false;
    let syntheticError: string | undefined;
    // Post-submit from the moment the prompt is written to stdin: the CLI may already be running native tools
    // the host never sees, so an idle timeout or error after that point must keep the opaque effect barrier.
    const stage = (): RunnerFailureStage => !sent ? "connect" : toolCalls.length ? "tool" : "stream";
    const result = (): TurnResult & { idleTimedOut?: true; failure?: TypedRunnerFailure } => ({
      runId: req.runId, sessionId: req.sessionId, runner: this.id, model, text, usage,
      nativeHandleId: sent ? expectedHandleId : nativeHandleId, toolCalls,
      durationMs: Date.now() - started, ...(signal.aborted && { aborted: true }),
      // An idle expiry is an outage, not a user abort: hosts may route around it before any output.
      ...(idle.signal.aborted && { idleTimedOut: true }),
      ...(idle.signal.aborted && !turnSignal.aborted && {
        failure: typedFailure("timeout", "runner", true, stage(), { code: "idle_timeout" }) }),
    });
    if (signal.aborted) return result();
    const tools = wireTools(this.host.listTools(req.allowedToolNames));
    if (signal.aborted) return result();
    const mcpCallIds = new Set<string>();
    // Native tool_use id -> its parent_tool_use_id (undefined = top level); active host (MCP) calls are `mcp:`-keyed.
    const nativeTools = new Map<string, string | undefined>();
    let finished = false;
    const watchdog = createStreamIdleWatchdog(idleTimeoutSec, () => {
      idle.abort();
      this.host.logger.warn("Claude CLI idle timeout", { runId: req.runId, idleTimeoutSec, idleTimedOut: true });
    });
    const nativeToolStarted = (id: string, parent: string | undefined) => {
      nativeTools.set(id, parent);
      watchdog.toolStarted(id);
    };
    const nativeToolEnded = (id: string) => {
      nativeTools.delete(id);
      watchdog.toolEnded(id);
      // A finished subagent cannot leave its own (or nested) orphaned tools pausing the watchdog.
      for (const [child, owner] of nativeTools) if (owner === id) nativeToolEnded(child);
    };
    const bridge = await startMcpBridge(tools, { runId: req.runId, signal },
      async (name, args, call) => {
        if (!sent) throw new Error("Claude turn has not sent a prompt");
        // The bridge sees the actual execution, even when Claude never echoes its result.
        const rpcId = call.toolCallId ?? randomUUID();
        const toolCallId = mcpCallIds.has(rpcId) ? randomUUID() : rpcId;
        mcpCallIds.add(toolCallId);
        const outcome = await recordHostToolCall({
          toolCallId, toolName: name, args, toolCalls, onEvent: req.onEvent, signal: call.signal,
          execute: () => this.host.executeTool(name, args, { ...call, toolCallId }),
          onActive: (delta) => {
            if (delta > 0) watchdog.toolStarted(`mcp:${toolCallId}`);
            else watchdog.toolEnded(`mcp:${toolCallId}`);
          },
        });
        if (!outcome.ok) throw outcome.error;
        return outcome.output;
      });
    try {
      if (signal.aborted) return result();
      const mcpConfig = await bridge.writeClaudeMcpConfigFile();
      if (signal.aborted) return result();
      const child = spawn(typeof config.command === "string" ? config.command : "claude", [
        "--print", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
        "--include-partial-messages", "--replay-user-messages", "--permission-prompt-tool", "stdio",
        "--permission-mode", permissionMode, "--model", model,
        "--system-prompt-snapshot", "off",
        ...(expectedHandleId === undefined ? ["--no-session-persistence"] : [resuming ? "--resume" : "--session-id", expectedHandleId]),
        ...(Array.isArray(config.extraArgs) ? config.extraArgs.filter((arg): arg is string => typeof arg === "string") : []),
        "--strict-mcp-config", "--mcp-config", mcpConfig,
      ], {
        cwd: workspace, stdio: "pipe", detached: process.platform !== "win32",
        // The harness owns workspace instructions and their visibility.
        env: { ...process.env, CLAUDE_CODE_DISABLE_CLAUDE_MDS: "1", ...(typeof config.configDir === "string" && { CLAUDE_CONFIG_DIR: config.configDir }),
          // Claude's effort environment variable takes precedence over CLI/settings defaults.
          ...(req.thinkingLevel === undefined ? {} : effort === "off"
            ? { CLAUDE_CODE_EFFORT_LEVEL: "auto", MAX_THINKING_TOKENS: "0" }
            : { CLAUDE_CODE_EFFORT_LEVEL: effort }),
        },
      });
      const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
      let childClosed = false;
      const closed = new Promise<void>((resolveClose) => child.once("close", () => {
        childClosed = true;
        resolveClose();
      }));
      const write = (value: unknown) => child.stdin.write(`${JSON.stringify(value)}\n`);
      const initializeId = randomUUID();
      const toolStarts = new Map<string, { name: string; time: number; args: Record<string, unknown> }>();
      const streamingNativeTools = new Map<string | undefined, Map<number, string>>();
      let streamedMessage = false;
      const observeAssistantContent = (part: Record<string, unknown>) => {
        if ((part.type === "tool_use" && typeof part.id === "string" && typeof part.name === "string") ||
          (part.type === "text" && typeof part.text === "string" && part.text) ||
          (part.type === "thinking" && typeof part.thinking === "string" && part.thinking) ||
          (part.type === "redacted_thinking" && typeof part.data === "string" && part.data)) {
          assistantStarted = true;
          syntheticError = undefined;
        }
      };
      const stderr = createStderrTail(child.stderr, stderrMaxChars);
      const append = (delta: string) => {
        text += delta;
        req.onEvent?.({ type: "delta", text: delta });
      };
      const turnError = (message: string, details: string): Error => {
        if (resuming && !assistantStarted && details.split("\n").some((line) =>
          /^(?:no (?:conversation|session) found with session id\b|no session found with id\b|session not found\s*(?::|$))/i.test(line.trim()))) {
          return Object.assign(new Error(message), { code: "MISSING_NATIVE_HANDLE" });
        }
        const rawStage = stage();
        let failure = claudeApiFailure(details, rawStage)
          ?? (syntheticError ? claudeApiFailure(syntheticError, rawStage) : undefined);
        // Claude CLI authenticates and requests model admission only after `initialize` + user message write (`sent = true`).
        // If Anthropic rejects admission before any assistant content, hook, or tool execution began, no side effect ran.
        const noProgressYet = !assistantStarted && !text && !streamedMessage && !toolPermissionRequested
          && !foreignSessionEvent && !hookRan && toolCalls.length === 0 && !nativeTools.size
          && !toolStarts.size && !mcpCallIds.size && !streamingNativeTools.size;
        if (failure && rawStage === "stream" && noProgressYet && PRE_ASSISTANT_ADMISSION_FAILURES.has(failure.kind)) {
          failure = { ...failure, stage: "connect", nativeSessionDirty: true };
        }
        return failure ? new OodaRunnerError(failure, { message }) : new Error(message);
      };
      let stop = (): void => {};
      let unexpectedEof = false;
      try {
        await new Promise<void>((resolveTurn, reject) => {
          const settle = (err?: Error) => {
            if (finished) return;
            finished = true;
            watchdog.stop();
            bridge.seal();
            if (err && !signal.aborted) reject(err);
            else resolveTurn();
          };
          stop = () => {
            if (finished) return;
            settle();
            killProcessGroup(child, "SIGINT");
          };
          const fail = (err: unknown) => settle(toError(err));
          child.on("error", (err) => {
            // A missing or non-executable CLI can never run this turn: skip the candidate.
            const code = object(err).code;
            if (code === "ENOENT" || code === "EACCES") {
              settle(new OodaRunnerError(typedFailure("candidate_unavailable", "runner", false, "preflight", { code: String(code) }),
                { message: `Claude CLI is not available: ${err.message}`, cause: err }));
            } else fail(err);
          });
          child.stdin.on("error", fail);
          lines.on("error", fail);
          lines.on("close", () => {
            if (!finished && !signal.aborted) unexpectedEof = true;
            settle();
          });
          child.on("close", (code, sig) => {
            const details = stderr();
            settle(turnError(`Claude CLI exited before result (${sig ?? code})${details ? `: ${details.trim()}` : ""}`, details));
          });
          signal.addEventListener("abort", stop, { once: true });

          const receive = async (line: string): Promise<void> => {
            if (finished || !line.trim()) return;
            const event = object(JSON.parse(line));
            if (expectedHandleId && typeof event.session_id === "string" && event.session_id !== expectedHandleId) {
              if (sent) foreignSessionEvent = true;
              return;
            }
            const resultError = event.type === "result" && (event.is_error === true || event.subtype !== "success");
            if (!sent && event.type !== "control_response" && !resultError) return;
            watchdog.touch();
            switch (event.type) {
              case "control_response": {
                const response = object(event.response);
                if (sent || response.request_id !== initializeId) break;
                if (response.subtype !== "success") throw new Error(`Claude initialize failed: ${String(response.error ?? response.subtype)}`);
                // Submitted as soon as the write is attempted, not when output arrives.
                sent = true;
                write({
                  type: "user", session_id: expectedHandleId ?? "", parent_tool_use_id: null,
                  message: { role: "user", content: [
                    { type: "text", text: prompt },
                    ...(req.images ?? []).map((image) => ({
                      type: "image", source: { type: "base64", media_type: image.mimeType, data: image.data },
                    })),
                  ] },
                });
                break;
              }
              case "control_request": {
                if (typeof event.request_id !== "string") break;
                const request = object(event.request);
                if (request.subtype !== "can_use_tool" || typeof request.tool_name !== "string") {
                  write({ type: "control_response", response: { subtype: "error", request_id: event.request_id, error: "Unsupported control request" } });
                  break;
                }
                toolPermissionRequested = true;
                const name = request.tool_name;
                const input = object(request.input);
                const allowed = name.startsWith(mcpPrefix)
                  ? tools.has(name.slice(mcpPrefix.length))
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
                const parent = typeof event.parent_tool_use_id === "string" ? event.parent_tool_use_id : undefined;
                if (stream.type === "message_start" || stream.type === "message_stop") {
                  streamingNativeTools.delete(parent);
                  if (stream.type === "message_start") streamedMessage = false;
                }
                // A new message from the same agent means its earlier tool_use blocks resolved: a tool whose
                // tool_result never arrived must not pause the idle watchdog forever. Parent-scoped, so a
                // subagent's message never clears the outer agent's tools (or any active host MCP call).
                if (stream.type === "message_start") {
                  for (const [id, owner] of nativeTools) if (owner === parent) nativeToolEnded(id);
                }
                if (stream.type === "content_block_start") {
                  const part = object(stream.content_block);
                  observeAssistantContent(part);
                  if (typeof stream.index === "number" && part.type === "tool_use" &&
                    typeof part.id === "string" && typeof part.name === "string" && !part.name.startsWith(mcpPrefix)) {
                    let blocks = streamingNativeTools.get(parent);
                    if (!blocks) streamingNativeTools.set(parent, blocks = new Map());
                    blocks.set(stream.index, part.id);
                  }
                } else if (stream.type === "content_block_stop" && typeof stream.index === "number") {
                  const blocks = streamingNativeTools.get(parent);
                  const toolCallId = blocks?.get(stream.index);
                  if (toolCallId !== undefined) {
                    blocks?.delete(stream.index);
                    if (!blocks?.size) streamingNativeTools.delete(parent);
                    nativeToolStarted(toolCallId, parent);
                  }
                }
                if (stream.type !== "content_block_delta") break;
                const delta = object(stream.delta);
                if (delta.type === "text_delta" && typeof delta.text === "string" && delta.text) {
                  assistantStarted = true;
                  streamedMessage = true;
                  append(delta.text);
                } else if (delta.type === "thinking_delta" && typeof delta.thinking === "string" && delta.thinking) {
                  assistantStarted = true;
                  req.onEvent?.({ type: "thinking", text: delta.thinking });
                }
                break;
              }
              case "system": {
                if (sent && typeof event.subtype === "string" && event.subtype.startsWith("hook_")) hookRan = true;
                break;
              }
              case "assistant": case "user": {
                // Claude CLI emits synthetic error-tagged assistant envelopes (e.g. error="authentication_failed")
                // right before the terminal error result; record the error tag as fallback classification without
                // treating it as real assistant progress or streaming it.
                if (event.type === "assistant" && typeof event.error === "string" && event.error.length > 0) {
                  if (event.parent_tool_use_id == null) syntheticError = event.error;
                  break;
                }
                const content = object(event.message).content;
                if (!Array.isArray(content)) break;
                for (const value of content) {
                  const part = object(value);
                  if (event.type === "assistant") {
                    observeAssistantContent(part);
                    if (part.type === "text" && typeof part.text === "string" && part.text && !streamedMessage) append(part.text);
                  }
                  if (event.type === "assistant" && part.type === "tool_use" && typeof part.id === "string" &&
                    typeof part.name === "string" && !part.name.startsWith(mcpPrefix) && !toolStarts.has(part.id)) {
                    const args = object(part.input);
                    const name = part.name;
                    nativeToolStarted(part.id, typeof event.parent_tool_use_id === "string" ? event.parent_tool_use_id : undefined);
                    toolStarts.set(part.id, { name, time: Date.now(), args });
                    req.onEvent?.({ type: "tool_start", toolCallId: part.id, toolName: name, args });
                  }
                  if (part.type === "tool_result" && typeof part.tool_use_id === "string") {
                    nativeToolEnded(part.tool_use_id);
                    const tool = toolStarts.get(part.tool_use_id);
                    if (!tool) continue;
                    toolStarts.delete(part.tool_use_id);
                    const durationMs = Date.now() - tool.time;
                    const isError = part.is_error === true;
                    const resultText = typeof part.content === "string" ? part.content : Array.isArray(part.content)
                      ? part.content.flatMap((item) => { const value = object(item); return value.type === "text" && typeof value.text === "string" ? [value.text] : []; }).join("\n") : "";
                    toolCalls.push({ toolCallId: part.tool_use_id, toolName: tool.name, args: tool.args, resultText, isError, durationMs });
                    req.onEvent?.({ type: "tool_end", toolCallId: part.tool_use_id, toolName: tool.name,
                      durationMs, isError, summary: boundSummary(resultText, toolSummaryMaxChars) });
                  }
                }
                if (event.type === "assistant") streamedMessage = false;
                break;
              }
              case "result": {
                if (resultError) {
                  const error = typeof event.result === "string" ? event.result : Array.isArray(event.errors) ? event.errors.join("\n") : event.subtype;
                  settle(turnError(`Claude turn failed: ${String(error)}`, String(error)));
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
          else {
            watchdog.touch();
            write({ type: "control_request", request_id: initializeId, request: {
              subtype: "initialize", appendSystemPrompt: req.systemPrompt,
            } });
          }
        });
      } finally {
        watchdog.stop();
        signal.removeEventListener("abort", stop);
        lines.close();
        child.stdin.end();
        if (!childClosed) await stopChild(child, closed, killGraceMs);
      }
      if (unexpectedEof) {
        const details = stderr();
        throw turnError(`Claude CLI stdout closed unexpectedly before result${details ? `: ${details.trim()}` : ""}`, details);
      }
    } finally {
      await bridge.close();
    }
    return result();
  }

  async steer(_sessionId: string, _text: string): Promise<boolean> {
    // Sending another stream-json user message starts a new query, not a live steer.
    return false;
  }

  async abort(sessionId: string): Promise<boolean> {
    return this.turns.abort(sessionId);
  }

  dispose(): Promise<void> {
    return this.turns.dispose();
  }
}

const manifest: OodaPluginManifest = JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8"));

export default defineOodaPlugin({
  manifest,
  register(api) { api.registerRunner(new ClaudeCliRunner(api.host)); },
});
