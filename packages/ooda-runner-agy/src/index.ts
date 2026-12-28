import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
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
  buildRunnerPrompt, createStderrTail, killProcessGroup, RunnerTurnSlots, stopChild, toError,
} from "@unblocklabs/ooda-sdk/runner";

function object(value: unknown): Record<string, unknown> {
  return isRecord(value) ? value : {};
}

const nonemptyString = (value: unknown): string | undefined => typeof value === "string" && value.trim() ? value : undefined;

function boundSummary(text: string, maxChars: number): string {
  if (maxChars === 0 || text.length <= maxChars) return text;
  return maxChars <= 1 ? text.slice(0, maxChars) : `${text.slice(0, maxChars - 1)}…`;
}

/**
 * Classifies an `agy` turn error from its free-text `result.error` or stderr.
 * Returns undefined when nothing identifies the cause; the host then classifies conservatively.
 */
export function agyApiFailure(details: string, stage: RunnerFailureStage): TypedRunnerFailure | undefined {
  // A number is an HTTP status only when the text says so ("HTTP 401", "status: 503", `"code": 429`), never "401 ms".
  const status = Number(/(?:http|status|code)["':\s=]+(40[0-3]|429|50[0-4]|529)\b/i.exec(details)?.[1]) || undefined;
  const extra = status ? { httpStatus: status } : {};
  if (/prompt is too long|context (?:window|length)|maximum context|token limit/i.test(details)) {
    return typedFailure("context_overflow", "turn", false, stage, extra);
  }
  if (status === 401 || status === 403 || /authentication required|not authenticated|not logged in|unauthenticated|invalid credentials|oauth.*expired/i.test(details)) {
    return typedFailure("auth_invalid", "credential", false, stage, extra);
  }
  // Before billing: Gemini's quota error reads "You exceeded your current quota, please check your plan and billing details".
  if (/quota exceeded|exceeded .*quota|resource_exhausted/i.test(details)) return typedFailure("rate_limit", "credential", true, stage, extra);
  if (status === 429 || /rate limit|too many requests/i.test(details)) return typedFailure("rate_limit", "endpoint", true, stage, extra);
  if (status === 402 || /billing[_ ]error|payment required|insufficient credits|credit balance is too low/i.test(details)) return typedFailure("billing", "credential", false, stage, extra);
  if (status === 503 || status === 529 || /overloaded|service unavailable|temporarily unavailable|backend unavailable|\b503\s+unavailable\b|\bUNAVAILABLE\b/.test(details)) return typedFailure("overload", "endpoint", true, stage, extra);
  if ((status !== undefined && status >= 500) || /internal error/i.test(details)) return typedFailure("server_error", "endpoint", true, stage, extra);
  if (status === 400 || /invalid model selection|invalid effort|invalid_argument|bad request/i.test(details)) {
    return typedFailure("bad_request", "turn", false, stage, extra);
  }
  if (/ECONNREFUSED|ECONNRESET|ENOTFOUND|ETIMEDOUT|fetch failed/i.test(details)) return typedFailure("network", "endpoint", true, stage, extra);
  return undefined;
}

class AgyCliRunner implements OodaRunner {
  readonly id = "agy-cli";
  readonly capabilities = {
    supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: false,
    enforcesHarnessToolList: false, supportsImages: false, bridgesHarnessTools: false,
  };
  private readonly turns = new RunnerTurnSlots("Antigravity");
  private readonly host: OodaHostContext;
  /** agy has no system-prompt flag, so a changed prompt is resent as text: the hash each conversation last answered to. */
  private readonly lastSystemPromptHash = new Map<string, string>();

  constructor(host: OodaHostContext) { this.host = host; }

  get defaultModel(): string {
    const { model } = this.host.pluginConfig;
    return typeof model === "string" ? model : "gemini-4-neon-medium";
  }

  runTurn(req: TurnRequest): Promise<TurnResult> {
    return this.turns.run(req, (signal) => this.execute(req, signal));
  }

  private cliArgs(req: TurnRequest, model: string, nativeHandleId: string | undefined): string[] {
    const config = this.host.pluginConfig;
    const effort = req.thinkingLevel === "minimal" ? "low" : req.thinkingLevel;
    const autoApprove = req.autoApproveRunnerPrompts ?? this.host.defaults.autoApproveRunnerPrompts;
    const mode = nonemptyString(config.mode);
    const agent = nonemptyString(config.agent);
    const settings = isRecord(config.settings) ? JSON.stringify(config.settings) : nonemptyString(config.settings);
    return [
      "--input-format", "stream-json", "--output-format", "stream-json", "--disable-slash-commands", "--model", model,
      // Orchestrator models have a fixed effort.
      ...(effort && effort !== "off" && !/^gemini-pro-orchestrator\b/i.test(model) ? ["--effort", effort] : []),
      ...(nativeHandleId ? ["--conversation", nativeHandleId] : []),
      ...(autoApprove && config.dangerouslySkipPermissions !== false ? ["--dangerously-skip-permissions"] : []),
      ...(mode ? ["--mode", mode] : []),
      ...(config.sandbox === true ? ["--sandbox"] : []),
      ...(agent ? ["--agent", agent] : []),
      ...(settings ? ["--settings", settings] : []),
      ...(Array.isArray(config.extraArgs) ? config.extraArgs.filter((arg): arg is string => typeof arg === "string") : []),
    ];
  }

  private async execute(req: TurnRequest, turnSignal: AbortSignal): Promise<TurnResult> {
    const started = Date.now();
    const config = this.host.pluginConfig;
    const killGraceMs = nonnegativeInteger(config.killGraceMs, 1_250, MAX_TIMER_MS);
    const stderrMaxChars = nonnegativeInteger(config.stderrMaxChars, 4096);
    const toolSummaryMaxChars = nonnegativeInteger(config.toolSummaryMaxChars, 500);
    const idleTimeoutSec = typeof config.idleTimeoutSec === "number" && Number.isFinite(config.idleTimeoutSec) && config.idleTimeoutSec >= 0
      ? config.idleTimeoutSec : 600;
    const idle = new AbortController();
    const signal = AbortSignal.any([turnSignal, idle.signal]);
    const model = req.model ?? this.defaultModel;
    const situated = req.contextStrategy === "situated";
    const nativeHandleId = situated ? undefined : req.nativeHandleId || undefined;
    const resuming = Boolean(nativeHandleId);
    const systemPrompt = req.systemPrompt?.trim();
    const systemPromptHash = systemPrompt ? createHash("sha256").update(systemPrompt).digest("hex") : undefined;
    const sendSystemPrompt = !nativeHandleId || this.lastSystemPromptHash.get(nativeHandleId) !== systemPromptHash;
    const prompt = [sendSystemPrompt && systemPrompt, buildRunnerPrompt(req),
      req.images?.length && `[Note: ${req.images.length} image attachment(s) omitted because agy-cli stream-json input supports text only.]`,
    ].filter(Boolean).join("\n\n");
    let conversationId = nativeHandleId;
    let text = "";
    let usage: TurnResult["usage"];
    let sent = false;
    let assistantStarted = false;
    let toolStarted = false;
    let stepStarted = false;
    const toolCalls: RunnerRecordedToolCall[] = [];
    // Post-submit once the prompt is written: agy runs native tools the host cannot fence.
    const stage = (): RunnerFailureStage => !sent ? "connect" : toolStarted ? "tool" : "stream";
    const result = (): TurnResult & { idleTimedOut?: true; failure?: TypedRunnerFailure } => ({
      runId: req.runId, sessionId: req.sessionId, runner: this.id, model, text, usage,
      nativeHandleId: conversationId, toolCalls,
      durationMs: Date.now() - started, ...(signal.aborted && { aborted: true }),
      // An idle expiry is an outage, not a user abort: hosts may route around it before any output.
      ...(idle.signal.aborted && { idleTimedOut: true }),
      ...(idle.signal.aborted && !turnSignal.aborted && {
        failure: typedFailure("timeout", "runner", true, stage(), { code: "idle_timeout" }) }),
    });
    if (signal.aborted) return result();

    const watchdog = createStreamIdleWatchdog(idleTimeoutSec, () => {
      idle.abort();
      this.host.logger.warn("Antigravity CLI idle timeout", { runId: req.runId, idleTimeoutSec, idleTimedOut: true });
    });
    const child = spawn(nonemptyString(config.command) ?? "agy", this.cliArgs(req, model, nativeHandleId), {
      cwd: this.host.workspace, stdio: "pipe", detached: process.platform !== "win32",
    });
    const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
    let childClosed = false;
    const closed = new Promise<void>((resolveClose) => child.once("close", () => {
      childClosed = true;
      resolveClose();
    }));
    const stderr = createStderrTail(child.stderr, stderrMaxChars);
    /** Keyed by conversation and step: a subagent's step numbers overlap its parent's. */
    const activeTools = new Map<string, { conversation: string; index: number; toolCallId: string; name: string; args: Record<string, unknown>; time: number }>();

    const turnError = (message: string, details: string): Error => {
      const noProgressYet = !assistantStarted && !toolStarted && !stepStarted;
      if (resuming && noProgressYet && /no conversation found|conversation .* not found|unknown conversation/i.test(details)) {
        return Object.assign(new Error(message), { code: "MISSING_NATIVE_HANDLE" });
      }
      let failure = agyApiFailure(details, stage());
      // agy requests model admission only after the prompt is written. Rejected before any assistant text or tool, no
      // side effect ran, so the turn may be replayed elsewhere; only the native conversation is dirty.
      if (failure && sent && noProgressYet && PRE_ASSISTANT_ADMISSION_FAILURES.has(failure.kind)) {
        failure = { ...failure, stage: "connect", nativeSessionDirty: true };
      }
      const error = failure ? new OodaRunnerError(failure, { message }) : new Error(message);
      return toolCalls.length ? Object.assign(error, { partialToolCalls: toolCalls }) : error;
    };
    const exitError = (what: string): Error => {
      const details = stderr().trim();
      // The cause is what agy said last; earlier log lines may mention unrelated errors.
      const lastLines = details.split("\n").filter((line) => line.trim()).slice(-3).join("\n");
      return turnError(`Antigravity CLI ${what}${details ? `: ${details}` : ""}`, lastLines);
    };

    const append = (delta: string) => {
      text += delta;
      req.onEvent?.({ type: "delta", text: delta });
    };
    const startTool = (step: Record<string, unknown>) => {
      const info = object(step.tool_info);
      const tool = {
        toolCallId: randomUUID(), name: nonemptyString(step.tool_name) ?? nonemptyString(info.name) ?? "tool",
        // Steps that spawn subagents carry subagent_info instead of tool_info.
        args: object(info.parameters ?? step.subagent_info), time: Date.now(),
      };
      req.onEvent?.({ type: "tool_start", toolCallId: tool.toolCallId, toolName: tool.name, args: tool.args });
      return tool;
    };
    const receiveTool = (step: Record<string, unknown>) => {
      toolStarted = true;
      const conversation = nonemptyString(step.conversation_id) ?? "";
      const index = typeof step.step_index === "number" ? step.step_index : undefined;
      const key = index === undefined ? undefined : `${conversation}:${index}`;
      if (step.state === "ACTIVE") {
        // An unnumbered step could never be matched to its end and would pause the watchdog forever: report it once done.
        if (key === undefined || index === undefined || activeTools.has(key)) return;
        watchdog.toolStarted(key);
        activeTools.set(key, { conversation, index, ...startTool(step) });
      } else {
        // Any other state ends the step. A short call may emit only its DONE.
        const { toolCallId, name, args, time } = (key !== undefined && activeTools.get(key)) || startTool(step);
        if (key !== undefined) {
          activeTools.delete(key);
          watchdog.toolEnded(key);
        }
        const info = object(step.tool_info);
        const isError = Boolean(info.error) || /ERROR|FAIL|CANCEL|INTERRUPT|INVALID/i.test(String(step.state));
        const error = object(info.error);
        const output = typeof info.output === "string" ? info.output : info.output == null ? "" : JSON.stringify(info.output);
        const errorText = typeof info.error === "string" ? info.error
          : [error.type, error.message].filter((part) => typeof part === "string" && part).join(": ");
        const resultText = [output, errorText].filter(Boolean).join("\n");
        const durationMs = typeof step.duration_seconds === "number" ? Math.round(step.duration_seconds * 1000) : Date.now() - time;
        toolCalls.push({ toolCallId, toolName: name, args, resultText, isError, durationMs });
        req.onEvent?.({ type: "tool_end", toolCallId, toolName: name, durationMs, isError,
          summary: boundSummary(resultText, toolSummaryMaxChars) });
      }
    };

    /** The model speaking again means its earlier tools resolved: one whose end never arrived must not pause the watchdog forever. */
    const releaseOrphanedTools = (step: Record<string, unknown>) => {
      const conversation = nonemptyString(step.conversation_id) ?? "";
      const responseIndex = typeof step.step_index === "number" ? step.step_index : Infinity;
      // A late update of an earlier response says nothing about a tool started after it. The entry stays for a late end.
      for (const [key, tool] of activeTools) if (tool.conversation === conversation && tool.index < responseIndex) watchdog.toolEnded(key);
    };

    let finished = false;
    let unexpectedEof = false;
    let stop = (): void => {};
    try {
      await new Promise<void>((resolveTurn, reject) => {
        const settle = (err?: Error) => {
          if (finished) return;
          finished = true;
          watchdog.stop();
          if (err && !signal.aborted) reject(err);
          else resolveTurn();
        };
        stop = () => {
          if (finished) return;
          settle();
          killProcessGroup(child, "SIGINT");
        };
        const receive = (line: string): void => {
          if (finished || !line.trim()) return;
          let event: Record<string, unknown>;
          try { event = object(JSON.parse(line)); }
          catch { return settle(turnError(`Antigravity CLI wrote invalid stream-json: ${line}`, line)); }
          watchdog.touch();
          const captureConversation = (id: unknown) => {
            if (!situated) conversationId ??= nonemptyString(id);
          };
          switch (event.event) {
            case "init":
              if (!situated) conversationId = nonemptyString(event.conversation_id) ?? conversationId;
              break;
            case "step_update": {
              const step = object(event.step_update);
              captureConversation(step.conversation_id);
              const stepConversation = nonemptyString(step.conversation_id);
              if (step.step_type !== "user_input") stepStarted = true;
              if (step.step_type === "agent_response") {
                releaseOrphanedTools(step);
                if (typeof step.text_delta !== "string" || !step.text_delta) break;
                // Subagent responses on another conversation_id must not stream into the parent's reply.
                if (stepConversation && conversationId && stepConversation !== conversationId) break;
                assistantStarted = true;
                append(step.text_delta);
              } else if (step.step_type === "tool") receiveTool(step);
              break;
            }
            case "result": {
              watchdog.resetTools();
              const res = object(event.result);
              captureConversation(res.conversation_id);
              const tokens = object(res.usage);
              const count = (key: string) => typeof tokens[key] === "number" ? tokens[key] : undefined;
              usage = { inputTokens: count("input_tokens"), outputTokens: count("output_tokens"), cacheReadTokens: count("cache_read_tokens") };
              if (res.status !== "SUCCESS") {
                const error = String(res.error || res.status);
                settle(turnError(`Antigravity turn failed: ${error}`, error));
                break;
              }
              // An empty response never wipes text already streamed.
              if (typeof res.response === "string" && res.response) {
                if (!text) append(res.response);
                text = res.response;
              }
              settle();
              break;
            }
          }
        };
        child.on("error", (err) => {
          // A missing or non-executable CLI can never run this turn: skip the candidate.
          const code = object(err).code;
          if (code === "ENOENT" || code === "EACCES") {
            settle(new OodaRunnerError(typedFailure("candidate_unavailable", "runner", false, "preflight", { code }),
              { message: `Antigravity CLI is not available: ${err.message}`, cause: err }));
          } else settle(err);
        });
        // agy may reject its flags or login and exit before reading stdin; its result event or stderr says why, EPIPE does not.
        child.stdin.on("error", () => {});
        lines.on("error", (err) => settle(toError(err)));
        lines.on("line", (line) => {
          try { receive(line); } catch (err) { settle(toError(err)); }
        });
        lines.on("close", () => {
          if (!finished && !signal.aborted) unexpectedEof = true;
          settle();
        });
        child.on("close", (code, sig) => settle(exitError(`exited before result (${sig ?? code})`)));
        signal.addEventListener("abort", stop, { once: true });
        if (signal.aborted) return stop();
        watchdog.touch();
        // Until this turn succeeds, which system prompt a resumed conversation holds is unknown.
        if (nativeHandleId && sendSystemPrompt) this.lastSystemPromptHash.delete(nativeHandleId);
        // Submitted as soon as the write is attempted, not when output arrives.
        sent = true;
        child.stdin.write(`${JSON.stringify({ event: "user", message: { content: prompt } })}\n`);
        // Closing stdin ends the session after this turn; agy then exits 0.
        child.stdin.end();
      });
    } finally {
      watchdog.stop();
      signal.removeEventListener("abort", stop);
      lines.close();
      if (!childClosed) await stopChild(child, closed, killGraceMs);
    }
    if (unexpectedEof) throw exitError("stdout closed unexpectedly before result");
    if (!signal.aborted && conversationId && systemPromptHash) this.lastSystemPromptHash.set(conversationId, systemPromptHash);
    return result();
  }

  async steer(_sessionId: string, _text: string): Promise<boolean> {
    // Another stream-json user message starts a new turn, not a live steer.
    return false;
  }

  async abort(sessionId: string): Promise<boolean> {
    return this.turns.abort(sessionId);
  }

  async dispose(): Promise<void> {
    await this.turns.dispose();
    this.lastSystemPromptHash.clear();
  }
}

const manifest: OodaPluginManifest = JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8"));

export default defineOodaPlugin({
  manifest,
  register(api) { api.registerRunner(new AgyCliRunner(api.host)); },
});
