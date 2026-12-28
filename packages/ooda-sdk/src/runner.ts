/**
 * @unblocklabs/ooda-sdk/runner — Node-only helpers shared by CLI-backed runners (Claude, Codex, Antigravity).
 * Not part of the zero-import SDK root: this subpath may use node:* modules.
 */
import type { ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import type { Readable } from "node:stream";
import { isRecord, startTimer } from "./index.js";
import type {
  RunnerRecordedToolCall, RunnerTurnRequest, RunnerTurnResult, ToolContentItem, ToolExecutionResult, TurnEvent,
} from "./index.js";

export function toError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

export function toolResultText(content: readonly ToolContentItem[]): string {
  return content.flatMap((part) => part.type === "text" ? [part.text] : []).join("\n");
}

/** Signal the child's process group (POSIX, `detached` spawn), falling back to the child itself. */
export function killProcessGroup(child: ChildProcess, signal: NodeJS.Signals): void {
  if (child.pid && process.platform !== "win32") {
    try {
      process.kill(-child.pid, signal);
      return;
    } catch (error) {
      if (isRecord(error) && error.code === "ESRCH") return;
    }
  }
  child.kill(signal);
}

/**
 * Wait for `closed`, escalating SIGTERM then SIGKILL within `killGraceMs`. 0 kills immediately.
 * Callers close stdin first and skip this when the child already closed.
 */
export async function stopChild(child: ChildProcess, closed: Promise<void>, killGraceMs: number): Promise<void> {
  if (killGraceMs === 0) {
    killProcessGroup(child, "SIGKILL");
    await closed;
    return;
  }
  const term = startTimer(Math.min(250, Math.floor(killGraceMs / 2)), () => killProcessGroup(child, "SIGTERM"));
  const force = startTimer(killGraceMs, () => killProcessGroup(child, "SIGKILL"));
  try { await closed; } finally { term(); force(); }
}

/** Keep the last `maxChars` of a child's stderr (0 = unlimited). */
export function createStderrTail(stream: Readable, maxChars: number): () => string {
  let tail = "";
  stream.setEncoding("utf8");
  stream.on("data", (chunk: string) => {
    tail += chunk;
    if (maxChars) tail = tail.slice(-maxChars);
  });
  return () => tail;
}

/** Wake context, transcript events the native session has not seen, and the prompt. */
export function buildRunnerPrompt(req: RunnerTurnRequest): string {
  const situated = req.contextStrategy === "situated";
  const background = req.recentEvents?.flatMap((event) =>
    (!req.nativeHandleId || situated || event.seq > (req.coveredThroughSeq ?? 0)) && typeof event.payload.text === "string"
      ? [{ role: event.role, text: event.payload.text }] : []) ?? [];
  return [...req.wakeContextBlocks,
    ...(background.length ? [`Recent transcript (context only):\n${JSON.stringify(background)}`] : []), req.prompt,
  ].filter(Boolean).join("\n\n");
}

export interface RunnerTurnSlot {
  readonly controller: AbortController;
  readonly done: Promise<RunnerTurnResult>;
  steer?: (text: string) => Promise<boolean>;
}

/** One active turn per session, with the runner's abort/steer/dispose bookkeeping. */
export class RunnerTurnSlots {
  private readonly active = new Map<string, RunnerTurnSlot>();
  private readonly label: string;
  private disposed = false;

  /** `label` names errors, e.g. "Claude" → "Claude CLI runner is disposed". */
  constructor(label: string) { this.label = label; }

  /**
   * Reserve the session's slot, then run `execute` on a later microtask. The slot is registered before
   * `execute` (and any listTools or other host callback that can re-enter dispose/abort) runs.
   */
  async run(req: RunnerTurnRequest,
    execute: (signal: AbortSignal, slot: RunnerTurnSlot) => Promise<RunnerTurnResult>): Promise<RunnerTurnResult> {
    if (this.disposed) throw new Error(`${this.label} CLI runner is disposed`);
    if (this.active.has(req.sessionId)) throw new Error(`${this.label} turn already active for ${req.sessionId}`);
    const controller = new AbortController();
    const signal = req.signal ? AbortSignal.any([req.signal, controller.signal]) : controller.signal;
    const done = Promise.resolve().then(() => execute(signal, slot));
    const slot: RunnerTurnSlot = { controller, done };
    this.active.set(req.sessionId, slot);
    try {
      return await done;
    } finally {
      this.active.delete(req.sessionId);
    }
  }

  async steer(sessionId: string, text: string): Promise<boolean> {
    return this.active.get(sessionId)?.steer?.(text) ?? false;
  }

  abort(sessionId: string): boolean {
    const slot = this.active.get(sessionId);
    if (!slot) return false;
    slot.controller.abort();
    return true;
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    const slots = [...this.active.values()];
    for (const slot of slots) slot.controller.abort();
    await Promise.allSettled(slots.map((slot) => slot.done));
  }
}

const WIRE_NAME = /^[A-Za-z0-9_-]{1,64}$/;
export const WIRE_ALIAS_PREFIX = "ooda_tool_";

/**
 * Snapshot tools under names model APIs accept (stable across resumes). Valid names pass through; others
 * become `ooda_tool_<stem>_<sha256/24>`, suffixed `_<n>` on a collision.
 * - `reservePrefix: true` (Claude): valid names that start with the alias prefix are aliased too, in tool order.
 * - `reservePrefix: false` (Codex): every valid name passes through and claims its name before any alias.
 */
export function wireToolNames<T extends { readonly name: string }>(
  tools: readonly T[], { reservePrefix }: { reservePrefix: boolean },
): Map<string, T> {
  const direct = (name: string) => WIRE_NAME.test(name) && !(reservePrefix && name.startsWith(WIRE_ALIAS_PREFIX));
  const registry = new Map<string, T>();
  if (!reservePrefix) for (const tool of tools) if (direct(tool.name)) registry.set(tool.name, tool);
  for (const tool of tools) {
    if (direct(tool.name)) {
      if (reservePrefix) registry.set(tool.name, tool);
      continue;
    }
    const stem = tool.name.replace(/[^A-Za-z0-9_-]/g, "_").slice(0, 29);
    const hash = createHash("sha256").update(tool.name).digest("hex").slice(0, 24);
    const alias = `${WIRE_ALIAS_PREFIX}${stem}_${hash}`;
    let wireName = alias;
    for (let suffix = 1; registry.has(wireName); suffix++) {
      const tail = `_${suffix}`;
      wireName = alias.slice(0, 64 - tail.length) + tail;
    }
    registry.set(wireName, tool);
  }
  return registry;
}

export interface HostToolCall {
  toolCallId: string;
  toolName: string;
  args: Record<string, unknown>;
  toolCalls: RunnerRecordedToolCall[];
  onEvent?: (event: TurnEvent) => void;
  /** Checked after `tool_start`, before `execute`. */
  signal?: AbortSignal;
  execute(): Promise<ToolExecutionResult>;
  /** Brackets the host call (+1 before, -1 after), e.g. for idle-watchdog accounting. */
  onActive?(delta: 1 | -1): void;
  /** Emit `tool_start` only once the host accepts the call; a failed call is then neither emitted nor recorded. */
  deferStartUntilAccepted?: boolean;
}

export type HostToolCallOutcome =
  & { isError: boolean; resultText: string; recorded: boolean }
  & ({ ok: true; output: ToolExecutionResult } | { ok: false; error: unknown });

/** Execute a host tool, emitting `tool_start`/`tool_end` and recording the call. Never throws for a tool failure. */
export async function recordHostToolCall(call: HostToolCall): Promise<HostToolCallOutcome> {
  const { toolCallId, toolName, args, onEvent, deferStartUntilAccepted = false } = call;
  const time = Date.now();
  let settled: { ok: true; output: ToolExecutionResult } | { ok: false; error: unknown };
  let isError: boolean;
  let resultText: string;
  call.onActive?.(1);
  try {
    if (!deferStartUntilAccepted) onEvent?.({ type: "tool_start", toolCallId, toolName, args });
    call.signal?.throwIfAborted();
    const output = await call.execute();
    isError = output.isError ?? false;
    resultText = toolResultText(output.content);
    settled = { ok: true, output };
  } catch (error) {
    isError = true;
    resultText = String(error);
    settled = { ok: false, error };
  } finally {
    call.onActive?.(-1);
  }
  if (deferStartUntilAccepted && isError) return { ...settled, isError, resultText, recorded: false };
  if (deferStartUntilAccepted) onEvent?.({ type: "tool_start", toolCallId, toolName, args });
  const durationMs = Date.now() - time;
  call.toolCalls.push({ toolCallId, toolName, args, resultText, isError, durationMs });
  onEvent?.({ type: "tool_end", toolCallId, toolName, isError, durationMs, summary: resultText });
  return { ...settled, isError, resultText, recorded: true };
}
