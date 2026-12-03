import { randomUUID } from "node:crypto";
import type { DispatchTurnInput, OodaEngine } from "../core/engine.ts";
import type { HarnessEventBus } from "../core/events.ts";
import type { StateDb } from "../store/db.ts";
import type { BackendKind, ChildRunRecord, OodaConfig, Principal, ThinkingLevel, TurnEvent } from "../types.ts";

interface SpawnInput {
  parentSessionId: string;
  principal: Principal;
  task: string;
  label?: string;
  backend?: BackendKind;
  model?: string;
  thinkingLevel?: ThinkingLevel;
}

interface ChildWork {
  child: ChildRunRecord;
  turn: DispatchTurnInput;
  killed: boolean;
  started: boolean;
  done: Promise<ChildRunRecord>;
  resolve: (child: ChildRunRecord) => void;
  reject: (err: unknown) => void;
}

export class SubagentManager {
  private readonly work = new Map<string, ChildWork>();
  private readonly pending = new Set<ChildWork>();
  private running = 0;
  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly engine: OodaEngine;
  private readonly bus: HarnessEventBus;

  constructor(cfg: OodaConfig, db: StateDb, engine: OodaEngine, bus: HarnessEventBus) {
    this.cfg = cfg;
    this.db = db;
    this.engine = engine;
    this.bus = bus;
  }

  spawn(input: SpawnInput): ChildRunRecord {
    if (!this.cfg.subagents.enabled) throw new Error("Subagents are disabled");
    if (!input.task.trim()) throw new Error("task is required");
    const runId = randomUUID();
    const backend = input.backend ?? this.cfg.subagents.defaultBackend ?? this.cfg.runtime.backend;
    const model = input.model ?? this.cfg.subagents.defaultModel;
    // Labels are emitted as telemetry; keep the task text out of them by default.
    const label = input.label ?? "subagent";
    const { medium, channelId, threadId } = input.principal;
    // A child can report back to the same room; it must not gain private bootstrap context.
    const chatType = input.principal.chatType;
    const principal: Principal = {
      ...input.principal, medium: "subagent",
      chatType: chatType === "channel" || chatType === "group" ? chatType : "internal",
    };
    const session = this.db.ensureSession({ sessionKey: `subagent:${runId}`, lane: "subagent", principal, title: label }, input.parentSessionId);
    const child: ChildRunRecord = {
      runId, childSessionId: session.sessionId, parentSessionId: input.parentSessionId, label, task: input.task,
      runner: backend, model, status: "running", medium, channelId: channelId ?? null,
      threadId: threadId ?? null, cardMessageId: null, startedAt: Date.now(),
      endedAt: null, resultText: null, error: null,
    };
    const turn: DispatchTurnInput = {
      sessionKey: session.sessionKey, lane: "subagent", prompt: input.task, runner: backend, model: model ?? undefined,
      thinkingLevel: input.thinkingLevel, parentSessionId: input.parentSessionId, title: label,
      principal,
      onEvent: (event) => { if (!work.killed) this.progress(child, event); },
    };
    let resolve!: ChildWork["resolve"];
    let reject!: ChildWork["reject"];
    const done = new Promise<ChildRunRecord>((yes, no) => { resolve = yes; reject = no; });
    // Spawns are background work; report persistence failures even without a waiter.
    void done.catch((err: unknown) => console.error(`[subagent] ${runId}:`, err));
    const work: ChildWork = { child, turn, killed: false, started: false, done, resolve, reject };
    this.db.upsertChildRun(child);
    this.work.set(runId, work);
    this.pending.add(work);
    this.bus.emit("child.lifecycle", { type: "spawned", child });
    this.drain();
    return child;
  }

  get(runId: string): ChildRunRecord | null {
    return this.db.getChildRun(runId);
  }

  list(parentSessionId?: string): ChildRunRecord[] {
    return this.db.listChildRuns(parentSessionId, -1); // SQLite LIMIT -1: all children
  }

  async wait(runId: string, timeoutMs?: number, signal?: AbortSignal): Promise<ChildRunRecord | null> {
    const work = this.work.get(runId);
    if (!work || signal?.aborted || timeoutMs === 0) return this.get(runId);
    if (timeoutMs === undefined && !signal) return work.done;
    if (timeoutMs !== undefined && (!Number.isInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 2_147_483_647)) {
      throw new Error("timeoutMs must be within Node's timer range (0–2147483647)");
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    let cancel!: () => void;
    try {
      const interrupted = new Promise<void>((resolve) => { cancel = () => resolve(); });
      if (timeoutMs !== undefined) timer = setTimeout(cancel, timeoutMs);
      signal?.addEventListener("abort", cancel, { once: true });
      return await Promise.race([work.done, interrupted]) ?? this.get(runId);
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", cancel);
    }
  }

  async steer(runId: string, text: string): Promise<boolean> {
    const work = this.work.get(runId);
    return work?.started && !work.killed ? this.engine.steer(work.child.childSessionId, text) : false;
  }

  async kill(runId: string): Promise<boolean> {
    const work = this.work.get(runId);
    if (!work || work.killed) return false;
    work.killed = true;
    if (this.pending.delete(work)) {
      this.finish(work, { status: "killed" });
    } else if (work.started) {
      this.abort(work);
    }
    return true;
  }

  async dispose(): Promise<void> {
    const work = [...this.work.values()];
    await Promise.allSettled(work.map((item) => this.kill(item.child.runId)));
    await Promise.allSettled(work.map((item) => item.done));
  }

  private abort(work: ChildWork): void {
    void this.engine.abort(work.child.childSessionId).catch((err: unknown) => {
      console.error(`[subagent] ${work.child.runId}: abort failed`, err);
    });
  }

  private drain(): void {
    const max = this.cfg.subagents.maxConcurrent;
    for (const work of this.pending) {
      if (max > 0 && this.running >= max) return;
      this.pending.delete(work);
      this.running++;
      void this.execute(work).catch(work.reject).finally(() => {
        this.running--;
        this.drain();
      });
    }
  }

  private async execute(work: ChildWork): Promise<void> {
    // The engine acquires its keyed queue asynchronously. Handle kills between dispatch and start.
    const unsubscribe = this.bus.on("turn.started", ({ sessionId, source }) => {
      if (sessionId !== work.child.childSessionId || source !== work.turn.principal) return;
      work.started = true;
      if (work.killed) this.abort(work);
    });
    let outcome: Pick<ChildRunRecord, "status"> & Partial<Pick<ChildRunRecord, "resultText" | "error">>;
    try {
      const result = await this.engine.runTurn(work.turn);
      outcome = result.aborted ? { status: "failed", error: "Agent turn aborted" }
        : { status: "completed", resultText: result.text };
    } catch (err) {
      outcome = { status: "failed", error: err instanceof Error ? err.message : String(err) };
    } finally {
      unsubscribe();
    }
    this.finish(work, work.killed ? { status: "killed" } : outcome);
  }

  private finish(work: ChildWork, outcome: Pick<ChildRunRecord, "status"> & Partial<Pick<ChildRunRecord, "resultText" | "error">>): void {
    const child = { ...work.child, ...outcome, endedAt: Date.now() };
    try {
      this.db.upsertChildRun(child);
      const stored = this.get(child.runId) ?? child; // Preserve a delivery card set while the child ran.
      work.resolve(stored);
      this.bus.emit("child.lifecycle", { type: "ended", child: stored });
    } catch (err) {
      work.reject(err);
      throw err;
    } finally {
      this.work.delete(child.runId);
    }
  }

  private progress(child: ChildRunRecord, event: TurnEvent): void {
    const { runId, childSessionId, parentSessionId, label } = child;
    const ids = { type: "progress" as const, runId, childSessionId, parentSessionId, label };
    if (event.type === "tool_end") {
      this.bus.emit("child.lifecycle", { ...ids, toolName: event.toolName, isError: event.isError, durationMs: event.durationMs });
    } else if (event.type === "status") {
      this.bus.emit("child.lifecycle", { ...ids, statusText: event.text });
    }
  }
}
