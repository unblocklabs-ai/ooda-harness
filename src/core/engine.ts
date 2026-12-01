import crypto from "node:crypto";
import path from "node:path";
import type {
  BackendKind,
  InboundImage,
  OodaConfig,
  Principal,
  SessionRecord,
  ThinkingLevel,
  TurnEvent,
  TurnResult,
  TurnRunner,
} from "../types.ts";
import type { StateDb } from "../store/db.ts";
import { HarnessEventBus } from "./events.ts";
import { KeyedQueue } from "./queue.ts";

export interface DispatchTurnInput {
  conversationKey: string;
  prompt: string;
  images?: InboundImage[];
  principal: Principal;
  backend?: BackendKind;
  provider?: string;
  model?: string;
  thinkingLevel?: ThinkingLevel;
  parentSessionId?: string | null;
  title?: string | null;
  systemPromptOverride?: string;
  onEvent?: (event: TurnEvent) => void;
}

export interface MemoryRecallHook {
  recallForPrompt(prompt: string, principal: Principal): Promise<string | null>;
}

export class OodaEngine {
  readonly queue = new KeyedQueue();
  private readonly runners = new Map<BackendKind, TurnRunner>();
  private readonly activeAbort = new Map<string, AbortController>();
  private readonly activeRunnerBySession = new Map<string, TurnRunner>();
  private memoryHook: MemoryRecallHook | null = null;
  readonly cfg: OodaConfig;
  readonly db: StateDb;
  readonly bus: HarnessEventBus;

  constructor(cfg: OodaConfig, db: StateDb, bus: HarnessEventBus) {
    this.cfg = cfg;
    this.db = db;
    this.bus = bus;
  }

  registerRunner(runner: TurnRunner): void {
    this.runners.set(runner.kind, runner);
  }

  setMemoryHook(hook: MemoryRecallHook): void {
    this.memoryHook = hook;
  }

  getRunner(kind?: BackendKind): TurnRunner {
    const resolved = kind ?? this.cfg.runtime.backend;
    const runner = this.runners.get(resolved);
    if (!runner) {
      throw new Error(`No runner registered for backend "${resolved}"`);
    }
    return runner;
  }

  getOrCreateSession(input: {
    conversationKey: string;
    principal: Principal;
    backend?: BackendKind;
    parentSessionId?: string | null;
    title?: string | null;
  }): SessionRecord {
    const existing = this.db.getSessionByKey(input.conversationKey);
    if (existing) {
      return existing;
    }
    const sessionId = crypto.randomUUID();
    const safeName = input.conversationKey.replace(/[^a-zA-Z0-9._-]/g, "_").slice(0, 80);
    const sessionFile = path.join(this.cfg.agent.sessionsDir, `${safeName}_${sessionId.slice(0, 8)}.jsonl`);
    const now = Date.now();
    const record: SessionRecord = {
      sessionId,
      conversationKey: input.conversationKey,
      sessionFile,
      backend: input.backend ?? this.cfg.runtime.backend,
      nativeSessionId: null,
      parentSessionId: input.parentSessionId ?? null,
      channel: input.principal.channel,
      channelId: input.principal.channelId ?? null,
      threadTs: input.principal.threadTs ?? null,
      chatType: input.principal.chatType ?? "channel",
      title: input.title ?? null,
      createdAt: now,
      updatedAt: now,
    };
    this.db.upsertSession(record);
    return record;
  }

  async runTurn(input: DispatchTurnInput): Promise<TurnResult> {
    const session = this.getOrCreateSession({
      conversationKey: input.conversationKey,
      principal: input.principal,
      backend: input.backend,
      parentSessionId: input.parentSessionId,
      title: input.title,
    });

    return this.queue.enqueue(input.conversationKey, async () => {
      const backend = input.backend ?? session.backend ?? this.cfg.runtime.backend;
      const runner = this.getRunner(backend);
      const runId = `run_${crypto.randomUUID().slice(0, 12)}`;
      const ac = new AbortController();
      this.activeAbort.set(session.sessionId, ac);
      this.activeRunnerBySession.set(session.sessionId, runner);

      let timeoutHandle: ReturnType<typeof setTimeout> | null = null;
      if (this.cfg.runtime.timeoutSec > 0) {
        timeoutHandle = setTimeout(() => ac.abort(), this.cfg.runtime.timeoutSec * 1000);
      }

      this.bus.emit("turn.started", {
        runId,
        sessionId: session.sessionId,
        conversationKey: input.conversationKey,
        principal: input.principal,
      });

      let prependContext: string | undefined;
      if (this.memoryHook && this.cfg.memory.enabled && this.cfg.memory.autoRecall) {
        try {
          const recalled = await this.memoryHook.recallForPrompt(input.prompt, input.principal);
          if (recalled) prependContext = recalled;
        } catch (err) {
          console.error("[memory] auto-recall error:", err);
        }
      }

      try {
        const result = await runner.runTurn({
          sessionId: session.sessionId,
          conversationKey: input.conversationKey,
          runId,
          prompt: input.prompt,
          images: input.images,
          principal: input.principal,
          backend,
          provider: input.provider ?? this.cfg.runtime.provider,
          model: input.model,
          thinkingLevel: input.thinkingLevel ?? this.cfg.runtime.thinkingLevel,
          systemPromptOverride: input.systemPromptOverride,
          prependContext,
          signal: ac.signal,
          onEvent: (event) => {
            this.bus.emit("turn.event", { runId, sessionId: session.sessionId, event });
            input.onEvent?.(event);
          },
        });
        if (result.nativeSessionId) {
          this.db.updateSessionNativeId(session.sessionId, result.nativeSessionId);
        } else {
          this.db.touchSession(session.sessionId);
        }
        this.bus.emit("turn.ended", { result, conversationKey: input.conversationKey });
        return result;
      } catch (err) {
        const errMsg = err instanceof Error ? err.message : String(err);
        const failResult: TurnResult = {
          runId,
          sessionId: session.sessionId,
          text: "",
          backend,
          model: input.model ?? this.cfg.runtime.model,
          durationMs: 0,
        };
        this.bus.emit("turn.ended", {
          result: failResult,
          conversationKey: input.conversationKey,
          error: errMsg,
        });
        throw err;
      } finally {
        if (timeoutHandle) clearTimeout(timeoutHandle);
        this.activeAbort.delete(session.sessionId);
        this.activeRunnerBySession.delete(session.sessionId);
      }
    });
  }

  async steer(sessionId: string, text: string): Promise<boolean> {
    const runner = this.activeRunnerBySession.get(sessionId);
    if (!runner) return false;
    return runner.steer(sessionId, text);
  }

  async abort(sessionId: string): Promise<boolean> {
    const ac = this.activeAbort.get(sessionId);
    const runner = this.activeRunnerBySession.get(sessionId);
    ac?.abort();
    if (runner) {
      return runner.abort(sessionId);
    }
    return Boolean(ac);
  }

  isRunning(sessionId: string): boolean {
    return this.activeRunnerBySession.has(sessionId);
  }

  async dispose(): Promise<void> {
    for (const ac of this.activeAbort.values()) ac.abort();
    await Promise.allSettled(Array.from(this.runners.values()).map((r) => r.dispose()));
  }
}
