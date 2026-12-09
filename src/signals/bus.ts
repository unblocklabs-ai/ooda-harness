import type {
  ChildRunInfo, ConversationRecord, OodaSignals, Principal, SignalInput, SignalRecord, WorldStateRecord,
} from "@unblocklabs/ooda-sdk";
import { errorMessage } from "../core/errors.ts";
import type { HarnessEventBus } from "../core/events.ts";
import { verifiedHandle } from "../identities.ts";
import { live, type Live } from "../objectives/access.ts";
import { SignalInputError, type StateDb } from "../store/db.ts";
import { payloadBytes } from "../store/signals.ts";
import type { HealthIncidentRecord } from "../store/resilience.ts";
import type { CronJobRecord, CronRunRecord, OodaConfig } from "../types.ts";
import { conversationAudience } from "./access.ts";

/** Reserved emitter id for the harness's own pointer-first signals (objective status uses an SQL trigger). */
export const HARNESS_SOURCE = "harness";

/**
 * `host.signals`: the durable, cursored signal log. `signal.committed` is published by StateDb strictly after
 * commit. Plugins are owner-installed code and read the full log; model/user projections apply `canAudienceRead`.
 */
export class SignalBus implements OodaSignals {
  private readonly db: StateDb;
  private readonly bus: HarnessEventBus;
  private readonly cfg: Live<OodaConfig>;
  private readonly logger: Pick<Console, "warn">;

  constructor(db: StateDb, bus: HarnessEventBus, cfg: Live<OodaConfig>, logger: Pick<Console, "warn"> = console) {
    this.db = db;
    this.bus = bus;
    this.cfg = cfg;
    this.logger = logger;
  }

  private get config() { return live(this.cfg).signals; }

  emitSync(input: SignalInput) {
    if (!this.config.enabled) throw new SignalInputError("Signals are disabled (signals.enabled = false)");
    return this.db.emitSignal(input, this.config.maxPayloadBytes);
  }

  async emit(input: SignalInput) { return this.emitSync(input); }

  async since(cursor: string | number, opts: { limit?: number; kinds?: string[] } = {}) {
    const after = typeof cursor === "number" ? cursor : this.db.getSignalCursor(cursor);
    if (!Number.isSafeInteger(after) || after < 0) throw new SignalInputError("cursor must be a seq >= 0 or a consumer name");
    const signals = this.db.listSignalsSince(after, opts);
    return { signals, nextSeq: signals.at(-1)?.seq ?? after };
  }

  async ack(consumer: string, seq: number) { this.db.ackSignalCursor(consumer, seq); }

  onCommitted(listener: (signal: SignalRecord) => void | Promise<void>) {
    return this.bus.on("signal.committed", (signal) => listener(structuredClone(signal)));
  }

  async state(key: string): Promise<WorldStateRecord | null> { return this.db.getWorldState(key); }
  async listState(prefix?: string) { return this.db.listWorldState({ prefix }); }

  /** Best-effort harness self-emit: a lost self-signal is logged, never thrown into the caller's path. */
  emitHarness(input: Omit<SignalInput, "source">): SignalRecord | null {
    if (!this.config.enabled) return null;
    try { return this.emitSync({ ...input, source: HARNESS_SOURCE }).record; }
    catch (err) {
      this.logger.warn("[signals] self-emit failed", { kind: input.kind, error: errorMessage(err) });
      return null;
    }
  }
}

// --- Harness self-emitters: deterministic, pointer-first inputs ---

export function childTerminalSignal(child: ChildRunInfo, conversation: ConversationRecord | null): Omit<SignalInput, "source"> | null {
  if (child.status === "running") return null;
  return {
    kind: "child.terminal", key: child.runId, dedupeKey: `child-terminal:${child.runId}`, gate: "skip", selfCaused: true,
    ...(conversation && { audience: conversationAudience(conversation) }), runId: child.runId, sessionId: child.childSessionId,
    summary: `Child run ${child.runId} ${child.status}`, payload: { runId: child.runId, status: child.status },
  };
}

export function cronRunSignal(job: Pick<CronJobRecord, "id">, run: Readonly<CronRunRecord>, creatorKey: string | null): Omit<SignalInput, "source"> {
  return {
    kind: "cron.run", key: job.id, dedupeKey: `cron-run:${run.id}`, gate: "skip", selfCaused: true,
    // The job's verified creator, else the owner (heartbeat and CLI jobs are owner-configured).
    audience: creatorKey ? { scope: "principal", principalId: creatorKey } : { scope: "owner" },
    ...(run.sessionId && { sessionId: run.sessionId }), summary: `Cron job ${job.id} ${run.status}`,
    payload: { jobId: job.id, runId: run.id, status: run.status },
  };
}

export function healthIncidentSignal(incident: HealthIncidentRecord, phase: "open" | "recovered"): Omit<SignalInput, "source"> {
  return {
    kind: "health.incident", key: incident.scopeKey, dedupeKey: `health:${incident.scopeKey}:${incident.episode}:${phase}`,
    audience: { scope: "owner" }, summary: `${incident.component} ${phase === "open" ? "failing" : "recovered"}`,
    payload: { scopeKey: incident.scopeKey, component: incident.component, episode: incident.episode, phase },
  };
}

/**
 * Accepted human ingress. Pointer-only unless `signals.storeText`; stored text is trimmed (never rejected) to
 * `signals.maxPayloadBytes`. A human turn already handles the message, so the Attention Gate never re-triages it.
 */
export function messageReceivedSignal(input: {
  eventId: string; sessionId: string; conversation: ConversationRecord; principal: Principal; text: string;
  storeText: boolean; maxPayloadBytes: number;
}): Omit<SignalInput, "source"> {
  const { conversation, principal } = input;
  const base = { conversationId: conversation.conversationId, chatType: conversation.chatType, eventId: input.eventId };
  let payload: Record<string, unknown> = base;
  if (input.storeText && input.text) {
    let textValue = input.text;
    const fits = (value: string) => input.maxPayloadBytes <= 0 || payloadBytes({ ...base, text: value, truncated: true }) <= input.maxPayloadBytes;
    if (!fits(textValue)) {
      let low = 0;
      let high = textValue.length;
      while (low < high) {
        const mid = Math.ceil((low + high) / 2);
        if (fits(textValue.slice(0, mid))) low = mid; else high = mid - 1;
      }
      textValue = textValue.slice(0, low);
    }
    if (textValue) payload = { ...base, text: textValue, ...(textValue.length < input.text.length && { truncated: true }) };
  }
  const actor = verifiedHandle(principal) ?? undefined;
  return {
    kind: "message.received", key: conversation.conversationId, dedupeKey: `ingress:${input.eventId}`, gate: "skip",
    ...(actor && { actor }), audience: conversationAudience(conversation), sessionId: input.sessionId, payload,
    pointer: {
      medium: conversation.medium, ...(conversation.nativeChannelId && { channelId: conversation.nativeChannelId }),
      ...(conversation.threadId && { threadId: conversation.threadId }), ...(principal.messageId && { messageId: principal.messageId }),
      ref: input.eventId,
    },
    summary: `Message received (${conversation.medium} ${conversation.chatType})`,
  };
}
