import { setTimeout as delay } from "node:timers/promises";
import WebSocket from "ws";
import type { OodaLogger } from "@unblocklabs/ooda-sdk";
import { requireOk, type LoggieClient } from "./auth.ts";
import type { LoggieConfig } from "./config.ts";
import { advanceCursor, importOpenClawCursor, loadCursor, numericCursor } from "./cursor-store.ts";
import { record, string } from "./state.ts";

const approvalEvent = "control.action_approval.resolved";
const bundleEvent = "control.policy_bundle.updated";
const linearEvents = new Set(["linear.agent.delivery", "linear.agent.control"]);
type Disconnect = {
  message: string;
  ts: string;
  uptimeMs: number;
  lastReceiveAgeMs: number | null;
  closeCode: number | null;
  error?: string;
  status?: number;
};

// Neither remote close reasons nor raw transport errors are safe to log.
function transportError(error: Error): Pick<Disconnect, "status" | "error"> {
  const status = /^Unexpected server response: (\d{3})$/u.exec(error.message)?.[1];
  const code = "code" in error && typeof error.code === "string" ? error.code : "";
  return status ? { status: Number(status), error: "HTTP" }
    : { error: /^(E[A-Z_]+|WS_ERR_[A-Z_]+)$/u.test(code) ? code : "transport" };
}

type Progress = { durable: string; busy: boolean; drain?: () => void };

export interface LoggieEvent {
  type: string;
  eventId: string;
  cursor: string;
  payload: Record<string, unknown>;
  aggregateId?: string;
  occurredAt?: string;
  workspaceId?: string;
  tenantId?: string;
  profileId?: string;
  meetingId?: string;
  meetingScheduleId?: string;
}

function parseEvent(message: Record<string, unknown>): LoggieEvent | undefined {
  const value = record(message.event) ?? message;
  const payload = record(value.payload) ?? {};
  const type = string(value.eventType) ?? string(value.type) ?? string(payload.type);
  const cursor = numericCursor(value.cursor ?? payload.cursor ?? value.sequence);
  if (!type || cursor === undefined) return;
  return {
    type, cursor, payload,
    eventId: string(value.eventId) ?? string(value.id) ?? string(payload.eventId) ?? cursor,
    aggregateId: string(value.aggregateId) ?? string(payload.aggregateId),
    occurredAt: string(value.occurredAt) ?? string(value.createdAt) ?? string(payload.occurredAt),
    workspaceId: string(value.workspaceId) ?? string(payload.workspaceId),
    tenantId: string(value.tenantId) ?? string(payload.tenantId),
    profileId: string(value.profileId) ?? string(value.agentProfileId) ?? string(payload.profileId) ?? string(payload.agentProfileId),
    meetingId: string(value.meetingId) ?? string(payload.meetingId),
    meetingScheduleId: string(value.meetingScheduleId) ?? string(payload.meetingScheduleId),
  };
}

async function latestCursor(client: LoggieClient, signal: AbortSignal): Promise<string> {
  const response = await requireOk(
    await client.request("/api/events?cursor=latest", { signal }),
    () => new Error("Loggie latest cursor request failed"),
  );
  const checkpoint = record(await client.json(response));
  const cursor = numericCursor(checkpoint?.cursor);
  if (cursor === undefined) throw new Error("Invalid Loggie latest cursor response");
  // A new row can arrive between the server's latest lookup and its replay query.
  // Resume before the first such row instead of dropping it at bootstrap.
  const events = checkpoint?.events;
  if (Array.isArray(events) && events.length > 0) {
    const first = numericCursor(record(events[0])?.cursor);
    if (first === undefined || BigInt(first) < 1n || BigInt(first) > BigInt(cursor)) {
      throw new Error("Invalid Loggie latest cursor page");
    }
    return (BigInt(first) - 1n).toString();
  }
  return cursor;
}

export class LoggieSocket {
  readonly #config: LoggieConfig;
  readonly #client: LoggieClient;
  readonly #logger: OodaLogger;
  readonly #onEvent: (event: LoggieEvent, signal: AbortSignal) => Promise<void>;
  readonly #onApproval: (payload: unknown, aggregateId?: string) => void;
  readonly #onBundle?: () => void;
  readonly #onLinear?: (event: LoggieEvent) => void;

  constructor(
    config: LoggieConfig, client: LoggieClient, logger: OodaLogger,
    onEvent: (event: LoggieEvent, signal: AbortSignal) => Promise<void>,
    onApproval: (payload: unknown, aggregateId?: string) => void,
    onBundle?: () => void,
    onLinear?: (event: LoggieEvent) => void,
  ) {
    this.#config = config;
    this.#client = client;
    this.#logger = logger;
    this.#onEvent = onEvent;
    this.#onApproval = onApproval;
    this.#onBundle = onBundle;
    this.#onLinear = onLinear;
  }

  async run(signal: AbortSignal): Promise<void> {
    const config = this.#config;
    let backoff = config.reconnectMinMs;
    let progress: Progress | undefined;
    let attempts = 0;
    let disconnectedAt = 0;
    let previous = "";
    const healthy = () => {
      backoff = config.reconnectMinMs;
      if (!attempts) return;
      this.#logger.info("Loggie event socket recovered.", {
        ts: new Date().toISOString(), attempts, downtimeMs: Date.now() - disconnectedAt,
      });
      attempts = 0;
      previous = "";
    };
    while (!signal.aborted) {
      let disconnect: Disconnect;
      try {
        if (!progress) {
          let cursor = await loadCursor(config, this.#client);
          if (cursor === undefined) {
            const seed = config.initialCursor === "latest"
              ? await importOpenClawCursor(config, this.#client) ?? await latestCursor(this.#client, signal)
              : config.initialCursor;
            signal.throwIfAborted();
            cursor = await advanceCursor(config, this.#client, seed);
          }
          progress = { durable: cursor, busy: false };
        }
        signal.throwIfAborted();
        disconnect = await this.#connect(progress, signal, healthy);
      } catch {
        disconnect = {
          message: progress ? "Loggie event socket initialization failed." : "Loggie event cursor could not be loaded or initialized; retrying.",
          ts: new Date().toISOString(), uptimeMs: 0, lastReceiveAgeMs: null, closeCode: null, error: progress ? "socket" : "cursor",
        };
      }
      if (signal.aborted) break;
      if (attempts === 0) disconnectedAt = Date.now();
      attempts++;
      const ceiling = Math.min(config.reconnectMaxMs, backoff * 2);
      const floor = Math.max(config.reconnectMinMs, Math.ceil(ceiling / 2));
      const reconnectDelayMs = floor + Math.floor(Math.random() * (ceiling - floor + 1));
      const { message, ...meta } = disconnect;
      const key = JSON.stringify([message, meta.closeCode, meta.error, meta.status]);
      const repeat = config.reconnectWarnEveryAttempts;
      if (key !== previous || (repeat > 0 && attempts % repeat === 0)) {
        this.#logger.warn(message, { ...meta, attempts, reconnectDelayMs, downtimeMs: Date.now() - disconnectedAt });
      }
      previous = key;
      try { await delay(reconnectDelayMs, undefined, { signal }); }
      catch (error) { if (!signal.aborted) throw error; }
      backoff = ceiling;
    }
  }

  async #connect(progress: Progress, signal: AbortSignal, healthy: () => void): Promise<Disconnect> {
    const config = this.#config;
    const initial = progress.durable;
    const url = new URL("/api/events/socket", this.#client.baseUrl);
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
    url.searchParams.set("cursor", initial);
    const socket = new WebSocket(url, {
      headers: this.#client.headers,
      followRedirects: false,
      handshakeTimeout: config.handshakeTimeoutMs,
      maxPayload: config.maxSocketPayloadBytes,
    });

    let stopped = false;
    let overloaded = false;
    let ping: NodeJS.Timeout | undefined;
    let stale: NodeJS.Timeout | undefined;
    let openedAt = 0;
    let lastReceive: number | undefined;
    let reason = "Loggie event socket disconnected; reconnecting.";
    let failure: Pick<Disconnect, "error" | "status"> = {};
    let received = BigInt(initial);
    const queue: Array<(() => void | Promise<void>) | undefined> = [];
    let queueHead = 0;
    const stop = (message?: string, error?: Error) => {
      if (stopped) return;
      stopped = true;
      if (message) reason = message;
      if (error) failure = transportError(error);
      socket.terminate();
    };
    const abort = () => stop();
    const send = (message: { type: "ping" } | { type: "resume"; cursor: string }) => {
      if (stopped) return;
      socket.send(JSON.stringify(message), (error) => {
        if (error) stop("Loggie event socket send failed; reconnecting.", error);
      });
    };
    const refresh = () => {
      clearTimeout(stale);
      stale = setTimeout(() => stop("Loggie event socket heartbeat timed out; reconnecting."), config.heartbeatTimeoutMs);
    };
    // Share the dispatch slot and durable cursor, not the connection's queue.
    // Its replacement can receive control pushes before the active turn ends.
    const drain = () => {
      if (stopped || signal.aborted || progress.busy) return;
      if (queueHead >= queue.length) {
        if (overloaded) stop("Loggie event queue was full; reconnecting.");
        return;
      }
      const task = queue[queueHead]!;
      queue[queueHead] = undefined;
      queueHead++;
      if (queueHead >= 64 && queueHead * 2 >= queue.length) {
        queue.splice(0, queueHead);
        queueHead = 0;
      }
      progress.busy = true;
      void Promise.resolve().then(() => {
        if (!stopped && !signal.aborted) return task();
      }).catch(() => {
        stop("Loggie event handling failed; reconnecting from the durable cursor.");
      }).finally(() => {
        progress.busy = false;
        progress.drain?.();
      });
    };
    progress.drain = drain;
    const enqueue = (task: () => void | Promise<void>) => {
      if (overloaded) return;
      if (config.maxPendingMessages && (queue.length - queueHead) + Number(progress.busy) >= config.maxPendingMessages) {
        // Keep pushes live while the admitted prefix drains. The rest replays.
        overloaded = true;
      } else {
        queue.push(task);
        drain();
      }
    };

    const closed = new Promise<Disconnect>(resolve => socket.once("close", closeCode => {
      const now = Date.now();
      stopped = true;
      queue.length = 0;
      queueHead = 0;
      progress.drain = undefined;
      clearTimeout(stale);
      clearInterval(ping);
      resolve({ message: reason, ts: new Date(now).toISOString(), closeCode, ...failure,
        uptimeMs: openedAt ? now - openedAt : 0, lastReceiveAgeMs: lastReceive === undefined ? null : now - lastReceive });
    }));
    socket.on("error", error => stop("Loggie event socket connection failed; reconnecting.", error));
    socket.on("open", () => {
      if (stopped) return;
      openedAt = Date.now();
      refresh();
      ping = setInterval(() => send({ type: "ping" }), config.heartbeatIntervalMs);
    });
    socket.on("message", data => {
      if (stopped) return;
      try {
        lastReceive = Date.now();
        const message = record(JSON.parse(data.toString()));
        if (!message) throw new Error("Invalid Loggie message");
        refresh();
        if (message.type === "hello" || message.type === "ack" || message.type === "pong") {
          if (Date.now() - openedAt >= config.heartbeatTimeoutMs) healthy();
          return;
        }
        if (message.type === "error") throw new Error("Loggie server reported a protocol error");
        if (message.type === "loggie.events.more_available") {
          const marker = numericCursor(message.cursor);
          if (marker === undefined) throw new Error("Invalid Loggie resume cursor");
          enqueue(() => {
            if (BigInt(marker) > BigInt(progress.durable)) throw new Error("Loggie resume would skip uncommitted events");
            send({ type: "resume", cursor: progress.durable });
          });
          return;
        }
        const event = parseEvent(message);
        if (!event) throw new Error("Invalid Loggie event");
        const position = BigInt(event.cursor);
        if (position <= received) return;
        received = position;
        const profile = this.#client.profileId;
        const matchesProfile = !profile || !event.profileId || event.profileId === profile;
        // Decisions may unblock the very turn holding the durable event queue.
        if (matchesProfile && event.type === approvalEvent) this.#onApproval(event.payload, event.aggregateId);
        if (matchesProfile && event.type === bundleEvent) this.#onBundle?.();
        // Linear work is server-leased, not cursor-owned: a stop must never wait behind the queue.
        const linear = matchesProfile && linearEvents.has(event.type) && this.#onLinear !== undefined;
        if (linear) this.#onLinear?.(event);
        enqueue(async () => {
          if (BigInt(event.cursor) <= BigInt(progress.durable)) return;
          if (matchesProfile && !linear && event.type !== approvalEvent && !(event.type === bundleEvent && this.#onBundle)) {
            await this.#onEvent(event, signal);
          }
          signal.throwIfAborted();
          progress.durable = await advanceCursor(config, this.#client, event.cursor);
          if (!stopped) healthy();
        });
      } catch {
        stop("Loggie event socket received an invalid message; reconnecting.");
      }
    });
    signal.addEventListener("abort", abort, { once: true });
    if (signal.aborted) abort();
    try {
      return await closed;
    } finally {
      signal.removeEventListener("abort", abort);
    }
  }
}
