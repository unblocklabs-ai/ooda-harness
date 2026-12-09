import { setTimeout as delay } from "node:timers/promises";
import WebSocket from "ws";
import type { OodaLogger } from "@unblocklabs/ooda-sdk";
import { requireOk, type LoggieClient } from "./auth.ts";
import type { LoggieConfig } from "./config.ts";
import { advanceCursor, importOpenClawCursor, loadCursor, numericCursor } from "./cursor-store.ts";
import { record, string } from "./state.ts";

const approvalEvent = "control.action_approval.resolved";
const bundleEvent = "control.policy_bundle.updated";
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

  constructor(
    config: LoggieConfig, client: LoggieClient, logger: OodaLogger,
    onEvent: (event: LoggieEvent, signal: AbortSignal) => Promise<void>,
    onApproval: (payload: unknown, aggregateId?: string) => void,
    onBundle?: () => void,
  ) {
    this.#config = config;
    this.#client = client;
    this.#logger = logger;
    this.#onEvent = onEvent;
    this.#onApproval = onApproval;
    this.#onBundle = onBundle;
  }

  async run(signal: AbortSignal): Promise<void> {
    const config = this.#config;
    let backoff = config.reconnectMinMs;
    let progress: Progress | undefined;
    while (!signal.aborted) {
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
        await this.#connect(progress, signal, () => { backoff = config.reconnectMinMs; });
      } catch {
        if (!signal.aborted) this.#logger.warn("Loggie event cursor could not be loaded or initialized; retrying.");
      }
      if (signal.aborted) break;
      try { await delay(backoff, undefined, { signal }); }
      catch (error) { if (!signal.aborted) throw error; }
      backoff = Math.min(config.reconnectMaxMs, backoff * 2);
    }
  }

  async #connect(progress: Progress, signal: AbortSignal, healthy: () => void): Promise<void> {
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
    let received = BigInt(initial);
    const queue: Array<() => void | Promise<void>> = [];
    const stop = (message?: string) => {
      if (stopped) return;
      stopped = true;
      if (message && !signal.aborted) this.#logger.warn(message);
      socket.terminate();
    };
    const abort = () => stop();
    const send = (message: { type: "ping" } | { type: "resume"; cursor: string }) => {
      if (stopped) return;
      socket.send(JSON.stringify(message), (error) => {
        if (error) stop("Loggie event socket send failed; reconnecting.");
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
      const task = queue.shift();
      if (!task) {
        if (overloaded) stop("Loggie event queue was full; reconnecting.");
        return;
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
      if (config.maxPendingMessages && queue.length + Number(progress.busy) >= config.maxPendingMessages) {
        // Keep pushes live while the admitted prefix drains. The rest replays.
        overloaded = true;
      } else {
        queue.push(task);
        drain();
      }
    };

    const closed = new Promise<void>(resolve => socket.once("close", () => {
      if (!stopped && !signal.aborted) this.#logger.warn("Loggie event socket disconnected; reconnecting.");
      stopped = true;
      queue.length = 0;
      progress.drain = undefined;
      clearTimeout(stale);
      clearInterval(ping);
      resolve();
    }));
    socket.on("error", () => stop("Loggie event socket connection failed; reconnecting."));
    socket.on("open", () => {
      if (stopped) return;
      openedAt = Date.now();
      refresh();
      ping = setInterval(() => send({ type: "ping" }), config.heartbeatIntervalMs);
    });
    socket.on("message", data => {
      if (stopped) return;
      try {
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
        enqueue(async () => {
          if (BigInt(event.cursor) <= BigInt(progress.durable)) return;
          if (matchesProfile && event.type !== approvalEvent && !(event.type === bundleEvent && this.#onBundle)) {
            await this.#onEvent(event, signal);
          }
          signal.throwIfAborted();
          progress.durable = await advanceCursor(config, this.#client, event.cursor);
          healthy();
        });
      } catch {
        stop("Loggie event socket received an invalid message; reconnecting.");
      }
    });
    signal.addEventListener("abort", abort, { once: true });
    if (signal.aborted) abort();
    try {
      await closed;
    } finally {
      signal.removeEventListener("abort", abort);
    }
  }
}
