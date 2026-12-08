import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import type { ObservationSignal, OodaLogger } from "@unblocklabs/ooda-sdk";
import { LoggieHttpError, type LoggieClient } from "./auth.ts";
import type { ActionLogsConfig } from "./config.ts";
import { credentialValue, redactMetadata } from "./redact.ts";
import { atomicWrite, isMissing, record, sha256, string } from "./state.ts";

type Action = Extract<ObservationSignal, { kind: "action" }>;
type AuditEntry = Record<string, unknown> & { idempotencyKey: string };
type QueueEntry = { identity: string; entry: AuditEntry };

function include(signal: Action, mode: ActionLogsConfig["verbosity"]): boolean {
  if (mode === "all" || signal.disposition === "blocked") return true;
  if (mode === "blocked_only") return false;
  return signal.guarded === true || signal.blockSource === "guard" || signal.blockSource === "policy" ||
    (signal.personId === null && ["slack", "email", "imessage"].some(medium => signal.medium === medium));
}

function entryFor(signal: Action, info: Record<string, unknown>, credential?: string): AuditEntry {
  const disposition = signal.disposition === "blocked"
    ? info.blockSource === "policy" ? "POLICY_DENIED" : "GUARD_BLOCKED"
    : signal.disposition !== "executed" ? "UNKNOWN_OUTCOME" : signal.isError ? "ERROR" : "EXECUTED";
  return {
    ...record(redactMetadata({
      occurredAt: new Date(signal.timestampMs).toISOString(),
      runId: signal.runId,
      sessionId: signal.sessionId,
      toolCallId: signal.toolCallId,
      medium: string(info.medium),
      channelId: string(info.channelId),
      lane: string(info.lane),
      personSlug: string(info.personId),
      senderHandle: string(info.senderHandle),
      policyName: string(info.policyName),
      toolName: signal.toolName,
      toolProvenance: string(info.toolProvenance),
      disposition,
      guardDecision: string(info.guardReason),
      durationMs: signal.durationMs,
      summary: string(info.targetSummary),
      metadata: record(info.targetSummary),
    }, credential)),
    idempotencyKey: randomUUID(),
  };
}

function queueJson(entries: QueueEntry[]): string {
  return entries.map((entry) => `${JSON.stringify(entry)}\n`).join("");
}

function parseQueue(contents: string): QueueEntry[] {
  const lines = contents.split("\n");
  const entries: QueueEntry[] = [];
  for (const [index, line] of lines.entries()) {
    if (!line.trim()) continue;
    try {
      const row = record(JSON.parse(line));
      const identity = string(row?.identity);
      const entry = record(row?.entry);
      const idempotencyKey = string(entry?.idempotencyKey);
      if (!identity || !entry || !idempotencyKey) throw new Error();
      entries.push({ identity, entry: { ...entry, idempotencyKey } });
    } catch {
      // An interrupted append can only leave a partial last line; never skip
      // corrupt complete records, which may represent unsent audit events.
      if (index !== lines.length - 1 || contents.endsWith("\n")) throw new Error("Invalid Loggie action queue");
    }
  }
  return entries;
}

export class ActionLogs {
  readonly #client: LoggieClient;
  readonly #config: ActionLogsConfig;
  readonly #logger: OodaLogger;
  readonly #identity: string;
  readonly #stop = new AbortController();
  readonly #signal: AbortSignal;
  #entries: QueueEntry[] = [];
  #disk = Promise.resolve();
  #network?: Promise<void>;
  #timer?: ReturnType<typeof setTimeout>;
  #active = false;
  #size = 0;
  #retryMs = 0;
  #limitReported = false;
  #damaged = false;

  constructor(client: LoggieClient, config: ActionLogsConfig, logger: OodaLogger, signal: AbortSignal) {
    this.#client = client;
    this.#config = config;
    this.#logger = logger;
    this.#signal = AbortSignal.any([signal, this.#stop.signal]);
    this.#identity = sha256(JSON.stringify([
      client.baseUrl, client.accountId, client.profileId, client.credentialId,
    ]));
  }

  async start(): Promise<void> {
    if (!this.#config.enabled || this.#active || this.#signal.aborted) return;
    const file = this.#config.queueFile;
    let handle;
    try {
      handle = await open(file, constants.O_RDWR | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    } catch (error) {
      if (!isMissing(error)) throw new Error("Cannot open Loggie action queue");
    }
    if (handle) {
      let contents: string;
      try {
        if (!(await handle.stat()).isFile()) throw new Error("Invalid Loggie action queue");
        await handle.chmod(0o600);
        contents = await handle.readFile("utf8");
      } finally {
        await handle.close();
      }
      this.#entries = parseQueue(contents);
      this.#size = this.#entries.filter(({ identity }) => identity === this.#identity).length;
      if (contents && !contents.endsWith("\n")) await atomicWrite(file, queueJson(this.#entries));
    } else {
      await atomicWrite(file, "");
    }
    if (this.#signal.aborted) return;
    this.#active = true;
    this.#schedule(this.#config.flushIntervalMs);
  }

  offer(signal: ObservationSignal): void {
    if (!this.#active || this.#signal.aborted || signal.kind !== "action") return;
    try {
      const info = record(signal) ?? {};
      if (!include(signal, this.#config.verbosity)) return;
      if (this.#config.maxQueueEntries > 0 && this.#size >= this.#config.maxQueueEntries) {
        if (!this.#limitReported) this.#logger.warn("Loggie action queue full; new entries will be dropped");
        this.#limitReported = true;
        return;
      }
      const item = { identity: this.#identity, entry: entryFor(signal, info, credentialValue(this.#client.headers)) };
      this.#size++;
      void this.#mutate(async () => {
        if (this.#damaged) throw new Error("Invalid Loggie action queue");
        const handle = await open(this.#config.queueFile,
          constants.O_WRONLY | constants.O_APPEND | constants.O_NOFOLLOW | constants.O_NONBLOCK);
        try {
          const stat = await handle.stat();
          if (!stat.isFile()) throw new Error("Invalid Loggie action queue");
          try {
            await handle.writeFile(queueJson([item]));
            await handle.sync();
          } catch (error) {
            // Recover a partial write before allowing a subsequent complete
            // record to be appended behind it.
            try {
              await handle.truncate(stat.size);
            } catch {
              this.#damaged = true;
              this.#active = false;
              this.#stop.abort();
            }
            throw error;
          }
        } finally {
          await handle.close();
        }
        this.#entries.push(item);
        this.#schedule(this.#config.flushIntervalMs);
      }).then((saved) => { if (!saved) this.#size--; });
    } catch {
      this.#logger.warn("Loggie could not record an action observation");
    }
  }

  async stop(): Promise<void> {
    this.#active = false;
    clearTimeout(this.#timer);
    this.#timer = undefined;
    this.#stop.abort();
    await this.#network;
    await this.#disk;
  }

  #mutate(work: () => Promise<void>): Promise<boolean> {
    const result = this.#disk.then(work).then(() => true, () => {
      this.#logger.warn("Loggie action queue write failed");
      return false;
    });
    this.#disk = result.then(() => undefined);
    return result;
  }

  #schedule(ms: number): void {
    if (!this.#active || this.#signal.aborted || this.#timer || this.#network ||
        !this.#entries.some(({ identity }) => identity === this.#identity)) return;
    this.#timer = setTimeout(() => {
      this.#timer = undefined;
      this.#network = this.#flush().then((delivered) => {
        this.#network = undefined;
        this.#retryMs = delivered ? 0 : this.#retryMs === 0 ? this.#config.retryMinMs
          : Math.min(this.#retryMs * 2, this.#config.retryMaxMs);
        if (!delivered && !this.#signal.aborted) this.#logger.warn("Loggie action upload failed; retaining queued entries");
        this.#schedule(delivered ? 0 : this.#retryMs);
      });
    }, ms);
    this.#timer.unref();
  }

  async #flush(): Promise<boolean> {
    await this.#disk;
    if (this.#signal.aborted) return false;
    const entries = this.#entries.filter(({ identity }) => identity === this.#identity);
    const batches: Promise<AuditEntry[] | undefined>[] = [];
    for (let i = 0; i < entries.length && batches.length < this.#config.concurrency; i += this.#config.batchSize) {
      const batch = entries.slice(i, i + this.#config.batchSize).map(({ entry }) => entry);
      batches.push(this.#post(batch).catch(() => undefined));
    }
    const results = await Promise.all(batches);
    const sent = new Set(results.flatMap((batch) => batch?.map((entry) => entry.idempotencyKey) ?? []));
    if (sent.size === 0) return batches.length === 0;
    const saved = await this.#mutate(async () => {
      if (this.#damaged) throw new Error("Invalid Loggie action queue");
      const next = this.#entries.filter(({ identity, entry }) => identity !== this.#identity || !sent.has(entry.idempotencyKey));
      await atomicWrite(this.#config.queueFile, queueJson(next));
      this.#size -= this.#entries.length - next.length;
      this.#entries = next;
      this.#limitReported = false;
    });
    return saved && results.every((batch) => batch !== undefined);
  }

  async #post(batch: AuditEntry[]): Promise<AuditEntry[]> {
    const key = sha256(JSON.stringify(batch.map(({ idempotencyKey }) => idempotencyKey)));
    const response = await this.#client.request("/api/agent/action-logs", {
      method: "POST",
      signal: this.#signal,
      headers: { "content-type": "application/json", "idempotency-key": key },
      body: JSON.stringify(batch),
    }, this.#config.timeoutMs);
    await response.body?.cancel().catch(() => {});
    if (!response.ok) {
      const error = new LoggieHttpError(response.status);
      if (response.status < 400 || response.status >= 500 || error.retryable) throw error;
      this.#logger.error(`Loggie discarded ${batch.length} action log entries rejected by HTTP ${response.status}`);
    }
    return batch;
  }
}
