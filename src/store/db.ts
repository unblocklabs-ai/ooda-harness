import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import type {
  CanonicalEvent, ChildRunInfo, IngestCommitReceipt, IngestMessageInput,
  OodaHostContext, Principal, RunnerTurnRequest, RunnerTurnResult, TranscriptCommitEvent, TurnLane,
} from "@unblocklabs/ooda-sdk";
import { isAdminPrincipal } from "../config.ts";
import type { HarnessEventBus } from "../core/events.ts";
import type { CronJobRecord, CronRunRecord, OodaConfig } from "../types.ts";
import { getConversation, getSessionById, getSessionByKey, listSessions, mapEvent, textOrNull } from "./records.ts";
import type { Row } from "./records.ts";
import { schema, sessionColumns } from "./schema.ts";

export type CanonicalEventInput = Pick<CanonicalEvent, "kind" | "role" | "payload"> & Partial<
  Pick<CanonicalEvent, "parentEventId" | "runId" | "senderId" | "senderName" | "trustTier" | "visibility" | "occurredAt" | "idempotencyKey">
> & { searchableText?: string };

export interface BackendHandle {
  nativeHandleId: string | null;
  coveredThroughSeq: number;
  rewriteGeneration: string;
}

export interface PiSessionDelta {
  header: unknown;
  entries: Array<{ id: string }>;
  activeLeafId: string | null;
  events?: CanonicalEventInput[];
}

type OutboundIntent = Parameters<OodaHostContext["recordOutboundIntent"]>[0];
export type TurnCommitRequest = RunnerTurnRequest & {
  commitContext?: { rewriteGeneration: string; throughSeq: number };
};
type SessionInput = Pick<IngestMessageInput, "sessionKey" | "principal" | "title" | "lane">;
const internalLanes = new Set<string>(["cron", "heartbeat", "subagent", "api", "cli"]);

export class StateDb {
  readonly dbPath: string;
  private readonly db: DatabaseSync;
  private readonly bus?: HarnessEventBus;

  constructor(dbPath: string, bus?: HarnessEventBus) {
    this.bus = bus;
    this.dbPath = path.resolve(dbPath);
    fs.mkdirSync(path.dirname(this.dbPath), { recursive: true });
    if (fs.existsSync(this.dbPath)) {
      const existing = new DatabaseSync(this.dbPath, { readOnly: true });
      try {
        const columns = existing.prepare("PRAGMA table_info(sessions)").all();
        if (columns.length && !columns.some((row) => row.name === "session_key")) {
          throw new Error(`Pilot database at ${this.dbPath} uses the legacy schema. Preserve it and its JSONL sessions; use a fresh stateDir or import them before starting v2.`);
        }
      } finally {
        existing.close();
      }
    }
    this.db = new DatabaseSync(this.dbPath);
    try {
      this.db.exec("PRAGMA busy_timeout = 5000; PRAGMA journal_mode = WAL;");
      this.initializeSchema();
    } catch (error) {
      this.db.close();
      throw error;
    }
  }

  close(): void { this.db.close(); }

  private initializeSchema(): void {
    // SQLite cannot drop an auto-index created for a column-level UNIQUE.
    const legacyUnique = this.db.prepare(`
      SELECT 1 FROM pragma_index_list('sessions') AS i, pragma_index_info(i.name) AS c
      WHERE i.origin = 'u' AND c.name = 'session_key'`).get();
    if (!legacyUnique) {
      this.write(() => this.db.exec(schema));
      return;
    }
    this.db.exec("PRAGMA foreign_keys = OFF");
    try {
      this.write(() => {
        this.db.exec(`CREATE TABLE sessions_v1 ${sessionColumns};
          INSERT INTO sessions_v1 (session_id, session_key, conversation_id, lane, parent_session_id,
            active_leaf_event_id, rewrite_generation, status, title, created_at, updated_at)
          SELECT session_id, session_key, conversation_id, lane, parent_session_id,
            active_leaf_event_id, rewrite_generation, status, title, created_at, updated_at FROM sessions;
          DROP TABLE sessions;
          ALTER TABLE sessions_v1 RENAME TO sessions;
          ${schema}`);
        if (this.db.prepare("PRAGMA foreign_key_check").get()) {
          throw new Error("Session migration would violate database foreign keys");
        }
      });
    } finally {
      this.db.exec("PRAGMA foreign_keys = ON");
    }
  }

  private write<T>(transaction: (committed: TranscriptCommitEvent[]) => T): T {
    const committed: TranscriptCommitEvent[] = [];
    this.db.exec("BEGIN IMMEDIATE");
    let result: T;
    try {
      result = transaction(committed);
      this.db.exec("COMMIT");
    } catch (error) {
      this.db.exec("ROLLBACK");
      throw error;
    }
    for (const event of committed) this.bus?.emit("transcript.committed", event);
    return result;
  }

  getSessionByKey(sessionKey: string) { return getSessionByKey(this.db, sessionKey); }
  getSessionById(sessionId: string) { return getSessionById(this.db, sessionId); }
  getConversation(conversationId: string) { return getConversation(this.db, conversationId); }
  listSessions(limit = 50, medium?: string) { return listSessions(this.db, { limit, medium }); }
  countSessions(): number { return Number(this.db.prepare("SELECT COUNT(*) AS count FROM sessions").get()?.count); }

  ensureSession(input: SessionInput, parentSessionId?: string | null) {
    return this.write(() => this.getOrCreateSession(input, parentSessionId));
  }

  private getOrCreateSession(input: SessionInput, parentSessionId?: string | null) {
    const existing = this.getSessionByKey(input.sessionKey);
    if (existing) return existing;
    const { principal } = input;
    const now = Date.now();
    const channelId = principal.channelId ?? null;
    const peerId = principal.chatType === "direct" ? principal.userId ?? null : null;
    const threadId = principal.threadId ?? null;
    const accountId = principal.accountId ?? null;
    const conversationParts = [principal.medium, accountId, principal.chatType, channelId, peerId, threadId,
      channelId || peerId ? null : input.sessionKey];
    const conversationId = createHash("sha256").update(JSON.stringify(conversationParts)).digest("hex");
    const sessionId = randomUUID();
    this.db.prepare(`INSERT INTO conversations
      (conversation_id, medium, account_id, chat_type, native_channel_id, native_peer_id, thread_id, label, created_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(conversation_id) DO UPDATE SET updated_at = excluded.updated_at`)
      .run(conversationId, principal.medium, accountId, principal.chatType, channelId, peerId, threadId, input.title ?? null, now, now);
    const lane = input.lane ?? (internalLanes.has(principal.medium) ? principal.medium as TurnLane : "user");
    this.db.prepare(`INSERT INTO sessions
      (session_id, session_key, conversation_id, lane, parent_session_id, title, created_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)`)
      .run(sessionId, input.sessionKey, conversationId, lane, parentSessionId ?? null, input.title ?? null, now, now);
    return this.getSessionById(sessionId)!;
  }

  commitIngress(input: IngestMessageInput, parentSessionId?: string | null, cfg?: OodaConfig): IngestCommitReceipt {
    if (!input.eventKey || !input.sessionKey) throw new Error("Ingress requires eventKey and sessionKey");
    return this.write((committed) => {
      const now = Date.now();
      const claim = this.db.prepare("INSERT INTO ingress_dedupe (event_key, created_at) VALUES (?, ?) ON CONFLICT DO NOTHING")
        .run(input.eventKey, now);
      if (!claim.changes) {
        const row = this.db.prepare(`SELECT s.session_id, s.conversation_id, e.event_id, e.seq
          FROM ingress_dedupe d JOIN events e USING (event_id) JOIN sessions s USING (session_id)
          WHERE d.event_key = ?`).get(input.eventKey);
        if (!row) throw new Error("Ingress claim has no committed event");
        return {
          accepted: false, sessionId: String(row.session_id), conversationId: String(row.conversation_id),
          eventId: String(row.event_id), seq: Number(row.seq),
        };
      }

      const session = this.getOrCreateSession(input, parentSessionId);
      const lane = input.lane ?? session.lane;
      const { medium, accountId, userId, userName, channelId, threadId, messageId, chatType, isBot } = input.principal;
      const principal: Principal = {
        medium, accountId, userId, userName, channelId, threadId, messageId, chatType, isBot,
        trustTier: cfg && isAdminPrincipal(cfg, input.principal) ? "trusted_operator"
          : internalLanes.has(lane) ? "internal" : "external_untrusted",
      };

      const display = input.displayText ?? input.prompt;
      const event = this.insertEvent(session.sessionId, {
        kind: "user", role: "user", senderId: principal.userId, senderName: principal.userName,
        trustTier: principal.trustTier,
        idempotencyKey: input.eventKey, occurredAt: input.occurredAt,
        visibility: { display, attachments: input.attachments, isBot },
        payload: { text: display, prompt: input.prompt, images: input.images, messageId, isBot, principal, lane },
      }, committed, principal);
      this.db.prepare("UPDATE ingress_dedupe SET event_id = ? WHERE event_key = ?").run(event.eventId, input.eventKey);
      return { accepted: true, sessionId: session.sessionId, conversationId: session.conversationId, eventId: event.eventId, seq: event.seq };
    });
  }

  appendEvent(sessionId: string, input: CanonicalEventInput): CanonicalEvent {
    return this.write((committed) => this.insertEvent(sessionId, input, committed));
  }

  private insertEvent(
    sessionId: string, input: CanonicalEventInput, committed: TranscriptCommitEvent[], principal?: Principal,
  ): CanonicalEvent {
    const session = this.getSessionById(sessionId);
    if (!session) throw new Error(`Unknown session ${sessionId}`);
    if (input.idempotencyKey != null) {
      const existing = this.db.prepare("SELECT * FROM events WHERE session_id = ? AND idempotency_key = ?")
        .get(sessionId, input.idempotencyKey);
      if (existing) return mapEvent(existing);
    }
    const parentEventId = input.parentEventId === undefined ? session.activeLeafEventId : input.parentEventId;
    const eventId = randomUUID();
    const latest = this.db.prepare("SELECT MAX(seq) AS seq FROM events WHERE session_id = ?").get(sessionId);
    const seq = Number(latest?.seq ?? 0) + 1;
    const now = Date.now();
    // Date.now() has millisecond precision. Distinct watermarks avoid skipping rows
    // when a multi-session eventsSince page ends within one clock tick.
    const time = this.db.prepare("SELECT MAX(observed_at) AS observed_at FROM events").get();
    const observedAt = Math.max(now, Number(time?.observed_at ?? 0) + 1);
    const visibility = input.visibility ?? {};
    const searchableText = input.searchableText ?? visibility.display ?? (typeof input.payload.text === "string" ? input.payload.text : "");
    const event: CanonicalEvent = {
      eventId, sessionId, seq, parentEventId, runId: input.runId ?? null, kind: input.kind, role: input.role,
      senderId: input.senderId ?? null, senderName: input.senderName ?? null, trustTier: input.trustTier ?? "internal",
      visibility, payload: input.payload, occurredAt: input.occurredAt ?? now, observedAt, idempotencyKey: input.idempotencyKey ?? null,
    };
    this.db.prepare(`INSERT INTO events
      (event_id, session_id, seq, parent_event_id, run_id, kind, role, sender_id, sender_name, trust_tier,
       visibility_json, payload_json, searchable_text, occurred_at, observed_at, idempotency_key)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
      .run(event.eventId, event.sessionId, event.seq, event.parentEventId, event.runId, event.kind, event.role,
        event.senderId, event.senderName, event.trustTier, JSON.stringify(event.visibility), JSON.stringify(event.payload),
        searchableText, event.occurredAt, event.observedAt, event.idempotencyKey);
    const rewritten = parentEventId !== session.activeLeafEventId;
    this.updateLeaf(sessionId, session.conversationId, eventId, rewritten, now);
    committed.push({
      sessionId, conversationId: session.conversationId, eventId, seq,
      rewriteGeneration: rewritten ? String(BigInt(session.rewriteGeneration) + 1n) : session.rewriteGeneration,
      kind: event.kind, role: event.role, principal,
    });
    return event;
  }

  setActiveLeaf(sessionId: string, eventId: string | null): void {
    this.write(() => {
      const session = this.getSessionById(sessionId);
      if (!session) throw new Error(`Unknown session ${sessionId}`);
      if (session.activeLeafEventId === eventId) return;
      if (eventId !== null && !this.db.prepare("SELECT 1 FROM events WHERE session_id = ? AND event_id = ?").get(sessionId, eventId)) {
        throw new Error(`Event ${eventId} does not belong to session ${sessionId}`);
      }
      this.updateLeaf(sessionId, session.conversationId, eventId, true, Date.now());
    });
  }

  private updateLeaf(sessionId: string, conversationId: string, eventId: string | null, rewritten: boolean, now: number): void {
    this.db.prepare("UPDATE sessions SET active_leaf_event_id = ?, updated_at = ?, rewrite_generation = rewrite_generation + ? WHERE session_id = ?")
      .run(eventId, now, Number(rewritten), sessionId);
    this.db.prepare("UPDATE conversations SET updated_at = ? WHERE conversation_id = ?").run(now, conversationId);
  }

  getBackendHandle(sessionId: string, backend: string): BackendHandle | null {
    const row = this.db.prepare(`SELECT h.* FROM backend_handles h JOIN sessions s USING (session_id)
      WHERE h.session_id = ? AND h.backend = ? AND h.rewrite_generation = s.rewrite_generation`).get(sessionId, backend);
    return row ? {
      nativeHandleId: textOrNull(row.native_handle_id), coveredThroughSeq: Number(row.covered_through_seq),
      rewriteGeneration: String(row.rewrite_generation),
    } : null;
  }

  loadPiSession(sessionId: string): { header: unknown; entries: unknown[]; activeLeafId: string | null } | null {
    // One statement keeps the header/leaf and entries under the same read snapshot.
    const rows = this.db.prepare(`SELECT m.header_json, m.active_leaf_id, e.entry_json
      FROM pi_session_meta m LEFT JOIN pi_entries e USING (session_id)
      WHERE m.session_id = ? ORDER BY e.entry_seq`).all(sessionId);
    if (!rows.length) return null;
    return {
      header: JSON.parse(String(rows[0].header_json)) as unknown,
      activeLeafId: textOrNull(rows[0].active_leaf_id),
      entries: rows.flatMap((row) => row.entry_json === null ? [] : [JSON.parse(String(row.entry_json)) as unknown]),
    };
  }

  finishTurn(req: TurnCommitRequest, result: RunnerTurnResult, pi?: PiSessionDelta): void {
    if (req.sessionId !== result.sessionId || req.runId !== result.runId) throw new Error("Runner result does not match turn");
    this.write((committed) => {
      const { commitContext } = req;
      if (commitContext && this.getSessionById(req.sessionId)?.rewriteGeneration !== commitContext.rewriteGeneration) {
        throw new Error("Session branch changed during the turn");
      }
      // Resume coverage is a prefix; an unread ingress bisecting this turn
      // cannot be represented by one sequence watermark.
      const unseenIngress = commitContext && this.db.prepare(
        "SELECT 1 FROM events WHERE session_id = ? AND seq > ? AND kind = 'user' LIMIT 1",
      ).get(req.sessionId, commitContext.throughSeq);
      if (pi) {
        const nextSeq = Number(this.db.prepare("SELECT MAX(entry_seq) AS seq FROM pi_entries WHERE session_id = ?").get(req.sessionId)?.seq ?? 0) + 1;
        const insert = this.db.prepare("INSERT INTO pi_entries (session_id, entry_seq, entry_id, entry_json) VALUES (?, ?, ?, ?)");
        pi.entries.forEach((entry, index) => insert.run(req.sessionId, nextSeq + index, entry.id, JSON.stringify(entry)));
        this.db.prepare(`INSERT INTO pi_session_meta (session_id, header_json, active_leaf_id, updated_at) VALUES (?, ?, ?, ?)
          ON CONFLICT(session_id) DO UPDATE SET header_json = excluded.header_json, active_leaf_id = excluded.active_leaf_id, updated_at = excluded.updated_at`)
          .run(req.sessionId, JSON.stringify(pi.header), pi.activeLeafId, Date.now());
      }

      const events = pi?.events ?? this.turnEvents(result);
      for (const [index, event] of events.entries()) {
        this.insertEvent(req.sessionId, { ...event, runId: result.runId, idempotencyKey: `turn:${result.runId}:${index}` }, committed);
      }
      if (req.contextStrategy === "append") {
        this.updateBackendHandle(req.sessionId, result.runner,
          result.aborted || unseenIngress ? null : result.nativeHandleId);
      } else if (pi) {
        this.updateBackendHandle(req.sessionId, result.runner, null);
      }
    });
  }

  private updateBackendHandle(sessionId: string, backend: string, nativeHandleId: string | null | undefined): void {
    if (nativeHandleId === null) {
      this.db.prepare("DELETE FROM backend_handles WHERE session_id = ? AND backend = ?").run(sessionId, backend);
    } else if (nativeHandleId) {
      this.db.prepare(`INSERT INTO backend_handles
          (session_id, backend, native_handle_id, covered_through_seq, rewrite_generation, updated_at)
          SELECT s.session_id, ?, ?, COALESCE(e.seq, 0), s.rewrite_generation, ? FROM sessions s
          LEFT JOIN events e ON e.event_id = s.active_leaf_event_id WHERE s.session_id = ?
          ON CONFLICT(session_id, backend) DO UPDATE SET native_handle_id = excluded.native_handle_id,
            covered_through_seq = excluded.covered_through_seq, rewrite_generation = excluded.rewrite_generation,
            updated_at = excluded.updated_at`)
        .run(backend, nativeHandleId, Date.now(), sessionId);
    }
  }

  private turnEvents(result: RunnerTurnResult): CanonicalEventInput[] {
    const events: CanonicalEventInput[] = [];
    for (const { toolCallId, toolName, args, resultText, isError, durationMs } of result.toolCalls ?? []) {
      events.push(
        { kind: "tool_call", role: "assistant", payload: { toolCallId, toolName, args }, searchableText: toolName },
        { kind: "tool_result", role: "tool", trustTier: "tool_output", visibility: { sourceTool: toolName },
          payload: { toolCallId, toolName, text: resultText, isError, durationMs } },
      );
    }
    if (result.text.trim()) {
      const noReply = result.noReply || result.text.trim() === "NO_REPLY";
      events.push({
        kind: "assistant", role: "assistant", visibility: { display: result.text, isHidden: noReply },
        payload: { text: result.text, runner: result.runner, model: result.model, aborted: result.aborted },
      });
    }
    return events;
  }

  recordOutboundIntent(intent: OutboundIntent): void {
    const at = Date.now();
    const updated = this.db.prepare(`INSERT INTO outbound_intents
      (operation_id, session_id, run_id, medium, target_json, status, platform_receipt_json, created_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(operation_id) DO UPDATE SET status = excluded.status, updated_at = excluded.updated_at,
        platform_receipt_json = COALESCE(excluded.platform_receipt_json, outbound_intents.platform_receipt_json)
      WHERE outbound_intents.session_id = excluded.session_id AND outbound_intents.medium = excluded.medium`)
      .run(intent.operationId, intent.sessionId, intent.runId ?? null, intent.medium, JSON.stringify(intent.target),
        intent.status, intent.platformReceipt == null ? null : JSON.stringify(intent.platformReceipt), at, at);
    if (!updated.changes) throw new Error(`Outbound operation ID already belongs to another session or medium: ${intent.operationId}`);
  }

  // --- Cron Jobs ---
  upsertCronJob(job: CronJobRecord): void {
    this.db
      .prepare(
        `INSERT INTO cron_jobs (
          id, name, enabled, schedule_kind, schedule_expr, timezone,
          payload_kind, payload_text, session_target, delivery_mode,
          delivery_medium, delivery_channel, delivery_thread_ts, runner, model, created_by, owner_plugin_id,
          created_at, updated_at, last_run_at, next_run_at, last_status, last_error
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
          name = excluded.name,
          enabled = excluded.enabled,
          schedule_kind = excluded.schedule_kind,
          schedule_expr = excluded.schedule_expr,
          timezone = excluded.timezone,
          payload_kind = excluded.payload_kind,
          payload_text = excluded.payload_text,
          session_target = excluded.session_target,
          delivery_mode = excluded.delivery_mode,
          delivery_medium = excluded.delivery_medium,
          delivery_channel = excluded.delivery_channel,
          delivery_thread_ts = excluded.delivery_thread_ts,
          runner = excluded.runner,
          model = excluded.model,
          updated_at = excluded.updated_at,
          last_run_at = excluded.last_run_at,
          next_run_at = excluded.next_run_at,
          last_status = excluded.last_status,
          last_error = excluded.last_error`,
      )
      .run(
        job.id,
        job.name,
        job.enabled ? 1 : 0,
        job.scheduleKind,
        job.scheduleExpr,
        job.timezone,
        job.payloadKind,
        job.payloadText,
        job.sessionTarget,
        job.deliveryMode,
        job.deliveryMedium,
        job.deliveryChannel,
        job.deliveryThreadTs,
        job.runner,
        job.model,
        job.createdBy,
        job.ownerPluginId,
        job.createdAt,
        job.updatedAt,
        job.lastRunAt,
        job.nextRunAt,
        job.lastStatus,
        job.lastError,
      );
  }

  getCronJob(id: string): CronJobRecord | null {
    const row = this.db.prepare("SELECT * FROM cron_jobs WHERE id = ?").get(id);
    return row ? this.mapCronJobRecord(row) : null;
  }

  listCronJobs(includeDisabled = true): CronJobRecord[] {
    const rows = includeDisabled
      ? (this.db.prepare("SELECT * FROM cron_jobs ORDER BY created_at DESC").all())
      : (this.db
          .prepare("SELECT * FROM cron_jobs WHERE enabled = 1 ORDER BY next_run_at ASC")
          .all());
    return rows.map((r) => this.mapCronJobRecord(r));
  }

  deleteCronJob(id: string): boolean {
    const res = this.db.prepare("DELETE FROM cron_jobs WHERE id = ?").run(id);
    return Number(res.changes) > 0;
  }

  recordCronRun(run: CronRunRecord): void {
    this.db
      .prepare(
        `INSERT INTO cron_runs (id, job_id, started_at, ended_at, status, summary, error, session_id)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(id) DO UPDATE SET
           ended_at = excluded.ended_at,
           status = excluded.status,
           summary = excluded.summary,
           error = excluded.error,
           session_id = excluded.session_id`,
      )
      .run(
        run.id,
        run.jobId,
        run.startedAt,
        run.endedAt,
        run.status,
        run.summary,
        run.error,
        run.sessionId,
      );
  }

  listCronRuns(jobIds?: string | string[], limit = 50): CronRunRecord[] {
    const rows = typeof jobIds === "string"
      ? this.db.prepare("SELECT * FROM cron_runs WHERE job_id = ? ORDER BY started_at DESC LIMIT ?").all(jobIds, limit)
      : jobIds
        ? this.db.prepare("SELECT * FROM cron_runs WHERE job_id IN (SELECT value FROM json_each(?)) ORDER BY started_at DESC LIMIT ?")
          .all(JSON.stringify(jobIds), limit)
        : this.db.prepare("SELECT * FROM cron_runs ORDER BY started_at DESC LIMIT ?").all(limit);
    return rows.map((r) => ({
      id: String(r.id),
      jobId: String(r.job_id),
      startedAt: Number(r.started_at),
      endedAt: r.ended_at != null ? Number(r.ended_at) : null,
      status: String(r.status) as CronRunRecord["status"],
      summary: r.summary ? String(r.summary) : null,
      error: r.error ? String(r.error) : null,
      sessionId: r.session_id ? String(r.session_id) : null,
    }));
  }

  private mapCronJobRecord(row: Row): CronJobRecord {
    return {
      id: String(row.id),
      name: String(row.name),
      enabled: Number(row.enabled) === 1,
      scheduleKind: String(row.schedule_kind) as CronJobRecord["scheduleKind"],
      scheduleExpr: String(row.schedule_expr),
      timezone: String(row.timezone),
      payloadKind: String(row.payload_kind) as CronJobRecord["payloadKind"],
      payloadText: String(row.payload_text),
      sessionTarget: String(row.session_target),
      deliveryMode: String(row.delivery_mode) as CronJobRecord["deliveryMode"],
      deliveryMedium: textOrNull(row.delivery_medium),
      deliveryChannel: row.delivery_channel ? String(row.delivery_channel) : null,
      deliveryThreadTs: row.delivery_thread_ts ? String(row.delivery_thread_ts) : null,
      runner: textOrNull(row.runner),
      model: row.model ? String(row.model) : null,
      createdBy: textOrNull(row.created_by),
      ownerPluginId: textOrNull(row.owner_plugin_id),
      createdAt: Number(row.created_at),
      updatedAt: Number(row.updated_at),
      lastRunAt: row.last_run_at != null ? Number(row.last_run_at) : null,
      nextRunAt: row.next_run_at != null ? Number(row.next_run_at) : null,
      lastStatus: row.last_status ? String(row.last_status) : null,
      lastError: row.last_error ? String(row.last_error) : null,
    };
  }

  // --- Child Runs (Subagents) ---
  upsertChildRun(run: ChildRunInfo): void {
    this.db
      .prepare(
        `INSERT INTO child_runs (
          run_id, child_session_id, parent_session_id, label, task, runner, model,
          status, medium, channel_id, thread_ts, card_message_id, started_at, ended_at,
          result_text, error
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(run_id) DO UPDATE SET
          status = excluded.status,
          card_message_id = COALESCE(excluded.card_message_id, child_runs.card_message_id),
          ended_at = excluded.ended_at,
          result_text = excluded.result_text,
          error = excluded.error`,
      )
      .run(
        run.runId,
        run.childSessionId,
        run.parentSessionId,
        run.label,
        run.task,
        run.runner,
        run.model,
        run.status,
        run.medium,
        run.channelId,
        run.threadId,
        run.cardMessageId,
        run.startedAt,
        run.endedAt,
        run.resultText,
        run.error,
      );
  }

  getChildRun(runId: string): ChildRunInfo | null {
    const row = this.db.prepare("SELECT * FROM child_runs WHERE run_id = ?").get(runId);
    return row ? this.mapChildRun(row) : null;
  }

  listChildRuns(parentSessionId?: string, limit = 50): ChildRunInfo[] {
    const rows = parentSessionId
      ? (this.db
          .prepare(
            "SELECT * FROM child_runs WHERE parent_session_id = ? ORDER BY started_at DESC LIMIT ?",
          )
          .all(parentSessionId, limit))
      : (this.db
          .prepare("SELECT * FROM child_runs ORDER BY started_at DESC LIMIT ?")
          .all(limit));
    return rows.map((r) => this.mapChildRun(r));
  }

  private mapChildRun(row: Row): ChildRunInfo {
    return {
      runId: String(row.run_id),
      childSessionId: String(row.child_session_id),
      parentSessionId: String(row.parent_session_id),
      label: String(row.label),
      task: String(row.task),
      runner: String(row.runner),
      model: row.model ? String(row.model) : null,
      status: String(row.status) as ChildRunInfo["status"],
      medium: textOrNull(row.medium),
      channelId: textOrNull(row.channel_id),
      threadId: textOrNull(row.thread_ts),
      cardMessageId: textOrNull(row.card_message_id),
      startedAt: Number(row.started_at),
      endedAt: row.ended_at != null ? Number(row.ended_at) : null,
      resultText: row.result_text ? String(row.result_text) : null,
      error: row.error ? String(row.error) : null,
    };
  }

  setChildCardMessageId(runId: string, cardMessageId: string): void {
    this.db.prepare("UPDATE child_runs SET card_message_id = ? WHERE run_id = ?").run(cardMessageId, runId);
  }
}
