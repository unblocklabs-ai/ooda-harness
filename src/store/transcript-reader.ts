import type { DatabaseSync } from "node:sqlite";
import type {
  ActiveBranchSnapshot, CanonicalEvent, ConversationRecord,
  OodaTranscriptReader as TranscriptContract, OutboundIntentRecord, Principal, SessionRecord, TranscriptCommitEvent, TurnLane, VisibleDeltaPage,
} from "@unblocklabs/ooda-sdk";
import type { HarnessEventBus } from "../core/events.ts";
import { countChildStatuses, getChildRunBySession } from "./ledger.ts";
import { ACTIVE_BRANCH, ACTIVE_BRANCH_CTE, VISIBLE, getConversation, getSessionById, getSessionByKey, listSessions, mapEvent, openReadOnly, sqlLimit } from "./records.ts";

export class OodaTranscriptReader implements TranscriptContract {
  readonly agentId: string;
  readonly dbPath: string;
  readonly readerModuleUrl = new URL(
    import.meta.url.endsWith(".ts") ? "./public-transcript-reader.ts" : "./public-transcript-reader.js",
    import.meta.url,
  ).href;
  private readonly db: DatabaseSync;
  private readonly bus?: HarnessEventBus;

  constructor(dbPath: string, agentId: string, bus?: HarnessEventBus, db = openReadOnly(dbPath)) {
    this.bus = bus;
    this.agentId = agentId;
    this.dbPath = dbPath;
    this.db = db;
  }

  close(): void { this.db.close(); }

  pluginView(): TranscriptContract {
    return {
      agentId: this.agentId,
      dbPath: this.dbPath,
      readerModuleUrl: this.readerModuleUrl,
      listSessions: (opts) => this.listSessions(opts),
      getSession: (id) => this.getSession(id),
      getSessionByKey: (key) => this.getSessionByKey(key),
      getConversation: (id) => this.getConversation(id),
      readActiveBranch: (id, opts) => this.readActiveBranch(id, opts),
      readVisibleDelta: (opts) => this.readVisibleDelta(opts),
      eventsSince: (opts) => this.eventsSince(opts),
      listOutboundIntents: (opts) => this.listOutboundIntents(opts),
      onCommitted: (listener) => this.onCommitted(listener),
    };
  }

  onCommitted(listener: (event: TranscriptCommitEvent) => void | Promise<void>): () => void {
    return this.bus?.on("transcript.committed", (event) => listener(structuredClone(event))) ?? (() => {});
  }

  listSessions(opts: { limit?: number; lane?: TurnLane; medium?: string } = {}): SessionRecord[] {
    return listSessions(this.db, opts);
  }

  getSession(sessionId: string): SessionRecord | null { return getSessionById(this.db, sessionId); }
  getSessionByKey(sessionKey: string): SessionRecord | null { return getSessionByKey(this.db, sessionKey); }
  getChildRunBySession(sessionId: string) { return getChildRunBySession(this.db, sessionId); }
  countChildStatuses(parentSessionId: string) { return countChildStatuses(this.db, parentSessionId); }
  getConversation(conversationId: string): ConversationRecord | null {
    return getConversation(this.db, conversationId);
  }

  private leafSeq(leaf: string | null): number {
    return leaf === null ? 0 : Number(this.db.prepare("SELECT seq FROM events WHERE event_id = ?").get(leaf)?.seq ?? 0);
  }

  private snapshot<T>(read: () => T): T {
    this.db.exec("BEGIN");
    try { return read(); }
    finally { this.db.exec("ROLLBACK"); }
  }

  private branchEventReader() {
    const payload = this.db.prepare("SELECT * FROM events WHERE event_id = ?");
    return (eventId: string) => {
      const row = payload.get(eventId);
      if (!row) throw new Error("Missing branch event in read snapshot");
      return mapEvent(row);
    };
  }

  getSessionMeta(sessionId: string) {
    return this.snapshot(() => {
      const session = this.getSession(sessionId);
      return session && {
        rewriteGeneration: session.rewriteGeneration,
        maxSeq: this.leafSeq(session.activeLeafEventId),
        archived: session.status === "archived",
      };
    });
  }

  findActiveIngress(
    sessionId: string, prompt: string, principal: Principal, eventId?: string,
  ): CanonicalEvent | undefined {
    return this.snapshot(() => {
      const leaf = this.getSession(sessionId)?.activeLeafEventId ?? null;
      if (leaf === null) return undefined;
      if (eventId !== undefined) {
        const candidate = this.db.prepare(`SELECT seq FROM events
          WHERE session_id = ? AND event_id = ? AND kind = 'user'
            AND coalesce(json_extract(visibility_json, '$.isSynthetic'), 0) = 0`).get(sessionId, eventId);
        if (!candidate) return undefined;
        const row = this.db.prepare(`${ACTIVE_BRANCH} WHERE e.event_id = ?`)
          .get(sessionId, leaf, Number(candidate.seq), eventId);
        return row ? mapEvent(row) : undefined;
      }
      const match = `e.kind = 'user' AND e.sender_id IS $senderId
        AND coalesce(json_extract(e.visibility_json, '$.isSynthetic'), 0) = 0
        AND CASE WHEN $messageId IS NULL THEN json_extract(e.payload_json, '$.prompt') = $prompt
                 ELSE json_extract(e.payload_json, '$.messageId') = $messageId END`;
      const row = this.db.prepare(`WITH RECURSIVE branch(event_id, parent_event_id, seq, depth, matched, hits) AS (
        SELECT e.event_id, e.parent_event_id, e.seq, 0,
          CASE WHEN ${match} THEN 1 ELSE 0 END,
          CASE WHEN ${match} THEN 1 ELSE 0 END
        FROM events e
        WHERE e.session_id = $sessionId AND e.event_id = $leaf
        UNION ALL
        SELECT e.event_id, e.parent_event_id, e.seq, b.depth + 1,
          CASE WHEN ${match} THEN 1 ELSE 0 END,
          b.hits + CASE WHEN ${match} THEN 1 ELSE 0 END
        FROM branch b JOIN events e ON e.event_id = b.parent_event_id
        WHERE b.hits < 1 AND e.seq < b.seq AND e.seq >= 0
      )
      SELECT e.* FROM branch b JOIN events e USING (event_id)
      WHERE b.matched = 1 ORDER BY b.depth ASC LIMIT 1`).get({
        $sessionId: sessionId,
        $leaf: leaf,
        $senderId: principal.userId ?? null,
        $messageId: principal.messageId ?? null,
        $prompt: prompt,
      });
      return row ? mapEvent(row) : undefined;
    });
  }

  readActiveBranch(sessionId: string, opts: {
    fromSeq?: number; limit?: number; tail?: boolean; forContext?: boolean; beforeUserSeq?: number;
  } = {}): ActiveBranchSnapshot | null {
    return this.snapshot(() => {
      const session = this.getSession(sessionId);
      if (!session) return null;
      const conversation = this.getConversation(session.conversationId);
      if (!conversation) throw new Error(`Missing conversation for session ${sessionId}`);
      const leaf = session.activeLeafEventId;
      const maxSeq = this.leafSeq(leaf);
      const start = opts.fromSeq ?? 0;
      const visible = opts.forContext ? VISIBLE : "";
      const limit = opts.limit ?? 0;
      const beforeUserSeq = opts.beforeUserSeq ?? null;
      const rows = leaf === null ? [] : opts.tail && Number.isSafeInteger(limit) && limit > 0
        ? this.db.prepare(`WITH RECURSIVE branch(event_id, parent_event_id, seq, depth, matched, hits) AS (
          SELECT e.event_id, e.parent_event_id, e.seq, 0,
            CASE WHEN e.seq >= $start AND ($beforeUserSeq IS NULL OR e.kind != 'user' OR e.seq < $beforeUserSeq)${visible} THEN 1 ELSE 0 END,
            CASE WHEN e.seq >= $start AND ($beforeUserSeq IS NULL OR e.kind != 'user' OR e.seq < $beforeUserSeq)${visible} THEN 1 ELSE 0 END
          FROM events e
          WHERE e.session_id = $sessionId AND e.event_id = $leaf
          UNION ALL
          SELECT e.event_id, e.parent_event_id, e.seq, b.depth + 1,
            CASE WHEN ($beforeUserSeq IS NULL OR e.kind != 'user' OR e.seq < $beforeUserSeq)${visible} THEN 1 ELSE 0 END,
            b.hits + CASE WHEN ($beforeUserSeq IS NULL OR e.kind != 'user' OR e.seq < $beforeUserSeq)${visible} THEN 1 ELSE 0 END
          FROM branch b JOIN events e ON e.event_id = b.parent_event_id
          WHERE b.hits < $limit AND e.seq < b.seq AND e.seq >= $start
        )
        SELECT event_id FROM branch WHERE matched = 1 ORDER BY depth ASC LIMIT $limit`).iterate({
          $sessionId: sessionId,
          $leaf: leaf,
          $start: start,
          $beforeUserSeq: beforeUserSeq,
          $limit: limit,
        })
        : this.db.prepare(`${ACTIVE_BRANCH_CTE}
          SELECT b.event_id FROM branch b JOIN events e USING (event_id)
          WHERE b.seq >= ?${visible} AND (? IS NULL OR e.kind != 'user' OR b.seq < ?)
          ORDER BY b.depth ${opts.tail ? "ASC" : "DESC"} LIMIT ?`)
          .iterate(sessionId, leaf, start, start, beforeUserSeq, beforeUserSeq, sqlLimit(opts.limit));
      const readEvent = this.branchEventReader();
      const events = Array.from(rows, ({ event_id }) => readEvent(String(event_id)));
      if (opts.tail) events.reverse();
      return { session, conversation, rewriteGeneration: session.rewriteGeneration, maxSeq, events };
    });
  }

  searchSessions(query: string, medium: string | undefined, limit: number) {
    return this.snapshot(() => {
      const phrase = `"${query.replaceAll('"', '""')}"`;
      const candidates = new Map<string, string[]>();
      const rows = this.db.prepare(`SELECT e.session_id, e.event_id FROM events_fts
        JOIN events e USING (event_id) JOIN sessions s ON e.session_id = s.session_id
        JOIN conversations c USING (conversation_id)
        WHERE events_fts MATCH ? AND (? IS NULL OR c.medium = ?)${VISIBLE}`)
        .iterate(phrase, medium ?? null, medium ?? null);
      for (const { session_id, event_id } of rows) {
        const id = String(session_id);
        const matches = candidates.get(id);
        if (matches) matches.push(String(event_id));
        else candidates.set(id, [String(event_id)]);
      }
      const results: Array<{ session: SessionRecord; matchedMetadata: boolean; entries: CanonicalEvent[] }> = [];
      const matchBranch = this.db.prepare(`${ACTIVE_BRANCH}
        WHERE e.event_id IN (SELECT value FROM json_each(?)) ORDER BY b.depth DESC`);
      for (const session of this.listSessions({ medium })) {
        const matchedMetadata = Object.values(session).some((value) => typeof value === "string" && value.toLowerCase().includes(query));
        const ids = candidates.get(session.sessionId);
        const entries = ids && session.activeLeafEventId
          ? matchBranch.all(session.sessionId, session.activeLeafEventId, 0, JSON.stringify(ids)).map(mapEvent) : [];
        if (matchedMetadata || entries.length) results.push({ session, matchedMetadata, entries });
        if (limit > 0 && results.length >= limit) break;
      }
      return results;
    });
  }

  readVisibleDelta(opts: Parameters<TranscriptContract["readVisibleDelta"]>[0]): VisibleDeltaPage {
    const unavailable: VisibleDeltaPage = { status: "unavailable", cursor: opts.cursor ?? null, hasMore: false, events: [] };
    try {
      return this.snapshot(() => {
        const session = this.getSession(opts.sessionId);
        if (!session) return { status: "missing", cursor: null, hasMore: false, events: [] };
        const { rewriteGeneration, activeLeafEventId } = session;
        const cursor = opts.cursor ? /^(\d+):(\d+)$/.exec(opts.cursor) : null;
        let seq = Number(cursor?.[2] ?? 0);
        if (opts.cursor && (cursor?.[1] !== rewriteGeneration || !Number.isSafeInteger(seq) || seq > this.leafSeq(activeLeafEventId))) {
          return { status: "reset", rewriteGeneration, cursor: `${rewriteGeneration}:0`, hasMore: activeLeafEventId !== null, events: [] };
        }
        const maxMessages = opts.maxMessages ?? 100;
        const maxBytes = opts.maxBytes ?? 256 * 1024;
        const events: CanonicalEvent[] = [];
        let bytes = 0;
        let hasMore = false;
        if (activeLeafEventId) {
          const readEvent = this.branchEventReader();
          const rows = this.db.prepare(`${ACTIVE_BRANCH_CTE}
            SELECT b.event_id, b.seq, (e.kind IN ('user', 'assistant')${VISIBLE}) AS visible
            FROM branch b JOIN events e USING (event_id) WHERE b.seq > ? ORDER BY b.depth DESC`)
            .iterate(opts.sessionId, activeLeafEventId, seq + 1, seq);
          for (const { event_id, seq: eventSeq, visible } of rows) {
            if (visible) {
              if (maxMessages > 0 && events.length >= maxMessages) {
                hasMore = true;
                break;
              }
              const event = readEvent(String(event_id));
              const size = Buffer.byteLength(JSON.stringify(event));
              if (maxBytes > 0 && bytes + size > maxBytes) {
                if (events.length === 0) {
                  if (opts.skipOversized !== true) return unavailable;
                  return {
                    status: "ok", rewriteGeneration, cursor: `${rewriteGeneration}:${event.seq}`,
                    hasMore: event.seq < this.leafSeq(activeLeafEventId), events, truncated: true,
                    truncatedSeq: event.seq, truncatedEventId: event.eventId,
                  };
                }
                hasMore = true;
                break;
              }
              bytes += size;
              events.push(event);
            }
            seq = Number(eventSeq);
          }
        }
        return { status: "ok", rewriteGeneration, cursor: `${rewriteGeneration}:${seq}`, hasMore, events };
      });
    } catch {
      return unavailable;
    }
  }

  eventsSince(opts: Parameters<TranscriptContract["eventsSince"]>[0] & {
    afterObservedAt?: number; afterSeq?: number;
  }): CanonicalEvent[] {
    return this.db.prepare(`SELECT * FROM events
      WHERE (? IS NULL OR session_id = ?) AND observed_at > ? AND seq > ?
      ORDER BY observed_at LIMIT ?`)
      .all(opts.sessionId ?? null, opts.sessionId ?? null, opts.sinceObservedAt ?? opts.afterObservedAt ?? -1,
        opts.afterSeq ?? 0, sqlLimit(opts.limit))
      .map(mapEvent);
  }

  listOutboundIntents({ runId, sessionId, sinceMs, limit, order }: NonNullable<Parameters<TranscriptContract["listOutboundIntents"]>[0]> = {}): OutboundIntentRecord[] {
    const where: string[] = [];
    const values: Array<string | number> = [];
    if (runId != null) { where.push("run_id = ?"); values.push(runId); }
    if (sessionId != null) { where.push("session_id = ?"); values.push(sessionId); }
    if (sinceMs != null) { where.push("updated_at >= ?"); values.push(sinceMs); }
    return this.db.prepare(`SELECT operation_id, run_id, session_id, medium, status, created_at, updated_at,
      json_extract(target_json, '$.channelId') AS target,
      json_extract(target_json, '$.threadId') AS thread_id,
      json_extract(platform_receipt_json, '$.action') AS action,
      coalesce(json_extract(platform_receipt_json, '$.externalId'), json_extract(platform_receipt_json, '$.messageId')) AS external_id,
      json_extract(platform_receipt_json, '$.error') AS error_message
      FROM outbound_intents
      ${where.length ? "WHERE " + where.join(" AND ") : ""}
      ORDER BY updated_at ${order === "asc" ? "ASC" : "DESC"}, operation_id LIMIT ?`)
      .all(...values, sqlLimit(limit))
      .map((row) => ({
        intentId: String(row.operation_id), runId: String(row.run_id ?? ""), sessionId: String(row.session_id),
        medium: String(row.medium), target: String(row.target ?? ""), status: String(row.status),
        ...(typeof row.thread_id === "string" && { threadId: row.thread_id }),
        ...(typeof row.action === "string" && { action: row.action }),
        ...(typeof row.external_id === "string" && { externalId: row.external_id }),
        ...(typeof row.error_message === "string" && { error: row.error_message }),
        createdAt: Number(row.created_at), updatedAt: Number(row.updated_at),
      }));
  }
}
