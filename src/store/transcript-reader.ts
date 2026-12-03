import type { DatabaseSync } from "node:sqlite";
import type {
  ActiveBranchSnapshot, CanonicalEvent, ConversationRecord,
  OodaTranscriptReader as TranscriptContract, Principal, SessionRecord, TranscriptCommitEvent, TurnLane, VisibleDeltaPage,
} from "@unblocklabs/ooda-sdk";
import type { HarnessEventBus } from "../core/events.ts";
import { getConversation, getSessionById, getSessionByKey, listSessions, mapEvent, openReadOnly } from "./records.ts";

// The sequence number is an append cursor. Parent links, not unrelated rows with
// neighboring sequence numbers, define a transcript's history.
const ACTIVE_BRANCH = `WITH RECURSIVE branch(event_id, parent_event_id, seq, depth) AS (
  SELECT event_id, parent_event_id, seq, 0 FROM events WHERE session_id = ? AND event_id = ?
  UNION ALL
  SELECT e.event_id, e.parent_event_id, e.seq, b.depth + 1
    FROM branch b JOIN events e ON e.event_id = b.parent_event_id
    WHERE e.seq < b.seq AND e.seq >= ?
) SELECT e.* FROM branch b JOIN events e USING (event_id)`;

export class OodaTranscriptReader implements TranscriptContract {
  readonly agentId: string;
  private readonly db: DatabaseSync;
  private readonly bus?: HarnessEventBus;

  constructor(dbPath: string, agentId: string, bus?: HarnessEventBus) {
    this.bus = bus;
    this.agentId = agentId;
    this.db = openReadOnly(dbPath);
  }

  close(): void { this.db.close(); }

  pluginView(): TranscriptContract {
    return {
      agentId: this.agentId,
      listSessions: (opts) => this.listSessions(opts),
      getSession: (id) => this.getSession(id),
      getSessionByKey: (key) => this.getSessionByKey(key),
      getConversation: (id) => this.getConversation(id),
      readActiveBranch: (id, opts) => this.readActiveBranch(id, opts),
      readVisibleDelta: (opts) => this.readVisibleDelta(opts),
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

  findActiveIngress(
    sessionId: string, prompt: string, principal: Principal, eventId?: string,
  ): CanonicalEvent | undefined {
    const leaf = this.getSession(sessionId)?.activeLeafEventId ?? null;
    const row = eventId !== undefined
      ? this.db.prepare(`${ACTIVE_BRANCH} WHERE e.event_id = ? AND e.kind = 'user'`).get(sessionId, leaf, 0, eventId)
      : this.db.prepare(`${ACTIVE_BRANCH} WHERE e.kind = 'user' AND e.sender_id IS ?
      AND CASE WHEN ? IS NULL THEN json_extract(e.payload_json, '$.prompt') = ?
               ELSE json_extract(e.payload_json, '$.messageId') = ? END
      ORDER BY b.depth LIMIT 1`).get(sessionId, leaf, 0,
      principal.userId ?? null, principal.messageId ?? null, prompt, principal.messageId ?? null);
    return row ? mapEvent(row) : undefined;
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
      const visible = opts.forContext ? `
        AND coalesce(json_extract(e.visibility_json, '$.isHidden'), 0) = 0
        AND coalesce(json_extract(e.visibility_json, '$.isSynthetic'), 0) = 0
        AND coalesce(json_extract(e.visibility_json, '$.deliveryMirror'), 0) = 0` : "";
      const events = leaf === null ? [] : this.db.prepare(`${ACTIVE_BRANCH}
        WHERE b.seq >= ?${visible} AND (? IS NULL OR e.kind != 'user' OR b.seq < ?)
        ORDER BY b.depth ${opts.tail ? "ASC" : "DESC"} LIMIT ?`)
        .all(sessionId, leaf, start, start, opts.beforeUserSeq ?? null, opts.beforeUserSeq ?? null, opts.limit ?? -1).map(mapEvent);
      if (opts.tail) events.reverse();
      return { session, conversation, rewriteGeneration: session.rewriteGeneration, maxSeq, events };
    });
  }

  readVisibleDelta(opts: {
    sessionId: string; cursor?: string | null; maxMessages?: number; maxBytes?: number;
  }): VisibleDeltaPage {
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
          const rows = this.db.prepare(`${ACTIVE_BRANCH} WHERE b.seq > ? ORDER BY b.depth DESC`)
            .iterate(opts.sessionId, activeLeafEventId, seq + 1, seq);
          for (const row of rows) {
            const event = mapEvent(row);
            if ((event.kind === "user" || event.kind === "assistant") &&
              !event.visibility.isHidden && !event.visibility.isSynthetic && !event.visibility.deliveryMirror) {
              const size = Buffer.byteLength(JSON.stringify(event));
              if ((maxMessages > 0 && events.length >= maxMessages) || (maxBytes > 0 && bytes + size > maxBytes)) {
                // Do not advance past an oversized event: callers can retry with a larger page.
                if (events.length === 0) {
                  return { status: "unavailable", rewriteGeneration, cursor: `${rewriteGeneration}:${seq}`, hasMore: true, events };
                }
                hasMore = true;
                break;
              }
              bytes += size;
              events.push(event);
            }
            seq = event.seq;
          }
        }
        return { status: "ok", rewriteGeneration, cursor: `${rewriteGeneration}:${seq}`, hasMore, events };
      });
    } catch {
      return { status: "unavailable", cursor: opts.cursor ?? null, hasMore: false, events: [] };
    }
  }

  eventsSince(opts: { afterObservedAt?: number; sessionId?: string; afterSeq?: number; limit?: number }): CanonicalEvent[] {
    return this.db.prepare(`SELECT * FROM events
      WHERE (? IS NULL OR session_id = ?) AND observed_at > ? AND seq > ?
      ORDER BY observed_at LIMIT ?`)
      .all(opts.sessionId ?? null, opts.sessionId ?? null, opts.afterObservedAt ?? -1, opts.afterSeq ?? 0, opts.limit ?? -1)
      .map(mapEvent);
  }
}
