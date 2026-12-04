import type { DatabaseSync } from "node:sqlite";
import type {
  ActiveBranchSnapshot, CanonicalEvent, ConversationRecord,
  OodaTranscriptReader as TranscriptContract, Principal, SessionRecord, TranscriptCommitEvent, TurnLane, VisibleDeltaPage,
} from "@unblocklabs/ooda-sdk";
import type { HarnessEventBus } from "../core/events.ts";
import { countChildStatuses, getChildRunBySession } from "./ledger.ts";
import { ACTIVE_BRANCH, VISIBLE, getConversation, getSessionById, getSessionByKey, listSessions, mapEvent, openReadOnly, sqlLimit } from "./records.ts";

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

  findActiveIngress(
    sessionId: string, prompt: string, principal: Principal, eventId?: string,
  ): CanonicalEvent | undefined {
    const leaf = this.getSession(sessionId)?.activeLeafEventId ?? null;
    const row = eventId !== undefined
      ? this.db.prepare(`${ACTIVE_BRANCH} WHERE e.event_id = ? AND e.kind = 'user'
        AND coalesce(json_extract(e.visibility_json, '$.isSynthetic'), 0) = 0`).get(sessionId, leaf, 0, eventId)
      : this.db.prepare(`${ACTIVE_BRANCH} WHERE e.kind = 'user' AND e.sender_id IS ?
      AND coalesce(json_extract(e.visibility_json, '$.isSynthetic'), 0) = 0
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
      const visible = opts.forContext ? VISIBLE : "";
      const events = leaf === null ? [] : this.db.prepare(`${ACTIVE_BRANCH}
        WHERE b.seq >= ?${visible} AND (? IS NULL OR e.kind != 'user' OR b.seq < ?)
        ORDER BY b.depth ${opts.tail ? "ASC" : "DESC"} LIMIT ?`)
        .all(sessionId, leaf, start, start, opts.beforeUserSeq ?? null, opts.beforeUserSeq ?? null, sqlLimit(opts.limit)).map(mapEvent);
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
      .all(opts.sessionId ?? null, opts.sessionId ?? null, opts.afterObservedAt ?? -1, opts.afterSeq ?? 0, sqlLimit(opts.limit))
      .map(mapEvent);
  }
}
