import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { errorMessage } from "../core/errors.ts";
import { getConversation, inspectReadOnly } from "../store/records.ts";
import type { Check } from "./checks.ts";
import { audience, resolveSlackChannels, type SlackOptions, type SlackResolver } from "./openclaw-audience.ts";
import type { Raw } from "./openclaw-config.ts";
import { inspectOpenClawDb } from "./openclaw-db.ts";
import { agentDirectory, transcriptWindows, type TranscriptWindow } from "./openclaw-transcripts.ts";

type SkippedSession = { id: string; reason: string };
export type SessionChanges = { imported: number; updated: number; existing: number; skipped?: SkippedSession[] };
type SlackTypes = Awaited<ReturnType<typeof resolveSlackChannels>>;

function skipped(id: string, reason: string): SkippedSession {
  return { id, reason: `openclaw:${id}: ${reason}` };
}

function fingerprint(session: TranscriptWindow) {
  const hash = createHash("sha256");
  hash.update(JSON.stringify([session.id, session.key, session.window.created_at, session.window.updated_at, audience(session)]));
  for (const message of session.messages) hash.update(JSON.stringify(message));
  return hash.digest("hex");
}

export async function planSessions(root: string, config: Raw | undefined, target: string, options: { offline?: boolean; resolveSlack?: SlackResolver | SlackOptions }) {
  const check: Check = { id: "openclaw-sessions", status: "pass", detail: "" };
  let file = "";
  try {
    const dir = agentDirectory(root, config);
    const otherAgents = (() => {
      const agentsRoot = path.join(root, "agents");
      const current = path.basename(dir);
      try {
        return fs.readdirSync(agentsRoot, { withFileTypes: true })
          .filter(entry => entry.isDirectory() && entry.name !== current
            && !!fs.lstatSync(path.join(agentsRoot, entry.name, "agent", "openclaw-agent.sqlite"), { throwIfNoEntry: false }))
          .map(entry => entry.name)
          .sort();
      } catch {
        return [];
      }
    })();
    file = path.join(dir, "agent", "openclaw-agent.sqlite");
    if (!fs.lstatSync(file, { throwIfNoEntry: false })) {
      check.detail = `No ${file}; skipping sessions`;
      return { check };
    }
    const existing = fs.existsSync(target) ? inspectReadOnly(target, db => {
      if (!db.prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='sessions'").get()) return new Set<string>();
      return new Set(db.prepare("SELECT session_id FROM sessions WHERE session_id GLOB 'openclaw:*'").all().map(row => row.session_id));
    }) : new Set<string>();
    const { channels, fingerprints, skippedSessions, ...counts } = inspectOpenClawDb(root, file, path.dirname(target), source => {
      const channels = new Set<string>();
      const fingerprints = new Map<string, string>();
      const skippedSessions: SkippedSession[] = [];
      let windows = 0, messages = 0, coldArchives = 0, alreadyImported = 0;
      for (const session of transcriptWindows(source, dir)) {
        windows++;
        if (session.cold) coldArchives++;
        if ("reason" in session) {
          skippedSessions.push(skipped(session.id, session.reason));
          continue;
        }
        if (!session.messages.length) continue;
        messages += session.messages.length;
        fingerprints.set(session.id, fingerprint(session));
        if (existing.has(`openclaw:${session.id}`)) alreadyImported++;
        const { medium, nativeChannelId } = audience(session);
        if (medium === "slack" && nativeChannelId && /^[CG]/.test(nativeChannelId)) channels.add(nativeChannelId);
      }
      return { channels, fingerprints, skippedSessions, windows, messages, coldArchives, alreadyImported,
        importable: fingerprints.size, skipped: windows - fingerprints.size };
    });
    const types: SlackTypes = options.offline ? new Map() : await resolveSlackChannels(channels, options.resolveSlack);
    const warnings = skippedSessions.map(({ reason }) => `Skipped ${reason}`);
    if (otherAgents.length) {
      warnings.push(`Other OpenClaw agent transcript DB(s) were not migrated: ${otherAgents.join(", ")}`);
    }
    if (channels.size > types.size) {
      warnings.push(`Slack privacy unverified for ${channels.size - types.size} channel(s); defaulting to group`);
    }
    if (warnings.length) check.status = "warn";
    check.detail = [`${counts.importable} importable session(s) in ${file}, ${counts.alreadyImported} already imported`, ...warnings].join("\n");
    return { check, report: { ...counts, ...(skippedSessions.length && { skippedSessions }), warnings },
      apply: (update: boolean) => importSessions(root, target, file, dir, fingerprints, types, update) };
  } catch (error) {
    check.status = "fail";
    check.detail = `${file || root}: unreadable (${errorMessage(error)})`;
    return { check };
  }
}

/** Called only with the migrated state DB and the daemon lock held. No Pi entries or live session keys. */
function importSessions(root: string, target: string, file: string, dir: string, fingerprints: ReadonlyMap<string, string>, types: SlackTypes, update: boolean) {
  const db = new DatabaseSync(target);
  db.exec("PRAGMA busy_timeout = 5000;");
  try {
    const result = inspectOpenClawDb(root, file, path.dirname(target), source => {
      // An immutable read can be retried if OpenClaw starts a WAL mid-scan.
      if (db.isTransaction) db.exec("ROLLBACK");
      db.exec("BEGIN IMMEDIATE");
      const write = sessionWriter(db, types, update);
      const totals: SessionChanges = { imported: 0, updated: 0, existing: 0 };
      const pending = new Map(fingerprints);
      const issues: SkippedSession[] = [];
      for (const session of transcriptWindows(source, dir)) {
        const { id } = session;
        const expected = pending.get(id);
        pending.delete(id);
        if ("reason" in session) {
          issues.push(skipped(id, session.reason));
          continue;
        }
        if (!expected && !session.messages.length) continue;
        if (expected !== fingerprint(session)) {
          issues.push(skipped(id, "Transcript changed during migration; rerun"));
          continue;
        }
        db.exec("SAVEPOINT transcript");
        try {
          const result = write(session);
          if (typeof result === "string") totals[result]++;
          else issues.push(result);
        } catch (error) {
          // A row constraint (SQLITE_CONSTRAINT) affects this window. Storage and database failures are fatal.
          if (error instanceof Error && "errcode" in error && (Number(error.errcode) & 0xff) !== 19) throw error;
          db.exec("ROLLBACK TO transcript");
          issues.push(skipped(id, errorMessage(error)));
        }
        db.exec("RELEASE transcript");
      }
      for (const id of pending.keys()) issues.push(skipped(id, "Transcript disappeared during migration; rerun"));
      if (issues.length) totals.skipped = issues;
      return totals;
    });
    db.exec("COMMIT");
    return result;
  } finally { db.close(); } // SQLite rolls back on failure.
}

function sessionWriter(db: DatabaseSync, types: SlackTypes, update: boolean) {
  const lookup = db.prepare("SELECT * FROM sessions WHERE session_id=?");
  const conversation = db.prepare(`INSERT INTO conversations (conversation_id, medium, account_id, chat_type, native_channel_id,
    native_peer_id, thread_id, label, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
  const session = db.prepare(`INSERT INTO sessions (session_id, session_key, conversation_id, lane, created_at, updated_at)
    VALUES (?, ?, ?, ?, ?, ?)`);
  const event = db.prepare(`INSERT INTO events (event_id, session_id, seq, parent_event_id, kind, role, sender_id, sender_name,
    trust_tier, visibility_json, payload_json, searchable_text, occurred_at, observed_at, idempotency_key)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
  const prior = db.prepare("SELECT event_id, idempotency_key FROM events WHERE session_id=? ORDER BY seq");
  const leaf = db.prepare("UPDATE sessions SET active_leaf_event_id=?, updated_at=? WHERE session_id=?");
  const touch = db.prepare("UPDATE conversations SET updated_at=? WHERE conversation_id=?");
  const verifySlack = db.prepare(`UPDATE conversations SET chat_type=?, native_peer_id=?
    WHERE conversation_id=? AND medium='slack' AND account_id=? AND native_channel_id=?
    AND (chat_type IS NOT ? OR native_peer_id IS NOT ?)`);
  let observedAt = Math.max(Date.now(), Number(db.prepare("SELECT MAX(observed_at) AS last FROM events").get()?.last ?? 0));
  return (input: TranscriptWindow) => {
    const { id, key, messages, window } = input;
    const sessionId = `openclaw:${id}`, conversationId = `openclaw:conv:${id}`, sessionKey = `openclaw:${key}:${id}`;
    const existing = lookup.get(sessionId);
    if (existing && !update) return "existing";
    const created = Number(window.created_at ?? messages[0].occurredAt);
    const updated = Number(window.updated_at ?? messages.at(-1)!.occurredAt);
    const eventId = (seq: number) => `${sessionId}:event:${seq}`;
    const messageKey = (index: number) => `openclaw:${index + 1}:${createHash("sha256").update(JSON.stringify(messages[index])).digest("hex")}`;
    const a = audience(input, types);
    let offset = 0;
    if (existing) {
      if (existing.status !== "idle") return skipped(id, `Existing session is ${existing.status}; only idle imports can be updated`);
      const stored = getConversation(db, conversationId);
      if (!stored || stored.medium !== a.medium || stored.accountId !== a.accountId
        || stored.nativeChannelId !== a.nativeChannelId || stored.threadId !== a.threadId
        || ((stored.chatType === "direct" || a.chatType === "direct") && stored.nativePeerId !== a.nativePeerId)) {
        return skipped(id, "Conversation route changed; refusing to append");
      }
      // An append preserves generation 0 and every reader cursor. Never splice a changed branch or a live continuation.
      const previous = prior.all(sessionId);
      offset = previous.length;
      if (existing.session_key !== sessionKey || existing.conversation_id !== conversationId
        || existing.rewrite_generation !== 0 || existing.active_leaf_event_id !== eventId(offset) || offset > messages.length
        || previous.some((row, i) => row.event_id !== eventId(i + 1) || row.idempotency_key !== messageKey(i))) {
        return skipped(id, "Divergent history; refusing to overwrite");
      }
      // A verified lookup can correct an earlier offline guess. A failed lookup must never undo it.
      const verified = a.medium === "slack" && a.nativeChannelId && types.has(a.nativeChannelId);
      const corrected = verified && verifySlack.run(a.chatType, a.nativePeerId, conversationId, a.accountId, a.nativeChannelId, a.chatType, a.nativePeerId).changes;
      if (offset === messages.length) return corrected ? "updated" : "existing";
      touch.run(updated, conversationId);
    } else {
      conversation.run(conversationId, a.medium, a.accountId, a.chatType, a.nativeChannelId, a.nativePeerId, a.threadId, a.label, created, updated);
      session.run(sessionId, sessionKey, conversationId, a.lane, created, updated);
    }
    for (let i = offset; i < messages.length; i++) {
      const { text, role, senderId, senderName, isBot, occurredAt } = messages[i];
      const assistant = role === "assistant";
      event.run(eventId(i + 1), sessionId, i + 1, i ? eventId(i) : null, role, role, senderId, senderName,
        assistant ? "internal" : "external_untrusted", JSON.stringify({ isBot }),
        JSON.stringify({ text, displayText: text, ...(assistant && { final: true }) }), text, occurredAt, ++observedAt, messageKey(i));
    }
    leaf.run(eventId(messages.length), updated, sessionId);
    return existing ? "updated" : "imported";
  };
}
