import type { JsonSchemaObject, OodaTool, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import type { DatabaseSync, StatementSync } from "node:sqlite";
import { errorMessage } from "../core/errors.ts";
import { mapEvent, openReadOnly } from "../store/records.ts";

const publicTables = new Set(["conversations", "sessions", "events", "events_fts"]);
const EVENTS_QUERY_SCHEMA = [
  "events(event_id, session_id, seq, parent_event_id, run_id, kind, role, sender_id, sender_name, trust_tier, visibility_json, payload_json, searchable_text, occurred_at, observed_at, idempotency_key)",
  "sessions(session_id, session_key, conversation_id, lane, parent_session_id, active_leaf_event_id, rewrite_generation, status, title, created_at, updated_at)",
  "conversations(conversation_id, medium, account_id, chat_type, native_channel_id, native_peer_id, thread_id, label, created_at, updated_at)",
  "events_fts(searchable_text, session_id, event_id, seq)",
].join("; ");
const EVENTS_QUERY_DESCRIPTION =
  `Run one read-only SELECT over conversations, sessions, events, or events_fts. ` +
  `Columns (snake_case): ${EVENTS_QUERY_SCHEMA}. ` +
  `Example: SELECT seq, role, sender_name, searchable_text, payload_json FROM events WHERE session_id = '...' ORDER BY seq DESC LIMIT 20`;
const sqlTokens = /--[^\r\n]*|\/\*[\s\S]*?(?:\*\/|$)|'(?:[^']|'')*'|"(?:[^"]|"")*"|`(?:[^`]|``)*`|\[[^\]]*\]|[\p{L}\p{N}_$\u0080-\uFFFF]+|[^\s]/gu;

function validateQuery(db: DatabaseSync, sql: string): { sql: string; literals: string[] } {
  if (sql.includes("\0")) throw new Error("SQL cannot contain a NUL byte");
  const tokens = (sql.match(sqlTokens) ?? []).filter((token) => !token.startsWith("--") && !token.startsWith("/*"));
  if (tokens.shift()?.toLowerCase() !== "select") throw new Error("Only a single SELECT is permitted");
  if (tokens.at(-1) === ";") tokens.pop();
  if (tokens.includes(";")) throw new Error("Only a single SELECT is permitted");

  // The connection is physically read-only. Keep operational tables, internal
  // virtual tables, and PRAGMA table-valued functions outside the L2 surface.
  const privateObjects = new Set(db.prepare("SELECT lower(name) AS name FROM sqlite_schema WHERE type IN ('table', 'view')")
    .all().map((row) => String(row.name)).filter((name) => !publicTables.has(name)));
  const literalTokens = new Set<string>();
  for (const token of tokens) {
    const quote = token[0];
    const word = (quote === "[" ? token.slice(1, -1)
      : quote === "'" || quote === '"' || quote === "`" ? token.slice(1, -1).replaceAll(quote + quote, quote)
      : token).toLowerCase();
    if (privateObjects.has(word) || /^(sqlite_|pragma_)/.test(word) || word === "dbstat" || word === "fts5vocab") {
      // SQLite can reinterpret single-quoted strings as identifiers in FROM.
      // Bind these values so they are only legal as expressions.
      if (quote === "'") {
        literalTokens.add(token);
        continue;
      }
      throw new Error("SQL may only read conversations, sessions, events, and events_fts");
    }
  }
  const literals: string[] = [];
  const rewritten = literalTokens.size ? sql.replace(sqlTokens, (token) => {
    if (!literalTokens.has(token)) return token;
    literals.push(token.slice(1, -1).replaceAll("''", "'"));
    return "?";
  }) : sql;
  return { sql: rewritten, literals };
}

function success(value: Record<string, unknown>): ToolExecutionResult {
  return { content: [{ type: "text", text: JSON.stringify(value) }], details: value };
}

function stringParam(params: Record<string, unknown>, name: string): string {
  const value = params[name];
  if (typeof value !== "string" || !value.trim()) throw new Error(name + " must be a non-empty string");
  return value;
}

function intParam(params: Record<string, unknown>, name: string, min: number, fallback?: number): number {
  const value = params[name] ?? fallback;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < min) {
    throw new Error(name + " must be an integer >= " + min);
  }
  return value;
}

function optionalString(params: Record<string, unknown>, name: string): string | undefined {
  const value = params[name];
  if (value === undefined) return undefined;
  if (typeof value !== "string") throw new Error(name + " must be a string");
  return value.trim() ? value : undefined;
}

const string = { type: "string" } as const;
const seq = { type: "integer", minimum: 1 } as const;
const limit = { type: "integer", minimum: 0, description: "0 returns all rows." } as const;

function tool(
  name: string, label: string, description: string, properties: Record<string, JsonSchemaObject>, required: string[],
  execute: (params: Record<string, unknown>, isTrustedOperator: boolean, isExternalUntrusted: boolean) => Record<string, unknown>,
): OodaTool {
  return {
    name, label, description, readOnly: true,
    parameters: { type: "object", properties, required, additionalProperties: false },
    async execute(params, ctx) {
      if (ctx.signal?.aborted) throw ctx.signal.reason;
      const isTrusted = ctx.lane === "cli" || ctx.principal.trustTier === "trusted_operator";
      const isExternalUntrusted = ctx.principal.trustTier === "external_untrusted";
      try { return success(execute(params, isTrusted, isExternalUntrusted)); }
      catch (error) {
        return { isError: true, content: [{ type: "text", text: errorMessage(error) }] };
      }
    },
  };
}

function queryRows(statement: StatementSync, limit: number, literals: string[]) {
  const rows = [];
  for (const row of statement.iterate(...literals)) {
    if (limit && rows.length >= limit) return { rows, hasMore: true };
    rows.push({ ...row });
  }
  return { rows, hasMore: false };
}

export function createEventTools(dbPath: string): { tools: OodaTool[]; close: () => void } {
  const db = openReadOnly(dbPath);
  const tools = [
    tool("events_list", "List sessions", "List sessions with medium, chat type, event count, and first/last event time.",
      { medium: string, chatType: string, limit }, [], (params, isTrusted) => {
        const medium = optionalString(params, "medium") ?? null;
        const chatType = optionalString(params, "chatType") ?? null;
        const stewardFilter = isTrusted ? "" : "AND s.session_key NOT LIKE 'objective-steward:%'";
        const rows = db.prepare(`SELECT s.session_id AS sessionId, s.session_key AS sessionKey, s.title, s.lane,
          c.medium, c.chat_type AS chatType, COUNT(e.event_id) AS eventCount,
          MIN(e.occurred_at) AS firstOccurredAt, MAX(e.occurred_at) AS lastOccurredAt
          FROM sessions s JOIN conversations c USING (conversation_id) LEFT JOIN events e USING (session_id)
          WHERE (? IS NULL OR c.medium = ?) AND (? IS NULL OR c.chat_type = ?) ${stewardFilter}
          GROUP BY s.session_id ORDER BY s.updated_at DESC, s.session_id LIMIT ?`)
          .all(medium, medium, chatType, chatType, intParam(params, "limit", 0, 50) || -1).map((row) => ({ ...row }));
        return { sessions: rows };
      }),
    tool("events_search", "Search events", "Run a full-text FTS5 query over canonical events with ranked snippets.",
      { query: string, sessionId: string, limit }, ["query"], (params, isTrusted) => {
        const query = stringParam(params, "query");
        const sessionId = optionalString(params, "sessionId") ?? null;
        const maxRows = intParam(params, "limit", 0, 30) || -1;
        const stewardFilter = isTrusted ? "" : "AND s.session_key NOT LIKE 'objective-steward:%'";
        const search = db.prepare(`SELECT e.session_id, e.seq, e.occurred_at, e.sender_name,
          snippet(events_fts, 0, '[', ']', ' … ', 24) AS snippet, bm25(events_fts) AS rank
          FROM events_fts JOIN events e USING (event_id) JOIN sessions s USING (session_id)
          WHERE events_fts MATCH ? AND (? IS NULL OR e.session_id = ?) ${stewardFilter}
          ORDER BY rank, e.observed_at DESC LIMIT ?`);
        let rows;
        try {
          rows = search.all(query, sessionId, sessionId, maxRows);
        } catch (error) {
          if (!(error instanceof Error) || !("errcode" in error) || error.errcode !== 1 ||
            !/^(?:fts5: syntax error\b|no such column:|unterminated string$|expected integer, got |unknown special query:)/.test(error.message)) {
            throw error;
          }
          rows = search.all(`"${query.replaceAll('"', '""')}"`, sessionId, sessionId, maxRows);
        }
        return { matches: rows.map((row) => ({ ...row })) };
      }),
    tool("events_read", "Read events", "Read canonical events verbatim within an inclusive session sequence range.",
      { sessionId: string, fromSeq: seq, toSeq: seq }, ["sessionId", "fromSeq", "toSeq"], (params, isTrusted) => {
        const sessionId = stringParam(params, "sessionId");
        const fromSeq = intParam(params, "fromSeq", 1);
        const toSeq = intParam(params, "toSeq", fromSeq);
        if (!isTrusted) {
          const session = db.prepare("SELECT session_key FROM sessions WHERE session_id = ?").get(sessionId);
          if (session && String(session.session_key).startsWith("objective-steward:")) {
            return { events: [] };
          }
        }
        const rows = db.prepare("SELECT * FROM events WHERE session_id = ? AND seq BETWEEN ? AND ? ORDER BY seq")
          .all(sessionId, fromSeq, toSeq);
        return { events: rows.map(mapEvent) };
      }),
    tool("events_query", "Query events", EVENTS_QUERY_DESCRIPTION,
      { sql: string, limit }, ["sql"], (params, _isTrusted, isExternalUntrusted) => {
        if (isExternalUntrusted) throw new Error("events_query requires a trusted operator");
        const { sql, literals } = validateQuery(db, stringParam(params, "sql"));
        const rowLimit = intParam(params, "limit", 0, 200);
        try {
          return queryRows(db.prepare(sql), rowLimit, literals);
        } catch (error) {
          const message = errorMessage(error);
          throw new Error(`${message}\nAvailable tables & columns: ${EVENTS_QUERY_SCHEMA}`);
        }
      }),
  ];
  return { tools, close: () => db.close() };
}
