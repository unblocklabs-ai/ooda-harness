import { globSync, mkdirSync, readFileSync, realpathSync, statSync } from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { expandHome } from "../config.ts";
import type { MemoryRecallHook } from "../core/engine.ts";
import type { StateDb } from "../store/db.ts";
import type { MemoryConfig, OodaConfig, Principal, SessionRecord } from "../types.ts";

export type MemoryCorpus = "memory" | "knowledge" | "sessions";
export type MemoryScope = "workspace" | "channel" | "direct" | "group";

export interface TranscriptSession {
  sessionId: string;
  path: string;
  scope: MemoryScope;
  /** Change token for the transcript contents. */
  revision: string;
}

export interface TranscriptMessage {
  line: number;
  role: string;
  text: string;
}

export interface TranscriptPage {
  messages: TranscriptMessage[];
  lastLine: number;
  nextCursor?: number;
}

export interface TranscriptAdapter {
  listSessions(): Promise<TranscriptSession[]>;
  /** Read messages after the supplied 1-based physical transcript line. */
  readMessages(sessionId: string, cursor?: number): Promise<TranscriptPage>;
}

function isInside(root: string, file: string): boolean {
  const relative = path.relative(root, file);
  return Boolean(relative && relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative));
}

function absent(error: unknown): boolean {
  return error instanceof Error && "code" in error && (error.code === "ENOENT" || error.code === "ENOTDIR");
}

function confinedFile(root: string, file: string) {
  if (!isInside(root, file)) return undefined;
  try {
    const actual = realpathSync(file);
    if (!isInside(realpathSync(root), actual)) return undefined;
    const stat = statSync(actual, { bigint: true });
    if (stat.isFile()) return { actual, revision: `${stat.dev}:${stat.ino}:${stat.size}:${stat.mtimeNs}:${stat.ctimeNs}` };
  } catch (error) {
    if (!absent(error)) throw error;
  }
}

function splitLines(text: string): string[] {
  return text.replace(/\r?\n$/, "").split(/\r?\n/);
}

function field(value: unknown, key: string): unknown {
  return value && typeof value === "object" && key in value ? Reflect.get(value, key) : undefined;
}

function parseMessage(raw: string, line: number): TranscriptMessage | undefined {
  let entry: unknown;
  try {
    entry = JSON.parse(raw);
  } catch { return undefined; } // A live Pi session can have an incomplete final line.
  if (field(entry, "type") !== "message") return undefined;
  const message = field(entry, "message");
  const role = field(message, "role");
  if (typeof role !== "string") return undefined;
  const content = field(message, "content");
  const text = typeof content === "string" ? content : Array.isArray(content) ? content.flatMap((block: unknown) => {
    const text = field(block, "text");
    return field(block, "type") === "text" && typeof text === "string" ? [text] : [];
  }).join("\n") : "";
  return text.trim() ? { line, role, text } : undefined;
}

class PiTranscriptAdapter implements TranscriptAdapter {
  private readonly root: string;
  private readonly db: StateDb;

  constructor(root: string, db: StateDb) {
    this.root = root;
    this.db = db;
  }

  async listSessions(): Promise<TranscriptSession[]> {
    const sessions = this.db.listSessions(-1);
    const byId = new Map(sessions.map((session) => [session.sessionId, session]));
    const scopeFor = (session: SessionRecord): MemoryScope => {
      // A subagent's internal transcript inherits the source conversation's scope.
      const visited = new Set<string>();
      let source = session;
      while (source.parentSessionId && !visited.has(source.sessionId)) {
        visited.add(source.sessionId);
        const parent = byId.get(source.parentSessionId);
        if (!parent) break;
        source = parent;
      }
      if (source.chatType === "direct" || source.chatType === "group") return source.chatType;
      return source.channel === "slack" || source.chatType === "channel" && Boolean(source.channelId) ? "channel" : "workspace";
    };
    return sessions.flatMap((session) => {
      if (session.backend !== "pi" || path.extname(session.sessionFile) !== ".jsonl") return [];
      const file = path.resolve(this.root, session.sessionFile);
      const source = confinedFile(this.root, file);
      if (!source) return [];
      return [{ sessionId: session.sessionId, path: file, scope: scopeFor(session), revision: source.revision }];
    });
  }

  async readMessages(sessionId: string, cursor = 0): Promise<TranscriptPage> {
    const session = this.db.getSessionById(sessionId);
    const file = session && confinedFile(this.root, path.resolve(this.root, session.sessionFile));
    if (!file) return { messages: [], lastLine: 0 };
    const raw = readFileSync(file.actual, "utf8");
    const lines = raw ? splitLines(raw) : [];
    const messages = lines.slice(cursor).flatMap((line, index) => parseMessage(line, index + cursor + 1) ?? []);
    return { messages, lastLine: lines.length };
  }
}

interface Document {
  path: string;
  corpus: MemoryCorpus;
  scope: MemoryScope;
  revision: string;
  sessionId?: string;
}

interface Chunk { from: number; to: number; text: string }

export interface MemorySearchInput {
  query: string;
  corpora?: string[];
  scopes?: string[];
  maxResults?: number;
}

export interface MemoryHit {
  path: string;
  corpus: MemoryCorpus;
  scope: MemoryScope;
  from: number;
  to: number;
  snippet: string;
  score: number;
}

function positiveInteger(value: number, field: string): number {
  if (!Number.isSafeInteger(value) || value < 1) throw new Error(`${field} must be a positive integer`);
  return value;
}

function xmlText(value: string): string {
  return value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
}

export class MemoryManager implements MemoryRecallHook {
  private readonly cfg: OodaConfig;
  private readonly workspace: string;
  private readonly sessionsDir: string;
  private readonly transcripts: TranscriptAdapter;
  private readonly index: DatabaseSync;
  private lastSyncAt: number | null = null;
  private syncing?: { config: MemoryConfig; done: Promise<void> };
  private disposed = false;

  constructor(cfg: OodaConfig, db: StateDb, transcripts?: TranscriptAdapter) {
    this.cfg = cfg;
    this.workspace = path.resolve(expandHome(cfg.agent.workspace));
    this.sessionsDir = path.resolve(expandHome(cfg.agent.sessionsDir));
    const stateDir = path.resolve(expandHome(cfg.agent.stateDir));
    this.transcripts = transcripts ?? new PiTranscriptAdapter(this.sessionsDir, db);
    mkdirSync(stateDir, { recursive: true });
    this.index = new DatabaseSync(path.join(stateDir, "memory.db"));
    this.index.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA busy_timeout = 5000;
      CREATE TABLE IF NOT EXISTS documents (
        path TEXT PRIMARY KEY, corpus TEXT NOT NULL, scope TEXT NOT NULL,
        revision TEXT NOT NULL, sessionId TEXT
      );
      CREATE VIRTUAL TABLE IF NOT EXISTS chunks USING fts5(content, path UNINDEXED, start_line UNINDEXED, end_line UNINDEXED);
    `);
  }

  private get config(): MemoryConfig {
    return this.cfg.memory;
  }

  private allows(corpus: string, scope: string): boolean {
    return this.config.enabled && (corpus !== "sessions" || this.config.indexSessions)
      && this.config.includeCorpora.includes(corpus) && this.config.includeChannelScopes.includes(scope);
  }

  private async documents(): Promise<Document[]> {
    const documents: Document[] = [];
    if (this.allows("memory", "workspace") || this.allows("knowledge", "workspace")) {
      const files = new Set<string>();
      for (const pattern of this.config.workspaceFiles) {
        const absolute = path.resolve(this.workspace, expandHome(pattern));
        if (!isInside(this.workspace, absolute)) continue;
        for (const file of globSync(path.relative(this.workspace, absolute), { cwd: this.workspace })) files.add(file);
      }
      for (const file of files) {
        const corpus = file.split(path.sep)[0] === "knowledge" ? "knowledge" : "memory";
        if (path.extname(file).toLowerCase() !== ".md" || !this.allows(corpus, "workspace")) continue;
        const source = confinedFile(this.workspace, path.resolve(this.workspace, file));
        if (source) documents.push({ path: file, corpus, scope: "workspace", revision: source.revision });
      }
    }
    if (this.config.enabled && this.config.indexSessions && this.config.includeCorpora.includes("sessions")) {
      for (const session of await this.transcripts.listSessions()) {
        if (this.allows("sessions", session.scope)) documents.push({ ...session, corpus: "sessions" });
      }
    }
    return documents;
  }

  private async transcript(sessionId: string, cursor = 0): Promise<TranscriptPage> {
    const messages: TranscriptMessage[] = [];
    while (true) {
      const page = await this.transcripts.readMessages(sessionId, cursor);
      messages.push(...page.messages);
      if (page.nextCursor === undefined) return { messages, lastLine: page.lastLine };
      if (page.nextCursor <= cursor) throw new Error("Transcript adapter did not advance its cursor");
      cursor = page.nextCursor;
    }
  }

  private async chunks(document: Document): Promise<Chunk[]> {
    if (document.sessionId !== undefined) {
      const { messages } = await this.transcript(document.sessionId);
      return messages.map(({ line, text }) => ({ from: line, to: line, text }));
    }
    const source = confinedFile(this.workspace, path.resolve(this.workspace, document.path));
    if (!source) return [];
    const lines = splitLines(readFileSync(source.actual, "utf8"));
    const chunks: Chunk[] = [];
    const chunkLines = 12;
    for (let i = 0; i < lines.length; i += chunkLines) {
      const block = lines.slice(i, i + chunkLines);
      const text = block.join("\n");
      if (text.trim()) chunks.push({ from: i + 1, to: i + block.length, text });
    }
    return chunks;
  }

  private async rebuild(): Promise<void> {
    const documents = await this.documents();
    const previous = new Map(this.index.prepare("SELECT * FROM documents").all().map((row) => [row.path, row]));
    const changed: Array<{ doc: Document; chunks: Chunk[] }> = [];
    for (const doc of documents) {
      const old = previous.get(doc.path);
      previous.delete(doc.path);
      if (old?.revision === doc.revision && old.corpus === doc.corpus && old.scope === doc.scope
        && old.sessionId === (doc.sessionId ?? null)) continue;
      changed.push({ doc, chunks: await this.chunks(doc) });
    }
    if (!changed.length && !previous.size) {
      this.lastSyncAt = Date.now();
      return;
    }
    const insertDocument = this.index.prepare("INSERT INTO documents VALUES (?, ?, ?, ?, ?)");
    const insertChunk = this.index.prepare("INSERT INTO chunks (content, path, start_line, end_line) VALUES (?, ?, ?, ?)");
    const invalidated = JSON.stringify([...previous.keys(), ...changed.map(({ doc }) => doc.path)]);
    this.index.exec("BEGIN IMMEDIATE");
    try {
      this.index.prepare("DELETE FROM chunks WHERE path IN (SELECT value FROM json_each(?))").run(invalidated);
      this.index.prepare("DELETE FROM documents WHERE path IN (SELECT value FROM json_each(?))").run(invalidated);
      for (const { doc, chunks } of changed) {
        insertDocument.run(doc.path, doc.corpus, doc.scope, doc.revision, doc.sessionId ?? null);
        for (const chunk of chunks) insertChunk.run(chunk.text, doc.path, chunk.from, chunk.to);
      }
      this.index.exec("COMMIT");
      this.lastSyncAt = Date.now();
    } catch (error) {
      this.index.exec("ROLLBACK");
      throw error;
    }
  }

  async sync() {
    for (;;) {
      if (this.disposed) throw new Error("Memory manager is closed");
      const { config, done } = this.syncing ??= {
        config: this.config,
        done: this.rebuild().finally(() => { this.syncing = undefined; }),
      };
      await done;
      if (config === this.config) break;
    }
    return this.status();
  }

  async search({ query, corpora, scopes, maxResults = 10 }: MemorySearchInput): Promise<MemoryHit[]> {
    const tokens = [...new Set(query.toLowerCase().match(/[\p{L}\p{N}]+/gu) ?? [])];
    if (!this.config.enabled || !tokens.length || maxResults === 0) return [];
    const limit = positiveInteger(maxResults, "maxResults");
    await this.sync();
    const allowedCorpora = this.config.includeCorpora.filter((c) =>
      (c !== "sessions" || this.config.indexSessions) && (!corpora || corpora.includes(c)));
    const allowedScopes = this.config.includeChannelScopes.filter((s) => !scopes || scopes.includes(s));
    if (!this.config.enabled || !allowedCorpora.length || !allowedScopes.length) return [];
    const rows = this.index.prepare(`
      SELECT d.path, d.corpus, d.scope, start_line, end_line,
        snippet(chunks, 0, '[', ']', '…', 32) AS snippet, bm25(chunks) AS rank
      FROM chunks JOIN documents d ON chunks.path = d.path
      WHERE chunks MATCH ? AND d.corpus IN (SELECT value FROM json_each(?))
        AND d.scope IN (SELECT value FROM json_each(?))
      ORDER BY rank, d.path, start_line LIMIT ?
    `).all(tokens.map((token) => `"${token}"`).join(" OR "), JSON.stringify(allowedCorpora), JSON.stringify(allowedScopes), limit);
    return rows.map((row) => ({
      path: String(row.path), corpus: row.corpus as MemoryCorpus, scope: row.scope as MemoryScope,
      from: Number(row.start_line), to: Number(row.end_line), snippet: String(row.snippet), score: -Number(row.rank),
    }));
  }

  async get({ path: file, from = 1, lines = 50 }: { path: string; from?: number; lines?: number }) {
    positiveInteger(from, "from");
    positiveInteger(lines, "lines");
    await this.sync();
    const absolute = path.resolve(this.workspace, expandHome(file));
    const key = isInside(this.workspace, absolute) ? path.relative(this.workspace, absolute) : absolute;
    const query = this.index.prepare("SELECT * FROM documents WHERE path = ?");
    const doc = query.get(key) ?? query.get(absolute);
    if (!doc || !this.allows(String(doc.corpus), String(doc.scope))) throw new Error(`Memory path not indexed or not allowed: ${file}`);
    let total: number;
    let selected: string[];
    if (typeof doc.sessionId === "string") {
      const { messages, lastLine } = await this.transcript(doc.sessionId, from - 1);
      const byLine = new Map(messages.map(({ line, role, text }) => [line, `${role}: ${text}`]));
      total = lastLine;
      selected = Array.from({ length: Math.max(0, Math.min(lines, total - from + 1)) }, (_, i) => byLine.get(i + from) ?? "");
    } else {
      const source = confinedFile(this.workspace, absolute);
      if (!source) throw new Error(`Memory path is no longer available: ${file}`);
      const raw = readFileSync(source.actual, "utf8");
      const all = raw ? splitLines(raw) : [];
      total = all.length;
      selected = all.slice(from - 1, from - 1 + lines);
    }
    const to = from + selected.length - 1;
    return { path: String(doc.path), from, to, text: selected.join("\n"), nextFrom: to < total ? to + 1 : null };
  }

  status() {
    const rows = this.index.prepare("SELECT corpus, scope, count(*) AS count FROM documents GROUP BY corpus, scope").all();
    const documents = rows.filter((row) => this.allows(String(row.corpus), String(row.scope))).reduce((count, row) => count + Number(row.count), 0);
    return { enabled: this.config.enabled, documents, lastSyncAt: this.lastSyncAt };
  }

  async recallForPrompt(prompt: string, _principal: Principal): Promise<string | null> {
    if (!this.config.autoRecall) return null;
    const hits = await this.search({ query: prompt, maxResults: this.config.autoRecallMaxResults });
    if (!hits.length) return null;
    return `<memory_recall>\n${hits.map((hit) => `${xmlText(hit.path)}:${hit.from}-${hit.to}\n${xmlText(hit.snippet)}`).join("\n\n")}\n</memory_recall>`;
  }

  async dispose(): Promise<void> {
    if (this.disposed) return;
    this.disposed = true;
    await this.syncing?.done.catch(() => undefined);
    this.index.close();
  }
}
