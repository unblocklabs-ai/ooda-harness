import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { isSilentReply, type SessionRecord } from "@unblocklabs/ooda-sdk";
import type {
  CanonicalEvent, InboundAttachment, IngestCommitReceipt, IngestMessageInput, MailboxSteer, PendingIngressDispatch,
  MediumDeliveryTarget, OodaHostContext, Principal, RunnerTurnResult, TranscriptCommitEvent, TurnLane, WakeContext,
} from "@unblocklabs/ooda-sdk";
import { isAdminPrincipal } from "../config.ts";
import type { HarnessEventBus } from "../core/events.ts";
import { errorMessage } from "../core/errors.ts";
import { PidLockBusyError, publishDaemonLock, readLiveLockPid, removeDaemonLock } from "../core/pid-lock.ts";
import { rawPrincipal } from "../identities.ts";
import { HEARTBEAT_CRON_ID, queryCronRuns, readCronJob, type CronJobInstance, type CronRunScope } from "../cron/read.ts";
import type {
  ChildRunRecord, ChildRunTelemetry, CronJobRecord, CronObjectiveMode, CronRunRecord, LedgerEntry, ObjectiveOutcomeDeclaration, ObjectiveRecord, OodaConfig,
  OrchestratorResolution, RunnerTurnRequest,
} from "../types.ts";
import * as ledger from "./ledger.ts";
import * as objectives from "./objectives.ts";
import * as resilience from "./resilience.ts";
import { ACTIVE_BRANCH, ACTIVE_BRANCH_CTE, VISIBLE, getConversation, getSessionById, getSessionByKey, inspectReadOnly, listSessions, mapConversation, mapEvent, mapSession, openReadOnly, receiptIdentitySql, sqlLimit, textOrNull } from "./records.ts";
import { projectToolCall } from "./turn-events.ts";
import {
  childLedgerColumns, cronAuthorityColumns, cronOwnershipColumns, cronOwnershipIndexes, objectiveAdditiveColumns, objectiveDependentIndexes,
  objectivesAdditiveSchema, outboundIntentIndexes, resilienceAdditiveColumns, resilienceAdditiveSchema, schema, sessionColumns,
} from "./schema.ts";

export { CHILD_RESTART_ERROR } from "./ledger.ts";
export { ObjectiveConflictError, type ChildRunObjectiveInput } from "./objectives.ts";
export type * from "./resilience.ts";
export const CURRENT_SCHEMA_VERSION = 1;

/** SQL predicate (on `sessions`): a root a human converses in, not a background (cron/heartbeat/Steward/system) root. */
const HUMAN_ROOT_SQL = `lane NOT IN ('cron', 'heartbeat')
  AND session_key NOT GLOB 'cron:*' AND session_key NOT GLOB 'heartbeat:*' AND session_key NOT GLOB 'steward:*'
  AND session_key NOT GLOB 'objective-steward:*' AND session_key NOT GLOB 'objective-delivery:*' AND session_key NOT GLOB 'system:*'`;

function getSchemaVersion(db: DatabaseSync): number {
  return Number(db.prepare("PRAGMA user_version").get()?.user_version);
}

function assertSupportedSchema(version: number, dbPath: string): void {
  if (version > CURRENT_SCHEMA_VERSION) {
    throw new Error(`Database schema version ${version} at ${dbPath} is newer than supported version ${CURRENT_SCHEMA_VERSION}`);
  }
}

function quickCheck(db: DatabaseSync): { ok: boolean; detail: string } {
  try {
    const detail = db.prepare("PRAGMA quick_check").all().map((row) => String(row.quick_check)).join("\n");
    return { ok: detail === "ok", detail };
  } catch (error) {
    return { ok: false, detail: errorMessage(error) };
  }
}

export function restoreJournalPath(dbPath: string): string {
  return `${dbPath}.restore-journal.json`;
}

export class RestorePendingError extends Error {
  readonly journalPath: string;

  constructor(journalPath: string) {
    super(`Database restore pending: ${journalPath}. Re-run ooda restore <file> to reconcile it.`);
    this.name = "RestorePendingError";
    this.journalPath = journalPath;
  }
}

export function hasUnresolvedRestore(dbPath: string): boolean {
  const journalPath = restoreJournalPath(dbPath);
  try {
    const file = fs.lstatSync(journalPath, { throwIfNoEntry: false });
    if (!file) return false;
    if (!file.isFile()) return true;
    const record: unknown = JSON.parse(fs.readFileSync(journalPath, "utf8"));
    return !(record && typeof record === "object" && "ready" in record && record.ready === false);
  } catch {
    return true;
  }
}

function assertNoRestore(dbPath: string, allowUnresolvedRestore = false): void {
  if (!allowUnresolvedRestore && hasUnresolvedRestore(dbPath)) throw new RestorePendingError(restoreJournalPath(dbPath));
  const lockPath = path.join(path.dirname(dbPath), "ooda.restore.lock");
  const pid = readLiveLockPid(lockPath);
  if (pid !== null) throw new PidLockBusyError(lockPath, pid, "Database restore in progress");
}

function triggerNames(db: DatabaseSync): string[] {
  return db.prepare("SELECT name FROM sqlite_master WHERE type = 'trigger'").all().map(({ name }) => String(name));
}

// Derive the shared v0.0.2/v1 layout from the DDL, including the FTS table
// and triggers, but not its SQLite-managed shadow tables. Additive table groups
// are optional as a whole (older snapshots lack them) but must not be partial.
type TableColumns = ReadonlyMap<string, string[]>;
type AdditiveGroup = { tables: TableColumns; columns: TableColumns };
let requiredSchema: { tables: TableColumns; additiveGroups: AdditiveGroup[]; triggers: string[] } | undefined;
function canonicalSchema() {
  if (requiredSchema) return requiredSchema;
  const canonical = new DatabaseSync(":memory:");
  try {
    const listTables = (): TableColumns => {
      const tables = canonical.prepare(`SELECT name FROM pragma_table_list
        WHERE schema = 'main' AND type IN ('table', 'virtual') AND name NOT GLOB 'sqlite_*'`).all();
      const columns = canonical.prepare("SELECT name FROM pragma_table_info(?)");
      return new Map(tables.map(({ name }) => [String(name), columns.all(name).map((row) => String(row.name))]));
    };
    canonical.exec(schema);
    const tables = listTables();
    const triggers = triggerNames(canonical);
    const known = new Set(tables.keys());
    const group = (ddl: string, columns: Record<string, readonly (readonly [string, string])[]>): AdditiveGroup => {
      canonical.exec(ddl);
      const groupTables = new Map([...listTables()].filter(([name]) => !known.has(name)));
      for (const name of groupTables.keys()) known.add(name);
      // Columns the group adds to pre-existing tables; required only once the group is present.
      return { tables: groupTables, columns: new Map(Object.entries(columns).map(([table, cols]) => [table, cols.map(([column]) => column)])) };
    };
    // v0.0.21 objectives, then v0.0.22 resilience: each optional as a whole, never partial.
    const additiveGroups = [group(objectivesAdditiveSchema, objectiveAdditiveColumns), group(resilienceAdditiveSchema, resilienceAdditiveColumns)];
    return requiredSchema = { tables, additiveGroups, triggers };
  } finally { canonical.close(); }
}

function schemaIssue(db: DatabaseSync, version: number): string | undefined {
  if (version < 0 || version > CURRENT_SCHEMA_VERSION) return `Unsupported OODA schema version ${version}`;
  const required = canonicalSchema();
  const tables = new Set(db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table'").all().map(({ name }) => name));
  const expectedTables = new Map(required.tables);
  const columnNames = db.prepare("SELECT name FROM pragma_table_info(?)");
  const hasGroupColumn = (group: AdditiveGroup) => [...group.columns].some(([table, columns]) => {
    const actual = new Set(columnNames.all(table).map((row) => row.name));
    return columns.some((column) => actual.has(column));
  });
  for (const group of required.additiveGroups) {
    // Any trace of a group (a table or an added column) makes the whole group required.
    if (![...group.tables.keys()].some((name) => tables.has(name)) && !hasGroupColumn(group)) continue;
    for (const [name, columns] of group.tables) expectedTables.set(name, columns);
    for (const [name, columns] of group.columns) {
      expectedTables.set(name, [...new Set([...expectedTables.get(name) ?? [], ...columns])]);
    }
  }
  const missingTables = [...expectedTables.keys()].filter((name) => !tables.has(name));
  if (missingTables.length) return `Not an OODA database: missing required table(s): ${missingTables.join(", ")}`;
  const columns = db.prepare("SELECT name FROM pragma_table_info(?)");
  const issues: string[] = [];
  for (const [name, expected] of expectedTables) {
    const actual = new Set(columns.all(name).map((row) => row.name));
    const missing = expected.filter((column) => !actual.has(column));
    if (missing.length) issues.push(`OODA table ${name} is missing required columns: ${missing.join(", ")}`);
  }
  const triggers = new Set(triggerNames(db));
  const missingTriggers = required.triggers.filter((name) => !triggers.has(name));
  if (missingTriggers.length) issues.push(`Missing required OODA trigger(s): ${missingTriggers.join(", ")}`);
  return issues.length ? issues.join("; ") : undefined;
}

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
  rewriteGeneration?: string;
  forkRecoveryFloor?: { messages?: number; tools?: number };
}

type PiForkPrompt = { readonly text: string; readonly additions: readonly string[]; readonly bootstrapPaths?: readonly string[] };
type PiFork = { leafId: string; prompt?: PiForkPrompt };

function piAncestry(anchor: string): string {
  return `WITH RECURSIVE branch(id) AS (
    ${anchor} UNION
    SELECT json_extract(e.entry_json, '$.parentId') FROM branch b
      JOIN pi_entries e ON e.session_id = ? AND e.entry_id = b.id
    WHERE CASE WHEN json_valid(e.entry_json) THEN json_type(e.entry_json, '$.parentId') IN ('text', 'null') END
  )`;
}

function omittedImage({ mimeType, data }: { mimeType: string; data: string }) {
  const padding = data.endsWith("==") ? 2 : data.endsWith("=") ? 1 : 0;
  return { mimeType, bytes: Math.floor(data.length * 3 / 4) - padding, omitted: true };
}

export function omitImageBlocks(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(omitImageBlocks);
  if (!value || typeof value !== "object") return value;
  const record = value as Record<string, unknown>;
  if (record.type === "image" && typeof record.mimeType === "string" && typeof record.data === "string") {
    return { type: "image", ...omittedImage({ mimeType: record.mimeType, data: record.data }) };
  }
  return Object.fromEntries(Object.entries(record).map(([key, part]) => [key, omitImageBlocks(part)]));
}

type OutboundIntent = Parameters<OodaHostContext["recordOutboundIntent"]>[0];
export type TurnCommitRequest = RunnerTurnRequest & {
  internalWake?: WakeContext["internalWake"];
  parentMailbox?: Pick<MailboxSteer, "peek" | "acknowledge"> & {
    appendToPrompt(prompt: string): string;
    revision(): number;
  };
  commitContext?: {
    rewriteGeneration: string;
    ingressEventId: string;
    branchLeafEventId: string | null;
    representedEventIds: readonly string[];
  };
  /**
   * v0.0.22 failover: a runner that commits its own transcript must not commit a *failed* attempt (which
   * would settle the ingress and clobber the last good native handle/leaf). It attaches the commit to the
   * thrown error as `deferredCommit` instead; the engine runs it only if it does not fail over.
   */
  deferTerminalCommit?: boolean;
};
type SessionInput = Pick<IngestMessageInput, "sessionKey" | "principal" | "title" | "lane">;
const internalLanes = new Set<string>(["cron", "heartbeat", "subagent", "api", "cli"]);

export class StateDb {
  readonly dbPath: string;
  private readonly db: DatabaseSync;
  private readonly bus?: HarnessEventBus;
  private readonly file: fs.Stats;
  private readonly knownPiMeta = new Set<string>();

  constructor(dbPath: string, bus?: HarnessEventBus, { deferMigrate = false, allowUnresolvedRestore = false } = {}) {
    this.bus = bus;
    this.dbPath = path.resolve(dbPath);
    assertNoRestore(this.dbPath, allowUnresolvedRestore);
    fs.mkdirSync(path.dirname(this.dbPath), { recursive: true });
    const before = fs.statSync(this.dbPath, { throwIfNoEntry: false });
    if (fs.existsSync(this.dbPath)) {
      const existing = new DatabaseSync(this.dbPath, { readOnly: true });
      try {
        assertSupportedSchema(getSchemaVersion(existing), this.dbPath);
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
      this.file = fs.statSync(this.dbPath);
      if (before && (before.dev !== this.file.dev || before.ino !== this.file.ino)) {
        throw new Error(`Database replaced while opening: ${this.dbPath}`);
      }
      this.db.exec("PRAGMA busy_timeout = 5000;");
      if (!deferMigrate) this.migrate();
    } catch (error) {
      this.db.close();
      throw error;
    }
  }

  close(): void { this.db.close(); }

  getSchemaVersion(): number { return getSchemaVersion(this.db); }
  quickCheck(): { ok: boolean; detail: string } { return quickCheck(this.db); }

  static inspectSchema(dbPath: string): number | null {
    return fs.existsSync(dbPath) ? inspectReadOnly(dbPath, getSchemaVersion) : null;
  }

  static inspectDatabase(dbPath: string) {
    if (!fs.existsSync(dbPath)) return { exists: false, schemaVersion: null, quickCheck: null,
      validOodaSchema: false, detail: "Missing database", error: "Missing database" };
    return inspectReadOnly(dbPath, (db) => {
      const check = quickCheck(db);
      let schemaVersion: number | null = null;
      try { schemaVersion = getSchemaVersion(db); }
      catch (error) { if (check.ok) throw error; }
      const issue = check.ok && schemaVersion !== null ? schemaIssue(db, schemaVersion) : check.detail;
      return { exists: true, schemaVersion, quickCheck: check, validOodaSchema: issue === undefined, detail: issue ?? "ok",
        ...(issue !== undefined && { error: issue }) };
    });
  }

  acquireDaemonLock(): () => void {
    const lock = path.join(path.dirname(this.dbPath), "ooda.lock");
    const verify = () => {
      assertNoRestore(this.dbPath);
      const file = fs.statSync(this.dbPath);
      if (file.dev !== this.file.dev || file.ino !== this.file.ino) throw new Error(`Database replaced: ${this.dbPath}`);
    };
    verify();
    // SQLite serializes stale-lock reclamation across contenders. A plain
    // read-PID/unlink/retry can unlink a different daemon's newly acquired lock.
    return this.write(() => {
      verify();
      const existing = fs.lstatSync(lock, { throwIfNoEntry: false });
      if (existing) {
        const pid = readLiveLockPid(lock, { reclaimTorn: true });
        if (pid !== null) throw new PidLockBusyError(lock, pid, "Daemon already running");
        removeDaemonLock(lock);
      }
      const release = publishDaemonLock(lock);
      try { verify(); }
      catch (err) { release(); throw err; }
      return () => this.write(release);
    });
  }

  migrate(): void {
    const needsMigration = () => {
      const version = this.getSchemaVersion();
      assertSupportedSchema(version, this.dbPath);
      return version < CURRENT_SCHEMA_VERSION;
    };
    const pending = needsMigration();
    this.db.exec("PRAGMA journal_mode = WAL;");
    if (!pending) {
      this.write(() => this.applyAdditiveV1Schema());
      return;
    }
    const applySchema = () => {
      this.applySchema();
      this.applyAdditiveV1Schema();
      this.db.exec(`PRAGMA user_version = ${CURRENT_SCHEMA_VERSION}`);
    };
    // SQLite cannot drop an auto-index created for a column-level UNIQUE.
    const legacyUnique = this.db.prepare(`
      SELECT 1 FROM pragma_index_list('sessions') AS i, pragma_index_info(i.name) AS c
      WHERE i.origin = 'u' AND c.name = 'session_key'`).get();
    if (!legacyUnique) {
      this.write(() => { if (needsMigration()) applySchema(); });
      return;
    }
    this.db.exec("PRAGMA foreign_keys = OFF");
    try {
      this.write(() => {
        if (!needsMigration()) return;
        this.db.exec(`CREATE TABLE sessions_v1 ${sessionColumns};
          INSERT INTO sessions_v1 (session_id, session_key, conversation_id, lane, parent_session_id,
            active_leaf_event_id, rewrite_generation, status, title, created_at, updated_at)
          SELECT session_id, session_key, conversation_id, lane, parent_session_id,
            active_leaf_event_id, rewrite_generation, status, title, created_at, updated_at FROM sessions;
          DROP TABLE sessions;
          ALTER TABLE sessions_v1 RENAME TO sessions;`);
        applySchema();
        if (this.db.prepare("PRAGMA foreign_key_check").get()) {
          throw new Error("Session migration would violate database foreign keys");
        }
      });
    } finally {
      this.db.exec("PRAGMA foreign_keys = ON");
    }
  }

  private applyAdditiveV1Schema(): void {
    this.db.exec(outboundIntentIndexes);
    this.migrateOutboundOrder();
    this.migrateIngressOwnership();
    for (const [table, column] of Object.entries(cronOwnershipColumns)) {
      this.addMissingColumns(table, [[column, "TEXT"]]);
    }
    this.addMissingColumns("cron_jobs", cronAuthorityColumns.map((name) => [name, "TEXT"]));
    // Older run rows have no provable owner, even when their timestamp overlaps a current job.
    this.db.exec("UPDATE cron_jobs SET instance_id = lower(hex(randomblob(16))) WHERE instance_id IS NULL");
    this.db.prepare("UPDATE cron_runs SET job_instance_id = ? WHERE job_id = ? AND job_instance_id IS NULL")
      .run(HEARTBEAT_CRON_ID, HEARTBEAT_CRON_ID);
    this.db.exec(cronOwnershipIndexes);
    // Objectives: tables first so the child_runs foreign key column has a target, then dependent indexes.
    this.db.exec(objectivesAdditiveSchema);
    for (const [table, columns] of Object.entries(objectiveAdditiveColumns)) this.addMissingColumns(table, columns);
    this.db.exec(objectiveDependentIndexes);
    // Resilience (v0.0.22): installed in the same transaction so the group is never partial.
    this.db.exec(resilienceAdditiveSchema);
    for (const [table, columns] of Object.entries(resilienceAdditiveColumns)) this.addMissingColumns(table, columns);
  }

  private addMissingColumns(table: string, definitions: readonly (readonly [string, string])[]) {
    const existing = new Set(this.db.prepare("SELECT name FROM pragma_table_info(?)").all(table).map(({ name }) => name));
    for (const [name, type] of definitions) {
      if (!existing.has(name)) this.db.exec(`ALTER TABLE ${table} ADD COLUMN ${name} ${type}`);
    }
    return existing;
  }

  private applySchema(): void {
    const upgraded = this.db.prepare("SELECT 1 FROM sqlite_schema WHERE name = 'ingress_dispatches'").get();
    this.db.exec(schema);
    this.addMissingColumns("cron_jobs", [
      ["trigger_script", "TEXT"], ["trigger_on_error", "TEXT"], ["trigger_state_json", "TEXT"], ["timeout_sec", "INTEGER"], ["thinking", "TEXT"],
    ]);
    const childColumns = this.addMissingColumns("child_runs", Object.entries({ telemetry_json: "TEXT", ...childLedgerColumns }));
    const unresolvedScope = `resolution IS NULL AND ${ledger.LEDGER_SCOPE_SQL}`;
    const oldIndex = this.db.prepare("SELECT sql FROM sqlite_schema WHERE name = 'idx_child_runs_unresolved'").get();
    if (oldIndex && !String(oldIndex.sql).includes(unresolvedScope)) this.db.exec("DROP INDEX idx_child_runs_unresolved");
    this.db.exec(`CREATE INDEX IF NOT EXISTS idx_child_runs_unresolved ON child_runs(parent_session_id, started_at)
      WHERE ${unresolvedScope}`);
    this.db.exec(`UPDATE child_runs SET resolution = 'dismissed', resolution_note = 'Legacy canceled run',
      resolved_at = COALESCE(ended_at, started_at) WHERE ${unresolvedScope} AND status = 'killed'`);
    if (!childColumns.has("remind_count")) {
      this.db.exec(`UPDATE child_runs SET remind_count = 1, last_reminded_at = COALESCE(ended_at, started_at)
        WHERE ${ledger.LEDGER_SCOPE_SQL} AND status = 'interrupted'
        AND CASE WHEN json_valid(telemetry_json) THEN json_extract(telemetry_json, '$.wakeNotified') IN (1, 'true') END`);
    }
    // Old watermarks might already span unseen ingress. Rebuild from canonical history on first use.
    if (!upgraded) this.db.exec("DELETE FROM backend_handles");
  }

  private write<T>(transaction: (committed: TranscriptCommitEvent[], onCommit: (fn: () => void) => void) => T): T {
    const committed: TranscriptCommitEvent[] = [];
    const afterCommit: Array<() => void> = [];
    this.db.exec("BEGIN IMMEDIATE");
    let result: T;
    try {
      result = transaction(committed, (fn) => afterCommit.push(fn));
      this.db.exec("COMMIT");
    } catch (error) {
      this.db.exec("ROLLBACK");
      throw error;
    }
    for (const fn of afterCommit) fn();
    for (const event of committed) this.bus?.emit("transcript.committed", event);
    return result;
  }

  getSessionByKey(sessionKey: string) { return getSessionByKey(this.db, sessionKey); }
  getSessionById(sessionId: string) { return getSessionById(this.db, sessionId); }
  /**
   * The newest non-archived *human* root session on a conversation; never a child session, and never a background
   * root (cron/heartbeat lanes, or cron:/heartbeat:/steward:/system: keys) that happens to share the conversation,
   * so work mirrored into "the conversation" (e.g. a Steward reply) never lands in a cron transcript.
   */
  getLatestActiveRootSessionForConversation(conversationId: string): SessionRecord | null {
    const root = this.db.prepare(`SELECT * FROM sessions
      WHERE conversation_id = ? AND parent_session_id IS NULL AND status != 'archived' AND ${HUMAN_ROOT_SQL}
      ORDER BY updated_at DESC, created_at DESC, rowid DESC LIMIT 1`).get(conversationId);
    return root ? mapSession(root) : null;
  }
  /**
   * Mint a fresh root session bound to an existing conversation (e.g. every earlier root was archived), so work
   * routed by durable `conversation_id` never lands on a child session or a different conversation.
   */
  mintRootSessionForConversation(conversationId: string, opts: { sessionKey?: string; title?: string } = {}): SessionRecord {
    return this.write(() => {
      const existing = this.getLatestActiveRootSessionForConversation(conversationId);
      if (existing) return existing;
      if (!this.db.prepare("SELECT 1 FROM conversations WHERE conversation_id = ?").get(conversationId)) {
        throw new Error(`Unknown conversation ${conversationId}`);
      }
      // Inherit the lane and the canonical session key of the conversation's newest (archived) root, so the
      // next human message (routed by that key) continues in this root instead of minting a disconnected one.
      // Background roots never lend their lane or key: a minted human root is never a cron/heartbeat session.
      const previous = this.db.prepare(`SELECT lane, session_key FROM sessions WHERE conversation_id = ? AND parent_session_id IS NULL
        AND ${HUMAN_ROOT_SQL} ORDER BY updated_at DESC, rowid DESC LIMIT 1`).get(conversationId);
      const now = Date.now();
      const sessionId = randomUUID();
      const canonicalKey = opts.sessionKey ?? (typeof previous?.session_key === "string" ? previous.session_key : undefined);
      // The key is reusable only once no live session holds it (an active child or another conversation's root).
      const sessionKey = canonicalKey !== undefined && !this.getSessionByKey(canonicalKey)
        ? canonicalKey : `conversation-root:${conversationId}:${sessionId}`;
      this.db.prepare(`INSERT INTO sessions (session_id, session_key, conversation_id, lane, parent_session_id, title, created_at, updated_at)
        VALUES (?, ?, ?, ?, NULL, ?, ?, ?)`).run(sessionId, sessionKey,
        conversationId, typeof previous?.lane === "string" ? previous.lane : "user", opts.title ?? null, now, now);
      return this.getSessionById(sessionId)!;
    });
  }
  getLatestActiveSessionForConversation(conversationId: string): SessionRecord | null {
    const root = this.db.prepare(`SELECT * FROM sessions
      WHERE conversation_id = ? AND status != 'archived' AND parent_session_id IS NULL
      ORDER BY updated_at DESC, created_at DESC LIMIT 1`).get(conversationId);
    if (root) return mapSession(root);
    const any = this.db.prepare(`SELECT * FROM sessions
      WHERE conversation_id = ? AND status != 'archived'
      ORDER BY updated_at DESC, created_at DESC LIMIT 1`).get(conversationId);
    return any ? mapSession(any) : null;
  }
  getConversation(conversationId: string) { return getConversation(this.db, conversationId); }
  /** Retire a session (idempotent); its key becomes reusable and pending ingress is retired by trigger. */
  archiveSession(sessionId: string): boolean {
    return this.write(() => this.db.prepare(`UPDATE sessions SET status = 'archived', updated_at = ?
      WHERE session_id = ? AND status <> 'archived'`).run(Date.now(), sessionId).changes > 0);
  }
  /**
   * Routable direct conversations paired with the attested principal of their latest medium-verified user
   * event. Unverified DMs are omitted; callers must never fabricate `senderVerified`.
   */
  listVerifiedDirectConversations(): Array<{ conversation: ReturnType<typeof mapConversation>; principal: Principal }> {
    const rows = this.db.prepare(`SELECT c.*, (
        SELECT json_extract(e.payload_json, '$.principal') FROM events e JOIN sessions s ON s.session_id = e.session_id
        WHERE s.conversation_id = c.conversation_id AND e.kind = 'user'
          AND json_extract(e.payload_json, '$.principal.senderVerified') = 1
        ORDER BY e.observed_at DESC, e.seq DESC LIMIT 1
      ) AS verified_principal_json
      FROM conversations c
      WHERE c.chat_type = 'direct' AND c.native_channel_id IS NOT NULL
      ORDER BY c.updated_at DESC, c.conversation_id`).all();
    const verified: Array<{ conversation: ReturnType<typeof mapConversation>; principal: Principal }> = [];
    for (const row of rows) {
      if (typeof row.verified_principal_json !== "string") continue;
      let principal: Principal;
      try { principal = JSON.parse(row.verified_principal_json) as Principal; }
      catch { continue; }
      if (principal?.senderVerified !== true) continue;
      verified.push({ conversation: mapConversation(row), principal });
    }
    return verified;
  }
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

  private migrateIngressOwnership(): void {
    this.db.exec(`CREATE INDEX IF NOT EXISTS idx_ingress_queued_session ON ingress_dispatches(session_id, seq) WHERE status = 'queued';
      CREATE TRIGGER IF NOT EXISTS retire_archived_ingress AFTER UPDATE OF status ON sessions
      WHEN NEW.status = 'archived' AND OLD.status <> 'archived' BEGIN
        UPDATE ingress_dispatches SET status = 'interrupted', updated_at = CAST(unixepoch('subsec') * 1000 AS INTEGER)
          WHERE session_id = NEW.session_id AND status = 'queued';
      END;`);
    const now = Date.now();
    // A rolled-back writer can detach queued rows even after the trigger was installed.
    for (const row of this.db.prepare(`SELECT DISTINCT s.session_id, s.status, s.active_leaf_event_id
      FROM ingress_dispatches d JOIN sessions s USING (session_id) WHERE d.status = 'queued'`).all()) {
      this.retireDetachedIngress(String(row.session_id), row.status === "archived" ? null : textOrNull(row.active_leaf_event_id), now);
    }
  }

  private migrateOutboundOrder(): void {
    if (!this.db.prepare("SELECT 1 FROM pragma_table_info('outbound_intents') WHERE name = 'committed_at'").get()) {
      this.db.exec(`ALTER TABLE outbound_intents ADD COLUMN committed_at INTEGER;
        CREATE INDEX idx_outbound_intents_committed_at ON outbound_intents(committed_at);`);
    }
    // Older v1 writers omit the commit clock. updated_at can be a metadata write.
  }

  commitIngress(input: IngestMessageInput & {
    internalWake?: WakeContext["internalWake"];
    /** Non-human origin of a user-kind event (e.g. `sessions_send`): never a newer human message for supersession. */
    provenance?: string;
  },
    parentSessionId?: string | null, cfg?: OodaConfig): IngestCommitReceipt {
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
      const principal = rawPrincipal(input.principal);
      const { medium, accountId, messageId, isBot } = principal;
      if (typeof principal.workspaceId !== "string") principal.workspaceId = undefined;
      if (typeof principal.isGuest !== "boolean") principal.isGuest = undefined;
      if (typeof principal.senderVerified !== "boolean") principal.senderVerified = undefined;
      principal.trustTier = cfg && isAdminPrincipal(cfg, principal) ? "trusted_operator"
        : internalLanes.has(lane) ? "internal" : "external_untrusted";

      const display = input.displayText ?? input.prompt;
      const event = this.insertEvent(session.sessionId, {
        kind: "user", role: "user", senderId: principal.userId, senderName: principal.userName,
        trustTier: principal.trustTier,
        idempotencyKey: input.eventKey, occurredAt: input.occurredAt,
        visibility: { display, attachments: input.attachments, isBot },
        payload: { text: display, prompt: input.prompt, images: input.images?.map(omittedImage), messageId, isBot, principal, lane,
          internalWake: input.internalWake, ...(input.provenance !== undefined && { provenance: input.provenance }) },
      }, committed, principal);
      this.db.prepare("UPDATE ingress_dedupe SET event_id = ? WHERE event_key = ?").run(event.eventId, input.eventKey);
      this.db.prepare(`INSERT INTO ingress_dispatches
        (event_id, session_id, session_key, conversation_id, seq, medium, account_id, status, recovery_meta_json, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?)`)
        .run(event.eventId, session.sessionId, session.sessionKey, session.conversationId, event.seq, medium, accountId ?? null,
          input.recoveryMeta === undefined ? null : JSON.stringify(input.recoveryMeta), now, now);
      return { accepted: true, sessionId: session.sessionId, conversationId: session.conversationId, eventId: event.eventId, seq: event.seq };
    });
  }

  claimIngressDispatch(eventId: string, runId: string): boolean {
    return this.db.prepare(`UPDATE ingress_dispatches SET status = 'dispatched', run_id = ?, updated_at = ?
      WHERE event_id = ? AND status = 'queued'`).run(runId, Date.now(), eventId).changes > 0;
  }

  /**
   * Claim a queued ingress and (when given) admit its durable `turn_recovery` row in ONE IMMEDIATE transaction:
   * either both commit or neither does, so a crash can never leave a claimed (later `interrupted`) ingress with no
   * recovery row. Nothing is admitted when the ingress was already claimed.
   */
  claimIngressDispatchWithRecovery(eventId: string, runId: string, recovery?: resilience.UpsertTurnRecoveryInput):
    { claimed: boolean; recovery: resilience.TurnRecoveryRecord | null } {
    return this.write(() => {
      if (!this.claimIngressDispatch(eventId, runId)) return { claimed: false, recovery: null };
      return { claimed: true, recovery: recovery ? resilience.upsertTurnRecovery(this.db, recovery) : null };
    });
  }

  /**
   * Durable turn retry (v0.0.22): return an interrupted ingress to `queued` so exactly one recovery replay can
   * claim it. Never touches a settled ingress, so a turn that did answer is never answered twice.
   */
  requeueIngressForRecovery(eventId: string): boolean {
    return this.db.prepare(`UPDATE ingress_dispatches SET status = 'queued', updated_at = ?
      WHERE event_id = ? AND status IN ('interrupted', 'dispatched')`).run(Date.now(), eventId).changes > 0;
  }

  settleDeniedIngress(eventId: string): boolean {
    return this.db.prepare("UPDATE ingress_dispatches SET status = 'settled', updated_at = ? WHERE event_id = ? AND status = 'queued'")
      .run(Date.now(), eventId).changes > 0;
  }

  /**
   * The answer a settled ingress already committed (v0.0.22 recovery): the claiming run's latest assistant event.
   * Null when the ingress is not settled, has no claiming run, or that run committed no assistant text.
   */
  getCommittedIngressAnswer(eventId: string): { sessionId: string; runId: string; text: string; noReply: boolean;
    runner: string | null; model: string | null } | null {
    const dispatch = this.db.prepare("SELECT session_id, run_id, status FROM ingress_dispatches WHERE event_id = ?").get(eventId);
    if (dispatch?.status !== "settled" || typeof dispatch.run_id !== "string") return null;
    const row = this.db.prepare(`SELECT payload_json, visibility_json FROM events WHERE session_id = ? AND run_id = ? AND kind = 'assistant'
      ORDER BY seq DESC LIMIT 1`).get(dispatch.session_id, dispatch.run_id);
    if (!row) return null;
    const payload = JSON.parse(String(row.payload_json)) as { text?: unknown; runner?: unknown; model?: unknown; aborted?: unknown };
    const visibility = JSON.parse(String(row.visibility_json ?? "{}")) as { isHidden?: unknown };
    if (typeof payload.text !== "string" || !payload.text.trim() || payload.aborted === true) return null;
    return { sessionId: String(dispatch.session_id), runId: dispatch.run_id, text: payload.text, noReply: visibility.isHidden === true,
      runner: typeof payload.runner === "string" ? payload.runner : null, model: typeof payload.model === "string" ? payload.model : null };
  }

  settleIngressDispatch(eventId: string, status: "settled" | "interrupted"): void {
    this.db.prepare("UPDATE ingress_dispatches SET status = ?, updated_at = ? WHERE event_id = ? AND status = 'dispatched'")
      .run(status, Date.now(), eventId);
  }

  listPendingIngress(mediumId: string, opts?: { accountId?: string }): PendingIngressDispatch[] {
    return this.db.prepare(`SELECT d.*, e.payload_json, e.visibility_json, e.occurred_at, e.sender_id, e.sender_name, e.trust_tier,
        c.chat_type, c.native_channel_id, c.thread_id
      FROM ingress_dispatches d JOIN events e USING (event_id) JOIN conversations c ON c.conversation_id = d.conversation_id
      WHERE d.medium = ? AND d.status = 'queued' AND (? IS NULL OR d.account_id = ?)
      ORDER BY d.session_id, d.seq`)
      .all(mediumId, opts?.accountId ?? null, opts?.accountId ?? null).map((row) => {
        const payload = JSON.parse(String(row.payload_json)) as Record<string, unknown>;
        const visibility = JSON.parse(String(row.visibility_json)) as CanonicalEvent["visibility"];
        const principal = (payload.principal as Principal | undefined) ?? {
          medium: mediumId, accountId: textOrNull(row.account_id) ?? undefined, chatType: row.chat_type as Principal["chatType"],
          channelId: textOrNull(row.native_channel_id) ?? undefined, threadId: textOrNull(row.thread_id) ?? undefined,
          userId: textOrNull(row.sender_id) ?? undefined, userName: textOrNull(row.sender_name) ?? undefined,
          trustTier: row.trust_tier as Principal["trustTier"],
        };
        return {
          eventId: String(row.event_id), sessionId: String(row.session_id), sessionKey: String(row.session_key),
          conversationId: String(row.conversation_id), seq: Number(row.seq),
          prompt: String(payload.prompt ?? payload.text ?? ""), principal, occurredAt: Number(row.occurred_at),
          attachments: visibility.attachments?.filter((attachment): attachment is InboundAttachment => typeof attachment.localPath === "string"),
          recoveryMeta: row.recovery_meta_json === null ? undefined : JSON.parse(String(row.recovery_meta_json)) as Record<string, unknown>,
        };
      });
  }

  sweepInterruptedOnBoot(): void {
    this.write(() => {
      const now = Date.now();
      this.db.prepare("UPDATE ingress_dispatches SET status = 'interrupted', updated_at = ? WHERE status = 'dispatched'").run(now);
      this.interruptCronRunsOnBoot(now);
      ledger.interruptChildRuns(this.db, now);
      this.db.prepare("UPDATE outbound_intents SET status = 'unknown', updated_at = ? WHERE status = 'in_flight'").run(now);
    });
  }

  appendEvent(sessionId: string, input: CanonicalEventInput): CanonicalEvent {
    return this.write((committed) => this.insertEvent(sessionId, input, committed));
  }

  private insertEvent(
    sessionId: string, input: CanonicalEventInput, committed: TranscriptCommitEvent[], principal?: Principal,
  ): CanonicalEvent {
    const session = this.requireSession(sessionId);
    if (input.idempotencyKey != null) {
      const existing = this.db.prepare("SELECT * FROM events WHERE session_id = ? AND idempotency_key = ?")
        .get(sessionId, input.idempotencyKey);
      if (existing) return mapEvent(existing);
    }
    return this.insertNewEvent(session, input, committed, principal);
  }

  private requireSession(sessionId: string): SessionRecord {
    const session = this.getSessionById(sessionId);
    if (!session) throw new Error(`Unknown session ${sessionId}`);
    return session;
  }

  private insertNewEvent(
    session: SessionRecord, input: CanonicalEventInput, committed: TranscriptCommitEvent[], principal?: Principal,
  ): CanonicalEvent {
    const { sessionId } = session;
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
    if (rewritten) this.retireDetachedIngress(sessionId, eventId, now);
  }

  private retireDetachedIngress(sessionId: string, leaf: string | null, now: number): void {
    const first = this.db.prepare("SELECT MIN(seq) AS seq FROM ingress_dispatches WHERE session_id = ? AND status = 'queued'").get(sessionId);
    if (first?.seq == null) return;
    this.db.prepare(`${ACTIVE_BRANCH_CTE}
      UPDATE ingress_dispatches SET status = 'interrupted', updated_at = ?
      WHERE session_id = ? AND status = 'queued' AND event_id NOT IN (SELECT event_id FROM branch)`)
      .run(sessionId, leaf, first.seq, now, sessionId);
  }

  getBackendHandle(sessionId: string, backend: string): BackendHandle | null {
    const row = this.db.prepare(`SELECT h.* FROM backend_handles h JOIN sessions s USING (session_id)
      WHERE h.session_id = ? AND h.backend = ? AND h.rewrite_generation = s.rewrite_generation`).get(sessionId, backend);
    return row ? {
      nativeHandleId: textOrNull(row.native_handle_id), coveredThroughSeq: Number(row.covered_through_seq),
      rewriteGeneration: String(row.rewrite_generation),
    } : null;
  }

  clearBackendHandle(sessionId: string, backend: string): void {
    this.updateBackendHandle(sessionId, backend, null);
  }

  loadPiSession(sessionId: string, mode: "audit" | "resume" | "ids" | "fork-base" = "audit") {
    const meta = this.db.prepare("SELECT header_json, active_leaf_id FROM pi_session_meta WHERE session_id = ?").get(sessionId);
    if (!meta) return null;
    const header = JSON.parse(String(meta.header_json)) as unknown;
    const forkBaseLeafId = header && typeof header === "object" && "forkBaseLeafId" in header && typeof header.forkBaseLeafId === "string"
      ? header.forkBaseLeafId : null;
    const activeLeafId = textOrNull(meta.active_leaf_id);
    const leaf = mode === "fork-base" ? forkBaseLeafId : activeLeafId;
    // Walk only indexed parent lookups. Detached rows contribute IDs, not payloads.
    const chain = leaf !== null && (mode === "resume" || mode === "fork-base") ? piAncestry("VALUES (?)") : "";
    const payload = mode === "audit" ? "e.entry_json" : chain ? "CASE WHEN e.entry_id IN branch THEN e.entry_json END" : "NULL";
    const rows = this.db.prepare(`${chain} SELECT e.entry_id, ${payload} AS entry
      FROM pi_entries e WHERE e.session_id = ? ORDER BY e.entry_seq`).all(...(chain ? [leaf, sessionId, sessionId] : [sessionId]));
    return {
      header, activeLeafId, forkBaseLeafId,
      entries: rows.map(({ entry, entry_id }) => entry === null
        ? { type: "custom", id: String(entry_id), parentId: null, timestamp: "", customType: "ooda-audit-id" }
        : JSON.parse(String(entry)) as unknown),
    };
  }

  forkPiSession(parentSessionId: string, forkLeafId: string, child: SessionInput) {
    return this.write((_, onCommit) => this.copyPiFork(parentSessionId, child, { leafId: forkLeafId }, onCommit));
  }

  private copyPiFork(parentSessionId: string, child: SessionInput, { leafId, prompt }: PiFork, onCommit?: (fn: () => void) => void) {
    const ancestry = piAncestry("VALUES (?)");
    const parent = this.db.prepare(`${ancestry}
      SELECT header_json FROM pi_session_meta WHERE session_id = ? AND EXISTS (SELECT 1 FROM branch WHERE id IS NULL)`)
      .get(leafId, parentSessionId, parentSessionId);
    if (!parent) return null;

    const session = this.getOrCreateSession(child, parentSessionId);
    const childSessionId = session.sessionId;
    this.db.prepare(`INSERT INTO pi_session_meta (session_id, header_json, active_leaf_id, updated_at)
      VALUES (?, json_set(?, '$.id', ?, '$.forked', json('true'), '$.forkBaseLeafId', ?, '$.oodaForkPrompt', json(?)), NULL, ?)`)
      .run(childSessionId, parent.header_json, childSessionId, leafId, JSON.stringify(prompt ?? null), Date.now());
    onCommit?.(() => this.knownPiMeta.add(childSessionId));
    // Retain audit bytes and compaction anchors, stripping the parent wake payloads.
    this.db.prepare(`${ancestry}
      INSERT INTO pi_entries (session_id, entry_seq, entry_id, entry_json)
      SELECT ?, e.entry_seq, e.entry_id, CASE
        WHEN json_extract(e.entry_json, '$.oodaInternalWake') = 1 OR
          (json_extract(e.entry_json, '$.type') = 'custom_message' AND json_extract(e.entry_json, '$.customType') = 'ooda-context')
        THEN json_object('type', 'custom', 'id', e.entry_id, 'parentId', json_extract(e.entry_json, '$.parentId'),
          'timestamp', json_extract(e.entry_json, '$.timestamp'),
          'customType', COALESCE(json_extract(e.entry_json, '$.customType'), 'ooda-internal-wake'))
        ELSE e.entry_json END
      FROM branch b JOIN pi_entries e ON e.session_id = ? AND e.entry_id = b.id`).run(leafId, parentSessionId, childSessionId, parentSessionId);
    this.db.prepare("UPDATE pi_session_meta SET active_leaf_id = ? WHERE session_id = ?").run(leafId, childSessionId);
    this.updateBackendHandle(childSessionId, "pi", childSessionId, 0);
    return session;
  }

  getPiForkPrompt(sessionId: string): PiForkPrompt | undefined {
    const row = this.db.prepare("SELECT json_extract(header_json, '$.oodaForkPrompt') AS prompt FROM pi_session_meta WHERE session_id = ?")
      .get(sessionId);
    return typeof row?.prompt === "string" ? JSON.parse(row.prompt) as PiForkPrompt : undefined;
  }

  createChildRun(input: SessionInput, run: Omit<ChildRunRecord, "childSessionId"> & { telemetry: ChildRunTelemetry },
    allowFresh: boolean, fork?: PiFork, objective?: objectives.ChildRunObjectiveInput,
  ) {
    return this.write((_, onCommit) => {
      const forked = fork ? this.copyPiFork(run.parentSessionId, input, fork, onCommit) : null;
      if (!forked && !allowFresh) throw new Error("An explicit task is required when no Pi conversation can be forked");
      const session = forked ?? this.getOrCreateSession(input, run.parentSessionId);
      const telemetry = { ...run.telemetry, ...(forked && { forked: true }) };
      const inserted = { ...run, telemetry, childSessionId: session.sessionId };
      this.upsertChildRun(inserted);
      // The attempt and its goal commit together: a conflict rolls back the spawn.
      const bound = objective
        ? objectives.bindChildRunObjective(this.db, inserted, session.conversationId, objective, run.startedAt)
        : null;
      const child = { ...inserted, ...(bound && { objectiveId: bound.objectiveId }) };
      return { session, child, forked: !!forked, objective: bound };
    });
  }

  /**
   * Commit a child's terminal row and, in the same transaction, the pessimistic objective transition.
   * Omit `objective` to leave goal state untouched (e.g. when objectives are disabled).
   */
  finishChildRun(run: ChildRunRecord, objective?: objectives.ObjectiveTerminalOptions & {
    declaredOutcome?: ObjectiveOutcomeDeclaration | null;
  }): { child: ChildRunRecord; objective: ObjectiveRecord | null } {
    return this.write(() => {
      const child = this.upsertChildRun(run);
      const updated = objective && child.status !== "running"
        ? objectives.recordChildOutcomeOnTerminal(this.db, child.runId, child.status, objective.declaredOutcome, objective)
        : null;
      return { child, objective: updated };
    });
  }

  /**
   * Pi's own native tool evidence (`pi:*`) on the active branch from `fromSeq`. Receipts other runners recorded
   * (`turn:*`, including a failed attempt's partial calls) reach Pi through the bounded foreign-excerpt channel
   * instead (never their raw arguments); the engine hands Pi the full uncovered suffix so none are skipped.
   */
  readUncoveredPiTools(sessionId: string, branchLeafEventId: string | null, fromSeq: number, limit = 0): CanonicalEvent[] {
    return this.db.prepare(`${ACTIVE_BRANCH} WHERE b.seq >= ?
      AND e.kind IN ('tool_call', 'tool_result') AND e.idempotency_key GLOB 'pi:*' ORDER BY b.seq DESC LIMIT ?`)
      .all(sessionId, branchLeafEventId, fromSeq, fromSeq, sqlLimit(limit)).reverse().map(mapEvent);
  }

  readForkRecoveryMessages(sessionId: string, branchLeafEventId: string | null, limit: number, ingressEventId?: string) {
    const ingressSeq = ingressEventId === undefined ? null
      : Number(this.db.prepare("SELECT seq FROM events WHERE session_id = ? AND event_id = ?").get(sessionId, ingressEventId)?.seq ?? 0);
    const beforeIngress = "(? IS NULL OR b.seq < ?)";
    const branchArgs = [sessionId, branchLeafEventId, 0, ingressSeq, ingressSeq];
    const suffix = this.db.prepare(`${ACTIVE_BRANCH} WHERE (
      (e.kind IN ('user', 'assistant')${VISIBLE}) OR
      (e.kind = 'user' AND e.idempotency_key GLOB 'pi:*' AND json_extract(e.payload_json, '$.message.role') = 'user'))
      AND (e.kind != 'user' OR ${beforeIngress}) ORDER BY b.seq DESC LIMIT ?`)
      .all(...branchArgs, sqlLimit(limit)).reverse().map(mapEvent);
    if (limit <= 0 || suffix.length < limit) return { events: suffix };

    // The inherited native ancestry does not include the child's original handoff.
    const handoff = this.db.prepare(`${ACTIVE_BRANCH} WHERE e.kind = 'user'${VISIBLE}
      AND ${beforeIngress} ORDER BY b.seq LIMIT 1`).get(...branchArgs);
    // The current ingress and any later queued ingress were never candidates
    // for replay, so they are not part of the intentionally omitted prefix.
    const messagesFromSeq = Math.min(suffix[0].seq, ingressSeq ?? Infinity);
    return { messagesFromSeq, events: handoff && Number(handoff.seq) < suffix[0].seq
      ? [mapEvent(handoff), ...suffix] : suffix };
  }

  private assertTurnBranch(sessionId: string, rewriteGeneration?: string): void {
    if (rewriteGeneration !== undefined && this.getSessionById(sessionId)?.rewriteGeneration !== rewriteGeneration) {
      throw new Error("Session branch changed during the turn");
    }
  }

  private appendPiEntries(
    sessionId: string,
    { header, entries }: Pick<PiSessionDelta, "header" | "entries">,
    onCommit: (fn: () => void) => void,
  ): void {
    if (!entries.length) return;
    if (!this.knownPiMeta.has(sessionId)) {
      const hasMeta = this.db.prepare("SELECT 1 FROM pi_session_meta WHERE session_id = ?").get(sessionId);
      if (!hasMeta) {
        this.db.prepare(`INSERT INTO pi_session_meta (session_id, header_json, active_leaf_id, updated_at)
          VALUES (?, ?, NULL, ?) ON CONFLICT(session_id) DO NOTHING`).run(sessionId, JSON.stringify(header), Date.now());
      }
      onCommit(() => this.knownPiMeta.add(sessionId));
    }
    let nextSeq = Number(this.db.prepare("SELECT MAX(entry_seq) AS seq FROM pi_entries WHERE session_id = ?").get(sessionId)?.seq ?? 0) + 1;
    const insert = this.db.prepare(`INSERT INTO pi_entries (session_id, entry_seq, entry_id, entry_json) VALUES (?, ?, ?, ?)
      ON CONFLICT(session_id, entry_id) DO NOTHING`);
    for (const entry of entries) {
      if (insert.run(sessionId, nextSeq, entry.id, JSON.stringify(entry)).changes) nextSeq++;
    }
  }

  journalPiStep(req: TurnCommitRequest, generation: string,
    pi: Pick<PiSessionDelta, "header" | "entries" | "events">, replacedResultIds: readonly string[] = [],
  ): void {
    this.write((committed, onCommit) => {
      this.assertTurnBranch(req.sessionId, generation);
      this.appendPiEntries(req.sessionId, pi, onCommit);
      if (replacedResultIds.length) {
        const remove = this.db.prepare("DELETE FROM pi_entries WHERE session_id = ? AND entry_id = ?");
        for (const id of replacedResultIds) remove.run(req.sessionId, id);
      }
      const events = pi.events;
      if (!events?.length) return;
      const findExisting = this.db.prepare("SELECT event_id FROM events WHERE session_id = ? AND idempotency_key = ?");
      for (const event of events) {
        if (!event.idempotencyKey) throw new Error("Pi journal event requires a stable key");
        if (findExisting.get(req.sessionId, event.idempotencyKey)) continue;
        this.insertNewEvent(this.requireSession(req.sessionId), event, committed);
      }
    });
  }

  finishTurn(req: TurnCommitRequest, result: RunnerTurnResult, pi?: PiSessionDelta): void {
    if (req.sessionId !== result.sessionId || req.runId !== result.runId) throw new Error("Runner result does not match turn");
    this.write((committed, onCommit) => {
      const { commitContext } = req;
      // The first commit of a run settles the ingress it claimed, so a settled claim means this is a
      // delayed replay. By now a newer turn may own the native leaf and backend handle; re-applying would
      // rewind the leaf to this run's and clear or overwrite the newer handle. Everything was committed.
      if (commitContext && this.db.prepare(`SELECT 1 FROM ingress_dispatches
          WHERE event_id = ? AND run_id = ? AND status IN ('settled', 'interrupted')`).get(commitContext.ingressEventId, req.runId)) return;
      this.assertTurnBranch(req.sessionId, commitContext?.rewriteGeneration ?? pi?.rewriteGeneration);
      const aborted = result.aborted || req.signal?.aborted;
      if (pi) {
        this.appendPiEntries(req.sessionId, pi, onCommit);
        if (req.contextStrategy === "append" && !aborted && result.nativeHandleId) {
          this.db.prepare("UPDATE pi_session_meta SET active_leaf_id = ?, updated_at = ? WHERE session_id = ?")
            .run(pi.activeLeafId, Date.now(), req.sessionId);
        }
      }

      const events = pi?.events ?? this.turnEvents(result);
      const represented = new Set(commitContext?.representedEventIds);
      if (commitContext) represented.add(commitContext.ingressEventId);
      if (events.length) {
        const findExisting = this.db.prepare("SELECT event_id FROM events WHERE session_id = ? AND idempotency_key = ?");
        for (const [index, event] of events.entries()) {
          const idempotencyKey = event.idempotencyKey ?? `turn:${result.runId}:${index}`;
          const existing = findExisting.get(req.sessionId, idempotencyKey);
          if (existing) {
            represented.add(String(existing.event_id));
            continue;
          }
          represented.add(this.insertNewEvent(this.requireSession(req.sessionId), {
            ...event, runId: result.runId, idempotencyKey,
          }, committed).eventId);
        }
      }
      if (req.contextStrategy === "situated" || result.nativeHandleId === null) {
        this.clearBackendHandle(req.sessionId, result.runner);
      } else if (result.nativeHandleId && (!pi || !aborted)) {
        const stored = req.nativeHandleId ? this.getBackendHandle(req.sessionId, result.runner) : null;
        const baseSeq = stored && stored.nativeHandleId === req.nativeHandleId &&
          stored.coveredThroughSeq === req.coveredThroughSeq ? stored.coveredThroughSeq : 0;
        const session = this.getSessionById(req.sessionId)!;
        // A bounded fork projection intentionally replaces older history. Still fence
        // uncovered events inside or newer than the selected recovery windows.
        const gap = this.db.prepare(`${ACTIVE_BRANCH} WHERE (
          (b.seq >= ? AND e.kind IN ('user', 'assistant') AND json_type(e.payload_json, '$.text') = 'text'${VISIBLE})
          OR (? AND b.seq >= ? AND e.kind IN ('tool_call', 'tool_result') AND e.idempotency_key GLOB 'pi:*'))
          AND e.event_id NOT IN (SELECT value FROM json_each(?)) LIMIT 1`)
          .get(req.sessionId, session.activeLeafEventId, baseSeq + 1, pi?.forkRecoveryFloor?.messages ?? baseSeq + 1,
            Number(!!pi), pi?.forkRecoveryFloor?.tools ?? baseSeq + 1, JSON.stringify([...represented]));
        this.updateBackendHandle(req.sessionId, result.runner, gap ? null : result.nativeHandleId);
      }
      if (commitContext) this.settleIngressDispatch(commitContext.ingressEventId, aborted ? "interrupted" : "settled");
    });
  }

  private updateBackendHandle(sessionId: string, backend: string, nativeHandleId: string | null | undefined, coveredThroughSeq?: number): void {
    if (nativeHandleId === null) {
      this.db.prepare("DELETE FROM backend_handles WHERE session_id = ? AND backend = ?").run(sessionId, backend);
    } else if (nativeHandleId) {
      this.db.prepare(`INSERT INTO backend_handles
          (session_id, backend, native_handle_id, covered_through_seq, rewrite_generation, updated_at)
          SELECT s.session_id, ?, ?, COALESCE(?, e.seq, 0), s.rewrite_generation, ? FROM sessions s
          LEFT JOIN events e ON e.event_id = s.active_leaf_event_id WHERE s.session_id = ?
          ON CONFLICT(session_id, backend) DO UPDATE SET native_handle_id = excluded.native_handle_id,
            covered_through_seq = excluded.covered_through_seq, rewrite_generation = excluded.rewrite_generation,
            updated_at = excluded.updated_at`)
        .run(backend, nativeHandleId, coveredThroughSeq ?? null, Date.now(), sessionId);
    }
  }

  private turnEvents(result: RunnerTurnResult): CanonicalEventInput[] {
    const events: CanonicalEventInput[] = [];
    for (const call of result.toolCalls ?? []) events.push(...projectToolCall(result.runner, call));
    if (result.text.trim()) {
      const noReply = result.noReply || isSilentReply(result.text);
      events.push({
        kind: "assistant", role: "assistant", visibility: { display: result.text, isHidden: noReply },
        payload: { text: result.text, runner: result.runner, model: result.model, aborted: result.aborted },
      });
    }
    return events;
  }

  recordOutboundIntent(intent: OutboundIntent): void {
    const at = Date.now();
    // A logical commit clock also orders two pre-existing intents committed in the same millisecond.
    // After commitment, patch metadata without allowing it to replace effect identity.
    const updated = this.db.prepare(`INSERT INTO outbound_intents
      (operation_id, session_id, run_id, medium, target_json, status, platform_receipt_json, created_at, updated_at, committed_at)
      VALUES (?, ?, ?, ?, ?, $status, $receipt, $at, $at, CASE WHEN $status = 'committed'
        THEN MAX($at, COALESCE((SELECT MAX(committed_at) FROM outbound_intents) + 1, $at)) END)
      ON CONFLICT(operation_id) DO UPDATE SET
        status = CASE WHEN outbound_intents.status = 'committed' THEN outbound_intents.status ELSE excluded.status END,
        updated_at = excluded.updated_at,
        committed_at = CASE WHEN outbound_intents.status = 'committed' THEN outbound_intents.committed_at ELSE excluded.committed_at END,
        run_id = COALESCE(outbound_intents.run_id, CASE WHEN excluded.status = 'committed' THEN excluded.run_id END),
        platform_receipt_json = CASE
          WHEN outbound_intents.status <> 'committed' AND excluded.status = 'committed'
            THEN COALESCE(excluded.platform_receipt_json, json_remove(outbound_intents.platform_receipt_json, '$.action', '$.externalId', '$.messageId'))
          WHEN outbound_intents.status <> 'committed' THEN COALESCE(excluded.platform_receipt_json, outbound_intents.platform_receipt_json)
          WHEN excluded.status <> 'committed' OR excluded.platform_receipt_json IS NULL THEN outbound_intents.platform_receipt_json
          WHEN outbound_intents.platform_receipt_json IS NULL THEN excluded.platform_receipt_json
          WHEN json_extract(outbound_intents.platform_receipt_json, '$.action') IS NULL
            AND ${receiptIdentitySql("outbound_intents.platform_receipt_json")} IS NULL
            THEN json_patch(outbound_intents.platform_receipt_json, excluded.platform_receipt_json)
          WHEN json_extract(outbound_intents.platform_receipt_json, '$.action') IS NULL
            THEN json_patch(outbound_intents.platform_receipt_json,
                            json_remove(excluded.platform_receipt_json, '$.externalId', '$.messageId'))
          WHEN ${receiptIdentitySql("outbound_intents.platform_receipt_json")} IS NULL
            THEN json_patch(outbound_intents.platform_receipt_json,
                            json_remove(excluded.platform_receipt_json, '$.action'))
          ELSE json_patch(outbound_intents.platform_receipt_json,
                          json_remove(excluded.platform_receipt_json, '$.action', '$.externalId', '$.messageId')) END
      WHERE outbound_intents.session_id = excluded.session_id AND outbound_intents.medium = excluded.medium
        AND json_extract(outbound_intents.target_json, '$.channelId') IS json_extract(excluded.target_json, '$.channelId')
        AND json_extract(outbound_intents.target_json, '$.threadId') IS json_extract(excluded.target_json, '$.threadId')
        AND json_extract(outbound_intents.target_json, '$.accountId') IS json_extract(excluded.target_json, '$.accountId')
        AND (outbound_intents.run_id IS NULL OR excluded.run_id IS NULL OR outbound_intents.run_id = excluded.run_id)`)
      .run({ status: intent.status, at, receipt: intent.platformReceipt == null ? null : JSON.stringify(intent.platformReceipt) },
        intent.operationId, intent.sessionId, intent.runId ?? null, intent.medium, JSON.stringify(intent.target));
    if (!updated.changes) throw new Error(`Outbound operation ID has a conflicting session, medium, target, or run ID: ${intent.operationId}`);
  }

  /**
   * Atomically reserve an outbound operation as `in_flight` only if no live record exists. Never overwrites a
   * committed, unknown, or in-flight intent; a definitively `failed` intent may be re-reserved.
   */
  reserveOutboundIntentIfAbsent(intent: Omit<OutboundIntent, "status" | "platformReceipt">,
    opts: { idempotentSend?: boolean } = {}): "reserved" | "already_committed" | "unknown" | "in_flight" {
    return this.write(() => {
      const existing = this.db.prepare("SELECT status FROM outbound_intents WHERE operation_id = ?").get(intent.operationId);
      if (existing?.status === "committed") return "already_committed";
      if (existing?.status === "in_flight") return "in_flight";
      if (existing && existing.status !== "failed") return "unknown";
      // Whether this send can be deduplicated by the platform is kept with the intent (receipt metadata, no schema
      // change), so a later retry decides from the *original* send, never only from whichever adapter is loaded now.
      this.recordOutboundIntent({ ...intent, status: "in_flight",
        ...(opts.idempotentSend !== undefined && { platformReceipt: { idempotentSend: opts.idempotentSend } }) });
      return "reserved";
    });
  }

  getOutboundIntent(operationId: string): {
    operationId: string;
    sessionId: string;
    runId: string | null;
    medium: string;
    target: MediumDeliveryTarget;
    status: "in_flight" | "committed" | "unknown";
    createdAt: number;
    updatedAt: number;
    committedAt: number | null;
    /** The original send was recorded as deduplicable (`supportsIdempotentDelivery`); absent on older intents. */
    idempotentSend?: boolean;
  } | null {
    const row = this.db.prepare("SELECT *, CASE WHEN json_valid(platform_receipt_json)"
      + " THEN json_extract(platform_receipt_json, '$.idempotentSend') END AS idempotent_send"
      + " FROM outbound_intents WHERE operation_id = ?").get(operationId);
    if (!row) return null;
    return {
      operationId: String(row.operation_id),
      sessionId: String(row.session_id),
      runId: textOrNull(row.run_id),
      medium: String(row.medium),
      target: JSON.parse(String(row.target_json)) as MediumDeliveryTarget,
      status: String(row.status) as "in_flight" | "committed" | "unknown",
      createdAt: Number(row.created_at),
      updatedAt: Number(row.updated_at),
      committedAt: row.committed_at == null ? null : Number(row.committed_at),
      ...(row.idempotent_send != null && { idempotentSend: Number(row.idempotent_send) === 1 }),
    };
  }

  hasSurvivingOutboundDelivery(sessionId: string, runId: string, medium: string, target: MediumDeliveryTarget): boolean {
    // A matching delete wins unless both commit clocks prove that the post came later.
    return !!this.db.prepare(`SELECT 1 FROM outbound_intents AS post
      WHERE post.session_id = ? AND post.run_id = ? AND post.medium = ? AND post.status = 'committed'
        AND (json_extract(post.platform_receipt_json, '$.action') IS NULL
          OR json_extract(post.platform_receipt_json, '$.action') IN ('post', 'send', 'upload'))
        AND json_extract(post.target_json, '$.channelId') = ?
        AND json_extract(post.target_json, '$.threadId') IS ?
        AND json_extract(post.target_json, '$.accountId') IS ?
        AND NOT EXISTS (
          SELECT 1 FROM outbound_intents AS deleted
          WHERE deleted.medium = post.medium AND deleted.status = 'committed'
            AND (post.committed_at IS NULL OR deleted.committed_at IS NULL OR deleted.committed_at >= post.committed_at)
            AND json_extract(deleted.platform_receipt_json, '$.action') = 'delete'
            AND ${receiptIdentitySql("deleted.platform_receipt_json")} = ${receiptIdentitySql("post.platform_receipt_json")}
            AND json_extract(deleted.target_json, '$.channelId') = json_extract(post.target_json, '$.channelId')
            AND json_extract(deleted.target_json, '$.accountId') IS json_extract(post.target_json, '$.accountId')
            AND (json_extract(deleted.target_json, '$.threadId') IS NULL
              OR json_extract(deleted.target_json, '$.threadId') IS json_extract(post.target_json, '$.threadId'))
        ) LIMIT 1`)
      .get(sessionId, runId, medium, target.channelId, target.threadId ?? null, target.accountId ?? null);
  }

  // --- Cron Jobs ---
  upsertCronJob(job: CronJobRecord): CronJobInstance {
    const values = {
      id: job.id,
      name: job.name,
      enabled: job.enabled ? 1 : 0,
      schedule_kind: job.scheduleKind,
      schedule_expr: job.scheduleExpr,
      timezone: job.timezone,
      payload_kind: job.payloadKind,
      payload_text: job.payloadText,
      session_target: job.sessionTarget,
      delivery_mode: job.deliveryMode,
      delivery_medium: job.deliveryMedium,
      delivery_channel: job.deliveryChannel,
      delivery_thread_ts: job.deliveryThreadTs,
      runner: job.runner,
      model: job.model,
      created_by: job.createdBy,
      owner_plugin_id: job.ownerPluginId,
      created_at: job.createdAt,
      updated_at: job.updatedAt,
      last_run_at: job.lastRunAt,
      next_run_at: job.nextRunAt,
      last_status: job.lastStatus,
      last_error: job.lastError,
      trigger_script: job.triggerScript ?? null,
      trigger_on_error: job.triggerOnError ?? null,
      trigger_state_json: job.triggerState == null ? null : JSON.stringify(job.triggerState),
      timeout_sec: job.timeoutSec ?? null,
      thinking: job.thinking,
      objective_mode: job.objectiveMode ?? null,
      provider: job.provider ?? null,
      fallbacks_json: job.fallbacks === undefined ? null : JSON.stringify(job.fallbacks),
      instance_id: randomUUID(),
      policy_name: job.policyName ?? null,
      tool_cap_json: job.toolCap === undefined ? null : JSON.stringify(job.toolCap),
      guard_tools_json: job.guardTools === undefined ? null : JSON.stringify(job.guardTools),
      creator_principal_json: job.creatorPrincipal === undefined ? null : JSON.stringify({
        lane: job.creatorPrincipal.lane, principal: rawPrincipal(job.creatorPrincipal.principal), policyName: job.creatorPrincipal.policyName,
        constraints: job.creatorPrincipal.constraints?.map(({ lane, policyName, principal }) => ({ lane, policyName, principal: rawPrincipal(principal) })),
      }),
    };
    const columns = Object.keys(values);
    const row = this.db.prepare(
      `INSERT INTO cron_jobs (${columns.join(", ")}) VALUES (${columns.map((name) => `$${name}`).join(", ")})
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
          -- A spent one-shot (enabled, slot consumed) stays spent across unrelated edits from a stale snapshot.
          next_run_at = CASE WHEN cron_jobs.schedule_kind = 'at' AND cron_jobs.enabled = 1 AND cron_jobs.next_run_at IS NULL
              AND excluded.enabled = 1 AND excluded.schedule_kind = 'at' AND excluded.schedule_expr = cron_jobs.schedule_expr
              AND excluded.timezone = cron_jobs.timezone
            THEN NULL ELSE excluded.next_run_at END,
          last_status = excluded.last_status,
          last_error = excluded.last_error,
          trigger_script = excluded.trigger_script,
          trigger_on_error = excluded.trigger_on_error,
          trigger_state_json = excluded.trigger_state_json,
          timeout_sec = excluded.timeout_sec,
          thinking = excluded.thinking,
          objective_mode = excluded.objective_mode,
          provider = excluded.provider,
          fallbacks_json = excluded.fallbacks_json,
          policy_name = excluded.policy_name,
          tool_cap_json = excluded.tool_cap_json,
          guard_tools_json = excluded.guard_tools_json,
          creator_principal_json = COALESCE(cron_jobs.creator_principal_json, excluded.creator_principal_json)
        RETURNING *`,
    ).get(values)!;
    return readCronJob(row, "live");
  }

  getCronJob(id: string): CronJobInstance | null {
    const row = this.db.prepare("SELECT * FROM cron_jobs WHERE id = ?").get(id);
    return row ? readCronJob(row, "live") : null;
  }

  updateCronTriggerState(job: CronJobInstance, stateJson: string): boolean {
    // A trigger finishing after an edit must not restore old script state.
    const result = this.db.prepare(`UPDATE cron_jobs SET trigger_state_json = ?
      WHERE id = ? AND instance_id = ? AND trigger_script IS ? AND trigger_state_json IS ?`)
      .run(stateJson, job.id, job.instanceId, job.triggerScript ?? null,
        job.triggerState == null ? null : JSON.stringify(job.triggerState));
    return result.changes !== 0;
  }

  listCronJobs(includeDisabled = true): CronJobInstance[] {
    const rows = includeDisabled
      ? (this.db.prepare("SELECT * FROM cron_jobs ORDER BY created_at DESC").all())
      : (this.db
          .prepare("SELECT * FROM cron_jobs WHERE enabled = 1 ORDER BY next_run_at ASC")
          .all());
    return rows.map((row) => readCronJob(row, "live"));
  }

  deleteCronJob(id: string): boolean {
    const res = this.db.prepare("DELETE FROM cron_jobs WHERE id = ?").run(id);
    return Number(res.changes) > 0;
  }

  /**
   * CAS-claim a due slot. A one-shot `at` job keeps `enabled = 1` (operator intent) and consumes its slot by
   * setting `next_run_at = NULL`, so a failed one-shot still captures a failure objective. `claimContext` is
   * persisted on the run as claim provenance for atomic settlement.
   */
  claimCronSlot(job: CronJobInstance, run: CronRunRecord, nextRunAt: number | null, claimContext?: unknown): boolean {
    return this.write(() => {
      const claimed = this.db.prepare(`UPDATE cron_jobs SET next_run_at = ?, updated_at = ?
        WHERE id = ? AND instance_id = ? AND enabled = 1 AND next_run_at = ? AND next_run_at <= ?
          AND schedule_kind = ? AND schedule_expr = ? AND timezone = ?`)
        .run(job.scheduleKind === "at" ? null : nextRunAt, run.startedAt, job.id, job.instanceId, job.nextRunAt, run.startedAt,
          job.scheduleKind, job.scheduleExpr, job.timezone);
      if (!claimed.changes) return false;
      this.recordCronRun(run, job.instanceId);
      if (claimContext !== undefined) {
        this.db.prepare("UPDATE cron_runs SET claim_context_json = ? WHERE id = ?").run(JSON.stringify(claimContext), run.id);
      }
      return true;
    });
  }

  getCronRunClaimContext(runId: string): unknown {
    const row = this.db.prepare("SELECT claim_context_json FROM cron_runs WHERE id = ?").get(runId);
    return typeof row?.claim_context_json === "string" ? JSON.parse(row.claim_context_json) : null;
  }

  finishCronRun(run: CronRunRecord, job: CronJobInstance, skip?: { from: number; to: number | null }): void {
    this.write(() => {
      this.recordCronRun(run, job.instanceId);
      this.db.prepare("UPDATE cron_jobs SET last_run_at = ?, last_status = ?, last_error = ? WHERE id = ? AND instance_id = ?")
        .run(run.startedAt, run.status, run.error, job.id, job.instanceId);
      // One-shots never reschedule here: a spent `at` slot stays NULL.
      if (skip && job.scheduleKind !== "at") this.db.prepare(`UPDATE cron_jobs SET next_run_at = ?
        WHERE id = ? AND instance_id = ? AND enabled = 1 AND next_run_at = ? AND schedule_kind <> 'at'
          AND schedule_kind = ? AND schedule_expr = ? AND timezone = ?`)
        .run(skip.to, job.id, job.instanceId, skip.from, job.scheduleKind, job.scheduleExpr, job.timezone);
    });
  }

  /**
   * Settle a terminal cron run and its failure/recovery objective in one transaction. The objective follows the
   * live job row (same incarnation, operator `enabled`, objective mode) at settle time, plus the claim provenance
   * captured in `cron_runs.claim_context_json`; a fired one-shot (`enabled = 1`, `next_run_at = NULL`) still captures
   * its failure.
   */
  settleCronRun(run: CronRunRecord, job: CronJobInstance, opts: {
    skip?: { from: number; to: number | null };
    objective?: { kind: "success" } | { kind: "failure"; input: objectives.CronFailureObjectiveInput; defaultMode: CronObjectiveMode };
  } = {}): { closed: ObjectiveRecord | null; upserted: { objective: ObjectiveRecord; created: boolean } | null; claimContext: unknown } {
    return this.write(() => {
      this.recordCronRun(run, job.instanceId);
      this.db.prepare("UPDATE cron_jobs SET last_run_at = ?, last_status = ?, last_error = ? WHERE id = ? AND instance_id = ?")
        .run(run.startedAt, run.status, run.error, job.id, job.instanceId);
      const { skip } = opts;
      if (skip && job.scheduleKind !== "at") this.db.prepare(`UPDATE cron_jobs SET next_run_at = ?
        WHERE id = ? AND instance_id = ? AND enabled = 1 AND next_run_at = ? AND schedule_kind <> 'at'
          AND schedule_kind = ? AND schedule_expr = ? AND timezone = ?`)
        .run(skip.to, job.id, job.instanceId, skip.from, job.scheduleKind, job.scheduleExpr, job.timezone);
      const contextRow = this.db.prepare("SELECT claim_context_json FROM cron_runs WHERE id = ?").get(run.id);
      let claimContext: unknown = null;
      if (typeof contextRow?.claim_context_json === "string") {
        try { claimContext = JSON.parse(contextRow.claim_context_json); } catch { claimContext = null; }
      }
      const result = { closed: null as ObjectiveRecord | null, upserted: null as { objective: ObjectiveRecord; created: boolean } | null, claimContext };
      const objective = opts.objective;
      if (!objective) return result;
      if (objective.kind === "success") {
        result.closed = objectives.resolveCronObjectiveOnSuccess(this.db, job.id, job.instanceId, run.id, Date.now());
        return result;
      }
      // The builtin heartbeat has no persisted row; every other job must still be this enabled incarnation.
      const live = job.id === HEARTBEAT_CRON_ID ? { enabled: 1, objective_mode: job.objectiveMode ?? null }
        : this.db.prepare("SELECT enabled, objective_mode FROM cron_jobs WHERE id = ? AND instance_id = ?").get(job.id, job.instanceId);
      if (!live || Number(live.enabled) !== 1) return result;
      const mode = typeof live.objective_mode === "string" ? live.objective_mode : objective.defaultMode;
      if (mode === "off") return result;
      result.upserted = objectives.upsertCronFailureObjective(this.db, {
        ...objective.input,
        ...(claimContext !== null && { claimContext }),
      });
      return result;
    });
  }

  recordCronRun(run: CronRunRecord, jobInstanceId: string): void {
    const result = this.db
      .prepare(
        `INSERT INTO cron_runs (id, job_id, job_instance_id, started_at, ended_at, status, summary, error, session_id)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(id) DO UPDATE SET
           ended_at = excluded.ended_at,
           status = excluded.status,
           summary = excluded.summary,
           error = excluded.error,
           session_id = excluded.session_id
         WHERE cron_runs.job_id = excluded.job_id AND cron_runs.job_instance_id = excluded.job_instance_id`,
      )
      .run(
        run.id,
        run.jobId,
        jobInstanceId,
        run.startedAt,
        run.endedAt,
        run.status,
        run.summary,
        run.error,
        run.sessionId,
      );
    if (!result.changes) throw new Error(`Run ${run.id} belongs to a different cron incarnation`);
  }

  private interruptCronRunsOnBoot(now: number): void {
    const error = "Interrupted by daemon restart";
    this.db.prepare(`WITH interrupted AS (
        SELECT job_id, job_instance_id, MAX(started_at) AS started_at
        FROM cron_runs WHERE status = 'running' GROUP BY job_id, job_instance_id
      ) UPDATE cron_jobs AS j SET last_run_at = i.started_at, last_status = 'interrupted', last_error = ?
      FROM interrupted AS i WHERE j.id = i.job_id AND j.instance_id = i.job_instance_id
        AND (j.last_run_at IS NULL OR j.last_run_at <= i.started_at)`).run(error);
    this.db.prepare("UPDATE cron_runs SET status = 'interrupted', ended_at = ?, error = ? WHERE status = 'running'")
      .run(now, error);
  }

  listCronRuns(scope?: CronRunScope, limit = 50): CronRunRecord[] {
    return queryCronRuns(this.db, scope, limit);
  }

  // --- Child Runs (Subagents) ---
  listDescendantSessionIds(sessionId: string) { return ledger.listDescendantSessionIds(this.db, sessionId); }
  upsertChildRun(run: ChildRunRecord) { return ledger.upsertChildRun(this.db, run); }
  acknowledgeChildWaitReceipts(parentSessionId: string, runIds: readonly string[], source: Parameters<typeof ledger.acknowledgeChildWaitReceipts>[3]) {
    return ledger.acknowledgeChildWaitReceipts(this.db, parentSessionId, runIds, source);
  }
  listChildWaitTargets(parentSessionId: string) { return ledger.listChildWaitTargets(this.db, parentSessionId); }
  getChildRun(runId: string) { return ledger.getChildRun(this.db, runId); }
  getChildRunBySession(sessionId: string) { return ledger.getChildRunBySession(this.db, sessionId); }
  markChildWakeDelivered(runId: string) { ledger.markChildWakeDelivered(this.db, runId); }
  setChildCardMessageId(runId: string, cardMessageId: string) { ledger.setChildCardMessageId(this.db, runId, cardMessageId); }

  resolveLedgerEntry(runId: string, resolution: OrchestratorResolution, note?: string | null,
    opts?: { parentSessionId?: string; initialCheckDelaySec?: number }) {
    const entry = this.resolveLedgerAndObjective(runId, resolution, note, opts);
    return entry ? ledger.resolutionReceipt(entry) : null;
  }

  resolveChildRun(runId: string, resolution: OrchestratorResolution, note?: string | null,
    opts?: { initialCheckDelaySec?: number }): LedgerEntry | null {
    return this.resolveLedgerAndObjective(runId, resolution, note, opts);
  }

  /** Resolving an interrupted attempt releases ledger ownership; reschedule its objective in the same transaction. */
  private resolveLedgerAndObjective(runId: string, resolution: OrchestratorResolution, note: string | null | undefined,
    { initialCheckDelaySec, ...opts }: { parentSessionId?: string; initialCheckDelaySec?: number } = {}) {
    return this.write(() => {
      const entry = ledger.resolveLedgerEntry(this.db, runId, resolution, note, opts);
      if (entry?.status === "interrupted") {
        objectives.scheduleObjectiveAfterInterruptedResolution(this.db, runId, Date.now(), initialCheckDelaySec);
      }
      return entry;
    });
  }

  listOrchestratorLedger(opts?: ledger.LedgerOptions) { return ledger.listOrchestratorLedger(this.db, opts); }
  static readOrchestratorLedger(dbPath: string, opts?: ledger.LedgerOptions) {
    const db = openReadOnly(dbPath);
    try { return ledger.readOrchestratorLedger(db, opts); }
    finally { db.close(); }
  }
  countUnresolvedOrchestrators() { return ledger.countUnresolvedOrchestrators(this.db); }

  claimOrchestratorReminders(opts: ledger.ReminderClaim) {
    return ledger.claimOrchestratorReminders(this.db, (query) => this.write(query), opts);
  }
  reserveOrchestratorReminders(opts: ledger.ReminderClaim & { daemonId: string }) {
    return ledger.reserveOrchestratorReminders(this.db, (query) => this.write(query), opts);
  }
  /** Commit a delivered reminder; on budget exhaustion the ledger hands its objective to the Steward atomically. */
  commitOrchestratorReminderDelivered(runId: string, now: number, maxRemindersPerRun: number, claimToken?: string) {
    return this.write(() => {
      const { objectiveId, ...result } = ledger.commitOrchestratorReminderDelivered(this.db, runId, now, maxRemindersPerRun, claimToken);
      return { ...result, objective: objectiveId === null ? null : objectives.getObjective(this.db, objectiveId) };
    });
  }
  listUnlinkedUnresolvedOrchestrators(limit = 0) { return ledger.listUnlinkedUnresolvedOrchestrators(this.db, limit); }
  adoptLegacyOrchestrator(runId: string, input: objectives.AdoptLegacyOrchestratorInput) {
    return this.write(() => objectives.adoptLegacyOrchestrator(this.db, runId, input));
  }

  listChildStatus(parentSessionId: string, history: number, orchestratorsOnly = false) {
    return ledger.listChildStatus(this.db, parentSessionId, history, orchestratorsOnly);
  }

  countChildStatuses(parentSessionId: string) { return ledger.countChildStatuses(this.db, parentSessionId); }
  listChildRuns(parentSessionId?: string, limit = 50) { return ledger.listChildRuns(this.db, parentSessionId, limit); }
  countRunningChildRuns(): number {
    return Number(this.db.prepare("SELECT COUNT(*) AS count FROM child_runs WHERE status = 'running'").get()?.count);
  }

  // --- Objectives (see ./objectives.ts; every write runs in one IMMEDIATE transaction) ---
  getObjective(objectiveId: string) { return objectives.getObjective(this.db, objectiveId); }
  getObjectiveForRun(runId: string) { return objectives.getObjectiveForRun(this.db, runId); }
  listObjectives(filter?: objectives.ObjectiveListFilter) { return objectives.listObjectives(this.db, filter); }
  listObjectiveNotes(objectiveId: string, limit = 0) { return objectives.listObjectiveNotes(this.db, objectiveId, limit); }
  listObjectiveConversations(objectiveId: string) { return objectives.listObjectiveConversations(this.db, objectiveId); }

  createObjective(input: objectives.CreateObjectiveInput) { return this.write(() => objectives.createObjective(this.db, input)); }
  updateObjective(input: objectives.ObjectiveUpdateInput) { return this.write(() => objectives.updateObjective(this.db, input)); }
  addObjectiveNote(note: objectives.ObjectiveNoteInput) {
    return this.write(() => {
      if (!objectives.getObjective(this.db, note.objectiveId)) {
        throw new objectives.ObjectiveConflictError("not_found", note.objectiveId, `Unknown objective ${note.objectiveId}`);
      }
      return objectives.addObjectiveNote(this.db, note);
    });
  }
  linkObjectiveConversation(objectiveId: string, conversationId: string, now = Date.now(), role?: string) {
    return this.write(() => objectives.linkObjectiveConversation(this.db, objectiveId, conversationId, now, role));
  }

  recordChildOutcomeOnTerminal(runId: string, runStatus: ChildRunRecord["status"],
    declaredOutcome: ObjectiveOutcomeDeclaration | null | undefined, opts: objectives.ObjectiveTerminalOptions) {
    return this.write(() => objectives.recordChildOutcomeOnTerminal(this.db, runId, runStatus, declaredOutcome, opts));
  }
  applyJudgeVerdictCas(input: objectives.JudgeVerdictInput) { return this.write(() => objectives.applyJudgeVerdictCas(this.db, input)); }
  recordHumanIngressForConversation(conversationId: string, now = Date.now(), opts?: objectives.HumanIngressOptions) {
    return this.write(() => objectives.recordHumanIngressForConversation(this.db, conversationId, now, opts));
  }
  reconcileObjectivesOnStartup(now: number, initialCheckDelaySec: number) {
    return this.write(() => objectives.reconcileObjectivesOnStartup(this.db, now, initialCheckDelaySec));
  }

  upsertCronFailureObjective(input: objectives.CronFailureObjectiveInput) {
    return this.write(() => objectives.upsertCronFailureObjective(this.db, input));
  }
  resolveCronObjectiveOnSuccess(cronJobId: string, cronJobInstanceId: string, runId: string, now = Date.now()) {
    return this.write(() => objectives.resolveCronObjectiveOnSuccess(this.db, cronJobId, cronJobInstanceId, runId, now));
  }
  closeCronObjectivesForJob(cronJobId: string, reason: string, now = Date.now()) {
    return this.write(() => objectives.closeCronObjectivesForJob(this.db, cronJobId, reason, now));
  }

  claimDueObjectives(opts: objectives.ClaimDueObjectivesOptions) { return this.write(() => objectives.claimDueObjectives(this.db, opts)); }
  reserveDueObjectives(opts: objectives.ClaimDueObjectivesOptions & { daemonId: string }) {
    return this.write(() => objectives.reserveDueObjectives(this.db, opts));
  }
  refundObjectiveCheck(input: Parameters<typeof objectives.refundObjectiveCheck>[1]) {
    return this.write(() => objectives.refundObjectiveCheck(this.db, input));
  }
  listStaleObjectivesForCheckinOrPark(opts: objectives.StaleObjectiveOptions) {
    return objectives.listStaleObjectivesForCheckinOrPark(this.db, opts);
  }
  markFinalCheckinSentCas(input: Parameters<typeof objectives.markFinalCheckinSentCas>[1]) {
    return this.write(() => objectives.markFinalCheckinSentCas(this.db, input));
  }
  recordObjectiveOutreach(input: Parameters<typeof objectives.recordObjectiveOutreach>[1]) {
    return this.write(() => objectives.recordObjectiveOutreach(this.db, input));
  }
  autoParkObjectiveCas(input: Parameters<typeof objectives.autoParkObjectiveCas>[1]) {
    return this.write(() => objectives.autoParkObjectiveCas(this.db, input));
  }

  // --- Resilience (see ./resilience.ts; every write runs in one IMMEDIATE transaction) ---
  getRouteHealth(scopeKey: string) { return resilience.getRouteHealth(this.db, scopeKey); }
  listRouteHealth(opts?: { unhealthyOnly?: boolean }) { return resilience.listRouteHealth(this.db, opts); }
  recordRouteFailure(input: resilience.RouteFailureInput) { return this.write(() => resilience.recordRouteFailure(this.db, input)); }
  recordRouteSuccess(scopeKey: string, now = Date.now(), opts?: resilience.RouteSuccessOptions) {
    return this.write(() => resilience.recordRouteSuccess(this.db, scopeKey, now, opts));
  }
  tryAcquireRouteProbe(scopeKey: string, daemonId: string, now = Date.now(), probeTtlMs?: number) {
    return this.write(() => resilience.tryAcquireRouteProbe(this.db, scopeKey, daemonId, now, probeTtlMs));
  }
  earliestRouteRetryAt(scopeKeys: readonly string[], now = Date.now(), probeTtlMs?: number, busyRetryMs?: number) {
    return resilience.earliestRouteRetryAt(this.db, scopeKeys, now, probeTtlMs, busyRetryMs);
  }
  releaseRouteProbe(scopeKey: string, probeToken: string) { return this.write(() => resilience.releaseRouteProbe(this.db, scopeKey, probeToken)); }
  reclaimStaleRouteProbes(activeDaemonId: string, now?: number, probeTtlMs?: number) {
    return this.write(() => resilience.reclaimStaleRouteProbes(this.db, activeDaemonId, now, probeTtlMs));
  }

  upsertTurnRecovery(input: resilience.UpsertTurnRecoveryInput) { return this.write(() => resilience.upsertTurnRecovery(this.db, input)); }
  getTurnRecovery(eventId: string) { return resilience.getTurnRecovery(this.db, eventId); }
  listTurnRecoveries(opts?: Parameters<typeof resilience.listTurnRecoveries>[1]) { return resilience.listTurnRecoveries(this.db, opts); }
  countTurnRecoveries(states: readonly resilience.TurnRecoveryState[]) { return resilience.countTurnRecoveries(this.db, states); }
  /** Earliest claimable durable retry (skips sessions blocked by a running row); null when none. */
  nextClaimableTurnRecoveryAt() { return resilience.nextClaimableTurnRecoveryAt(this.db); }
  hasTurnMutationBarrier(eventId: string) { return resilience.hasTurnMutationBarrier(this.db, eventId); }
  /** Settle a durable turn and enqueue its reply in one IMMEDIATE transaction (both or neither). */
  settleTurnRecoveryAndEnqueueDelivery(eventId: string, settle: resilience.SettleTurnRecoveryInput,
    delivery: resilience.EnqueuePendingDeliveryInput) {
    return this.write(() => resilience.settleTurnRecoveryAndEnqueueDelivery(this.db, eventId, settle, delivery));
  }
  claimDueTurnRecovery(now: number, daemonId: string, limit = 0) {
    return this.write(() => resilience.claimDueTurnRecovery(this.db, now, daemonId, limit));
  }
  recordTurnAttempt(input: resilience.RecordTurnAttemptInput) { return this.write(() => resilience.recordTurnAttempt(this.db, input)); }
  getTurnAttempt(attemptId: string) { return resilience.getTurnAttempt(this.db, attemptId); }
  listTurnAttempts(eventId: string) { return resilience.listTurnAttempts(this.db, eventId); }
  finishTurnAttempt(attemptId: string, input: resilience.FinishTurnAttemptInput) {
    return this.write(() => resilience.finishTurnAttempt(this.db, attemptId, input));
  }
  isCurrentTurnAttempt(eventId: string, attemptId: string) { return resilience.isCurrentTurnAttempt(this.db, eventId, attemptId); }
  reserveTurnEffect(input: resilience.ReserveTurnEffectInput) { return this.write(() => resilience.reserveTurnEffect(this.db, input)); }
  settleTurnEffect(input: Parameters<typeof resilience.settleTurnEffect>[1]) { return this.write(() => resilience.settleTurnEffect(this.db, input)); }
  listTurnEffects(eventId: string) { return resilience.listTurnEffects(this.db, eventId); }
  settleTurnRecovery(eventId: string, input: resilience.SettleTurnRecoveryInput) {
    return this.write(() => resilience.settleTurnRecovery(this.db, eventId, input));
  }
  recoverActiveTurnAttemptsOnBoot(now = Date.now()) { return this.write(() => resilience.recoverActiveTurnAttemptsOnBoot(this.db, now)); }

  reserveRecoveryWork(input: resilience.ReserveRecoveryWorkInput) { return this.write(() => resilience.reserveRecoveryWork(this.db, input)); }
  settleRecoveryWork(kind: string, subjectId: string, claimToken: string, now = Date.now()) {
    return this.write(() => resilience.settleRecoveryWork(this.db, kind, subjectId, claimToken, now));
  }
  deferRecoveryWorkOnOutage(kind: string, subjectId: string, claimToken: string, notBefore: number, now = Date.now()) {
    return this.write(() => resilience.deferRecoveryWorkOnOutage(this.db, kind, subjectId, claimToken, notBefore, now));
  }
  /** Ledger→Steward handoff without spending a reminder (e.g. operator release). */
  releaseLedgerOwnership(runId: string, now = Date.now()) {
    return this.write(() => {
      const { released, objectiveId } = resilience.releaseLedgerOwnership(this.db, runId, now);
      return { released, objective: objectiveId === null ? null : objectives.getObjective(this.db, objectiveId) };
    });
  }
  getRecoveryWork(kind: string, subjectId: string) { return resilience.getRecoveryWork(this.db, kind, subjectId); }
  /**
   * Boot reclamation of claims held by a dead daemon. A claim whose launched turn passed an effect barrier (parked
   * at needs_review, or any non-failed effect) is consumed instead of released: a Ledger reminder is spent (its
   * budget and cooldown advance) and a Steward check is spent with its next check held `stewardReviewHoldMs` out.
   * Everything else is released back as due. Run recoverActiveTurnAttemptsOnBoot first. Returns the released count.
   */
  reclaimStaleRecoveryWork(activeDaemonId: string, opts: { now?: number; maxRemindersPerRun?: number; stewardReviewHoldMs?: number } = {}) {
    return this.write(() => {
      const now = opts.now ?? Date.now();
      for (const claim of resilience.listBarrierRecoveryWork(this.db, activeDaemonId)) {
        if (claim.kind === resilience.LEDGER_REMINDER_WORK) {
          ledger.commitOrchestratorReminderDelivered(this.db, claim.subjectId, now, opts.maxRemindersPerRun ?? 0, claim.claimToken);
        } else if (claim.kind === resilience.STEWARD_CHECK_WORK) {
          resilience.holdStewardCheckForReview(this.db, claim, now, opts.stewardReviewHoldMs ?? 3_600_000);
        } else {
          resilience.settleRecoveryWork(this.db, claim.kind, claim.subjectId, claim.claimToken, now);
        }
      }
      return resilience.reclaimStaleRecoveryWork(this.db, activeDaemonId);
    });
  }

  recordHealthObservation(input: resilience.HealthObservationInput) { return this.write(() => resilience.recordHealthObservation(this.db, input)); }
  /** Incident transition + deterministic alert outbox rows in one IMMEDIATE transaction; `planAlert` must not call StateDb. */
  recordHealthObservationWithAlert(input: resilience.HealthObservationInput,
    planAlert: Parameters<typeof resilience.recordHealthObservationWithAlert>[2]) {
    return this.write(() => resilience.recordHealthObservationWithAlert(this.db, input, planAlert));
  }
  listHealthIncidents(opts?: Parameters<typeof resilience.listHealthIncidents>[1]) { return resilience.listHealthIncidents(this.db, opts); }

  enqueuePendingDelivery(input: resilience.EnqueuePendingDeliveryInput) { return this.write(() => resilience.enqueuePendingDelivery(this.db, input)); }
  getPendingDelivery(operationId: string) { return resilience.getPendingDelivery(this.db, operationId); }
  claimDuePendingDeliveries(now: number, limit = 0) { return this.write(() => resilience.claimDuePendingDeliveries(this.db, now, limit)); }
  settlePendingDelivery(operationId: string, status: Parameters<typeof resilience.settlePendingDelivery>[2], nextAt?: number | null,
    opts?: Parameters<typeof resilience.settlePendingDelivery>[4]) {
    return this.write(() => resilience.settlePendingDelivery(this.db, operationId, status, nextAt, opts));
  }
  listPendingDeliveries(opts?: Parameters<typeof resilience.listPendingDeliveries>[1]) { return resilience.listPendingDeliveries(this.db, opts); }
  recoverPendingDeliveriesOnBoot(now = Date.now()) { return this.write(() => resilience.recoverPendingDeliveriesOnBoot(this.db, now)); }

  getBuiltinSchedule(id: string) { return resilience.getBuiltinSchedule(this.db, id); }
  ensureBuiltinSchedule(id: string, intervalMs: number, now = Date.now()) {
    return this.write(() => resilience.ensureBuiltinSchedule(this.db, id, intervalMs, now));
  }
  claimOverdueBuiltinSchedule(id: string, intervalMs: number, now = Date.now()) {
    return this.write(() => resilience.claimOverdueBuiltinSchedule(this.db, id, intervalMs, now));
  }
  updateBuiltinScheduleInterval(id: string, intervalMs: number, now = Date.now()) {
    return this.write(() => resilience.updateBuiltinScheduleInterval(this.db, id, intervalMs, now));
  }

  getDaemonHealth() { return resilience.getDaemonHealth(this.db); }
  recordDaemonBoot(daemonId: string, now = Date.now()) { return this.write(() => resilience.recordDaemonBoot(this.db, daemonId, now)); }
  recordDaemonTick(daemonId: string, now = Date.now()) { return this.write(() => resilience.recordDaemonTick(this.db, daemonId, now)); }
  recordDaemonCleanStop(daemonId: string, now = Date.now()) { return this.write(() => resilience.recordDaemonCleanStop(this.db, daemonId, now)); }
}
