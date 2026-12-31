import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { isDeepStrictEqual } from "node:util";
import { turnReplyOperationId, isRecord, isSilentReply, maskSecretText, type SessionRecord } from "@unblocklabs/ooda-sdk";
import type {
  CanonicalEvent, InboundAttachment, IngestCommitReceipt, IngestMessageInput, MailboxSteer, PendingIngressDispatch,
  MediumDeliveryTarget, OodaHostContext, Principal, RunnerTurnResult, SignalDisposition, SignalInput, TranscriptCommitEvent, TurnLane,
  WakeContext, WorldStateRecord,
} from "@unblocklabs/ooda-sdk";
import { defaultConfig, isAdminPrincipal } from "../config.ts";
import type { HarnessEventBus } from "../core/events.ts";
import { errorMessage } from "../core/errors.ts";
import { PidLockBusyError, publishDaemonLock, readLiveLockPid, removeDaemonLock } from "../core/pid-lock.ts";
import type { PromptSnapshot } from "../core/prompt.ts";
import { rawPrincipal } from "../identities.ts";
import { HEARTBEAT_CRON_ID, queryCronRuns, readCronJob, type CronJobInstance, type CronRunScope } from "../cron/read.ts";
import type {
  ChildRunRecord, ChildRunTelemetry, CronJobRecord, CronObjectiveMode, CronRunRecord, ForkToolSurface, InboxItem, ObjectiveRecord, OodaConfig,
  OrchestratorResolution, RunnerTurnRequest, StorageConfig,
} from "../types.ts";
import { hydratePiAssets, prunePiAssets, storePiAssets } from "./pi-assets.ts";
import * as inbox from "./inbox.ts";
import * as ledger from "./ledger.ts";
import * as objectives from "./objectives.ts";
import * as resilience from "./resilience.ts";
import * as signals from "./signals.ts";
import { ACTIVE_BRANCH, ACTIVE_BRANCH_CTE, VISIBLE, getConversation, getSessionById, getSessionByKey, inspectReadOnly, listSessions, listVerifiedDirectConversations, mapConversation, mapEvent, mapSession, openReadOnly, numberOrNull, parseJsonOrNull, receiptIdentitySql, sqlLimit, textOrNull } from "./records.ts";
import { projectToolCall } from "./turn-events.ts";
import {
  childLedgerColumns, cronAuthorityColumns, cronOwnershipColumns, cronOwnershipIndexes, directorAdditiveColumns, directorAdditiveSchema,
  directorDependentIndexes, objectiveAdditiveColumns, objectiveCharterColumns, objectiveCronIndex, objectiveDedupeColumns, objectiveDedupeIndexes, objectiveDependentIndexes,
  objectivesAdditiveSchema, observeAdditiveSchema, outboundIntentIndexes, piEntryBlobColumns, piEntryBlobDependents, piEntryBlobsAdditiveSchema,
  migrateEventsFts, piAssetSchema, piEntryIndexColumns, piEntryIndexDependents, resilienceAdditiveColumns, resilienceAdditiveSchema, schema, sessionColumns,
} from "./schema.ts";

export { CHILD_RESTART_ERROR } from "./ledger.ts";
export { ObjectiveConflictError, type ChildRunObjectiveInput } from "./objectives.ts";
export type * from "./resilience.ts";
export { SignalInputError, type SensorStateRecord, type WatchRecord, type WorldStateInput } from "./signals.ts";
export const CURRENT_SCHEMA_VERSION = 1;
const OPENCLAW_IMPORT_PREFIX = "openclaw:";

const notebookSchema = `
  CREATE TABLE IF NOT EXISTS shadow_notebook_meta (
    session_id TEXT PRIMARY KEY REFERENCES sessions(session_id) ON DELETE CASCADE,
    cache_key TEXT NOT NULL, objective TEXT NOT NULL, digest_text TEXT NOT NULL DEFAULT '',
    digest_through_seq INTEGER NOT NULL DEFAULT 0, digest_through_turn INTEGER NOT NULL DEFAULT 0,
    digest_tokens INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL
  );
  CREATE TABLE IF NOT EXISTS shadow_notebook_entries (
    session_id TEXT NOT NULL REFERENCES shadow_notebook_meta(session_id) ON DELETE CASCADE,
    entry_id TEXT NOT NULL, entry_seq INTEGER NOT NULL, turn_no INTEGER NOT NULL,
    entry_text TEXT NOT NULL, tokens INTEGER NOT NULL, created_at INTEGER NOT NULL,
    PRIMARY KEY (session_id, entry_id)
  );`;

export interface NotebookMeta {
  cache_key: string; objective: string; digest_text: string;
  digest_through_seq: number; digest_through_turn: number; digest_tokens: number;
}

export interface NotebookEntry {
  entry_id: string; entry_seq: number; turn_no: number; entry_text: string; tokens: number;
}

/** SQL predicate (on `sessions`): a root a human converses in, not a background (cron/heartbeat/Steward/system) root. */
const HUMAN_ROOT_SQL = `lane NOT IN ('cron', 'heartbeat')
  AND session_id NOT LIKE '${OPENCLAW_IMPORT_PREFIX}%' AND session_key NOT LIKE '${OPENCLAW_IMPORT_PREFIX}%'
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
    const additiveGroups = [group(objectivesAdditiveSchema, objectiveAdditiveColumns), group(resilienceAdditiveSchema, resilienceAdditiveColumns),
      group(observeAdditiveSchema, {}), group(notebookSchema, {}), group(piEntryBlobsAdditiveSchema, piEntryBlobColumns),
      group(piAssetSchema, {}), group("", piEntryIndexColumns), group(directorAdditiveSchema, directorAdditiveColumns),
      group("", objectiveDedupeColumns), group("", objectiveCharterColumns)];
    return requiredSchema = { tables, additiveGroups, triggers };
  } finally { canonical.close(); }
}

function schemaIssue(db: DatabaseSync, version: number): string | undefined {
  if (version < 0 || version > CURRENT_SCHEMA_VERSION) return `Unsupported OODA schema version ${version}`;
  const required = canonicalSchema();
  const tables = new Set(db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table'").all().map(({ name }) => name));
  const expectedTables = new Map(required.tables);
  const tableColumns = db.prepare("SELECT name FROM pragma_table_info(?)");
  const hasGroupColumn = (group: AdditiveGroup) => [...group.columns].some(([table, columns]) => {
    const actual = new Set(tableColumns.all(table).map((row) => row.name));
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
  const issues: string[] = [];
  for (const [name, expected] of expectedTables) {
    const actual = new Set(tableColumns.all(name).map((row) => row.name));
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

type PiFork = { /** What the fork itself works on, recorded in its cloned notebook. */ objective?: string; leafId: string; prompt?: PromptSnapshot; tools?: ForkToolSurface };

/** Entries at least this large store their body once in `pi_entry_blobs`; smaller rows cost less inline than a blob row. */
const PI_BLOB_MIN_BYTES = 1024;
/** A `pi_entries` row's content whether inline or content-addressed (`e` joined to `pb` on `blob_hash`). */
const PI_ENTRY_BODY = "COALESCE(pb.body_json, e.entry_json)";
const PI_BLOB_JOIN = "LEFT JOIN pi_entry_blobs pb ON pb.sha256 = e.blob_hash";
/** Per-entry fields kept in the row stub, so identical content from different sessions hashes to one blob. */
const PI_ENTRY_META = ["id", "parentId", "timestamp"] as const;

function piEntryMeta(entry: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(PI_ENTRY_META.flatMap((key) => entry[key] === undefined ? [] : [[key, entry[key]]]));
}

/** The original entry: an inline row as stored, or a blob body with its stub's id/parentId/timestamp re-attached. */
function piEntryFromRow(db: DatabaseSync, dbPath: string, entry: string, body: string | null) {
  const row = JSON.parse(entry) as Record<string, unknown>;
  if (body === null) return row;
  const content = JSON.parse(body) as Record<string, unknown>;
  if (row.messageTimestamp !== undefined && content.message && typeof content.message === "object") {
    content.message = { ...content.message, timestamp: row.messageTimestamp };
  }
  if (row.assets) hydratePiAssets(db, dbPath, content);
  return { ...piEntryMeta(row), ...content };
}

function piAncestry(anchor: string): string {
  return `WITH RECURSIVE branch(id) AS (
    ${anchor} UNION
    SELECT e.parent_entry_id FROM branch b
      CROSS JOIN pi_entries e INDEXED BY idx_pi_entries_parent ON e.session_id = ? AND e.entry_id = b.id
    WHERE b.id IS NOT NULL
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
type ReceiptSource = { source: string; operationId: string };

function outboundDelivery(json: unknown) {
  const receipt: Record<string, unknown> = typeof json === "string" ? JSON.parse(json) ?? {} : {};
  const { action, fileName, fileIds, hasText } = receipt;
  const messageId = receipt.externalId ?? receipt.messageId;
  // Legacy text posts may omit the entire receipt. Only uploads require explicit evidence of text.
  return {
    action: typeof action === "string" ? action : null,
    hasText: hasText === true || (hasText == null && action !== "upload"),
    ...(typeof messageId === "string" && { messageId }),
    ...(typeof fileName === "string" && { fileName }),
    ...(Array.isArray(fileIds) && { fileIds: fileIds.filter((id): id is string => typeof id === "string") }),
  };
}

export const TURN_RETRY_FAILED_NOTICE = "Sorry — I couldn't complete my answer to your earlier message after retrying. Please send it again if you still need it.";
const interruptedNotice = "I was interrupted before I could finish. Please check any actions that may have run before asking me to try again.";
type CronFailure = { item: inbox.InboxInput; defaultMode: CronObjectiveMode };

export type TurnCommitRequest = RunnerTurnRequest & {
  replayFromSeq?: number;
  preserveOnShutdown?: () => boolean;
  completion?: {
    plan(result: RunnerTurnResult): { reply?: resilience.EnqueuePendingDeliveryInput; state?: "pending" | "delivering"; idempotent?: boolean };
    recoveryEventId?: string;
    director?: { itemIds: number[]; runIds: string[] };
    onCommitted?(delivery?: RunnerTurnResult["delivery"]): void;
  };
  /** Structured media owned by this ingress, never paths supplied by prompt text or another turn. */
  inboundAttachments?: CanonicalEvent["visibility"]["attachments"];
  videoScope?: string;
  /** Mouth's own turn (or a worker forked from it): it delegates coding, so its prompt omits file-edit guidance. */
  mouth?: true;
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
const humanIngressSql = `e.kind = 'user' AND json_extract(e.payload_json, '$.internalWake') IS NULL
  AND NOT COALESCE(json_extract(e.payload_json, '$.suppressHumanIngress'), 0)
  AND NOT COALESCE(json_extract(e.payload_json, '$.isBot'), 0)
  AND NOT COALESCE(json_extract(e.payload_json, '$.principal.isBot'), 0)
  AND NOT COALESCE(json_extract(e.visibility_json, '$.isSynthetic'), 0)`;
const internalLanes = new Set<string>(["cron", "heartbeat", "subagent", "api", "cli"]);

export class StateDb {
  readonly dbPath: string;
  private readonly db: DatabaseSync;
  private readonly bus?: HarnessEventBus;
  private readonly file: fs.Stats;
  private readonly knownPiMeta = new Set<string>();
  private migrated = false;
  /** Highest signal seq already published as `signal.committed` (null until the schema is migrated). */
  private publishedSignalSeq: number | null = null;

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
      this.db.exec("PRAGMA busy_timeout = 5000; PRAGMA cache_size = -16000;");
      if (!deferMigrate) this.migrate();
    } catch (error) {
      this.db.close();
      throw error;
    }
  }

  close(): void { this.db.close(); }

  getSchemaVersion(): number { return getSchemaVersion(this.db); }
  quickCheck(): { ok: boolean; detail: string } { return quickCheck(this.db); }

  /**
   * Rewrite content-addressed Pi entries back inline (`blob_hash = NULL`) and drop their blobs, so a release that
   * predates `pi_entry_blobs` reads whole entries instead of body-free stubs. Run only while no daemon has the DB open.
   */
  static inlinePiEntryBlobs(dbPath: string): number {
    if (!fs.existsSync(dbPath)) return 0;
    const db = new DatabaseSync(dbPath);
    try {
      db.exec("PRAGMA busy_timeout = 5000");
      if (!db.prepare("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'pi_entry_blobs'").get()) return 0;
      const selectBatch = db.prepare(`SELECT e.session_id, e.entry_id, e.entry_json, pb.body_json
        FROM pi_entries e JOIN pi_entry_blobs pb ON pb.sha256 = e.blob_hash LIMIT 500`);
      const inline = db.prepare("UPDATE pi_entries SET entry_json = ?, blob_hash = NULL WHERE session_id = ? AND entry_id = ?");
      let total = 0;
      for (;;) {
        const rows = selectBatch.all();
        if (!rows.length) break;
        db.exec("BEGIN IMMEDIATE");
        try {
          for (const row of rows) {
            inline.run(JSON.stringify(piEntryFromRow(db, dbPath, String(row.entry_json), String(row.body_json))), row.session_id, row.entry_id);
          }
          db.exec("COMMIT");
          total += rows.length;
        } catch (error) {
          db.exec("ROLLBACK");
          throw error;
        }
      }
      db.exec("DELETE FROM pi_entry_blobs");
      return total;
    } finally { db.close(); }
  }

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
    this.migrateSchema();
    this.migrated = true;
    this.publishedSignalSeq = signals.latestSignalSeq(this.db);
  }

  private migrateSchema(): void {
    const needsMigration = () => {
      const version = this.getSchemaVersion();
      assertSupportedSchema(version, this.dbPath);
      return version < CURRENT_SCHEMA_VERSION;
    };
    const pending = needsMigration();
    // Only an empty database can choose its vacuum mode; existing files keep theirs (changing it needs a full VACUUM).
    if (!this.db.prepare("SELECT 1 FROM sqlite_schema LIMIT 1").get()) this.db.exec("PRAGMA auto_vacuum = INCREMENTAL;");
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
    this.addMissingColumns("cron_jobs", [["skip_if_scratch_empty", "INTEGER"], ["failure_notified", "INTEGER NOT NULL DEFAULT 0"],
      ["no_output_timeout_sec", "REAL"], ["output_max_bytes", "INTEGER"]]);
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
    this.addMissingColumns("objectives", objectiveDedupeColumns.objectives);
    const dedupeIndex = this.db.prepare("SELECT sql FROM sqlite_schema WHERE type = 'index' AND name = 'idx_objectives_active_dedupe'").get();
    if (dedupeIndex && !String(dedupeIndex.sql).includes("CASE WHEN cron_job_id")) this.db.exec("DROP INDEX idx_objectives_active_dedupe");
    this.db.exec(objectiveDedupeIndexes);
    const cronIndex = this.db.prepare("SELECT sql FROM sqlite_schema WHERE type = 'index' AND name = 'idx_objectives_active_cron'").get();
    if (!String(cronIndex?.sql).includes("source = 'cron'")) this.db.exec(`DROP INDEX IF EXISTS idx_objectives_active_cron; ${objectiveCronIndex}`);
    this.db.exec(directorAdditiveSchema);
    for (const [table, columns] of Object.entries(directorAdditiveColumns)) this.addMissingColumns(table, columns);
    this.addMissingColumns("objectives", objectiveCharterColumns.objectives);
    this.db.exec(directorDependentIndexes);
    // Resilience (v0.0.22): installed in the same transaction so the group is never partial.
    this.db.exec(resilienceAdditiveSchema);
    for (const [table, columns] of Object.entries(resilienceAdditiveColumns)) this.addMissingColumns(table, columns);
    this.db.exec("CREATE INDEX IF NOT EXISTS idx_pending_deliveries_session ON pending_deliveries(session_id);");
    // Storage retention (v0.0.49+): must run on existing v1 databases too, not only fresh installs.
    this.addMissingColumns("ingress_dispatches", [
      ["replay_blocked", "INTEGER"],
      ["interrupt_count", "INTEGER NOT NULL DEFAULT 0"],
    ]);
    this.addMissingColumns("ingress_dedupe", [["session_id", "TEXT"]]);
    this.db.exec(`
      CREATE INDEX IF NOT EXISTS idx_ingress_dedupe_event_id ON ingress_dedupe(event_id) WHERE event_id IS NOT NULL;
      CREATE INDEX IF NOT EXISTS idx_ingress_dispatches_session ON ingress_dispatches(session_id);
      CREATE INDEX IF NOT EXISTS idx_sessions_active_leaf ON sessions(active_leaf_event_id) WHERE active_leaf_event_id IS NOT NULL;
      CREATE INDEX IF NOT EXISTS idx_sessions_conversation ON sessions(conversation_id, updated_at DESC);
      CREATE INDEX IF NOT EXISTS idx_conversations_route ON conversations(medium, account_id, native_channel_id, thread_id);
      CREATE INDEX IF NOT EXISTS idx_events_verified_user ON events(session_id, kind, observed_at DESC, seq DESC)
        WHERE kind = 'user' AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.principal.senderVerified') = 1 ELSE 0 END;
      CREATE INDEX IF NOT EXISTS idx_outbound_intents_deletes ON outbound_intents(
        medium,
        CASE WHEN json_valid(platform_receipt_json) THEN ${receiptIdentitySql("platform_receipt_json")} END
      ) WHERE status = 'committed' AND CASE WHEN json_valid(platform_receipt_json) THEN json_extract(platform_receipt_json, '$.action') = 'delete' ELSE 0 END;
      CREATE INDEX IF NOT EXISTS idx_outbound_intents_session_updated ON outbound_intents(session_id, updated_at DESC, operation_id);
      CREATE INDEX IF NOT EXISTS idx_cron_runs_terminal_ended ON cron_runs(COALESCE(ended_at, started_at)) WHERE status <> 'running';
      CREATE INDEX IF NOT EXISTS idx_objective_notes_obj_created ON objective_notes(objective_id, created_at DESC);
      CREATE INDEX IF NOT EXISTS idx_objectives_status_updated ON objectives(status, updated_at DESC, objective_id);
    `);
    // Observe (v0.0.24): signals, cursors, watches, world state, sensors, and their objective triggers.
    this.db.exec(observeAdditiveSchema);
    this.db.exec("CREATE INDEX IF NOT EXISTS idx_watches_expires ON watches(expires_at) WHERE status = 'active' AND expires_at IS NOT NULL;");
    this.db.exec(notebookSchema);
    this.db.exec(piEntryBlobsAdditiveSchema);
    this.addMissingColumns("pi_entries", piEntryBlobColumns.pi_entries);
    this.db.exec(piEntryBlobDependents);
    this.db.exec(piAssetSchema);
    if (this.db.prepare("SELECT 1 FROM sqlite_schema WHERE name = 'events_fts_content'").get()) {
      this.db.exec(migrateEventsFts);
    }
    const piColumns = this.addMissingColumns("pi_entries", piEntryIndexColumns.pi_entries);
    const backfillPiIndex = (where: string) => this.db.exec(`
      UPDATE pi_entries
      SET
        parent_entry_id = CASE
          WHEN json_valid(entry_json) AND json_type(entry_json, '$.parentId') = 'text'
          THEN json_extract(entry_json, '$.parentId')
          ELSE NULL
        END,
        entry_type = COALESCE(
          CASE WHEN blob_hash IS NOT NULL THEN (
            SELECT CASE WHEN json_valid(pb.body_json) AND json_type(pb.body_json, '$.type') = 'text'
              THEN json_extract(pb.body_json, '$.type') END
            FROM pi_entry_blobs pb WHERE pb.sha256 = pi_entries.blob_hash
          ) END,
          CASE WHEN json_valid(entry_json) AND json_type(entry_json, '$.type') = 'text'
            THEN json_extract(entry_json, '$.type')
          END
        )
      ${where}`);
    if (!piColumns.has("parent_entry_id") || !piColumns.has("entry_type")) backfillPiIndex("");
    this.db.exec(piEntryIndexDependents);
    if (piColumns.has("parent_entry_id") && piColumns.has("entry_type")) {
      // Self-heal rows written by an older release after a rollback, via the sparse partial index (0 rows normally).
      backfillPiIndex(`WHERE entry_type IS NULL
        AND json_valid(entry_json)
        AND (json_type(entry_json, '$.type') = 'text' OR blob_hash IS NOT NULL
          OR (parent_entry_id IS NULL AND json_type(entry_json, '$.parentId') = 'text'))`);
    }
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
    this.publishSignals();
    return result;
  }

  /** Publish every signal committed since the last publication (emitted directly or by an objective trigger). */
  private publishSignals(): void {
    if (this.publishedSignalSeq === null || !this.bus) return;
    if (signals.latestSignalSeq(this.db) <= this.publishedSignalSeq) return;
    const fresh = signals.listSignalsSince(this.db, this.publishedSignalSeq);
    this.publishedSignalSeq = fresh.at(-1)?.seq ?? this.publishedSignalSeq;
    for (const signal of fresh) this.bus.emit("signal.committed", signal);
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
  findConversationByRoute(medium: string, accountId: string | null | undefined, channelId: string, threadId?: string | null) {
    // An announce cron may reuse the creator's route with a different chat type.
    const row = this.db.prepare(`SELECT c.* FROM conversations c WHERE medium = ? AND account_id IS ?
      AND native_channel_id = ? AND thread_id IS ?
      AND c.conversation_id NOT LIKE '${OPENCLAW_IMPORT_PREFIX}conv:%'
      ORDER BY EXISTS (SELECT 1 FROM sessions WHERE conversation_id = c.conversation_id
        AND parent_session_id IS NULL AND status != 'archived' AND ${HUMAN_ROOT_SQL}) DESC,
        c.updated_at DESC, c.rowid DESC LIMIT 1`)
      .get(medium, accountId ?? null, channelId, threadId ?? null);
    return row ? mapConversation(row) : null;
  }

  appendConversationReceipt(conversationId: string, eventKey: string, text: string, source: string | ReceiptSource) {
    let root = this.getLatestActiveRootSessionForConversation(conversationId);
    if (!root) {
      const existing = this.findConversationReceipt(conversationId, eventKey);
      if (existing) return existing;
      root = this.mintRootSessionForConversation(conversationId);
    }
    return this.write((committed) => this.insertConversationReceipt(root, eventKey, text, source, committed));
  }

  private findConversationReceipt(conversationId: string, eventKey: string) {
    const row = this.db.prepare(`SELECT e.* FROM sessions s JOIN events e USING (session_id)
      WHERE s.conversation_id = ? AND e.idempotency_key = ? LIMIT 1`).get(conversationId, eventKey);
    return row ? mapEvent(row) : null;
  }

  private insertConversationReceipt(root: SessionRecord, eventKey: string, text: string, source: string | ReceiptSource,
    committed: TranscriptCommitEvent[]) {
    // Replays after a root rotation must not turn one delivery into a second conversation event.
    const existing = this.findConversationReceipt(root.conversationId, eventKey);
    if (existing) return existing;
    return this.insertEvent(root.sessionId, {
      kind: "assistant", role: "assistant", trustTier: "internal", visibility: { display: text },
      payload: { text, ...(typeof source === "string" ? { source } : source) }, idempotencyKey: eventKey,
    }, committed);
  }

  /** Retire a session (idempotent); its key becomes reusable and pending ingress is retired by trigger. */
  archiveSession(sessionId: string): boolean {
    return this.write(() => this.db.prepare(`UPDATE sessions SET status = 'archived', updated_at = ?
      WHERE session_id = ? AND status <> 'archived'`).run(Date.now(), sessionId).changes > 0);
  }
  /**
   * Routable direct conversations paired with the attested principal of their latest medium-verified user
   * event. Unverified DMs are omitted; callers must never fabricate `senderVerified`.
   */
  listVerifiedDirectConversations() { return listVerifiedDirectConversations(this.db); }
  listSessions(limit = 50, medium?: string) { return listSessions(this.db, { limit, medium }); }
  countSessions(): number { return Number(this.db.prepare("SELECT COUNT(*) AS count FROM sessions").get()?.count); }

  notebookMeta(id: string): NotebookMeta | undefined {
    return this.db.prepare("SELECT * FROM shadow_notebook_meta WHERE session_id = ?").get(id) as NotebookMeta | undefined;
  }

  saveNotebookMeta(id: string, meta: NotebookMeta): void {
    this.db.prepare(`INSERT INTO shadow_notebook_meta VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(session_id) DO UPDATE SET objective = excluded.objective, digest_text = excluded.digest_text,
        digest_through_seq = excluded.digest_through_seq, digest_through_turn = excluded.digest_through_turn,
        digest_tokens = excluded.digest_tokens, updated_at = excluded.updated_at`)
      .run(id, meta.cache_key, meta.objective, meta.digest_text, meta.digest_through_seq, meta.digest_through_turn,
        meta.digest_tokens, Date.now());
  }

  notebookEntries(id: string): NotebookEntry[] {
    return this.db.prepare("SELECT * FROM shadow_notebook_entries WHERE session_id = ? ORDER BY entry_seq")
      .all(id) as unknown as NotebookEntry[];
  }

  saveNotebookEntry(id: string, entry: NotebookEntry): void {
    this.db.prepare(`INSERT OR REPLACE INTO shadow_notebook_entries VALUES (?, ?, ?, ?, ?, ?, ?)`)
      .run(id, entry.entry_id, entry.entry_seq, entry.turn_no, entry.entry_text, entry.tokens, Date.now());
  }

  deleteNotebookSuffix(id: string, keepTurns: number): void {
    this.db.prepare("DELETE FROM shadow_notebook_entries WHERE session_id = ? AND turn_no > ?").run(id, keepTurns);
  }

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
    // Older v1 writers omit the commit clock (committed_at stays NULL); updated_at can be a metadata write.
    if (!this.db.prepare("SELECT 1 FROM pragma_table_info('outbound_intents') WHERE name = 'committed_at'").get()) {
      this.db.exec(`ALTER TABLE outbound_intents ADD COLUMN committed_at INTEGER;
        CREATE INDEX idx_outbound_intents_committed_at ON outbound_intents(committed_at);`);
    }
  }

  commitIngress(input: IngestMessageInput & { internalWake?: WakeContext["internalWake"]; suppressHumanIngress?: boolean },
    parentSessionId?: string | null, cfg?: OodaConfig): IngestCommitReceipt {
    if (!input.eventKey || !input.sessionKey) throw new Error("Ingress requires eventKey and sessionKey");
    return this.write((committed) => {
      const now = Date.now();
      const claim = this.db.prepare("INSERT INTO ingress_dedupe (event_key, created_at) VALUES (?, ?) ON CONFLICT DO NOTHING")
        .run(input.eventKey, now);
      if (!claim.changes) {
        const row = this.db.prepare(`SELECT s.session_id, s.conversation_id, e.event_id, e.seq
          FROM ingress_dedupe d JOIN events e ON e.event_id = d.event_id JOIN sessions s ON s.session_id = e.session_id
          WHERE d.event_key = ?`).get(input.eventKey);
        if (row) {
          return {
            accepted: false, sessionId: String(row.session_id), conversationId: String(row.conversation_id),
            eventId: String(row.event_id), seq: Number(row.seq),
          };
        }
        const pruned = this.db.prepare(`SELECT d.session_id, s.conversation_id
          FROM ingress_dedupe d LEFT JOIN sessions s ON s.session_id = d.session_id
          WHERE d.event_key = ? AND d.event_id IS NULL`).get(input.eventKey);
        if (pruned?.session_id) {
          return {
            accepted: false, sessionId: String(pruned.session_id),
            conversationId: pruned.conversation_id ? String(pruned.conversation_id) : "",
            eventId: "", seq: 0,
          };
        }
        throw new Error("Ingress claim has no committed event");
      }

      const session = this.getOrCreateSession(input, parentSessionId);
      const lane = input.lane ?? session.lane;
      const principal = rawPrincipal(input.principal);
      const { medium, accountId, messageId, isBot } = principal;
      if (typeof principal.workspaceId !== "string") principal.workspaceId = undefined;
      if (typeof principal.isGuest !== "boolean") principal.isGuest = undefined;
      if (typeof principal.senderVerified !== "boolean") principal.senderVerified = undefined;
      principal.trustTier = cfg && isAdminPrincipal(cfg, principal) ? "trusted_operator"
        : (internalLanes.has(lane) && principal.medium !== "loggie") ? "internal" : "external_untrusted";

      const display = input.displayText ?? input.prompt;
      const event = this.insertEvent(session.sessionId, {
        kind: "user", role: "user", senderId: principal.userId, senderName: principal.userName,
        trustTier: principal.trustTier,
        idempotencyKey: input.eventKey, occurredAt: input.occurredAt,
        visibility: { display, attachments: input.attachments, isBot },
        payload: { text: display, prompt: input.prompt, images: input.images?.map(omittedImage), messageId, isBot, principal, lane,
          ...(input.suppressHumanIngress && { suppressHumanIngress: true }), internalWake: input.internalWake, ...(input.addressing && { addressing: input.addressing }) },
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
    return this.db.prepare(`UPDATE ingress_dispatches SET status = 'dispatched', run_id = ?, replay_blocked = COALESCE(replay_blocked, 0), updated_at = ?
      WHERE event_id = ? AND status = 'queued'`).run(runId, Date.now(), eventId).changes > 0;
  }

  replayBlocked(eventId: string) {
    return numberOrNull(this.db.prepare("SELECT replay_blocked FROM ingress_dispatches WHERE event_id = ?").get(eventId)?.replay_blocked);
  }

  markReplayBlocked(eventId: string, level: 1 | 2): void {
    if (!this.db.prepare(`UPDATE ingress_dispatches SET replay_blocked = MAX(COALESCE(replay_blocked, 0), ?)
      WHERE event_id = ? AND status = 'dispatched'`).run(level, eventId).changes) throw new Error("Ingress claim lost");
  }

  restorePreflightFence(eventId: string, previous: number): void {
    this.db.prepare(`UPDATE ingress_dispatches SET replay_blocked = ?
      WHERE event_id = ? AND status = 'dispatched' AND replay_blocked = 2`).run(previous, eventId);
  }

  hasNewerHumanClaim(sessionId: string, seq: number): boolean {
    return !!this.db.prepare(`SELECT 1 FROM ingress_dispatches d JOIN events e USING(event_id)
      WHERE d.session_id = ? AND d.seq > ? AND d.run_id IS NOT NULL
        AND COALESCE(json_extract(e.payload_json, '$.lane'), 'user') = 'user' AND ${humanIngressSql} LIMIT 1`).get(sessionId, seq);
  }

  /**
   * Durable turn retry (v0.0.22): return an interrupted ingress to `queued` so exactly one recovery replay can
   * claim it. Never touches a settled ingress, so a turn that did answer is never answered twice.
   */
  requeueIngressForRecovery(eventId: string): boolean {
    return this.db.prepare(`UPDATE ingress_dispatches SET status = 'queued', replay_blocked = NULLIF(replay_blocked, 0), updated_at = ?
      WHERE event_id = ? AND status IN ('interrupted', 'dispatched')`).run(Date.now(), eventId).changes > 0;
  }

  settleDeniedIngress(eventId: string): boolean {
    return this.db.prepare("UPDATE ingress_dispatches SET status = 'settled', updated_at = ? WHERE event_id = ? AND status = 'queued'")
      .run(Date.now(), eventId).changes > 0;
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

  turnReplyPlan(record: Pick<resilience.TurnRecoveryRecord, "eventId" | "sessionId">, conversationId: string | undefined,
    payload: { kind: string; text: string; native?: Record<string, unknown> }, runId?: string): resilience.EnqueuePendingDeliveryInput | undefined {
    const conversation = conversationId && this.getConversation(conversationId);
    if (!conversation || !conversation.nativeChannelId || conversation.medium === "cli") return;
    return {
      operationId: turnReplyOperationId(record.eventId), sessionId: record.sessionId, runId, eventId: record.eventId,
      medium: conversation.medium,
      target: { channelId: conversation.nativeChannelId, threadId: conversation.threadId, accountId: conversation.accountId },
      payload, now: Date.now(),
    };
  }

  sweepInterruptedOnBoot(policy = defaultConfig().runtime.interruptedTurns): { interruptedChildren: ChildRunRecord[] } {
    return this.write(() => {
      const now = Date.now();
      const interrupted = this.db.prepare(`UPDATE ingress_dispatches
        SET status = 'interrupted', interrupt_count = interrupt_count + 1, updated_at = ?
        WHERE status = 'dispatched'
        RETURNING event_id, session_id, conversation_id, seq, replay_blocked, interrupt_count`).all(now);
      const human = this.db.prepare(`SELECT json_array_length(e.payload_json, '$.images') AS inline_images
        FROM events e JOIN sessions s USING(session_id)
        WHERE e.event_id = ? AND s.status <> 'archived' AND COALESCE(json_extract(e.payload_json, '$.lane'), s.lane) = 'user'
          AND ${humanIngressSql}`);
      for (const row of interrupted) {
        const eventId = String(row.event_id);
        const sessionId = String(row.session_id);
        const recovery = this.getTurnRecovery(eventId);
        // A crash between scheduling a clean outage retry and unwinding its attempt leaves the retry in charge.
        if (recovery?.state === "pending") continue;
        const running = recovery?.state === "running";
        const over = policy.maxInterruptClaims > 0 && Number(row.interrupt_count) > policy.maxInterruptClaims;
        // A disabled restart policy still owes the existing durable retry its terminal notice.
        const ingress = (policy.enabled || running) && human.get(eventId);
        const canReplay = policy.enabled && !over && ingress && !ingress.inline_images;
        const notice = ingress && this.turnReplyPlan({ eventId, sessionId }, String(row.conversation_id),
          { kind: "turn_notice", text: over || running ? TURN_RETRY_FAILED_NOTICE : interruptedNotice });
        if (running) {
          // Only one queue can own the replay. A running retry already has its original admission.
          if (notice && canReplay && row.replay_blocked === 0) {
            this.db.prepare("UPDATE turn_recovery SET state = 'pending', next_at = ?, updated_at = ? WHERE event_id = ?").run(now, now, eventId);
            continue;
          }
          resilience.settleTurnRecovery(this.db, eventId, { state: "exhausted", reason: "daemon_restart", now });
        }
        if (!notice) continue;
        if (!running && canReplay && (row.replay_blocked === 0 || (row.replay_blocked === 1 && policy.resumeEffectfulPi))) {
          this.requeueIngressForRecovery(eventId);
        } else {
          resilience.enqueuePendingDelivery(this.db, notice);
        }
      }
      // A recovery claimed before dispatch has no matching transition. Keep the legacy conservative disposition.
      for (const record of resilience.recoverTurnRecoveriesOnBoot(this.db, now)) {
        // Replay can die between requeue and claim. Retire only that recovery's queued ingress.
        this.db.prepare("UPDATE ingress_dispatches SET status = 'interrupted', updated_at = ? WHERE event_id = ? AND status = 'queued'")
          .run(now, record.eventId);
        const admission = record.admission;
        if (!isRecord(admission) || admission.eligible !== true || typeof admission.conversationId !== "string") continue;
        const plan = this.turnReplyPlan(record, admission.conversationId, { kind: "turn_notice", text: TURN_RETRY_FAILED_NOTICE });
        if (plan) resilience.enqueuePendingDelivery(this.db, plan);
      }
      resilience.recoverPendingDeliveriesOnBoot(this.db, now);
      this.interruptCronRunsOnBoot(now);
      const interruptedChildren = ledger.interruptChildRuns(this.db, now);
      this.db.prepare("UPDATE outbound_intents SET status = 'unknown', updated_at = ? WHERE status = 'in_flight'").run(now);
      return { interruptedChildren };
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
    const searchableText = input.kind === "compaction" ? ""
      : input.searchableText ?? visibility.display ?? (typeof input.payload.text === "string" ? input.payload.text : "");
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

  /** Whether a runner other than `backend` holds a native handle on this session's current branch. */
  hasOtherBackendHandle(sessionId: string, backend: string): boolean {
    return this.db.prepare(`SELECT 1 FROM backend_handles h JOIN sessions s USING (session_id)
      WHERE h.session_id = ? AND h.backend <> ? AND h.native_handle_id IS NOT NULL AND h.rewrite_generation = s.rewrite_generation`)
      .get(sessionId, backend) !== undefined;
  }

  clearBackendHandle(sessionId: string, backend: string): void {
    this.updateBackendHandle(sessionId, backend, null);
  }

  /**
   * Wake context blocks a resumed session still replays, oldest first: those on its active branch since the last
   * compaction or kept by it (from its `firstKeptEntryId` on), strictly matching `principalKey`.
   * Callers must supply the turn's resolved replay key — never falls back to another speaker's blocks.
   */
  persistedWakeContext(sessionId: string, principalKey: string): string[] {
    if (!principalKey) return [];
    const rows = this.db.prepare(`WITH RECURSIVE tail(id, parent_id, entry_type, entry_seq) AS (
        SELECT e.entry_id, e.parent_entry_id, e.entry_type, e.entry_seq FROM pi_session_meta m
          JOIN pi_entries e ON e.session_id = m.session_id AND e.entry_id = m.active_leaf_id WHERE m.session_id = :sessionId
        UNION
        SELECT e.entry_id, e.parent_entry_id, e.entry_type, e.entry_seq FROM tail t
          CROSS JOIN pi_entries e INDEXED BY idx_pi_entries_parent ON e.session_id = :sessionId AND e.entry_id = t.parent_id
          WHERE t.parent_id IS NOT NULL AND COALESCE(t.entry_type, '') <> 'compaction'
      ), cut(parent_id, first_kept) AS (
        SELECT t.parent_id, json_extract(${PI_ENTRY_BODY}, '$.firstKeptEntryId') FROM tail t
          JOIN pi_entries e ON e.session_id = :sessionId AND e.entry_seq = t.entry_seq ${PI_BLOB_JOIN}
          WHERE t.entry_type = 'compaction'
      ), kept(id, parent_id, entry_type, entry_seq) AS (
        SELECT e.entry_id, e.parent_entry_id, e.entry_type, e.entry_seq FROM cut
          CROSS JOIN pi_entries e INDEXED BY idx_pi_entries_parent ON e.session_id = :sessionId AND e.entry_id = cut.parent_id
          WHERE cut.first_kept IS NOT NULL
        UNION
        SELECT e.entry_id, e.parent_entry_id, e.entry_type, e.entry_seq FROM kept k CROSS JOIN cut
          CROSS JOIN pi_entries e INDEXED BY idx_pi_entries_parent ON e.session_id = :sessionId AND e.entry_id = k.parent_id
          WHERE k.parent_id IS NOT NULL AND k.id <> cut.first_kept
      ), replayed AS (
        SELECT * FROM tail
        UNION ALL
        SELECT * FROM kept WHERE EXISTS (SELECT 1 FROM kept k JOIN cut ON k.id = cut.first_kept)
      ), wake AS (
        SELECT t.entry_seq, ${PI_ENTRY_BODY} AS body FROM replayed t
          JOIN pi_entries e ON e.session_id = :sessionId AND e.entry_seq = t.entry_seq ${PI_BLOB_JOIN}
          WHERE t.entry_type = 'custom_message' AND json_extract(${PI_ENTRY_BODY}, '$.customType') = 'ooda-context'
      )
      SELECT json_extract(body, '$.content') AS content, json_extract(body, '$.details.principalKey') AS key FROM wake ORDER BY entry_seq`)
      .all({ sessionId });
    return rows.flatMap(({ content, key }) => key === principalKey && typeof content === "string" ? [content] : []);
  }

  loadPiSession(sessionId: string, mode: "audit" | "resume" | "resume-full" | "ids" | "fork-base" = "audit") {
    const meta = this.db.prepare("SELECT header_json, active_leaf_id FROM pi_session_meta WHERE session_id = ?").get(sessionId);
    if (!meta) return null;
    const header = JSON.parse(String(meta.header_json)) as unknown;
    const forkBaseLeafId = header && typeof header === "object" && "forkBaseLeafId" in header && typeof header.forkBaseLeafId === "string"
      ? header.forkBaseLeafId : null;
    const activeLeafId = textOrNull(meta.active_leaf_id);
    if (mode === "resume") {
      return {
        header, activeLeafId, forkBaseLeafId,
        entries: activeLeafId === null ? [] : this.loadPiResumeTail(sessionId, activeLeafId),
      };
    }
    const leaf = mode === "fork-base" ? forkBaseLeafId : activeLeafId;
    // Walk only indexed parent lookups. Detached rows contribute IDs, not payloads.
    const chain = leaf !== null && (mode === "resume-full" || mode === "fork-base") ? piAncestry("VALUES (?)") : "";
    const included = mode === "audit" ? "1" : chain ? "e.entry_id IN branch" : "0";
    const rows = this.db.prepare(`${chain} SELECT e.entry_id, CASE WHEN ${included} THEN e.entry_json END AS entry,
      CASE WHEN ${included} THEN pb.body_json END AS body
      FROM pi_entries e ${PI_BLOB_JOIN} WHERE e.session_id = ? ORDER BY e.entry_seq`).all(...(chain ? [leaf, sessionId, sessionId] : [sessionId]));
    return {
      header, activeLeafId, forkBaseLeafId,
      entries: rows.map(({ entry, body, entry_id }) => entry === null
        ? { type: "custom", id: String(entry_id), parentId: null, timestamp: "", customType: "ooda-audit-id" }
        : piEntryFromRow(this.db, this.dbPath, String(entry), body === null ? null : String(body))),
    };
  }

  private loadPiResumeTail(sessionId: string, activeLeafId: string): unknown[] {
    type WalkNode = { id: string; parent_id: string | null; entry_type: string | null; entry_seq: number };
    const suffix = this.db.prepare(`
      WITH RECURSIVE tail(id, parent_id, entry_type, entry_seq) AS (
        SELECT entry_id, parent_entry_id, entry_type, entry_seq
        FROM pi_entries INDEXED BY idx_pi_entries_parent
        WHERE session_id = ? AND entry_id = ?
        UNION
        SELECT e.entry_id, e.parent_entry_id, e.entry_type, e.entry_seq
        FROM tail t
        CROSS JOIN pi_entries e INDEXED BY idx_pi_entries_parent ON e.session_id = ? AND e.entry_id = t.parent_id
        WHERE t.parent_id IS NOT NULL
          AND COALESCE(t.entry_type, '') <> 'compaction'
      )
      SELECT id, parent_id, entry_type, entry_seq FROM tail
    `).all(sessionId, activeLeafId, sessionId) as unknown as WalkNode[];
    if (!suffix.length) return [];

    const fetchEntriesBySeq = (seqs: Iterable<number>): Record<string, unknown>[] => {
      const sorted = [...new Set(seqs)].sort((a, b) => a - b);
      if (!sorted.length) return [];
      const rows = this.db.prepare(`
        SELECT e.entry_json AS entry, pb.body_json AS body
        FROM json_each(?) j
        CROSS JOIN pi_entries e ON e.session_id = ? AND e.entry_seq = j.value
        ${PI_BLOB_JOIN}
        ORDER BY e.entry_seq
      `).all(JSON.stringify(sorted), sessionId);
      return rows.map(({ entry, body }) =>
        piEntryFromRow(this.db, this.dbPath, String(entry), body === null ? null : String(body)) as Record<string, unknown>);
    };

    const compactionNode = suffix.find((node) => node.entry_type === "compaction");
    if (!compactionNode) {
      return fetchEntriesBySeq(suffix.map((node) => node.entry_seq));
    }

    const compactionRow = this.db.prepare(`
      SELECT e.entry_json AS entry, pb.body_json AS body
      FROM pi_entries e ${PI_BLOB_JOIN}
      WHERE e.session_id = ? AND e.entry_id = ?
    `).get(sessionId, compactionNode.id);
    if (!compactionRow) return [];
    const compactionEntry = piEntryFromRow(this.db, this.dbPath,
      String(compactionRow.entry),
      compactionRow.body === null ? null : String(compactionRow.body),
    ) as Record<string, unknown>;
    const firstKeptId = typeof compactionEntry.firstKeptEntryId === "string" ? compactionEntry.firstKeptEntryId : null;

    let tailNodes: WalkNode[] = suffix;
    let tailRootId = compactionNode.id;
    let preTailParentId: string | null = compactionNode.parent_id;

    if (firstKeptId && firstKeptId !== compactionNode.id && compactionNode.parent_id !== null) {
      const kept = this.db.prepare(`
        WITH RECURSIVE kept(id, parent_id, entry_type, entry_seq) AS (
          SELECT entry_id, parent_entry_id, entry_type, entry_seq
          FROM pi_entries INDEXED BY idx_pi_entries_parent
          WHERE session_id = ? AND entry_id = ?
          UNION
          SELECT e.entry_id, e.parent_entry_id, e.entry_type, e.entry_seq
          FROM kept k
          CROSS JOIN pi_entries e INDEXED BY idx_pi_entries_parent ON e.session_id = ? AND e.entry_id = k.parent_id
          WHERE k.parent_id IS NOT NULL
            AND k.id <> ?
        )
        SELECT id, parent_id, entry_type, entry_seq FROM kept
      `).all(sessionId, compactionNode.parent_id, sessionId, firstKeptId) as unknown as WalkNode[];
      const firstKeptNode = kept.find((node) => node.id === firstKeptId);
      if (firstKeptNode) {
        tailNodes = [...kept, ...suffix];
        tailRootId = firstKeptNode.id;
        preTailParentId = firstKeptNode.parent_id;
      }
    }

    const tailEntries = fetchEntriesBySeq(tailNodes.map((node) => node.entry_seq));
    if (preTailParentId === null) return tailEntries;

    // Preserve latest thinking_level_change and model_change / assistant model from before the tail
    // so Pi's getSessionContextSettings(path) matches full audit loads identically.
    let hasThinkingLevel = false;
    let hasModel = false;
    for (const entry of tailEntries) {
      if (!entry || typeof entry !== "object") continue;
      if (entry.type === "thinking_level_change") hasThinkingLevel = true;
      else if (entry.type === "model_change") hasModel = true;
      else if (entry.type === "message" && entry.message && typeof entry.message === "object"
        && (entry.message as Record<string, unknown>).role === "assistant") {
        hasModel = true;
      }
    }

    const prefixItems: Array<{ seq: number; entry: Record<string, unknown> }> = [];
    if (!hasThinkingLevel && this.db.prepare(
      "SELECT 1 FROM pi_entries WHERE session_id = ? AND entry_type = 'thinking_level_change' LIMIT 1",
    ).get(sessionId)) {
      const row = this.db.prepare(`
        WITH RECURSIVE walk(id, parent_id, entry_type, entry_seq) AS (
          SELECT entry_id, parent_entry_id, entry_type, entry_seq
          FROM pi_entries INDEXED BY idx_pi_entries_parent
          WHERE session_id = ? AND entry_id = ?
          UNION
          SELECT e.entry_id, e.parent_entry_id, e.entry_type, e.entry_seq
          FROM walk w
          CROSS JOIN pi_entries e INDEXED BY idx_pi_entries_parent ON e.session_id = ? AND e.entry_id = w.parent_id
          WHERE w.parent_id IS NOT NULL
            AND COALESCE(w.entry_type, '') <> 'thinking_level_change'
        )
        SELECT w.entry_seq, e.entry_json AS entry, pb.body_json AS body
        FROM walk w
        CROSS JOIN pi_entries e ON e.session_id = ? AND e.entry_id = w.id
        ${PI_BLOB_JOIN}
        WHERE w.entry_type = 'thinking_level_change'
        LIMIT 1
      `).get(sessionId, preTailParentId, sessionId, sessionId);
      if (row) {
        prefixItems.push({
          seq: Number(row.entry_seq),
          entry: piEntryFromRow(this.db, this.dbPath, String(row.entry), row.body === null ? null : String(row.body)) as Record<string, unknown>,
        });
      }
    }

    if (!hasModel) {
      const row = this.db.prepare(`
        WITH RECURSIVE walk(id, parent_id, entry_type, entry_seq, is_model) AS (
          SELECT e.entry_id, e.parent_entry_id, e.entry_type, e.entry_seq,
            CASE
              WHEN e.entry_type = 'model_change' THEN 1
              WHEN e.entry_type = 'message' AND json_valid(${PI_ENTRY_BODY})
                AND json_extract(${PI_ENTRY_BODY}, '$.message.role') = 'assistant' THEN 1
              ELSE 0
            END
          FROM pi_entries e ${PI_BLOB_JOIN}
          WHERE e.session_id = ? AND e.entry_id = ?
          UNION
          SELECT e.entry_id, e.parent_entry_id, e.entry_type, e.entry_seq,
            CASE
              WHEN e.entry_type = 'model_change' THEN 1
              WHEN e.entry_type = 'message' AND json_valid(${PI_ENTRY_BODY})
                AND json_extract(${PI_ENTRY_BODY}, '$.message.role') = 'assistant' THEN 1
              ELSE 0
            END
          FROM walk w
          CROSS JOIN pi_entries e ON e.session_id = ? AND e.entry_id = w.parent_id
          ${PI_BLOB_JOIN}
          WHERE w.parent_id IS NOT NULL AND w.is_model = 0
        )
        SELECT w.entry_seq, e.entry_json AS entry, pb.body_json AS body
        FROM walk w
        CROSS JOIN pi_entries e ON e.session_id = ? AND e.entry_id = w.id
        ${PI_BLOB_JOIN}
        WHERE w.is_model = 1
        LIMIT 1
      `).get(sessionId, preTailParentId, sessionId, sessionId);
      if (row) {
        const parsed = piEntryFromRow(this.db, this.dbPath, String(row.entry), row.body === null ? null : String(row.body)) as Record<string, unknown>;
        if (parsed.type === "model_change") {
          prefixItems.push({ seq: Number(row.entry_seq), entry: parsed });
        } else if (parsed.type === "message" && parsed.message && typeof parsed.message === "object") {
          const msg = parsed.message as Record<string, unknown>;
          prefixItems.push({
            seq: Number(row.entry_seq),
            entry: {
              type: "model_change",
              id: parsed.id,
              parentId: null,
              timestamp: typeof parsed.timestamp === "string" ? parsed.timestamp : "",
              provider: msg.provider,
              modelId: msg.model,
            },
          });
        }
      }
    }

    prefixItems.sort((a, b) => a.seq - b.seq);
    let prevId: string | null = null;
    const prefixEntries: Record<string, unknown>[] = [];
    for (const item of prefixItems) {
      prefixEntries.push({ ...item.entry, parentId: prevId });
      prevId = String(item.entry.id);
    }
    const reParentedTail = tailEntries.map((entry) =>
      entry.id === tailRootId ? { ...entry, parentId: prevId } : entry);
    return [...prefixEntries, ...reParentedTail];
  }

  private copyPiFork(parentSessionId: string, child: SessionInput, { leafId, prompt, tools }: PiFork, onCommit?: (fn: () => void) => void) {
    const ancestry = piAncestry("VALUES (?)");
    const parent = this.db.prepare(`${ancestry}
      SELECT m.header_json FROM pi_session_meta m
      WHERE m.session_id = ? AND EXISTS (
        SELECT 1 FROM branch b
        JOIN pi_entries e ON e.session_id = m.session_id AND e.entry_id = b.id
        WHERE e.parent_entry_id IS NULL
          AND json_valid(e.entry_json)
          AND json_type(e.entry_json, '$.parentId') = 'null'
      )`)
      .get(leafId, parentSessionId, parentSessionId);
    if (!parent) return null;

    const session = this.getOrCreateSession(child, parentSessionId);
    const childSessionId = session.sessionId;
    this.db.prepare(`INSERT INTO pi_session_meta (session_id, header_json, active_leaf_id, updated_at)
      VALUES (?, json_set(?, '$.id', ?, '$.forked', json('true'), '$.forkBaseLeafId', ?, '$.oodaForkPrompt', json(?),
        '$.oodaForkTools', json(?)), NULL, ?)`)
      .run(childSessionId, parent.header_json, childSessionId, leafId, JSON.stringify(prompt ?? null), JSON.stringify(tools ?? null), Date.now());
    onCommit?.(() => this.knownPiMeta.add(childSessionId));
    // Retain audit bytes and compaction anchors, stripping the parent wake payloads.
    // A copied body shares the parent's blob row instead of duplicating it.
    this.db.prepare(`${ancestry}, copied AS (
      SELECT e.entry_seq, e.entry_id, e.entry_json, e.blob_hash, e.parent_entry_id, e.entry_type, ${PI_ENTRY_BODY} AS body,
        json_extract(${PI_ENTRY_BODY}, '$.oodaInternalWake') = 1 OR (json_extract(${PI_ENTRY_BODY}, '$.type') = 'custom_message'
          AND json_extract(${PI_ENTRY_BODY}, '$.customType') = 'ooda-context') AS wake
      FROM branch b JOIN pi_entries e ON e.session_id = ? AND e.entry_id = b.id ${PI_BLOB_JOIN})
      INSERT INTO pi_entries (session_id, entry_seq, entry_id, entry_json, blob_hash, parent_entry_id, entry_type)
      SELECT ?, entry_seq, entry_id, CASE WHEN wake
        THEN json_object('type', 'custom', 'id', entry_id, 'parentId', parent_entry_id,
          'timestamp', json_extract(entry_json, '$.timestamp'),
          'customType', COALESCE(json_extract(body, '$.customType'), 'ooda-internal-wake'))
        ELSE entry_json END,
        CASE WHEN wake THEN NULL ELSE blob_hash END,
        parent_entry_id,
        CASE WHEN wake THEN 'custom' ELSE entry_type END
      FROM copied`).run(leafId, parentSessionId, parentSessionId, childSessionId);
    this.db.prepare("UPDATE pi_session_meta SET active_leaf_id = ? WHERE session_id = ?").run(leafId, childSessionId);
    this.updateBackendHandle(childSessionId, "pi", childSessionId, 0);
    return session;
  }

  /** A fork inherits its parent's notebook up to the fork point, so it never re-scribes turns the parent already logged. */
  private cloneNotebook(parentSessionId: string, childSessionId: string, objective: string): void {
    const meta = this.notebookMeta(parentSessionId);
    if (!meta || this.notebookMeta(childSessionId)) return;
    const onBranch = this.db.prepare("SELECT 1 FROM pi_entries WHERE session_id = ? AND entry_id = ?");
    const entries = this.notebookEntries(parentSessionId).filter(({ entry_id }) => onBranch.get(childSessionId, entry_id));
    const digested = entries.some(({ turn_no, entry_seq }) => turn_no === meta.digest_through_turn && entry_seq === meta.digest_through_seq);
    this.saveNotebookMeta(childSessionId, {
      ...meta, cache_key: randomUUID(), objective: maskSecretText(objective.trim()) || meta.objective,
      ...(!digested && { digest_text: "", digest_through_seq: 0, digest_through_turn: 0, digest_tokens: 0 }),
    });
    for (const entry of entries) this.saveNotebookEntry(childSessionId, entry);
  }

  /**
   * The session whose exact prompt prefix a Pi fork replays: walk up through forked children (copyPiFork) to the
   * first non-forked ancestor. A non-forked session is its own root.
   */
  piForkRoot(sessionId: string): string {
    const step = this.db.prepare(`SELECT s.parent_session_id AS parent FROM sessions s
      JOIN pi_session_meta m ON m.session_id = s.session_id
      WHERE s.session_id = ? AND json_extract(m.header_json, '$.forked') = 1`);
    const seen = new Set<string>();
    let current = sessionId;
    while (!seen.has(current)) {
      seen.add(current);
      const parent = textOrNull(step.get(current)?.parent);
      if (!parent) break;
      current = parent;
    }
    return current;
  }

  getPiForkPrompt(sessionId: string): PromptSnapshot | undefined {
    const row = this.db.prepare("SELECT json_extract(header_json, '$.oodaForkPrompt') AS prompt FROM pi_session_meta WHERE session_id = ?")
      .get(sessionId);
    if (typeof row?.prompt !== "string") return undefined;
    const parsed = JSON.parse(row.prompt) as PromptSnapshot & { text?: string; additions?: readonly string[] };
    if (typeof parsed.prefix === "string") return parsed;
    // Upgrade legacy fork rows persisted before PromptSnapshot separated prefix from overlays.
    if (typeof parsed.text === "string") {
      return { prefix: parsed.text, bootstrapPaths: parsed.bootstrapPaths, staticAdditions: parsed.additions };
    }
    return undefined;
  }

  /** A forked worker's re-declared parent tool surface (see `ForkToolSurface`), kept for its resumed turns. */
  getPiForkTools(sessionId: string): ForkToolSurface | undefined {
    const row = this.db.prepare("SELECT json_extract(header_json, '$.oodaForkTools') AS tools FROM pi_session_meta WHERE session_id = ?")
      .get(sessionId);
    return typeof row?.tools === "string" ? JSON.parse(row.tools) as ForkToolSurface : undefined;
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
      if (forked) this.cloneNotebook(run.parentSessionId, session.sessionId, fork?.objective ?? bound?.objective ?? run.task);
      const child = { ...inserted, ...(bound && { objectiveId: bound.objectiveId }) };
      return { session, child, forked: !!forked, objective: bound };
    });
  }

  /** A tracked assignment and its decision request commit together. */
  finishChildRun(run: ChildRunRecord, opts?: Parameters<typeof objectives.recordDirectedRunEnded>[3]) {
    return this.write(() => {
      const child = this.upsertChildRun(run);
      const updated = child.objectiveId ? objectives.recordDirectedRunEnded(this.db, child, child.endedAt ?? Date.now(), opts) : null;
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
    const insert = this.db.prepare(`INSERT INTO pi_entries
      (session_id, entry_seq, entry_id, entry_json, blob_hash, parent_entry_id, entry_type)
      VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(session_id, entry_id) DO NOTHING`);
    const findExisting = this.db.prepare(`SELECT e.entry_json, pb.body_json FROM pi_entries e ${PI_BLOB_JOIN}
      WHERE e.session_id = ? AND e.entry_id = ?`);
    // A retry can cross storage formats. Compare the reconstructed entry, including the nested system timestamp.
    const assertSameExisting = (entry: { id: string }) => {
      const existing = findExisting.get(sessionId, entry.id);
      if (!existing) return;
      const stored = piEntryFromRow(this.db, this.dbPath, String(existing.entry_json), textOrNull(existing.body_json));
      if (!isDeepStrictEqual(stored, JSON.parse(JSON.stringify(entry)))) {
        throw new Error(`Pi entry ID collision on ${entry.id} in session ${sessionId}`);
      }
    };
    const insertBlob = this.db.prepare("INSERT INTO pi_entry_blobs (sha256, body_json) VALUES (?, ?) ON CONFLICT(sha256) DO NOTHING");
    for (const entry of entries) {
      const record = entry as unknown as Record<string, unknown>;
      const parentEntryId = typeof record.parentId === "string" ? record.parentId : null;
      const entryType = typeof record.type === "string" ? record.type : null;
      const { id: _id, parentId: _parentId, timestamp: _timestamp, ...content } = record;
      const assets = storePiAssets(this.db, this.dbPath, content);
      const message = content.message;
      const system = message && typeof message === "object" && "role" in message && message.role === "system";
      const json = assets.size || system ? undefined : JSON.stringify(entry);
      if (json && Buffer.byteLength(json) < PI_BLOB_MIN_BYTES) {
        if (insert.run(sessionId, nextSeq, entry.id, json, null, parentEntryId, entryType).changes) nextSeq++;
        else assertSameExisting(entry);
        continue;
      }
      // Fork copies and repeated prompt snapshots share content but not id/parentId/timestamp: hash and store the
      // content once, and keep the per-entry fields in a body-free `custom` stub that ancestry walks still parse.
      let messageTimestamp: unknown;
      if (system && "timestamp" in message) {
        const { timestamp, ...rest } = message;
        messageTimestamp = timestamp;
        content.message = rest;
      }
      const body = JSON.stringify(content);
      const hash = createHash("sha256").update(body).digest("hex");
      const stub = JSON.stringify({ type: "custom", ...piEntryMeta(record), customType: "ooda-pi-blob", messageTimestamp, assets: assets.size || undefined });
      if (!insert.run(sessionId, nextSeq, entry.id, stub, hash, parentEntryId, entryType).changes) {
        assertSameExisting(entry);
        continue;
      }
      insertBlob.run(hash, body);
      for (const asset of assets) {
        this.db.prepare("INSERT OR IGNORE INTO pi_blob_assets(blob_hash, asset_hash) VALUES (?, ?)").run(hash, asset);
      }
      nextSeq++;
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
      if (req.preserveOnShutdown?.()) return;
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
      const completion = req.completion;
      if (!completion || aborted) return;
      const { reply, state = "pending", idempotent } = completion.plan(result);
      if (reply) {
        const { created } = resilience.enqueuePendingDelivery(this.db, reply, state);
        // The plugin may post as soon as T1 returns. A lost acknowledgement must not cause a second post.
        if (created && state === "delivering" && !idempotent) {
          const { operationId, sessionId, runId, medium, target } = reply;
          this.upsertOutboundIntent({ operationId, sessionId, runId, medium, target, status: "in_flight" });
        }
      }
      if (completion.recoveryEventId) {
        resilience.settleTurnRecovery(this.db, completion.recoveryEventId, { state: "settled", now: Date.now() });
      }
      const { director, onCommitted } = completion;
      if (director) this.finishDirectorTurn(director.itemIds, director.runIds);
      if (onCommitted) onCommit(() => {
        try { onCommitted(reply && { operationId: reply.operationId, state }); }
        catch (err) { console.warn("[turn completion]", errorMessage(err)); }
      });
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
    // Persist the platform effect first. A failed mirror can be retried without resending.
    const row = this.upsertOutboundIntent(intent);
    if (intent.status === "committed") this.mirrorOutboundIntent(intent, row);
  }

  private mirrorOutboundIntent(intent: OutboundIntent, row: Record<string, unknown>): void {
    try {
      const write = outboundDelivery(row.platform_receipt_json);
      if (write.action !== "post" && write.action !== "send" && write.action !== "upload") return;
      const { operationId, sessionId, medium, target } = intent;
      const conversation = this.findConversationByRoute(medium, target.accountId, target.channelId, target.threadId);
      if (!conversation) return;
      const root = this.getLatestActiveRootSessionForConversation(conversation.conversationId);
      if (!root || root.sessionId === sessionId) return;
      const actor = this.getSessionById(sessionId)?.lane ?? "background";
      const file = write.fileName ? ` ${JSON.stringify(write.fileName)}` : "";
      const text = `[${actor} session ${sessionId}, run ${row.run_id ?? "unknown"}: ${write.action}${file} ${write.hasText ? "with" : "without"} text.]`;
      this.write((committed) => this.insertConversationReceipt(root, `outbound:${operationId}`, text,
        { source: "outbound", operationId }, committed));
    } catch (err) {
      console.warn("[outbound] could not mirror committed delivery", { operationId: intent.operationId, error: errorMessage(err) });
    }
  }

  /** T2. The envelope receipt and transport state always advance together. */
  settleReply(input: Parameters<NonNullable<OodaHostContext["settleReply"]>>[0],
    retry: OodaConfig["runtime"]["deliveryRetry"], route?: Pick<OutboundIntent, "medium" | "target">, ambiguous = false): void {
    this.write((_, onCommit) => {
      const { operationId, outcome, messageId, externalId, error } = input;
      const delivery = this.getPendingDelivery(operationId);
      if (delivery?.state !== "delivering") return;
      const { sessionId, runId, attempts, createdAt, payload } = delivery;
      const { medium, target } = route ?? delivery;
      const retract = isRecord(payload) && payload.kind === "turn_retract";
      const intent: OutboundIntent = {
        operationId, sessionId, runId, medium, target,
        status: outcome === "delivered" ? "committed" : ambiguous || outcome === "unknown" ? "unknown" : "failed",
        ...(outcome === "delivered" && { platformReceipt: { action: retract ? "delete" : "send", hasText: !retract, messageId, externalId } }),
      };
      const row = this.upsertOutboundIntent(intent);
      if (intent.status === "committed") onCommit(() => this.mirrorOutboundIntent(intent, row));
      const now = Date.now();
      const spent = (retry.maxAttempts > 0 && attempts >= retry.maxAttempts)
        || (retry.maxAgeSec > 0 && now - createdAt >= retry.maxAgeSec * 1000);
      let state: "pending" | "delivered" | "failed" | "unknown";
      if (row.status === "committed") state = "delivered";
      else if (outcome !== "retry") state = outcome;
      else if (!spent) state = "pending";
      else state = this.hasDeliveryEffects(operationId) ? "unknown" : "failed";
      const next = state === "pending" ? now + resilience.transportRetryDelayMs(attempts - 1, retry) : null;
      resilience.settlePendingDelivery(this.db, operationId, state, next, { now, error });
    });
  }

  /** The binary range [id + ":", id + ";") covers exactly the colon-delimited children, using the operation ID index. */
  hasDeliveryEffects(operationId: string): boolean {
    return !!this.db.prepare(`SELECT 1 FROM outbound_intents WHERE status IN ('committed', 'in_flight', 'unknown')
      AND (operation_id = ? OR (operation_id >= ? AND operation_id < ?)) LIMIT 1`)
      .get(operationId, operationId + ":", operationId + ";");
  }

  private upsertOutboundIntent(intent: OutboundIntent) {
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
        AND (outbound_intents.run_id IS NULL OR excluded.run_id IS NULL OR outbound_intents.run_id = excluded.run_id)
      RETURNING run_id, status, platform_receipt_json`)
      .get({ status: intent.status, at, receipt: intent.platformReceipt == null ? null : JSON.stringify(intent.platformReceipt) },
        intent.operationId, intent.sessionId, intent.runId ?? null, intent.medium, JSON.stringify(intent.target));
    if (!updated) throw new Error(`Outbound operation ID has a conflicting session, medium, target, or run ID: ${intent.operationId}`);
    return updated;
  }

  getOutboundIntent(operationId: string): {
    operationId: string;
    sessionId: string;
    runId: string | null;
    medium: string;
    target: MediumDeliveryTarget;
    status: OutboundIntent["status"];
    createdAt: number;
    updatedAt: number;
    committedAt: number | null;
  } | null {
    const row = this.db.prepare("SELECT * FROM outbound_intents WHERE operation_id = ?").get(operationId);
    if (!row) return null;
    return {
      operationId: String(row.operation_id),
      sessionId: String(row.session_id),
      runId: textOrNull(row.run_id),
      medium: String(row.medium),
      target: JSON.parse(String(row.target_json)) as MediumDeliveryTarget,
      status: String(row.status) as OutboundIntent["status"],
      createdAt: Number(row.created_at),
      updatedAt: Number(row.updated_at),
      committedAt: numberOrNull(row.committed_at),
    };
  }

  hasSurvivingOutboundDelivery(sessionId: string, runId: string, medium: string, target: MediumDeliveryTarget): boolean {
    return this.listSurvivingOutboundDeliveries(sessionId, runId, medium, target).length > 0;
  }

  hasSurvivingAnswerDelivery(sessionId: string, runId: string, medium: string, target: MediumDeliveryTarget): boolean {
    return this.listSurvivingOutboundDeliveries(sessionId, runId, medium, target).some(({ hasText }) => hasText);
  }

  listSurvivingOutboundDeliveries(sessionId: string, runId: string, medium: string, target: MediumDeliveryTarget) {
    // A matching delete wins unless both commit clocks prove that the post came later.
    return this.db.prepare(`SELECT post.platform_receipt_json FROM outbound_intents AS post
      WHERE post.session_id = ? AND post.run_id = ? AND post.medium = ? AND post.status = 'committed'
        AND (post.platform_receipt_json IS NULL OR (json_valid(post.platform_receipt_json)
          AND (json_extract(post.platform_receipt_json, '$.action') IS NULL
            OR json_extract(post.platform_receipt_json, '$.action') IN ('post', 'send', 'upload'))))
        AND json_extract(post.target_json, '$.channelId') = ?
        AND json_extract(post.target_json, '$.threadId') IS ?
        AND json_extract(post.target_json, '$.accountId') IS ?
        AND NOT EXISTS (
          SELECT 1 FROM outbound_intents AS deleted
          WHERE deleted.medium = post.medium AND deleted.status = 'committed'
            AND (post.committed_at IS NULL OR deleted.committed_at IS NULL OR deleted.committed_at >= post.committed_at)
            AND CASE WHEN json_valid(deleted.platform_receipt_json) THEN json_extract(deleted.platform_receipt_json, '$.action') = 'delete' ELSE 0 END
            AND CASE WHEN json_valid(deleted.platform_receipt_json) THEN ${receiptIdentitySql("deleted.platform_receipt_json")} END = CASE WHEN json_valid(post.platform_receipt_json) THEN ${receiptIdentitySql("post.platform_receipt_json")} END
            AND json_extract(deleted.target_json, '$.channelId') = json_extract(post.target_json, '$.channelId')
            AND json_extract(deleted.target_json, '$.accountId') IS json_extract(post.target_json, '$.accountId')
            AND (json_extract(deleted.target_json, '$.threadId') IS NULL
              OR json_extract(deleted.target_json, '$.threadId') IS json_extract(post.target_json, '$.threadId'))
        ) ORDER BY post.committed_at, post.rowid`)
      .all(sessionId, runId, medium, target.channelId, target.threadId ?? null, target.accountId ?? null)
      .map((row) => outboundDelivery(row.platform_receipt_json));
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
      skip_if_scratch_empty: job.skipIfScratchEmpty == null ? null : Number(job.skipIfScratchEmpty),
      trigger_script: job.triggerScript ?? null,
      trigger_on_error: job.triggerOnError ?? null,
      trigger_state_json: job.triggerState == null ? null : JSON.stringify(job.triggerState),
      timeout_sec: job.timeoutSec ?? null,
      no_output_timeout_sec: job.noOutputTimeoutSec ?? null,
      output_max_bytes: job.outputMaxBytes ?? null,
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
          skip_if_scratch_empty = excluded.skip_if_scratch_empty,
          trigger_script = excluded.trigger_script,
          trigger_on_error = excluded.trigger_on_error,
          trigger_state_json = excluded.trigger_state_json,
          timeout_sec = excluded.timeout_sec,
          no_output_timeout_sec = excluded.no_output_timeout_sec,
          output_max_bytes = excluded.output_max_bytes,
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
   * setting `next_run_at = NULL`, so a failed one-shot still captures a failure objective.
   */
  claimCronSlot(job: CronJobInstance, run: CronRunRecord, nextRunAt: number | null, notice?: CronFailure): boolean {
    return this.write(() => {
      const claimed = this.db.prepare(`UPDATE cron_jobs SET next_run_at = ?, updated_at = ?
        WHERE id = ? AND instance_id = ? AND enabled = 1 AND next_run_at = ? AND next_run_at <= ?
          AND schedule_kind = ? AND schedule_expr = ? AND timezone = ?`)
        .run(job.scheduleKind === "at" ? null : nextRunAt, run.startedAt, job.id, job.instanceId, job.nextRunAt, run.startedAt,
          job.scheduleKind, job.scheduleExpr, job.timezone);
      if (!claimed.changes) return false;
      this.recordCronRun(run, job.instanceId);
      if (job.scheduleKind === "at") {
        this.db.prepare("UPDATE cron_runs SET claim_context_json = ? WHERE id = ?")
          .run(JSON.stringify({ v: 1, slotAt: job.nextRunAt, notice: notice ?? null }), run.id);
      }
      return true;
    });
  }

  /** Commit the run and any notification for its still-enabled job incarnation together. */
  settleCronRun(run: CronRunRecord, job: CronJobInstance, opts: {
    skip?: { from: number; to: number | null };
    /** Re-arm a one-shot whose claimed slot was paused (shutdown/maintenance), unless the job changed since the claim. */
    rearm?: number;
    failure?: CronFailure;
  } = {}): void {
    this.write(() => {
      this.recordCronRun(run, job.instanceId);
      this.db.prepare("UPDATE cron_jobs SET last_run_at = ?, last_status = ?, last_error = ? WHERE id = ? AND instance_id = ?")
        .run(run.startedAt, run.status, run.error, job.id, job.instanceId);
      const { skip } = opts;
      if (skip && job.scheduleKind !== "at") this.db.prepare(`UPDATE cron_jobs SET next_run_at = ?
        WHERE id = ? AND instance_id = ? AND enabled = 1 AND next_run_at = ? AND schedule_kind <> 'at'
          AND schedule_kind = ? AND schedule_expr = ? AND timezone = ?`)
        .run(skip.to, job.id, job.instanceId, skip.from, job.scheduleKind, job.scheduleExpr, job.timezone);
      if (opts.rearm !== undefined && job.scheduleKind === "at") this.db.prepare(`UPDATE cron_jobs SET next_run_at = ?
        WHERE id = ? AND instance_id = ? AND enabled = 1 AND next_run_at IS NULL AND schedule_kind = 'at' AND updated_at = ?`)
        .run(opts.rearm, job.id, job.instanceId, job.updatedAt);
      // The flag survives inbox pruning and job edits. A fail-open trigger error is still a failure.
      if (run.status === "ok" && run.error === null) {
        this.db.prepare("UPDATE cron_jobs SET failure_notified = 0 WHERE id = ? AND instance_id = ? AND failure_notified = 1")
          .run(job.id, job.instanceId);
      } else if (opts.failure) {
        this.notifyCronFailure(job.id, job.instanceId, opts.failure);
      }
    });
  }

  private notifyCronFailure(jobId: string, instanceId: string, failure: CronFailure) {
    // Builtin heartbeats have no cron_jobs row. Only a pending notice suppresses another one.
    const first = jobId === HEARTBEAT_CRON_ID ? failure.defaultMode !== "off"
      : this.db.prepare(`UPDATE cron_jobs SET failure_notified = 1
        WHERE id = ? AND instance_id = ? AND enabled = 1 AND failure_notified = 0 AND COALESCE(objective_mode, ?) <> 'off'`)
        .run(jobId, instanceId, failure.defaultMode).changes > 0;
    // A previous incident may still be awaiting its first Mouth turn.
    if (first && !this.db.prepare(`SELECT 1 FROM inbox WHERE done_at IS NULL AND kind = 'cron_result'
      AND json_extract(payload_json, '$.jobId') = ? AND json_extract(payload_json, '$.jobInstanceId') = ? LIMIT 1`)
      .get(jobId, instanceId)) inbox.enqueueInboxItem(this.db, failure.item);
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
    const claims = this.db.prepare(`SELECT r.id, r.job_id, r.job_instance_id, r.claim_context_json
      FROM cron_runs r JOIN cron_jobs j ON j.id = r.job_id AND j.instance_id = r.job_instance_id
      WHERE r.status = 'running' AND j.updated_at = r.started_at AND j.enabled = 1
        AND j.schedule_kind = 'at' AND j.next_run_at IS NULL AND r.claim_context_json IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM pending_deliveries WHERE operation_id = 'cron:' || r.id)`).all();
    for (const row of claims) {
      const context = parseJsonOrNull(row.claim_context_json);
      if (!isRecord(context) || context.v !== 1 || typeof context.slotAt !== "number" || !isRecord(context.notice)) continue;
      const { item, defaultMode } = context.notice;
      if (!isRecord(item) || item.kind !== "cron_result" || item.eventKey !== `cron_result:${row.id}`
        || typeof item.conversationId !== "string" || !isRecord(item.payload) || item.payload.jobInstanceId !== row.job_instance_id
        || item.payload.jobId !== row.job_id || (defaultMode !== "off" && defaultMode !== "on_failure")) continue;
      this.notifyCronFailure(String(row.job_id), String(row.job_instance_id), {
        defaultMode,
        item: { kind: item.kind, conversationId: item.conversationId, eventKey: item.eventKey, payload: item.payload, now, dueAt: now },
      });
    }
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
    return queryCronRuns(this.db, scope, limit, this.migrated);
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
    opts?: { parentSessionId?: string }) {
    const entry = ledger.resolveLedgerEntry(this.db, runId, resolution, note, opts);
    return entry ? ledger.resolutionReceipt(entry) : null;
  }

  listOrchestratorLedger(opts?: ledger.LedgerOptions) { return ledger.listOrchestratorLedger(this.db, opts); }
  static readOrchestratorLedger(dbPath: string, opts?: ledger.LedgerOptions) {
    const db = openReadOnly(dbPath);
    try { return ledger.readOrchestratorLedger(db, opts); }
    finally { db.close(); }
  }
  countUnresolvedOrchestrators() { return ledger.countUnresolvedOrchestrators(this.db); }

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
  isRequestAmended(objectiveId: string) { return objectives.isRequestAmended(this.db, objectiveId); }
  listObjectiveNotes(objectiveId: string, limit = 0) { return objectives.listObjectiveNotes(this.db, objectiveId, limit); }
  listObjectiveConversations(objectiveId: string) { return objectives.listObjectiveConversations(this.db, objectiveId); }
  listLinkedObjectiveIdsForConversation(conversationId: string) {
    return objectives.listLinkedObjectiveIdsForConversation(this.db, conversationId);
  }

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
  /** Idempotent handoff from older writers, including a crash between a child commit and its wake. `askUndecided` also asks
   * Mouth about every goal left open with nothing running. */
  reconcileOnStartup(now = Date.now(), except: readonly number[] = [], askUndecided = true) {
    this.write(() => {
      inbox.releaseClaimedInbox(this.db, { except });
      for (const run of ledger.listOrchestratorLedger(this.db, { unresolvedOnly: true })) {
        if (run.status === "running") continue;
        const goal = run.objectiveId ? this.getObjective(run.objectiveId) : null;
        if (goal?.status === "achieved" || goal?.status === "cancelled") {
          ledger.resolveLedgerEntry(this.db, run.runId, goal.status === "cancelled" ? "dismissed" : "resolved", "Objective closed");
          continue;
        }
        if (run.wakeDelivered && (goal?.status !== "open" || goal.parkedAt !== null)) {
          ledger.resolveLedgerEntry(this.db, run.runId, "resolved", "Previously delivered");
          continue;
        }
        if (goal && !objectives.isActiveObjective(goal)) continue;
        const parent = this.getSessionById(run.parentSessionId);
        if (!parent) continue;
        const siblings = goal && run.assignmentGroupId ? this.listObjectiveRuns(goal.objectiveId, run.assignmentGroupId) : [run];
        inbox.enqueueRunEnded(this.db, run, siblings, parent.conversationId, now);
      }
      objectives.enqueueScheduledChecks(this.db, now);
      inbox.settleIdleCheckIns(this.db, now);
      if (askUndecided) for (const goal of this.listUndecidedObjectives()) {
        inbox.enqueueInboxItem(this.db, { conversationId: goal.originConversationId, kind: "stall",
          eventKey: `recovery:${goal.objectiveId}:${now}`, objectiveId: goal.objectiveId, dueAt: now, now,
          payload: { reason: "The service restarted while this goal had no recorded decision" } });
      }
    });
  }

  // --- Mouth's inbox (see ./inbox.ts) ---
  commitDirectorTurn(ids: number[], runIds: string[], reply?: resilience.EnqueuePendingDeliveryInput) {
    this.write(() => {
      // The immediate sender owns the row until it settles. Boot reclaims it if the daemon dies.
      if (reply) resilience.enqueuePendingDelivery(this.db, reply, "delivering");
      this.finishDirectorTurn(ids, runIds);
    });
  }

  private finishDirectorTurn(ids: number[], runIds: string[]) {
    const now = Date.now();
    inbox.markInboxDone(this.db, ids, now);
    objectives.rearmCheckIns(this.db, ids, now);
    // The turn may already have retried or dismissed some of these assignments.
    if (runIds.length) this.db.prepare(`UPDATE child_runs SET resolution = 'resolved', resolution_note = 'Handled by Mouth', resolved_at = ?
      WHERE resolution IS NULL AND run_id IN (SELECT value FROM json_each(?)) AND ${ledger.LEDGER_SCOPE_SQL}`).run(now, JSON.stringify(runIds));
  }

  enqueueInboxItem(item: inbox.InboxInput) { return this.write(() => inbox.enqueueInboxItem(this.db, item)); }
  listDueInboxItems(now = Date.now(), conversationId?: string) { return inbox.listDueInboxItems(this.db, now, conversationId); }
  claimDueInboxForConversation(conversationId: string, now = Date.now(), accept?: (item: InboxItem) => boolean) {
    return this.write(() => inbox.claimDueInboxForConversation(this.db, conversationId, now, accept));
  }
  markInboxDone(ids: readonly number[], now = Date.now()) { return this.write(() => inbox.markInboxDone(this.db, ids, now)); }
  deferInbox(ids: readonly number[], dueAt: number) { this.write(() => inbox.deferInbox(this.db, ids, dueAt)); }
  releaseClaimedInbox(opts?: Parameters<typeof inbox.releaseClaimedInbox>[1]) { return this.write(() => inbox.releaseClaimedInbox(this.db, opts)); }
  armDeadline(objective: ObjectiveRecord, now = Date.now()) { this.write(() => inbox.armDeadline(this.db, objective, now)); }
  nextCheckInAt(objectiveId: string) { return inbox.nextCheckInAt(this.db, objectiveId); }
  recordCheckpoint(child: ChildRunRecord, input: objectives.CheckpointInput, now = Date.now()) {
    return this.write(() => objectives.recordCheckpoint(this.db, child, input, now));
  }
  listUnseenRunIds(objectiveId: string) { return inbox.listUnseenRunIds(this.db, objectiveId); }
  countPendingInbox() { return inbox.countPendingInbox(this.db); }
  hasPendingInboxForObjective(objectiveId: string) { return inbox.hasPendingInboxForObjective(this.db, objectiveId); }
  listUndecidedObjectives(opts?: Parameters<typeof objectives.listUndecidedObjectives>[1]) { return objectives.listUndecidedObjectives(this.db, opts); }
  enqueueScheduledChecks(now = Date.now()) { return this.write(() => objectives.enqueueScheduledChecks(this.db, now)); }
  listObjectiveRuns(objectiveId: string, groupId?: string) { return ledger.listObjectiveRuns(this.db, objectiveId, groupId); }

  // --- Resilience (see ./resilience.ts) ---
  getRouteHealth(scopeKey: string) { return resilience.getRouteHealth(this.db, scopeKey); }
  listRouteHealth(opts?: { unhealthyOnly?: boolean }) { return resilience.listRouteHealth(this.db, opts); }
  recordRouteFailure(input: resilience.RouteFailureInput) { return this.write(() => resilience.recordRouteFailure(this.db, input)); }
  recordRouteSuccess(scopeKey: string, now = Date.now(), expedite?: Parameters<typeof resilience.recordRouteSuccess>[3]) {
    return this.write(() => resilience.recordRouteSuccess(this.db, scopeKey, now, expedite));
  }

  scheduleTurnRecovery(input: resilience.ScheduleTurnRecoveryInput) { return this.write(() => resilience.scheduleTurnRecovery(this.db, input)); }
  getTurnRecovery(eventId: string) { return resilience.getTurnRecovery(this.db, eventId); }
  listTurnRecoveries(opts?: Parameters<typeof resilience.listTurnRecoveries>[1]) { return resilience.listTurnRecoveries(this.db, opts); }
  nextClaimableTurnRecoveryAt() { return resilience.nextClaimableTurnRecoveryAt(this.db); }
  claimDueTurnRecovery(now: number, limit = 0) { return this.write(() => resilience.claimDueTurnRecovery(this.db, now, limit)); }
  settleTurnRecovery(eventId: string, input: Parameters<typeof resilience.settleTurnRecovery>[2]) {
    return this.write(() => resilience.settleTurnRecovery(this.db, eventId, input));
  }
  recoverTurnRecoveriesOnBoot(now = Date.now()) { return this.write(() => resilience.recoverTurnRecoveriesOnBoot(this.db, now)); }

  pruneObservingIncidents(before: number) { return this.write(() => resilience.pruneObservingIncidents(this.db, before)); }
  recordHealthObservation(input: resilience.HealthObservationInput) { return this.write(() => resilience.recordHealthObservation(this.db, input)); }
  listHealthIncidents(opts?: Parameters<typeof resilience.listHealthIncidents>[1]) { return resilience.listHealthIncidents(this.db, opts); }
  closeHealthIncident(scopeKey: string, opts: Parameters<typeof resilience.closeHealthIncident>[2]) {
    return this.write(() => resilience.closeHealthIncident(this.db, scopeKey, opts));
  }
  clearRouteHealth(scopeKey: string) { return this.write(() => resilience.clearRouteHealth(this.db, scopeKey)); }

  enqueuePendingDelivery(input: resilience.EnqueuePendingDeliveryInput) { return this.write(() => resilience.enqueuePendingDelivery(this.db, input)); }
  getPendingDelivery(operationId: string) { return resilience.getPendingDelivery(this.db, operationId); }
  hasPendingOwnerDelivery() { return resilience.hasPendingOwnerDelivery(this.db); }
  claimPendingDelivery(operationId: string, now: number) {
    return this.write(() => {
      const claimed = this.db.prepare(`UPDATE pending_deliveries SET state = 'delivering', attempts = attempts + 1, updated_at = ?
        WHERE operation_id = ? AND state = 'pending' AND (next_at IS NULL OR next_at <= ?)`).run(now, operationId, now);
      return claimed.changes ? this.getPendingDelivery(operationId) : null;
    });
  }
  claimDuePendingDeliveries(now: number, limit = 0, routes?: resilience.DeliveryRoutes) {
    return this.write(() => {
      // Age is independent of transport readiness, next retry and the claim limit. No attempt is spent.
      if (routes?.maxAgeMs) {
        const expired = this.db.prepare(`SELECT operation_id FROM pending_deliveries
          WHERE state = 'pending' AND created_at <= ?`).all(now - routes.maxAgeMs);
        for (const row of expired) {
          const id = String(row.operation_id);
          const state = this.getOutboundIntent(id)?.status === "committed" ? "delivered"
            : this.hasDeliveryEffects(id) ? "unknown" : "failed";
          resilience.settlePendingDelivery(this.db, id, state, null, { now, error: state === "delivered" ? null : "max_age" });
        }
      }
      return resilience.claimDuePendingDeliveries(this.db, now, limit, routes);
    });
  }
  settlePendingDelivery(operationId: string, status: Parameters<typeof resilience.settlePendingDelivery>[2], nextAt?: number | null,
    opts?: Parameters<typeof resilience.settlePendingDelivery>[4]) {
    return this.write(() => resilience.settlePendingDelivery(this.db, operationId, status, nextAt, opts));
  }
  listPendingDeliveries(opts?: Parameters<typeof resilience.listPendingDeliveries>[1]) { return resilience.listPendingDeliveries(this.db, opts); }
  countPendingDeliveries(states: readonly resilience.PendingDeliveryState[]) { return resilience.countPendingDeliveries(this.db, states); }
  nextPendingDeliveryAt(now = Date.now(), routes?: resilience.DeliveryRoutes) {
    return resilience.nextPendingDeliveryAt(this.db, now, routes);
  }
  resolvePendingDelivery(operationId: string, resolution: Parameters<typeof resilience.resolvePendingDelivery>[2],
    opts: Parameters<typeof resilience.resolvePendingDelivery>[3]) {
    return this.write(() => resilience.resolvePendingDelivery(this.db, operationId, resolution, opts));
  }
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

  // --- Observe (see ./signals.ts) ---
  emitSignal(input: SignalInput, maxPayloadBytes: number, now = Date.now()) {
    return this.write(() => signals.emitSignal(this.db, input, now, maxPayloadBytes));
  }
  listSignalsSince(after: number, opts?: Parameters<typeof signals.listSignalsSince>[2]) { return signals.listSignalsSince(this.db, after, opts); }
  getSignal(seq: number) { return signals.getSignal(this.db, seq); }
  latestSignalSeq() { return signals.latestSignalSeq(this.db); }
  listSurpriseSignals(since: number, minSurprise?: number) { return signals.listSurpriseSignals(this.db, since, minSurprise); }
  updateSignalDisposition(seq: number, disposition: SignalDisposition, meta?: Record<string, unknown>) {
    return this.write(() => signals.updateSignalDisposition(this.db, seq, disposition, meta));
  }
  pruneExpiredSignals(retentionDays: number, now = Date.now()) { return this.write(() => signals.pruneExpiredSignals(this.db, now, retentionDays)); }

  /**
   * Prune expired session payloads (`pi_entries`, `events`, `backend_handles`, `shadow_notebook_*`, terminal `ingress_dispatches`)
   * and terminal `cron_runs` and handled `inbox` rows while preserving `sessions` rows, `ingress_dedupe` keys, and any active/referenced work.
   */
  pruneStorage(
    cfg: StorageConfig,
    opts: { now?: number; activeSessionIds?: ReadonlySet<string>; deferAssetGc?: boolean; onSessionPruned?: (sessionId: string) => void } = {},
  ): { prunedSessions: number; deletedPiEntries: number; deletedEvents: number; deletedCronRuns: number; vacuumedPages: number } {
    const now = opts.now ?? Date.now();
    const ephemeralCutoff = cfg.ephemeralSessionRetentionDays > 0 ? now - cfg.ephemeralSessionRetentionDays * 86_400_000 : -1;
    const interactiveCutoff = cfg.sessionRetentionDays > 0 ? now - cfg.sessionRetentionDays * 86_400_000 : -1;
    const cronCutoff = cfg.cronRunsRetentionDays > 0 ? now - cfg.cronRunsRetentionDays * 86_400_000 : -1;
    const skippedCutoff = cfg.skippedCronRunsRetentionDays > 0 ? now - cfg.skippedCronRunsRetentionDays * 86_400_000 : cronCutoff;
    if (ephemeralCutoff < 0 && interactiveCutoff < 0 && cronCutoff < 0 && skippedCutoff < 0) {
      return { prunedSessions: 0, deletedPiEntries: 0, deletedEvents: 0, deletedCronRuns: 0, vacuumedPages: 0 };
    }
    const activeJson = JSON.stringify([...(opts.activeSessionIds ?? [])]);
    const stats = this.write((_committed, onCommit) => {
      let prunedSessions = 0;
      const prunedSessionIds: string[] = [];
      let deletedPiEntries = 0;
      let deletedEvents = 0;
      let deletedCronRuns = 0;

      if (ephemeralCutoff >= 0 || interactiveCutoff >= 0) {
        const limitClause = cfg.maxSessionsPerSweep > 0 ? "LIMIT ?" : "";
        const sql = `
          SELECT s.session_id FROM sessions s
          WHERE (
            (? >= 0 AND s.lane IN ('subagent', 'cron', 'heartbeat') AND s.session_key NOT LIKE '%:main' AND s.updated_at < ?
              AND s.session_id NOT LIKE '${OPENCLAW_IMPORT_PREFIX}%' AND s.conversation_id NOT LIKE '${OPENCLAW_IMPORT_PREFIX}conv:%')
            OR (? >= 0 AND (s.lane IN ('user', 'cli', 'api') OR (s.lane = 'cron' AND s.session_key LIKE '%:main')) AND s.updated_at < ?)
          )
          AND (
            EXISTS (SELECT 1 FROM pi_entries pe WHERE pe.session_id = s.session_id)
            OR EXISTS (SELECT 1 FROM events e WHERE e.session_id = s.session_id)
          )
          AND s.session_id NOT IN (SELECT value FROM json_each(?))
          AND NOT EXISTS (
            SELECT 1 FROM child_runs cr
            WHERE (
              (cr.child_session_id = s.session_id OR cr.parent_session_id = s.session_id)
              AND cr.status = 'running'
            ) OR (
              cr.parent_session_id = s.session_id AND cr.status = 'completed' AND cr.resolution IS NULL
              AND ${ledger.LEDGER_SCOPE_SQL}
            )
          )
          AND NOT EXISTS (
            SELECT 1 FROM ingress_dispatches idisp
            WHERE idisp.session_id = s.session_id AND idisp.status IN ('queued', 'dispatched')
          )
          AND NOT EXISTS (
            SELECT 1 FROM turn_recovery tr
            WHERE tr.session_id = s.session_id AND tr.state IN ('pending', 'running', 'needs_review')
          )
          AND NOT EXISTS (
            SELECT 1 FROM pending_deliveries pd
            WHERE pd.session_id = s.session_id AND pd.state IN ('pending', 'delivering', 'unknown')
          )
          AND NOT EXISTS (
            SELECT 1 FROM objectives o
            WHERE o.origin_conversation_id = s.conversation_id AND o.status IN ('open', 'blocked')
          )
          AND NOT EXISTS (
            SELECT 1 FROM objective_conversations oc
            JOIN objectives o ON o.objective_id = oc.objective_id
            WHERE oc.conversation_id = s.conversation_id AND o.status IN ('open', 'blocked')
          )
          ORDER BY s.updated_at ASC
          ${limitClause}
        `;
        const bindArgs = cfg.maxSessionsPerSweep > 0
          ? [ephemeralCutoff, ephemeralCutoff, interactiveCutoff, interactiveCutoff, activeJson, cfg.maxSessionsPerSweep]
          : [ephemeralCutoff, ephemeralCutoff, interactiveCutoff, interactiveCutoff, activeJson];
        const rows = this.db.prepare(sql).all(...bindArgs) as Array<{ session_id: string }>;

        const delPiMeta = this.db.prepare("DELETE FROM pi_session_meta WHERE session_id = ?");
        const delPiEntries = this.db.prepare("DELETE FROM pi_entries WHERE session_id = ?");
        const delHandles = this.db.prepare("DELETE FROM backend_handles WHERE session_id = ?");
        const delNotebook = this.db.prepare("DELETE FROM shadow_notebook_meta WHERE session_id = ?");
        const clearSessionLeaf = this.db.prepare("UPDATE sessions SET active_leaf_event_id = NULL, status = 'archived' WHERE session_id = ?");
        const unlinkDedupe = this.db.prepare("UPDATE ingress_dedupe SET session_id = ?, event_id = NULL WHERE event_id IN (SELECT event_id FROM events WHERE session_id = ?)");
        const delDispatches = this.db.prepare("DELETE FROM ingress_dispatches WHERE session_id = ?");
        const delEvents = this.db.prepare("DELETE FROM events WHERE session_id = ?");

        for (const { session_id: sid } of rows) {
          delPiMeta.run(sid);
          deletedPiEntries += Number(delPiEntries.run(sid).changes);
          delHandles.run(sid);
          delNotebook.run(sid);
          clearSessionLeaf.run(sid);
          unlinkDedupe.run(sid, sid);
          delDispatches.run(sid);
          deletedEvents += Number(delEvents.run(sid).changes);
          prunedSessionIds.push(sid);
          prunedSessions += 1;
        }
        if (prunedSessionIds.length) {
          onCommit(() => {
            for (const sid of prunedSessionIds) this.knownPiMeta.delete(sid);
            if (opts.onSessionPruned) {
              for (const sid of prunedSessionIds) {
                try { opts.onSessionPruned(sid); }
                catch (err) { console.warn("[storage] onSessionPruned callback failed:", err); }
              }
            }
          });
        }
      }

      if (cronCutoff >= 0) {
        deletedCronRuns += Number(this.db.prepare(`DELETE FROM cron_runs WHERE status <> 'running' AND status <> 'skipped'
          AND COALESCE(ended_at, started_at) < ?`).run(cronCutoff).changes);
        inbox.pruneInbox(this.db, cronCutoff);
      }
      if (skippedCutoff >= 0) {
        deletedCronRuns += Number(this.db.prepare(`DELETE FROM cron_runs WHERE status <> 'running' AND status = 'skipped'
          AND COALESCE(ended_at, started_at) < ?`).run(skippedCutoff).changes);
      }
      return { prunedSessions, deletedPiEntries, deletedEvents, deletedCronRuns };
    });

    if (!opts.deferAssetGc) this.prunePiAssets();
    let vacuumedPages = 0;
    if (stats.deletedPiEntries > 0 || stats.deletedEvents > 0 || stats.deletedCronRuns > 0) {
      vacuumedPages = this.incrementalVacuum(cfg.incrementalVacuumPages);
      try { this.db.exec("PRAGMA wal_checkpoint(PASSIVE)"); } catch { /* best effort */ }
    }
    return { ...stats, vacuumedPages };
  }

  /** Once after the final committed chunk, so large sweeps only scan the image directory once. */
  prunePiAssets(): void {
    this.write(() => prunePiAssets(this.db, this.dbPath));
  }

  /**
   * Return up to `pages` free pages to the OS (`0` = off). Only databases created with `auto_vacuum = INCREMENTAL`
   * can; older files reuse their free pages in place until an offline `VACUUM` converts them.
   */
  private incrementalVacuum(pages: number): number {
    if (pages <= 0 || Number(this.db.prepare("PRAGMA auto_vacuum").get()?.auto_vacuum) !== 2) return 0;
    const free = () => Number(this.db.prepare("PRAGMA freelist_count").get()?.freelist_count ?? 0);
    const before = free();
    if (!before) return 0;
    try { this.db.exec(`PRAGMA incremental_vacuum(${Math.trunc(pages)})`); } catch { return 0; /* best effort, like the checkpoint */ }
    return before - free();
  }
  getSignalCursor(consumer: string) { return signals.getSignalCursor(this.db, consumer); }
  ackSignalCursor(consumer: string, seq: number, now = Date.now()) { this.write(() => signals.ackSignalCursor(this.db, consumer, seq, now)); }
  listSignalCursors() { return signals.listSignalCursors(this.db); }
  hasPendingWakeSignal(now: number): boolean {
    return !!this.db.prepare(`SELECT 1 FROM signals WHERE disposition = 'pending' AND gate <> 'skip'
      AND (expires_at IS NULL OR expires_at > ?) LIMIT 1`).get(now);
  }
  countSignalsByDisposition() { return signals.countSignalsByDisposition(this.db); }

  createWatch(input: signals.CreateWatchInput, limits: Parameters<typeof signals.createWatch>[3], now = Date.now()) {
    return this.write(() => {
      const objective = objectives.getObjective(this.db, input.objectiveId);
      if (!objective || !objectives.isActiveObjective(objective)) {
        throw new signals.SignalInputError(`Objective ${input.objectiveId} is not active`);
      }
      return signals.createWatch(this.db, input, now, limits);
    });
  }
  listActiveWatchesForSignal(kind: string, key: string | null, now = Date.now()) {
    return signals.listActiveWatchesForSignal(this.db, kind, key, now);
  }
  listWatches(filter?: Parameters<typeof signals.listWatches>[1]) { return signals.listWatches(this.db, filter); }
  getWatch(watchId: string) { return signals.getWatch(this.db, watchId); }
  cancelWatches(objectiveId: string, watchId?: string) { return this.write(() => signals.cancelWatches(this.db, objectiveId, watchId)); }
  expireWatches(now = Date.now()) {
    if (!signals.hasExpiredWatches(this.db, now)) return 0;
    return this.write(() => signals.expireWatches(this.db, now));
  }
  /**
   * Tier-1 fire, atomically: the one-shot watch transition, a harness note that makes the objective due now, and
   * the signal's `watched` disposition. Returns false when another caller already fired the watch.
   */
  fireWatch(input: { watchId: string; objectiveId: string; seq: number | null; note: string; noteDetail: Record<string, unknown>; now: number }) {
    return this.write(() => {
      if (!signals.markWatchFired(this.db, input.watchId, input.seq, input.now)) return false;
      objectives.updateObjective(this.db, {
        objectiveId: input.objectiveId, now: input.now, author: objectives.HARNESS_AUTHOR, note: input.note, noteKind: "watch_fired",
        noteDetail: input.noteDetail, nextCheckAt: input.now,
      });
      if (input.seq !== null) signals.updateSignalDisposition(this.db, input.seq, "watched", { tier: 1, watchId: input.watchId });
      return true;
    });
  }

  /** Hash-diff world-state write; on a change, `signal` builds the `world.changed` signal committed with it. */
  recordWorldState(input: signals.WorldStateInput, signal: ((record: WorldStateRecord, previous: WorldStateRecord | null) => SignalInput) | null,
    maxPayloadBytes: number, now = Date.now()) {
    return this.write(() => {
      const result = signals.upsertWorldState(this.db, input, now);
      if (!result.changed || !signal) return { ...result, signal: null };
      const { record } = signals.emitSignal(this.db, signal(result.record, result.previous), now, maxPayloadBytes);
      signals.linkWorldStateSignal(this.db, input.key, record.seq);
      return { ...result, record: { ...result.record, lastSignalSeq: record.seq }, signal: record };
    });
  }
  getWorldState(key: string) { return signals.getWorldState(this.db, key); }
  listWorldState(opts?: Parameters<typeof signals.listWorldState>[1]) { return signals.listWorldState(this.db, opts); }
  deleteWorldState(key: string) { return this.write(() => signals.deleteWorldState(this.db, key)); }

  upsertSensorState(input: signals.SensorStateInput, now = Date.now()) { return this.write(() => signals.upsertSensorState(this.db, input, now)); }
  listSensors(opts?: { activeOnly?: boolean }) { return signals.listSensors(this.db, opts); }
  listDueSensors(now = Date.now()) { return signals.listDueSensors(this.db, now); }
  touchSensors(keys: readonly string[], sensorIds: readonly string[], now = Date.now()) {
    this.write(() => signals.touchSensors(this.db, keys, sensorIds, now));
  }
  deleteStaleSensors(registered: readonly string[]) { return this.write(() => signals.deleteStaleSensors(this.db, registered)); }
  recordSensorProbe(sensorId: string, outcome: Parameters<typeof signals.recordSensorProbe>[2], now = Date.now()) {
    return this.write(() => signals.recordSensorProbe(this.db, sensorId, outcome, now));
  }
}
