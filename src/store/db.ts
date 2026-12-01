import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import type {
  BackendKind,
  ChildRunRecord,
  CronDeliveryMode,
  CronJob,
  CronPayloadKind,
  CronRunRecord,
  CronScheduleKind,
  SessionRecord,
} from "../types.ts";

export interface BrowserStateRow {
  profile: string;
  pid: number | null;
  cdpUrl: string | null;
  userDataDir: string | null;
  ownedTabsJson: string;
  updatedAt: number;
}

export class StateDb {
  private readonly db: DatabaseSync;

  constructor(dbPath: string) {
    fs.mkdirSync(path.dirname(dbPath), { recursive: true });
    this.db = new DatabaseSync(dbPath);
    this.db.exec("PRAGMA journal_mode = WAL;");
    this.db.exec("PRAGMA busy_timeout = 5000;");
    this.migrate();
  }

  private migrate(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS sessions (
        session_id TEXT PRIMARY KEY,
        conversation_key TEXT UNIQUE NOT NULL,
        session_file TEXT NOT NULL,
        backend TEXT NOT NULL,
        native_session_id TEXT,
        parent_session_id TEXT,
        channel TEXT NOT NULL,
        channel_id TEXT,
        thread_ts TEXT,
        chat_type TEXT NOT NULL DEFAULT 'channel',
        title TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_sessions_updated ON sessions(updated_at DESC);
      CREATE INDEX IF NOT EXISTS idx_sessions_parent ON sessions(parent_session_id);

      CREATE TABLE IF NOT EXISTS ingress_dedupe (
        event_key TEXT PRIMARY KEY,
        created_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS cron_jobs (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        enabled INTEGER NOT NULL DEFAULT 1,
        schedule_kind TEXT NOT NULL,
        schedule_expr TEXT NOT NULL,
        timezone TEXT NOT NULL,
        payload_kind TEXT NOT NULL,
        payload_text TEXT NOT NULL,
        session_target TEXT NOT NULL DEFAULT 'isolated',
        delivery_mode TEXT NOT NULL DEFAULT 'none',
        delivery_channel TEXT,
        delivery_thread_ts TEXT,
        backend TEXT,
        model TEXT,
        created_by TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        last_run_at INTEGER,
        next_run_at INTEGER,
        last_status TEXT,
        last_error TEXT
      );

      CREATE TABLE IF NOT EXISTS cron_runs (
        id TEXT PRIMARY KEY,
        job_id TEXT NOT NULL,
        started_at INTEGER NOT NULL,
        ended_at INTEGER,
        status TEXT NOT NULL,
        summary TEXT,
        error TEXT,
        session_id TEXT
      );
      CREATE INDEX IF NOT EXISTS idx_cron_runs_job ON cron_runs(job_id, started_at DESC);

      CREATE TABLE IF NOT EXISTS child_runs (
        run_id TEXT PRIMARY KEY,
        child_session_id TEXT NOT NULL,
        parent_session_id TEXT NOT NULL,
        label TEXT NOT NULL,
        task TEXT NOT NULL,
        backend TEXT NOT NULL,
        model TEXT,
        status TEXT NOT NULL,
        slack_channel TEXT,
        slack_thread_ts TEXT,
        slack_card_ts TEXT,
        started_at INTEGER NOT NULL,
        ended_at INTEGER,
        result_text TEXT,
        error TEXT
      );
      CREATE INDEX IF NOT EXISTS idx_child_runs_parent ON child_runs(parent_session_id, started_at DESC);

      CREATE TABLE IF NOT EXISTS browser_state (
        profile TEXT PRIMARY KEY,
        pid INTEGER,
        cdp_url TEXT,
        user_data_dir TEXT,
        owned_tabs_json TEXT NOT NULL DEFAULT '[]',
        updated_at INTEGER NOT NULL
      );
    `);
  }

  close(): void {
    this.db.close();
  }

  // --- Dedupe ---
  claimIngressEvent(eventKey: string): boolean {
    const stmt = this.db.prepare(
      "INSERT OR IGNORE INTO ingress_dedupe (event_key, created_at) VALUES (?, ?)",
    );
    const res = stmt.run(eventKey, Date.now());
    return Number(res.changes) > 0;
  }

  pruneIngressDedupe(olderThanMs: number): void {
    this.db
      .prepare("DELETE FROM ingress_dedupe WHERE created_at < ?")
      .run(Date.now() - olderThanMs);
  }

  // --- Sessions ---
  getSessionByKey(conversationKey: string): SessionRecord | null {
    const row = this.db
      .prepare("SELECT * FROM sessions WHERE conversation_key = ?")
      .get(conversationKey) as Record<string, unknown> | undefined;
    return row ? this.mapSession(row) : null;
  }

  getSessionById(sessionId: string): SessionRecord | null {
    const row = this.db
      .prepare("SELECT * FROM sessions WHERE session_id = ?")
      .get(sessionId) as Record<string, unknown> | undefined;
    return row ? this.mapSession(row) : null;
  }

  upsertSession(record: SessionRecord): void {
    this.db
      .prepare(
        `INSERT INTO sessions (
          session_id, conversation_key, session_file, backend, native_session_id,
          parent_session_id, channel, channel_id, thread_ts, chat_type, title,
          created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(session_id) DO UPDATE SET
          backend = excluded.backend,
          native_session_id = COALESCE(excluded.native_session_id, sessions.native_session_id),
          title = COALESCE(excluded.title, sessions.title),
          updated_at = excluded.updated_at`,
      )
      .run(
        record.sessionId,
        record.conversationKey,
        record.sessionFile,
        record.backend,
        record.nativeSessionId,
        record.parentSessionId,
        record.channel,
        record.channelId,
        record.threadTs,
        record.chatType,
        record.title,
        record.createdAt,
        record.updatedAt,
      );
  }

  updateSessionNativeId(sessionId: string, nativeSessionId: string): void {
    this.db
      .prepare("UPDATE sessions SET native_session_id = ?, updated_at = ? WHERE session_id = ?")
      .run(nativeSessionId, Date.now(), sessionId);
  }

  touchSession(sessionId: string): void {
    this.db
      .prepare("UPDATE sessions SET updated_at = ? WHERE session_id = ?")
      .run(Date.now(), sessionId);
  }

  listSessions(limit = 50, channel?: string): SessionRecord[] {
    const rows = channel
      ? (this.db
          .prepare("SELECT * FROM sessions WHERE channel = ? ORDER BY updated_at DESC LIMIT ?")
          .all(channel, limit) as Record<string, unknown>[])
      : (this.db
          .prepare("SELECT * FROM sessions ORDER BY updated_at DESC LIMIT ?")
          .all(limit) as Record<string, unknown>[]);
    return rows.map((r) => this.mapSession(r));
  }

  private mapSession(row: Record<string, unknown>): SessionRecord {
    return {
      sessionId: String(row.session_id),
      conversationKey: String(row.conversation_key),
      sessionFile: String(row.session_file),
      backend: String(row.backend) as BackendKind,
      nativeSessionId: row.native_session_id ? String(row.native_session_id) : null,
      parentSessionId: row.parent_session_id ? String(row.parent_session_id) : null,
      channel: String(row.channel),
      channelId: row.channel_id ? String(row.channel_id) : null,
      threadTs: row.thread_ts ? String(row.thread_ts) : null,
      chatType: String(row.chat_type),
      title: row.title ? String(row.title) : null,
      createdAt: Number(row.created_at),
      updatedAt: Number(row.updated_at),
    };
  }

  // --- Cron Jobs ---
  upsertCronJob(job: CronJob): void {
    this.db
      .prepare(
        `INSERT INTO cron_jobs (
          id, name, enabled, schedule_kind, schedule_expr, timezone,
          payload_kind, payload_text, session_target, delivery_mode,
          delivery_channel, delivery_thread_ts, backend, model, created_by,
          created_at, updated_at, last_run_at, next_run_at, last_status, last_error
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
          delivery_channel = excluded.delivery_channel,
          delivery_thread_ts = excluded.delivery_thread_ts,
          backend = excluded.backend,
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
        job.deliveryChannel,
        job.deliveryThreadTs,
        job.backend,
        job.model,
        job.createdBy,
        job.createdAt,
        job.updatedAt,
        job.lastRunAt,
        job.nextRunAt,
        job.lastStatus,
        job.lastError,
      );
  }

  getCronJob(id: string): CronJob | null {
    const row = this.db.prepare("SELECT * FROM cron_jobs WHERE id = ?").get(id) as
      | Record<string, unknown>
      | undefined;
    return row ? this.mapCronJob(row) : null;
  }

  listCronJobs(includeDisabled = true): CronJob[] {
    const rows = includeDisabled
      ? (this.db.prepare("SELECT * FROM cron_jobs ORDER BY created_at DESC").all() as Record<
          string,
          unknown
        >[])
      : (this.db
          .prepare("SELECT * FROM cron_jobs WHERE enabled = 1 ORDER BY next_run_at ASC")
          .all() as Record<string, unknown>[]);
    return rows.map((r) => this.mapCronJob(r));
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

  listCronRuns(jobId?: string, limit = 50): CronRunRecord[] {
    const rows = jobId
      ? (this.db
          .prepare("SELECT * FROM cron_runs WHERE job_id = ? ORDER BY started_at DESC LIMIT ?")
          .all(jobId, limit) as Record<string, unknown>[])
      : (this.db
          .prepare("SELECT * FROM cron_runs ORDER BY started_at DESC LIMIT ?")
          .all(limit) as Record<string, unknown>[]);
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

  private mapCronJob(row: Record<string, unknown>): CronJob {
    return {
      id: String(row.id),
      name: String(row.name),
      enabled: Number(row.enabled) === 1,
      scheduleKind: String(row.schedule_kind) as CronScheduleKind,
      scheduleExpr: String(row.schedule_expr),
      timezone: String(row.timezone),
      payloadKind: String(row.payload_kind) as CronPayloadKind,
      payloadText: String(row.payload_text),
      sessionTarget: String(row.session_target),
      deliveryMode: String(row.delivery_mode) as CronDeliveryMode,
      deliveryChannel: row.delivery_channel ? String(row.delivery_channel) : null,
      deliveryThreadTs: row.delivery_thread_ts ? String(row.delivery_thread_ts) : null,
      backend: row.backend ? (String(row.backend) as BackendKind) : null,
      model: row.model ? String(row.model) : null,
      createdBy: row.created_by ? String(row.created_by) : null,
      createdAt: Number(row.created_at),
      updatedAt: Number(row.updated_at),
      lastRunAt: row.last_run_at != null ? Number(row.last_run_at) : null,
      nextRunAt: row.next_run_at != null ? Number(row.next_run_at) : null,
      lastStatus: row.last_status ? String(row.last_status) : null,
      lastError: row.last_error ? String(row.last_error) : null,
    };
  }

  // --- Child Runs (Subagents) ---
  upsertChildRun(run: ChildRunRecord): void {
    this.db
      .prepare(
        `INSERT INTO child_runs (
          run_id, child_session_id, parent_session_id, label, task, backend, model,
          status, slack_channel, slack_thread_ts, slack_card_ts, started_at, ended_at,
          result_text, error
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(run_id) DO UPDATE SET
          status = excluded.status,
          slack_card_ts = COALESCE(excluded.slack_card_ts, child_runs.slack_card_ts),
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
        run.backend,
        run.model,
        run.status,
        run.slackChannel,
        run.slackThreadTs,
        run.slackCardTs,
        run.startedAt,
        run.endedAt,
        run.resultText,
        run.error,
      );
  }

  getChildRun(runId: string): ChildRunRecord | null {
    const row = this.db.prepare("SELECT * FROM child_runs WHERE run_id = ?").get(runId) as
      | Record<string, unknown>
      | undefined;
    return row ? this.mapChildRun(row) : null;
  }

  listChildRuns(parentSessionId?: string, limit = 50): ChildRunRecord[] {
    const rows = parentSessionId
      ? (this.db
          .prepare(
            "SELECT * FROM child_runs WHERE parent_session_id = ? ORDER BY started_at DESC LIMIT ?",
          )
          .all(parentSessionId, limit) as Record<string, unknown>[])
      : (this.db
          .prepare("SELECT * FROM child_runs ORDER BY started_at DESC LIMIT ?")
          .all(limit) as Record<string, unknown>[]);
    return rows.map((r) => this.mapChildRun(r));
  }

  private mapChildRun(row: Record<string, unknown>): ChildRunRecord {
    return {
      runId: String(row.run_id),
      childSessionId: String(row.child_session_id),
      parentSessionId: String(row.parent_session_id),
      label: String(row.label),
      task: String(row.task),
      backend: String(row.backend) as BackendKind,
      model: row.model ? String(row.model) : null,
      status: String(row.status) as ChildRunRecord["status"],
      slackChannel: row.slack_channel ? String(row.slack_channel) : null,
      slackThreadTs: row.slack_thread_ts ? String(row.slack_thread_ts) : null,
      slackCardTs: row.slack_card_ts ? String(row.slack_card_ts) : null,
      startedAt: Number(row.started_at),
      endedAt: row.ended_at != null ? Number(row.ended_at) : null,
      resultText: row.result_text ? String(row.result_text) : null,
      error: row.error ? String(row.error) : null,
    };
  }

  // --- Browser State ---
  getBrowserState(profile: string): BrowserStateRow | null {
    const row = this.db.prepare("SELECT * FROM browser_state WHERE profile = ?").get(profile) as
      | Record<string, unknown>
      | undefined;
    if (!row) return null;
    return {
      profile: String(row.profile),
      pid: row.pid != null ? Number(row.pid) : null,
      cdpUrl: row.cdp_url ? String(row.cdp_url) : null,
      userDataDir: row.user_data_dir ? String(row.user_data_dir) : null,
      ownedTabsJson: String(row.owned_tabs_json ?? "[]"),
      updatedAt: Number(row.updated_at),
    };
  }

  upsertBrowserState(row: BrowserStateRow): void {
    this.db
      .prepare(
        `INSERT INTO browser_state (profile, pid, cdp_url, user_data_dir, owned_tabs_json, updated_at)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT(profile) DO UPDATE SET
           pid = excluded.pid,
           cdp_url = excluded.cdp_url,
           user_data_dir = excluded.user_data_dir,
           owned_tabs_json = excluded.owned_tabs_json,
           updated_at = excluded.updated_at`,
      )
      .run(row.profile, row.pid, row.cdpUrl, row.userDataDir, row.ownedTabsJson, row.updatedAt);
  }
}
