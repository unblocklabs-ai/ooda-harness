export const sessionColumns = `(
    session_id TEXT PRIMARY KEY NOT NULL,
    session_key TEXT NOT NULL,
    conversation_id TEXT NOT NULL REFERENCES conversations(conversation_id),
    lane TEXT NOT NULL,
    parent_session_id TEXT REFERENCES sessions(session_id),
    active_leaf_event_id TEXT REFERENCES events(event_id),
    rewrite_generation INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'idle' CHECK (status IN ('active', 'idle', 'archived')),
    title TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  )`;

export const childLedgerColumns = {
  resolution: "TEXT",
  resolution_note: "TEXT",
  resolved_at: "INTEGER",
  wake_delivered: "INTEGER NOT NULL DEFAULT 0",
  last_reminded_at: "INTEGER",
  remind_count: "INTEGER NOT NULL DEFAULT 0",
};

export const outboundIntentIndexes = `
  CREATE INDEX IF NOT EXISTS idx_outbound_intents_run_id ON outbound_intents(run_id);
  CREATE INDEX IF NOT EXISTS idx_outbound_intents_updated_at ON outbound_intents(updated_at);
`;

// Additive v1 DDL stays outside the baseline used to inspect older snapshots.
export const cronOwnershipColumns = { cron_jobs: "instance_id", cron_runs: "job_instance_id" } as const;
export const cronAuthorityColumns = ["policy_name", "tool_cap_json", "guard_tools_json", "creator_principal_json"] as const;
export const cronOwnershipIndexes = `CREATE INDEX IF NOT EXISTS idx_cron_runs_job_instance
  ON cron_runs(job_id, job_instance_id, started_at DESC)`;

// Objective tracker (v0.0.21). Additive only: older binaries ignore these tables and columns.
export const objectiveStatusSql = "('open', 'blocked', 'achieved', 'cancelled')";
export const objectiveActiveStatusSql = "('open', 'blocked')";
export const objectivesAdditiveSchema = `
  CREATE TABLE IF NOT EXISTS objectives (
    objective_id TEXT PRIMARY KEY NOT NULL,
    source TEXT NOT NULL DEFAULT 'orchestrator' CHECK (source IN ('orchestrator', 'manual', 'cron')),
    cron_job_id TEXT,
    cron_job_instance_id TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    episode INTEGER NOT NULL DEFAULT 1,
    title TEXT NOT NULL,
    objective TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ${objectiveStatusSql}),
    parked_at INTEGER,
    blocker_kind TEXT CHECK (blocker_kind IS NULL OR blocker_kind IN
      ('needs_user', 'needs_third_party', 'external_state', 'missing_tool', 'failed_attempt')),
    blocker_summary TEXT,
    unblock_hint TEXT,
    waiting_on TEXT,
    origin_conversation_id TEXT NOT NULL REFERENCES conversations(conversation_id),
    origin_medium TEXT,
    origin_account_id TEXT,
    origin_channel_id TEXT,
    origin_thread_id TEXT,
    origin_chat_type TEXT NOT NULL,
    origin_principal_json TEXT NOT NULL,
    authority_ceiling_json TEXT NOT NULL,
    latest_run_id TEXT,
    auto_attempt_count INTEGER NOT NULL DEFAULT 0,
    last_progress_at INTEGER NOT NULL,
    next_check_at INTEGER,
    last_checked_at INTEGER,
    last_outreach_at INTEGER,
    outreach_count INTEGER NOT NULL DEFAULT 0,
    final_checkin_sent_at INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    closed_at INTEGER
  );
  CREATE INDEX IF NOT EXISTS idx_objectives_due ON objectives(next_check_at)
    WHERE status IN ${objectiveActiveStatusSql} AND parked_at IS NULL AND next_check_at IS NOT NULL;
  CREATE INDEX IF NOT EXISTS idx_objectives_origin_conv ON objectives(origin_conversation_id, updated_at DESC);
  CREATE UNIQUE INDEX IF NOT EXISTS idx_objectives_active_cron ON objectives(cron_job_id, cron_job_instance_id)
    WHERE cron_job_id IS NOT NULL AND status IN ${objectiveActiveStatusSql};

  CREATE TABLE IF NOT EXISTS objective_conversations (
    objective_id TEXT NOT NULL REFERENCES objectives(objective_id),
    conversation_id TEXT NOT NULL REFERENCES conversations(conversation_id),
    role TEXT NOT NULL DEFAULT 'linked',
    linked_at INTEGER NOT NULL,
    PRIMARY KEY (objective_id, conversation_id)
  );
  CREATE INDEX IF NOT EXISTS idx_objective_conversations_conv ON objective_conversations(conversation_id, linked_at DESC);

  CREATE TABLE IF NOT EXISTS objective_notes (
    note_id INTEGER PRIMARY KEY AUTOINCREMENT,
    objective_id TEXT NOT NULL REFERENCES objectives(objective_id),
    kind TEXT NOT NULL,
    author TEXT NOT NULL,
    author_authority_json TEXT,
    conversation_id TEXT,
    run_id TEXT,
    summary TEXT NOT NULL,
    detail_json TEXT,
    created_at INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_objective_notes_objective ON objective_notes(objective_id, note_id DESC);
`;
/** Added after objectivesAdditiveSchema so the foreign key target exists. */
export const objectiveAdditiveColumns = {
  child_runs: [["objective_id", "TEXT REFERENCES objectives(objective_id)"]],
  cron_jobs: [["objective_mode", "TEXT"]],
} as const satisfies Record<string, readonly (readonly [string, string])[]>;
export const objectiveDependentIndexes = `CREATE INDEX IF NOT EXISTS idx_child_runs_objective
  ON child_runs(objective_id, started_at DESC) WHERE objective_id IS NOT NULL`;

// One goal per tracked thing: an optional caller-chosen key, unique per active cron job incarnation (even across
// isolated runs with distinct conversations) or per conversation for non-cron goals.
export const objectiveDedupeColumns = { objectives: [["dedupe_key", "TEXT"]] } as const satisfies Record<string, readonly (readonly [string, string])[]>;
export const objectiveDedupeIndexes = `CREATE UNIQUE INDEX IF NOT EXISTS idx_objectives_active_dedupe
  ON objectives(dedupe_key, CASE WHEN cron_job_id IS NOT NULL THEN '' ELSE origin_conversation_id END, COALESCE(cron_job_id, ''), COALESCE(cron_job_instance_id, '')) WHERE dedupe_key IS NOT NULL AND status IN ${objectiveActiveStatusSql}`;
/**
 * Only the harness's own failure objective is one per job; a cron run may track several distinct incidents. Replaces the
 * wider index of the same name that `objectivesAdditiveSchema` creates, whose IF NOT EXISTS then leaves this one alone.
 */
export const objectiveCronIndex = `CREATE UNIQUE INDEX idx_objectives_active_cron ON objectives(cron_job_id, cron_job_instance_id)
  WHERE source = 'cron' AND cron_job_id IS NOT NULL AND status IN ${objectiveActiveStatusSql}`;

// Director: Mouth's durable inbox and the goal/assignment fields it decides on. Additive only; older binaries ignore it.
export const directorAdditiveSchema = `
  CREATE TABLE IF NOT EXISTS inbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    conversation_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    event_key TEXT NOT NULL UNIQUE,
    objective_id TEXT,
    run_id TEXT,
    payload_json TEXT NOT NULL,
    due_at INTEGER NOT NULL,
    claimed_at INTEGER,
    done_at INTEGER,
    created_at INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_inbox_due ON inbox(done_at, due_at, conversation_id);
  CREATE INDEX IF NOT EXISTS idx_inbox_objective ON inbox(objective_id) WHERE done_at IS NULL;
`;
export const directorAdditiveColumns = {
  objectives: [["original_request", "TEXT"], ["deliverables", "TEXT"], ["continue_until", "INTEGER"], ["deadline_at", "INTEGER"],
    ["iteration_count", "INTEGER NOT NULL DEFAULT 0"], ["terminal_outcome", "TEXT"]],
  child_runs: [["assignment_group_id", "TEXT"], ["assignment_join_mode", "TEXT"], ["structured_report_json", "TEXT"]],
} as const satisfies Record<string, readonly (readonly [string, string])[]>;
// The goal's charter and its supervision cadence. A group of its own, so snapshots from before it stay valid.
export const objectiveCharterColumns = {
  objectives: [["must_keep", "TEXT"], ["non_goals", "TEXT"], ["check_in_every_ms", "INTEGER"]],
} as const satisfies Record<string, readonly (readonly [string, string])[]>;
export const directorDependentIndexes = `CREATE INDEX IF NOT EXISTS idx_child_runs_assignment
  ON child_runs(assignment_group_id) WHERE assignment_group_id IS NOT NULL`;

// Resilience & failover (v0.0.22). Additive only and installed as one all-or-nothing group: older
// binaries ignore these tables and nullable columns, so v0.0.20/v0.0.21 snapshots and rollbacks stay valid.
// No foreign keys: rows are keyed by IDs whose owners may be pruned or archived independently.
export const turnRecoveryStates = ["pending", "running", "needs_review", "settled", "exhausted", "cancelled"] as const;
export const turnAttemptStatuses = ["running", "succeeded", "failed", "interrupted", "superseded"] as const;
export const turnEffectStates = ["reserved", "confirmed", "failed", "uncertain"] as const;
export const pendingDeliveryStates = ["pending", "delivering", "delivered", "failed", "unknown", "cancelled"] as const;
export const healthIncidentStates = ["observing", "open", "closed"] as const;
const sqlSet = (values: readonly string[]) => `(${values.map((value) => `'${value}'`).join(", ")})`;
export const resilienceAdditiveSchema = `
  CREATE TABLE IF NOT EXISTS turn_recovery (
    event_id TEXT PRIMARY KEY NOT NULL,
    session_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ${sqlSet(turnRecoveryStates)}),
    generation INTEGER NOT NULL DEFAULT 0,
    admission_json TEXT,
    round INTEGER NOT NULL DEFAULT 0,
    active_attempt_id TEXT,
    claim_owner TEXT,
    reason TEXT,
    next_at INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    settled_at INTEGER
  );
  CREATE INDEX IF NOT EXISTS idx_turn_recovery_due ON turn_recovery(next_at) WHERE state = 'pending' AND next_at IS NOT NULL;
  CREATE INDEX IF NOT EXISTS idx_turn_recovery_session ON turn_recovery(session_id, created_at);

  CREATE TABLE IF NOT EXISTS turn_attempts (
    attempt_id TEXT PRIMARY KEY NOT NULL,
    event_id TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    runner TEXT NOT NULL,
    provider TEXT,
    model TEXT,
    route_key TEXT,
    run_id TEXT,
    status TEXT NOT NULL CHECK (status IN ${sqlSet(turnAttemptStatuses)}),
    stage TEXT,
    reason TEXT,
    failure_json TEXT,
    started_at INTEGER NOT NULL,
    ended_at INTEGER,
    UNIQUE (event_id, ordinal)
  );
  CREATE INDEX IF NOT EXISTS idx_turn_attempts_running ON turn_attempts(event_id) WHERE status = 'running';

  CREATE TABLE IF NOT EXISTS turn_effects (
    event_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    target TEXT,
    state TEXT NOT NULL CHECK (state IN ${sqlSet(turnEffectStates)}),
    receipt_ref TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (event_id, operation_id)
  );

  CREATE TABLE IF NOT EXISTS route_health (
    scope_key TEXT PRIMARY KEY NOT NULL,
    reason TEXT,
    failure_count INTEGER NOT NULL DEFAULT 0,
    first_failure_at INTEGER,
    last_failure_at INTEGER,
    last_success_at INTEGER,
    not_before INTEGER,
    probe_token TEXT,
    probe_owner TEXT,
    probe_started_at INTEGER,
    updated_at INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS recovery_work (
    kind TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    claim_token TEXT,
    daemon_id TEXT,
    version INTEGER,
    episode INTEGER,
    claimed_at INTEGER,
    infra_not_before INTEGER,
    infra_deferrals INTEGER NOT NULL DEFAULT 0,
    ownership_state TEXT NOT NULL DEFAULT 'owned' CHECK (ownership_state IN ('owned', 'released')),
    settled_at INTEGER,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (kind, subject_id)
  );
  CREATE INDEX IF NOT EXISTS idx_recovery_work_held ON recovery_work(subject_id) WHERE infra_not_before IS NOT NULL;

  CREATE TABLE IF NOT EXISTS health_incidents (
    scope_key TEXT NOT NULL,
    episode INTEGER NOT NULL,
    component TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ${sqlSet(healthIncidentStates)}),
    reason TEXT,
    failures INTEGER NOT NULL DEFAULT 0,
    first_failure_at INTEGER,
    last_failure_at INTEGER,
    opened_at INTEGER,
    closed_at INTEGER,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (scope_key, episode)
  );
  CREATE INDEX IF NOT EXISTS idx_health_incidents_active ON health_incidents(scope_key) WHERE state <> 'closed';

  CREATE TABLE IF NOT EXISTS pending_deliveries (
    operation_id TEXT PRIMARY KEY NOT NULL,
    session_id TEXT NOT NULL,
    run_id TEXT,
    event_id TEXT,
    medium TEXT NOT NULL,
    target_json TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ${sqlSet(pendingDeliveryStates)}),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    next_at INTEGER,
    mirror_conversation_id TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_pending_deliveries_due ON pending_deliveries(next_at) WHERE state = 'pending';

  CREATE TABLE IF NOT EXISTS builtin_schedules (
    id TEXT PRIMARY KEY NOT NULL,
    interval_ms INTEGER NOT NULL CHECK (interval_ms > 0),
    next_fire_at INTEGER NOT NULL,
    last_claimed_at INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS daemon_health (
    id TEXT PRIMARY KEY NOT NULL,
    daemon_id TEXT NOT NULL,
    booted_at INTEGER NOT NULL,
    last_tick_at INTEGER,
    clean_stop_at INTEGER,
    boot_count INTEGER NOT NULL DEFAULT 1,
    updated_at INTEGER NOT NULL
  );
`;
/** Nullable columns the resilience group adds to baseline tables; required only once the group is present. */
export const resilienceAdditiveColumns = {
  cron_jobs: [["fallbacks_json", "TEXT"], ["provider", "TEXT"]],
  cron_runs: [["claim_context_json", "TEXT"]],
} as const satisfies Record<string, readonly (readonly [string, string])[]>;

// Observe / delta(Env) (v0.0.24). Additive only: older binaries ignore these tables. The triggers keep watches and
// the objective status signal consistent with every objective write path, atomically and without code hooks.
export const signalDispositionSql = "('pending', 'watched', 'ignored', 'noted', 'woken', 'escalated', 'expired')";
export const observeAdditiveSchema = `
  CREATE TABLE IF NOT EXISTS signals (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    signal_id TEXT NOT NULL UNIQUE,
    source TEXT NOT NULL,
    kind TEXT NOT NULL,
    key TEXT,
    dedupe_key TEXT,
    actor TEXT,
    ts INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    audience_json TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    pointer_json TEXT,
    summary TEXT,
    gate TEXT NOT NULL CHECK (gate IN ('auto', 'skip', 'force')),
    self_caused INTEGER NOT NULL DEFAULT 0,
    run_id TEXT,
    session_id TEXT,
    expires_at INTEGER,
    disposition TEXT NOT NULL DEFAULT 'pending' CHECK (disposition IN ${signalDispositionSql}),
    disposition_meta_json TEXT,
    UNIQUE (source, dedupe_key)
  );
  CREATE INDEX IF NOT EXISTS idx_signals_kind ON signals(kind, key, seq);
  CREATE INDEX IF NOT EXISTS idx_signals_created ON signals(created_at);
  CREATE TABLE IF NOT EXISTS signal_cursors (
    consumer TEXT PRIMARY KEY NOT NULL,
    seq INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  );
  CREATE TABLE IF NOT EXISTS watches (
    watch_id TEXT PRIMARY KEY NOT NULL,
    objective_id TEXT NOT NULL REFERENCES objectives(objective_id),
    status TEXT NOT NULL CHECK (status IN ('active', 'fired', 'cancelled', 'expired')),
    match_kind TEXT,
    match_key TEXT,
    state_key TEXT,
    spec_json TEXT NOT NULL,
    when_state_json TEXT,
    sensor_id TEXT,
    created_by TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER,
    fired_at INTEGER,
    fired_seq INTEGER
  );
  CREATE INDEX IF NOT EXISTS idx_watches_match ON watches(status, match_kind, match_key);
  CREATE INDEX IF NOT EXISTS idx_watches_objective ON watches(objective_id, status);
  CREATE TABLE IF NOT EXISTS world_state (
    key TEXT PRIMARY KEY NOT NULL,
    value_json TEXT NOT NULL,
    state_hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('ok', 'degraded', 'unknown')),
    summary TEXT,
    audience_json TEXT NOT NULL,
    unchanged_count INTEGER NOT NULL DEFAULT 0,
    last_signal_seq INTEGER,
    changed_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  );
  CREATE TABLE IF NOT EXISTS sensors (
    sensor_id TEXT PRIMARY KEY NOT NULL,
    key TEXT NOT NULL,
    origin TEXT NOT NULL CHECK (origin IN ('builtin', 'plugin', 'watch')),
    demand TEXT NOT NULL CHECK (demand IN ('always', 'on_watch')),
    spec_json TEXT,
    audience_json TEXT NOT NULL,
    interval_sec REAL NOT NULL,
    max_backoff_sec REAL NOT NULL,
    timeout_ms INTEGER NOT NULL,
    unchanged_ticks INTEGER NOT NULL DEFAULT 0,
    next_probe_at INTEGER NOT NULL,
    last_probe_at INTEGER,
    last_error TEXT,
    updated_at INTEGER NOT NULL
  );
  CREATE TRIGGER IF NOT EXISTS trg_objectives_cancel_watches AFTER UPDATE OF status, parked_at ON objectives
    WHEN NEW.status NOT IN ${objectiveActiveStatusSql} OR NEW.parked_at IS NOT NULL
  BEGIN
    UPDATE watches SET status = 'cancelled' WHERE objective_id = NEW.objective_id AND status = 'active';
  END;
  CREATE TRIGGER IF NOT EXISTS trg_objectives_status_signal AFTER UPDATE OF status ON objectives
    WHEN NEW.status <> OLD.status
  BEGIN
    INSERT OR IGNORE INTO signals (signal_id, source, kind, key, dedupe_key, ts, created_at, audience_json, payload_json,
      summary, gate, self_caused)
    VALUES (lower(hex(randomblob(16))), 'harness', 'objective.status_changed', NEW.objective_id,
      'objective-status:' || NEW.objective_id || ':' || NEW.version, NEW.updated_at, NEW.updated_at,
      json_object('scope', 'conversation', 'conversationId', NEW.origin_conversation_id, 'medium', NEW.origin_medium,
        'accountId', NEW.origin_account_id, 'channelId', NEW.origin_channel_id, 'threadId', NEW.origin_thread_id),
      json_object('objectiveId', NEW.objective_id, 'from', OLD.status, 'to', NEW.status, 'version', NEW.version),
      'Objective ' || NEW.objective_id || ' ' || OLD.status || ' -> ' || NEW.status, 'skip', 0);
  END;
`;

// Content-addressed Pi entry bodies (Wave 3A). Additive only: a row with `blob_hash` keeps a body-free `custom`
// envelope (id/parentId/timestamp) in `entry_json`, so ancestry walks and older readers still parse it; rows
// without one stay inline. The trigger frees a body once no entry references it, on every delete path.
export const piEntryBlobsAdditiveSchema = `
  CREATE TABLE IF NOT EXISTS pi_entry_blobs (
    sha256 TEXT PRIMARY KEY NOT NULL,
    body_json TEXT NOT NULL
  );
`;
export const piEntryBlobColumns = { pi_entries: [["blob_hash", "TEXT"]] } as const satisfies Record<string, readonly (readonly [string, string])[]>;
export const piEntryBlobDependents = `
  CREATE INDEX IF NOT EXISTS idx_pi_entries_blob ON pi_entries(blob_hash) WHERE blob_hash IS NOT NULL;
  CREATE TRIGGER IF NOT EXISTS pi_entries_blob_release AFTER DELETE ON pi_entries WHEN old.blob_hash IS NOT NULL BEGIN
    DELETE FROM pi_entry_blobs WHERE sha256 = old.blob_hash
      AND NOT EXISTS (SELECT 1 FROM pi_entries WHERE blob_hash = old.blob_hash);
  END;
`;

// Indexed parent/type metadata on Pi entries (additive v1). Lets ancestry walks and compacted tail
// loads traverse the active chain via covering index instead of json_extract() over full payloads.
export const piEntryIndexColumns = {
  pi_entries: [["parent_entry_id", "TEXT"], ["entry_type", "TEXT"]],
} as const satisfies Record<string, readonly (readonly [string, string])[]>;
export const piEntryIndexDependents = `
  CREATE INDEX IF NOT EXISTS idx_pi_entries_parent
    ON pi_entries(session_id, entry_id, parent_entry_id, entry_type, entry_seq);
  CREATE INDEX IF NOT EXISTS idx_pi_entries_thinking
    ON pi_entries(session_id, entry_seq)
    WHERE entry_type = 'thinking_level_change';
  CREATE INDEX IF NOT EXISTS idx_pi_entries_untyped
    ON pi_entries(session_id, entry_seq)
    WHERE entry_type IS NULL;
`;

export const schema = `
  CREATE TABLE IF NOT EXISTS conversations (
    conversation_id TEXT PRIMARY KEY NOT NULL,
    medium TEXT NOT NULL,
    account_id TEXT,
    chat_type TEXT NOT NULL,
    native_channel_id TEXT,
    native_peer_id TEXT,
    thread_id TEXT,
    label TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS sessions ${sessionColumns};
  CREATE UNIQUE INDEX IF NOT EXISTS idx_sessions_active_key ON sessions(session_key) WHERE status != 'archived';
  CREATE INDEX IF NOT EXISTS idx_sessions_updated ON sessions(updated_at DESC);
  CREATE INDEX IF NOT EXISTS idx_sessions_parent ON sessions(parent_session_id);

  CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY NOT NULL,
    session_id TEXT NOT NULL REFERENCES sessions(session_id),
    seq INTEGER NOT NULL,
    parent_event_id TEXT,
    run_id TEXT,
    kind TEXT NOT NULL,
    role TEXT NOT NULL,
    sender_id TEXT,
    sender_name TEXT,
    trust_tier TEXT NOT NULL,
    visibility_json TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    searchable_text TEXT NOT NULL,
    occurred_at INTEGER NOT NULL,
    observed_at INTEGER NOT NULL,
    idempotency_key TEXT,
    UNIQUE (session_id, seq),
    UNIQUE (session_id, event_id),
    FOREIGN KEY (session_id, parent_event_id) REFERENCES events(session_id, event_id)
  );
  CREATE UNIQUE INDEX IF NOT EXISTS idx_events_idempotency
    ON events(session_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
  CREATE INDEX IF NOT EXISTS idx_events_observed ON events(observed_at);

  CREATE VIRTUAL TABLE IF NOT EXISTS events_fts USING fts5(
    searchable_text, session_id UNINDEXED, event_id UNINDEXED, seq UNINDEXED,
    tokenize='porter unicode61'
  );
  CREATE TRIGGER IF NOT EXISTS events_fts_insert AFTER INSERT ON events BEGIN
    INSERT INTO events_fts(rowid, searchable_text, session_id, event_id, seq)
    VALUES (new.rowid, new.searchable_text, new.session_id, new.event_id, new.seq);
  END;
  CREATE TRIGGER IF NOT EXISTS events_fts_update AFTER UPDATE ON events BEGIN
    DELETE FROM events_fts WHERE rowid = old.rowid;
    INSERT INTO events_fts(rowid, searchable_text, session_id, event_id, seq)
    VALUES (new.rowid, new.searchable_text, new.session_id, new.event_id, new.seq);
  END;
  CREATE TRIGGER IF NOT EXISTS events_fts_delete AFTER DELETE ON events BEGIN
    DELETE FROM events_fts WHERE rowid = old.rowid;
  END;

  CREATE TABLE IF NOT EXISTS pi_entries (
    session_id TEXT NOT NULL REFERENCES sessions(session_id),
    entry_seq INTEGER NOT NULL,
    entry_id TEXT NOT NULL,
    entry_json TEXT NOT NULL,
    PRIMARY KEY (session_id, entry_seq),
    UNIQUE (session_id, entry_id)
  );
  CREATE TABLE IF NOT EXISTS pi_session_meta (
    session_id TEXT PRIMARY KEY NOT NULL REFERENCES sessions(session_id),
    header_json TEXT NOT NULL,
    active_leaf_id TEXT,
    updated_at INTEGER NOT NULL,
    FOREIGN KEY (session_id, active_leaf_id) REFERENCES pi_entries(session_id, entry_id)
  );
  CREATE TABLE IF NOT EXISTS backend_handles (
    session_id TEXT NOT NULL REFERENCES sessions(session_id),
    backend TEXT NOT NULL,
    native_handle_id TEXT,
    covered_through_seq INTEGER NOT NULL,
    rewrite_generation INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (session_id, backend)
  );

  CREATE TABLE IF NOT EXISTS ingress_dedupe (
    event_key TEXT PRIMARY KEY NOT NULL,
    event_id TEXT REFERENCES events(event_id),
    created_at INTEGER NOT NULL
  );
  CREATE TABLE IF NOT EXISTS ingress_dispatches (
    event_id TEXT PRIMARY KEY NOT NULL REFERENCES events(event_id),
    session_id TEXT NOT NULL REFERENCES sessions(session_id),
    session_key TEXT NOT NULL,
    conversation_id TEXT NOT NULL REFERENCES conversations(conversation_id),
    seq INTEGER NOT NULL,
    medium TEXT NOT NULL,
    account_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('queued', 'dispatched', 'settled', 'interrupted')),
    run_id TEXT,
    recovery_meta_json TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_ingress_dispatches_pending ON ingress_dispatches(medium, status, session_id, seq);
  CREATE TABLE IF NOT EXISTS outbound_intents (
    operation_id TEXT PRIMARY KEY NOT NULL,
    session_id TEXT NOT NULL REFERENCES sessions(session_id),
    run_id TEXT,
    medium TEXT NOT NULL,
    target_json TEXT NOT NULL,
    status TEXT NOT NULL,
    platform_receipt_json TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  );
  ${outboundIntentIndexes}

  CREATE TABLE IF NOT EXISTS cron_jobs (
    id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    schedule_kind TEXT NOT NULL,
    schedule_expr TEXT NOT NULL,
    timezone TEXT NOT NULL,
    payload_kind TEXT NOT NULL,
    payload_text TEXT NOT NULL,
    trigger_script TEXT,
    trigger_on_error TEXT,
    trigger_state_json TEXT,
    timeout_sec INTEGER,
    session_target TEXT NOT NULL DEFAULT 'isolated',
    delivery_mode TEXT NOT NULL DEFAULT 'none',
    delivery_medium TEXT,
    delivery_channel TEXT,
    delivery_thread_ts TEXT,
    runner TEXT,
    model TEXT,
    thinking TEXT,
    created_by TEXT,
    owner_plugin_id TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    last_run_at INTEGER,
    next_run_at INTEGER,
    last_status TEXT,
    last_error TEXT
  );
  CREATE TABLE IF NOT EXISTS cron_runs (
    id TEXT PRIMARY KEY NOT NULL,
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
    run_id TEXT PRIMARY KEY NOT NULL,
    child_session_id TEXT NOT NULL REFERENCES sessions(session_id),
    parent_session_id TEXT NOT NULL REFERENCES sessions(session_id),
    label TEXT NOT NULL,
    task TEXT NOT NULL,
    runner TEXT NOT NULL,
    model TEXT,
    status TEXT NOT NULL,
    medium TEXT,
    channel_id TEXT,
    thread_ts TEXT,
    card_message_id TEXT,
    started_at INTEGER NOT NULL,
    ended_at INTEGER,
    result_text TEXT,
    error TEXT,
    telemetry_json TEXT,
    ${Object.entries(childLedgerColumns).map(([name, type]) => `${name} ${type}`).join(",\n    ")}
  );
  CREATE INDEX IF NOT EXISTS idx_child_runs_parent ON child_runs(parent_session_id, started_at DESC);
  CREATE INDEX IF NOT EXISTS idx_child_runs_child_session ON child_runs(child_session_id);

`;

// A blob owns its assets across all entries and fork copies. Only portable snapshots carry image data.
export const piAssetSchema = `
  CREATE TABLE IF NOT EXISTS pi_assets (
    sha256 TEXT PRIMARY KEY NOT NULL,
    extension TEXT,
    data BLOB
  );
  CREATE TABLE IF NOT EXISTS pi_blob_assets (
    blob_hash TEXT NOT NULL REFERENCES pi_entry_blobs(sha256) ON DELETE CASCADE,
    asset_hash TEXT NOT NULL REFERENCES pi_assets(sha256),
    PRIMARY KEY (blob_hash, asset_hash)
  ) WITHOUT ROWID;
  CREATE INDEX IF NOT EXISTS idx_pi_blob_assets_asset ON pi_blob_assets(asset_hash);
`;

// The original v1 DDL above is also the compatibility baseline for validating old backups.
export const migrateEventsFts = `
  DROP TRIGGER IF EXISTS events_fts_insert;
  DROP TRIGGER IF EXISTS events_fts_update;
  DROP TRIGGER IF EXISTS events_fts_delete;
  DROP TABLE events_fts;
  UPDATE events SET searchable_text = '' WHERE kind = 'compaction' AND searchable_text <> '';
  CREATE VIRTUAL TABLE events_fts USING fts5(
    searchable_text, session_id UNINDEXED, event_id UNINDEXED, seq UNINDEXED,
    content='events', content_rowid='rowid', tokenize='porter unicode61'
  );
  CREATE TRIGGER events_fts_insert AFTER INSERT ON events BEGIN
    INSERT INTO events_fts(rowid, searchable_text) VALUES (new.rowid, new.searchable_text);
  END;
  CREATE TRIGGER events_fts_update AFTER UPDATE OF rowid, searchable_text ON events BEGIN
    INSERT INTO events_fts(events_fts, rowid, searchable_text) VALUES ('delete', old.rowid, old.searchable_text);
    INSERT INTO events_fts(rowid, searchable_text) VALUES (new.rowid, new.searchable_text);
  END;
  CREATE TRIGGER events_fts_delete AFTER DELETE ON events BEGIN
    INSERT INTO events_fts(events_fts, rowid, searchable_text) VALUES ('delete', old.rowid, old.searchable_text);
  END;
  INSERT INTO events_fts(events_fts) VALUES ('rebuild');
`;
