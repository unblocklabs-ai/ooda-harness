import fs from "node:fs";
import type { DatabaseSync } from "node:sqlite";
import { inspectReadOnly, openReadOnly, sqlLimit, textOrNull, type Row } from "../store/records.ts";
import { intersectSet, requireToolPolicy, type ToolAuthority } from "../tool-policy.ts";
import type { RunToolGrant } from "../tools/registry.ts";
import { cronObjectiveModes, type CronJob, type CronJobRecord, type CronObjectiveMode, type CronRunRecord, type OodaConfig } from "../types.ts";

export const HEARTBEAT_CRON_ID = "builtin:heartbeat";

/** Preserve the instruction file's structure, but never run a headings/comments-only file. */
export function heartbeatInstructions(text: string): string {
  const instructions = text.replace(/<!--[\s\S]*?(?:-->|$)/g, "").trim();
  return instructions.split(/\r?\n/).some(line => {
    const value = line.trim();
    return value && !/^(?:#{1,6}(?:\s+.*)?|[-*+](?:\s+\[[ xX]\])?)$/.test(value);
  }) ? instructions : "";
}
export type CronJobInstance = CronJobRecord & { readonly instanceId: string };
export type CronRunScope = string | readonly (string | Pick<CronJobInstance, "id" | "instanceId">)[];

export function cronPolicyInput(job: Pick<CronJob, "payloadKind" | "policyName" | "creatorPrincipal">) {
  const lane = job.payloadKind === "heartbeat" ? "heartbeat" : "cron";
  const creator = job.creatorPrincipal;
  const authority: ToolAuthority = {
    principal: creator?.principal ?? { medium: lane, chatType: "internal" },
    lane: job.policyName === undefined ? creator?.lane ?? lane : lane,
    policyName: job.policyName ?? creator?.policyName,
  };
  const constraints = [...creator?.constraints ?? []];
  if (job.policyName !== undefined && creator && !(creator.lane === "cli" && creator.principal.medium === "cli")) {
    // A named policy narrows creator authority; only local operator adoption stands on its own.
    const { constraints: _inherited, ...source } = creator;
    constraints.push(source);
  }
  return { authority, constraints };
}

export function validateCronPolicyReferences(cfg: OodaConfig, jobs: CronJob[]): void {
  for (const job of jobs) {
    if (job.policyName !== undefined) requireToolPolicy(cfg, job.policyName, `cron job ${job.id}`);
    if (job.creatorPrincipal?.policyName !== undefined) requireToolPolicy(cfg, job.creatorPrincipal.policyName, `cron job ${job.id} creator`);
    for (const constraint of job.creatorPrincipal?.constraints ?? []) {
      if (constraint.policyName !== undefined) requireToolPolicy(cfg, constraint.policyName, `cron job ${job.id} creator constraint`);
    }
  }
}

export function capCronPolicy(job: CronJob, grant: RunToolGrant, strict: boolean): RunToolGrant {
  // Legacy jobs carry no trustworthy authorization once a policy is enabled.
  const toolCap = job.toolCap ?? (strict && job.policyName === undefined ? [] : undefined);
  const allowed = toolCap === undefined ? grant.allowed : intersectSet(toolCap, grant.allowed);
  return { ...grant, allowed, guarded: intersectSet([...grant.guarded, ...job.guardTools ?? []], allowed) };
}

function readCronAuthority(row: Row): Pick<CronJob, "policyName" | "toolCap" | "guardTools" | "creatorPrincipal"> {
  return {
    ...(typeof row.policy_name === "string" && { policyName: row.policy_name }),
    ...(typeof row.tool_cap_json === "string" && { toolCap: JSON.parse(row.tool_cap_json) }),
    ...(typeof row.guard_tools_json === "string" && { guardTools: JSON.parse(row.guard_tools_json) }),
    ...(typeof row.creator_principal_json === "string" && { creatorPrincipal: JSON.parse(row.creator_principal_json) }),
  };
}

function mapCronRun(row: Row): CronRunRecord {
  return {
    id: String(row.id), jobId: String(row.job_id), startedAt: Number(row.started_at),
    endedAt: row.ended_at == null ? null : Number(row.ended_at), status: row.status as CronRunRecord["status"],
    summary: textOrNull(row.summary) || null, error: textOrNull(row.error) || null, sessionId: textOrNull(row.session_id) || null,
  };
}

export function queryCronRuns(db: DatabaseSync, scope?: CronRunScope, limit = 50, migrated = false): CronRunRecord[] {
  let stamped = migrated;
  let currentJobs: unknown = migrated;
  if (!migrated) {
    const runColumns = db.prepare("PRAGMA table_info(cron_runs)").all();
    if (!runColumns.length) return [];
    stamped = runColumns.some(({ name }) => name === "job_instance_id");
    currentJobs = stamped && db.prepare("SELECT 1 FROM pragma_table_info('cron_jobs') WHERE name = 'instance_id'").get();
  }
  const wanted = (typeof scope === "string" ? [scope] : scope)?.map((job) =>
    typeof job === "string" ? { id: job } : { id: job.id, instanceId: job.instanceId });
  // Single-job fast path on migrated DBs: streams in index order from idx_cron_runs_job_instance
  // without temp-sorting every historical run, while verifying live incarnation ownership.
  if (migrated && wanted?.length === 1) {
    const [{ id, instanceId }] = wanted;
    let liveInstanceId: string | null = null;
    if (id === HEARTBEAT_CRON_ID) {
      if (instanceId !== undefined && instanceId !== HEARTBEAT_CRON_ID) return [];
      liveInstanceId = HEARTBEAT_CRON_ID;
    } else {
      const liveJob = db.prepare("SELECT instance_id FROM cron_jobs WHERE id = ?").get(id);
      if (!liveJob || typeof liveJob.instance_id !== "string") return [];
      if (instanceId !== undefined && instanceId !== liveJob.instance_id) return [];
      liveInstanceId = liveJob.instance_id;
    }
    const hasLegacyNullHeartbeat = id === HEARTBEAT_CRON_ID &&
      !!db.prepare("SELECT 1 FROM cron_runs WHERE job_id = ? AND job_instance_id IS NULL LIMIT 1").get(HEARTBEAT_CRON_ID);
    if (!hasLegacyNullHeartbeat) {
      return db.prepare(`SELECT * FROM cron_runs
        WHERE job_id = ? AND job_instance_id = ?
        ORDER BY started_at DESC, rowid DESC LIMIT ?`)
        .all(id, liveInstanceId, sqlLimit(limit)).map(mapCronRun);
    }
  }
  // A fixed-owner heartbeat is the only legacy history that can be attributed.
  const rows = db.prepare(`WITH current_jobs(id, instance_id) AS (
      ${currentJobs ? "SELECT id, instance_id FROM cron_jobs WHERE id <> $heartbeat UNION ALL" : ""}
      SELECT $heartbeat, $heartbeat
    ), wanted AS (
      SELECT value ->> '$.id' AS id, value ->> '$.instanceId' AS instance_id FROM json_each($scope)
    ) SELECT r.* FROM current_jobs AS j JOIN cron_runs AS r ON r.job_id = j.id
      AND (${stamped ? "r.job_instance_id = j.instance_id OR (r.job_instance_id IS NULL AND j.id = $heartbeat)" : "j.id = $heartbeat"})
    WHERE $scope IS NULL OR EXISTS (SELECT 1 FROM wanted AS w
      WHERE w.id = j.id AND (w.instance_id IS NULL OR w.instance_id = j.instance_id))
    ORDER BY r.started_at DESC, r.rowid DESC LIMIT ?`)
    .all({ heartbeat: HEARTBEAT_CRON_ID, scope: wanted ? JSON.stringify(wanted) : null }, sqlLimit(limit));
  return rows.map(mapCronRun);
}

export function readCronRuns(file: string, jobId: string | undefined, limit: number): CronRunRecord[] {
  if (!fs.existsSync(file)) return [];
  const db = openReadOnly(file);
  try { return queryCronRuns(db, jobId, limit); }
  finally { db.close(); }
}

// Offline readers do not open StateDb, which owns schema migration.
export function readCronJobs(file: string, { inspect = false } = {}): CronJob[] {
  if (!fs.existsSync(file)) return [];
  const read = (db: DatabaseSync) => db.prepare("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'cron_jobs'").get()
    ? db.prepare("SELECT * FROM cron_jobs ORDER BY created_at DESC").all().map((row) => readCronJob(row)) : [];
  if (inspect) return inspectReadOnly(file, read);
  const db = openReadOnly(file);
  try { return read(db); }
  finally { db.close(); }
}

export function readCronJob(row: Row, mode: "live"): CronJobInstance;
export function readCronJob(row: Row): CronJob;
export function readCronJob(row: Row, mode?: "live"): CronJob | CronJobInstance {
  const live = mode === "live";
  const numberOrNull = (key: string) => row[key] == null ? null : Number(row[key]);
  const enumValue = (key: string) => live ? String(row[key]) : row[key];
  const optionalText = (key: string) => live ? (row[key] ? String(row[key]) : null) : textOrNull(row[key]) || null;
  return {
    ...readCronAuthority(row),
    id: String(row.id), ...(live && { instanceId: String(row.instance_id) }),
    name: String(row.name), enabled: Number(row.enabled) === 1,
    scheduleKind: enumValue("schedule_kind") as CronJob["scheduleKind"], scheduleExpr: String(row.schedule_expr),
    timezone: String(row.timezone), payloadKind: enumValue("payload_kind") as CronJob["payloadKind"], payloadText: String(row.payload_text),
    ...(row.skip_if_scratch_empty != null && { skipIfScratchEmpty: row.skip_if_scratch_empty === 1 }),
    triggerScript: textOrNull(row.trigger_script),
    ...(row.trigger_on_error === "fail_open" || row.trigger_on_error === "fail_closed" ? { triggerOnError: row.trigger_on_error } : {}),
    triggerState: row.trigger_state_json == null ? null : JSON.parse(String(row.trigger_state_json)),
    timeoutSec: numberOrNull("timeout_sec"),
    ...(row.no_output_timeout_sec != null && { noOutputTimeoutSec: Number(row.no_output_timeout_sec) }),
    ...(row.output_max_bytes != null && { outputMaxBytes: Number(row.output_max_bytes) }),
    sessionTarget: String(row.session_target),
    deliveryMode: enumValue("delivery_mode") as CronJob["deliveryMode"], deliveryMedium: textOrNull(row.delivery_medium),
    deliveryChannel: optionalText("delivery_channel"), deliveryThreadTs: optionalText("delivery_thread_ts"),
    runner: textOrNull(row.runner), model: optionalText("model"),
    thinking: (live ? textOrNull(row.thinking) : row.thinking ?? null) as CronJob["thinking"],
    createdBy: textOrNull(row.created_by), ownerPluginId: textOrNull(row.owner_plugin_id),
    createdAt: Number(row.created_at), updatedAt: Number(row.updated_at),
    lastRunAt: numberOrNull("last_run_at"), nextRunAt: numberOrNull("next_run_at"),
    lastStatus: optionalText("last_status"), lastError: optionalText("last_error"),
    ...(cronObjectiveModes.includes(row.objective_mode as CronObjectiveMode) && { objectiveMode: row.objective_mode as CronObjectiveMode }),
    ...readCronRouting(row),
    // A one-shot keeps operator intent (enabled) separate from slot consumption (next_run_at = NULL).
    ...(row.schedule_kind === "at" && {
      spent: Number(row.enabled) === 1 && row.next_run_at == null,
    }),
  };
}

function readCronRouting(row: Row): Pick<CronJob, "provider" | "fallbacks"> {
  let fallbacks: CronJob["fallbacks"];
  if (typeof row.fallbacks_json === "string") {
    try {
      const parsed: unknown = JSON.parse(row.fallbacks_json);
      if (Array.isArray(parsed)) fallbacks = parsed as NonNullable<CronJob["fallbacks"]>;
    } catch (error) { if (!(error instanceof SyntaxError)) throw error; }
  }
  return {
    ...(typeof row.provider === "string" && row.provider && { provider: row.provider }),
    ...(fallbacks !== undefined && { fallbacks }),
  };
}
