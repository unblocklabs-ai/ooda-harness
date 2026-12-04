import fs from "node:fs";
import { openReadOnly, textOrNull, type Row } from "../store/records.ts";
import type { CronJob } from "../types.ts";

// Offline readers do not open StateDb, which owns schema migration.
export function readCronJobs(file: string): CronJob[] {
  if (!fs.existsSync(file)) return [];
  const db = openReadOnly(file);
  try {
    if (!db.prepare("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'cron_jobs'").get()) return [];
    return db.prepare("SELECT * FROM cron_jobs ORDER BY created_at DESC").all().map(readCronJob);
  } finally { db.close(); }
}

function readCronJob(row: Row): CronJob {
  const numberOrNull = (key: string) => row[key] == null ? null : Number(row[key]);
  return {
    id: String(row.id), name: String(row.name), enabled: Number(row.enabled) === 1,
    scheduleKind: row.schedule_kind as CronJob["scheduleKind"], scheduleExpr: String(row.schedule_expr),
    timezone: String(row.timezone), payloadKind: row.payload_kind as CronJob["payloadKind"], payloadText: String(row.payload_text),
    triggerScript: textOrNull(row.trigger_script),
    ...(row.trigger_on_error === "fail_open" || row.trigger_on_error === "fail_closed" ? { triggerOnError: row.trigger_on_error } : {}),
    triggerState: row.trigger_state_json == null ? null : JSON.parse(String(row.trigger_state_json)),
    timeoutSec: numberOrNull("timeout_sec"), sessionTarget: String(row.session_target),
    deliveryMode: row.delivery_mode as CronJob["deliveryMode"], deliveryMedium: textOrNull(row.delivery_medium),
    deliveryChannel: textOrNull(row.delivery_channel) || null, deliveryThreadTs: textOrNull(row.delivery_thread_ts) || null,
    runner: textOrNull(row.runner), model: textOrNull(row.model) || null, thinking: row.thinking as CronJob["thinking"] ?? null,
    createdBy: textOrNull(row.created_by), ownerPluginId: textOrNull(row.owner_plugin_id),
    createdAt: Number(row.created_at), updatedAt: Number(row.updated_at),
    lastRunAt: numberOrNull("last_run_at"), nextRunAt: numberOrNull("next_run_at"),
    lastStatus: textOrNull(row.last_status) || null, lastError: textOrNull(row.last_error) || null,
  };
}
