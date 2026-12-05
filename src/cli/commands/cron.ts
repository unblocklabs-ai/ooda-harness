import fs from "node:fs";
import { stateDbPath, thinkingLevels } from "../../config.ts";
import { loadCliConfig as loadConfig } from "../authored.ts";
import { readCronJobs } from "../../cron/read.ts";
import { parseCronJobPatch, serializeCronJob, type CronJobPatch } from "../../cron/schema.ts";
import { isDuration } from "../../core/timer.ts";
import { OodaDaemon } from "../../daemon.ts";
import { openReadOnly, sqlLimit } from "../../store/records.ts";
import type { CronRunRecord } from "../../types.ts";
import { cronDeliveryModes, cronPayloadKinds, cronScheduleKinds, cronTriggerErrorModes } from "../../types.ts";
import { cliChoice, count, parseArgs, printJson, unixRequest, usage, type CommandContext } from "../context.ts";
import { CliError } from "../errors.ts";

function readCronRuns(dbPath: string, jobId: string | undefined, limit: number): CronRunRecord[] {
  if (!fs.existsSync(dbPath)) return [];
  const db = openReadOnly(dbPath);
  try {
    if (!db.prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='cron_runs'").get()) return [];
    const rows = jobId === undefined
      ? db.prepare("SELECT * FROM cron_runs ORDER BY started_at DESC LIMIT ?").all(sqlLimit(limit))
      : db.prepare("SELECT * FROM cron_runs WHERE job_id = ? ORDER BY started_at DESC LIMIT ?").all(jobId, sqlLimit(limit));
    return rows.map((row) => ({
      id: String(row.id), jobId: String(row.job_id), startedAt: Number(row.started_at),
      endedAt: row.ended_at == null ? null : Number(row.ended_at), status: String(row.status) as CronRunRecord["status"],
      summary: row.summary ? String(row.summary) : null, error: row.error ? String(row.error) : null,
      sessionId: row.session_id ? String(row.session_id) : null,
    }));
  } finally { db.close(); }
}

export async function cron(args: string[], { configPath: configPathArg }: CommandContext): Promise<void> {
  const sub = args[0] ?? "list";
  const editing = sub === "add" || sub === "update";
  const needsId = sub === "run" || sub === "test" || sub === "update";
  if (!editing && !needsId && sub !== "list" && sub !== "runs") throw usage(`Unknown cron subcommand: ${sub}`);
  const string = { type: "string" } as const;
  const parser = { args: args.slice(1), allowPositionals: true };
  const edit = editing ? parseArgs({ ...parser, options: {
    name: string, kind: string, expr: string, "payload-kind": string, payload: string,
      delivery: string, medium: string, channel: string, "thread-id": string, "thread-ts": string, thinking: string,
    trigger: string, "trigger-script": string, "trigger-on-error": string, timeout: string, "timeout-sec": string,
    timezone: string, "session-target": string, runner: string, model: string,
    enabled: { type: "boolean" }, disabled: { type: "boolean" },
  } }) : undefined;
  if (sub === "runs") {
    const { positionals: [jobId, ...extra], values } = parseArgs({ ...parser, options: {
      limit: string, offline: { type: "boolean" },
    } });
    if (extra.length) throw usage("Usage: ooda cron runs [jobId] [--limit <N>]");
    const limit = count(values.limit, 50);
    const { config } = loadConfig(configPathArg);
    const query = new URLSearchParams({ limit: String(limit) });
    const routeId = jobId && jobId !== "." && jobId !== ".." ? encodeURIComponent(jobId) : undefined;
    if (jobId && !routeId) query.set("jobId", jobId);
    const endpoint = `/v1/cron${routeId ? "/" + routeId : ""}/runs?${query}`;
    if (!values.offline && config.api.enabled) {
      try {
        const remote = await unixRequest<CronRunRecord[]>(config.api.socketPath, endpoint);
        if (remote !== undefined) return printJson(remote);
      } catch (err) {
        if (!(err instanceof CliError && err.code === "HTTP_404" && err.message === "HTTP 404: not_found")) throw err;
      }
    }
    return printJson(readCronRuns(stateDbPath(config), jobId, limit));
  }
  const test = sub === "test" ? parseArgs({ ...parser, options: {
    "persist-state": { type: "boolean" }, "sample-text": string,
  } }) : undefined;
  const { positionals } = edit ?? test ?? parseArgs(parser);
  if (positionals.length !== Number(needsId)) {
    throw usage(`Usage: ooda cron ${sub}${needsId ? " <jobId>" : ""}`);
  }
  const [jobId] = positionals;
  const testOptions = { persistState: test?.values["persist-state"], sampleText: test?.values["sample-text"] };
  const values = edit?.values;
  if (values?.enabled && values.disabled) throw usage("Use only one of --enabled and --disabled");
  if (values?.timeout !== undefined && values["timeout-sec"] !== undefined) throw usage("Use either --timeout or --timeout-sec");
  const timeout = values?.["timeout-sec"] ?? values?.timeout;
  const timeoutSec = timeout === "null" ? null : timeout === undefined ? undefined : Number(timeout);
  if (timeout?.trim() === "" || (typeof timeoutSec === "number" && !isDuration(timeoutSec, 1000))) {
    throw usage("--timeout must be non-negative seconds, or null (0 = unlimited)");
  }
  const nullable = (value: string | undefined) => value === "null" ? null : value;
  const job: CronJobPatch | undefined = values ? parseCronJobPatch({
    id: jobId, name: values.name, scheduleKind: cliChoice("kind", values.kind, cronScheduleKinds), scheduleExpr: values.expr,
    payloadKind: cliChoice("payload-kind", values["payload-kind"], cronPayloadKinds), payloadText: values.payload,
    deliveryMode: cliChoice("delivery", values.delivery, cronDeliveryModes), deliveryMedium: nullable(values.medium),
    deliveryChannel: nullable(values.channel), deliveryThreadId: nullable(values["thread-id"]), deliveryThreadTs: nullable(values["thread-ts"]),
    trigger: nullable(values.trigger), triggerScript: nullable(values["trigger-script"]),
    triggerOnError: cliChoice("trigger-on-error", values["trigger-on-error"], cronTriggerErrorModes),
    timeoutSec,
    enabled: values.disabled ? false : values.enabled, timezone: values.timezone, sessionTarget: values["session-target"],
    runner: nullable(values.runner), model: nullable(values.model),
    thinking: values.thinking === "null" ? null : cliChoice("thinking", values.thinking, thinkingLevels),
    createdBy: sub === "add" ? process.env.USER ?? "cli" : undefined,
  }) : undefined;
  const { config, configPath } = loadConfig(configPathArg);
  if (config.api.enabled) {
    const path = job ? "/v1/cron/upsert" : sub === "run" ? "/v1/cron/run"
      : sub === "test" ? `/v1/cron/${encodeURIComponent(jobId)}/test` : "/v1/cron";
    const remote = await unixRequest(config.api.socketPath, path,
      job ?? (sub === "run" ? { jobId } : sub === "test" ? testOptions : undefined));
    if (remote !== undefined) return printJson(remote);
  }
  if (sub === "list") return printJson(readCronJobs(stateDbPath(config)).map(serializeCronJob));
  if (sub === "test" && !fs.existsSync(stateDbPath(config))) throw new Error(`Cron job not found: ${jobId}`);
  const daemon = new OodaDaemon(config, { configPath, localOnly: true });
  try {
    if (sub === "run") {
      await daemon.start();
      return printJson(await daemon.cron.runNow(jobId));
    }
    const release = job || testOptions.persistState ? daemon.db.acquireDaemonLock() : undefined;
    try {
      if (release) daemon.db.migrate();
      return printJson(job ? serializeCronJob(daemon.cron.saveCliJob(job)) : await daemon.cron.testJob(jobId, testOptions));
    } finally { release?.(); }
  } finally {
    await daemon.stop();
  }
}
