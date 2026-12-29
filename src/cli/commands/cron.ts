import fs from "node:fs";
import { Check } from "typebox/value";
import { stateDbPath, thinkingLevels } from "../../config.ts";
import { loadCliConfig as loadConfig } from "../authored.ts";
import { readCronJobs, readCronRuns } from "../../cron/read.ts";
import { cronJobFields, parseCronJobPatch, serializeConfiguredCronJob, type CronJobPatch } from "../../cron/schema.ts";
import { OodaDaemon } from "../../daemon.ts";
import type { CronJob, CronRunRecord } from "../../types.ts";
import { cronDeliveryModes, cronPayloadKinds, cronScheduleKinds, cronTriggerErrorModes } from "../../types.ts";
import { cliChoice, count, isNotFound, parseArgs, printJson, seconds, unixRequest, usage, type CommandContext } from "../context.ts";
import { socketPath } from "../host.ts";

function parseFallbacks(raw: string | undefined): CronJobPatch["fallbacks"] {
  if (raw === undefined) return undefined;
  const invalid = () => usage("--fallbacks must be a JSON array of fallback routes, or null");
  let value: unknown;
  try { value = JSON.parse(raw); }
  catch { throw invalid(); }
  if (!Check(cronJobFields.properties.fallbacks, value)) throw invalid();
  return value;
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
    "skip-if-scratch-empty": string,
    trigger: string, "trigger-script": string, "trigger-on-error": string, timeout: string, "timeout-sec": string,
    "no-output-timeout": string, "output-max-bytes": string,
    timezone: string, "session-target": string, runner: string, provider: string, model: string, fallbacks: string, policy: string,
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
    if (!values.offline) {
      try {
        const remote = await unixRequest<CronRunRecord[]>(socketPath(config), endpoint);
        if (remote !== undefined) return printJson(remote);
      } catch (err) {
        if (!isNotFound(err)) throw err;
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
  const timeoutSec = timeout === "null" ? null : seconds(timeout, "--timeout must be non-negative seconds, or null (0 = unlimited)");
  const nullable = (value: string | undefined) => value === "null" ? null : value;
  const nullableLimit = (value: string | undefined, parse: (raw: string) => number | undefined) =>
    value === undefined ? undefined : value === "null" ? null : parse(value);
  const job: CronJobPatch | undefined = values ? parseCronJobPatch({
    id: jobId, name: values.name, scheduleKind: cliChoice("kind", values.kind, cronScheduleKinds), scheduleExpr: values.expr,
    payloadKind: cliChoice("payload-kind", values["payload-kind"], cronPayloadKinds), payloadText: values.payload,
    deliveryMode: cliChoice("delivery", values.delivery, cronDeliveryModes), deliveryMedium: nullable(values.medium),
    deliveryChannel: nullable(values.channel), deliveryThreadId: nullable(values["thread-id"]), deliveryThreadTs: nullable(values["thread-ts"]),
    skipIfScratchEmpty: values["skip-if-scratch-empty"] === undefined ? undefined
      : cliChoice("skip-if-scratch-empty", values["skip-if-scratch-empty"], ["true", "false"] as const) === "true",
    trigger: nullable(values.trigger), triggerScript: nullable(values["trigger-script"]),
    triggerOnError: cliChoice("trigger-on-error", values["trigger-on-error"], cronTriggerErrorModes),
    timeoutSec,
    noOutputTimeoutSec: nullableLimit(values["no-output-timeout"],
      (raw) => seconds(raw, "--no-output-timeout must be non-negative seconds, or null (0 = no limit)")),
    outputMaxBytes: nullableLimit(values["output-max-bytes"], (raw) => count(raw, 0)),
    enabled: values.disabled ? false : values.enabled, timezone: values.timezone, sessionTarget: values["session-target"],
    runner: nullable(values.runner), provider: nullable(values.provider), model: nullable(values.model),
    fallbacks: parseFallbacks(values.fallbacks),
    policyName: nullable(values.policy),
    thinking: values.thinking === "null" ? null : cliChoice("thinking", values.thinking, thinkingLevels),
    createdBy: sub === "add" ? process.env.USER ?? "cli" : undefined,
  }) : undefined;
  const { config, configPath } = loadConfig(configPathArg);
  if (sub === "list") {
    const remote = await unixRequest<CronJob[]>(socketPath(config), "/v1/cron");
    const jobs = remote ?? readCronJobs(stateDbPath(config)).map(job => serializeConfiguredCronJob(config, job));
    return printJson(jobs.map(job => job.scheduleKind === "at" && job.spent === undefined
      ? { ...job, spent: job.enabled && job.nextRunAt == null && job.lastRunAt != null }
      : job));
  }
  const endpoint = job ? "/v1/cron/upsert" : sub === "run" ? "/v1/cron/run" : `/v1/cron/${encodeURIComponent(jobId)}/test`;
  const remote = await unixRequest(socketPath(config), endpoint,
    job ?? (sub === "run" ? { jobId } : sub === "test" ? testOptions : undefined));
  if (remote !== undefined) return printJson(remote);
  if (sub === "test" && !fs.existsSync(stateDbPath(config))) throw new Error(`Cron job not found: ${jobId}`);
  const daemon = new OodaDaemon(config, { configPath, localOnly: true });
  try {
    if (sub === "run") {
      await daemon.start();
      return printJson(await daemon.cron.runNow(jobId));
    }
    // A persisted cap must use the same catalog as an online edit, including service-registered tools.
    const policyEnabled = daemon.cfg.toolAccess !== undefined || job?.policyName != null || daemon.cfg.cron.policyName !== undefined ||
      (jobId && readCronJobs(stateDbPath(config)).some((candidate) => candidate.id === jobId && (candidate.toolCap !== undefined || candidate.policyName !== undefined)));
    let release: (() => void) | undefined;
    try {
      if (policyEnabled && (job || sub === "test")) await daemon.start();
      else if (job || testOptions.persistState) release = daemon.db.acquireDaemonLock();
      if (release) daemon.db.migrate();
      return printJson(job ? serializeConfiguredCronJob(daemon.cfg, daemon.cron.saveCliJob(job)) : await daemon.cron.testJob(jobId, testOptions));
    } finally { release?.(); }
  } finally {
    await daemon.stop();
  }
}
