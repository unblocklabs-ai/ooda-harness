import { Type, type Static } from "typebox";
import { canManageAllCrons, canManageCron, canRunCommandCron, thinkingLevelSchema } from "../config.ts";
import { jsonResult, omitBlankOptionalStrings, toolFailure as denied, toolParameters } from "../tools/params.ts";
import { cronDeliveryModes, cronPayloadKinds, cronScheduleKinds, cronTriggerErrorModes, type CronJob, type HarnessTool, type OodaConfig } from "../types.ts";
import { serializeCronJob, type CronScheduler } from "./scheduler.ts";

const text = Type.String({ minLength: 1 });
const nullableText = Type.Union([text, Type.Null()]);
const parameters = Type.Object({
  action: Type.Union([
    Type.Literal("list"), Type.Literal("get"), Type.Literal("add"), Type.Literal("update"),
    Type.Literal("remove"), Type.Literal("run"), Type.Literal("test"), Type.Literal("runs"), Type.Literal("status"),
  ]),
  id: Type.Optional(text),
  jobId: Type.Optional(text),
  name: Type.Optional(text),
  enabled: Type.Optional(Type.Boolean()),
  scheduleKind: Type.Optional(Type.Union(cronScheduleKinds.map((value) => Type.Literal(value)))),
  scheduleExpr: Type.Optional(text),
  timezone: Type.Optional(text),
  payloadKind: Type.Optional(Type.Union(cronPayloadKinds.map((value) => Type.Literal(value)))),
  payloadText: Type.Optional(Type.String()),
  triggerScript: Type.Optional(Type.Union([Type.String({
    description: "Async JavaScript body with trigger ({ state, jobId, now }) and exec({ command, cwd?, timeoutSeconds? }). Return { fire, state?, message? }. Null removes the trigger.",
  }), Type.Null()])),
  triggerState: Type.Optional(Type.Union([Type.Record(Type.String(), Type.Unknown()), Type.Null()])),
  triggerOnError: Type.Optional(Type.Union(cronTriggerErrorModes.map((value) => Type.Literal(value)),
    { description: "Defaults to fail_closed for commands and fail_open for agent turns." })),
  timeoutSec: Type.Optional(Type.Union([Type.Number({
    minimum: 0, description: "Command or agent turn timeout in seconds; 0 = unlimited, null = default.",
  }), Type.Null()])),
  sessionTarget: Type.Optional(text),
  deliveryMode: Type.Optional(Type.Union(cronDeliveryModes.map((value) => Type.Literal(value)))),
  deliveryChannel: Type.Optional(nullableText),
  deliveryThreadTs: Type.Optional(nullableText),
  deliveryThreadId: Type.Optional(nullableText),
  deliveryMedium: Type.Optional(nullableText),
  runner: Type.Optional(nullableText),
  model: Type.Optional(nullableText),
  thinking: Type.Optional(Type.Union([thinkingLevelSchema, Type.Null()], { description: "Per-job reasoning effort; null uses the runtime default." })),
  persistState: Type.Optional(Type.Boolean({ description: "For test only: write changed trigger state (default false)." })),
  sampleText: Type.Optional(Type.String({ description: "For test only: check delivery suppression for this exact text." })),
  limit: Type.Optional(Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER })),
  includeDisabled: Type.Optional(Type.Boolean()),
});

function result(details: Record<string, unknown>, isError = false) {
  return jsonResult(details, { structuredContent: details, isError });
}

export function createCronTools(scheduler: CronScheduler, cfg: OodaConfig): HarnessTool[] {
  const cron: HarnessTool = {
    name: "cron",
    label: "Cron",
    description: "Manage cron jobs, read run history, or test a gate and preview delivery without running the payload.",
    parameters: toolParameters(parameters),
    outputSchema: {
      type: "object", properties: {
        job: { type: "object" }, jobs: { type: "array", items: { type: "object" } },
        run: { type: "object" }, runs: { type: "array", items: { type: "object" } },
        gate: { type: ["object", "null"] }, delivery: { type: ["object", "null"] }, removed: { type: "boolean" },
        enabled: { type: "boolean" }, heartbeatEnabled: { type: "boolean" },
        totalJobs: { type: "integer" }, enabledJobs: { type: "integer" },
      },
    },
    async execute(raw, ctx) {
      const principal = ctx.principal;
      if (!canManageCron(cfg, principal)) return denied("Cron access denied by permissions.cron.allowFrom");
      const params = omitBlankOptionalStrings(raw, parameters.required) as Static<typeof parameters>;
      const { action, jobId, id: paramId, limit, includeDisabled, persistState, ...rawFields } = params;
      const id = jobId ?? paramId;
      const job = id ? scheduler.getJob(id) : null;
      const manageAll = canManageAllCrons(cfg, principal);
      const canRunCommand = canRunCommandCron(cfg, principal);
      const commandDenied = "Command cron denied by permissions.cron.allowCommandPayload";
      const accessError = (candidate: CronJob): string | undefined => {
        if (!manageAll && (!principal.userId || candidate.createdBy !== principal.userId || candidate.ownerPluginId)) {
          return "Cron job access denied";
        }
        if (!canRunCommand && (candidate.payloadKind === "command" || candidate.triggerScript != null)) return commandDenied;
      };
      const visibleJobs = (includeDisabled?: boolean) =>
        scheduler.listJobs(includeDisabled).filter((candidate) => !accessError(candidate));
      if (job) {
        const error = accessError(job);
        if (error) return denied(error);
        if (job.ownerPluginId && (action === "update" || action === "remove")) return denied("Cron job is managed by a plugin");
      }
      if (!canRunCommand && (rawFields.payloadKind === "command" || rawFields.triggerScript !== undefined)) return denied(commandDenied);
      switch (action) {
        case "list": return result({ jobs: visibleJobs(includeDisabled).map(serializeCronJob) });
        case "get": return job ? result({ job: serializeCronJob(job) }) : denied(`Cron job not found: ${id ?? "missing ID"}`);
        case "runs": {
          if (id && !job) return denied(`Cron job not found: ${id}`);
          const scope = id ?? visibleJobs().map(({ id }) => id);
          return result({ runs: scheduler.listRuns(scope, limit) });
        }
        case "status": {
          const jobs = visibleJobs();
          return result({ enabled: cfg.cron.enabled, heartbeatEnabled: cfg.cron.heartbeat.enabled,
            totalJobs: jobs.length, enabledJobs: jobs.filter((job) => job.enabled).length });
        }
      }
      if (action !== "add" && !job) return denied(`Cron job not found: ${id ?? "missing ID"}`);
      if (action === "add" && job) return denied(`Cron job already exists: ${job.id}`);
      if (action === "remove" && job) return result({ removed: scheduler.removeJob(job.id) });
      const payloadKind = action === "run" ? job?.payloadKind : rawFields.payloadKind ?? job?.payloadKind;
      try {
        if (action === "test" && job) {
          // Blank text is a meaningful suppression sample, not an omitted optional field.
          const sampleText = typeof raw.sampleText === "string" ? raw.sampleText : undefined;
          return result(await scheduler.testJob(job.id, { persistState, sampleText }));
        }
        if (action === "run" && job) {
          const target = job.sessionTarget === "main" ? `cron:${job.id}:main` : job.sessionTarget;
          if (payloadKind !== "command" && job.sessionTarget !== "isolated"
            && (target === ctx.sessionId || target === ctx.sessionKey)) {
            return denied("Cannot wait for a cron run targeting the current session");
          }
          const run = await scheduler.runNow(job.id, ctx.principal);
          return result({ run }, run.status === "error");
        }
        // Pick writable fields explicitly. A tool caller cannot supply creator or runtime state.
        const { name, enabled, scheduleKind, scheduleExpr, timezone, payloadText, sessionTarget, deliveryMode,
          deliveryChannel, deliveryThreadId, deliveryThreadTs: legacyThreadTs, deliveryMedium, runner, model,
          triggerScript, triggerState, triggerOnError, timeoutSec, thinking } = rawFields;
        const deliveryThreadTs = deliveryThreadId === undefined ? legacyThreadTs : deliveryThreadId;
        const fields = { name, enabled, scheduleKind, scheduleExpr, timezone, payloadKind, payloadText, triggerScript, triggerState, triggerOnError, timeoutSec,
          sessionTarget, deliveryMode, deliveryChannel, deliveryThreadTs, deliveryMedium, runner, model, thinking };
        if ((deliveryMode ?? job?.deliveryMode) === "announce") {
          if (deliveryChannel === undefined && !job?.deliveryChannel) fields.deliveryChannel = principal.channelId;
          if (deliveryMedium === undefined && !job?.deliveryMedium) fields.deliveryMedium = principal.medium;
          if (action === "add" && deliveryThreadTs === undefined && fields.deliveryChannel === principal.channelId &&
              fields.deliveryMedium === principal.medium) fields.deliveryThreadTs = principal.threadId;
        }
        if (id) return result({ job: serializeCronJob(scheduler.upsertJob({ ...fields, id, createdBy: principal.userId })) });
        if (!scheduleKind || !scheduleExpr || !payloadKind) return denied("scheduleKind, scheduleExpr and payloadKind are required");
        return result({ job: serializeCronJob(scheduler.upsertJob({ ...fields, scheduleKind, scheduleExpr, payloadKind, createdBy: principal.userId })) });
      } catch (err) {
        return denied(err instanceof Error ? err.message : String(err));
      }
    },
  };
  return [cron, { ...cron, name: "automations", label: "Automations" }];
}
