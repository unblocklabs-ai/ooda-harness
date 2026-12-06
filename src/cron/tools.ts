import { Type, type Static } from "typebox";
import { Clean } from "typebox/value";
import { canManageAllCrons, canManageCron, canRunCommandCron } from "../config.ts";
import { errorMessage } from "../core/errors.ts";
import { jsonResult, omitBlankOptionalStrings, toolFailure as denied, toolParameters } from "../tools/params.ts";
import type { CronJob, HarnessTool, OodaConfig } from "../types.ts";
import { cronJobFields, cronSessionKey, cronTestInput, normalizeCronJobPatch, serializeCronJob } from "./schema.ts";
import type { CronScheduler } from "./scheduler.ts";

const text = Type.String({ minLength: 1 });
const parameters = Type.Object({
  action: Type.Union([
    Type.Literal("list"), Type.Literal("get"), Type.Literal("add"), Type.Literal("update"),
    Type.Literal("remove"), Type.Literal("run"), Type.Literal("test"), Type.Literal("runs"), Type.Literal("status"),
  ]),
  id: Type.Optional(text),
  jobId: Type.Optional(text),
  ...cronJobFields.properties,
  ...cronTestInput.properties,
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
      const params = Clean(parameters, omitBlankOptionalStrings(raw, [...parameters.required, "sampleText"])) as Static<typeof parameters>;
      const { action, jobId, id: paramId, limit, includeDisabled, persistState, sampleText, ...rawFields } = params;
      const fields = normalizeCronJobPatch(rawFields);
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
      if (!canRunCommand && (fields.payloadKind === "command" || fields.triggerScript != null)) return denied(commandDenied);
      switch (action) {
        case "list": return result({ jobs: visibleJobs(includeDisabled).map(serializeCronJob) });
        case "get": return job ? result({ job: serializeCronJob(job) }) : denied(`Cron job not found: ${id ?? "missing ID"}`);
        case "runs": {
          if (id && !job) return denied(`Cron job not found: ${id}`);
          // Bind the history read to the same incarnation as the permission check.
          return result({ runs: scheduler.listRuns(job ? [job] : visibleJobs(), limit) });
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
      try {
        if (action === "test" && job) {
          return result(await scheduler.testJob(job.id, { persistState, sampleText }));
        }
        if (action === "run" && job) {
          const target = cronSessionKey(job);
          if (job.payloadKind !== "command" && job.sessionTarget !== "isolated"
            && (target === ctx.sessionId || target === ctx.sessionKey)) {
            return denied("Cannot wait for a cron run targeting the current session");
          }
          const run = await scheduler.runNow(job.id, ctx.principal, ctx.originPrincipal);
          return result({ run }, run.status === "error");
        }
        const { scheduleKind, scheduleExpr, payloadKind, deliveryMode, deliveryChannel, deliveryMedium, deliveryThreadTs } = fields;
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
        return denied(errorMessage(err));
      }
    },
  };
  return [cron, { ...cron, name: "automations", label: "Automations" }];
}
