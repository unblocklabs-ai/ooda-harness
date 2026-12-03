import { Type } from "typebox";
import { Check } from "typebox/value";
import { canManageAllCrons, canManageCron, canRunCommandCron } from "../config.ts";
import { omitBlankOptionalStrings, toolParameters } from "../tools/params.ts";
import type { CronJob, HarnessTool, OodaConfig, ToolExecutionResult } from "../types.ts";
import type { CronScheduler } from "./scheduler.ts";

const text = Type.String({ minLength: 1 });
const nullableText = Type.Union([text, Type.Null()]);
const parameters = Type.Object({
  action: Type.Union([
    Type.Literal("list"), Type.Literal("get"), Type.Literal("add"), Type.Literal("update"),
    Type.Literal("remove"), Type.Literal("run"), Type.Literal("runs"), Type.Literal("status"),
  ]),
  id: Type.Optional(text),
  jobId: Type.Optional(text),
  name: Type.Optional(text),
  enabled: Type.Optional(Type.Boolean()),
  scheduleKind: Type.Optional(Type.Union([Type.Literal("cron"), Type.Literal("every"), Type.Literal("at")])),
  scheduleExpr: Type.Optional(text),
  timezone: Type.Optional(text),
  payloadKind: Type.Optional(Type.Union([Type.Literal("agentTurn"), Type.Literal("command"), Type.Literal("heartbeat")])),
  payloadText: Type.Optional(Type.String()),
  sessionTarget: Type.Optional(text),
  deliveryMode: Type.Optional(Type.Union([Type.Literal("none"), Type.Literal("announce")])),
  deliveryChannel: Type.Optional(nullableText),
  deliveryThreadTs: Type.Optional(nullableText),
  deliveryMedium: Type.Optional(nullableText),
  runner: Type.Optional(nullableText),
  model: Type.Optional(nullableText),
  limit: Type.Optional(Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER })),
  includeDisabled: Type.Optional(Type.Boolean()),
});

function result(details: Record<string, unknown>, isError = false): ToolExecutionResult {
  return { content: [{ type: "text", text: JSON.stringify(details) }], details, isError };
}

function denied(error: string): ToolExecutionResult {
  return { content: [{ type: "text", text: error }], isError: true };
}

export function createCronTools(scheduler: CronScheduler, cfg: OodaConfig): HarnessTool[] {
  const cron: HarnessTool = {
    name: "cron",
    label: "Cron",
    description: "List, inspect, schedule, update, remove, or run automations and read their history.",
    parameters: toolParameters(parameters),
    async execute(raw, ctx) {
      const principal = ctx.principal;
      if (!canManageCron(cfg, principal)) return denied("Cron access denied by permissions.cron.allowFrom");
      const params = omitBlankOptionalStrings(raw, parameters.required);
      if (!Check(parameters, params)) return denied("Invalid cron action or arguments");
      const { action, jobId, id: paramId, limit, includeDisabled, ...rawFields } = params;
      const id = jobId ?? paramId;
      const job = id ? scheduler.getJob(id) : null;
      const manageAll = canManageAllCrons(cfg, principal);
      const canRunCommand = canRunCommandCron(cfg, principal);
      const commandDenied = "Command cron denied by permissions.cron.allowCommandPayload";
      const accessError = (candidate: CronJob): string | undefined => {
        if (!manageAll && (!principal.userId || candidate.createdBy !== principal.userId || candidate.ownerPluginId)) {
          return "Cron job access denied";
        }
        if (!canRunCommand && candidate.payloadKind === "command") return commandDenied;
      };
      const visibleJobs = (includeDisabled?: boolean) => {
        const jobs = scheduler.listJobs(includeDisabled);
        return manageAll ? jobs : jobs.filter((candidate) => !accessError(candidate));
      };
      if (job) {
        const error = accessError(job);
        if (error) return denied(error);
        if (job.ownerPluginId && (action === "update" || action === "remove")) return denied("Cron job is managed by a plugin");
      }
      if (!canRunCommand && rawFields.payloadKind === "command") return denied(commandDenied);
      switch (action) {
        case "list": return result({ jobs: visibleJobs(includeDisabled) });
        case "get": return job ? result({ job }) : denied(`Cron job not found: ${id ?? "missing ID"}`);
        case "runs": {
          if (!manageAll && id && !job) return denied(`Cron job not found: ${id}`);
          const scope = manageAll || id ? id : visibleJobs().map(({ id }) => id);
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
          deliveryChannel, deliveryThreadTs, deliveryMedium, runner, model } = rawFields;
        const fields = { name, enabled, scheduleKind, scheduleExpr, timezone, payloadKind, payloadText,
          sessionTarget, deliveryMode, deliveryChannel, deliveryThreadTs, deliveryMedium, runner, model };
        if ((deliveryMode ?? job?.deliveryMode) === "announce") {
          if (deliveryChannel === undefined && !job?.deliveryChannel) fields.deliveryChannel = principal.channelId;
          if (deliveryMedium === undefined && !job?.deliveryMedium) fields.deliveryMedium = principal.medium;
          if (deliveryThreadTs === undefined && !job?.deliveryThreadTs) fields.deliveryThreadTs = principal.threadId;
        }
        if (id) return result({ job: scheduler.upsertJob({ ...fields, id, createdBy: principal.userId }) });
        if (!scheduleKind || !scheduleExpr || !payloadKind) return denied("scheduleKind, scheduleExpr and payloadKind are required");
        return result({ job: scheduler.upsertJob({ ...fields, scheduleKind, scheduleExpr, payloadKind, createdBy: principal.userId }) });
      } catch (err) {
        return denied(err instanceof Error ? err.message : String(err));
      }
    },
  };
  return [cron, { ...cron, name: "automations", label: "Automations" }];
}
