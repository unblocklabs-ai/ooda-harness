import { Type, type Static } from "typebox";
import { Clean } from "typebox/value";
import { canManageAllCrons, canManageCron, canRunCommandCron } from "../config.ts";
import { errorMessage } from "../core/errors.ts";
import { rawPrincipal, verifiedHandle } from "../identities.ts";
import { jsonResult, omitBlankOptionalStrings, toolFailure as denied, toolParameters } from "../tools/params.ts";
import type { CronJob, HarnessTool, OodaConfig } from "../types.ts";
import { cronJobFields, cronSessionKey, cronTestInput, isScopedCronSession, matchesCronOrigin, normalizeCronJobPatch, serializeCronJob } from "./schema.ts";
import type { CronScheduler } from "./scheduler.ts";

export const cronToolNames = ["cron", "automations"] as const;

/**
 * Aliases a runner should not present to the model: `automations` shares `cron`'s implementation
 * and schema, so when a run may use both, declaring both only repeats the schema. The alias stays
 * registered and dispatchable, and a grant of `automations` alone still presents it.
 */
export function redundantCronAliases(names: Iterable<string>): Set<string> {
  const granted = new Set(names);
  return granted.has(cronToolNames[0]) && granted.has(cronToolNames[1]) ? new Set([cronToolNames[1]]) : new Set();
}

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
    name: cronToolNames[0],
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
      const params = Clean(parameters, omitBlankOptionalStrings(raw, [...parameters.required, "sampleText"])) as Static<typeof parameters>;
      const { action, jobId, id: paramId, limit, includeDisabled, persistState, sampleText, ...rawFields } = params;
      const fields = normalizeCronJobPatch(rawFields);
      const id = jobId ?? paramId;
      const job = id ? scheduler.getJob(id) : null;
      const assignedPolicy = action === "add" && fields.policyName === undefined ? cfg.cron.policyName : fields.policyName;
      const { authority, constraints, grant, scoped, principal: resolved } = scheduler.toolCaller(ctx);
      const strict = scoped || cfg.toolAccess !== undefined || job?.toolCap !== undefined || job?.policyName !== undefined || assignedPolicy !== undefined;
      const principal = strict || ctx.principal.medium === "subagent" ? resolved : ctx.principal;
      const localOperator = strict && grant.isOwner && authority.lane === "cli";
      if (!localOperator && !canManageCron(cfg, principal)) return denied("Cron access denied by permissions.cron.allowFrom");
      if (strict && !cronToolNames.some((name) => grant.allowed.has(name))) return denied("Cron access requires the cron or automations tool");
      const manageAll = localOperator || ((!strict || grant.isOwner) && canManageAllCrons(cfg, principal));
      const canRunCommand = strict ? scheduler.canUseShell(authority, constraints) : canRunCommandCron(cfg, principal);
      const commandDenied = "Command cron denied by permissions.cron.allowCommandPayload";
      const processDenied = "Command cron or shell trigger requires process";
      const caller = verifiedHandle(authority.principal);
      const accessError = (candidate: CronJob): string | undefined => {
        const capped = strict || candidate.toolCap !== undefined || candidate.policyName !== undefined;
        const owned = capped
          ? caller !== undefined && scheduler.isCreator(candidate, caller, resolved.personId)
          : principal.userId !== undefined && candidate.createdBy === principal.userId;
        if (!(manageAll && (!capped || grant.isOwner)) && (!owned || candidate.ownerPluginId)) {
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
      if (action === "add" && !grant.isOwner && !caller) return denied("Cron creation requires a verified handle");
      if ((action === "add" || action === "update") && !grant.isOwner &&
          (Object.hasOwn(raw, "provider") || Object.hasOwn(raw, "fallbacks") ||
            (strict && (fields.policyName !== undefined || Object.hasOwn(raw, "runner") ||
              Object.hasOwn(raw, "backend") || Object.hasOwn(raw, "model"))))) {
        return denied("Cron runner, provider, model, fallback and policy overrides are owner-only");
      }
      if (strict && !grant.isOwner) {
        if (action === "remove" && job?.toolCap?.some((name) => !grant.allowed.has(name))) {
          return denied("Cron job exceeds caller's tool authority");
        }
        if (action !== "remove") {
          const sessionTarget = fields.sessionTarget ?? job?.sessionTarget ?? "isolated";
          if (!isScopedCronSession(sessionTarget)) return denied("Cron may only target isolated or main sessions");
          const origin = job?.creatorPrincipal?.principal ?? authority.principal;
          if ((fields.deliveryMode ?? job?.deliveryMode) === "announce") {
            const editing = action === "add" || action === "update";
            const channel = fields.deliveryChannel === undefined ? job?.deliveryChannel ?? (editing ? origin.channelId : null) : fields.deliveryChannel;
            const medium = fields.deliveryMedium === undefined ? job?.deliveryMedium ?? (editing ? origin.medium : null) : fields.deliveryMedium;
            const thread = fields.deliveryThreadTs === undefined ? job?.deliveryThreadTs ?? (editing ? origin.threadId : null) : fields.deliveryThreadTs;
            if (!matchesCronOrigin(origin, medium, channel, thread ?? null)) {
              return denied("Cron delivery must stay in the originating conversation");
            }
            if (editing) {
              fields.deliveryChannel = channel;
              fields.deliveryMedium = medium;
              fields.deliveryThreadTs = thread;
            }
          }
        }
      }
      const shell = (fields.payloadKind ?? job?.payloadKind) === "command" ||
        (fields.triggerScript === undefined ? job?.triggerScript : fields.triggerScript) != null;
      if (strict && shell && action !== "remove" && !grant.allowed.has("process")) return denied(processDenied);
      if (action === "remove" && job) return result({ removed: scheduler.removeJob(job.id) });
      try {
        if (action === "test" && job) {
          return result(await scheduler.testJob(job.id, { persistState, sampleText }, ctx));
        }
        if (action === "run" && job) {
          const target = cronSessionKey(job);
          if (job.payloadKind !== "command" && job.sessionTarget !== "isolated"
            && (target === ctx.sessionId || target === ctx.sessionKey)) {
            return denied("Cannot wait for a cron run targeting the current session");
          }
          const run = await scheduler.runNow(job.id, ctx);
          return result({ run }, run.status === "error");
        }
        const { scheduleKind, scheduleExpr, payloadKind, deliveryMode, deliveryChannel, deliveryMedium, deliveryThreadTs } = fields;
        if ((deliveryMode ?? job?.deliveryMode) === "announce") {
          if (deliveryChannel === undefined && !job?.deliveryChannel) fields.deliveryChannel = principal.channelId;
          if (deliveryMedium === undefined && !job?.deliveryMedium) fields.deliveryMedium = principal.medium;
          if (action === "add" && deliveryThreadTs === undefined && fields.deliveryChannel === principal.channelId &&
              fields.deliveryMedium === principal.medium) fields.deliveryThreadTs = principal.threadId;
        }
        const security = strict ? scheduler.captureAuthority(job, authority, grant, assignedPolicy, constraints) : undefined;
        if (shell && security && !security.toolCap.includes("process")) return denied(processDenied);
        const createdBy = strict ? localOperator ? "cli" : caller : principal.userId;
        // Keep the attested route without opting legacy jobs into a new tool policy.
        const creatorPrincipal = action === "add" && !security && cfg.objectives.enabled
          ? { ...authority, principal: rawPrincipal(principal) } : undefined;
        if (id) return result({ job: serializeCronJob(scheduler.upsertJob({ ...fields, creatorPrincipal, ...security, id, createdBy })) });
        if (!scheduleKind || !scheduleExpr || !payloadKind) return denied("scheduleKind, scheduleExpr and payloadKind are required");
        return result({ job: serializeCronJob(scheduler.upsertJob({ ...fields, creatorPrincipal, ...security, scheduleKind, scheduleExpr, payloadKind, createdBy })) });
      } catch (err) {
        return denied(errorMessage(err));
      }
    },
  };
  return [cron, { ...cron, name: cronToolNames[1], label: "Automations" }];
}
