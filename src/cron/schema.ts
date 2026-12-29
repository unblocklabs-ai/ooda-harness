import type { MediumDeliveryTarget } from "@unblocklabs/ooda-sdk";
import { Type, type Static } from "typebox";
import { Check } from "typebox/value";
import { fallbackTargetsSchema, literals, thinkingLevelSchema } from "../config.ts";
import { cronDeliveryModes, cronObjectiveModes, cronPayloadKinds, cronScheduleKinds, cronTriggerErrorModes, type CronJob, type OodaConfig, type Principal } from "../types.ts";
import type { CronJobInstance } from "./read.ts";
import { describeCronRouting, hasCronRouteOverride } from "./routing.ts";

/** A patch field: `undefined` keeps the previous value; anything else (including a clearing `null`) replaces it. */
export function keep<T>(next: T | undefined, previous: T): T {
  return next === undefined ? previous : next;
}

export const CRON_SESSION_SCOPE_DENIED = "Cron may only target isolated or main sessions";
export const CRON_DELIVERY_SCOPE_DENIED = "Cron delivery must stay in the originating conversation";

export function isScopedCronSession(target: string): boolean {
  return target === "isolated" || target === "main";
}

export function matchesCronOrigin(origin: Principal | undefined, medium: string | null | undefined,
  channel: string | null | undefined, thread: string | null): boolean {
  return !!channel && medium === origin?.medium && channel === origin?.channelId && thread === (origin.threadId ?? null);
}

const text = Type.String({ minLength: 1 });
const nullableText = Type.Union([text, Type.Null()]);
const trigger = Type.Union([Type.String({
  description: "Async JavaScript body with trigger ({ state, jobId, now }) and exec({ command, cwd?, timeoutSeconds? }). Return { fire, state?, message? }. Null removes the trigger.",
}), Type.Null()]);

export const cronJobFields = Type.Partial(Type.Object({
  name: text,
  enabled: Type.Boolean(),
  scheduleKind: literals(cronScheduleKinds),
  scheduleExpr: text,
  timezone: text,
  payloadKind: literals(cronPayloadKinds),
  payloadText: Type.String(),
  skipIfScratchEmpty: Type.Boolean({ description: "Skip scheduled agent turns only with fresh, explicitly empty scratch and no pending notices." }),
  trigger,
  triggerScript: trigger,
  triggerState: Type.Union([Type.Record(Type.String(), Type.Unknown()), Type.Null()]),
  triggerOnError: literals(cronTriggerErrorModes,
    { description: "Defaults to fail_closed for commands and fail_open for agent turns." }),
  timeoutSec: Type.Union([Type.Number({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER / 1000 }), Type.Null()],
    { description: "Timeout in seconds; 0 = unlimited, null = default." }),
  noOutputTimeoutSec: Type.Union([Type.Number({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER / 1000 }), Type.Null()],
    { description: "Command jobs: stop after this many seconds without output; 0 or null = no limit." }),
  outputMaxBytes: Type.Union([Type.Integer({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER }), Type.Null()],
    { description: "Command jobs: trailing output bytes to keep; 0 = unlimited, null = default." }),
  sessionTarget: text,
  deliveryMode: literals(cronDeliveryModes),
  objectiveMode: Type.Enum(cronObjectiveModes, {
    description: "Override failure tracking for this job (on_failure or off); omit to use the configured default.",
  }),
  deliveryMedium: nullableText,
  deliveryChannel: nullableText,
  deliveryThreadId: nullableText,
  deliveryThreadTs: nullableText,
  runner: nullableText,
  model: nullableText,
  provider: Type.Union([text, Type.Null()], { description: "Pi provider override; null uses the runtime provider." }),
  fallbacks: Type.Union([fallbackTargetsSchema, Type.Null()], {
    description: "Ordered fallback routes; [] disables fallback, null removes the override (inherit runtime.fallbacks).",
  }),
  policyName: Type.Union([text, Type.Null()], { description: "Owner-assigned tool policy. Null removes an explicit assignment." }),
  thinking: Type.Union([thinkingLevelSchema, Type.Null()]),
}, { additionalProperties: false }));

const cronUpsertInput = Type.Object({
  ...cronJobFields.properties,
  id: Type.Optional(text),
  createdBy: Type.Optional(nullableText),
}, { additionalProperties: false });

export type CronJobPatch = Static<typeof cronUpsertInput>;

export function parseCronJobPatch(input: unknown): CronJobPatch {
  if (!Check(cronUpsertInput, input)) throw new Error("Invalid cron job fields");
  return input;
}

export function normalizeCronJobPatch({ trigger, deliveryThreadId, ...fields }: CronJobPatch) {
  return { ...fields,
    triggerScript: trigger === undefined ? fields.triggerScript : trigger,
    deliveryThreadTs: deliveryThreadId === undefined ? fields.deliveryThreadTs : deliveryThreadId,
  };
}

export const cronTestInput = Type.Object({
  persistState: Type.Optional(Type.Boolean({ description: "Write changed trigger state (default false)." })),
  sampleText: Type.Optional(Type.String({ description: "Check delivery suppression for this exact text." })),
}, { additionalProperties: false });

export type CronTestOptions = Static<typeof cronTestInput>;

export function cronDelivery(job: CronJob) {
  if (job.deliveryMode !== "announce" || !job.deliveryChannel) return null;
  const creator = job.creatorPrincipal?.principal;
  return { medium: job.deliveryMedium ?? "", channelId: job.deliveryChannel, threadId: job.deliveryThreadTs,
    accountId: creator && creator.medium === job.deliveryMedium && creator.channelId === job.deliveryChannel ? creator.accountId ?? null : null };
}

/** The medium target an announcement posts to; `accountId` is omitted unless the creator's own account owns the channel. */
export function cronDeliveryTarget(job: CronJob): MediumDeliveryTarget | null {
  const delivery = cronDelivery(job);
  return delivery && { channelId: delivery.channelId, threadId: delivery.threadId, ...(delivery.accountId && { accountId: delivery.accountId }) };
}

export function cronSessionKey({ id, instanceId, sessionTarget }: Pick<CronJobInstance, "id" | "instanceId" | "sessionTarget">): string {
  return sessionTarget === "main" ? `cron:${id}:${instanceId}:main` : sessionTarget;
}

export function serializeCronJob({ instanceId: _instanceId, creatorPrincipal: _creatorPrincipal, ...job }: CronJob & { instanceId?: string }) {
  return { ...job, deliveryThreadId: job.deliveryThreadTs };
}

export function serializeConfiguredCronJob(cfg: Pick<OodaConfig, "runtime">, job: CronJob & { instanceId?: string }) {
  const routeDiagnostics = hasCronRouteOverride(job) ? describeCronRouting(cfg, job) : undefined;
  return { ...serializeCronJob(job), ...(routeDiagnostics && { routeDiagnostics }) };
}
