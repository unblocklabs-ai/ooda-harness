import { createHash } from "node:crypto";
import { Type, type Static } from "typebox";
import { Check } from "typebox/value";
import { fallbackTargetsSchema, thinkingLevelSchema } from "../config.ts";
import { cronDeliveryModes, cronPayloadKinds, cronScheduleKinds, cronTriggerErrorModes, type CronJob, type Principal } from "../types.ts";
import { cronJobObjectiveModes, type CronJobInstance } from "./read.ts";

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
  scheduleKind: Type.Union(cronScheduleKinds.map((value) => Type.Literal(value))),
  scheduleExpr: text,
  timezone: text,
  payloadKind: Type.Union(cronPayloadKinds.map((value) => Type.Literal(value))),
  payloadText: Type.String(),
  trigger,
  triggerScript: trigger,
  triggerState: Type.Union([Type.Record(Type.String(), Type.Unknown()), Type.Null()]),
  triggerOnError: Type.Union(cronTriggerErrorModes.map((value) => Type.Literal(value)),
    { description: "Defaults to fail_closed for commands and fail_open for agent turns." }),
  timeoutSec: Type.Union([Type.Number({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER / 1000 }), Type.Null()],
    { description: "Timeout in seconds; 0 = unlimited, null = default." }),
  sessionTarget: text,
  deliveryMode: Type.Union(cronDeliveryModes.map((value) => Type.Literal(value))),
  objectiveMode: Type.Enum(cronJobObjectiveModes, {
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

export const cronUpsertInput = Type.Object({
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

export function cronSessionKey(job: CronJobInstance, liveAuthority?: unknown): string {
  const hash = createHash("sha256").update(JSON.stringify([job.instanceId, job.sessionTarget, job.payloadKind, job.deliveryMode,
    cronDelivery(job), job.createdBy, job.creatorPrincipal, job.policyName, job.toolCap, job.guardTools, liveAuthority])).digest("hex");
  return `cron:${job.id}:${hash}:main`;
}

export function serializeCronJob({ instanceId: _instanceId, creatorPrincipal: _creatorPrincipal, ...job }: CronJob & { instanceId?: string }) {
  return { ...job, deliveryThreadId: job.deliveryThreadTs };
}
