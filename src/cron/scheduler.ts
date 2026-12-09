import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import type { MediumDeliveryTarget, ToolCallContext } from "@unblocklabs/ooda-sdk";
import { Cron } from "croner";
import { canRunCommandCron, validateFallbackTargets } from "../config.ts";
import type { OodaEngine } from "../core/engine.ts";
import { errorMessage } from "../core/errors.ts";
import type { HarnessEventBus } from "../core/events.ts";
import { trackPending } from "../core/queue.ts";
import { isSilentReply } from "../core/sentinels.ts";
import { isDuration, startTimer } from "../core/timer.ts";
import { rawPrincipal, verifiedHandle } from "../identities.ts";
import { bindCronWakeClaim } from "../objectives/wake.ts";
import type { StateDb } from "../store/db.ts";
import type { CronFailureObjectiveInput } from "../store/objectives.ts";
import { rawAuthority, uniqueAuthorities } from "../subagents/tool-authority.ts";
import { requireToolPolicy, type EffectiveToolPolicy, type ToolAuthority } from "../tool-policy.ts";
import { deadline, runShell } from "../tools/shell.ts";
import { cronDeliveryModes, cronPayloadKinds, cronScheduleKinds, cronTriggerErrorModes,
  type CronJob, type CronRunRecord, type OodaConfig, type Principal } from "../types.ts";
import { capCronPolicy, cronJobObjectiveModes, cronPolicyInput, HEARTBEAT_CRON_ID, heartbeatInstructions, type CronJobInstance, type CronRunScope } from "./read.ts";
import { cronDelivery, cronSessionKey, isScopedCronSession, matchesCronOrigin, normalizeCronJobPatch, type CronJobPatch, type CronTestOptions } from "./schema.ts";
import { runTrigger, validateTriggerScript } from "./trigger.ts";

type Deliver = (job: CronJob, run: CronRunRecord, text: string, signal: AbortSignal, turnRunId?: string) => Promise<void>;
type PreviewDelivery = (medium: string, target: MediumDeliveryTarget, signal: AbortSignal) => Promise<MediumDeliveryTarget | undefined>;
type JobFields = Omit<CronJob, "createdAt" | "updatedAt" | "lastRunAt" | "nextRunAt" | "lastStatus" | "lastError" | "policyName" | "spent" | "fallbacks"> & {
  policyName?: string | null;
  fallbacks?: CronJob["fallbacks"] | null;
};
type JobInput = Partial<JobFields> & (
  Pick<JobFields, "id"> | Pick<JobFields, "scheduleKind" | "scheduleExpr" | "payloadKind">
);
interface CommandResult {
  stdout: string;
  stderr: string;
  exitCode: number | null;
  signal: NodeJS.Signals | null;
}
type TriggerState = NonNullable<CronJob["triggerState"]> | null;
interface GateReceipt {
  hasTrigger: boolean;
  fire: boolean;
  message: string | null;
  stateBefore: TriggerState;
  stateAfter: TriggerState;
  stateChanged: boolean;
  stateWritten: boolean;
  error: string | null;
  durationMs: number;
}
interface DeliveryPreview {
  mode: CronJob["deliveryMode"];
  medium: string | null;
  target: MediumDeliveryTarget | null;
  resolved: boolean;
  error: string | null;
  suppressesNoReply: true;
  wouldDeliverSample: boolean;
}
type RunResult = CronRunRecord & {
  command?: CommandResult;
  triggerFired?: boolean | null;
  triggerState?: TriggerState;
  triggerStateUpdated?: boolean;
};
type ClaimedSlot = { run: RunResult; nextRunAt: number | null };

/** Durable provenance of a claimed slot, persisted on the run (`cron_runs.claim_context_json`). */
export type CronClaimContext = {
  v: 1;
  jobId: string;
  instanceId: string;
  scheduleKind: CronJob["scheduleKind"];
  /** The slot this run consumed. */
  slotAt: number | null;
  /** A one-shot `at` job: the slot is spent (`next_run_at = NULL`) while operator intent (`enabled`) is unchanged. */
  oneShot: boolean;
  claimedAt: number;
  /** Prepared before consuming a tracked one-shot. Removed atomically when its obligation is discharged. */
  pendingFailure?: CronFailureObjectiveInput;
};

export type HeartbeatStatus = {
  enabled: boolean;
  status: "disabled" | "ok" | "missing_instructions";
  /** Why instructions are missing: the file is absent, empty (or only headings/comments), or unreadable. */
  reason?: "missing" | "empty" | "unreadable";
  everySec: number;
  file: string;
  nextFireAt: number | null;
  lastClaimedAt: number | null;
  /** Missed slots coalesced into the most recent run (1 = on time). */
  lastMissedSlots: number | null;
  lastRun: Pick<CronRunRecord, "id" | "status" | "startedAt" | "endedAt" | "error"> | null;
};

export class DaemonDrainingError extends Error {
  readonly code = "DAEMON_DRAINING";
  readonly retryable = true;

  constructor() { super("Daemon is draining; retry after it resumes"); }
}

class CronAuthorizationError extends Error {}

function newRun(jobId: string, startedAt = Date.now()): RunResult {
  return { id: randomUUID(), jobId, startedAt, endedAt: null, status: "running", summary: null, error: null, sessionId: null };
}

function intervalMs(expr: string): number {
  const match = /^(\d+(?:\.\d+)?)([smh])?$/i.exec(expr);
  const unit = match?.[2]?.toLowerCase();
  const ms = Math.round(Number(match?.[1]) * (unit === "h" ? 3_600_000 : unit === "m" ? 60_000 : 1000));
  if (!Number.isSafeInteger(ms) || ms < 1) throw new Error("Expected positive seconds or a duration such as 5m");
  return ms;
}

function nextRun(job: CronJob, now: number): number | null {
  const expr = job.scheduleExpr.trim();
  switch (job.scheduleKind) {
    case "cron":
      if (![5, 6].includes(expr.split(/\s+/).length)) throw new Error("Expected a 5- or 6-field cron expression");
      // Validate the timezone even when the pattern has no future occurrence.
      new Intl.DateTimeFormat("en", { timeZone: job.timezone });
      return new Cron(expr, { timezone: job.timezone }).nextRun(new Date(now))?.getTime() ?? null;
    case "every": {
      const ms = intervalMs(expr);
      const previous = job.nextRunAt ?? now;
      const next = previous + (Math.floor((now - previous) / ms) + 1) * ms;
      if (!Number.isSafeInteger(next)) throw new Error("Interval exceeds the supported timestamp range");
      return next;
    }
    case "at": {
      const date = Date.parse(expr);
      if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}.*(?:Z|[+-]\d{2}:?\d{2})$/i.test(expr) || !Number.isFinite(date)) {
        throw new Error("Expected an ISO timestamp with a timezone offset");
      }
      return date;
    }
  }
}

/** Provider/fallback overrides: undefined keeps the previous value, null removes the override. */
function routing(input: { provider?: string | null; fallbacks?: CronJob["fallbacks"] | null },
  previous: CronJob | undefined | null): Pick<CronJob, "provider" | "fallbacks"> {
  const provider = input.provider === undefined ? previous?.provider ?? null : input.provider;
  const fallbacks = input.fallbacks === undefined ? previous?.fallbacks : input.fallbacks ?? undefined;
  return { ...(provider !== null && { provider }), ...(fallbacks !== undefined && { fallbacks }) };
}

function sameSchedule(a: CronJob, b: CronJob): boolean {
  return a.scheduleKind === b.scheduleKind && a.scheduleExpr === b.scheduleExpr && a.timezone === b.timezone;
}

function allowsAnnouncement(job: CronJob, text: string): boolean {
  return job.deliveryMode === "announce" && Boolean(job.deliveryChannel && text.trim()) && !isSilentReply(text, "cron");
}

const operator: ToolAuthority = { principal: { medium: "cli", chatType: "internal" }, lane: "cli" };

export class CronScheduler {
  private readonly runningJobs = new Set<string>();
  private readonly operations = new Set<Promise<unknown>>();
  private readonly shutdown = new AbortController();
  private pollTimer?: ReturnType<typeof setInterval>;
  private cancelHeartbeat?: () => void;
  private lastHeartbeatMissedSlots: number | null = null;
  private readonly unpaidFailures = new Map<string, { job: CronJobInstance; run: RunResult }>();
  private readonly bus?: HarnessEventBus;
  private readonly isQuiescing: () => boolean;
  /** Notified for each objective closed because its cron job was deleted, disabled, opted out, or recovered. */
  onCronObjectiveClosed?: (objectiveId: string, reason: string) => void;

  constructor(
    cfg: OodaConfig,
    db: StateDb,
    engine: OodaEngine,
    deliverToChannel?: Deliver,
    bus?: HarnessEventBus,
    previewDestination?: PreviewDelivery,
    isQuiescing: () => boolean = () => false,
  ) {
    this.cfg = cfg;
    this.db = db;
    this.engine = engine;
    this.deliverToChannel = deliverToChannel;
    this.bus = bus;
    this.previewDestination = previewDestination;
    this.isQuiescing = isQuiescing;
  }

  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly engine: OodaEngine;
  private readonly deliverToChannel?: Deliver;
  private readonly previewDestination?: PreviewDelivery;

  start(): void {
    if (this.shutdown.signal.aborted || !this.cfg.cron.enabled || this.pollTimer) return;
    this.pollTimer = setInterval(() => this.poll(), this.cfg.cron.pollIntervalMs);
    this.poll();
    this.armHeartbeat();
  }

  stop(): void {
    clearInterval(this.pollTimer);
    this.cancelHeartbeat?.();
    this.pollTimer = undefined;
    this.cancelHeartbeat = undefined;
  }

  async drain(): Promise<void> {
    this.stop();
    this.shutdown.abort(new Error("Cron scheduler stopped"));
    await Promise.allSettled(this.operations);
  }

  getJob(id: string): CronJobInstance | null {
    return this.db.getCronJob(id);
  }

  runningCount(): number {
    return this.operations.size;
  }

  listJobs(includeDisabled = true): CronJobInstance[] {
    return this.db.listCronJobs(includeDisabled);
  }

  listRuns(scope?: CronRunScope, limit?: number): CronRunRecord[] {
    return this.db.listCronRuns(scope, limit);
  }

  toolCaller(ctx: ToolCallContext) {
    const authority = this.engine.getRunToolAuthority(ctx.runId) ?? { principal: rawPrincipal(ctx.principal), lane: ctx.lane };
    const constraints = this.engine.getRunToolConstraints(ctx.runId);
    const current = this.engine.getRunToolPolicy(ctx.runId);
    const legacyCap = current === undefined ? this.engine.getRunLegacyToolCap(ctx.runId) : undefined;
    const grant = current ?? this.engine.resolveToolAuthority(authority, constraints);
    if (legacyCap) grant.allowed = new Set(legacyCap.filter((name) => grant.allowed.has(name)));
    return { authority, constraints, principal: this.engine.resolvePrincipalIdentity(authority.principal),
      scoped: current !== undefined, restricted: current !== undefined || legacyCap !== undefined, grant };
  }

  canUseShell(authority: ToolAuthority, constraints: ToolAuthority[]): boolean {
    return [authority, ...constraints].every(({ principal, lane }) =>
      (lane === "cli" && principal.medium === "cli") || canRunCommandCron(this.cfg, this.engine.resolvePrincipalIdentity(principal)));
  }

  isCreator(job: CronJob, verified: string, personId?: string): boolean {
    const creator = job.creatorPrincipal?.principal;
    const handle = creator && verifiedHandle(creator);
    return !!handle && (handle === verified || (personId !== undefined && this.engine.resolvePrincipalIdentity(creator).personId === personId));
  }

  /** Explicit assignment is owner-only at ingress; even trusted edits can't expand an existing cap. */
  captureAuthority(job: CronJobInstance | null, authority: ToolAuthority, grant: EffectiveToolPolicy,
    policyName?: string | null, constraints: ToolAuthority[] = []) {
    // An edit is not an adoption. Leave the cap unset so a later explicit assignment can adopt the job.
    if (job && !job.creatorPrincipal && policyName == null) return;
    const assigned = policyName === undefined ? job?.policyName : policyName ?? undefined;
    const creator = job?.creatorPrincipal ?? { ...authority, principal: rawPrincipal(authority.principal),
      ...(constraints.length > 0 && { constraints: constraints.map((item) => ({ ...item, principal: rawPrincipal(item.principal) })) }) };
    if (assigned !== undefined) requireToolPolicy(this.cfg, assigned, "cron job");
    const input = cronPolicyInput({ creatorPrincipal: creator, policyName: assigned, payloadKind: job?.payloadKind ?? "agentTurn" });
    const current = this.engine.resolveToolAuthority(input.authority, input.constraints, job?.id);
    const allowed = new Set([...grant.allowed].filter((name) => current.allowed.has(name)));
    // Scope an update to both the previous incarnation cap and the editing turn.
    const toolCap = [...allowed].filter((name) => job?.toolCap === undefined || job.toolCap.includes(name)).sort();
    const guardTools = [...new Set([...job?.guardTools ?? [], ...grant.guarded, ...current.guarded])].sort();
    return { policyName: policyName === null ? null : assigned, creatorPrincipal: creator, toolCap, guardTools };
  }

  private jobPolicy(job: CronJob, caller?: ReturnType<CronScheduler["toolCaller"]>) {
    const strict = this.cfg.toolAccess !== undefined;
    if (!caller?.restricted && !strict && this.cfg.cron.policyName === undefined && job.toolCap === undefined && job.policyName === undefined) return;
    const { authority, constraints } = cronPolicyInput(job);
    if (caller) constraints.push(caller.authority, ...caller.constraints);
    const resolved = this.engine.resolveToolAuthority(authority, constraints, job.id);
    const grant = capCronPolicy(job, resolved, strict);
    if (caller) {
      // The caller's run can have a narrower cap or additional guards than its identity policy.
      grant.allowed = new Set([...grant.allowed].filter((name) => caller.grant.allowed.has(name)));
      grant.guarded = new Set([...grant.guarded, ...caller.grant.guarded].filter((name) => grant.allowed.has(name)));
      grant.isOwner &&= caller.grant.isOwner;
      if (caller.grant.policyName !== undefined) grant.allowUnenforcedRunners &&= caller.grant.allowUnenforcedRunners === true;
    }
    return { authority, constraints, grant };
  }

  private liveJobPolicy(job: CronJobInstance, caller?: ToolCallContext) {
    caller?.signal?.throwIfAborted();
    const policy = this.jobPolicy(job, caller && this.toolCaller(caller));
    if (!policy || job.id === HEARTBEAT_CRON_ID) return policy;
    const current = this.getJob(job.id);
    if (!current || current.instanceId !== job.instanceId || !isDeepStrictEqual(cronPolicyInput(current), cronPolicyInput(job))) {
      throw new CronAuthorizationError("Cron job authority changed before dispatch");
    }
    const scoped = capCronPolicy(current, policy.grant, this.cfg.toolAccess !== undefined);
    return { ...policy, grant: scoped };
  }

  private processPolicy(job: CronJobInstance, caller?: ToolCallContext) {
    const policy = this.liveJobPolicy(job, caller);
    this.assertProcess(job, policy);
    return policy;
  }

  private assertProcess(job: CronJob, policy: ReturnType<CronScheduler["jobPolicy"]>): void {
    if (policy && (!policy.grant.allowed.has("process") || !this.canUseShell(job.creatorPrincipal ?? policy.authority, policy.constraints))) {
      throw new CronAuthorizationError("Command cron or shell trigger requires process and permissions.cron.allowCommandPayload for its creator");
    }
  }

  private assertTargetScope(job: CronJob, policy: ReturnType<CronScheduler["jobPolicy"]>): void {
    const creator = job.creatorPrincipal;
    if (!policy || policy.grant.isOwner || job.id === HEARTBEAT_CRON_ID || (creator?.lane === "cli" && !policy.constraints.length)) return;
    if (!isScopedCronSession(job.sessionTarget)) {
      throw new CronAuthorizationError("Cron may only target isolated or main sessions");
    }
    if (job.deliveryMode === "announce" && !matchesCronOrigin(
      creator?.principal, job.deliveryMedium, job.deliveryChannel, job.deliveryThreadTs,
    )) {
      throw new CronAuthorizationError("Cron delivery must stay in the originating conversation");
    }
  }

  private async dispatchProcess<T>(job: CronJobInstance, runId: string, params: Record<string, unknown>, execute: () => Promise<T>,
    caller?: ToolCallContext, signal = this.shutdown.signal, onDispatch?: (policy: ReturnType<CronScheduler["jobPolicy"]>) => void): Promise<T> {
    while (true) {
      const policy = this.processPolicy(job, caller);
      if (policy?.grant.guarded.has("process")) {
        let denial: string | undefined;
        try {
          denial = await this.engine.checkToolGuards("process", params, {
            agentId: this.cfg.agent.id, runId, sessionId: "", sessionKey: cronSessionKey(job), conversationId: "",
            lane: "cron", principal: this.engine.resolvePrincipalIdentity(policy.authority.principal), workspace: this.cfg.agent.workspace, signal,
          }, policy.grant);
        } catch { throw new CronAuthorizationError('Tool "process" blocked: guard check failed'); }
        if (denial) throw new CronAuthorizationError(denial);
        if (!isDeepStrictEqual(policy, this.processPolicy(job, caller))) continue;
      }
      signal.throwIfAborted();
      onDispatch?.(policy);
      return execute();
    }
  }

  upsertJob(input: JobInput): CronJobInstance {
    const id = input.id ?? randomUUID();
    if (id === HEARTBEAT_CRON_ID) throw new Error("Reserved heartbeat job ID");
    const previous = this.getJob(id);
    if (input.toolCap === undefined) {
      const assigned = input.policyName === undefined && !previous ? this.cfg.cron.policyName : input.policyName;
      if (this.cfg.toolAccess !== undefined || assigned != null || previous?.toolCap !== undefined || previous?.policyName !== undefined) {
        const grant = this.engine.resolveToolPolicy(operator.principal, operator.lane, { jobId: id });
        const authority = this.captureAuthority(previous, operator, grant, assigned);
        if (authority) input = { ...input, createdBy: "cli", ...authority };
      }
    }
    const scheduleKind = input.scheduleKind ?? previous?.scheduleKind;
    const scheduleExpr = input.scheduleExpr ?? previous?.scheduleExpr;
    const payloadKind = input.payloadKind ?? previous?.payloadKind;
    if (!scheduleKind || !scheduleExpr || !payloadKind) {
      throw new Error("scheduleKind, scheduleExpr and payloadKind are required");
    }
    if (!cronScheduleKinds.includes(scheduleKind) || !cronPayloadKinds.includes(payloadKind)) {
      throw new Error("Invalid cron scheduleKind or payloadKind");
    }
    const deliveryChannel = input.deliveryChannel === undefined ? previous?.deliveryChannel ?? null : input.deliveryChannel;
    const deliveryMedium = input.deliveryMedium === undefined ? previous?.deliveryMedium ?? null : input.deliveryMedium;
    const sameTarget = deliveryChannel === previous?.deliveryChannel && deliveryMedium === previous?.deliveryMedium;
    const triggerOnError = input.triggerOnError ?? previous?.triggerOnError;
    const objectiveMode = input.objectiveMode ?? previous?.objectiveMode;
    const policyName = input.policyName === undefined ? previous?.policyName : input.policyName ?? undefined;
    if (policyName !== undefined) requireToolPolicy(this.cfg, policyName, "cron job");
    const toolCap = input.toolCap === undefined ? previous?.toolCap : input.toolCap.filter((name) => !previous?.toolCap || previous.toolCap.includes(name));
    const guardTools = input.guardTools === undefined ? previous?.guardTools : [...new Set([...previous?.guardTools ?? [], ...input.guardTools])].sort();
    const creatorPrincipal = previous?.creatorPrincipal ?? input.creatorPrincipal;
    const now = Date.now();
    const job: CronJob = {
      id, scheduleKind, scheduleExpr, payloadKind,
      name: input.name ?? previous?.name ?? id,
      enabled: input.enabled ?? previous?.enabled ?? true,
      timezone: input.timezone ?? previous?.timezone ?? this.cfg.agent.timezone,
      payloadText: input.payloadText ?? previous?.payloadText ?? "",
      triggerScript: input.triggerScript === undefined ? previous?.triggerScript ?? null : input.triggerScript,
      ...(triggerOnError !== undefined && { triggerOnError }),
      ...(objectiveMode !== undefined && { objectiveMode }),
      triggerState: input.triggerState === undefined ? previous?.triggerState ?? null : input.triggerState,
      timeoutSec: input.timeoutSec === undefined ? previous?.timeoutSec ?? null : input.timeoutSec,
      sessionTarget: input.sessionTarget ?? previous?.sessionTarget ?? "isolated",
      deliveryMode: input.deliveryMode ?? previous?.deliveryMode ?? "none",
      deliveryChannel, deliveryMedium,
      deliveryThreadTs: input.deliveryThreadTs === undefined ? sameTarget ? previous?.deliveryThreadTs ?? null : null : input.deliveryThreadTs,
      runner: input.runner === undefined ? previous?.runner ?? null : input.runner,
      ownerPluginId: previous?.ownerPluginId ?? input.ownerPluginId ?? null,
      model: input.model === undefined ? previous?.model ?? null : input.model,
      ...routing(input, previous),
      thinking: input.thinking === undefined ? previous?.thinking ?? null : input.thinking,
      createdBy: previous ? previous.createdBy : input.createdBy ?? null,
      ...(policyName !== undefined && { policyName }),
      ...(toolCap !== undefined && { toolCap }),
      ...(guardTools !== undefined && { guardTools }),
      ...(creatorPrincipal !== undefined && { creatorPrincipal }),
      createdAt: previous?.createdAt ?? now, updatedAt: now, lastRunAt: previous?.lastRunAt ?? null,
      lastStatus: previous?.lastStatus ?? null, lastError: previous?.lastError ?? null, nextRunAt: null,
    };
    if (!cronDeliveryModes.includes(job.deliveryMode)) throw new Error("Invalid cron deliveryMode");
    if (objectiveMode !== undefined && !(cronJobObjectiveModes as readonly string[]).includes(objectiveMode)) {
      throw new Error("Invalid cron objectiveMode");
    }
    if (job.triggerOnError !== undefined && !cronTriggerErrorModes.includes(job.triggerOnError)) {
      throw new Error("Invalid cron triggerOnError");
    }
    if (job.payloadKind !== "heartbeat" && !job.payloadText.trim()) throw new Error("payloadText is required");
    if (job.timeoutSec != null && !isDuration(job.timeoutSec, 1000)) {
      throw new Error("Invalid cron timeoutSec");
    }
    if ((job.payloadKind === "command" || job.triggerScript != null) && (!previous || input.payloadKind !== undefined ||
      input.payloadText !== undefined || input.triggerScript !== undefined || input.policyName !== undefined)) {
      this.assertProcess(job, this.jobPolicy(job));
    }
    if (input.triggerScript != null) validateTriggerScript(input.triggerScript);
    if (input.fallbacks != null) validateFallbackTargets(this.cfg, input.fallbacks, "cron job fallbacks");
    const next = nextRun(job, now);
    if (job.enabled) {
      job.nextRunAt = previous?.enabled && sameSchedule(job, previous) ? previous.nextRunAt : next;
    }
    const saved = this.db.upsertCronJob(job);
    if (!saved.enabled) this.closeCronObjectives(saved.id, "Cron job disabled");
    else if (saved.objectiveMode === "off") this.closeCronObjectives(saved.id, "Cron job objective tracking turned off");
    return saved;
  }

  private closeCronObjectives(jobId: string, reason: string): void {
    for (const objective of this.db.closeCronObjectivesForJob(jobId, reason, Date.now())) {
      this.notifyCronObjectiveClosed(objective.objectiveId, reason);
    }
  }

  private notifyCronObjectiveClosed(objectiveId: string, reason: string): void {
    try { this.onCronObjectiveClosed?.(objectiveId, reason); }
    catch (err) { console.error(`[cron objective] close notify ${objectiveId}:`, errorMessage(err)); }
  }

  saveCliJob(patch: CronJobPatch): CronJob {
    const input = normalizeCronJobPatch(patch);
    if (input.id !== undefined) {
      if (!this.getJob(input.id)) throw new Error(`Cron job not found: ${input.id}`);
      return this.upsertJob({ ...input, id: input.id });
    }
    return this.upsertJob({
      ...input, name: input.name ?? `job-${Date.now().toString(36)}`, scheduleKind: input.scheduleKind ?? "cron",
      scheduleExpr: input.scheduleExpr ?? "0 * * * *", payloadKind: input.payloadKind ?? "agentTurn",
    });
  }

  removeJob(id: string): boolean {
    const removed = this.db.deleteCronJob(id);
    this.closeCronObjectives(id, "Cron job deleted");
    return removed;
  }

  async runNow(jobId: string, caller?: ToolCallContext): Promise<RunResult> {
    if (this.shutdown.signal.aborted || this.isQuiescing()) throw new DaemonDrainingError();
    const job = this.getJob(jobId);
    if (!job) throw new Error(`Cron job not found: ${jobId}`);
    return this.track(job, undefined, caller);
  }

  async testJob(jobId: string, { persistState = false, sampleText = "Sample output" }: CronTestOptions = {}, caller?: ToolCallContext) {
    if (this.shutdown.signal.aborted || this.isQuiescing()) throw new DaemonDrainingError();
    const job = this.getJob(jobId);
    if (!job) throw new Error(`Cron job not found: ${jobId}`);
    return trackPending(this.operations, (async () => ({
      jobId,
      gate: await this.evaluateCronTrigger(job, persistState, randomUUID(), caller),
      delivery: await this.previewDelivery(job, sampleText),
    }))());
  }

  private async previewDelivery(job: CronJob, sampleText: string): Promise<DeliveryPreview> {
    const { deliveryMode: mode, deliveryMedium: medium, deliveryChannel: channelId, deliveryThreadTs: threadId } = job;
    const preview: DeliveryPreview = { mode, medium, target: channelId ? { channelId, threadId } : null,
      resolved: false, error: null, suppressesNoReply: true, wouldDeliverSample: false };
    if (mode !== "announce") return preview;
    if (!medium || !preview.target) {
      preview.error = "Cron announcement requires a medium and channel";
      return preview;
    }
    try {
      this.shutdown.signal.throwIfAborted();
      const resolved = await this.previewDestination?.(medium, preview.target, this.shutdown.signal);
      if (resolved) {
        preview.target = resolved;
        preview.resolved = true;
      }
      preview.wouldDeliverSample = allowsAnnouncement(job, sampleText);
    } catch (err) {
      preview.error = errorMessage(err);
    }
    return preview;
  }

  private poll(): void {
    if (this.isQuiescing()) return;
    const now = Date.now();
    for (const [id, { job, run }] of this.unpaidFailures) {
      try {
        const claim = this.db.getCronRunClaimContext(id) as CronClaimContext | null;
        const current = this.getJob(job.id);
        if (claim?.pendingFailure && current?.instanceId === job.instanceId && current.enabled && this.cfg.objectives.enabled &&
          (current.objectiveMode ?? this.cfg.objectives.cron.mode) !== "off" && (run.status === "error" || (run.status === "ok" && run.error))) {
          this.db.upsertCronFailureObjective({ ...claim.pendingFailure, error: run.error, now });
        }
        this.unpaidFailures.delete(id);
      } catch (err) { console.error("[cron objective] settlement retry:", errorMessage(err)); }
    }
    for (const job of this.listJobs(false)) {
      if (job.nextRunAt !== null && job.nextRunAt <= now && !this.runningJobs.has(job.instanceId)) {
        try {
          const run = newRun(job.id, now);
          const nextRunAt = job.scheduleKind === "at" ? null : nextRun(job, now);
          const claimContext: CronClaimContext = {
            v: 1, jobId: job.id, instanceId: job.instanceId, scheduleKind: job.scheduleKind, slotAt: job.nextRunAt,
            oneShot: job.scheduleKind === "at", claimedAt: now,
          };
          if (claimContext.oneShot && this.cfg.objectives.enabled && (job.objectiveMode ?? this.cfg.objectives.cron.mode) !== "off") {
            // If preparation itself is unavailable, leave the unexecuted slot due. Never spend it without provenance.
            let policy: ReturnType<CronScheduler["jobPolicy"]>;
            let resolved = false;
            try { policy = this.liveJobPolicy(job); resolved = true; } catch { /* Capture a zero-tool ceiling on denial. */ }
            const plan = this.objectiveSettlement(job, { ...run, status: "error" }, now, policy, resolved);
            if (plan?.kind === "failure") claimContext.pendingFailure = plan.input;
          }
          if (this.db.claimCronSlot(job, run, nextRunAt, claimContext)) {
            void this.track(job, { run, nextRunAt })
              .catch((err: unknown) => console.error(`[cron] ${job.id}:`, err));
          }
        } catch (err) {
          console.error(`[cron] ${job.id}:`, err);
        }
      }
    }
  }

  /**
   * The builtin heartbeat runs on a persisted schedule (`builtin_schedules`), so restarts and deploys never
   * reset its clock; every slot missed while the daemon was down coalesces into one catch-up run.
   */
  private armHeartbeat(): void {
    this.cancelHeartbeat?.();
    this.cancelHeartbeat = undefined;
    const { enabled, everySec } = this.cfg.cron.heartbeat;
    if (this.shutdown.signal.aborted || !this.pollTimer || !enabled || !(everySec > 0)) return;
    try {
      const schedule = this.db.updateBuiltinScheduleInterval(HEARTBEAT_CRON_ID, Math.round(everySec * 1000));
      this.cancelHeartbeat = startTimer(Math.max(0, schedule.nextFireAt - Date.now()), () => this.fireHeartbeat());
    } catch (err) {
      console.error("[heartbeat] could not arm schedule:", errorMessage(err));
    }
  }

  private fireHeartbeat(): void {
    // Idempotent re-entry (e.g. a direct call while a timer is armed) must never leak the armed timer.
    this.cancelHeartbeat?.();
    this.cancelHeartbeat = undefined;
    const { enabled, everySec, targetChannel } = this.cfg.cron.heartbeat;
    if (this.shutdown.signal.aborted || !this.pollTimer || !enabled || !(everySec > 0)) return;
    const interval = Math.round(everySec * 1000);
    if (this.isQuiescing()) {
      // Maintenance holds the slot (it stays due) and rechecks on the poll cadence.
      this.cancelHeartbeat = startTimer(Math.min(interval, this.cfg.cron.pollIntervalMs), () => this.fireHeartbeat());
      return;
    }
    try {
      const claim = this.db.claimOverdueBuiltinSchedule(HEARTBEAT_CRON_ID, interval);
      // A heartbeat still running absorbs the slot instead of stacking a second run.
      if (claim && !this.runningJobs.has(HEARTBEAT_CRON_ID)) {
        this.lastHeartbeatMissedSlots = claim.missedSlots;
        const now = Date.now();
        const job: CronJobInstance = {
          id: HEARTBEAT_CRON_ID, instanceId: HEARTBEAT_CRON_ID, name: "Heartbeat", enabled: true, timezone: this.cfg.agent.timezone,
          scheduleKind: "every", scheduleExpr: String(everySec), payloadKind: "heartbeat", payloadText: "",
          sessionTarget: "main", deliveryMode: targetChannel ? "announce" : "none", deliveryChannel: targetChannel,
          deliveryThreadTs: null, deliveryMedium: this.cfg.cron.heartbeat.targetMedium,
          ...(this.cfg.cron.heartbeat.policyName !== undefined && { policyName: this.cfg.cron.heartbeat.policyName }),
          runner: null, model: null, thinking: null, createdBy: null, ownerPluginId: null, createdAt: now, updatedAt: now,
          lastRunAt: null, nextRunAt: null, lastStatus: null, lastError: null,
        };
        void this.track(job).catch((err: unknown) => console.error("[heartbeat]", err));
      }
    } catch (err) {
      console.error("[heartbeat]", errorMessage(err));
    }
    this.armHeartbeat();
  }

  /** Persisted heartbeat schedule and instruction health for status and doctor. */
  heartbeatStatus(): HeartbeatStatus {
    const { cron, agent } = this.cfg;
    const { enabled, everySec, file } = cron.heartbeat;
    const active = cron.enabled && enabled && everySec > 0;
    const path = resolve(agent.workspace, file);
    let reason: HeartbeatStatus["reason"];
    if (active) {
      try { reason = heartbeatInstructions(readFileSync(path, "utf8")) ? undefined : "empty"; }
      catch (err) { reason = err && typeof err === "object" && "code" in err && err.code === "ENOENT" ? "missing" : "unreadable"; }
    }
    const schedule = this.db.getBuiltinSchedule(HEARTBEAT_CRON_ID);
    const last = this.db.listCronRuns(HEARTBEAT_CRON_ID, 1)[0];
    return {
      enabled: active, status: !active ? "disabled" : reason ? "missing_instructions" : "ok", ...(reason && { reason }),
      everySec, file: path, nextFireAt: active ? schedule?.nextFireAt ?? null : null, lastClaimedAt: schedule?.lastClaimedAt ?? null,
      lastMissedSlots: this.lastHeartbeatMissedSlots,
      lastRun: last ? { id: last.id, status: last.status, startedAt: last.startedAt, endedAt: last.endedAt, error: last.error } : null,
    };
  }

  private track(job: CronJobInstance, slot?: ClaimedSlot, caller?: ToolCallContext): Promise<RunResult> {
    return trackPending(this.operations, this.execute(job, slot, caller));
  }

  /**
   * What the terminal settle should do with this run's objective: resolve on a clean green run, capture a failure,
   * or nothing. The settle itself re-checks the live job row (incarnation, operator `enabled`, mode) atomically.
   */
  private objectiveSettlement(job: CronJobInstance, run: RunResult, now: number,
    policy: ReturnType<CronScheduler["jobPolicy"]>, policyResolved: boolean): NonNullable<Parameters<StateDb["settleCronRun"]>[2]>["objective"] {
    const config = this.cfg.objectives;
    if (!config.enabled) return undefined;
    const currentJob = job.id === HEARTBEAT_CRON_ID ? job : this.getJob(job.id);
    if (!currentJob || currentJob.instanceId !== job.instanceId) return undefined;
    // Only a clean green run recovers; an "ok" run with a fail-open trigger error still counts as failing.
    if (run.status === "ok" && run.error === null) return { kind: "success" };
    const failing = run.status === "error" || (run.status === "ok" && run.error !== null);
    // Operator intent: a disabled job captures nothing. A fired one-shot stays enabled (its slot is merely spent).
    if (!failing || !currentJob.enabled || (currentJob.objectiveMode ?? config.cron.mode) === "off") return undefined;

    const originPolicy = cronPolicyInput(job);
    const authority = policy?.authority ?? originPolicy.authority;
    const constraints = policy?.constraints ?? originPolicy.constraints;
    // If dispatch could not resolve a scoped policy, don't grant the Steward a second, broader path.
    const grant = policy?.grant ?? (policyResolved
      ? capCronPolicy(job, this.engine.resolveToolAuthority(authority, constraints, job.id), false) : undefined);
    const originPrincipal = rawPrincipal(job.creatorPrincipal?.principal ?? authority.principal);
    const { deliveryMode, deliveryMedium, deliveryChannel, deliveryThreadTs } = job;
    const sameDestination = deliveryMedium === originPrincipal.medium && deliveryChannel === originPrincipal.channelId
      && deliveryThreadTs === (originPrincipal.threadId ?? null);
    const route: Principal = deliveryMode === "announce" && deliveryMedium && deliveryChannel ? {
      medium: deliveryMedium, channelId: deliveryChannel, threadId: deliveryThreadTs ?? undefined,
      accountId: cronDelivery(job)?.accountId ?? undefined,
      userId: sameDestination ? originPrincipal.userId : undefined,
      chatType: sameDestination ? originPrincipal.chatType : "channel",
    } : originPrincipal;
    const origin = this.db.ensureSession({
      sessionKey: `${cronSessionKey(job)}:objective-origin`, principal: route,
      lane: route.medium === "cli" ? "cli" : route.channelId ? "user" : "cron",
    });
    return { kind: "failure", defaultMode: config.cron.mode, input: {
      cronJobId: job.id, cronJobInstanceId: job.instanceId, cronRunId: run.id, title: job.name,
      objective: `Restore cron job ${job.name} (${job.id}) and verify a successful run.`, error: run.error, now,
      originConversationId: origin.conversationId, originMedium: route.medium, originAccountId: route.accountId ?? null,
      originChannelId: route.channelId ?? null, originThreadId: route.threadId ?? null, originChatType: route.chatType,
      originPrincipal, authorityCeiling: {
        spawnerPrincipal: { ...rawAuthority(authority).principal, isOwner: grant?.isOwner ?? false }, spawnerLane: authority.lane,
        assignedPolicyName: authority.policyName, policyName: grant?.policyName,
        toolCap: [...grant?.allowed ?? []], guardTools: [...grant?.guarded ?? []], toolConstraints: uniqueAuthorities(constraints),
      },
    } };
  }

  private async execute(job: CronJobInstance, slot?: ClaimedSlot, caller?: ToolCallContext): Promise<RunResult> {
    if (this.runningJobs.has(job.instanceId)) throw new Error(`Cron job is already running: ${job.id}`);
    this.runningJobs.add(job.instanceId);
    try {
      const run = slot?.run ?? newRun(job.id);
      if (job.triggerScript != null) {
        run.triggerFired = null;
        run.triggerStateUpdated = false;
        run.triggerState = job.triggerState ?? null;
      }
      if (!slot) this.db.recordCronRun(run, job.instanceId); // Manual runs and heartbeat do not consume a persisted slot.
      const isolatedKey = job.sessionTarget === "isolated" ? `cron:${job.id}:${run.id}` : undefined;
      let objectivePolicy: ReturnType<CronScheduler["jobPolicy"]>;
      let policyResolved = false;
      try {
        let output = "";
        let turnRunId: string | undefined;
        let commandError: string | undefined;
        let noReply = false;
        const lane = job.payloadKind === "heartbeat" ? "heartbeat" : "cron";
        const policy = this.liveJobPolicy(job, caller);
        objectivePolicy = policy;
        policyResolved = true;
        this.assertTargetScope(job, policy);
        if (policy && job.payloadKind !== "command") {
          this.engine.assertToolPolicyRunner(job.runner ?? undefined, policy.grant, { jobId: job.id });
        }
        const gate = await this.evaluateCronTrigger(job, true, run.id, caller);
        if (gate.hasTrigger) {
          run.triggerFired = gate.error === null ? gate.fire : null;
          run.triggerStateUpdated = gate.stateWritten;
          run.triggerState = gate.stateWritten ? gate.stateAfter : gate.stateBefore;
        }
        if (gate.error !== null) run.error = `Trigger error (${gate.fire ? "fail-open" : "fail-closed"}): ${gate.error}`;
        if (!gate.fire) {
          run.status = gate.error === null ? "skipped" : "error";
          run.summary = gate.error === null ? "Trigger did not fire" : "Trigger failed; payload was not run";
        } else if (job.payloadKind === "command") {
          const timer = deadline(job.timeoutSec ?? 0, "Command cron", this.shutdown.signal);
          try {
            const maxOutputChars = this.cfg.cron.commandMaxOutputChars;
            const { stdout, stderr, output: combined, exitCode, signal } = await this.dispatchProcess(job, run.id, { command: job.payloadText },
              () => runShell(job.payloadText, this.cfg.agent.workspace, timer.signal, { maxOutputChars, killGraceMs: this.cfg.tools.killGraceMs }),
              caller, timer.signal, (current) => { objectivePolicy = current; });
            this.shutdown.signal.throwIfAborted();
            run.command = { stdout, stderr, exitCode, signal };
            output = maxOutputChars ? combined.trimEnd() : [stdout, stderr].filter(Boolean).map((part) => part.trimEnd()).join("\n");
            run.summary = output || null;
            if (timer.timedOut()) commandError = (timer.signal.reason as Error).message;
            else if (exitCode !== 0) {
              commandError = signal ? `Command terminated by ${signal}` : `Command exited with code ${exitCode}`;
            }
          } finally {
            timer.clear();
          }
        } else {
          const payload = job.payloadKind === "heartbeat"
            ? job.payloadText || await this.readHeartbeat() : job.payloadText;
          if (!payload && !gate.hasTrigger) {
            run.status = "skipped";
            run.summary = "No heartbeat instructions";
          } else {
            const note = gate.error !== null ? `[Trigger error — fail-open]\n${gate.error}`
              : gate.message ? `[Trigger wake reason]\n${gate.message}` : "";
            const prompt = [payload, note].filter(Boolean).join("\n\n");
            const source: Principal = job.creatorPrincipal?.principal ?? caller?.principal ?? {
              medium: job.payloadKind === "heartbeat" ? "heartbeat" : "cron",
              userId: job.createdBy ?? undefined, chatType: "internal",
            };
            // A background task announcing to a room must not load private bootstrap files.
            const publicDelivery = job.deliveryMode === "announce" && job.deliveryChannel;
            const current = this.liveJobPolicy(job, caller);
            this.assertTargetScope(job, current);
            if (current) this.engine.assertToolPolicyRunner(job.runner ?? undefined, current.grant, { jobId: job.id });
            const dispatchPolicy = current && { ...current, grant: {
              ...current.grant, allowed: new Set([...current.grant.allowed].filter((name) => !policy || policy.grant.allowed.has(name))),
              guarded: new Set([...current.grant.guarded, ...policy?.grant.guarded ?? []]),
            } };
            objectivePolicy = dispatchPolicy;
            const named = !isScopedCronSession(job.sessionTarget)
              ? this.db.getSessionById(job.sessionTarget) ?? this.db.getSessionByKey(job.sessionTarget) : null;
            const target = named && this.db.getConversation(named.conversationId);
            const grant: EffectiveToolPolicy = dispatchPolicy?.grant ?? this.engine.resolveToolPolicy(source, lane, { jobId: job.id });
            const sessionKey = isolatedKey ?? cronSessionKey(job, [named?.sessionId, this.engine.resolvePrincipalIdentity(source),
              caller?.originPrincipal, dispatchPolicy?.authority, dispatchPolicy?.constraints, grant.isOwner, grant.policyName,
              [...grant.allowed].sort(), [...grant.guarded].sort(), grant.allowUnenforcedRunners, grant.identityFingerprint,
              this.cfg.identities, this.cfg.permissions, this.cfg.objectives.wake]);
            // Keep the named conversation, not its unpartitioned transcript or native runner handle.
            // Bare internal heartbeats execute privately; the announcement is an independent disclosure check.
            const audience = target ? { medium: target.medium, chatType: target.chatType, accountId: target.accountId ?? undefined,
              channelId: target.nativeChannelId ?? undefined, threadId: target.threadId ?? undefined, userId: target.nativePeerId ?? undefined } : source;
            this.db.ensureSession({ sessionKey, lane, principal: audience });
            let unbind: (() => void) | undefined;
            const turn = await this.engine.runTurn({
              onRunStart: runId => { unbind = bindCronWakeClaim(runId, job, sessionKey); },
              sessionKey, prompt, cleanUserText: payload, runner: job.runner ?? undefined, model: job.model ?? undefined,
              provider: job.provider ?? undefined,
              // A job chain (including []) replaces runtime.fallbacks; a job that pins its route never widens to it.
              ...(job.fallbacks !== undefined && { fallbacks: job.fallbacks }),
              ...((job.runner != null || job.model != null || job.provider != null) && { explicitPin: true }),
              thinkingLevel: job.thinking ?? undefined,
              lane, jobId: job.id,
              timeoutSec: job.timeoutSec ?? undefined, signal: this.shutdown.signal,
              principal: publicDelivery ? { ...source, chatType: "channel" } : source, originPrincipal: caller?.originPrincipal ?? source,
              ...(dispatchPolicy && {
                capToolNames: [...dispatchPolicy.grant.allowed], guardToolNames: [...dispatchPolicy.grant.guarded],
                toolAuthority: dispatchPolicy.authority, toolConstraints: dispatchPolicy.constraints,
              }),
            }).finally(() => unbind?.());
            run.sessionId = turn.sessionId;
            turnRunId = turn.runId;
            output = turn.text;
            noReply = turn.noReply ?? false;
            run.summary = output || null;
            if (turn.aborted) throw new Error("Agent turn aborted");
          }
        }
        if (run.status === "running") {
          if (commandError) run.error = [run.error, commandError].filter(Boolean).join("; ");
          if (!noReply && allowsAnnouncement(job, output)) {
            this.shutdown.signal.throwIfAborted();
            this.assertTargetScope(job, this.liveJobPolicy(job, caller));
            await this.deliverToChannel?.(job, run, output, this.shutdown.signal, turnRunId);
          }
          run.status = commandError ? "error" : "ok";
        }
      } catch (err) {
        run.status = "error";
        const message = errorMessage(err);
        run.error = run.error ? `${run.error}; ${message}` : message;
      }
      run.endedAt = Date.now();
      if (isolatedKey) run.sessionId ??= this.db.getSessionByKey(isolatedKey)?.sessionId ?? null;
      const next = slot?.nextRunAt;
      const skip = next != null && next <= run.endedAt
        ? { from: next, to: nextRun({ ...job, nextRunAt: next }, run.endedAt) } : undefined;
      let objective: ReturnType<CronScheduler["objectiveSettlement"]>;
      try { objective = this.objectiveSettlement(job, run, run.endedAt, objectivePolicy, policyResolved); }
      catch (err) {
        if (slot && job.scheduleKind === "at") this.unpaidFailures.set(run.id, { job, run });
        console.error(`[cron objective] ${job.id}:`, errorMessage(err));
      }
      try {
        // One transaction: the terminal run, the job's last_* fields, and its failure/recovery objective.
        const settled = this.db.settleCronRun(run, job, { skip, objective });
        if (settled.closed) this.notifyCronObjectiveClosed(settled.closed.objectiveId, "Cron job recovered");
      } catch (err) {
        if (objective === undefined) throw err;
        // Never lose the terminal run because the objective write failed: settle the run alone, then report.
        console.error(`[cron objective] ${job.id}:`, errorMessage(err));
        if (slot && job.scheduleKind === "at") this.unpaidFailures.set(run.id, { job, run });
        this.db.settleCronRun(run, job, { skip });
      }
      if (isolatedKey && run.sessionId) {
        this.bus?.emit("session.ephemeralEnded", { sessionId: run.sessionId, sessionKey: isolatedKey, lane: "cron" });
      }
      return run;
    } finally {
      this.runningJobs.delete(job.instanceId);
    }
  }

  private async evaluateCronTrigger(job: CronJobInstance, persistState: boolean, runId: string, caller?: ToolCallContext): Promise<GateReceipt> {
    const started = performance.now();
    const stateBefore = job.triggerState ?? null;
    const gate: GateReceipt = { hasTrigger: job.triggerScript != null, fire: true, message: null,
      stateBefore, stateAfter: stateBefore, stateChanged: false, stateWritten: false, error: null, durationMs: 0 };
    const script = job.triggerScript;
    if (script == null) return gate;
    // Eligibility and guard denials never go through the trigger's optional fail-open behavior.
    const outcome = await this.dispatchProcess(job, runId, { triggerScript: script }, () =>
      runTrigger(script, { state: stateBefore ?? {}, jobId: job.id, now: Date.now() },
        this.cfg.agent.workspace, this.cfg.cron.triggerTimeoutSec, this.shutdown.signal, this.cfg.tools.killGraceMs,
        (params, signal, execute) => this.dispatchProcess(job, runId, params, execute, caller, signal))
        .then((result) => ({ result }), (error: unknown) => ({ error })), caller);
    try {
      if ("error" in outcome) throw outcome.error;
      const { result } = outcome;
      this.shutdown.signal.throwIfAborted();
      gate.fire = result.fire;
      gate.message = result.message ?? null;
      if (result.stateJson !== undefined) {
        gate.stateAfter = JSON.parse(result.stateJson) as TriggerState;
        gate.stateChanged = !isDeepStrictEqual(stateBefore, gate.stateAfter);
        if (persistState === true && gate.stateChanged) gate.stateWritten = this.db.updateCronTriggerState(job, result.stateJson);
      }
    } catch (err) {
      if (err instanceof CronAuthorizationError) throw err;
      this.shutdown.signal.throwIfAborted();
      gate.fire = (job.triggerOnError ?? (job.payloadKind === "command" ? "fail_closed" : "fail_open")) === "fail_open";
      gate.error = errorMessage(err);
    }
    gate.durationMs = performance.now() - started;
    return gate;
  }

  private async readHeartbeat(): Promise<string> {
    let text: string;
    try {
      text = await readFile(resolve(this.cfg.agent.workspace, this.cfg.cron.heartbeat.file), "utf8");
    } catch (err) {
      if (err && typeof err === "object" && "code" in err && err.code === "ENOENT") return "";
      throw err;
    }
    return heartbeatInstructions(text);
  }
}
