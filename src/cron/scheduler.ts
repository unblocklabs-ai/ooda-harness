import { createHash, randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import type { MediumDeliveryTarget, RunnerTurnResult, ToolCallContext } from "@unblocklabs/ooda-sdk";
import { Cron } from "croner";
import { canRunCommandCron, normalizePiModelRef, validateFallbackTargets } from "../config.ts";
import type { OodaEngine } from "../core/engine.ts";
import { errorMessage } from "../core/errors.ts";
import type { HarnessEventBus } from "../core/events.ts";
import { isEffectBarrierTripped, outageHoldUntil, retryableOutage } from "../core/outage.ts";
import { trackPending } from "../core/queue.ts";
import { isSilentReply } from "../core/sentinels.ts";
import { isDuration, startTimer } from "../core/timer.ts";
import { internalIdentityMedia, rawPrincipal, verifiedHandle } from "../identities.ts";
import { bindCronWakeClaim } from "../objectives/wake.ts";
import type { StateDb } from "../store/db.ts";
import { rawAuthority, resolveRunCaller, uniqueAuthorities } from "../subagents/tool-authority.ts";
import { intersectSet, requireToolPolicy, type ToolAuthority } from "../tool-policy.ts";
import type { RunToolGrant } from "../tools/registry.ts";
import { deadline, runShell } from "../tools/shell.ts";
import { cronDeliveryModes, cronObjectiveModes, cronPayloadKinds, cronScheduleKinds, cronTriggerErrorModes,
  type CronJob, type CronRunRecord, type OodaConfig, type Principal } from "../types.ts";
import { capCronPolicy, cronPolicyInput, HEARTBEAT_CRON_ID, heartbeatInstructions, type CronJobInstance, type CronRunScope } from "./read.ts";
import { CRON_DELIVERY_SCOPE_DENIED, CRON_SESSION_SCOPE_DENIED, cronDelivery, cronDeliveryTarget, cronSessionKey, isScopedCronSession, keep, matchesCronOrigin, normalizeCronJobPatch, type CronJobPatch, type CronTestOptions } from "./schema.ts";
import { shouldSkipScratch } from "./scratch.ts";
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

function isMissingFile(err: unknown): boolean {
  return !!err && typeof err === "object" && "code" in err && err.code === "ENOENT";
}

/** Resolves after `ms`, or as soon as `signal` aborts. */
function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const done = () => { cancel(); signal.removeEventListener("abort", done); resolve(); };
    const cancel = startTimer(ms, done);
    signal.addEventListener("abort", done, { once: true });
  });
}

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
  const provider = keep(input.provider, previous?.provider ?? null);
  const fallbacks = keep(input.fallbacks, previous?.fallbacks) ?? undefined;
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
  /** Fingerprint and time of the last successful builtin heartbeat (`cron.heartbeat.skipUnchanged`). */
  private lastHeartbeat?: { fingerprint: string; at: number };
  private readonly bus?: HarnessEventBus;
  private readonly isQuiescing: () => boolean;
  /** Notified for each objective closed because its cron job was deleted, disabled, opted out, or recovered. */
  onCronObjectiveClosed?: (objectiveId: string, reason: string) => void;
  /** After a terminal run is durably settled (e.g. the `cron.run` signal). */
  onRunSettled?: (job: CronJobInstance, run: Readonly<CronRunRecord>) => void;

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
    // Cron never applies a persisted child ceiling: only the active run's own authority and constraints.
    const run = resolveRunCaller(this.engine, { ...ctx, principal: rawPrincipal(ctx.principal) });
    const current = run.live;
    // An unscoped (legacy) subagent acts for its attested human origin; an unverified or internal origin never stands in.
    const origin = current === undefined && ctx.principal.medium === "subagent" && ctx.originPrincipal?.senderVerified === true
      && !internalIdentityMedia.has(ctx.originPrincipal.medium) && ctx.originPrincipal.userId === ctx.principal.userId
      ? ctx.originPrincipal : undefined;
    const authority = origin ? { principal: rawPrincipal(origin), lane: ctx.lane } : run.authority;
    const { constraints } = run;
    const legacyCap = current === undefined ? run.legacyCap : undefined;
    const grant = current ?? this.engine.resolveToolAuthority(authority, constraints);
    if (legacyCap) grant.allowed = intersectSet(legacyCap, grant.allowed);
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
  captureAuthority(job: CronJobInstance | null, authority: ToolAuthority, grant: RunToolGrant,
    policyName?: string | null, constraints: ToolAuthority[] = []) {
    // An edit is not an adoption. Leave the cap unset so a later explicit assignment can adopt the job.
    if (job && !job.creatorPrincipal && policyName == null) return;
    const assigned = keep(policyName, job?.policyName) ?? undefined;
    const creator = job?.creatorPrincipal ?? { ...authority, principal: rawPrincipal(authority.principal),
      ...(constraints.length > 0 && { constraints: constraints.map((item) => ({ ...item, principal: rawPrincipal(item.principal) })) }) };
    if (assigned !== undefined) requireToolPolicy(this.cfg, assigned, "cron job");
    const input = cronPolicyInput({ creatorPrincipal: creator, policyName: assigned, payloadKind: job?.payloadKind ?? "agentTurn" });
    const current = this.engine.resolveToolAuthority(input.authority, input.constraints, job?.id);
    const allowed = intersectSet(grant.allowed, current.allowed);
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
      grant.allowed = intersectSet(grant.allowed, caller.grant.allowed);
      grant.guarded = intersectSet([...grant.guarded, ...caller.grant.guarded], grant.allowed);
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
      throw new CronAuthorizationError(CRON_SESSION_SCOPE_DENIED);
    }
    if (job.deliveryMode === "announce" && !matchesCronOrigin(
      creator?.principal, job.deliveryMedium, job.deliveryChannel, job.deliveryThreadTs,
    )) {
      throw new CronAuthorizationError(CRON_DELIVERY_SCOPE_DENIED);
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
    const deliveryChannel = keep(input.deliveryChannel, previous?.deliveryChannel ?? null);
    const deliveryMedium = keep(input.deliveryMedium, previous?.deliveryMedium ?? null);
    const sameTarget = deliveryChannel === previous?.deliveryChannel && deliveryMedium === previous?.deliveryMedium;
    const skipIfScratchEmpty = input.skipIfScratchEmpty ?? previous?.skipIfScratchEmpty;
    if (skipIfScratchEmpty && (payloadKind !== "agentTurn" || scheduleKind === "at")) {
      throw new Error("skipIfScratchEmpty requires a recurring agentTurn");
    }
    const triggerOnError = input.triggerOnError ?? previous?.triggerOnError;
    const objectiveMode = input.objectiveMode ?? previous?.objectiveMode;
    const policyName = keep(input.policyName, previous?.policyName) ?? undefined;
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
      triggerScript: keep(input.triggerScript, previous?.triggerScript ?? null),
      ...(skipIfScratchEmpty !== undefined && { skipIfScratchEmpty }),
      ...(triggerOnError !== undefined && { triggerOnError }),
      ...(objectiveMode !== undefined && { objectiveMode }),
      triggerState: keep(input.triggerState, previous?.triggerState ?? null),
      timeoutSec: keep(input.timeoutSec, previous?.timeoutSec ?? null),
      sessionTarget: input.sessionTarget ?? previous?.sessionTarget ?? "isolated",
      deliveryMode: input.deliveryMode ?? previous?.deliveryMode ?? "none",
      deliveryChannel, deliveryMedium,
      deliveryThreadTs: keep(input.deliveryThreadTs, sameTarget ? previous?.deliveryThreadTs ?? null : null),
      runner: keep(input.runner, previous?.runner ?? null),
      ownerPluginId: previous?.ownerPluginId ?? input.ownerPluginId ?? null,
      model: keep(input.model, previous?.model ?? null),
      ...routing(input, previous),
      thinking: keep(input.thinking, previous?.thinking ?? null),
      createdBy: previous ? previous.createdBy : input.createdBy ?? null,
      ...(policyName !== undefined && { policyName }),
      ...(toolCap !== undefined && { toolCap }),
      ...(guardTools !== undefined && { guardTools }),
      ...(creatorPrincipal !== undefined && { creatorPrincipal }),
      createdAt: previous?.createdAt ?? now, updatedAt: now, lastRunAt: previous?.lastRunAt ?? null,
      lastStatus: previous?.lastStatus ?? null, lastError: previous?.lastError ?? null, nextRunAt: null,
    };
    // Only a supplied route field (including a `null` clear) normalizes a Pi model ref; unrelated patches leave it as stored.
    if (job.model && [input.model, input.provider, input.runner].some((value) => value !== undefined)
      && (job.runner ?? this.cfg.runtime.backend) === "pi") {
      Object.assign(job, normalizePiModelRef(this.cfg, job.provider ?? undefined, job.model));
    }
    if (!cronDeliveryModes.includes(job.deliveryMode)) throw new Error("Invalid cron deliveryMode");
    if (objectiveMode !== undefined && !(cronObjectiveModes as readonly string[]).includes(objectiveMode)) {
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
    if (job.skipIfScratchEmpty && job.triggerScript != null) {
      throw new Error("skipIfScratchEmpty cannot override a triggerScript");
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

  /** An operator-triggered run (run now or test) needs a live scheduler and an existing job. */
  private manualJob(jobId: string): CronJobInstance {
    if (this.shutdown.signal.aborted || this.isQuiescing()) throw new DaemonDrainingError();
    const job = this.getJob(jobId);
    if (!job) throw new Error(`Cron job not found: ${jobId}`);
    return job;
  }

  async runNow(jobId: string, caller?: ToolCallContext): Promise<RunResult> {
    return this.track(this.manualJob(jobId), undefined, caller);
  }

  async testJob(jobId: string, { persistState = false, sampleText = "Sample output" }: CronTestOptions = {}, caller?: ToolCallContext) {
    const job = this.manualJob(jobId);
    return trackPending(this.operations, (async () => ({
      jobId,
      gate: await this.evaluateCronTrigger(job, persistState, randomUUID(), caller),
      ...(job.skipIfScratchEmpty && { wouldSkipForScratch: await shouldSkipScratch(this.cfg.agent.stateDir, job, this.db, this.cfg.cron) }),
      delivery: await this.previewDelivery(job, sampleText),
    }))());
  }

  private async previewDelivery(job: CronJob, sampleText: string): Promise<DeliveryPreview> {
    const { deliveryMode: mode, deliveryMedium: medium, deliveryChannel: channelId, deliveryThreadTs: threadId } = job;
    const preview: DeliveryPreview = { mode, medium, target: channelId ? { channelId, threadId } : null,
      resolved: false, error: null, suppressesNoReply: true, wouldDeliverSample: false };
    if (mode !== "announce") return preview;
    const target = cronDeliveryTarget(job);
    if (!medium || !target) {
      preview.error = "Cron announcement requires a medium and channel";
      return preview;
    }
    preview.target = target;
    try {
      this.shutdown.signal.throwIfAborted();
      const resolved = await this.previewDestination?.(medium, target, this.shutdown.signal);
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
    for (const job of this.listJobs(false)) {
      if (job.nextRunAt !== null && job.nextRunAt <= now && !this.runningJobs.has(job.instanceId)) {
        try {
          const run = newRun(job.id, now);
          const nextRunAt = job.scheduleKind === "at" ? null : nextRun(job, now);
          if (this.db.claimCronSlot(job, run, nextRunAt)) {
            // The claim stamps updated_at; only a later write (an edit) may differ from this snapshot.
            void this.track({ ...job, updatedAt: run.startedAt }, { run, nextRunAt })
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
    const { cron } = this.cfg;
    const { enabled, everySec } = cron.heartbeat;
    const active = cron.enabled && enabled && everySec > 0;
    const path = this.heartbeatPath();
    let reason: HeartbeatStatus["reason"];
    if (active) {
      try { reason = heartbeatInstructions(readFileSync(path, "utf8")) ? undefined : "empty"; }
      catch (err) { reason = isMissingFile(err) ? "missing" : "unreadable"; }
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
      sessionKey: `cron:${job.id}:${job.instanceId}:objective-origin`, principal: route,
      lane: route.medium === "cli" ? "cli" : route.channelId ? "user" : "cron",
    });
    // "ok" with an error is a fail-open trigger error: the payload already delivered, so scope the goal to the trigger.
    const triggerOnly = run.status === "ok";
    return { kind: "failure", defaultMode: config.cron.mode, input: {
      cronJobId: job.id, cronJobInstanceId: job.instanceId, cronRunId: run.id, title: job.name,
      objective: triggerOnly
        ? `Repair the trigger script of cron job ${job.name} (${job.id}). It errored and failed open, so the payload still ran and succeeded (run ${run.id}); do not re-run the payload. Fix only the trigger; the next clean scheduled run closes this objective.`
        : `Restore cron job ${job.name} (${job.id}) and verify a successful run.`,
      failure: triggerOnly ? "trigger" : "payload", error: run.error, now,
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
      /** A one-shot slot paused by shutdown/maintenance mid-hold stays due (its claim cleared `next_run_at`). */
      let rearm: number | undefined;
      let objectivePolicy: ReturnType<CronScheduler["jobPolicy"]>;
      let policyResolved = false;
      try {
        let output = "";
        let turnRunId: string | undefined;
        let commandError: string | undefined;
        let noReply = false;
        let heartbeatSnapshot: string | undefined;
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
        } else if (slot && job.skipIfScratchEmpty && await shouldSkipScratch(this.cfg.agent.stateDir, job, this.db, this.cfg.cron)) {
          run.status = "skipped";
          run.summary = "Explicitly empty scratch; no pending notices";
        } else if (job.payloadKind === "command") {
          const timer = deadline(job.timeoutSec ?? 0, "Command cron", this.shutdown.signal);
          try {
            const maxOutputChars = this.cfg.cron.commandMaxOutputChars;
            const { stdout, stderr, output: combined, exitCode, signal } = await this.dispatchProcess(job, run.id, { command: job.payloadText },
              () => runShell(job.payloadText, this.cfg.agent.workspace, timer.signal, { maxOutputChars, killGraceMs: this.cfg.tools.killGraceMs, envStrip: this.cfg.tools.childEnvStrip }),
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
          // Zero-model skip: same instructions and same open work as the last successful builtin heartbeat. The snapshot is
          // taken before dispatch so work that lands mid-turn still differs on the next tick.
          if (job.id === HEARTBEAT_CRON_ID && !caller && this.cfg.cron.heartbeat.skipUnchanged !== false && payload) {
            heartbeatSnapshot = this.heartbeatFingerprint(payload);
          }
          if (!payload && !gate.hasTrigger) {
            run.status = "skipped";
            run.summary = "No heartbeat instructions";
          } else if (heartbeatSnapshot && this.heartbeatUnchanged(heartbeatSnapshot)) {
            run.status = "skipped";
            run.summary = "Heartbeat instructions and open work unchanged since the last successful heartbeat";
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
            // A scheduler-owned slot (not an operator's run-now) is held through a retryable provider outage.
            const holdable = !caller && (slot !== undefined || job.id === HEARTBEAT_CRON_ID);
            const heldSince = Date.now();
            // A held slot's retry replays its own failed prompt instead of committing another copy into the session.
            const retryHandle = {};
            let turn: RunnerTurnResult | undefined;
            for (let retries = 0; !turn; retries++) {
              const current = this.liveJobPolicy(job, caller);
              this.assertTargetScope(job, current);
              if (current) this.engine.assertToolPolicyRunner(job.runner ?? undefined, current.grant, { jobId: job.id });
              const dispatchPolicy = current && { ...current, grant: {
                ...current.grant, allowed: new Set([...current.grant.allowed].filter((name) => !policy || policy.grant.allowed.has(name))),
                guarded: new Set([...current.grant.guarded, ...policy?.grant.guarded ?? []]),
              } };
              objectivePolicy = dispatchPolicy;
              const sessionKey = isolatedKey ?? (job.sessionTarget === "main" ? cronSessionKey(job)
                : this.db.getSessionById(job.sessionTarget)?.sessionKey ?? cronSessionKey(job));
              let unbind: (() => void) | undefined;
              try {
                turn = await this.engine.runTurn({
                  onRunStart: runId => { unbind = bindCronWakeClaim(runId, job, sessionKey); },
                  sessionKey, prompt, cleanUserText: payload, runner: job.runner ?? undefined, model: job.model ?? undefined,
                  provider: job.provider ?? undefined,
                  // Like a profile, a job's runner/provider/model is its primary route, not a strict pin: absent a job chain
                  // it inherits runtime.fallbacks; a job chain replaces it, and `fallbacks: []` is the strict pin.
                  ...(job.fallbacks !== undefined && { fallbacks: job.fallbacks }),
                  thinkingLevel: job.thinking ?? undefined,
                  lane, jobId: job.id,
                  timeoutSec: job.timeoutSec ?? undefined, signal: this.shutdown.signal, retryHandle,
                  principal: publicDelivery ? { ...source, chatType: "channel" } : source, originPrincipal: caller?.originPrincipal ?? source,
                  ...(dispatchPolicy && {
                    capToolNames: [...dispatchPolicy.grant.allowed], guardToolNames: [...dispatchPolicy.grant.guarded],
                    toolAuthority: dispatchPolicy.authority, toolConstraints: dispatchPolicy.constraints,
                  }),
                }).finally(() => unbind?.());
              } catch (err) {
                const hold = holdable ? await this.holdForOutage(job, err, retries, heldSince) : undefined;
                if (!hold) throw err;
                if (hold !== "retry") {
                  // Shutdown, maintenance or a job change ends the hold like a restart would: interrupted, never a failure objective.
                  run.status = "interrupted";
                  if (hold === "paused" && slot && job.scheduleKind === "at") rearm = job.nextRunAt ?? undefined;
                  run.error = `Held for a provider outage, released by shutdown, maintenance or a job change: ${errorMessage(err)}`;
                  break;
                }
              }
            }
            if (turn) {
              run.sessionId = turn.sessionId;
              turnRunId = turn.runId;
              output = turn.text;
              noReply = turn.noReply ?? false;
              run.summary = output || null;
              if (turn.aborted) throw new Error("Agent turn aborted");
            }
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
          if (heartbeatSnapshot && run.status === "ok") this.lastHeartbeat = { fingerprint: heartbeatSnapshot, at: Date.now() };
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
      catch (err) { console.error(`[cron objective] ${job.id}:`, errorMessage(err)); }
      try {
        // One transaction: the terminal run, the job's last_* fields, and its failure/recovery objective.
        const settled = this.db.settleCronRun(run, job, { skip, objective, rearm });
        if (settled.closed) this.notifyCronObjectiveClosed(settled.closed.objectiveId, "Cron job recovered");
      } catch (err) {
        if (objective === undefined) throw err;
        // Never lose the terminal run because the objective write failed: settle the run alone, then report.
        console.error(`[cron objective] ${job.id}:`, errorMessage(err));
        this.db.settleCronRun(run, job, { skip, rearm });
      }
      this.onRunSettled?.(job, run);
      if (isolatedKey && run.sessionId) {
        this.bus?.emit("session.ephemeralEnded", { sessionId: run.sessionId, sessionKey: isolatedKey, lane: "cron" });
      }
      return run;
    } finally {
      this.runningJobs.delete(job.instanceId);
    }
  }

  /**
   * Holds a scheduled slot through a retryable provider outage that tripped no effect barrier, instead of settling it
   * as an error: waits until routes may recover (`outageHoldUntil`, never faster than the poll cadence), then the
   * caller re-runs the turn in the same slot. Undefined when the failure stands (not an outage, a possible effect, or
   * `cron.outageRetry` exhausted); "paused" when shutdown or maintenance ends the hold; "released" when a job change
   * (edit, disable, removal, a disabled or re-targeted heartbeat) does, so a stale snapshot never re-runs.
   */
  private async holdForOutage(job: CronJobInstance, err: unknown, retries: number, heldSince: number): Promise<"retry" | "paused" | "released" | undefined> {
    const { enabled, maxRetries, maxHoldSec } = this.cfg.cron.outageRetry;
    const outage = enabled && !isEffectBarrierTripped(err) ? retryableOutage(err) : undefined;
    if (!outage || (maxRetries > 0 && retries >= maxRetries)) return undefined;
    const now = Date.now();
    const until = Math.max(outageHoldUntil(this.cfg, this.db, outage, now), now + this.cfg.cron.pollIntervalMs);
    if (maxHoldSec > 0 && until - heldSince > maxHoldSec * 1000) return undefined;
    console.warn(`[cron] ${job.id}: provider outage (${outage.kind}); slot held until ${new Date(until).toISOString()}`);
    const released = () => this.shutdown.signal.aborted || this.isQuiescing();
    while (!released() && Date.now() < until) await sleep(Math.min(until - Date.now(), this.cfg.cron.pollIntervalMs), this.shutdown.signal);
    if (released()) return "paused";
    if (job.id === HEARTBEAT_CRON_ID) {
      const { enabled: on, everySec, policyName, targetChannel, targetMedium } = this.cfg.cron.heartbeat;
      return on && everySec > 0 && policyName === job.policyName && targetChannel === job.deliveryChannel
        && targetMedium === job.deliveryMedium ? "retry" : "released";
    }
    // An edit keeps the instance but moves updatedAt.
    const live = this.getJob(job.id);
    return live?.instanceId === job.instanceId && live.updatedAt === job.updatedAt && live.enabled ? "retry" : "released";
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
        (params, signal, execute) => this.dispatchProcess(job, runId, params, execute, caller, signal), this.cfg.tools.childEnvStrip)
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

  /** Unchanged since the last successful heartbeat, and that run is younger than `skipUnchangedMaxSec` (0 = no max). */
  private heartbeatUnchanged(fingerprint: string): boolean {
    const last = this.lastHeartbeat;
    const maxSec = this.cfg.cron.heartbeat.skipUnchangedMaxSec ?? 0;
    return last !== undefined && last.fingerprint === fingerprint
      && !(maxSec > 0 && Date.now() - last.at >= maxSec * 1000);
  }

  /**
   * Heartbeat instructions, routing, the open work it could act on (active objectives, unresolved orchestrators),
   * and the sensor-observed world state.
   */
  private heartbeatFingerprint(payload: string): string {
    const { targetChannel, targetMedium, policyName } = this.cfg.cron.heartbeat;
    const objectives = this.db.listObjectives({ statuses: ["open", "blocked"] })
      .map(({ objectiveId, status, lastProgressAt, blockerKind, parkedAt }) => [objectiveId, status, lastProgressAt, blockerKind, parkedAt]);
    const ledger = this.db.listOrchestratorLedger({ unresolvedOnly: true, limit: 0 })
      .map(({ runId, status, wakeDelivered }) => [runId, status, wakeDelivered]);
    const world = this.db.listWorldState().map(({ key, stateHash, status }) => [key, stateHash, status]);
    return createHash("sha256")
      .update(JSON.stringify([payload, [targetChannel, targetMedium, policyName ?? null], objectives, ledger, world])).digest("hex");
  }

  private heartbeatPath(): string {
    return resolve(this.cfg.agent.workspace, this.cfg.cron.heartbeat.file);
  }

  private async readHeartbeat(): Promise<string> {
    let text: string;
    try {
      text = await readFile(this.heartbeatPath(), "utf8");
    } catch (err) {
      if (isMissingFile(err)) return "";
      throw err;
    }
    return heartbeatInstructions(text);
  }
}
