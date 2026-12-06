import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import type { MediumDeliveryTarget } from "@unblocklabs/ooda-sdk";
import { Cron } from "croner";
import type { OodaEngine } from "../core/engine.ts";
import { errorMessage } from "../core/errors.ts";
import type { HarnessEventBus } from "../core/events.ts";
import { isSilentReply } from "../core/sentinels.ts";
import { isDuration, startTimer } from "../core/timer.ts";
import type { StateDb } from "../store/db.ts";
import { deadline, runShell } from "../tools/shell.ts";
import { cronDeliveryModes, cronPayloadKinds, cronScheduleKinds, cronTriggerErrorModes,
  type CronJob, type CronRunRecord, type OodaConfig, type Principal } from "../types.ts";
import { HEARTBEAT_CRON_ID, type CronJobInstance, type CronRunScope } from "./read.ts";
import { cronSessionKey, normalizeCronJobPatch, type CronJobPatch, type CronTestOptions } from "./schema.ts";
import { runTrigger, validateTriggerScript } from "./trigger.ts";

type Deliver = (job: CronJob, run: CronRunRecord, text: string, signal: AbortSignal, turnRunId?: string) => Promise<void>;
type PreviewDelivery = (medium: string, target: MediumDeliveryTarget, signal: AbortSignal) => Promise<MediumDeliveryTarget | undefined>;
type JobFields = Omit<CronJob, "createdAt" | "updatedAt" | "lastRunAt" | "nextRunAt" | "lastStatus" | "lastError">;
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

export class DaemonDrainingError extends Error {
  readonly code = "DAEMON_DRAINING";
  readonly retryable = true;

  constructor() { super("Daemon is draining; retry after it resumes"); }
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

function sameSchedule(a: CronJob, b: CronJob): boolean {
  return a.scheduleKind === b.scheduleKind && a.scheduleExpr === b.scheduleExpr && a.timezone === b.timezone;
}

function allowsAnnouncement(job: CronJob, text: string): boolean {
  return job.deliveryMode === "announce" && Boolean(job.deliveryChannel && text.trim()) && !isSilentReply(text, "cron");
}

export class CronScheduler {
  private readonly runningJobs = new Set<string>();
  private readonly operations = new Set<Promise<unknown>>();
  private readonly shutdown = new AbortController();
  private pollTimer?: ReturnType<typeof setInterval>;
  private cancelHeartbeat?: () => void;
  private readonly bus?: HarnessEventBus;
  private readonly isQuiescing: () => boolean;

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
    const heartbeat = this.cfg.cron.heartbeat;
    if (heartbeat.enabled && heartbeat.everySec > 0) this.scheduleHeartbeat(heartbeat.everySec * 1000);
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

  upsertJob(input: JobInput): CronJobInstance {
    const id = input.id ?? randomUUID();
    if (id === HEARTBEAT_CRON_ID) throw new Error("Reserved heartbeat job ID");
    const previous = this.getJob(id);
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
    const now = Date.now();
    const job: CronJob = {
      id, scheduleKind, scheduleExpr, payloadKind,
      name: input.name ?? previous?.name ?? id,
      enabled: input.enabled ?? previous?.enabled ?? true,
      timezone: input.timezone ?? previous?.timezone ?? this.cfg.agent.timezone,
      payloadText: input.payloadText ?? previous?.payloadText ?? "",
      triggerScript: input.triggerScript === undefined ? previous?.triggerScript ?? null : input.triggerScript,
      ...(triggerOnError !== undefined && { triggerOnError }),
      triggerState: input.triggerState === undefined ? previous?.triggerState ?? null : input.triggerState,
      timeoutSec: input.timeoutSec === undefined ? previous?.timeoutSec ?? null : input.timeoutSec,
      sessionTarget: input.sessionTarget ?? previous?.sessionTarget ?? "isolated",
      deliveryMode: input.deliveryMode ?? previous?.deliveryMode ?? "none",
      deliveryChannel, deliveryMedium,
      deliveryThreadTs: input.deliveryThreadTs === undefined ? sameTarget ? previous?.deliveryThreadTs ?? null : null : input.deliveryThreadTs,
      runner: input.runner === undefined ? previous?.runner ?? null : input.runner,
      ownerPluginId: previous?.ownerPluginId ?? input.ownerPluginId ?? null,
      model: input.model === undefined ? previous?.model ?? null : input.model,
      thinking: input.thinking === undefined ? previous?.thinking ?? null : input.thinking,
      createdBy: previous ? previous.createdBy : input.createdBy ?? null,
      createdAt: previous?.createdAt ?? now, updatedAt: now, lastRunAt: previous?.lastRunAt ?? null,
      lastStatus: previous?.lastStatus ?? null, lastError: previous?.lastError ?? null, nextRunAt: null,
    };
    if (!cronDeliveryModes.includes(job.deliveryMode)) throw new Error("Invalid cron deliveryMode");
    if (job.triggerOnError !== undefined && !cronTriggerErrorModes.includes(job.triggerOnError)) {
      throw new Error("Invalid cron triggerOnError");
    }
    if (job.payloadKind !== "heartbeat" && !job.payloadText.trim()) throw new Error("payloadText is required");
    if (job.timeoutSec != null && !isDuration(job.timeoutSec, 1000)) {
      throw new Error("Invalid cron timeoutSec");
    }
    if (input.triggerScript != null) validateTriggerScript(input.triggerScript);
    const next = nextRun(job, now);
    if (job.enabled) {
      job.nextRunAt = previous?.enabled && sameSchedule(job, previous) ? previous.nextRunAt : next;
    }
    return this.db.upsertCronJob(job);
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
    return this.db.deleteCronJob(id);
  }

  async runNow(jobId: string, principal?: Principal, originPrincipal?: Principal): Promise<RunResult> {
    if (this.shutdown.signal.aborted || this.isQuiescing()) throw new DaemonDrainingError();
    const job = this.getJob(jobId);
    if (!job) throw new Error(`Cron job not found: ${jobId}`);
    return this.track(job, principal, undefined, originPrincipal);
  }

  async testJob(jobId: string, { persistState = false, sampleText = "Sample output" }: CronTestOptions = {}) {
    if (this.shutdown.signal.aborted || this.isQuiescing()) throw new DaemonDrainingError();
    const job = this.getJob(jobId);
    if (!job) throw new Error(`Cron job not found: ${jobId}`);
    return this.trackOperation((async () => ({
      jobId,
      gate: await this.evaluateCronTrigger(job, persistState),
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
    for (const job of this.listJobs(false)) {
      if (job.nextRunAt !== null && job.nextRunAt <= now && !this.runningJobs.has(job.instanceId)) {
        try {
          const run = newRun(job.id, now);
          const nextRunAt = job.scheduleKind === "at" ? null : nextRun(job, now);
          if (this.db.claimCronSlot(job, run, nextRunAt)) {
            void this.track(job, undefined, { run, nextRunAt })
              .catch((err: unknown) => console.error(`[cron] ${job.id}:`, err));
          }
        } catch (err) {
          console.error(`[cron] ${job.id}:`, err);
        }
      }
    }
  }

  private scheduleHeartbeat(delayMs: number): void {
    this.cancelHeartbeat = startTimer(delayMs, () => {
      const { enabled, everySec, targetChannel } = this.cfg.cron.heartbeat;
      if (!enabled || everySec <= 0) return;
      this.scheduleHeartbeat(everySec * 1000);
      if (this.isQuiescing() || this.runningJobs.has(HEARTBEAT_CRON_ID)) return;
      const now = Date.now();
      const job: CronJobInstance = {
        id: HEARTBEAT_CRON_ID, instanceId: HEARTBEAT_CRON_ID, name: "Heartbeat", enabled: true, timezone: this.cfg.agent.timezone,
        scheduleKind: "every", scheduleExpr: String(everySec), payloadKind: "heartbeat", payloadText: "",
        sessionTarget: "main", deliveryMode: targetChannel ? "announce" : "none", deliveryChannel: targetChannel,
        deliveryThreadTs: null, deliveryMedium: this.cfg.cron.heartbeat.targetMedium,
        runner: null, model: null, thinking: null, createdBy: null, ownerPluginId: null, createdAt: now, updatedAt: now,
        lastRunAt: null, nextRunAt: null, lastStatus: null, lastError: null,
      };
      void this.track(job).catch((err: unknown) => console.error("[heartbeat]", err));
    });
  }

  private track(job: CronJobInstance, principal?: Principal, slot?: ClaimedSlot, originPrincipal?: Principal): Promise<RunResult> {
    return this.trackOperation(this.execute(job, principal, slot, originPrincipal));
  }

  private trackOperation<T>(promise: Promise<T>): Promise<T> {
    this.operations.add(promise);
    void promise.then(() => this.operations.delete(promise), () => this.operations.delete(promise));
    return promise;
  }

  private async execute(job: CronJobInstance, principal?: Principal, slot?: ClaimedSlot, originPrincipal?: Principal): Promise<RunResult> {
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
      try {
        let output = "";
        let turnRunId: string | undefined;
        let commandError: string | undefined;
        let noReply = false;
        const gate = await this.evaluateCronTrigger(job, true);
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
            const { stdout, stderr, output: combined, exitCode, signal } = await runShell(job.payloadText,
              this.cfg.agent.workspace, timer.signal, { maxOutputChars, killGraceMs: this.cfg.tools.killGraceMs });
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
            const sessionKey = isolatedKey ?? (job.sessionTarget === "main" ? cronSessionKey(job)
              : this.db.getSessionById(job.sessionTarget)?.sessionKey ?? cronSessionKey(job));
            const source: Principal = principal ?? {
              medium: job.payloadKind === "heartbeat" ? "heartbeat" : "cron",
              userId: job.createdBy ?? undefined, chatType: "internal",
            };
            // A background task announcing to a room must not load private bootstrap files.
            const publicDelivery = job.deliveryMode === "announce" && job.deliveryChannel;
            const turn = await this.engine.runTurn({
              sessionKey, prompt, cleanUserText: payload, runner: job.runner ?? undefined, model: job.model ?? undefined,
              thinkingLevel: job.thinking ?? undefined,
              lane: job.payloadKind === "heartbeat" ? "heartbeat" : "cron", jobId: job.id,
              timeoutSec: job.timeoutSec ?? undefined, signal: this.shutdown.signal,
              principal: publicDelivery ? { ...source, chatType: "channel" } : source, originPrincipal: originPrincipal ?? source,
            });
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
      this.db.finishCronRun(run, job, skip);
      if (isolatedKey && run.sessionId) {
        this.bus?.emit("session.ephemeralEnded", { sessionId: run.sessionId, sessionKey: isolatedKey, lane: "cron" });
      }
      return run;
    } finally {
      this.runningJobs.delete(job.instanceId);
    }
  }

  private async evaluateCronTrigger(job: CronJobInstance, persistState: boolean): Promise<GateReceipt> {
    const started = performance.now();
    const stateBefore = job.triggerState ?? null;
    const gate: GateReceipt = { hasTrigger: job.triggerScript != null, fire: true, message: null,
      stateBefore, stateAfter: stateBefore, stateChanged: false, stateWritten: false, error: null, durationMs: 0 };
    if (job.triggerScript == null) return gate;
    try {
      const result = await runTrigger(job.triggerScript, { state: stateBefore ?? {}, jobId: job.id, now: Date.now() },
        this.cfg.agent.workspace, this.cfg.cron.triggerTimeoutSec, this.shutdown.signal, this.cfg.tools.killGraceMs);
      this.shutdown.signal.throwIfAborted();
      gate.fire = result.fire;
      gate.message = result.message ?? null;
      if (result.stateJson !== undefined) {
        gate.stateAfter = JSON.parse(result.stateJson) as TriggerState;
        gate.stateChanged = !isDeepStrictEqual(stateBefore, gate.stateAfter);
        if (persistState === true && gate.stateChanged) gate.stateWritten = this.db.updateCronTriggerState(job, result.stateJson);
      }
    } catch (err) {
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
    const instructions = text.replace(/<!--[\s\S]*?(?:-->|$)/g, "").trim();
    return instructions.split(/\r?\n/).some((line) => {
      const value = line.trim();
      return value && !/^(?:#{1,6}(?:\s+.*)?|[-*+](?:\s+\[[ xX]\])?)$/.test(value);
    }) ? instructions : "";
  }
}
