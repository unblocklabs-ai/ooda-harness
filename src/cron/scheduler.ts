import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import type { MediumDeliveryTarget } from "@unblocklabs/ooda-sdk";
import { Cron } from "croner";
import type { OodaEngine } from "../core/engine.ts";
import type { HarnessEventBus } from "../core/events.ts";
import { isSilentSentinel } from "../core/sentinels.ts";
import { isDuration, MAX_NODE_TIMER_MS } from "../core/timer.ts";
import type { StateDb } from "../store/db.ts";
import { deadline, runShell } from "../tools/shell.ts";
import { cronDeliveryModes, cronPayloadKinds, cronScheduleKinds, cronTriggerErrorModes,
  type CronJob, type CronJobSpec, type CronRunRecord, type OodaConfig, type Principal } from "../types.ts";
import { runTrigger, validateTriggerScript } from "./trigger.ts";

type Deliver = (job: CronJob, run: CronRunRecord, text: string) => Promise<void>;
type PreviewDelivery = (medium: string, target: MediumDeliveryTarget) => Promise<MediumDeliveryTarget | undefined>;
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
export interface CronTestOptions { persistState?: boolean; sampleText?: string }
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

const heartbeatId = "builtin:heartbeat";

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

export function serializeCronJob(job: CronJob) {
  return { ...job, deliveryThreadId: job.deliveryThreadTs };
}

function allowsAnnouncement(job: CronJob, text: string): boolean {
  return job.deliveryMode === "announce" && Boolean(job.deliveryChannel && text.trim()) &&
    !isSilentSentinel(text, "NO_REPLY") && !isSilentSentinel(text, "HEARTBEAT_OK");
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export class CronScheduler {
  private readonly runningJobs = new Set<string>();
  private readonly operations = new Set<Promise<unknown>>();
  private readonly shutdown = new AbortController();
  private pollTimer?: ReturnType<typeof setInterval>;
  private heartbeatTimer?: ReturnType<typeof setTimeout>;
  private readonly bus?: HarnessEventBus;

  constructor(
    cfg: OodaConfig,
    db: StateDb,
    engine: OodaEngine,
    deliverToChannel?: Deliver,
    bus?: HarnessEventBus,
    previewDestination?: PreviewDelivery,
  ) {
    this.cfg = cfg;
    this.db = db;
    this.engine = engine;
    this.deliverToChannel = deliverToChannel;
    this.bus = bus;
    this.previewDestination = previewDestination;
  }

  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly engine: OodaEngine;
  private readonly deliverToChannel?: Deliver;
  private readonly previewDestination?: PreviewDelivery;

  start(): void {
    if (!this.cfg.cron.enabled || this.pollTimer) return;
    this.pollTimer = setInterval(() => this.poll(), this.cfg.cron.pollIntervalMs ?? 5000);
    this.poll();
    const heartbeat = this.cfg.cron.heartbeat;
    if (heartbeat.enabled && Number.isFinite(heartbeat.everySec) && heartbeat.everySec > 0) {
      this.scheduleHeartbeat(Date.now() + heartbeat.everySec * 1000);
    }
  }

  stop(): void {
    clearInterval(this.pollTimer);
    clearTimeout(this.heartbeatTimer);
    this.pollTimer = undefined;
    this.heartbeatTimer = undefined;
  }

  async drain(): Promise<void> {
    this.shutdown.abort();
    await Promise.allSettled(this.operations);
  }

  getJob(id: string): CronJob | null {
    return this.db.getCronJob(id);
  }

  listJobs(includeDisabled = true): CronJob[] {
    return this.db.listCronJobs(includeDisabled);
  }

  listRuns(jobIds?: string | string[], limit?: number): CronRunRecord[] {
    return this.db.listCronRuns(jobIds, limit);
  }

  upsertJob(input: JobInput): CronJob {
    const id = input.id ?? randomUUID();
    if (id === heartbeatId) throw new Error("Reserved heartbeat job ID");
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
    this.db.upsertCronJob(job);
    return job;
  }

  saveCliJob(input: Partial<CronJobSpec>): CronJob {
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

  async runNow(jobId: string, principal?: Principal): Promise<RunResult> {
    const job = this.getJob(jobId);
    if (!job) throw new Error(`Cron job not found: ${jobId}`);
    return this.track(job, principal);
  }

  async testJob(jobId: string, { persistState = false, sampleText = "Sample output" }: CronTestOptions = {}) {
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
      const resolved = await this.previewDestination?.(medium, preview.target);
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
    const now = Date.now();
    for (const job of this.listJobs(false)) {
      if (job.nextRunAt !== null && job.nextRunAt <= now && !this.runningJobs.has(job.id)) {
        try {
          const run = newRun(job.id, now);
          const nextRunAt = job.scheduleKind === "at" ? null : nextRun(job, now);
          if (this.db.claimCronSlot(job, run, nextRunAt)) {
            void this.track(job, undefined, undefined, { run, nextRunAt })
              .catch((err: unknown) => console.error(`[cron] ${job.id}:`, err));
          }
        } catch (err) {
          console.error(`[cron] ${job.id}:`, err);
        }
      }
    }
  }

  private scheduleHeartbeat(due: number): void {
    this.heartbeatTimer = setTimeout(() => {
      if (Date.now() < due) return this.scheduleHeartbeat(due);
      const { file, everySec, targetChannel } = this.cfg.cron.heartbeat;
      this.scheduleHeartbeat(Date.now() + everySec * 1000);
      if (this.runningJobs.has(heartbeatId)) return;
      const now = Date.now();
      const job: CronJob = {
        id: heartbeatId, name: "Heartbeat", enabled: true, timezone: this.cfg.agent.timezone,
        scheduleKind: "every", scheduleExpr: String(everySec), payloadKind: "heartbeat", payloadText: "",
        sessionTarget: "main", deliveryMode: targetChannel ? "announce" : "none", deliveryChannel: targetChannel,
        deliveryThreadTs: null, deliveryMedium: this.cfg.cron.heartbeat.targetMedium,
        runner: null, model: null, thinking: null, createdBy: null, ownerPluginId: null, createdAt: now, updatedAt: now,
        lastRunAt: null, nextRunAt: null, lastStatus: null, lastError: null,
      };
      void this.track(job, undefined, file).catch((err: unknown) => console.error("[heartbeat]", err));
    }, Math.min(Math.max(1, due - Date.now()), MAX_NODE_TIMER_MS));
  }

  private track(job: CronJob, principal?: Principal, heartbeatFile?: string, slot?: ClaimedSlot): Promise<RunResult> {
    return this.trackOperation(this.execute(job, principal, heartbeatFile, slot));
  }

  private trackOperation<T>(promise: Promise<T>): Promise<T> {
    this.operations.add(promise);
    void promise.then(() => this.operations.delete(promise), () => this.operations.delete(promise));
    return promise;
  }

  private async execute(job: CronJob, principal?: Principal, heartbeatFile = "HEARTBEAT.md", slot?: ClaimedSlot): Promise<RunResult> {
    if (this.runningJobs.has(job.id)) throw new Error(`Cron job is already running: ${job.id}`);
    this.runningJobs.add(job.id);
    try {
      const run = slot?.run ?? newRun(job.id);
      if (!slot) this.db.recordCronRun(run); // Manual runs and heartbeat do not consume a persisted slot.
      const isolatedKey = job.sessionTarget === "isolated" ? `cron:${job.id}:${run.id}` : undefined;
      try {
        let output = "";
        let commandError: string | undefined;
        let noReply = false;
        const gate = await this.evaluateCronTrigger(job, true);
        if (gate.hasTrigger) {
          run.triggerFired = gate.error === null ? gate.fire : null;
          run.triggerStateUpdated = gate.stateWritten;
        }
        if (gate.error !== null) run.error = `Trigger error (${gate.fire ? "fail-open" : "fail-closed"}): ${gate.error}`;
        if (!gate.fire) {
          run.status = gate.error === null ? "skipped" : "error";
          run.summary = gate.error === null ? "Trigger did not fire" : "Trigger failed; payload was not run";
        } else if (job.payloadKind === "command") {
          const timer = deadline(job.timeoutSec ?? 0, "Command cron", this.shutdown.signal);
          try {
            const { stdout, stderr, exitCode, signal } = await runShell(job.payloadText, this.cfg.agent.workspace, timer.signal,
              { killGraceMs: this.cfg.tools.killGraceMs });
            this.shutdown.signal.throwIfAborted();
            run.command = { stdout, stderr, exitCode, signal };
            output = [stdout, stderr].filter(Boolean).map((part) => part.trimEnd()).join("\n");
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
            ? job.payloadText || await this.readHeartbeat(heartbeatFile) : job.payloadText;
          if (!payload && !gate.hasTrigger) {
            run.status = "skipped";
            run.summary = "No heartbeat instructions";
          } else {
            const note = gate.error !== null ? `[Trigger error — fail-open]\n${gate.error}`
              : gate.message ? `[Trigger wake reason]\n${gate.message}` : "";
            const prompt = [payload, note].filter(Boolean).join("\n\n");
            const target = job.sessionTarget;
            const sessionKey = isolatedKey ??
              (target === "main" ? `cron:${job.id}:main` : this.db.getSessionById(target)?.sessionKey ?? target);
            const source: Principal = principal ?? {
              medium: job.payloadKind === "heartbeat" ? "heartbeat" : "cron",
              userId: job.createdBy ?? undefined, chatType: "internal",
            };
            // A background task announcing to a room must not load private bootstrap files.
            const publicDelivery = job.deliveryMode === "announce" && job.deliveryChannel;
            const turn = await this.engine.runTurn({
              sessionKey, prompt, runner: job.runner ?? undefined, model: job.model ?? undefined,
              thinkingLevel: job.thinking ?? undefined,
              lane: job.payloadKind === "heartbeat" ? "heartbeat" : "cron", jobId: job.id,
              timeoutSec: job.timeoutSec ?? undefined, signal: this.shutdown.signal,
              principal: publicDelivery ? { ...source, chatType: "channel" } : source,
            });
            run.sessionId = turn.sessionId;
            output = turn.text;
            noReply = turn.noReply ?? false;
            run.summary = output || null;
            if (turn.aborted) throw new Error("Agent turn aborted");
          }
        }
        if (run.status === "running") {
          if (commandError) run.error = [run.error, commandError].filter(Boolean).join("; ");
          if (!noReply && allowsAnnouncement(job, output)) {
            await this.deliverToChannel?.(job, run, output);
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
      if (job.triggerScript != null) {
        run.triggerFired ??= null;
        run.triggerStateUpdated ??= false;
        run.triggerState = this.getJob(job.id)?.triggerState ?? null;
      }
      if (isolatedKey && run.sessionId) {
        this.bus?.emit("session.ephemeralEnded", { sessionId: run.sessionId, sessionKey: isolatedKey, lane: "cron" });
      }
      return run;
    } finally {
      this.runningJobs.delete(job.id);
    }
  }

  private async evaluateCronTrigger(job: CronJob, persistState: boolean): Promise<GateReceipt> {
    const started = performance.now();
    const stateBefore = job.triggerState ?? null;
    const gate: GateReceipt = { hasTrigger: job.triggerScript != null, fire: true, message: null,
      stateBefore, stateAfter: stateBefore, stateChanged: false, stateWritten: false, error: null, durationMs: 0 };
    if (job.triggerScript == null) return gate;
    try {
      const result = await runTrigger(job.triggerScript, { state: stateBefore ?? {}, jobId: job.id, now: Date.now() },
        this.cfg.agent.workspace, this.cfg.cron.triggerTimeoutSec ?? 60, this.shutdown.signal, this.cfg.tools.killGraceMs);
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

  private async readHeartbeat(file: string): Promise<string> {
    let text: string;
    try {
      text = await readFile(resolve(this.cfg.agent.workspace, file), "utf8");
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
