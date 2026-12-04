import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { Cron } from "croner";
import type { OodaEngine } from "../core/engine.ts";
import type { HarnessEventBus } from "../core/events.ts";
import { isSilentSentinel } from "../core/sentinels.ts";
import type { StateDb } from "../store/db.ts";
import { deadline, runShell } from "../tools/shell.ts";
import type { CronJob, CronRunRecord, OodaConfig, Principal } from "../types.ts";
import { runTrigger } from "./trigger.ts";

type Deliver = (job: CronJob, run: CronRunRecord, text: string) => Promise<void>;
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
type RunResult = CronRunRecord & { command?: CommandResult };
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

export class CronScheduler {
  private readonly runningJobs = new Set<string>();
  private readonly operations = new Set<Promise<RunResult>>();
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
  ) {
    this.cfg = cfg;
    this.db = db;
    this.engine = engine;
    this.deliverToChannel = deliverToChannel;
    this.bus = bus;
  }

  private readonly cfg: OodaConfig;
  private readonly db: StateDb;
  private readonly engine: OodaEngine;
  private readonly deliverToChannel?: Deliver;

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
    const now = Date.now();
    const job: CronJob = {
      id, scheduleKind, scheduleExpr, payloadKind,
      name: input.name ?? previous?.name ?? id,
      enabled: input.enabled ?? previous?.enabled ?? true,
      timezone: input.timezone ?? previous?.timezone ?? this.cfg.agent.timezone,
      payloadText: input.payloadText ?? previous?.payloadText ?? "",
      triggerScript: input.triggerScript === undefined ? previous?.triggerScript ?? null : input.triggerScript,
      triggerState: input.triggerState === undefined ? previous?.triggerState ?? null : input.triggerState,
      timeoutSec: input.timeoutSec === undefined ? previous?.timeoutSec ?? null : input.timeoutSec,
      sessionTarget: input.sessionTarget ?? previous?.sessionTarget ?? "isolated",
      deliveryMode: input.deliveryMode ?? previous?.deliveryMode ?? "none",
      deliveryChannel: input.deliveryChannel === undefined ? previous?.deliveryChannel ?? null : input.deliveryChannel,
      deliveryThreadTs: input.deliveryThreadTs === undefined ? previous?.deliveryThreadTs ?? null : input.deliveryThreadTs,
      deliveryMedium: input.deliveryMedium === undefined ? previous?.deliveryMedium ?? null : input.deliveryMedium,
      runner: input.runner === undefined ? previous?.runner ?? null : input.runner,
      ownerPluginId: previous?.ownerPluginId ?? input.ownerPluginId ?? null,
      model: input.model === undefined ? previous?.model ?? null : input.model,
      createdBy: previous ? previous.createdBy : input.createdBy ?? null,
      createdAt: previous?.createdAt ?? now, updatedAt: now, lastRunAt: previous?.lastRunAt ?? null,
      lastStatus: previous?.lastStatus ?? null, lastError: previous?.lastError ?? null, nextRunAt: null,
    };
    if (job.payloadKind !== "heartbeat" && !job.payloadText.trim()) throw new Error("payloadText is required");
    if (job.timeoutSec != null && (!Number.isFinite(job.timeoutSec) || job.timeoutSec < 0 || job.timeoutSec > 2_147_483.647)) {
      throw new Error("Invalid cron timeoutSec");
    }
    const next = nextRun(job, now);
    if (job.enabled) {
      job.nextRunAt = previous?.enabled && sameSchedule(job, previous) ? previous.nextRunAt : next;
    }
    this.db.upsertCronJob(job);
    return job;
  }

  removeJob(id: string): boolean {
    return this.db.deleteCronJob(id);
  }

  async runNow(jobId: string, principal?: Principal): Promise<RunResult> {
    const job = this.getJob(jobId);
    if (!job) throw new Error(`Cron job not found: ${jobId}`);
    return this.track(job, principal);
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
        runner: null, model: null, createdBy: null, ownerPluginId: null, createdAt: now, updatedAt: now,
        lastRunAt: null, nextRunAt: null, lastStatus: null, lastError: null,
      };
      void this.track(job, undefined, file).catch((err: unknown) => console.error("[heartbeat]", err));
    }, Math.min(Math.max(1, due - Date.now()), 2_147_483_647)); // Node timer range
  }

  private track(job: CronJob, principal?: Principal, heartbeatFile?: string, slot?: ClaimedSlot): Promise<RunResult> {
    const promise = this.execute(job, principal, heartbeatFile, slot);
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
        if (job.payloadKind === "command") {
          const timer = deadline(job.timeoutSec ?? 0, "Command cron", this.shutdown.signal);
          try {
            const { stdout, stderr, exitCode, signal } = await runShell(job.payloadText, this.cfg.agent.workspace, timer.signal);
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
          const wake = await this.wakePrompt(job, heartbeatFile);
          if ("skip" in wake) {
            run.status = "skipped";
            run.summary = wake.skip;
          } else {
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
              sessionKey, prompt: wake.prompt, runner: job.runner ?? undefined, model: job.model ?? undefined,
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
        if (run.status !== "skipped") {
          run.error = commandError ?? null;
          if (job.deliveryMode === "announce" && job.deliveryChannel && !noReply && output.trim() && !isSilentSentinel(output, "HEARTBEAT_OK")) {
            await this.deliverToChannel?.(job, run, output);
          }
          run.status = commandError ? "error" : "ok";
        }
      } catch (err) {
        run.status = "error";
        const message = err instanceof Error ? err.message : String(err);
        run.error = run.error ? `${run.error}; delivery failed: ${message}` : message;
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
      this.runningJobs.delete(job.id);
    }
  }

  private async wakePrompt(job: CronJob, heartbeatFile: string): Promise<{ prompt: string } | { skip: string }> {
    let note = "";
    if (job.triggerScript != null) {
      try {
        const result = await runTrigger(job.triggerScript, { state: job.triggerState ?? {}, jobId: job.id, now: Date.now() },
          this.cfg.agent.workspace, this.cfg.cron.triggerTimeoutSec ?? 60, this.shutdown.signal);
        if (result.stateJson !== undefined) this.db.updateCronTriggerState(job, result.stateJson);
        if (!result.fire) return { skip: "Trigger did not fire" };
        if (result.message) note = `[Trigger wake reason]\n${result.message}`;
      } catch (err) {
        this.shutdown.signal.throwIfAborted();
        note = `[Trigger error — fail-open]\n${err instanceof Error ? err.message : String(err)}`;
      }
    }
    const payload = job.payloadKind === "heartbeat"
      ? job.payloadText || await this.readHeartbeat(heartbeatFile)
      : job.payloadText;
    if (!payload && job.triggerScript == null) return { skip: "No heartbeat instructions" };
    return { prompt: [payload, note].filter(Boolean).join("\n\n") };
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
