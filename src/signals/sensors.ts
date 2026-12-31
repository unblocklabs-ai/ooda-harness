import { createHash } from "node:crypto";
import { connect } from "node:net";
import { resolve } from "node:path";
import { Type } from "typebox";
import { Check } from "typebox/value";
import {
  canonicalJson, startTimer, withTimeoutSignal,
  type OodaSensor, type OodaSensorProbeResult, type SignalAudience, type WorldStateRecord,
} from "@unblocklabs/ooda-sdk";
import { expandHome, sensorSpecFields } from "../config.ts";
import { errorMessage } from "../core/errors.ts";
import { runScriptProbe, validateProbeScript } from "../core/script-probe.ts";
import { live, type Live } from "../objectives/access.ts";
import { SignalInputError, type SensorStateRecord, type StateDb } from "../store/db.ts";
import { runShell } from "../tools/shell.ts";
import type { OodaConfig, SensorSpec } from "../types.ts";

// delta(Env) sensors: built-in http/tcp/command/script probes, plugin sensors, and demand-driven sensors attached to
// watches. The schedule lives in the `sensors` table (it survives restarts): an unchanged probe doubles the delay up to
// `maxBackoffSec` (0 = uncapped), a hash flip snaps back to `intervalSec` and commits a `world.changed` signal.

const specSchema = Type.Object(sensorSpecFields, { additionalProperties: false });
const sha = (text: string) => createHash("sha256").update(text).digest("hex").slice(0, 16);

/** Validate a sensor spec; `command`/`script` sensors run code and need owner authority. */
export function validateSensorSpec(raw: unknown, allowCode: boolean): SensorSpec {
  if (!Check(specSchema, raw)) throw new SignalInputError("Invalid sensor spec");
  const spec = raw as SensorSpec;
  if ((spec.type === "command" || spec.type === "script") && !allowCode) {
    throw new SignalInputError(`${spec.type} sensors run code and require owner authority`);
  }
  const required = { http: ["url"], tcp: ["host", "port"], command: ["command"], script: ["script"] }[spec.type] as (keyof SensorSpec)[];
  if (required.some((field) => spec[field] === undefined)) throw new SignalInputError(`${spec.type} sensor requires ${required.join(" and ")}`);
  if (spec.type === "http" && !/^https?:$/.test(URL.parse(spec.url!)?.protocol ?? "")) throw new SignalInputError("http sensor url must be http(s)");
  if (spec.type === "script") validateProbeScript(spec.script!, "sensor script", "sensor");
  return spec;
}

/** Stable world-state key: explicit `key`, else derived from the probe target (code is hashed, never echoed). */
export function sensorKey(spec: SensorSpec): string {
  if (spec.key) return spec.key;
  if (spec.type === "http") return `http:${spec.url}`;
  if (spec.type === "tcp") return `tcp:${spec.host}:${spec.port}`;
  return `${spec.type}:${sha(spec.command ?? spec.script ?? "")}`;
}

interface ProbeContext { signal: AbortSignal; prev: WorldStateRecord | null; workspace: string; killGraceMs: number; envStrip?: readonly string[] }

/**
 * One built-in probe. Unreachable or timed-out targets are `degraded` values, not errors (the error text never enters
 * the hash); the runner discards a result produced after shutdown.
 */
export async function probeBuiltin(spec: SensorSpec, ctx: ProbeContext): Promise<OodaSensorProbeResult> {
  if (spec.type === "http") {
    try {
      const response = await fetch(spec.url!, { signal: ctx.signal, redirect: "manual" });
      await response.body?.cancel().catch(() => {});
      const ok = spec.okStatus?.length ? spec.okStatus.includes(response.status) : response.status < 400;
      return { value: { reachable: true, status: response.status }, status: ok ? "ok" : "degraded", summary: `HTTP ${response.status}` };
    } catch {
      return { value: { reachable: false }, status: "degraded", summary: "unreachable" };
    }
  }
  if (spec.type === "tcp") {
    const reachable = await new Promise<boolean>((done) => {
      const socket = connect({ host: spec.host!, port: spec.port!, signal: ctx.signal });
      socket.once("connect", () => { socket.destroy(); done(true); });
      socket.once("error", () => done(false));
    });
    return { value: { reachable }, status: reachable ? "ok" : "degraded", summary: reachable ? "reachable" : "unreachable" };
  }
  const cwd = resolve(ctx.workspace, expandHome(spec.cwd ?? "."));
  if (spec.type === "command") {
    const { stdout, exitCode } = await runShell(spec.command!, cwd, ctx.signal, { maxOutputChars: 0, killGraceMs: ctx.killGraceMs, envStrip: ctx.envStrip });
    return { value: { exitCode, stdout: stdout.trim() }, status: exitCode === 0 ? "ok" : "degraded", summary: `exit ${exitCode}` };
  }
  const result = await runScriptProbe({ script: spec.script!, inputName: "sensor", input: { prev: ctx.prev?.value ?? null },
    label: "Sensor script", workspace: cwd, timeoutSec: 0, shutdown: ctx.signal, killGraceMs: ctx.killGraceMs, envStrip: ctx.envStrip });
  const shaped = result !== null && typeof result === "object" && "value" in result ? result as OodaSensorProbeResult : { value: result };
  if (shaped.status !== undefined && !["ok", "degraded", "unknown"].includes(shaped.status)) throw new Error("Invalid sensor status");
  return shaped;
}

export interface SensorRunnerOptions {
  db: StateDb;
  cfg: Live<OodaConfig>;
  logger?: Pick<Console, "warn">;
}

export class SensorRunner {
  private readonly options: SensorRunnerOptions;
  private readonly plugins = new Map<string, OodaSensor>();
  private readonly inflight = new Map<string, Promise<void>>();
  private readonly abort = new AbortController();
  private cancelTimer?: () => void;
  private nextWakeAt?: number;
  private started = false;
  /** The `sensors` config (replaced on hot reload) and plugin count the persisted definitions reflect. */
  private reconciled?: { config: OodaConfig["sensors"]; plugins: number; ids: string[] };

  constructor(options: SensorRunnerOptions) { this.options = options; }

  private get cfg() { return live(this.options.cfg); }
  get registeredCount() { return this.plugins.size; }

  /** `api.registerSensor`: plugin sensors are registered before start. */
  register(sensor: OodaSensor): void {
    if (!sensor?.id?.trim() || !sensor.key?.trim() || typeof sensor.probe !== "function") throw new Error("Sensor requires id, key, and probe");
    if (sensor.demand !== "always" && sensor.demand !== "on_watch") throw new Error("Sensor demand must be always or on_watch");
    if (this.plugins.has(sensor.id)) throw new Error(`Sensor already registered: ${sensor.id}`);
    this.plugins.set(sensor.id, sensor);
    if (this.started) this.wake();
  }

  /** A watch's demand-driven sensor: one physical id/key per (spec, audience), alive only while an active watch references it. */
  attach(raw: unknown, allowCode: boolean, audience: SignalAudience = { scope: "owner" }): { sensorId: string; key: string; displayKey: string } {
    if (!this.cfg.sensors.enabled) throw new SignalInputError("Sensors are disabled");
    const spec = validateSensorSpec(raw, allowCode);
    const displayKey = sensorKey(spec);
    const id = `watch:${sha(canonicalJson({ spec, audience }))}`;
    this.options.db.upsertSensorState({ ...this.definition(spec), sensorId: id, key: id, origin: "watch", demand: "on_watch", spec: { ...spec },
      audience });
    this.options.db.touchSensors([], [id]);
    return { sensorId: id, key: id, displayKey };
  }

  private definition(spec: { intervalSec?: number; maxBackoffSec?: number; timeoutMs?: number }) {
    const { defaultIntervalSec, defaultMaxBackoffSec, defaultTimeoutMs } = this.cfg.sensors;
    return { intervalSec: spec.intervalSec ?? defaultIntervalSec, maxBackoffSec: spec.maxBackoffSec ?? defaultMaxBackoffSec,
      timeoutMs: spec.timeoutMs ?? defaultTimeoutMs };
  }

  /** Persist builtin + plugin definitions (keeping their schedules) and drop sensors no longer defined or demanded. */
  private reconcile(): void {
    const { db } = this.options;
    const config = this.cfg.sensors;
    if (this.reconciled?.config === config && this.reconciled.plugins === this.plugins.size) {
      db.deleteStaleSensors(this.reconciled.ids);
      return;
    }
    const ids: string[] = [];
    for (const sensor of this.cfg.sensors.builtin) {
      const { id, demand = "always", audience, ...spec } = sensor;
      try { validateSensorSpec(spec, true); }
      catch (err) { this.options.logger?.warn("[sensors] skipped invalid builtin sensor", { id, error: errorMessage(err) }); continue; }
      ids.push(id);
      db.upsertSensorState({ ...this.definition(spec), sensorId: id, key: sensorKey(spec), origin: "builtin", demand, spec: { ...spec },
        audience: audience ?? { scope: "owner" } });
    }
    for (const sensor of this.plugins.values()) {
      ids.push(sensor.id);
      db.upsertSensorState({ ...this.definition(sensor), sensorId: sensor.id, key: sensor.key, origin: "plugin", demand: sensor.demand,
        spec: null, audience: sensor.audience ?? { scope: "owner" } });
    }
    db.deleteStaleSensors(ids);
    this.reconciled = { config, plugins: this.plugins.size, ids };
  }

  start(): void {
    if (this.started || this.abort.signal.aborted) return;
    this.started = true;
    this.wake();
  }

  async stop(): Promise<void> {
    this.started = false;
    this.abort.abort(new Error("Sensors stopped"));
    this.cancelTimer?.();
    this.nextWakeAt = undefined;
    await Promise.allSettled(this.inflight.values());
  }

  /** Re-read definitions and demand, probe what is due, and arm one timer for the next due probe. */
  wake(): void {
    if (!this.started) return;
    this.cancelTimer?.();
    this.cancelTimer = undefined;
    this.nextWakeAt = undefined;
    const { db } = this.options;
    try {
      db.expireWatches(); // an expired watch no longer demands its sensor
      this.reconcile();
      if (!this.cfg.sensors.enabled || !this.cfg.signals.enabled) return;
      const now = Date.now();
      for (const sensor of db.listDueSensors(now)) {
        if (this.inflight.has(sensor.sensorId)) continue;
        // A probe never rejects unhandled (main.ts treats that as fatal); a failed one retries on a timer, not in a hot loop.
        const task = this.probe(sensor).then(() => true, (err) => {
          if (!this.abort.signal.aborted) this.options.logger?.warn("[sensors] probe failed", { sensorId: sensor.sensorId, error: errorMessage(err) });
          return false;
        }).then((ok) => { this.inflight.delete(sensor.sensorId); if (ok) this.wake(); else this.retryLater(); });
        this.inflight.set(sensor.sensorId, task);
      }
      // An in-flight probe re-arms the timer when it settles.
      const next = Math.min(...db.listSensors({ activeOnly: true }).filter(({ sensorId }) => !this.inflight.has(sensorId))
        .map(({ nextProbeAt }) => nextProbeAt));
      if (Number.isFinite(next)) {
        this.nextWakeAt = Math.max(now, next);
        this.cancelTimer = startTimer(this.nextWakeAt - now, () => this.wake());
      }
    } catch (err) {
      if (!this.abort.signal.aborted) this.options.logger?.warn("[sensors] schedule failed", { error: errorMessage(err) });
      this.retryLater();
    }
  }

  /** A transient DB error must not stall polling: ensure a wake within the base interval (1–60 s), keeping any earlier one. */
  private retryLater(): void {
    if (!this.started || this.abort.signal.aborted) return;
    const delayMs = Math.max(1000, Math.min(this.cfg.sensors.defaultIntervalSec * 1000, 60_000));
    const retryAt = Date.now() + delayMs;
    if (this.nextWakeAt !== undefined && this.nextWakeAt <= retryAt) return;
    this.cancelTimer?.();
    this.nextWakeAt = retryAt;
    this.cancelTimer = startTimer(delayMs, () => this.wake());
  }

  private async probe(sensor: SensorStateRecord): Promise<void> {
    const { db } = this.options;
    const plugin = sensor.origin === "plugin" ? this.plugins.get(sensor.sensorId) : undefined;
    let changed: boolean | null = null;
    let error: string | null = null;
    try {
      const prev = db.getWorldState(sensor.key);
      const result = await withTimeoutSignal(sensor.timeoutMs, this.abort.signal, () => new Error(`Sensor ${sensor.sensorId} timed out`),
        (signal) => plugin ? plugin.probe({ signal, prev })
          : probeBuiltin(sensor.spec as unknown as SensorSpec, { signal, prev, workspace: this.cfg.agent.workspace,
            killGraceMs: this.cfg.tools.killGraceMs, envStrip: this.cfg.tools.childEnvStrip }));
      if (this.abort.signal.aborted) return;
      if (result === null) changed = null;
      else changed = this.observe(sensor, result, prev).changed;
    } catch (err) {
      if (this.abort.signal.aborted) return;
      error = errorMessage(err);
    }
    db.recordSensorProbe(sensor.sensorId, { changed, error });
  }

  private observe(sensor: SensorStateRecord, result: OodaSensorProbeResult, prev: WorldStateRecord | null) {
    const audience: SignalAudience = sensor.audience;
    const label = sensor.origin === "watch" && sensor.spec
      ? sensorKey(sensor.spec as unknown as SensorSpec) : sensor.key;
    return this.options.db.recordWorldState({ key: sensor.key, value: result.value, status: result.status ?? "unknown",
      summary: result.summary ?? null, audience }, (record) => ({
      source: `sensor:${sensor.sensorId}`, kind: "world.changed", key: sensor.key, audience,
      // A watch's own sensor serves only that watch: never triaged by the Attention Gate.
      gate: sensor.origin === "watch" ? "skip" : "auto",
      summary: `${label} ${prev ? `${prev.status} -> ` : ""}${record.status}${result.summary ? ` (${result.summary})` : ""}`,
      payload: { ...result.payload, key: sensor.key, ...(label !== sensor.key && { label }), status: record.status, previousStatus: prev?.status ?? null },
    }), this.cfg.signals.maxPayloadBytes);
  }
}
