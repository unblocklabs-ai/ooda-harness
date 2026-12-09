import { canonicalJson, isRecord, matchSignal, type SignalMatch, type SignalRecord, type WorldStateRecord } from "@unblocklabs/ooda-sdk";
import { errorMessage } from "../core/errors.ts";
import type { IdentitySnapshot } from "../identities.ts";
import { live, type Live } from "../objectives/access.ts";
import { SignalInputError, type StateDb, type WatchRecord } from "../store/db.ts";
import type { ObjectiveRecord, OodaConfig } from "../types.ts";
import { canAudienceRead, viewerForObjective } from "./access.ts";

// Tier 1: zero-token Typed Watches. Each committed signal is matched (index on kind/key, then the SDK's pure
// matchSignal) against active watches; a match atomically fires the one-shot watch, writes a harness note, makes the
// objective due now, and wakes the Steward. A cross-audience match wakes with a strictly redacted note.

export const WATCH_CONSUMER = "harness:watches";
/** The only text a cross-audience match writes: no payload, text, actor, channel, or key. */
export const REDACTED_WATCH_NOTE = "A watched condition was met.";
/** Signals read per page while draining (a page size, not a cap: every page is drained). */
export const SIGNAL_PAGE = 500;

const MATCH_TEXT_FIELDS = ["kind", "key", "source", "actor", "medium", "channelId", "threadId", "conversationId"] as const;
const MATCH_FIELDS = new Set<string>([...MATCH_TEXT_FIELDS, "keywords", "where", "excludeSelfCaused"]);
const nonEmpty = (value: unknown) => typeof value === "string" && value.trim() !== "";

/** Validate a model- or user-supplied match. A watch must name the signal kind. */
export function validateMatch(raw: unknown): SignalMatch {
  if (!isRecord(raw)) throw new SignalInputError("match must be an object");
  const unknown = Object.keys(raw).filter((name) => !MATCH_FIELDS.has(name));
  if (unknown.length) throw new SignalInputError(`Unknown match field(s): ${unknown.join(", ")}`);
  if (raw.kind === undefined) throw new SignalInputError("match.kind is required");
  for (const field of MATCH_TEXT_FIELDS) {
    const value = raw[field];
    if (value !== undefined && !(nonEmpty(value) || (Array.isArray(value) && value.length && value.every(nonEmpty)))) {
      throw new SignalInputError(`match.${field} must be a non-empty string or array of strings`);
    }
  }
  if (raw.keywords !== undefined && !(Array.isArray(raw.keywords) && raw.keywords.length && raw.keywords.every(nonEmpty))) {
    throw new SignalInputError("match.keywords must be a non-empty array of strings");
  }
  if (raw.where !== undefined && !isRecord(raw.where)) throw new SignalInputError("match.where must map payload paths to values");
  if (raw.excludeSelfCaused !== undefined && typeof raw.excludeSelfCaused !== "boolean") {
    throw new SignalInputError("match.excludeSelfCaused must be a boolean");
  }
  return JSON.parse(canonicalJson(raw)) as SignalMatch;
}

/** World-model predicate: checked at arm time (an already-true condition fires at once) and on each match. */
export interface WhenState {
  key: string;
  status?: WorldStateRecord["status"] | WorldStateRecord["status"][];
  /** Canonical-JSON equality on the value, or on `path` (dot path) within it. */
  equals?: unknown;
  path?: string;
}

export function validateWhenState(raw: unknown): WhenState {
  if (!isRecord(raw) || !nonEmpty(raw.key)) throw new SignalInputError("whenState.key is required");
  const unknown = Object.keys(raw).filter((name) => !["key", "status", "equals", "path"].includes(name));
  if (unknown.length) throw new SignalInputError(`Unknown whenState field(s): ${unknown.join(", ")}`);
  const statuses = raw.status === undefined ? [] : Array.isArray(raw.status) ? raw.status : [raw.status];
  if (statuses.some((status) => !["ok", "degraded", "unknown"].includes(status as string))) {
    throw new SignalInputError("whenState.status must be ok, degraded, or unknown");
  }
  if (raw.path !== undefined && !nonEmpty(raw.path)) throw new SignalInputError("whenState.path must be a non-empty string");
  return JSON.parse(canonicalJson(raw)) as WhenState;
}

export function evaluateWhenState(when: WhenState, state: WorldStateRecord | null): boolean {
  if (!state) return false;
  const statuses = when.status === undefined ? [] : Array.isArray(when.status) ? when.status : [when.status];
  if (statuses.length && !statuses.includes(state.status)) return false;
  if (when.equals === undefined) return true;
  // Reuse the SDK predicate's dot-path / canonical equality over the value.
  return matchSignal({ where: { [when.path ? `v.${when.path}` : "v"]: when.equals } }, { source: "", kind: "", payload: { v: state.value } });
}

const contentPredicates = (spec: SignalMatch) => (spec.keywords?.length ?? 0) > 0 || (isRecord(spec.where) && Object.keys(spec.where).length > 0);

export interface WatchRuntimeOptions {
  db: StateDb;
  cfg: Live<OodaConfig>;
  identities: Live<IdentitySnapshot>;
  /** Steward: these objectives are due now. */
  wakeObjectives: (objectiveIds: string[]) => void;
  /** Attach (or reuse) a demand-driven sensor; returns its id and world-state key. */
  attachSensor?: (raw: unknown, allowCode: boolean) => { sensorId: string; key: string };
  /** Active watches changed: demand-driven sensors re-evaluate. */
  onWatchesChanged?: () => void;
  /** After each drained batch: Tier 2 consumes only what Tier 1 already passed. */
  onDrained?: () => void;
  logger?: Pick<Console, "warn">;
}

export interface ArmWatchInput {
  objective: ObjectiveRecord;
  match?: unknown;
  whenState?: unknown;
  sensor?: unknown;
  ttlSec?: number;
  createdBy: string;
  /** Owner authority: may attach `command` / `script` sensors. */
  allowCodeSensors: boolean;
}

export class WatchRuntime {
  private scheduled = false;
  private running = false;
  private unsubscribe?: () => void;
  private readonly options: WatchRuntimeOptions;
  private readonly subscribe: (listener: () => void) => () => void;

  constructor(options: WatchRuntimeOptions, subscribe: (listener: () => void) => () => void) {
    this.options = options;
    this.subscribe = subscribe;
  }

  private get cfg() { return live(this.options.cfg); }
  private get log() { return this.options.logger ?? console; }

  /** Subscribe to commits and catch up from the durable cursor (signals committed while down). */
  start(): void {
    this.unsubscribe ??= this.subscribe(() => this.pump());
    this.pump();
  }

  stop(): void {
    this.unsubscribe?.();
    this.unsubscribe = undefined;
  }

  /** Coalesced: one drain per microtask, re-run when commits arrive mid-drain. */
  pump(): void {
    if (this.scheduled || !this.unsubscribe) return;
    this.scheduled = true;
    queueMicrotask(() => {
      this.scheduled = false;
      if (this.running || !this.unsubscribe) return;
      this.running = true;
      try { this.drain(); }
      catch (err) { this.log.warn("[watches] drain failed", { error: errorMessage(err) }); }
      finally { this.running = false; }
    });
  }

  /** Drain every signal past the cursor (synchronous; one cursor ack per signal). */
  drain(): void {
    const { db } = this.options;
    if (!this.cfg.signals.enabled) return;
    const now = Date.now();
    const woken = new Set<string>();
    let changed = db.expireWatches(now) > 0;
    for (;;) {
      const page = db.listSignalsSince(db.getSignalCursor(WATCH_CONSUMER), { limit: SIGNAL_PAGE });
      for (const signal of page) {
        if (this.cfg.watches.enabled && this.match(signal, now, woken)) changed = true;
        db.ackSignalCursor(WATCH_CONSUMER, signal.seq);
      }
      if (page.length < SIGNAL_PAGE) break;
    }
    if (woken.size) this.options.wakeObjectives([...woken]);
    if (changed) this.options.onWatchesChanged?.();
    this.options.onDrained?.();
  }

  private match(signal: SignalRecord, now: number, woken: Set<string>): boolean {
    const { db } = this.options;
    if (signal.disposition !== "pending" || (signal.expiresAt !== null && signal.expiresAt <= now)) return false;
    let fired = false;
    for (const watch of db.listActiveWatchesForSignal(signal.kind, signal.key, now)) {
      if (!matchSignal(watch.spec, signal)) continue;
      const objective = db.getObjective(watch.objectiveId);
      if (!objective) continue;
      const viewer = viewerForObjective(this.cfg, live(this.options.identities), objective);
      if (watch.whenState) {
        const ws = watch.whenState as unknown as WhenState;
        const state = db.getWorldState(String(ws.key));
        if (!state || !evaluateWhenState(ws, state)) continue;
        if (ws.equals !== undefined && !canAudienceRead(viewer, state.audience)) continue;
      }
      const same = canAudienceRead(viewer, signal.audience);
      // No keyword/payload oracle over signals the objective's audience cannot read.
      if (!same && contentPredicates(watch.spec)) continue;
      const detail = same ? { watchId: watch.watchId, signalSeq: signal.seq, kind: signal.kind, key: signal.key, source: signal.source }
        : { watchId: watch.watchId, redacted: true };
      const note = same ? `Watch ${watch.watchId} matched ${signal.kind}${signal.key ? ` (${signal.key})` : ""}: ${signal.summary ?? signal.source}`
        : REDACTED_WATCH_NOTE;
      if (this.fire(watch, objective.objectiveId, signal.seq, note, detail, now)) {
        woken.add(objective.objectiveId);
        fired = true;
      }
    }
    return fired;
  }

  private fire(watch: WatchRecord, objectiveId: string, seq: number | null, note: string, noteDetail: Record<string, unknown>, now: number) {
    try { return this.options.db.fireWatch({ watchId: watch.watchId, objectiveId, seq, note, noteDetail, now }); }
    catch (err) {
      this.log.warn("[watches] fire failed", { watchId: watch.watchId, error: errorMessage(err) });
      return false;
    }
  }

  /**
   * Arm a watch (the caller already enforced objective control). A `sensor` without `match`/`whenState` watches its
   * own key until it reports `ok`; a `whenState` without `match` watches `world.changed` on its key.
   */
  arm(input: ArmWatchInput): { watch: WatchRecord; firedImmediately: boolean } {
    const cfg = this.cfg;
    const { db } = this.options;
    if (!cfg.signals.enabled || !cfg.watches.enabled) throw new SignalInputError("Watches are disabled");
    if (input.sensor !== undefined && !this.options.attachSensor) throw new SignalInputError("Sensors are disabled");
    let whenState = input.whenState === undefined ? undefined : validateWhenState(input.whenState);
    const match = input.match === undefined ? undefined : validateMatch(input.match);
    const sensor = input.sensor === undefined ? undefined : this.options.attachSensor!(input.sensor, input.allowCodeSensors);
    if (sensor && !whenState) whenState = { key: sensor.key, status: "ok" };
    if (!match && !whenState) throw new SignalInputError("watch requires match, whenState, or sensor");
    // Drop stale world_state when waking a dormant on_watch sensor so re-arming doesn't false-fire on old state.
    if (whenState) {
      const sensorsForKey = db.listSensors().filter((s) => s.key === whenState.key);
      const hasAlways = sensorsForKey.some((s) => s.demand === "always");
      const hasOnWatch = Boolean(sensor) || sensorsForKey.some((s) => s.demand === "on_watch");
      if (hasOnWatch && !hasAlways) {
        const alreadyWatched = db.listWatches({ status: "active" }).some((w) =>
          (sensor && w.sensorId === sensor.sensorId) || w.spec.key === whenState.key || w.whenState?.key === whenState.key);
        if (!alreadyWatched) db.deleteWorldState(whenState.key);
      }
    }
    const now = Date.now();
    const watch = db.createWatch({
      objectiveId: input.objective.objectiveId, spec: match ?? { kind: "world.changed", key: whenState!.key },
      ...(whenState && { whenState: whenState as WhenState & Record<string, unknown> }), ...(sensor && { sensorId: sensor.sensorId }),
      createdBy: input.createdBy, ...(input.ttlSec !== undefined && { ttlSec: input.ttlSec }),
    }, cfg.watches, now);
    db.touchSensors([match?.key, whenState?.key].filter((key): key is string => typeof key === "string"), [], now);
    let firedImmediately = false;
    const state = whenState ? db.getWorldState(whenState.key) : null;
    // Arm-time check: never miss a condition that already holds (block value-oracle equals across audiences).
    if (whenState && state && evaluateWhenState(whenState, state)) {
      const same = canAudienceRead(viewerForObjective(cfg, live(this.options.identities), input.objective), state.audience);
      if (whenState.equals === undefined || same) {
        firedImmediately = this.fire(watch, input.objective.objectiveId, null,
          same ? `Watch ${watch.watchId} already satisfied when armed: ${state.key} is ${state.status}` : REDACTED_WATCH_NOTE,
          same ? { watchId: watch.watchId, worldStateKey: state.key, status: state.status, armTime: true } : { watchId: watch.watchId, redacted: true },
          now);
        if (firedImmediately) this.options.wakeObjectives([input.objective.objectiveId]);
      }
    }
    this.options.onWatchesChanged?.();
    return { watch: db.getWatch(watch.watchId) ?? watch, firedImmediately };
  }

  /** Cancel one watch of the objective, or all of its active watches. */
  unwatch(objectiveId: string, watchId?: string): WatchRecord[] {
    const cancelled = this.options.db.cancelWatches(objectiveId, watchId);
    if (watchId && !cancelled.length) throw new SignalInputError(`Active watch not found: ${watchId}`);
    if (cancelled.length) this.options.onWatchesChanged?.();
    return cancelled;
  }

  /** Arm the outcome judge's proposed watches: model-derived, so match-only (never code sensors); invalid ones skipped. */
  armProposed(objective: ObjectiveRecord, proposals: unknown): number {
    if (!Array.isArray(proposals)) return 0;
    let armed = 0;
    for (const match of proposals) {
      try {
        this.arm({ objective, match, createdBy: "judge", allowCodeSensors: false });
        armed++;
      } catch (err) {
        this.log.warn("[watches] skipped proposed watch", { objectiveId: objective.objectiveId, error: errorMessage(err) });
      }
    }
    return armed;
  }
}

/** Model/operator view of a watch. */
export function watchView(watch: WatchRecord) {
  const iso = (ms: number | null) => ms === null ? null : new Date(ms).toISOString();
  return {
    watchId: watch.watchId, objectiveId: watch.objectiveId, status: watch.status, match: watch.spec,
    ...(watch.whenState && { whenState: watch.whenState }), ...(watch.sensorId && { sensorId: watch.sensorId }),
    createdAt: iso(watch.createdAt), expiresAt: iso(watch.expiresAt), firedAt: iso(watch.firedAt),
  };
}
