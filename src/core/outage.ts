import type { TypedRunnerFailure } from "@unblocklabs/ooda-sdk";
import type { StateDb } from "../store/db.ts";
import type { OodaConfig } from "../types.ts";
import { classifyRunnerFailure, isRetryableTurnFailure } from "./failover.ts";
import { clampRetryAfterMs, routeCooldownMs } from "../store/resilience.ts";

/**
 * Shared reserve-then-settle outage policy (v0.0.22) for background work that a model outage must not consume:
 * ledger reminders and Steward checks. Only a retryable *infra* failure (rate limit, overload, 5xx, network,
 * timeout, pool unavailable) is an outage; request-shaped failures still spend the work as before.
 */

/** The retryable outage behind a failed turn, or undefined when the failure was not infra-shaped. */
export function retryableOutage(error: unknown): TypedRunnerFailure | undefined {
  const failure = classifyRunnerFailure(error);
  return isRetryableTurnFailure(failure) ? failure : undefined;
}

/**
 * When outage-held work may be retried: no earlier than Retry-After, and no earlier than the first unhealthy
 * route's breaker window. Without either signal it waits one failover cooldown step, else one turn-retry step;
 * with every knob at 0 it is held for no time (the caller's own sweep cadence paces the retry).
 */
export function outageHoldUntil(cfg: Pick<OodaConfig, "runtime">, db: Pick<StateDb, "listRouteHealth">,
  failure: TypedRunnerFailure, now = Date.now()): number {
  const { cooldownBaseSec = 0, cooldownMaxSec = 0 } = cfg.runtime.failover ?? {};
  // A Retry-After hint is clamped like the route breaker's (cooldownMaxSec > 0; 0 = unlimited).
  let until = now + clampRetryAfterMs(failure.retryAfterMs, cooldownMaxSec);
  const cooling = db.listRouteHealth({ unhealthyOnly: true })
    .map(({ notBefore }) => notBefore).filter((notBefore): notBefore is number => notBefore !== null && notBefore > now);
  if (cooling.length) until = Math.max(until, Math.min(...cooling));
  if (until > now) return until;
  const cooldown = routeCooldownMs(1, cooldownBaseSec, cooldownMaxSec);
  if (cooldown > 0) return now + cooldown;
  const retrySec = cfg.runtime.turnRetry?.baseDelaySec ?? 0;
  return now + Math.max(0, retrySec * 1000);
}

// ---------------------------------------------------------------------------
// Effect barrier disposition (v0.0.22)
// ---------------------------------------------------------------------------

const EFFECT_BARRIER = "effectBarrierTripped";

/**
 * Marks a failed turn's error (or an aborted result) as having passed an irreversible effect barrier: a
 * potentially mutating host tool ran or was reserved, or an opaque CLI received the prompt. Idempotent; a
 * non-object value cannot carry the marker.
 */
export function markEffectBarrierTripped<T>(value: T): T {
  if (value && typeof value === "object" && !Reflect.get(value, EFFECT_BARRIER)) {
    try { Object.defineProperty(value, EFFECT_BARRIER, { value: true, configurable: true, enumerable: false }); }
    catch { /* A frozen value cannot carry the marker. */ }
  }
  return value;
}

/**
 * Whether a failed turn may already have mutated something (see markEffectBarrierTripped). Background work
 * (ledger reminders, Steward checks) must then settle the work instead of refunding it and launching a fresh
 * turn: a replay could repeat the mutation, and an opaque CLI's post-submit outcome is unknowable. Checks the
 * value and its `cause` chain.
 */
export function isEffectBarrierTripped(err: unknown): boolean {
  const seen = new Set<unknown>();
  for (let value = err; value && typeof value === "object" && !seen.has(value) && seen.size < 8;
    value = Reflect.get(value, "cause")) {
    seen.add(value);
    if (Reflect.get(value, EFFECT_BARRIER) === true) return true;
  }
  return false;
}

/** The abort reason the engine uses for a daemon drain (shutdown/quiesce), distinct from a user abort. */
export function daemonDrainError(message = "Engine is stopping"): Error {
  return Object.assign(new Error(message), { name: "AbortError", code: "DAEMON_DRAINING" });
}

/** Whether an abort reason / error is our own drain (never a user's cancel). */
export function isDaemonDrain(reason: unknown): boolean {
  return !!reason && typeof reason === "object" && Reflect.get(reason, "code") === "DAEMON_DRAINING";
}

/** Whether a failure is our own shutdown/maintenance drain rather than work that ran. */
export function isDrainOrAbort(error: unknown, signal?: AbortSignal): boolean {
  if (signal?.aborted) return true;
  if (!error || typeof error !== "object") return false;
  return Reflect.get(error, "code") === "DAEMON_DRAINING" || (error instanceof Error && error.name === "AbortError")
    || (error instanceof Error && /^Engine is stopping$/.test(error.message));
}
