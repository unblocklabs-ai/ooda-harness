import type { TypedRunnerFailure } from "@unblocklabs/ooda-sdk";
import type { StateDb } from "../store/db.ts";
import type { OodaConfig } from "../types.ts";
import { classifyRunnerFailure, isRetryableTurnFailure } from "./failover.ts";
import { clampRetryAfterMs, routeCooldownMs } from "../store/resilience.ts";

/**
 * Outage policy for background work a model outage must not consume (Ledger reminders, Steward checks): the work is
 * claimed first and refunded only on a retryable *infra* failure (rate limit, overload, 5xx, network, timeout, pool
 * unavailable) with no effect barrier tripped. Request-shaped failures spend the work as before.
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
// Effect barrier disposition
// ---------------------------------------------------------------------------

const EFFECT_BARRIER = "effectBarrierTripped";

/**
 * Marks a failed turn's error (or an aborted result) as having passed an irreversible effect barrier: a
 * potentially mutating host tool ran, or an opaque CLI received the prompt. Idempotent; a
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
 * (ledger reminders, Steward checks) must then keep the work spent instead of refunding it and launching a fresh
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
