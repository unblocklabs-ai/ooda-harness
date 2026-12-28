import { resolveFallbackChain, routeScopeKey } from "../core/failover.ts";
import type { CronJob, FallbackTarget, OodaConfig } from "../types.ts";

type JobRouting = Pick<CronJob, "payloadKind" | "runner" | "provider" | "model" | "fallbacks">;

/** A runner/provider/model pin or a job fallback chain: the job's route differs from the runtime default. */
export function hasCronRouteOverride(job: Omit<JobRouting, "payloadKind">): boolean {
  return job.runner != null || job.provider != null || job.model != null || job.fallbacks !== undefined;
}

/**
 * Mirrors the scheduler's dispatch: a pin is the primary route and keeps `runtime.fallbacks` unless the job sets its
 * own chain (`[]` is the strict pin). Configuration only: live runner capability, authorization, health and the
 * effect fence still govern execution.
 */
export function describeCronRouting(cfg: Pick<OodaConfig, "runtime">, job: JobRouting) {
  if (job.payloadKind === "command") return undefined;
  const runner = job.runner ?? cfg.runtime.backend;
  const primary: FallbackTarget = runner === "pi"
    ? { runner, provider: job.provider ?? cfg.runtime.provider, model: job.model ?? cfg.runtime.model }
    : { runner: runner as "claude-cli" | "codex-cli" | "agy-cli", ...(job.model && { model: job.model }) };
  const routes = resolveFallbackChain(cfg, { primary, jobFallbacks: job.fallbacks });
  const fallbackSource = job.fallbacks !== undefined ? "job" : "runtime";
  const primaryScope = routeScopeKey(cfg, routes[0]);
  const hasIndependentFallback = routes.slice(1).some((route) => routeScopeKey(cfg, route) !== primaryScope);
  // `fallbacks: []` is an explicit opt-out; anything else that leaves the primary's scope uncovered is worth a warning.
  const warning = job.fallbacks?.length === 0 || hasIndependentFallback ? undefined
    : fallbackSource === "job"
      ? "This job's fallbacks add no route independent of its primary (same provider or endpoint origin). Add an independent route, or use [] to opt out intentionally."
      : "runtime.fallbacks adds no route independent of this job's primary (same provider or endpoint origin). Set job fallbacks with an independent route, or [] to opt out intentionally.";
  return { routes, fallbackSource, hasIndependentFallback, ...(warning && { warning }) };
}
