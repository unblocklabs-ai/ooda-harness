import { resolveFallbackChain, routeScopeKey } from "../core/failover.ts";
import type { CronJob, FallbackTarget, OodaConfig } from "../types.ts";

type JobRouting = Pick<CronJob, "payloadKind" | "runner" | "provider" | "model" | "fallbacks">;

export function hasCronRoutePin(job: Pick<JobRouting, "runner" | "provider" | "model">): boolean {
  return job.runner != null || job.provider != null || job.model != null;
}

/** Configuration only: live runner capability, authorization, health and the effect fence still govern execution. */
export function describeCronRouting(cfg: Pick<OodaConfig, "runtime">, job: JobRouting) {
  if (job.payloadKind === "command") return undefined;
  const runner = job.runner ?? cfg.runtime.backend;
  const primary: FallbackTarget = runner === "pi"
    ? { runner, provider: job.provider ?? cfg.runtime.provider, model: job.model ?? cfg.runtime.model }
    : { runner: runner as "claude-cli" | "codex-cli", ...(job.model && { model: job.model }) };
  const explicitPin = hasCronRoutePin(job);
  const routes = resolveFallbackChain(cfg, { primary, explicitPin, jobFallbacks: job.fallbacks });
  const fallbackSource = job.fallbacks !== undefined ? "job" : explicitPin ? "pin" : "runtime";
  const primaryScope = routeScopeKey(cfg, primary);
  const hasIndependentFallback = routes.slice(1).some((route) => routeScopeKey(cfg, route) !== primaryScope);
  const warning = fallbackSource === "pin"
    ? "This route pin does not inherit runtime.fallbacks. Configure an explicit independent job fallback, or use [] to opt out intentionally."
    : undefined;
  return { routes, fallbackSource, hasIndependentFallback, ...(warning && { warning }) };
}
