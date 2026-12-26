import { isOodaRunnerError, isRecord, typedRunnerFailure as failure } from "@unblocklabs/ooda-sdk";
import type { FallbackTarget, RunnerFailureKind, RunnerFailureStage, TypedRunnerFailure } from "@unblocklabs/ooda-sdk";
import type { OodaConfig } from "../types.ts";

/**
 * Route failover primitives (v0.0.22). One durable user turn may run several fenced attempts, one per
 * candidate in `[primary, ...fallbacks]`. These helpers only decide *route eligibility*; whether a turn may
 * be replayed at all (the effect fence) is the engine's call.
 */

/** Transient outage kinds: the same request may succeed later or elsewhere. */
export const transientFailureKinds: ReadonlySet<RunnerFailureKind> = new Set([
  "rate_limit", "overload", "server_error", "network", "timeout", "pool_unavailable",
]);
/** Kinds that only an *independent* credential or runner can route around. */
export const independentRouteFailureKinds: ReadonlySet<RunnerFailureKind> = new Set([
  "auth_invalid", "billing", "candidate_unavailable",
]);

/** Stable identity of a resolved candidate: `(runner, provider, model)`. */
function fallbackTargetKey(target: FallbackTarget): string {
  return JSON.stringify([target.runner, target.runner === "pi" ? target.provider : null, target.model ?? null]);
}

function normalizeTarget(target: FallbackTarget): FallbackTarget {
  if (target.runner === "pi") return { runner: "pi", provider: target.provider.trim(), model: target.model.trim() };
  const model = target.model?.trim();
  // A CLI target without a model keeps it undefined: the CLI plugin applies its own default, never the Pi model.
  return model ? { runner: target.runner, model } : { runner: target.runner };
}

/**
 * Ordered, de-duplicated `[primary, ...fallbacks]`. A profile or job chain (including `[]`) replaces
 * `runtime.fallbacks`; `undefined` inherits it. An explicitly pinned call without its own chain runs only
 * the primary. First occurrence of each `(runner, provider, model)` wins.
 */
export function resolveFallbackChain(cfg: Pick<OodaConfig, "runtime">, opts: {
  primary: FallbackTarget;
  profileFallbacks?: readonly FallbackTarget[];
  jobFallbacks?: readonly FallbackTarget[];
  explicitPin?: boolean;
}): FallbackTarget[] {
  const primary = normalizeTarget(opts.primary);
  const explicit = opts.jobFallbacks ?? opts.profileFallbacks;
  if (explicit === undefined && opts.explicitPin) return [primary];
  const fallbacks = explicit ?? cfg.runtime.fallbacks ?? [];
  const seen = new Set<string>();
  const chain: FallbackTarget[] = [];
  for (const target of [primary, ...fallbacks]) {
    const normalized = normalizeTarget(target);
    const key = fallbackTargetKey(normalized);
    if (seen.has(key)) continue;
    seen.add(key);
    chain.push(normalized);
  }
  return chain;
}

function endpointKey(baseUrl: string): string | undefined {
  try {
    const url = new URL(baseUrl.trim());
    // Origin only: userinfo, path, query, and fragment may carry secrets or are mere aliases of one endpoint.
    const port = url.port || (url.protocol === "https:" ? "443" : url.protocol === "http:" ? "80" : "");
    return `${url.hostname.toLowerCase().replace(/\.$/, "")}${port ? `:${port}` : ""}`;
  } catch {
    return undefined;
  }
}

/**
 * Health scope for a candidate. Pi providers configured with a `baseUrl` share one scope per endpoint origin,
 * so aliases of one proxy (e.g. `codex-lb` and `codex-lb-v1`) trip and recover together. Built-in Pi
 * providers are scoped by provider ID; CLI runners by runner ID (each CLI owns its own login).
 * Never includes API keys, tokens, headers, or URL credentials.
 */
export function routeScopeKey(cfg: Pick<OodaConfig, "runtime">, target: FallbackTarget): string {
  if (target.runner !== "pi") return `runner:${target.runner}`;
  const provider = target.provider.trim();
  const configured = Object.hasOwn(cfg.runtime.providers ?? {}, provider) ? cfg.runtime.providers[provider] : undefined;
  const endpoint = configured?.baseUrl ? endpointKey(configured.baseUrl) : undefined;
  return endpoint ? `endpoint:${endpoint}` : `provider:${provider}`;
}

/** Every `endpoint:*` health scope the config can route to (fallbacks name providers, so their baseUrls cover it). */
export function configuredEndpointScopes(cfg: Pick<OodaConfig, "runtime">): Set<string> {
  const keys = Object.values(cfg.runtime.providers ?? {}).map((provider) => provider?.baseUrl && endpointKey(provider.baseUrl));
  return new Set(keys.filter((key): key is string => Boolean(key)).map((key) => `endpoint:${key}`));
}

/** Human-readable component for health incidents and owner alerts. */
export function routeComponent(target: FallbackTarget): string {
  return target.runner === "pi" ? `pi:${target.provider}` : target.runner;
}

// ---------------------------------------------------------------------------
// Failure classification
// ---------------------------------------------------------------------------

const safeCode = (value: unknown): string | undefined =>
  typeof value === "string" && /^[A-Za-z0-9_.:-]{1,64}$/.test(value) ? value : undefined;

const httpStatus = (value: unknown): number | undefined => {
  const status = typeof value === "string" && /^\d{3}$/.test(value) ? Number(value) : value;
  return typeof status === "number" && Number.isInteger(status) && status >= 100 && status <= 599 ? status : undefined;
};

/** Parses a Retry-After value (delta-seconds or HTTP-date) into milliseconds. */
export function parseRetryAfterMs(value: unknown, now = Date.now()): number | undefined {
  if (typeof value === "number") return Number.isFinite(value) && value >= 0 ? Math.round(value * 1000) : undefined;
  if (typeof value !== "string" || !value.trim()) return undefined;
  const text = value.trim();
  if (/^\d+(?:\.\d+)?$/.test(text)) return Math.round(Number(text) * 1000);
  const at = Date.parse(text);
  return Number.isFinite(at) ? Math.max(0, at - now) : undefined;
}

function header(headers: unknown, name: string): unknown {
  if (!headers) return undefined;
  if (typeof (headers as { get?: unknown }).get === "function") {
    try { return (headers as { get(name: string): unknown }).get(name) ?? undefined; } catch { return undefined; }
  }
  if (!isRecord(headers)) return undefined;
  const key = Object.keys(headers).find((candidate) => candidate.toLowerCase() === name);
  return key === undefined ? undefined : headers[key];
}

type Evidence = {
  status?: number;
  codes: string[];
  retryAfterMs?: number;
  errnoCodes: string[];
  messages: string[];
  aborted: boolean;
};

function parseBody(value: unknown): unknown {
  if (typeof value !== "string") return value;
  const text = value.trim();
  if (!text.startsWith("{")) return undefined;
  try { return JSON.parse(text); } catch { return undefined; }
}

/** Collects structured evidence from an error, its provider envelope, and its nested `cause` chain. */
function collect(err: unknown): Evidence {
  const evidence: Evidence = { codes: [], errnoCodes: [], messages: [], aborted: false };
  const seen = new Set<unknown>();
  const visitEnvelope = (value: unknown, depth: number): void => {
    const body = parseBody(value);
    if (!isRecord(body) || seen.has(body) || depth > 4) return;
    seen.add(body);
    for (const key of ["code", "type", "error_code", "errorCode", "status"]) {
      const code = safeCode(body[key]);
      if (code && !/^\d+$/.test(code)) evidence.codes.push(code);
    }
    evidence.status ??= httpStatus(body.status) ?? httpStatus(body.statusCode);
    if (body.error !== undefined) visitEnvelope(body.error, depth + 1);
    if (body.response !== undefined) visitEnvelope(body.response, depth + 1);
  };
  const visit = (value: unknown, depth: number): void => {
    if (value === null || value === undefined || seen.has(value) || depth > 8) return;
    if (typeof value !== "object") return;
    seen.add(value);
    const error = value as Record<string, unknown>;
    if (value instanceof Error) {
      evidence.messages.push(value.message);
      if (value.name === "AbortError") evidence.aborted = true;
      if (value.name === "TimeoutError") evidence.errnoCodes.push("ETIMEDOUT");
    }
    evidence.status ??= httpStatus(error.status) ?? httpStatus(error.statusCode) ?? httpStatus(error.httpStatus);
    const response = isRecord(error.response) ? error.response : undefined;
    if (response) evidence.status ??= httpStatus(response.status) ?? httpStatus(response.statusCode);
    const code = safeCode(error.code);
    if (code) (/^E[A-Z_]+$|^UND_ERR/.test(code) ? evidence.errnoCodes : evidence.codes).push(code);
    const type = safeCode(error.type);
    if (type && type !== "error") evidence.codes.push(type);
    const retryAfter = error.retryAfterMs ?? error.retry_after_ms;
    evidence.retryAfterMs ??= typeof retryAfter === "number" && retryAfter >= 0 ? retryAfter : undefined;
    evidence.retryAfterMs ??= parseRetryAfterMs(header(error.headers, "retry-after") ?? header(response?.headers, "retry-after")
      ?? error.retryAfter ?? error.retry_after);
    for (const key of ["error", "body", "data", "envelope"]) visitEnvelope(error[key], 0);
    if (response) for (const key of ["data", "body"]) visitEnvelope(response[key], 0);
    visit(error.cause, depth + 1);
    if (Array.isArray(error.errors)) for (const nested of error.errors) visit(nested, depth + 1);
  };
  visit(err, 0);
  return evidence;
}

const POOL_UNAVAILABLE = "preferred_account_unavailable";
const timeoutStatuses = new Set([408, 499, 504, 522, 524]);
const timeoutErrno = new Set(["ETIMEDOUT", "UND_ERR_CONNECT_TIMEOUT", "UND_ERR_HEADERS_TIMEOUT", "UND_ERR_BODY_TIMEOUT", "ESOCKETTIMEDOUT"]);
const networkErrno = new Set(["ECONNREFUSED", "ECONNRESET", "ENOTFOUND", "EAI_AGAIN", "EPIPE", "EHOSTUNREACH", "ENETUNREACH",
  "ECONNABORTED", "UND_ERR_SOCKET", "UND_ERR_CLOSED"]);
const overloadCodes = /^(?:overloaded(?:_error)?|server_is_overloaded|service_unavailable_overloaded)$/i;
const rateLimitCodes = /^(?:rate_limit(?:_exceeded|_error)?|too_many_requests|insufficient_quota_rate)$/i;
const billingCodes = /^(?:insufficient_quota|billing_hard_limit_reached|billing_not_active|payment_required|credit_balance_too_low)$/i;
const authCodes = /^(?:invalid_api_key|authentication_error|permission_error|unauthorized|forbidden|invalid_authentication)$/i;
const contextCodes = /^(?:context_length_exceeded|context_window_exceeded|string_above_max_length|request_too_large)$/i;
const policyCodes = /^(?:content_policy_violation|content_filter|policy_violation|safety)$/i;
const unavailableCodes = /^(?:model_not_found|unsupported_model|unknown_model|invalid_model|model_not_available|unsupported_image|unsupported_frame|unsupported_fork|ENOENT_EXECUTABLE)$/i;
/** Structured provider-side faults: transient whatever HTTP status a proxy (e.g. codex-lb's 403) wraps them in. */
const serverFaultCodes = /^(?:server_error|upstream_error|api_error)$/i;
/** A response stream cut off before completion: a transport break, retryable like a dropped connection. */
const streamIncompleteCodes = /^stream_incomplete$/i;
/** Structured unknown-model codes: the endpoint is healthy whatever HTTP status (400 or 404) carries them. */
const modelUnavailableCodes = /^(?:model_not_found|unsupported_model|unknown_model|invalid_model|model_not_available)$/i;

/**
 * Classifies a runner failure from structured evidence: an `OodaRunnerError` envelope is returned as is;
 * otherwise HTTP status, error `code`/`type`, provider error envelopes, and nested `cause` decide. Free-form
 * message text is consulted only for transport-level signatures (e.g. `fetch failed`), never user content.
 */
export function classifyRunnerFailure(err: unknown, context: { stage?: RunnerFailureStage; runner?: string } = {}): TypedRunnerFailure {
  if (isOodaRunnerError(err)) return err.failure;
  const stage = context.stage ?? "stream";
  const evidence = collect(err);
  const { status, retryAfterMs } = evidence;
  const codes = evidence.codes;
  const code = codes.find((value) => value === POOL_UNAVAILABLE) ?? codes[0] ?? evidence.errnoCodes[0];
  const extra = { httpStatus: status, code, retryAfterMs };
  const has = (pattern: RegExp) => codes.some((value) => pattern.test(value));
  if (evidence.aborted) return failure("aborted", "turn", false, stage, extra);
  // Harness stream watchdogs (Pi stall / degenerate whitespace / runaway output) after their own bounded retries.
  if (codes.includes("STREAM_IDLE_TIMEOUT")) return failure("timeout", "endpoint", true, stage, extra);
  if (codes.includes("STREAM_DEGENERATE_WHITESPACE") || codes.includes("STREAM_RUNAWAY_OUTPUT")) {
    // Sampling degeneracies of this one turn: another route may still answer it, but the endpoint is healthy.
    return failure("server_error", "turn", true, stage, extra);
  }
  if (codes.includes(POOL_UNAVAILABLE)) return failure("pool_unavailable", "endpoint", true, stage, { ...extra, code: POOL_UNAVAILABLE });
  if (has(contextCodes)) return failure("context_overflow", "turn", false, stage, extra);
  if (has(policyCodes)) return failure("policy_denied", "turn", false, stage, extra);
  // A structured provider fault outranks a proxy's 401/403 (or a missing status), never 402/429 or an explicit auth or
  // billing code beside it.
  if (has(serverFaultCodes) && (status === undefined || status === 401 || status === 403) && !has(authCodes) && !has(billingCodes)) return failure("server_error", "endpoint", true, stage, extra);
  if (has(streamIncompleteCodes)) return failure("network", "endpoint", true, stage, extra);
  if (status === 402 || has(billingCodes)) return failure("billing", "credential", false, stage, extra);
  if (status === 401 || status === 403 || has(authCodes)) return failure("auth_invalid", "credential", false, stage, extra);
  if (status === 429 || has(rateLimitCodes)) return failure("rate_limit", "endpoint", true, stage, extra);
  if (status === 529 || has(overloadCodes)) return failure("overload", "endpoint", true, stage, extra);
  if ((status !== undefined && timeoutStatuses.has(status)) || evidence.errnoCodes.some((value) => timeoutErrno.has(value))) {
    return failure("timeout", "endpoint", true, stage, extra);
  }
  if (status !== undefined && status >= 500) return failure("server_error", "endpoint", true, stage, extra);
  if (evidence.errnoCodes.includes("ENOENT") && context.runner && context.runner !== "pi") {
    // Only a pre-submit caller may downgrade a generic ENOENT to "never submitted": an explicit post-submit stage
    // (stream/tool/commit) stands, so an opaque CLI keeps its effect barrier. The adapter that observes a failed
    // spawn asserts preflight itself (a typed OodaRunnerError), never this heuristic.
    const preSubmit = context.stage === undefined || context.stage === "preflight" || context.stage === "connect";
    return failure("candidate_unavailable", "runner", false, preSubmit ? "preflight" : stage, extra);
  }
  if (has(unavailableCodes) || status === 404) {
    return failure("candidate_unavailable", status === 404 || has(modelUnavailableCodes) ? "model" : "runner", false, stage, extra);
  }
  if (evidence.errnoCodes.some((value) => networkErrno.has(value)) ||
    evidence.messages.some((message) => /^(?:fetch failed|Connection error\.?|socket hang up|terminated)$/i.test(message.trim()))) {
    return failure("network", "endpoint", true, stage, extra);
  }
  if (status !== undefined && status >= 400) return failure("bad_request", "turn", false, stage, extra);
  return failure("unknown", "turn", false, stage, extra);
}

/** Whether the same turn may run again later on a retryable outage (never for request-shaped failures). */
export function isRetryableTurnFailure(failure: TypedRunnerFailure): boolean {
  return transientFailureKinds.has(failure.kind);
}

/**
 * Whether a failed attempt may advance to the next candidate. Transient outages may move anywhere (callers
 * prefer independent scopes first); credential/runner failures only to an independent scope; request-shaped
 * failures never (another model would fail, or a user abort must stay an abort). A model-scoped
 * `candidate_unavailable` (404 / unknown model) may also move to a *different model* on the same endpoint scope.
 */
export function canFailoverToNextCandidate(failure: TypedRunnerFailure, currentScope: string, nextScope: string,
  targets: { current?: FallbackTarget; next?: FallbackTarget } = {}): boolean {
  if (transientFailureKinds.has(failure.kind)) return true;
  if (!independentRouteFailureKinds.has(failure.kind)) return false;
  if (nextScope !== currentScope) return true;
  return isModelUnavailable(failure) && targets.current !== undefined && targets.next !== undefined
    && (targets.current.model ?? null) !== (targets.next.model ?? null);
}

/** A model-level `candidate_unavailable` (unknown model / 404): the endpoint itself is healthy. */
export function isModelUnavailable(failure: TypedRunnerFailure): boolean {
  return failure.kind === "candidate_unavailable" && failure.scope === "model";
}

/** Whether this failure should trip the route breaker (provider/endpoint/credential health, not the request). */
export function countsAgainstRouteHealth(failure: TypedRunnerFailure): boolean {
  if (failure.scope === "turn") return false;
  return transientFailureKinds.has(failure.kind) || failure.kind === "auth_invalid" || failure.kind === "billing";
}
