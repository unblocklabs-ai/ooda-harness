import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import type { IncomingHttpHeaders } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { TestContext } from "node:test";
import { SettingsManager } from "@earendil-works/pi-coding-agent";
import { isOodaRunnerError, OodaRunnerError } from "@unblocklabs/ooda-sdk";
import type {
  FallbackTarget, OodaHostContext, OodaPluginApi, OodaRunner, Principal, RunnerRecordedToolCall, RunnerTurnRequest, RunnerTurnResult,
  TurnEvent, TypedRunnerFailure,
} from "@unblocklabs/ooda-sdk";
import claudePlugin from "@unblocklabs/ooda-runner-claude";
import codexPlugin from "@unblocklabs/ooda-runner-codex";
import { defaultConfig } from "../src/config.ts";
import {
  canFailoverToNextCandidate, classifyRunnerFailure, countsAgainstRouteHealth, isRetryableTurnFailure, parseRetryAfterMs, resolveFallbackChain, routeScopeKey,
} from "../src/core/failover.ts";
import {
  FALLBACK_STATUS_TEXT, isEffectBarrierTripped, TURN_COMMIT_FAILED, turnRecoveryFromError, turnRetryDelayMs,
  type RouteHealthEvent, type TurnRecoveryDelivery,
} from "../src/core/engine.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { serializeConfiguredCronJob } from "../src/cron/schema.ts";
import { piProviderFailure } from "../src/runners/pi-runner.ts";
import { TOOL_WHISPERER_WAKE_ID } from "../src/tools/whisperer.ts";
import type { CronRunRecord, OodaConfig } from "../src/types.ts";
import { responsesServer, type ResponsesReply } from "./helpers/responses-server.ts";

const owner = { medium: "api", chatType: "internal", userId: "owner" } satisfies Principal;
const human = { medium: "slack", chatType: "direct", accountId: "T1", userId: "U1" } satisfies Principal;

// ---------------------------------------------------------------------------
// Pure helpers
// ---------------------------------------------------------------------------

test("resolveFallbackChain dedupes, lets [] replace inheritance, honors explicit pins, and keeps CLI models unset", () => {
  const cfg = defaultConfig();
  cfg.runtime.fallbacks = [
    { runner: "pi", provider: "backup", model: "m" },
    { runner: "pi", provider: "primary", model: "m" }, // duplicate of the primary
    { runner: "claude-cli" },
    { runner: "pi", provider: "backup", model: "m" }, // duplicate fallback
  ];
  const primary: FallbackTarget = { runner: "pi", provider: "primary", model: "m" };
  assert.deepEqual(resolveFallbackChain(cfg, { primary }), [primary, { runner: "pi", provider: "backup", model: "m" }, { runner: "claude-cli" }]);
  // A profile or job chain replaces the global chain; [] disables fallback entirely.
  assert.deepEqual(resolveFallbackChain(cfg, { primary, profileFallbacks: [] }), [primary]);
  assert.deepEqual(resolveFallbackChain(cfg, { primary, jobFallbacks: [{ runner: "codex-cli" }] }), [primary, { runner: "codex-cli" }]);
  assert.deepEqual(resolveFallbackChain(cfg, { primary, profileFallbacks: [{ runner: "codex-cli" }], jobFallbacks: [] }), [primary]);
  // An explicitly pinned call never widens to the global chain, but its own chain still applies.
  assert.deepEqual(resolveFallbackChain(cfg, { primary, explicitPin: true }), [primary]);
  assert.deepEqual(resolveFallbackChain(cfg, { primary, explicitPin: true, jobFallbacks: [{ runner: "claude-cli" }] }),
    [primary, { runner: "claude-cli" }]);
  // A CLI target without a model stays without one (the plugin default), never inheriting the Pi model.
  const [cli] = resolveFallbackChain(cfg, { primary: { runner: "claude-cli" }, profileFallbacks: [] });
  assert.deepEqual(cli, { runner: "claude-cli" });
  assert.equal("model" in cli, false);
});

test("routeScopeKey shares one scope per endpoint origin and never includes secrets", () => {
  const cfg = defaultConfig();
  cfg.runtime.providers["codex-lb"] = { baseUrl: "http://192.168.1.27:2455", api: "openai-responses", apiKey: "sk-secret-a", models: [{ id: "m" }] };
  cfg.runtime.providers["codex-lb-v1"] = {
    baseUrl: "http://user:pass@192.168.1.27:2455/v1/?key=sk-secret-b", api: "openai-responses", apiKey: "sk-secret-b", models: [{ id: "m" }],
  };
  const a = routeScopeKey(cfg, { runner: "pi", provider: "codex-lb", model: "m" });
  const b = routeScopeKey(cfg, { runner: "pi", provider: "codex-lb-v1", model: "other" });
  assert.equal(a, b);
  assert.equal(a, "endpoint:192.168.1.27:2455");
  for (const key of [a, b]) assert.doesNotMatch(key, /secret|user|pass|key=/);
  assert.equal(routeScopeKey(cfg, { runner: "pi", provider: "anthropic", model: "x" }), "provider:anthropic");
  assert.equal(routeScopeKey(cfg, { runner: "claude-cli" }), "runner:claude-cli");
  assert.notEqual(routeScopeKey(cfg, { runner: "claude-cli" }), routeScopeKey(cfg, { runner: "codex-cli" }));
});

test("classifyRunnerFailure reads structured status, codes, envelopes, and causes", () => {
  const pool = classifyRunnerFailure(Object.assign(new Error("upstream"), {
    status: 503, error: { error: { code: "preferred_account_unavailable", message: "no account" } },
  }));
  assert.deepEqual([pool.kind, pool.scope, pool.retryable, pool.code], ["pool_unavailable", "endpoint", true, "preferred_account_unavailable"]);

  const limited = classifyRunnerFailure(Object.assign(new Error("slow down"), { status: 429, headers: { "Retry-After": "7" } }));
  assert.deepEqual([limited.kind, limited.retryable, limited.retryAfterMs, limited.httpStatus], ["rate_limit", true, 7000, 429]);
  const dated = parseRetryAfterMs(new Date(Date.now() + 60_000).toUTCString());
  assert.ok(dated !== undefined && dated > 55_000 && dated <= 60_000);

  assert.equal(classifyRunnerFailure(Object.assign(new Error("x"), { status: 503 })).kind, "server_error");
  assert.equal(classifyRunnerFailure(Object.assign(new Error("x"), { status: 529 })).kind, "overload");
  assert.equal(classifyRunnerFailure(Object.assign(new Error("x"), { status: 504 })).kind, "timeout");
  assert.equal(classifyRunnerFailure(new Error("fetch failed", { cause: Object.assign(new Error("refused"), { code: "ECONNREFUSED" }) })).kind,
    "network");
  assert.equal(classifyRunnerFailure(Object.assign(new Error("x"), { code: "UND_ERR_CONNECT_TIMEOUT" })).kind, "timeout");

  const auth = classifyRunnerFailure(Object.assign(new Error("x"), { status: 401 }));
  assert.deepEqual([auth.kind, auth.scope, auth.retryable], ["auth_invalid", "credential", false]);
  const billing = classifyRunnerFailure(Object.assign(new Error("x"), { status: 402 }));
  assert.deepEqual([billing.kind, billing.scope, billing.retryable], ["billing", "credential", false]);

  const overflow = classifyRunnerFailure(Object.assign(new Error("x"), { status: 400, error: { error: { code: "context_length_exceeded" } } }));
  assert.deepEqual([overflow.kind, overflow.scope, overflow.retryable], ["context_overflow", "turn", false]);
  const bad = classifyRunnerFailure(Object.assign(new Error("x"), { status: 400 }));
  assert.deepEqual([bad.kind, bad.scope, bad.retryable], ["bad_request", "turn", false]);
  const aborted = classifyRunnerFailure(Object.assign(new Error("stop"), { name: "AbortError" }));
  assert.deepEqual([aborted.kind, aborted.retryable], ["aborted", false]);
  assert.equal(classifyRunnerFailure(new Error("something odd")).kind, "unknown");
  // User text that merely mentions an outage code is not an envelope.
  assert.equal(classifyRunnerFailure(new Error("please explain preferred_account_unavailable")).kind, "unknown");
  // A typed envelope passes through untouched.
  const typed = new OodaRunnerError({ kind: "candidate_unavailable", stage: "preflight", scope: "runner", retryable: false, message: "x" });
  assert.equal(classifyRunnerFailure(typed), typed.failure);
  // The safe message never echoes provider text.
  assert.doesNotMatch(classifyRunnerFailure(Object.assign(new Error("sk-SECRET"), { status: 500 })).message, /SECRET/);

  // Pi flattens provider errors to strings; the adapter recovers status, code, and Retry-After.
  const piPool = piProviderFailure('codex-lb API error (503): {"error":{"code":"preferred_account_unavailable","message":"busy"}}');
  assert.deepEqual([piPool.kind, piPool.httpStatus], ["pool_unavailable", 503]);
  const piLimited = piProviderFailure("rate limited", { status: 429, headers: { "retry-after": "3" } });
  assert.deepEqual([piLimited.kind, piLimited.retryAfterMs], ["rate_limit", 3000]);
  assert.equal(piProviderFailure("server_is_overloaded: Overloaded").kind, "overload");
  assert.equal(piProviderFailure("Connection error. (cause: connect ECONNREFUSED 127.0.0.1:1)").kind, "network");
  assert.equal(piProviderFailure('OpenAI API error (400): {"error":{"code":"context_length_exceeded"}}').kind, "context_overflow");
});

test("a structured provider fault outranks a proxy's 401/403, while a bare 401/403 stays an auth failure", () => {
  const wrapped = (status: number, body: Record<string, unknown>) => classifyRunnerFailure(Object.assign(new Error("x"), { status, error: body }));
  for (const fault of [{ error: { code: "server_error" } }, { error: { code: "upstream_error" } }, { type: "error", error: { type: "api_error" } }]) {
    const failure = wrapped(403, fault);
    assert.deepEqual([failure.kind, failure.scope, failure.retryable], ["server_error", "endpoint", true], JSON.stringify(fault));
  }
  const cut = wrapped(403, { error: { code: "stream_incomplete" } });
  assert.deepEqual([cut.kind, cut.retryable], ["network", true]);
  // codex-lb's 403-wrapped fault, as Pi flattens it, is a retryable outage the cron and Steward paths can hold.
  assert.equal(piProviderFailure('codex-lb API error (403): {"error":{"code":"server_error","message":"upstream failed"}}').kind, "server_error");
  // Genuine authentication and permission failures keep failing as credential errors.
  for (const status of [401, 403]) assert.equal(wrapped(status, {}).kind, "auth_invalid", String(status));
  assert.equal(wrapped(403, { type: "error", error: { type: "permission_error" } }).kind, "auth_invalid");
  assert.equal(piProviderFailure('codex-lb API error (401): {"error":{"code":"invalid_api_key"}}').kind, "auth_invalid");
  // An explicit auth or billing code beside a structured fault in one envelope stays a credential failure.
  assert.equal(wrapped(403, { type: "error", error: { type: "api_error", code: "invalid_api_key" } }).kind, "auth_invalid");
  assert.equal(wrapped(500, { error: { type: "server_error", code: "insufficient_quota" } }).kind, "billing");
  // 402 and 429 keep their own meaning whatever generic fault code rides along.
  assert.equal(wrapped(402, { type: "error", error: { type: "api_error" } }).kind, "billing");
  assert.equal(wrapped(429, { error: { code: "server_error" } }).kind, "rate_limit");
  assert.equal(piProviderFailure('codex-lb API error (403): {"error":{"type":"api_error","code":"invalid_api_key"}}').kind, "auth_invalid");
});

test("failover eligibility separates transient outages, independent routes, and request-shaped failures", () => {
  const failure = (kind: Parameters<typeof classifyRunnerFailure>[0] extends never ? never : string) =>
    ({ kind, stage: "stream", scope: "endpoint", retryable: false, message: kind }) as never;
  for (const kind of ["rate_limit", "overload", "server_error", "network", "timeout", "pool_unavailable"]) {
    assert.equal(canFailoverToNextCandidate(failure(kind), "a", "a"), true, kind);
    assert.equal(isRetryableTurnFailure(failure(kind)), true, kind);
  }
  // A model-level candidate_unavailable (404 / unknown model) may try a different model on the same endpoint.
  const missingModel = { kind: "candidate_unavailable", stage: "connect", scope: "model", retryable: false, message: "x" } as const;
  const on = (model: string) => ({ runner: "pi", provider: "p", model }) as const;
  assert.equal(canFailoverToNextCandidate(missingModel, "a", "a", { current: on("m"), next: on("m2") }), true);
  assert.equal(canFailoverToNextCandidate(missingModel, "a", "a", { current: on("m"), next: on("m") }), false);
  assert.equal(canFailoverToNextCandidate({ ...missingModel, scope: "runner" }, "a", "a", { current: on("m"), next: on("m2") }), false);
  for (const kind of ["auth_invalid", "billing", "candidate_unavailable"]) {
    assert.equal(canFailoverToNextCandidate(failure(kind), "a", "a"), false, kind);
    assert.equal(canFailoverToNextCandidate(failure(kind), "a", "b"), true, kind);
    assert.equal(isRetryableTurnFailure(failure(kind)), false, kind);
  }
  for (const kind of ["context_overflow", "bad_request", "policy_denied", "aborted", "unknown"]) {
    assert.equal(canFailoverToNextCandidate(failure(kind), "a", "b"), false, kind);
    assert.equal(isRetryableTurnFailure(failure(kind)), false, kind);
  }
  // Exponential durable retry: base → cap, Retry-After floor, 0 = uncapped.
  const retry = { baseDelaySec: 15, maxDelaySec: 300 };
  assert.deepEqual([0, 1, 2, 5].map((round) => turnRetryDelayMs(round, retry)), [15_000, 30_000, 60_000, 300_000]);
  assert.equal(turnRetryDelayMs(0, retry, 90_000), 90_000);
  assert.equal(turnRetryDelayMs(10, { baseDelaySec: 1, maxDelaySec: 0 }), 1_024_000);
});

// ---------------------------------------------------------------------------
// Engine integration
// ---------------------------------------------------------------------------

type ProviderRequest = { input: unknown[]; tools?: unknown[] };
const provider = (t: TestContext, reply: (body: ProviderRequest, headers: IncomingHttpHeaders) => ResponsesReply) =>
  responsesServer<ProviderRequest>(t, reply);

const poolDown = { error: { status: 503, body: { error: { code: "preferred_account_unavailable", message: "No account available" } } } };
const badRequest = { error: { status: 400, body: { error: { code: "invalid_request_error", message: "Malformed" } } } };

function wire(requests: ProviderRequest[], index = -1): string {
  return JSON.stringify(requests.at(index)?.input ?? []);
}

async function fixture(t: TestContext, configure: (cfg: OodaConfig) => void = () => {}) {
  // Pi's own agent-level auto-retry would hide the outage from the engine (and slow the suite).
  const inMemory = SettingsManager.inMemory;
  t.mock.method(SettingsManager, "inMemory", (settings?: Parameters<typeof inMemory>[0]) =>
    inMemory({ ...settings, retry: { enabled: false } } as Parameters<typeof inMemory>[0]));
  const dir = await mkdtemp(join(tmpdir(), "ooda-failover-test-"));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir: dir, skillsDirs: [] });
  Object.assign(cfg.runtime, { backend: "pi", provider: "primary", model: "m", thinkingLevel: "off", timeoutSec: 20 });
  cfg.runtime.codemode.mode = "off";
  cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
  cfg.runtime.turnRetry = { enabled: true, baseDelaySec: 1, maxDelaySec: 4, maxRetries: 3, maxAgeSec: 0 };
  configure(cfg);
  const daemon = new OodaDaemon(cfg, { localOnly: true });
  const { db, engine, tools, transcripts } = daemon;
  t.after(async () => {
    try { await daemon.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
  });
  const executed: string[] = [];
  tools.register({
    name: "lookup", label: "Lookup", description: "Read a value", readOnly: true,
    parameters: { type: "object", properties: { key: { type: "string" } }, required: ["key"] },
    async execute(args) { executed.push(`lookup:${String(args.key)}`); return { content: [{ type: "text", text: `value-${String(args.key)}` }] }; },
  });
  tools.register({
    name: "send_email", label: "Send email", description: "Send an email (mutates the outside world)",
    parameters: { type: "object", properties: { to: { type: "string" } }, required: ["to"] },
    async execute(args) { executed.push(`send_email:${String(args.to)}`); return { content: [{ type: "text", text: "sent" }] }; },
  });
  const healthEvents: RouteHealthEvent[] = [];
  engine.onRouteHealthEvent = (event) => healthEvents.push(event);
  return { cfg, db, engine, transcripts, daemon, executed, healthEvents, start: () => daemon.start() };
}

function usePiProviders(cfg: OodaConfig, primary: string, backup: string) {
  cfg.runtime.providers.primary = { baseUrl: primary, api: "openai-responses", models: [{ id: "m" }] };
  cfg.runtime.providers.backup = { baseUrl: backup, api: "openai-responses", models: [{ id: "m" }] };
}

/** Visible assistant replies on the active branch, in order. */
function replies(transcripts: OodaDaemon["transcripts"], sessionId: string): string[] {
  return (transcripts.readActiveBranch(sessionId, { forContext: true })?.events ?? [])
    .filter((event) => event.kind === "assistant" && typeof event.payload.text === "string" && event.payload.text)
    .map((event) => String(event.payload.text));
}

class MockCli implements OodaRunner {
  readonly id: "claude-cli" | "codex-cli" = "claude-cli";
  /** Tool calls the CLI reports for its next answer (host-verified receipts). */
  nextToolCalls: RunnerRecordedToolCall[] = [];
  /** Optional scripted outcome instead of a plain answer. */
  script?: (req: RunnerTurnRequest) => Promise<RunnerTurnResult> | RunnerTurnResult;
  readonly capabilities = {
    supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: false, enforcesHarnessToolList: false, supportsImages: true,
  };
  readonly requests: RunnerTurnRequest[] = [];
  get defaultModel() { return "cli-default"; }
  async runTurn(req: RunnerTurnRequest): Promise<RunnerTurnResult> {
    this.requests.push(req);
    if (this.script) return this.script(req);
    const toolCalls = this.nextToolCalls;
    this.nextToolCalls = [];
    return { runId: req.runId, sessionId: req.sessionId, runner: this.id, model: req.model ?? "cli-default",
      text: `cli answer ${this.requests.length}`, nativeHandleId: "cli-thread", durationMs: 1, ...(toolCalls.length && { toolCalls }) };
  }
  async steer() { return false; }
  async abort() { return false; }
  async dispose() {}
}

test("Pi fails over to a backup Pi provider and fails back to the recovered primary on the same session", { timeout: 30_000 }, async (t) => {
  let primaryDown = false;
  const primary = await provider(t, () => primaryDown ? poolDown : "from primary");
  const backup = await provider(t, () => "from backup");
  const { engine, db, transcripts, healthEvents, start } = await fixture(t, (cfg) => {
    usePiProviders(cfg, primary.baseUrl, backup.baseUrl);
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
  });
  await start();
  const sessionKey = "failover:pi-backup";
  const first = await engine.runTurn({ sessionKey, principal: owner, prompt: "First question" });
  assert.equal(first.text, "from primary");
  const { sessionId } = first;
  const goodHandle = db.getBackendHandle(sessionId, "pi");
  assert.ok(goodHandle?.nativeHandleId);

  primaryDown = true;
  const second = await engine.runTurn({ sessionKey, principal: owner, prompt: "Second question" });
  assert.equal(second.text, "from backup");
  assert.equal(second.sessionId, sessionId);
  // The backup resumed the last good Pi leaf: it saw the first exchange as native history, and the prompt once.
  const backupWire = wire(backup.requests);
  assert.match(backupWire, /First question/);
  assert.match(backupWire, /from primary/);
  assert.equal(backupWire.split("Second question").length - 1, 1);
  assert.ok(db.getBackendHandle(sessionId, "pi")?.nativeHandleId, "the Pi handle survives the failed attempt");
  // One turn, two attempts, one canonical reply; an answered turn never writes a retry row.
  assert.deepEqual(db.listTurnRecoveries({ sessionId }), []);
  assert.deepEqual(replies(transcripts, sessionId), ["from primary", "from backup"]);
  const primaryScope = `endpoint:${new URL(primary.baseUrl).host}`;
  assert.equal(db.getRouteHealth(primaryScope)?.failureCount, 1);
  assert.ok(healthEvents.some((event) => event.scopeKey === primaryScope && !event.ok));

  // Primary recovers: the next turn goes back to it (failback is just the cooldown passing), with the backup's exchange.
  primaryDown = false;
  const third = await engine.runTurn({ sessionKey, principal: owner, prompt: "Third question" });
  assert.equal(third.text, "from primary");
  assert.match(wire(primary.requests), /Second question/);
  assert.match(wire(primary.requests), /from backup/);
  assert.equal(db.getRouteHealth(primaryScope)?.failureCount, 0);
  assert.ok(healthEvents.some((event) => event.scopeKey === primaryScope && event.ok));
  assert.deepEqual(replies(transcripts, sessionId), ["from primary", "from backup", "from primary"]);
});

test("Pi → claude-cli → Pi preserves the full uncovered history for unrestricted turns", { timeout: 30_000 }, async (t) => {
  let primaryDown = false;
  const primary = await provider(t, () => primaryDown ? poolDown : "pi answer");
  const cli = new MockCli();
  const { engine, db, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "claude-cli" }];
    cfg.runtime.recentEventLimit = 2; // A window far smaller than the gap the CLI leaves behind.
  });
  engine.registerRunner(cli);
  await start();
  const sessionKey = "failover:cli-roundtrip";
  const { sessionId } = await engine.runTurn({ sessionKey, principal: owner, prompt: "Pi opener" });
  for (const n of [1, 2]) await engine.runTurn({ sessionKey, principal: owner, prompt: `Pi follow-up ${n}` });
  const piHandle = db.getBackendHandle(sessionId, "pi");
  assert.ok(piHandle?.nativeHandleId);

  primaryDown = true;
  cli.nextToolCalls = [{ toolCallId: "cli-call-1", toolName: "lookup", args: { key: "cli-key" }, resultText: "cli-receipt-42",
    isError: false, durationMs: 1 }];
  for (const n of [1, 2, 3]) {
    const result = await engine.runTurn({ sessionKey, principal: owner, prompt: `CLI question ${n}` });
    assert.equal(result.runner, "claude-cli");
    assert.equal(result.text, `cli answer ${n}`);
  }
  // The first Pi→CLI handoff (no CLI handle yet) sees the full branch, not the 2-event recent window.
  const handoffText = JSON.stringify(cli.requests[0].recentEvents?.map(({ payload }) => payload.text));
  for (const text of ["Pi opener", "Pi follow-up 1", "Pi follow-up 2"]) assert.match(handoffText, new RegExp(text));
  // A CLI target without a model runs on the CLI's own default, never the Pi model.
  assert.deepEqual(cli.requests.map(({ model }) => model), ["cli-default", "cli-default", "cli-default"]);
  assert.equal(db.getBackendHandle(sessionId, "pi")?.nativeHandleId, piHandle.nativeHandleId, "Pi's good handle is untouched");

  primaryDown = false;
  const back = await engine.runTurn({ sessionKey, principal: owner, prompt: "Back on Pi" });
  assert.equal(back.runner, "pi");
  const resumed = wire(primary.requests);
  for (const n of [1, 2, 3]) {
    assert.match(resumed, new RegExp(`CLI question ${n}`), `uncovered user message ${n}`);
    assert.match(resumed, new RegExp(`cli answer ${n}`), `uncovered CLI reply ${n}`);
  }
  // Host-verified receipts the CLI recorded under `turn:*` keys are projected back into Pi.
  assert.match(resumed, /cli-receipt-42/, "the CLI's tool receipt reaches Pi");
});

test("scheduled route diagnostics mirror dispatch: a pin inherits runtime.fallbacks, [] opts out, aliases are not independent", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, () => ({ error: { status: 403, body: { code: "invalid_request_error", message: "Invalid response status" } } }));
  const backup = await provider(t, () => "isolated backup answer");
  const { cfg, daemon, start } = await fixture(t, (cfg) => {
    usePiProviders(cfg, primary.baseUrl, backup.baseUrl);
    cfg.runtime.providers.alias = { ...cfg.runtime.providers.primary };
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
    cfg.cron.enabled = false;
  });
  await start();
  const cron = daemon.cron;
  const job = cron.upsertJob({ scheduleKind: "cron", scheduleExpr: "0 0 * * *", payloadKind: "agentTurn",
    payloadText: "Reply with the fixture marker", deliveryMode: "none", enabled: false, sessionTarget: "isolated", model: "m" });
  const routes = (config = cfg) => serializeConfiguredCronJob(config, cron.getJob(job.id)!).routeDiagnostics;

  // A model pin keeps runtime.fallbacks, and a pre-effect 403 fails over to it.
  assert.deepEqual(routes()!.routes, [{ runner: "pi", provider: "primary", model: "m" }, { runner: "pi", provider: "backup", model: "m" }]);
  assert.deepEqual([routes()!.fallbackSource, routes()!.hasIndependentFallback, routes()!.warning], ["runtime", true, undefined]);
  const recovered = await cron.runNow(job.id);
  assert.deepEqual([recovered.status, recovered.summary], ["ok", "isolated backup answer"]);
  assert.equal(backup.requests.length, 1);
  const aliasOnly = { ...cfg, runtime: { ...cfg.runtime, fallbacks: [{ runner: "pi" as const, provider: "alias", model: "m" }] } };
  assert.match(routes(aliasOnly)!.warning!, /runtime\.fallbacks adds no route independent/);

  // `[]` is the explicit strict pin: no fallback, no warning.
  cron.upsertJob({ id: job.id, fallbacks: [] });
  assert.deepEqual([routes()!.routes.length, routes()!.fallbackSource, routes()!.hasIndependentFallback, routes()!.warning], [1, "job", false, undefined]);
  const strict = await cron.runNow(job.id);
  assert.equal(strict.status, "error");
  assert.match(strict.error!, /403/);
  assert.equal(backup.requests.length, 1);

  // A job chain of same-origin aliases replaces runtime.fallbacks but adds no independent route.
  cron.upsertJob({ id: job.id, fallbacks: [{ runner: "pi", provider: "alias", model: "m" }] });
  assert.equal(routes()!.routes.length, 2);
  assert.equal(routes()!.hasIndependentFallback, false, "aliases on one origin are not independent");
  assert.match(routes()!.warning!, /job's fallbacks add no route independent/);

  cron.upsertJob({ id: job.id, model: null, fallbacks: null });
  assert.equal(routes(), undefined, "a job without route overrides needs no diagnostics");
});

test("an unpinned scheduled turn does not replay a mutating tool after a provider 403", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, (body) => JSON.stringify(body.input).includes("function_call_output")
    ? { error: { status: 403, body: { message: "Invalid response status" } } }
    : { call: { name: "send_email", args: { to: "fixture@example.invalid" } } });
  const backup = await provider(t, () => "must not reach backup");
  const { daemon, start, executed } = await fixture(t, (cfg) => {
    usePiProviders(cfg, primary.baseUrl, backup.baseUrl);
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
    cfg.cron.enabled = false;
  });
  await start();
  const job = daemon.cron.upsertJob({ scheduleKind: "cron", scheduleExpr: "0 0 * * *", payloadKind: "agentTurn",
    payloadText: "Run the fixture tool", deliveryMode: "none", enabled: false, sessionTarget: "isolated" });
  const run = await daemon.cron.runNow(job.id);
  assert.equal(run.status, "error");
  assert.match(run.error!, /403/);
  assert.deepEqual(executed, ["send_email:fixture@example.invalid"]);
  assert.equal(backup.requests.length, 0, "the inherited route cannot replay a potentially mutating turn");
});

test("a restricted non-owner turn never falls back to an unenforced CLI", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, () => poolDown);
  const cli = new MockCli();
  const { engine, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "claude-cli" }];
    cfg.toolPolicies = { narrow: { allow: ["lookup"] } };
  });
  engine.registerRunner(cli);
  await start();
  const stranger = { medium: "slack", chatType: "channel", accountId: "T1", channelId: "C1", userId: "U-stranger" } satisfies Principal;
  await assert.rejects(engine.runTurn({ sessionKey: "failover:restricted", principal: stranger, prompt: "Hi", policyName: "narrow" }),
    /No account available|preferred_account_unavailable|503/);
  assert.equal(cli.requests.length, 0, "the unenforced CLI never saw the restricted turn");
  // The same outage on an unrestricted owner turn does fall back.
  const owned = await engine.runTurn({ sessionKey: "failover:owner", principal: owner, prompt: "Hi" });
  assert.equal(owned.runner, "claude-cli");
});

test("the effect fence blocks replay after a mutating tool but lets read-only work fail over", { timeout: 30_000 }, async (t) => {
  let script: "mutate" | "read" = "mutate";
  const primary = await provider(t, (body) => {
    const afterTool = JSON.stringify(body.input).includes("function_call_output");
    if (afterTool) return poolDown;
    return script === "mutate" ? { call: { name: "send_email", args: { to: "ceo@example.com" } } } : { call: { name: "lookup", args: { key: "k" } } };
  });
  const backup = await provider(t, () => "backup answer");
  const { engine, db, executed, start } = await fixture(t, (cfg) => {
    usePiProviders(cfg, primary.baseUrl, backup.baseUrl);
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
  });
  await start();

  const mutated = await engine.runTurn({ sessionKey: "fence:mutate", principal: owner, prompt: "Email the CEO" })
    .then(() => undefined, (error: unknown) => error);
  assert.match(String(mutated), /No account available|503/);
  assert.equal(isEffectBarrierTripped(mutated), true, "background work must never refund and relaunch this turn");
  assert.deepEqual(executed, ["send_email:ceo@example.com"], "the mutating tool ran exactly once");
  assert.equal(backup.requests.length, 0, "no fallback attempt replayed the turn");
  assert.deepEqual(db.listTurnRecoveries({ sessionId: db.getSessionByKey("fence:mutate")!.sessionId }), [], "never queued for retry");

  script = "read";
  executed.length = 0;
  const result = await engine.runTurn({ sessionKey: "fence:read", principal: owner, prompt: "Look it up" });
  assert.equal(result.text, "backup answer");
  assert.deepEqual(executed, ["lookup:k"]);
  assert.equal(backup.requests.length, 1);
});

for (const change of ["path", "OpenAI-Project", "OpenAI-Organization", "X-Gateway-Tenant", "same tenant", "model"]) {
  test(`hosted MP4 uploads stay on the admitted route through failover and retry (${change})`, async (t) => {
    const model = "gpt-6.3-astra";
    const snapshot = "gpt-6.3-astra-2026-12-01";
    const headers = { "OpenAI-Project": "project-A", "OpenAI-Organization": "org-A", "X-Gateway-Tenant": "tenant-A" };
    let recovered = false;
    const uploads: string[] = [];
    const endpoint = (name: string) => responsesServer<ProviderRequest & { model: string }>(t, (body) => {
      if (change === "model") return body.model === model
        ? { error: { status: 404, body: { error: { code: "model_not_found", message: "no such model" } } } } : "snapshot answer";
      return name === "backup" && recovered ? "local note only" : poolDown;
    }, {
      async handleRequest(req, res) {
        if (!req.url?.includes("/files")) return false;
        req.resume();
        if (req.method === "POST") uploads.push(name);
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ id: "file-test" }));
        return true;
      },
    });
    const primary = await endpoint("primary");
    const backup = await endpoint("backup");
    const { cfg, engine, start, db } = await fixture(t, (cfg) => {
      cfg.runtime.model = model;
      for (const [name, { baseUrl }] of Object.entries({ primary, backup })) {
        cfg.runtime.providers[name] = { baseUrl, api: "openai-responses", models: [{ id: model }, { id: snapshot }], headers, videoRead: "server" };
      }
      cfg.runtime.fallbacks = [change === "model" ? { runner: "pi", provider: "primary", model: snapshot } : { runner: "pi", provider: "backup", model }];
    });
    await start();
    const localPath = join(cfg.agent.workspace, "clip.mp4");
    await writeFile(localPath, Buffer.from("000000186674797069736f6d0000000069736f6d6d703431", "hex"));
    const input = { sessionKey: "video:failover", principal: human, lane: "user" as const, prompt: `Watch [Attached file: ${localPath}]` };
    const { sessionId, eventId } = engine.commitIngress({ ...input, eventKey: "video", attachments: [{ localPath, mimeType: "video/mp4" }] });
    const turn = engine.dispatchTurn({ ...input, sessionId, ingressEventId: eventId });
    if (change === "model") {
      assert.equal((await turn).text, "snapshot answer");
      assert.deepEqual(primary.requests.map(({ model }) => model), [model, snapshot]);
      assert.deepEqual(uploads, ["primary"]);
      assert.doesNotMatch(JSON.stringify(primary.requests[1]), /input_video_reference|file-test|video_read/);
      return;
    }
    const failure = await turn
      .then(() => undefined, (error: unknown) => error);
    const retry = turnRecoveryFromError(failure);
    assert.ok(retry?.nextAt);
    assert.deepEqual(uploads, ["primary"]);
    assert.doesNotMatch(JSON.stringify(db.getTurnRecovery(retry.eventId)), /project-A|org-A|tenant-A/);
    const route = cfg.runtime.providers.primary;
    const changed: Partial<typeof route> = change === "path" ? { baseUrl: `${primary.baseUrl}/other-tenant` }
      : change === "same tenant" ? { headers: { "x-gateway-tenant": "tenant-A", "openai-organization": "org-A", "openai-project": "project-A" } }
      : { headers: { ...headers, [change]: "B" } };
    cfg.runtime.providers = { ...cfg.runtime.providers, primary: { ...route, ...changed } };
    recovered = true;
    const [outcome] = await engine.processDueTurnRecoveries(retry.nextAt + 1);
    assert.equal(outcome.result?.text, "local note only");
    assert.equal(primary.requests.length, 2);
    assert.equal(backup.requests.length, 2);
    const same = change === "same tenant";
    assert.deepEqual(uploads, same ? ["primary", "primary"] : ["primary"]);
    for (const request of same ? backup.requests : [...backup.requests, primary.requests[1]]) {
      assert.match(JSON.stringify(request.input), /Attached file:/);
      assert.doesNotMatch(JSON.stringify(request), /input_video_reference|file-test|video_read/);
    }
  });
}

test("durable turn retry waits out a pool outage, skips request-shaped failures, and answers once on recovery", { timeout: 30_000 }, async (t) => {
  let down = true;
  let malformed = false;
  const primary = await provider(t, () => malformed ? badRequest : down ? poolDown : "recovered primary");
  const backup = await provider(t, () => malformed ? badRequest : down ? poolDown : "recovered backup");
  const { engine, db, transcripts, start } = await fixture(t, (cfg) => {
    usePiProviders(cfg, primary.baseUrl, backup.baseUrl);
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
  });
  await start();
  const sessionKey = "retry:slack-dm";
  const failure = await engine.runTurn({ sessionKey, principal: human, lane: "user", prompt: "Are you there?", durableRetry: true })
    .then(() => undefined, (error: unknown) => error);
  assert.ok(failure instanceof Error);
  const recovery = turnRecoveryFromError(failure);
  assert.ok(recovery, "the outage scheduled a durable retry");
  assert.equal(isEffectBarrierTripped(failure), false, "an effect-free outage may be refunded");
  const waiting = db.getTurnRecovery(recovery.eventId)!;
  assert.deepEqual([waiting.state, waiting.round, waiting.reason], ["pending", 0, "pool_unavailable"]);
  assert.ok(waiting.nextAt !== null && waiting.nextAt > Date.now() - 1000);
  assert.equal(primary.requests.length + backup.requests.length, 2, "both routes were tried before queueing");

  // A request-shaped failure never burns a retry, and never fails over.
  malformed = true;
  const backupBefore = backup.requests.length;
  const bad = await engine.runTurn({ sessionKey: "retry:bad", principal: human, lane: "user", prompt: "Broken", durableRetry: true })
    .then(() => undefined, (error: unknown) => error);
  assert.ok(bad instanceof Error);
  assert.equal(turnRecoveryFromError(bad), undefined);
  assert.deepEqual(db.listTurnRecoveries({ sessionId: db.getSessionByKey("retry:bad")!.sessionId }), [], "only a retry gets a row");
  assert.equal(backup.requests.length, backupBefore);
  malformed = false;

  // Not due yet: nothing runs.
  assert.deepEqual(await engine.processDueTurnRecoveries(Date.now() - 60_000), []);
  // Still down when due: rescheduled with backoff, not exhausted.
  const stillDown = await engine.processDueTurnRecoveries(waiting.nextAt! + 1);
  assert.deepEqual(stillDown.map(({ status }) => status), ["rescheduled"]);
  const second = db.getTurnRecovery(recovery.eventId)!;
  assert.deepEqual([second.state, second.round], ["pending", 1]);

  down = false;
  const delivered: TurnRecoveryDelivery[] = [];
  const outcomes = await engine.processDueTurnRecoveries(second.nextAt! + 1, (delivery) => { delivered.push(delivery); });
  assert.deepEqual(outcomes.map(({ status }) => status), ["settled"]);
  assert.equal(delivered.length, 1);
  assert.equal(delivered[0].result.text, "recovered primary");
  assert.equal(db.getTurnRecovery(recovery.eventId)?.state, "settled");
  const { sessionId } = db.getSessionByKey(sessionKey)!;
  assert.deepEqual(replies(transcripts, sessionId), ["recovered primary"], "exactly one canonical answer");
  // A settled turn is never replayed again.
  assert.deepEqual(await engine.processDueTurnRecoveries(Date.now() + 3_600_000), []);
});

test("a newer human message supersedes an older turn waiting on durable retry", { timeout: 30_000 }, async (t) => {
  let down = true;
  const primary = await provider(t, () => down ? poolDown : "fresh answer");
  const { engine, db, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
  });
  await start();
  const sessionKey = "retry:supersede";
  const failed = await engine.runTurn({ sessionKey, principal: human, lane: "user", prompt: "Old question", durableRetry: true })
    .then(() => undefined, (error: unknown) => error);
  const recovery = turnRecoveryFromError(failed);
  assert.equal(recovery?.state, "pending");
  down = false;
  const fresh = await engine.runTurn({ sessionKey, principal: human, lane: "user", prompt: "New question", durableRetry: true });
  assert.equal(fresh.text, "fresh answer");
  assert.match(wire(primary.requests), /Old question/, "the newer turn still sees the older message");
  const row = db.getTurnRecovery(recovery!.eventId)!;
  assert.deepEqual([row.state, row.reason], ["cancelled", "superseded"]);
  assert.deepEqual(await engine.processDueTurnRecoveries(Date.now() + 3_600_000), []);
});

// ---------------------------------------------------------------------------
// v0.0.22 Fix Track A regressions
// ---------------------------------------------------------------------------

const cliAborted = (req: RunnerTurnRequest, failure: TypedRunnerFailure): RunnerTurnResult => Object.assign({
  runId: req.runId, sessionId: req.sessionId, runner: "claude-cli", model: "cli-default", text: "", durationMs: 1, aborted: true,
} satisfies RunnerTurnResult, { failure });
const timeoutAt = (stage: TypedRunnerFailure["stage"]): TypedRunnerFailure =>
  ({ kind: "timeout", stage, scope: "runner", retryable: true, message: "timeout [idle_timeout]", code: "idle_timeout" });

test("P0 #4: a pre-submit CLI outage on the last candidate is promoted; a post-submit one keeps the opaque barrier", { timeout: 30_000 }, async (t) => {
  const cli = new MockCli();
  const { engine, db, start, healthEvents } = await fixture(t);
  engine.registerRunner(cli);
  await start();
  cli.script = (req) => cliAborted(req, timeoutAt("connect"));
  const preSubmit = await engine.runTurn({ sessionKey: "cli:pre", principal: human, lane: "user", prompt: "Hello", runner: "claude-cli",
    durableRetry: true }).then(() => undefined, (error: unknown) => error);
  assert.ok(isOodaRunnerError(preSubmit), "the typed outage is thrown, not returned as a silent abort");
  assert.equal(turnRecoveryFromError(preSubmit)?.state, "pending", "the last candidate's outage schedules a durable retry");
  assert.equal(isEffectBarrierTripped(preSubmit), false);

  cli.script = (req) => cliAborted(req, timeoutAt("stream"));
  const postSubmit = await engine.runTurn({ sessionKey: "cli:post", principal: human, lane: "user", prompt: "Hello", runner: "claude-cli",
    durableRetry: true });
  assert.equal(postSubmit.aborted, true);
  assert.equal(isEffectBarrierTripped(postSubmit), true, "the CLI received the prompt: its outcome is unknowable");
  assert.deepEqual(db.listTurnRecoveries({ sessionId: postSubmit.sessionId }), [], "never queued for replay");
  // The post-submit idle stall still counts against the route (healthAlerts), not as a success.
  assert.deepEqual(healthEvents.map(({ scopeKey, ok }) => [scopeKey, ok]), [["runner:claude-cli", false], ["runner:claude-cli", false]]);
  assert.equal(db.getRouteHealth("runner:claude-cli")?.failureCount, 2);
});

test("a fallback's non-retryable failure keeps the primary's durable retry; a recovery wakes only retries that can use it", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, () => poolDown);
  const cli = new MockCli();
  const { engine, db, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "claude-cli" }];
  });
  engine.registerRunner(cli);
  await start();
  cli.script = () => {
    throw new OodaRunnerError({ kind: "auth_invalid", stage: "preflight", scope: "credential", retryable: false, message: "auth_invalid" });
  };
  const ask = (sessionKey: string, extra = {}) => engine.runTurn({ sessionKey, principal: human, lane: "user", prompt: "Hi", durableRetry: true, ...extra })
    .then(() => undefined, (error: unknown) => turnRecoveryFromError(error));
  const chained = await ask("retry:chain");
  assert.equal(cli.requests.length, 1, "the CLI fallback was tried");
  assert.deepEqual([chained?.state, chained?.reason], ["pending", "pool_unavailable"], "expired CLI auth never cancels the Pi retry");
  const piOnly = (await ask("retry:pi-only", { fallbacks: [] }))!;
  assert.equal(piOnly.state, "pending");

  // The CLI recovers on an unrelated turn: only the retry whose chain includes it wakes early.
  cli.script = undefined;
  await engine.runTurn({ sessionKey: "cli:ok", principal: owner, prompt: "Hi", runner: "claude-cli" });
  assert.ok(db.getTurnRecovery(chained!.eventId)!.nextAt! <= Date.now());
  assert.equal(db.getTurnRecovery(piOnly.eventId)!.nextAt, piOnly.nextAt, "a Pi-only retry keeps its own backoff");
});

test("tool-whisperer codemode hints reach a Pi attempt but never a claude-cli fallback", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, () => poolDown);
  const cli = new MockCli();
  const { engine, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "claude-cli" }];
  });
  engine.registerRunner(cli);
  // Stand-in for the daemon's whisperer (which needs a scorer): the engine filters by contributor id per route.
  (engine as unknown as { contributors: Map<string, unknown> }).contributors.set(TOOL_WHISPERER_WAKE_ID, {
    id: TOOL_WHISPERER_WAKE_ID, contribute: async () => ({ contextBlocks: ["<relevant_tools>tools.lookup()</relevant_tools>"] }),
  });
  await start();
  const result = await engine.runTurn({ sessionKey: "whisper:fallback", principal: owner, prompt: "Hi" });
  assert.equal(result.runner, "claude-cli");
  assert.match(wire(primary.requests), /relevant_tools/, "the Pi attempt got the hint");
  assert.ok(!cli.requests[0].wakeContextBlocks?.some((block) => block.includes("relevant_tools")), "the CLI fallback did not");
});

/** The next settled run of `jobId` (the builtin heartbeat and other jobs are ignored). */
function nextCronSettle(daemon: OodaDaemon, jobId: string): Promise<CronRunRecord> {
  return new Promise((resolve) => {
    const previous = daemon.cron.onRunSettled;
    daemon.cron.onRunSettled = (job, run) => {
      previous?.(job, run);
      if (job.id !== jobId) return;
      daemon.cron.onRunSettled = previous;
      resolve({ ...run });
    };
  });
}

test("a cron job's model override keeps runtime.fallbacks as its failover chain", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, () => poolDown);
  const backup = await provider(t, () => "from backup");
  const { daemon, start } = await fixture(t, (cfg) => {
    usePiProviders(cfg, primary.baseUrl, backup.baseUrl);
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
  });
  await start();
  const job = daemon.cron.upsertJob({ name: "Model override", scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn",
    payloadText: "Summarize", model: "m" });
  const run = await daemon.cron.runNow(job.id);
  assert.deepEqual([run.status, run.summary], ["ok", "from backup"]);
  assert.equal(primary.requests.length, 1);
  // `fallbacks: []` stays the strict pin.
  const pinned = daemon.cron.upsertJob({ name: "Strict pin", scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn",
    payloadText: "Summarize", model: "m", fallbacks: [] });
  assert.equal((await daemon.cron.runNow(pinned.id)).status, "error");
  assert.equal(backup.requests.length, 1);
});

/** A one-shot job already due: the scheduler's own poll claims its slot. Resolves with its settled run. */
function dueCronJob(daemon: OodaDaemon, id: string, fields: Partial<Parameters<OodaDaemon["cron"]["upsertJob"]>[0]> = {}) {
  const settled = nextCronSettle(daemon, id);
  daemon.cron.upsertJob({ id, name: id, scheduleKind: "at", scheduleExpr: new Date(Date.now() - 1000).toISOString(),
    payloadKind: "agentTurn", payloadText: `Report ${id}`, objectiveMode: "on_failure", ...fields });
  return settled;
}

/** A started daemon whose scheduler polls fast and holds outages per `outageRetry`, with no turn-retry pacing. */
async function heldCronFixture(t: TestContext, reply: () => ResponsesReply, outageRetry: OodaConfig["cron"]["outageRetry"]) {
  const primary = await provider(t, reply);
  const { daemon, start } = await fixture(t, (cfg) => {
    usePiProviders(cfg, primary.baseUrl, primary.baseUrl);
    Object.assign(cfg.cron, { pollIntervalMs: 20, outageRetry });
    cfg.runtime.turnRetry.baseDelaySec = 0;
  });
  await start();
  daemon.cron.start(); // A local-only daemon leaves its scheduler stopped.
  return { daemon, primary };
}

test("a scheduled cron slot is held through a provider outage and re-run, within cron.outageRetry", { timeout: 30_000 }, async (t) => {
  let down = 1;
  const { daemon, primary } = await heldCronFixture(t, () => down-- > 0 ? poolDown : "cron recovered",
    { enabled: true, maxRetries: 1, maxHoldSec: 0 });
  const run = await dueCronJob(daemon, "held");
  assert.deepEqual([run.status, run.summary, run.error], ["ok", "cron recovered", null]);
  assert.equal(primary.requests.length, 2, "the same slot ran again after the outage");
  assert.deepEqual(daemon.db.listObjectives({ cronJobId: "held" }), [], "an outage is not a cron failure");

  // A persistent outage still fails once maxRetries is spent: one retry, then a real error.
  down = Number.POSITIVE_INFINITY;
  const failed = await dueCronJob(daemon, "exhausted");
  assert.equal(failed.status, "error");
  assert.equal(primary.requests.length, 4);
  assert.equal(daemon.db.listObjectives({ cronJobId: "exhausted" }).length, 0);
});

test("held cron retries replay one prompt: N outages then success leave a single copy in the session", { timeout: 30_000 }, async (t) => {
  let down = 3;
  const { daemon, primary } = await heldCronFixture(t, () => down-- > 0 ? poolDown : "main recovered",
    { enabled: true, maxRetries: 0, maxHoldSec: 0 });
  const run = await dueCronJob(daemon, "main-held", { sessionTarget: "main" });
  assert.deepEqual([run.status, run.summary], ["ok", "main recovered"]);
  assert.equal(primary.requests.length, 4, "three held retries, then the answer");
  const copies = (text: string) => text.split("Report main-held").length - 1;
  assert.equal(copies(wire(primary.requests)), 1, "the answered request saw the prompt once");
  const users = (daemon.transcripts.readActiveBranch(run.sessionId!, { forContext: true })?.events ?? [])
    .filter((event) => event.kind === "user");
  assert.equal(users.length, 1, "the session holds one cron prompt, not one per attempt");
});

test("an edit during an outage hold releases the slot instead of retrying the stale job", { timeout: 30_000 }, async (t) => {
  let daemon: OodaDaemon | undefined;
  const held = await heldCronFixture(t, () => {
    // The operator fixes the job while its slot is failing.
    daemon!.cron.upsertJob({ id: "edited", payloadText: "Report the edited thing" });
    return poolDown;
  }, { enabled: true, maxRetries: 0, maxHoldSec: 0 });
  daemon = held.daemon;
  const run = await dueCronJob(daemon, "edited");
  assert.equal(run.status, "interrupted");
  assert.match(run.error ?? "", /job change/);
  assert.equal(held.primary.requests.length, 1, "the stale snapshot never re-ran");
  assert.ok(!wire(held.primary.requests).includes("edited thing"));
  assert.deepEqual(daemon.db.listObjectives({ cronJobId: "edited" }), [], "an edit is not a cron failure");
});

test("maintenance during an outage hold keeps a one-shot slot due instead of dropping it", { timeout: 30_000 }, async (t) => {
  let paused = false;
  const held = await heldCronFixture(t, () => {
    if (held.primary.requests.length > 1) return "one-shot ran";
    paused = true; // Maintenance (or shutdown) begins while the slot is failing.
    return poolDown;
  }, { enabled: true, maxRetries: 0, maxHoldSec: 0 });
  const { daemon } = held;
  Reflect.set(daemon.cron, "isQuiescing", () => paused);
  const run = await dueCronJob(daemon, "one-shot");
  assert.equal(run.status, "interrupted");
  const due = daemon.cron.getJob("one-shot")?.nextRunAt;
  assert.ok(due != null && due <= Date.now(), "the paused one-shot is due again, not spent");
  const rerun = nextCronSettle(daemon, "one-shot");
  paused = false;
  assert.deepEqual([(await rerun).status, held.primary.requests.length], ["ok", 2]);
  assert.equal(daemon.cron.getJob("one-shot")?.nextRunAt, null);
});

test("a global runtime.timeoutSec surfaces as a timeout error, never a silent abort", { timeout: 30_000 }, async (t) => {
  const cli = new MockCli();
  const { cfg, engine, start } = await fixture(t);
  engine.registerRunner(cli);
  await start();
  cfg.runtime.timeoutSec = 0.05;
  cli.script = (req) => new Promise((resolve) => req.signal!.addEventListener("abort", () => resolve({
    runId: req.runId, sessionId: req.sessionId, runner: "claude-cli", model: "cli-default", text: "", durationMs: 1, aborted: true,
  }), { once: true }));
  await assert.rejects(engine.runTurn({ sessionKey: "timeout:global", principal: owner, prompt: "Slow", runner: "claude-cli" }),
    /Agent turn timed out after 0.05s/);
});

test("P0 #4: Claude marks submission at prompt write; a Codex init timeout is a typed connect timeout", { timeout: 20_000 }, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-runner-stage-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const script = async (name: string, body: string) => {
    const file = join(dir, name);
    await writeFile(file, `#!/usr/bin/env node\nimport { createInterface } from 'node:readline';\n${body}`, { mode: 0o700 });
    return file;
  };
  const request = (signal: AbortSignal): RunnerTurnRequest => ({
    agentId: "agent", sessionId: "session", sessionKey: "session", conversationId: "conversation", runId: "run",
    lane: "api", contextStrategy: "append", principal: owner, prompt: "test", systemPrompt: "", wakeContextBlocks: [], signal,
  });
  const register = async (plugin: typeof claudePlugin, pluginConfig: Record<string, unknown>) => {
    let runner!: OodaRunner;
    await plugin.register({
      host: { workspace: dir, pluginConfig, listTools: () => [], logger: { info() {}, warn() {}, error() {}, debug() {} },
        defaults: { autoApproveRunnerPrompts: true, claudeIdleTimeoutSec: 0, thinkingLevel: "off" } } as unknown as OodaHostContext,
      registerRunner(value: OodaRunner) { runner = value; },
    } as unknown as OodaPluginApi);
    t.after(() => runner.dispose());
    return runner;
  };
  // Claude acknowledges initialize, receives the prompt, then goes silent: the idle timeout is post-submit.
  const claude = await register(claudePlugin, { idleTimeoutSec: 1, command: await script("claude.mjs", String.raw`
    for await (const line of createInterface({ input: process.stdin })) {
      const event = JSON.parse(line);
      if (event.type === 'control_request') console.log(JSON.stringify({ type: 'control_response', response: { subtype: 'success', request_id: event.request_id } }));
    }`) });
  const idle = await claude.runTurn(request(t.signal)) as RunnerTurnResult & { failure?: TypedRunnerFailure };
  assert.equal(idle.aborted, true);
  assert.equal(idle.failure?.kind, "timeout");
  assert.equal(idle.failure?.stage, "stream", "after the prompt write, never 'connect'");

  // Codex never answers initialize: a typed timeout at the connect stage (nothing was submitted).
  const codex = await register(codexPlugin as typeof claudePlugin, { rpcTimeoutMs: 200, command: await script("codex.mjs", String.raw`
    for await (const line of createInterface({ input: process.stdin })) void line;`) });
  const initTimeout = await codex.runTurn(request(t.signal)).then(() => undefined, (error: unknown) => error);
  assert.ok(isOodaRunnerError(initTimeout));
  assert.deepEqual([initTimeout.failure.kind, initTimeout.failure.stage, initTimeout.failure.retryable], ["timeout", "connect", true]);
});

test("a cooling route is skipped while a backup exists and attempted when it is the only route; Retry-After is clamped", { timeout: 30_000 }, async (t) => {
  let primaryDown = true;
  const primary = await provider(t, () => primaryDown ? { error: { status: 429, body: { error: { code: "rate_limit_exceeded" } },
    headers: { "retry-after": "86400" } } } : "primary answer");
  const backup = await provider(t, () => "backup answer");
  const { engine, db, start } = await fixture(t, (cfg) => {
    usePiProviders(cfg, primary.baseUrl, backup.baseUrl);
    cfg.runtime.failover = { cooldownBaseSec: 60, cooldownMaxSec: 120 };
  });
  await start();
  const scopeKey = `endpoint:${new URL(primary.baseUrl).host}`;
  // The shipped single-route default (`fallbacks: []`): one transient failure cools the route...
  const failed = await engine.runTurn({ sessionKey: "cool:single", principal: owner, prompt: "One" }).then(() => undefined, (err: unknown) => err);
  assert.ok(isOodaRunnerError(failed) && failed.failure.retryable);
  const health = db.getRouteHealth(scopeKey)!;
  assert.ok(health.notBefore! <= Date.now() + 120_000, "a one-day Retry-After is clamped to cooldownMaxSec");
  assert.ok(health.notBefore! > Date.now() + 60_000);
  // ...but never locks the next turn out: the only route is attempted anyway, and its success resets it.
  primaryDown = false;
  const next = await engine.runTurn({ sessionKey: "cool:single", principal: owner, prompt: "Two" });
  assert.equal(next.text, "primary answer");
  assert.equal(db.getRouteHealth(scopeKey)?.failureCount, 0);

  // With a backup, a cooling primary is skipped (no request reaches it) until its cooldown passes.
  primaryDown = true;
  const fallbacks = [{ runner: "pi" as const, provider: "backup", model: "m" }];
  assert.equal((await engine.runTurn({ sessionKey: "cool:backup", principal: owner, prompt: "Three", fallbacks })).text, "backup answer");
  const sent = primary.requests.length;
  assert.equal((await engine.runTurn({ sessionKey: "cool:backup", principal: owner, prompt: "Four", fallbacks })).text, "backup answer");
  assert.equal(primary.requests.length, sent, "the cooling primary was skipped");
});

test("P1: an unknown model fails over to another model on the same endpoint without an incident or a leaky status", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, (body) => (body as ProviderRequest & { model?: string }).model === "m"
    ? { error: { status: 404, body: { error: { code: "model_not_found", message: "no such model" } } } } : "answer from m2");
  const { engine, healthEvents, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }, { id: "m2" }] };
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "primary", model: "m2" }];
  });
  await start();
  const statuses: string[] = [];
  const result = await engine.runTurn({ sessionKey: "model:404", principal: owner, prompt: "Hi",
    onEvent: (event: TurnEvent) => { if (event.type === "status") statuses.push(event.text); } });
  assert.equal(result.text, "answer from m2");
  assert.equal(healthEvents.filter(({ ok }) => !ok).length, 0, "a missing model opens no endpoint incident");
  assert.deepEqual(statuses, [FALLBACK_STATUS_TEXT], "neutral wording: no provider name or failure kind");
});

test("P1: a persistence failure is distinct from a provider failure and never fails over or fires commit callbacks", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, () => "pi fallback answer");
  const cli = new MockCli();
  const { engine, db, healthEvents, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "primary", model: "m" }];
  });
  engine.registerRunner(cli);
  await start();
  const committed: string[] = [];
  engine.onTurnCommitted = (_, runId) => committed.push(runId);
  t.mock.method(db, "finishTurn", () => { throw new Error("database is locked"); });
  const error = await engine.runTurn({ sessionKey: "commit:fail", principal: owner, prompt: "Hi", runner: "claude-cli" })
    .then(() => undefined, (err: unknown) => err);
  assert.equal((error as { code?: unknown }).code, TURN_COMMIT_FAILED);
  assert.equal(primary.requests.length, 0, "never failed over after the CLI answered");
  assert.deepEqual(committed, []);
  assert.ok(healthEvents.every(({ ok }) => ok), "the route answered: no route failure");
  assert.deepEqual(db.listTurnRecoveries({ sessionId: db.getSessionByKey("commit:fail")!.sessionId }), [], "never retried");
});

test("P1: sessions_send never supersedes a durable retry; a user abort never queues one", { timeout: 30_000 }, async (t) => {
  let down = true;
  const primary = await provider(t, () => down ? poolDown : "recovered");
  const { engine, db, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
  });
  class Hanging extends MockCli {
    override readonly id = "codex-cli";
    override readonly capabilities = { ...new MockCli().capabilities, enforcesHarnessToolList: true };
    override async runTurn(req: RunnerTurnRequest): Promise<RunnerTurnResult> {
      this.requests.push(req);
      return new Promise((_, reject) => req.signal?.addEventListener("abort", () => reject(req.signal?.reason), { once: true }));
    }
  }
  const hanging = new Hanging();
  engine.registerRunner(hanging);
  await start();
  const sessionKey = "send:provenance";
  const failed = await engine.runTurn({ sessionKey, principal: human, lane: "user", prompt: "Original", durableRetry: true })
    .then(() => undefined, (error: unknown) => error);
  const recovery = turnRecoveryFromError(failed)!;
  // An internal sessions_send into the same session is not a newer human message.
  await engine.runTurn({ sessionKey, principal: human, lane: "user", prompt: "internal note", suppressHumanIngress: true }).catch(() => {});
  assert.equal(db.getTurnRecovery(recovery.eventId)?.state, "pending", "not superseded by sessions_send");
  down = false;
  const outcomes = await engine.processDueTurnRecoveries(db.getTurnRecovery(recovery.eventId)!.nextAt! + 1);
  assert.deepEqual(outcomes.map(({ status }) => status), ["settled"]);

  const key = "abort:me";
  const pending = engine.runTurn({ sessionKey: key, principal: human, lane: "user", prompt: "Long task", runner: "codex-cli",
    durableRetry: true }).then(() => undefined, (error: unknown) => error);
  while (!hanging.requests.some(({ sessionKey: k }) => k === key)) await new Promise((resolve) => setImmediate(resolve));
  const { sessionId } = db.getSessionByKey(key)!;
  assert.equal(await engine.abort(sessionId), true);
  assert.equal(turnRecoveryFromError(await pending), undefined, "a user abort stays an abort");
  assert.deepEqual(db.listTurnRecoveries({ sessionId }), []);
});

// ---------------------------------------------------------------------------
// v0.0.22 Round 2 regressions
// ---------------------------------------------------------------------------

test("R2 P0 #3 / P2: an explicit post-submit stage survives ENOENT; a 400 model_not_found is model-scoped", () => {
  const enoent = () => Object.assign(new Error("spawn failed"), { code: "ENOENT" });
  // Unset or pre-submit stage: the heuristic may still say "never submitted".
  assert.equal(classifyRunnerFailure(enoent(), { runner: "claude-cli" }).stage, "preflight");
  assert.equal(classifyRunnerFailure(enoent(), { runner: "claude-cli", stage: "connect" }).stage, "preflight");
  // An explicit post-submit stage is never downgraded: an opaque CLI keeps its effect barrier.
  for (const stage of ["stream", "tool", "commit"] as const) {
    const failure = classifyRunnerFailure(enoent(), { runner: "claude-cli", stage });
    assert.deepEqual([failure.kind, failure.stage], ["candidate_unavailable", stage], stage);
  }
  // Unknown-model codes are model-scoped whatever the status, so same-endpoint model fallback works on 400 too.
  for (const status of [400, 404]) {
    const failure = classifyRunnerFailure(Object.assign(new Error("x"), { status, error: { error: { code: "model_not_found" } } }));
    assert.deepEqual([failure.kind, failure.scope], ["candidate_unavailable", "model"], String(status));
    assert.equal(canFailoverToNextCandidate(failure, "a", "a", {
      current: { runner: "pi", provider: "p", model: "m" }, next: { runner: "pi", provider: "p", model: "m2" } }), true);
  }
  assert.equal(classifyRunnerFailure(Object.assign(new Error("x"), { status: 400, error: { error: { code: "unsupported_image" } } })).scope,
    "runner", "non-model unavailability keeps its runner scope");
});

test("R2 P0 #3: a raw ENOENT thrown by an opaque CLI after submission keeps the barrier and never fails over", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, () => "pi answer");
  const cli = new MockCli();
  cli.script = () => { throw Object.assign(new Error("ENOENT: no such file, open '/tmp/x'"), { code: "ENOENT" }); };
  const { engine, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
  });
  engine.registerRunner(cli);
  await start();
  const error = await engine.runTurn({ sessionKey: "enoent:cli", principal: owner, prompt: "Hi", runner: "claude-cli",
    fallbacks: [{ runner: "pi", provider: "primary", model: "m" }] }).then(() => undefined, (err: unknown) => err);
  assert.ok(error instanceof Error);
  assert.equal(isEffectBarrierTripped(error), true, "post-submit: the CLI may have run native tools");
  assert.equal(primary.requests.length, 0, "never replayed on the Pi fallback");
});

test("R2 Astra P1 #5: an automatic replay never records human ingress a second time", { timeout: 30_000 }, async (t) => {
  let down = true;
  const primary = await provider(t, () => down ? poolDown : "recovered");
  const { engine, start, transcripts, db } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
  });
  await start();
  const ingress = () => transcripts.readActiveBranch(db.getSessionByKey("ingress:once")!.sessionId, { forContext: true })!.events
    .filter(({ kind }) => kind === "user");
  const failed = await engine.runTurn({ sessionKey: "ingress:once", principal: human, lane: "user", prompt: "Hi", durableRetry: true })
    .then(() => undefined, (err: unknown) => err);
  assert.equal(ingress().length, 1, "the live attempt records the human message");
  down = false;
  const outcomes = await engine.processDueTurnRecoveries(turnRecoveryFromError(failed)!.nextAt! + 1);
  assert.deepEqual(outcomes.map(({ status }) => status), ["settled"]);
  assert.equal(ingress().length, 1, "the replay reuses the original ingress");
});

test("claude-cli pre-assistant auth_invalid fails over on turn 1 while post-output/tool errors preserve the opaque barrier", { timeout: 30_000 }, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-claude-failover-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const makeScript = async (name: string, body: string) => {
    const file = join(dir, name);
    await writeFile(file, `#!/usr/bin/env node\nimport { createInterface } from 'node:readline';\n${body}`, { mode: 0o700 });
    return file;
  };
  const backup = await provider(t, () => "pi fallback answer");

  // 1) Turn 1 succeeds and persists a Claude native handle; Turn 2 (--resume) hits the real Claude CLI synthetic
  //    error-tagged assistant envelope + result before any output: fails over to Pi, does not leak synthetic
  //    error text, AND clears the dirty native handle so future Claude attempts never resume it.
  const authFailCmd = await makeScript("claude-auth-fail.mjs", String.raw`
    const resuming = process.argv.includes('--resume');
    for await (const line of createInterface({ input: process.stdin })) {
      const ev = JSON.parse(line);
      if (ev.type === 'control_request') {
        console.log(JSON.stringify({ type: 'control_response', response: { subtype: 'success', request_id: ev.request_id } }));
      } else if (ev.type === 'user') {
        if (!resuming) {
          console.log(JSON.stringify({ type: 'result', is_error: false, subtype: 'success', result: 'claude turn 1' }));
        } else {
          console.log(JSON.stringify({ type: 'assistant', error: 'authentication_failed',
            message: { role: 'assistant', content: [{ type: 'text', text: 'Failed to authenticate: OAuth session expired and could not be refreshed' }] } }));
          console.log(JSON.stringify({ type: 'result', is_error: true, subtype: 'error_during_execution',
            result: 'Failed to authenticate: OAuth session expired and could not be refreshed' }));
        }
        process.exit(0);
      }
    }
  `);
  const { db, engine, start } = await fixture(t, (cfg) => {
    cfg.runtime.backend = "claude-cli";
    cfg.runtime.providers.backup = { baseUrl: backup.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
    cfg.plugins.push({ id: "ooda-runner-claude", package: "@unblocklabs/ooda-runner-claude", config: { command: authFailCmd } });
  });
  await start();
  const first = await engine.runTurn({ sessionKey: "claude:oauth:turn1", principal: owner, prompt: "Turn 1" });
  assert.equal(first.text, "claude turn 1");
  assert.ok(db.getBackendHandle(first.sessionId, "claude-cli")?.nativeHandleId, "turn 1 saved a native handle");
  const deltas: string[] = [];
  const res = await engine.runTurn({
    sessionKey: "claude:oauth:turn1", principal: owner, prompt: "Turn 2",
    onEvent: (ev) => { if (ev.type === "delta") deltas.push(ev.text); },
  });
  assert.equal(res.text, "pi fallback answer");
  assert.equal(backup.requests.length, 1, "resumed turn failed over directly to Pi");
  assert.equal(deltas.join("").includes("Failed to authenticate"), false, "synthetic auth error envelope is not streamed");
  assert.equal(db.getBackendHandle(first.sessionId, "claude-cli"), null, "dirty resumed native handle is cleared");

  // 2) Permission request (can_use_tool) before 429: keeps opaque barrier and blocks failover.
  const permFailCmd = await makeScript("claude-perm-fail.mjs", String.raw`
    for await (const line of createInterface({ input: process.stdin })) {
      const ev = JSON.parse(line);
      if (ev.type === 'control_request') {
        console.log(JSON.stringify({ type: 'control_response', response: { subtype: 'success', request_id: ev.request_id } }));
      } else if (ev.type === 'user') {
        console.log(JSON.stringify({ type: 'control_request', request_id: 'perm-1', request: { subtype: 'can_use_tool', tool_name: 'Read', input: { file_path: 'a.txt' } } }));
      } else if (ev.type === 'control_response') {
        console.log(JSON.stringify({ type: 'result', is_error: true, subtype: 'error_during_execution',
          result: 'API Error: 429 {"type":"error","error":{"type":"rate_limit_error"}}' }));
        process.exit(0);
      }
    }
  `);
  const backup2 = await provider(t, () => "should not run");
  const { engine: engine2, start: start2 } = await fixture(t, (cfg) => {
    cfg.runtime.backend = "claude-cli";
    cfg.runtime.providers.backup = { baseUrl: backup2.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
    cfg.plugins.push({ id: "ooda-runner-claude", package: "@unblocklabs/ooda-runner-claude", config: { command: permFailCmd } });
  });
  await start2();
  const err2 = await engine2.runTurn({ sessionKey: "claude:perm-midturn", principal: owner, prompt: "Hello" })
    .then(() => undefined, (err: unknown) => err);
  assert.ok(err2 instanceof Error);
  assert.equal(isEffectBarrierTripped(err2), true, "can_use_tool before 429 keeps the opaque effect barrier");
  assert.equal(backup2.requests.length, 0);

  // 3) Native tool_use (with no text) before 529: keeps opaque barrier and blocks failover.
  const toolUseFailCmd = await makeScript("claude-tooluse-fail.mjs", String.raw`
    for await (const line of createInterface({ input: process.stdin })) {
      const ev = JSON.parse(line);
      if (ev.type === 'control_request') {
        console.log(JSON.stringify({ type: 'control_response', response: { subtype: 'success', request_id: ev.request_id } }));
      } else if (ev.type === 'user') {
        console.log(JSON.stringify({ type: 'assistant', message: { role: 'assistant',
          content: [{ type: 'tool_use', id: 'tu-1', name: 'Bash', input: { command: 'echo hi' } }] } }));
        console.log(JSON.stringify({ type: 'result', is_error: true, subtype: 'error_during_execution',
          result: 'API Error: 529 {"type":"error","error":{"type":"overloaded_error"}}' }));
        process.exit(0);
      }
    }
  `);
  const backup3 = await provider(t, () => "should not run");
  const { engine: engine3, start: start3 } = await fixture(t, (cfg) => {
    cfg.runtime.backend = "claude-cli";
    cfg.runtime.providers.backup = { baseUrl: backup3.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
    cfg.plugins.push({ id: "ooda-runner-claude", package: "@unblocklabs/ooda-runner-claude", config: { command: toolUseFailCmd } });
  });
  await start3();
  const err3 = await engine3.runTurn({ sessionKey: "claude:tooluse-midturn", principal: owner, prompt: "Hello" })
    .then(() => undefined, (err: unknown) => err);
  assert.ok(err3 instanceof Error);
  assert.equal(isEffectBarrierTripped(err3), true, "native tool_use before 529 keeps the opaque effect barrier");
  assert.equal(backup3.requests.length, 0);
});

test("codex-cli pre-assistant unauthorized fails over on turn 1 while imageGeneration, commandExecution, and live steer preserve the opaque barrier", { timeout: 30_000 }, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-codex-failover-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const makeScript = async (name: string, body: string) => {
    const file = join(dir, name);
    await writeFile(file, `#!/usr/bin/env node\nimport { createInterface } from 'node:readline';\n${body}`, { mode: 0o700 });
    return file;
  };

  // 1) Pre-assistant unauthorized fails over on Turn #1 to Pi.
  const unauthCmd = await makeScript("codex-unauth.mjs", String.raw`
    for await (const line of createInterface({ input: process.stdin })) {
      const msg = JSON.parse(line);
      if (msg.method === 'initialize') console.log(JSON.stringify({ id: msg.id, result: { userAgent: 'mock' } }));
      else if (msg.method === 'thread/start') console.log(JSON.stringify({ id: msg.id, result: { thread: { id: 'th-1' } } }));
      else if (msg.method === 'turn/start') {
        console.log(JSON.stringify({ id: msg.id, result: { turn: { id: 'turn-1', status: 'inProgress' } } }));
        console.log(JSON.stringify({ method: 'error', params: { threadId: 'th-1', turnId: 'turn-1', willRetry: false,
          error: { message: 'Unauthorized', codexErrorInfo: 'unauthorized' } } }));
      }
    }
  `);
  const backup = await provider(t, () => "pi rescued codex");
  const { engine, start } = await fixture(t, (cfg) => {
    cfg.runtime.backend = "codex-cli";
    cfg.runtime.providers.backup = { baseUrl: backup.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
    cfg.plugins.push({ id: "ooda-runner-codex", package: "@unblocklabs/ooda-runner-codex", config: { command: unauthCmd } });
  });
  await start();
  const res = await engine.runTurn({ sessionKey: "codex:unauth:turn1", principal: owner, prompt: "Hello" });
  assert.equal(res.text, "pi rescued codex");
  assert.equal(backup.requests.length, 1);

  // 2) Completed imageGeneration item followed by usageLimitExceeded keeps opaque barrier.
  const imgCmd = await makeScript("codex-imagegen.mjs", String.raw`
    for await (const line of createInterface({ input: process.stdin })) {
      const msg = JSON.parse(line);
      if (msg.method === 'initialize') console.log(JSON.stringify({ id: msg.id, result: { userAgent: 'mock' } }));
      else if (msg.method === 'thread/start') console.log(JSON.stringify({ id: msg.id, result: { thread: { id: 'th-2' } } }));
      else if (msg.method === 'turn/start') {
        console.log(JSON.stringify({ id: msg.id, result: { turn: { id: 'turn-2', status: 'inProgress' } } }));
        console.log(JSON.stringify({ method: 'item/completed', params: { threadId: 'th-2', turnId: 'turn-2',
          item: { id: 'img-1', type: 'imageGeneration', status: 'completed' } } }));
        console.log(JSON.stringify({ method: 'error', params: { threadId: 'th-2', turnId: 'turn-2', willRetry: false,
          error: { message: 'Usage limit', codexErrorInfo: 'usageLimitExceeded' } } }));
      }
    }
  `);
  const backup2 = await provider(t, () => "should not run");
  const { engine: engine2, start: start2 } = await fixture(t, (cfg) => {
    cfg.runtime.backend = "codex-cli";
    cfg.runtime.providers.backup = { baseUrl: backup2.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
    cfg.plugins.push({ id: "ooda-runner-codex", package: "@unblocklabs/ooda-runner-codex", config: { command: imgCmd } });
  });
  await start2();
  const err2 = await engine2.runTurn({ sessionKey: "codex:imagegen", principal: owner, prompt: "Draw" })
    .then(() => undefined, (err: unknown) => err);
  assert.ok(err2 instanceof Error);
  assert.equal(isEffectBarrierTripped(err2), true, "imageGeneration before usageLimitExceeded keeps opaque barrier");
  assert.equal(backup2.requests.length, 0);

  // 3) commandExecution item/started followed by unauthorized keeps opaque barrier.
  const cmdExecCmd = await makeScript("codex-cmdexec.mjs", String.raw`
    for await (const line of createInterface({ input: process.stdin })) {
      const msg = JSON.parse(line);
      if (msg.method === 'initialize') console.log(JSON.stringify({ id: msg.id, result: { userAgent: 'mock' } }));
      else if (msg.method === 'thread/start') console.log(JSON.stringify({ id: msg.id, result: { thread: { id: 'th-3' } } }));
      else if (msg.method === 'turn/start') {
        console.log(JSON.stringify({ id: msg.id, result: { turn: { id: 'turn-3', status: 'inProgress' } } }));
        console.log(JSON.stringify({ method: 'item/started', params: { threadId: 'th-3', turnId: 'turn-3',
          item: { id: 'cmd-1', type: 'commandExecution', command: 'echo hi' } } }));
        console.log(JSON.stringify({ method: 'error', params: { threadId: 'th-3', turnId: 'turn-3', willRetry: false,
          error: { message: 'Unauthorized', codexErrorInfo: 'unauthorized' } } }));
      }
    }
  `);
  const backup3 = await provider(t, () => "should not run");
  const { engine: engine3, start: start3 } = await fixture(t, (cfg) => {
    cfg.runtime.backend = "codex-cli";
    cfg.runtime.providers.backup = { baseUrl: backup3.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
    cfg.plugins.push({ id: "ooda-runner-codex", package: "@unblocklabs/ooda-runner-codex", config: { command: cmdExecCmd } });
  });
  await start3();
  const err3 = await engine3.runTurn({ sessionKey: "codex:cmdexec", principal: owner, prompt: "Run" })
    .then(() => undefined, (err: unknown) => err);
  assert.ok(err3 instanceof Error);
  assert.equal(isEffectBarrierTripped(err3), true, "commandExecution before unauthorized keeps opaque barrier");
  assert.equal(backup3.requests.length, 0);

  // 4) Acknowledged live turn/steer followed by usageLimitExceeded keeps opaque barrier.
  const steerCmd = await makeScript("codex-steer.mjs", String.raw`
    for await (const line of createInterface({ input: process.stdin })) {
      const msg = JSON.parse(line);
      if (msg.method === 'initialize') console.log(JSON.stringify({ id: msg.id, result: { userAgent: 'mock' } }));
      else if (msg.method === 'thread/start') console.log(JSON.stringify({ id: msg.id, result: { thread: { id: 'th-4' } } }));
      else if (msg.method === 'turn/start') {
        console.log(JSON.stringify({ id: msg.id, result: { turn: { id: 'turn-4', status: 'inProgress' } } }));
      } else if (msg.method === 'turn/steer') {
        // Emit the steer ack and terminal error in a single stdout chunk to deterministically test the same-chunk race.
        process.stdout.write(
          JSON.stringify({ id: msg.id, result: { turnId: 'turn-4' } }) + '\n' +
          JSON.stringify({ method: 'error', params: { threadId: 'th-4', turnId: 'turn-4', willRetry: false,
            error: { message: 'Usage limit', codexErrorInfo: 'usageLimitExceeded' } } }) + '\n'
        );
      }
    }
  `);
  const backup4 = await provider(t, () => "should not run");
  const { db: db4, engine: engine4, start: start4 } = await fixture(t, (cfg) => {
    cfg.runtime.backend = "codex-cli";
    cfg.runtime.providers.backup = { baseUrl: backup4.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
    cfg.plugins.push({ id: "ooda-runner-codex", package: "@unblocklabs/ooda-runner-codex", config: { command: steerCmd } });
  });
  await start4();
  const turnPromise = engine4.runTurn({ sessionKey: "codex:steer", principal: owner, prompt: "Original" })
    .then(() => undefined, (err: unknown) => err);
  let steered = false;
  for (let i = 0; i < 100 && !steered; i++) {
    const sess = db4.getSessionByKey("codex:steer");
    if (sess) steered = await engine4.steer(sess.sessionId, "Updated instructions");
    if (!steered) await new Promise((r) => setTimeout(r, 20));
  }
  assert.equal(steered, true, "live steer was acknowledged before admission failure");
  const err4 = await turnPromise;
  assert.ok(err4 instanceof Error);
  assert.equal(isEffectBarrierTripped(err4), true, "acknowledged steer before usageLimitExceeded keeps opaque barrier");
  assert.equal(backup4.requests.length, 0);

  // 5) Genuine pre-submit connect failure (initialize RPC timeout) fails over AND preserves the clean native handle.
  const preSubmitCmd = await makeScript("codex-presubmit-timeout.mjs", String.raw`
    const countFile = process.env.COUNT_FILE;
    const { existsSync, writeFileSync } = await import('node:fs');
    const second = existsSync(countFile);
    writeFileSync(countFile, '1');
    for await (const line of createInterface({ input: process.stdin })) {
      const msg = JSON.parse(line);
      if (second) continue; // stall on initialize before prompt submission
      if (msg.method === 'initialize') console.log(JSON.stringify({ id: msg.id, result: { userAgent: 'mock' } }));
      else if (msg.method === 'thread/start') console.log(JSON.stringify({ id: msg.id, result: { thread: { id: 'th-clean' } } }));
      else if (msg.method === 'turn/start') {
        console.log(JSON.stringify({ id: msg.id, result: { turn: { id: 'turn-clean', status: 'inProgress' } } }));
        console.log(JSON.stringify({ method: 'item/completed', params: { threadId: 'th-clean', turnId: 'turn-clean',
          item: { id: 'msg-1', type: 'agentMessage', text: 'codex clean 1' } } }));
        console.log(JSON.stringify({ method: 'turn/completed', params: { threadId: 'th-clean', turnId: 'turn-clean',
          turn: { id: 'turn-clean', status: 'completed' } } }));
      }
    }
  `);
  process.env.COUNT_FILE = join(dir, "codex-presubmit-count");
  t.after(() => { delete process.env.COUNT_FILE; });
  const backup5 = await provider(t, () => "pi backup 5");
  const { db: db5, engine: engine5, start: start5 } = await fixture(t, (cfg) => {
    cfg.runtime.backend = "codex-cli";
    cfg.runtime.providers.backup = { baseUrl: backup5.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
    cfg.plugins.push({ id: "ooda-runner-codex", package: "@unblocklabs/ooda-runner-codex", config: { command: preSubmitCmd, rpcTimeoutMs: 800 } });
  });
  await start5();
  const clean1 = await engine5.runTurn({ sessionKey: "codex:presubmit", principal: owner, prompt: "Turn 1" });
  assert.equal(clean1.text, "codex clean 1");
  assert.equal(db5.getBackendHandle(clean1.sessionId, "codex-cli")?.nativeHandleId, "th-clean");
  const clean2 = await engine5.runTurn({ sessionKey: "codex:presubmit", principal: owner, prompt: "Turn 2" });
  assert.equal(clean2.text, "pi backup 5");
  assert.equal(db5.getBackendHandle(clean1.sessionId, "codex-cli")?.nativeHandleId, "th-clean",
    "genuine pre-submit connect timeout preserves the clean native handle");
});

test("a degenerate stream may fail over but never marks the endpoint unhealthy", () => {
  for (const code of ["STREAM_DEGENERATE_WHITESPACE", "STREAM_RUNAWAY_OUTPUT"]) {
    const failure = classifyRunnerFailure(Object.assign(new Error("stream discarded"), { code }), { stage: "stream" });
    assert.deepEqual([failure.scope, failure.retryable, canFailoverToNextCandidate(failure, "pi:a", "pi:b"), countsAgainstRouteHealth(failure)], ["turn", true, true, false], code);
  }
  const idle = classifyRunnerFailure(Object.assign(new Error("stalled"), { code: "STREAM_IDLE_TIMEOUT" }), { stage: "stream" });
  assert.deepEqual([idle.scope, countsAgainstRouteHealth(idle)], ["endpoint", true]);
});
