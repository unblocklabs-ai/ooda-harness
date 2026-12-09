import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type IncomingHttpHeaders } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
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
  canFailoverToNextCandidate, classifyRunnerFailure, isRetryableTurnFailure, parseRetryAfterMs, resolveFallbackChain, routeScopeKey,
} from "../src/core/failover.ts";
import {
  FALLBACK_STATUS_TEXT, isEffectBarrierTripped, routeCooldownRetryAt, TURN_COMMIT_FAILED, turnRecoveryFromError, turnRetryDelayMs,
  type RouteHealthEvent, type TurnRecoveryDelivery,
} from "../src/core/engine.ts";
import { loadIdentities } from "../src/identities.ts";
import { ToolPolicyResolver } from "../src/tool-policy.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { piProviderFailure } from "../src/runners/pi-runner.ts";
import type { OodaConfig } from "../src/types.ts";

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

type ProviderReply = string | { call: { name: string; args: Record<string, unknown> } } |
  { error: { status: number; body: unknown; headers?: Record<string, string> } };
type ProviderRequest = { input: unknown[]; tools?: unknown[] };

/** A minimal OpenAI Responses endpoint whose behavior each test scripts per request. */
async function provider(t: TestContext, reply: (body: ProviderRequest, headers: IncomingHttpHeaders) => ProviderReply) {
  const requests: ProviderRequest[] = [];
  let index = 0;
  const server = createServer(async (req, res) => {
    req.setEncoding("utf8");
    let raw = "";
    for await (const chunk of req) raw += chunk;
    const body = JSON.parse(raw) as ProviderRequest;
    requests.push(body);
    const response = reply(body, req.headers);
    const id = ++index;
    if (typeof response === "object" && "error" in response) {
      res.writeHead(response.error.status, { "content-type": "application/json", ...response.error.headers });
      res.end(JSON.stringify(response.error.body));
      return;
    }
    const item = typeof response === "string"
      ? { type: "message", id: `msg_${id}`, role: "assistant", status: "completed", content: [{ type: "output_text", text: response, annotations: [] }] }
      : { type: "function_call", id: `fc_${id}`, call_id: `call_${id}`, name: response.call.name, arguments: JSON.stringify(response.call.args),
        status: "completed" };
    res.writeHead(200, { "content-type": "text/event-stream" });
    const emit = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
    emit("response.created", { response: { id: `response_${id}`, status: "in_progress" } });
    emit("response.output_item.added", { output_index: 0, item: item.type === "message" ? { ...item, content: [] } : item });
    if (typeof response === "string") emit("response.output_text.delta", { output_index: 0, delta: response });
    emit("response.output_item.done", { output_index: 0, item });
    emit("response.completed", { response: { id: `response_${id}`, status: "completed", output: [item],
      usage: { input_tokens: 10, output_tokens: 5 } } });
    res.end();
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  t.after(() => {
    server.closeAllConnections();
    return new Promise<void>((resolve) => server.close(() => resolve()));
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return { baseUrl: `http://127.0.0.1:${address.port}`, requests };
}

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
  // One durable turn, two fenced attempts, one canonical reply.
  const ingress = db.listTurnRecoveries({ sessionId }).at(-1);
  assert.equal(ingress?.state, "settled");
  const attempts = db.listTurnAttempts(ingress!.eventId);
  assert.deepEqual(attempts.map(({ provider, status }) => [provider, status]), [["primary", "failed"], ["backup", "succeeded"]]);
  assert.equal(attempts[0].failure?.kind, "pool_unavailable");
  assert.deepEqual(replies(transcripts, sessionId), ["from primary", "from backup"]);
  const primaryScope = `endpoint:${new URL(primary.baseUrl).host}`;
  assert.equal(db.getRouteHealth(primaryScope)?.failureCount, 1);
  assert.ok(healthEvents.some((event) => event.scopeKey === primaryScope && !event.ok));

  // Primary recovers: the breaker's half-open probe routes the next turn back to it, with the backup's exchange.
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
  const blocked = db.listTurnRecoveries({ sessionId: db.getSessionByKey("fence:mutate")!.sessionId })[0];
  assert.deepEqual(db.listTurnEffects(blocked.eventId).map(({ kind, target, state }) => [kind, target, state]),
    [["tool", "send_email", "confirmed"]]);
  assert.equal(db.listTurnAttempts(blocked.eventId).length, 1);
  assert.notEqual(blocked.state, "pending");

  script = "read";
  executed.length = 0;
  const result = await engine.runTurn({ sessionKey: "fence:read", principal: owner, prompt: "Look it up" });
  assert.equal(result.text, "backup answer");
  assert.deepEqual(executed, ["lookup:k"]);
  assert.equal(backup.requests.length, 1);
});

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
  assert.equal(waiting.state, "pending");
  assert.equal(waiting.round, 1);
  assert.ok(waiting.nextAt !== null && waiting.nextAt > Date.now() - 1000);
  assert.equal(engine.pendingTurnRecoveryCount, 1);
  assert.deepEqual(db.listTurnAttempts(recovery.eventId).map(({ status, failure }) => [status, failure?.kind]),
    [["failed", "pool_unavailable"], ["failed", "pool_unavailable"]]);

  // A request-shaped failure never burns a retry, and never fails over.
  malformed = true;
  const backupBefore = backup.requests.length;
  const bad = await engine.runTurn({ sessionKey: "retry:bad", principal: human, lane: "user", prompt: "Broken", durableRetry: true })
    .then(() => undefined, (error: unknown) => error);
  assert.ok(bad instanceof Error);
  assert.equal(turnRecoveryFromError(bad), undefined);
  const badRow = db.listTurnRecoveries({ sessionId: db.getSessionByKey("retry:bad")!.sessionId })[0];
  assert.deepEqual([badRow.state, badRow.round], ["exhausted", 0]);
  assert.equal(backup.requests.length, backupBefore);
  malformed = false;

  // Not due yet: nothing runs.
  assert.deepEqual(await engine.processDueTurnRecoveries(Date.now() - 60_000), []);
  // Still down when due: rescheduled with backoff, not exhausted.
  const stillDown = await engine.processDueTurnRecoveries(waiting.nextAt! + 1);
  assert.deepEqual(stillDown.map(({ status }) => status), ["rescheduled"]);
  const second = db.getTurnRecovery(recovery.eventId)!;
  assert.deepEqual([second.state, second.round], ["pending", 2]);

  down = false;
  const delivered: TurnRecoveryDelivery[] = [];
  const outcomes = await engine.processDueTurnRecoveries(second.nextAt! + 1, (delivery) => { delivered.push(delivery); });
  assert.deepEqual(outcomes.map(({ status }) => status), ["settled"]);
  assert.equal(delivered.length, 1);
  assert.equal(delivered[0].result.text, "recovered primary");
  assert.equal(db.getTurnRecovery(recovery.eventId)?.state, "settled");
  assert.equal(engine.pendingTurnRecoveryCount, 0);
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

test("P0 #1: a recorded mutation (even confirmed) blocks every durable replay", { timeout: 30_000 }, async (t) => {
  let down = true;
  const primary = await provider(t, () => down ? poolDown : "replayed answer");
  const { engine, db, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
  });
  await start();
  const failure = await engine.runTurn({ sessionKey: "barrier:replay", principal: human, lane: "user", prompt: "Pay the invoice",
    durableRetry: true }).then(() => undefined, (error: unknown) => error);
  const recovery = turnRecoveryFromError(failure);
  assert.equal(recovery?.state, "pending");
  // A fenced attempt recorded a confirmed mutation for this turn (e.g. a payment that succeeded before a crash).
  const attempt = db.recordTurnAttempt({ eventId: recovery!.eventId, sessionId: recovery!.sessionId, runner: "pi", now: Date.now() });
  assert.equal(db.reserveTurnEffect({ eventId: recovery!.eventId, operationId: "pay:1", attemptId: attempt.attemptId, kind: "tool",
    now: Date.now() }).status, "reserved");
  db.settleTurnEffect({ eventId: recovery!.eventId, operationId: "pay:1", attemptId: attempt.attemptId, state: "confirmed", now: Date.now() });
  db.finishTurnAttempt(attempt.attemptId, { status: "failed", now: Date.now() });
  db.upsertTurnRecovery({ eventId: recovery!.eventId, sessionId: recovery!.sessionId, state: "pending", nextAt: Date.now(), now: Date.now() });
  down = false;
  const before = primary.requests.length;
  const outcomes = await engine.processDueTurnRecoveries(Date.now() + 1);
  assert.deepEqual(outcomes.map(({ status, reason }) => [status, reason]), [["needs_review", "effect_barrier"]]);
  assert.equal(primary.requests.length, before, "the write-capable prompt was never replayed");
});

test("P0 #3: a reload that revokes opaque-runner permission blocks the fallback before submission", { timeout: 30_000 }, async (t) => {
  let revoke: (() => void) | undefined;
  const primary = await provider(t, () => { revoke?.(); return poolDown; });
  const cli = new MockCli();
  const { cfg, engine, daemon, start } = await fixture(t, (config) => {
    config.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    config.runtime.fallbacks = [{ runner: "claude-cli" }];
    config.toolPolicies = { narrow: { allow: ["lookup"], allowUnenforcedRunners: true } };
  });
  engine.registerRunner(cli);
  await start();
  const stranger = { medium: "slack", chatType: "channel", accountId: "T1", channelId: "C1", userId: "U-stranger" } satisfies Principal;
  // Control: the narrow policy explicitly allows unenforced runners, so the CLI fallback runs.
  const allowed = await engine.runTurn({ sessionKey: "reload:before", principal: stranger, prompt: "Hi", policyName: "narrow" });
  assert.equal(allowed.runner, "claude-cli");
  // The config reload lands while the primary attempt is in flight: the very next submission re-checks live policy.
  revoke = () => {
    revoke = undefined;
    const reloaded = { ...cfg, toolPolicies: { narrow: { allow: ["lookup"] } } };
    engine.updateToolPolicy(new ToolPolicyResolver(reloaded, loadIdentities(reloaded), () => daemon.tools.catalog()));
  };
  await assert.rejects(engine.runTurn({ sessionKey: "reload:during", principal: stranger, prompt: "Hi", policyName: "narrow" }),
    /No account available|503/);
  assert.equal(cli.requests.length, 1, "the revoked unenforced CLI never received the second turn");
});

test("P0 #4: a pre-submit CLI outage on the last candidate is promoted; a post-submit one keeps the opaque barrier", { timeout: 30_000 }, async (t) => {
  const cli = new MockCli();
  const { engine, db, start } = await fixture(t);
  engine.registerRunner(cli);
  await start();
  cli.script = (req) => cliAborted(req, timeoutAt("connect"));
  const preSubmit = await engine.runTurn({ sessionKey: "cli:pre", principal: human, lane: "user", prompt: "Hello", runner: "claude-cli",
    durableRetry: true }).then(() => undefined, (error: unknown) => error);
  assert.ok(isOodaRunnerError(preSubmit), "the typed outage is thrown, not returned as a silent abort");
  assert.equal(turnRecoveryFromError(preSubmit)?.state, "pending", "the last candidate's outage schedules a durable retry");
  assert.equal(isEffectBarrierTripped(preSubmit), false);
  const pre = turnRecoveryFromError(preSubmit)!;
  assert.deepEqual(db.listTurnEffects(pre.eventId).map(({ kind, state }) => [kind, state]), [["opaque_submit", "failed"]]);

  cli.script = (req) => cliAborted(req, timeoutAt("stream"));
  const postSubmit = await engine.runTurn({ sessionKey: "cli:post", principal: human, lane: "user", prompt: "Hello", runner: "claude-cli",
    durableRetry: true });
  assert.equal(postSubmit.aborted, true);
  assert.equal(isEffectBarrierTripped(postSubmit), true, "the CLI received the prompt: its outcome is unknowable");
  const post = db.listTurnRecoveries({ sessionId: postSubmit.sessionId })[0];
  assert.equal(post.state, "needs_review");
  assert.deepEqual(db.listTurnEffects(post.eventId).map(({ kind, state }) => [kind, state]), [["opaque_submit", "uncertain"]]);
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

test("P0 #5: single-route turns are durable; setup failures never leak a running row or a half-open probe", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, () => "single answer");
  const cli = new MockCli();
  const { engine, db, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.fallbacks = [];
  });
  engine.registerRunner(cli);
  await start();
  const answered = await engine.runTurn({ sessionKey: "single:ok", principal: human, lane: "user", prompt: "Hi", durableRetry: true });
  const row = db.listTurnRecoveries({ sessionId: answered.sessionId })[0];
  assert.equal(row?.state, "settled", "the shipped single-route default still records a durable turn");
  assert.deepEqual(db.listTurnAttempts(row.eventId).map(({ status }) => status), ["succeeded"]);

  // A half-open window is open on the CLI route; the attempt's own setup then fails (the barrier write throws).
  const scopeKey = "runner:claude-cli";
  db.recordRouteFailure({ scopeKey, reason: "timeout", now: Date.now() - 10_000, baseSec: 1, maxSec: 0 });
  t.mock.method(db, "reserveTurnEffect", () => { throw new Error("disk full"); });
  await assert.rejects(engine.runTurn({ sessionKey: "single:setup", principal: human, lane: "user", prompt: "Hi", runner: "claude-cli",
    durableRetry: true }), /disk full/);
  const leaked = db.listTurnRecoveries({ sessionId: db.getSessionByKey("single:setup")!.sessionId })[0];
  assert.equal(leaked.state, "exhausted", "never left running");
  assert.deepEqual(db.listTurnAttempts(leaked.eventId).map(({ status, reason }) => [status, reason]), [["failed", "setup_failed"]]);
  assert.equal(db.getRouteHealth(scopeKey)?.probeToken, null, "the half-open probe was released");
  assert.equal(db.getRouteHealth(scopeKey)?.failureCount, 1, "a setup failure is not a route failure");
  assert.equal(cli.requests.length, 0);
});

test("P1: cooling routes are never bypassed; durable retry waits for the earliest eligible time; Retry-After is clamped", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, () => ({ error: { status: 429, body: { error: { code: "rate_limit_exceeded" } },
    headers: { "retry-after": "86400" } } }));
  const { engine, db, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.failover = { cooldownBaseSec: 60, cooldownMaxSec: 120 };
  });
  await start();
  await engine.runTurn({ sessionKey: "cool:first", principal: human, lane: "user", prompt: "One", durableRetry: true }).catch(() => {});
  const scopeKey = `endpoint:${new URL(primary.baseUrl).host}`;
  const health = db.getRouteHealth(scopeKey)!;
  assert.ok(health.notBefore! <= Date.now() + 120_000, "a one-day Retry-After is clamped to cooldownMaxSec");
  assert.ok(health.notBefore! > Date.now() + 60_000);
  const sent = primary.requests.length;
  const cooling = await engine.runTurn({ sessionKey: "cool:second", principal: human, lane: "user", prompt: "Two", durableRetry: true })
    .then(() => undefined, (error: unknown) => error);
  assert.equal(primary.requests.length, sent, "the cooling route was not dispatched");
  assert.ok(isOodaRunnerError(cooling) && cooling.failure.retryable);
  assert.equal(routeCooldownRetryAt(cooling), health.notBefore);
  assert.equal(turnRecoveryFromError(cooling)?.nextAt, health.notBefore, "the retry is due exactly when the route reopens");
  assert.equal(isEffectBarrierTripped(cooling), false);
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
  assert.equal(isEffectBarrierTripped(error), true, "the opaque CLI ran the prompt");
  const row = db.listTurnRecoveries({ sessionId: db.getSessionByKey("commit:fail")!.sessionId })[0];
  assert.equal(row.state, "needs_review");
});

test("P1: sessions_send never supersedes a durable retry; a drain requeues effect-free work while a user abort cancels", { timeout: 30_000 }, async (t) => {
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

  const run = async (key: string, stop: (sessionId: string) => Promise<boolean>) => {
    const pending = engine.runTurn({ sessionKey: key, principal: human, lane: "user", prompt: "Long task", runner: "codex-cli",
      durableRetry: true }).then(() => undefined, (error: unknown) => error);
    while (!hanging.requests.some(({ sessionKey: k }) => k === key)) await new Promise((resolve) => setImmediate(resolve));
    const { sessionId } = db.getSessionByKey(key)!;
    assert.equal(await stop(sessionId), true);
    return { error: await pending, row: db.listTurnRecoveries({ sessionId })[0] };
  };
  const drained = await run("drain:me", (id) => engine.abortForDrain(id));
  assert.deepEqual([drained.row.state, drained.row.reason], ["pending", "daemon_drain"], "effect-free work returns to the queue");
  assert.equal(turnRecoveryFromError(drained.error)?.state, "pending");
  const cancelled = await run("abort:me", (id) => engine.abort(id));
  assert.equal(cancelled.row.state, "cancelled", "a user abort stays an abort");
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

test("R2 P0 #2: a permissions.deny reload while the primary is in flight blocks every backup submission (legacy mode)", { timeout: 30_000 }, async (t) => {
  let deny: (() => void) | undefined;
  const primary = await provider(t, () => { deny?.(); return poolDown; });
  const cli = new MockCli();
  const { daemon, engine, db, start } = await fixture(t, (config) => {
    config.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    config.runtime.fallbacks = [{ runner: "claude-cli" }];
  });
  engine.registerRunner(cli);
  await start();
  // Control: unscoped (legacy) authority, so the CLI fallback runs.
  assert.equal((await engine.runTurn({ sessionKey: "deny:before", principal: owner, prompt: "Hi" })).runner, "claude-cli");
  // The reload lands while the primary attempt is in flight: the next submission re-checks the live deny list.
  deny = () => { deny = undefined; daemon.cfg.permissions.deny = [...daemon.cfg.permissions.deny, "owner"]; };
  const error = await engine.runTurn({ sessionKey: "deny:during", principal: owner, lane: "user", prompt: "Hi", durableRetry: true })
    .then(() => undefined, (err: unknown) => err);
  assert.match(String((error as Error | undefined)?.message), /permissions\.deny/);
  assert.equal(cli.requests.length, 1, "the backup runner never received the denied turn");
  const { sessionId } = db.getSessionByKey("deny:during")!;
  assert.deepEqual(db.listTurnRecoveries({ sessionId }).map(({ state, reason }) => [state, reason]), [["exhausted", "policy_denied"]],
    "never scheduled for a durable retry");
});

test("R2 Astra P1 #6: an older attempt's success never clears a failure recorded since its snapshot, nor reports recovery", { timeout: 30_000 }, async (t) => {
  let sabotage: (() => void) | undefined;
  const primary = await provider(t, () => { sabotage?.(); return "answer"; });
  const { engine, db, healthEvents, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
  });
  await start();
  const scopeKey = `endpoint:${new URL(primary.baseUrl).host}`;
  // While this attempt runs, another session records a failure with a clock that is not after our start (same
  // millisecond, or a skewed peer): the timestamp fence cannot see it, the observed-generation fence does.
  sabotage = () => {
    sabotage = undefined;
    db.recordRouteFailure({ scopeKey, reason: "overload", now: Date.now() - 60_000, baseSec: 0, maxSec: 0 });
  };
  await engine.runTurn({ sessionKey: "fence:stale", principal: owner, prompt: "Hi" });
  assert.equal(db.getRouteHealth(scopeKey)?.failureCount, 1, "the concurrent failure stands");
  assert.deepEqual(healthEvents.filter(({ scopeKey: key, ok }) => key === scopeKey && ok), [], "a rejected success is not a recovery");
  // The next attempt observes the current generation (and probes): its success is accepted and reports recovery.
  await engine.runTurn({ sessionKey: "fence:fresh", principal: owner, prompt: "Hi" });
  assert.equal(db.getRouteHealth(scopeKey)?.failureCount, 0);
  assert.deepEqual(healthEvents.filter(({ scopeKey: key, ok }) => key === scopeKey && ok).map(({ recovered }) => recovered), [true]);
});

test("R2 Fable P1-B: a live foreign probe defers a durable retry by baseDelaySec, and the probe's success wakes it", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, () => "answer");
  const { engine, db, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
  });
  await start();
  const scopeKey = `endpoint:${new URL(primary.baseUrl).host}`;
  db.recordRouteFailure({ scopeKey, reason: "pool_unavailable", now: Date.now(), baseSec: 0, maxSec: 0 });
  const probe = db.tryAcquireRouteProbe(scopeKey, "other-daemon", Date.now());
  assert.equal(probe.status, "acquired");
  const before = Date.now();
  const busy = await engine.runTurn({ sessionKey: "probe:busy", principal: human, lane: "user", prompt: "Hi", durableRetry: true })
    .then(() => undefined, (err: unknown) => err);
  const after = Date.now();
  const recovery = turnRecoveryFromError(busy)!;
  assert.equal(recovery.state, "pending");
  assert.ok(recovery.nextAt! >= before + 1000 && recovery.nextAt! <= after + 1000, "one retry step (baseDelaySec = 1), not the 15 min probe TTL");
  assert.equal(primary.requests.length, 0, "a live probe is never bypassed");
  // The other session's probe succeeds: the route recovers and the waiting retry is due at once.
  const recoveredAt = Date.now();
  const success = db.recordRouteSuccess(scopeKey, recoveredAt, { probeToken: probe.status === "acquired" ? probe.probeToken : null });
  assert.deepEqual([success.recovered, success.woken], [true, 1]);
  assert.equal(db.getTurnRecovery(recovery.eventId)?.nextAt, recoveredAt);
  const outcomes = await engine.processDueTurnRecoveries(recoveredAt);
  assert.deepEqual(outcomes.map(({ status }) => status), ["settled"]);
});

test("R2 Astra P1 #1: a recovered answer committed before a crash is delivered without running inference again", { timeout: 30_000 }, async (t) => {
  let down = true;
  const primary = await provider(t, () => down ? poolDown : "recovered answer");
  const { engine, db, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
  });
  await start();
  const failed = await engine.runTurn({ sessionKey: "commit:crash", principal: human, lane: "user", prompt: "Status?", durableRetry: true })
    .then(() => undefined, (err: unknown) => err);
  const { eventId, sessionId, nextAt } = turnRecoveryFromError(failed)!;
  down = false;
  // The replay commits its answer (ingress settled), then the process dies before the delivery plan is enqueued.
  void engine.processDueTurnRecoveries(nextAt! + 1, () => new Promise<never>(() => {}));
  while (!db.getCommittedIngressAnswer(eventId)) await new Promise((resolve) => setTimeout(resolve, 5));
  assert.equal(db.getTurnRecovery(eventId)?.state, "running");
  // Boot: the running row is rescheduled; its ingress is settled and there is no final outbox row.
  db.recoverActiveTurnAttemptsOnBoot(Date.now());
  assert.equal(db.getTurnRecovery(eventId)?.state, "pending");
  assert.equal(db.getPendingDelivery(`turn:${eventId}:final`), null);
  const inferences = primary.requests.length;
  const plans: TurnRecoveryDelivery[] = [];
  const outcomes = await engine.processDueTurnRecoveries(Date.now() + 1, (delivery) => {
    plans.push(delivery);
    return { operationId: `turn:${eventId}:final`, sessionId, eventId, medium: "slack", target: { channelId: "D1" },
      payload: { kind: "turn_final", text: delivery.result.text }, now: Date.now() };
  });
  assert.deepEqual(outcomes.map(({ status }) => status), ["settled"]);
  assert.equal(primary.requests.length, inferences, "zero additional inference");
  assert.equal(plans.length, 1);
  assert.equal(plans[0].result.text, "recovered answer");
  assert.equal((db.getPendingDelivery(`turn:${eventId}:final`)?.payload as { text?: string } | null)?.text, "recovered answer");
  assert.equal(db.getTurnRecovery(eventId)?.state, "settled");
});

test("R2 Astra P1 #2: a drain during turn setup requeues the effect-free turn; its durable row exists before setup", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, () => "answer after drain");
  const { engine, db, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
  });
  let hang = true;
  let invoked = false;
  engine.registerWakeContributor({ id: "slow-setup", deadlineMs: 0, async contribute() {
    if (!hang) return null;
    invoked = true;
    return new Promise<never>(() => {});
  } });
  await start();
  const sessionKey = "setup:drain";
  const pending = engine.runTurn({ sessionKey, principal: human, lane: "user", prompt: "Hi", durableRetry: true })
    .then(() => undefined, (err: unknown) => err);
  while (!invoked) await new Promise((resolve) => setImmediate(resolve));
  const { sessionId } = db.getSessionByKey(sessionKey)!;
  // A crash right now would find the turn durably recorded (boot requeues `running` rows), not lost.
  assert.deepEqual(db.listTurnRecoveries({ sessionId }).map(({ state }) => state), ["running"]);
  assert.equal(await engine.abortForDrain(sessionId), true);
  const error = await pending;
  const [row] = db.listTurnRecoveries({ sessionId });
  assert.deepEqual([row.state, row.reason], ["pending", "daemon_drain"], "requeued, not interrupted with no recovery row");
  assert.equal(turnRecoveryFromError(error)?.state, "pending");
  assert.equal(primary.requests.length, 0);
  hang = false;
  const outcomes = await engine.processDueTurnRecoveries(Date.now() + 1);
  assert.deepEqual(outcomes.map(({ status, result }) => [status, result?.text]), [["settled", "answer after drain"]]);
});

test("R2 Astra P1 #5: an automatic replay never records human ingress a second time", { timeout: 30_000 }, async (t) => {
  let down = true;
  const primary = await provider(t, () => down ? poolDown : "recovered");
  const { engine, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
  });
  await start();
  const recorded = t.mock.method(engine as unknown as { recordHumanIngress(): void }, "recordHumanIngress", () => {});
  const failed = await engine.runTurn({ sessionKey: "ingress:once", principal: human, lane: "user", prompt: "Hi", durableRetry: true })
    .then(() => undefined, (err: unknown) => err);
  assert.equal(recorded.mock.callCount(), 1, "the live attempt records the human message");
  down = false;
  const outcomes = await engine.processDueTurnRecoveries(turnRecoveryFromError(failed)!.nextAt! + 1);
  assert.deepEqual(outcomes.map(({ status }) => status), ["settled"]);
  assert.equal(recorded.mock.callCount(), 1, "the replay does not advance progress or clear a check-in again");
});

// ---------------------------------------------------------------------------
// v0.0.22 Round 3 regressions
// ---------------------------------------------------------------------------

test("R3 Fable P1: waiting behind a live busy probe never burns maxRetries rounds; the retry settles on route recovery", { timeout: 30_000 }, async (t) => {
  let down = true;
  const primary = await provider(t, () => down ? poolDown : "answer after probe");
  const { engine, db, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
    cfg.runtime.turnRetry = { enabled: true, baseDelaySec: 1, maxDelaySec: 4, maxRetries: 2, maxAgeSec: 3600 };
  });
  await start();
  const scopeKey = `endpoint:${new URL(primary.baseUrl).host}`;
  // One real failed attempt: retry round 1 of 2.
  const failed = await engine.runTurn({ sessionKey: "probe:wait", principal: human, lane: "user", prompt: "Hi", durableRetry: true })
    .then(() => undefined, (err: unknown) => err);
  const { eventId } = turnRecoveryFromError(failed)!;
  assert.equal(db.getTurnRecovery(eventId)?.round, 1);
  // Another daemon holds a live half-open probe on the only route.
  const probe = db.tryAcquireRouteProbe(scopeKey, "other-daemon", Date.now());
  assert.equal(probe.status, "acquired");
  const sent = primary.requests.length;
  // Poll the busy probe well past maxRetries: every wait reschedules, none is a retry round, none exhausts.
  for (let poll = 1; poll <= 5; poll++) {
    const outcomes = await engine.processDueTurnRecoveries(db.getTurnRecovery(eventId)!.nextAt! + 1);
    assert.deepEqual(outcomes.map(({ status }) => status), ["rescheduled"], `poll ${poll}`);
    assert.deepEqual([db.getTurnRecovery(eventId)?.state, db.getTurnRecovery(eventId)?.round], ["pending", 1], `poll ${poll}`);
  }
  assert.equal(primary.requests.length, sent, "the live probe was never bypassed");
  // The probe succeeds: the route recovers, the waiting retry is due at once and settles cleanly.
  down = false;
  const recovered = db.recordRouteSuccess(scopeKey, Date.now(), { probeToken: probe.status === "acquired" ? probe.probeToken : null });
  assert.deepEqual([recovered.recovered, recovered.woken], [true, 1]);
  const outcomes = await engine.processDueTurnRecoveries(Date.now() + 1);
  assert.deepEqual(outcomes.map(({ status, result }) => [status, result?.text]), [["settled", "answer after probe"]]);
  assert.equal(db.getTurnRecovery(eventId)?.round, 1, "settled within the original retry budget");
});

test("R3 Astra P1 #2: a permissions.deny landing during a resume blocks the missing-native-handle fresh resubmission", { timeout: 30_000 }, async (t) => {
  const cli = new MockCli();
  const { daemon, engine, db, start } = await fixture(t, (cfg) => { cfg.runtime.fallbacks = []; });
  engine.registerRunner(cli);
  await start();
  const sessionKey = "resume:deny";
  const turn = () => engine.runTurn({ sessionKey, principal: owner, prompt: "Hi", runner: "claude-cli", contextStrategy: "append" });
  // Control: the first turn records a native handle; a stale handle normally falls back to one fresh submission.
  await turn();
  cli.script = (req) => {
    if (!req.nativeHandleId) {
      return { runId: req.runId, sessionId: req.sessionId, runner: cli.id, model: "cli-default", text: "fresh", nativeHandleId: "cli-thread-2",
        durationMs: 1 };
    }
    throw Object.assign(new Error("native session is gone"), { code: "MISSING_NATIVE_HANDLE" });
  };
  assert.equal((await turn()).text, "fresh");
  assert.deepEqual(cli.requests.slice(1).map(({ nativeHandleId }) => !!nativeHandleId), [true, false]);
  // Now the deny reload lands while the resume is in flight: the fresh resubmission is never sent.
  assert.equal(db.getBackendHandle(db.getSessionByKey(sessionKey)!.sessionId, "claude-cli")?.nativeHandleId, "cli-thread-2");
  cli.script = () => {
    daemon.cfg.permissions.deny = [...daemon.cfg.permissions.deny, "owner"];
    throw Object.assign(new Error("native session is gone"), { code: "MISSING_NATIVE_HANDLE" });
  };
  const requests = cli.requests.length;
  const error = await turn().then(() => undefined, (err: unknown) => err);
  assert.match(String((error as Error | undefined)?.message), /permissions\.deny/);
  assert.equal(cli.requests.length, requests + 1, "only the in-flight resume ran; the fresh submission was blocked");
  assert.ok(isOodaRunnerError(error) && error.failure.kind === "policy_denied" && !error.failure.retryable);
  assert.equal(db.getRouteHealth("runner:claude-cli")?.failureCount ?? 0, 0, "a policy denial is never a route failure");
});

test("R3 Astra P1 #8: a mutating replay that committed its answer before a crash is delivered from the transcript, not parked", { timeout: 30_000 }, async (t) => {
  let down = true;
  const primary = await provider(t, (body) => down ? poolDown
    : JSON.stringify(body.input).includes("function_call_output") ? "Invoice paid." : { call: { name: "send_email", args: { to: "ap@example.com" } } });
  const { engine, db, executed, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
  });
  await start();
  const failed = await engine.runTurn({ sessionKey: "commit:mutate", principal: human, lane: "user", prompt: "Pay the invoice",
    durableRetry: true }).then(() => undefined, (err: unknown) => err);
  const { eventId, sessionId, nextAt } = turnRecoveryFromError(failed)!;
  down = false;
  // The replay mutates, commits its answer (ingress settled), and the process dies before the outbox row is enqueued.
  void engine.processDueTurnRecoveries(nextAt! + 1, () => new Promise<never>(() => {}));
  while (!db.getCommittedIngressAnswer(eventId)) await new Promise((resolve) => setTimeout(resolve, 5));
  assert.deepEqual(executed, ["send_email:ap@example.com"]);
  assert.deepEqual(db.listTurnEffects(eventId).map(({ target, state }) => [target, state]), [["send_email", "confirmed"]]);
  assert.equal(db.getTurnRecovery(eventId)?.state, "running");
  // Boot: the saved answer takes precedence over the effect barrier, so it is queued for delivery, not parked.
  db.sweepInterruptedOnBoot();
  const boot = db.recoverActiveTurnAttemptsOnBoot(Date.now());
  assert.deepEqual([boot.needsReview.length, boot.rescheduled.map(({ eventId: id }) => id)], [0, [eventId]]);
  const inferences = primary.requests.length;
  const outcomes = await engine.processDueTurnRecoveries(Date.now() + 1, (delivery) => ({
    operationId: `turn:${eventId}:final`, sessionId, eventId, medium: "slack", target: { channelId: "D1" },
    payload: { kind: "turn_final", text: delivery.result.text }, now: Date.now(),
  }));
  assert.deepEqual(outcomes.map(({ status, result }) => [status, result?.text]), [["settled", "Invoice paid."]]);
  assert.equal(primary.requests.length, inferences, "zero additional inference");
  assert.deepEqual(executed, ["send_email:ap@example.com"], "the mutation never repeats");
  assert.equal((db.getPendingDelivery(`turn:${eventId}:final`)?.payload as { text?: string } | null)?.text, "Invoice paid.");
  assert.equal(db.getTurnRecovery(eventId)?.state, "settled");
});

test("R3 Astra P1 #9: a turn whose recovery admission cannot commit never leaves a claimed ingress behind", { timeout: 30_000 }, async (t) => {
  const primary = await provider(t, () => "answer");
  const { engine, db, start } = await fixture(t, (cfg) => {
    cfg.runtime.providers.primary = { baseUrl: primary.baseUrl, api: "openai-responses", models: [{ id: "m" }] };
  });
  await start();
  const raw = new DatabaseSync(db.dbPath);
  raw.exec("PRAGMA busy_timeout = 2000");
  t.after(() => raw.close());
  raw.exec(`CREATE TRIGGER r3_crash_admission BEFORE INSERT ON turn_recovery
    BEGIN SELECT RAISE(ABORT, 'crash between claim and admission'); END`);
  await assert.rejects(engine.runTurn({ sessionKey: "atomic:claim", principal: human, lane: "user", prompt: "Hi", durableRetry: true }),
    /crash between claim and admission/);
  const { sessionId } = db.getSessionByKey("atomic:claim")!;
  const rows = raw.prepare("SELECT status, run_id FROM ingress_dispatches WHERE session_id = ?").all(sessionId);
  assert.deepEqual(rows.map(({ status, run_id: runId }) => [status, runId]), [["queued", null]], "neither the claim nor the admission committed");
  assert.equal(primary.requests.length, 0);
  raw.exec("DROP TRIGGER r3_crash_admission");
  const answered = await engine.runTurn({ sessionKey: "atomic:ok", principal: human, lane: "user", prompt: "Hi", durableRetry: true });
  assert.equal(answered.text, "answer");
  assert.deepEqual(db.listTurnRecoveries({ sessionId: answered.sessionId }).map(({ state }) => state), ["settled"]);
});
