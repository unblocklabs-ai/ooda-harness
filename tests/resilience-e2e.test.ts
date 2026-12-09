import assert from "node:assert/strict";
import { copyFile, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import test, { type TestContext } from "node:test";
import { SettingsManager } from "@earendil-works/pi-coding-agent";
import {
  OodaRunnerError,
  type OodaPluginApi, type OodaRunner, type Principal, type RunnerTurnRequest, type RunnerTurnResult,
} from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon, TURN_RETRY_NOTICE } from "../src/daemon.ts";
import { CURRENT_SCHEMA_VERSION, StateDb } from "../src/store/db.ts";
import { LEDGER_REMINDER_WORK, STEWARD_CHECK_WORK } from "../src/store/resilience.ts";
import {
  objectiveAdditiveColumns, objectiveDependentIndexes, objectivesAdditiveSchema, resilienceAdditiveColumns, resilienceAdditiveSchema, schema,
} from "../src/store/schema.ts";
import { completionDirective } from "../src/subagents/ledger-coordinator.ts";
import { stewardReplyMirrorKey } from "../src/objectives/steward.ts";
import type { OodaConfig } from "../src/types.ts";

// Release-gate end-to-end proofs for ooda-harness v0.0.22 (resilience, provider failover, zero dropped balls).
// Every test drives a real OodaDaemon (engine, SubagentManager, ObjectiveSteward, CronScheduler, LocalApiServer,
// StateDb, resilience workers) through an in-process fixture plugin. Pi scenarios hit a scripted local
// OpenAI-Responses endpoint. No external network and no wall-clock sleeps beyond event-loop turns.

const PLUGIN_ID = "resilience-e2e";
const MEDIUM = "fx";
const HOUR = 3_600_000;
const MIN = 60_000;

const owner: Principal = { medium: MEDIUM, channelId: "D-owner", chatType: "direct", userId: "U-owner", senderVerified: true };
const ownerSecondDm: Principal = { ...owner, channelId: "D-owner-2" };
const ownerInShared: Principal = { ...owner, channelId: "C-shared", chatType: "channel" };
const guest: Principal = { medium: MEDIUM, channelId: "C-shared", chatType: "channel", userId: "U-guest", senderVerified: true };

const poolFailure = () => new OodaRunnerError({
  kind: "pool_unavailable", stage: "connect", scope: "endpoint", retryable: true, httpStatus: 503,
  code: "preferred_account_unavailable", message: "pool_unavailable (HTTP 503) [preferred_account_unavailable]",
});

// ---------------------------------------------------------------------------
// Scripted OpenAI-Responses endpoint (Pi provider) and a mock claude-cli runner
// ---------------------------------------------------------------------------

type ProviderReply = string | { call: { name: string; args: Record<string, unknown> } } |
  { error: { status: number; body: unknown } };
type ProviderRequest = { input: unknown[] };
const poolDown = { error: { status: 503, body: { error: { code: "preferred_account_unavailable", message: "No account available" } } } };

async function provider(t: TestContext, reply: (body: ProviderRequest) => ProviderReply) {
  const requests: ProviderRequest[] = [];
  let index = 0;
  const server = createServer(async (req, res) => {
    req.setEncoding("utf8");
    let raw = "";
    for await (const chunk of req) raw += chunk;
    const body = JSON.parse(raw) as ProviderRequest;
    requests.push(body);
    const response = reply(body);
    const id = ++index;
    if (typeof response === "object" && "error" in response) {
      res.writeHead(response.error.status, { "content-type": "application/json" });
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

const wire = (requests: ProviderRequest[], index = -1) => JSON.stringify(requests.at(index)?.input ?? []);

class MockCli implements OodaRunner {
  readonly id = "claude-cli";
  readonly capabilities = {
    supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: false, enforcesHarnessToolList: false, supportsImages: true,
  };
  readonly requests: RunnerTurnRequest[] = [];
  get defaultModel() { return "cli-default"; }
  async runTurn(req: RunnerTurnRequest): Promise<RunnerTurnResult> {
    this.requests.push(req);
    return { runId: req.runId, sessionId: req.sessionId, runner: this.id, model: req.model ?? "cli-default",
      text: `cli answer ${this.requests.length}`, nativeHandleId: "cli-thread", durationMs: 1 };
  }
  async steer() { return false; }
  async abort() { return false; }
  async dispose() {}
}

// ---------------------------------------------------------------------------
// Fixture plugin: scripted runner, medium, tools, and an MCP health capability
// ---------------------------------------------------------------------------

type CapturedTurn = Pick<RunnerTurnRequest, "sessionKey" | "sessionId" | "conversationId" | "runId" | "lane" | "principal" | "prompt"
  | "wakeContextBlocks" | "model"> & { recentTexts: string[] };
type ToolResult = Awaited<ReturnType<OodaPluginApi["host"]["executeTool"]>>;
type Call = (name: string, args: Record<string, unknown>) => Promise<ToolResult>;
type Reply = string | Partial<RunnerTurnResult> | undefined;
type Handler = (req: RunnerTurnRequest, call: Call) => Reply | Promise<Reply>;
type Delivery = { target: { channelId: string; threadId?: string | null }; text: string; operationId?: string };

class Harness {
  api!: OodaPluginApi;
  readonly cli = new MockCli();
  readonly turns: CapturedTurn[] = [];
  readonly deliveries: Delivery[] = [];
  readonly executed: string[] = [];
  handlers: Handler[] = [];
  /** Every fixture-model call fails with a retryable pool outage while set. */
  outage = false;
  mcpDegraded: Array<{ namespace: string; error: string; toolPrefix?: string }> | undefined;
  /** When set, the `mcp.health` capability also reports namespaceStatuses (absent = removed from config). */
  mcpStatuses: Array<{ namespace: string; status: "pending" | "healthy" | "unreachable" | "registration_error" }> | undefined;
  /** The fixture medium's `supportsIdempotentDelivery`. */
  idempotentDelivery = false;
  /** Throws from deliver() *after* the post was recorded (an ambiguous, possibly-accepted send) while it matches. */
  ambiguousDeliver: ((text: string) => boolean) | undefined;
  /** Also register a real plugin medium literally named `owner-dm`. */
  ownerDmMedium = false;
  readonly ownerDmDeliveries: Delivery[] = [];
  private callSeq = 0;
  private readonly waiters: { kind: "turn" | "delivery"; match: (value: never) => boolean; resolve: (value: never) => void }[] = [];

  waitTurn(match: (turn: CapturedTurn) => boolean): Promise<CapturedTurn> { return this.waitFor("turn", this.turns, match); }
  waitDelivery(match: (delivery: Delivery) => boolean): Promise<Delivery> { return this.waitFor("delivery", this.deliveries, match); }

  private waitFor<T>(kind: "turn" | "delivery", seen: T[], match: (value: T) => boolean): Promise<T> {
    const hit = seen.find(match);
    if (hit) return Promise.resolve(hit);
    return new Promise<T>((resolve) => {
      this.waiters.push({ kind, match: match as (value: never) => boolean, resolve: resolve as (value: never) => void });
    });
  }

  private notify(kind: "turn" | "delivery", value: CapturedTurn | Delivery) {
    for (const waiter of [...this.waiters]) {
      if (waiter.kind !== kind || !waiter.match(value as never)) continue;
      this.waiters.splice(this.waiters.indexOf(waiter), 1);
      waiter.resolve(value as never);
    }
  }

  register(api: OodaPluginApi) {
    this.api = api;
    const { host } = api;
    const harness = this;
    api.registerRunner({
      id: "fixture-model",
      capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false,
        enforcesHarnessToolList: true, supportsImages: false },
      async runTurn(req) {
        const captured: CapturedTurn = {
          sessionKey: req.sessionKey, sessionId: req.sessionId, conversationId: req.conversationId, runId: req.runId, lane: req.lane,
          principal: structuredClone(req.principal), prompt: req.prompt, wakeContextBlocks: [...req.wakeContextBlocks], model: req.model,
          recentTexts: (req.recentEvents ?? []).flatMap((event) => typeof event.payload.text === "string" ? [event.payload.text] : []),
        };
        harness.turns.push(captured);
        harness.notify("turn", captured);
        if (harness.outage) throw poolFailure();
        const call: Call = (name, args) => host.executeTool(name, args, { runId: req.runId, toolCallId: `call-${++harness.callSeq}` });
        let reply: Reply;
        for (const handler of harness.handlers) {
          reply = await handler(req, call);
          if (reply !== undefined) break;
        }
        const base = { runId: req.runId, sessionId: req.sessionId, runner: "fixture-model", model: req.model ?? "fixture", durationMs: 1 };
        if (reply === undefined) return { ...base, text: `ack:${req.lane}` };
        return typeof reply === "string" ? { ...base, text: reply } : { ...base, text: "", ...reply };
      },
      async steer() { return false; },
      async abort() { return false; },
      async dispose() {},
    });
    api.registerRunner(this.cli);
    api.registerMedium({
      id: MEDIUM,
      get supportsIdempotentDelivery() { return harness.idempotentDelivery; },
      async start() {},
      async stop() {},
      async deliver(target, text, opts) {
        const delivery = { target: { channelId: target.channelId, threadId: target.threadId ?? null }, text, operationId: opts?.operationId };
        harness.deliveries.push(delivery);
        harness.notify("delivery", delivery);
        if (harness.ambiguousDeliver?.(text)) throw new Error("socket hang up after send");
        return { messageId: `msg-${harness.deliveries.length}` };
      },
    });
    if (this.ownerDmMedium) {
      api.registerMedium({
        id: "owner-dm",
        async start() {},
        async stop() {},
        async deliver(target, text, opts) {
          harness.ownerDmDeliveries.push({ target: { channelId: target.channelId, threadId: target.threadId ?? null }, text, operationId: opts?.operationId });
          return { messageId: `owner-dm-${harness.ownerDmDeliveries.length}` };
        },
      });
    }
    api.registerTool({
      name: "lookup", label: "Lookup", description: "Read a value", readOnly: true,
      parameters: { type: "object", properties: { key: { type: "string" } }, required: ["key"] },
      async execute(args) { harness.executed.push(`lookup:${String(args.key)}`); return { content: [{ type: "text", text: `value-${String(args.key)}` }] }; },
    });
    api.registerTool({
      name: "update_record", label: "Update record", description: "Update a record (mutates state; not a message send)",
      parameters: { type: "object", properties: { id: { type: "string" } }, required: ["id"] },
      async execute(args) { harness.executed.push(`update_record:${String(args.id)}`); return { content: [{ type: "text", text: "updated" }] }; },
    });
    api.registerTool({
      name: "send_email", label: "Send email", description: "Send an email (mutates the outside world)",
      parameters: { type: "object", properties: { to: { type: "string" } }, required: ["to"] },
      async execute(args) { harness.executed.push(`send_email:${String(args.to)}`); return { content: [{ type: "text", text: "sent" }] }; },
    });
    if (this.mcpDegraded) {
      // Same structural contract as the ooda-mcp plugin's `mcp.health` capability.
      host.registerCapability("mcp.health", {
        degradedNamespaces: () => structuredClone(harness.mcpDegraded ?? []),
        ...(this.mcpStatuses && { namespaceStatuses: () => structuredClone(harness.mcpStatuses ?? []) }),
      });
    }
  }

  turnsFor(prefix: string) { return this.turns.filter(({ sessionKey }) => sessionKey.startsWith(prefix)); }
}

declare global {
  // eslint-disable-next-line no-var
  var __resilienceE2E: ((api: OodaPluginApi) => void) | undefined;
}

interface FixtureOptions {
  configure?: (cfg: OodaConfig) => void;
  /** Disable Pi's own agent-level retry so outages reach the engine (Pi-backed scenarios). */
  pi?: boolean;
  beforeStart?: (paths: { root: string; dbPath: string }) => void | Promise<void>;
  harness?: (harness: Harness) => void;
}

function sessionKeyOf(principal: Principal) {
  return `${principal.medium}:${principal.channelId}${principal.threadId ? `:${principal.threadId}` : ""}`;
}

/** Polls a condition between event-loop turns (no fixed sleeps); fails the test after `ms`. */
async function until(condition: () => boolean, ms = 5_000, what = "condition"): Promise<void> {
  const deadline = Date.now() + ms;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

async function fixture(t: TestContext, opts: FixtureOptions = {}) {
  if (opts.pi) {
    const inMemory = SettingsManager.inMemory;
    t.mock.method(SettingsManager, "inMemory", (settings?: Parameters<typeof inMemory>[0]) =>
      inMemory({ ...settings, retry: { enabled: false } } as Parameters<typeof inMemory>[0]));
  }
  const root = await mkdtemp(join(tmpdir(), "ooda-resilience-e2e-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const configPath = join(root, "ooda.json");
  const cfg = defaultConfig();
  cfg.config.hotReload = false;
  Object.assign(cfg.agent, { workspace: root, stateDir: join(root, "state"), skillsDirs: [] });
  Object.assign(cfg.api, { port: 0, socketPath: join(root, "ooda.sock"), token: "fixture-token" });
  cfg.cron.heartbeat.enabled = false;
  cfg.cron.pollIntervalMs = 3_600_000;
  cfg.runtime.backend = "fixture-model";
  cfg.runtime.codemode.mode = "off";
  cfg.runtime.timeoutSec = 20;
  cfg.permissions.admin = ["U-owner"];
  cfg.subagents.ledger.enabled = false;
  Object.assign(cfg.objectives.steward, { intervalSec: 0, minRecheckSec: 0, initialCheckDelaySec: 0 });
  cfg.plugins = [{ id: PLUGIN_ID, package: PLUGIN_ID }];
  opts.configure?.(cfg);
  const pkg = join(root, "node_modules", PLUGIN_ID);
  await mkdir(pkg, { recursive: true });
  await writeFile(join(pkg, "package.json"), JSON.stringify({ type: "module" }));
  await writeFile(join(pkg, "ooda.plugin.json"), JSON.stringify({ id: PLUGIN_ID, name: "Resilience E2E", version: "0.1.0",
    sdkApiVersion: 1, entry: "./main.js" }));
  await writeFile(join(pkg, "main.js"), "export default { register(api) { globalThis.__resilienceE2E(api); } };\n");
  await writeFile(configPath, JSON.stringify(cfg));
  await mkdir(cfg.agent.stateDir, { recursive: true });
  const dbPath = join(cfg.agent.stateDir, "ooda.db");
  await opts.beforeStart?.({ root, dbPath });
  const harness = new Harness();
  opts.harness?.(harness);
  globalThis.__resilienceE2E = (api) => harness.register(api);

  let daemon!: OodaDaemon;
  let stopped = true;
  const boot = async () => {
    daemon = new OodaDaemon(cfg, { configPath });
    stopped = false;
    return daemon.start();
  };
  let bound = await boot();
  t.after(() => stopped ? undefined : daemon.stop());
  // A second connection stands in for wall-clock travel, crashes, and older writers.
  const raw = new DatabaseSync(dbPath);
  raw.exec("PRAGMA busy_timeout = 2000");
  t.after(() => raw.close());

  /** Clean stop, then a fresh daemon incarnation on the same state directory (a deploy or restart). */
  const restart = async (between?: () => void | Promise<void>) => {
    await daemon.stop();
    stopped = true;
    await between?.();
    bound = await boot();
    return daemon;
  };

  let eventSeq = 0;
  /** A real medium turn: commit ingress, then dispatch through the host (exactly what a medium plugin does). */
  const userTurn = async (principal: Principal, prompt: string, handler?: Handler) => {
    if (handler) harness.handlers.unshift(handler);
    try {
      const sessionKey = sessionKeyOf(principal);
      const receipt = harness.api.host.commitIngress({
        eventKey: `evt-${++eventSeq}-${Math.random()}`, sessionKey, prompt, principal: { ...principal, messageId: `m-${eventSeq}` }, lane: "user",
      });
      assert.ok(receipt.accepted, `ingress for ${sessionKey} accepted`);
      return await harness.api.host.dispatchTurn({
        sessionId: receipt.sessionId, ingressEventId: receipt.eventId, sessionKey, prompt,
        principal: { ...principal, messageId: `m-${eventSeq}` }, lane: "user",
      }) as RunnerTurnResult & { retryScheduled?: boolean; eventId?: string };
    } finally {
      if (handler) harness.handlers.splice(harness.handlers.indexOf(handler), 1);
    }
  };
  const toolAs = async (principal: Principal, name: string, args: Record<string, unknown>) => {
    let out!: ToolResult;
    await userTurn(principal, `tool ${name}`, async (req, call) => {
      if (req.lane !== "user" || req.prompt !== `tool ${name}`) return;
      out = await call(name, args);
      return "done";
    });
    return out;
  };
  const createObjective = async (principal: Principal, title: string, objective = `${title} goal`) => {
    const out = await toolAs(principal, "objectives", { action: "create", title, objective });
    assert.ok(!out.isError, JSON.stringify(out.content));
    return (out.details as { objective: { objectiveId: string } }).objective.objectiveId;
  };
  const due = (id: string) => raw.prepare("UPDATE objectives SET next_check_at = ? WHERE objective_id = ?").run(Date.now() - 1, id);
  return {
    root, cfg, harness, raw, userTurn, toolAs, createObjective, due, restart,
    get daemon() { return daemon; },
    get bound() { return bound; },
  };
}

function unixGet(socketPath: string, path: string): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const req = request({ socketPath, path, method: "GET" }, (res) => {
      let body = "";
      res.setEncoding("utf8");
      res.on("data", (chunk) => { body += chunk; });
      res.on("end", () => resolve(JSON.parse(body) as Record<string, unknown>));
    });
    req.on("error", reject);
    req.end();
  });
}

function tcpGet(port: number, path: string, token?: string): Promise<{ status: number; body: Record<string, unknown> }> {
  return new Promise((resolve, reject) => {
    const req = request({ host: "127.0.0.1", port, path, method: "GET", headers: token ? { authorization: `Bearer ${token}` } : {} }, (res) => {
      let body = "";
      res.setEncoding("utf8");
      res.on("data", (chunk) => { body += chunk; });
      res.on("end", () => resolve({ status: res.statusCode ?? 0, body: JSON.parse(body) as Record<string, unknown> }));
    });
    req.on("error", reject);
    req.end();
  });
}


// ---------------------------------------------------------------------------
// 1. Bill blackout: Pi (codex-lb) outage → claude-cli → half-open probe → failback
// ---------------------------------------------------------------------------

test("Bill blackout: a codex-lb outage fails over to claude-cli, probes Pi once on cooldown expiry, and fails back", async (t) => {
  let piDown = false;
  const codexLb = await provider(t, () => piDown ? poolDown : "pi answer");
  const f = await fixture(t, { pi: true, configure: (cfg) => {
    Object.assign(cfg.runtime, { backend: "pi", provider: "codex-lb", model: "gpt-5.5", thinkingLevel: "off" });
    cfg.runtime.providers["codex-lb"] = { baseUrl: codexLb.baseUrl, api: "openai-responses", models: [{ id: "gpt-5.5" }] };
    cfg.runtime.fallbacks = [{ runner: "claude-cli" }];
    cfg.runtime.failover = { cooldownBaseSec: 60, cooldownMaxSec: 600 };
    cfg.runtime.healthAlerts = { enabled: true, failureThreshold: 1, notifyRecovery: true };
  } });
  const { harness } = f;
  const llmCalls = () => codexLb.requests.length + harness.cli.requests.length;

  const opener = await f.userTurn(owner, "Opener on Pi");
  assert.deepEqual([opener.runner, opener.text], ["pi", "pi answer"]);
  const { sessionId } = opener;

  piDown = true;
  const blackout = await f.userTurn(owner, "Blackout question");
  assert.deepEqual([blackout.runner, blackout.text, blackout.sessionId], ["claude-cli", "cli answer 1", sessionId]);
  const scope = `endpoint:${new URL(codexLb.baseUrl).host}`;
  const tripped = f.daemon.db.getRouteHealth(scope)!;
  assert.equal(tripped.failureCount, 1);
  assert.ok(tripped.notBefore! > Date.now() + 50_000, "the breaker holds Pi for its cooldown");
  // One durable turn, two fenced attempts, one canonical answer.
  const ingress = f.daemon.db.listTurnRecoveries({ sessionId }).at(-1)!;
  assert.equal(ingress.state, "settled");
  assert.deepEqual(f.daemon.db.listTurnAttempts(ingress.eventId).map(({ runner, status }) => [runner, status]),
    [["pi", "failed"], ["claude-cli", "succeeded"]]);

  // The incident alert is zero-model: it reaches the verified owner DM while no model call is made for it.
  const before = llmCalls();
  const alert = await harness.waitDelivery(({ text }) => text.startsWith("OODA health alert") && text.includes("pi:codex-lb"));
  assert.equal(alert.target.channelId, "D-owner");
  assert.equal(alert.operationId, `health:${scope}:1:open`);
  assert.equal(llmCalls(), before);

  // While cooling, Pi is not even contacted.
  const piRequests = codexLb.requests.length;
  const cooled = await f.userTurn(owner, "Still down?");
  assert.deepEqual([cooled.runner, cooled.text], ["claude-cli", "cli answer 2"]);
  assert.equal(codexLb.requests.length, piRequests);

  // Pi recovers; once the cooldown expires a single half-open probe routes back to it with the CLI exchange.
  piDown = false;
  f.raw.prepare("UPDATE route_health SET not_before = ? WHERE scope_key = ?").run(Date.now() - 1, scope);
  const back = await f.userTurn(owner, "Back on Pi?");
  assert.deepEqual([back.runner, back.text], ["pi", "pi answer"]);
  assert.equal(codexLb.requests.length, piRequests + 1, "exactly one probe request");
  for (const text of ["Blackout question", "cli answer 1", "Still down?", "cli answer 2"]) assert.match(wire(codexLb.requests), new RegExp(text));
  assert.deepEqual([f.daemon.db.getRouteHealth(scope)?.failureCount, f.daemon.db.getRouteHealth(scope)?.probeToken], [0, null]);
  const recovered = await harness.waitDelivery(({ text }) => text.includes("pi:codex-lb recovered"));
  assert.equal(recovered.operationId, `health:${scope}:1:recovered`);
  assert.deepEqual(f.daemon.db.listHealthIncidents({ scopeKey: scope }).map(({ state }) => state), ["closed"]);
});

// ---------------------------------------------------------------------------
// 2. Effect fence
// ---------------------------------------------------------------------------

test("the effect fence blocks failover and replay after a mutating tool but lets read-only work fail over", async (t) => {
  let script: "mutate" | "read" = "mutate";
  const codexLb = await provider(t, (body) => {
    if (JSON.stringify(body.input).includes("function_call_output")) return poolDown;
    return script === "mutate" ? { call: { name: "send_email", args: { to: "ceo@example.com" } } } : { call: { name: "lookup", args: { key: "k" } } };
  });
  const f = await fixture(t, { pi: true, configure: (cfg) => {
    Object.assign(cfg.runtime, { backend: "pi", provider: "codex-lb", model: "gpt-5.5", thinkingLevel: "off" });
    cfg.runtime.providers["codex-lb"] = { baseUrl: codexLb.baseUrl, api: "openai-responses", models: [{ id: "gpt-5.5" }] };
    cfg.runtime.fallbacks = [{ runner: "claude-cli" }];
    cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
    cfg.runtime.turnRetry = { enabled: true, baseDelaySec: 3600, maxDelaySec: 0, maxRetries: 0, maxAgeSec: 0 };
  } });
  const { harness } = f;

  await assert.rejects(f.userTurn(owner, "Email the CEO"), /No account available|503|pool_unavailable/);
  assert.deepEqual(harness.executed, ["send_email:ceo@example.com"], "the mutating tool ran exactly once");
  assert.equal(harness.cli.requests.length, 0, "no fallback replayed the turn");
  const { sessionId } = f.daemon.db.getSessionByKey(sessionKeyOf(owner))!;
  const blocked = f.daemon.db.listTurnRecoveries({ sessionId }).at(-1)!;
  assert.notEqual(blocked.state, "pending", "never scheduled for a blind durable replay");
  assert.deepEqual(f.daemon.db.listTurnEffects(blocked.eventId).filter(({ kind }) => kind === "tool")
    .map(({ target, state }) => [target, state]), [["send_email", "confirmed"]]);
  assert.equal(f.daemon.db.listTurnAttempts(blocked.eventId).length, 1);

  script = "read";
  harness.executed.length = 0;
  const read = await f.userTurn(ownerSecondDm, "Look it up");
  assert.deepEqual([read.runner, read.text], ["claude-cli", "cli answer 1"]);
  assert.deepEqual(harness.executed, ["lookup:k"], "the read-only call ran once and was not repeated by the fallback");
});

// ---------------------------------------------------------------------------
// 3. Durable turn_recovery across a daemon crash, single logical delivery, newer-message supersede
// ---------------------------------------------------------------------------

test("a durable turn retry survives a daemon crash, answers exactly once, and a newer message supersedes an older retry", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.turnRetry = { enabled: true, baseDelaySec: 3600, maxDelaySec: 0, maxRetries: 0, maxAgeSec: 0 };
    // No route breaker: a durable retry never bypasses a cooling route, so this proof isolates turn_recovery.
    cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
    cfg.runtime.healthAlerts = { enabled: true, failureThreshold: 0, notifyRecovery: false };
  } });
  const { harness } = f;
  harness.handlers.push((req) => req.lane === "user" ? "Your calendar is clear." : undefined);
  await f.userTurn(owner, "Hello");

  harness.outage = true;
  const notice = await f.userTurn(owner, "What's on my calendar?");
  assert.equal(notice.text, TURN_RETRY_NOTICE, "an accepted turn reports a scheduled retry, not a hard failure");
  assert.equal(notice.retryScheduled, true);
  const eventId = notice.eventId!;
  const pending = f.daemon.db.getTurnRecovery(eventId)!;
  assert.equal(pending.state, "pending");
  assert.ok(pending.nextAt! > Date.now() + 50 * MIN);
  assert.equal(f.daemon.status().pendingTurnRecoveries, 1);

  // SIGKILL mid-replay: the row was claimed (running) and no clean stop was recorded.
  harness.outage = false;
  const turnsBefore = harness.turns.length;
  await f.restart(() => {
    f.raw.prepare("UPDATE turn_recovery SET state = 'running', claim_owner = 'daemon:dead', next_at = NULL WHERE event_id = ?").run(eventId);
    f.raw.prepare("UPDATE daemon_health SET clean_stop_at = NULL").run();
  });
  // Boot recovery reschedules it for now; the worker replays it and delivers through the delivery queue.
  const answer = await harness.waitDelivery(({ text }) => text === "Your calendar is clear.");
  assert.equal(answer.target.channelId, "D-owner");
  assert.equal(answer.operationId, `turn:${eventId}:final`);
  await until(() => f.daemon.db.getPendingDelivery(`turn:${eventId}:final`)?.state === "delivered", 5_000, "settled delivery");
  assert.equal(f.daemon.db.getTurnRecovery(eventId)?.state, "settled");
  assert.equal(f.daemon.db.getOutboundIntent(`turn:${eventId}:final`)?.status, "committed");
  assert.equal(harness.turns.length, turnsBefore + 1, "exactly one replayed inference");
  // The unclean exit is reported to the owner with zero model calls.
  await harness.waitDelivery(({ text }) => text.startsWith("OODA restarted after an unclean exit"));

  // Another deploy: nothing is replayed or redelivered.
  await f.restart();
  await f.daemon.runDueTurnRecoveries(Date.now() + 10 * HOUR);
  await f.daemon.processDueDeliveries(Date.now() + 10 * HOUR);
  assert.equal(harness.deliveries.filter(({ text }) => text === "Your calendar is clear.").length, 1);
  assert.equal(harness.turns.length, turnsBefore + 1);
  const { sessionId } = f.daemon.db.getSessionByKey(sessionKeyOf(owner))!;
  const answers = (f.daemon.transcripts.readActiveBranch(sessionId, { forContext: true })?.events ?? [])
    .filter((event) => event.kind === "assistant" && event.payload.text === "Your calendar is clear.");
  assert.equal(answers.length, 2, "the greeting reply plus exactly one recovered answer");

  // A newer human message in the same session answers for an older turn still waiting on its retry.
  harness.outage = true;
  const older = await f.userTurn(ownerSecondDm, "Old question");
  assert.equal(older.retryScheduled, true);
  harness.outage = false;
  const newer = await f.userTurn(ownerSecondDm, "New question");
  assert.equal(newer.text, "Your calendar is clear.");
  assert.deepEqual([f.daemon.db.getTurnRecovery(older.eventId!)?.state, f.daemon.db.getTurnRecovery(older.eventId!)?.reason],
    ["cancelled", "superseded"]);
  const deliveriesBefore = harness.deliveries.length;
  await f.daemon.runDueTurnRecoveries(Date.now() + 10 * HOUR);
  assert.equal(f.daemon.db.getPendingDelivery(`turn:${older.eventId}:final`), null);
  assert.equal(harness.deliveries.length, deliveriesBefore);
});

// ---------------------------------------------------------------------------
// 4. Reserve-then-settle Ledger→Steward handoff, outage refunds, unlimited budget
// ---------------------------------------------------------------------------

test("ledger reminders and Steward checks reserve-then-settle: outages refund, exhaustion hands off, 0 is unlimited", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    Object.assign(cfg.subagents.ledger, { enabled: true, sweepIntervalSec: 0, staleRunningSec: 0, remindCooldownSec: 60, maxRemindersPerRun: 1 });
    cfg.runtime.turnRetry.enabled = false;
    cfg.runtime.failover = { cooldownBaseSec: 30, cooldownMaxSec: 0 };
    cfg.runtime.healthAlerts.enabled = false;
  } });
  const { harness, raw } = f;
  const db = () => f.daemon.db;
  let reminderOutage = false;
  let stewardOutage = false;
  const completionPrompts: string[] = [];
  harness.handlers.push((req) => {
    if (req.lane === "subagent") throw new Error("child crashed");
    if (req.prompt.startsWith("Internal orchestrator ledger reminder.")) {
      if (reminderOutage) throw poolFailure();
      return "NO_REPLY";
    }
    if (req.sessionKey.startsWith("objective-steward:")) {
      if (stewardOutage) throw poolFailure();
      return "NO_REPLY";
    }
    if (req.prompt.includes("Internal child completion:")) {
      completionPrompts.push(req.prompt);
      return "NO_REPLY";
    }
    return undefined;
  });
  const spawnFailing = async (objective: string) => {
    const out = await f.toolAs(owner, "spawn_orchestrator", { objective, context: "" });
    assert.ok(!out.isError, JSON.stringify(out.content));
    const { runId } = out.details as { runId: string };
    await until(() => db().getChildRun(runId)?.status === "failed", 5_000, "child failure");
    await until(() => f.daemon.subagents.pendingWakeCount === 0, 5_000, "completion wake");
    return runId;
  };
  const reminders = () => harness.turns.filter(({ prompt }) => prompt.startsWith("Internal orchestrator ledger reminder.")).length;
  const coolOff = () => raw.prepare("UPDATE route_health SET not_before = ? WHERE not_before IS NOT NULL").run(Date.now() - 1);

  const runId = await spawnFailing("Renew the passport");
  // Honest completion wording: a failed child is never described as completed.
  assert.match(completionPrompts.at(-1)!, /^A child failed\./);
  assert.doesNotMatch(completionPrompts.at(-1)!, /A child completed/);
  const objectiveId = db().getChildRun(runId)!.objectiveId!;
  assert.equal((await f.daemon.steward.sweep()).claimed, 0, "the ledger owns a fresh failure");

  // Outage: the reminder is refunded (remind_count untouched) and the run is held, not spent.
  reminderOutage = true;
  assert.deepEqual(await f.daemon.subagents.sweepLedger(), { notifiedRuns: 0, entries: [] });
  assert.equal(db().getChildRun(runId)?.remindCount, 0);
  assert.equal(db().getChildRun(runId)?.lastRemindedAt, null);
  const held = db().getRecoveryWork(LEDGER_REMINDER_WORK, runId)!;
  assert.ok(held.infraNotBefore! > Date.now(), "held until the route may recover");
  assert.deepEqual([held.infraDeferrals, held.claimToken, held.ownershipState], [1, null, "owned"]);
  const attempted = reminders();
  assert.deepEqual(await f.daemon.subagents.sweepLedger(), { notifiedRuns: 0, entries: [] });
  assert.equal(reminders(), attempted, "an outage hold makes no model call");
  assert.equal((await f.daemon.steward.sweep()).claimed, 0, "still the ledger's (held, budget unspent)");

  // Recovery: the last meaningful reminder lands, and the objective is handed to the Steward atomically.
  // Wall-clock travel past both holds: the reminder's outage hold and the route breaker's cooldown (a durable
  // wake never bypasses a cooling route).
  reminderOutage = false;
  raw.prepare("UPDATE recovery_work SET infra_not_before = ? WHERE kind = ? AND subject_id = ?").run(Date.now() - 1, LEDGER_REMINDER_WORK, runId);
  coolOff();
  assert.equal((await f.daemon.subagents.sweepLedger()).notifiedRuns, 1);
  assert.equal(db().getChildRun(runId)?.remindCount, 1);
  assert.equal(db().getRecoveryWork(LEDGER_REMINDER_WORK, runId)?.ownershipState, "released");
  assert.ok(db().getObjective(objectiveId)!.nextCheckAt! <= Date.now(), "due for the Steward now");

  // A Steward check during an outage is refunded too: backoff restored, objective held via infra_not_before.
  const beforeCheck = db().getObjective(objectiveId)!;
  stewardOutage = true;
  const deferred = await f.daemon.steward.sweep();
  assert.deepEqual([deferred.claimed, deferred.deferred, deferred.dispatched], [1, 1, 0]);
  const refunded = db().getObjective(objectiveId)!;
  assert.deepEqual([refunded.lastCheckedAt, refunded.nextCheckAt], [beforeCheck.lastCheckedAt, beforeCheck.nextCheckAt]);
  const hold = db().getRecoveryWork(STEWARD_CHECK_WORK, objectiveId)!;
  assert.ok(hold.infraNotBefore! > Date.now());
  const stewardTurns = harness.turnsFor("objective-steward:").length;
  assert.equal((await f.daemon.steward.sweep()).claimed, 0, "held: no claim, no backoff, no model call");
  assert.equal(harness.turnsFor("objective-steward:").length, stewardTurns);
  // Outage-held objectives never age toward check-in or auto-park.
  raw.prepare("UPDATE objectives SET last_progress_at = ? WHERE objective_id = ?").run(Date.now() - 30 * 24 * HOUR, objectiveId);
  const stale = db().listStaleObjectivesForCheckinOrPark({ now: Date.now(), autoParkAfterDays: 5, parkGraceHours: 24 });
  assert.ok(![...stale.checkin, ...stale.park].some((objective) => objective.objectiveId === objectiveId));
  raw.prepare("UPDATE objectives SET last_progress_at = ? WHERE objective_id = ?").run(refunded.lastProgressAt, objectiveId);

  stewardOutage = false;
  raw.prepare("UPDATE recovery_work SET infra_not_before = ? WHERE kind = ? AND subject_id = ?").run(Date.now() - 1, STEWARD_CHECK_WORK, objectiveId);
  coolOff();
  const checked = await f.daemon.steward.sweep();
  assert.deepEqual([checked.claimed, checked.dispatched], [1, 1]);
  assert.deepEqual([db().getRecoveryWork(STEWARD_CHECK_WORK, objectiveId)?.claimToken, db().getRecoveryWork(STEWARD_CHECK_WORK, objectiveId)?.infraNotBefore],
    [null, null]);

  // maxRemindersPerRun: 0 = unlimited: the ledger keeps reminding and never hands off.
  f.daemon.cfg.subagents.ledger.maxRemindersPerRun = 0;
  const unlimited = await spawnFailing("Keep chasing the visa");
  for (let n = 1; n <= 3; n++) {
    raw.prepare("UPDATE child_runs SET last_reminded_at = ? WHERE run_id = ?").run(Date.now() - 2 * MIN, unlimited);
    const sweep = await f.daemon.subagents.sweepLedger();
    assert.deepEqual(sweep.entries.map((entry) => entry.runId), [unlimited]);
    assert.equal(db().getChildRun(unlimited)?.remindCount, n);
  }
  assert.equal(db().getRecoveryWork(LEDGER_REMINDER_WORK, unlimited)?.ownershipState, "owned");
  const unlimitedObjective = db().getChildRun(unlimited)!.objectiveId!;
  raw.prepare("UPDATE objectives SET next_check_at = ? WHERE objective_id = ?").run(Date.now() - 1, unlimitedObjective);
  const versionBefore = db().getObjective(unlimitedObjective)!.version;
  await f.daemon.steward.sweep();
  const after = db().getObjective(unlimitedObjective)!;
  assert.deepEqual([after.version, after.lastCheckedAt], [versionBefore, null], "an unlimited ledger keeps ownership: the Steward never claims it");
  assert.equal(db().getRecoveryWork(STEWARD_CHECK_WORK, unlimitedObjective), null);
});

test("completion wake wording is status-aware for failed, interrupted, killed, and mixed batches", () => {
  const child = (label: string, status: "completed" | "failed" | "interrupted" | "killed") => ({ label, runId: `run-${label}`, status });
  assert.match(completionDirective([child("a", "completed")]), /^A child completed\. Verify its result/);
  assert.match(completionDirective([child("a", "completed"), child("b", "completed")]), /^Children completed\./);
  for (const [status, phrase] of [["failed", "A child failed"], ["interrupted", "A child was interrupted"], ["killed", "A child was killed"]] as const) {
    const text = completionDirective([child("a", status)]);
    assert.ok(text.startsWith(phrase), text);
    assert.doesNotMatch(text, /completed/);
  }
  const mixed = completionDirective([child("report", "completed"), child("deploy", "failed"), child("scan", "killed")]);
  assert.match(mixed, /^Children ended with mixed statuses: report: completed; deploy: failed; scan: killed\./);
  assert.match(mixed, /do not claim unfinished work is done/);
  assert.match(completionDirective([child("a", "failed"), child("b", "failed")]), /^Children ended \(all failed\)\./);
});

// ---------------------------------------------------------------------------
// 5. One-shot `at` cron failure capture
// ---------------------------------------------------------------------------

test("a fired one-shot `at` job stays enabled, is marked spent, and still captures its failure objective", async (t) => {
  const f = await fixture(t);
  const { harness, raw } = f;
  let cronBroken = true;
  harness.handlers.push((req) => {
    if (req.lane !== "cron") return undefined;
    if (cronBroken) throw new Error("registrar unreachable");
    return "Domain renewed.";
  });
  const job = f.daemon.cron.upsertJob({ name: "Renew domain once", scheduleKind: "at",
    scheduleExpr: new Date(Date.now() + HOUR).toISOString(), payloadKind: "agentTurn", payloadText: "Renew the domain" });
  raw.prepare("UPDATE cron_jobs SET next_run_at = ? WHERE id = ?").run(Date.now() - 1, job.id);
  const poll = () => (f.daemon.cron as unknown as { poll(): void }).poll();
  poll();
  await until(() => f.daemon.db.listCronRuns(job.id, 1)[0]?.status === "error", 5_000, "one-shot run");

  const row = raw.prepare("SELECT enabled, next_run_at FROM cron_jobs WHERE id = ?").get(job.id)!;
  assert.deepEqual([Number(row.enabled), row.next_run_at], [1, null], "operator intent kept; slot consumed");
  assert.equal(f.daemon.cron.getJob(job.id)?.spent, true);
  const [run] = f.daemon.db.listCronRuns(job.id, 1);
  const claim = f.daemon.db.getCronRunClaimContext(run.id) as Record<string, unknown>;
  assert.deepEqual([claim.oneShot, claim.scheduleKind, claim.instanceId], [true, "at", job.instanceId]);
  const objective = f.daemon.db.listObjectives({ statuses: ["open", "blocked"] }).find(({ cronJobId }) => cronJobId === job.id);
  assert.ok(objective, "a failed one-shot is not discarded as disabled");
  assert.equal(objective.source, "cron");
  assert.notEqual(objective.nextCheckAt, null);
  const note = f.daemon.db.listObjectiveNotes(objective.objectiveId).find(({ kind }) => kind === "cron_failure")!;
  assert.equal((note.detail as { cronRunId: string }).cronRunId, run.id);
  assert.equal((note.detail as { claim: { oneShot: boolean } }).claim.oneShot, true, "settled under captured claim provenance");

  // A spent slot never fires again.
  poll();
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(f.daemon.db.listCronRuns(job.id, 10).length, 1);

  // An operator-disabled one-shot is unambiguous: failures there capture nothing new.
  cronBroken = false;
  const green = await f.daemon.cron.runNow(job.id);
  assert.equal(green.status, "ok");
  assert.equal(f.daemon.db.getObjective(objective.objectiveId)?.status, "achieved", "a green run resolves the recovery objective");
});

// ---------------------------------------------------------------------------
// 6. Zero-model health incident alerts, idempotent across restarts
// ---------------------------------------------------------------------------

test("health incidents alert the owner with zero model calls while every route is down, exactly once across restarts", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.turnRetry.enabled = false;
    cfg.runtime.healthAlerts = { enabled: true, failureThreshold: 2, notifyRecovery: true };
    cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
  } });
  const { harness, raw } = f;
  await f.userTurn(owner, "Hi");
  const scope = "runner:fixture-model";
  const openOp = `health:${scope}:1:open`;
  const recoveredOp = `health:${scope}:1:recovered`;

  harness.outage = true;
  await assert.rejects(f.userTurn(owner, "First failure"), /pool_unavailable/);
  assert.equal(f.daemon.db.listHealthIncidents({ scopeKey: scope })[0]?.state, "observing", "below threshold: no alert");
  await assert.rejects(f.userTurn(owner, "Second failure"), /pool_unavailable/);
  const modelCalls = harness.turns.length;
  const alert = await harness.waitDelivery(({ operationId }) => operationId === openOp);
  assert.equal(alert.target.channelId, "D-owner");
  assert.match(alert.text, /fixture-model is failing \(pool_unavailable/);
  assert.equal(harness.turns.length, modelCalls, "the alert made no model call");
  await until(() => f.daemon.db.getPendingDelivery(openOp)?.state === "delivered");
  assert.equal(f.daemon.db.getOutboundIntent(openOp)?.status, "committed");

  // Crash after the medium accepted the post but before the queue settled: boot requeues it, the committed
  // outbound intent (reserveOutboundIntentIfAbsent) recognizes it, and nothing is posted twice.
  await f.restart(() => { raw.prepare("UPDATE pending_deliveries SET state = 'delivering' WHERE operation_id = ?").run(openOp); });
  await until(() => f.daemon.db.getPendingDelivery(openOp)?.state === "delivered", 5_000, "requeued delivery settles");
  assert.equal(harness.deliveries.filter(({ operationId }) => operationId === openOp).length, 1);

  // Positive recovery closes the episode and sends one recovery alert.
  harness.outage = false;
  await f.userTurn(owner, "Working again?");
  await harness.waitDelivery(({ operationId }) => operationId === recoveredOp);
  assert.deepEqual(f.daemon.db.listHealthIncidents({ scopeKey: scope }).map(({ state }) => state), ["closed"]);
  await f.restart();
  await f.daemon.processDueDeliveries(Date.now() + HOUR);
  assert.equal(harness.deliveries.filter(({ operationId }) => operationId === recoveredOp).length, 1);
  assert.equal(harness.deliveries.filter(({ operationId }) => operationId === openOp).length, 1);
});

// ---------------------------------------------------------------------------
// 7. MCP rediscovery on authenticated /status only
// ---------------------------------------------------------------------------

test("a degraded MCP namespace surfaces on authenticated /status only and its incident clears on recovery", async (t) => {
  const f = await fixture(t, {
    configure: (cfg) => { cfg.runtime.healthAlerts = { enabled: true, failureThreshold: 2, notifyRecovery: true }; },
    harness: (harness) => { harness.mcpDegraded = [{ namespace: "github", error: "connect ECONNREFUSED https://bot:s3cret-token@mcp.example" }]; },
  });
  const { harness } = f;
  await f.userTurn(owner, "Hi");
  f.daemon.tick(); // Boot ticked once already: this second observation crosses the threshold.
  const alert = await harness.waitDelivery(({ operationId }) => operationId === "health:mcp:github:1:open");
  assert.match(alert.text, /mcp:github is failing \(mcp_unreachable/);
  assert.doesNotMatch(alert.text, /s3cret/);

  const socket = f.cfg.api.socketPath!;
  const status = await unixGet(socket, "/status");
  assert.deepEqual((status.degradedComponents as Array<{ component: string; reason: string }>)
    .filter(({ component }) => component.startsWith("mcp:")).map(({ component, reason }) => [component, reason]), [["mcp:github", "mcp_unreachable"]]);
  assert.deepEqual((status.healthIncidents as Array<{ scopeKey: string }>).map(({ scopeKey }) => scopeKey), ["mcp:github"]);
  assert.doesNotMatch(JSON.stringify(status), /s3cret/);
  for (const key of ["pendingTurnRecoveries", "pendingDeliveries", "heartbeatStatus"]) assert.ok(key in status, key);

  const port = f.bound.apiPort!;
  const health = await tcpGet(port, "/health");
  assert.deepEqual(Object.keys(health.body).sort(), ["agent", "ok", "pid"]);
  const anonymous = await tcpGet(port, "/status");
  for (const key of ["degradedComponents", "healthIncidents", "pendingTurnRecoveries", "pendingDeliveries", "heartbeatStatus"]) {
    assert.equal(key in anonymous.body, false, `public /status must not expose ${key}`);
  }
  const authorized = await tcpGet(port, "/status", f.cfg.api.token ?? undefined);
  assert.ok(Array.isArray(authorized.body.degradedComponents));

  harness.mcpDegraded = [];
  f.daemon.tick();
  await harness.waitDelivery(({ operationId }) => operationId === "health:mcp:github:1:recovered");
  const healthy = await unixGet(socket, "/status");
  assert.deepEqual(healthy.degradedComponents, []);
  assert.deepEqual(healthy.healthIncidents, []);
});

// ---------------------------------------------------------------------------
// 8. Persistent builtin:heartbeat
// ---------------------------------------------------------------------------

test("builtin:heartbeat keeps its clock across restarts, coalesces missed slots into one run, and reports missing_instructions", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.cron.heartbeat = { ...cfg.cron.heartbeat, enabled: true, everySec: 3600, file: "HEARTBEAT.md", targetChannel: null, targetMedium: null };
  } });
  const { harness, raw, root } = f;
  harness.handlers.push((req) => req.lane === "heartbeat" ? "HEARTBEAT_OK" : undefined);
  const first = f.daemon.cron.heartbeatStatus();
  assert.deepEqual([first.status, first.reason], ["missing_instructions", "missing"]);
  assert.ok(first.nextFireAt! > Date.now() + 59 * MIN && first.nextFireAt! <= Date.now() + HOUR);
  await writeFile(join(root, "HEARTBEAT.md"), "# Heartbeat\n<!-- nothing yet -->\n- [ ]\n");
  assert.deepEqual([f.daemon.cron.heartbeatStatus().status, f.daemon.cron.heartbeatStatus().reason], ["missing_instructions", "empty"]);
  assert.equal(f.daemon.status().heartbeatStatus.status, "missing_instructions");

  // A deploy does not reset the clock.
  await f.restart();
  assert.equal(f.daemon.cron.heartbeatStatus().nextFireAt, first.nextFireAt);
  assert.equal(harness.turns.filter(({ lane }) => lane === "heartbeat").length, 0);

  // Down for 3.5 intervals past the slot: exactly one catch-up run on boot, on the original cadence.
  const slot = Date.now() - 3.5 * HOUR;
  await f.restart(async () => {
    raw.prepare("UPDATE builtin_schedules SET next_fire_at = ? WHERE id = 'builtin:heartbeat'").run(slot);
    await writeFile(join(root, "HEARTBEAT.md"), "# Heartbeat\nCheck the inbox and open objectives.\n");
  });
  await harness.waitTurn(({ lane }) => lane === "heartbeat");
  await until(() => f.daemon.cron.heartbeatStatus().lastRun?.status === "ok", 5_000, "heartbeat run");
  const caughtUp = f.daemon.cron.heartbeatStatus();
  assert.equal(caughtUp.status, "ok");
  assert.equal(caughtUp.lastMissedSlots, 4);
  assert.equal(caughtUp.nextFireAt, slot + 4 * HOUR);
  assert.ok(caughtUp.lastClaimedAt !== null);
  assert.equal(harness.turns.filter(({ lane }) => lane === "heartbeat").length, 1);

  await f.restart();
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.equal(harness.turns.filter(({ lane }) => lane === "heartbeat").length, 1, "no second catch-up");
  assert.equal(f.daemon.cron.heartbeatStatus().nextFireAt, slot + 4 * HOUR);
});

// ---------------------------------------------------------------------------
// 9. Steward: profile routing, rotated origins, and model-visible mirrored replies
// ---------------------------------------------------------------------------

test("a committed Steward reply is mirrored into the destination transcript, never as a delivery mirror or briefing", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.subagents.profiles["steward-route"] = { runner: "fixture-model", model: "steward-model" };
    cfg.objectives.steward.profile = "steward-route";
  } });
  const { harness } = f;
  let stewardReply = "Steward update: the deck ships Friday.";
  harness.handlers.push((req) => req.sessionKey.startsWith("objective-steward:") ? stewardReply : undefined);
  await f.userTurn(owner, "Hi");
  const deckId = await f.createObjective(ownerInShared, "Ship the deck");
  f.due(deckId);
  const swept = await f.daemon.steward.sweep();
  assert.equal(swept.delivered, 1);
  const stewardTurn = harness.turnsFor("objective-steward:").at(-1)!;
  assert.equal(stewardTurn.model, "steward-model", "the check routes through steward.profile");
  assert.ok(!stewardTurn.wakeContextBlocks.some((block) => block.includes("<open_objectives>")), "no second, wider objective view");
  const delivered = await harness.waitDelivery(({ text }) => text === stewardReply);
  assert.equal(delivered.target.channelId, "C-shared");

  const deck = f.daemon.db.getObjective(deckId)!;
  const sharedRoot = f.daemon.db.getLatestActiveRootSessionForConversation(deck.originConversationId)!;
  const mirrored = (sessionId: string) => (f.daemon.transcripts.readActiveBranch(sessionId, { forContext: true })?.events ?? [])
    .filter((event) => event.kind === "assistant" && event.payload.source === "objective_steward");
  const [copy] = mirrored(sharedRoot.sessionId);
  assert.ok(copy, "visible to the Mouth on the active branch (forContext excludes delivery mirrors)");
  assert.equal(copy.payload.text, stewardReply);
  assert.notEqual(copy.visibility.deliveryMirror, true);
  assert.equal(copy.idempotencyKey, stewardReplyMirrorKey(String(copy.payload.operationId)));
  assert.equal(mirrored(sharedRoot.sessionId).length, 1);
  const transcript = JSON.stringify(f.daemon.transcripts.readActiveBranch(sharedRoot.sessionId)?.events ?? []);
  assert.doesNotMatch(transcript, /Internal objective steward check/, "the private briefing never enters the origin transcript");
  // The next human turn in that conversation sees what the Steward said.
  await f.userTurn(ownerInShared, "What did you tell us?");
  assert.ok(harness.turnsFor(sessionKeyOf(ownerInShared)).at(-1)!.recentTexts.includes(stewardReply));

  // owner_only: delivered to (and mirrored into) the verified owner DM, never the shared origin.
  f.daemon.cfg.objectives.steward.outreachPolicy = "owner_only";
  stewardReply = "Owner-only: the venue is still pending.";
  const venueId = await f.createObjective(ownerInShared, "Book the venue");
  f.due(venueId);
  assert.equal((await f.daemon.steward.sweep()).delivered, 1);
  assert.equal((await harness.waitDelivery(({ text }) => text === stewardReply)).target.channelId, "D-owner");
  const ownerDm = f.daemon.db.getSessionByKey(sessionKeyOf(owner))!;
  const dmRoot = f.daemon.db.getLatestActiveRootSessionForConversation(ownerDm.conversationId)!;
  assert.deepEqual(mirrored(dmRoot.sessionId).map((event) => event.payload.text), [stewardReply]);
  assert.ok(!mirrored(sharedRoot.sessionId).some((event) => event.payload.text === stewardReply));
});

test("steward spawns enforce steward.profile and route to a fresh root when every origin root was archived", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.subagents.profiles["steward-route"] = { runner: "fixture-model", model: "steward-model" };
    cfg.objectives.steward.profile = "steward-route";
  } });
  const { harness } = f;
  const id = await f.createObjective(owner, "Renew the passport");
  const objective = f.daemon.db.getObjective(id)!;
  const originalRoot = f.daemon.db.getLatestActiveRootSessionForConversation(objective.originConversationId)!;
  f.daemon.db.archiveSession(originalRoot.sessionId);
  assert.equal(f.daemon.db.getLatestActiveRootSessionForConversation(objective.originConversationId), null);
  let spawned: { runId: string } | undefined;
  harness.handlers.push(async (req, call) => {
    if (!req.sessionKey.startsWith("objective-steward:")) return req.lane === "subagent" ? "done" : undefined;
    const out = await call("spawn_orchestrator", { objectiveId: id, profile: "worker", objective: "Renew it" });
    assert.ok(!out.isError, JSON.stringify(out.content));
    spawned = out.details as { runId: string };
    return "NO_REPLY";
  });
  f.due(id);
  await f.daemon.steward.sweep();
  assert.ok(spawned);
  const child = f.daemon.db.getChildRun(spawned.runId)!;
  assert.equal(child.telemetry?.profile, "steward-route", "the model's profile choice is overridden");
  assert.equal(child.model, "steward-model");
  const parent = f.daemon.db.getSessionById(child.parentSessionId)!;
  assert.equal(parent.conversationId, objective.originConversationId);
  assert.equal(parent.parentSessionId, null, "a root session, never a child");
  assert.notEqual(parent.sessionId, originalRoot.sessionId);
  assert.notEqual(parent.status, "archived");
});

// ---------------------------------------------------------------------------
// 10. heartbeat & cron wake lanes
// ---------------------------------------------------------------------------

test("heartbeat and cron wakes inject <open_objectives> gated by creator, policy, and delivery audience", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.cron.heartbeat = { ...cfg.cron.heartbeat, enabled: true, everySec: 3600, file: "HEARTBEAT.md", targetChannel: null, targetMedium: null };
  } });
  const { harness, raw, root } = f;
  await writeFile(join(root, "HEARTBEAT.md"), "Review open objectives.\n");
  harness.handlers.push((req) => req.lane === "heartbeat" || req.lane === "cron" ? "NO_REPLY" : undefined);
  await f.createObjective(owner, "OWNER_DM_GOAL renew passport");
  await f.createObjective(ownerInShared, "OWNER_SHARED_GOAL ship deck");
  await f.createObjective(guest, "GUEST_GOAL publish notes");
  const blockOf = (turn: { wakeContextBlocks: string[] }) => turn.wakeContextBlocks.find((block) => block.includes("<open_objectives>")) ?? "";

  const fireHeartbeat = async () => {
    const seen = harness.turns.filter(({ lane }) => lane === "heartbeat").length;
    raw.prepare("UPDATE builtin_schedules SET next_fire_at = ? WHERE id = 'builtin:heartbeat'").run(Date.now() - 1);
    (f.daemon.cron as unknown as { fireHeartbeat(): void }).fireHeartbeat();
    await until(() => harness.turns.filter(({ lane }) => lane === "heartbeat").length > seen, 5_000, "heartbeat turn");
    await until(() => f.daemon.cron.runningCount() === 0, 5_000, "heartbeat settled");
    return harness.turns.filter(({ lane }) => lane === "heartbeat").at(-1)!;
  };

  // Undelivered heartbeat: owner-configured, so it sees the owner's objectives, never a guest's.
  const internal = blockOf(await fireHeartbeat());
  assert.match(internal, /OWNER_DM_GOAL/);
  assert.match(internal, /OWNER_SHARED_GOAL/);
  assert.doesNotMatch(internal, /GUEST_GOAL/);

  // Announced to the shared channel: only objectives that originated there; a private DM goal never leaks.
  Object.assign(f.daemon.cfg.cron.heartbeat, { targetChannel: "C-shared", targetMedium: MEDIUM });
  const announced = blockOf(await fireHeartbeat());
  assert.match(announced, /OWNER_SHARED_GOAL/);
  assert.doesNotMatch(announced, /OWNER_DM_GOAL/);
  assert.doesNotMatch(announced, /GUEST_GOAL/);

  // A guest-created cron job sees only the guest's own objectives.
  const guestJob = f.daemon.cron.upsertJob({ name: "guest digest", scheduleKind: "every", scheduleExpr: "86400", payloadKind: "agentTurn",
    payloadText: "Digest", creatorPrincipal: { principal: guest, lane: "user" } });
  await f.daemon.cron.runNow(guestJob.id);
  const guestBlock = blockOf(harness.turns.filter(({ lane }) => lane === "cron").at(-1)!);
  assert.match(guestBlock, /GUEST_GOAL/);
  assert.doesNotMatch(guestBlock, /OWNER_DM_GOAL|OWNER_SHARED_GOAL/);

  // The same guest job announcing to another room discloses nothing from C-shared there.
  f.daemon.cron.upsertJob({ id: guestJob.id, deliveryMode: "announce", deliveryMedium: MEDIUM, deliveryChannel: "C-other" });
  await f.daemon.cron.runNow(guestJob.id);
  assert.equal(blockOf(harness.turns.filter(({ lane }) => lane === "cron").at(-1)!), "");

  // Policy: a job whose live policy withholds the objectives tool gets no objective context at all.
  f.daemon.cfg.toolPolicies = { ...f.daemon.cfg.toolPolicies, "no-objectives": { allow: ["lookup"] } };
  const narrow = f.daemon.cron.upsertJob({ name: "narrow", scheduleKind: "every", scheduleExpr: "86400", payloadKind: "agentTurn",
    payloadText: "Narrow", policyName: "no-objectives" });
  await f.daemon.cron.runNow(narrow.id);
  assert.equal(blockOf(harness.turns.filter(({ lane }) => lane === "cron").at(-1)!), "");
});

// ---------------------------------------------------------------------------
// 11. v0.0.20 / v0.0.21 snapshots upgrade additively and stay rollback-compatible
// ---------------------------------------------------------------------------

function columns(file: string, table: string): string[] {
  const probe = new DatabaseSync(file, { readOnly: true });
  try { return probe.prepare("SELECT name FROM pragma_table_info(?)").all(table).map(({ name }) => String(name)); }
  finally { probe.close(); }
}

const resilienceTables = ["turn_recovery", "turn_attempts", "turn_effects", "route_health", "recovery_work", "health_incidents",
  "pending_deliveries", "builtin_schedules"];

function assertResilienceInstalled(dbPath: string) {
  for (const table of resilienceTables) assert.ok(columns(dbPath, table).length > 0, `${table} installed`);
  for (const [table, added] of Object.entries(resilienceAdditiveColumns)) {
    for (const [column] of added) assert.ok(columns(dbPath, table).includes(column), `${table}.${column}`);
  }
}

test("v0.0.20 and v0.0.21 snapshots upgrade additively to v0.0.22 and older writers keep working after rollback", async (t) => {
  assert.equal(CURRENT_SCHEMA_VERSION, 1);
  const dir = await mkdtemp(join(tmpdir(), "ooda-resilience-schema-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  // v0.0.20: baseline schema only.
  const v20 = join(dir, "v20.db");
  const seed20 = new DatabaseSync(v20);
  try { seed20.exec(`${schema} PRAGMA user_version = 1;`); } finally { seed20.close(); }
  // v0.0.21: baseline + the objectives group.
  const v21 = join(dir, "v21.db");
  const seed21 = new DatabaseSync(v21);
  try {
    seed21.exec(schema);
    seed21.exec(objectivesAdditiveSchema);
    for (const [table, added] of Object.entries(objectiveAdditiveColumns)) {
      for (const [column, type] of added) seed21.exec(`ALTER TABLE ${table} ADD COLUMN ${column} ${type}`);
    }
    seed21.exec(objectiveDependentIndexes);
    seed21.exec("PRAGMA user_version = 1");
  } finally { seed21.close(); }

  for (const dbPath of [v20, v21]) {
    assert.equal(StateDb.inspectDatabase(dbPath).validOodaSchema, true, `${dbPath} valid before upgrade`);
    assert.deepEqual(columns(dbPath, "turn_recovery"), []);
    const db = new StateDb(dbPath);
    try {
      assert.equal(db.getSchemaVersion(), 1);
      db.ensureBuiltinSchedule("builtin:heartbeat", HOUR, Date.now());
      db.recordRouteFailure({ scopeKey: "endpoint:x", reason: "pool_unavailable", now: Date.now(), baseSec: 30, maxSec: 0 });
    } finally { db.close(); }
    assertResilienceInstalled(dbPath);
    assert.equal(StateDb.inspectDatabase(dbPath).validOodaSchema, true, `${dbPath} valid after upgrade`);

    // Roll back: an older binary writes rows using only the columns it knows; v0.0.22 still opens it cleanly.
    const old = new DatabaseSync(dbPath);
    try {
      assert.equal(old.prepare("PRAGMA user_version").get()?.user_version, 1);
      const now = Date.now();
      old.prepare(`INSERT INTO cron_jobs (id, name, enabled, schedule_kind, schedule_expr, timezone, payload_kind, payload_text,
          session_target, delivery_mode, created_at, updated_at, instance_id)
        VALUES ('legacy', 'Legacy', 1, 'every', '60', 'UTC', 'agentTurn', 'hi', 'isolated', 'none', ?, ?, 'legacy-1')`).run(now, now);
      old.prepare(`INSERT INTO cron_runs (id, job_id, job_instance_id, started_at, ended_at, status)
        VALUES ('legacy-run', 'legacy', 'legacy-1', ?, ?, 'ok')`).run(now, now);
    } finally { old.close(); }
    const reopened = new StateDb(dbPath);
    try {
      assert.equal(reopened.getCronJob("legacy")?.fallbacks, undefined, "NULL fallbacks_json inherits runtime.fallbacks");
      assert.equal(reopened.getCronRunClaimContext("legacy-run"), null);
      assert.equal(reopened.getRouteHealth("endpoint:x")?.failureCount, 1);
    } finally { reopened.close(); }
    assert.equal(StateDb.inspectDatabase(dbPath).validOodaSchema, true);
  }

  // A partially installed resilience group (a trace without its tables) is reported, never silently accepted.
  const partial = join(dir, "partial.db");
  const seedPartial = new DatabaseSync(partial);
  try {
    seedPartial.exec(schema);
    seedPartial.exec(resilienceAdditiveSchema.split("CREATE TABLE IF NOT EXISTS turn_attempts")[0]);
    seedPartial.exec("PRAGMA user_version = 1");
  } finally { seedPartial.close(); }
  assert.equal(StateDb.inspectDatabase(partial).validOodaSchema, false);
});

// ---------------------------------------------------------------------------
// 12. Fix Track B2 regression proofs
// ---------------------------------------------------------------------------

const retryForever = { enabled: true, baseDelaySec: 3600, maxDelaySec: 0, maxRetries: 0, maxAgeSec: 0 };
const mediums = (daemon: OodaDaemon) => (daemon as unknown as { mediums: Map<string, unknown> }).mediums;

test("B2: a confirmed mutation before a crash parks the turn at needs_review, never replays it, and tells the user and the owner", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.turnRetry = retryForever;
    cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
    cfg.runtime.healthAlerts = { enabled: true, failureThreshold: 0, notifyRecovery: false };
  } });
  const { harness } = f;
  harness.handlers.push(async (req, call) => {
    if (req.lane !== "user" || !req.prompt.includes("Close the ticket")) return undefined;
    await call("update_record", { id: "T-1" });
    return "Closed.";
  });
  await f.userTurn(owner, "Hi");

  harness.outage = true;
  const notice = await f.userTurn(ownerSecondDm, "Close the ticket");
  assert.equal(notice.retryScheduled, true);
  const eventId = notice.eventId!;
  harness.outage = false;

  // SIGKILL mid-replay: the dead incarnation had claimed the retry and its update_record effect was confirmed.
  const turnsBefore = harness.turns.length;
  await f.restart(() => {
    f.raw.prepare("UPDATE turn_recovery SET state = 'running', claim_owner = 'daemon:dead', next_at = NULL WHERE event_id = ?").run(eventId);
    const now = Date.now();
    f.raw.prepare(`INSERT INTO turn_attempts (attempt_id, event_id, ordinal, generation, runner, status, started_at)
      VALUES ('dead-attempt', ?, (SELECT COALESCE(MAX(ordinal), 0) + 1 FROM turn_attempts WHERE event_id = ?), 0, 'fixture-model', 'running', ?)`)
      .run(eventId, eventId, now);
    f.raw.prepare(`INSERT INTO turn_effects (event_id, operation_id, attempt_id, kind, target, state, created_at, updated_at)
      VALUES (?, 'tool:dead-attempt:call-x', 'dead-attempt', 'tool', 'update_record', 'confirmed', ?, ?)`).run(eventId, now, now);
    f.raw.prepare("UPDATE daemon_health SET clean_stop_at = NULL").run();
  });
  assert.deepEqual([f.daemon.db.getTurnRecovery(eventId)?.state, f.daemon.db.getTurnRecovery(eventId)?.reason], ["needs_review", "effect_barrier"]);

  // The user is told (fixed text, in their own conversation); the owner gets a zero-model review alert.
  const userNotice = await harness.waitDelivery(({ operationId }) => operationId === `turn:${eventId}:final`);
  assert.equal(userNotice.target.channelId, "D-owner-2");
  assert.match(userNotice.text, /may already have taken an action/);
  const ownerAlert = await harness.waitDelivery(({ operationId }) => operationId === `turn:${eventId}:needs_review`);
  assert.match(ownerAlert.text, /held a retried turn for review/);
  assert.doesNotMatch(ownerAlert.text, /Close the ticket/, "never echoes user text");

  // Never replayed: no inference, no second mutation, even far in the future and across another restart.
  await f.daemon.runDueTurnRecoveries(Date.now() + 10 * HOUR);
  await f.restart();
  await f.daemon.runDueTurnRecoveries(Date.now() + 10 * HOUR);
  await f.daemon.processDueDeliveries(Date.now() + 10 * HOUR);
  assert.equal(harness.turns.length, turnsBefore, "zero model calls for the parked turn");
  assert.deepEqual(harness.executed.filter((entry) => entry.startsWith("update_record")), []);
  assert.equal(harness.deliveries.filter(({ operationId }) => operationId === `turn:${eventId}:final`).length, 1);
  assert.equal(harness.deliveries.filter(({ operationId }) => operationId === `turn:${eventId}:needs_review`).length, 1);
  assert.equal(f.daemon.status().turnRecoveriesNeedingReview, 1);
});

test("B2: a single-route (fallbacks: []) durable retry survives a crash and enqueues its final reply atomically, even while the medium is away", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.fallbacks = [];
    cfg.runtime.turnRetry = retryForever;
    cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
    cfg.runtime.healthAlerts = { enabled: false, failureThreshold: 0, notifyRecovery: false };
  } });
  const { harness } = f;
  harness.handlers.push((req) => req.lane === "user" ? `answer to ${req.prompt}` : undefined);
  await f.userTurn(owner, "Hi");

  // Crash while the only route is down and the retry was mid-replay.
  harness.outage = true;
  const first = await f.userTurn(owner, "First question");
  assert.equal(first.retryScheduled, true);
  harness.outage = false;
  await f.restart(() => {
    f.raw.prepare("UPDATE turn_recovery SET state = 'running', claim_owner = 'daemon:dead', next_at = NULL WHERE event_id = ?").run(first.eventId!);
    f.raw.prepare("UPDATE daemon_health SET clean_stop_at = NULL").run();
  });
  const answered = await harness.waitDelivery(({ operationId }) => operationId === `turn:${first.eventId}:final`);
  assert.equal(answered.text, "answer to First question");
  await until(() => f.daemon.db.getPendingDelivery(`turn:${first.eventId}:final`)?.state === "delivered", 5_000, "first delivery");
  assert.equal(f.daemon.db.getTurnRecovery(first.eventId!)?.state, "settled");

  // The medium is temporarily unloaded when the retry answers: the turn still settles together with its outbox row.
  harness.outage = true;
  const second = await f.userTurn(owner, "Second question");
  assert.equal(second.retryScheduled, true);
  harness.outage = false;
  const medium = mediums(f.daemon).get(MEDIUM)!;
  mediums(f.daemon).delete(MEDIUM);
  await f.daemon.runDueTurnRecoveries(Date.now() + 2 * HOUR);
  const finalOp = `turn:${second.eventId}:final`;
  assert.equal(f.daemon.db.getTurnRecovery(second.eventId!)?.state, "settled");
  const planned = f.daemon.db.getPendingDelivery(finalOp)!;
  assert.ok(planned, "settled ⇒ the final reply is durably planned");
  assert.deepEqual([planned.medium, planned.target.channelId, (planned.payload as { text: string }).text],
    [MEDIUM, "D-owner", "answer to Second question"]);
  await f.daemon.processDueDeliveries(Date.now() + 2 * HOUR);
  assert.equal(f.daemon.db.getPendingDelivery(finalOp)?.state, "pending", "provably unsent while the medium is away: retried");
  assert.equal(f.daemon.db.getPendingDelivery(finalOp)?.lastError, "medium_unavailable");

  // Medium back: delivered exactly once, with no second inference.
  const turns = harness.turns.length;
  mediums(f.daemon).set(MEDIUM, medium);
  await f.daemon.processDueDeliveries(Date.now() + 4 * HOUR);
  assert.equal(f.daemon.db.getPendingDelivery(finalOp)?.state, "delivered");
  assert.equal(harness.deliveries.filter(({ operationId }) => operationId === finalOp).length, 1);
  assert.equal(harness.turns.length, turns);
});

test("B2: an ambiguous delivery throw on a non-idempotent medium records unknown and is never resent; bounds and kind routing hold", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.turnRetry = { enabled: true, baseDelaySec: 1, maxDelaySec: 0, maxRetries: 2, maxAgeSec: 0 };
    cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
    cfg.runtime.healthAlerts = { enabled: true, failureThreshold: 1, notifyRecovery: false };
  }, harness: (harness) => { harness.ownerDmMedium = true; } });
  const { harness } = f;
  await f.userTurn(owner, "Hi");
  const scope = "runner:fixture-model";
  const openOp = `health:${scope}:1:open`;

  // Non-idempotent medium: the post may have landed, so the outcome is `unknown` and it is never retried.
  harness.ambiguousDeliver = (text) => text.startsWith("OODA health alert");
  harness.outage = true;
  assert.equal((await f.userTurn(owner, "Fails")).retryScheduled, true);
  harness.outage = false;
  await until(() => f.daemon.db.getPendingDelivery(openOp)?.state === "unknown", 5_000, "unknown outcome");
  assert.equal(f.daemon.db.getOutboundIntent(openOp)?.status, "unknown");
  await f.daemon.processDueDeliveries(Date.now() + 10 * HOUR);
  await f.restart();
  await f.daemon.processDueDeliveries(Date.now() + 10 * HOUR);
  assert.equal(harness.deliveries.filter(({ operationId }) => operationId === openOp).length, 1, "never duplicated");
  assert.equal(f.daemon.status().unknownDeliveries, 1, "surfaced on authenticated status");

  // An idempotent medium may safely retry the same operation ID after an ambiguous throw.
  harness.idempotentDelivery = true;
  let failOnce = true;
  harness.ambiguousDeliver = (text) => text === "idempotent hello" && (failOnce ? !(failOnce = false) : false);
  const { sessionId } = f.daemon.db.getSessionByKey(sessionKeyOf(owner))!;
  const now = Date.now();
  f.daemon.db.enqueuePendingDelivery({ operationId: "b2:idempotent", sessionId, medium: MEDIUM, target: { channelId: "D-owner" },
    payload: { kind: "turn_final", text: "idempotent hello" }, now });
  await f.daemon.processDueDeliveries(now);
  assert.equal(f.daemon.db.getPendingDelivery("b2:idempotent")?.state, "pending");
  await f.daemon.processDueDeliveries(now + HOUR);
  assert.equal(f.daemon.db.getPendingDelivery("b2:idempotent")?.state, "delivered");
  assert.deepEqual(harness.deliveries.filter(({ text }) => text === "idempotent hello").map(({ operationId }) => operationId),
    ["b2:idempotent", "b2:idempotent"], "same logical operation; the medium dedupes it");

  // turnRetry.maxRetries bounds a permanently undeliverable row: it settles `failed` instead of looping forever.
  f.daemon.db.enqueuePendingDelivery({ operationId: "b2:ghost", sessionId, medium: "ghost-medium", target: { channelId: "X" },
    payload: { kind: "turn_final", text: "nowhere" }, now });
  for (let n = 1; n <= 4; n++) await f.daemon.processDueDeliveries(now + n * HOUR);
  const ghost = f.daemon.db.getPendingDelivery("b2:ghost")!;
  assert.deepEqual([ghost.state, ghost.attempts, ghost.lastError], ["failed", 3, "medium_unavailable"]);

  // Routing is by delivery kind, never by medium name: a real plugin medium called `owner-dm` keeps its replies.
  f.daemon.db.enqueuePendingDelivery({ operationId: "b2:plugin-owner-dm", sessionId, medium: "owner-dm", target: { channelId: "C-real" },
    payload: { kind: "turn_final", text: "reply for the owner-dm medium" }, now });
  await f.daemon.processDueDeliveries(now + 5 * HOUR);
  assert.deepEqual(harness.ownerDmDeliveries.map(({ target, text }) => [target.channelId, text]), [["C-real", "reply for the owner-dm medium"]]);
  assert.equal(harness.deliveries.some(({ text }) => text === "reply for the owner-dm medium"), false);
});

test("B2: an exact deny on a degraded MCP namespace boots cleanly and blocks the tool on rediscovery; a removed namespace retires quietly", async (t) => {
  const f = await fixture(t, {
    configure: (cfg) => {
      cfg.runtime.healthAlerts = { enabled: true, failureThreshold: 2, notifyRecovery: true };
      cfg.toolPolicies = { ...cfg.toolPolicies, limited: { allow: ["*"], deny: ["github__delete_repo"] } };
    },
    harness: (harness) => {
      harness.mcpDegraded = [
        { namespace: "github", error: "connect ECONNREFUSED", toolPrefix: "github__" },
        { namespace: "linear", error: "connect ECONNREFUSED", toolPrefix: "linear__" },
      ];
      harness.mcpStatuses = [{ namespace: "github", status: "unreachable" }, { namespace: "linear", status: "unreachable" }];
    },
  });
  const { harness } = f;
  // Booted: the exact deny names a tool the degraded namespace has not published yet.
  const policy = () => (f.daemon as unknown as { policyResolver(): import("../src/tool-policy.ts").ToolPolicyResolver }).policyResolver();
  assert.throws(() => policy().validateCatalog([]), /unknown tool in deny: github__delete_repo/, "only degraded-namespace tolerance made boot valid");
  await f.userTurn(owner, "Hi");
  f.daemon.tick();
  await harness.waitDelivery(({ operationId }) => operationId === "health:mcp:github:1:open");
  await harness.waitDelivery(({ operationId }) => operationId === "health:mcp:linear:1:open");

  // Rediscovery: github publishes its tools (healthy); linear is removed from config (absent from statuses).
  for (const name of ["github__list_issues", "github__delete_repo"]) {
    harness.api.registerTool({ name, label: name, description: name, parameters: { type: "object", properties: {} },
      async execute() { harness.executed.push(name); return { content: [{ type: "text", text: "ok" }] }; } });
  }
  harness.mcpDegraded = [];
  harness.mcpStatuses = [{ namespace: "github", status: "healthy" }];
  policy().validateCatalog([]);
  const allowed = policy().resolve(owner, "user", { policyName: "limited" }).allowed;
  assert.equal(allowed.has("github__list_issues"), true);
  assert.equal(allowed.has("github__delete_repo"), false, "the exact deny blocks the rediscovered tool");

  f.daemon.tick();
  await harness.waitDelivery(({ operationId }) => operationId === "health:mcp:github:1:recovered");
  await f.daemon.processDueDeliveries(Date.now() + HOUR);
  assert.deepEqual(f.daemon.db.listHealthIncidents({ scopeKey: "mcp:linear" }).map(({ state }) => state), ["closed"]);
  assert.equal(f.daemon.db.getPendingDelivery("health:mcp:linear:1:recovered"), null, "retired, not recovered: no alert");
  assert.equal(harness.deliveries.some(({ text }) => text.includes("mcp:linear recovered")), false);
  // A pending namespace is neither failure nor recovery.
  harness.mcpDegraded = [{ namespace: "github", error: "down", toolPrefix: "github__" }];
  harness.mcpStatuses = [{ namespace: "github", status: "unreachable" }];
  f.daemon.tick();
  f.daemon.tick();
  harness.mcpDegraded = [];
  harness.mcpStatuses = [{ namespace: "github", status: "pending" }];
  f.daemon.tick();
  assert.equal(f.daemon.db.listHealthIncidents({ scopeKey: "mcp:github" })[0]?.state, "open", "pending is not a recovery");
});

test("B2: with subagents.ledger.enabled false the Steward still claims and checks ledger-owned objectives", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    Object.assign(cfg.subagents.ledger, { enabled: true, sweepIntervalSec: 0, staleRunningSec: 0, remindCooldownSec: 60, maxRemindersPerRun: 0 });
    cfg.runtime.turnRetry.enabled = false;
    cfg.runtime.healthAlerts.enabled = false;
  } });
  const { harness } = f;
  harness.handlers.push((req) => {
    if (req.lane === "subagent") throw new Error("child crashed");
    if (req.sessionKey.startsWith("objective-steward:") || req.prompt.includes("Internal child completion:")) return "NO_REPLY";
    return undefined;
  });
  const out = await f.toolAs(owner, "spawn_orchestrator", { objective: "Renew the lease", context: "" });
  assert.ok(!out.isError, JSON.stringify(out.content));
  const { runId } = out.details as { runId: string };
  await until(() => f.daemon.db.getChildRun(runId)?.status === "failed", 5_000, "child failure");
  await until(() => f.daemon.subagents.pendingWakeCount === 0, 5_000, "completion wake");
  const objectiveId = f.daemon.db.getChildRun(runId)!.objectiveId!;
  f.due(objectiveId);
  assert.equal((await f.daemon.steward.sweep()).claimed, 0, "an enabled, unlimited ledger owns it");

  f.daemon.cfg.subagents.ledger.enabled = false;
  const stewardTurns = harness.turnsFor("objective-steward:").length;
  const sweep = await f.daemon.steward.sweep();
  assert.deepEqual([sweep.claimed, sweep.dispatched], [1, 1]);
  assert.equal(harness.turnsFor("objective-steward:").length, stewardTurns + 1);
  assert.equal(f.daemon.db.getRecoveryWork(LEDGER_REMINDER_WORK, runId)?.ownershipState, "released");
  assert.ok(f.daemon.db.getObjective(objectiveId)!.lastCheckedAt !== null, "the check was spent");
});

test("B2: background wakes are ACL-isolated: a creator-less custom job sees no owner objectives and an audience change isolates history", async (t) => {
  const f = await fixture(t);
  const { harness } = f;
  harness.handlers.push((req) => req.lane === "cron" ? `CRON_REPLY ${req.sessionKey}` : undefined);
  await f.createObjective(owner, "OWNER_SECRET_GOAL renew passport");
  const blockOf = (turn: { wakeContextBlocks: string[] }) => turn.wakeContextBlocks.find((block) => block.includes("<open_objectives>")) ?? "";
  const lastCron = () => harness.turns.filter(({ lane }) => lane === "cron").at(-1)!;

  // A custom heartbeat-style job with no creator (not builtin:heartbeat) attests nobody: no owner objectives.
  const anonymous = f.daemon.cron.upsertJob({ name: "custom heartbeat", scheduleKind: "every", scheduleExpr: "86400", payloadKind: "agentTurn",
    payloadText: "Review open objectives", sessionTarget: "main" });
  assert.equal(anonymous.creatorPrincipal, undefined);
  await f.daemon.cron.runNow(anonymous.id);
  assert.doesNotMatch(blockOf(lastCron()), /OWNER_SECRET_GOAL/);
  assert.equal(blockOf(lastCron()), "");

  // An owner (CLI) job keeps one main session per delivery audience: re-targeting it never carries the old history.
  const job = f.daemon.cron.upsertJob({ name: "digest", scheduleKind: "every", scheduleExpr: "86400", payloadKind: "agentTurn",
    payloadText: "Digest", sessionTarget: "main", deliveryMode: "announce", deliveryMedium: MEDIUM, deliveryChannel: "D-owner",
    creatorPrincipal: { principal: { medium: "cli", chatType: "direct" }, lane: "cli" } });
  await f.daemon.cron.runNow(job.id);
  const privateTurn = lastCron();
  await f.daemon.cron.runNow(job.id);
  assert.equal(lastCron().sessionKey, privateTurn.sessionKey, "same audience: same main session");
  assert.ok(lastCron().recentTexts.some((text) => text.startsWith("CRON_REPLY")), "same audience keeps its history");
  f.daemon.cron.upsertJob({ id: job.id, deliveryChannel: "C-shared" });
  await f.daemon.cron.runNow(job.id);
  const shared = lastCron();
  assert.notEqual(shared.sessionKey, privateTurn.sessionKey, "a new audience gets a new session");
  assert.equal(shared.recentTexts.some((text) => text.startsWith("CRON_REPLY")), false, "no private history leaks into the shared audience");
  assert.doesNotMatch(blockOf(shared), /OWNER_SECRET_GOAL/, "a DM objective never reaches a shared announcement");
});

test("B2: an effect-barrier-tripped Ledger reminder or Steward check is spent, never refunded as a fresh retry", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    Object.assign(cfg.subagents.ledger, { enabled: true, sweepIntervalSec: 0, staleRunningSec: 0, remindCooldownSec: 60, maxRemindersPerRun: 3 });
    cfg.runtime.turnRetry.enabled = false;
    cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
    cfg.runtime.healthAlerts.enabled = false;
    cfg.objectives.steward.minRecheckSec = 3600;
  } });
  const { harness } = f;
  const db = () => f.daemon.db;
  let mutateThenFail = true;
  harness.handlers.push(async (req, call) => {
    if (req.lane === "subagent") throw new Error("child crashed");
    if (req.prompt.includes("Internal child completion:")) return "NO_REPLY";
    const reminder = req.prompt.startsWith("Internal orchestrator ledger reminder.");
    const steward = req.sessionKey.startsWith("objective-steward:");
    if (!reminder && !steward) return undefined;
    if (mutateThenFail) {
      await call("update_record", { id: reminder ? "ledger" : "steward" });
      throw poolFailure();
    }
    return "NO_REPLY";
  });

  // Ledger: the reminder mutated, then the route failed. Spending it is the only safe outcome.
  const out = await f.toolAs(owner, "spawn_orchestrator", { objective: "File the taxes", context: "" });
  const { runId } = out.details as { runId: string };
  await until(() => db().getChildRun(runId)?.status === "failed", 5_000, "child failure");
  await until(() => f.daemon.subagents.pendingWakeCount === 0, 5_000, "completion wake");
  await f.daemon.subagents.sweepLedger();
  assert.deepEqual(harness.executed.filter((entry) => entry.startsWith("update_record")), ["update_record:ledger"]);
  const reminderWork = db().getRecoveryWork(LEDGER_REMINDER_WORK, runId)!;
  assert.equal(db().getChildRun(runId)?.remindCount, 1, "spent, not refunded");
  assert.deepEqual([reminderWork.infraNotBefore, reminderWork.infraDeferrals, reminderWork.claimToken], [null, 0, null]);
  const reminders = harness.turns.filter(({ prompt }) => prompt.startsWith("Internal orchestrator ledger reminder.")).length;
  await f.daemon.subagents.sweepLedger();
  assert.equal(harness.turns.filter(({ prompt }) => prompt.startsWith("Internal orchestrator ledger reminder.")).length, reminders,
    "no fresh reminder turn inside the cooldown");

  // Steward: same rule. The check is spent (backoff advances), no outage hold, no immediate re-run.
  const objectiveId = await f.createObjective(owner, "Steward barrier goal");
  f.due(objectiveId);
  const sweep = await f.daemon.steward.sweep();
  assert.equal(sweep.claimed, 1);
  assert.equal(sweep.deferred ?? 0, 0, "never refunded");
  assert.ok(harness.executed.includes("update_record:steward"));
  const work = db().getRecoveryWork(STEWARD_CHECK_WORK, objectiveId)!;
  assert.deepEqual([work.claimToken, work.infraNotBefore, work.infraDeferrals], [null, null, 0]);
  const checked = db().getObjective(objectiveId)!;
  assert.ok(checked.lastCheckedAt !== null && checked.nextCheckAt! > Date.now(), "backoff advanced");
  const stewardTurns = harness.turnsFor("objective-steward:").length;
  mutateThenFail = false;
  assert.equal((await f.daemon.steward.sweep()).claimed, 0, "not re-claimed as a fresh retry");
  assert.equal(harness.turnsFor("objective-steward:").length, stewardTurns);
});

// ---------------------------------------------------------------------------
// v0.0.22 Round 2 regressions
// ---------------------------------------------------------------------------

test("R2 P0 #1: a Ledger reminder that mutated before a clean shutdown is spent, never released back as due", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    Object.assign(cfg.subagents.ledger, { enabled: true, sweepIntervalSec: 0, staleRunningSec: 0, remindCooldownSec: 3600, maxRemindersPerRun: 3 });
    cfg.runtime.turnRetry.enabled = false;
    cfg.runtime.healthAlerts.enabled = false;
  } });
  const { harness } = f;
  let mutated = false;
  harness.handlers.push(async (req, call) => {
    if (req.lane === "subagent") throw new Error("child crashed");
    if (req.prompt.includes("Internal child completion:")) return "NO_REPLY";
    if (!req.prompt.startsWith("Internal orchestrator ledger reminder.")) return undefined;
    await call("update_record", { id: "ledger" });
    mutated = true;
    // Shutdown lands mid-turn, after the mutation: the runner returns an aborted result instead of throwing.
    await new Promise((resolve) => req.signal?.addEventListener("abort", resolve, { once: true }));
    return { aborted: true };
  });
  const out = await f.toolAs(owner, "spawn_orchestrator", { objective: "File the taxes", context: "" });
  const { runId } = out.details as { runId: string };
  await until(() => f.daemon.db.getChildRun(runId)?.status === "failed", 5_000, "child failure");
  await until(() => f.daemon.subagents.pendingWakeCount === 0, 5_000, "completion wake");
  void f.daemon.subagents.sweepLedger();
  await until(() => mutated, 5_000, "reminder mutation");
  await f.restart();
  const db = f.daemon.db;
  assert.equal(db.getChildRun(runId)?.remindCount, 1, "spent: the aborted reminder may already have acted");
  assert.equal(db.getRecoveryWork(LEDGER_REMINDER_WORK, runId)?.claimToken, null);
  const reminders = () => harness.turns.filter(({ prompt }) => prompt.startsWith("Internal orchestrator ledger reminder.")).length;
  const before = reminders();
  await f.daemon.subagents.sweepLedger();
  assert.equal(reminders(), before, "no fresh reminder turn after the restart");
  assert.deepEqual(harness.executed.filter((entry) => entry.startsWith("update_record")), ["update_record:ledger"]);
});

test("R2 P0 #4: the host fails a recovered namespace closed when an exact deny no longer names one of its tools", async (t) => {
  const f = await fixture(t, {
    configure: (cfg) => { cfg.toolPolicies = { ...cfg.toolPolicies, limited: { allow: ["*"], deny: ["github__delete_repo"] } }; },
    harness: (harness) => { harness.mcpDegraded = [{ namespace: "github", error: "connect ECONNREFUSED", toolPrefix: "github__" }]; },
  });
  const validate = (toolNames: string[]) =>
    f.harness.api.host.validateToolNamespace!({ namespace: "github", toolPrefix: "github__", toolNames });
  // An upgrade renamed the denied tool: exposing the namespace would silently bypass the exact deny.
  assert.throws(() => validate(["github__list_issues", "github__remove_repo"]), /unknown tool in deny: github__delete_repo/);
  // The denied tool is still there: the namespace may publish (and the deny keeps blocking it).
  validate(["github__list_issues", "github__delete_repo"]);
  // Other namespaces are unaffected by this deny.
  f.harness.api.host.validateToolNamespace!({ namespace: "linear", toolPrefix: "linear__", toolNames: ["linear__list"] });
});

test("R2 Fable P1-B: a route recovery wakes queued durable retries immediately instead of after their backoff", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.turnRetry = { enabled: true, baseDelaySec: 3600, maxDelaySec: 0, maxRetries: 0, maxAgeSec: 0 };
    cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
    cfg.runtime.healthAlerts.enabled = false;
  } });
  const { harness } = f;
  await f.userTurn(owner, "Hi");
  harness.outage = true;
  const waiting = await f.userTurn(ownerSecondDm, "Wait for me");
  assert.equal(waiting.retryScheduled, true);
  const eventId = waiting.eventId!;
  assert.ok(f.daemon.db.getTurnRecovery(eventId)!.nextAt! > Date.now() + 30 * MIN, "an hour of backoff");
  harness.outage = false;
  // Another session's turn probes the route and recovers it: the queued retry runs now, not in an hour.
  await f.userTurn(owner, "Anyone there?");
  // Well inside the 30 s liveness tick: only the recovery wake itself can deliver this fast.
  await until(() => harness.deliveries.some(({ operationId }) => operationId === `turn:${eventId}:final`), 5_000, "woken retry");
  const delivered = harness.deliveries.find(({ operationId }) => operationId === `turn:${eventId}:final`)!;
  assert.equal(delivered.target.channelId, "D-owner-2");
  assert.equal(f.daemon.db.getTurnRecovery(eventId)?.state, "settled");
});

test("R2 Astra P1 #3: a live turn that mutates and then hits an outage tells the user and the owner", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.turnRetry = retryForever;
    cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
    cfg.runtime.healthAlerts.enabled = false;
  } });
  const { harness } = f;
  harness.handlers.push(async (req, call) => {
    if (req.lane !== "user" || !req.prompt.includes("Close the ticket")) return undefined;
    await call("update_record", { id: "T-9" });
    throw poolFailure();
  });
  await f.userTurn(owner, "Hi");
  const failed = await f.userTurn(ownerSecondDm, "Close the ticket").then(() => undefined, (error: unknown) => error);
  assert.ok(failed instanceof Error, "never reported as a scheduled retry");
  const [parked] = f.daemon.db.listTurnRecoveries({ states: ["needs_review"] });
  assert.ok(parked, "parked at needs_review on the live attempt");
  const delivered = (operationId: string) => harness.deliveries.find((delivery) => delivery.operationId === operationId);
  await until(() => !!delivered(`turn:${parked.eventId}:final`) && !!delivered(`turn:${parked.eventId}:needs_review`), 5_000,
    "needs_review notices");
  const userNotice = delivered(`turn:${parked.eventId}:final`)!;
  assert.equal(userNotice.target.channelId, "D-owner-2");
  assert.match(userNotice.text, /may already have taken an action/);
  const ownerAlert = delivered(`turn:${parked.eventId}:needs_review`)!;
  assert.doesNotMatch(ownerAlert.text, /Close the ticket/, "never echoes user text");
  await f.daemon.runDueTurnRecoveries(Date.now() + 10 * HOUR);
  assert.deepEqual(harness.executed.filter((entry) => entry.startsWith("update_record")), ["update_record:T-9"], "never replayed");
});

test("R2 Astra P1 #4 / P2: an ambiguous idempotent send stays unknown across an adapter swap; expired rows never reach the adapter", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.turnRetry = { enabled: true, baseDelaySec: 1, maxDelaySec: 0, maxRetries: 5, maxAgeSec: 3600 };
    cfg.runtime.healthAlerts.enabled = false;
  } });
  const { harness } = f;
  const db = f.daemon.db;
  await f.userTurn(owner, "Hi");
  const { sessionId } = db.getSessionByKey(sessionKeyOf(owner))!;
  const sends = (text: string) => harness.deliveries.filter((delivery) => delivery.text === text).length;
  const now = Date.now();

  // An idempotent medium throws after the post may have landed: the intent is ambiguous (`unknown`), not `failed`.
  harness.idempotentDelivery = true;
  harness.ambiguousDeliver = (text) => text === "swap hello";
  db.enqueuePendingDelivery({ operationId: "r2:swap", sessionId, medium: MEDIUM, target: { channelId: "D-owner" },
    payload: { kind: "turn_final", text: "swap hello" }, now });
  await f.daemon.processDueDeliveries(now);
  assert.equal(db.getOutboundIntent("r2:swap")?.status, "unknown");
  // The medium is replaced by a non-idempotent adapter: the ambiguous send is parked, never resent.
  harness.idempotentDelivery = false;
  harness.ambiguousDeliver = undefined;
  await f.daemon.processDueDeliveries(now + 10 * MIN);
  await until(() => db.getPendingDelivery("r2:swap")?.state === "unknown", 5_000, "parked as unknown");
  assert.equal(sends("swap hello"), 1, "never duplicated through the non-idempotent adapter");

  // A delivery older than turnRetry.maxAgeSec is settled failed without invoking the adapter at all.
  db.enqueuePendingDelivery({ operationId: "r2:expired", sessionId, medium: MEDIUM, target: { channelId: "D-owner" },
    payload: { kind: "turn_final", text: "stale hello" }, now: now - 2 * HOUR });
  await f.daemon.processDueDeliveries(now);
  const expired = db.getPendingDelivery("r2:expired")!;
  assert.deepEqual([expired.state, expired.lastError], ["failed", "max_age"]);
  assert.equal(sends("stale hello"), 0);
});

test("R2 P2: persisted mcp:* incidents close quietly once the MCP plugin is gone", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.healthAlerts = { enabled: true, failureThreshold: 1, notifyRecovery: true };
  } });
  const db = f.daemon.db;
  // An incident persisted by an earlier incarnation that still had the MCP plugin loaded.
  db.recordHealthObservation({ scopeKey: "mcp:github", component: "mcp:github", ok: false, reason: "mcp_unreachable",
    failureThreshold: 1, now: Date.now() });
  assert.equal(db.listHealthIncidents({ openOnly: true }).length, 1);
  f.daemon.observeMcpHealth();
  assert.deepEqual(db.listHealthIncidents({ scopeKey: "mcp:github" }).map(({ state }) => state), ["closed"]);
  assert.equal(db.getPendingDelivery("health:mcp:github:1:recovered"), null, "retired, not recovered: no alert");
  assert.deepEqual(f.daemon.status().healthIncidents, []);
});

// ---------------------------------------------------------------------------
// v0.0.22 Round 3 regressions
// ---------------------------------------------------------------------------

test("R3 Astra P0 #1: a single-route Steward turn that mutates and then crashes is fenced durably, so boot consumes its claim", async (t) => {
  const configure = (cfg: OodaConfig) => {
    cfg.runtime.fallbacks = [];
    cfg.runtime.turnRetry.enabled = false;
    cfg.runtime.healthAlerts.enabled = false;
    cfg.objectives.steward.minRecheckSec = 3600;
  };
  const f = await fixture(t, { configure });
  let mutated = false;
  f.harness.handlers.push(async (req, call) => {
    if (!req.sessionKey.startsWith("objective-steward:")) return undefined;
    await call("update_record", { id: "steward" });
    mutated = true;
    // The process dies mid-turn: the turn never settles (only the test teardown's drain ends it).
    await new Promise((resolve) => req.signal?.addEventListener("abort", resolve, { once: true }));
    return { aborted: true };
  });
  const objectiveId = await f.createObjective(owner, "Steward crash goal");
  f.due(objectiveId);
  void f.daemon.steward.sweep().catch(() => {});
  await until(() => mutated, 5_000, "steward mutation");

  // SIGKILL: the durable state at this instant is exactly what the next incarnation boots from.
  const crashImage = join(f.root, "crash.db");
  f.raw.exec(`VACUUM INTO '${crashImage}'`);
  const image = new DatabaseSync(crashImage);
  const claimToken = image.prepare("SELECT claim_token FROM recovery_work WHERE kind = ? AND subject_id = ?")
    .get(STEWARD_CHECK_WORK, objectiveId)?.claim_token;
  assert.equal(typeof claimToken, "string", "the check was claimed by the crashed incarnation");
  const fenced = image.prepare(`SELECT e.event_id, e.target, e.state, r.state AS recovery_state, json_extract(r.admission_json, '$.background') AS background
    FROM turn_effects e JOIN turn_recovery r USING (event_id)
    JOIN ingress_dispatches d USING (event_id) WHERE d.recovery_meta_json IS NOT NULL`).all();
  image.close();
  // Recorded by the real engine for a single-route (fallbacks: []) Steward wake, linked to its recoveryMeta claim.
  assert.deepEqual(fenced.map(({ target, state, recovery_state: recovery, background }) => [target, state, recovery, background]),
    [["update_record", "confirmed", "running", 1]]);
  const stewardEvent = String(fenced[0].event_id);

  // A fresh incarnation boots from the crash image.
  const g = await fixture(t, { configure, beforeStart: ({ dbPath }) => copyFile(crashImage, dbPath) });
  const db = g.daemon.db;
  assert.deepEqual([db.getTurnRecovery(stewardEvent)?.state, db.getTurnRecovery(stewardEvent)?.reason], ["needs_review", "effect_barrier"]);
  assert.equal(db.getRecoveryWork(STEWARD_CHECK_WORK, objectiveId)?.claimToken, null, "consumed, not released back as due");
  assert.ok(db.getObjective(objectiveId)!.nextCheckAt! > Date.now() + 30 * MIN, "the next check is held out for review");
  assert.equal((await g.daemon.steward.sweep()).claimed, 0, "no fresh Steward check re-runs the mutation");
  assert.equal(g.harness.turnsFor("objective-steward:").length, 0);
  assert.deepEqual(g.harness.executed, []);
  // The owner hears (zero-model); a background wake never sends a user notice.
  await g.harness.waitDelivery(({ operationId }) => operationId === `turn:${stewardEvent}:needs_review`);
  assert.equal(db.getPendingDelivery(`turn:${stewardEvent}:final`), null);
});

test("R3 Astra P1 #10: a daemon drain after a confirmed tool mutation parks the turn at needs_review and sends both notices", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.turnRetry = retryForever;
    cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
    cfg.runtime.healthAlerts.enabled = false;
  } });
  const { harness } = f;
  let mutated = false;
  harness.handlers.push(async (req, call) => {
    if (req.lane !== "user" || !req.prompt.includes("Close the ticket")) return undefined;
    await call("update_record", { id: "T-10" });
    mutated = true;
    // The drain lands after the mutation was confirmed: the runner reports an aborted result.
    await new Promise((resolve) => req.signal?.addEventListener("abort", resolve, { once: true }));
    return { aborted: true };
  });
  await f.userTurn(owner, "Hi");
  const turn = f.userTurn(ownerSecondDm, "Close the ticket").then((result) => result, (error: unknown) => error);
  await until(() => mutated, 5_000, "confirmed mutation");
  const { sessionId } = f.daemon.db.getSessionByKey(sessionKeyOf(ownerSecondDm))!;
  assert.equal(await f.daemon.engine.abortForDrain(sessionId), true);
  await turn;
  const [row] = f.daemon.db.listTurnRecoveries({ sessionId });
  assert.deepEqual([row.state, row.reason], ["needs_review", "effect_barrier"], "held for review, never silently cancelled");
  assert.deepEqual(f.daemon.db.listTurnEffects(row.eventId).map(({ target, state }) => [target, state]), [["update_record", "confirmed"]]);
  const delivered = (operationId: string) => harness.deliveries.find((delivery) => delivery.operationId === operationId);
  await until(() => !!delivered(`turn:${row.eventId}:final`) && !!delivered(`turn:${row.eventId}:needs_review`), 5_000, "review notices");
  assert.equal(delivered(`turn:${row.eventId}:final`)!.target.channelId, "D-owner-2");
  assert.match(delivered(`turn:${row.eventId}:final`)!.text, /may already have taken an action/);
  await f.daemon.runDueTurnRecoveries(Date.now() + 10 * HOUR);
  assert.deepEqual(harness.executed.filter((entry) => entry.startsWith("update_record")), ["update_record:T-10"], "never replayed");
});

test("R3 Astra P1 #11: an ambiguous send from a non-idempotent adapter is never resent after a swap to an idempotent one", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.turnRetry = { enabled: true, baseDelaySec: 1, maxDelaySec: 0, maxRetries: 5, maxAgeSec: 3600 };
    cfg.runtime.healthAlerts.enabled = false;
  } });
  const { harness } = f;
  const db = f.daemon.db;
  await f.userTurn(owner, "Hi");
  const { sessionId } = db.getSessionByKey(sessionKeyOf(owner))!;
  const sends = (text: string) => harness.deliveries.filter((delivery) => delivery.text === text).length;
  const now = Date.now();
  const enqueue = (operationId: string, text: string) => db.enqueuePendingDelivery({ operationId, sessionId, medium: MEDIUM,
    target: { channelId: "D-owner" }, payload: { kind: "turn_final", text }, now });
  // A medium crash mid-send leaves the intent ambiguous and its outbox row back to pending (boot recovery).
  const crashMidSend = (operationId: string) => {
    f.raw.prepare("UPDATE outbound_intents SET status = 'unknown' WHERE operation_id = ?").run(operationId);
    f.raw.prepare("UPDATE pending_deliveries SET state = 'pending', next_at = ? WHERE operation_id = ?").run(now, operationId);
  };

  // A non-idempotent adapter's send may have landed (it cannot dedupe a repeat).
  harness.idempotentDelivery = false;
  harness.ambiguousDeliver = (text) => text === "plain hello";
  enqueue("r3:plain", "plain hello");
  await f.daemon.processDueDeliveries(now);
  assert.deepEqual([db.getOutboundIntent("r3:plain")?.status, db.getOutboundIntent("r3:plain")?.idempotentSend], ["unknown", false]);
  crashMidSend("r3:plain");
  // The medium is replaced by an idempotent adapter: it cannot dedupe a post it never made, so it must not resend.
  harness.idempotentDelivery = true;
  harness.ambiguousDeliver = undefined;
  await f.daemon.processDueDeliveries(now + 10 * MIN);
  await until(() => db.getPendingDelivery("r3:plain")?.state === "unknown", 5_000, "parked as unknown");
  assert.equal(sends("plain hello"), 1, "never duplicated through the swapped-in idempotent adapter");
  assert.equal(db.getOutboundIntent("r3:plain")?.status, "unknown");

  // Control: an ambiguity recorded by an idempotent adapter is safely resent under the same operation ID.
  harness.ambiguousDeliver = (text) => text === "dedupe hello" && sends("dedupe hello") === 1;
  enqueue("r3:dedupe", "dedupe hello");
  await f.daemon.processDueDeliveries(now);
  assert.deepEqual([db.getOutboundIntent("r3:dedupe")?.status, db.getOutboundIntent("r3:dedupe")?.idempotentSend], ["unknown", true]);
  await f.daemon.processDueDeliveries(now + 10 * MIN);
  await until(() => db.getPendingDelivery("r3:dedupe")?.state === "delivered", 5_000, "idempotent resend");
  assert.equal(db.getOutboundIntent("r3:dedupe")?.status, "committed");
  assert.deepEqual(harness.deliveries.filter(({ text }) => text === "dedupe hello").map(({ operationId }) => operationId),
    ["r3:dedupe", "r3:dedupe"], "the resend reuses the operation ID the platform dedupes on");
});
