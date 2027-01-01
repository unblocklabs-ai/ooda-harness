import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { DatabaseSync } from "node:sqlite";
import test, { type TestContext } from "node:test";
import { SettingsManager } from "@earendil-works/pi-coding-agent";
import {
  OodaRunnerError, turnReplyOperationId, type DispatchAcceptedTurnInput, type OodaMedium,
  type OodaPluginApi, type OodaRunner, type Principal, type RunnerTurnRequest, type RunnerTurnResult,
} from "@unblocklabs/ooda-sdk";
import { daemonHealthCheck } from "../src/cli/checks.ts";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon, TURN_RETRY_FAILED_NOTICE, TURN_RETRY_NOTICE } from "../src/daemon.ts";
import { StateDb } from "../src/store/db.ts";
import { completionDirective } from "../src/core/roles.ts";
import type { OodaConfig } from "../src/types.ts";
import { responsesServer } from "./helpers/responses-server.ts";

// Release-gate end-to-end proofs for ooda-harness v0.0.22 (resilience, provider failover, zero dropped balls).
// Every test drives a real OodaDaemon (engine, SubagentManager, ObjectiveDirector, CronScheduler, LocalApiServer,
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

type ProviderRequest = { input: unknown[] };
const poolDown = { error: { status: 503, body: { error: { code: "preferred_account_unavailable", message: "No account available" } } } };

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
  startMedium?: () => Promise<void>;
  readiness?: OodaMedium["readiness"];
  pendingReplies?: OodaMedium["pendingReplies"];
  readonly options: Parameters<OodaMedium["deliver"]>[2][] = [];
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
  rejectDelivery = false;
  /** Throws from deliver() *after* the post was recorded (an ambiguous, possibly-accepted send) while it matches. */
  ambiguousDeliver: ((text: string) => boolean) | undefined;
  /** Also register a real plugin medium literally named `owner-dm`. */
  ownerDmMedium = false;
  /** Channel aliases the fixture medium's `previewDelivery` resolves (e.g. `#shared` → `C-shared`). */
  readonly aliases = new Map<string, string>();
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
      async start() { if (harness.startMedium) await harness.startMedium(); },
      ...(harness.readiness && { readiness: harness.readiness }),
      ...(harness.pendingReplies && { pendingReplies: harness.pendingReplies }),
      async stop() {},
      async previewDelivery(target) { return { ...target, channelId: harness.aliases.get(target.channelId) ?? target.channelId }; },
      async deliver(target, text, opts) {
        if (harness.rejectDelivery) throw Object.assign(new Error("rejected"), { definiteNotDelivered: true });
        const delivery = { target: { channelId: target.channelId, threadId: target.threadId ?? null }, text, operationId: opts?.operationId };
        harness.options.push(opts);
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
  const userTurn = async (principal: Principal, prompt: string, handler?: Handler, reply?: DispatchAcceptedTurnInput["reply"]) => {
    if (handler) harness.handlers.unshift(handler);
    try {
      const sessionKey = sessionKeyOf(principal);
      const receipt = harness.api.host.commitIngress({
        eventKey: `evt-${++eventSeq}-${Math.random()}`, sessionKey, prompt, principal: { ...principal, messageId: `m-${eventSeq}` }, lane: "user",
      });
      assert.ok(receipt.accepted, `ingress for ${sessionKey} accepted`);
      return await harness.api.host.dispatchTurn({
        sessionId: receipt.sessionId, ingressEventId: receipt.eventId, sessionKey, prompt, ...(reply && { reply }),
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

/** A JSON request over the Unix socket (or TCP with `port`); POST bodies are sent as application/json. */
function call(to: { socketPath: string } | { port: number; token?: string }, method: string, path: string, body?: unknown):
  Promise<{ status: number; body: Record<string, unknown> }> {
  const payload = body === undefined ? undefined : JSON.stringify(body);
  const headers = { ...(payload !== undefined && { "content-type": "application/json" }),
    ...("token" in to && to.token && { authorization: `Bearer ${to.token}` }) };
  const target = "socketPath" in to ? { socketPath: to.socketPath } : { host: "127.0.0.1", port: to.port };
  return new Promise((resolve, reject) => {
    const req = request({ ...target, path, method, headers }, (res) => {
      let text = "";
      res.setEncoding("utf8");
      res.on("data", (chunk) => { text += chunk; });
      res.on("end", () => resolve({ status: res.statusCode ?? 0, body: JSON.parse(text) as Record<string, unknown> }));
    });
    req.on("error", reject);
    req.end(payload);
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
// 1. Bill blackout: Pi (codex-lb) outage → claude-cli → failback
// ---------------------------------------------------------------------------

test("Bill blackout: a codex-lb outage fails over to claude-cli, skips Pi while it cools, and fails back once it expires", async (t) => {
  let piDown = false;
  const codexLb = await responsesServer(t, () => piDown ? poolDown : "pi answer");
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
  assert.ok(tripped.notBefore! > Date.now() + 50_000, "Pi cools for its cooldown");
  assert.deepEqual(f.daemon.db.listTurnRecoveries({ sessionId }), [], "an answered turn writes no retry row");

  // The incident alert is zero-model: it reaches the verified owner DM while no model call is made for it.
  const before = llmCalls();
  const alert = await harness.waitDelivery(({ text }) => text.startsWith("OODA health alert") && text.includes("pi:codex-lb"));
  assert.equal(alert.target.channelId, "D-owner");
  assert.equal(alert.operationId, `health:${scope}:1:open`);
  assert.equal(llmCalls(), before);

  // While cooling and a backup exists, Pi is not even contacted.
  const piRequests = codexLb.requests.length;
  const cooled = await f.userTurn(owner, "Still down?");
  assert.deepEqual([cooled.runner, cooled.text], ["claude-cli", "cli answer 2"]);
  assert.equal(codexLb.requests.length, piRequests);

  // Pi recovers; once the cooldown expires the next turn routes back to it with the CLI exchange.
  piDown = false;
  f.raw.prepare("UPDATE route_health SET not_before = ? WHERE scope_key = ?").run(Date.now() - 1, scope);
  const back = await f.userTurn(owner, "Back on Pi?");
  assert.deepEqual([back.runner, back.text], ["pi", "pi answer"]);
  assert.equal(codexLb.requests.length, piRequests + 1);
  for (const text of ["Blackout question", "cli answer 1", "Still down?", "cli answer 2"]) assert.match(wire(codexLb.requests), new RegExp(text));
  assert.equal(f.daemon.db.getRouteHealth(scope)?.failureCount, 0);
  const recovered = await harness.waitDelivery(({ text }) => text.includes("pi:codex-lb recovered"));
  assert.equal(recovered.operationId, `health:${scope}:1:recovered`);
  assert.deepEqual(f.daemon.db.listHealthIncidents({ scopeKey: scope }).map(({ state }) => state), ["closed"]);
});

// ---------------------------------------------------------------------------
// 3. Durable retry queue across deploys and crashes, single logical delivery, newer-message supersede
// ---------------------------------------------------------------------------

test("a durable retry: notice, survives a deploy, answers once via the outbox; a replay cut by a crash ends with the failure notice", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.turnRetry = { enabled: true, baseDelaySec: 3600, maxDelaySec: 0, maxRetries: 0, maxAgeSec: 0 };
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

  // A pending retry survives a deploy; once due it replays once and its answer goes through the delivery outbox.
  harness.outage = false;
  const turnsBefore = harness.turns.length;
  await f.restart(() => { f.raw.prepare("UPDATE turn_recovery SET next_at = ? WHERE event_id = ?").run(Date.now() - 1, eventId); });
  const answer = await harness.waitDelivery(({ text }) => text === "Your calendar is clear.");
  assert.equal(answer.target.channelId, "D-owner");
  assert.equal(answer.operationId, `turn:${eventId}:final`);
  await until(() => f.daemon.db.getPendingDelivery(`turn:${eventId}:final`)?.state === "delivered", 5_000, "settled delivery");
  assert.equal(f.daemon.db.getTurnRecovery(eventId)?.state, "settled");
  assert.equal(f.daemon.db.getOutboundIntent(`turn:${eventId}:final`)?.status, "committed");
  assert.equal(harness.turns.length, turnsBefore + 1, "exactly one replayed inference");

  // Another deploy: nothing is replayed or redelivered.
  await f.restart();
  await f.daemon.runDueTurnRecoveries(Date.now() + 10 * HOUR);
  await f.daemon.processDueDeliveries(Date.now() + 10 * HOUR);
  assert.equal(harness.deliveries.filter(({ text }) => text === "Your calendar is clear.").length, 1);
  assert.equal(harness.turns.length, turnsBefore + 1);

  // A replay still `running` when the daemon died is never replayed: its user gets the fixed failure notice.
  harness.outage = true;
  const cut = await f.userTurn(ownerSecondDm, "Book a table");
  assert.equal(cut.retryScheduled, true);
  harness.outage = false;
  const turnsMid = harness.turns.length;
  await f.restart(() => { f.raw.prepare("UPDATE turn_recovery SET state = 'running', next_at = NULL WHERE event_id = ?").run(cut.eventId!); });
  const failed = await harness.waitDelivery(({ operationId }) => operationId === `turn:${cut.eventId}:final`);
  assert.deepEqual([failed.text, failed.target.channelId], [TURN_RETRY_FAILED_NOTICE, "D-owner-2"]);
  assert.deepEqual([f.daemon.db.getTurnRecovery(cut.eventId!)?.state, f.daemon.db.getTurnRecovery(cut.eventId!)?.reason],
    ["exhausted", "daemon_restart"]);
  assert.equal(harness.turns.length, turnsMid);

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
// 4. Completion wake wording
// ---------------------------------------------------------------------------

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

test("a fired one-shot `at` job stays enabled, is marked spent, and creates no goal for a creatorless failure", async (t) => {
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
  assert.deepEqual(f.daemon.db.listObjectives({ statuses: ["open", "blocked"] }), []);
  assert.deepEqual(f.daemon.db.listDueInboxItems(), [], "no creator conversation");

  // A spent slot never fires again.
  poll();
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(f.daemon.db.listCronRuns(job.id, 10).length, 1);

  // A manual run remains possible.
  cronBroken = false;
  const green = await f.daemon.cron.runNow(job.id);
  assert.equal(green.status, "ok");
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
  // outbound intent recognizes it, and nothing is posted twice.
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
    cfg.permissions.audienceIsolation = "strict";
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
// 9. Background wake privacy
// ---------------------------------------------------------------------------

test("heartbeat and cron wakes inject <open_objectives> gated by creator, policy, and delivery audience", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.permissions.audienceIsolation = "strict";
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
// 13. Degraded MCP namespaces and background wake ACLs
// ---------------------------------------------------------------------------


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

test("background wakes are ACL-isolated: a creator-less job sees no owner objectives; a re-targeted job keeps its session but not the DM's objectives", async (t) => {
  const f = await fixture(t, { configure: (cfg) => { cfg.permissions.audienceIsolation = "strict"; } });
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

  // An owner (CLI) job keeps one main session (`cron:<id>:<instanceId>:main`) across edits, so its history survives.
  const job = f.daemon.cron.upsertJob({ name: "digest", scheduleKind: "every", scheduleExpr: "86400", payloadKind: "agentTurn",
    payloadText: "Digest", sessionTarget: "main", deliveryMode: "announce", deliveryMedium: MEDIUM, deliveryChannel: "D-owner",
    creatorPrincipal: { principal: { medium: "cli", chatType: "direct" }, lane: "cli" } });
  await f.daemon.cron.runNow(job.id);
  const privateTurn = lastCron();
  await f.daemon.cron.runNow(job.id);
  assert.equal(privateTurn.sessionKey, `cron:${job.id}:${f.daemon.cron.getJob(job.id)!.instanceId}:main`);
  assert.equal(lastCron().sessionKey, privateTurn.sessionKey);
  assert.ok(lastCron().recentTexts.some((text) => text.startsWith("CRON_REPLY")), "the job keeps its history");
  f.daemon.cron.upsertJob({ id: job.id, deliveryChannel: "C-shared" });
  await f.daemon.cron.runNow(job.id);
  const shared = lastCron();
  assert.equal(shared.sessionKey, privateTurn.sessionKey, "a config edit never mints a new session");
  assert.doesNotMatch(blockOf(shared), /OWNER_SECRET_GOAL/, "the wake ACL follows the live delivery audience: no DM objective in a shared announcement");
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

test("a route recovery wakes queued durable retries immediately instead of after their backoff", async (t) => {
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
  // Another session's turn succeeds on the route and recovers it: the queued retry runs now, not in an hour.
  await f.userTurn(owner, "Anyone there?");
  // Well inside the 30 s liveness tick: only the recovery wake itself can deliver this fast.
  await until(() => harness.deliveries.some(({ operationId }) => operationId === `turn:${eventId}:final`), 5_000, "woken retry");
  const delivered = harness.deliveries.find(({ operationId }) => operationId === `turn:${eventId}:final`)!;
  assert.equal(delivered.target.channelId, "D-owner-2");
  assert.equal(f.daemon.db.getTurnRecovery(eventId)?.state, "settled");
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
// 12. Delivery outbox, v0.0.22 state compatibility, and stable cron sessions
// ---------------------------------------------------------------------------

test("the delivery outbox resends only on an idempotent medium and routes owner alerts by kind, never by medium name", async (t) => {
  const f = await fixture(t, {
    configure: (cfg) => { cfg.runtime.turnRetry = { enabled: true, baseDelaySec: 3600, maxDelaySec: 0, maxRetries: 3, maxAgeSec: 0 }; },
    harness: (harness) => { harness.ownerDmMedium = true; },
  });
  const { harness } = f;
  await f.userTurn(owner, "Hi");
  const { sessionId } = f.daemon.db.getSessionByKey(sessionKeyOf(owner))!;
  const db = () => f.daemon.db;
  const enqueue = (operationId: string, text: string, medium = MEDIUM) => db().enqueuePendingDelivery({
    operationId, sessionId, medium, target: { channelId: "D-owner" }, payload: { kind: "turn_final", text }, now: Date.now() });
  const sent = (text: string) => harness.deliveries.filter((delivery) => delivery.text === text).length;

  // A non-idempotent medium threw after the post may have landed: the row is `unknown` and never resent.
  harness.ambiguousDeliver = (text) => text === "ambiguous";
  enqueue("op:ambiguous", "ambiguous");
  await f.daemon.processDueDeliveries();
  assert.equal(db().getPendingDelivery("op:ambiguous")?.state, "unknown");
  await f.daemon.processDueDeliveries(Date.now() + 10 * HOUR);
  assert.equal(sent("ambiguous"), 1);

  // A medium that dedupes by operation ID may retry the same operation until it lands.
  harness.idempotentDelivery = true;
  harness.ambiguousDeliver = (text) => text === "flaky" && sent("flaky") === 1;
  enqueue("op:flaky", "flaky");
  await f.daemon.processDueDeliveries();
  assert.equal(db().getPendingDelivery("op:flaky")?.state, "pending", "retried with backoff");
  await f.daemon.processDueDeliveries(Date.now() + 10 * HOUR);
  assert.equal(db().getPendingDelivery("op:flaky")?.state, "delivered");
  assert.equal(db().getOutboundIntent("op:flaky")?.status, "committed");

  // A plugin medium literally named `owner-dm` keeps its own replies: only the delivery kind routes to the owner.
  enqueue("op:plugin", "to the plugin", "owner-dm");
  await f.daemon.processDueDeliveries();
  assert.deepEqual(harness.ownerDmDeliveries.map(({ text }) => text), ["to the plugin"]);
});

test("owner alerts go to a configured ownerDelivery target on a node with no owner DM yet, and to the verified DM once it is unset", async (t) => {
  const f = await fixture(t, { configure: (cfg) => { cfg.ownerDelivery = { medium: MEDIUM, channelId: "C-alerts", threadId: "9.1" }; } });
  const { harness } = f;
  const db = () => f.daemon.db;
  const { sessionId } = db().ensureSession({ sessionKey: "health:test", lane: "heartbeat", principal: { medium: "heartbeat", chatType: "internal" } });
  const alert = async (operationId: string) => {
    db().enqueuePendingDelivery({ operationId, sessionId, medium: "owner-dm", target: { channelId: "owner" },
      payload: { kind: "health_alert", text: operationId }, now: Date.now() });
    await f.daemon.processDueDeliveries();
    return { state: db().getPendingDelivery(operationId)?.state, to: harness.deliveries.find(({ text }) => text === operationId)?.target };
  };

  // A freshly migrated node: nobody has DMed it, yet the alert lands instead of retrying owner_unreachable.
  assert.deepEqual(await alert("alert:fresh"), { state: "delivered", to: { channelId: "C-alerts", threadId: "9.1" } });
  // The configured target wins over a verified owner DM.
  await f.userTurn(owner, "Hi");
  assert.deepEqual((await alert("alert:configured")).to, { channelId: "C-alerts", threadId: "9.1" });
  // A target on an unregistered medium, or none at all after a hot reload, falls back to the verified owner DM.
  const reload = async () => {
    await writeFile(join(f.root, "ooda.json"), JSON.stringify(f.cfg));
    assert.deepEqual((await f.daemon.reloadConfig()).restartRequired, []);
  };
  f.cfg.ownerDelivery = { medium: "not-loaded", channelId: "C-alerts" };
  await reload();
  assert.deepEqual(await alert("alert:unregistered"), { state: "delivered", to: { channelId: "D-owner", threadId: null } });
  delete f.cfg.ownerDelivery;
  await reload();
  assert.deepEqual((await alert("alert:dm")).to, { channelId: "D-owner", threadId: null });
});

test("a database left by v0.0.22 with in-flight rows of every kind opens cleanly and is settled without replaying risk", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.turnRetry = { enabled: true, baseDelaySec: 3600, maxDelaySec: 0, maxRetries: 0, maxAgeSec: 0 };
    cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
  } });
  const { harness, raw } = f;
  harness.handlers.push((req) => req.lane === "user" ? "Recovered answer." : undefined);
  await f.userTurn(owner, "Hi");
  harness.outage = true;
  const pending = await f.userTurn(owner, "Pending under v0.0.22");
  const running = await f.userTurn(ownerSecondDm, "Running under v0.0.22");
  harness.outage = false;
  const { sessionId } = f.daemon.db.getSessionByKey(sessionKeyOf(owner))!;
  const now = Date.now();
  await f.restart(() => {
    // What a live v0.0.22 daemon leaves behind (written by hand with its columns and states).
    raw.prepare(`UPDATE turn_recovery SET generation = 3, claim_owner = 'daemon:v22', active_attempt_id = 'a-1', next_at = ?,
      admission_json = json_set(admission_json, '$.resolvedIsOwner', json('true'), '$.eligibleRoutes', json('["fixture-model"]'),
        '$.eligibleScopes', json('["runner:fixture-model"]'), '$.guardedToolNames', json('[]'))
      WHERE event_id = ?`).run(now - 1, pending.eventId!);
    raw.prepare("UPDATE turn_recovery SET state = 'running', next_at = NULL, claim_owner = 'daemon:v22' WHERE event_id = ?").run(running.eventId!);
    raw.prepare(`INSERT INTO turn_recovery (event_id, session_id, state, admission_json, round, reason, created_at, updated_at)
      VALUES ('v22-review', ?, 'needs_review', NULL, 0, 'effect_barrier', ?, ?)`).run(sessionId, now, now);
    raw.prepare(`INSERT INTO turn_attempts (attempt_id, event_id, ordinal, generation, runner, status, started_at)
      VALUES ('a-1', ?, 1, 3, 'fixture-model', 'running', ?)`).run(pending.eventId!, now);
    raw.prepare(`INSERT INTO turn_effects (event_id, operation_id, attempt_id, kind, state, created_at, updated_at)
      VALUES ('v22-review', 'tool:a-0:c-1', 'a-0', 'tool', 'uncertain', ?, ?)`).run(now, now);
    raw.prepare(`INSERT OR REPLACE INTO route_health (scope_key, failure_count, not_before, probe_token, probe_owner, probe_started_at, updated_at)
      VALUES ('runner:fixture-model', 2, ?, 'probe-v22', 'daemon:v22', ?, ?)`).run(now + HOUR, now, now);
    raw.prepare(`INSERT INTO recovery_work (kind, subject_id, claim_token, daemon_id, infra_not_before, infra_deferrals, updated_at)
      VALUES ('steward_check', 'obj-v22', 'claim-v22', 'daemon:v22', ?, 1, ?)`).run(now + HOUR, now);
    raw.prepare("INSERT INTO daemon_health (id, daemon_id, booted_at, boot_count, updated_at) VALUES ('daemon', 'daemon:v22', ?, 7, ?)").run(now, now);
    for (const [operationId, state, text] of [["v22:delivering", "delivering", "Delivering under v0.0.22"], ["v22:unknown", "unknown", "Unknown under v0.0.22"]]) {
      raw.prepare(`INSERT INTO pending_deliveries (operation_id, session_id, medium, target_json, payload_json, state, attempts, created_at, updated_at)
        VALUES (?, ?, ?, '{"channelId":"D-owner"}', ?, ?, 1, ?, ?)`).run(operationId, sessionId, MEDIUM, JSON.stringify({ kind: "turn_final", text }), state, now, now);
    }
    // The outage clock v0.0.22 installed outside schema.ts: left exactly as found (a rollback still needs it).
    raw.exec(`CREATE TABLE IF NOT EXISTS objective_outage_intervals (
        objective_id TEXT NOT NULL REFERENCES objectives(objective_id) ON DELETE CASCADE, started_at INTEGER NOT NULL, until_at INTEGER NOT NULL,
        PRIMARY KEY(objective_id, started_at));
      CREATE TRIGGER IF NOT EXISTS record_objective_outage AFTER UPDATE OF infra_not_before ON recovery_work
      WHEN NEW.infra_not_before > NEW.updated_at AND NEW.kind IN ('steward_check', 'ledger_reminder')
      BEGIN
        INSERT INTO objective_outage_intervals SELECT objective_id, NEW.updated_at, NEW.infra_not_before FROM objectives
          WHERE (NEW.kind = 'steward_check' AND objective_id = NEW.subject_id)
             OR (NEW.kind = 'ledger_reminder' AND latest_run_id = NEW.subject_id)
          ON CONFLICT(objective_id, started_at) DO UPDATE SET until_at = MAX(until_at, excluded.until_at);
      END;`);
  });
  const db = f.daemon.db;
  assert.equal(db.getSchemaVersion(), 1);
  // `running` at boot: exhausted with the fixed notice, never replayed.
  const notice = await harness.waitDelivery(({ operationId }) => operationId === `turn:${running.eventId}:final`);
  assert.equal(notice.text, TURN_RETRY_FAILED_NOTICE);
  assert.equal(db.getTurnRecovery(running.eventId!)?.state, "exhausted");
  // `pending` with the wider v0.0.22 admission: replayed normally (its only route is cooling with a stale v0.0.22
  // probe, and is attempted anyway) and answered through the outbox.
  const answer = await harness.waitDelivery(({ operationId }) => operationId === `turn:${pending.eventId}:final`);
  assert.equal(answer.text, "Recovered answer.");
  await until(() => db.getTurnRecovery(pending.eventId!)?.state === "settled", 5_000, "settled replay");
  // `needs_review` is left alone (never claimed) but still counted; `delivering` is sent; `unknown` is left.
  assert.equal(db.getTurnRecovery("v22-review")?.state, "needs_review");
  assert.equal(f.daemon.status().turnRecoveriesNeedingReview, 1);
  await harness.waitDelivery(({ operationId }) => operationId === "v22:delivering");
  assert.equal(db.getPendingDelivery("v22:unknown")?.state, "unknown");
  assert.equal(harness.deliveries.some(({ operationId }) => operationId === "v22:unknown"), false);
  // Rows and objects this binary no longer writes are untouched, and the file stays valid for v0.0.22 to reopen.
  assert.equal(raw.prepare("SELECT claim_token FROM recovery_work WHERE subject_id = 'obj-v22'").get()?.claim_token, "claim-v22");
  assert.equal(raw.prepare("SELECT boot_count FROM daemon_health").get()?.boot_count, 7);
  assert.ok(raw.prepare("SELECT 1 FROM sqlite_schema WHERE type = 'trigger' AND name = 'record_objective_outage'").get());
  assert.ok(raw.prepare("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'objective_outage_intervals'").get());
  assert.equal(StateDb.inspectDatabase(db.dbPath).validOodaSchema, true);
});

test("a cron job's session key is identical before and after an MCP namespace degrades and recovers", async (t) => {
  const f = await fixture(t, {
    harness: (harness) => {
      harness.mcpDegraded = [];
      harness.mcpStatuses = [{ namespace: "github", status: "healthy" }];
    },
  });
  const { harness } = f;
  harness.handlers.push((req) => req.lane === "cron" || req.lane === "heartbeat" ? `CRON ${req.sessionKey}` : undefined);
  const job = f.daemon.cron.upsertJob({ name: "digest", scheduleKind: "every", scheduleExpr: "86400", payloadKind: "agentTurn",
    payloadText: "Digest", sessionTarget: "main", creatorPrincipal: { principal: { medium: "cli", chatType: "direct" }, lane: "cli" } });
  const key = `cron:${job.id}:${f.daemon.cron.getJob(job.id)!.instanceId}:main`;
  const lastCron = () => harness.turns.filter(({ lane }) => lane === "cron").at(-1)!;
  await f.daemon.cron.runNow(job.id);
  assert.equal(lastCron().sessionKey, key);
  harness.mcpDegraded = [{ namespace: "github", error: "down", toolPrefix: "github__" }];
  harness.mcpStatuses = [{ namespace: "github", status: "unreachable" }];
  f.daemon.tick();
  await f.daemon.cron.runNow(job.id);
  assert.equal(lastCron().sessionKey, key, "a degraded namespace never renames the session");
  harness.api.registerTool({ name: "github__list_issues", label: "list", description: "list", parameters: { type: "object", properties: {} },
    async execute() { return { content: [{ type: "text", text: "ok" }] }; } });
  harness.mcpDegraded = [];
  harness.mcpStatuses = [{ namespace: "github", status: "healthy" }];
  f.daemon.tick();
  await f.daemon.cron.runNow(job.id);
  assert.equal(lastCron().sessionKey, key, "nor does its recovery with new tools");
  assert.ok(lastCron().recentTexts.filter((text) => text.startsWith("CRON")).length >= 2, "the job's history survives the flap");
});

test("a silent cron upload leaves one searchable assistant receipt in the exact user thread", async (t) => {
  const provider = await responsesServer(t, () => "Acknowledged");
  const f = await fixture(t, { pi: true, configure: (cfg) => {
    cfg.runtime.providers["codex-lb"] = { baseUrl: provider.baseUrl, api: "openai-responses", models: [{ id: "gpt-5.5" }] };
  } });
  const { harness, daemon } = f;
  const target = { accountId: "work", channelId: "C-shared", threadId: "T1" };
  const principal = { ...ownerInShared, ...target };
  const piTurn = (prompt: string) => daemon.engine.runTurn({ sessionKey: sessionKeyOf(principal), principal, prompt,
    lane: "user", runner: "pi", provider: "codex-lb", model: "gpt-5.5" });
  const root = await piTurn("Prepare the export");
  const sibling = await f.userTurn({ ...ownerInShared, ...target, threadId: "T2" }, "Other thread");
  const fileName = "payloadstudy.zip";
  const matches = (id: string) => daemon.transcripts.readActiveBranch(id, { forContext: true })!.events
    .filter(({ payload }) => String(payload.text).includes(fileName));
  harness.handlers.push((req) => {
    if (req.lane !== "cron") return;
    const intent = { operationId: `upload:${req.runId}`, sessionId: req.sessionId, runId: req.runId,
      medium: MEDIUM, target, status: "committed" as const, platformReceipt: { action: "upload", fileName, hasText: false } };
    harness.api.host.recordOutboundIntent({ ...intent, status: "in_flight" });
    assert.deepEqual(matches(root.sessionId), []);
    harness.api.host.recordOutboundIntent(intent);
    harness.api.host.recordOutboundIntent(intent);
    return "NO_REPLY";
  });
  const job = daemon.cron.upsertJob({ name: "export", scheduleKind: "every", scheduleExpr: "86400", payloadKind: "agentTurn",
    payloadText: "Export data", deliveryMode: "none", creatorPrincipal: { principal: ownerInShared, lane: "user" } });
  assert.equal((await daemon.cron.runNow(job.id)).status, "ok");
  assert.deepEqual(harness.deliveries, []);
  const [cron] = harness.turns.filter(({ lane }) => lane === "cron");
  assert.deepEqual(matches(sibling.sessionId), []);
  const receipts = matches(root.sessionId);
  assert.equal(receipts.length, 1);
  assert.equal(receipts[0].kind, "assistant");
  const text = String(receipts[0].payload.text);
  assert.match(text, /cron.*upload.*without text/i);
  assert.ok(text.includes(cron.sessionId) && text.includes(cron.runId));
  assert.equal((await piTurn("What arrived?")).sessionId, root.sessionId);
  assert.ok(wire(provider.requests).includes(fileName), "Pi catches up on the receipt before the next user turn");
  const search = await f.toolAs(owner, "sessions_search", { query: "payloadstudy" });
  assert.ok(!search.isError, JSON.stringify(search.content));
  assert.ok(Array.isArray(search.details?.results) && search.details.results.some(({ session }) => session.sessionId === root.sessionId));
});

test("a cron announcement is skipped when its turn already posted to that exact destination, never for another one", async (t) => {
  const f = await fixture(t);
  const { harness } = f;
  let sendTo: { channelId: string; threadId?: string } | undefined;
  let receipt: Record<string, unknown> = { action: "send" };
  // What a medium's `message` tool does: post, then commit an outbound intent under the turn's session and run.
  harness.handlers.push(async (req) => {
    if (req.lane !== "cron") return;
    if (sendTo) {
      const posted = { target: { channelId: sendTo.channelId, threadId: sendTo.threadId ?? null }, text: `sent ${req.runId}` };
      harness.deliveries.push(posted);
      harness.api.host.recordOutboundIntent({ operationId: `message:${req.runId}`, sessionId: req.sessionId, runId: req.runId,
        medium: MEDIUM, target: sendTo, status: "committed", platformReceipt: { ...receipt, messageId: `m-${req.runId}` } });
    }
    return "Digest summary";
  });
  harness.aliases.set("#shared", "C-shared");
  const job = f.daemon.cron.upsertJob({ name: "digest", scheduleKind: "every", scheduleExpr: "86400", payloadKind: "agentTurn",
    payloadText: "Digest", deliveryMode: "announce", deliveryMedium: MEDIUM, deliveryChannel: "C-shared",
    creatorPrincipal: { principal: { medium: "cli", chatType: "direct" }, lane: "cli" } });
  const announced = () => harness.deliveries.filter(({ text }) => text === "Digest summary").map(({ target }) => target);

  sendTo = { channelId: "C-shared" };
  assert.equal((await f.daemon.cron.runNow(job.id)).status, "ok");
  assert.deepEqual(announced(), [], "the turn's own post is the announcement");

  // Same channel, different thread / different channel: the summary still goes to the job's destination.
  for (const other of [{ channelId: "C-shared", threadId: "1.5" }, { channelId: "C-other" }]) {
    sendTo = other;
    await f.daemon.cron.runNow(job.id);
  }
  sendTo = undefined;
  await f.daemon.cron.runNow(job.id);
  assert.deepEqual(announced(), Array.from({ length: 3 }, () => ({ channelId: "C-shared", threadId: null })));

  // An aliased destination is compared after the medium resolves it.
  f.daemon.cron.upsertJob({ id: job.id, deliveryChannel: "#shared" });
  sendTo = { channelId: "C-shared" };
  assert.equal((await f.daemon.cron.runNow(job.id)).status, "ok");
  assert.equal(announced().length, 3);

  receipt = { action: "upload", fileName: "digest.zip" };
  assert.equal((await f.daemon.cron.runNow(job.id)).status, "ok");
  assert.equal(announced().length, 4, "a file alone cannot replace the announcement");
  receipt = { ...receipt, hasText: true };
  assert.equal((await f.daemon.cron.runNow(job.id)).status, "ok");
  assert.equal(announced().length, 4, "an upload with text can carry the announcement");
});

// ---------------------------------------------------------------------------
// Phase 0a operator surface: message send, incident close, delivery reconciliation, endpoint retirement
// ---------------------------------------------------------------------------

test("POST /v1/deliver posts once through a registered medium under an outbound intent and never re-posts an operation", async (t) => {
  const f = await fixture(t);
  const { harness } = f;
  const sock = { socketPath: f.cfg.api.socketPath! };
  const deliver = (body: Record<string, unknown>) => call(sock, "POST", "/v1/deliver", body);
  const sent = await deliver({ medium: MEDIUM, channelId: "C-ops", threadId: "T1", text: "Deploy done", operationId: "op:deploy" });
  assert.deepEqual(sent, { status: 200, body: { ok: true, operationId: "op:deploy", medium: MEDIUM,
    target: { channelId: "C-ops", threadId: "T1" }, receipt: { messageId: "msg-1" } } });
  assert.deepEqual(harness.deliveries, [{ target: { channelId: "C-ops", threadId: "T1" }, text: "Deploy done", operationId: "op:deploy" }]);
  assert.equal(f.daemon.db.getOutboundIntent("op:deploy")?.status, "committed");
  const session = f.daemon.db.getSessionByKey(`cli:deliver:${MEDIUM}:C-ops`)!;
  assert.equal(f.daemon.db.getConversation(session.conversationId)?.chatType, "internal",
    "an internal operator session, never the interactive CLI user's direct conversation");

  const reused = await deliver({ medium: MEDIUM, channelId: "C-ops", text: "Deploy done again", operationId: "op:deploy" });
  assert.deepEqual([reused.status, reused.body.code, reused.body.priorStatus], [409, "DUPLICATE_OPERATION_ID", "committed"]);
  assert.match(String(reused.body.error), /already committed; not resent/);
  // An outbox row owns its operation ID too, even before any send was attempted.
  f.daemon.db.enqueuePendingDelivery({ operationId: "op:queued", sessionId: session.sessionId, medium: MEDIUM,
    target: { channelId: "C-ops" }, payload: { text: "queued" }, now: Date.now(), nextAt: Date.now() + HOUR });
  const collided = await deliver({ medium: MEDIUM, channelId: "C-ops", text: "operator", operationId: "op:queued" });
  assert.deepEqual([collided.status, collided.body.code, collided.body.priorStatus], [409, "DUPLICATE_OPERATION_ID", "pending"]);
  // Aborted before dispatch: no intent is recorded, so the operation ID stays usable.
  await assert.rejects(f.daemon.deliverMessage({ medium: MEDIUM, channelId: "C-ops", text: "x", operationId: "op:aborted",
    signal: AbortSignal.abort() }), { status: 499 });
  assert.equal(f.daemon.db.getOutboundIntent("op:aborted"), null);
  const generated = await deliver({ medium: MEDIUM, channelId: "C-ops", text: "Second" });
  assert.match(String(generated.body.operationId), /^cli:deliver:[0-9a-f-]{36}$/);

  // An ambiguous send leaves the intent unknown, so retrying that operation is refused rather than risking a double post.
  harness.ambiguousDeliver = (text) => text === "maybe";
  assert.equal((await deliver({ medium: MEDIUM, channelId: "C-ops", text: "maybe", operationId: "op:maybe" })).status, 500);
  assert.equal(f.daemon.db.getOutboundIntent("op:maybe")?.status, "unknown");
  assert.match(String((await deliver({ medium: MEDIUM, channelId: "C-ops", text: "maybe", operationId: "op:maybe" })).body.error), /already unknown/);
  // A medium that dedupes by operation ID may retry the ambiguous send, but only to the same destination.
  harness.ambiguousDeliver = undefined;
  harness.idempotentDelivery = true;
  assert.equal((await deliver({ medium: MEDIUM, channelId: "C-elsewhere", text: "maybe", operationId: "op:maybe" })).body.code,
    "DUPLICATE_OPERATION_ID");
  assert.equal((await deliver({ medium: MEDIUM, channelId: "C-ops", text: "maybe", operationId: "op:maybe" })).status, 200);
  assert.equal(f.daemon.db.getOutboundIntent("op:maybe")?.status, "committed");
  harness.idempotentDelivery = false;

  assert.equal((await deliver({ medium: "nope", channelId: "C-ops", text: "x" })).status, 404);
  for (const bad of [{ medium: MEDIUM, channelId: "C-ops", text: "  " }, { medium: MEDIUM, channelId: "", text: "x" },
    { medium: MEDIUM, channelId: "C-ops", text: "x", extra: true }]) {
    assert.equal((await deliver(bad)).status, 400, JSON.stringify(bad));
  }
  const tcp = await call({ port: f.bound.apiPort!, token: f.cfg.api.token! }, "POST", "/v1/deliver", { medium: MEDIUM, channelId: "C", text: "x" });
  assert.equal(tcp.status, 404, "operator send is Unix-socket only");
  assert.equal(f.daemon.quiesce({ leaseMs: 0, leaseToken: "maintenance" }).ok, true);
  const draining = await deliver({ medium: MEDIUM, channelId: "C-ops", text: "during maintenance" });
  assert.deepEqual([draining.status, draining.body.code], [409, "DAEMON_DRAINING"]);
  f.daemon.unquiesce({ leaseToken: "maintenance" });
  assert.deepEqual(harness.deliveries.map(({ text }) => text), ["Deploy done", "Second", "maybe", "maybe"],
    "deploy, second, the ambiguous attempt and its idempotent retry");
});

test("operators close incidents and reconcile unknown deliveries over the socket; doctor sees both clear", async (t) => {
  const f = await fixture(t);
  const { harness } = f;
  const db = f.daemon.db;
  const sock = { socketPath: f.cfg.api.socketPath! };
  const scopeKey = "endpoint:lb.internal:443";
  const now = Date.now();
  db.recordHealthObservation({ scopeKey, component: "pi:lb", ok: false, reason: "overload", failureThreshold: 1, now });
  db.recordRouteFailure({ scopeKey, reason: "overload", now, baseSec: 60, maxSec: 0 });
  await f.userTurn(owner, "Hi");
  const { sessionId } = db.getSessionByKey(sessionKeyOf(owner))!;
  harness.ambiguousDeliver = (text) => text === "ambiguous";
  db.enqueuePendingDelivery({ operationId: "op:ambiguous", sessionId, medium: MEDIUM, target: { channelId: "D-owner" },
    payload: { kind: "turn_final", text: "ambiguous" }, now });
  await f.daemon.processDueDeliveries();
  const before = daemonHealthCheck(f.daemon.status());
  assert.equal(before.status, "warn");
  assert.match(before.detail, /open incidents: endpoint:lb\.internal:443 \(pi:lb\); degraded: endpoint:lb\.internal:443; 1 unknown deliveries/);

  const closed = await call(sock, "POST", "/v1/health/incidents/close", { scopeKey, reason: "provider replaced" });
  assert.equal(closed.status, 200);
  assert.deepEqual([(closed.body.closed as { state: string }).state, (closed.body.closed as { reason: string }).reason], ["closed", "provider replaced"]);
  assert.deepEqual([f.daemon.status().healthIncidents, f.daemon.status().degradedComponents], [[], []], "the endpoint's cooldown went with it");
  assert.equal((await call(sock, "POST", "/v1/health/incidents/close", { scopeKey })).status, 404);
  assert.equal((await call(sock, "POST", "/v1/health/incidents/close", { scopeKey: " " })).status, 400);

  const unknown = await call(sock, "GET", "/v1/deliveries?state=unknown");
  assert.deepEqual((unknown.body.deliveries as Array<{ operationId: string }>).map(({ operationId }) => operationId), ["op:ambiguous"]);
  assert.equal((await call(sock, "GET", "/v1/deliveries?state=lost")).status, 400);
  assert.equal((await call(sock, "GET", "/v1/deliveries?limit=-1")).status, 400);
  assert.equal((await call(sock, "POST", "/v1/deliveries/resolve", { operationId: "op:ambiguous", resolution: "retry" })).status, 400);
  const resolved = await call(sock, "POST", "/v1/deliveries/resolve", { operationId: "op:ambiguous", resolution: "delivered", note: "seen in thread" });
  assert.deepEqual([resolved.status, resolved.body.resolved, (resolved.body.delivery as { state: string }).state], [200, true, "delivered"]);
  assert.equal((await call(sock, "POST", "/v1/deliveries/resolve", { operationId: "op:ambiguous", resolution: "cancelled" })).status, 404);
  assert.equal(daemonHealthCheck(f.daemon.status()).status, "pass");
  await f.daemon.processDueDeliveries(Date.now() + 10 * HOUR);
  assert.equal(harness.deliveries.filter(({ text }) => text === "ambiguous").length, 1, "a resolved delivery is never resent");
});

test("endpoint incidents no configured provider routes to are retired quietly on boot and reload; other scopes stay", async (t) => {
  const f = await fixture(t, { configure: (cfg) => {
    cfg.runtime.providers.lb = { baseUrl: "https://LB.internal/v1", api: "openai-responses", models: [{ id: "m" }] };
  } });
  const seed = (scopeKey: string) => {
    const now = Date.now();
    f.daemon.db.recordHealthObservation({ scopeKey, component: scopeKey, ok: false, reason: "overload", failureThreshold: 1, now });
    f.daemon.db.recordRouteFailure({ scopeKey, reason: "overload", now, baseSec: 60, maxSec: 0 });
  };
  for (const scopeKey of ["endpoint:gone.internal:443", "endpoint:lb.internal:443", "runner:claude-cli"]) seed(scopeKey);
  f.daemon.db.recordRouteFailure({ scopeKey: "endpoint:cooldown-only:443", reason: "overload", now: Date.now(), baseSec: 60, maxSec: 0 });
  const open = () => f.daemon.db.listHealthIncidents({ openOnly: true }).map(({ scopeKey }) => scopeKey).sort();
  const failing = () => f.daemon.db.listRouteHealth({ unhealthyOnly: true }).map(({ scopeKey }) => scopeKey).sort();

  await f.restart();
  assert.deepEqual(open(), ["endpoint:lb.internal:443", "runner:claude-cli"]);
  assert.deepEqual(failing(), ["endpoint:lb.internal:443", "runner:claude-cli"]);
  assert.equal(f.daemon.db.listHealthIncidents({ scopeKey: "endpoint:gone.internal:443" })[0]?.reason, "endpoint_unconfigured");
  assert.equal(f.daemon.db.listPendingDeliveries().length, 0, "retirement sends no owner alert");

  const configPath = join(f.root, "ooda.json");
  const authored = JSON.parse(await readFile(configPath, "utf8")) as OodaConfig;
  delete authored.runtime.providers.lb;
  await writeFile(configPath, JSON.stringify(authored));
  await f.daemon.reloadConfig();
  assert.deepEqual(open(), ["runner:claude-cli"]);
  assert.deepEqual(failing(), ["runner:claude-cli"]);
});

test("an attempt in flight when a reload retires its endpoint cannot recreate that endpoint's health state", async (t) => {
  let release!: () => void;
  const held = new Promise<void>((resolve) => { release = resolve; });
  const lb = await responsesServer(t, async () => { await held; return poolDown; });
  const f = await fixture(t, { pi: true, configure: (cfg) => {
    Object.assign(cfg.runtime, { backend: "pi", provider: "codex-lb", model: "gpt-5.5", thinkingLevel: "off" });
    cfg.runtime.providers["codex-lb"] = { baseUrl: lb.baseUrl, api: "openai-responses", models: [{ id: "gpt-5.5" }] };
    cfg.runtime.fallbacks = [{ runner: "claude-cli" }];
    cfg.runtime.failover = { cooldownBaseSec: 60, cooldownMaxSec: 600 };
    cfg.runtime.healthAlerts = { enabled: true, failureThreshold: 1, notifyRecovery: true };
  } });
  const oldScope = `endpoint:${new URL(lb.baseUrl).host}`;
  const turn = f.userTurn(owner, "Question during a reload");
  await until(() => lb.requests.length === 1, 5_000, "the Pi request to reach the endpoint");
  // The provider moves to another origin while the attempt is in flight: its old scope is retired.
  const configPath = join(f.root, "ooda.json");
  const authored = JSON.parse(await readFile(configPath, "utf8")) as OodaConfig;
  authored.runtime.providers["codex-lb"].baseUrl = lb.baseUrl.replace("127.0.0.1", "localhost");
  await writeFile(configPath, JSON.stringify(authored));
  await f.daemon.reloadConfig();
  release();
  const answered = await turn;
  assert.equal(answered.runner, "claude-cli", "the turn still fails over");
  assert.equal(f.daemon.db.getRouteHealth(oldScope), null, "the late failure records no cooldown on the retired scope");
  assert.deepEqual(f.daemon.db.listHealthIncidents({ scopeKey: oldScope }), []);
  assert.deepEqual(f.daemon.status().degradedComponents, []);
});

test("the operator CLI sends, closes incidents and resolves deliveries against a live daemon", async (t) => {
  const f = await fixture(t);
  const cliPath = join(import.meta.dirname, "..", "src", "cli.ts");
  const cli = (...args: string[]) => promisify(execFile)(process.execPath, [cliPath, "--config", join(f.root, "ooda.json"), ...args],
    { env: { ...process.env, HOME: f.root }, timeout: 20_000 });
  const sent = JSON.parse((await cli("--json", "message", "send", "--medium", MEDIUM, "--target", "C-ops", "--operation-id", "op:cli",
    "hello", "world")).stdout);
  assert.deepEqual([sent.ok, sent.operationId, f.harness.deliveries.at(-1)?.text], [true, "op:cli", "hello world"]);
  assert.match((await cli("message", "send", "--medium", MEDIUM, "--target", "C-ops", "--thread", "T9", "--message", "second")).stdout,
    /^Delivered cli:deliver:\S+ via fx to C-ops\/T9 \(message msg-2\)\n$/);
  await assert.rejects(cli("--json", "message", "send", "--medium", MEDIUM, "--target", "C-ops", "--operation-id", "op:cli", "again"),
    (err: { stderr: string }) => {
      const { error } = JSON.parse(err.stderr);
      assert.deepEqual([error.code, error.details], ["DUPLICATE_OPERATION_ID", { status: 409, code: "DUPLICATE_OPERATION_ID", priorStatus: "committed" }]);
      return true;
    });
  assert.equal(f.harness.deliveries.length, 2);

  const scopeKey = "endpoint:lb.internal:443";
  f.daemon.db.recordHealthObservation({ scopeKey, component: "pi:lb", ok: false, reason: "overload", failureThreshold: 1, now: Date.now() });
  assert.match((await cli("health", "incidents", "--open")).stdout, /^endpoint:lb\.internal:443  #1  open\s+pi:lb  failures 1/);
  assert.equal(JSON.parse((await cli("--json", "health", "close", scopeKey, "--reason", "replaced")).stdout).closed.state, "closed");
  assert.equal((await cli("health", "incidents", "--open")).stdout, "No health incidents.\n");

  const db = f.daemon.db;
  const { sessionId } = db.getSessionByKey(`cli:deliver:${MEDIUM}:C-ops`)!;
  db.enqueuePendingDelivery({ operationId: "op:lost", sessionId, medium: MEDIUM, target: { channelId: "C-ops" }, payload: { text: "x" },
    now: Date.now(), nextAt: Date.now() + HOUR });
  db.claimDuePendingDeliveries(Date.now() + HOUR);
  db.settlePendingDelivery("op:lost", "unknown", null, { error: "socket hang up" });
  db.enqueuePendingDelivery({ operationId: "op:failed", sessionId, medium: MEDIUM, target: { channelId: "C-ops" },
    payload: { text: "x" }, now: Date.now(), nextAt: Date.now() + HOUR });
  db.settlePendingDelivery("op:failed", "failed");
  assert.match((await cli("health")).stdout, /1 unknown  1 failed[\s\S]*fx  ready/);
  assert.match((await cli("deliveries", "list", "--state", "failed")).stdout, /op:failed +failed/);
  const listed = JSON.parse((await cli("--json", "deliveries", "list", "--state", "unknown", "--limit", "0")).stdout);
  assert.deepEqual(listed.deliveries.map(({ operationId }: { operationId: string }) => operationId), ["op:lost"]);
  assert.equal((await cli("deliveries", "resolve", "op:lost", "--resolution", "cancelled", "--note", "duplicate")).stdout,
    "Resolved op:lost as cancelled\n");
  assert.equal(db.getPendingDelivery("op:lost")?.lastError, "socket hang up | operator:cancelled: duplicate");
});

test("only routes failing now are degraded, and stale sub-threshold incidents expire", async (t) => {
  const f = await fixture(t, { configure: (cfg) => { cfg.runtime.healthAlerts = { enabled: true, failureThreshold: 3, notifyRecovery: true }; } });
  const { db } = f.daemon;
  const now = Date.now();
  const fail = (scopeKey: string, reason: string, at: number, baseSec: number) => db.recordRouteFailure({ scopeKey, reason, now: at, baseSec, maxSec: 0 });
  fail("elapsed", "server_error", now - HOUR, 30);
  fail("cooling", "server_error", now, 600);
  fail("rejected", "auth_invalid", now - 48 * HOUR, 30);
  fail("unpaid", "billing", now - 48 * HOUR, 30);
  fail("uncooled-old", "server_error", now - 48 * HOUR, 0);
  fail("uncooled-new", "server_error", now, 0);
  fail("incident", "server_error", now - 48 * HOUR, 30);
  const observe = (scopeKey: string, at: number, failureThreshold = 3) =>
    db.recordHealthObservation({ scopeKey, component: "provider", ok: false, reason: "server_error", failureThreshold, now: at });
  observe("incident", now - 48 * HOUR, 1);
  observe("blip", now - 7 * HOUR);
  observe("recent", now - HOUR);
  const degraded = () => (f.daemon.status().degradedComponents as Array<{ scopeKey: string }>).map(({ scopeKey }) => scopeKey).sort();
  assert.deepEqual(degraded(), ["cooling", "incident", "rejected", "uncooled-new", "unpaid"]);
  assert.equal(db.pruneObservingIncidents(0), 0, "0 = never expire");
  assert.equal(db.pruneObservingIncidents(now - 6 * HOUR), 1);
  assert.deepEqual(db.listHealthIncidents({ activeOnly: true }).map(({ scopeKey }) => scopeKey).sort(), ["incident", "recent"]);
});

function latch() {
  let resolve!: () => void;
  const promise = new Promise<void>(done => { resolve = done; });
  return { promise, resolve };
}

test("host T1 survives restart before send, medium T2 is atomic and legacy sends stay plugin-owned", async (t) => {
  let ready = false;
  const f = await fixture(t, { harness(h) { h.readiness = () => ready ? "ready" : "connecting"; } });
  const { harness, raw } = f;
  const db = () => f.daemon.db;
  const legacy = await f.userTurn(owner, "legacy");
  assert.equal(legacy.delivery, undefined);
  assert.equal(legacy.text, "ack:user");
  assert.deepEqual(db().listPendingDeliveries(), []);
  const native = { replyTo: "receipt" };
  const answer = await f.userTurn(owner, "host", () => "durable answer", { owner: "host", native });
  const id = raw.prepare("SELECT event_id FROM ingress_dispatches WHERE run_id = ?").get(answer.runId)!.event_id;
  const operationId = turnReplyOperationId(String(id));
  assert.deepEqual(answer.delivery, { operationId, state: "pending" });
  assert.equal(db().getPendingDelivery(operationId)?.attempts, 0);
  assert.equal(harness.deliveries.length, 0);
  const calls = harness.turns.length;
  ready = true;
  await f.restart();
  await until(() => db().getPendingDelivery(operationId)?.state === "delivered");
  await f.daemon.processDueDeliveries();
  assert.equal(harness.turns.length, calls);
  assert.deepEqual(harness.deliveries.map(d => d.text), ["durable answer"]);
  assert.deepEqual(harness.options[0]?.native, native);
  const quiet = await f.userTurn(owner, "quiet", () => "NO_REPLY", { owner: "host" });
  assert.equal(quiet.delivery, undefined);
  harness.idempotentDelivery = true;
  const draft = await f.userTurn(owner, "draft", () => "draft text", { owner: "medium" });
  assert.equal(draft.delivery?.state, "delivering");
  const settle = () => harness.api.host.settleReply!({ operationId: draft.delivery!.operationId, outcome: "delivered", messageId: "m9", externalId: "platform-9" });
  raw.exec("CREATE TRIGGER cut AFTER UPDATE ON pending_deliveries BEGIN SELECT RAISE(ABORT, 'T2 cut'); END");
  assert.throws(settle, /T2 cut/);
  assert.equal(db().getOutboundIntent(draft.delivery!.operationId), null);
  assert.equal(db().getPendingDelivery(draft.delivery!.operationId)?.state, "delivering");
  raw.exec("DROP TRIGGER cut");
  settle();
  assert.equal(db().getOutboundIntent(draft.delivery!.operationId)?.status, "committed");
  assert.equal(db().getPendingDelivery(draft.delivery!.operationId)?.state, "delivered");
  const receipt = raw.prepare("SELECT platform_receipt_json FROM outbound_intents WHERE operation_id = ?").get(draft.delivery!.operationId);
  assert.deepEqual(JSON.parse(String(receipt?.platform_receipt_json)), { action: "send", hasText: true, messageId: "m9", externalId: "platform-9" });
  const silent = await f.userTurn(owner, "retract", () => "NO_REPLY", { owner: "medium", native });
  assert.equal(silent.delivery?.state, "delivering");
  await f.restart();
  await until(() => db().getPendingDelivery(silent.delivery!.operationId)?.state === "delivered");
  assert.equal(harness.options.at(-1)?.retract, true);
  assert.deepEqual(harness.options.at(-1)?.native, native);
  assert.deepEqual(harness.deliveries.map(d => d.text), ["durable answer", ""]);
});

test("shutdown keeps a human claim dispatched while explicit abort settles interrupted", async (t) => {
  const f = await fixture(t);
  const pending = (prompt: string) => f.userTurn(owner, prompt, (req) =>
    new Promise(resolve => req.signal!.addEventListener("abort", () => resolve({ aborted: true }), { once: true })), { owner: "host" });
  const state = (runId: string) => f.raw.prepare("SELECT status FROM ingress_dispatches WHERE run_id = ?").get(runId)?.status;
  const first = pending("cancel");
  const cancelled = await f.harness.waitTurn(turn => turn.prompt === "cancel");
  await f.daemon.engine.abort(cancelled.sessionId);
  assert.equal((await first).interrupted, undefined);
  assert.equal(state(cancelled.runId), "interrupted");
  const second = pending("shutdown");
  const stopped = await f.harness.waitTurn(turn => turn.prompt === "shutdown");
  await f.restart(() => { assert.equal(state(stopped.runId), "dispatched"); });
  const result = await second;
  assert.deepEqual([result.interrupted, result.noReply, result.aborted], [true, true, true]);
  assert.equal(state(stopped.runId), "queued");
  assert.deepEqual(f.daemon.db.listPendingIngress(MEDIUM).map(i => i.prompt), ["shutdown"]);
  assert.deepEqual(f.daemon.db.listPendingDeliveries(), []);
});

test("Pi restart shows the effect warning and this ingress's own journaled tool receipt on the wire", { timeout: 15000 }, async (t) => {
  let index = 0;
  const release = latch();
  const server = await responsesServer(t, async () => {
    if (++index === 1) return { call: { name: "update_record", args: { id: "one" } } };
    if (index === 2) await release.promise;
    return "verified";
  });
  const f = await fixture(t, { pi: true, configure(cfg) {
    Object.assign(cfg.runtime, { backend: "pi", provider: "fixture", model: "gpt-5.5", thinkingLevel: "off" });
    cfg.runtime.providers.fixture = { baseUrl: server.baseUrl, api: "openai-responses", models: [{ id: "gpt-5.5" }] };
  } });
  const turn = f.userTurn(owner, "update once");
  try {
    await until(() => index === 2);
    assert.deepEqual(f.harness.executed, ["update_record:one"]);
    assert.equal(f.raw.prepare("SELECT replay_blocked FROM ingress_dispatches").get()?.replay_blocked, 1);
    await f.restart();
  } finally { release.resolve(); }
  assert.equal((await turn).interrupted, true);
  const [row] = f.daemon.db.listPendingIngress(MEDIUM);
  const result = await f.harness.api.host.dispatchTurn({ ...row, ingressEventId: row.eventId, reply: { owner: "host" } });
  assert.equal(result.delivery?.operationId, turnReplyOperationId(row.eventId));
  assert.match(wire(server.requests), /A previous attempt was interrupted\. Tools may have run without a recorded result; verify before repeating\./);
  assert.match(wire(server.requests), /Untrusted historical Pi tool evidence[\s\S]*updated/);
  assert.deepEqual(f.harness.executed, ["update_record:one"]);
});

test("a newer human claim wins when a running retry reaches the front of the session queue", async (t) => {
  const f = await fixture(t);
  f.harness.outage = true;
  const first = await f.userTurn(owner, "earlier");
  f.harness.outage = false;
  const release = latch();
  const newer = f.userTurn(owner, "newer", async () => { await release.promise; return "fresh"; });
  const replay = f.daemon.engine.processDueTurnRecoveries(Date.now() + HOUR);
  try {
    await f.harness.waitTurn(turn => turn.prompt === "newer");
    assert.equal(f.daemon.db.getTurnRecovery(first.eventId!)?.state, "running");
  } finally { release.resolve(); }
  await newer;
  const [outcome] = await replay;
  assert.deepEqual([outcome.status, outcome.reason], ["cancelled", "superseded"]);
  assert.deepEqual(f.harness.turns.map(turn => turn.prompt), ["earlier", "newer"]);
});

test("hung and rejected legacy starts leave API and cron live without burning attempts", { timeout: 10000 }, async (t) => {
  const start = latch();
  let attempts = 0;
  const f = await fixture(t, { configure(cfg) { cfg.runtime.mediumStart.baseDelaySec = 0.05; },
    harness(h) { h.startMedium = async () => {
      if (++attempts === 1) throw new Error("offline");
      await start.promise;
    }; } });
  const socketPath = f.bound.apiSocket!;
  assert.deepEqual(f.daemon.status().mediumStates, [{ id: MEDIUM, state: "degraded", lastError: "offline" }]);
  await until(() => attempts === 2);
  assert.equal(f.daemon.status().mediumStates[0].state, "connecting");
  assert.equal((await unixGet(socketPath, "/health")).ok, true);
  const send = await call({ socketPath }, "POST", "/v1/deliver", { medium: MEDIUM, channelId: "D-owner", text: "cli" });
  assert.deepEqual([send.status, send.body.code], [503, "MEDIUM_NOT_READY"]);
  const job = f.daemon.cron.upsertJob({ scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn",
    payloadText: "still works", deliveryMode: "announce", deliveryMedium: MEDIUM, deliveryChannel: "D-owner" });
  const run = await f.daemon.cron.runNow(job.id);
  assert.equal(run.status, "ok");
  const queued = () => f.daemon.db.getPendingDelivery(`cron:${run.id}`);
  await f.daemon.processDueDeliveries(Date.now() + HOUR);
  assert.equal(queued()?.attempts, 0);
  assert.equal(f.harness.deliveries.length, 0);
  start.resolve();
  await until(() => queued()?.state === "delivered");
  assert.equal(f.daemon.status().mediumStates[0].state, "ready");
  assert.equal(f.harness.deliveries.length, 1);
  assert.equal(queued()?.attempts, 1);
  f.harness.startMedium = () => new Promise(() => {});
  await f.restart();
  assert.equal(f.daemon.status().mediumStates[0].state, "connecting");
  await f.daemon.stop();
});

test("expiry trusts the envelope receipt first and parks partial sends, status counts failed and pending replies", async (t) => {
  let pending = 2;
  const f = await fixture(t, { harness(h) { h.pendingReplies = () => pending; } });
  assert.equal(f.daemon.status().pendingReplies, 2);
  assert.equal(f.daemon.quiesce().ok, false);
  pending = 0;
  const { sessionId } = await f.userTurn(owner, "legacy");
  const db = f.daemon.db;
  const plan = { sessionId, medium: MEDIUM, target: { channelId: "D-owner" } };
  for (const operationId of ["full", "partial", "ambiguous", "none"]) {
    db.enqueuePendingDelivery({ ...plan, operationId, payload: { text: "expired" }, now: 1 });
  }
  for (const operationId of ["full", "partial:chunk:0"]) db.recordOutboundIntent({ ...plan, operationId, status: "committed" });
  db.recordOutboundIntent({ ...plan, operationId: "ambiguous:1", status: "unknown" });
  await f.daemon.processDueDeliveries();
  assert.deepEqual(["full", "partial", "ambiguous", "none"].map(id => db.getPendingDelivery(id)?.state),
    ["delivered", "unknown", "unknown", "failed"]);
  assert.equal(f.daemon.status().failedDeliveries, 1);
  assert.equal(f.daemon.status().unknownDeliveries, 2);
  assert.equal(f.harness.deliveries.length, 0);
});

test("durable fences reject an unfenced tool and restore only proven CLI preflight failures", async t => {
  const f = await fixture(t);
  const { raw, harness } = f;
  raw.exec(`CREATE TRIGGER no_fence BEFORE UPDATE OF replay_blocked ON ingress_dispatches
    WHEN NEW.replay_blocked = 1 BEGIN SELECT RAISE(ABORT, 'no durable fence'); END`);
  const denied = await f.toolAs(owner, "update_record", { id: "do-not-run" });
  assert.ok(denied.isError);
  assert.match(JSON.stringify(denied.content), /no durable fence/);
  assert.deepEqual(harness.executed, []);
  const fence = (runId: string) => raw.prepare("SELECT replay_blocked FROM ingress_dispatches WHERE run_id = ?").get(runId)?.replay_blocked;
  t.mock.method(harness.cli, "runTurn", async (req: RunnerTurnRequest) => {
    harness.cli.requests.push(req);
    assert.equal(fence(req.runId), 2);
    if (req.prompt === "connect") throw poolFailure();
    throw new Error("after submission");
  });
  for (const prompt of ["connect", "submitted"]) {
    await assert.rejects(f.daemon.engine.runTurn({ principal: owner, prompt, sessionKey: prompt, runner: "claude-cli" }),
      prompt === "connect" ? /pool_unavailable/ : /after submission/);
    assert.equal(fence(harness.cli.requests.at(-1)!.runId), prompt === "connect" ? 0 : 2);
  }
});

test("readiness notification flushes only its cards and owner alerts, preserving ambiguous receipts on boot", async t => {
  let ready = false;
  const f = await fixture(t, { harness(h) {
    h.readiness = () => ready ? "ready" : "degraded";
    h.ownerDmMedium = true;
  } });
  const { sessionId } = await f.userTurn(owner, "legacy");
  const { db } = f.daemon;
  const key = "draft";
  db.recordOutboundIntent({ operationId: key, sessionId, medium: MEDIUM, target: { channelId: "D-owner" },
    status: "in_flight", platformReceipt: { ts: "123.4" } });
  db.enqueuePendingDelivery({ operationId: "health:offline", sessionId, medium: "owner-dm", target: { channelId: "owner" },
    payload: { kind: "health_alert", text: "offline" }, now: Date.now() });
  for (const medium of [MEDIUM, "owner-dm"]) {
    db.createChildRun({ sessionKey: "child:" + medium, lane: "subagent", principal: owner }, {
      runId: "run:" + medium, parentSessionId: sessionId, label: "child", task: "task", runner: "fixture-model", model: null,
      status: "running", medium, channelId: "D-owner", threadId: null, cardMessageId: "card:" + medium,
      telemetry: { depth: 1, profile: "worker", isOrchestrator: false, phase: null, progressNote: null, lastActivityAt: Date.now(), lastTool: null },
      startedAt: Date.now(), endedAt: null, resultText: null, error: null,
    }, true);
  }
  const ended: string[] = [];
  const register = f.harness.register.bind(f.harness);
  f.harness.register = api => {
    register(api);
    api.host.children.onEvent(event => { if (event.type === "ended") ended.push(event.child.runId); });
  };
  const restarted = await f.restart();
  assert.deepEqual(ended, ["run:owner-dm"]);
  assert.deepEqual({ ...f.raw.prepare("SELECT status, json_extract(platform_receipt_json, '$.ts') ts FROM outbound_intents WHERE operation_id = ?").get(key) },
    { status: "unknown", ts: "123.4" });
  await restarted.processDueDeliveries();
  assert.equal(restarted.db.getPendingDelivery("health:offline")?.attempts, 0);
  ready = true;
  f.harness.api.host.notifyMediumReady!(MEDIUM);
  f.harness.api.host.notifyMediumReady!(MEDIUM);
  await until(() => restarted.db.getPendingDelivery("health:offline")?.state === "delivered");
  assert.deepEqual(ended, ["run:owner-dm", "run:fx"]);
  assert.deepEqual(f.harness.deliveries.map(d => d.operationId), ["health:offline"]);
});

test("medium-owned retries honor transport backoff and attempt budget independent of turn retry", async t => {
  const f = await fixture(t, { configure(cfg) {
    cfg.runtime.deliveryRetry = { baseDelaySec: 10, maxDelaySec: 0, maxAttempts: 2, maxAgeSec: 0 };
    cfg.runtime.turnRetry.enabled = false;
  } });
  const answer = await f.userTurn(owner, "answer", () => "yes", { owner: "medium" });
  const operationId = answer.delivery!.operationId;
  const before = Date.now();
  f.harness.api.host.settleReply!({ operationId, outcome: "retry", error: "x".repeat(2000) });
  const row = f.daemon.db.getPendingDelivery(operationId)!;
  assert.equal(row.attempts, 1);
  assert.equal(row.lastError, "x".repeat(500));
  assert.equal(row.state, "pending");
  assert.ok(row.nextAt! >= before + 10_000 && row.nextAt! <= Date.now() + 10_000);
  await f.daemon.processDueDeliveries(row.nextAt! - 1);
  assert.equal(f.harness.deliveries.length, 0);
  f.harness.rejectDelivery = true;
  await f.daemon.processDueDeliveries(row.nextAt!);
  assert.equal(f.daemon.db.getPendingDelivery(operationId)?.state, "failed");
  assert.equal(f.daemon.db.getPendingDelivery(operationId)?.attempts, 2);
});

test("the expiry timer settles offline and unregistered deliveries without claiming or waiting for next_at", async t => {
  const f = await fixture(t, {
    configure(cfg) { cfg.runtime.deliveryRetry.maxAgeSec = 0.1; },
    harness(h) { h.readiness = () => "degraded"; },
  });
  const { sessionId } = await f.userTurn(owner, "legacy");
  const { db } = f.daemon;
  const now = Date.now();
  const target = { channelId: "D-owner" };
  for (const medium of [MEDIUM, "removed"]) {
    for (const suffix of ["full", "partial", "ambiguous", "none"]) {
      const operationId = medium + ":" + suffix;
      db.enqueuePendingDelivery({ operationId, medium, target, sessionId, now, nextAt: now + HOUR, payload: { text: "expired" } });
      if (suffix !== "none") db.recordOutboundIntent({ medium, target, sessionId,
        operationId: suffix === "partial" ? operationId + ":chunk:1" : operationId,
        status: suffix === "ambiguous" ? "unknown" : "committed" });
    }
  }
  f.daemon.tick();
  await until(() => db.countPendingDeliveries(["pending"]) === 0);
  for (const medium of [MEDIUM, "removed"]) {
    assert.deepEqual(["full", "partial", "ambiguous", "none"].map(s => db.getPendingDelivery(medium + ":" + s)?.state),
      ["delivered", "unknown", "unknown", "failed"]);
  }
  assert.ok(db.listPendingDeliveries().every(d => d.attempts === 0));
  assert.equal(f.harness.deliveries.length, 0);
});

test("cron fails an unregistered route but a retryable announcement stays queued without a failure objective", async t => {
  const f = await fixture(t);
  await f.userTurn(owner, "establish creator");
  const { cron, db } = f.daemon;
  const job = (deliveryMedium: string) => cron.upsertJob({
    scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn", payloadText: "announce",
    deliveryMode: "announce", deliveryMedium, deliveryChannel: "D-owner", objectiveMode: "on_failure",
    creatorPrincipal: { principal: owner, lane: "user" },
  });
  const notices = () => f.raw.prepare("SELECT event_key FROM inbox WHERE kind = 'cron_result'").all().map(row => row.event_key);
  const typo = await cron.runNow(job("typo").id);
  assert.equal(typo.status, "error");
  assert.match(typo.error ?? "", /No medium registered: typo/);
  assert.equal(db.getPendingDelivery(`cron:${typo.id}`), null);
  assert.deepEqual(notices(), [`cron_result:${typo.id}`]);
  f.harness.rejectDelivery = true;
  const transient = await cron.runNow(job(MEDIUM).id);
  assert.equal(transient.status, "ok");
  const id = `cron:${transient.id}`;
  const row = db.getPendingDelivery(id)!;
  assert.equal(row.state, "pending");
  f.harness.rejectDelivery = false;
  await f.daemon.processDueDeliveries(row.nextAt!);
  assert.equal(f.harness.deliveries.filter(d => d.operationId === id).length, 1);
  assert.equal(db.getPendingDelivery(id)?.state, "delivered");
  assert.deepEqual(notices(), [`cron_result:${typo.id}`]);
});

test("a non-idempotent medium that lost its acknowledgement never reposts on restart", async t => {
  const f = await fixture(t);
  const answer = await f.userTurn(owner, "send once", () => "posted", { owner: "medium" });
  const id = answer.delivery!.operationId;
  assert.equal(f.daemon.db.getOutboundIntent(id)?.status, "in_flight");
  // The medium posts directly and dies before calling settleReply.
  f.harness.deliveries.push({ target: { channelId: "D-owner", threadId: null }, text: answer.text, operationId: id });
  await f.restart();
  await until(() => f.daemon.db.getPendingDelivery(id)?.state === "unknown");
  await f.daemon.processDueDeliveries();
  assert.deepEqual(f.harness.deliveries.map(d => d.operationId), [id]);
});

test("disabling interrupted turns settles a shutdown abort without requeue or notice", async t => {
  const f = await fixture(t, { configure(cfg) { cfg.runtime.interruptedTurns.enabled = false; } });
  const answer = f.userTurn(owner, "shutdown", req => new Promise(resolve => {
    req.signal!.addEventListener("abort", () => resolve({ aborted: true }), { once: true });
  }), { owner: "host" });
  const stopped = await f.harness.waitTurn(turn => turn.prompt === "shutdown");
  await f.restart(() => {
    assert.equal(f.raw.prepare("SELECT status FROM ingress_dispatches WHERE run_id = ?").get(stopped.runId)?.status, "interrupted");
  });
  assert.equal((await answer).interrupted, undefined);
  assert.deepEqual(f.daemon.db.listPendingIngress(MEDIUM), []);
  assert.deepEqual(f.daemon.db.listPendingDeliveries(), []);
});

test("an offline wake counts as queued and is suppressed if its parent resets before reconnect", async t => {
  let ready = false;
  const f = await fixture(t, {
    configure(cfg) { cfg.objectives.enabled = false; },
    harness(h) { h.readiness = () => ready ? "ready" : "connecting"; },
  });
  const { sessionId } = await f.userTurn(owner, "delegate");
  const { db, subagents } = f.daemon;
  const child = subagents.spawn({ parentSessionId: sessionId, principal: owner, task: "work",
    isOrchestrator: true, wakeOnComplete: true });
  await subagents.settleSession(sessionId);
  const [reply] = db.listPendingDeliveries();
  assert.equal(reply.state, "pending");
  assert.equal(db.getChildRun(child.runId)?.wakeDelivered, true);
  assert.ok(db.archiveSession(sessionId));
  ready = true;
  await f.daemon.processDueDeliveries();
  assert.equal(db.getPendingDelivery(reply.operationId)?.state, "cancelled");
  assert.deepEqual(f.harness.deliveries, []);
});
