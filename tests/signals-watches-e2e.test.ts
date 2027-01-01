import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { request } from "node:http";
import { createServer, type Server } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import {
  ATTENTION_GATE_CAPABILITY,
  type AttentionGateCapability, type OodaPluginApi, type OodaSensor, type Principal, type RunnerTurnRequest,
} from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { verifiedHandle } from "../src/identities.ts";
import { SITUATION_TOMBSTONE } from "../src/signals/index.ts";
import type { OodaConfig } from "../src/types.ts";
import { responsesServer } from "./helpers/responses-server.ts";

// Observe / delta(Env) end-to-end: a real OodaDaemon (engine, Steward, StateDb, API, sensors, watches, gate) with an
// in-process fixture plugin. Local TCP/HTTP only; waits poll between event-loop turns.

const PLUGIN_ID = "signals-e2e";
const TOKEN = "fixture-token";
const owner: Principal = { medium: "fx", channelId: "D-owner", chatType: "direct", userId: "U-owner", senderVerified: true };
const guestDm: Principal = { medium: "fx", channelId: "D-guest", chatType: "direct", userId: "U-guest", senderVerified: true };
const guestShared: Principal = { ...guestDm, channelId: "C-shared", chatType: "channel" };

type Call = (name: string, args: Record<string, unknown>) => Promise<{ isError?: boolean; details?: unknown }>;
type Handler = (req: RunnerTurnRequest, call: Call) => string | undefined | Promise<string | undefined>;

class Harness {
  api!: OodaPluginApi;
  turns: RunnerTurnRequest[] = [];
  handlers: Handler[] = [];
  gateCalls: Array<Parameters<AttentionGateCapability>[0]> = [];
  gate: AttentionGateCapability | null = null;
  sensors: OodaSensor[] = [];

  register(api: OodaPluginApi) {
    this.api = api;
    const harness = this;
    api.registerRunner({
      id: "fixture-model",
      capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false, enforcesHarnessToolList: true, supportsImages: false },
      async runTurn(req) {
        harness.turns.push(req);
        const call: Call = (name, args) => api.host.executeTool(name, args, { runId: req.runId });
        let text: string | undefined;
        for (const handler of harness.handlers) if ((text = await handler(req, call)) !== undefined) break;
        return { runId: req.runId, sessionId: req.sessionId, runner: "fixture-model", model: "fixture", durationMs: 1, text: text ?? "ack" };
      },
      async steer() { return false; }, async abort() { return false; }, async dispose() {},
    });
    api.registerMedium({ id: "fx", async start() {}, async stop() {}, async deliver() { return { messageId: "m" }; } });
    api.host.registerCapability(ATTENTION_GATE_CAPABILITY, (async (request, ctx) => {
      harness.gateCalls.push(request);
      return harness.gate ? harness.gate(request, ctx) : { action: "note" };
    }) satisfies AttentionGateCapability);
    for (const sensor of this.sensors) api.registerSensor?.(sensor);
  }
}

declare global {
  // eslint-disable-next-line no-var
  var __signalsE2E: ((api: OodaPluginApi) => void) | undefined;
}

async function until(condition: () => boolean, ms = 5_000, what = "condition") {
  const deadline = Date.now() + ms;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

async function fixture(t: TestContext, configure?: (cfg: OodaConfig) => void, setup?: (harness: Harness) => void) {
  const root = await mkdtemp(join(tmpdir(), "ooda-signals-e2e-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const cfg = defaultConfig();
  cfg.config.hotReload = false;
  Object.assign(cfg.agent, { workspace: root, stateDir: join(root, "state"), skillsDirs: [] });
  Object.assign(cfg.api, { port: 0, socketPath: join(root, "ooda.sock"), token: TOKEN });
  Object.assign(cfg.cron, { pollIntervalMs: 3_600_000 });
  cfg.cron.heartbeat.enabled = false;
  Object.assign(cfg.runtime, { backend: "fixture-model", timeoutSec: 20 });
  cfg.runtime.codemode.mode = "off";
  cfg.permissions.admin = ["U-owner"];
  cfg.gate.cooldownSec = 0;
  cfg.plugins = [{ id: PLUGIN_ID, package: PLUGIN_ID }];
  configure?.(cfg);
  const pkg = join(root, "node_modules", PLUGIN_ID);
  await mkdir(pkg, { recursive: true });
  await writeFile(join(pkg, "package.json"), JSON.stringify({ type: "module" }));
  await writeFile(join(pkg, "ooda.plugin.json"), JSON.stringify({ id: PLUGIN_ID, name: "Signals E2E", version: "0.1.0", sdkApiVersion: 1, entry: "./main.js" }));
  await writeFile(join(pkg, "main.js"), "export default { register(api) { globalThis.__signalsE2E(api); } };\n");
  const configPath = join(root, "ooda.json");
  await writeFile(configPath, JSON.stringify(cfg));
  let harness!: Harness;
  let daemon!: OodaDaemon;
  let port = 0;
  const boot = async () => {
    harness = new Harness();
    setup?.(harness);
    globalThis.__signalsE2E = (api) => harness.register(api);
    daemon = new OodaDaemon(cfg, { configPath });
    port = (await daemon.start()).apiPort!;
  };
  await boot();
  let stopped = false;
  t.after(() => stopped ? undefined : daemon.stop());
  const restart = async (between?: () => void) => { await daemon.stop(); between?.(); await boot(); };

  let seq = 0;
  const userTurn = async (principal: Principal, prompt: string, handler?: Handler) => {
    if (handler) harness.handlers.unshift(handler);
    try {
      const sessionKey = `fx:${principal.channelId}`;
      const p = { ...principal, messageId: `m-${++seq}` };
      const receipt = harness.api.host.commitIngress({ eventKey: `evt-${seq}`, sessionKey, prompt, principal: p, lane: "user" });
      await harness.api.host.dispatchTurn({ sessionId: receipt.sessionId, ingressEventId: receipt.eventId, sessionKey, prompt, principal: p, lane: "user" });
      return receipt;
    } finally { if (handler) harness.handlers.shift(); }
  };
  const tool = async (principal: Principal, name: string, args: Record<string, unknown>) => {
    let out!: Awaited<ReturnType<Call>>;
    await userTurn(principal, `tool ${name} ${JSON.stringify(args)}`, async (req, call) => {
      if (req.lane !== "user") return undefined;
      out = await call(name, args);
      return "done";
    });
    return out as { isError?: boolean; details: Record<string, any> };
  };
  const http = (method: string, path: string, body?: unknown, token: string | null = TOKEN) => new Promise<{ status: number; body: any }>((resolve, reject) => {
    const payload = body === undefined ? undefined : JSON.stringify(body);
    const req = request({ host: "127.0.0.1", port, path, method, headers: {
      ...(token && { authorization: `Bearer ${token}` }), ...(payload && { "content-type": "application/json" }) } }, (res) => {
      let text = "";
      res.setEncoding("utf8").on("data", (chunk) => { text += chunk; }).on("end", () => resolve({ status: res.statusCode ?? 0, body: JSON.parse(text) }));
    });
    req.on("error", reject);
    req.end(payload);
  });
  /** A direct objective (bypassing tool policy) for ACL scenarios. */
  const objective = (principal: Principal, conversationId: string, status: "open" | "blocked" = "blocked") => daemon.db.createObjective({
    source: "manual", title: `${principal.userId} goal`, objective: "goal", status, originConversationId: conversationId,
    originMedium: principal.medium, originAccountId: null, originChannelId: principal.channelId ?? null, originThreadId: null,
    originChatType: principal.chatType ?? "direct", originPrincipal: principal, authorityCeiling: { toolCap: [], spawnerLane: "user" },
    author: "test", now: Date.now(),
  });
  const notes = (id: string) => daemon.db.listObjectiveNotes(id);
  /** An owner objective created through the real tool (live authority ceiling). */
  const ownerGoal = async (title = "Owner goal") => {
    const out = await tool(owner, "objectives", { action: "create", title, objective: `${title}.`, status: "blocked" });
    return daemon.db.getObjective(out.details.objective.objectiveId as string)!;
  };
  return {
    cfg, objective, notes, ownerGoal, userTurn, tool, http, restart,
    get harness() { return harness; }, get daemon() { return daemon; },
    stop: async () => { stopped = true; await daemon.stop(); },
  };
}

async function freePort(): Promise<number> {
  const probe = createServer();
  await new Promise<void>((resolve) => probe.listen(0, "127.0.0.1", resolve));
  const { port } = probe.address() as { port: number };
  await new Promise((resolve) => probe.close(resolve));
  return port;
}

test("a real TCP service coming up wakes a blocked objective via an on_watch sensor in <1s with 0 gate calls, then the sensor is gone", async (t) => {
  const f = await fixture(t);
  const port = await freePort();
  const created = await f.tool(owner, "objectives", { action: "create", title: "iPhone flow", objective: "Run once WDA is up", status: "blocked" });
  const objectiveId = created.details.objective.objectiveId as string;
  const sensor = { type: "tcp", host: "127.0.0.1", port, intervalSec: 0.02, maxBackoffSec: 0.08 };
  const denied = await f.tool(guestShared, "objectives", { action: "watch", objectiveId, sensor: { type: "command", command: "true" } });
  assert.equal(denied.isError, true, "another principal cannot arm watches (nor code sensors) on the owner's objective");
  const armed = await f.tool(owner, "objectives", { action: "watch", objectiveId, sensor });
  assert.ok(!armed.isError, JSON.stringify(armed));
  assert.equal(armed.details.firedImmediately, false);
  const sensorWorldKey = (armed.details.watch as { whenState?: { key?: string } })?.whenState?.key as string;
  assert.match(sensorWorldKey, /^watch:/);
  const { db } = f.daemon;
  await until(() => db.getWorldState(sensorWorldKey)?.status === "degraded", 5_000, "first degraded probe");
  assert.equal(db.listSensors({ activeOnly: true }).length, 1);

  const server: Server = createServer((socket) => socket.end());
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const upAt = Date.now();
  await new Promise<void>((resolve) => server.listen(port, "127.0.0.1", resolve));
  await until(() => f.notes(objectiveId).some(({ kind }) => kind === "watch_fired"), 2_000, "watch fired");
  assert.ok(Date.now() - upAt < 1_000, `woke in ${Date.now() - upAt}ms`);
  const note = f.notes(objectiveId).find(({ kind }) => kind === "watch_fired")!;
  assert.match(note.summary, /world\.changed/);
  await until(() => f.harness.turns.some(({ prompt }) => prompt.includes("A watch fired")), 5_000, "director turn");
  assert.equal(f.harness.gateCalls.length, 0, "Tier 1 only: zero Attention Gate (LLM) calls");
  await until(() => db.listSensors().length === 0, 2_000, "sensor removed");
  assert.equal(db.listWatches({ objectiveId })[0]?.status, "fired");
});

test("POST /v1/signals requires auth, validates input and payload size, dedupes; counts only on authenticated /status", async (t) => {
  const f = await fixture(t, (cfg) => { cfg.signals.maxPayloadBytes = 128; });
  const input = { source: "webhook", kind: "deploy.finished", key: "api", dedupeKey: "deploy-42", gate: "skip", payload: { ok: true } };
  assert.equal((await f.http("POST", "/v1/signals", input, null)).status, 401);
  assert.equal((await f.http("GET", "/v1/signals", undefined, null)).status, 401);
  assert.equal((await f.http("GET", "/v1/world-state", undefined, "wrong")).status, 401);
  const first = await f.http("POST", "/v1/signals", input);
  assert.equal(first.status, 200);
  assert.equal(first.body.deduplicated, false);
  const again = await f.http("POST", "/v1/signals", input);
  assert.deepEqual([again.body.deduplicated, again.body.record.seq], [true, first.body.record.seq]);
  assert.equal((await f.http("POST", "/v1/signals", { kind: "x" })).status, 400);
  assert.equal((await f.http("POST", "/v1/signals", { ...input, dedupeKey: "big", payload: { blob: "x".repeat(200) } })).status, 400);
  const listed = await f.http("GET", "/v1/signals?kind=deploy.finished");
  assert.deepEqual(listed.body.signals.map((s: { dedupeKey: string }) => s.dedupeKey), ["deploy-42"]);
  assert.ok(Array.isArray((await f.http("GET", "/v1/watches?status=active")).body.watches));
  const status = await f.http("GET", "/status");
  assert.equal(status.body.observe.latestSeq >= first.body.record.seq, true);
  assert.equal("observe" in (await f.http("GET", "/status", undefined, null)).body, false, "anonymous /status");
  assert.equal("observe" in (await f.http("GET", "/health", undefined, null)).body, false, "public /health");
});

test("cross-audience watch matches are skipped (no redacted wakes); the gate sees only same-audience candidates", async (t) => {
  const f = await fixture(t);
  f.daemon.cfg.permissions.audienceIsolation = "strict";
  const ownerConv = (await f.userTurn(owner, "hi")).conversationId;
  const guestConv = (await f.userTurn(guestDm, "hi")).conversationId;
  const guestGoal = f.objective(guestDm, guestConv);
  const ownerGoal = f.objective(owner, ownerConv);
  const keywordGoal = f.objective(guestDm, guestConv);
  const { watches, signals } = f.daemon.observe;
  watches.arm({ objective: guestGoal, match: { kind: "ticket.updated" }, createdBy: "test", allowCodeSensors: false });
  watches.arm({ objective: keywordGoal, match: { kind: "ticket.updated", keywords: ["payroll"] }, createdBy: "test", allowCodeSensors: false });
  signals.emitSync({ source: "webhook", kind: "ticket.updated", key: "T-9", actor: "U-owner", summary: "Owner secret: payroll run",
    audience: { scope: "conversation", conversationId: ownerConv }, pointer: { channelId: "D-owner" }, payload: { body: "payroll" } });

  const sameGoal = f.objective(guestDm, guestConv);
  watches.arm({ objective: sameGoal, match: { kind: "ticket.updated" }, createdBy: "test", allowCodeSensors: false });
  signals.emitSync({ source: "webhook", kind: "ticket.updated", key: "T-10", summary: "Guest ticket closed",
    audience: { scope: "conversation", conversationId: guestConv } });
  await until(() => f.notes(sameGoal.objectiveId).some(({ kind }) => kind === "watch_fired"), 2_000, "same-audience fire");
  assert.match(f.notes(sameGoal.objectiveId).find(({ kind }) => kind === "watch_fired")!.summary, /Guest ticket closed/);
  // Cross-audience signal (T-9 from ownerConv) never fired guestGoal or keywordGoal; only same-audience T-10 matched.
  assert.ok(!f.notes(guestGoal.objectiveId).some((n) => JSON.stringify(n).includes("T-9") || JSON.stringify(n).includes("payroll")));
  assert.ok(!f.notes(keywordGoal.objectiveId).some(({ kind }) => kind === "watch_fired"), "no keyword oracle across audiences");

  const candidates = async (audience: Parameters<typeof signals.emitSync>[0]["audience"]) => {
    const before = f.harness.gateCalls.length;
    signals.emitSync({ source: "webhook", kind: "inbox.item", audience });
    await until(() => f.harness.gateCalls.length > before, 2_000, "gate call");
    return f.harness.gateCalls.at(-1)!.candidates.map(({ objectiveId }) => objectiveId);
  };
  assert.deepEqual(await candidates({ scope: "owner" }), [ownerGoal.objectiveId]);
  const guestHandle = verifiedHandle(guestDm)!;
  assert.deepEqual(new Set(await candidates({ scope: "principal", principalId: guestHandle })),
    new Set([guestGoal.objectiveId, keywordGoal.objectiveId, sameGoal.objectiveId].filter((id) => f.daemon.db.getObjective(id)!.parkedAt === null)));
});

test("whenState arm-time check fires immediately when the world already satisfies it", async (t) => {
  const f = await fixture(t);
  const goal = await f.ownerGoal();
  f.daemon.db.recordWorldState({ key: "codex-lb", value: { up: true }, status: "ok" }, null, 0);
  const result = f.daemon.observe.watches.arm({ objective: goal, whenState: { key: "codex-lb", status: "ok", equals: true, path: "up" },
    createdBy: "test", allowCodeSensors: false });
  assert.equal(result.firedImmediately, true);
  assert.equal(result.watch.status, "fired");
  assert.match(f.notes(goal.objectiveId).find(({ kind }) => kind === "watch_fired")!.summary, /already satisfied when armed: codex-lb is ok/);
  await until(() => f.harness.turns.some(({ prompt }) => prompt.includes("A watch fired")), 5_000, "director woken");
});

test("delta(Env): hash-diff + x2 backoff persist across a restart and reset on change, emitting world.changed", async (t) => {
  let value = "v1";
  let probes = 0;
  const sensor: OodaSensor = { id: "svc", key: "svc", demand: "always", intervalSec: 0.02, maxBackoffSec: 0,
    probe: async () => { probes++; return { value, status: "ok" }; } };
  const f = await fixture(t, undefined, (harness) => { harness.sensors = [sensor]; });
  const row = () => f.daemon.db.listSensors().find(({ sensorId }) => sensorId === "svc")!;
  await until(() => (row()?.unchangedTicks ?? 0) >= 3, 5_000, "backoff growth");
  const before = row();
  assert.equal(before.nextProbeAt - before.lastProbeAt!, 20 * 2 ** before.unchangedTicks, "x2 per unchanged probe");
  await f.restart(() => { probes = 0; });
  const after = row();
  assert.ok(after.unchangedTicks >= before.unchangedTicks, "backoff survives restart");
  assert.ok(after.nextProbeAt >= before.nextProbeAt, "persisted schedule is honoured (no probe storm on boot)");
  const signalsBefore = f.daemon.db.listSignalsSince(0, { kinds: ["world.changed"] }).length;
  value = "v2";
  await until(() => row().unchangedTicks === 0 && f.daemon.db.getWorldState("svc")?.value === "v2", 10_000, "reset on change");
  assert.equal(f.daemon.db.listSignalsSince(0, { kinds: ["world.changed"] }).length, signalsBefore + 1);
  assert.ok(probes >= 1);
});

test("<situation>: ACL-filtered, hash-deduped per session, single tombstone when it empties", async (t) => {
  const { baseUrl, requests } = await responsesServer<{ input: Array<{ role?: string; content?: unknown }> }>(t, () => "ack");
  const f = await fixture(t, cfg => {
    cfg.objectives.enabled = false;
    Object.assign(cfg.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off" });
    cfg.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
  });
  const { db } = f.daemon;
  db.recordWorldState({ key: "owner-vpn", value: 0, status: "degraded", summary: "VPN down" }, null, 0);
  db.recordWorldState({ key: "public-status", value: 0, status: "degraded", summary: "Status page red", audience: { scope: "public" } }, null, 0);
  const allBlocks = () => (requests.at(-1)?.input ?? [])
    .flatMap((item) => typeof item.content === "string" ? [item.content]
      : Array.isArray(item.content) ? item.content.flatMap((part) => typeof (part as { text?: unknown }).text === "string" ? [(part as { text: string }).text] : []) : [])
    .flatMap((text) => text.match(/<situation[\s\S]*?(?:\/>|<\/situation>)/g) ?? []);
  await f.userTurn(owner, "one");
  assert.equal(allBlocks().length, 1);
  assert.match(allBlocks()[0]!, /owner-vpn/);
  assert.match(allBlocks()[0]!, /public-status/);
  await f.userTurn(owner, "two");
  assert.equal(allBlocks().length, 1, "unchanged block is not re-sent to a replayed Pi session");
  await f.userTurn(guestShared, "guest");
  assert.equal(allBlocks().length, 1);
  assert.doesNotMatch(allBlocks()[0]!, /owner-vpn/, "owner-scoped world state never reaches a shared guest audience");
  assert.match(allBlocks()[0]!, /public-status/);
  db.recordWorldState({ key: "owner-vpn", value: 1, status: "ok" }, null, 0);
  db.recordWorldState({ key: "public-status", value: 1, status: "ok", audience: { scope: "public" } }, null, 0);
  await f.userTurn(owner, "three");
  assert.equal(allBlocks().at(-1), SITUATION_TOMBSTONE);
  const countAfterTombstone = allBlocks().length;
  await f.userTurn(owner, "four");
  assert.equal(allBlocks().length, countAfterTombstone, "tombstone is sent once");
});

test("Attention Gate: fails open to note, clamps open when allowOpen=false, honours minConfidence, and timeoutMs 0 = unlimited", async (t) => {
  const f = await fixture(t, (cfg) => { cfg.gate.timeoutMs = 0; });
  const goal = await f.ownerGoal();
  const { signals } = f.daemon.observe;
  const triage = async (gate: AttentionGateCapability | null) => {
    f.harness.gate = gate;
    const { record } = signals.emitSync({ source: "webhook", kind: "inbox.item", key: String(Math.random()) });
    await until(() => f.daemon.db.getSignal(record.seq)!.disposition !== "pending", 3_000, "triaged");
    return f.daemon.db.getSignal(record.seq)!;
  };
  const failed = await triage(async () => { throw new Error("model down"); });
  assert.deepEqual([failed.disposition, failed.dispositionMeta?.reason], ["noted", "fail_open"]);
  const open = await triage(async () => ({ action: "open", confidence: 0.99, title: "New work" }));
  assert.deepEqual([open.disposition, open.dispositionMeta?.reason], ["noted", "open_not_allowed"]);
  const unsure = await triage(async () => ({ action: "wake", objectiveId: goal.objectiveId, confidence: 0.2 }));
  assert.deepEqual([unsure.disposition, unsure.dispositionMeta?.reason], ["noted", "low_confidence"]);
  const slow = await triage(() => new Promise((resolve) => setTimeout(() => resolve({ action: "wake", objectiveId: goal.objectiveId, confidence: 0.9 }), 150)));
  assert.equal(slow.disposition, "woken", "timeoutMs 0 waits for a slow gate");
  assert.ok(f.notes(goal.objectiveId).some(({ kind }) => kind === "signal_wake"));
  // minConfidence is symmetric: a low-confidence `ignore` drops nothing either.
  const shaky = await triage(async () => ({ action: "ignore", confidence: 0.2 }));
  assert.deepEqual([shaky.disposition, shaky.dispositionMeta?.reason], ["noted", "low_confidence"]);
  assert.equal((await triage(async () => ({ action: "ignore", confidence: 0.9 }))).disposition, "ignored");
  // `gate` (like signals/watches/sensors/situation) hot-reloads instead of waiting for a restart.
  // So does the turn completion gate, which the runner reads on every check.
  await writeFile(join(f.cfg.agent.workspace, "ooda.json"), JSON.stringify({ ...f.cfg, gate: { ...f.cfg.gate, minConfidence: 0.95 },
    completionGate: { ...f.cfg.completionGate, lanes: ["user", "subagent"], maxBounces: 0, timeoutMs: 0 } }));
  const reload = await f.daemon.reloadConfig();
  assert.deepEqual(reload.restartRequired.filter((section) =>
    ["signals", "watches", "sensors", "gate", "situation", "completionGate"].includes(section)), []);
  assert.deepEqual([f.daemon.cfg.completionGate.lanes, f.daemon.cfg.completionGate.maxBounces, f.daemon.cfg.completionGate.timeoutMs],
    [["user", "subagent"], 0, 0]);
  const stricter = await triage(async () => ({ action: "ignore", confidence: 0.9 }));
  assert.deepEqual([stricter.disposition, stricter.dispositionMeta?.reason], ["noted", "low_confidence"]);
  f.daemon.cfg.gate.timeoutMs = 20;
  const hung = await triage(() => new Promise(() => {}));
  assert.deepEqual([hung.disposition, hung.dispositionMeta?.reason], ["noted", "fail_open"]);
});

test("message.received is pointer-only by default and carries text only under signals.storeText", async (t) => {
  const f = await fixture(t);
  const latest = () => f.daemon.db.listSignalsSince(0, { kinds: ["message.received"] }).at(-1)!;
  await f.userTurn(owner, "the vault code is 1234");
  assert.equal(latest().payload.text, undefined);
  assert.doesNotMatch(JSON.stringify(latest()), /vault code/);
  assert.equal(latest().pointer?.channelId, "D-owner");
  assert.equal(latest().gate, "skip");
  f.daemon.cfg.signals.storeText = true;
  await f.userTurn(owner, "ship the report");
  assert.equal(latest().payload.text, "ship the report");
});

test("watches: re-arming a dormant on_watch sensor clears stale world_state, blocks non-owner sensors, and blocks cross-audience whenState.equals", async (t) => {
  const f = await fixture(t);
  const { db, observe } = f.daemon;
  const ownerGoal = await f.ownerGoal();
  const createdGuest = await f.tool(guestShared, "objectives", { action: "create", title: "Guest goal", objective: "Guest goal.", status: "blocked" });
  const guestGoal = db.getObjective(createdGuest.details.objective.objectiveId as string)!;
  // 1. Stale world_state for a dormant on_watch sensor is cleared on re-arm instead of false-firing immediately.
  const firstArm = observe.watches.arm({
    objective: ownerGoal, sensor: { type: "tcp", host: "127.0.0.1", port: 1, intervalSec: 60 }, createdBy: "test", allowCodeSensors: true,
  });
  const physicalKey = firstArm.watch.whenState!.key as string;
  observe.watches.unwatch(ownerGoal.objectiveId, firstArm.watch.watchId);
  db.recordWorldState({ key: physicalKey, value: { ok: true }, status: "ok" }, null, 0);
  const rearmed = observe.watches.arm({
    objective: ownerGoal, sensor: { type: "tcp", host: "127.0.0.1", port: 1, intervalSec: 60 }, createdBy: "test", allowCodeSensors: true,
  });
  assert.equal(rearmed.firedImmediately, false);
  assert.equal(db.getWorldState(physicalKey), null);
  // 2. Cross-audience whenState.equals never fires (prevents value oracle against owner world_state).
  db.recordWorldState({ key: "secret-key", value: { token: "xyz" }, status: "ok", audience: { scope: "owner" } }, null, 0);
  const oracle = observe.watches.arm({
    objective: guestGoal, whenState: { key: "secret-key", path: "token", equals: "xyz" }, createdBy: "guest", allowCodeSensors: false,
  });
  assert.equal(oracle.firedImmediately, false);
  assert.equal(oracle.watch.status, "active");
  // 3. Non-owner cannot attach http/tcp sensors via the objectives watch tool.
  const toolRes = await f.tool(guestShared, "objectives", {
    action: "watch", objectiveId: guestGoal.objectiveId, sensor: { type: "tcp", host: "127.0.0.1", port: 80 },
  });
  assert.equal(toolRes.isError, true);
  assert.match(JSON.stringify(toolRes), /Only the owner can attach sensors/);
});

test("<situation>: each surprise is sent once, small slips stay out, and a restart or reset never miscounts", async (t) => {
  const { baseUrl, requests } = await responsesServer<{ input: Array<{ role?: string; content?: unknown }> }>(t, () => "ack");
  const f = await fixture(t, cfg => {
    cfg.objectives.enabled = false;
    Object.assign(cfg.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off" });
    cfg.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
  });
  const emit = (key: string, payload: Record<string, unknown>) =>
    f.daemon.db.emitSignal({ source: "fx", kind: "expectation.resolved", key, summary: key, gate: "skip", payload }, 0).record.seq;
  const allBlocks = () => (requests.at(-1)?.input ?? [])
    .flatMap((item) => typeof item.content === "string" ? [item.content]
      : Array.isArray(item.content) ? item.content.flatMap((part) => typeof (part as { text?: unknown }).text === "string" ? [(part as { text: string }).text] : []) : [])
    .flatMap((text) => text.match(/<situation[\s\S]*?(?:\/>|<\/situation>)/g) ?? []);
  emit("minor-slip", { status: "wrong", surprise: 0.2 });
  emit("big-miss", { status: "wrong", surprise: 0.9 });
  emit("unscored", { status: "broken" });
  await f.userTurn(owner, "one");
  const b1 = allBlocks();
  assert.equal(b1.length, 1);
  assert.match(b1[0]!, /big-miss/);
  assert.match(b1[0]!, /unscored/);
  assert.doesNotMatch(b1[0]!, /minor-slip/, "below minSurprise");
  emit("new-miss", { status: "wrong", surprise: 0.8 });
  await f.userTurn(owner, "two");
  const b2 = allBlocks();
  assert.equal(b2.length, 2);
  assert.match(b2[1]!, /new-miss/);
  assert.doesNotMatch(b2[1]!, /big-miss|unscored/);
  // A change in standing state repeats no surprise either.
  f.daemon.db.recordWorldState({ key: "vpn", value: 0, status: "degraded", summary: "VPN down" }, null, 0);
  await f.userTurn(owner, "three");
  const b3 = allBlocks();
  assert.equal(b3.length, 3);
  assert.match(b3[2]!, /vpn/);
  assert.doesNotMatch(b3[2]!, /-miss|unscored/);
  await f.userTurn(owner, "four");
  assert.equal(allBlocks().length, 3);
  f.daemon.db.clearBackendHandle(f.daemon.db.getSessionByKey("fx:D-owner")!.sessionId, "pi");
  await f.userTurn(owner, "five");
  const b5 = allBlocks();
  assert.equal(b5.length, 1);
  for (const key of ["vpn", "big-miss", "new-miss"]) assert.ok(b5[0]!.includes(key), `${key} is sent again once the context was dropped`);
  assert.equal(f.daemon.db.listSurpriseSignals(0, 0.1).length, 4);
  assert.equal(f.daemon.db.listSurpriseSignals(0, 0.95).length, 1);
});

test("<situation>: an item left out by maxItems is sent once there is room, and what an earlier block showed is still cleared", async (t) => {
  const { baseUrl, requests } = await responsesServer<{ input: Array<{ role?: string; content?: unknown }> }>(t, () => "ack");
  const f = await fixture(t, cfg => {
    cfg.objectives.enabled = false;
    cfg.situation.maxItems = 1;
    Object.assign(cfg.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off" });
    cfg.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
  });
  const { db } = f.daemon;
  let seenBlocks = 0;
  const newSituation = async (prompt: string) => {
    await f.userTurn(owner, prompt);
    const all = (requests.at(-1)?.input ?? [])
      .flatMap((item) => typeof item.content === "string" ? [item.content]
        : Array.isArray(item.content) ? item.content.flatMap((part) => typeof (part as { text?: unknown }).text === "string" ? [(part as { text: string }).text] : []) : [])
      .flatMap((text) => text.match(/<situation[\s\S]*?(?:\/>|<\/situation>)/g) ?? []);
    const added = all.slice(seenBlocks);
    seenBlocks = all.length;
    return added.join("");
  };
  const miss = (key: string) => db.emitSignal({ source: "fx", kind: "expectation.resolved", key, summary: key, gate: "skip", payload: { status: "wrong", surprise: 0.9 } }, 0);
  const { conversationId } = await f.userTurn(owner, "zero");
  const { objectiveId } = f.objective(owner, conversationId);
  db.createWatch({ objectiveId, spec: { kind: "deploy.finished", key: "api" }, createdBy: "test" }, { maxPerObjective: 0, defaultTtlSec: 0 });
  miss("first-miss");
  const crowded = await newSituation("one");
  assert.match(crowded, /first-miss.*"omitted":1/s);
  assert.doesNotMatch(crowded, /deploy\.finished/);
  assert.match(await newSituation("two"), /deploy\.finished/, "the omitted watch was never counted as shown");
  assert.equal(await newSituation("three"), "");
  miss("second-miss");
  assert.match(await newSituation("four"), /second-miss/);
  assert.equal(await newSituation("five"), "", "the watch is still in the transcript");
  f.daemon.observe.watches.unwatch(objectiveId);
  assert.equal(await newSituation("six"), SITUATION_TOMBSTONE);
});

test("cron settlement records skips quietly unless the job opts in, and still signals successes and failures", async t => {
  const { daemon, cfg } = await fixture(t);
  const job = daemon.cron.upsertJob({ name: "quiet", scheduleKind: "every", scheduleExpr: "1h",
    payloadKind: "agentTurn", payloadText: "check", triggerScript: "return {fire:false}" });
  const statuses = () => daemon.db.listSignalsSince(0, { kinds: ["cron.run"] }).map(s => s.payload?.status);
  assert.equal((await daemon.cron.runNow(job.id)).status, "skipped");
  assert.deepEqual(statuses(), []);
  cfg.signals.skippedCronJobIds = [job.id];
  assert.equal((await daemon.cron.runNow(job.id)).status, "skipped");
  for (const command of ["true", "false"]) {
    const commandJob = daemon.cron.upsertJob({ name: command, scheduleKind: "every", scheduleExpr: "1h",
      payloadKind: "command", payloadText: command });
    await daemon.cron.runNow(commandJob.id);
  }
  assert.deepEqual(statuses(), ["skipped", "ok", "error"]);
});

test("plugin log levels apply to existing loggers and metadata stays on one line", async t => {
  const { cfg, harness } = await fixture(t);
  const output: unknown[][] = [];
  for (const level of ["debug", "info", "warn", "error"] as const) t.mock.method(console, level, (...args: unknown[]) => output.push(args));
  const log = harness.api.host.logger;
  log.debug("quiet");
  log.info("first\nline", { value: "two\nlines", count: 1n });
  cfg.service.logLevel = "error";
  log.warn("quiet");
  log.error("failure");
  cfg.service.logLevel = "debug";
  log.debug("trace");
  assert.deepEqual(output, [['[signals-e2e] first\\nline {"value":"two\\nlines","count":"1"}'], ["[signals-e2e] failure"], ["[signals-e2e] trace"]]);
});

test("wake errors retain the original stack and cause in one warning line", async t => {
  const { daemon, userTurn } = await fixture(t);
  const failure = new Error("outer\nmessage", { cause: new Error("inner") });
  daemon.engine.registerWakeContributor({ id: "stack-probe", async contribute() { throw failure; } });
  const warn = t.mock.method(console, "warn", () => {});
  await userTurn(owner, "wake");
  const lines = warn.mock.calls.map(c => String(c.arguments[0])).filter(line => line.includes("stack-probe"));
  assert.equal(lines.length, 1);
  assert.doesNotMatch(lines[0], /[\r\n]/);
  const { error } = JSON.parse(lines[0]);
  assert.equal(error.stack, failure.stack);
  assert.equal(error.cause.message, "inner");
});
