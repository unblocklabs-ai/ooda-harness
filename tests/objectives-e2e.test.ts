import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import test, { type TestContext } from "node:test";
import {
  type OodaPluginApi, type Principal, type RunnerTurnRequest, type RunnerTurnResult,
} from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { createObjectivesOperatorApi } from "../src/objectives/tools.ts";
import { StateDb } from "../src/store/db.ts";
import { schema } from "../src/store/schema.ts";
import type { ObjectiveRecord, OodaConfig } from "../src/types.ts";
import { waitForChild } from "./helpers/subagents.ts";
import { responsesServer } from "./helpers/responses-server.ts";

// Release-gate end-to-end proofs for the v0.0.21 objective tracker (spec §9). Every test drives a real
// OodaDaemon (engine, SubagentManager, ObjectiveDirector, CronScheduler, LocalApiServer, StateDb) through a
// fixture plugin whose runner, medium, and tools are scripted in-process. No network, no sleeps.

const PLUGIN_ID = "objectives-e2e";
const MEDIUM = "fx";
const SENTINEL = "OWNER_PRIVATE_SENTINEL_XYZ";

const guest: Principal = { medium: MEDIUM, channelId: "C-shared", chatType: "channel", userId: "U-guest", senderVerified: true };
const owner: Principal = { medium: MEDIUM, channelId: "D-owner", chatType: "direct", userId: "U-owner", senderVerified: true };
const ownerSecondDm: Principal = { ...owner, channelId: "D-owner-2" };
const ownerInShared: Principal = { ...owner, channelId: "C-shared", chatType: "channel" };

type CapturedTurn = Pick<RunnerTurnRequest, "sessionKey" | "sessionId" | "conversationId" | "runId" | "lane" | "principal"
  | "systemPrompt" | "prompt" | "wakeContextBlocks" | "thinkingLevel" | "originPrincipal"> & { allowedToolNames: string[] };
type ToolResult = Awaited<ReturnType<OodaPluginApi["host"]["executeTool"]>>;
type Call = (name: string, args: Record<string, unknown>) => Promise<ToolResult>;
type Reply = string | Partial<RunnerTurnResult> | undefined;
type Handler = (req: RunnerTurnRequest, call: Call) => Reply | Promise<Reply>;
type Delivery = { target: { channelId: string; threadId?: string | null }; text: string; runId?: string };

interface Deferred<T = void> { promise: Promise<T>; resolve: (value: T) => void }
function deferred<T = void>(): Deferred<T> {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((yes) => { resolve = yes; });
  return { promise, resolve };
}

/** In-process plugin state the test scripts directly. */
class Harness {
  api!: OodaPluginApi;
  readonly turns: CapturedTurn[] = [];
  readonly deliveries: Delivery[] = [];
  /** First handler returning non-undefined wins; otherwise the turn replies `ack:<lane>`. */
  handlers: Handler[] = [];
  private callSeq = 0;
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
          principal: structuredClone(req.principal), systemPrompt: req.systemPrompt, prompt: req.prompt,
          wakeContextBlocks: [...req.wakeContextBlocks], thinkingLevel: req.thinkingLevel,
          originPrincipal: req.originPrincipal && structuredClone(req.originPrincipal), allowedToolNames: [...req.allowedToolNames ?? []],
        };
        harness.turns.push(captured);
        const call: Call = (name, args) => host.executeTool(name, args, { runId: req.runId, toolCallId: `call-${++harness.callSeq}` });
        let reply: Reply;
        for (const handler of harness.handlers) {
          reply = await handler(req, call);
          if (reply !== undefined) break;
        }
        const base = { runId: req.runId, sessionId: req.sessionId, runner: "fixture-model", model: "fixture", durationMs: 1 };
        if (reply === undefined) return { ...base, text: `ack:${req.lane}` };
        return typeof reply === "string" ? { ...base, text: reply } : { ...base, text: "", ...reply };
      },
      async steer() { return false; },
      async abort() { return false; },
      async dispose() {},
    });
    api.registerMedium({
      id: MEDIUM,
      async start() {},
      async stop() {},
      async deliver(target, text, opts) {
        const delivery = { target: { channelId: target.channelId, threadId: target.threadId ?? null }, text, runId: opts?.runId };
        harness.deliveries.push(delivery);
        return { messageId: `msg-${harness.deliveries.length}` };
      },
    });
    api.registerTool({
      name: "fx_lookup", label: "Lookup", description: "Read-only fixture lookup",
      parameters: { type: "object" }, async execute() { return { content: [{ type: "text", text: "nothing" }] }; },
    });
  }

}

declare global {
  // eslint-disable-next-line no-var
  var __objectivesE2E: ((api: OodaPluginApi) => void) | undefined;
}

interface FixtureOptions {
  configure?: (cfg: OodaConfig) => void;
  /** Seed state before the daemon boots (e.g. an older on-disk snapshot). */
  beforeStart?: (paths: { root: string; dbPath: string }) => void | Promise<void>;
}

async function fixture(t: TestContext, opts: FixtureOptions = {}) {
  const root = await mkdtemp(join(tmpdir(), "ooda-objectives-e2e-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const configPath = join(root, "ooda.json");
  const cfg = defaultConfig();
  cfg.config.hotReload = false;
  Object.assign(cfg.agent, { workspace: root, stateDir: join(root, "state"), skillsDirs: [] });
  Object.assign(cfg.api, { port: 0, socketPath: join(root, "ooda.sock"), token: "fixture-token" });
  cfg.cron.heartbeat.enabled = false;
  cfg.cron.pollIntervalMs = 3_600_000;
  cfg.runtime.backend = "fixture-model";
  cfg.permissions.admin = ["U-owner"];
  cfg.plugins = [{ id: PLUGIN_ID, package: PLUGIN_ID }];
  opts.configure?.(cfg);
  const pkg = join(root, "node_modules", PLUGIN_ID);
  await mkdir(pkg, { recursive: true });
  await writeFile(join(pkg, "package.json"), JSON.stringify({ type: "module" }));
  await writeFile(join(pkg, "ooda.plugin.json"), JSON.stringify({ id: PLUGIN_ID, name: "Objectives E2E", version: "0.1.0",
    sdkApiVersion: 1, entry: "./main.js" }));
  await writeFile(join(pkg, "main.js"), "export default { register(api) { globalThis.__objectivesE2E(api); } };\n");
  await writeFile(join(root, "USER.md"), `# Owner profile\nPrivate note: ${SENTINEL}\n`);
  await writeFile(configPath, JSON.stringify(cfg));
  await mkdir(cfg.agent.stateDir, { recursive: true });
  await opts.beforeStart?.({ root, dbPath: join(cfg.agent.stateDir, "ooda.db") });
  const harness = new Harness();
  globalThis.__objectivesE2E = (api) => harness.register(api);
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const bound = await daemon.start();
  // A second connection stands in for wall-clock travel and older writers.
  const raw = new DatabaseSync(daemon.db.dbPath);
  raw.exec("PRAGMA busy_timeout = 2000");
  t.after(() => raw.close());

  let eventSeq = 0;
  /** A real user turn: commit ingress, dispatch, run the scripted runner. */
  const userTurn = async (principal: Principal, prompt: string, handler?: Handler) => {
    if (handler) harness.handlers.unshift(handler);
    try {
      const sessionKey = sessionKeyOf(principal);
      const receipt = harness.api.host.commitIngress({
        eventKey: `evt-${++eventSeq}`, sessionKey, prompt, principal: { ...principal, messageId: `m-${eventSeq}` }, lane: "user",
      });
      assert.ok(receipt.accepted, `ingress for ${sessionKey} accepted`);
      return await harness.api.host.dispatchTurn({
        sessionId: receipt.sessionId, ingressEventId: receipt.eventId, sessionKey, prompt,
        principal: { ...principal, messageId: `m-${eventSeq}` }, lane: "user",
      });
    } finally {
      if (handler) harness.handlers.splice(harness.handlers.indexOf(handler), 1);
    }
  };
  /** Run `objectives` (or any tool) from a real user turn in the given conversation. */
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
  const objective = (id: string) => {
    const record = daemon.db.getObjective(id);
    assert.ok(record, `objective ${id} exists`);
    return record;
  };
  const setObjective = (id: string, fields: Record<string, number | string | null>) => {
    const columns = Object.keys(fields);
    raw.prepare(`UPDATE objectives SET ${columns.map((name) => `${name} = ?`).join(", ")} WHERE objective_id = ?`)
      .run(...columns.map((name) => fields[name]), id);
  };
  const due = (id: string) => setObjective(id, { next_check_at: Date.now() - 1 });
  return { root, cfg: daemon.cfg, daemon, harness, raw, bound, userTurn, toolAs, createObjective, objective, setObjective, due };
}

function sessionKeyOf(principal: Principal) {
  return `${principal.medium}:${principal.channelId}${principal.threadId ? `:${principal.threadId}` : ""}`;
}

function detailsOf<T = Record<string, unknown>>(out: ToolResult): T {
  assert.ok(!out.isError, `tool failed: ${JSON.stringify(out.content)}`);
  return out.details as T;
}

function errorText(out: ToolResult): string {
  assert.equal(out.isError, true, `expected tool failure, got ${JSON.stringify(out.details)}`);
  return JSON.stringify(out.content);
}

type SpawnDetails = { runId: string; childSessionId: string; objectiveId?: string };

/** Subagent turns whose prompt includes HOLD block until aborted; everything else finishes at once. */
function holdUntilAborted(started?: (req: RunnerTurnRequest) => void): Handler {
  return async (req) => {
    if (req.lane !== "subagent" || !req.prompt.includes("HOLD")) return;
    started?.(req);
    await new Promise<void>((resolve) => {
      if (req.signal?.aborted) resolve();
      else req.signal?.addEventListener("abort", () => resolve(), { once: true });
    });
    return { text: "", aborted: true };
  };
}

test("gate 2: concurrent resumes create parallel attempts; cancelling kills both, and only a new pass reopens the goal", async (t) => {
  const { daemon, harness, raw, userTurn, toolAs, createObjective, objective } = await fixture(t);
  const started: string[] = [];
  const running = deferred();
  harness.handlers.push(holdUntilAborted((req) => { started.push(req.sessionKey); running.resolve(); }));
  const id = await createObjective(owner, "HOLD the line", "HOLD until cancelled");

  // Two assignments can start in one turn.
  let results!: ToolResult[];
  await userTurn(owner, "race two spawns", async (req, call) => {
    if (req.lane !== "user" || req.prompt !== "race two spawns") return;
    results = await Promise.all([call("spawn_orchestrator", { objectiveId: id, fork: false }),
      call("spawn_orchestrator", { objectiveId: id, fork: false })]);
    return "raced";
  });
  const ok = results.filter((result) => !result.isError);
  assert.equal(ok.length, 2, JSON.stringify(results.map(({ content }) => content)));
  await running.promise;
  const attempts = () => Number(raw.prepare("SELECT COUNT(*) AS n FROM child_runs WHERE objective_id = ?").get(id)?.n);
  assert.equal(attempts(), 2);

  // Cancelling through the objectives tool kills the running attempt tree.
  detailsOf(await toolAs(owner, "objectives", { action: "update", objectiveId: id, status: "cancelled" }));
  for (const result of ok) {
    const killed = await waitForChild(daemon.subagents, (result.details as SpawnDetails).runId);
    assert.equal(killed?.status, "killed");
  }
  assert.equal(objective(id).status, "cancelled", "the kill's terminal commit never resurrects the objective");
  assert.match(errorText(await toolAs(owner, "objectives", { action: "amend", objectiveId: id, title: "Edited" })), /cancelled; use continue to reopen it/);
  detailsOf(await toolAs(owner, "objectives", { action: "continue", objectiveId: id, objective: "one more try" }));
  assert.deepEqual([objective(id).status, objective(id).closedAt, attempts()], ["open", null, 3]);
});

test("gate 4: a v0.0.20 snapshot upgrades additively and an older writer's terminal row reconciles on boot", async (t) => {
  let objectiveId!: string;
  let runId!: string;
  const { daemon, harness } = await fixture(t, {
    beforeStart: ({ dbPath }) => {
      // v0.0.20: baseline schema, user_version 1, no objectives tables or objective columns.
      const v20 = new DatabaseSync(dbPath);
      try { v20.exec(`${schema} PRAGMA user_version = 1;`); }
      finally { v20.close(); }
      const columns = (file: string, table: string) => {
        const probe = new DatabaseSync(file, { readOnly: true });
        try { return probe.prepare("SELECT name FROM pragma_table_info(?)").all(table).map(({ name }) => String(name)); }
        finally { probe.close(); }
      };
      assert.ok(!columns(dbPath, "child_runs").includes("objective_id"));
      assert.ok(!columns(dbPath, "cron_jobs").includes("objective_mode"));
      assert.deepEqual(columns(dbPath, "objectives"), []);
      assert.equal(StateDb.inspectDatabase(dbPath).validOodaSchema, true);

      // v0.0.21 opens it: additive DDL, same schema version.
      const db = new StateDb(dbPath);
      try {
        assert.equal(db.getSchemaVersion(), 1);
        assert.ok(columns(dbPath, "child_runs").includes("objective_id"));
        assert.ok(columns(dbPath, "cron_jobs").includes("objective_mode"));
        const ingress = { eventKey: "v20", sessionKey: sessionKeyOf(owner), prompt: "Renew the domain", principal: owner };
        const { sessionId, conversationId } = db.commitIngress(ingress);
        runId = "run-v20";
        const now = Date.now();
        const { objective } = db.createChildRun(
          { sessionKey: `subagent:${runId}`, principal: { medium: "subagent", chatType: "internal" }, lane: "subagent" },
          { runId, parentSessionId: sessionId, label: "Renew domain", task: "Renew the domain", runner: "fixture-model", model: null,
            status: "running", medium: MEDIUM, channelId: "D-owner", threadId: null, cardMessageId: null, startedAt: now, endedAt: null,
            resultText: null, error: null, telemetry: { depth: 1, profile: "orchestrator", isOrchestrator: true, phase: null,
              lastActivityAt: now, progressNote: null, lastTool: null } },
          true, undefined, {
            mode: "create", title: "Renew domain", objective: "Renew the domain before it lapses",
            originConversationId: conversationId, originMedium: MEDIUM, originAccountId: null, originChannelId: "D-owner",
            originThreadId: null, originChatType: "direct", originPrincipal: owner,
            authorityCeiling: { toolCap: ["fx_lookup"], spawnerLane: "user", spawnerPrincipal: { ...owner, isOwner: true } },
          });
        objectiveId = objective!.objectiveId;
      } finally { db.close(); }
      assert.equal(StateDb.inspectDatabase(dbPath).validOodaSchema, true);

      // A rolled-back v0.0.20 binary reads and writes with only the columns it knows about.
      const old = new DatabaseSync(dbPath);
      try {
        assert.equal(old.prepare("PRAGMA user_version").get()?.user_version, 1);
        old.prepare("UPDATE child_runs SET status = 'failed', ended_at = ?, error = 'old binary' WHERE run_id = ?").run(Date.now(), runId);
      } finally { old.close(); }
      assert.equal(StateDb.inspectDatabase(dbPath).validOodaSchema, true);
    },
  });
  // v0.0.21 boots again and reconciles the objective the older writer left behind.
  assert.equal(daemon.status().schemaVersion, 1);
  assert.equal(StateDb.inspectDatabase(daemon.db.dbPath).validOodaSchema, true);
  const reconciled = daemon.db.getObjective(objectiveId)!;
  assert.equal(reconciled.status, "open");
  await daemon.subagents.settleSession(daemon.db.getChildRun(runId)!.parentSessionId);
  assert.equal(daemon.db.getChildRun(runId)?.status, "failed");
  assert.equal(daemon.db.getChildRun(runId)?.resolution, "resolved");
  const wakes = harness.turns.filter(({ prompt }) => prompt.includes("old binary"));
  assert.equal(wakes.length, 1);
  assert.deepEqual(wakes[0].allowedToolNames, ["fx_lookup"]);
});

test("objective create and update floor immediate checks and preserve explicit removal", async t => {
  const { toolAs, objective } = await fixture(t);
  const before = Date.now();
  const { objective: { objectiveId } } = detailsOf<{ objective: ObjectiveRecord }>(await toolAs(owner, "objectives",
    { action: "create", title: "Check", objective: "Check", nextCheckAt: 1 }));
  assert.ok(objective(objectiveId).nextCheckAt! >= before + 10_000);
  const update = (nextCheckAt: number | null) => toolAs(owner, "objectives", { action: "update", objectiveId, nextCheckAt });
  const now = Date.now();
  detailsOf(await update(now));
  assert.ok(objective(objectiveId).nextCheckAt! >= now + 10_000);
  detailsOf(await update(null));
  assert.equal(objective(objectiveId).nextCheckAt, null);
});

test("a failed timer turn releases the same wait for retry and leaves its goal as Mouth left it", async t => {
  const { daemon, harness, createObjective, toolAs, raw, objective } = await fixture(t);
  const objectiveId = await createObjective(owner, "Supplier");
  detailsOf(await toolAs(owner, "objectives", { action: "wait", objectiveId, reason: "supplier reply", until: Date.now() + 60_000 }));
  const timer = raw.prepare("UPDATE inbox SET due_at = 1 WHERE kind = 'timer' RETURNING id").get()!;
  harness.handlers.push(req => { if (req.prompt.includes("supplier reply")) throw new Error("timer turn failed"); });
  const now = Date.now();
  daemon.director.drain();
  await daemon.subagents.settleSession(daemon.db.getSessionByKey(sessionKeyOf(owner))!.sessionId);
  assert.equal(objective(objectiveId).status, "blocked");
  const [retry] = daemon.db.listDueInboxItems(now + 3_600_000);
  assert.equal(retry?.id, timer.id);
  assert.ok(retry.dueAt >= now + 300_000);
});

test("hot-disable returns a running assignment through the direct completion wake", async t => {
  const { daemon, harness, toolAs, root } = await fixture(t);
  const release = deferred();
  harness.handlers.push(async req => { if (req.lane === "subagent") { await release.promise; return "Work finished"; } });
  const child = detailsOf<SpawnDetails>(await toolAs(owner, "spawn_orchestrator", { objective: "Investigate" }));
  assert.ok(child.objectiveId);
  await writeFile(join(root, "ooda.json"), JSON.stringify({ ...daemon.cfg, objectives: { ...daemon.cfg.objectives, enabled: false } }));
  await daemon.reloadConfig();
  release.resolve();
  await daemon.subagents.settleSession(daemon.db.getSessionByKey(sessionKeyOf(owner))!.sessionId);
  assert.deepEqual(harness.deliveries.map(d => d.target.channelId), [owner.channelId]);
  assert.match(harness.turns.at(-1)!.prompt, /Internal child completion:[^]*Work finished/);
});

test("a Director drain failure cannot suppress isolated cron session cleanup", async t => {
  const { daemon } = await fixture(t);
  const ended: string[] = [];
  daemon.bus.on("session.ephemeralEnded", event => { ended.push(event.sessionId); });
  const job = daemon.cron.upsertJob({ name: "Report", scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn",
    payloadText: "Check", sessionTarget: "isolated" });
  t.mock.method(daemon.director, "drain", () => { throw new Error("inbox unavailable"); }, { times: 1 });
  const run = await daemon.cron.runNow(job.id);
  assert.equal(run.status, "ok");
  assert.deepEqual(ended, [run.sessionId]);
});

test("re-enabling objectives preserves an in-flight Director claim", { timeout: 10000 }, async t => {
  const { daemon, harness, root, createObjective, due, raw } = await fixture(t);
  const id = await createObjective(owner, "Review");
  const entered = deferred();
  const release = deferred();
  harness.handlers.push(async req => {
    if (!req.prompt.includes("A scheduled check is due")) return;
    entered.resolve();
    await release.promise;
    return "Done";
  });
  due(id);
  daemon.director.drain();
  await entered.promise;
  try {
    for (const enabled of [false, true]) {
      await writeFile(join(root, "ooda.json"), JSON.stringify({ ...daemon.cfg, objectives: { ...daemon.cfg.objectives, enabled } }));
      await daemon.reloadConfig();
      assert.equal(daemon.cfg.objectives.enabled, enabled);
    }
    assert.ok(raw.prepare("SELECT claimed_at FROM inbox WHERE objective_id = ? AND kind = 'timer'").get(id)?.claimed_at);
  } finally { release.resolve(); }
  await daemon.subagents.settleSession(daemon.db.getSessionByKey(sessionKeyOf(owner))!.sessionId);
  assert.equal(harness.turns.filter(turn => turn.prompt.includes("A scheduled check is due")).length, 1);
});

test("creatorless cron failures use the announce conversation and re-arm after a clean run", async t => {
  const { daemon, userTurn, raw, harness } = await fixture(t);
  await userTurn(guest, "Begin");
  const session = daemon.db.getSessionByKey(sessionKeyOf(guest))!;
  const job = daemon.cron.upsertJob({ name: "Broken", scheduleKind: "every", scheduleExpr: "1h", payloadKind: "command",
    payloadText: "false", deliveryMode: "announce", deliveryMedium: MEDIUM, deliveryChannel: guest.channelId });
  const run = async (ok: boolean) => {
    assert.equal((await daemon.cron.runNow(job.id)).status, ok ? "ok" : "error");
    await daemon.subagents.settleSession(session.sessionId);
  };
  const notices = () => raw.prepare("SELECT conversation_id FROM inbox WHERE kind = 'cron_result'").all().map(row => row.conversation_id);
  for (let i = 0; i < 3; i++) await run(false);
  assert.deepEqual(notices(), [session.conversationId]);
  daemon.cron.upsertJob({ id: job.id, payloadText: "true" });
  await run(true);
  daemon.cron.upsertJob({ id: job.id, payloadText: "false" });
  await run(false);
  assert.deepEqual(notices(), [session.conversationId, session.conversationId]);
  assert.deepEqual(harness.turns.filter(turn => turn.prompt.includes("Cron failure:")).map(turn => turn.sessionId),
    [session.sessionId, session.sessionId]);
});

test("cron failures reach the creator once per incident, including fail-open trigger errors after successful payloads", async (t) => {
  const { daemon, toolAs, harness, raw } = await fixture(t);
  const { job } = detailsOf<{ job: { id: string } }>(await toolAs(owner, "cron", {
    action: "add", name: "Daily digest", scheduleKind: "every", scheduleExpr: "1h", payloadKind: "command",
    payloadText: "false", deliveryMode: "announce", deliveryMedium: MEDIUM, deliveryChannel: "C-elsewhere",
  }));
  const session = daemon.db.getSessionByKey(sessionKeyOf(owner))!;
  const failure = await daemon.cron.runNow(job.id);
  assert.equal(failure.status, "error");
  await daemon.subagents.settleSession(session.sessionId);
  assert.equal((await daemon.cron.runNow(job.id)).status, "error");
  daemon.cron.upsertJob({ id: job.id, payloadText: "true" });
  assert.equal((await daemon.cron.runNow(job.id)).status, "ok");
  daemon.cron.upsertJob({ id: job.id, triggerScript: 'throw Error("sensor offline")', triggerOnError: "fail_open" });
  const trigger = await daemon.cron.runNow(job.id);
  assert.equal(trigger.status, "ok");
  assert.match(trigger.error ?? "", /sensor offline/);
  daemon.cron.upsertJob({ id: job.id, payloadText: "false", objectiveMode: "off" });
  assert.equal((await daemon.cron.runNow(job.id)).status, "error");
  daemon.cron.upsertJob({ id: job.id, payloadText: "true", triggerScript: null, objectiveMode: "on_failure" });
  assert.equal((await daemon.cron.runNow(job.id)).status, "ok");
  await daemon.subagents.settleSession(session.sessionId);
  const items = raw.prepare("SELECT * FROM inbox WHERE kind = 'cron_result' ORDER BY id").all();
  assert.deepEqual(items.map(item => item.event_key), [failure, trigger].map(run => `cron_result:${run.id}`));
  assert.ok(items.every(item => item.done_at && item.conversation_id === session.conversationId));
  const wakes = harness.turns.filter(turn => turn.prompt.includes("Cron failure:"));
  assert.ok(wakes.every(turn => turn.sessionKey === session.sessionKey));
  for (const wake of wakes) assert.equal(harness.deliveries.find(({ runId }) => runId === wake.runId)?.target.channelId, owner.channelId);
  assert.ok(wakes.some(turn => turn.prompt.includes(trigger.id) && turn.prompt.includes("Do not repeat it")));
  assert.deepEqual(daemon.db.listObjectives({}), []);
});

test("gate 4: the wake contributor skips warm chat and never leaks a private DM objective", async (t) => {
  const { baseUrl, requests } = await responsesServer<{ input: Array<{ role?: string; content?: unknown }> }>(t, () => "ack");
  const { daemon, userTurn } = await fixture(t, {
    configure: (cfg) => {
      cfg.permissions.audienceIsolation = "strict";
      Object.assign(cfg.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off" });
      cfg.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
    },
  });
  const wireTexts = (req: { input: Array<{ role?: string; content?: unknown }> }) =>
    req.input.flatMap((item) => typeof item.content === "string" ? [item.content]
      : Array.isArray(item.content) ? item.content.flatMap((part) => typeof (part as { text?: unknown }).text === "string" ? [(part as { text: string }).text] : []) : []);
  const objectiveBlocks = async (principal: Principal, prompt: string) => {
    const before = requests.length;
    await userTurn(principal, prompt);
    const sent = requests.slice(before).flatMap(wireTexts);
    return sent.flatMap((text) => text.match(/<open_objectives>[\s\S]*?<\/open_objectives>/g) ?? []);
  };
  await userTurn(owner, "seed owner DM");
  const ownerConv = daemon.db.getSessionByKey(`${MEDIUM}:${owner.channelId}`)!.conversationId;
  const id = daemon.db.createObjective({
    title: "PRIVATE_TITLE wire the deposit", objective: "PRIVATE_GOAL wire the house deposit",
    originConversationId: ownerConv, originMedium: MEDIUM, originAccountId: null, originChannelId: owner.channelId ?? null,
    originThreadId: null, originChatType: "direct", originPrincipal: owner,
    authorityCeiling: { toolCap: ["objectives"], spawnerLane: "user" }, now: Date.now(),
  }).objectiveId;

  const first = await objectiveBlocks(owner, "turn 1");
  assert.deepEqual(first, []);
  assert.deepEqual(await objectiveBlocks(owner, "turn 2"), [], "unchanged state emits nothing");

  // Visibility: the shared channel never sees the owner's DM objective; a second owner DM sees it cross-thread.
  const shared = await objectiveBlocks(ownerInShared, "shared channel turn");
  assert.ok(shared.every((block) => !block.includes(id) && !block.includes("PRIVATE")));
  const [other] = await objectiveBlocks(ownerSecondDm, "second DM turn");
  assert.ok(other, "same verified principal in another private DM gets a cross-thread block");
  const payload = JSON.parse(other.split("\n")[2]);
  assert.deepEqual(payload.otherThreads.map(({ id: otherId }: { id: string }) => otherId), [id]);
  assert.equal(payload.thread, undefined);

  daemon.db.updateObjective({ objectiveId: id, status: "achieved", author: "user:owner", note: "Done", now: Date.now() });
  const afterClose = await objectiveBlocks(ownerSecondDm, "after close");
  assert.equal(afterClose.at(-1), "<open_objectives>none</open_objectives>");
  const afterTombstone = await objectiveBlocks(ownerSecondDm, "after tombstone");
  assert.equal(afterTombstone.length, afterClose.length, "tombstone is not re-emitted");
  assert.deepEqual(await objectiveBlocks(owner, "turn 3"), []);
  assert.deepEqual(await objectiveBlocks(owner, "turn 4"), [], "warm chat stays quiet");
});

test("gate 4: spawn_orchestrator aliases profile default and inherits the orchestrator thinking level", async (t) => {
  const { daemon, harness, toolAs } = await fixture(t, {
    configure: (cfg) => { cfg.subagents.profiles = { orchestrator: { thinkingLevel: "high" } }; },
  });
  const childTurn = async (args: Record<string, unknown>) => {
    const spawned = detailsOf<SpawnDetails>(await toolAs(owner, "spawn_orchestrator", { fork: false, ...args }));
    await waitForChild(daemon.subagents, spawned.runId);
    const child = daemon.db.getChildRun(spawned.runId)!;
    const turn = harness.turns.find(({ sessionId }) => sessionId === spawned.childSessionId)!;
    return { child, turn, spawned };
  };
  const aliased = await childTurn({ objective: "Aliased default profile", profile: "default" });
  assert.equal(aliased.child.telemetry?.profile, "orchestrator");
  assert.equal(aliased.child.telemetry?.isOrchestrator, true);
  assert.ok(aliased.spawned.objectiveId, "the aliased orchestrator is objective-tracked");
  assert.equal(aliased.turn.lane, "subagent");
  assert.equal(aliased.turn.thinkingLevel, "high");

  const inherited = await childTurn({ objective: "Inherited thinking level" });
  assert.equal(inherited.turn.thinkingLevel, "high");

  const explicit = await childTurn({ objective: "Explicit thinking level", thinkingLevel: "low" });
  assert.equal(explicit.turn.thinkingLevel, "low");
  assert.equal(explicit.child.telemetry?.thinkingLevel, "low");
});

function unixRequest(socketPath: string, method: "GET" | "POST", path: string, body?: object) {
  return new Promise<{ status?: number; json: Record<string, unknown> }>((resolve, reject) => {
    const req = request({ socketPath, path, method, ...(body && { headers: { "content-type": "application/json" } }) }, async (res) => {
      try {
        let text = "";
        for await (const chunk of res.setEncoding("utf8")) text += chunk;
        resolve({ status: res.statusCode, json: text ? JSON.parse(text) : {} });
      } catch (err) { reject(err); }
    });
    req.once("error", reject);
    req.end(body === undefined ? undefined : JSON.stringify(body));
  });
}

test("a revoked goal stays pending without a model turn until the original grant returns", async (t) => {
  const { daemon, harness, createObjective, due, raw } = await fixture(t);
  const id = await createObjective(owner, "Private renewal");
  const goal = daemon.db.getObjective(id)!;
  const session = daemon.db.getSessionByKey(sessionKeyOf(owner))!;
  const cap = (toolCap: string[]) => raw.prepare("UPDATE objectives SET authority_ceiling_json = ? WHERE objective_id = ?")
    .run(JSON.stringify({ ...goal.authorityCeiling, toolCap }), id);
  due(id);
  harness.turns.length = 0;
  for (const revoked of [[], ["removed_tool"]]) {
    cap(revoked);
    daemon.director.drain();
    await daemon.subagents.settleSession(session.sessionId);
    assert.equal(harness.turns.length, 0);
    assert.equal(daemon.db.listDueInboxItems().length, 1);
  }
  cap(["fx_lookup"]);
  await daemon.subagents.settleSession(session.sessionId);
  assert.deepEqual(harness.turns.map(turn => turn.allowedToolNames), [["fx_lookup"]]);
});

test("gate 4: the operator HTTP API lists, reads, sweeps, and closes objectives over the private socket", async (t) => {
  const { bound, daemon, harness, createObjective, objective, due } = await fixture(t, {
    configure: (cfg) => { cfg.permissions.audienceIsolation = "strict"; },
  });
  const socket = bound.apiSocket!;
  assert.ok(socket);
  const keep = await createObjective(owner, "Keep me open");
  const drop = await createObjective(guest, "Drop me");

  const listed = await unixRequest(socket, "GET", "/v1/objectives");
  assert.equal(listed.status, 200, JSON.stringify(listed.json));
  const ids = (listed.json.objectives as ObjectiveRecord[]).map(({ objectiveId }) => objectiveId).sort();
  assert.deepEqual(ids, [keep, drop].sort());

  const detail = await unixRequest(socket, "GET", `/v1/objectives/${encodeURIComponent(keep)}`);
  assert.equal(detail.status, 200);
  assert.equal((detail.json.objective as ObjectiveRecord).objectiveId, keep);
  assert.ok(Array.isArray(detail.json.notes) && Array.isArray(detail.json.conversations));
  assert.equal((await unixRequest(socket, "GET", "/v1/objectives/missing-objective")).status, 404);

  harness.turns.length = 0;
  due(keep);
  due(drop);
  const swept = await unixRequest(socket, "POST", "/v1/objectives/sweep", {});
  assert.equal(swept.status, 200, JSON.stringify(swept.json));
  for (const principal of [owner, guest]) {
    await daemon.subagents.settleSession(daemon.db.getSessionByKey(sessionKeyOf(principal))!.sessionId);
  }
  const turns = harness.turns.filter(({ prompt }) => prompt.includes("A scheduled check is due"));
  assert.equal(turns.length, 2);
  const shared = turns.find(turn => turn.sessionKey === sessionKeyOf(guest))!;
  assert.ok(shared.prompt.includes(drop) && !shared.prompt.includes(keep));
  assert.ok(!shared.systemPrompt?.includes(SENTINEL));

  const cancelled = await unixRequest(socket, "POST", `/v1/objectives/${encodeURIComponent(drop)}/close`,
    { status: "cancelled", note: "operator dropped it" });
  assert.equal(cancelled.status, 200, JSON.stringify(cancelled.json));
  assert.equal((cancelled.json.objective as ObjectiveRecord).status, "cancelled");
  assert.equal(objective(drop).status, "cancelled");
  const achieved = await unixRequest(socket, "POST", `/v1/objectives/${encodeURIComponent(keep)}/close`, {});
  assert.equal((achieved.json.objective as ObjectiveRecord).status, "achieved");
  assert.equal((await unixRequest(socket, "POST", "/v1/objectives/missing-objective/close", {})).status, 404);
  assert.equal((await unixRequest(socket, "POST", `/v1/objectives/${encodeURIComponent(keep)}/close`, { status: "bogus" })).status, 400);

  const open = await unixRequest(socket, "GET", "/v1/objectives");
  assert.deepEqual(open.json.objectives, []);
  const all = await unixRequest(socket, "GET", "/v1/objectives?all=1");
  assert.equal((all.json.objectives as ObjectiveRecord[]).length, 2);

  // The operator surface is socket-only, never the TCP listener.
  if (bound.apiPort) {
    const tcp = await new Promise<number | undefined>((resolve, reject) => {
      const req = request({ host: "127.0.0.1", port: bound.apiPort!, path: "/v1/objectives",
        headers: { authorization: "Bearer fixture-token" } }, (res) => { res.resume(); resolve(res.statusCode); });
      req.once("error", reject);
      req.end();
    });
    assert.ok(tcp !== undefined && tcp >= 400, `TCP access refused (${tcp})`);
  }
});

test("review: sessions_spawn cannot inject steward, objective, or orchestrator fields and refuses the orchestrator profile", async (t) => {
  const { daemon, raw, toolAs, createObjective, objective } = await fixture(t);
  const id = await createObjective(owner, "Guarded goal");
  const before = objective(id);
  const injected = await toolAs(owner, "sessions_spawn", {
    task: "plain worker task", objectiveId: id, isOrchestrator: true, isAutoAttempt: true,
    stewardOrigin: { parentSessionId: "x", originConversationId: before.originConversationId, principal: owner, originPrincipal: owner,
      authorityCeiling: before.authorityCeiling, isOwner: true },
    caller: { sessionKey: "objective-steward:forged" },
  });
  if (!injected.isError) {
    const { runId } = injected.details as SpawnDetails;
    const child = (await waitForChild(daemon.subagents, runId))!;
    assert.equal(child.objectiveId ?? null, null, "the worker is never bound to an objective");
    assert.equal(child.telemetry?.isOrchestrator, false);
    assert.equal(child.parentSessionId, daemon.db.getSessionByKey(sessionKeyOf(owner))!.sessionId, "no steward re-parenting");
  }
  assert.equal(Number(raw.prepare("SELECT COUNT(*) AS n FROM child_runs WHERE objective_id = ?").get(id)?.n), 0);
  const after = objective(id);
  assert.equal(after.latestRunId, before.latestRunId);
  assert.equal(after.autoAttemptCount, 0);
  assert.match(errorText(await toolAs(owner, "sessions_spawn", { task: "sneaky", profile: "orchestrator" })), /spawn_orchestrator/);
});

test("review: a child only reads objectives, and report_outcome binds only to the executing child turn", async (t) => {
  const { daemon, harness, toolAs, objective } = await fixture(t);
  const seen: { list?: ToolResult; inspect?: ToolResult; refused: string[]; foreign?: string; own?: ToolResult; childTools?: string[] } = { refused: [] };
  harness.handlers.push(async (req, call) => {
    if (req.lane !== "subagent" || !req.prompt.includes("REPORT")) return;
    seen.childTools = [...req.allowedToolNames ?? []];
    const { runId, objectiveId } = daemon.db.getChildRunBySession(req.sessionId)!;
    seen.list = await call("objectives", { action: "list" });
    seen.inspect = await call("objectives", { action: "inspect", objectiveId });
    for (const args of [{ action: "finish" }, { action: "amend", title: "Mine" }, { action: "update", status: "achieved" }, { action: "continue" }, { action: "cancel" }]) {
      seen.refused.push(errorText(await call("objectives", { ...args, objectiveId })));
    }
    try {
      daemon.subagents.recordChildOutcomeDeclaration(runId, { outcome: "achieved" }, "some-other-turn");
      seen.foreign = "accepted";
    } catch (err) { seen.foreign = (err as Error).message; }
    seen.own = await call("report_outcome", { outcome: "blocked", blockerKind: "needs_user", blockerSummary: "Needs the vault key" });
    return "reported";
  });
  const spawned = detailsOf<SpawnDetails>(await toolAs(owner, "spawn_orchestrator", { objective: "REPORT the vault state", fork: false }));
  const mainTurn = harness.turns.findLast(({ lane, prompt }) => lane === "user" && prompt === "tool spawn_orchestrator")!;
  assert.ok(!mainTurn.allowedToolNames.includes("report_outcome"), "the main lane never offers report_outcome");
  assert.ok(mainTurn.allowedToolNames.includes("objectives"));
  const child = await waitForChild(daemon.subagents, spawned.runId);
  assert.equal(child?.status, "completed");
  assert.ok(seen.childTools?.includes("report_outcome") && seen.childTools.includes("objectives"));
  // The goal began in a DM, yet its own child may read it.
  assert.deepEqual(detailsOf<{ objectives: ObjectiveRecord[] }>(seen.list!).objectives.map(({ objectiveId }) => objectiveId), [spawned.objectiveId]);
  assert.equal(detailsOf<{ objective: ObjectiveRecord }>(seen.inspect!).objective.objective, "REPORT the vault state");
  assert.ok(seen.refused.length === 5 && seen.refused.every((message) => message.includes("A child run can only read goals")), seen.refused.join());
  assert.match(seen.foreign ?? "", /active objective attempt/, "a foreign turn cannot declare for the child");
  assert.ok(!seen.own?.isError, JSON.stringify(seen.own?.content));
  assert.throws(() => daemon.subagents.recordChildOutcomeDeclaration(spawned.runId, { outcome: "achieved" }, child!.telemetry?.turnRunId),
    /active objective attempt/, "a finished child can no longer declare");
  assert.equal(child?.structuredReport?.outcome, "blocked");
  assert.equal(objective(spawned.objectiveId!).status, "open");
});

test("a goal closes, waits, parks, and reopens without mandatory fields, and update changes every field it offers", async (t) => {
  const { toolAs, createObjective, objective } = await fixture(t);
  const id = await createObjective(owner, "Loose goal");
  const act = async (action: string, args: Record<string, unknown> = {}) =>
    detailsOf<Record<string, unknown>>(await toolAs(owner, "objectives", { action, objectiveId: id, ...args }));
  assert.equal((await act("wait")).waitingUntil, null, "maxWaitSec 0: untimed");
  assert.deepEqual([objective(id).status, objective(id).blockerSummary], ["blocked", null]);
  await act("update", { status: "open", deliverables: ["report.md"], originalRequest: "please", continueUntil: "1h" });
  assert.deepEqual([objective(id).status, objective(id).deliverables, objective(id).originalRequest], ["open", ["report.md"], "please"]);
  await act("update", { status: "parked", deliverables: [] });
  assert.ok(objective(id).parkedAt !== null && !objective(id).deliverables.length);
  await act("update", { park: false });
  const finished = await act("finish");
  assert.deepEqual([finished.earlyFinish, finished.continueUntilRemainingMin, objective(id).status], [true, 60, "achieved"]);
  await act("update", { status: "open", continueUntil: null });
  assert.equal(objective(id).closedAt, null);
  assert.equal((await act("update", { status: "achieved", outcome: "concluded" })).earlyFinish, undefined);
  assert.equal(objective(id).terminalOutcome, "concluded");
  // update ends and blocks a goal exactly as finish and wait do.
  assert.match(errorText(await toolAs(owner, "objectives", { action: "update", objectiveId: id, status: "parked" })), /closed goal cannot be parked/);
  assert.match(errorText(await toolAs(owner, "objectives", { action: "update", objectiveId: id, status: "blocked" })), /finished; use continue/);
  await act("update", { status: "open", continueUntil: "1h" });
  const waiting = await act("update", { status: "blocked", reason: "supplier reply", until: "30m", title: "Loose end" });
  assert.ok(Date.parse(String(waiting.waitingUntil)) > Date.now() + 29 * 60_000);
  assert.deepEqual([objective(id).status, objective(id).blockerSummary, objective(id).title], ["blocked", "supplier reply", "Loose end"]);
  await act("update", { status: "blocked", title: "Renamed" });
  assert.equal(objective(id).blockerSummary, "supplier reply", "an edit that repeats the status leaves the wait alone");
  const closed = await act("update", { status: "achieved", summary: "Shipped" });
  assert.deepEqual([closed.earlyFinish, closed.continueUntilRemainingMin], [true, 60]);
  const { notes } = await act("inspect") as { notes: { kind: string; summary: string }[] };
  assert.deepEqual([notes.at(-1)!.kind, notes.at(-1)!.summary], ["finished", "Shipped"]);
});

test("review: sessions_search and sessions_list never reveal steward briefings or a private DM to a guest", async (t) => {
  const { daemon, userTurn, toolAs, createObjective } = await fixture(t);
  await createObjective(owner, "Renew the passport");
  await userTurn(owner, "OWNERSECRET my passport number is 123");
  await toolAs(guest, "objectives", { action: "list" }); // the guest's own session exists
  await daemon.engine.runTurn({ sessionKey: "objective-steward:legacy", principal: owner, prompt: "objective steward", lane: "user" });

  type Search = { results: { session: { sessionKey: string } }[] };
  const keys = (out: ToolResult) => detailsOf<Search>(out).results.map(({ session }) => session.sessionKey);
  // Both queries match real sessions (positive control below); the guest sees none of them.
  assert.deepEqual(keys(await toolAs(guest, "sessions_search", { query: "OWNERSECRET" })), [], "no owner DM leaks to the guest");
  assert.deepEqual(keys(await toolAs(guest, "sessions_search", { query: "objective steward" })), [], "no steward briefing leaks");
  const guestList = detailsOf<{ sessions: { sessionKey: string }[] }>(await toolAs(guest, "sessions_list", {}));
  assert.ok(guestList.sessions.some(({ sessionKey }) => sessionKey === sessionKeyOf(guest)), "the guest still lists its own session");
  assert.ok(guestList.sessions.every(({ sessionKey }) => !sessionKey.startsWith("objective-steward:") && sessionKey !== sessionKeyOf(owner)),
    JSON.stringify(guestList.sessions.map(({ sessionKey }) => sessionKey)));
  assert.match(errorText(await toolAs(guest, "sessions_history", { sessionKey: sessionKeyOf(owner) })), /not found|outside/i);

  // Positive control: the owner finds both.
  assert.ok(keys(await toolAs(owner, "sessions_search", { query: "OWNERSECRET" })).includes(sessionKeyOf(owner)));
  assert.ok(keys(await toolAs(owner, "sessions_search", { query: "objective steward" })).some((key) => key.startsWith("objective-steward:")));
});

test("a shared timer carries no private note and shared warm turns still see their goal", async t => {
  const { daemon, harness, userTurn, createObjective, due, raw } = await fixture(t);
  const objectiveId = await createObjective(ownerInShared, "Team review");
  await userTurn(owner, "Private DM");
  await userTurn(ownerInShared, "Status?");
  assert.match(harness.turns.at(-1)!.wakeContextBlocks.join(""), /Team review/);
  const dm = daemon.db.getSessionByKey(sessionKeyOf(owner))!;
  const shared = daemon.db.getSessionByKey(sessionKeyOf(ownerInShared))!;
  daemon.db.addObjectiveNote({ objectiveId, author: "owner", kind: "note", summary: SENTINEL, conversationId: dm.conversationId, now: Date.now() });
  due(objectiveId);
  daemon.director.drain();
  await daemon.subagents.settleSession(shared.sessionId);
  const wake = harness.turns.find(turn => turn.prompt.includes("A scheduled check is due"))!;
  assert.equal(wake.sessionId, shared.sessionId);
  assert.ok(!wake.prompt.includes(SENTINEL));
  assert.ok(!String(raw.prepare("SELECT payload_json FROM inbox WHERE kind = 'timer'").get()!.payload_json).includes(SENTINEL));
});

test("cron Director announcements use the job destination without borrowing its principal", async t => {
  const { daemon, harness } = await fixture(t);
  const principal: Principal = { medium: "cron", chatType: "internal", userId: "scheduler" };
  for (const announce of [true, false]) {
    const job = daemon.cron.upsertJob({ name: `Job ${announce}`, scheduleKind: "every", scheduleExpr: "1h", payloadKind: "command",
      payloadText: "true", deliveryMode: announce ? "announce" : "none", deliveryMedium: MEDIUM, deliveryChannel: "C-team", deliveryThreadTs: "1.0" });
    const session = daemon.db.ensureSession({ sessionKey: `cron:${job.id}`, lane: "cron", principal });
    const goal = daemon.db.createObjective({ source: "cron", cronJobId: job.id, cronJobInstanceId: daemon.db.getCronJob(job.id)!.instanceId,
      title: job.name, objective: "Inspect the digest", originConversationId: session.conversationId, originMedium: "cron",
      originChatType: "internal", originPrincipal: principal, originChannelId: null, originThreadId: null, originAccountId: null,
      authorityCeiling: { toolCap: ["fx_lookup"], spawnerLane: "cron", spawnerPrincipal: { ...principal, isOwner: false } }, nextCheckAt: 1, now: Date.now() });
    daemon.director.drain();
    const root = daemon.db.getLatestActiveRootSessionForConversation(session.conversationId)!;
    await daemon.subagents.settleSession(root.sessionId);
    const wake = harness.turns.find(turn => turn.prompt.includes(goal.objectiveId))!;
    assert.ok(wake);
    assert.equal(wake.principal.medium, "cron");
    assert.equal(wake.principal.channelId, undefined);
    assert.equal(wake.prompt.includes("No external reply channel"), !announce);
  }
  assert.deepEqual(harness.deliveries.map(d => d.target), [{ channelId: "C-team", threadId: "1.0" }]);
  assert.deepEqual(daemon.db.listPendingDeliveries().map(row => [row.medium, row.state]), [[MEDIUM, "delivered"]]);
});

test("operator achievement overrides minimum effort and stops the active assignment", async t => {
  const { daemon, harness, toolAs, objective } = await fixture(t);
  const running = deferred();
  harness.handlers.push(holdUntilAborted(() => running.resolve()));
  const { objective: { objectiveId } } = detailsOf<{ objective: ObjectiveRecord }>(await toolAs(owner, "objectives",
    { action: "start", objective: "HOLD until release", continueUntil: "2h" }));
  await running.promise;
  assert.ok(objective(objectiveId).continueUntil! > Date.now());
  const operator = createObjectivesOperatorApi({ db: daemon.db, sweep: async () => {},
    onCancelObjective: async (id, reason) => { daemon.subagents.cancelActiveRunsForObjective(id, reason); } });
  await operator.close(objectiveId);
  const [child] = daemon.db.listObjectiveRuns(objectiveId);
  assert.equal((await waitForChild(daemon.subagents, child.runId))?.status, "killed");
  assert.equal(objective(objectiveId).status, "achieved");
  assert.equal(daemon.db.getChildRun(child.runId)?.resolution, "dismissed");
});

test("a failed Director turn resolves only reports presented before its wait decision", async t => {
  const { daemon, harness, createObjective, raw } = await fixture(t);
  const id = await createObjective(owner, "Review");
  const runs: string[] = [];
  harness.handlers.push(async (req, call) => {
    if (!req.prompt.includes("Assignment report:")) return;
    detailsOf(await call("objectives", { action: "wait", objectiveId: id, reason: "approval" }));
    daemon.db.resolveLedgerEntry(runs[1], "retried", "earlier decision");
    daemon.db.resolveLedgerEntry(runs[2], "dismissed", "earlier decision");
    const unseen = daemon.db.getChildRun(runs[3])!;
    daemon.db.finishChildRun({ ...unseen, status: "completed", endedAt: Date.now() + 60_000, resultText: "unseen" });
    throw new Error("failure after wait");
  });
  const parent = daemon.db.getSessionByKey(sessionKeyOf(owner))!;
  for (let index = 0; index < 4; index++) {
    const runId = `review-${index}`;
    runs.push(runId);
    const { child } = daemon.db.createChildRun(
      { sessionKey: `subagent:${runId}`, principal: { medium: "subagent", chatType: "internal" }, lane: "subagent" },
      { runId, parentSessionId: parent.sessionId, label: "Review", task: "Review", runner: "fixture-model", model: null,
        status: "running", medium: MEDIUM, channelId: owner.channelId!, threadId: null, cardMessageId: null, startedAt: Date.now(), endedAt: null,
        resultText: null, error: null, telemetry: { depth: 1, profile: "orchestrator", isOrchestrator: true, phase: null,
          lastActivityAt: Date.now(), progressNote: null, lastTool: null } }, true, undefined,
      { ...daemon.db.getObjective(id)!, mode: "resume", objectiveId: id });
    if (index < 3) daemon.db.finishChildRun({ ...child, status: "completed", endedAt: Date.now(), resultText: "seen" });
  }
  daemon.director.drain();
  await daemon.subagents.settleSession(parent.sessionId);
  assert.deepEqual(runs.map(runId => daemon.db.getChildRun(runId)?.resolution), ["resolved", "retried", "dismissed", null]);
  assert.deepEqual(raw.prepare("SELECT run_id FROM inbox WHERE kind = 'run_ended' AND done_at IS NULL").all().map(row => row.run_id), [runs[3]]);
});

test("finished tool calls are observed while the turn still runs, each parent before its children and none twice", async t => {
  const { harness, daemon, userTurn } = await fixture(t);
  const seen: string[] = [];
  daemon.engine.registerObservationSink({ id: "incremental", offer(signal) { if (signal.kind === "action") seen.push(signal.toolCallId ?? "-"); } });
  const during: string[][] = [];
  await userTurn(owner, "Work", async (req) => {
    if (req.prompt !== "Work") return;
    const start = (toolCallId: string, parentToolCallId?: string) => req.onEvent?.({ type: "tool_start", toolName: "fx_lookup", toolCallId, args: {},
      ...(parentToolCallId && { parentToolCallId, nested: true }) });
    const end = async (toolCallId: string, parentToolCallId?: string) => {
      req.onEvent?.({ type: "tool_end", toolName: "fx_lookup", toolCallId, isError: false, durationMs: 1, ...(parentToolCallId && { parentToolCallId, nested: true }) } as never);
      await new Promise((resolve) => setImmediate(() => setImmediate(resolve)));
      during.push([...seen]);
    };
    start("script"); start("a", "script"); start("late", "script");
    await end("a", "script"); await end("script"); await end("late", "script");
    start("open");
    return { text: "done", toolCalls: [{ toolCallId: "a", toolName: "fx_lookup", isError: false, durationMs: 1 }] as never };
  });
  assert.deepEqual(during, [[], ["script", "a"], ["script", "a", "late"]]);
  assert.deepEqual(seen, ["script", "a", "late"]);
  assert.ok(harness.turns.length);
});

test("a scheduled run's goals carry its job, dedupe by key, and stay visible to its next run without exposing the creator's DM", async t => {
  const { daemon, harness, toolAs, createObjective } = await fixture(t, {
    configure: (cfg) => { cfg.permissions.audienceIsolation = "strict"; },
  });
  await createObjective(owner, "Owner DM goal");
  const add = async (name: string) => detailsOf<{ job: { id: string } }>(await toolAs(owner, "cron", { action: "add", name, scheduleKind: "every", scheduleExpr: "1h",
    payloadKind: "agentTurn", payloadText: name, sessionTarget: "isolated", deliveryMode: "announce", deliveryMedium: MEDIUM, deliveryChannel: "C-shared" })).job.id;
  const [watch, other] = [await add("Watch"), await add("Other")];
  const outs: ToolResult[] = [];
  harness.handlers.unshift(async (req, call) => {
    if (req.lane !== "cron") return;
    outs.push(await call("objectives", req.prompt.includes("Watch")
      ? { action: "create", title: "INC-7", objective: `Sighting ${outs.length + 1}`, dedupeKey: "INC-7" } : { action: "list", scope: "all" }));
    outs.push(await call("objectives", { action: "list" }));
    return "reported";
  });
  const titles = (out: ToolResult) => detailsOf<{ objectives: { title: string }[] }>(out).objectives.map(({ title }) => title);
  for (const id of [watch, watch, other]) assert.equal((await daemon.cron.runNow(id)).status, "ok");
  const [first, firstList, second, secondList, otherAll, otherList] = outs as [ToolResult, ToolResult, ToolResult, ToolResult, ToolResult, ToolResult];
  const created = detailsOf<{ objective: { objectiveId: string; cronJobId: string } }>(first).objective;
  assert.equal(created.cronJobId, watch);
  const again = detailsOf<{ objective: { objectiveId: string }; reused?: boolean }>(second);
  assert.deepEqual([again.objective.objectiveId, again.reused], [created.objectiveId, true]);
  const record = daemon.db.getObjective(created.objectiveId)!;
  assert.equal(record.cronJobInstanceId, daemon.db.getCronJob(watch)!.instanceId);
  assert.equal(record.objective, "Sighting 1", "another sighting is a note, not a rewrite");
  assert.deepEqual(daemon.db.listObjectiveNotes(created.objectiveId).filter(({ kind }) => kind === "reused").length, 1);
  // An announced run speaks to a shared channel: it sees what cron runs recorded, never the creator's private DM goal.
  assert.deepEqual([titles(firstList), titles(secondList)], [["INC-7"], ["INC-7"]]);
  for (const out of [otherAll, otherList]) assert.ok(!titles(out).includes("Owner DM goal"));
});

test("a dedupe key never joins two jobs or two conversations, and an announced job still sees its own goal", async t => {
  const { daemon, harness, toolAs } = await fixture(t, {
    configure: (cfg) => { cfg.permissions.audienceIsolation = "strict"; },
  });
  const create = { action: "create", title: "Chat goal", objective: "From chat", dedupeKey: "INC-9" };
  await toolAs(owner, "objectives", create);
  const second = detailsOf<{ reused?: boolean }>(await toolAs(ownerSecondDm, "objectives", create));
  assert.equal(second.reused, undefined, "another conversation tracks its own");
  const add = async (name: string) => detailsOf<{ job: { id: string } }>(await toolAs(owner, "cron", { action: "add", name, scheduleKind: "every", scheduleExpr: "1h",
    payloadKind: "agentTurn", payloadText: name, sessionTarget: "isolated", deliveryMode: "announce", deliveryMedium: MEDIUM, deliveryChannel: "C-shared" })).job.id;
  const jobs = [await add("Job A"), await add("Job B")];
  const made: { objective: { objectiveId: string; cronJobId: string; originMedium: string }; reused?: boolean }[] = [];
  harness.handlers.unshift(async (req, call) => {
    if (req.lane !== "cron") return;
    const title = req.prompt.includes("Job A") ? "Goal A" : "Goal B";
    made.push(detailsOf(await call("objectives", { action: "create", title, objective: title, dedupeKey: "INC-9" })));
    return "reported";
  });
  for (const id of [...jobs, ...jobs]) assert.equal((await daemon.cron.runNow(id)).status, "ok");
  assert.deepEqual(made.map(({ objective, reused }) => [objective.cronJobId, reused ?? false]),
    [[jobs[0], false], [jobs[1], false], [jobs[0], true], [jobs[1], true]]);
  assert.equal(made[0].objective.objectiveId, made[2].objective.objectiveId);
  const [a, b] = made.map(({ objective }) => daemon.db.getObjective(objective.objectiveId)!);
  assert.equal(a.originConversationId, b.originConversationId, "one creator's jobs share a conversation");
  assert.equal(a.originMedium, MEDIUM, "stamped with the creator's medium, not cron");
  const wakes = harness.turns.filter(({ lane }) => lane === "cron").map(({ wakeContextBlocks }) => wakeContextBlocks.join(""));
  assert.ok(wakes[2].includes("Goal A") && !wakes[2].includes("Goal B") && !wakes[2].includes("Chat goal"), wakes[2]);
  assert.ok(wakes[3].includes("Goal B") && !wakes[3].includes("Goal A"), wakes[3]);
});

test("a CLI/creator-less isolated cron job reuses its dedupeKey and sees its own goals across distinct run conversations", async t => {
  const { daemon, harness } = await fixture(t);
  const addCli = (name: string) => daemon.cron.saveCliJob({
    name, scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn", payloadText: name, sessionTarget: "isolated",
  }).id;
  const [triageA, triageB] = [addCli("Triage A"), addCli("Triage B")];
  const seen: { conv: string; created: { objective: { objectiveId: string; cronJobId: string }; reused?: boolean }; listed: string[] }[] = [];
  harness.handlers.unshift(async (req, call) => {
    if (req.lane !== "cron") return;
    const title = req.prompt.includes("Triage A") ? "Theo Alert" : "Other Alert";
    const created = detailsOf<{ objective: { objectiveId: string; cronJobId: string }; reused?: boolean }>(
      await call("objectives", { action: "create", title, objective: `${title} sighting`, dedupeKey: "theo-p0" }),
    );
    const listed = detailsOf<{ objectives: { title: string }[] }>(await call("objectives", { action: "list" })).objectives.map(({ title }) => title);
    seen.push({ conv: req.conversationId, created, listed });
    return "triaged";
  });
  for (const id of [triageA, triageB, triageA]) assert.equal((await daemon.cron.runNow(id)).status, "ok");
  assert.notEqual(seen[0].conv, seen[2].conv, "isolated CLI runs get distinct conversations");
  assert.equal(seen[0].created.reused, undefined);
  assert.equal(seen[1].created.reused, undefined, "a different CLI job tracks its own dedupeKey");
  assert.equal(seen[2].created.reused, true, "second run of the same CLI job reuses its prior objective");
  assert.equal(seen[2].created.objective.objectiveId, seen[0].created.objective.objectiveId);
  assert.deepEqual(seen[2].listed, ["Theo Alert"], "default list includes the job's own prior-run objective");
});
