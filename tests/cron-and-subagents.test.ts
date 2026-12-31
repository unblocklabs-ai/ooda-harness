import assert from "node:assert/strict";
import { access, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { setImmediate as nextTick } from "node:timers/promises";
import { test, type TestContext } from "node:test";
import { Check } from "typebox/value";
import { defaultConfig, loadConfig, validatePiModel } from "../src/config.ts";
import { OodaEngine } from "../src/core/engine.ts";
import { HarnessEventBus } from "../src/core/events.ts";
import { HEARTBEAT_CRON_ID } from "../src/cron/read.ts";
import { emptyChecklist, scratchPath } from "../src/cron/scratch.ts";
import { CronScheduler } from "../src/cron/scheduler.ts";
import { createCronTools } from "../src/cron/tools.ts";
import { loadIdentities } from "../src/identities.ts";
import { ObjectiveDirector } from "../src/objectives/director.ts";
import { createObjectiveTools } from "../src/objectives/tools.ts";
import { createObjectivesWakeContributor } from "../src/objectives/wake.ts";
import { ToolPolicyResolver } from "../src/tool-policy.ts";
import { StateDb } from "../src/store/db.ts";
import { SubagentManager } from "../src/subagents/manager.ts";
import { createSubagentAndSessionTools } from "../src/subagents/tools.ts";
import { ToolRegistry } from "../src/tools/registry.ts";
import { OodaTranscriptReader } from "../src/store/transcript-reader.ts";
import type { ChildLifecycleEvent, ChildRunInfo, EphemeralSessionEndedEvent, OodaRunner, Principal, ToolCallContext, RunnerTurnRequest as TurnRequest, RunnerTurnResult as TurnResult } from "@unblocklabs/ooda-sdk";
import { waitForChild } from "./helpers/subagents.ts";

async function fixture(t: TestContext, deliver?: ConstructorParameters<typeof SubagentManager>[4]) {
  const workspace = await mkdtemp(join(tmpdir(), "ooda-cron-child-test-"));
  const cfg = defaultConfig();
  cfg.agent.workspace = workspace;
  cfg.agent.stateDir = workspace;
  cfg.agent.bootstrapFiles = [];
  cfg.runtime.backend = "fixture";
  cfg.cron.heartbeat.enabled = false;
  const db = new StateDb(join(workspace, "ooda.db"));
  const transcripts = new OodaTranscriptReader(db.dbPath, cfg.agent.id);
  const registry = new ToolRegistry(cfg);
  const bus = new HarnessEventBus();
  const engine = new OodaEngine(cfg, db, transcripts, registry);
  const subagents = new SubagentManager(cfg, db, engine, bus, deliver);
  const requests: TurnRequest[] = [];
  const steering: Array<[string, string]> = [];
  let acceptsSteering = true;
  let respond = async (_req: TurnRequest): Promise<{ text: string; aborted?: boolean }> => ({ text: "Agent output" });
  const runner: OodaRunner = {
    id: "fixture",
    capabilities: { supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: true,
      enforcesHarnessToolList: true, supportsImages: false },
    async runTurn(req): Promise<TurnResult> {
      requests.push(req);
      let stop: (() => void) | undefined;
      try {
        const cancelled = new Promise<{ text: string; aborted: true }>((resolve) => {
          stop = () => resolve({ text: "", aborted: true });
          if (req.signal?.aborted) stop();
          else req.signal?.addEventListener("abort", stop, { once: true });
        });
        return { runId: req.runId, sessionId: req.sessionId, runner: "fixture", model: req.model ?? cfg.runtime.model,
          durationMs: 0, ...await Promise.race([respond(req), cancelled]) };
      } finally {
        if (stop) req.signal?.removeEventListener("abort", stop);
      }
    },
    async steer(sessionId, text) { steering.push([sessionId, text]); return acceptsSteering; },
    async abort() { return true; },
    async dispose() {},
  };
  engine.registerRunner(runner);
  const deliveries: Array<[string, string, string | undefined]> = [];
  const scheduler = new CronScheduler(cfg, db, engine, async (job, _run, text) => {
    deliveries.push([job.deliveryChannel!, text, job.deliveryThreadTs ?? undefined]);
  }, bus);
  registry.registerMany(createCronTools(scheduler, cfg));
  registry.registerMany(createSubagentAndSessionTools(subagents, engine, transcripts, cfg));
  const principal = { medium: "slack", workspaceId: "T1", senderVerified: true, channelId: "C1", threadId: "102.1",
    userId: "alice", chatType: "channel" } as const;
  const parent = db.ensureSession({ sessionKey: "slack:C1:102.1", principal, title: "Launch planning" });
  const ctx: ToolCallContext = { sessionId: parent.sessionId, sessionKey: parent.sessionKey,
    runId: "parent-turn", workspace, principal, agentId: cfg.agent.id, lane: "user", conversationId: parent.conversationId };
  const call = (name: string, params: Record<string, unknown>, userId = "alice") =>
    registry.execute(name, params, { ...ctx, principal: { ...principal, userId } });
  t.after(async () => {
    scheduler.stop();
    await Promise.all([subagents.dispose(), engine.dispose()]);
    await scheduler.drain();
    transcripts.close();
    db.close();
    await rm(workspace, { recursive: true, force: true });
  });
  const director = new ObjectiveDirector({ cfg, db, engine, subagents, canDispatch: () => cfg.objectives.enabled,
    isStopping: () => false, scheduleDeliveries: () => {} });
  return { cfg, db, bus, engine, director, subagents, scheduler, requests, deliveries, steering, call, parent, registry, ctx,
    setSteering: (accepted: boolean) => { acceptsSteering = accepted; },
    setResponse: (next: typeof respond) => { respond = next; } };
}

function gate() {
  let release!: () => void;
  const done = new Promise<void>((resolve) => { release = resolve; });
  return { done, release };
}

function spawnedId(result: Awaited<ReturnType<ToolRegistry["execute"]>>): string {
  const id = result.structuredContent?.runId;
  assert.ok(typeof id === "string", JSON.stringify(result.content));
  return id;
}

test("delegation config validates partial profiles and preserves explicit zero and empty tool lists", async (t) => {
  const f = await fixture(t);
  const configPath = join(f.cfg.agent.workspace, "ooda.json");
  for (const [key, value] of Object.entries({
    OODA_CODEMODE_DIRECT_TOOLS: "",
    OODA_SHUTDOWN_TIMEOUT_MS: "0", OODA_FOREIGN_CONTEXT_MAX_CHARS: "0", OODA_FOREIGN_CONTEXT_MAX_EXCERPT_CHARS: "256",
    OODA_FOREIGN_CONTEXT_MAX_LABEL_CHARS: "32", OODA_FLEET_FETCH_TIMEOUT_MS: "0", OODA_FLEET_CACHE_TTL_MS: "20",
    OODA_FLEET_ERROR_BACKOFF_MS: "0", OODA_SUBAGENTS_HISTORY_DEFAULT_LIMIT: "0", OODA_CRON_COMMAND_MAX_OUTPUT_CHARS: "128",
  })) {
    const previous = process.env[key];
    t.after(() => { if (previous === undefined) delete process.env[key]; else process.env[key] = previous; });
    process.env[key] = value;
  }
  const profiles = { worker: {
    runner: "fixture", provider: "worker-provider", model: "worker-model", thinkingLevel: "low",
    codemode: { mode: "only", inlineBudget: 0 }, timeoutSec: 0, toolsAllow: [], directTools: ["report_progress"],
  } };
  const write = (maxDepth: number) => writeFile(configPath, JSON.stringify({
    subagents: { maxDepth, defaultWaitCheckInSec: 0, profiles },
  }));
  await write(0);
  const { runtime, prompt, subagents, cron } = loadConfig(configPath).config;
  assert.deepEqual(runtime.codemode.directTools, []);
  assert.equal(runtime.shutdownTimeoutMs, 0);
  assert.deepEqual(runtime.foreignContext, { maxChars: 0, maxExcerptChars: 256, maxLabelChars: 32 });
  assert.deepEqual(prompt, { capabilities: true, fleetFetchTimeoutMs: 0, fleetCacheTtlMs: 20, fleetErrorBackoffMs: 0 });
  assert.equal(cron.commandMaxOutputChars, 128);
  assert.deepEqual(subagents.profiles, profiles);
  assert.equal(subagents.maxDepth, 0);
  assert.equal(subagents.defaultWaitCheckInSec, 0);
  assert.equal(subagents.historyDefaultLimit, 0);
  await write(-1);
  assert.throws(() => loadConfig(configPath), /Invalid ooda config section: subagents/);
});

test("an orchestrator fans out workers with profile overrides and enforces configurable depth", { timeout: 5000 }, async (t) => {
  for (const maxDepth of [2, 0]) await t.test(`maxDepth=${maxDepth}`, async (t) => {
    const f = await fixture(t);
    f.cfg.subagents.maxDepth = maxDepth;
    f.cfg.subagents.profiles.worker = {
      runner: "fixture", provider: "worker-provider", model: "worker-model", thinkingLevel: "low",
      systemPrompt: "Own only your work slice.", toolsAllow: ["sessions_spawn", "subagents", "report_progress", "resolve_orchestrator"],
      toolsDeny: ["subagents"], timeoutSec: 0, codemode: { mode: "only" }, directTools: ["report_progress"],
    };
    const bothStarted = gate();
    const release = gate();
    const checked = gate();
    const workerRequests: TurnRequest[] = [];
    const call = (req: TurnRequest, name: string, args: Record<string, unknown>) => f.engine.executeTool(name, args, req);
    f.setResponse(async (req) => {
      if (req.prompt.startsWith("Objective:")) {
        assert.match(req.systemPrompt, /OODA Loop Orchestrator/);
        assert.match(req.prompt, /Verify two slices[\s\S]*current context[\s\S]*keep slices separate/);
        const runIds = await Promise.all(["left", "right"].map(async (task) => spawnedId(await call(req, "sessions_spawn", {
          task, profile: "worker", ...(task === "right" && { provider: "explicit-provider", thinkingLevel: "medium" }),
        }))));
        const wait = await call(req, "subagents", { action: "wait", runIds, checkInSec: 0 });
        assert.equal(wait.structuredContent?.wakeReason, "completed");
        assert.deepEqual((wait.structuredContent?.completed as Array<{ runId: string; resultText: string }>).map(({ runId, resultText }) =>
          [runId, resultText]), [[runIds[0], "left receipt"], [runIds[1], "right receipt"]]);
        return { text: "both verified" };
      }
      if (req.prompt === "grandchild") return { text: "depth three reached" };
      workerRequests.push(req);
      if (workerRequests.length === 2) bothStarted.release();
      await assert.rejects(call(req, "spawn_orchestrator", { objective: "escape", context: "" }), /not available/);
      if (req.prompt === "left") {
        const nested = await call(req, "sessions_spawn", { task: "grandchild" });
        if (maxDepth) assert.match(JSON.stringify(nested.content), /depth 3 exceeds maxDepth 2/);
        else assert.equal((await waitForChild(f.subagents, spawnedId(nested)))?.resultText, "depth three reached");
        checked.release();
      }
      await release.done;
      return { text: `${req.prompt} receipt` };
    });
    const runId = spawnedId(await f.call("spawn_orchestrator", {
      objective: "Verify two slices", context: "current context", constraints: "keep slices separate",
    }));
    // Synchronous waits suppress a completion wake even for wakeOnComplete:true.
    const rootWait = f.subagents.waitMany({ requesterSessionId: f.parent.sessionId, runIds: [runId], checkInSec: 0 })
      .then(() => f.subagents.get(runId));
    await bothStarted.done;
    await checked.done;
    const [status] = f.subagents.getStatus(f.parent.sessionId, runId);
    assert.equal(status.depth, 1);
    assert.deepEqual(status.childCounts, { running: 2, completed: 0, failed: 0, killed: 0 });
    assert.deepEqual(status.workers.map((worker) => [worker.depth, worker.profile]), [[2, "worker"], [2, "worker"]]);
    assert.deepEqual(workerRequests.map((req) => [req.prompt, req.provider, req.model, req.thinkingLevel]), [
      ["left", "worker-provider", "worker-model", "low"], ["right", "explicit-provider", "worker-model", "medium"],
    ]);
    for (const req of workerRequests) {
      assert.match(req.systemPrompt, /Own only your work slice/);
      assert.deepEqual(req.allowedToolNames, ["report_progress", "sessions_spawn"]);
      assert.deepEqual(Reflect.get(req, "codemodeOverride"), { mode: "only", directTools: ["report_progress"] });
    }
    release.release();
    const completed = await rootWait;
    assert.equal(completed?.resultText, "both verified");
    assert.equal(completed?.resolution, "resolved");
    assert.equal(completed?.wakeDelivered, false);
    await nextTick();
    assert.equal(f.requests.filter((req) => req.prompt.includes("Internal child completion:")).length, 0);
    assert.deepEqual(f.subagents.getStatus(f.parent.sessionId, runId)[0].childCounts,
      { running: 0, completed: 2, failed: 0, killed: 0 });
  });
});

test("wait check-in reports live telemetry and a parent correction wakes a parked orchestrator exactly once", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.maxConcurrent = 1;
  f.cfg.subagents.defaultWaitCheckInSec = 0.03;
  const workerReady = gate();
  const workerRelease = gate();
  const parked = gate();
  const checkedIn = gate();
  const afterMessage = gate();
  const finish = gate();
  const progress: Array<[string | undefined, string | undefined, string | undefined]> = [];
  const waitResults: Array<Record<string, unknown>> = [];
  f.bus.on("child.lifecycle", (event) => {
    if (event.type === "progress") progress.push([event.activityKind, event.toolName, event.statusText]);
  });
  const call = (req: TurnRequest, name: string, args: Record<string, unknown>) => f.engine.executeTool(name, args, req);
  f.setResponse(async (req) => {
    if (req.prompt === "measure worker") {
      req.onEvent?.({ type: "status", text: "[runner] Waiting for input" });
      await call(req, "report_progress", { phase: "observe", summary: "Receipt pending" });
      req.onEvent?.({ type: "tool_start", toolName: "read", toolCallId: "read-fixture", args: { path: "not for the status bus" } });
      workerReady.release();
      await workerRelease.done;
      return { text: "measured" };
    }
    const runId = spawnedId(await call(req, "sessions_spawn", { task: "measure worker", profile: "worker" }));
    await call(req, "report_progress", { phase: "orient", summary: "Measuring" });
    const wait = async (args: Record<string, unknown>) => {
      const { structuredContent, content } = await call(req, "subagents", { action: "wait", runIds: [runId], ...args });
      assert.ok(structuredContent, JSON.stringify(content));
      waitResults.push(structuredContent);
    };
    await wait({ checkInSec: 0.08 });
    await wait({});
    checkedIn.release();
    const pending = wait({ checkInSec: 0, timeoutMs: 0 });
    parked.release();
    await pending;
    afterMessage.release();
    await finish.done;
    await wait({ timeoutMs: 0 });
    await wait({ wakeOn: "any", checkInSec: 0 });
    return { text: "verified" };
  });
  const runId = spawnedId(await f.call("spawn_orchestrator", { objective: "Measure", context: "" }));
  const rootWait = waitForChild(f.subagents, runId);
  await workerReady.done;
  await checkedIn.done;
  await parked.done;
  const [status] = f.subagents.getStatus(f.parent.sessionId, runId);
  assert.deepEqual([status.phase, status.progressNote], ["orient", "Measuring"]);
  assert.ok(progress.some(([kind, tool, status]) => kind === "tool_start" && tool === "read" && status === undefined));
  assert.deepEqual(progress.find(([, , status]) => status === "[runner] Waiting for input"),
    ["routine", undefined, "[runner] Waiting for input"]);
  assert.deepEqual(progress.filter(([kind]) => kind === "milestone").map(([, , status]) => status).sort(),
    ["[observe] Receipt pending", "[orient] Measuring"]);
  assert.equal(waitResults[0].wakeReason, "check_in");
  assert.deepEqual(waitResults[0].completed, []);
  const [checkIn] = waitResults[0].stillRunning as typeof status.workers;
  assert.deepEqual([checkIn.runId, checkIn.phase, checkIn.lastTool], [status.workers[0].runId, "observe", "read"]);
  assert.ok(checkIn.elapsedSec >= 0.02 && checkIn.lastActivitySec >= 0.02);
  const outsider = await f.registry.execute("message_orchestrator", { runId, message: "ignored" }, { ...f.ctx, sessionId: "outsider" });
  assert.equal(outsider.isError, true);
  assert.deepEqual((await f.call("message_orchestrator", { runId, message: "Use metric units." })).structuredContent,
    { accepted: true, delivery: "immediate", delivered: true, mode: "woke_wait" });
  await afterMessage.done;
  assert.equal(waitResults[1].wakeReason, "check_in");
  assert.equal(waitResults[2].wakeReason, "parent_message");
  assert.deepEqual(waitResults[2].parentMessages, ["Use metric units."]);
  assert.equal(waitResults[2].interruptedByParent, true);
  assert.equal(f.steering.length, 0);
  assert.equal((await f.call("message_orchestrator", { runId, message: "Steer once" })).structuredContent?.mode, "steered");
  f.setSteering(false);
  for (const message of ["Queue this", "Queue that"]) {
    assert.deepEqual((await f.call("message_orchestrator", { runId, message })).structuredContent,
      { accepted: true, delivery: "queued", delivered: false, mode: "queued" });
  }
  assert.deepEqual(f.steering.map(([, text]) => text), ["Steer once", "Queue this", "Queue this\n\nQueue that"]);
  finish.release();
  await nextTick();
  workerRelease.release();
  assert.equal((await rootWait)?.resultText, "verified");
  assert.deepEqual(waitResults[3].parentMessages, ["Queue this", "Queue that"]);
  assert.equal(waitResults[4].wakeReason, "any");
});

test("terminal child messaging reports owned outcomes and terminal progress describes failures only", async (t) => {
  const f = await fixture(t);
  f.setResponse(async (req) => {
    if (req.lane !== "subagent") return { text: "Acknowledged" };
    const progress = await f.engine.executeTool("report_progress", { phase: "verify", summary: "Waiting on CAD" }, req);
    assert.ok(!progress.isError, JSON.stringify(progress.content));
    if (req.prompt === "fail") throw new Error("CAD unavailable");
    return { text: "Verified" };
  });
  const worker = spawnedId(await f.call("sessions_spawn", { task: "finish", wakeOnComplete: false }));
  const orchestrator = spawnedId(await f.call("spawn_orchestrator", { objective: "Verify", context: "" }));
  const failed = spawnedId(await f.call("sessions_spawn", { task: "fail", wakeOnComplete: false }));
  await Promise.all([worker, orchestrator, failed].map((runId) => waitForChild(f.subagents, runId)));

  const steer = (runId: string) => ({ action: "steer", runId, text: "Update" });
  const message = (runId: string) => ({ runId, message: "Update" });
  for (const [name, params, status, expectedResult, expectedError] of [
    ["subagents", steer(worker), "completed", "Verified", undefined],
    ["message_orchestrator", message(orchestrator), "completed", "Verified", undefined],
    ["subagents", steer(failed), "failed", undefined, "CAD unavailable"],
  ] as const) {
    const response = await f.call(name, params);
    assert.equal(response.isError ?? false, false);
    assert.equal(response.structuredContent?.alreadyTerminal, true);
    assert.equal(response.structuredContent?.delivered, false);
    assert.equal(response.structuredContent?.status, status);
    assert.equal(response.structuredContent?.runId, params.runId);
    if (expectedResult) assert.equal(response.structuredContent?.resultText, expectedResult);
    if (expectedError) assert.equal(response.structuredContent?.error, expectedError);
  }
  assert.equal((await f.call("message_orchestrator", message(worker))).isError, true);
  for (const [name, args, runId] of [["subagents", steer, worker], ["message_orchestrator", message, orchestrator]] as const) {
    for (const id of [runId, "missing"]) {
      const response = await f.registry.execute(name, args(id), { ...f.ctx, sessionId: "outsider" });
      assert.equal(response.isError, true);
      assert.match(response.content.find((item) => item.type === "text")?.text ?? "", /not found/);
      assert.doesNotMatch(JSON.stringify(response.content), /completed|cannot accept messages/);
    }
  }
  for (const [runId, expected] of [[worker, [null, null]], [orchestrator, [null, null]], [failed, ["verify", "Waiting on CAD"]]] as const) {
    const telemetry = f.db.getChildRun(runId)?.telemetry;
    assert.ok(telemetry);
    assert.deepEqual([telemetry.phase, telemetry.progressNote], expected);
  }
});

test("terminating an orchestrator aborts active workers, kills queued workers, and never wakes the parent", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.maxConcurrent = 2;
  const parked = gate();
  const workerStarted = gate();
  let workersStarted = 0;
  const runIds: string[] = [];
  let wakeReason: unknown;
  f.setResponse(async (req) => {
    if (req.prompt.startsWith("active worker")) {
      if (++workersStarted === 2) workerStarted.release();
      return new Promise(() => {});
    }
    assert.match(req.prompt, /^Objective:/);
    for (const task of ["active worker 1", "active worker 2", "queued worker"]) {
      runIds.push(spawnedId(await f.engine.executeTool("sessions_spawn", { task, profile: "worker" }, req)));
    }
    const wait = f.engine.executeTool("subagents", { action: "wait", checkInSec: 0 }, req);
    parked.release();
    wakeReason = (await wait).structuredContent?.wakeReason;
    return { text: "interrupted" };
  });
  const rootId = spawnedId(await f.call("spawn_orchestrator", { objective: "Hold workers", context: "" }));
  await parked.done;
  await workerStarted.done;
  assert.deepEqual((await f.call("terminate_orchestrator", { runId: rootId, reason: "changed plans" })).structuredContent,
    { terminated: true, killedCount: 4 });
  const killed = await Promise.all([rootId, ...runIds].map((id) => waitForChild(f.subagents, id)));
  assert.deepEqual(killed.map((run) => [run?.status, run?.error]), Array(4).fill(["killed", "changed plans"]));
  assert.equal(killed[0]?.resolution, "dismissed");
  assert.equal(killed[0]?.resolutionNote, "changed plans");
  await nextTick();
  assert.equal(wakeReason, "aborted");
  assert.equal(f.requests.length, 3);
  assert.ok(f.requests.every(({ signal }) => signal?.aborted));
  assert.deepEqual(f.subagents.getStatus(f.parent.sessionId, rootId)[0].childCounts,
    { running: 0, completed: 0, failed: 0, killed: 3 });
});

function rejectTerminalWrite(db: StateDb, runId: string) {
  const sql = new DatabaseSync(db.dbPath);
  try {
    // runId is an internally generated UUID. Fail only this run's transition.
    sql.exec(`CREATE TRIGGER fail_child_terminal BEFORE UPDATE OF status ON child_runs
      WHEN OLD.run_id = '${runId}' AND NEW.status <> 'running'
      BEGIN SELECT RAISE(ABORT, 'terminal write rejected'); END`);
  } finally { sql.close(); }
}

test("a rejected wait-all releases its successful sibling's completion wake", { timeout: 5000 }, async (t) => {
  const delivered: string[] = [];
  const f = await fixture(t, async (_medium, _target, text) => { delivered.push(text); return {}; });
  f.cfg.objectives.enabled = false;
  const finishRight = gate();
  f.setResponse(async ({ prompt, lane }) => {
    if (lane === "user") return { text: "Recovered left receipt" };
    if (prompt === "right") await finishRight.done;
    return { text: prompt };
  });
  const [left, right] = ["left", "right"].map((task) => f.subagents.spawn({
    parentSessionId: f.parent.sessionId, principal: f.ctx.principal, task, isOrchestrator: true, wakeOnComplete: true,
  }).runId);
  rejectTerminalWrite(f.db, right);
  const waiting = assert.rejects(f.subagents.waitMany({
    requesterSessionId: f.parent.sessionId, runIds: [left, right], checkInSec: 0,
  }), /terminal write rejected/);
  assert.equal((await waitForChild(f.subagents, left))?.status, "completed");
  assert.deepEqual(delivered, []);
  finishRight.release();
  await waiting;
  await assert.rejects(f.subagents.settleSession(f.parent.sessionId), /terminal persistence failed/);
  assert.deepEqual(delivered, ["Recovered left receipt"]);
  assert.equal(f.db.getChildRun(left)?.wakeDelivered, true);
});

test("an unsuccessful orchestrator cancels queued descendants even if its terminal write fails", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.maxConcurrent = 1;
  const { principal } = f.ctx;
  const fail = gate();
  f.setResponse(async ({ prompt }) => {
    if (prompt !== "parent") return { text: prompt };
    await fail.done;
    throw new Error("runner failed");
  });
  const root = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal, task: "parent", isOrchestrator: true });
  const queued = f.subagents.spawn({ parentSessionId: root.childSessionId, principal, task: "never launch" });
  rejectTerminalWrite(f.db, root.runId);
  const waiting = assert.rejects(f.subagents.waitMany({ requesterSessionId: f.parent.sessionId, runIds: [root.runId], checkInSec: 0 }),
    /terminal write rejected/);
  fail.release();
  await waiting;
  assert.equal((await waitForChild(f.subagents, queued.runId))?.status, "killed");
  assert.deepEqual(f.requests.map(({ prompt }) => prompt), ["parent"]);
});

test("failed child terminal commit rejects current and later waits without reporting a receipt", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const release = gate();
  f.setResponse(async () => { await release.done; return { text: "not committed" }; });
  const { runId } = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: f.ctx.principal, task: "commit failure" });
  rejectTerminalWrite(f.db, runId);
  const existing = assert.rejects(f.subagents.waitMany({ requesterSessionId: f.parent.sessionId, runIds: [runId], checkInSec: 0 }),
    /terminal write rejected/);
  release.release();
  await existing;
  assert.equal(f.db.getChildRun(runId)?.status, "running");
  await assert.rejects(f.subagents.waitMany({ requesterSessionId: f.parent.sessionId, runIds: [runId], timeoutMs: 20 }), /terminal write rejected/);
});

test("a committed child still emits its ended event with the merged card if a subsequent read fails", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const release = gate();
  f.setResponse(async () => { await release.done; return { text: "verified" }; });
  const { runId } = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: f.ctx.principal, task: "write receipt" });
  f.db.setChildCardMessageId(runId, "card-from-transport");
  const ended: ChildRunInfo[] = [];
  f.bus.on("child.lifecycle", (event) => { if (event.type === "ended") ended.push(event.child); });
  const get = f.db.getChildRun.bind(f.db);
  const read = t.mock.method(f.db, "getChildRun", (id: string) => {
    const row = get(id);
    if (id === runId && row?.status === "completed") throw new Error("post-commit reader unavailable");
    return row;
  });
  try {
    release.release();
    await f.subagents.settleSession(f.parent.sessionId);
    assert.deepEqual(ended.map((child) => [child.resultText, child.cardMessageId]), [["verified", "card-from-transport"]]);
  } finally { read.mock.restore(); }
});

test("tree stop finalizes every queued child after a sibling's terminal commit fails", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.maxConcurrent = 1;
  const { principal } = f.ctx;
  const root = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal, task: "hold permit", isOrchestrator: true });
  const queued = ["left queued", "right queued"].map((task) => f.subagents.spawn({ parentSessionId: root.childSessionId, principal, task }));
  const first = f.db.listDescendantSessionIds(root.childSessionId).at(-1);
  const failing = queued.find((child) => child.childSessionId === first)!;
  const sibling = queued.find((child) => child !== failing)!;
  rejectTerminalWrite(f.db, failing.runId);
  const siblingWait = waitForChild(f.subagents, sibling.runId, 50);
  let stopError: unknown;
  try { f.subagents.terminate(f.parent.sessionId, root.runId, "stop tree"); }
  catch (err) { stopError = err; }
  assert.equal(f.db.getChildRun(sibling.runId)?.status, "killed", "the sibling must be finalized despite the earlier error");
  assert.equal((await siblingWait)?.status, "killed");
  assert.equal((await waitForChild(f.subagents, root.runId))?.status, "killed");
  assert.ok(f.requests.every(({ prompt }) => !prompt.endsWith("queued")));
  assert.ok(stopError instanceof AggregateError);
  assert.match(String(stopError.errors[0]), /terminal write rejected/);
});

test("tree stop fences premarked queued children even if abort listeners reenter drain", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.maxConcurrent = 1;
  const ready = gate();
  const { principal } = f.ctx;
  let independent: string | undefined;
  f.setResponse(async ({ prompt, signal }) => {
    if (prompt !== "hold permit") return { text: prompt };
    signal?.addEventListener("abort", () => {
      independent = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal, task: "independent" }).runId;
    }, { once: true });
    ready.release();
    return new Promise(() => {});
  });
  const root = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal, task: "hold permit", isOrchestrator: true });
  await ready.done;
  const queued = f.subagents.spawn({ parentSessionId: root.childSessionId, principal, task: "never launch" });
  f.cfg.subagents.maxConcurrent = 2;
  assert.equal(f.subagents.terminate(f.parent.sessionId, root.runId), 2);
  assert.equal(f.db.getChildRun(queued.runId)?.status, "killed", "the queued run must be finalized by the synchronous stop batch");
  assert.ok(independent);
  assert.equal((await waitForChild(f.subagents, independent))?.resultText, "independent");
  assert.deepEqual(f.requests.map(({ prompt }) => prompt), ["hold permit", "independent"]);
});

test("ledger resolution rejects workers and orchestrator tools reject nested orchestrators", async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.allowWorkerSpawns = true; // A worker parents the nested orchestrator.
  f.setResponse(() => new Promise(() => {}));
  const spawn = (parentSessionId: string, isOrchestrator: boolean) => f.subagents.spawn({
    parentSessionId, isOrchestrator, principal: f.ctx.principal, task: "Hold",
  });
  const worker = spawn(f.parent.sessionId, false);
  const nested = spawn(worker.childSessionId, true);
  const root = spawn(f.parent.sessionId, true);
  assert.equal(f.db.resolveLedgerEntry(worker.runId, "dismissed"), null);
  assert.equal(f.db.resolveLedgerEntry(nested.runId, "dismissed"), null);
  assert.equal(f.db.resolveLedgerEntry(root.runId, "dismissed", null, { parentSessionId: worker.childSessionId }), null);
  assert.equal(f.db.getChildRun(root.runId)?.resolution, null);
  const ctx = { ...f.ctx, sessionId: worker.childSessionId };
  const runId = nested.runId;
  assert.deepEqual((await f.registry.execute("orchestrator_status", { runId }, ctx)).structuredContent, { orchestrators: [] });
  for (const name of ["resolve_orchestrator", "message_orchestrator", "terminate_orchestrator"]) {
    const args = name === "message_orchestrator" ? { runId, message: "Correction" } : { runId };
    assert.equal((await f.registry.execute(name, args, ctx)).isError, true, name);
  }
});

test("recovered inbox items separate users, unknown origins, and accounts in one shared thread", async (t) => {
  const f = await fixture(t);
  f.cfg.objectives.enabled = false;
  const spawn = (userId?: string, accountId = "work") => f.subagents.spawn({
    parentSessionId: f.parent.sessionId, principal: { ...f.ctx.principal, userId, accountId },
    task: "Complete", isOrchestrator: true,
  }).runId;
  const alice = [spawn("alice"), spawn("alice")];
  const bob = spawn("bob");
  const otherAccount = spawn("alice", "other");
  const anonymous = [spawn(), spawn()];
  await f.subagents.settleSession(f.parent.sessionId);
  f.cfg.objectives.enabled = true;
  f.director.reconcileOnStartup();
  await f.subagents.settleSession(f.parent.sessionId);
  const groups = f.requests.filter(({ lane }) => lane === "user").map(({ prompt, principal }) => ({
    user: principal.userId, account: principal.accountId,
    runs: [...alice, bob, otherAccount, ...anonymous].filter(id => prompt.includes(id)).sort(),
  }));
  assert.deepEqual(new Set(groups), new Set([
    { user: "alice", account: "work", runs: alice.sort() },
    { user: "bob", account: "work", runs: [bob] },
    { user: "alice", account: "other", runs: [otherAccount] },
    ...anonymous.map((runId) => ({ user: undefined, account: "work", runs: [runId] })),
  ]));
});

test("interrupted-run recovery wakes the parent with its saved origin and no user text", async (t) => {
  const f = await fixture(t);
  f.cfg.objectives.enabled = false;
  const originPrincipal = { ...f.ctx.principal, userId: "original-user", messageId: "102.0" };
  const { runId } = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: f.ctx.principal,
    originPrincipal, task: "Continue work", isOrchestrator: true });
  await f.subagents.settleSession(f.parent.sessionId);
  f.db.upsertChildRun({ ...f.db.getChildRun(runId)!, status: "running", endedAt: null });
  f.db.sweepInterruptedOnBoot();
  const cleanTexts: Array<string | undefined> = [];
  f.engine.registerWakeContributor({ id: "recovery-context", async contribute({ cleanUserText }) {
    cleanTexts.push(cleanUserText);
    return null;
  } });
  f.cfg.objectives.enabled = true;
  f.director.reconcileOnStartup();
  await f.subagents.settleSession(f.parent.sessionId);
  const wake = f.requests.at(-1);
  assert.equal(wake?.sessionId, f.parent.sessionId);
  assert.match(wake.prompt, /Director/);
  assert.deepEqual(wake.originPrincipal, originPrincipal);
  assert.deepEqual(cleanTexts, [""]);
});

test("two parked orchestrators make room for both depth-two workers", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.maxConcurrent = 2;
  const rootsReady = gate();
  const workersReady = gate();
  let roots = 0;
  let workers = 0;
  f.setResponse(async (req) => {
    if (req.prompt === "worker") {
      if (++workers === 2) workersReady.release();
      await workersReady.done;
      return { text: "verified" };
    }
    if (++roots === 2) rootsReady.release();
    await rootsReady.done; // Both orchestrators own a slot before either spawns.
    const id = spawnedId(await f.engine.executeTool("sessions_spawn", { task: "worker" }, req));
    const waited = await f.engine.executeTool("subagents", { action: "wait", runId: id, checkInSec: 0 }, req);
    return { text: JSON.stringify(waited.structuredContent) };
  });
  const rootIds = await Promise.all(["Check left", "Check right"].map(async (objective) =>
    spawnedId(await f.call("spawn_orchestrator", { objective, context: "" }))));
  for (const root of await Promise.all(rootIds.map((id) => waitForChild(f.subagents, id)))) {
    const result = JSON.parse(root?.resultText ?? "null");
    assert.equal(result.wakeReason, "completed");
    assert.equal(result.completed[0].depth, 2);
    assert.equal(result.completed[0].resultText, "verified");
  }
});

test("a partially resumed parent leaves the ordinary permit available for its queued worker", { timeout: 1500 }, async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.maxConcurrent = 1;
  const start = gate(), occupying = gate(), releaseControl = gate(), firstWorker = gate(), parked = gate();
  const interrupt = new AbortController();
  const spawn = (parentSessionId: string, task: string, isOrchestrator = false) =>
    f.subagents.spawn({ parentSessionId, principal: f.ctx.principal, task, isOrchestrator });
  f.setResponse(async ({ prompt, sessionId }) => {
    if (prompt === "first worker") await firstWorker.done;
    if (prompt.endsWith("worker")) return { text: prompt };
    await start.done;
    const worker = spawn(sessionId, `${prompt} worker`).runId;
    const wait = (signal?: AbortSignal) => f.subagents.waitMany({
      requesterSessionId: sessionId, runIds: [worker], checkInSec: 0, signal,
    });
    const pending = wait();
    if (prompt === "first") {
      assert.equal((await pending).wakeReason, "parent_message");
      occupying.release();
      await releaseControl.done;
    } else {
      const early = wait(interrupt.signal);
      parked.release();
      assert.equal((await early).wakeReason, "aborted");
      assert.equal((await pending).completed[0]?.resultText, "second worker");
    }
    return { text: "both receipts" };
  });
  const first = spawn(f.parent.sessionId, "first", true);
  const second = spawn(f.parent.sessionId, "second", true);
  start.release();
  try {
    await parked.done;
    await f.subagents.message(first.runId, "Check in", f.parent.sessionId);
    await occupying.done;
    interrupt.abort();
    await nextTick();
    firstWorker.release();
    assert.equal((await waitForChild(f.subagents, second.runId, 450))?.resultText, "both receipts");
  } finally {
    firstWorker.release();
    releaseControl.release();
  }
});

test("parked controllers share one extra resumption permit while workers occupy ordinary slots", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  t.mock.timers.enable({ apis: ["setTimeout"] });
  let monotonicNow = Math.ceil(performance.now());
  t.mock.method(performance, "now", () => monotonicNow);
  f.cfg.subagents.maxConcurrent = 1;
  const startFirst = gate();
  const parked = [gate(), gate()];
  const resumed = [gate(), gate()];
  const parkAgain = gate();
  const finishWorker = gate();
  const workerReady = gate();
  const checkedIn = gate();
  const cancelCheckIn = new AbortController();
  let checkInReason: string | undefined;
  f.setResponse(async (req) => {
    if (req.lane === "user") return { text: "NO_REPLY" };
    if (req.prompt === "blocking worker") {
      workerReady.release();
      await finishWorker.done;
      return { text: "verified" };
    }
    const side = req.prompt.includes("left") ? 0 : 1;
    if (side === 0) await startFirst.done;
    const id = spawnedId(await f.engine.executeTool("sessions_spawn", { task: "blocking worker" }, req));
    const wait = (checkInSec = 0, signal = req.signal) => f.subagents.waitMany({
      requesterSessionId: req.sessionId, runIds: [id], checkInSec, signal,
    });
    const pending = wait();
    const overlapping = side === 1 ? wait(1, cancelCheckIn.signal).then((wake) => {
      checkInReason = wake.wakeReason;
      checkedIn.release();
    }) : undefined;
    parked[side].release();
    const wake = await pending;
    assert.deepEqual(wake.parentMessages, ["Update the plan"]);
    resumed[side].release();
    if (side === 0) {
      await parkAgain.done;
      assert.equal((await wait()).wakeReason, "completed");
    }
    await overlapping;
    return { text: "resumed" };
  });
  const ids = [];
  for (const objective of ["left", "right"]) {
    ids.push(spawnedId(await f.call("spawn_orchestrator", { objective, context: "" })));
  }
  startFirst.release();
  await Promise.all([...parked.map(({ done }) => done), workerReady.done]);
  const message = (runId: string) => f.call("message_orchestrator", { runId, message: "Update the plan" });
  assert.equal((await message(ids[0])).structuredContent?.mode, "woke_wait");
  await resumed[0].done;
  monotonicNow += 1001;
  t.mock.timers.tick(1000);
  await nextTick();
  assert.equal(checkInReason, undefined, "the sole worker and first controller already fill both permits");
  cancelCheckIn.abort();
  await nextTick();
  assert.equal(checkInReason, undefined, "one wait's cancellation cannot bypass the still-active turn's permit");
  parkAgain.release();
  await checkedIn.done;
  assert.equal(checkInReason, "check_in");
  assert.equal((await message(ids[1])).structuredContent?.mode, "woke_wait");
  await resumed[1].done;
  finishWorker.release();
  assert.deepEqual((await Promise.all(ids.map((id) => waitForChild(f.subagents, id)))).map((child) => child?.resultText),
    ["resumed", "resumed"]);
  await f.subagents.settleSession(f.parent.sessionId);
});

test("a nested controller resumes a check-in while its worker holds the only ordinary slot", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.maxConcurrent = 1;
  f.cfg.subagents.maxDepth = 3;
  f.cfg.subagents.allowWorkerSpawns = true; // The middle worker is itself a controller.
  const releaseWorker = gate();
  f.setResponse(async (req) => {
    if (req.prompt === "leaf") {
      await releaseWorker.done;
      return { text: "receipt" };
    }
    const nested = req.prompt === "nested";
    const runId = spawnedId(await f.engine.executeTool("sessions_spawn", { task: nested ? "leaf" : "nested" }, req));
    const wait = (checkInSec: number) => f.subagents.waitMany({
      requesterSessionId: req.sessionId, runIds: [runId], checkInSec, signal: req.signal,
    });
    if (nested) {
      const checkIn = await wait(0.025);
      assert.equal(checkIn.wakeReason, "check_in");
      assert.equal(checkIn.stillRunning[0]?.depth, 3);
      releaseWorker.release();
    }
    return { text: (await wait(0)).completed[0]?.resultText ?? "missing receipt" };
  });
  const root = spawnedId(await f.call("spawn_orchestrator", { objective: "Resolve nested receipt", context: "" }));
  assert.equal((await waitForChild(f.subagents, root))?.resultText, "receipt");
});

test("leaf workers cannot spawn sub-workers unless allowWorkerSpawns or their profile opts in", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const spawnTools = ["sessions_spawn", "subagents"];
  const workerTools = new Map<string, string[]>();
  f.setResponse(async (req) => {
    if (req.prompt.startsWith("Objective:")) {
      // main -> orchestrator -> worker keeps working: the orchestrator still holds both spawn tools.
      assert.ok(spawnTools.every((name) => req.allowedToolNames?.includes(name)));
      const runId = spawnedId(await f.engine.executeTool("sessions_spawn", { task: "orchestrated worker" }, req));
      return { text: (await waitForChild(f.subagents, runId))?.resultText ?? "missing" };
    }
    if (req.prompt === "grandchild") return { text: "grandchild ran" };
    workerTools.set(req.prompt, req.allowedToolNames ?? []);
    if (!req.allowedToolNames?.includes("sessions_spawn")) {
      await assert.rejects(f.engine.executeTool("sessions_spawn", { task: "grandchild" }, req), /not available/);
      assert.throws(() => f.subagents.spawn({ parentSessionId: req.sessionId, principal: req.principal, task: "grandchild" }),
        /Leaf workers cannot spawn sub-workers/);
      return { text: `${req.prompt} stayed a leaf` };
    }
    const nested = spawnedId(await f.engine.executeTool("sessions_spawn", { task: "grandchild" }, req));
    return { text: (await waitForChild(f.subagents, nested))?.resultText ?? "missing" };
  });

  // Direct (CLI-style, unscoped) mode: the executor's own worker is a leaf by default.
  const direct = await waitForChild(f.subagents, spawnedId(await f.call("sessions_spawn", { task: "direct worker" })));
  assert.equal(direct?.resultText, "direct worker stayed a leaf");
  assert.ok(!spawnTools.some((name) => workerTools.get("direct worker")?.includes(name)));
  assert.ok(workerTools.get("direct worker")?.includes("report_progress"));

  const orchestrator = await waitForChild(f.subagents, spawnedId(await f.call("spawn_orchestrator", { objective: "Delegate one slice", context: "" })));
  assert.equal(orchestrator?.resultText, "orchestrated worker stayed a leaf");
  assert.ok(!spawnTools.some((name) => workerTools.get("orchestrated worker")?.includes(name)));

  // A profile that explicitly lists sessions_spawn opts its workers back in.
  f.cfg.subagents.profiles.manager = { toolsAllow: ["sessions_spawn", "subagents", "report_progress"] };
  const managed = await waitForChild(f.subagents, spawnedId(await f.call("sessions_spawn", { task: "profiled worker", profile: "manager" })));
  assert.equal(managed?.resultText, "grandchild ran");

  // The config switch restores nested worker spawning for every worker.
  f.cfg.subagents.allowWorkerSpawns = true;
  const nested = await waitForChild(f.subagents, spawnedId(await f.call("sessions_spawn", { task: "nesting worker" })));
  assert.equal(nested?.resultText, "grandchild ran");
  assert.ok(spawnTools.every((name) => workerTools.get("nesting worker")?.includes(name)));
  await f.subagents.settleSession(f.parent.sessionId);
});

test("finished orchestrators retain depth and ownership of their live descendants", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const live = gate();
  f.setResponse(async (req) => {
    if (req.prompt === "hold worker") {
      live.release();
      return new Promise(() => {});
    }
    await f.engine.executeTool("sessions_spawn", { task: "hold worker" }, req);
    await live.done;
    return { text: "worker still active", aborted: req.prompt.includes("Fail the parent") };
  });
  const root = spawnedId(await f.call("spawn_orchestrator", { objective: "Return early", context: "" }));
  const finished = await waitForChild(f.subagents, root);
  assert.ok(finished);
  const [worker] = f.subagents.list(finished.childSessionId);
  assert.equal(worker.status, "running");
  f.cfg.subagents.maxDepth = 1;
  // A fresh manager shares the same durable records, but has no in-memory parent.
  const reopened = new StateDb(f.db.dbPath);
  try {
    const fresh = new SubagentManager(f.cfg, reopened, f.engine, f.bus);
    assert.throws(() => fresh.spawn({ parentSessionId: finished.childSessionId, principal: f.ctx.principal, task: "too deep" }),
      /depth 2 exceeds maxDepth 1/);
  } finally { reopened.close(); }
  assert.deepEqual((await f.call("terminate_orchestrator", { runId: root })).structuredContent, { terminated: true, killedCount: 1 });
  assert.equal((await waitForChild(f.subagents, worker.runId))?.status, "killed");

  f.cfg.subagents.maxDepth = 2;
  const failing = spawnedId(await f.call("spawn_orchestrator", { objective: "Fail the parent", context: "" }));
  const failed = await waitForChild(f.subagents, failing);
  assert.equal(failed?.status, "failed");
  const [orphan] = f.subagents.list(failed!.childSessionId);
  assert.equal((await waitForChild(f.subagents, orphan.runId))?.status, "killed");
});

test("wait modes ignore old terminal runs and implicit status bounds history", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.maxStatusHistory = 1;
  f.cfg.subagents.statusPreviewChars = 12;
  const held = gate();
  const longReply = "A verified result too long for a status list";
  f.setResponse(async (req) => {
    if (req.prompt.includes("Old failure")) throw new Error("old failure");
    if (req.prompt.includes("Still working")) await held.done;
    return { text: longReply };
  });
  const spawn = async (objective: string) => spawnedId(await f.call("spawn_orchestrator", { objective, context: "" }));
  const old = await spawn("Old failure");
  assert.equal((await waitForChild(f.subagents, old))?.status, "failed");
  const recent = await spawn("Recent success");
  await waitForChild(f.subagents, recent);
  const active = await spawn("Still working");
  const activeResult = waitForChild(f.subagents, active);
  for (const wakeOn of ["any", "first_error"]) {
    const result = await f.call("subagents", { action: "wait", runIds: [old, recent, active], wakeOn, timeoutMs: 15 });
    assert.equal(result.structuredContent?.wakeReason, "check_in");
  }
  const summarized = (await f.call("orchestrator_status", {})).structuredContent?.orchestrators as ReturnType<SubagentManager["getStatus"]>;
  assert.deepEqual(new Set(summarized.map(({ runId }) => runId)), new Set([recent, active]));
  assert.equal(summarized.find(({ runId }) => runId === recent)?.resultText, "A verified …");
  assert.equal(f.subagents.getStatus(f.parent.sessionId, recent)[0].resultText, longReply);
  const waited = await f.call("subagents", { action: "wait", timeoutMs: 0 });
  assert.equal(waited.structuredContent?.children, undefined);
  assert.deepEqual((waited.structuredContent?.stillRunning as ChildRunInfo[]).map(({ runId }) => runId), [active]);
  f.cfg.subagents.maxStatusHistory = 0;
  assert.equal(f.subagents.getStatus(f.parent.sessionId).length, 3);
  held.release();
  await activeResult;
});

test("cron resolves wall time and durations; an overlapping poll never repeats a one-shot turn", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const now = Date.parse("2026-01-15T14:29:50Z");
  t.mock.timers.enable({ apis: ["Date", "setInterval"], now });
  f.cfg.cron.pollIntervalMs = 100;
  const agent = { payloadKind: "agentTurn", payloadText: "Review the release" } as const;
  for (const [scheduleExpr, next] of [["30 9 * * *", "14:30:00"], ["15 30 9 * * *", "14:30:15"]]) {
    const job = f.scheduler.upsertJob({ ...agent, scheduleKind: "cron", scheduleExpr, timezone: "America/New_York" });
    assert.equal(job.nextRunAt, Date.parse(`2026-01-15T${next}Z`));
  }
  for (const [scheduleExpr, seconds] of [["300", 300], ["5m", 300], ["1h", 3600], ["30s", 30]] as const) {
    const job = f.scheduler.upsertJob({ ...agent, scheduleKind: "every", scheduleExpr });
    assert.equal(job.nextRunAt, now + seconds * 1000);
  }
  const pending = gate();
  const entered = gate();
  const ephemeral: EphemeralSessionEndedEvent[] = [];
  f.bus.on("session.ephemeralEnded", (event) => { ephemeral.push(event); });
  f.setResponse(async () => { entered.release(); await pending.done; return { text: "Shipped" }; });
  const at = new Date(now + 1000).toISOString();
  const job = f.scheduler.upsertJob({ ...agent, scheduleKind: "at", scheduleExpr: at,
    runner: "fixture", model: "release-model", thinking: "xhigh", deliveryMode: "announce", deliveryChannel: "C2", deliveryThreadTs: "50.2" });
  assert.equal(job.nextRunAt, Date.parse(at));
  f.scheduler.start();
  t.mock.timers.tick(900);
  assert.equal(f.scheduler.listRuns(job.id).length, 0);
  const sql = new DatabaseSync(f.db.dbPath);
  t.after(() => sql.close());
  sql.exec("CREATE TRIGGER fail_cron_claim BEFORE INSERT ON cron_runs BEGIN SELECT RAISE(ABORT, 'test claim failure'); END");
  const errors = t.mock.method(console, "error", () => {});
  t.mock.timers.tick(100);
  assert.equal(errors.mock.callCount(), 1);
  assert.equal(f.scheduler.getJob(job.id)?.nextRunAt, Date.parse(at));
  assert.equal(f.scheduler.getJob(job.id)?.enabled, true);
  assert.equal(f.scheduler.listRuns(job.id).length, 0);
  sql.exec("DROP TRIGGER fail_cron_claim");
  t.mock.timers.tick(100);
  await entered.done;
  t.mock.timers.tick(500);
  await assert.rejects(f.scheduler.runNow(job.id), /already running/);
  const [running] = f.scheduler.listRuns(job.id);
  assert.equal(running.status, "running");
  // v0.0.22: a fired one-shot keeps operator intent (enabled) and consumes its slot (nextRunAt = null).
  assert.equal(f.scheduler.getJob(job.id)?.enabled, true);
  assert.equal(f.scheduler.getJob(job.id)?.nextRunAt, null);
  assert.equal(f.scheduler.getJob(job.id)?.spent, true, "claim spends the slot before the run finishes");
  assert.deepEqual(ephemeral, []);
  assert.equal(f.requests.length, 1);
  assert.equal(f.requests[0].sessionKey, `cron:${job.id}:${running.id}`);
  assert.equal(f.requests[0].model, "release-model");
  assert.equal(f.requests[0].thinkingLevel, "xhigh");
  assert.equal(f.requests[0].principal.chatType, "internal");
  pending.release();
  await nextTick();
  assert.equal(f.scheduler.getJob(job.id)?.enabled, true);
  assert.equal(f.scheduler.getJob(job.id)?.nextRunAt, null);
  assert.equal(f.scheduler.getJob(job.id)?.spent, true);
  assert.equal(f.scheduler.listRuns(job.id)[0].status, "ok");
  // An unrelated edit keeps a spent one-shot spent.
  assert.equal(f.scheduler.upsertJob({ id: job.id, name: "renamed" }).nextRunAt, null);
  assert.equal(f.scheduler.getJob(job.id)?.spent, true);
  assert.deepEqual(ephemeral, [{ sessionId: f.requests[0].sessionId, sessionKey: f.requests[0].sessionKey, lane: "cron" }]);
  assert.deepEqual(f.deliveries, [["C2", "Shipped", "50.2"]]);
  t.mock.timers.tick(1000);
  assert.equal(f.scheduler.listRuns(job.id).length, 1);
});

test("cron wake honors the claim's creator, execution venue and exact announcement, even across an edit", async t => {
  const f = await fixture(t);
  f.cfg.permissions.audienceIsolation = "strict";
  const identities = loadIdentities(f.cfg);
  const deps = { db: f.db, cfg: f.cfg, identities, runAuthority: f.engine,
    policyResolver: new ToolPolicyResolver(f.cfg, identities, () => f.registry.catalog()) };
  f.registry.registerMany(createObjectiveTools(deps));
  const creator = { ...f.ctx.principal, accountId: "A" };
  for (const [title, accountId, threadId] of [["MATCH", "A", "1"], ["OTHER_THREAD", "A", "2"], ["OTHER_ACCOUNT", "B", "1"]]) {
    const principal = { ...creator, accountId, threadId };
    const conv = f.db.ensureSession({ sessionKey: title, principal });
    f.db.createObjective({ title, objective: title, originConversationId: conv.conversationId,
      originPrincipal: creator, originAccountId: accountId, originChannelId: creator.channelId!, originThreadId: threadId,
      originChatType: "channel", originMedium: "slack", authorityCeiling: {}, now: Date.now() });
  }
  const job = f.scheduler.upsertJob({ payloadKind: "heartbeat", payloadText: "Review", scheduleKind: "every", scheduleExpr: "1h",
    sessionTarget: "main", deliveryMode: "announce", deliveryMedium: "slack", deliveryChannel: creator.channelId,
    deliveryThreadTs: "1", creatorPrincipal: { lane: "user", principal: { ...creator, threadId: "1" } } });
  let edit = true;
  f.engine.registerWakeContributor({ id: "edit-before-retrieval", async contribute() {
    if (edit) { edit = false; f.scheduler.upsertJob({ id: job.id, deliveryThreadTs: "2" }); }
    return null;
  } });
  f.engine.registerWakeContributor(createObjectivesWakeContributor(deps));
  f.setResponse(async () => ({ text: "verified" }));
  await f.scheduler.runNow(job.id);
  const [first] = f.requests;
  assert.match(first.wakeContextBlocks.join(""), /MATCH/);
  assert.doesNotMatch(first.wakeContextBlocks.join(""), /OTHER_THREAD|OTHER_ACCOUNT/);
  assert.equal(f.deliveries[0]?.[2], "1");
  await f.scheduler.runNow(job.id);
  assert.equal(f.requests[1].sessionId, first.sessionId, "an edit keeps the cron session and its history");
  assert.doesNotMatch(f.requests[1].wakeContextBlocks.join(""), /MATCH|OTHER_THREAD|OTHER_ACCOUNT/,
    "delivery thread 2 alone cannot authorize execution in shared thread 1");

  const anonymous = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "1h", payloadKind: "heartbeat", payloadText: "Review" });
  f.db.createObjective({ title: "OWNER_ONLY", objective: "Private", originConversationId: f.parent.conversationId,
    originPrincipal: { medium: "cli", chatType: "internal" }, originMedium: "cli", originAccountId: null,
    originChannelId: null, originThreadId: null, originChatType: "direct", authorityCeiling: {}, now: Date.now() });
  await f.scheduler.runNow(anonymous.id);
  assert.doesNotMatch(f.requests.at(-1)!.wakeContextBlocks.join(""), /OWNER_ONLY/);
});

test("command cron executes in the workspace without a model and records failures", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "5m", payloadKind: "command",
    payloadText: 'printf "%s" "$(basename "$PWD")"; printf warning >&2; exit 7' });
  const run = await f.scheduler.runNow(job.id);
  assert.equal(run.status, "error");
  assert.deepEqual(run.command, { stdout: basename(f.cfg.agent.workspace), stderr: "warning", exitCode: 7, signal: null });
  assert.equal(f.scheduler.listRuns(job.id)[0].summary, `${basename(f.cfg.agent.workspace)}\nwarning`);
  assert.match(f.scheduler.listRuns(job.id)[0].error ?? "", /code 7/);
  assert.equal(f.requests.length, 0);
  assert.equal(run.sessionId, null);

  f.cfg.cron.commandMaxOutputChars = 4;
  f.scheduler.upsertJob({ id: job.id, payloadText: "printf abcdef",
    triggerScript: 'const { stdout } = await exec({ command: "printf 123456" }); return { fire: stdout === "123456" };' });
  const bounded = await f.scheduler.runNow(job.id);
  assert.equal(bounded.status, "ok");
  assert.equal(bounded.command?.stdout, "cdef");
  assert.equal(bounded.summary, "cdef");
});

test("command cron gate failures are closed and durable unless explicitly opened", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const id = "command-with-gate";
  const command = { id, scheduleKind: "every", scheduleExpr: "1h", payloadKind: "command", payloadText: "printf ran > payload-ran" } as const;
  assert.throws(() => f.scheduler.upsertJob({ ...command, triggerScript: "return {" }), /Invalid triggerScript/);
  assert.equal(f.scheduler.getJob(id), null);
  f.scheduler.upsertJob({ ...command, triggerScript: 'throw Error("sensor unavailable")' });
  for (const [triggerScript, error] of [[undefined, /sensor unavailable/], ["while (true) {}", /timed out/]] as const) {
    if (triggerScript) {
      f.cfg.cron.triggerTimeoutSec = 0.15;
      f.scheduler.upsertJob({ id, triggerScript });
    }
    const run = await f.scheduler.runNow(id);
    assert.equal(run.status, "error");
    assert.equal(run.command, undefined);
    const stored = f.scheduler.listRuns(id).find((row) => row.id === run.id);
    assert.equal(stored?.status, "error");
    assert.match(stored?.error ?? "", error);
    await assert.rejects(access(join(f.ctx.workspace, "payload-ran")), { code: "ENOENT" });
  }
  f.scheduler.upsertJob({ id, triggerOnError: "fail_open", triggerScript: 'throw Error("sensor unavailable")' });
  assert.equal((await f.scheduler.runNow(id)).status, "ok");
  await access(join(f.ctx.workspace, "payload-ran"));
});

test("scratch distinguishes absent or real work from blank checklist scaffolding", () => {
  for (const content of ["", "   \n", "# Agenda\n<!-- hidden\ncomment -->\n- [ ]\n+ [x]\n*", "###\n<!-- a --><!-- b -->"]) {
    assert.equal(emptyChecklist(content), true);
  }
  for (const content of [undefined, null, {}, "#issue", "- [ ] check", "<!-- todo --> call", "<!-- unfinished"]) {
    assert.equal(emptyChecklist(content), false);
  }
});

test("only a proven idle scheduled scratch check skips the model, preserving its slot and manual runs", async (t) => {
  const f = await fixture(t);
  t.mock.timers.enable({ apis: ["Date", "setInterval"], now: Date.now() });
  f.cfg.cron.pollIntervalMs = 100;
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "1s", payloadKind: "agentTurn",
    payloadText: "Review the checklist", skipIfScratchEmpty: true });
  assert.equal(f.scheduler.upsertJob({ id: job.id, name: "renamed" }).skipIfScratchEmpty, true);
  const path = scratchPath(f.cfg.agent.stateDir, job.id);
  await mkdir(join(f.cfg.agent.stateDir, "cron-scratch"));
  const idle = { jobId: job.id, createdAt: job.createdAt, observedAt: Date.now(), content: "# Todo\n- [ ]", pendingNotices: false };
  const publish = (value: unknown) => writeFile(path, JSON.stringify(value), { mode: 0o600 });
  const preview = async () => (await f.scheduler.testJob(job.id)).wouldSkipForScratch;
  assert.equal(await preview(), false, "missing");
  await writeFile(path, "{", { mode: 0o600 });
  assert.equal(await preview(), false, "invalid");
  for (const patch of [{ content: null }, { content: undefined }, { content: "- investigate" }, { pendingNotices: true },
    { pendingNotices: undefined }, { pendingNotices: 0 }, { observedAt: Date.now() - 60_001 }, { observedAt: Date.now() + 1 },
    { jobId: "other" }, { createdAt: 0 }]) {
    await publish({ ...idle, ...patch });
    assert.equal(await preview(), false);
  }
  await publish(idle);
  assert.equal(await preview(), true);
  const tick = async () => {
    t.mock.timers.tick(1000);
    while (f.scheduler.runningCount()) await nextTick();
    return f.scheduler.listRuns(job.id)[0];
  };
  f.scheduler.start();
  const skipped = await tick();
  assert.equal(skipped.status, "skipped");
  assert.match(skipped.summary ?? "", /empty scratch/);
  assert.equal(skipped.sessionId, null);
  assert.equal(f.scheduler.getJob(job.id)?.nextRunAt, job.nextRunAt! + 1000);
  assert.equal(f.requests.length, 0);
  assert.equal(f.deliveries.length, 0);
  assert.equal((await f.scheduler.runNow(job.id)).status, "ok");
  await publish({ ...idle, pendingNotices: true });
  assert.equal((await tick()).status, "ok");
  await publish({ ...idle, content: "- inspect" });
  assert.equal((await tick()).status, "ok");
  await publish(idle);
  f.db.emitSignal({ source: "test", kind: "cron.run", gate: "skip" }, 1024);
  assert.equal(await preview(), true, "passive receipts do not defeat future skips");
  const wake = f.db.emitSignal({ source: "test", kind: "notice", gate: "force" }, 1024);
  assert.equal(await preview(), false, "pending native wake");
  f.scheduler.upsertJob({ id: job.id, skipIfScratchEmpty: false });
  assert.equal((await tick()).status, "ok");
  assert.equal(f.requests.length, 4);
  assert.throws(() => f.scheduler.upsertJob({ id: job.id, payloadKind: "command", skipIfScratchEmpty: true }), /recurring/);
  assert.throws(() => f.scheduler.upsertJob({ id: job.id, scheduleKind: "at", skipIfScratchEmpty: true }), /recurring/);
  assert.throws(() => f.scheduler.upsertJob({ id: job.id, triggerScript: "return {fire:true}", skipIfScratchEmpty: true }), /triggerScript/);
  f.scheduler.upsertJob({ id: job.id, skipIfScratchEmpty: true });
  f.db.updateSignalDisposition(wake.record.seq, "woken");
  await publish(idle);
  assert.equal(await preview(), true);
  t.mock.timers.setTime(Date.now() + 120_000);
  assert.equal(await preview(), false, "older than cron.scratchMaxAgeSec");
  f.cfg.cron.scratchMaxAgeSec = 0;
  assert.equal(await preview(), true, "0 = no age limit");
  f.cfg.cron.scratchMaxBytes = 16;
  assert.equal(await preview(), false, "larger than cron.scratchMaxBytes");
});

test("existing versioned databases add opt-in scratch gating without enabling legacy jobs", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-scratch-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const filename = join(dir, "ooda.db");
  new StateDb(filename).close();
  const old = new DatabaseSync(filename);
  old.exec("ALTER TABLE cron_jobs DROP COLUMN skip_if_scratch_empty");
  old.exec("INSERT INTO cron_jobs (id,name,enabled,schedule_kind,schedule_expr,timezone,payload_kind,payload_text,session_target,delivery_mode,created_at,updated_at) VALUES ('legacy','test',1,'every','1h','UTC','agentTurn','test','isolated','none',1,1)");
  old.close();
  for (const expected of [undefined, true]) {
    const db = new StateDb(filename);
    try {
      const job = db.getCronJob("legacy")!;
      assert.equal(job.skipIfScratchEmpty, expected);
      db.upsertCronJob({ ...job, skipIfScratchEmpty: true });
    } finally { db.close(); }
  }
});

test("cron trigger skips without waking, persists state, and wakes with its reason or error", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const id = "sensor";
  const payloadText = "Review the queue";
  const added = await f.call("cron", {
    action: "add", id, scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn", payloadText,
    deliveryMode: "announce", deliveryThreadId: "preferred", deliveryThreadTs: "legacy", thinking: "low",
    triggerState: { count: 0 },
    triggerScript: `
      const { stdout, stderr, aggregated, exitCode } = await exec({
        command: 'printf "%s" "$(basename "$PWD")"; printf warning >&2',
        cwd: ".", timeoutSeconds: 2, yieldMs: 10,
      });
      if (exitCode !== 0 || stderr !== "warning" || !aggregated.includes(stdout)) throw Error("exec failed");
      const count = trigger.state.count + 1;
      return { fire: count === 2, state: { count }, message: stdout };
    `,
  });
  assert.equal(added.isError, false);
  for (const res of [added, await f.call("cron", { action: "get", id })]) {
    const { job } = JSON.parse(res.content[0].type === "text" ? res.content[0].text : "");
    assert.equal(job.deliveryThreadId, "preferred");
    assert.equal(job.deliveryThreadTs, "preferred");
  }
  const runFromTool = async () => {
    const receipt = await f.call("cron", { action: "run", id });
    assert.equal(receipt.isError, false);
    return receipt.details?.run as Awaited<ReturnType<CronScheduler["runNow"]>>;
  };
  const skipped = await runFromTool();
  assert.equal(skipped.status, "skipped");
  assert.equal(skipped.sessionId, null);
  assert.equal(skipped.triggerFired, false);
  assert.equal(skipped.triggerStateUpdated, true);
  assert.deepEqual(skipped.triggerState, { count: 1 });
  assert.equal(f.scheduler.listRuns(id)[0]?.status, "skipped");
  assert.deepEqual(f.scheduler.getJob(id)?.triggerState, { count: 1 });
  assert.equal(f.requests.length, 0);
  assert.equal(f.deliveries.length, 0);

  const fired = await runFromTool();
  assert.equal(fired.status, "ok");
  assert.equal(fired.triggerFired, true);
  assert.equal(fired.triggerStateUpdated, true);
  assert.deepEqual(fired.triggerState, { count: 2 });
  assert.equal(f.requests[0]?.prompt, `${payloadText}\n\n[Trigger wake reason]\n${basename(f.cfg.agent.workspace)}`);
  assert.equal(f.requests[0]?.thinkingLevel, "low");
  assert.deepEqual(f.scheduler.getJob(id)?.triggerState, { count: 2 });
  assert.deepEqual(f.deliveries, [["C1", "Agent output", "preferred"]]);
  const retargeted = await f.call("cron", {
    action: "add", name: "Another channel", scheduleKind: "every", scheduleExpr: "1h",
    payloadKind: "agentTurn", payloadText, deliveryMode: "announce", deliveryChannel: "C2",
  });
  assert.equal((retargeted.structuredContent?.job as { deliveryThreadTs: string | null }).deliveryThreadTs, null);

  for (const triggerScript of ['throw Error("sensor offline")', 'return { fire: "yes" }']) {
    assert.equal((await f.call("cron", { action: "update", id, triggerScript })).isError, false);
    assert.equal((await f.scheduler.runNow(id)).status, "ok");
    assert.match(f.requests.at(-1)?.prompt ?? "", /^Review the queue\n\n\[Trigger error — fail-open\]/);
  }
  assert.match(f.requests[1]?.prompt ?? "", /sensor offline/);
  assert.deepEqual(f.scheduler.getJob(id)?.triggerState, { count: 2 });
});

test("cron run reports its own gate state when a job is edited during the payload", async (t) => {
  const f = await fixture(t);
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn", payloadText: "Review queue",
    triggerState: { count: 1 }, triggerScript: "return { fire: true, state: { count: trigger.state.count + 1 } }" });
  f.setResponse(async () => {
    assert.deepEqual(f.scheduler.getJob(job.id)?.triggerState, { count: 2 });
    f.scheduler.upsertJob({ id: job.id, triggerState: { count: 99 } });
    return { text: "Reviewed" };
  });
  const run = await f.scheduler.runNow(job.id);
  assert.equal(run.status, "ok");
  assert.equal(run.triggerStateUpdated, true);
  assert.deepEqual(run.triggerState, { count: 2 });
  assert.deepEqual(f.scheduler.getJob(job.id)?.triggerState, { count: 99 });
});

test("cron test evaluates only the gate and writes only changed state on request", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "1h", payloadKind: "command",
    payloadText: "touch unexpected-payload", deliveryMode: "announce", deliveryMedium: "slack", deliveryChannel: "C1",
    triggerScript: `return { fire: true, message: "ready", state: { checked: true } }`,
  });
  const dry = await f.scheduler.testJob(job.id);
  assert.deepEqual(dry.gate, { hasTrigger: true, fire: true, message: "ready", stateBefore: null,
    stateAfter: { checked: true }, stateChanged: true, stateWritten: false, error: null, durationMs: dry.gate.durationMs });
  assert.deepEqual(f.scheduler.getJob(job.id), { ...job, triggerState: null });
  const checked = await f.scheduler.testJob(job.id, { persistState: true });
  assert.equal(checked.gate.stateWritten, true);
  assert.deepEqual(f.scheduler.getJob(job.id)?.triggerState, { checked: true });
  const unchanged = await f.scheduler.testJob(job.id, { persistState: true });
  assert.equal(unchanged.gate.stateChanged, false);
  assert.equal(unchanged.gate.stateWritten, false);
  f.scheduler.upsertJob({ id: job.id, triggerScript: 'return { fire: true, state: { stale: true } }' });
  const stale = f.scheduler.testJob(job.id, { persistState: true });
  f.scheduler.upsertJob({ id: job.id, triggerState: { checked: false } });
  const staleGate = (await stale).gate;
  assert.equal(staleGate.stateChanged, true);
  assert.equal(staleGate.stateWritten, false);
  assert.deepEqual(f.scheduler.getJob(job.id)?.triggerState, { checked: false });
  f.scheduler.upsertJob({ id: job.id, payloadKind: "agentTurn", triggerScript: 'throw Error("sensor offline")' });
  const failed = await f.scheduler.testJob(job.id, { persistState: true });
  assert.equal(failed.gate.error, "sensor offline");
  assert.equal(failed.gate.stateWritten, false);
  f.scheduler.upsertJob({ id: job.id, triggerScript: null });
  const noTrigger = await f.scheduler.testJob(job.id);
  assert.equal(noTrigger.gate.hasTrigger, false);
  assert.equal(noTrigger.gate.fire, true);
  const toolTest = await f.call("cron", { action: "test", id: job.id, sampleText: "", persistState: true });
  assert.equal(toolTest.isError, false);
  assert.deepEqual(toolTest.details?.delivery, { mode: "announce", medium: "slack", target: { channelId: "C1", threadId: null },
    resolved: false, error: null, suppressesNoReply: true, wouldDeliverSample: false });
  const openGate = await f.scheduler.testJob(f.scheduler.upsertJob({ ...job, id: "agent-gate", payloadKind: "agentTurn" }).id);
  assert.equal(openGate.gate.fire, true);
  assert.equal(f.requests.length, 0);
  assert.equal(f.deliveries.length, 0);
  assert.deepEqual(f.scheduler.listRuns(), []);
  await assert.rejects(access(join(f.cfg.agent.workspace, "unexpected-payload")), { code: "ENOENT" });
});

test("cron test previews the exact announcement target: the creator's accountId when present, omitted when absent", async (t) => {
  const f = await fixture(t);
  const creator = { ...f.ctx.principal, medium: "slack", channelId: "C1", accountId: "A" };
  const target = async (principal: Principal) => (await f.scheduler.testJob(f.scheduler.upsertJob({ scheduleKind: "every",
    scheduleExpr: "1h", payloadKind: "agentTurn", payloadText: "Ping", deliveryMode: "announce", deliveryMedium: "slack",
    deliveryChannel: "C1", creatorPrincipal: { lane: "user", principal } }).id)).delivery.target;
  assert.deepEqual(await target(creator), { channelId: "C1", threadId: null, accountId: "A" });
  assert.deepEqual(await target({ ...creator, accountId: undefined }), { channelId: "C1", threadId: null });
});

test("trigger shell deadlines are honored and stuck scripts fail open", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.cron.triggerTimeoutSec = 1;
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn",
    payloadText: "Check sensors",
    triggerScript: `const { exitCode } = await exec({ command: "sleep 3", timeoutSeconds: 0.1 });
      return { fire: exitCode !== null, state: { exitCode } };`,
  });
  assert.equal((await f.scheduler.runNow(job.id)).status, "skipped");
  assert.deepEqual(f.scheduler.getJob(job.id)?.triggerState, { exitCode: null });

  f.scheduler.upsertJob({ id: job.id, triggerScript: "await Promise.resolve(); while (true) {}" });
  assert.equal((await f.scheduler.runNow(job.id)).status, "ok");
  assert.match(f.requests[0]?.prompt ?? "", /\[Trigger error — fail-open\]\n.*timed out/i);
});

test("per-job cron timeout stops commands and overrides the runner deadline, including zero", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const add = { action: "add", scheduleKind: "every", scheduleExpr: "1h", timeoutSec: 1 };
  assert.equal((await f.call("cron", { ...add, id: "slow-shell", payloadKind: "command",
    payloadText: "printf started; sleep 3 & wait; printf finished",
  })).isError, false);
  const command = await f.scheduler.runNow("slow-shell");
  assert.equal(command.status, "error");
  assert.match(command.error ?? "", /timed out/i);
  assert.equal(command.summary, "started");
  assert.equal(f.requests.length, 0);

  const job = f.scheduler.upsertJob({ id: "slow-agent", scheduleKind: "every", scheduleExpr: "1h", timeoutSec: 0.1,
    payloadKind: "agentTurn", payloadText: "Check the queue" });
  f.setResponse(() => new Promise(() => {}));
  const turn = await f.scheduler.runNow(job.id);
  assert.equal(turn.status, "error");
  assert.match(turn.error ?? "", /timed out/i);
  assert.equal(f.requests[0]?.signal?.aborted, true);

  f.cfg.runtime.timeoutSec = 0.05;
  f.setResponse(async () => {
    await new Promise((resolve) => setTimeout(resolve, 150));
    return { text: "Completed" };
  });
  f.scheduler.upsertJob({ id: job.id, timeoutSec: 0 });
  assert.equal((await f.scheduler.runNow(job.id)).status, "ok");
});

test("command cron honors per-job output silence and size limits, including 0 for none", { timeout: 12000 }, async (t) => {
  const f = await fixture(t);
  const add = { scheduleKind: "every", scheduleExpr: "1h", payloadKind: "command" } as const;
  const run = async (id: string, extra: Partial<Parameters<typeof f.scheduler.upsertJob>[0]>) =>
    f.scheduler.runNow(f.scheduler.upsertJob({ ...add, id, ...extra }).id);
  const [silent, chatty, unlimited] = await Promise.all([
    run("silent", { payloadText: "env printf started; sleep 5", noOutputTimeoutSec: 1.5 }),
    run("chatty", { payloadText: "for i in 1 2 3 4 5 6; do printf . >&2; sleep 0.2; done", noOutputTimeoutSec: 1 }),
    run("unlimited", { payloadText: "sleep 0.5; printf done", noOutputTimeoutSec: 0 }),
  ]);
  assert.deepEqual([silent.status, silent.error, silent.summary], ["error", "Command cron produced no output for 1.5s", "started"]);
  assert.deepEqual([chatty.status, chatty.summary], ["ok", "......"], "output resets the timer past the limit");
  assert.equal(unlimited.status, "ok");
  for (const limit of [{ outputMaxBytes: 0 }, { noOutputTimeoutSec: 0 }]) {
    assert.throws(() => f.scheduler.upsertJob({ ...add, payloadKind: "agentTurn", payloadText: "hi", ...limit }), /require a command payload/);
  }
  if (process.platform !== "win32") {
    f.cfg.tools.killGraceMs = 800;
    const cleaned = await run("cleanup", { payloadText: "sleep 5 >/dev/null 2>&1 & printf done", noOutputTimeoutSec: 0.4 });
    assert.deepEqual([cleaned.status, cleaned.summary], ["ok", "done"]);
  }

  f.cfg.cron.commandMaxOutputChars = 4;
  const bytes = { payloadText: "printf 'abcdé\\303\\251'" };
  assert.equal((await run("bytes", { ...bytes, outputMaxBytes: 3 })).command?.stdout, "é", "bytes, never half a character");
  assert.equal((await run("bytes", { outputMaxBytes: 0 })).command?.stdout, "abcdéé", "0 beats the global cap");
  assert.equal((await run("bytes", { outputMaxBytes: null })).command?.stdout, "cdéé", "null inherits it again");
  assert.throws(() => f.scheduler.upsertJob({ id: "bytes", outputMaxBytes: -1 }), /Invalid cron outputMaxBytes/);
  assert.throws(() => f.scheduler.upsertJob({ id: "bytes", noOutputTimeoutSec: -1 }), /Invalid cron noOutputTimeoutSec/);
});

test("opening a v2 database twice preserves cron rows and adds nullable trigger, timeout and thinking fields", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-cron-migration-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const filename = join(dir, "ooda.db");
  new StateDb(filename).close();
  const old = new DatabaseSync(filename);
  try {
    old.exec("PRAGMA user_version = 0"); // The legacy cron schema predates versioned migrations.
    const columns = old.prepare("PRAGMA table_info(cron_jobs)").all();
    for (const name of ["trigger_script", "trigger_state_json", "timeout_sec", "thinking", "no_output_timeout_sec", "output_max_bytes"]) {
      if (columns.some((column) => column.name === name)) old.exec(`ALTER TABLE cron_jobs DROP COLUMN ${name}`);
    }
    old.exec(`INSERT INTO cron_jobs (id, name, enabled, schedule_kind, schedule_expr, timezone,
      payload_kind, payload_text, session_target, delivery_mode, created_at, updated_at, next_run_at)
      VALUES ('legacy', 'Legacy', 1, 'every', '1h', 'UTC', 'agentTurn', 'Keep me', 'isolated', 'none', 1, 1, 42)`);
  } finally {
    old.close();
  }
  for (let i = 0; i < 2; i++) {
    const upgraded = new StateDb(filename);
    try {
      const job = upgraded.getCronJob("legacy");
      assert.ok(job);
      assert.equal(job.payloadText, "Keep me");
      assert.equal(job.nextRunAt, 42);
      assert.equal(job.triggerScript, null);
      assert.deepEqual(job.triggerState, i === 0 ? null : { count: 4 });
      assert.equal(job.timeoutSec, i === 0 ? null : 0);
      assert.equal(job.thinking, i === 0 ? null : "max");
      assert.deepEqual([job.noOutputTimeoutSec, job.outputMaxBytes], i === 0 ? [undefined, undefined] : [30, 0]);
      if (i === 0) upgraded.upsertCronJob({ ...job, triggerState: { count: 4 }, timeoutSec: 0, thinking: "max", noOutputTimeoutSec: 30, outputMaxBytes: 0 });
    } finally {
      upgraded.close();
    }
  }
});

test("a pre-ledger SQLite database opens read-only, then migrates in place without losing child data", async (t) => {
  const f = await fixture(t);
  f.cfg.objectives.enabled = false;
  const runId = spawnedId(await f.call("spawn_orchestrator", { objective: "Preserve this run", context: "Keep me" }));
  await f.subagents.settleSession(f.parent.sessionId);
  f.db.setChildCardMessageId(runId, "existing-card");
  const killedId = spawnedId(await f.call("spawn_orchestrator", { objective: "Cancel old work", context: "" }));
  const notifiedId = spawnedId(await f.call("spawn_orchestrator", { objective: "Already notified", context: "" }));
  const unnotifiedId = spawnedId(await f.call("spawn_orchestrator", { objective: "Not yet notified", context: "" }));
  await f.subagents.settleSession(f.parent.sessionId);
  f.db.upsertChildRun({ ...f.db.getChildRun(killedId)!, status: "killed" });
  const filename = f.db.dbPath;
  const columns = ["resolution", "resolution_note", "resolved_at", "wake_delivered", "last_reminded_at", "remind_count"];
  const old = new DatabaseSync(filename);
  const original = (() => {
    try {
      old.prepare(`UPDATE child_runs SET status = 'interrupted', ended_at = 10,
        telemetry_json = json_set(telemetry_json, '$.wakeNotified', json('true')) WHERE run_id = ?`).run(notifiedId);
      old.prepare("UPDATE child_runs SET status = 'interrupted', ended_at = 10 WHERE run_id = ?").run(unnotifiedId);
      old.exec("PRAGMA user_version = 0; DROP INDEX IF EXISTS idx_child_runs_unresolved");
      const existing = new Set(old.prepare("PRAGMA table_info(child_runs)").all().map(({ name }) => name));
      for (const column of columns) if (existing.has(column)) old.exec(`ALTER TABLE child_runs DROP COLUMN ${column}`);
      return old.prepare("SELECT * FROM child_runs WHERE run_id = ?").get(runId);
    } finally { old.close(); }
  })();
  assert.ok(original);
  assert.deepEqual(new Set(StateDb.readOrchestratorLedger(filename, { unresolvedOnly: true }).map((entry) => entry.runId)),
    new Set([runId, killedId, notifiedId, unnotifiedId]));
  const migrated = new StateDb(filename);
  try {
    const entry = migrated.listOrchestratorLedger({ unresolvedOnly: true }).find((row) => row.runId === runId)!;
    const canceled = migrated.getChildRun(killedId)!;
    assert.deepEqual([canceled.resolution, canceled.resolutionNote, canceled.resolvedAt], ["dismissed", "Legacy canceled run", canceled.endedAt]);
    assert.equal(entry.cardMessageId, "existing-card");
    assert.equal(entry.resolution, null);
    assert.equal(entry.wakeDelivered, false);
    const notified = migrated.getChildRun(notifiedId)!;
    assert.deepEqual([notified.remindCount, notified.lastRemindedAt], [1, 10]);
    migrated.reconcileOnStartup();
    assert.deepEqual(new Set(migrated.listDueInboxItems().map(item => item.runId)), new Set([runId, notifiedId, unnotifiedId]));
    const raw = new DatabaseSync(filename, { readOnly: true });
    try {
      const stored = raw.prepare("SELECT * FROM child_runs WHERE run_id = ?").get(runId)!;
      assert.deepEqual({ ...stored }, { ...original, resolution: null, resolution_note: null, resolved_at: null,
        wake_delivered: 0, last_reminded_at: null, remind_count: 0 });
      assert.deepEqual(raw.prepare("PRAGMA foreign_key_check").all(), []);
    } finally { raw.close(); }
    migrated.resolveLedgerEntry(runId, "dismissed", "Historical work");
  } finally { migrated.close(); }
  const reopened = new StateDb(filename);
  try { assert.equal(reopened.getChildRun(runId)?.resolutionNote, "Historical work"); }
  finally { reopened.close(); }
});

test("explicit wait resolves v0.0.16 completions without an unread marker and returns one result", async (t) => {
  const f = await fixture(t);
  const ids = ["Marker absent", "Marker zero"].map((task) => f.subagents.spawn({ parentSessionId: f.parent.sessionId,
    principal: f.ctx.principal, task, isOrchestrator: true, wakeOnComplete: false }).runId);
  await f.subagents.settleSession(f.parent.sessionId);
  const raw = new DatabaseSync(f.db.dbPath);
  try {
    raw.prepare("UPDATE child_runs SET telemetry_json = json_remove(telemetry_json, '$.waitReceiptPending') WHERE run_id = ?").run(ids[0]);
    raw.prepare("UPDATE child_runs SET telemetry_json = json_set(telemetry_json, '$.waitReceiptPending', 0) WHERE run_id = ?").run(ids[1]);
  } finally { raw.close(); }
  assert.deepEqual((await f.call("subagents", { action: "wait" })).structuredContent?.completed, []);
  for (const runId of ids) {
    const waited = await f.call("subagents", { action: "wait", runId });
    assert.deepEqual((waited.structuredContent?.completed as ChildRunInfo[]).map((child) => child.resultText), ["Agent output"]);
    assert.equal(f.db.getChildRun(runId)?.resolution, "resolved");
    assert.equal(f.db.getChildRun(runId)?.wakeDelivered, false);
    assert.equal(waited.structuredContent?.child, undefined);
    for (let i = 0; i < 2; i++) {
      const status = await f.call("subagents", { action: "status", runId });
      assert.equal((status.structuredContent?.child as ChildRunInfo).resultText, "Agent output");
    }
  }
});

test("legacy direct-message reminders check the stored peer against current policy", async (t) => {
  const delivered: string[] = [];
  const f = await fixture(t, async (_medium, { channelId }) => {
    delivered.push(channelId);
    return { messageId: "reminder" };
  });
  f.cfg.objectives.enabled = false;
  for (const userId of ["allowed-peer", "denied-peer"]) {
    const principal = { medium: "slack", chatType: "direct", userId, channelId: `dm-${userId}` } as const;
    const session = f.db.ensureSession({ sessionKey: principal.channelId, principal });
    const { runId } = f.subagents.spawn({ parentSessionId: session.sessionId, principal, task: "Legacy task", isOrchestrator: true });
    await f.subagents.settleSession(session.sessionId);
    const row = f.db.getChildRun(runId)!;
    f.db.upsertChildRun({ ...row, status: "interrupted", telemetry: { ...row.telemetry!, parentUserId: undefined, originPrincipal: undefined } });
  }
  f.cfg.permissions.deny = ["denied-peer"];
  const before = f.requests.length;
  f.cfg.objectives.enabled = true;
  f.director.reconcileOnStartup();
  for (const userId of ["allowed-peer", "denied-peer"]) {
    await f.subagents.settleSession(f.db.getSessionByKey(`dm-${userId}`)!.sessionId);
  }
  assert.deepEqual(f.requests.slice(before).map(({ principal }) => principal.userId), ["allowed-peer"]);
  assert.deepEqual(delivered, ["dm-allowed-peer"]);
});

test("a cron targeting an interactive session cannot surface its orchestrator as a user card", async (t) => {
  const f = await fixture(t);
  let runId: string | undefined;
  f.setResponse(async (req) => {
    if (req.lane === "cron") {
      runId = spawnedId(await f.engine.executeTool("spawn_orchestrator", { objective: "Review the export" }, req));
    }
    return { text: "Done" };
  });
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn",
    payloadText: "Check this thread", sessionTarget: f.parent.sessionId });
  const run = await f.scheduler.runNow(job.id);
  assert.equal(run.status, "ok", run.error ?? undefined);
  assert.equal(run.sessionId, f.parent.sessionId);
  assert.ok(runId);
  assert.equal((await waitForChild(f.subagents, runId))?.surface, "none");
});

test("an interval cron skips missed ticks without shifting cadence and can target an existing session", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const now = Date.parse("2026-01-15T14:29:50Z");
  t.mock.timers.enable({ apis: ["Date", "setInterval"], now });
  f.cfg.cron.pollIntervalMs = 100;
  const pending = gate();
  const entered = gate();
  const ephemeral: EphemeralSessionEndedEvent[] = [];
  f.bus.on("session.ephemeralEnded", (event) => { ephemeral.push(event); });
  f.setResponse(async () => { entered.release(); await pending.done; return { text: "Finished" }; });
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "1s", payloadKind: "agentTurn",
    payloadText: "Check this thread", sessionTarget: f.parent.sessionId });
  f.scheduler.start();
  t.mock.timers.tick(1000);
  await entered.done;
  assert.equal(f.scheduler.listRuns(job.id)[0].status, "running");
  assert.equal(f.scheduler.getJob(job.id)?.nextRunAt, now + 2000);
  t.mock.timers.tick(1400);
  pending.release();
  await nextTick();
  assert.equal(f.scheduler.getJob(job.id)?.lastStatus, "ok");
  assert.equal(f.scheduler.getJob(job.id)?.nextRunAt, now + 3000);
  assert.equal(f.requests.length, 1);
  assert.equal(f.requests[0].sessionId, f.parent.sessionId, "a named sessionTarget runs in that session");
  assert.equal(f.requests[0].sessionKey, f.parent.sessionKey);
  const main = f.scheduler.upsertJob({ scheduleKind: "at", scheduleExpr: new Date(now + 100).toISOString(),
    payloadKind: "agentTurn", payloadText: "Reuse the cron session", sessionTarget: "main" });
  assert.ok((await f.scheduler.runNow(main.id)).sessionId);
  assert.equal(f.scheduler.getJob(main.id)?.nextRunAt, main.nextRunAt, "manual run must not consume a scheduled slot");
  assert.deepEqual(ephemeral, []);
});

test("heartbeat skips missing and comments-only files, runs real instructions, and uses the configured timer file", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const job = f.scheduler.upsertJob({ scheduleKind: "every", scheduleExpr: "1h", payloadKind: "heartbeat",
    sessionTarget: "main", deliveryMode: "announce", deliveryChannel: "C2", thinking: "medium" });
  assert.equal((await f.scheduler.runNow(job.id)).status, "skipped");
  const file = join(f.cfg.agent.workspace, "HEARTBEAT.md");
  await writeFile(file, "# Heartbeat\n<!-- add checks\n here -->\n");
  assert.equal((await f.scheduler.runNow(job.id)).status, "skipped");
  assert.equal(f.requests.length, 0);
  await writeFile(file, "Check the queue");
  f.setResponse(async () => ({ text: " HEARTBEAT_OK\n" }));
  assert.equal((await f.scheduler.runNow(job.id)).status, "ok");
  assert.equal(f.requests[0].prompt, "Check the queue");
  assert.equal(f.requests[0].thinkingLevel, "medium");
  assert.deepEqual(f.deliveries, []);

  f.cfg.cron.heartbeat = { enabled: true, everySec: 0.02, file: "custom-heartbeat.md", targetChannel: "C3", targetMedium: "test" };
  await writeFile(join(f.cfg.agent.workspace, f.cfg.cron.heartbeat.file), "Check the custom checklist");
  assert.equal((await f.scheduler.runNow(job.id)).status, "ok");
  assert.equal(f.requests[1].prompt, "Check the custom checklist");
  assert.equal(f.requests[1].sessionId, f.requests[0].sessionId, "unchanged job audience retains its session");
  const ready = gate();
  f.setResponse(async () => {
    f.scheduler.stop();
    ready.release();
    return { text: "Custom check passed" };
  });
  f.scheduler.start();
  await ready.done;
  await nextTick();
  assert.equal(f.requests[2].prompt, "Check the custom checklist");
  // An unset heartbeat lane defaults to "low" (runtime.thinkingLevelByLane), never above runtime.thinkingLevel.
  assert.equal(f.requests[2].thinkingLevel, "low");
  assert.deepEqual(f.deliveries, [["C3", "Custom check passed", undefined]]);
  assert.equal(f.scheduler.listRuns().length, 5);
});

test("cron aliases share open defaults and enforce tightened management, command and ownership permissions", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const add = { action: "add", scheduleKind: "every", scheduleExpr: "300", name: "Check" };
  const shell = { payloadKind: "command", payloadText: "printf ready" };
  const agent = { payloadKind: "agentTurn", payloadText: "Check status" };
  assert.equal((await f.call("automations", { ...add, ...shell, id: "open", deliveryMode: "announce" })).isError, false);
  const open = f.scheduler.getJob("open");
  assert.equal(open?.createdBy, "alice");
  assert.equal(open.deliveryChannel, "C1");
  assert.equal(open.deliveryThreadTs, "102.1");
  assert.equal((await f.call("cron", { action: "run", jobId: "open" })).isError, false);
  assert.deepEqual(f.deliveries, [["C1", "ready", "102.1"]]);
  const removed = await f.call("automations", { action: "remove", id: "open" });
  assert.equal(removed.details?.removed, true);
  assert.deepEqual(removed.structuredContent, { removed: true });

  f.cfg.permissions.cron = { allowFrom: ["alice", "bob"], allowCommandPayload: ["bob"], manageAll: [] };
  async function rejects(tool: string, params: Record<string, unknown>, reason: RegExp, userId?: string) {
    const res = await f.call(tool, params, userId);
    assert.equal(res.isError, true);
    assert.match(res.content[0].type === "text" ? res.content[0].text : "", reason);
  }
  await rejects("automations", add, /allowFrom/, "charlie");
  await rejects("cron", { ...add, ...shell }, /allowCommandPayload/);
  await rejects("cron", { ...add, ...agent, triggerScript: "return { fire: false }" }, /allowCommandPayload/);
  assert.equal((await f.call("cron", { ...add, ...agent, id: "owned", createdBy: "bob", ownerPluginId: "spoofed" })).isError, false);
  assert.equal(f.scheduler.getJob("owned")?.createdBy, "alice");
  assert.equal(f.scheduler.getJob("owned")?.ownerPluginId, null);
  await rejects("cron", { action: "update", id: "owned", ...shell }, /allowCommandPayload/);
  await rejects("cron", { action: "update", id: "owned", triggerScript: "return { fire: false }" }, /allowCommandPayload/);
  await rejects("automations", { action: "update", id: "owned", name: "Hijack" }, /access denied/, "bob");
  await rejects("cron", { action: "remove", id: "owned" }, /access denied/, "bob");
  assert.equal((await f.call("cron", { action: "update", id: "owned", name: "Updated" })).isError, false);
  assert.equal(f.scheduler.getJob("owned")?.name, "Updated");
  assert.equal((await f.call("cron", { action: "remove", id: "owned" })).details?.removed, true);
  assert.equal((await f.call("automations", { ...add, ...shell, id: "ops" }, "bob")).isError, false);
  await rejects("cron", { action: "run", id: "ops", ...agent }, /access denied/);
  assert.equal(f.requests.length, 0);
});

test("restricted cron lists and history expose only jobs the caller can get", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  t.mock.timers.enable({ apis: ["Date"], now: Date.now() });
  f.cfg.permissions.cron.manageAll = [];
  f.cfg.permissions.cron.allowCommandPayload = [];
  const schedule = { scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn", payloadText: "Check status" } as const;
  for (const job of [
    { ...schedule, id: "mine", createdBy: "alice" },
    { ...schedule, id: "other", createdBy: "bob" },
    { ...schedule, id: "plugin", createdBy: "alice", ownerPluginId: "plugin" },
    { ...schedule, id: "command", createdBy: "alice", payloadKind: "command" as const, payloadText: "printf ready" },
  ]) {
    f.scheduler.upsertJob(job);
  }
  await f.scheduler.runNow("mine");
  t.mock.timers.tick(1);
  await f.scheduler.runNow("other");
  const { instanceId: _instanceId, ...mine } = f.scheduler.getJob("mine")!;
  assert.deepEqual((await f.call("cron", { action: "list" })).details?.jobs, [{ ...mine, deliveryThreadId: null }]);
  assert.deepEqual((await f.call("cron", { action: "runs", jobId: " ", limit: 1 })).details?.runs, f.scheduler.listRuns("mine"));
  for (const id of ["other", "plugin", "command"]) {
    assert.equal((await f.call("cron", { action: "get", id })).isError, true);
    assert.equal((await f.call("cron", { action: "test", id, persistState: true })).isError, true);
    assert.equal((await f.call("cron", { action: "runs", id })).isError, true);
  }
});

test("a recreated main cron job runs independently without exposing its predecessor's transcript or run", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  t.mock.timers.enable({ apis: ["Date"], now: Date.now() });
  f.cfg.permissions.cron.manageAll = [];
  const id = "reusable";
  const add = { action: "add", id, scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn",
    payloadText: "Check status", sessionTarget: "main" };
  assert.equal((await f.call("cron", add)).isError, false);
  const started = gate();
  const finish = gate();
  f.setResponse(async ({ prompt }) => {
    if (prompt === "new task") return { text: "Current owner's output" };
    started.release();
    await finish.done;
    return { text: "Former owner's output", aborted: true };
  });
  const pending = f.scheduler.runNow(id);
  let current;
  try {
    await started.done;
    assert.equal((await f.call("cron", { action: "remove", id })).details?.removed, true);
    assert.equal((await f.call("cron", { ...add, payloadText: "new task" }, "bob")).isError, false);
    assert.deepEqual((await f.call("cron", { action: "runs", id }, "bob")).details?.runs, []);
    assert.equal(f.scheduler.getJob(id)?.lastRunAt, null);
    current = await f.scheduler.runNow(id);
  } finally {
    finish.release();
    await pending;
  }
  const old = await pending;
  assert.equal(old.summary, "Former owner's output");
  assert.ok(old.error);
  assert.ok(old.sessionId);
  assert.equal(current.summary, "Current owner's output");
  assert.notEqual(current.sessionId, old.sessionId);
  assert.deepEqual((await f.call("cron", { action: "runs", id }, "bob")).details?.runs, [current]);
  assert.deepEqual((await f.call("cron", { action: "runs" }, "bob")).details?.runs, [current]);
  assert.deepEqual(f.scheduler.listRuns(), [current]);
});

test("child tools queue at capacity, forward progress, steer active runs and persist terminal state", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.maxConcurrent = 1;
  const spawned: ChildRunInfo[] = [];
  const progress: Array<Extract<ChildLifecycleEvent, { type: "progress" }>> = [];
  const ended: ChildRunInfo[] = [];
  const ephemeral: EphemeralSessionEndedEvent[] = [];
  f.bus.on("session.ephemeralEnded", (event) => { ephemeral.push(event); });
  f.bus.on("child.lifecycle", (event) => {
    if (event.type === "spawned") spawned.push(event.child);
    else if (event.type === "ended") ended.push(event.child);
    else if (event.type === "progress") progress.push(event);
  });
  f.setResponse(async (req) => {
    req.onEvent?.({ type: "tool_end", toolCallId: "t1", toolName: "read", durationMs: 7, isError: false });
    req.onEvent?.({ type: "status", text: "working" });
    if (req.prompt === "hold") {
      await new Promise<void>((resolve) => {
        if (req.signal?.aborted) resolve();
        else req.signal?.addEventListener("abort", () => resolve(), { once: true });
      });
      return { text: "", aborted: true };
    }
    return { text: "queued work completed" };
  });
  const first = await f.registry.execute("sessions_spawn", { task: "hold", label: "first", model: "child-model", thinkingLevel: "low" }, {
    ...f.ctx, principal: { ...f.ctx.principal, accountId: "work" },
  });
  const blankOptions = { task: "next", label: " ", model: "", backend: "", thinkingLevel: " " };
  const spawnTool = f.registry.list(["sessions_spawn"])[0];
  assert.ok(Check(spawnTool.parameters, blankOptions));
  const second = await f.call("sessions_spawn", blankOptions);
  const blankTask = await f.call("sessions_spawn", { task: " " });
  assert.equal(blankTask.isError, true);
  assert.match(blankTask.content.find((item) => item.type === "text")?.text ?? "", /task is required/);
  const third = await f.call("sessions_spawn", { task: "never dispatch" });
  const runId = first.details?.runId;
  const childSessionId = first.details?.childSessionId;
  const queuedId = third.details?.runId;
  assert.ok(typeof runId === "string");
  assert.equal(typeof childSessionId, "string");
  await nextTick();
  assert.equal(first.details?.status, "running");
  assert.equal(second.details?.status, "running");
  assert.equal(spawned.length, 3);
  assert.equal(spawned[0].parentSessionId, f.parent.sessionId);
  assert.equal(spawned[0].accountId, "work");
  await nextTick();
  assert.deepEqual(f.requests.map((req) => req.prompt), ["hold"]);
  assert.equal(f.requests[0].model, "child-model");
  assert.equal(f.requests[0].principal.chatType, "internal");
  assert.equal(f.requests[0].thinkingLevel, "low");
  assert.deepEqual(progress.map((event) => event.toolName ?? event.statusText), ["read", "working"]);
  const list = await f.call("subagents", { action: "list" });
  assert.ok(Array.isArray(list.details?.children));
  assert.equal(list.details.children.length, 3);
  const waiting = await f.call("subagents", { action: "wait", runId, timeoutMs: 0 });
  assert.deepEqual(waiting.details?.child, spawned[0]);
  const ac = new AbortController();
  const waitingUntilAborted = f.subagents.waitMany({ requesterSessionId: f.parent.sessionId, runIds: [runId], checkInSec: 0, signal: ac.signal });
  ac.abort();
  const aborted = await waitingUntilAborted;
  assert.equal(aborted.wakeReason, "aborted");
  assert.deepEqual(aborted.stillRunning.map((child) => child.runId), [runId]);
  const active = await f.call("session_status", { sessionId: childSessionId });
  assert.equal(active.details?.running, true);
  assert.equal(active.details?.model, "child-model");
  assert.deepEqual((await f.call("subagents", { action: "steer", runId: queuedId, text: "Keep this correction" })).structuredContent,
    { steered: false, accepted: true, delivery: "queued", delivered: false, mode: "queued" });
  assert.deepEqual((await f.call("subagents", { action: "steer", runId: second.details?.runId, text: "Apply this before starting" })).structuredContent,
    { steered: false, accepted: true, delivery: "queued", delivered: false, mode: "queued" });
  assert.equal((await f.call("subagents", { action: "steer", runId, text: "Focus" })).details?.steered, true);
  assert.equal((await f.call("sessions_send", { sessionId: childSessionId, text: "Narrow it", mode: "steer" })).details?.status, "steered");
  assert.deepEqual(f.steering, [[childSessionId, "Focus"], [childSessionId, "Narrow it"]]);
  assert.equal((await f.call("subagents", { action: "kill", runId: queuedId })).details?.killed, true);
  assert.equal((await f.call("subagents", { action: "kill", runId })).details?.killed, true);
  const all = await f.call("subagents", { action: "wait", runId: " " });
  assert.equal(all.details?.children, undefined);
  assert.ok(Array.isArray(all.details?.completed));
  assert.equal((all.details.completed as ChildRunInfo[]).length, 3);
  assert.equal(f.requests[0].signal?.aborted, true);
  assert.equal(f.requests.length, 2);
  assert.match(f.requests[1].prompt, /^next\b[\s\S]*Apply this before starting/);
  assert.deepEqual(ended.map((child) => child.status), ["killed", "killed", "completed"]);
  assert.equal(ended.find(({ runId: endedId }) => endedId === runId)?.accountId, "work");
  assert.deepEqual(f.subagents.get(String(queuedId))?.telemetry?.unconsumedParentMessages, ["Keep this correction"]);
  assert.equal(f.subagents.get(ended[2].runId)?.resultText, "queued work completed");
  assert.deepEqual(ephemeral, ended.map((child) => ({
    sessionId: child.childSessionId, sessionKey: `subagent:${child.runId}`, lane: "subagent",
  })));
});

test("subagents get only bootstrap files that opt into their lane", async (t) => {
  const f = await fixture(t);
  f.cfg.agent.bootstrapFiles = [{ path: "SOUL.md" }, { path: "CHILD.md", lanes: ["subagent"] }];
  await writeFile(join(f.ctx.workspace, "SOUL.md"), "regular persona");
  await writeFile(join(f.ctx.workspace, "CHILD.md"), "worker rules");
  await f.engine.runTurn({ sessionKey: f.parent.sessionKey, principal: f.ctx.principal, prompt: "parent" });
  const child = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: f.ctx.principal, task: "child" });
  assert.equal((await waitForChild(f.subagents, child.runId))?.status, "completed");
  assert.match(f.requests[0].systemPrompt, /regular persona/);
  assert.doesNotMatch(f.requests[0].systemPrompt, /worker rules/);
  assert.match(f.requests[1].systemPrompt, /worker rules/);
  assert.doesNotMatch(f.requests[1].systemPrompt, /regular persona/);
});

test("subagent profiles load their own workspace bootstrapFiles and reject path traversal", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.permissions.audienceIsolation = "strict";
  f.cfg.subagents.profiles = {
    orchestrator: { bootstrapFiles: ["ORCHESTRATOR.md", { path: "PRIVATE.md", privateOnly: true }] },
    worker: { bootstrapFiles: ["SUBAGENTS.md"] },
  };
  await writeFile(join(f.cfg.agent.workspace, "ORCHESTRATOR.md"), "orchestrator base v1");
  await writeFile(join(f.cfg.agent.workspace, "SUBAGENTS.md"), "subagent worker rules");
  await writeFile(join(f.cfg.agent.workspace, "PRIVATE.md"), "private dm notes");

  const dmPrincipal = { ...f.ctx.principal, chatType: "direct" } as const;
  const dm = f.db.ensureSession({ sessionKey: "slack:dm", principal: dmPrincipal });
  const orchDm = f.subagents.spawn({
    parentSessionId: dm.sessionId,
    principal: dmPrincipal,
    task: "Run dm plan",
    profile: "orchestrator",
    isOrchestrator: true,
    wakeOnComplete: false,
  });
  await waitForChild(f.subagents, orchDm.runId);
  const orchChannel = f.subagents.spawn({
    parentSessionId: f.parent.sessionId,
    principal: { ...f.ctx.principal, chatType: "channel" },
    task: "Run channel plan",
    profile: "orchestrator",
    isOrchestrator: true,
    wakeOnComplete: false,
  });
  await waitForChild(f.subagents, orchChannel.runId);
  await writeFile(join(f.cfg.agent.workspace, "ORCHESTRATOR.md"), "orchestrator base v2");
  const worker = f.subagents.spawn({
    parentSessionId: f.parent.sessionId,
    principal: f.ctx.principal,
    task: "Run worker slice",
    profile: "worker",
    wakeOnComplete: false,
  });
  await waitForChild(f.subagents, worker.runId);
  const orchReloaded = f.subagents.spawn({
    parentSessionId: dm.sessionId,
    principal: dmPrincipal,
    task: "Run reloaded plan",
    profile: "orchestrator",
    isOrchestrator: true,
    wakeOnComplete: false,
  });
  await waitForChild(f.subagents, orchReloaded.runId);

  assert.match(f.requests[0].systemPrompt, /orchestrator base v1/);
  assert.match(f.requests[0].systemPrompt, /private dm notes/);
  assert.doesNotMatch(f.requests[0].systemPrompt, /subagent worker rules/);
  assert.match(f.requests[1].systemPrompt, /orchestrator base v1/);
  assert.doesNotMatch(f.requests[1].systemPrompt, /private dm notes/);
  assert.match(f.requests[2].systemPrompt, /subagent worker rules/);
  assert.doesNotMatch(f.requests[2].systemPrompt, /orchestrator base/);
  assert.match(f.requests[3].systemPrompt, /orchestrator base v2/);

  const badCfg = join(f.cfg.agent.workspace, "bad-profile-bootstrap.json");
  await writeFile(badCfg, JSON.stringify({ subagents: { profiles: { orchestrator: { bootstrapFiles: ["../secret.md"] } } } }));
  assert.throws(() => loadConfig(badCfg), /subagents\.profiles\.orchestrator\.bootstrapFiles paths must be relative/);
});

test("zero child concurrency limit admits multiple active turns", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const pending = gate();
  f.setResponse(async () => { await pending.done; return { text: "Done" }; });
  const children = [];
  try {
    for (let i = 0; i < 6; i++) children.push(f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: f.ctx.principal, task: `Child ${i}` }));
    await nextTick();
    assert.equal(f.requests.length, children.length);
  } finally {
    pending.release();
    await Promise.all(children.map((child) => waitForChild(f.subagents, child.runId)));
  }
});

test("session tools read the canonical branch, find old messages, and queue follow-ups by session key", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const { parent } = f;
  for (let i = 0; i < 65; i++) {
    f.db.commitIngress({ eventKey: `event:${i}`, sessionKey: parent.sessionKey,
      prompt: i ? `Prompt ${i}` : "Find the aubergine rollout", principal: f.ctx.principal });
  }
  // Raw canonical rows (includeRaw); the default compact view is covered in v031-track-a.test.ts.
  const history = await f.call("sessions_history", { sessionId: " ", sessionKey: "", limit: 60, includeRaw: true });
  assert.ok(Array.isArray(history.details?.entries));
  assert.equal(history.details.entries.length, 60);
  assert.equal(history.details.entries.at(-1)?.payload.text, "Prompt 64");
  // The envelope names the session once; entries carry no redundant session or conversation IDs.
  assert.ok(history.details.entries.every((entry: Record<string, unknown>) => !("sessionId" in entry) && !("conversationId" in entry)));
  assert.equal(history.details.sessionId, parent.sessionId);
  f.cfg.subagents.historyDefaultLimit = 0;
  const allEntries = (await f.call("sessions_history", {})).details?.entries;
  assert.ok(Array.isArray(allEntries));
  assert.equal(allEntries.length, 65);
  // Oversized payload text is clipped head + tail per entry (subagents.historyMaxEntryChars, default 4000).
  const huge = `HEAD ${"x".repeat(50_000)}\n"quoted" TAIL`;
  f.db.commitIngress({ eventKey: "event:huge", sessionKey: parent.sessionKey, prompt: huge, principal: f.ctx.principal });
  const latest = async (args: Record<string, unknown> = {}) => (await f.call("sessions_history", { limit: 1, includeRaw: true, ...args })).details?.entries as any[];
  const [bounded] = await latest();
  assert.ok(JSON.stringify(bounded).length <= 4000, String(JSON.stringify(bounded).length));
  assert.match(bounded.payload.text, /^HEAD x+\n…\[truncated \d+ chars; pass maxEntryChars: 0 for full\]…\nx+\n"quoted" TAIL$/);
  assert.match(bounded.visibility.display, /^HEAD x+\n…\[truncated \d+ chars/);
  // Short leaves (identity, lane) and event metadata survive intact.
  assert.deepEqual([bounded.payload.lane, bounded.payload.principal.userId, bounded.idempotencyKey], ["user", "alice", "event:huge"]);
  const [tight] = await latest({ maxEntryChars: 1200 });
  assert.ok(JSON.stringify(tight).length <= 1200);
  const [full] = await latest({ maxEntryChars: 0 });
  assert.equal(full.payload.text, huge);
  f.cfg.subagents.historyMaxEntryChars = 0;
  assert.equal((await latest())[0].payload.text, huge);
  assert.equal((await f.call("sessions_history", { limit: 1, maxEntryChars: -1 })).isError, true);
  const search = await f.call("sessions_search", { query: "AUBERGINE", channel: " ", limit: 1 });
  assert.match(JSON.stringify(search.details?.results), /Find the aubergine rollout/);
  const metadata = await f.call("sessions_search", { query: "launch planning" });
  assert.match(JSON.stringify(metadata.details?.results), /"matchedMetadata":true/);
  const list = await f.call("sessions_list", { channel: "slack", limit: 1 });
  assert.match(JSON.stringify(list.details?.sessions), new RegExp(parent.sessionId));
  assert.deepEqual((await f.call("sessions_list", { channel: "", limit: 1 })).details?.sessions, list.details?.sessions);
  const pending = gate();
  f.setResponse(async () => { await pending.done; return { text: "Sent" }; });
  try {
    const send = await f.call("sessions_send", { sessionKey: parent.sessionKey, text: "Follow up" });
    assert.equal(send.details?.status, "queued");
    await nextTick();
    const status = await f.call("session_status", {});
    assert.equal(status.details?.running, true);
    assert.equal(status.details?.childCount, 0);
    assert.equal(f.requests[0].prompt, "Follow up");
    assert.equal(f.requests[0].sessionId, parent.sessionId);
  } finally {
    pending.release();
    await nextTick();
  }
});

test("sessions_send preserves managed overrides and the target audience for bootstrap", async (t) => {
  const f = await fixture(t);
  f.cfg.permissions.audienceIsolation = "strict";
  await writeFile(join(f.cfg.agent.workspace, "PRIVATE.md"), "Private follow-up marker");
  f.cfg.subagents.profiles.restricted = { runner: "fixture", model: "restricted-model", systemPrompt: "Read-only follow-up policy",
    provider: "profile-provider", thinkingLevel: "low", bootstrapFiles: [{ path: "PRIVATE.md", privateOnly: true }],
    toolsAllow: ["report_progress", "sessions_list"], toolsDeny: ["sessions_list"] };
  // A finished child rejects prompts, so target one still waiting for a concurrency slot: its turn has not started.
  f.cfg.subagents.maxConcurrent = 1;
  const slot = gate();
  f.setResponse(async ({ prompt }) => { if (prompt === "Hold the slot") await slot.done; return { text: "Done" }; });
  const blocker = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: f.ctx.principal, task: "Hold the slot" });
  t.after(() => slot.release());
  const child = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: f.ctx.principal, task: "Initial check", profile: "restricted",
    provider: "explicit-provider", thinkingLevel: "high" });
  assert.equal(f.subagents.get(blocker.runId)?.status, "running");
  f.cfg.runtime.backend = "another-default";
  const direct = { medium: "cli", chatType: "direct", userId: "operator" } as const;
  const sender = f.db.ensureSession({ sessionKey: "cli:operator", principal: direct });
  const sent = await f.registry.execute("sessions_send", { sessionId: child.childSessionId, text: "Check again" }, {
    ...f.ctx, ...sender, principal: direct,
  });
  assert.equal(sent.details?.status, "queued");
  await nextTick();
  const followup = f.requests.find(({ prompt }) => prompt === "Check again");
  assert.equal(followup?.sessionId, child.childSessionId);
  assert.equal(followup.principal.userId, "operator");
  assert.equal(followup.model, "restricted-model");
  assert.equal(followup.provider, "explicit-provider");
  assert.equal(followup.thinkingLevel, "high");
  assert.match(followup.systemPrompt, /Read-only follow-up policy/);
  assert.doesNotMatch(followup.systemPrompt, /Private follow-up marker/);
  assert.deepEqual(followup.allowedToolNames, ["report_progress"]);
  slot.release();
  await f.subagents.settleSession(f.parent.sessionId);
});

test("sessions_send blocks child-to-ancestor ghost turns, rejects finished children, and delivers medium replies", { timeout: 5000 }, async (t) => {
  const posted: Array<[string, unknown, string]> = [];
  const f = await fixture(t, async (medium, target, text) => { posted.push([medium, target, text]); return { messageId: "m1" }; });
  f.cfg.subagents.allowWorkerSpawns = true; // The child parents a grandchild.
  f.setResponse(async ({ prompt }) => ({ text: prompt === "Quiet" ? "NO_REPLY" : `Re: ${prompt}` }));
  const child = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: f.ctx.principal, task: "Initial check" });
  await waitForChild(f.subagents, child.runId);
  const grandchild = f.subagents.spawn({ parentSessionId: child.childSessionId, principal: f.ctx.principal, task: "Nested check" });
  await waitForChild(f.subagents, grandchild.runId);
  await f.subagents.settleSession(f.parent.sessionId);
  const asChild = (sessionId: string) => ({ ...f.ctx, sessionId, lane: "subagent" as const, principal: { ...f.ctx.principal, medium: "subagent" } });
  for (const [from, to] of [[child.childSessionId, f.parent.sessionId], [grandchild.childSessionId, f.parent.sessionId]]) {
    const ghost = await f.registry.execute("sessions_send", { sessionId: to, text: "Ghost" }, asChild(from));
    assert.equal(ghost.isError, true);
    assert.match(JSON.stringify(ghost.content), /Do not use sessions_send to message a parent or ancestor session/);
  }
  // A finished child is never revived by a follow-up prompt.
  const down = await f.call("sessions_send", { sessionId: child.childSessionId, text: "Check again" });
  assert.equal(down.isError, true);
  assert.match(JSON.stringify(down.content), /Subagent run already completed/);
  for (const text of ["Quiet", "Ping"]) {
    const sent = await f.call("sessions_send", { sessionKey: f.parent.sessionKey, text });
    assert.deepEqual(sent.details, { sessionId: f.parent.sessionId, status: "queued" });
  }
  while (!posted.length) await nextTick();
  assert.deepEqual(posted, [["slack", { channelId: "C1", threadId: "102.1", accountId: undefined }, "Re: Ping"]]);
  assert.ok(!f.requests.some(({ prompt }) => prompt === "Check again" || prompt === "Ghost"));
});

test("sessions_send rejects archived IDs and cannot retarget a queued prompt after archival", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const entered = gate();
  const finish = gate();
  f.setResponse(async (req) => {
    if (req.prompt === "Hold queue") { entered.release(); await finish.done; }
    return { text: "Done" };
  });
  const { sessionId, sessionKey } = f.parent;
  const active = f.engine.runTurn({ sessionKey, principal: f.ctx.principal, prompt: "Hold queue" });
  try {
    await entered.done;
    assert.equal((await f.call("sessions_send", { sessionId, text: "Never retarget" })).details?.status, "queued");
    const sql = new DatabaseSync(f.db.dbPath);
    try { sql.prepare("UPDATE sessions SET status = 'archived' WHERE session_id = ?").run(sessionId); }
    finally { sql.close(); }
    const replacement = f.db.ensureSession({ sessionKey, principal: f.ctx.principal });
    assert.notEqual(replacement.sessionId, sessionId);
    const rejected = await f.call("sessions_send", { sessionId, text: "Archived target" });
    assert.equal(rejected.isError, true);
    assert.match(JSON.stringify(rejected.content), /archived/i);
    finish.release();
    await active;
    await nextTick();
    assert.deepEqual(f.requests.map(({ prompt }) => prompt), ["Hold queue"]);
  } finally {
    finish.release();
    await active;
  }
});

/** Fires the builtin heartbeat job directly, bypassing the schedule. */
function heartbeatFire(f: Awaited<ReturnType<typeof fixture>>, announce = false) {
  const now = Date.now();
  const job = { id: HEARTBEAT_CRON_ID, instanceId: HEARTBEAT_CRON_ID, name: "Heartbeat", enabled: true, timezone: "UTC",
    scheduleKind: "every", scheduleExpr: "3600", payloadKind: "heartbeat", payloadText: "", sessionTarget: "main",
    deliveryMode: announce ? "announce" : "none", deliveryChannel: announce ? "C2" : null, deliveryThreadTs: null,
    deliveryMedium: announce ? "slack" : null, runner: null, model: null,
    thinking: null, createdBy: null, ownerPluginId: null, createdAt: now, updatedAt: now, lastRunAt: null, nextRunAt: null,
    lastStatus: null, lastError: null };
  return () => (f.scheduler as unknown as { execute(job: unknown): Promise<{ status: string; summary: string | null }> }).execute(job);
}

test("builtin heartbeat failures notify the target once while pending and respect mode off", async t => {
  const f = await fixture(t);
  const { conversationId } = f.db.ensureSession({ sessionKey: "slack:C2", principal: { ...f.ctx.principal, channelId: "C2", threadId: undefined } });
  await writeFile(join(f.cfg.agent.workspace, "HEARTBEAT.md"), "Check the queue");
  f.setResponse(async () => { throw new Error("queue offline"); });
  const fire = heartbeatFire(f, true);
  for (let i = 0; i < 2; i++) assert.equal((await fire()).status, "error");
  const items = f.db.listDueInboxItems(Date.now(), conversationId);
  assert.deepEqual(items.map(item => item.payload.jobId), [HEARTBEAT_CRON_ID]);
  f.db.markInboxDone([items[0].id]);
  f.cfg.objectives.cron.mode = "off";
  assert.equal((await fire()).status, "error");
  assert.deepEqual(f.db.listDueInboxItems(), []);
});

test("the builtin heartbeat skips its model turn while instructions, routing, and open work are unchanged", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.cron.heartbeat.skipUnchanged = true;
  const file = join(f.cfg.agent.workspace, "HEARTBEAT.md");
  await writeFile(file, "Check the queue");
  f.setResponse(async () => ({ text: "HEARTBEAT_OK" }));
  const fire = heartbeatFire(f);
  assert.equal((await fire()).status, "ok");
  const quiet = await fire();
  assert.equal(quiet.status, "skipped");
  assert.match(quiet.summary ?? "", /unchanged/);
  assert.equal(f.requests.length, 1, "zero model turns while nothing changed");
  await writeFile(file, "Check the queue and the inbox");
  assert.equal((await fire()).status, "ok");
  assert.equal(f.requests.length, 2, "edited instructions run again");
  // Observed state is part of "unchanged": a sensor's world-state change runs the heartbeat again.
  f.db.recordWorldState({ key: "inbox", value: { unread: 1 }, status: "ok", summary: null, audience: { scope: "owner" } }, null, 0);
  assert.equal((await fire()).status, "ok");
  assert.equal((await fire()).status, "skipped");
  // A recurring check of unobserved state never halts: past skipUnchangedMaxSec it runs anyway.
  f.cfg.cron.heartbeat.skipUnchangedMaxSec = 0.001;
  await new Promise((resolve) => setTimeout(resolve, 5));
  assert.equal((await fire()).status, "ok");
  assert.equal(f.requests.length, 4);
  f.cfg.cron.heartbeat.skipUnchanged = false;
  assert.equal((await fire()).status, "ok");
  assert.equal(f.requests.length, 5, "skipUnchanged: false always runs");
});

test("work that lands during a heartbeat turn is not skipped on the next tick", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.cfg.cron.heartbeat.skipUnchanged = true;
  await writeFile(join(f.cfg.agent.workspace, "HEARTBEAT.md"), "Check the inbox");
  const inbox = (unread: number) => f.db.recordWorldState({ key: "inbox", value: { unread }, status: "ok", summary: null,
    audience: { scope: "owner" } }, null, 0);
  f.setResponse(async () => { inbox(1); return { text: "HEARTBEAT_OK" }; });
  const fire = heartbeatFire(f);
  assert.equal((await fire()).status, "ok");
  f.setResponse(async () => ({ text: "HEARTBEAT_OK" }));
  assert.equal((await fire()).status, "ok", "the mid-turn inbox change was never seen by a heartbeat");
  assert.equal((await fire()).status, "skipped");
  assert.equal(f.requests.length, 2);
});

test("a pending cron notice spans a green run but never suppresses a replacement job", async t => {
  const { scheduler, db, parent } = await fixture(t);
  const spec = { id: "replace-me", name: "Check", scheduleKind: "every", scheduleExpr: "1h", payloadKind: "command",
    payloadText: "false", deliveryMode: "announce", deliveryMedium: "slack", deliveryChannel: "C1", deliveryThreadTs: "102.1" } as const;
  const run = async (payloadText: string) => {
    scheduler.upsertJob({ ...spec, payloadText });
    return scheduler.runNow(spec.id);
  };
  const first = await run("false");
  assert.equal(first.status, "error");
  assert.equal((await run("true")).status, "ok");
  assert.equal((await run("false")).status, "error");
  const pending = () => db.listDueInboxItems(Date.now(), parent.conversationId).map(item => item.payload.cronRunId);
  assert.deepEqual(pending(), [first.id]);
  assert.ok(scheduler.removeJob(spec.id));
  const replacement = await run("false");
  assert.deepEqual(pending(), [first.id, replacement.id]);
});

test("Pi model validation lists the configured IDs and permits providers without a catalog", () => {
  const cfg = defaultConfig();
  const provider = "custom-pi";
  const ref = { provider, model: "unpublished" };
  cfg.runtime.providers[provider] = { baseUrl: "https://example.invalid", api: "openai-responses", models: [{ id: "alpha" }, { id: "beta" }] };
  assert.throws(() => validatePiModel(cfg, ref), /unpublished.*custom-pi.*alpha.*beta.*omit model/i);
  cfg.runtime.providers[provider].models = [];
  assert.doesNotThrow(() => validatePiModel(cfg, ref));
});

test("invalid explicit Pi IDs fail before child or cron admission with provider choices", async (t) => {
  const f = await fixture(t);
  const model = "codex-lb/gpt-6.3-terra";
  const hint = /gpt-6.3-terra.*codex-lb.*gpt-6.2-sol.*gpt-6.1-terra.*omit.*model.*profile default/i;
  assert.throws(() => f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: f.ctx.principal,
    task: "Check", backend: "pi", model }), hint);
  assert.deepEqual(f.db.listChildRuns(), []);
  f.cfg.runtime.backend = "pi";
  const result = await f.call("cron", { action: "add", model, scheduleKind: "every", scheduleExpr: "1h",
    payloadKind: "agentTurn", payloadText: "Check" });
  assert.match(JSON.stringify(result.content), hint);
  assert.deepEqual(f.scheduler.listJobs(), []);
});

test("config load splits OpenClaw-style Pi model refs and keeps vendor IDs under an explicit provider intact", async (t) => {
  const f = await fixture(t);
  const configPath = join(f.cfg.agent.workspace, "ooda.json");
  const load = (runtime: Record<string, unknown>, profiles: Record<string, unknown> = {}) => loadConfig(configPath,
    { authored: JSON.stringify({ runtime: { backend: "pi", ...runtime }, subagents: { profiles } }) }).config;
  const router = { baseUrl: "http://127.0.0.1:1/v1", api: "openai-completions", models: [{ id: "anthropic/claude-x" }] };
  const loaded = load({ model: "codex-lb/gpt-6.2-sol", providers: { router },
    fallbacks: [
      { runner: "pi", provider: "codex-lb", model: "codex-lb/gpt-6.1-terra" },
      { runner: "pi", provider: "google-ai-ultra", model: "google-ai-ultra/gemini-helium" },
    ] }, {
    redundant: { provider: "codex-lb", model: "codex-lb/gpt-6.1-terra" },
    routed: { provider: "router", model: "anthropic/claude-x" },
    auto: { provider: "openrouter", model: "openrouter/auto" },
    ultra: { model: "google-ai-ultra/gemini-helium" },
    vendor: { model: "liquid/d1.2-ultra" },
    cli: { runner: "codex-cli", model: "codex-lb/gpt-6.2-sol" },
  });
  assert.deepEqual([loaded.runtime.provider, loaded.runtime.model], ["codex-lb", "gpt-6.2-sol"]);
  assert.deepEqual(loaded.runtime.fallbacks, [
    { runner: "pi", provider: "codex-lb", model: "gpt-6.1-terra" },
    { runner: "pi", provider: "google-ai-ultra", model: "gemini-helium" },
  ]);
  assert.deepEqual(loaded.subagents.profiles, {
    redundant: { provider: "codex-lb", model: "gpt-6.1-terra" },
    routed: { provider: "router", model: "anthropic/claude-x" },
    auto: { provider: "openrouter", model: "openrouter/auto" },
    ultra: { provider: "google-ai-ultra", model: "gemini-helium" },
    vendor: { model: "liquid/d1.2-ultra" },
    cli: { runner: "codex-cli", model: "codex-lb/gpt-6.2-sol" },
  });
  // An unset runtime.provider is the built-in default, not an authored conflict.
  const { runtime } = load({ model: "openrouter/openrouter/auto" });
  assert.deepEqual([runtime.provider, runtime.model], ["openrouter", "openrouter/auto"]);
  // An explicit provider strips only its own prefix: an uncatalogued OpenRouter vendor ID still loads as-is.
  const proxied = load({ provider: "openrouter", model: "anthropic/claude-opus-5-5" }, { routed: { provider: "router", model: "codex-lb/gpt-6.2-sol" } });
  assert.deepEqual([proxied.runtime.provider, proxied.runtime.model], ["openrouter", "anthropic/claude-opus-5-5"]);
  assert.deepEqual(proxied.subagents.profiles.routed, { provider: "router", model: "codex-lb/gpt-6.2-sol" });
});

test("cron upsert splits a Pi job's OpenClaw-style model ref, including when a route field is cleared", async (t) => {
  const f = await fixture(t);
  const agent = { scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn", payloadText: "Report" } as const;
  const job = f.scheduler.upsertJob({ ...agent, runner: "pi", model: "codex-lb/gpt-6.2-sol" });
  assert.deepEqual([job.provider, job.model], ["codex-lb", "gpt-6.2-sol"]);
  assert.deepEqual([f.scheduler.getJob(job.id)?.provider, f.scheduler.getJob(job.id)?.model], ["codex-lb", "gpt-6.2-sol"]);
  const redundant = f.scheduler.upsertJob({ ...agent, runner: "pi", provider: "codex-lb", model: "codex-lb/gpt-6.1-terra" });
  assert.deepEqual([redundant.provider, redundant.model], ["codex-lb", "gpt-6.1-terra"]);
  const auto = f.scheduler.upsertJob({ ...agent, runner: "pi", provider: "openrouter", model: "openrouter/auto" });
  assert.deepEqual([auto.provider, auto.model], ["openrouter", "openrouter/auto"]);
  const vendor = f.scheduler.upsertJob({ ...agent, runner: "pi", provider: "openrouter", model: "liquid/d1.2-ultra" });
  assert.deepEqual([vendor.provider, vendor.model], ["openrouter", "liquid/d1.2-ultra"]);
  // The fixture backend is not Pi: its model string is the runner's own.
  const cli = f.scheduler.upsertJob({ ...agent, model: "codex-lb/gpt-6.2-sol" });
  assert.deepEqual([cli.provider, cli.model], [undefined, "codex-lb/gpt-6.2-sol"]);
  const proxied = f.scheduler.upsertJob({ ...agent, runner: "pi", provider: "openrouter", model: "anthropic/claude-opus-5-5" });
  assert.deepEqual([proxied.provider, proxied.model], ["openrouter", "anthropic/claude-opus-5-5"]);
  // Clearing a CLI runner back to a Pi default backend is a route change too.
  const codex = f.scheduler.upsertJob({ ...agent, runner: "codex-cli", model: "codex-lb/gpt-6.2-sol" });
  assert.deepEqual([codex.provider, codex.model], [undefined, "codex-lb/gpt-6.2-sol"]);
  f.cfg.runtime.backend = "pi";
  const cleared = f.scheduler.upsertJob({ id: codex.id, runner: null });
  assert.deepEqual([cleared.runner, cleared.provider, cleared.model], [null, "codex-lb", "gpt-6.2-sol"]);
});

test("a Pi subagent spawn splits an OpenClaw-style model ref and keeps a vendor ID under an explicit provider", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  f.engine.registerRunner({
    id: "pi", capabilities: { supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: false, enforcesHarnessToolList: true,
      supportsImages: false },
    async runTurn(req) {
      f.requests.push(req);
      return { runId: req.runId, sessionId: req.sessionId, runner: "pi", model: req.model ?? "", durationMs: 0, text: "done" };
    },
    async steer() { return false; }, async abort() { return true; }, async dispose() {},
  });
  const spawn = (model: string, provider?: string) => f.subagents.spawn({ parentSessionId: f.parent.sessionId,
    principal: f.ctx.principal, task: "Check", backend: "pi", model, ...(provider && { provider }) });
  const child = spawn("codex-lb/gpt-6.2-sol");
  await waitForChild(f.subagents, child.runId);
  assert.deepEqual([f.requests[0].provider, f.requests[0].model], ["codex-lb", "gpt-6.2-sol"]);
  const continuation = f.subagents.parentTurnOptions(child.childSessionId);
  assert.deepEqual([continuation?.provider, continuation?.model], ["codex-lb", "gpt-6.2-sol"]);
  await waitForChild(f.subagents, spawn("liquid/d1.2-ultra", "openrouter").runId);
  assert.equal(f.requests[1].model, "liquid/d1.2-ultra");
  await waitForChild(f.subagents, spawn("anthropic/claude-opus-5-5", "openrouter").runId);
  assert.deepEqual([f.requests[2].provider, f.requests[2].model], ["openrouter", "anthropic/claude-opus-5-5"]);
});

test("report_progress steps reach the lifecycle bus and telemetry; planTitle is preserved unless cleared; invalid steps are rejected", async (t) => {
  const f = await fixture(t);
  const milestones: Array<Extract<ChildLifecycleEvent, { type: "progress" }>> = [];
  f.bus.on("child.lifecycle", (event) => { if (event.type === "progress" && event.activityKind === "milestone") milestones.push(event); });
  const steps = [{ id: "a", title: " Scout ", status: "complete" }, { title: "Build", status: "in_progress", details: "tsc" }];
  const rejected: string[] = [];
  f.setResponse(async (req) => {
    if (req.lane !== "subagent") return { text: "Acknowledged" };
    const report = (args: Record<string, unknown>) => f.engine.executeTool("report_progress", { phase: "act", summary: "Building", ...args }, req);
    assert.ok(!(await report({})).isError);
    assert.ok(!(await report({ planTitle: "Ship it", steps })).isError);
    assert.ok(!(await report({ steps: [{ title: "Verify", status: "in_progress" }] })).isError); // omitted planTitle preserves "Ship it"
    assert.ok(!(await report({ planTitle: "", steps: [{ title: "Verify", status: "complete" }] })).isError); // empty planTitle clears it
    assert.ok(!(await report({})).isError); // legacy call preserves latest saved plan
    for (const bad of [[{ title: "Build", status: "done" }], [{ title: "", status: "pending" }], [{ title: "   ", status: "pending" }], [{ status: "pending" }]]) {
      const result = await report({ steps: bad });
      assert.equal(result.isError, true, JSON.stringify(bad));
      rejected.push(JSON.stringify(result.content));
    }
    return { text: "Done" };
  });
  const runId = spawnedId(await f.call("sessions_spawn", { task: "plan", wakeOnComplete: false }));
  await waitForChild(f.subagents, runId);
  const expected = [{ id: "a", title: "Scout", status: "complete" }, { title: "Build", status: "in_progress", details: "tsc" }];
  const mid = [{ title: "Verify", status: "in_progress" }];
  const replaced = [{ title: "Verify", status: "complete" }];
  assert.deepEqual(milestones.map(({ statusText, steps, planTitle }) => ({ statusText, steps, planTitle })), [
    { statusText: "[act] Building", steps: undefined, planTitle: undefined },
    { statusText: "[act] Building", steps: expected, planTitle: "Ship it" },
    { statusText: "[act] Building", steps: mid, planTitle: "Ship it" },
    { statusText: "[act] Building", steps: replaced, planTitle: "" },
    { statusText: "[act] Building", steps: undefined, planTitle: undefined },
  ]);
  assert.ok(!("steps" in milestones[0]) && !("planTitle" in milestones[0]), "legacy progress carries no plan fields");
  assert.equal(rejected.length, 4);
  assert.match(rejected[2], /non-empty title/);
  const child = f.db.getChildRun(runId);
  assert.deepEqual([child?.telemetry?.steps, child?.telemetry?.planTitle], [replaced, undefined]);
  const fullSummary = f.subagents.statusSummary(child!);
  assert.deepEqual([fullSummary.steps, fullSummary.planTitle], [replaced, undefined]);
  const preview = f.subagents.listStatus(f.parent.sessionId).children.find((item) => item.runId === runId);
  assert.ok(preview && !("steps" in preview) && !("planTitle" in preview), "preview omits full plan steps");
});

test("a crash during a claimed one-shot notifies only an untouched enabled instance without an announcement", async (t) => {
  const f = await fixture(t);
  const hold = gate();
  f.setResponse(async () => { await hold.done; return { text: "done" }; });
  const scheduleExpr = new Date(Date.now() - 1000).toISOString();
  const ids = ["untouched", "edited", "disabled", "recreated", "announced"];
  for (const id of ids) f.scheduler.upsertJob({
    id, scheduleKind: "at", scheduleExpr, payloadKind: "agentTurn", payloadText: id,
    creatorPrincipal: { principal: f.ctx.principal, lane: "user" }, objectiveMode: "on_failure",
  });
  const raw = new DatabaseSync(f.db.dbPath);
  const copy = join(f.cfg.agent.workspace, "claimed.db");
  try {
    f.scheduler.start();
    const claims = raw.prepare("SELECT id, job_id, claim_context_json FROM cron_runs WHERE status = 'running'").all();
    assert.equal(claims.length, ids.length);
    for (const claim of claims) {
      const { v, slotAt, notice } = JSON.parse(String(claim.claim_context_json));
      assert.deepEqual([v, slotAt, notice.item.payload.jobId], [1, Date.parse(scheduleExpr), claim.job_id]);
    }
    raw.prepare("VACUUM INTO ?").run(copy);
  } finally {
    raw.close();
    hold.release();
  }
  const db = new StateDb(copy);
  t.after(() => db.close());
  const edited = db.getCronJob("edited")!;
  db.upsertCronJob({ ...edited, name: "changed", updatedAt: edited.updatedAt + 1 });
  db.upsertCronJob({ ...db.getCronJob("disabled")!, enabled: false });
  const old = db.getCronJob("recreated")!;
  db.deleteCronJob(old.id);
  assert.notEqual(db.upsertCronJob(old).instanceId, old.instanceId);
  const [run] = db.listCronRuns("announced");
  db.enqueuePendingDelivery({ operationId: `cron:${run.id}`, sessionId: f.parent.sessionId, medium: "slack",
    target: { channelId: "C1" }, payload: { text: "announced" }, now: Date.now() });
  db.sweepInterruptedOnBoot();
  db.sweepInterruptedOnBoot();
  assert.deepEqual(db.listDueInboxItems().map(item => [item.kind, item.payload.jobId]), [["cron_result", "untouched"]]);
  assert.equal(db.getCronJob("untouched")?.nextRunAt, null);
  assert.equal(db.listCronRuns("untouched")[0].status, "interrupted");
});

test("a session reset during an ordinary parent wake leaves no stale reply for the outbox", { timeout: 5000 }, async t => {
  const posts: string[] = [];
  const f = await fixture(t, async (_medium, _target, text) => { posts.push(text); return {}; });
  f.cfg.objectives.enabled = false;
  f.cfg.subagents.completionDebounceMs = 0;
  const started = gate(), release = gate();
  f.setResponse(async req => {
    if (req.lane === "user") {
      started.release();
      await release.done;
      return { text: "stale answer" };
    }
    return { text: "child done" };
  });
  const { runId } = f.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: f.ctx.principal,
    task: "work", isOrchestrator: true, wakeOnComplete: true });
  await started.done;
  try {
    assert.ok(f.db.archiveSession(f.parent.sessionId));
    const fresh = f.db.ensureSession({ sessionKey: f.parent.sessionKey, principal: f.ctx.principal });
    assert.notEqual(fresh.sessionId, f.parent.sessionId);
  } finally { release.release(); }
  await f.subagents.settleSession(f.parent.sessionId);
  assert.equal(f.db.getChildRun(runId)?.wakeDelivered, false);
  assert.deepEqual(posts, []);
  assert.deepEqual(f.db.listPendingDeliveries(), []);
});

test("a policy error while planning a one-shot failure notice still consumes the slot", async t => {
  const f = await fixture(t);
  const job = f.scheduler.upsertJob({ scheduleKind: "at", scheduleExpr: new Date(Date.now() - 1000).toISOString(),
    payloadKind: "agentTurn", payloadText: "run", creatorPrincipal: { principal: f.ctx.principal, lane: "user" } });
  f.cfg.cron.policyName = "missing";
  t.mock.method(f.engine, "resolveToolAuthority", () => { throw new Error("bad job policy"); });
  f.scheduler.start();
  await f.scheduler.drain();
  assert.equal(f.db.getCronJob(job.id)?.nextRunAt, null);
  assert.deepEqual(f.db.listCronRuns(job.id).map(r => [r.status, r.error]), [["error", "bad job policy"]]);
});
