import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setImmediate as nextTick } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { Check } from "typebox/value";
import type { OodaRunner, Principal, ToolCallContext, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { OodaEngine } from "../src/core/engine.ts";
import { HarnessEventBus } from "../src/core/events.ts";
import { PiRunner } from "../src/runners/pi-runner.ts";
import { StateDb } from "../src/store/db.ts";
import { OodaTranscriptReader } from "../src/store/transcript-reader.ts";
import { LedgerCoordinator } from "../src/subagents/ledger-coordinator.ts";
import { SubagentManager } from "../src/subagents/manager.ts";
import { createSubagentAndSessionTools } from "../src/subagents/tools.ts";
import { ToolRegistry } from "../src/tools/registry.ts";
import type { ChildRunRecord, OodaConfig, RunnerTurnRequest } from "../src/types.ts";
import { responsesServer } from "./helpers/responses-server.ts";
import { waitForChild } from "./helpers/subagents.ts";

const alice = { medium: "slack", workspaceId: "T1", accountId: "work", senderVerified: true,
  userId: "alice", channelId: "C1", threadId: "10.1", chatType: "channel" } as const satisfies Principal;
const bob = { ...alice, userId: "bob" };
const longResult = "Verified the result. ".repeat(35).trim();

function gate<T = void>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((ready) => { resolve = ready; });
  return { promise, resolve };
}

async function fixture(t: TestContext, configure?: (cfg: OodaConfig) => void,
  deliver?: ConstructorParameters<typeof SubagentManager>[4]) {
  const workspace = await mkdtemp(join(tmpdir(), "ooda-wave1-"));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace, stateDir: workspace, bootstrapFiles: [], skillsDirs: [] });
  cfg.runtime.backend = "fixture";
  cfg.subagents.statusPreviewChars = 18;
  configure?.(cfg);
  const db = new StateDb(join(workspace, "state.db"));
  const transcripts = new OodaTranscriptReader(db.dbPath, cfg.agent.id);
  const registry = new ToolRegistry(cfg);
  const bus = new HarnessEventBus();
  const engine = new OodaEngine(cfg, db, transcripts, registry);
  const manager = new SubagentManager(cfg, db, engine, bus, deliver);
  registry.registerMany(createSubagentAndSessionTools(manager, engine, transcripts, cfg));
  let respond = (_req: RunnerTurnRequest): string | Promise<string> => longResult;
  const runner: OodaRunner = {
    id: "fixture", capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: true,
      supportsImages: false, enforcesHarnessToolList: true },
    async runTurn(req) {
      const text = await respond(req);
      return { runId: req.runId, sessionId: req.sessionId, runner: "fixture", model: "fixture", durationMs: 0, text };
    },
    async steer() { return false; }, async abort() { return true; }, async dispose() {},
  };
  engine.registerRunner(runner);
  const parent = db.ensureSession({ sessionKey: "parent", lane: "user", principal: alice });
  const ctx: ToolCallContext = { agentId: cfg.agent.id, workspace, lane: "user", principal: alice,
    sessionId: parent.sessionId, sessionKey: parent.sessionKey, conversationId: parent.conversationId, runId: "fixture-parent" };
  const call = (name: string, params: Record<string, unknown>, overrides: Partial<ToolCallContext> = {}) =>
    registry.execute(name, params, { ...ctx, ...overrides });
  t.after(async () => {
    await Promise.all([manager.dispose(), engine.dispose()]);
    transcripts.close();
    db.close();
    await rm(workspace, { recursive: true, force: true });
  });
  return { cfg, db, registry, engine, bus, manager, parent, transcripts, call, setResponse: (next: typeof respond) => { respond = next; } };
}

function payload(result: ToolExecutionResult) {
  assert.equal(result.isError, undefined, JSON.stringify(result.content));
  assert.ok(result.structuredContent);
  return result.structuredContent;
}

async function spawn(f: Awaited<ReturnType<typeof fixture>>, task: string, params: Record<string, unknown> = {}) {
  const { runId } = payload(await f.call("sessions_spawn", { task, ...params }));
  assert.equal(typeof runId, "string");
  return runId as string;
}

test("only interactive top-level orchestrators surface a card throughout the lifecycle and after reload", async (t) => {
  const f = await fixture(t);
  const events = new Map<string, Map<string, string | undefined>>();
  f.bus.on("child.lifecycle", (event) => {
    const { runId, surface } = event.type === "progress" ? event : event.child;
    const seen = events.get(runId) ?? new Map<string, string | undefined>();
    seen.set(event.type, surface);
    events.set(runId, seen);
  });
  f.setResponse((req) => {
    req.onEvent?.({ type: "status", text: "working" });
    return "done";
  });
  const root = (lane: "cli" | "cron" | "heartbeat") => f.db.ensureSession({ sessionKey: lane, lane, principal: alice });
  const spawnFrom = (parentSessionId: string, isOrchestrator: boolean) =>
    f.manager.spawn({ parentSessionId, principal: alice, task: "Review", isOrchestrator });
  const cron = root("cron");
  const background = spawnFrom(cron.sessionId, true);
  const cases = [
    [spawnFrom(f.parent.sessionId, true), "card"], [spawnFrom(root("cli").sessionId, true), "card"],
    [spawnFrom(f.parent.sessionId, false), "none"], [background, "none"], [spawnFrom(cron.sessionId, false), "none"],
    [spawnFrom(background.childSessionId, true), "none"], [spawnFrom(root("heartbeat").sessionId, true), "none"],
  ] as const;
  await Promise.all(cases.map(([child]) => waitForChild(f.manager, child.runId)));
  const reopened = new StateDb(f.db.dbPath);
  t.after(() => reopened.close());
  for (const [{ runId }, expected] of cases) {
    const stored = reopened.getChildRun(runId);
    assert.deepEqual(["spawned", "progress", "ended"].map((type) => events.get(runId)?.get(type)), [expected, expected, expected]);
    assert.equal(stored?.surface, expected);
    assert.equal(stored?.telemetry?.surface, expected);
  }
});

test("implicit wait returns full gap and parked completions once, with a terse empty check-in", { timeout: 5000 }, async (t) => {
  const f = await fixture(t, (cfg) => {
    Object.assign(cfg.subagents, { maxStatusHistory: 1, labelMaxWords: 3, labelMaxChars: 0 });
  });
  const active = gate();
  f.setResponse(async ({ prompt, signal }) => {
    if (prompt === "unfinished") {
      await Promise.race([active.promise, new Promise<void>((resolve) => signal?.addEventListener("abort", () => resolve(), { once: true }))]);
    }
    return longResult;
  });
  const wait = async (params: Record<string, unknown> = {}) => payload(await f.call("subagents", { action: "wait", ...params }));
  const past = await spawn(f, "previous work");
  const previous = (await wait({ runIds: [past] })).completed;
  assert.ok(Array.isArray(previous));
  assert.equal(previous[0]?.resultText, longResult);
  const gap = await Promise.all([spawn(f, "  Review the pending\n design now"), spawn(f, "second gap child")]);
  await Promise.all(gap.map((id) => waitForChild(f.manager, id))); // Polling must not consume these receipts.
  const live = await spawn(f, "unfinished");
  try {
    const parked = wait({ checkInSec: 0 });
    const overlapping = wait({ checkInSec: 0 });
    await nextTick();
    active.resolve();
    const observed = await parked;
    assert.equal(observed.wakeReason, "completed");
    assert.ok(Array.isArray(observed.completed));
    assert.deepEqual(new Map(observed.completed.map(({ runId, resultText }) => [runId, resultText])),
      new Map([...gap, live].map((id) => [id, longResult])));
    assert.deepEqual(observed.stillRunning, []);
    assert.deepEqual((await overlapping).completed, [], "only one parked wait can claim the receipts");
    assert.equal(observed.children, undefined);
    assert.equal(f.db.getChildRun(gap[0])?.label, "Review the pending");
    assert.deepEqual((await wait()).completed, []);
  } finally { active.resolve(); }

  const hold = gate();
  f.setResponse(async () => { await hold.promise; return longResult; });
  const pending = await spawn(f, "check in before finish");
  try {
    const checkIn = await wait({ timeoutMs: 0 });
    assert.deepEqual(Object.keys(checkIn).sort(), ["completed", "stillRunning", "wakeReason"]);
    assert.equal(checkIn.wakeReason, "check_in");
    assert.ok(Array.isArray(checkIn.stillRunning));
    assert.deepEqual(checkIn.stillRunning.map(({ runId, status }) => [runId, status]), [[pending, "running"]]);
  } finally { hold.resolve(); }
});

test("list always shows running children and caps only terminal previews", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const hold = gate();
  f.setResponse(async ({ prompt }) => {
    if (prompt === "Older running child") await hold.promise;
    return longResult;
  });
  const running = await spawn(f, "Older running child");
  try {
    const ids = [];
    for (let i = 0; i < 21; i++) {
      const id = await spawn(f, `Work item ${i}`);
      await waitForChild(f.manager, id);
      ids.push(id);
    }
    const list = async (limit?: number) => payload(await f.call("subagents", { action: "list", ...(limit !== undefined && { limit }) }));
    const defaults = (await list()).children;
    assert.ok(Array.isArray(defaults));
    assert.equal(defaults.length, 21);
    f.cfg.subagents.listLimit = 3;
    for (const [limit, expected] of [[undefined, 3], [0, 21], [2, 2]] as const) {
      const { children, totalCount } = await list(limit);
      assert.equal(totalCount, 22);
      assert.ok(Array.isArray(children));
      assert.deepEqual(children.filter(({ status }) => status === "running").map(({ runId }) => runId), [running]);
      const history = children.filter(({ status }) => status === "completed");
      assert.deepEqual(history.map(({ runId }) => runId), ids.slice(-expected).reverse());
      assert.ok(history.every(({ resultText }) => resultText === `${longResult.slice(0, 17)}…`));
    // A clipped preview says so; status has the full text.
    assert.ok(history.every(({ truncated }) => truncated === true));
    }
    f.cfg.subagents.listLimit = 0;
    const unlimited = (await list()).children;
    assert.ok(Array.isArray(unlimited));
    assert.equal(unlimited.length, 22);
    const status = payload(await f.call("subagents", { action: "status", runId: ids[0] }));
    assert.equal((status.child as { resultText: string }).resultText, longResult);
    // status is the concise full-text summary, not the raw DB row.
    const summary = status.child as Record<string, unknown>;
    assert.equal(summary.runId, ids[0]);
    assert.equal(summary.status, "completed");
    assert.equal(typeof summary.elapsedSec, "number");
    for (const raw of ["task", "telemetry", "parentSessionId", "truncated"]) assert.equal(raw in summary, false, raw);
    f.cfg.subagents.statusPreviewChars = 0;
    const { children } = await list(1);
    assert.ok(Array.isArray(children));
    assert.equal(children.find(({ status }) => status === "completed")?.resultText, longResult);
  } finally {
    hold.resolve();
  }
});

test("wait filters children by caller authority and preserves unread results after revocation", { timeout: 5000 }, async (t) => {
  const f = await fixture(t, (cfg) => {
    cfg.permissions.admin = ["slack:T1:alice"];
    cfg.toolPolicies = { limited: { allow: ["subagents"] } };
    cfg.toolAccess = [{ who: ["slack:T1:alice"], policy: "full" }, { who: ["*"], policy: "limited" }];
  });
  const hold = gate();
  f.setResponse(async ({ prompt }) => {
    if (prompt === "Pending work") await hold.promise;
    return longResult;
  });
  const unread = await spawn(f, "Unread work");
  await waitForChild(f.manager, unread);
  const running = await spawn(f, "Pending work");
  const wait = (params: Record<string, unknown> = {}, principal: Principal = alice) =>
    f.call("subagents", { action: "wait", ...params }, { principal }).then(payload);
  try {
    for (const params of [{}, { runIds: [unread, running] }, { runId: running }, { runId: unread }]) {
      const denied = await wait({ ...params, timeoutMs: 0 }, bob);
      assert.deepEqual(denied.completed, []);
      assert.deepEqual(denied.stillRunning, []);
      assert.equal(denied.child, undefined);
    }
    const parked = wait({ checkInSec: 0 });
    await nextTick();
    const original = f.cfg.toolAccess;
    const unsubscribe = f.bus.on("child.lifecycle", (event) => {
      if (event.type === "ended" && event.child.runId === running) {
        // Terminal notification snapshots the result in this tick; revoke before wait resumes.
        queueMicrotask(() => { f.cfg.toolAccess = [{ who: ["*"], policy: "limited" }]; });
      }
    });
    hold.resolve();
    assert.deepEqual((await parked).completed, []);
    unsubscribe();
    f.cfg.toolAccess = original;
    const owner = await wait();
    assert.ok(Array.isArray(owner.completed));
    assert.deepEqual(new Set(owner.completed.map(({ runId }) => runId)), new Set([unread, running]));
  } finally {
    hold.resolve();
  }
});

test("terminal message and steer receipts disclose outcomes only to an authorized caller", { timeout: 5000 }, async (t) => {
  const f = await fixture(t, (cfg) => {
    cfg.permissions.admin = ["slack:T1:alice"];
    cfg.toolPolicies = { limited: { allow: ["subagents", "message_orchestrator"] } };
    cfg.toolAccess = [{ who: ["slack:T1:alice"], policy: "full" }, { who: ["*"], policy: "limited" }];
  });
  f.setResponse(({ prompt }) => {
    if (prompt === "Fail verification") throw new Error("Verification unavailable");
    return longResult;
  });
  const worker = await spawn(f, "Fail verification");
  const orchestrator = f.manager.spawn({ parentSessionId: f.parent.sessionId, principal: alice, isOrchestrator: true,
    task: "Report findings" }).runId;
  await f.manager.settleSession(f.parent.sessionId);
  for (const [name, params, receipt] of [
    ["message_orchestrator", { runId: orchestrator, message: "Correction" }, {
      runId: orchestrator, status: "completed", label: "Report findings", resultText: longResult, error: null,
    }],
    ["subagents", { action: "steer", runId: worker, text: "Correction" }, {
      runId: worker, status: "failed", label: "Fail verification", resultText: null, error: "Verification unavailable",
    }],
  ] as const) {
    const returned = payload(await f.call(name, params));
    assert.deepEqual(returned, { ok: true, alreadyTerminal: true, delivered: false, ...receipt });
    assert.ok(Check(f.registry.list([name])[0].outputSchema!, returned));
    const denied = await f.call(name, params, { principal: bob });
    assert.equal(denied.isError, true);
    assert.match(JSON.stringify(denied.content), /Insufficient tool authority/);
    assert.doesNotMatch(JSON.stringify(denied.content), /Report findings|Fail verification|Verified the result|Verification unavailable/);
  }
  assert.equal((await f.call("message_orchestrator", { runId: worker, message: "Correction" })).isError, true);
  assert.equal(f.db.listChildRuns(f.parent.sessionId, 0).length, 2, "terminal receipts never spawn replacements");
});

test("codemode-only Pi presents direct wait for an authorized profile, never for a denied one", { timeout: 8000 }, async (t) => {
  const observations = new Map<string, string[]>();
  const output = gate<string>();
  type WireRequest = { tools: { name: string }[]; input: { role?: string; content?: unknown; type?: string; output?: string }[] };
  const { baseUrl } = await responsesServer<WireRequest>(t, ({ tools, input }) => {
    const label = JSON.stringify(input.findLast(({ role }) => role === "user")?.content).includes("authorized")
      ? "authorized" : "denied";
    observations.set(label, tools.map(({ name }) => name));
    const last = input.at(-1);
    const followUp = last?.type === "function_call_output";
    if (followUp) output.resolve(last.output ?? "");
    return label === "authorized" && !followUp ? { call: { name: "subagents", args: { action: "wait", checkInSec: 0 } } } : "Finished";
  });
  const f = await fixture(t, (cfg) => {
    cfg.toolPolicies = { lifecycle: { allow: ["sessions_spawn", "subagents", "report_progress", "spawn_orchestrator", "message_orchestrator"] } };
    cfg.toolAccess = [{ who: ["*"], policy: "lifecycle" }];
    const profile = { runner: "pi", codemode: { mode: "only" as const }, directTools: ["sessions_spawn"] };
    cfg.subagents.profiles = { allowed: profile, denied: { ...profile, toolsDeny: ["subagents", "report_progress"] } };
    cfg.subagents.allowWorkerSpawns = true; // These workers wait on their own children.
    Object.assign(cfg.runtime, { provider: "wave1-pi", model: "test-model", thinkingLevel: "off" });
    cfg.runtime.providers["wave1-pi"] = { baseUrl, api: "openai-responses", models: [{ id: "test-model" }] };
  });
  f.engine.registerRunner(new PiRunner(f.cfg, f.db, f.registry));
  for (const [profile, task] of [["allowed", "authorized"], ["denied", "denied"]]) {
    const id = await spawn(f, task, { profile });
    const terminal = await waitForChild(f.manager, id);
    const tools = observations.get(task);
    assert.ok(tools, terminal?.error ?? terminal?.resultText ?? "Pi did not dispatch");
    assert.equal(tools.includes("subagents"), profile === "allowed");
    assert.equal(tools.includes("report_progress"), profile === "allowed");
    assert.ok(!tools.includes("spawn_orchestrator") && !tools.includes("message_orchestrator"));
    assert.equal(terminal?.status, "completed", terminal?.error ?? undefined);
  }
  assert.match(await output.promise, /"wakeReason":"completed"/);
});

test("tools --profile reports direct lifecycle tools without overriding profile denials", async (t) => {
  const f = await fixture(t);
  const configPath = join(f.cfg.agent.workspace, "ooda.json");
  const cli = fileURLToPath(new URL("../src/cli.ts", import.meta.url));
  const report = async (allowWorkerSpawns: boolean) => {
    await writeFile(configPath, JSON.stringify({ api: { enabled: false }, runtime: { backend: "pi", codemode: { mode: "only" } },
      subagents: { allowWorkerSpawns, profiles: { review: { directTools: [], toolsDeny: ["sessions_spawn"] } } } }));
    const { tools } = JSON.parse(execFileSync(process.execPath, [cli, "--config", configPath, "--json", "tools", "--profile", "review"],
      { encoding: "utf8" })) as { tools: { tool: string; access: string; reason: string }[] };
    return new Map(tools.map(({ tool, access, reason }) => [tool, { access, reason }]));
  };
  const access = await report(true);
  assert.equal(access.get("subagents")?.access, "direct");
  assert.equal(access.get("report_progress")?.access, "direct");
  assert.equal(access.get("sessions_spawn")?.access, "denied");
  assert.equal(access.get("read_file")?.access, "codemode");
  // By default a worker profile is a leaf: it never gets the child-control tool either.
  assert.deepEqual((await report(false)).get("subagents"), { access: "denied", reason: "leaf worker (subagents.allowWorkerSpawns)" });
});

function completionIds(prompt: string): string[] {
  return prompt.split("Internal child completion:\n").slice(1).map((part) => (JSON.parse(part.trim()) as { runId: string }).runId);
}

test("queued completion wakes coalesce per audience and authority, keep per-child receipts, and remain retryable", { timeout: 8000 }, async (t) => {
  const deliveries: string[] = [];
  const f = await fixture(t, (cfg) => { cfg.permissions.admin = ["slack:T1:alice"]; cfg.identities = { files: [] }; },
    async (_medium, _target, text) => {
      deliveries.push(text);
      return text === "failed batch delivery" ? undefined : { messageId: String(deliveries.length) };
    });
  const busy = gate<RunnerTurnRequest>();
  const unblock = gate();
  const completions: { req: RunnerTurnRequest; ids: string[] }[] = [];
  const reminders: string[][] = [];
  let failed: string[] = [];
  f.setResponse(async (req) => {
    if (req.prompt === "parent busy") { busy.resolve(req); await unblock.promise; return "Parent done"; }
    if ("internalWake" in req && req.internalWake === "child_completion") {
      const ids = completionIds(req.prompt);
      completions.push({ req, ids });
      return ids.some((id) => failed.includes(id)) ? "failed batch delivery" : "delivered completion";
    }
    if ("internalWake" in req && req.internalWake === "orchestrator_reminder") {
      reminders.push((JSON.parse(req.prompt.split("\n")[1]) as { runId: string }[]).map(({ runId }) => runId));
      return "retry delivered";
    }
    return longResult;
  });
  const parentTurn = f.engine.runTurn({ sessionKey: f.parent.sessionKey, lane: "user", principal: alice,
    capToolNames: ["sessions_spawn", "subagents"], prompt: "parent busy" });
  try {
    const parentReq = await busy.promise;
    const finish = async (task: string, overrides: Partial<Parameters<SubagentManager["spawn"]>[0]> = {}) => {
      const { runId } = f.manager.spawn({ parentSessionId: f.parent.sessionId, principal: alice, task,
        isOrchestrator: true, wakeOnComplete: true, ...overrides });
      assert.equal((await waitForChild(f.manager, runId))?.status, "completed");
      await nextTick(); // The first wake is already queued behind the busy parent when the next child finishes.
      return runId;
    };
    const pair = [await finish("first"), await finish("second", { principal: { ...alice, messageId: "other-ingress" } })];
    const consumed = await finish("returned inline");
    const consumedOnly = await finish("only queued receipt", { principal: { ...alice, threadId: "10.3" } });
    const origin = await finish("different origin", { originPrincipal: bob });
    const audience = await finish("different audience", { principal: { ...alice, threadId: "10.2" }, originPrincipal: alice });
    const ceiling = await finish("narrower parent cap", { parentRunId: parentReq.runId });
    failed = [await finish("third", { principal: bob }), await finish("fourth", { principal: bob })];
    assert.deepEqual(await f.manager.sweepLedger(), { notifiedRuns: 0, entries: [] }, "scheduled receipts cannot also be swept");
    const inline = payload(await f.call("subagents", { action: "wait", runIds: [consumed, consumedOnly] }));
    assert.ok(Array.isArray(inline.completed));
    assert.deepEqual(inline.completed.map(({ resultText }) => resultText), [longResult, longResult]);
    unblock.resolve();
    await parentTurn;
    await f.manager.settleSession(f.parent.sessionId);

    assert.deepEqual(new Set(completions.map(({ ids }) => ids.join(","))),
      new Set([pair.join(","), failed.join(","), origin, audience, ceiling]));
    assert.equal(completions.length, 5);
    assert.equal(completions.find(({ ids }) => ids.includes(origin))?.req.originPrincipal?.userId, bob.userId);
    assert.equal(completions.find(({ ids }) => ids.includes(audience))?.req.principal.threadId, "10.2");
    assert.deepEqual(new Set(completions.find(({ ids }) => ids.includes(ceiling))?.req.allowedToolNames), new Set(["sessions_spawn", "subagents"]));
    for (const id of [...pair, origin, audience, ceiling]) {
      assert.equal(f.db.getChildRun(id)?.wakeDelivered, true);
      assert.equal(f.db.getChildRun(id)?.resolution, "resolved");
    }
    for (const id of [consumed, consumedOnly]) {
      assert.equal(f.db.getChildRun(id)?.wakeDelivered, false);
      assert.equal(f.db.getChildRun(id)?.resolution, "resolved");
    }
    for (const id of failed) {
      assert.equal(f.db.getChildRun(id)?.wakeDelivered, false);
      assert.equal(f.db.getChildRun(id)?.resolution, null);
    }
    assert.deepEqual(payload(await f.call("subagents", { action: "wait" })).completed, [], "failed delivery does not make the wake prompt unread");
    assert.equal((await f.manager.sweepLedger()).notifiedRuns, 2);
    assert.equal(reminders.length, 1);
    assert.deepEqual(new Set(reminders[0]), new Set(failed));
    assert.equal(deliveries.at(-1), "retry delivered");
  } finally {
    unblock.resolve();
    await parentTurn.catch(() => {});
  }
});

test("silent batch resolves only attributable deliveries, while a single silent wake can use its own receipt", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const hold = gate();
  const running = gate();
  const batches: string[][] = [];
  const post = ({ sessionId, runId }: RunnerTurnRequest) => f.db.recordOutboundIntent({ sessionId, runId,
    operationId: `post:${runId}`, status: "committed", medium: alice.medium,
    target: { channelId: alice.channelId, threadId: alice.threadId, accountId: alice.accountId },
    platformReceipt: { action: "post", messageId: `message:${runId}` } });
  f.setResponse(async (req) => {
    if (req.prompt === "Hold parent") { running.resolve(); await hold.promise; }
    if (req.prompt === "Child posts directly") post(req);
    if (req.prompt.includes("Internal child completion:")) {
      batches.push(completionIds(req.prompt));
      post(req); // A wake-level receipt does not identify which sibling it covered.
      return "NO_REPLY";
    }
    return longResult;
  });
  const busy = f.engine.runTurn({ sessionKey: f.parent.sessionKey, lane: "user", principal: alice, prompt: "Hold parent" });
  try {
    await running.promise;
    const finish = async (task: string) => {
      const { runId } = f.manager.spawn({ parentSessionId: f.parent.sessionId, principal: alice, task, isOrchestrator: true, wakeOnComplete: true });
      await waitForChild(f.manager, runId);
      return runId;
    };
    const posted = await finish("Child posts directly");
    const unposted = await finish("Child does not post");
    hold.resolve();
    await busy;
    await f.manager.settleSession(f.parent.sessionId);
    assert.deepEqual(batches, [[posted, unposted]]);
    assert.equal(f.db.getChildRun(posted)?.wakeDelivered, true);
    assert.equal(f.db.getChildRun(posted)?.resolution, "resolved");
    assert.equal(f.db.getChildRun(unposted)?.wakeDelivered, false);
    assert.equal(f.db.getChildRun(unposted)?.resolution, null);
    assert.deepEqual(payload(await f.call("subagents", { action: "wait" })).completed, []);
    const single = await finish("One child in the wake");
    await f.manager.settleSession(f.parent.sessionId);
    assert.deepEqual(batches.at(-1), [single]);
    assert.equal(f.db.getChildRun(single)?.wakeDelivered, true);
    assert.equal(f.db.getChildRun(single)?.resolution, "resolved");
  } finally {
    hold.resolve();
    await busy.catch(() => {});
  }
});

test("wakes offer NO_REPLY only when the child's own post survives, never for a progress card alone", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const prompts: string[] = [];
  const post = (sessionId: string, runId: string) => f.db.recordOutboundIntent({ sessionId, runId, operationId: `post:${runId}`,
    status: "committed", medium: alice.medium, target: { channelId: alice.channelId, threadId: alice.threadId, accountId: alice.accountId },
    platformReceipt: { action: "post", messageId: `message:${runId}` } });
  f.setResponse(async (req) => {
    if (req.prompt === "Child posts directly") post(req.sessionId, req.runId);
    if (req.lane !== "user") return longResult;
    prompts.push(req.prompt);
    return "NO_REPLY";
  });
  const finish = async (task: string) => {
    const { runId } = f.manager.spawn({ parentSessionId: f.parent.sessionId, principal: alice, task, isOrchestrator: true, wakeOnComplete: true });
    post(f.parent.sessionId, runId); // The Slack progress card: parent session, child run ID.
    await waitForChild(f.manager, runId);
    await f.manager.settleSession(f.parent.sessionId);
    return runId;
  };
  const carded = await finish("Child only has a progress card");
  const [cardOnly] = prompts;
  assert.match(cardOnly, /No final answer has been posted to this thread yet .* do NOT reply NO_REPLY\./);
  assert.doesNotMatch(cardOnly, /already been posted directly to the originating thread, reply NO_REPLY/);
  assert.equal(f.db.getChildRun(carded)?.wakeDelivered, false);
  await finish("Child posts directly");
  assert.match(prompts[1], /already been posted directly to the originating thread, reply NO_REPLY/);
  assert.doesNotMatch(prompts[1], /No final answer has been posted/);
  assert.equal((await f.manager.sweepLedger()).notifiedRuns, 1);
  const reminder = prompts[2];
  assert.match(reminder, new RegExp(`"runId":"${carded}".*"deliveredToUser":false`));
  assert.match(reminder, /no final answer posted to this thread yet .* do NOT reply NO_REPLY/);
  assert.doesNotMatch(reminder, /do not repeat it/);
});

test("completion prompt freezes batch membership on first read, not at enqueue", { timeout: 5000 }, async (t) => {
  const f = await fixture(t);
  const [first, second, late] = await Promise.all(["First", "Second", "Late"].map(async (task) => {
    const child = await waitForChild(f.manager, await spawn(f, task));
    assert.ok(child);
    return child;
  }));
  const coordinator = new LedgerCoordinator({ cfg: f.cfg, db: f.db, engine: f.engine, liveRuns: () => [],
    heldReceiptIds: () => [], parentTurnOptions: () => undefined, preview: (text) => text });
  const queued = gate();
  const read = gate();
  const prompts: string[] = [];
  const schedule = (child: ChildRunRecord) => coordinator.scheduleCompletion(child, alice);
  t.mock.method(f.engine, "runTurn", async (input: Parameters<typeof f.engine.runTurn>[0]) => {
    if (!prompts.length) {
      queued.resolve();
      await read.promise;
      prompts.push(input.prompt);
      coordinator.suppressCompletions([second.runId]);
      schedule(late);
    }
    prompts.push(input.prompt);
    return { sessionId: f.parent.sessionId, runId: "wake", runner: "fixture", model: "fixture", durationMs: 0, text: "NO_REPLY", noReply: true };
  });
  schedule(first);
  await queued.promise;
  schedule(second);
  read.resolve();
  while (coordinator.pendingWakeCount) await Promise.all(coordinator.pendingWakes());
  assert.deepEqual(prompts.map(completionIds), [[first.runId, second.runId], [first.runId, second.runId], [late.runId]]);
  assert.equal(prompts[0], prompts[1]);
});

test("only a plain worker posting text can skip a parent turn when no objective is live", { timeout: 5000 }, async (t) => {
  const f = await fixture(t, (cfg) => { cfg.objectives.enabled = false; });
  const parentTurns: string[] = [];
  f.setResponse(async (req) => {
    if (req.lane === "user") {
      parentTurns.push(req.prompt);
      return "NO_REPLY";
    }
    f.db.recordOutboundIntent({ sessionId: req.sessionId, runId: req.runId, operationId: `post:${req.runId}`,
      status: "committed", medium: alice.medium, target: { channelId: alice.channelId, threadId: alice.threadId, accountId: alice.accountId },
      platformReceipt: req.prompt === "Upload artifact"
        ? { action: "upload", fileName: "study.zip", fileIds: ["F1"] }
        : { action: "post", messageId: `message:${req.runId}` } });
    return longResult;
  });
  const finish = async (task: string, isOrchestrator: boolean) => {
    const { runId } = f.manager.spawn({ parentSessionId: f.parent.sessionId, principal: alice, task, label: "poster",
      isOrchestrator, wakeOnComplete: true });
    await waitForChild(f.manager, runId);
    await f.manager.settleSession(f.parent.sessionId);
    return runId;
  };
  const uploaded = await finish("Upload artifact", true);
  assert.equal(parentTurns.length, 1, "a bare upload still requires Mouth review");
  assert.doesNotMatch(parentTurns[0], /NO_REPLY/);
  const completion = JSON.parse(parentTurns[0].split("Internal child completion:\n")[1]);
  assert.equal(completion.resultText, longResult);
  assert.deepEqual(completion.threadWrites, [{ action: "upload", fileName: "study.zip", fileIds: ["F1"], hasText: false }]);
  assert.equal(f.db.getChildRun(uploaded)?.resolution, null, "silence cannot resolve a bare upload");

  const posted = await finish("Post progress", true);
  assert.deepEqual(completionIds(parentTurns[1]), [posted], "even a text post must reach Mouth for review");
  assert.equal(f.db.getChildRun(posted)?.wakeDelivered, true);
  const workerUpload = await finish("Upload artifact", false);
  assert.deepEqual(completionIds(parentTurns[2]), [workerUpload], "a worker upload also needs a final answer");
  const runId = await finish("Post directly", false);
  assert.equal(parentTurns.length, 3, "the worker's direct answer needs no parent turn");
  const recorded = f.transcripts.readActiveBranch(f.parent.sessionId, { forContext: true })!.events
    .map(({ payload }) => payload).filter(({ source }) => source === "child_completion_direct");
  assert.equal(recorded.length, 1);
  assert.deepEqual(recorded[0].runIds, [runId]);
  assert.match(String(recorded[0].text), /poster \([^)]+\) finished and posted the answer directly/);
});

test("sibling completions inside completionDebounceMs batch into one parent wake; flush releases it early", { timeout: 5000 }, async (t) => {
  const f = await fixture(t, (cfg) => { cfg.subagents.completionDebounceMs = 60_000; });
  const [first, second] = await Promise.all(["First", "Second"].map(async (task) => {
    const child = await waitForChild(f.manager, await spawn(f, task));
    assert.ok(child);
    return child;
  }));
  const coordinator = new LedgerCoordinator({ cfg: f.cfg, db: f.db, engine: f.engine, liveRuns: () => [],
    heldReceiptIds: () => [], parentTurnOptions: () => undefined, preview: (text) => text });
  const prompts: string[] = [];
  t.mock.method(f.engine, "runTurn", async (input: Parameters<typeof f.engine.runTurn>[0]) => {
    prompts.push(input.prompt);
    return { sessionId: f.parent.sessionId, runId: "wake", runner: "fixture", model: "fixture", durationMs: 0, text: "NO_REPLY", noReply: true };
  });
  coordinator.scheduleCompletion(first, alice);
  await new Promise((resolve) => setTimeout(resolve, 20)); // Well past one event-loop burst.
  coordinator.scheduleCompletion(second, alice);
  assert.deepEqual(prompts, [], "still inside the debounce window");
  coordinator.flushCompletions(new Set([f.parent.sessionId]));
  while (coordinator.pendingWakeCount) await Promise.all(coordinator.pendingWakes());
  assert.deepEqual(prompts.map(completionIds), [[first.runId, second.runId]]);
  coordinator.stop();
});
