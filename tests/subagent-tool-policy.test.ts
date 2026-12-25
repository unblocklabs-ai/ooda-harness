import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { OodaRunner, Principal, RunnerTurnRequest, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { waitForChild } from "./helpers/subagents.ts";

const owner = { medium: "slack", workspaceId: "TTEST", accountId: "work", userId: "UOWNER", senderVerified: true,
  channelId: "C1", threadId: "1.0", chatType: "channel", isBot: false, isGuest: false } as const satisfies Principal;
const guest = { ...owner, userId: "UGUEST", workspaceId: "TOTHER", isGuest: true };

function signal<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}

async function fixture(t: TestContext) {
  const workspace = await mkdtemp(join(tmpdir(), "ooda-child-authority-"));
  const daemons: OodaDaemon[] = [];
  t.after(async () => {
    await Promise.all(daemons.map((daemon) => daemon.stop()));
    await rm(workspace, { recursive: true, force: true });
  });
  const cfg = defaultConfig();
  cfg.agent.workspace = cfg.agent.stateDir = workspace;
  cfg.agent.skillsDirs = [];
  cfg.agent.bootstrapFiles = [];
  cfg.api.enabled = cfg.cron.enabled = false;
  cfg.runtime.backend = "fixture";
  cfg.subagents.maxDepth = 0;
  cfg.permissions.admin = ["slack:TTEST:UOWNER"];
  cfg.identities = { files: [] };
  return { cfg, startable(config = cfg) {
    const daemon = new OodaDaemon(config);
    daemons.push(daemon);
    return daemon;
  } };
}

function runner(id: string, respond: (req: RunnerTurnRequest) => string | Promise<string>, enforcesHarnessToolList = true,
  onSteer?: (text: string) => void): OodaRunner {
  return {
    id, capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: true,
      supportsImages: false, enforcesHarnessToolList },
    async runTurn(req) {
      const text = await respond(req);
      return { runId: req.runId, sessionId: req.sessionId, runner: id, model: "fixture", durationMs: 0, text,
        aborted: req.signal?.aborted };
    },
    async steer(_sessionId, text) { onSteer?.(text); return true; },
    async abort() { return true; },
    async dispose() {},
  };
}

function hold(req: RunnerTurnRequest, until?: Promise<unknown>): Promise<void> {
  if (req.signal?.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const done = () => { req.signal?.removeEventListener("abort", done); resolve(); };
    req.signal?.addEventListener("abort", done, { once: true });
    void until?.then(done, done);
  });
}

function field(result: ToolExecutionResult, key: string): string {
  assert.equal(result.isError, undefined, JSON.stringify(result.content));
  const value = result.structuredContent?.[key] ?? result.details?.[key];
  assert.ok(typeof value === "string");
  return value;
}

test("shared-thread callers cannot steer an owner run or steer, kill, or message its orchestrator", { timeout: 5000 }, async (t) => {
  const { cfg, startable } = await fixture(t);
  cfg.toolPolicies = { guest: { allow: ["sessions_send", "sessions_history", "message_orchestrator", "subagents", "terminate_orchestrator", "resolve_orchestrator"] } };
  cfg.toolAccess = [{ who: ["slack:TTEST:UOWNER"], policy: "full" }, { who: ["*"], policy: "guest" }];
  const daemon = startable();
  const ownerActive = signal<{ sessionId: string; runId: string; childSessionId: string; conversationId: string }>();
  const childActive = signal<void>();
  const releaseOwner = signal<void>();
  const releaseChild = signal<void>();
  let followedUp = false;
  const corrections: string[] = [];
  daemon.engine.registerRunner(runner("fixture", async (req) => {
    if (req.prompt === "owner turn") {
      const child = await daemon.engine.executeTool("spawn_orchestrator", { objective: "owner task", fork: false }, req);
      ownerActive.resolve({ sessionId: req.sessionId, runId: field(child, "runId"), childSessionId: field(child, "childSessionId"),
        conversationId: req.conversationId });
      await hold(req, releaseOwner.promise);
    } else if (req.prompt === "queued guest prompt") {
      followedUp = true;
    } else if (req.lane === "subagent") {
      childActive.resolve();
      await hold(req, releaseChild.promise);
    } else if (req.prompt === "other session in shared thread") {
      const target = await ownerActive.promise;
      assert.equal(req.conversationId, target.conversationId);
      const attempted = await daemon.engine.executeTool("sessions_send", { sessionId: target.sessionId, mode: "steer", text: "correction" }, req);
      assert.equal(attempted.isError, true);
      assert.match(JSON.stringify(attempted.content), /Insufficient tool authority/);
    } else if (req.prompt === "another sender in parent session") {
      const target = await ownerActive.promise;
      assert.equal(req.sessionId, target.sessionId);
      const call = (name: string, params: Record<string, unknown>) => daemon.engine.executeTool(name, params, req);
      for (const [tool, params] of [
        ["message_orchestrator", { runId: target.runId, message: "correction" }],
        ["terminate_orchestrator", { runId: target.runId }],
        ["subagents", { runId: target.runId, action: "steer", text: "correction" }],
        ["subagents", { runId: target.runId, action: "kill" }],
        ["resolve_orchestrator", { runId: target.runId }],
      ] as const) {
        const denied = await call(tool, params);
        assert.equal(denied.isError, true, tool);
        assert.match(JSON.stringify(denied.content), /Insufficient tool authority/);
      }
      const other = daemon.db.ensureSession({ sessionKey: "other", principal: { ...owner, channelId: "COTHER" } });
      assert.match(JSON.stringify((await call("sessions_history", { sessionId: other.sessionId })).content), /outside the caller/);
      const safe = await call("sessions_history", { sessionId: target.sessionId });
      assert.equal(safe.isError, undefined);
      const midRun = await call("sessions_send", { sessionId: target.childSessionId, text: "queued guest prompt" });
      assert.equal(midRun.isError, true);
      assert.match(JSON.stringify(midRun.content), /Subagent is mid-run; use mode=steer/);
    }
    return "";
  }, true, (text) => corrections.push(text)));
  await daemon.start();
  const active = daemon.engine.runTurn({ sessionKey: "owner", lane: "user", principal: owner, prompt: "owner turn" });
  await Promise.race([Promise.all([ownerActive.promise, childActive.promise]), active]);
  try {
    try {
      await daemon.engine.runTurn({ sessionKey: "guest", lane: "user", principal: guest, prompt: "other session in shared thread" });
    } finally { releaseOwner.resolve(); }
    await active;
    await daemon.engine.runTurn({ sessionKey: "owner", lane: "user", principal: guest, prompt: "another sender in parent session" });
    assert.deepEqual(corrections, []);
  } finally { releaseChild.resolve(); }
  // The child runs one turn: the guest prompt still queued behind it is dropped, never run as a zombie turn.
  const { sessionId } = await ownerActive.promise;
  await daemon.subagents.settleSession(sessionId);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(followedUp, false);
});

test("steering requires the target's ownership, tools, and unguarded reach", { timeout: 5000 }, async (t) => {
  const { cfg, startable } = await fixture(t);
  const limited = { ...owner, userId: "ULIMITED" };
  const guarded = { ...owner, userId: "UGUARDED" };
  const shared = { allow: ["sessions_send", "sessions_history"] };
  cfg.permissions.admin.push("slack:TTEST:ULIMITED", "slack:TTEST:UGUARDED");
  cfg.toolPolicies = { shared, limited: { allow: ["sessions_send"] }, guarded: { ...shared, guard: ["sessions_history"] } };
  cfg.toolAccess = [
    { who: ["slack:TTEST:ULIMITED"], policy: "limited" },
    { who: ["slack:TTEST:UGUARDED"], policy: "guarded" },
    { who: ["*"], policy: "shared" },
  ];
  const daemon = startable();
  const target = signal<string>();
  const release = signal<void>();
  const corrections: string[] = [];
  daemon.engine.registerRunner(runner("fixture", async (req) => {
    if (req.principal.userId === owner.userId) {
      target.resolve(req.sessionId);
      await hold(req, release.promise);
      return "";
    }
    const attempted = await daemon.engine.executeTool("sessions_send",
      { sessionId: await target.promise, mode: "steer", text: "unauthorized correction" }, req);
    assert.equal(attempted.isError, true, req.principal.userId);
    assert.match(JSON.stringify(attempted.content), /Insufficient tool authority/);
    return "";
  }, true, (text) => corrections.push(text)));
  await daemon.start();
  const active = daemon.engine.runTurn({ sessionKey: "owner", lane: "user", principal: owner, prompt: "hold" });
  try {
    await Promise.race([target.promise, active]);
    for (const principal of [guest, limited, guarded]) {
      await daemon.engine.runTurn({ sessionKey: "steerer:" + principal.userId, lane: "user", principal, prompt: "try to steer" });
    }
    assert.deepEqual(corrections, []);
  } finally {
    release.resolve();
    await active;
  }
});

test("a narrow worker's unconsumed correction cannot reach its richer parent wake", { timeout: 5000 }, async (t) => {
  const { cfg, startable } = await fixture(t);
  const parent = { ...owner, userId: "USTARTER" };
  cfg.toolPolicies = { parent: { allow: ["sessions_spawn", "subagents", "read_file"] }, worker: { allow: ["sessions_spawn", "subagents"] } };
  cfg.toolAccess = [{ who: ["slack:TTEST:USTARTER"], policy: "parent" }, { who: ["*"], policy: "worker" }];
  cfg.subagents.profiles.worker = { toolsAllow: ["subagents"] };
  const daemon = startable();
  const runId = signal<string>();
  const wake = signal<RunnerTurnRequest>();
  const childReady = signal<void>();
  const release = signal<void>();
  const allowed = "correction from the parent's authority";
  const rejected = "correction from the worker-only authority";
  const respond = runner("fixture", async (req) => {
    if (req.lane === "subagent") {
      childReady.resolve();
      await hold(req, release.promise);
      return "Child result";
    }
    if (req.prompt === "spawn worker") {
      runId.resolve(field(await daemon.engine.executeTool("sessions_spawn",
        { task: "hold", profile: "worker", wakeOnComplete: true }, req), "runId"));
    } else if (req.prompt === "correct worker") {
      const text = req.principal.userId === parent.userId ? allowed : rejected;
      assert.equal(field(await daemon.engine.executeTool("subagents",
        { action: "steer", runId: await runId.promise, text }, req), "delivery"), "queued");
    } else {
      wake.resolve(req);
    }
    return "";
  });
  daemon.engine.registerRunner({ ...respond, async steer() { return false; } });
  await daemon.start();
  const senderTurn = (principal: Principal, prompt: string) => daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal, prompt });
  await senderTurn(parent, "spawn worker");
  try {
    await childReady.promise;
    await senderTurn(parent, "correct worker");
    await senderTurn(guest, "correct worker");
  } finally { release.resolve(); }
  const req = await wake.promise;
  assert.match(req.prompt, /Child result/);
  assert.ok(req.prompt.includes(allowed));
  assert.ok(!req.prompt.includes(rejected));
});

test("after restart a follow-up prompt never revives a finished worker", { timeout: 7000 }, async (t) => {
  const { cfg, startable } = await fixture(t);
  cfg.toolPolicies = { team: { allow: ["sessions_spawn", "sessions_send", "deny_probe", "guard_probe", "allow_probe"] } };
  cfg.toolAccess = [{ who: ["slack:TTEST:UOWNER"], policy: "team" }];
  cfg.subagents.profiles.worker = {};
  let effects = 0;
  const register = (daemon: OodaDaemon) => {
    for (const name of ["deny_probe", "guard_probe", "allow_probe"]) {
      daemon.tools.register({ name, label: name, description: name, parameters: { type: "object", properties: {} },
        async execute() { effects++; return { content: [{ type: "text", text: name }] }; } });
    }
  };
  const first = startable(structuredClone(cfg));
  register(first);
  const spawned = signal<{ runId: string; childSessionId: string }>();
  first.engine.registerRunner(runner("fixture", async (req) => {
    if (req.lane !== "subagent") {
      const result = await first.engine.executeTool("sessions_spawn", { task: "initial worker", profile: "worker" }, req);
      spawned.resolve({ runId: field(result, "runId"), childSessionId: field(result, "childSessionId") });
    }
    return "";
  }));
  await first.start();
  const run = (daemon: OodaDaemon, prompt: string) => daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt });
  await run(first, "spawn worker");
  const child = await spawned.promise;
  assert.equal((await waitForChild(first.subagents, child.runId))?.status, "completed");
  await first.stop();

  const restarted = startable();
  register(restarted);
  const lanes: string[] = [];
  let rejected: ToolExecutionResult | undefined;
  restarted.engine.registerRunner(runner("fixture", async (req) => {
    lanes.push(req.lane);
    if (req.lane !== "subagent") {
      rejected = await restarted.engine.executeTool("sessions_send", { sessionId: child.childSessionId, text: "resume worker" }, req);
    }
    return "";
  }));
  await restarted.start();
  await run(restarted, "send follow-up");
  assert.equal(rejected?.isError, true);
  assert.match(JSON.stringify(rejected?.content), /Subagent run already completed/);
  assert.deepEqual(lanes, ["user"]);
  assert.equal(effects, 0);
});

test("child caps and guards narrow through three descendants and a restart wake resolves the original sender again", { timeout: 7000 }, async (t) => {
  const { cfg, startable } = await fixture(t);
  cfg.identities = { files: [], owner: ["slack:TTEST:UOWNER"] };
  cfg.toolPolicies = {
    team: { allow: ["sessions_spawn", "spawn_orchestrator", "read_probe", "write_probe", "worker_probe", "extra_probe"], guard: ["read_probe"] },
    orch: { allow: ["sessions_spawn", "read_probe", "write_probe", "worker_probe"] },
  };
  cfg.toolAccess = [{ who: ["slack:TTEST:UOWNER"], policy: "team" }];
  // A scoped orchestrator applies its profile's toolPolicy (drops extra_probe) and toolsGuard, like a worker profile.
  cfg.subagents.profiles.orchestrator = { toolPolicy: "orch", toolsGuard: ["write_probe"] };
  cfg.subagents.profiles.worker = { toolsAllow: ["sessions_spawn", "read_probe", "worker_probe"], toolsGuard: ["worker_probe"] };
  const guarded: Array<[string, string]> = [];
  const registerProbes = (daemon: OodaDaemon) => {
    for (const name of ["read_probe", "write_probe", "worker_probe", "other_probe", "extra_probe"]) {
      daemon.tools.register({ name, label: name, description: name, parameters: { type: "object", properties: {} },
        async execute() { return { content: [{ type: "text", text: name }] }; } });
    }
    daemon.tools.registerToolGuard(({ toolName, ctx }) => { guarded.push([ctx.sessionId, toolName]); return { allow: true }; });
  };
  const daemon = startable(structuredClone(cfg));
  registerProbes(daemon);
  const grandchildFinished = signal<void>();
  const orchestratorReady = signal<void>();
  const childCaps = new Map<string, string[]>();
  const childSessions = new Map<string, string>();
  const failures = signal<never>();
  void failures.promise.catch(() => {});
  daemon.engine.registerRunner(runner("fixture", async (req) => {
    try {
      const call = (tool: string, params: Record<string, unknown> = {}) => daemon.engine.executeTool(tool, params, req);
      assert.equal((await call("read_probe")).isError, undefined);
      if (req.lane === "subagent") {
        assert.equal(req.principal.personId, "_owner");
        const telemetry = daemon.db.getChildRunBySession(req.sessionId)?.telemetry;
        assert.ok(telemetry?.toolCap && telemetry.guardTools && telemetry.spawnerPrincipal);
        childCaps.set(telemetry.isOrchestrator ? "orchestrator" : req.prompt, telemetry.toolCap);
        childSessions.set(telemetry.isOrchestrator ? "orchestrator" : req.prompt, req.sessionId);
        assert.ok(telemetry.guardTools.includes("read_probe"));
        assert.equal(telemetry.spawnerPrincipal.workspaceId, "TTEST");
        assert.equal(Object.hasOwn(telemetry.spawnerPrincipal, "personId"), false);
        await assert.rejects(call("other_probe"), /not available/);
      }
      if (req.prompt === "main") {
        assert.equal((await call("spawn_orchestrator", { objective: "orchestrator", fork: false })).isError, undefined);
      } else if (req.prompt.endsWith("Objective:\norchestrator")) {
        assert.equal((await call("write_probe")).isError, undefined);
        assert.equal((await call("sessions_spawn", { task: "worker", profile: "worker" })).isError, undefined);
        orchestratorReady.resolve();
        await hold(req);
      } else {
        await assert.rejects(call("write_probe"), /not available/);
        assert.equal((await call("worker_probe")).isError, undefined);
        if (req.prompt === "worker") {
          assert.equal((await call("sessions_spawn", { task: "grandchild" })).isError, undefined);
        } else {
          grandchildFinished.resolve();
        }
      }
      return "";
    } catch (err) { failures.reject(err); throw err; }
  }));
  await daemon.start();
  const main = await daemon.engine.runTurn({ sessionKey: "main", lane: "user", principal: owner, prompt: "main" });
  await Promise.race([Promise.all([orchestratorReady.promise, grandchildFinished.promise]), failures.promise]);
  const orch = "orchestrator";
  assert.deepEqual(new Set(childCaps.get(orch)), new Set(["sessions_spawn", "read_probe", "write_probe", "worker_probe"]));
  // The worker profile opts into spawning; its profile-less grandchild is a leaf and loses the spawn tool.
  assert.deepEqual(new Set(childCaps.get("worker")), new Set(["sessions_spawn", "read_probe", "worker_probe"]));
  assert.deepEqual(new Set(childCaps.get("grandchild")), new Set(["read_probe", "worker_probe"]));
  assert.deepEqual(guarded, [
    [main.sessionId, "read_probe"], [childSessions.get(orch), "read_probe"], [childSessions.get(orch), "write_probe"],
    [childSessions.get("worker"), "read_probe"], [childSessions.get("worker"), "worker_probe"],
    [childSessions.get("grandchild"), "read_probe"], [childSessions.get("grandchild"), "worker_probe"],
  ]);
  await daemon.stop();

  cfg.permissions.admin = [];
  cfg.identities = { files: [] };
  cfg.toolPolicies.team = { allow: ["read_probe", "other_probe"] };
  const restarted = startable();
  registerProbes(restarted);
  const woke = signal<RunnerTurnRequest>();
  restarted.engine.registerRunner(runner("fixture", async (req) => {
    try {
      assert.match(req.prompt, /Director/);
      assert.equal((await restarted.engine.executeTool("read_probe", {}, req)).isError, undefined);
      woke.resolve(req);
      return "";
    } catch (err) { woke.reject(err); throw err; }
  }));
  await restarted.start();
  const wake = await woke.promise;
  assert.equal(wake.sessionId, main.sessionId);
  assert.equal(wake.principal.trustTier, "external_untrusted");
  assert.deepEqual(wake.allowedToolNames, ["read_probe"]);
  assert.deepEqual(guarded.at(-1), [wake.sessionId, "read_probe"]);
});

test("restricted workers decline non-enforcing runners unless their controlling policy opts in", { timeout: 8000 }, async (t) => {
  for (const id of ["claude-cli", "codex-cli"]) for (const optIn of [false, true]) {
    await t.test(`${id}, opt-in=${optIn}`, async (t) => {
      const { cfg, startable } = await fixture(t);
      cfg.toolPolicies = { restricted: { allow: ["sessions_spawn"], allowUnenforcedRunners: optIn } };
      cfg.toolAccess = [{ who: ["*"], policy: "restricted" }];
      cfg.subagents.profiles.worker = { runner: id };
      const daemon = startable();
      let childDispatches = 0;
      let childId: string | undefined;
      daemon.engine.registerRunner(runner(id, () => { childDispatches++; return "ran"; }, false));
      daemon.engine.registerRunner(runner("fixture", async (req) => {
        const disallowed = await daemon.engine.executeTool("sessions_spawn", { task: "attempt override", runner: id }, req);
        assert.match(JSON.stringify(disallowed.content), /Only an owner may override/);
        const queued = await daemon.engine.executeTool("sessions_spawn", { task: "restricted child", profile: "worker" }, req);
        childId = field(queued, "runId");
        return "";
      }));
      await daemon.start();
      await daemon.engine.runTurn({ sessionKey: "main", lane: "user", principal: guest, prompt: "spawn child" });
      assert.ok(childId);
      const child = await waitForChild(daemon.subagents, childId);
      assert.equal(child?.status, optIn ? "completed" : "failed");
      if (!optIn) assert.match(child?.error ?? "", /does not enforce the harness tool list/);
      assert.equal(childDispatches, optIn ? 1 : 0);
    });
  }
});
