import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import {
  WORKER_COMPLETION_AUDITOR_CAPABILITY, WORKER_HEALTH_MONITOR_CAPABILITY,
  type OodaRunner, type Principal, type RunnerTurnRequest, type RunnerTurnResult, type WorkerCompletionAuditInput,
  type WorkerCompletionAuditor, type WorkerHealthInput, type WorkerHealthMonitor,
} from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { waitForChild } from "./helpers/subagents.ts";

const owner = { medium: "slack", workspaceId: "TTEST", accountId: "work", userId: "UOWNER", senderVerified: true,
  channelId: "C1", threadId: "1.0", chatType: "channel", isBot: false, isGuest: false } as const satisfies Principal;

function gate() {
  let release!: () => void;
  const done = new Promise<void>((resolve) => { release = resolve; });
  return { done, release };
}
const tick = () => new Promise((resolve) => setImmediate(resolve));

type Respond = (req: RunnerTurnRequest) => string | Partial<RunnerTurnResult> | Promise<string | Partial<RunnerTurnResult>>;

async function fixture(t: TestContext) {
  const workspace = await mkdtemp(join(tmpdir(), "ooda-v032-b-"));
  const cfg = defaultConfig();
  cfg.agent.workspace = cfg.agent.stateDir = workspace;
  cfg.agent.skillsDirs = [];
  cfg.agent.bootstrapFiles = [];
  cfg.api.enabled = cfg.cron.enabled = false;
  cfg.runtime.backend = "fixture";
  cfg.subagents.ledger.sweepIntervalSec = 0;
  cfg.permissions.admin = ["slack:TTEST:UOWNER"];
  cfg.identities = { files: [] };
  const daemon = new OodaDaemon(cfg);
  t.after(async () => {
    await daemon.stop();
    await rm(workspace, { recursive: true, force: true });
  });
  let respond: Respond = () => "ok";
  const runner: OodaRunner = {
    id: "fixture", capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: true,
      supportsImages: false, enforcesHarnessToolList: true },
    async runTurn(req) {
      const reply = await respond(req);
      return { runId: req.runId, sessionId: req.sessionId, runner: "fixture", model: "fixture", durationMs: 0,
        ...(typeof reply === "string" ? { text: reply } : { text: "", ...reply }) };
    },
    async steer() { return true; },
    async abort() { return true; },
    async dispose() {},
  };
  daemon.engine.registerRunner(runner);
  await daemon.start();
  // Capabilities normally come from plugins; tests register them on the daemon's live map.
  const capabilities = (daemon as unknown as { capabilities: Map<string, { pluginId: string; impl: unknown }> }).capabilities;
  const provide = (name: string, impl: unknown) => capabilities.set(name, { pluginId: "test", impl });
  const parent = daemon.db.ensureSession({ sessionKey: "parent", lane: "user", principal: owner });
  const spawnWorker = (task: string, label = task) =>
    daemon.subagents.spawn({ parentSessionId: parent.sessionId, principal: owner, task, label, profile: "worker", wakeOnComplete: false });
  /** Run a tool exactly as a runner would, from inside the session's live turn. */
  const call = (req: RunnerTurnRequest, name: string, args: Record<string, unknown>) =>
    daemon.engine.executeTool(name, args, { runId: req.runId, toolCallId: `${name}-${Math.random()}` });
  return { cfg, daemon, parent, workspace, provide, spawnWorker, call, setResponse: (next: Respond) => { respond = next; } };
}

// --- 1. TrustedReceipt, collisions, deterministic badges -------------------------------------------------------

test("TrustedReceipt counts tool facts deterministically and precedes the worker's prose in wait, list, and LIVE Δ", async (t) => {
  const f = await fixture(t);
  await writeFile(join(f.workspace, "a.txt"), "alpha\n");
  f.setResponse(async (req) => {
    if (req.lane !== "subagent") return "parent";
    f.daemon.subagents.noteModelRequest(req.sessionId);
    await f.call(req, "read_file", { path: "a.txt" });
    await f.call(req, "write_file", { path: "out/b.txt", content: "beta" });
    await f.call(req, "edit_file", { path: "./out/b.txt", oldText: "beta", newText: "gamma" });
    await f.call(req, "process", { action: "run", command: "exit 3" });
    await f.call(req, "read_file", { path: "missing.txt" });
    f.daemon.subagents.noteModelRequest(req.sessionId);
    return "All verified, tests pass.";
  });
  const child = f.spawnWorker("do the thing");
  await waitForChild(f.daemon.subagents, child.runId);
  const stored = f.daemon.subagents.get(child.runId)!;
  assert.deepEqual(stored.telemetry?.harnessFacts, {
    turns: 2, toolsOk: 4, toolsErr: 1, lastExitCode: 3, filesReadCount: 1, filesEdited: ["out/b.txt"],
  });
  const receipt = "TrustedReceipt: turns=2 toolsOk=4 toolsErr=1 lastExit=3 filesRead=1 filesEdited=1 [out/b.txt]";
  const live = f.daemon.subagents.liveStatusDelta(f.parent.sessionId)!;
  assert.ok(live.includes(`:\n  ${receipt}\n  "All verified, tests pass."`), live);
  const [row] = f.daemon.subagents.listStatus(f.parent.sessionId).children;
  assert.equal(row.trustedReceipt, receipt);
  assert.ok(Object.keys(row).indexOf("trustedReceipt") < Object.keys(row).indexOf("resultText"), "receipt is printed above the prose");
  const waited = await f.daemon.subagents.waitMany({ requesterSessionId: f.parent.sessionId });
  assert.equal(waited.completed[0].trustedReceipt, receipt);
});

test("LIVE Δ flags a file edited by both the parent and a child, and STALL / ERROR_LOOP badges on running children", async (t) => {
  const f = await fixture(t);
  const hold = gate();
  const ready = gate();
  let readyCount = 0;
  f.setResponse(async (req) => {
    if (req.lane === "subagent" && req.prompt.includes("poller")) {
      await f.call(req, "edit_file", { path: "shared.txt", oldText: "x", newText: "y" }).catch(() => {});
      await f.call(req, "write_file", { path: "shared.txt", content: "child" });
      for (let i = 0; i < 3; i++) await f.call(req, "process", { action: "run", command: "sleep 0" });
      if (++readyCount === 2) ready.release();
      await hold.done;
      return "poller done";
    }
    if (req.lane === "subagent") {
      for (let i = 0; i < 3; i++) await f.call(req, "read_file", { path: `nope-${i}.txt` });
      if (++readyCount === 2) ready.release();
      await hold.done;
      return "failer done";
    }
    const poller = f.spawnWorker("poller job", "poller");
    f.spawnWorker("failer job", "failer");
    await ready.done;
    await f.call(req, "write_file", { path: "shared.txt", content: "parent" });
    const live = f.daemon.subagents.liveStatusDelta(req.sessionId)!;
    hold.release();
    await waitForChild(f.daemon.subagents, poller.runId);
    return live;
  });
  const result = await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "go" });
  const live = result.text;
  assert.match(live, /CONFLICT: shared\.txt edited by both you \(parent\) and "poller"/);
  assert.match(live, /"poller" running [^\n]*\[STALL: pollStreak=3\]/);
  assert.match(live, /"failer" running [^\n]*\[ERROR_LOOP: consecErr=3 — [^\]]*nope-2\.txt[^\]]*\]/);
  assert.doesNotMatch(live, /"poller" running [^\n]*ERROR_LOOP/);
});

test("monitor thresholds of 0 turn the badges off; a productive call resets the poll streak", async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.monitor.consecErrThreshold = 0;
  const hold = gate();
  const ready = gate();
  f.setResponse(async (req) => {
    if (req.lane !== "subagent") return "parent";
    for (let i = 0; i < 4; i++) await f.call(req, "read_file", { path: "missing.txt" });
    for (let i = 0; i < 3; i++) await f.call(req, "process", { action: "log", id: "none" });
    await f.call(req, "process", { action: "run", command: "true" });
    ready.release();
    await hold.done;
    return "done";
  });
  const child = f.spawnWorker("job");
  await ready.done;
  const live = f.daemon.subagents.liveStatusDelta(f.parent.sessionId)!;
  assert.doesNotMatch(live, /ERROR_LOOP|STALL/);
  hold.release();
  await waitForChild(f.daemon.subagents, child.runId);
});

// --- 2. Completion auditor --------------------------------------------------------------------------------------

test("completion auditor flags land on the receipt, wait, list, and LIVE Δ; errors and timeouts fail open", async (t) => {
  const f = await fixture(t);
  const inputs: WorkerCompletionAuditInput[] = [];
  let mode: "flag" | "throw" | "hang" = "flag";
  const auditor: WorkerCompletionAuditor = async (input, { signal }) => {
    inputs.push(input);
    if (mode === "throw") throw new Error("d1 down");
    if (mode === "hang") return new Promise((_, reject) => signal.addEventListener("abort", () => reject(signal.reason)));
    return { flags: [{ kind: "unverified_claim", confidence: 0.84 }] };
  };
  f.provide(WORKER_COMPLETION_AUDITOR_CAPABILITY, auditor);
  f.setResponse(() => "All verified.");
  const flagged = f.spawnWorker("verify it", "verifier");
  await waitForChild(f.daemon.subagents, flagged.runId);
  assert.equal(inputs[0].task, "verify it");
  assert.equal(inputs[0].resultText, "All verified.");
  assert.equal(inputs[0].harnessFacts.filesReadCount, 0);
  const stored = f.daemon.subagents.get(flagged.runId)!;
  assert.deepEqual(stored.telemetry?.auditFlags, [{ kind: "unverified_claim", confidence: 0.84 }]);
  assert.match(f.daemon.subagents.liveStatusDelta(f.parent.sessionId)!, /TrustedReceipt: [^\n]+ \[Audit flag: unverified_claim \(0\.84\)\]\n  "All verified\."/);
  assert.match(f.daemon.subagents.listStatus(f.parent.sessionId).children[0].trustedReceipt!, /\[Audit flag: unverified_claim \(0\.84\)\]$/);

  mode = "throw";
  const failedOpen = f.spawnWorker("second");
  assert.equal((await waitForChild(f.daemon.subagents, failedOpen.runId))?.status, "completed");
  assert.equal(f.daemon.subagents.get(failedOpen.runId)?.telemetry?.auditFlags, undefined);

  // A hung auditor never holds a killed child hostage.
  mode = "hang";
  const hung = f.spawnWorker("third");
  while (inputs.length < 3) await tick();
  assert.equal(f.daemon.subagents.kill(hung.runId), true);
  assert.equal((await waitForChild(f.daemon.subagents, hung.runId))?.status, "killed");

  // Failed children are never audited.
  mode = "flag";
  f.setResponse(() => { throw new Error("boom"); });
  const failed = f.spawnWorker("fourth");
  await waitForChild(f.daemon.subagents, failed.runId);
  assert.equal(inputs.length, 3);
});

// --- 3. Async worker health monitor -------------------------------------------------------------------------------

test("worker monitor fires sparsely and async, latches a soft rabbit-hole alert, and clears it on steer and finish", async (t) => {
  const f = await fixture(t);
  const checks: WorkerHealthInput[] = [];
  let answer = gate();
  const monitor: WorkerHealthMonitor = {
    minTurns: 3, everyTurns: 2,
    async check(input) {
      checks.push(input);
      await answer.done;
      return { status: "rabbit_hole", confidence: 0.59 };
    },
  };
  f.provide(WORKER_HEALTH_MONITOR_CAPABILITY, monitor);
  const hold = gate();
  let session = "";
  f.setResponse(async (req) => {
    if (req.lane !== "subagent") return "parent";
    await f.call(req, "read_file", { path: "missing-once.txt" });
    session = req.sessionId;
    await hold.done;
    return "done";
  });
  const child = f.spawnWorker("dig into flaky test", "digger");
  while (!session) await tick();
  const turn = () => f.daemon.subagents.noteModelRequest(session);
  turn(); turn();
  assert.equal(checks.length, 0, "nothing before minTurns");
  turn(); // turn 3: fires without blocking
  assert.equal(checks.length, 0, "fire-and-forget: not even started synchronously");
  await tick();
  assert.equal(checks.length, 1);
  assert.equal(checks[0].turns, 3);
  assert.equal(checks[0].label, "digger");
  assert.deepEqual(checks[0].recentSteps.map(({ role, toolName, isError }) => [role, toolName, isError]), [["tool", "read_file", true]]);
  turn(); turn(); // turn 5 is due, but one check is already in flight
  await tick();
  assert.equal(checks.length, 1, "never piles up");
  answer.release();
  for (let i = 0; i < 5; i++) await tick();
  assert.match(f.daemon.subagents.liveStatusDelta(f.parent.sessionId)!, /"digger" running [^\n]*\[possible rabbit hole \/ side-tangent \(p=0\.59\)\]/);

  // A steer clears the alert, and a check started before the steer cannot re-raise it.
  answer = gate();
  turn(); turn(); // turn 7
  await tick();
  assert.equal(checks.length, 2);
  await f.daemon.subagents.message(child.runId, "focus on the assertion", f.parent.sessionId);
  answer.release();
  for (let i = 0; i < 5; i++) await tick();
  assert.doesNotMatch(f.daemon.subagents.liveStatusDelta(f.parent.sessionId)!, /rabbit hole/);

  // Latched again, then a subsequent routine verdict clears the alert before completion.
  let nextVerdict: "rabbit_hole" | "routine" = "rabbit_hole";
  const prevCheck = monitor.check;
  monitor.check = async (input, opts) => (nextVerdict === "routine" ? { status: "routine", confidence: 0.9 } : prevCheck(input, opts));
  turn(); turn(); // turn 9
  for (let i = 0; i < 5; i++) await tick();
  assert.match(f.daemon.subagents.liveStatusDelta(f.parent.sessionId)!, /rabbit hole/);
  nextVerdict = "routine";
  turn(); turn(); // turn 11
  for (let i = 0; i < 5; i++) await tick();
  assert.doesNotMatch(f.daemon.subagents.liveStatusDelta(f.parent.sessionId)!, /rabbit hole/);
  hold.release();
  await waitForChild(f.daemon.subagents, child.runId);
  assert.doesNotMatch(f.daemon.subagents.liveStatusDelta(f.parent.sessionId)!, /rabbit hole/);
});

test("opaque CLI runners without harness-observed tool calls omit harnessFacts and skip completion audit", async (t) => {
  const f = await fixture(t);
  let audited = 0;
  f.provide(WORKER_COMPLETION_AUDITOR_CAPABILITY, async () => { audited++; return { flags: [{ kind: "gave_up_early", confidence: 0.9 }] }; });
  f.daemon.engine.registerRunner({
    id: "opaque-cli",
    capabilities: { supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: false,
      supportsImages: false, enforcesHarnessToolList: false },
    async runTurn(req) {
      return { runId: req.runId, sessionId: req.sessionId, runner: "opaque-cli", model: "cli", durationMs: 0,
        text: "Fixed via native CLI tools.", aborted: false };
    },
    async steer() { return false; },
    async abort() { return false; },
    async dispose() {},
  });
  const child = f.daemon.subagents.spawn({
    parentSessionId: f.parent.sessionId, principal: owner, task: "fix it", label: "cli-worker",
    profile: "worker", backend: "opaque-cli", wakeOnComplete: false,
  });
  const done = await waitForChild(f.daemon.subagents, child.runId);
  assert.equal(done?.status, "completed");
  assert.equal(audited, 0);
  assert.equal(done?.telemetry?.harnessFacts, undefined);
  assert.equal(done?.telemetry?.auditFlags, undefined);
});

test("worker monitor skips when a deterministic badge is active and fails open on errors", async (t) => {
  const f = await fixture(t);
  let checks = 0;
  f.provide(WORKER_HEALTH_MONITOR_CAPABILITY, {
    minTurns: 0, everyTurns: 1,
    async check() { checks++; throw new Error("d1 down"); },
  } satisfies WorkerHealthMonitor);
  const hold = gate();
  let session = "";
  let errors = 0;
  f.setResponse(async (req) => {
    if (req.lane !== "subagent") return "parent";
    session = req.sessionId;
    for (; errors < 3; errors++) await f.call(req, "read_file", { path: "missing.txt" });
    await hold.done;
    return "done";
  });
  const child = f.spawnWorker("job");
  while (errors < 3) await tick();
  f.daemon.subagents.noteModelRequest(session);
  await tick();
  assert.equal(checks, 0, "ERROR_LOOP already says it");
  f.cfg.subagents.monitor.consecErrThreshold = 0;
  f.daemon.subagents.noteModelRequest(session);
  for (let i = 0; i < 3; i++) await tick();
  assert.equal(checks, 1);
  assert.doesNotMatch(f.daemon.subagents.liveStatusDelta(f.parent.sessionId)!, /rabbit hole/);
  hold.release();
  assert.equal((await waitForChild(f.daemon.subagents, child.runId))?.status, "completed");
});

// --- Prompts --------------------------------------------------------------------------------------------------------

test("sessions_spawn tells parents the worker is fresh and run-to-completion; workers get observe-first discipline", async (t) => {
  const f = await fixture(t);
  const spawn = f.daemon.tools.list(["sessions_spawn"])[0];
  assert.match(spawn.description, /cannot see this conversation/);
  assert.match(spawn.description, /never ask one to wait mid-run/);
  assert.match(JSON.stringify(spawn.parameters), /do-not-touch files, the paths it owns, and what done looks like/);
  const prompts: (string | undefined)[] = [];
  f.setResponse((req) => { prompts.push(req.systemPrompt); return "ok"; });
  const child = f.spawnWorker("job");
  await waitForChild(f.daemon.subagents, child.runId);
  assert.match(prompts[0] ?? "", /Inspect the workspace and evidence before concluding a task cannot be done or is blocked\./);
  assert.match(prompts[0] ?? "", /call report_progress with a concise 1-line summary/);
});
