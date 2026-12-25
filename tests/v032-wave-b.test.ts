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
  const steers: [string, string][] = [];
  const runner: OodaRunner = {
    id: "fixture", capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: true,
      supportsImages: false, enforcesHarnessToolList: true },
    async runTurn(req) {
      const reply = await respond(req);
      return { runId: req.runId, sessionId: req.sessionId, runner: "fixture", model: "fixture", durationMs: 0,
        ...(typeof reply === "string" ? { text: reply } : { text: "", ...reply }) };
    },
    async steer(sessionId, text) { steers.push([sessionId, text]); return true; },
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
  /** Updates the parent received (steered into its active turn), optionally only those matching. */
  const parentUpdates = (match = /./) => steers.filter(([id, text]) => id === parent.sessionId && match.test(text)).map(([, text]) => text);
  return { cfg, daemon, parent, workspace, provide, spawnWorker, call, steers, parentUpdates, setResponse: (next: Respond) => { respond = next; } };
}

// --- 1. TrustedReceipt, collisions, deterministic badges -------------------------------------------------------

test("TrustedReceipt counts tool facts deterministically and precedes the worker's prose in wait and list", async (t) => {
  const f = await fixture(t);
  await writeFile(join(f.workspace, "a.txt"), "alpha\n");
  f.setResponse(async (req) => {
    if (req.lane !== "subagent") return "parent";
    f.daemon.subagents.noteModelRequest(req.sessionId);
    await f.call(req, "read_file", { path: "a.txt" });
    await f.call(req, "write_file", { path: "out/b.txt", content: "beta" });
    await f.call(req, "edit_file", { path: "./out/b.txt", oldText: "beta", newText: "gamma" });
    await f.call(req, "write_file", { path: "a.txt", content: "replaced" });
    await f.call(req, "process", { action: "run", command: "exit 3" });
    await f.call(req, "read_file", { path: "missing.txt" });
    // A failed codemode script counts on its own; a nested call's failure is already in toolsErr.
    req.onEvent?.({ type: "tool_end", toolName: "codemode", toolCallId: "script", isError: true, durationMs: 1 });
    req.onEvent?.({ type: "tool_end", toolName: "codemode", toolCallId: "nested", isError: true, durationMs: 1, parentToolCallId: "script", nested: true });
    f.daemon.subagents.noteModelRequest(req.sessionId);
    return "All verified, tests pass.";
  });
  const child = f.spawnWorker("do the thing");
  await waitForChild(f.daemon.subagents, child.runId);
  const stored = f.daemon.subagents.get(child.runId)!;
  assert.deepEqual(stored.telemetry?.harnessFacts, {
    turns: 2, toolsOk: 5, toolsErr: 1, scriptsErr: 1, lastExitCode: 3, filesReadCount: 1, filesEdited: ["out/b.txt", "a.txt"], shellOk: 0,
    filesOverwritten: ["a.txt"],
  });
  const receipt = "TrustedReceipt: turns=2 toolsOk=5 toolsErr=1 scriptsErr=1 lastExit=3 filesRead=1 filesEdited=2 [out/b.txt, a.txt] filesOverwritten=1 [a.txt]";
  const [row] = f.daemon.subagents.listStatus(f.parent.sessionId).children;
  assert.equal(row.trustedReceipt, receipt);
  assert.ok(Object.keys(row).indexOf("trustedReceipt") < Object.keys(row).indexOf("resultText"), "receipt is printed above the prose");
  const waited = await f.daemon.subagents.waitMany({ requesterSessionId: f.parent.sessionId });
  assert.equal(waited.completed[0].trustedReceipt, receipt);
});

test("codemode-nested file and shell calls count toward TrustedReceipt, shellOk, collisions, and the completion auditor", async (t) => {
  const f = await fixture(t);
  await writeFile(join(f.workspace, "shared.txt"), "alpha\n");
  const inputs: WorkerCompletionAuditInput[] = [];
  f.provide(WORKER_COMPLETION_AUDITOR_CAPABILITY, (async (input) => { inputs.push(input); return { flags: [] }; }) satisfies WorkerCompletionAuditor);
  const ready = gate();
  const hold = gate();
  let child!: ReturnType<typeof f.spawnWorker>;
  f.setResponse(async (req) => {
    if (req.lane === "subagent") {
      // What Pi codemode does for `tools.*` inside a script: the same registry path, flagged nested under the script call.
      const nested = (name: string, args: Record<string, unknown>) => f.daemon.tools.execute(name, args, {
        agentId: req.agentId, sessionId: req.sessionId, sessionKey: req.sessionKey, conversationId: req.conversationId,
        runId: req.runId, lane: req.lane, principal: { ...req.principal }, workspace: f.workspace,
        toolCallId: `${name}-nested`, parentToolCallId: "script", isCodemodeNested: true });
      f.daemon.subagents.noteModelRequest(req.sessionId);
      await nested("read_file", { path: "shared.txt" });
      await nested("edit_file", { path: "shared.txt", oldText: "alpha", newText: "beta" });
      await nested("process", { action: "run", command: "exit 0" });
      await f.call(req, "process", { action: "run", command: "true" });
      ready.release();
      await hold.done;
      return "Fixed and verified.";
    }
    child = f.spawnWorker("fix it", "fixer");
    await ready.done;
    await f.call(req, "write_file", { path: "shared.txt", content: "parent" });
    hold.release();
    await waitForChild(f.daemon.subagents, child.runId);
    await tick();
    return "parent";
  });
  await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "go" });
  assert.deepEqual(f.parentUpdates(/conflict/), ['[Subagent update — conflict]\nCONFLICT: shared.txt edited by both you (parent) and "fixer"']);
  assert.equal(f.daemon.subagents.listStatus(f.parent.sessionId).children[0].trustedReceipt,
    "TrustedReceipt: turns=1 toolsOk=4 toolsErr=0 lastExit=0 filesRead=1 filesEdited=1 [shared.txt] shellOk=2");
  assert.equal(inputs[0].harnessFacts.shellOk, 2);
});

test("implicit process({ command }) without action counts shellOk, pollStreak, and process.run metadata", async (t) => {
  const f = await fixture(t);
  assert.equal(f.daemon.tools.actionMetadata({ principal: owner, lane: "subagent" }, "process", undefined, { command: "true" }).targetSummary, "process.run");
  const ready = gate();
  const hold = gate();
  f.setResponse(async (req) => {
    if (req.lane !== "subagent") return "parent";
    await f.call(req, "process", { command: "true" });
    for (let i = 0; i < 3; i++) await f.call(req, "process", { command: "sleep 0" });
    ready.release();
    await hold.done;
    return "done";
  });
  const child = f.spawnWorker("implicit run");
  await ready.done;
  assert.ok(f.daemon.subagents.listStatus(f.parent.sessionId).children[0].alerts?.some((a) => a.includes("STALL: pollStreak=3")));
  hold.release();
  await waitForChild(f.daemon.subagents, child.runId);
  const stored = f.daemon.subagents.get(child.runId)!;
  assert.equal(stored.telemetry?.harnessFacts?.shellOk, 4);
});

test("CONFLICT and STALL / ERROR_LOOP reach an active parent once per state change; a re-steer re-arms a badge", async (t) => {
  const f = await fixture(t);
  const hold = gate();
  const ready = gate();
  const resteered = gate();
  const refired = gate();
  let readyCount = 0;
  f.setResponse(async (req) => {
    if (req.lane === "subagent" && req.prompt.includes("poller")) {
      await f.call(req, "write_file", { path: "shared.txt", content: "child" });
      for (let i = 0; i < 4; i++) await f.call(req, "process", { action: "run", command: "sleep 0" });
      if (++readyCount === 2) ready.release();
      await hold.done;
      return "poller done";
    }
    if (req.lane === "subagent") {
      for (let i = 0; i < 4; i++) await f.call(req, "read_file", { path: `nope-${i}.txt` });
      if (++readyCount === 2) ready.release();
      await resteered.done;
      for (let i = 0; i < 3; i++) await f.call(req, "read_file", { path: "still-missing.txt" });
      refired.release();
      await hold.done;
      return "failer done";
    }
    const poller = f.spawnWorker("poller job", "poller");
    const failer = f.spawnWorker("failer job", "failer");
    await ready.done;
    await f.call(req, "write_file", { path: "shared.txt", content: "parent" });
    await f.call(req, "write_file", { path: "shared.txt", content: "parent again" });
    const listed = f.daemon.subagents.listStatus(req.sessionId);
    await f.daemon.subagents.message(failer.runId, "stop retrying", req.sessionId);
    resteered.release();
    await refired.done;
    hold.release();
    await Promise.all([poller, failer].map(({ runId }) => waitForChild(f.daemon.subagents, runId)));
    return JSON.stringify(listed);
  });
  const result = await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "go" });
  assert.deepEqual(f.parentUpdates(/conflict/), ['[Subagent update — conflict]\nCONFLICT: shared.txt edited by both you (parent) and "poller"']);
  const alerts = f.parentUpdates(/alert/);
  assert.equal(alerts.length, 3, alerts.join("\n"));
  assert.match(alerts.find((text) => text.includes("STALL"))!, /^\[Subagent update — alert\] - \S+ "poller" \[STALL: pollStreak=3\]$/);
  const errorLoops = alerts.filter((text) => text.includes("ERROR_LOOP"));
  assert.match(errorLoops[0], /^\[Subagent update — alert\] - \S+ "failer" \[ERROR_LOOP: consecErr=3 — [^\]]*nope-2\.txt[^\]]*\]$/);
  assert.match(errorLoops[1], /\[ERROR_LOOP: consecErr=3 — [^\]]*still-missing\.txt/, "a re-steer resets the streak and requires a fresh threshold");
  // An explicit list still shows live health.
  const listed = JSON.parse(result.text) as ReturnType<typeof f.daemon.subagents.listStatus>;
  assert.deepEqual(listed.conflicts, ['CONFLICT: shared.txt edited by both you (parent) and "poller"']);
  const byLabel = Object.fromEntries(listed.children.map(({ label, alerts }) => [label, alerts?.join(" ")]));
  assert.match(byLabel.poller ?? "", /^\[STALL: pollStreak=4\]$/);
  assert.match(byLabel.failer ?? "", /^\[ERROR_LOOP: consecErr=4/);
});

test("severe alerts wake an idle parent once when wakeOnComplete is set; progress and wakeOnComplete: false never do", { timeout: 10_000 }, async (t) => {
  const f = await fixture(t);
  f.provide(WORKER_HEALTH_MONITOR_CAPABILITY, {
    minTurns: 0, everyTurns: 0, async check() { return { status: "rabbit_hole", confidence: 0.7 }; },
  } satisfies WorkerHealthMonitor);
  const wakes: string[] = [];
  const steps = [gate(), gate(), gate()];
  f.setResponse(async (req) => {
    if (req.lane === "user") {
      if (req.prompt.includes("[Subagent update")) wakes.push(req.prompt);
      return "NO_REPLY";
    }
    if (req.prompt.includes("noisy")) {
      f.daemon.subagents.reportProgress(req.sessionId, "build", "compiling");
      for (let i = 0; i < 4; i++) await f.call(req, "read_file", { path: "missing.txt" });
      await steps[0].done;
      for (let i = 0; i < 4; i++) await f.call(req, "process", { action: "run", command: "sleep 0" });
      await steps[1].done;
      await f.call(req, "write_file", { path: "shared.txt", content: "noisy" });
      f.daemon.subagents.noteModelRequest(req.sessionId);
      await steps[2].done;
    } else if (req.prompt.includes("editor")) {
      await f.call(req, "write_file", { path: "shared.txt", content: "editor" });
    } else {
      for (let i = 0; i < 4; i++) await f.call(req, "read_file", { path: "missing.txt" });
    }
    return "done";
  });
  const spawn = (task: string, wakeOnComplete: boolean) =>
    f.daemon.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: owner, task, label: task, profile: "worker", wakeOnComplete });
  const woken = async (count: number) => {
    while (wakes.length < count || f.daemon.subagents.pendingWakeCount) await tick();
  };
  const noisy = spawn("noisy", true);
  await woken(1);
  assert.match(wakes[0], /\[Subagent update — alert\] - \S+ "noisy" \[ERROR_LOOP: consecErr=3/);
  steps[0].release();
  await woken(2);
  assert.match(wakes[1], /"noisy" \[STALL: pollStreak=3\]/);
  steps[1].release();
  await woken(3);
  assert.match(wakes[2], /"noisy" \[possible rabbit hole \/ side-tangent \(p=0\.70\)\]/);
  const editor = spawn("editor", true);
  await waitForChild(f.daemon.subagents, editor.runId);
  await woken(4);
  assert.match(wakes[3], /^\[Subagent update — conflict\]\nCONFLICT: shared\.txt edited by both "noisy" and "editor"/);
  // Without wakeOnComplete, the same ERROR_LOOP stays silent for an idle parent.
  const quiet = spawn("quiet", false);
  await waitForChild(f.daemon.subagents, quiet.runId);
  steps[2].release();
  await waitForChild(f.daemon.subagents, noisy.runId);
  await f.daemon.subagents.settleSession(f.parent.sessionId);
  assert.equal(wakes.length, 4, wakes.join("\n---\n"));
  assert.ok(wakes.every((prompt) => !prompt.includes("progress")), "progress never wakes an idle parent");
  assert.deepEqual(f.steers, []);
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
  assert.equal(f.daemon.subagents.listStatus(f.parent.sessionId).children[0].alerts, undefined);
  assert.deepEqual(f.steers, []);
  hold.release();
  await waitForChild(f.daemon.subagents, child.runId);
});

// --- 2. Completion auditor --------------------------------------------------------------------------------------

test("completion auditor flags land on the receipt, wait, list, and the parent's update; errors and timeouts fail open", async (t) => {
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
  let flagged!: ReturnType<typeof f.spawnWorker>;
  f.setResponse(async (req) => {
    if (req.lane === "subagent") return "All verified.";
    flagged = f.spawnWorker("verify it", "verifier");
    await waitForChild(f.daemon.subagents, flagged.runId);
    await tick();
    return "parent";
  });
  await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "go" });
  assert.equal(inputs[0].task, "verify it");
  assert.equal(inputs[0].resultText, "All verified.");
  assert.equal(inputs[0].harnessFacts.filesReadCount, 0);
  const stored = f.daemon.subagents.get(flagged.runId)!;
  assert.deepEqual(stored.telemetry?.auditFlags, [{ kind: "unverified_claim", confidence: 0.84 }]);
  assert.match(f.parentUpdates()[0], /TrustedReceipt: [^\n]+ \[Audit flag: unverified_claim \(0\.84\)\]\n  "All verified\."$/);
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

test("a child's completion-gate verdict replaces the separate audit call, and spawned work carries its objective", async (t) => {
  const f = await fixture(t);
  let audited = 0;
  f.provide(WORKER_COMPLETION_AUDITOR_CAPABILITY, (async () => { audited++; return { flags: [] }; }) satisfies WorkerCompletionAuditor);
  const objectives: Array<string | null | undefined> = [];
  f.setResponse((req) => {
    objectives.push(req.objective);
    return { text: "Done.", completionGateVerdict: { verdict: "release", outcome: "incomplete", notAchievedProb: 0.8,
      externalBlockerProb: 0.1, flags: [{ kind: "gave_up_early", confidence: 0.77 }], reason: "max_bounces", bounces: 2 } };
  });
  const gated = f.spawnWorker("Fix the parser");
  await waitForChild(f.daemon.subagents, gated.runId);
  assert.equal(audited, 0, "no second d1 call");
  assert.deepEqual(f.daemon.subagents.get(gated.runId)?.telemetry?.auditFlags, [{ kind: "gave_up_early", confidence: 0.77 }]);
  const explicit = f.daemon.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: owner, task: "Fix the parser",
    objective: "All parser tests pass", profile: "worker", wakeOnComplete: false });
  await waitForChild(f.daemon.subagents, explicit.runId);
  assert.deepEqual(objectives, ["Fix the parser", "All parser tests pass"]);

  // Without a gate verdict (e.g. a non-Pi runner), the auditor still runs.
  f.setResponse(() => "Done.");
  const fallback = f.spawnWorker("Fix the lexer");
  await waitForChild(f.daemon.subagents, fallback.runId);
  assert.equal(audited, 1);
});

// --- 3. Async worker health monitor -------------------------------------------------------------------------------

test("worker monitor fires sparsely and async, announces a rabbit hole once per steer epoch, and clears it on steer, routine, and finish", async (t) => {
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
  let parentActive = false;
  f.setResponse(async (req) => {
    if (req.lane !== "subagent") {
      parentActive = true;
      await hold.done;
      return "parent";
    }
    await f.call(req, "read_file", { path: "missing-once.txt" });
    session = req.sessionId;
    await hold.done;
    return "done";
  });
  const parentTurn = f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "supervise" });
  const child = f.spawnWorker("dig into flaky test", "digger");
  while (!session || !parentActive) await tick();
  const rabbit = () => f.parentUpdates(/rabbit hole/);
  const alerts = () => f.daemon.subagents.listStatus(f.parent.sessionId).children[0].alerts;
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
  assert.deepEqual(rabbit(), [`[Subagent update — alert] - ${child.runId} "digger" [possible rabbit hole / side-tangent (p=0.59)]`]);
  assert.deepEqual(alerts(), ["[possible rabbit hole / side-tangent (p=0.59)]"]);

  // A steer clears the alert, and a check started before the steer cannot re-raise it.
  answer = gate();
  turn(); turn(); // turn 7
  await tick();
  assert.equal(checks.length, 2);
  await f.daemon.subagents.message(child.runId, "focus on the assertion", f.parent.sessionId);
  answer.release();
  for (let i = 0; i < 5; i++) await tick();
  assert.equal(alerts(), undefined);
  assert.equal(rabbit().length, 1);

  // Latched again in the new epoch (announced once), then a routine verdict clears it and re-arms the announcement.
  let nextVerdict: "rabbit_hole" | "routine" = "rabbit_hole";
  const prevCheck = monitor.check;
  monitor.check = async (input, opts) => (nextVerdict === "routine" ? { status: "routine", confidence: 0.9 } : prevCheck(input, opts));
  turn(); turn(); // turn 9
  for (let i = 0; i < 5; i++) await tick();
  turn(); turn(); // turn 11: same verdict, same epoch
  for (let i = 0; i < 5; i++) await tick();
  assert.match(alerts()?.[0] ?? "", /rabbit hole/);
  assert.equal(rabbit().length, 2, "never repeated on quiet turns");
  nextVerdict = "routine";
  turn(); turn(); // turn 13
  for (let i = 0; i < 5; i++) await tick();
  assert.equal(alerts(), undefined);
  nextVerdict = "rabbit_hole";
  turn(); turn(); // turn 15
  for (let i = 0; i < 5; i++) await tick();
  assert.equal(rabbit().length, 3);
  hold.release();
  await waitForChild(f.daemon.subagents, child.runId);
  await parentTurn;
  assert.equal(alerts(), undefined);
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
  assert.equal(f.daemon.subagents.listStatus(f.parent.sessionId).children[0].alerts, undefined);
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
  assert.match(prompts[0] ?? "", /call report\(\{ kind: "progress", phase, summary \}\) with a concise 1-line summary/);
  // Top-level (main / CLI) turns get the same observe-first line, exactly once.
  await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "go" });
  assert.equal(prompts[1]?.split("Inspect the workspace and evidence before concluding").length, 2);
});
