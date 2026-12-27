import assert from "node:assert/strict";
import { test } from "node:test";
import type { RunnerRecordedToolCall, TurnCompletionGate, TurnCompletionGateResult } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { completionGateRun, settleChildrenCheck, type CompletionGateLogEntry } from "../src/runners/completion-gate.ts";
import type { CompletionGateConfig } from "../src/types.ts";

const call = (toolName: string, isError = false, action?: string): RunnerRecordedToolCall =>
  ({ toolCallId: `${toolName}-${Math.random()}`, toolName, args: { action }, resultText: "", isError, durationMs: 1 });
const facts = { turns: 1, toolsOk: 1, toolsErr: 0, lastExitCode: 0, filesReadCount: 0, filesEdited: [], shellOk: 1 };
const result = (over: Partial<TurnCompletionGateResult>): TurnCompletionGateResult =>
  ({ verdict: "release", outcome: "achieved", notAchievedProb: 0.1, externalBlockerProb: 0.05, flags: [], ...over });
const bounce = result({ verdict: "bounce", outcome: "incomplete", notAchievedProb: 0.9, reason: "not_achieved=0.90" });

/** A gate run over a scripted gate; `calls` is the live tool-call list the runner appends to. */
function run(answers: Array<TurnCompletionGateResult | null | Error | "hang">, config: Partial<CompletionGateConfig> = {},
  calls: RunnerRecordedToolCall[] = [call("process")],
  extra: { childrenRunning?: () => boolean; onCheck?: (entry: CompletionGateLogEntry) => void } = {}) {
  const cfg = { ...defaultConfig().completionGate, enabled: true, ...config };
  const seen: Parameters<TurnCompletionGate>[0][] = [];
  const gate: TurnCompletionGate = async (input) => {
    seen.push(input);
    const answer = answers.shift();
    if (answer instanceof Error) throw answer;
    if (answer === "hang") return new Promise(() => {}); // Ignores its signal: the runner must still move on.
    return answer ?? null;
  };
  const controller = new AbortController();
  const gated = completionGateRun({ config: () => cfg, gate: () => gate, lane: "cli", objective: "Fix the build",
    toolCalls: calls, facts: () => facts, signal: controller.signal, ...extra });
  return { gated, seen, calls, cfg, controller };
}

/** Whether the gate skipped `calls` as a delegation handoff: no d1 call and no bounce. */
async function delegated(calls: RunnerRecordedToolCall[], childrenRunning = false) {
  const { gated, seen } = run([bounce], {}, calls, { childrenRunning: () => childrenRunning });
  return await gated.check("on it") === undefined && seen.length === 0;
}

test("completion gate defaults: off, and once enabled CLI, subagent and cron only, 0.65 threshold, 2 bounces, 15 s", () => {
  assert.deepEqual(defaultConfig().completionGate,
    { enabled: false, lanes: ["cli", "subagent", "cron"], minToolCalls: 1, minConfidence: 0.65, maxBounces: 2, timeoutMs: 15_000 });
});

test("completion gate skips a 0-tool chat turn and a delegation ack without any d1 call", async () => {
  const chat = run([bounce], {}, []);
  assert.equal(await chat.gated.check("hi!"), undefined);
  assert.equal(chat.seen.length, 0);
  assert.equal(chat.gated.verdict, undefined);
  // minToolCalls 0 checks even a tool-less turn.
  const strict = run([bounce], { minToolCalls: 0 }, []);
  assert.match(await strict.gated.check("hi!") ?? "", /not done yet/);

  assert.ok(await delegated([call("lookup"), call("spawn_orchestrator")]));
  assert.ok(await delegated([call("sessions_spawn")]));
  assert.ok(await delegated([call("spawn_orchestrator"), call("orchestrator_status")]));
  assert.ok(!await delegated([call("sessions_spawn"), call("subagents")]), "spawn then wait is real work");
  assert.ok(!await delegated([call("spawn_orchestrator", true), call("process")]), "a failed spawn is not a handoff");

  const off = run([bounce], { lanes: ["user"] });
  assert.equal(await off.gated.check("done"), undefined);
  assert.equal(off.seen.length, 0);
});

test("completion gate treats a spawn whose children are still running as delegation, even after other tool calls", async () => {
  assert.ok(await delegated([call("sessions_spawn"), call("process")], true));
  assert.ok(await delegated([call("sessions_spawn"), call("read_file")], true));
  assert.ok(!await delegated([call("process"), call("read_file")], true), "running children alone are not a handoff");
  // The children finished within the turn (it waited): real work, so the gate checks it.
  assert.ok(!await delegated([call("sessions_spawn"), call("process")]));
});

test("completion gate reads the action: only spawning, starting, or continuing hands work off", async () => {
  const [spawn, wait, start, resume, inspect] = [["subagents", "spawn"], ["subagents", "wait"], ["objectives", "start"], ["objectives", "continue"],
    ["objectives", "inspect"]].map(([name, action]) => call(name, false, action));
  for (const calls of [[spawn], [start, inspect], [resume], [call("objectives", false, "resume")]]) assert.ok(await delegated(calls));
  assert.ok(await delegated([spawn, call("process")], true));
  for (const last of [wait, inspect]) assert.ok(!await delegated([call("process"), last]), "a final wait or lookup is not a handoff");
  assert.ok(!await delegated([spawn, wait]), "spawn then wait is real work");
});

test("a child run cannot finish while its own children run, whatever the judge gate's config; a bounce that did nothing is not repeated", () => {
  let running = true;
  const calls = [call("subagents", false, "spawn")];
  const logs: CompletionGateLogEntry[] = [];
  const check = settleChildrenCheck({ config: () => defaultConfig().completionGate, lane: "subagent", toolCalls: calls, childrenRunning: () => running, onCheck: (entry) => logs.push(entry) });
  assert.match(check() ?? "", /child agents are still running/);
  assert.equal(check(), undefined, "no new tool calls: let it end rather than loop");
  calls.push(call("process"));
  assert.match(check() ?? "", /child agents are still running/);
  calls.push(call("subagents", false, "wait"));
  running = false;
  assert.equal(check(), undefined);
  assert.deepEqual(logs.map(({ verdict, reason, bounces }) => [verdict, reason, bounces]), [["bounce", "children_running", 1], ["bounce", "children_running", 2]]);
});

test("a turn that keeps calling tools gets at most maxBounces settle-children bounces, and 2 when that is 0", () => {
  for (const [maxBounces, expected] of [[0, 2], [1, 1], [3, 3]]) {
    const calls = [call("process")];
    const check = settleChildrenCheck({ config: () => ({ ...defaultConfig().completionGate, maxBounces }), lane: "subagent", toolCalls: calls, childrenRunning: () => true });
    let bounces = 0;
    for (let round = 0; round < 6; round++) {
      if (check()) bounces++;
      calls.push(call("process"));
    }
    assert.equal(bounces, expected, `maxBounces ${maxBounces}`);
  }
});

test("completion gate releases on achieved and on an external blocker, and passes objective, facts, and threshold", async () => {
  const achieved = run([result({})]);
  assert.equal(await achieved.gated.check("All tests pass."), undefined);
  assert.deepEqual(achieved.seen[0], { objective: "Fix the build", finalText: "All tests pass.", harnessFacts: facts, lane: "cli", minConfidence: 0.65 });
  assert.deepEqual(achieved.gated.verdict, { ...result({}), bounces: 0 });

  const blocked = run([result({ outcome: "blocked", externalBlockerProb: 0.8, notAchievedProb: 0.9, reason: "external_blocker=0.80" })]);
  assert.equal(await blocked.gated.check("Need the API key."), undefined);
  assert.equal(blocked.gated.verdict?.outcome, "blocked");
});

test("completion gate bounces unfinished work, then releases once the bounce did real work", async () => {
  const { gated, seen, calls } = run([bounce, result({})]);
  const text = await gated.check("Mostly done.");
  assert.match(text ?? "", /not done yet: a requirement of the objective still looks unfinished or unverified/);
  assert.match(text ?? "", /run concrete verification/);
  assert.match(text ?? "", /genuine external blocker/);
  assert.equal(gated.verdict?.bounces, 1);
  calls.push(call("process"));
  assert.equal(await gated.check("Done and verified."), undefined);
  assert.deepEqual(gated.verdict, { ...result({}), bounces: 1 });
  assert.equal(seen.length, 2);
  assert.equal(seen[1]!.finalText, "Done and verified.");
});

test("completion gate names gave_up_early and unverified_claim in the bounce", async () => {
  const { gated } = run([result({ verdict: "bounce", outcome: "incomplete", notAchievedProb: 0.3,
    flags: [{ kind: "gave_up_early", confidence: 0.8 }, { kind: "unverified_claim", confidence: 0.7 }] })]);
  const text = await gated.check("This cannot be done.") ?? "";
  assert.doesNotMatch(text, /requirement of the objective/);
  assert.match(text, /stopped early/);
  assert.match(text, /claims completion or verification that the harness facts do not support/);
});

test("completion gate respects maxBounces (0 = unlimited)", async () => {
  const capped = run([bounce, bounce, bounce], { maxBounces: 1 });
  assert.ok(await capped.gated.check("a"));
  capped.calls.push(call("process"));
  assert.equal(await capped.gated.check("b"), undefined);
  assert.equal(capped.seen.length, 1);
  assert.equal(capped.gated.verdict?.reason, "max_bounces");

  const unlimited = run([bounce, bounce, bounce, bounce], { maxBounces: 0 });
  for (let i = 0; i < 4; i++) {
    assert.ok(await unlimited.gated.check(`attempt ${i}`), `bounce ${i + 1}`);
    unlimited.calls.push(call("process"));
  }
  assert.equal(unlimited.gated.verdict?.bounces, 4);
});

test("completion gate fails open on errors, abstentions, and timeouts", async () => {
  for (const answer of [new Error("d1 down"), null]) {
    const { gated } = run([answer]);
    assert.equal(await gated.check("done"), undefined);
    assert.equal(gated.verdict, undefined);
  }
  const slow = run(["hang"], { timeoutMs: 20 });
  assert.equal(await slow.gated.check("done"), undefined);
  // After a bounce, an unavailable gate releases the turn, keeping the last verdict's outcome.
  const after = run([bounce, new Error("d1 down")]);
  assert.ok(await after.gated.check("a"));
  after.calls.push(call("process"));
  assert.equal(await after.gated.check("b"), undefined);
  assert.deepEqual([after.gated.verdict?.verdict, after.gated.verdict?.reason], ["release", "gate_unavailable"]);
});

test("an aborted turn never bounces", async () => {
  const { gated, controller } = run(["hang"]);
  const pending = gated.check("done");
  controller.abort();
  assert.equal(await pending, undefined);
  // An already-resolved bounce verdict still loses to an abort that lands before the gate await settles.
  const logs: CompletionGateLogEntry[] = [];
  const raced = run([bounce], {}, undefined, { onCheck: (entry) => logs.push(entry) });
  const racing = raced.gated.check("done");
  raced.controller.abort();
  assert.equal(await racing, undefined);
  assert.equal(raced.seen.length, 1);
  assert.equal(logs.some(({ verdict }) => verdict === "bounce"), false);
  assert.equal(raced.gated.verdict, undefined);
});
