import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { SettingsManager } from "@earendil-works/pi-coding-agent";
import type { MediumDeliveryTarget, OodaPluginApi, Principal, RunnerTurnResult } from "@unblocklabs/ooda-sdk";
import { ParentWakes } from "../src/subagents/parent-wake.ts";
import { createObjectivesOperatorApi } from "../src/objectives/tools.ts";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon, type OodaDaemonOptions } from "../src/daemon.ts";
import type { OodaConfig } from "../src/types.ts";
import { responsesServer, type ResponsesReply } from "./helpers/responses-server.ts";

// Mouth-as-Director proofs: a real daemon, engine, Pi runner, and SQLite store. Only the model endpoint and the chat
// medium are scripted.

const MEDIUM = "fx";
const HOUR = 3_600_000;
const principal: Principal = { medium: MEDIUM, channelId: "D-owner", chatType: "direct", userId: "U-owner", senderVerified: true };
const request = "Cut the print time by 40% and keep going until you get there. No half measures.";

type Item = { role?: string; type?: string; content?: unknown; output?: unknown };
type Body = { input: Item[]; reasoning?: { effort?: string } };
/** What a scripted model sees: the latest user-role message, and the tool outputs since it. */
type Step = { user: string; outputs: string[]; raw: string; effort?: string };
type Script = (step: Step) => ResponsesReply | Promise<ResponsesReply>;

const text = (item: Item): string => typeof item.output === "string" ? item.output : typeof item.content === "string" ? item.content
  : Array.isArray(item.content) ? item.content.map((part: { text?: string }) => part.text ?? "").join("") : "";
const goals = (action: string, args: Record<string, unknown> = {}): ResponsesReply => ({ call: { name: "objectives", args: { action, ...args } } });
const report = (outcome: string, summary: string, args: Record<string, unknown> = {}): ResponsesReply =>
  ({ call: { name: "report", args: { kind: "result", outcome, summary, ...args } } });
/** A user message that is itself the `objectives` call Mouth should make. */
const command = ({ user, outputs }: Step): ResponsesReply | undefined => {
  const call = user.startsWith("[Director") ? null : /^\{"action".*$/m.exec(user); // A wake quotes the original request.
  return call ? outputs.length ? "ok" : { call: { name: "objectives", args: JSON.parse(call[0]) as Record<string, unknown> } } : undefined;
};
const goalId = ({ user }: Step) => /## Goal (\S+)/.exec(user)![1];
const isWake = ({ user }: Step) => user.startsWith("[Director]") || user.startsWith("[Director: blocked challenge]");

declare global {
  // eslint-disable-next-line no-var
  var __directorE2E: ((api: OodaPluginApi) => void) | undefined;
}

/** `mouth` answers the conversation's turns, `orchestrator` every assignment's. */
async function fixture(t: TestContext, { mouth, orchestrator, configure, options, deliver, idempotent }: {
  mouth: Script; orchestrator: Script; configure?: (cfg: OodaConfig) => void; options?: Partial<OodaDaemonOptions>;
  /** Runs before each post is recorded; throw to fail the send. */
  deliver?: (target: MediumDeliveryTarget, reply: string, operationId?: string) => void; idempotent?: boolean;
}) {
  const root = await mkdtemp(join(tmpdir(), "ooda-director-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const mouthSteps: Step[] = [];
  /** Reported by every model response: raise it to make Pi compact. */
  const usage = { inputTokens: 10 };
  const { baseUrl } = await responsesServer<Body>(t, ({ input, reasoning }) => {
    const system = input.filter(({ role }) => role === "system" || role === "developer").map(text).join("\n");
    const at = input.findLastIndex(({ role }) => role === "user");
    // A thread's first turn has its goal list in a message of its own, after the prompt.
    const listed = text(input[at]).startsWith("<open_objectives>") ? `\n${text(input[at])}` : "";
    const user = listed ? text(input[input.findLastIndex(({ role }, index) => role === "user" && index < at)]) + listed : text(input[at]);
    const step: Step = { user, raw: JSON.stringify(input), effort: reasoning?.effort,
      outputs: input.slice(at + 1).filter(({ type }) => type === "function_call_output").map(text) };
    if (system.includes("OODA Loop Orchestrator")) return orchestrator(step);
    mouthSteps.push(step);
    return mouth(step);
  }, { inputTokens: () => usage.inputTokens });
  const cfg = defaultConfig();
  cfg.config.hotReload = false;
  Object.assign(cfg.agent, { workspace: root, stateDir: join(root, "state"), skillsDirs: [] });
  Object.assign(cfg.api, { port: 0, socketPath: join(root, "ooda.sock") });
  Object.assign(cfg.runtime, { model: "fixture", thinkingLevel: "low", timeoutSec: 10 });
  cfg.runtime.providers["codex-lb"] = { api: "openai-responses", baseUrl, apiKey: "fixture",
    models: [{ id: "fixture", reasoning: true }] } as OodaConfig["runtime"]["providers"][string];
  cfg.cron.heartbeat.enabled = false;
  cfg.permissions.admin = ["U-owner"];
  cfg.plugins = [{ id: "director-e2e", package: "director-e2e" }];
  configure?.(cfg);
  const pkg = join(root, "node_modules", "director-e2e");
  await mkdir(pkg, { recursive: true });
  await writeFile(join(pkg, "package.json"), JSON.stringify({ type: "module" }));
  await writeFile(join(pkg, "ooda.plugin.json"), JSON.stringify({ id: "director-e2e", name: "Director E2E", version: "0.1.0", sdkApiVersion: 1, entry: "./main.js" }));
  await writeFile(join(pkg, "main.js"), "export default { register(api) { globalThis.__directorE2E(api); } };\n");
  const configPath = join(root, "ooda.json");
  await writeFile(configPath, JSON.stringify(cfg));
  const posts: string[] = [];
  globalThis.__directorE2E = (api) => api.registerMedium({
    id: MEDIUM, async start() {}, async stop() {},
    supportsIdempotentDelivery: idempotent,
    async deliver(target, reply, opts) {
      deliver?.(target, reply, opts?.operationId);
      posts.push(reply);
      return { messageId: `m-${posts.length}` };
    },
  });
  const boot = async () => {
    const daemon = new OodaDaemon(cfg, { configPath, ...options });
    t.after(() => daemon.stop());
    await daemon.start();
    return daemon;
  };
  const daemon = await boot();
  const raw = () => {
    const db = new DatabaseSync(daemon.db.dbPath);
    t.after(() => db.close());
    return db;
  };
  const say = (prompt: string, sender = principal) => daemon.engine.runTurn({ sessionKey: `${sender.medium}:${sender.channelId}`, lane: sender.medium === "cli" ? "cli" : "user", principal: sender, prompt });
  /** Every open and closed goal, oldest first. */
  const objectives = (db = daemon.db) => db.listObjectives({ includeParked: true }).toSorted((a, b) => a.createdAt - b.createdAt);
  return { cfg, daemon, boot, raw, say, posts, mouthSteps, usage, objectives };
}

async function until(what: string, done: () => boolean): Promise<void> {
  const deadline = Date.now() + 8_000;
  while (!done()) {
    assert.ok(Date.now() < deadline, `timed out waiting for ${what}`);
    await delay(5);
  }
}

test("one goal runs pass after pass with no attempt breaker, questions an early finish once, and concludes honestly", { timeout: 20_000 }, async (t) => {
  const finish = goals("finish", { outcome: "concluded", summary: "Reached 31%; the hotend limits the rest" });
  const f = await fixture(t, {
    mouth: (step) => {
      if (!isWake(step)) {
        return step.outputs.length ? "on it" : goals("start", { objective: "Reduce print time", deliverables: ["tuned profile"],
          continueUntil: new Date(Date.now() + 10 * HOUR).toISOString(), assignments: [{ task: "Pass 1: measure" }] });
      }
      const pass = Number(/"summary":"pass (\d+)/.exec(step.user)![1]);
      const objectiveId = goalId(step);
      const last = step.outputs.at(-1);
      if (pass < 6) return last ? `Update ${pass}` : goals("continue", { objectiveId, assignments: [{ task: `Pass ${pass + 1}: iterate` }] });
      if (last && !last.includes("Not finished yet")) return "Wrapped up at 31%.";
      return { call: { ...(finish as { call: { name: string; args: object } }).call, args: { ...(finish as { call: { args: object } }).call.args, objectiveId } } };
    },
    orchestrator: ({ user, outputs }) => {
      const pass = Math.max(...[...user.matchAll(/Pass (\d+)/g)].map(([, n]) => Number(n))); // Earlier passes are quoted too.
      return outputs.length ? `Finished ${pass}` : report("partial", `pass ${pass} done`);
    },
  });
  assert.equal((await f.say(request)).text, "on it");
  await until("the wrap-up", () => f.posts.includes("Wrapped up at 31%."));
  assert.deepEqual(f.posts, ["Update 1", "Update 2", "Update 3", "Update 4", "Update 5", "Wrapped up at 31%."]);
  const [goal, ...others] = f.objectives();
  assert.equal(others.length, 0);
  assert.deepEqual([goal.status, goal.terminalOutcome, goal.iterationCount, goal.autoAttemptCount], ["achieved", "concluded", 5, 0]);
  assert.equal(goal.originalRequest, request, "the user's words are never rewritten");
  assert.deepEqual(goal.deliverables, ["tuned profile"]);
  const wakes = f.mouthSteps.filter((step) => isWake(step) && !step.outputs.length);
  assert.equal(wakes.length, 6);
  for (const { user, effort } of wakes) {
    assert.ok(user.includes(`Original request (verbatim):\n${request}`) && user.includes("- tuned profile"));
    assert.equal(effort, "low", "an ordinary completion does not raise the thinking level");
  }
  const refusals = f.mouthSteps.at(-1)!.outputs.filter((output) => output.includes("Not finished yet"));
  assert.equal(refusals.length, 1);
  assert.equal(f.daemon.db.countPendingInbox(), 0);
  for (const run of f.daemon.db.listObjectiveRuns(goal.objectiveId)) assert.equal(run.structuredReport?.outcome, "partial");
});

test("a director turn cannot stop silently: it is made to decide in the same turn, and one that still refuses is asked again", { timeout: 20_000 }, async (t) => {
  let decided = 0;
  const f = await fixture(t, {
    configure: (cfg) => { cfg.objectives.director.stallBackoffSec = 0.05; },
    mouth: (step) => {
      if (step.outputs.length) return step.user.startsWith("[Director]") ? "NO_REPLY" : "on it";
      if (step.user.startsWith("[Director] Do not stop yet")) {
        // First silent stop: decide when reminded. Second: ignore the reminder too.
        return decided++ ? "Still just a summary." : goals("continue", { objectiveId: /\((\w[\w-]+)\) is open/.exec(step.user)![1], assignments: [{ task: "Pass 2" }] });
      }
      if (!isWake(step)) return goals("start", { assignments: [{ task: "Pass 1" }] });
      if (step.user.includes("no decision was recorded")) return goals("finish", { objectiveId: goalId(step), summary: "Done after all" });
      return `Summary of ${/"outcome":"satisfied","summary":"(Pass \d)/.exec(step.user)![1]}.`;
    },
    orchestrator: ({ user, outputs }) => outputs.length ? "done" : report("satisfied", user.includes("Pass 2") ? "Pass 2" : "Pass 1"),
  });
  await f.say(request);
  await until("the second silent stop", () => f.posts.length === 2);
  assert.ok(f.daemon.db.hasPendingInboxForObjective(f.objectives()[0].objectiveId), "an undecided goal always has its next wake queued");
  await delay(60);
  f.daemon.tick();
  await until("the goal to close", () => f.objectives()[0]?.status === "achieved");
  await until("the inbox to drain", () => f.daemon.db.countPendingInbox() === 0);
  const [goal] = f.objectives();
  assert.equal(goal.iterationCount, 1);
  assert.equal(goal.terminalOutcome, "achieved");
  assert.equal(f.posts[0], "Summary of Pass 1.", "the reminder keeps the reply it interrupted");
  assert.equal(f.posts[1], "Summary of Pass 2.\n\nStill just a summary.");
  assert.equal(f.mouthSteps.filter(({ user, outputs }) => user.startsWith("[Director] Do not stop yet") && !outputs.length).length, 2,
    "maxDecisionReminders 1: one reminder per turn, then a durable stall");
});

test("a blocked report is challenged, not obeyed: the goal stays open and Mouth pivots at the director's thinking level", { timeout: 20_000 }, async (t) => {
  const statusAtWake: string[] = [];
  const f = await fixture(t, {
    mouth: (step) => {
      if (!isWake(step)) return step.outputs.length ? "on it" : goals("start", { objective: "Prove the airflow target", assignments: [{ task: "Pass 1" }] });
      if (step.outputs.length) return "Decided.";
      statusAtWake.push(f.objectives()[0].status);
      return step.user.includes("cannot prove without physical bench")
        ? goals("continue", { objectiveId: goalId(step), assignments: [{ task: "Pass 2: simulate it instead" }] })
        : goals("finish", { objectiveId: goalId(step), summary: "Proved in simulation" });
    },
    orchestrator: ({ user, outputs }) => outputs.length ? "Returning." : user.includes("simulate it instead") ? report("satisfied", "simulated")
      : report("blocked", "stuck", { blocker: "cannot prove without physical bench" }),
  });
  await f.say(request);
  await until("the goal to close", () => f.objectives()[0]?.status === "achieved");
  assert.deepEqual(statusAtWake, ["open", "open"]);
  const [challenge, completion] = f.mouthSteps.filter((step) => isWake(step) && !step.outputs.length);
  assert.match(challenge.user, /^\[Director: blocked challenge\][^]*Why is this blocked\? Is it real or BS\?/);
  assert.ok(challenge.user.includes(`Original request (verbatim):\n${request}`));
  assert.equal(challenge.effort, "high");
  assert.doesNotMatch(completion.user, /blocked challenge/);
  assert.equal(completion.effort, "low");
});

test("parallel assignments of one goal wake Mouth once when all end, and at once when one is blocked", { timeout: 20_000 }, async (t) => {
  let release!: () => void;
  const held = new Promise<void>((resolve) => { release = resolve; });
  const wakes: { user: string; runningSlow: boolean }[] = [];
  const running = () => f.daemon.db.listObjectiveRuns(f.objectives().at(-1)!.objectiveId).filter(({ status }) => status === "running").length;
  const f = await fixture(t, {
    mouth: (step) => {
      if (isWake(step)) {
        if (step.outputs.length) return "NO_REPLY";
        wakes.push({ user: step.user, runningSlow: running() > 0 });
        return running() ? "One track is stuck; the other is still going." : goals("finish", { objectiveId: goalId(step), summary: "Both tracks are in" });
      }
      if (step.outputs.length) return "on it";
      const kind = step.user.includes("second") ? "blocked" : "quick";
      return goals("start", { objective: `Survey ${kind}`, assignments: [{ task: `${kind} track` }, { task: `slow track beside ${kind}` }], joinMode: "all" });
    },
    orchestrator: async ({ user, outputs }) => {
      if (outputs.length) return "done";
      if (user.includes("slow track beside blocked")) await held;
      if (user.includes("slow track beside quick")) await delay(60);
      return user.includes("slow track") ? report("satisfied", "slow track in") : user.includes("blocked track") ? report("blocked", "no access")
        : report("satisfied", "quick track in");
    },
  });
  await f.say("first survey");
  await until("the first goal to close", () => f.objectives()[0]?.status === "achieved");
  assert.equal(wakes.length, 1);
  assert.match(wakes[0].user, /quick track in[^]*slow track in|slow track in[^]*quick track in/);
  const [first, second] = f.daemon.db.listObjectiveRuns(f.objectives()[0].objectiveId);
  assert.ok(first.assignmentGroupId && first.assignmentGroupId === second.assignmentGroupId);

  await f.say("second survey");
  await until("the blocked wake", () => wakes.length === 2);
  assert.equal(wakes[1].runningSlow, true);
  assert.match(wakes[1].user, /blocked challenge[^]*"stillRunning"/);
  release();
  await until("the second goal to close", () => f.objectives()[1]?.status === "achieved");
  assert.equal(wakes.length, 3);
});

test("a wait holds until its time, survives a restart, and only Mouth's own word ends the goal", { timeout: 20_000 }, async (t) => {
  const f = await fixture(t, {
    configure: (cfg) => { cfg.objectives.director.maxWaitSec = 3600; },
    mouth: (step) => {
      if (!isWake(step)) return step.outputs.length ? "on it" : goals("start", { assignments: [{ task: "Pass 1" }] });
      if (step.outputs.length) return "Decided.";
      return step.user.includes("A scheduled check is due: supplier reply") ? goals("cancel", { objectiveId: goalId(step), reason: "No answer" })
        : goals("wait", { objectiveId: goalId(step), reason: "supplier reply", until: new Date(Date.now() + 99 * HOUR).toISOString() });
    },
    orchestrator: ({ outputs }) => outputs.length ? "done" : report("partial", "asked the supplier"),
  });
  await f.say(request);
  await until("the wait", () => f.posts.length === 1);
  const [goal] = f.objectives();
  assert.deepEqual([goal.status, goal.blockerSummary], ["blocked", "supplier reply"]);
  const db = f.raw();
  const timer = db.prepare("SELECT due_at FROM inbox WHERE kind = 'timer' AND done_at IS NULL").get() as { due_at: number };
  assert.ok(Math.abs(timer.due_at - Date.now() - HOUR) < 60_000, "maxWaitSec bounds the wait");
  f.daemon.tick();
  assert.equal(f.daemon.subagents.pendingWakeCount, 0, "an approved wait is left alone");
  await f.daemon.stop();
  db.prepare("UPDATE inbox SET due_at = 1 WHERE kind = 'timer'").run();
  const restarted = await f.boot();
  await until("the timer wake", () => f.objectives(restarted.db)[0].status === "cancelled");
  assert.equal(f.objectives(restarted.db)[0].terminalOutcome, "cancelled");
});

test("a restart mid-pass wakes Mouth for the interrupted goal, then preserves the wait across another restart", { timeout: 20_000 }, async (t) => {
  const f = await fixture(t, {
    mouth: (step) => {
      if (!isWake(step)) return step.outputs.length ? "on it" : goals("start", { assignments: [{ task: "Pass 1" }] });
      return step.outputs.length ? "Picked it back up." : goals("wait", { objectiveId: goalId(step), reason: "the user's go-ahead" });
    },
    orchestrator: () => new Promise<ResponsesReply>(() => {}),
  });
  await f.say(request);
  await f.daemon.stop();
  const restarted = await f.boot();
  await until("the recovery wake", () => f.posts.includes("Picked it back up."));
  assert.equal(f.mouthSteps.filter((step) => isWake(step) && !step.outputs.length).length, 1);
  const [goal] = f.objectives(restarted.db);
  await restarted.stop();
  const again = await f.boot();
  assert.equal(again.db.getObjective(goal.objectiveId)?.status, "blocked");
  assert.equal(f.mouthSteps.filter((step) => isWake(step) && !step.outputs.length).length, 1);
});

test("chat turns never carry an objectives block; compaction pins the open goals once", { timeout: 20_000 }, async (t) => {
  const f = await fixture(t, {
    configure: (cfg) => { cfg.runtime.providers["codex-lb"].models![0].contextWindow = 50_000; },
    mouth: (step) => {
      if (isWake(step)) return step.outputs.length ? "NO_REPLY" : goals("wait", { objectiveId: goalId(step), reason: "the user's go-ahead" });
      if (step.user === request) return step.outputs.length ? "on it" : goals("start", { objective: "Tune the profile", assignments: [{ task: "Pass 1" }] });
      f.usage.inputTokens = step.user === "big probe" && !step.outputs.length ? 60_000 : 10;
      if (f.usage.inputTokens > 10) return { call: { name: "big_probe", args: {} } };
      return "Sure.";
    },
    orchestrator: ({ outputs }) => outputs.length ? "done" : report("partial", "first numbers"),
  });
  f.daemon.tools.register({ name: "big_probe", label: "Big probe", description: "Returns a lot of text.", parameters: { type: "object", properties: {} },
    async execute() { return { content: [{ type: "text", text: "probe-data ".repeat(400) }] }; } });
  const { sessionId } = await f.say(request);
  await until("the wait", () => f.objectives()[0]?.status === "blocked");
  await f.daemon.subagents.settleSession(sessionId);
  const progress = f.objectives()[0].lastProgressAt;
  for (let i = 0; i < 10; i++) await f.say(`small talk ${i}`);
  for (const { raw } of f.mouthSteps) assert.doesNotMatch(raw, /<open_objectives>|<situation>/);
  assert.equal(f.objectives()[0].lastProgressAt, progress, "chat is not progress");

  // Now the window is full: the compaction that follows summarizes the goal away, so it is pinned.
  const inMemory = SettingsManager.inMemory;
  t.mock.method(SettingsManager, "inMemory", (settings?: Parameters<typeof inMemory>[0]) =>
    inMemory({ ...settings, compaction: { enabled: true, reserveTokens: 128, keepRecentTokens: 40 } }));
  await f.say("big probe");
  await f.say("after compaction");
  const { raw } = f.mouthSteps.at(-1)!;
  assert.equal(raw.split("<open_objectives>").length - 1, 1);
  // Another thread of the same owner has no transcript of the goal: its first turn, and only that one, gets the list.
  for (const [index, prompt] of ["hello there", "and again"].entries()) {
    await f.say(prompt, { ...principal, channelId: "D-owner-2" });
    assert.equal(f.mouthSteps.at(-1)!.raw.split("<open_objectives>").length - 1, 1, `turn ${index + 1}`);
  }
  assert.ok(raw.includes(f.objectives()[0].objectiveId) && raw.includes("Cut the print time by 40%"));
});

test("standalone chat settles in director mode: the wake reaches the terminal and nothing is left pending", { timeout: 20_000 }, async (t) => {
  const replies: RunnerTurnResult[] = [];
  const f = await fixture(t, {
    options: { localOnly: true, onCliWake: (reply) => { replies.push(reply); } },
    configure: (cfg) => { cfg.subagents.cliOrchestration = true; },
    mouth: (step) => {
      if (!isWake(step)) return step.outputs.length ? "on it" : goals("start", { assignments: [{ task: "Pass 1" }] });
      return step.outputs.length ? "All done." : goals("finish", { objectiveId: goalId(step), summary: "Built" });
    },
    orchestrator: ({ outputs }) => outputs.length ? "done" : report("satisfied", "built"),
  });
  const { sessionId } = await f.say(request, { medium: "cli", chatType: "direct", userId: "U-owner" });
  await f.daemon.subagents.settleSession(sessionId);
  assert.deepEqual(replies.map(({ text }) => text), ["All done."]);
  assert.equal(f.objectives()[0].status, "achieved");
  assert.equal(f.daemon.subagents.pendingWakeCount, 0);
  assert.equal(f.daemon.db.countPendingInbox(), 0);
});

test("a wake whose post fails is redelivered from the outbox without another model turn, and never twice where that is unsafe", { timeout: 20_000 }, async (t) => {
  for (const idempotent of [true, false]) {
    const operations: (string | undefined)[] = [];
    const f = await fixture(t, {
      idempotent,
      deliver: (_target, _reply, operationId) => { if (operations.push(operationId) === 1) throw new Error("medium outage"); },
      mouth: (step) => {
        if (!isWake(step)) return step.outputs.length ? "on it" : goals("start", { assignments: [{ task: "Pass 1" }] });
        return step.outputs.length ? "Here is the result." : goals("finish", { objectiveId: goalId(step), summary: "Built" });
      },
      orchestrator: ({ outputs }) => outputs.length ? "done" : report("satisfied", "built"),
    });
    await f.say(request);
    const queued = () => f.daemon.db.listPendingDeliveries()[0];
    await until("the reply to be queued", () => queued() !== undefined);
    assert.equal(f.objectives()[0].status, "achieved", "the decision stands");
    assert.deepEqual([queued().medium, queued().target.channelId, queued().payload], [MEDIUM, "D-owner", { kind: "director_reply", text: "Here is the result." }]);
    const turns = f.mouthSteps.length;
    // The SDK contract: an ambiguous send is repeated only by a medium that dedupes on the operation ID.
    await until("the outbox to settle", () => queued().state === (idempotent ? "delivered" : "unknown"));
    if (!idempotent) assert.equal(queued().lastError, "outbound_unknown");
    assert.deepEqual(f.posts, idempotent ? ["Here is the result."] : []);
    assert.deepEqual(operations, Array(idempotent ? 2 : 1).fill(queued().operationId));
    assert.equal(f.mouthSteps.length, turns);
    await f.daemon.stop();
  }
});

test("a wait decided after an interrupted run is not cut short by the legacy interrupted-run recheck", { timeout: 20_000 }, async (t) => {
  const f = await fixture(t, {
    mouth: (step) => {
      if (!isWake(step)) return step.outputs.length ? "on it" : goals("start", { assignments: [{ task: "Pass 1" }] });
      return step.outputs.length ? "Waiting for you." : goals("wait", { objectiveId: goalId(step), reason: "the user's go-ahead" });
    },
    orchestrator: () => new Promise<ResponsesReply>(() => {}),
  });
  await f.say(request);
  await f.daemon.stop();
  const { db, ...daemon } = await f.boot().then((restarted) => ({ db: restarted.db, tick: (now: number) => restarted.tick(now), subagents: restarted.subagents }));
  await until("the recovery wake", () => f.posts.includes("Waiting for you.") && daemon.subagents.pendingWakeCount === 0);
  const [goal] = f.objectives(db);
  const [run] = db.listObjectiveRuns(goal.objectiveId);
  assert.deepEqual([run.status, run.resolution, goal.status, goal.nextCheckAt], ["interrupted", "resolved", "blocked", null]);
  daemon.tick(Date.now() + HOUR);
  assert.equal(daemon.subagents.pendingWakeCount, 0);
  assert.equal(db.countPendingInbox(), 1, "only the default maxWaitSec timer is left");
  assert.deepEqual(db.listDueInboxItems(Date.now() + 25 * HOUR).map(({ kind, dueAt }) => [kind, dueAt > Date.now() + 23 * HOUR]), [["timer", true]]);
  assert.equal(f.objectives(db)[0].status, "blocked");
});

test("a wake that fails before or while claiming backs off unclaimed, a past wait has a floor, and a wake's own goal quotes no user", { timeout: 20_000 }, async (t) => {
  let started = false;
  const f = await fixture(t, {
    mouth: (step) => {
      if (!isWake(step)) return step.outputs.length ? "on it" : goals("start", { assignments: [{ task: "Pass 1" }] });
      if (step.outputs.length === 0) return goals("wait", { objectiveId: goalId(step), reason: "a reply", until: "2020-01-01T00:00:00Z" });
      if (started) return "Decided.";
      started = true;
      return goals("start", { objective: "Follow-up goal" });
    },
    orchestrator: ({ outputs }) => outputs.length ? "done" : report("partial", "some progress"),
  });
  const from = Date.now();
  await f.say(request);
  await until("both goals to wait", () => f.objectives().length === 2 && f.objectives().every(({ status }) => status === "blocked")
    && f.daemon.subagents.pendingWakeCount === 0);
  const [goal, followUp] = f.objectives();
  assert.deepEqual([goal.originalRequest, followUp.originalRequest], [request, null]);
  const timers = f.daemon.db.listDueInboxItems(from + HOUR);
  assert.ok(timers.length === 2 && timers.every(({ dueAt }) => dueAt >= from + 10_000), "a past time waits the floor");

  const { db, engine } = f.daemon;
  const fail = () => { throw new Error("injected"); };
  for (const [name, breakIt] of [
    ["before", () => t.mock.method(engine, "runTurn", async () => fail(), { times: 1 })],
    ["claiming", () => t.mock.method(db, "updateObjective", fail, { times: 1 })],
  ] as const) {
    const now = Date.now();
    db.enqueueInboxItem({ conversationId: goal.originConversationId, kind: "alert", eventKey: name, objectiveId: goal.objectiveId, dueAt: now, now });
    const mocked = breakIt();
    f.daemon.tick();
    const item = () => db.listDueInboxItems(now + HOUR).find(({ eventKey }) => eventKey === name);
    await until(`the ${name} backoff`, () => (item()?.dueAt ?? 0) >= now + 300_000);
    assert.equal(mocked.mock.callCount(), 1);
    assert.equal(item()?.claimedAt, null);
    mocked.mock.restore();
    await until("an idle daemon", () => f.daemon.subagents.pendingWakeCount === 0);
  }
});

test("a sibling that ends while Mouth is deciding on another still gets its own wake", { timeout: 20_000 }, async (t) => {
  let release!: () => void;
  const held = new Promise<void>((resolve) => { release = resolve; });
  const wakes: string[] = [];
  const runs = () => f.daemon.db.listObjectiveRuns(f.objectives()[0].objectiveId);
  const f = await fixture(t, {
    mouth: async (step) => {
      if (!isWake(step)) return step.outputs.length ? "on it" : goals("start", { objective: "Survey", assignments: [{ task: "track A" }, { task: "track B" }], joinMode: "any" });
      if (step.outputs.length) return "NO_REPLY";
      wakes.push(step.user);
      if (wakes.length > 1) return runs().some(({ status }) => status === "running") ? "Noted." : goals("finish", { objectiveId: goalId(step), summary: "All in" });
      release();
      await until("track B to end mid-turn", () => runs().every(({ status }) => status === "completed"));
      return goals("continue", { objectiveId: goalId(step), assignments: [{ task: "pass 2" }] });
    },
    orchestrator: async ({ user, outputs }) => {
      if (outputs.length) return "done";
      if (user.includes("pass 2")) return report("satisfied", "pass 2 in");
      if (user.includes("track A")) return report("satisfied", "track A in");
      await held;
      return report("satisfied", "track B in");
    },
  });
  await f.say(request);
  await until("the goal to close", () => f.objectives()[0]?.status === "achieved");
  assert.match(wakes[0], /"summary":"track A in"/);
  assert.doesNotMatch(wakes[0], /"summary":"track B in"/);
  assert.equal(wakes.slice(1).filter((wake) => wake.includes('"summary":"track B in"')).length, 1);
  await until("the last turn", () => f.daemon.subagents.pendingWakeCount === 0);
  assert.deepEqual(runs().map(({ resolution }) => resolution), ["retried", "resolved", "resolved"], "a turn's own resolution is not overwritten");
});

test("continue takes `objective` as the pass, and maxIterations holds for every way to start one", { timeout: 20_000 }, async (t) => {
  const seen: string[] = [];
  const f = await fixture(t, {
    configure: (cfg) => { cfg.objectives.director.maxIterations = 3; cfg.objectives.director.stallBackoffSec = 0; },
    mouth: (step) => command(step) ?? "NO_REPLY",
    orchestrator: ({ user, outputs }) => {
      if (!outputs.length) seen.push(user);
      return outputs.length ? "done" : report("partial", "some progress");
    },
  });
  const settled = async () => { await until("the pass", () => f.daemon.db.countRunningChildRuns() === 0 && f.daemon.subagents.pendingWakeCount === 0); };
  const { sessionId } = await f.say(JSON.stringify({ action: "start", objective: "Tune the profile" }));
  await settled();
  const { objectiveId } = f.objectives()[0];
  await f.say(JSON.stringify({ action: "continue", objectiveId, objective: "Pivot: swap the nozzle" }));
  await settled();
  assert.match(seen[1], /Pivot: swap the nozzle/);
  assert.equal(f.objectives()[0].objective, "Tune the profile");
  await f.say(JSON.stringify({ action: "continue", objectiveId, assignments: [{ task: "left" }, { task: "right" }] }));
  await settled();
  assert.equal(f.objectives()[0].iterationCount, 2, "parallel assignments are one pass");
  await f.say(JSON.stringify({ action: "continue", objectiveId }));
  assert.match(f.mouthSteps.at(-1)!.outputs[0], /already used its 3 passes/);
  // What the retired spawn_orchestrator({ objectiveId }) alias reaches.
  assert.throws(() => f.daemon.subagents.spawn({ parentSessionId: sessionId, principal, isOrchestrator: true, objectiveId }), /already used its 3 passes/);
  assert.equal(seen.length, 4);
});

test("a moved deadline replaces its alarm, and a goal closed before its deadline is armed again when it continues", { timeout: 20_000 }, async (t) => {
  const f = await fixture(t, {
    mouth: (step) => command(step) ?? (step.outputs.length ? "Time is up." : step.user.includes("The deadline has passed")
      ? goals("wait", { objectiveId: goalId(step), reason: "the user's go-ahead" }) : "NO_REPLY"),
    orchestrator: ({ outputs }) => outputs.length ? "done" : report("partial", "some progress"),
    configure: (cfg) => { cfg.objectives.director.stallBackoffSec = 0; },
  });
  const db = f.raw();
  const alarms = () => db.prepare("SELECT due_at FROM inbox WHERE event_key GLOB 'deadline:*' AND done_at IS NULL").all().map((row) => Number(row.due_at));
  const settled = () => until("the pass", () => f.daemon.db.countRunningChildRuns() === 0 && f.daemon.subagents.pendingWakeCount === 0);
  const late = Date.now() + 10 * HOUR;
  await f.say(JSON.stringify({ action: "start", objective: "Tune the profile", deadline: late }));
  await settled();
  const { objectiveId } = f.objectives()[0];
  assert.deepEqual(alarms(), [late]);
  await createObjectivesOperatorApi({ db: f.daemon.db, sweep: async () => {} }).close(objectiveId, { status: "parked" });
  assert.deepEqual(alarms(), []);
  await f.say(JSON.stringify({ action: "update", objectiveId, unpark: true }));
  assert.deepEqual(alarms(), [late], "unparking restores the future alarm");
  await f.say(JSON.stringify({ action: "finish", objectiveId, summary: "Good enough" }));
  assert.deepEqual(alarms(), []);
  await f.say(JSON.stringify({ action: "continue", objectiveId }));
  await settled();
  assert.deepEqual(alarms(), [late], "the same deadline is armed again");

  const soon = Date.now() + 50;
  await f.say(JSON.stringify({ action: "amend", objectiveId, deadline: soon }));
  assert.deepEqual(alarms(), [soon]);
  await until("the deadline", () => Date.now() > soon);
  f.daemon.tick();
  await until("the deadline wake", () => f.posts.includes("Time is up."));
  await f.say(JSON.stringify({ action: "continue", objectiveId }));
  await settled();
  assert.equal(db.prepare("SELECT COUNT(*) AS n FROM inbox WHERE event_key GLOB 'deadline:*' AND due_at = ?").get(soon)!.n, 1, "a fired deadline is not armed again");

  const now = Date.now();
  f.daemon.db.enqueueInboxItem({ conversationId: f.objectives()[0].originConversationId, kind: "alert", eventKey: "pending", objectiveId, dueAt: now + 99 * HOUR, now });
  f.daemon.db.pruneStorage({ ...f.cfg.storage, ephemeralSessionRetentionDays: 0 }, { now: now + (f.cfg.storage.cronRunsRetentionDays + 1) * 24 * HOUR });
  assert.deepEqual(db.prepare("SELECT event_key FROM inbox").all().map((row) => row.event_key), ["pending"], "retention drops handled items only");
});

test("an undecided goal is asked about ever more rarely, and not at all with stallBackoffSec 0", { timeout: 20_000 }, async (t) => {
  const f = await fixture(t, {
    configure: (cfg) => { Object.assign(cfg.objectives.director, { stallBackoffSec: 0.04, maxDecisionReminders: 0 }); },
    mouth: (step) => command(step) ?? "NO_REPLY",
    orchestrator: ({ outputs }) => outputs.length ? "done" : report("partial", "some progress"),
  });
  const db = f.raw();
  const stalls = () => db.prepare("SELECT due_at - created_at AS delay, done_at FROM inbox WHERE kind = 'stall' ORDER BY id").all() as { delay: number; done_at: number | null }[];
  await f.say(JSON.stringify({ action: "start", objective: "Tune the profile" }));
  for (const count of [1, 2, 3]) {
    await until(`stall ${count}`, () => { f.daemon.tick(); return stalls().length === count; });
  }
  assert.deepEqual(stalls().map(({ delay: ms }) => ms), [40, 80, 160]);
  const reminders = f.mouthSteps.filter(({ user }) => user.startsWith("[Director] Do not stop yet")).length;
  assert.equal(reminders, 3, "unlimited reminders end once one changes nothing");
  f.cfg.objectives.director.stallBackoffSec = 0;
  await until("the last stall", () => { f.daemon.tick(); return stalls().every(({ done_at }) => done_at !== null) && f.daemon.subagents.pendingWakeCount === 0; });
  f.daemon.tick();
  assert.equal(stalls().length, 3);
});

test("a goal's wake answers in its own conversation, and maintenance strands no claim", { timeout: 20_000 }, async (t) => {
  const channels: (string | undefined)[] = [];
  const f = await fixture(t, {
    deliver: ({ channelId }) => { channels.push(channelId); },
    mouth: (step) => command(step) ?? (step.outputs.length ? "Decided." : goals("wait", { objectiveId: goalId(step), reason: "the user's go-ahead" })),
    orchestrator: ({ outputs }) => outputs.length ? "done" : report("partial", "some progress"),
  });
  const team: Principal = { ...principal, channelId: "C-team", chatType: "channel" };
  await f.say(JSON.stringify({ action: "start", objective: "Tune the profile" }), team);
  await until("the first wake", () => channels.length === 1);
  const { objectiveId, originConversationId: conversationId } = f.objectives()[0];
  await f.say(JSON.stringify({ action: "continue", objectiveId, assignments: [{ task: "private pass" }] }));
  await until("the wake of the pass started in the DM", () => channels.length === 2);
  await until("an idle daemon", () => f.daemon.subagents.pendingWakeCount === 0);

  const now = Date.now();
  assert.ok(f.daemon.db.enqueueInboxItem({ conversationId, kind: "alert", eventKey: "stale", objectiveId, dueAt: now, now }));
  assert.equal(f.daemon.db.claimDueInboxForConversation(conversationId, now).length, 1);
  f.daemon.tick();
  assert.equal(f.daemon.subagents.pendingWakeCount, 0, "a claimed item is not due");
  assert.equal(f.daemon.quiesce({ leaseMs: 0, leaseToken: "maintenance" }).ok, true);
  f.daemon.unquiesce({ leaseToken: "maintenance" });
  await until("the released item's wake", () => channels.length === 3);
  assert.deepEqual(channels, ["C-team", "D-owner", "C-team"]);

  await f.say(JSON.stringify({ action: "inspect", objectiveId }), team);
  const inspected = f.mouthSteps.at(-1)!.outputs[0];
  assert.match(inspected, /"runs"/);
  assert.doesNotMatch(inspected, /private pass/, "an attempt started in a DM stays out of a shared channel");
});

test("pre-tool Mouth update survives a post-tool NO_REPLY, relative durations parse, and start preserves title", { timeout: 20_000 }, async (t) => {
  let wakeCount = 0;
  const f = await fixture(t, {
    mouth: (step) => {
      const cmd = command(step);
      if (cmd) return cmd;
      if (isWake(step)) {
        if (!step.outputs.length) {
          wakeCount++;
          return wakeCount === 1
            ? { text: "First pass: geared inrunner won, kicking off red team.", call: { name: "objectives", args: { action: "continue", objectiveId: goalId(step), assignments: [{ label: "Red team", task: "Verify geared inrunner" }] } } }
            : { text: "Red team done; waiting 30m for review.", call: { name: "objectives", args: { action: "wait", objectiveId: goalId(step), reason: "awaiting review", until: "30m" } } };
        }
        return "NO_REPLY";
      }
      return "ok";
    },
    orchestrator: ({ outputs }) => outputs.length ? "done" : report("satisfied", "pass verified"),
  });
  const before = Date.now();
  await f.say(JSON.stringify({
    action: "start",
    title: "Three-hour first-principles servo sprint",
    objective: "Beat commercial servos 2x under $30",
    continueUntil: "3h",
    deadline: "3h",
    assignments: [
      { label: "A: cable drive", task: "Model cable drive" },
      { label: "B: cycloid", task: "Model cycloid" },
    ],
  }));
  await until("both pre-tool updates delivered despite NO_REPLY", () => f.posts.length >= 2);
  await until("idle", () => f.daemon.subagents.pendingWakeCount === 0);
  const [goal] = f.objectives();
  assert.equal(goal.title, "Three-hour first-principles servo sprint", "explicit title survives multi-assignment start");
  assert.ok(goal.continueUntil !== null && goal.continueUntil >= before + 3 * HOUR - 5_000 && goal.continueUntil <= Date.now() + 3 * HOUR + 5_000, "relative continueUntil 3h parses");
  assert.ok(goal.deadlineAt !== null && goal.deadlineAt >= before + 3 * HOUR - 5_000, "relative deadline 3h parses");
  assert.equal(goal.status, "blocked", "relative wait 30m succeeded");
  assert.deepEqual(f.posts, [
    "First pass: geared inrunner won, kicking off red team.",
    "Red team done; waiting 30m for review.",
  ]);
});

test("a definite first rejection retries the durable Director reply on a non-idempotent medium", async t => {
  const attempts: string[] = [];
  const f = await fixture(t, {
    deliver: (_target, _text, id) => {
      const delivery = f.daemon.db.getPendingDelivery(id!)!;
      attempts.push(`${delivery.state}:${delivery.operationId}`);
      if (attempts.length === 1) throw Object.assign(new Error("429"), { definiteNotDelivered: true });
    },
    mouth: step => command(step) ?? (step.outputs.length ? "Built." : goals("finish", { objectiveId: goalId(step), summary: "Built" })),
    orchestrator: ({ outputs }) => outputs.length ? "done" : report("satisfied", "Built"),
  });
  const statuses: string[] = [];
  const record = f.daemon.db.recordOutboundIntent.bind(f.daemon.db);
  t.mock.method(f.daemon.db, "recordOutboundIntent", (intent: Parameters<typeof record>[0]) => {
    if (intent.operationId.startsWith("wake:")) statuses.push(intent.status);
    record(intent);
  });
  await f.say(JSON.stringify({ action: "start", objective: "Build it" }));
  await until("successful retry", () => f.daemon.db.listPendingDeliveries()[0]?.state === "delivered");
  const [row] = f.daemon.db.listPendingDeliveries();
  assert.deepEqual(attempts, Array(2).fill(`delivering:${row.operationId}`));
  assert.deepEqual(statuses, ["in_flight", "failed", "in_flight", "committed"]);
  assert.deepEqual(f.posts, ["Built."]);
  assert.deepEqual(f.daemon.transcripts.listOutboundIntents({ operationId: row.operationId }).map(i => i.intentId), [row.operationId]);
});

test("Director recovers only the latest decision update and respects nested message receipts", { timeout: 20_000 }, async t => {
  const update = "The prototype works. I’m checking durability.";
  const actions: unknown[] = [];
  let pass = 0;
  const f = await fixture(t, {
    configure: cfg => { cfg.runtime.codemode.mode = "on"; },
    mouth: step => {
      if (step.user.includes("Internal alert about a running background worker")) {
        return step.outputs.length ? "NO_REPLY" : { text: "Private alert", call: { name: "objectives", args: { action: "list" } } };
      }
      if (!isWake(step)) return command(step) ?? "ok";
      if (!step.outputs.length) pass++;
      if (step.outputs.length) {
        if (pass === 3 && step.outputs.length === 1) return goals("continue", { objectiveId: goalId(step), objective: "Final check" });
        return "NO_REPLY";
      }
      const decision = pass === 4 ? { action: "wait", reason: "Approval" } : { action: "continue", objective: "Check durability" };
      const message = pass === 2 ? 'await tools.message({ action: "send" });' : pass === 4 ? 'await tools.message({ action: "read" });' : "";
      const code = pass === 3 ? "return await tools.objectives({ action: 'list' });"
        : `${message} return await tools.objectives(${JSON.stringify({ ...decision, objectiveId: goalId(step) })});`;
      return { text: [update, "Already sent", "Checking reports", "Waiting for approval."][pass - 1],
        phase: "commentary", call: { name: "codemode", args: { code } } };
    },
    orchestrator: ({ outputs }) => outputs.length ? "done" : report("partial", "Checked"),
  });
  const { daemon } = f;
  daemon.tools.register({ name: "message", label: "Message", description: "Read or send",
    parameters: { type: "object", properties: { action: { type: "string" } } },
    async execute({ action }, { sessionId, runId }) {
      actions.push(action);
      if (action === "send") daemon.db.recordOutboundIntent({ operationId: "nested", sessionId, runId, medium: MEDIUM,
        target: { channelId: "D-owner" }, status: "committed", platformReceipt: { action: "send", hasText: true, messageId: "sent" } });
      return { content: [{ type: "text", text: "ok" }] };
    } });
  const { sessionId } = await f.say(JSON.stringify({ action: "start", objective: "Build it", deadline: "2h", continueUntil: "1h" }));
  await until("four decisions", () => f.objectives()[0]?.status === "blocked" && !daemon.subagents.pendingWakeCount);
  assert.deepEqual(actions, ["send", "read"]);
  assert.deepEqual(f.posts, [update, "Waiting for approval."]);
  const facts = JSON.parse(f.mouthSteps.find(isWake)!.user.split(/## Goal [^\n]+\n/)[1].split("\n")[0]);
  assert.ok(Number.isFinite(Date.parse(facts.now)));
  assert.deepEqual([facts.continueUntilRemainingMin, facts.deadlineRemainingMin], [60, 120]);
  const rows = daemon.db.listPendingDeliveries();
  assert.deepEqual(rows.map(row => row.state), ["delivered", "delivered"]);
  const events = daemon.transcripts.readActiveBranch(sessionId)!.events.filter(event => event.kind === "assistant" && event.runId === rows[0].runId);
  assert.deepEqual(events.filter(e => !e.visibility.isHidden).map(e => e.visibility.display), [update]);
  const hidden = events.filter(e => e.visibility.isHidden);
  assert.ok(hidden.some(e => JSON.stringify(e.payload).includes("commentary")));
  assert.ok(hidden.some(e => e.payload.text === "NO_REPLY"));

  const wakes = new ParentWakes({ cfg: f.cfg, db: daemon.db, engine: daemon.engine, parentTurnOptions: () => undefined,
    deliver: async (_medium, _target, text) => { f.posts.push(text); return {}; } });
  wakes.scheduleAlert(daemon.db.listObjectiveRuns(f.objectives()[0].objectiveId)[0], "Review the worker", principal);
  await Promise.all(wakes.pendingWakes());
  assert.ok(f.mouthSteps.some(step => step.user.includes("Internal alert") && step.outputs.length));
  assert.deepEqual(f.posts, [update, "Waiting for approval."]);
});
