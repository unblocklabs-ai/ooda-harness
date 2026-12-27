import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { OodaRunner, Principal, RunnerTurnRequest, RunnerTurnResult, ToolCallContext, WakeContext } from "@unblocklabs/ooda-sdk";
import { Check } from "typebox/value";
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

type Respond = (req: RunnerTurnRequest) => string | Partial<RunnerTurnResult> | Promise<string | Partial<RunnerTurnResult>>;

async function fixture(t: TestContext, configure?: (cfg: ReturnType<typeof defaultConfig>) => void) {
  const workspace = await mkdtemp(join(tmpdir(), "ooda-v031-a-"));
  const cfg = defaultConfig();
  cfg.agent.workspace = cfg.agent.stateDir = workspace;
  cfg.agent.skillsDirs = [];
  cfg.agent.bootstrapFiles = [];
  cfg.api.enabled = cfg.cron.enabled = false;
  cfg.runtime.backend = "fixture";
  cfg.permissions.admin = ["slack:TTEST:UOWNER"];
  cfg.identities = { files: [] };
  configure?.(cfg);
  const daemon = new OodaDaemon(cfg);
  t.after(async () => {
    await daemon.stop();
    await rm(workspace, { recursive: true, force: true });
  });
  const requests: RunnerTurnRequest[] = [];
  const steers: [string, string][] = [];
  let respond: Respond = () => "ok";
  const runner: OodaRunner = {
    id: "fixture", capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: true,
      supportsImages: false, enforcesHarnessToolList: true },
    async runTurn(req) {
      requests.push(req);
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
  const parent = daemon.db.ensureSession({ sessionKey: "parent", lane: "user", principal: owner });
  const ctx = (sessionId = parent.sessionId, lane: ToolCallContext["lane"] = "user"): ToolCallContext => {
    const session = daemon.db.getSessionById(sessionId)!;
    return { sessionId, sessionKey: session.sessionKey, conversationId: session.conversationId, runId: `call:${sessionId}`,
      agentId: cfg.agent.id, workspace, lane, principal: lane === "subagent" ? { ...owner, medium: "subagent" } : owner };
  };
  const spawnWorker = (task: string, label = task) =>
    daemon.subagents.spawn({ parentSessionId: parent.sessionId, principal: owner, task, label, profile: "worker", wakeOnComplete: false });
  return { cfg, daemon, requests, steers, parent, ctx, spawnWorker, setResponse: (next: Respond) => { respond = next; } };
}

const toolsOf = (requests: RunnerTurnRequest[], match: (req: RunnerTurnRequest) => boolean) =>
  requests.find(match)?.allowedToolNames ?? [];

// --- 1. Declarative tool availability --------------------------------------------------------------------------

test("isAvailable withholds a tool from declarations, tool hints, and dispatch through one shared gate", async (t) => {
  const f = await fixture(t);
  let applicable = false;
  let effects = 0;
  f.daemon.tools.register({
    name: "gated_probe", label: "Gated", description: "Only useful sometimes", parameters: { type: "object", properties: {} },
    isAvailable: ({ lane, sessionId }) => applicable && lane === "user" && sessionId === f.parent.sessionId,
    async execute() { effects++; return { content: [{ type: "text", text: "ran" }] }; },
  });
  const hinted: (readonly string[] | undefined)[] = [];
  f.daemon.engine.registerWakeContributor({ id: "capture-tools", async contribute(ctx: WakeContext) {
    hinted.push(ctx.allowedToolNames);
    return null;
  } });
  let denied: unknown;
  f.setResponse(async (req) => {
    if (req.prompt === "try it") denied = await f.daemon.engine.executeTool("gated_probe", {}, req).catch((err: unknown) => err);
    return "done";
  });
  await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "try it" });
  assert.ok(!f.requests[0].allowedToolNames?.includes("gated_probe"), "never declared to the model or codemode");
  assert.ok(!hinted[0]?.includes("gated_probe"), "never in the tool whisperer's candidate pool");
  assert.match(String(denied), /not available/);
  assert.equal(effects, 0);
  // The registry's fallback pool (no turn grant) uses the same gate.
  const availability = { agentId: f.cfg.agent.id, sessionId: f.parent.sessionId, sessionKey: "parent", conversationId: f.parent.conversationId,
    lane: "user" as const, principal: owner };
  assert.ok(!f.daemon.tools.available(owner, undefined, availability).includes("gated_probe"));
  applicable = true;
  assert.ok(f.daemon.tools.available(owner, undefined, availability).includes("gated_probe"));
  await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "again" });
  assert.ok(f.requests[1].allowedToolNames?.includes("gated_probe"));
  assert.ok(hinted[1]?.includes("gated_probe"));
});

test("objectives and report_outcome are withheld unless objectives are enabled (report_outcome only in a child, which reads goals)", async (t) => {
  const f = await fixture(t);
  f.cfg.objectives.enabled = false;
  await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "disabled" });
  const disabledChild = f.daemon.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: owner, task: "disabled child",
    isOrchestrator: true, profile: "orchestrator", fork: false, wakeOnComplete: false });
  await waitForChild(f.daemon.subagents, disabledChild.runId);
  const mainOff = toolsOf(f.requests, ({ prompt }) => prompt === "disabled");
  const childOff = toolsOf(f.requests, ({ lane, prompt }) => lane === "subagent" && prompt.includes("disabled child"));
  assert.ok(mainOff.length && childOff.length);
  assert.ok(!mainOff.includes("objectives") && !mainOff.includes("report_outcome"));
  assert.ok(!childOff.includes("report_outcome") && !childOff.includes("objectives"));
  // The orchestrator prompt never tells a child to call a tool it does not have.
  const offPrompt = f.requests.find(({ lane }) => lane === "subagent")!.systemPrompt;
  assert.match(offPrompt, /OODA Loop Orchestrator/);
  assert.doesNotMatch(offPrompt, /report_outcome/);

  f.cfg.objectives.enabled = true;
  await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "enabled" });
  const enabledChild = f.daemon.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: owner, task: "enabled child",
    isOrchestrator: true, profile: "orchestrator", fork: false, wakeOnComplete: false });
  await waitForChild(f.daemon.subagents, enabledChild.runId);
  const mainOn = toolsOf(f.requests, ({ prompt }) => prompt === "enabled");
  const childReq = f.requests.find(({ lane, prompt }) => lane === "subagent" && prompt.includes("enabled child"))!;
  assert.ok(mainOn.includes("objectives") && !mainOn.includes("report_outcome"));
  assert.ok(childReq.allowedToolNames?.includes("report_outcome") && childReq.allowedToolNames.includes("objectives"));
  assert.match(childReq.systemPrompt, /Optional reporting[^]*report\(\{ kind: "result", outcome, summary \}\) records the outcome[^]*objectives\(\{ action: "inspect", objectiveId \}\) reads the goal/);
});

test("report_progress is withheld on non-subagent lanes and exposed on subagent turns", async (t) => {
  const f = await fixture(t);
  for (const lane of ["user", "cli", "cron", "heartbeat"] as const) {
    await f.daemon.engine.runTurn({ sessionKey: `root:${lane}`, lane, principal: owner, prompt: `root-${lane}` });
    assert.ok(!toolsOf(f.requests, ({ prompt }) => prompt === `root-${lane}`).includes("report_progress"),
      `report_progress must be hidden on ${lane} lane`);
  }
  const child = f.daemon.subagents.spawn({ parentSessionId: f.parent.sessionId, principal: owner, task: "child-progress",
    isOrchestrator: false, profile: "worker", fork: false, wakeOnComplete: false });
  await waitForChild(f.daemon.subagents, child.runId);
  assert.ok(toolsOf(f.requests, ({ lane, prompt }) => lane === "subagent" && prompt === "child-progress").includes("report_progress"));
});

test("a leaf worker gets sessions_send only with a live sibling, and its ancestor-send error matches objectives", async (t) => {
  const f = await fixture(t);
  const hold = gate();
  f.setResponse(async (req) => { if (req.lane === "subagent") await hold.done; return "done"; });
  const alone = f.spawnWorker("alone");
  while (!f.requests.some(({ prompt }) => prompt === "alone")) await new Promise((resolve) => setImmediate(resolve));
  hold.release();
  await waitForChild(f.daemon.subagents, alone.runId);
  assert.ok(!toolsOf(f.requests, ({ prompt }) => prompt === "alone").includes("sessions_send"), "no peers to message");

  const pair = gate();
  f.setResponse(async (req) => { if (req.lane === "subagent") await pair.done; return "done"; });
  const [a, b] = [f.spawnWorker("sibling a"), f.spawnWorker("sibling b")];
  while (f.requests.filter(({ prompt }) => prompt.startsWith("sibling")).length < 2) await new Promise((resolve) => setImmediate(resolve));
  for (const prompt of ["sibling a", "sibling b"]) assert.ok(toolsOf(f.requests, (req) => req.prompt === prompt).includes("sessions_send"), prompt);

  // Messaging an ancestor is refused; the hint names a reporting tool only while objectives are enabled.
  const send = () => f.daemon.tools.execute("sessions_send", { sessionId: f.parent.sessionId, text: "ghost" }, f.ctx(a.childSessionId, "subagent"));
  f.cfg.objectives.enabled = false;
  const off = JSON.stringify((await send()).content);
  assert.match(off, /Do not use sessions_send to message a parent or ancestor session/);
  assert.doesNotMatch(off, /report_outcome/);
  f.cfg.objectives.enabled = true;
  assert.match(JSON.stringify((await send()).content), /\(or call report\)/);
  pair.release();
  await Promise.all([a, b].map(({ runId }) => waitForChild(f.daemon.subagents, runId)));
});

// --- 2. Append-only subagent updates (harness side; Pi persistence is covered in runners.test.ts) -----------------

const tick = () => new Promise((resolve) => setImmediate(resolve));

test("an active parent gets each terminal update once, append-only; routine progress and quiet turns add nothing", async (t) => {
  const f = await fixture(t);
  f.cfg.subagents.statusPreviewChars = 40;
  const hold = gate();
  const runs: Record<string, string> = {};
  f.setResponse(async ({ lane, prompt }) => {
    if (lane === "subagent") {
      await hold.done;
      return prompt === "short" ? "Short answer." : `Long answer ${"x".repeat(200)}`;
    }
    if (prompt !== "go") return "quiet";
    const short = f.spawnWorker("short", "short task");
    const long = f.spawnWorker("long", "long task");
    Object.assign(runs, { short: short.runId, long: long.runId });
    f.daemon.subagents.reportProgress(short.childSessionId, "build", "compiling");
    assert.equal(f.daemon.subagents.listStatus(f.parent.sessionId).children.find(({ runId }) => runId === short.runId)?.progressNote, "compiling");
    hold.release();
    await Promise.all([short, long].map(({ runId }) => waitForChild(f.daemon.subagents, runId)));
    await tick();
    return "done";
  });
  await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "go" });
  const updates = f.steers.filter(([id]) => id === f.parent.sessionId).map(([, text]) => text);
  assert.equal(updates.length, 2, updates.join("\n---\n"));
  // A short result is shown in full; a long one points to wait for the rest. Receipts precede the prose.
  assert.ok(updates.some((text) => new RegExp(`^\\[Subagent update — completed\\]\\n- ${runs.short} "short task" completed \\d+s:\\n  TrustedReceipt: [^\\n]+\\n  "Short answer\\."$`).test(text)), updates.join("\n---\n"));
  assert.ok(updates.some((text) => new RegExp(`^\\[Subagent update — completed\\]\\n- ${runs.long} "long task" completed \\d+s:\\n  TrustedReceipt: [^\\n]+\\n  "Long answer x+…" — truncated; subagents\\(\\{ action: "wait" \\}\\) returns the full result$`).test(text)), updates.join("\n---\n"));
  await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "again" });
  assert.equal(f.steers.length, 2, "quiet turns add nothing");
  // Uncollected results still reach an explicit wait in full.
  const waited = await f.daemon.tools.execute("subagents", { action: "wait" }, f.ctx());
  assert.equal((waited.structuredContent?.completed as unknown[]).length, 2);
});

test("a parent parked in wait gets no duplicate update; an idle parent without wakeOnComplete is never woken", async (t) => {
  const f = await fixture(t);
  const parked = () => (f.daemon.subagents as unknown as { subscribers: Map<string, unknown> }).subscribers.size > 0;
  f.setResponse(async (req) => {
    if (req.lane === "subagent") {
      if (req.prompt === "waited") {
        while (!parked()) await tick();
        f.daemon.subagents.reportProgress(req.sessionId, "build", "compiling");
      }
      return `${req.prompt} done`;
    }
    const child = f.spawnWorker("waited");
    const waited = await f.daemon.engine.executeTool("subagents", { action: "wait", runIds: [child.runId] }, { runId: req.runId, toolCallId: "wait-1" });
    return JSON.stringify(waited.structuredContent);
  });
  const { text } = await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt: "go" });
  assert.equal(JSON.parse(text).completed[0].resultText, "waited done");
  assert.deepEqual(f.steers, [], "wait returned the result; no steered progress or completion");
  const parentTurns = f.requests.filter(({ lane }) => lane === "user").length;
  const idle = f.spawnWorker("idle");
  await waitForChild(f.daemon.subagents, idle.runId);
  await f.daemon.subagents.settleSession(f.parent.sessionId);
  assert.deepEqual(f.steers, []);
  assert.equal(f.requests.filter(({ lane }) => lane === "user").length, parentTurns, "no wake");
});

// --- 4. Zombie wakes ----------------------------------------------------------------------------------------------

test("mid-run subagents reject queued prompts pointing to steer, and finished subagents reject prompts", async (t) => {
  const f = await fixture(t);
  const hold = gate();
  f.setResponse(async ({ lane }) => { if (lane === "subagent") await hold.done; return "worker done"; });
  const target = f.spawnWorker("long job");
  const sibling = f.spawnWorker("sibling job");
  while (!f.daemon.engine.isRunning(target.childSessionId)) await new Promise((resolve) => setImmediate(resolve));
  const midRun = await f.daemon.tools.execute("sessions_send", { sessionId: target.childSessionId, text: "late sibling note" },
    f.ctx(sibling.childSessionId, "subagent"));
  assert.equal(midRun.isError, true, JSON.stringify(midRun.content));
  assert.match(JSON.stringify(midRun.content), /Subagent is mid-run; use mode=steer/);
  hold.release();
  await Promise.all([target, sibling].map(({ runId }) => waitForChild(f.daemon.subagents, runId)));
  await f.daemon.subagents.settleSession(f.parent.sessionId);
  for (let i = 0; i < 5; i++) await new Promise((resolve) => setImmediate(resolve));
  assert.ok(!f.requests.some(({ prompt }) => prompt === "late sibling note"), "no zombie turn in the finished worker");
  assert.equal(f.daemon.db.getChildRunBySession(target.childSessionId)?.status, "completed");
  assert.equal(f.daemon.subagents.acceptsQueuedPrompt(target.childSessionId), false);

  const rejected = await f.daemon.tools.execute("sessions_send", { sessionId: target.childSessionId, text: "too late" }, f.ctx());
  assert.equal(rejected.isError, true);
  assert.match(JSON.stringify(rejected.content), /Subagent run already completed/);
  // Ordinary sessions still queue normally.
  const other = f.daemon.db.ensureSession({ sessionKey: "other", lane: "user", principal: owner });
  const main = await f.daemon.tools.execute("sessions_send", { sessionId: other.sessionId, text: "main follow-up" }, f.ctx());
  assert.equal(main.isError, undefined, JSON.stringify(main.content));
});

// --- 5. subagents list shows short finished results in full -------------------------------------------------------

test("subagents list returns short finished results in full by default (statusPreviewChars 2000; 0 = unlimited)", async (t) => {
  const f = await fixture(t);
  assert.equal(f.cfg.subagents.statusPreviewChars, 2000);
  const answer = `Result ${"y".repeat(1500)}`;
  f.setResponse(() => answer);
  const child = f.spawnWorker("report");
  await waitForChild(f.daemon.subagents, child.runId);
  const list = await f.daemon.tools.execute("subagents", { action: "list" }, f.ctx());
  const [row] = list.structuredContent?.children as { resultText: string; truncated?: true }[];
  assert.equal(row.resultText, answer);
  assert.equal(row.truncated, undefined);
});

// --- 6. Compact sessions_history ----------------------------------------------------------------------------------

test("sessions_history returns compact deduplicated entries by default and raw rows with includeRaw", async (t) => {
  const f = await fixture(t);
  const prompt = `Please check ${"z".repeat(3000)} END`;
  f.setResponse(() => ({ text: "All checked.", toolCalls: [
    { toolCallId: "c1", toolName: "lookup", args: { key: "alpha" }, resultText: "alpha=1", isError: false, durationMs: 1 },
    { toolCallId: "c2", toolName: "lookup", args: { key: "beta" }, resultText: "boom", isError: true, durationMs: 1 },
  ] }));
  await f.daemon.engine.runTurn({ sessionKey: "parent", lane: "user", principal: owner, prompt });
  const history = async (args: Record<string, unknown>) =>
    (await f.daemon.tools.execute("sessions_history", { sessionId: f.parent.sessionId, ...args }, f.ctx())).details;
  const { entries } = await history({ maxEntryChars: 0 }) as { entries: Record<string, unknown>[] };
  assert.deepEqual(entries.map(({ role }) => role), ["user", "tool_call", "tool_result", "tool_call", "tool_result", "assistant"]);
  for (const entry of entries) {
    assert.deepEqual(Object.keys(entry).filter((key) => !["seq", "role", "ts", "toolName", "isError", "text"].includes(key)), []);
    assert.equal(typeof entry.seq, "number");
    assert.equal(typeof entry.ts, "number");
  }
  const [user, call, result, , failed, assistant] = entries;
  assert.equal(user.text, prompt);
  assert.equal(JSON.stringify(entries).split("Please check").length, 2, "the prompt text appears once");
  assert.deepEqual([call.toolName, call.text], ["lookup", '{"key":"alpha"}']);
  assert.deepEqual([result.toolName, result.text, result.isError], ["lookup", "alpha=1", undefined]);
  assert.deepEqual([failed.text, failed.isError], ["boom", true]);
  assert.equal(assistant.text, "All checked.");
  // maxEntryChars clips the one text field, head and tail.
  const bounded = (await history({ maxEntryChars: 600 }) as { entries: Record<string, unknown>[] }).entries[0];
  assert.ok(JSON.stringify(bounded).length <= 600, String(JSON.stringify(bounded).length));
  assert.match(String(bounded.text), /^Please check z+\n…\[truncated \d+ chars; pass maxEntryChars: 0 for full\]…\nz* END$/);
  // A small cap still shows what the entry says, never just a marker.
  const small = await history({ maxEntryChars: 120 }) as { entries: Record<string, unknown>[] };
  assert.match(String(small.entries[0].text), /^Please check z{20,}…\[truncated \d+ chars\]$/);
  assert.ok(JSON.stringify(small.entries[0]).length <= 130);
  // includeRaw keeps the canonical rows.
  const raw = (await history({ includeRaw: true, maxEntryChars: 0 }) as { entries: Record<string, unknown>[] }).entries;
  assert.equal(raw.length, entries.length);
  assert.ok(raw.every((entry) => "payload" in entry && "eventId" in entry && !("sessionId" in entry)));
  const { outputSchema } = f.daemon.tools.list().find(({ name }) => name === "sessions_history")!;
  for (const shown of [small, { sessionId: "s", entries: raw }]) assert.ok(Check(outputSchema as never, shown));
  assert.equal(Check(outputSchema as never, { sessionId: "s", events: [] }), false);
});
