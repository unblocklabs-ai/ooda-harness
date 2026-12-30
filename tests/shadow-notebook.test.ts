import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setImmediate as tick } from "node:timers/promises";
import type { AssistantMessage, Message } from "@earendil-works/pi-ai";
import { SessionManager, type FileEntry, type SessionEntry } from "@earendil-works/pi-coding-agent";
import { ShadowNotebookManager, type NotebookSession } from "../src/runners/shadow-notebook.ts";
import { StateDb } from "../src/store/db.ts";
import type { ShadowNotebookConfig } from "../src/types.ts";

function assistant(text: string): AssistantMessage {
  return { role: "assistant", content: [{ type: "text", text }], api: "openai-responses", provider: "test",
    model: "fixture", timestamp: 0, stopReason: "stop", usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0,
      totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } } };
}

function entry(id: string, message: Message): SessionEntry {
  return { type: "message", id, parentId: null, timestamp: "", message };
}

const user = (id: string) => entry(id, { role: "user", content: id, timestamp: 0 });
const branch = (n: number) => [user("objective"), ...Array.from({ length: n }, (_, i) =>
  entry("a" + (i + 1), assistant("step " + (i + 1)))), user("keep")];

function fixture(t: TestContext) {
  const root = mkdtempSync(join(tmpdir(), "ooda-notebook-"));
  const path = join(root, "state.db");
  let db = new StateDb(path);
  let manager = new ShadowNotebookManager(db);
  t.after(() => { manager.stop(); db.close(); rmSync(root, { recursive: true, force: true }); });
  const { sessionId } = db.ensureSession({ sessionKey: "test", principal: { medium: "api", chatType: "internal" } });
  const calls: string[] = [];
  const keys = new Set<string | undefined>();
  const session: NotebookSession = {
    sessionId, lane: "user", codemodeEnabled: true,
    compaction: { strategy: "shadow-notebook", thresholdRatio: 0.8, thresholdTokens: 0, keepRecentTokens: 10 },
    async complete(context, options) {
      const input = JSON.stringify(context.messages);
      calls.push(input);
      keys.add(options.sessionId);
      return assistant(input.includes("Older Notebook Entries") ? "digest " + calls.length : "record " + calls.length);
    },
  };
  const compact = (entries: SessionEntry[], cut = "keep", signal = new AbortController().signal) =>
    manager.prepareCompactionSummary(session, { branchEntries: entries, signal,
      preparation: { firstKeptEntryId: cut, tokensBefore: 12000 } });
  return { session, calls, keys, compact, manager, db, reload() {
    manager.stop();
    db.close();
    db = new StateDb(path);
    manager = new ShadowNotebookManager(db);
  } };
}

test("only enabled, eligible sessions start; configuration can admit non-codemode heartbeat from turn one", async t => {
  const { manager, session, calls, compact } = fixture(t);
  const cfg = session.compaction!;
  for (const override of [{ compaction: undefined }, { codemodeEnabled: false }, { lane: "heartbeat" }] as const) {
    manager.schedule({ ...session, ...override }, branch(1), 12000);
  }
  manager.schedule(session, branch(1), 11999);
  session.codemodeEnabled = false;
  assert.equal(await compact(branch(1)), undefined);
  await tick();
  assert.equal(calls.length, 0);
  session.lane = "heartbeat";
  cfg.shadowNotebook = { lanes: ["heartbeat"], requireCodemode: false, minSessionTokens: 0 };
  manager.schedule(session, branch(1), 0);
  await tick();
  assert.equal(calls.length, 1);
});

test("lazy catch-up masks inputs, excludes thinking and wake context, and distinguishes Shield from truncation", async t => {
  const { manager, session, calls } = fixture(t);
  session.compaction!.shadowNotebook = { maxResultChars: 12 };
  session.turnObjective = "password=hidden-objective";
  const first = assistant("check");
  first.content.push({ type: "thinking", thinking: "private thought" });
  const results = ["[lines 3-5] full output saved", "actually cut short", "password=hidden-result"].map((text, i) => {
    const id = String(i);
    first.content.push({ type: "toolCall", id, name: "probe", arguments: { password: "hidden-argument" } });
    return entry("r" + i, { role: "toolResult", toolName: "probe", toolCallId: id, isError: false, timestamp: 0,
      details: { truncated: i === 1 }, content: [{ type: "text", text }] });
  });
  const entries: SessionEntry[] = [user("ask"), { type: "custom_message", id: "wake", parentId: null, timestamp: "",
    customType: "ooda-context", content: "wake secret", display: false }, entry("a", first), ...results];
  manager.schedule(session, entries, 50);
  manager.schedule(session, [...entries, entry("b", assistant("finish"))], 12000);
  await tick();
  assert.equal(calls.length, 2);
  assert.doesNotMatch(calls.join(""), /hidden-|private thought|wake secret/);
  assert.match(calls[0], /New Turn 1.*agent received a Shield excerpt.*tool_truncated=true.*agent received FULL untruncated/s);
  assert.match(calls[1], /record 1.*New Turn 2/s);
});

test("incremental rollup folds only aged turns; cuts inside the digest keep the digest instead of dumping raw turns", async t => {
  const { manager, session, calls, compact } = fixture(t);
  session.compaction!.shadowNotebook = { rollupThresholdTokens: 1, keepRecentTurns: 1 };
  manager.schedule(session, branch(3), 12000);
  await tick();
  manager.schedule(session, branch(4), 12000);
  await tick();
  assert.match(calls[5], /digest 4.*record 3/);
  assert.doesNotMatch(calls[5], /record [125]/);
  assert.match((await compact(branch(4)))!.compaction.summary, /digest 6.*record 5/s);
  const earlyCut = (await compact(branch(4), "a3"))!.compaction;
  assert.equal(earlyCut.firstKeptEntryId, "a3");
  assert.match(earlyCut.summary, /digest 6.*override any overlap/s);
  assert.doesNotMatch(earlyCut.summary, /record 1|record 2/);
});

test("SQLite reload resumes with the same cache key; replacing a branch cannot replay stale findings", async t => {
  const { compact, reload, calls, keys } = fixture(t);
  await compact(branch(2));
  reload();
  assert.match((await compact(branch(3)))!.compaction.summary, /record 1.*record 2.*record 3/s);
  assert.equal(calls.length, 3);
  assert.equal(keys.size, 1);
  assert.ok([...keys][0]);
  const changed = [user("objective"), entry("a1", assistant("step 1")), entry("new", assistant("different")), user("keep")];
  const summary = (await compact(changed))!.compaction.summary;
  assert.match(summary, /record 1.*record 4/s);
  assert.doesNotMatch(summary, /record [23]/);
});

test("missing coverage after a provider failure falls back rather than serving a partial notebook", async t => {
  const { session, compact } = fixture(t);
  await compact(branch(1));
  session.complete = async () => { throw new Error("offline"); };
  assert.equal(await compact(branch(2)), undefined);
});

test("a stalled single flight respects the cutover deadline and abort; archive cancels the model", async t => {
  const { session, manager, compact } = fixture(t);
  let requests = 0;
  let cancelled = false;
  session.complete = async (_, { signal }) => new Promise((_, reject) => {
    requests++;
    signal!.addEventListener("abort", () => { cancelled = true; reject(signal!.reason); });
  });
  session.compaction!.shadowNotebook = { catchupTimeoutMs: 10 };
  manager.schedule(session, branch(1), 12000);
  const timer = setTimeout(() => assert.fail("deadline ignored"), 2000);
  t.after(() => clearTimeout(timer));
  assert.equal(await compact(branch(1)), undefined);
  session.compaction!.shadowNotebook.catchupTimeoutMs = 0;
  const controller = new AbortController();
  const pending = compact(branch(1), "keep", controller.signal);
  controller.abort();
  assert.equal(await pending, undefined);
  manager.abortSession(session.sessionId);
  assert.equal(requests, 1);
  assert.equal(cancelled, true);
});

test("follow-up user steers are attached to the responding turn and cli lane is eligible by default", async t => {
  const { manager, session, calls } = fixture(t);
  session.lane = "cli";
  const entries: SessionEntry[] = [
    user("initial objective"),
    entry("a1", assistant("first try")),
    entry("u2", { role: "user", content: "switch to strict mode; api_key=sk-secret-value-1234567890", timestamp: 0 }),
    entry("a2", assistant("switched")),
  ];
  manager.schedule(session, entries, 12000);
  await tick();
  assert.equal(calls.length, 2);
  assert.doesNotMatch(calls[0], /User \/ Steer Message/);
  assert.match(calls[1], /\[User \/ Steer Message\].*switch to strict mode/s);
  assert.doesNotMatch(calls[1], /sk-secret-value/);
});

test("per-request timeout unwedges stalled scribe calls and length-stopped text is kept", async t => {
  const { session, manager, compact } = fixture(t);
  let calls = 0;
  session.compaction!.shadowNotebook = { requestTimeoutMs: 25, catchupTimeoutMs: 100 };
  session.complete = async (_, { signal }) => {
    calls++;
    if (calls === 1) {
      return new Promise((_, reject) => {
        signal!.addEventListener("abort", () => reject(signal!.reason));
      });
    }
    return { ...assistant("partial but usable"), stopReason: "length" };
  };
  manager.schedule(session, branch(1), 12000);
  await new Promise((r) => setTimeout(r, 60));
  // Worker must have timed out cleanly rather than staying wedged; next compaction succeeds with length-stopped output.
  const res = await compact(branch(1));
  assert.equal(calls, 2);
  assert.match(res!.compaction.summary, /partial but usable/);
});

test("shadow-notebook survives resume-full after compaction without wiping entries or digest", async t => {
  const { session, manager, compact, db, calls } = fixture(t);
  session.compaction!.shadowNotebook = { rollupThresholdTokens: 1, keepRecentTurns: 1 };
  const sm = SessionManager.inMemory("/tmp/ws", { id: session.sessionId });
  const u1 = sm.appendMessage({ role: "user", content: "objective", timestamp: 1 });
  const a1 = sm.appendMessage(assistant("step 1"));
  const a2 = sm.appendMessage(assistant("step 2"));
  const a3 = sm.appendMessage(assistant("step 3"));
  const keep = sm.appendMessage({ role: "user", content: "keep", timestamp: 2 });
  const beforeCompact = sm.getBranch(keep);
  const summary1 = await compact(beforeCompact, keep);
  assert.ok(summary1);
  const callsAfterFirst = calls.length;
  const compId = sm.appendCompaction(summary1.compaction.summary, keep, 12000);
  const a4 = sm.appendMessage(assistant("step 4"));
  db.finishTurn(
    { agentId: "main", sessionId: session.sessionId, conversationId: db.getSessionById(session.sessionId)!.conversationId, sessionKey: "test",
      runId: "r1", lane: "user", principal: { medium: "api", chatType: "internal" }, prompt: "objective", systemPrompt: "", wakeContextBlocks: [],
      contextStrategy: "append" },
    { runId: "r1", sessionId: session.sessionId, text: "step 4", model: "fixture", runner: "pi", durationMs: 0, nativeHandleId: session.sessionId },
    { header: sm.getHeader(), entries: sm.getEntries(), activeLeafId: a4 },
  );
  assert.ok(u1 && a1 && a2 && a3 && compId);

  // resume-full preserves all turns before compaction so notebook numbering matches and digest is never wiped.
  const saved = db.loadPiSession(session.sessionId, "resume-full")!;
  const resumed = SessionManager.inMemory("/tmp/ws", { id: session.sessionId }, [saved.header, ...saved.entries] as FileEntry[]);
  resumed.branch(saved.activeLeafId!);
  manager.schedule(session, resumed.getBranch(), 12000);
  await tick();
  const summary2 = await compact(resumed.getBranch(), a4);
  assert.ok(summary2);
  assert.ok(calls.length <= callsAfterFirst + 2, "must not re-scribe earlier turns from turn 1 after compacted resume");
  assert.match(summary2.compaction.summary, /digest/);
});

test("a rollup triggers on new turn text only, never on the size of the digest itself", async t => {
  const { manager, session, calls, db } = fixture(t);
  session.compaction!.shadowNotebook = { rollupThresholdTokens: 80, keepRecentTurns: 1, maxRollupOutputTokens: 700 };
  const rollups: { prompt?: string; maxTokens?: number }[] = [];
  session.complete = async ({ messages, systemPrompt }, { maxTokens }) => {
    if (!JSON.stringify(messages).includes("Older Notebook Entries")) return assistant("r".repeat(120)); // 30 tokens
    rollups.push({ prompt: systemPrompt, maxTokens });
    return assistant("d".repeat(4_000)); // Far past the threshold on its own.
  };
  const after: number[] = [];
  for (let n = 1; n <= 7; n++) {
    manager.schedule(session, branch(n), 12000);
    await tick();
    after.push(rollups.length);
  }
  // The kept turn never counts: turns 1-3 (90 tokens) fold at turn 4, and turns 4-6 at turn 7.
  assert.deepEqual(after, [0, 0, 0, 1, 1, 1, 2]);
  assert.equal(db.notebookMeta(session.sessionId)!.digest_through_turn, 6);
  assert.equal(rollups[0]!.maxTokens, 700);
  assert.match(rollups[0]!.prompt!, /700/, "the scribe knows the size it must fit");
  assert.equal(calls.length, 0);
});

test("the kept recent turns never trigger a rollup, however large they are", async t => {
  const { manager, session, db } = fixture(t);
  session.compaction!.shadowNotebook = { rollupThresholdTokens: 80, keepRecentTurns: 4 };
  let rollups = 0;
  session.complete = async ({ messages }) => {
    if (JSON.stringify(messages).includes("Older Notebook Entries")) rollups++;
    return assistant("r".repeat(120)); // 30 tokens: the kept tail alone is 120.
  };
  const after: number[] = [];
  for (let n = 1; n <= 10; n++) {
    manager.schedule(session, branch(n), 12000);
    await tick();
    after.push(rollups);
  }
  assert.deepEqual(after, [0, 0, 0, 0, 0, 0, 1, 1, 1, 2], "each fold waits for three foldable turns");
  assert.equal(db.notebookMeta(session.sessionId)!.digest_through_turn, 6);
});

test("a failing rollup backs off and is logged as its own phase, while turns and compaction go on", async t => {
  const { manager, session, compact } = fixture(t);
  const cfg = session.compaction!.shadowNotebook = { rollupThresholdTokens: 1, keepRecentTurns: 1, rollupRetryBaseMs: 60_000 };
  const warn = t.mock.method(console, "warn", () => {});
  let rollups = 0;
  session.complete = async ({ messages }) => {
    if (!JSON.stringify(messages).includes("Older Notebook Entries")) return assistant("kept finding");
    rollups++;
    return { ...assistant(""), stopReason: "error", errorMessage: "upstream overloaded" };
  };
  for (let n = 2; n <= 5; n++) { manager.schedule(session, branch(n), 12000); await tick(); }
  assert.equal(rollups, 1, "no retry before the backoff elapses");
  assert.match(warn.mock.calls.map(({ arguments: args }) => args.join(" ")).join("\n"), /phase=rollup failures=1 retryInMs=60000 .*upstream overloaded/);
  assert.match((await compact(branch(5)))!.compaction.summary, /kept finding/);
  manager.abortSession(session.sessionId);
  Object.assign(cfg, { rollupRetryBaseMs: 0 });
  for (let n = 6; n <= 7; n++) { manager.schedule(session, branch(n), 12000); await tick(); }
  assert.equal(rollups, 3, "0 = retry on the next turn");
});

test("an amended objective reaches the scribe and the summary without discarding entries or the cache key", async t => {
  const { manager, session, calls, keys, compact } = fixture(t);
  session.turnObjective = "Ship v1";
  await compact(branch(2));
  session.turnObjective = "Ship v2 with token=abcdefgh12345678";
  manager.schedule(session, branch(3), 12000);
  await tick();
  assert.equal(calls.length, 3);
  assert.match(calls[2]!, /Ship v2/);
  const { summary } = (await compact(branch(3)))!.compaction;
  assert.match(summary, /^Objective \(verbatim\):\nShip v2/);
  assert.doesNotMatch(summary, /Ship v1|abcdefgh12345678/);
  assert.match(summary, /record 1.*record 2.*record 3/s);
  assert.equal(keys.size, 1);
  session.turnObjective = " ";
  assert.match((await compact(branch(3)))!.compaction.summary, /Ship v2/, "a blank objective never erases the recorded one");
});

/** The deadlines under test are unref'd: hold the event loop open for them. */
const holdOpen = (t: TestContext) => {
  const timer = setTimeout(() => assert.fail("deadline ignored"), 10_000);
  t.after(() => clearTimeout(timer));
};
const isFold = (messages: unknown) => JSON.stringify(messages).includes("Older Notebook Entries");

test("an oversized notebook is folded once through the exact cut; 0 or a fitting one is handed over as is", async t => {
  const { manager, session, compact, db } = fixture(t);
  const cfg = session.compaction!.shadowNotebook = { maxCompactionTokens: 0, maxRollupOutputTokens: 700 } as ShadowNotebookConfig;
  const folds: { input: string; maxTokens?: number }[] = [];
  session.complete = async ({ messages }, { maxTokens }) => {
    if (!isFold(messages)) return assistant(`${JSON.stringify(messages).match(/New Turn \d+/g)!.at(-1)} ${"r".repeat(400)}`);
    folds.push({ input: JSON.stringify(messages), maxTokens });
    return assistant("folded digest");
  };
  manager.schedule(session, branch(6), 12000);
  await tick();
  const whole = (await compact(branch(6), "a5"))!.compaction.summary;
  assert.match(whole, /New Turn 1 .*New Turn 4 /s);
  Object.assign(cfg, { maxCompactionTokens: 5000 });
  assert.equal((await compact(branch(6), "a5"))!.compaction.summary, whole);
  assert.equal(folds.length, 0);

  Object.assign(cfg, { maxCompactionTokens: 100 });
  const { summary, firstKeptEntryId } = (await compact(branch(6), "a5"))!.compaction;
  assert.equal(firstKeptEntryId, "a5");
  assert.match(summary, /^Objective \(verbatim\):\nobjective\n.*4 turns logged.*folded digest$/s);
  assert.equal(folds.length, 1);
  assert.equal(folds[0]!.maxTokens, 700);
  assert.match(folds[0]!.input, /through Turn 4\).*New Turn 4 /s);
  assert.doesNotMatch(folds[0]!.input, /New Turn 5 /, "nothing past the cut is folded into the summary");
  assert.equal(db.notebookMeta(session.sessionId)!.digest_through_turn, 4);
  assert.equal(db.notebookEntries(session.sessionId).length, 6, "every turn's entry stays on disk");
});

test("without maxCompactionTokens the budget is twice maxRollupOutputTokens, at least 6000, and off with an unlimited digest", async t => {
  const { manager, session, compact } = fixture(t);
  let folds = 0;
  session.complete = async ({ messages }) => {
    if (!isFold(messages)) return assistant("r".repeat(13_000)); // 3250 tokens
    folds++;
    return assistant("digest");
  };
  const foldsAt = async (turns: number, cfg: ShadowNotebookConfig) => {
    manager.abortSession(session.sessionId);
    folds = 0;
    session.compaction!.shadowNotebook = { rollupThresholdTokens: 0, ...cfg };
    await compact(branch(turns));
    return folds;
  };
  assert.equal(await foldsAt(2, { maxRollupOutputTokens: 0 }), 0);
  assert.equal(await foldsAt(2, {}), 0, "6500 fits 2 x 3500");
  assert.equal(await foldsAt(2, { maxRollupOutputTokens: 100 }), 1, "6500 is over the 6000 minimum");
});

test("a compaction fold that fails, is cut off, or does not shrink hands over the whole notebook", async t => {
  holdOpen(t);
  const { manager, session, compact, db } = fixture(t);
  const warn = t.mock.method(console, "warn", () => {});
  session.compaction!.shadowNotebook = { maxCompactionTokens: 10, rollupTimeoutMs: 30 };
  let fold: NotebookSession["complete"] = async () => { throw new Error("offline"); };
  session.complete = async (context, options) => isFold(context.messages) ? fold(context, options) : assistant("finding ".repeat(20));
  manager.schedule(session, branch(3), 12000);
  await tick();
  const failures: [NotebookSession["complete"], RegExp][] = [
    [fold, /offline/],
    [async () => ({ ...assistant("half a dig"), stopReason: "length" }), /incomplete response \(length\)/],
    [async () => assistant("d".repeat(5_000)), /did not shrink/],
    [(_, { signal }) => new Promise((_, reject) => { signal!.addEventListener("abort", () => reject(signal!.reason)); }), /timeout/i],
  ];
  for (const [reply, reason] of failures) {
    fold = reply;
    const { summary } = (await compact(branch(3)))!.compaction;
    assert.equal(summary.split("finding").length - 1, 60, "no turn is dropped");
    assert.match(String(warn.mock.calls.at(-1)!.arguments.join(" ")), new RegExp(`phase=compaction-fold .*${reason.source}`, "i"));
  }
  assert.equal(db.notebookMeta(session.sessionId)!.digest_through_turn, 0);
  // The user's abort is not a failed fold: it ends the compaction.
  const controller = new AbortController();
  Object.assign(session.compaction!.shadowNotebook!, { rollupTimeoutMs: 0 });
  const pending = compact(branch(3), "keep", controller.signal);
  await tick();
  controller.abort();
  assert.equal(await pending, undefined);
});

test("compaction waits for a rollup in flight and never replaces its newer digest with an older cut", async t => {
  const { manager, session, compact, db } = fixture(t);
  session.compaction!.shadowNotebook = { rollupThresholdTokens: 1, keepRecentTurns: 1, maxCompactionTokens: 50 };
  let finish = (_: AssistantMessage) => {};
  let folds = 0;
  session.complete = async ({ messages }) => {
    if (!isFold(messages)) return assistant("r".repeat(120)); // 30 tokens
    folds++;
    return new Promise(resolve => { finish = resolve; });
  };
  manager.schedule(session, branch(5), 12000);
  await tick();
  assert.equal(folds, 1, "turns 1-4 are being folded");
  const pending = compact(branch(5), "a4");
  await tick();
  finish(assistant("background digest"));
  assert.match((await pending)!.compaction.summary, /background digest/);
  assert.equal(folds, 1);

  // Its digest alone is over budget, but it reaches past the cut: keep it.
  session.compaction!.shadowNotebook.maxCompactionTokens = 1;
  assert.match((await compact(branch(5), "a3"))!.compaction.summary, /background digest/);
  assert.equal(folds, 1);
  const { digest_text, digest_through_turn } = db.notebookMeta(session.sessionId)!;
  assert.deepEqual([digest_text, digest_through_turn], ["background digest", 4]);
});

test("a truncated background rollup is never stored or adopted: the waiting compaction folds for itself", async t => {
  const { manager, session, compact, db } = fixture(t);
  const warn = t.mock.method(console, "warn", () => {});
  session.compaction!.shadowNotebook = { rollupThresholdTokens: 1, keepRecentTurns: 1, maxCompactionTokens: 50 };
  let finish = (_: AssistantMessage) => {};
  let folds = 0;
  session.complete = async ({ messages }) => {
    if (!isFold(messages)) return assistant("r".repeat(120));
    return ++folds === 1 ? new Promise(resolve => { finish = resolve; }) : assistant("complete digest");
  };
  manager.schedule(session, branch(5), 12000);
  await tick();
  const pending = compact(branch(5), "a5");
  await tick();
  finish({ ...assistant("half a dig"), stopReason: "length" });
  const { summary } = (await pending)!.compaction;
  assert.match(summary, /complete digest$/);
  assert.doesNotMatch(summary, /half a dig/);
  assert.equal(db.notebookMeta(session.sessionId)!.digest_text, "complete digest");
  assert.match(warn.mock.calls.map(({ arguments: args }) => args.join(" ")).join("\n"), /phase=rollup .*incomplete response \(length\)/);
});

test("an abort during the fold is logged as such, even once the finished catch-up's deadline has passed", async t => {
  holdOpen(t);
  const { session, compact } = fixture(t);
  const warn = t.mock.method(console, "warn", () => {});
  session.compaction!.shadowNotebook = { catchupTimeoutMs: 200, maxCompactionTokens: 10, rollupThresholdTokens: 0 };
  let folding = () => {};
  const started = new Promise<void>(resolve => { folding = resolve; });
  session.complete = async ({ messages }, { signal }) => {
    if (!isFold(messages)) return assistant("finding ".repeat(20));
    folding();
    return new Promise((_, reject) => { signal!.addEventListener("abort", () => reject(signal!.reason)); });
  };
  const controller = new AbortController();
  const pending = compact(branch(2), "keep", controller.signal);
  await started;
  await new Promise(resolve => { setTimeout(resolve, 300); });
  controller.abort();
  assert.equal(await pending, undefined);
  assert.match(warn.mock.calls.at(-1)!.arguments.join(" "), /using Pi compaction .*cause=turn_aborted requiredTurn=2 coveredTurn=2 /);
});

test("a fork with a long unlogged branch is scribed at once, resuming after the entries it already has", async t => {
  const { manager, session, calls, db } = fixture(t);
  const cfg = session.compaction!.shadowNotebook = { keepRecentTurns: 3 } as ShadowNotebookConfig;
  manager.schedule(session, branch(5), 100);
  await tick();
  assert.equal(calls.length, 0, "an ordinary session waits for minSessionTokens");
  session.forked = true;
  manager.schedule(session, branch(3), 100);
  await tick();
  assert.equal(calls.length, 0, "so does a fork of a short branch");
  manager.schedule(session, branch(5), 100);
  await tick();
  assert.equal(calls.length, 5);
  manager.schedule(session, branch(6), 100);
  await tick();
  assert.equal(calls.length, 6, "logged turns are not scribed again");
  assert.equal(db.notebookEntries(session.sessionId).length, 6);
  cfg.lanes = ["cron"];
  manager.schedule(session, branch(7), 100);
  await tick();
  assert.equal(calls.length, 6, "a fork is still subject to lanes and codemode");
});

test("a catch-up that falls back to Pi logs what ended it and how far the scribe got", async t => {
  holdOpen(t);
  const { manager, session, compact } = fixture(t);
  const warn = t.mock.method(console, "warn", () => {});
  const fallback = () => warn.mock.calls.map(({ arguments: args }) => args.join(" ")).findLast(line => line.includes("using Pi compaction"))!;
  let calls = 0;
  session.complete = async (_, { signal }) => ++calls === 1 ? assistant("logged")
    : new Promise((_, reject) => { signal!.addEventListener("abort", () => reject(signal!.reason)); });
  const cfg = session.compaction!.shadowNotebook = { catchupTimeoutMs: 20 } as ShadowNotebookConfig;
  assert.equal(await compact(branch(3)), undefined);
  assert.match(fallback(), /cause=catchup_timeout requiredTurn=3 coveredTurn=1 elapsedMs=\d+ rollupInFlight=false .*error\.cause=TimeoutError/);
  assert.ok(Number(/elapsedMs=(\d+)/.exec(fallback())![1]) >= 15);

  cfg.catchupTimeoutMs = 0;
  const controller = new AbortController();
  const aborted = compact(branch(3), "keep", controller.signal);
  controller.abort();
  assert.equal(await aborted, undefined);
  assert.match(fallback(), /cause=turn_aborted requiredTurn=3 coveredTurn=1 /);

  const stopped = compact(branch(3));
  manager.abortSession(session.sessionId);
  assert.equal(await stopped, undefined);
  assert.match(fallback(), /cause=worker_stopped requiredTurn=3 coveredTurn=1 /);

  session.complete = async () => { throw new Error("provider offline"); };
  assert.equal(await compact(branch(3)), undefined);
  assert.match(fallback(), /cause=worker_stopped .*missing coverage error\.cause=Error: provider offline/);
  assert.equal(await compact(branch(3), "gone"), undefined);
  assert.match(fallback(), /cause=error .*invalid or split cut/);
});
