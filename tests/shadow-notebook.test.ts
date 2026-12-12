import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setImmediate as tick } from "node:timers/promises";
import type { AssistantMessage, Message } from "@earendil-works/pi-ai";
import type { SessionEntry } from "@earendil-works/pi-coding-agent";
import { ShadowNotebookManager, type NotebookSession } from "../src/runners/shadow-notebook.ts";
import { StateDb } from "../src/store/db.ts";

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
