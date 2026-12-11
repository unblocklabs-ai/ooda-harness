import assert from "node:assert/strict";
import { mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import type { TestContext } from "node:test";
import type { IngestMessageInput, OodaRunner, Principal, RunnerTurnResult, WakeContributor } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { OodaEngine } from "../src/core/engine.ts";
import { HarnessEventBus } from "../src/core/events.ts";
import { observeFirst, workDiscipline, replyStyle } from "../src/core/prompt.ts";
import { StateDb } from "../src/store/db.ts";
import type { TurnCommitRequest } from "../src/store/db.ts";
import { OodaTranscriptReader } from "../src/store/transcript-reader.ts";
import { ToolRegistry } from "../src/tools/registry.ts";

const principal: Principal = {
  medium: "slack",
  accountId: "work",
  channelId: "C100",
  threadId: "1.0",
  chatType: "channel",
  userId: "U100",
  userName: "Ada",
  messageId: "m-1",
};

function storeFixture(t: TestContext) {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-wave2-perf-"));
  const bus = new HarnessEventBus();
  const db = new StateDb(path.join(dir, "ooda.db"), bus);
  const reader = new OodaTranscriptReader(db.dbPath, "test-agent", bus);
  t.after(() => {
    reader.close();
    db.close();
    rmSync(dir, { recursive: true, force: true });
  });
  return { dir, bus, db, reader };
}

test("transcript-reader tail walk is O(limit) with exact parity across 5,000 rows, hidden rows, and forked branches", (t) => {
  const { db, reader } = storeFixture(t);
  const root = db.commitIngress({
    eventKey: "root",
    sessionKey: "perf-branch",
    prompt: "root prompt",
    principal,
    occurredAt: 1,
  });
  const { sessionId } = root;

  // Bulk-insert 5,000 events directly into SQLite (same schema/FKs) with:
  // - forked abandoned sibling branches (non-monotonic seq jumps on active branch)
  // - hidden / synthetic / deliveryMirror rows interspersed (including near the tail)
  const sql = new DatabaseSync(db.dbPath);
  t.after(() => sql.close());

  const insert = sql.prepare(`INSERT INTO events
    (event_id, session_id, seq, parent_event_id, run_id, kind, role, sender_id, sender_name, trust_tier,
     visibility_json, payload_json, searchable_text, occurred_at, observed_at, idempotency_key)
    VALUES (?, ?, ?, ?, NULL, ?, ?, ?, ?, 'internal', ?, ?, ?, ?, ?, NULL)`);

  let activeLeaf = root.eventId!;
  let seq = root.seq!;
  const activeBranchIds: string[] = [activeLeaf];
  const abandonedIds: string[] = [];
  let abandonedUserEventId = "";

  sql.exec("BEGIN");
  for (let step = 1; step <= 4999; step++) {
    seq++;
    const id = `evt-${seq}`;
    const isUser = step % 2 === 1;
    const kind = isUser ? "user" : "assistant";
    const role = isUser ? "user" : "assistant";

    // Every 250 steps, create a 5-event abandoned sibling branch off the current active leaf
    // without advancing activeLeaf, producing non-monotonic seq gaps on the active branch.
    if (step % 250 === 0) {
      let forkParent = activeLeaf;
      for (let f = 0; f < 5; f++) {
        const fid = `fork-${seq}-${f}`;
        const fUser = f === 0;
        if (!abandonedUserEventId && fUser) abandonedUserEventId = fid;
        insert.run(
          fid, sessionId, seq, forkParent,
          fUser ? "user" : "assistant", fUser ? "user" : "assistant",
          fUser ? principal.userId! : null, fUser ? principal.userName! : null,
          "{}",
          JSON.stringify(fUser ? { text: `fork ${seq}`, prompt: `fork ${seq}`, messageId: `fork-msg-${seq}` } : { text: `fork reply ${seq}` }),
          `fork ${seq}`, seq, seq,
        );
        abandonedIds.push(fid);
        forkParent = fid;
        if (f < 4) seq++;
      }
      continue;
    }

    // Mix hidden, synthetic, and deliveryMirror rows (including a burst of 15 hidden rows near the tail)
    let visibility: Record<string, unknown> = {};
    if (step >= 4960 && step < 4975) {
      visibility = { isHidden: true };
    } else if (step % 7 === 0) {
      visibility = { isHidden: true };
    } else if (step % 11 === 0) {
      visibility = { isSynthetic: true };
    } else if (step % 13 === 0) {
      visibility = { deliveryMirror: true };
    }

    const payload = isUser
      ? { text: `user ${seq}`, prompt: `user prompt ${seq}`, messageId: `msg-${seq}` }
      : { text: `assistant ${seq}` };

    insert.run(
      id, sessionId, seq, activeLeaf, kind, role,
      isUser ? principal.userId! : null, isUser ? principal.userName! : null,
      JSON.stringify(visibility), JSON.stringify(payload), `text ${seq}`, seq, seq,
    );
    activeLeaf = id;
    activeBranchIds.push(id);
  }
  sql.prepare("UPDATE sessions SET active_leaf_event_id = ? WHERE session_id = ?").run(activeLeaf, sessionId);
  sql.exec("COMMIT");

  // Full unlimited reads (limit: 0 = unlimited) as ground truth
  const fullVisible = reader.readActiveBranch(sessionId, { tail: true, limit: 0, forContext: true })!;
  const fullAll = reader.readActiveBranch(sessionId, { tail: true, limit: 0, forContext: false })!;
  assert.equal(fullAll.events.length, activeBranchIds.length);
  assert.deepEqual(fullAll.events.map((e) => e.eventId), activeBranchIds);
  for (const abandoned of abandonedIds) {
    assert.equal(fullAll.events.some((e) => e.eventId === abandoned), false);
  }

  // Verify bounded tail parity with full-branch slice across combinations of options
  for (const limit of [1, 5, 20, 50]) {
    const tailVisible = reader.readActiveBranch(sessionId, { tail: true, limit, forContext: true })!;
    assert.deepEqual(
      tailVisible.events.map((e) => e.eventId),
      fullVisible.events.slice(-limit).map((e) => e.eventId),
      `forContext tail parity failed for limit=${limit}`,
    );

    const tailAll = reader.readActiveBranch(sessionId, { tail: true, limit, forContext: false })!;
    assert.deepEqual(
      tailAll.events.map((e) => e.eventId),
      fullAll.events.slice(-limit).map((e) => e.eventId),
      `unfiltered tail parity failed for limit=${limit}`,
    );
  }

  // Verify beforeUserSeq parity (excludes user events >= beforeUserSeq without consuming limit)
  const cutoffSeq = fullVisible.events.at(-5)!.seq;
  const fullBefore = reader.readActiveBranch(sessionId, { tail: true, limit: 0, forContext: true, beforeUserSeq: cutoffSeq })!;
  const tailBefore = reader.readActiveBranch(sessionId, { tail: true, limit: 20, forContext: true, beforeUserSeq: cutoffSeq })!;
  assert.deepEqual(
    tailBefore.events.map((e) => e.eventId),
    fullBefore.events.slice(-20).map((e) => e.eventId),
  );

  // Verify fromSeq parity (including partial tail < limit and empty tail > maxSeq)
  const nearEndSeq = fullVisible.events.at(-7)!.seq;
  const partialTail = reader.readActiveBranch(sessionId, { tail: true, limit: 20, forContext: true, fromSeq: nearEndSeq })!;
  const partialFull = reader.readActiveBranch(sessionId, { tail: true, limit: 0, forContext: true, fromSeq: nearEndSeq })!;
  assert.equal(partialTail.events.length, 7);
  assert.deepEqual(partialTail.events.map((e) => e.eventId), partialFull.events.map((e) => e.eventId));

  const emptyTail = reader.readActiveBranch(sessionId, { tail: true, limit: 20, forContext: true, fromSeq: fullAll.maxSeq + 1 })!;
  assert.deepEqual(emptyTail.events, []);

  // Verify non-tail head read remains intact
  const head = reader.readActiveBranch(sessionId, { tail: false, limit: 10, forContext: true })!;
  assert.deepEqual(head.events.map((e) => e.eventId), fullVisible.events.slice(0, 10).map((e) => e.eventId));

  // Verify findActiveIngress works on leaf, ancestor, and rejects abandoned fork
  const latestUser = [...fullVisible.events].reverse().find((e) => e.kind === "user")!;
  assert.equal(reader.findActiveIngress(sessionId, String(latestUser.payload.prompt), principal, latestUser.eventId)?.eventId, latestUser.eventId);
  assert.equal(reader.findActiveIngress(sessionId, String(latestUser.payload.prompt), { ...principal, messageId: undefined })?.eventId, latestUser.eventId);
  assert.equal(reader.findActiveIngress(sessionId, "ignored", { ...principal, messageId: String(latestUser.payload.messageId) })?.eventId, latestUser.eventId);
  assert.equal(reader.findActiveIngress(sessionId, "fork", principal, abandonedUserEventId), undefined);

  // Corrupt an older event's payload_json far outside the tail: bounded tail must not decode it
  const oldEvent = fullVisible.events[10];
  sql.prepare("UPDATE events SET payload_json = '{corrupt' WHERE event_id = ?").run(oldEvent.eventId);
  const safeTail = reader.readActiveBranch(sessionId, { tail: true, limit: 20, forContext: true })!;
  assert.deepEqual(safeTail.events.map((e) => e.eventId), fullVisible.events.slice(-20).map((e) => e.eventId));
  // Restore so full benchmark can also run cleanly
  sql.prepare("UPDATE events SET payload_json = ? WHERE event_id = ?").run(JSON.stringify(oldEvent.payload), oldEvent.eventId);

  // Structural bound (deterministic under any CPU load): capture the bounded tail query the reader runs,
  // check its plan walks parents by key lookup rather than scanning the session, and count the rows the
  // recursive walk actually visits.
  const readerDb = (reader as unknown as { db: DatabaseSync }).db;
  const prepare = readerDb.prepare.bind(readerDb);
  let tailSql: string | undefined;
  readerDb.prepare = ((text: string) => {
    if (text.includes("b.hits < $limit")) tailSql = text;
    return prepare(text);
  }) as typeof readerDb.prepare;
  try {
    reader.readActiveBranch(sessionId, { tail: true, limit: 20, forContext: true });
  } finally {
    readerDb.prepare = prepare;
  }
  assert.ok(tailSql, "bounded tail read must use the recursive limited walk");
  const params = { $sessionId: sessionId, $leaf: activeLeaf, $start: 0, $beforeUserSeq: null, $limit: 20 };
  const plan = (sql.prepare(`EXPLAIN QUERY PLAN ${tailSql}`).all(params) as Array<{ detail: string }>).map(({ detail }) => detail);
  assert.ok(plan.some((detail) => /SEARCH e USING (?:INDEX|PRIMARY KEY|COVERING INDEX)/.test(detail)), plan.join("\n"));
  assert.ok(!plan.some((detail) => /^SCAN (?:e|events)\b/.test(detail)), `tail walk must not scan events:\n${plan.join("\n")}`);
  const finalSelect = tailSql.lastIndexOf("SELECT event_id FROM branch");
  assert.ok(finalSelect > 0);
  const visited = Number((sql.prepare(`${tailSql.slice(0, finalSelect)} SELECT COUNT(*) AS n FROM branch`).get(params) as { n: number }).n);
  // 20 visible rows plus the hidden/synthetic rows between them, not the 5,000-row branch.
  assert.ok(visited >= 20 && visited < 100, `bounded tail walk visited ${visited} rows`);
});

test("a delayed finishTurn replay of an already-committed run never rewinds the native leaf or clears a newer backend handle", (t) => {
  const { db, reader } = storeFixture(t);
  const sessionKey = "pi-replay";
  const header = { type: "session", id: "native" };
  const turn = (runId: string, eventKey: string, prompt: string, leaf: string, parent: string | null) => {
    const accepted = db.commitIngress({ eventKey, sessionKey, prompt, principal: { ...principal, messageId: eventKey }, occurredAt: 100 });
    assert.equal(db.claimIngressDispatch(accepted.eventId!, runId), true);
    const session = db.getSessionById(accepted.sessionId)!;
    // Each turn resumes the handle the previous turn stored, so B's commit keeps (and advances) it.
    const stored = db.getBackendHandle(accepted.sessionId, "pi");
    const req: TurnCommitRequest = {
      agentId: "test-agent", sessionId: accepted.sessionId, conversationId: accepted.conversationId, sessionKey, runId,
      lane: "user", contextStrategy: "append", prompt, principal, systemPrompt: "", wakeContextBlocks: [],
      ...(stored && { nativeHandleId: stored.nativeHandleId, coveredThroughSeq: stored.coveredThroughSeq }),
      commitContext: { rewriteGeneration: session.rewriteGeneration, ingressEventId: accepted.eventId!,
        branchLeafEventId: accepted.eventId!, representedEventIds: [] },
    };
    const result: RunnerTurnResult = { runId, sessionId: accepted.sessionId, runner: "pi", model: "m", text: `${prompt} reply`,
      durationMs: 0, nativeHandleId: `handle-${runId}` };
    const delta = { header, entries: [{ id: leaf, ...(parent && { parentId: parent }) } as { id: string }], activeLeafId: leaf,
      rewriteGeneration: session.rewriteGeneration,
      events: [{ kind: "assistant" as const, role: "assistant" as const, idempotencyKey: `pi:${runId}:${leaf}`, payload: { text: `${prompt} reply` } }] };
    return { finish: () => db.finishTurn(req, result, delta), sessionId: accepted.sessionId };
  };
  const a = turn("run-a", "msg-a", "First", "leaf-a", null);
  a.finish();
  const b = turn("run-b", "msg-b", "Second", "leaf-b", "leaf-a");
  b.finish();
  const { sessionId } = a;
  const sql = new DatabaseSync(db.dbPath, { readOnly: true });
  t.after(() => sql.close());
  const snapshot = () => ({
    leaf: db.loadPiSession(sessionId)?.activeLeafId,
    handle: db.getBackendHandle(sessionId, "pi")?.nativeHandleId,
    events: Number((sql.prepare("SELECT COUNT(*) AS n FROM events WHERE session_id = ?").get(sessionId) as { n: number }).n),
    activeLeafEvent: db.getSessionById(sessionId)?.activeLeafEventId,
  });
  const committed = snapshot();
  assert.deepEqual({ leaf: committed.leaf, handle: committed.handle, events: committed.events }, { leaf: "leaf-b", handle: "handle-run-b", events: 4 });

  // The delayed replay of A returns cleanly and changes nothing.
  a.finish();
  assert.deepEqual(snapshot(), committed);
  assert.deepEqual(reader.readActiveBranch(sessionId)!.events.map(({ kind, payload }) => `${kind}:${String(payload.text)}`),
    ["user:First", "assistant:First reply", "user:Second", "assistant:Second reply"]);
  // A replay of the latest run is equally a no-op.
  b.finish();
  assert.deepEqual(snapshot(), committed);
});

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  const promise = new Promise<T>((res) => { resolve = res; });
  return { promise, resolve };
}

/** Resolves with `promise`, or with `undefined` once `signal` aborts. */
function untilAborted<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T | undefined> {
  if (!signal) return promise;
  if (signal.aborted) return Promise.resolve(undefined);
  return new Promise((resolve, reject) => {
    const onAbort = () => resolve(undefined);
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then((value) => {
      signal.removeEventListener("abort", onAbort);
      resolve(value);
    }, reject);
  });
}

function mockRunner(id: string, runTurn: OodaRunner["runTurn"], supportsNativeResume = false): OodaRunner {
  return {
    id,
    capabilities: {
      supportsFreshFrame: true,
      supportsNativeResume,
      supportsLiveSteer: false,
      enforcesHarnessToolList: true,
      supportsImages: false,
    },
    runTurn,
    async steer() { return false; },
    async abort() { return true; },
    async dispose() {},
  };
}

function engineFixture(t: TestContext, configure?: (cfg: ReturnType<typeof defaultConfig>, dir: string) => void) {
  const dir = mkdtempSync(path.join(tmpdir(), "ooda-wave2-engine-"));
  const cfg = defaultConfig();
  cfg.agent.workspace = dir;
  cfg.agent.stateDir = path.join(dir, "state");
  cfg.agent.systemPrompt = "Base system prompt";
  cfg.runtime.backend = "mock-runner";
  configure?.(cfg, dir);
  const bus = new HarnessEventBus();
  const db = new StateDb(path.join(dir, "ooda.db"), bus);
  const transcripts = new OodaTranscriptReader(db.dbPath, cfg.agent.id, bus);
  const tools = new ToolRegistry(cfg);
  const engine = new OodaEngine(cfg, db, transcripts, tools);
  t.after(async () => {
    try {
      await engine.dispose();
      transcripts.close();
      db.close();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
  return { dir, cfg, db, transcripts, engine };
}

test("OodaEngine overlaps buildSystemPrompt with wakeContributors while preserving order, audience rules, inheritance, and aborts", { timeout: 30_000 }, async (t) => {
  // Every phase synchronizes on barriers, never on wall-clock thresholds, so it cannot flake under CI load.
  type Deferred = ReturnType<typeof deferred<void>>;
  type Phase = { fleetRequested: Deferred; contributorStarted: Deferred; release: Promise<void>; fleetClosed: Deferred };
  const phase = (release?: Promise<void>): Phase => {
    const contributorStarted = deferred<void>();
    return { fleetRequested: deferred<void>(), contributorStarted, release: release ?? contributorStarted.promise, fleetClosed: deferred<void>() };
  };
  let current = phase();
  let fleetHits = 0;
  const server = createServer((_req, res) => {
    fleetHits++;
    const { fleetRequested, release, fleetClosed } = current;
    fleetRequested.resolve();
    res.on("close", () => fleetClosed.resolve());
    // The fleet prompt is only served once contributor A is running: a serial prompt-then-contributors
    // order would never get here in time, and the expected prompt bytes below would not match.
    void release.then(() => {
      if (res.destroyed) return;
      res.writeHead(200, { "content-type": "text/plain" });
      res.end("Fleet shared prompt");
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise<void>((resolve) => {
    server.closeAllConnections();
    server.close(() => resolve());
  }));
  const port = (server.address() as AddressInfo).port;

  const { dir, engine } = engineFixture(t, (cfg) => {
    cfg.agent.fleetPromptUrl = `http://127.0.0.1:${port}/fleet.txt`;
    cfg.agent.bootstrapFiles = [
      { path: "SOUL.md", lanes: ["user", "subagent"] },
      { path: "PRIVATE.md", privateOnly: true, lanes: ["user", "subagent"] },
    ];
    cfg.prompt.fleetCacheTtlMs = 0; // force fetch on each non-inherited turn
    cfg.prompt.fleetFetchTimeoutMs = 0; // the barrier, not a timer, decides when the fetch completes
  });
  writeFileSync(path.join(dir, "SOUL.md"), "Shared soul guidance");
  writeFileSync(path.join(dir, "PRIVATE.md"), "Private DM only guidance");
  writeFileSync(path.join(dir, "TASK.md"), "Task-specific bootstrap");

  const captured: Array<{ systemPrompt: string; wakeContextBlocks: string[]; prompt: string }> = [];
  engine.registerRunner(mockRunner("mock-runner", async (req): Promise<RunnerTurnResult> => {
    captured.push({ systemPrompt: req.systemPrompt, wakeContextBlocks: [...req.wakeContextBlocks], prompt: req.prompt });
    return { runId: req.runId, sessionId: req.sessionId, runner: "mock-runner", model: "mock-model", text: "ok", durationMs: 1 };
  }));

  let waitForFleet = true;
  let contributorAborted = false;
  const slowA: WakeContributor = {
    id: "contrib-a",
    deadlineMs: 60_000,
    async contribute({ signal }) {
      current.contributorStarted.resolve();
      signal?.addEventListener("abort", () => { contributorAborted = true; }, { once: true });
      // Contributor A only finishes once buildSystemPrompt has issued its fleet request: a serial
      // contributors-then-prompt order would never get here, and ADD-A would be missing below.
      if (waitForFleet && !(await untilAborted(current.fleetRequested.promise.then(() => true), signal))) return null;
      return { systemPromptAdditions: ["ADD-A"], contextBlocks: ["CTX-A"] };
    },
  };
  const fastB: WakeContributor = {
    id: "contrib-b",
    deadlineMs: 60_000,
    async contribute() {
      return { systemPromptAdditions: ["ADD-B"], contextBlocks: ["CTX-B"] };
    },
  };
  const deadlineC: WakeContributor = {
    id: "contrib-deadline",
    deadlineMs: 1,
    async contribute({ signal }) {
      // Never resolves on its own; only its deadline ends it.
      await untilAborted(new Promise<never>(() => {}), signal);
      return { systemPromptAdditions: ["SHOULD-TIME-OUT"] };
    },
  };
  engine.registerWakeContributor(slowA);
  engine.registerWakeContributor(fastB);
  engine.registerWakeContributor(deadlineC);

  // 1. Overlap: each of contributor A and buildSystemPrompt waits on the other having started.
  await engine.runTurn({
    sessionKey: "overlap-channel",
    prompt: "hello",
    principal, // chatType: "channel" -> shared audience (PRIVATE.md excluded)
  });
  assert.equal(fleetHits, 1);
  assert.equal(captured.length, 1);
  // Exact prompt bytes, registration order (A before B even though B finished first),
  // shared audience filtering (SOUL.md included, PRIVATE.md excluded), and deadline enforcement.
  assert.equal(captured[0].systemPrompt, [
    "Base system prompt",
    observeFirst,
    workDiscipline,
    "## SOUL.md\n\nShared soul guidance",
    "Fleet shared prompt",
    "ADD-A",
    "ADD-B",
    replyStyle,
  ].join("\n\n"));
  assert.deepEqual(captured[0].wakeContextBlocks, ["CTX-A", "CTX-B"]);

  // 2. Inherited system prompt bypasses buildSystemPrompt completely (0 extra fleet HTTP hits)
  // while still running contributors and loading taskBootstrap on ingressSeq === 1.
  waitForFleet = false;
  current = phase();
  const hitsBefore = fleetHits;
  await engine.runTurn({
    sessionKey: "inherited-child",
    prompt: "child task",
    lane: "subagent",
    principal: { ...principal, chatType: "direct" },
    inheritedSystemPrompt: { text: "PARENT EXACT BYTES", additions: ["ADD-A"], bootstrapPaths: ["SOUL.md"] },
    bootstrapFiles: [{ path: "TASK.md" }],
  });
  assert.equal(fleetHits, hitsBefore, "inheritedSystemPrompt must not call buildSystemPrompt");
  assert.equal(captured[1].systemPrompt, ["PARENT EXACT BYTES", "ADD-B", replyStyle].join("\n\n"));
  assert.match(captured[1].prompt, /## PRIVATE\.md\n\nPrivate DM only guidance/);
  assert.match(captured[1].prompt, /## TASK\.md\n\nTask-specific bootstrap/);
  assert.doesNotMatch(captured[1].prompt, /Shared soul guidance/);

  // 3. Aborting once both are in flight cancels the fleet fetch and the contributors.
  waitForFleet = true;
  current = phase(new Promise<void>(() => {})); // the fleet prompt never arrives on its own
  const aborting = current;
  const ac = new AbortController();
  void Promise.all([aborting.fleetRequested.promise, aborting.contributorStarted.promise])
    .then(() => ac.abort(new Error("caller-aborted")));
  await assert.rejects(engine.runTurn({ sessionKey: "abort-session", prompt: "abort me", principal, signal: ac.signal }), /caller-aborted/);
  assert.equal(contributorAborted, true, "contributors observe the turn abort");
  await aborting.fleetClosed.promise; // the in-flight fleet request is cancelled, not left to its timeout
  assert.equal(captured.length, 2, "an aborted turn never reaches the runner");
});

test("a failed system prompt build aborts the turn's still-running wake contributors before runTurn rejects", { timeout: 15_000 }, async (t) => {
  const { engine } = engineFixture(t, (cfg, dir) => {
    // A bootstrap symlink loop makes readBootstrapPrompt (and so buildSystemPrompt) reject with ELOOP.
    symlinkSync("LOOP.md", path.join(dir, "LOOP.md"));
    cfg.agent.bootstrapFiles = [{ path: "LOOP.md", lanes: ["user"] }];
  });
  let runnerCalls = 0;
  engine.registerRunner(mockRunner("mock-runner", async (req) => {
    runnerCalls++;
    return { runId: req.runId, sessionId: req.sessionId, runner: "mock-runner", model: "mock-model", text: "ok", durationMs: 1 };
  }));
  const order: string[] = [];
  let contributorSignal: AbortSignal | undefined;
  let contribution: Promise<unknown> | undefined;
  engine.registerWakeContributor({
    id: "no-deadline",
    deadlineMs: 0, // no deadline: before the fix, only the turn ending could ever release it
    contribute({ signal }) {
      contributorSignal = signal;
      order.push("contributor-started");
      return contribution = new Promise<null>((resolve) => {
        signal?.addEventListener("abort", () => {
          order.push("contributor-aborted");
          resolve(null);
        }, { once: true });
      }).finally(() => order.push("contributor-settled"));
    },
  });

  await assert.rejects(engine.runTurn({ sessionKey: "prompt-fails", prompt: "hello", principal: { ...principal, chatType: "direct" }, lane: "user" }),
    (error: NodeJS.ErrnoException) => {
      order.push("runTurn-rejected");
      assert.equal(error.code, "ELOOP", "the original prompt-build error is rethrown");
      return true;
    });
  assert.ok(contributorSignal, "the contributor ran concurrently with the prompt build");
  assert.equal(contributorSignal.aborted, true);
  assert.deepEqual(order, ["contributor-started", "contributor-aborted", "contributor-settled", "runTurn-rejected"]);
  await contribution;
  assert.equal(runnerCalls, 0);
  assert.equal(engine.listActiveTurns().length, 0);
});

test("a runner failure after host tools ran records those calls on the branch without finishing the turn or advancing the handle", { timeout: 15_000 }, async (t) => {
  const { db, transcripts, engine } = engineFixture(t, (cfg) => {
    cfg.runtime.contextStrategy = "append";
  });
  const sessionKey = "partial-tools";
  const watchdog = Object.assign(new Error("Codex post-ack idle watchdog fired"), {
    partialToolCalls: [
      { toolCallId: "call-1", toolName: "write_file", args: { path: "notes.md" }, resultText: "wrote notes.md", isError: false, durationMs: 4 },
      { toolCallId: "call-2", toolName: "deploy", args: { env: "staging" }, resultText: "deploy failed", isError: true, durationMs: 9 },
    ],
  });
  let mode: "ok" | "fail" | "rewind-then-fail" = "ok";
  const seen: Array<{ nativeHandleId?: string | null; prompt: string }> = [];
  engine.registerRunner(mockRunner("mock-runner", async (req) => {
    seen.push({ nativeHandleId: req.nativeHandleId, prompt: req.prompt });
    if (mode === "fail") throw watchdog;
    if (mode === "rewind-then-fail") {
      // An edit/rewind lands while the turn runs: its partial tool calls belong to an abandoned branch.
      db.appendEvent(req.sessionId, { parentEventId: null, kind: "user", role: "user", payload: { text: "Edited from the start" } });
      throw watchdog;
    }
    return { runId: req.runId, sessionId: req.sessionId, runner: "mock-runner", model: "mock-model", text: "first reply",
      durationMs: 1, nativeHandleId: "native-1" };
  }, true));

  const first = await engine.runTurn({ sessionKey, prompt: "first", principal });
  const handle = db.getBackendHandle(first.sessionId, "mock-runner");
  assert.equal(handle?.nativeHandleId, "native-1");

  mode = "fail";
  await assert.rejects(engine.runTurn({ sessionKey, prompt: "mutate things", principal }), (error) => {
    assert.equal(error, watchdog, "the runner's own error is rethrown unchanged");
    return true;
  });
  assert.equal(seen[1].nativeHandleId, "native-1");
  const branch = transcripts.readActiveBranch(first.sessionId)!;
  const failedTurn = branch.events.slice(branch.events.findIndex((event) => event.kind === "user" && event.payload.text === "mutate things"));
  const failedRunId = failedTurn.find((event) => event.kind === "tool_call")?.runId ?? undefined;
  assert.ok(failedRunId && failedRunId !== first.runId);
  assert.deepEqual(failedTurn.map((event) => [event.kind, event.payload.toolCallId, event.payload.toolName]), [
    ["user", undefined, undefined],
    ["tool_call", "call-1", "write_file"],
    ["tool_result", "call-1", "write_file"],
    ["tool_call", "call-2", "deploy"],
    ["tool_result", "call-2", "deploy"],
  ], "completed tool calls are durable; no assistant reply is recorded for the failed turn");
  assert.deepEqual(failedTurn[1].payload.args, { path: "notes.md" });
  assert.equal(failedTurn[2].payload.text, "wrote notes.md");
  assert.equal(failedTurn[4].payload.isError, true);
  assert.ok(failedTurn.slice(1).every((event) => event.runId === failedRunId));
  assert.deepEqual(db.getBackendHandle(first.sessionId, "mock-runner"), handle, "the backend handle does not advance");
  const sql = new DatabaseSync(db.dbPath, { readOnly: true });
  t.after(() => sql.close());
  assert.equal(sql.prepare("SELECT status FROM ingress_dispatches WHERE event_id = ?").get(failedTurn[0].eventId)?.status, "interrupted");

  // Under the branch fence: calls from a turn whose branch was rewound are not grafted onto the new branch.
  mode = "rewind-then-fail";
  await assert.rejects(engine.runTurn({ sessionKey, prompt: "rewound", principal }), (error) => error === watchdog);
  const rewound = transcripts.readActiveBranch(first.sessionId)!;
  assert.deepEqual(rewound.events.filter((event) => event.kind === "tool_call" || event.kind === "tool_result"), []);
  const partialRows = sql.prepare("SELECT COUNT(*) AS n FROM events WHERE session_id = ? AND idempotency_key GLOB 'turn:*:partial:*'")
    .get(first.sessionId) as { n: number };
  assert.equal(partialRows.n, 4, "only the first failed turn's calls were recorded");
});

test("incremental Pi journaling skips redundant header serialization and full event decode while preserving all durability invariants", (t) => {
  const { db, reader } = storeFixture(t);
  const ingressInput: IngestMessageInput = {
    eventKey: "pi-msg-1",
    sessionKey: "pi-session",
    prompt: "Run tools",
    principal,
    occurredAt: 100,
  };
  const accepted = db.commitIngress(ingressInput);
  const { sessionId, conversationId } = accepted;
  const ingressEventId = accepted.eventId!;
  assert.equal(db.claimIngressDispatch(ingressEventId, "run-1"), true);

  let headerStringifyCount = 0;
  const trackedHeader = {
    type: "session",
    id: sessionId,
    toJSON() {
      headerStringifyCount++;
      return { type: "session", id: sessionId };
    },
  };

  const req: TurnCommitRequest = {
    agentId: "test-agent",
    sessionId,
    conversationId,
    sessionKey: ingressInput.sessionKey,
    runId: "run-1",
    lane: "user",
    contextStrategy: "append",
    prompt: ingressInput.prompt,
    principal,
    systemPrompt: "",
    wakeContextBlocks: [],
    commitContext: {
      rewriteGeneration: "0",
      ingressEventId,
      branchLeafEventId: ingressEventId,
      representedEventIds: [],
    },
  };

  // Step 1: initial journalPiStep creates pi_session_meta (serializes header ONCE) + tool_call + provisional tool_result
  const provKey = "pi:run-1:asst-1:result:tc-1";
  db.journalPiStep(req, "0", {
    header: trackedHeader,
    entries: [
      { id: "prompt-1", parentId: null } as { id: string },
      { id: "asst-1", parentId: "prompt-1" } as { id: string },
    ],
    events: [
      {
        kind: "tool_call", role: "assistant", idempotencyKey: "pi:run-1:asst-1:call:tc-1",
        payload: { toolCallId: "tc-1", toolName: "lookup", args: { q: 1 } },
      },
    ],
  });
  assert.equal(headerStringifyCount, 1);

  // Step 2: provisional tool_result journaled — header MUST NOT be re-serialized
  db.journalPiStep(req, "0", {
    header: trackedHeader,
    entries: [{ id: provKey, parentId: "asst-1" } as { id: string }],
    events: [
      {
        kind: "tool_result", role: "tool", trustTier: "tool_output", idempotencyKey: provKey,
        payload: { toolCallId: "tc-1", toolName: "lookup", text: "ok", isError: false },
      },
    ],
  });
  assert.equal(headerStringifyCount, 1);

  // Step 3: native tool_result replaces provisional entry in pi_entries and deduplicates canonical event
  db.journalPiStep(req, "0", {
    header: trackedHeader,
    entries: [{ id: "native-res-1", parentId: "asst-1" } as { id: string }],
    events: [
      {
        kind: "tool_result", role: "tool", trustTier: "tool_output", idempotencyKey: provKey,
        payload: { toolCallId: "tc-1", toolName: "lookup", text: "ok", isError: false },
      },
    ],
  }, [provKey]);
  assert.equal(headerStringifyCount, 1);

  // Verify provisional entry was deleted and native entry remains
  const midEntries = db.loadPiSession(sessionId)!.entries as Array<{ id: string }>;
  assert.deepEqual(midEntries.map((e) => e.id), ["prompt-1", "asst-1", "native-res-1"]);

  // Reopen a fresh StateDb (cold knownPiMeta cache) and journal another step:
  // header MUST still NOT be serialized because pi_session_meta already exists on disk!
  const reopened = new StateDb(db.dbPath);
  t.after(() => reopened.close());
  reopened.journalPiStep(req, "0", {
    header: trackedHeader,
    entries: [{ id: "asst-2", parentId: "native-res-1" } as { id: string }],
    events: [
      {
        kind: "tool_call", role: "assistant", idempotencyKey: "pi:run-1:asst-2:call:tc-2",
        payload: { toolCallId: "tc-2", toolName: "verify", args: {} },
      },
    ],
  });
  assert.equal(headerStringifyCount, 1, "Cold StateDb must check pi_session_meta existence before JSON.stringify(header)");

  // Prove finishTurn skips full row decode (mapEvent/JSON.parse) for already-journaled events:
  // Corrupt payload_json on an already-journaled tool_call row; finishTurn must still succeed
  // AND include its event_id in represented so backend_handles gap check passes!
  const sql = new DatabaseSync(db.dbPath);
  t.after(() => sql.close());
  const originalToolCallRow = sql.prepare("SELECT event_id, payload_json FROM events WHERE session_id = ? AND idempotency_key = ?")
    .get(sessionId, "pi:run-1:asst-1:call:tc-1") as { event_id: string; payload_json: string };
  sql.prepare("UPDATE events SET payload_json = '{unparseable' WHERE event_id = ?").run(originalToolCallRow.event_id);

  // Finish turn with all turn events (3 already journaled + 1 new final assistant reply)
  db.finishTurn(
    req,
    {
      runId: "run-1",
      sessionId,
      runner: "pi",
      model: "test-model",
      text: "Final reply",
      durationMs: 10,
      nativeHandleId: sessionId,
    },
    {
      header: trackedHeader,
      entries: [{ id: "asst-final", parentId: "asst-2" } as { id: string }],
      activeLeafId: "asst-final",
      rewriteGeneration: "0",
      events: [
        {
          kind: "tool_call", role: "assistant", idempotencyKey: "pi:run-1:asst-1:call:tc-1",
          payload: { toolCallId: "tc-1", toolName: "lookup", args: { q: 1 } },
        },
        {
          kind: "tool_result", role: "tool", trustTier: "tool_output", idempotencyKey: provKey,
          payload: { toolCallId: "tc-1", toolName: "lookup", text: "ok", isError: false },
        },
        {
          kind: "tool_call", role: "assistant", idempotencyKey: "pi:run-1:asst-2:call:tc-2",
          payload: { toolCallId: "tc-2", toolName: "verify", args: {} },
        },
        {
          kind: "assistant", role: "assistant", idempotencyKey: "pi:run-1:asst-final",
          visibility: { display: "Final reply" },
          payload: { text: "Final reply" },
        },
      ],
    },
  );
  assert.equal(headerStringifyCount, 1);

  // Restore payload_json so reader can decode full branch
  sql.prepare("UPDATE events SET payload_json = ? WHERE event_id = ?").run(originalToolCallRow.payload_json, originalToolCallRow.event_id);

  const branch = reader.readActiveBranch(sessionId)!;
  assert.deepEqual(
    branch.events.map((e) => e.kind),
    ["user", "tool_call", "tool_result", "tool_call", "assistant"],
  );
  assert.equal(db.loadPiSession(sessionId)?.activeLeafId, "asst-final");
  assert.equal(db.getBackendHandle(sessionId, "pi")?.coveredThroughSeq, branch.maxSeq);
  assert.equal(
    sql.prepare("SELECT status FROM ingress_dispatches WHERE event_id = ?").get(ingressEventId)?.status,
    "settled",
  );

  // Rollback safety: failed first appendPiEntries must NOT poison knownPiMeta
  const rb = db.commitIngress({ ...ingressInput, eventKey: "rb-msg", sessionKey: "pi-rollback" });
  const rbReq: TurnCommitRequest = {
    ...req,
    sessionId: rb.sessionId,
    conversationId: rb.conversationId,
    sessionKey: "pi-rollback",
    runId: "rb-run",
    commitContext: {
      rewriteGeneration: "0",
      ingressEventId: rb.eventId!,
      branchLeafEventId: rb.eventId!,
      representedEventIds: [],
    },
  };
  let rbHeaderCount = 0;
  const rbHeader = {
    toJSON() {
      rbHeaderCount++;
      return { type: "session", id: rb.sessionId };
    },
  };
  assert.throws(() => db.finishTurn(
    rbReq,
    { runId: "rb-run", sessionId: rb.sessionId, runner: "pi", model: "m", text: "x", durationMs: 0, nativeHandleId: rb.sessionId },
    {
      header: rbHeader,
      entries: [{ id: "e1" }],
      activeLeafId: "e1",
      events: [{ kind: "assistant", role: "assistant", payload: { text: "bad" }, parentEventId: "missing" }],
    },
  ), /FOREIGN KEY/);
  assert.equal(rbHeaderCount, 1);
  assert.equal(db.loadPiSession(rb.sessionId), null);

  // Retry succeeds and creates pi_session_meta cleanly
  db.finishTurn(
    rbReq,
    { runId: "rb-run", sessionId: rb.sessionId, runner: "pi", model: "m", text: "ok", durationMs: 0, nativeHandleId: rb.sessionId },
    {
      header: rbHeader,
      entries: [{ id: "e1" }],
      activeLeafId: "e1",
      events: [{ kind: "assistant", role: "assistant", payload: { text: "ok" } }],
    },
  );
  assert.equal(rbHeaderCount, 2);
  assert.equal(db.loadPiSession(rb.sessionId)?.activeLeafId, "e1");

  // Represented-ID gap check: unseen queued user message prevents handle advancement
  const queued = db.commitIngress({ ...ingressInput, eventKey: "pi-msg-2", prompt: "unseen", principal: { ...principal, messageId: "m-2" } });
  const gapReq: TurnCommitRequest = {
    ...req,
    runId: "run-gap",
    nativeHandleId: sessionId,
    coveredThroughSeq: branch.maxSeq,
    commitContext: {
      rewriteGeneration: "0",
      ingressEventId,
      branchLeafEventId: queued.eventId!,
      representedEventIds: [],
    },
  };
  db.finishTurn(
    gapReq,
    { runId: "run-gap", sessionId, runner: "pi", model: "m", text: "reply", durationMs: 0, nativeHandleId: sessionId },
    {
      header: trackedHeader,
      entries: [{ id: "asst-gap", parentId: "asst-final" } as { id: string }],
      activeLeafId: "asst-gap",
      rewriteGeneration: "0",
      events: [{ kind: "assistant", role: "assistant", idempotencyKey: "pi:run-gap:final", payload: { text: "reply" } }],
    },
  );
  assert.equal(db.getBackendHandle(sessionId, "pi"), null, "Unseen ingress must clear backend handle");

  // Branch rewriteGeneration fence: rewinding leaf rejects stale journalPiStep & finishTurn of an in-flight run
  assert.equal(db.claimIngressDispatch(queued.eventId!, "run-stale"), true);
  const staleReq: TurnCommitRequest = { ...req, runId: "run-stale", commitContext: { ...req.commitContext!, ingressEventId: queued.eventId! } };
  db.appendEvent(sessionId, { parentEventId: ingressEventId, kind: "assistant", role: "assistant", payload: { text: "Edited" } });
  assert.throws(() => db.journalPiStep(staleReq, "0", {
    header: trackedHeader,
    entries: [{ id: "stale-entry" }],
  }), /branch changed/);
  assert.throws(() => db.finishTurn(
    staleReq,
    { runId: "run-stale", sessionId, runner: "pi", model: "m", text: "stale", durationMs: 0, nativeHandleId: sessionId },
    { header: trackedHeader, entries: [{ id: "stale-final" }], activeLeafId: "stale-final", rewriteGeneration: "0" },
  ), /branch changed/);
  // A delayed replay of the already-committed run-1 is a clean no-op, not a rewind.
  const leafBefore = db.loadPiSession(sessionId)?.activeLeafId;
  db.finishTurn(
    req,
    { runId: "run-1", sessionId, runner: "pi", model: "m", text: "stale", durationMs: 0, nativeHandleId: sessionId },
    { header: trackedHeader, entries: [{ id: "stale-final" }], activeLeafId: "stale-final", rewriteGeneration: "0" },
  );
  assert.equal(db.loadPiSession(sessionId)?.activeLeafId, leafBefore);
  assert.ok(!(db.loadPiSession(sessionId)!.entries as Array<{ id: string }>).some(({ id }) => id === "stale-final"));
});
