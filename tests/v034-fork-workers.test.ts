import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { Principal } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { observeFirst } from "../src/core/prompt.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { responsesServer, type ResponsesReply } from "./helpers/responses-server.ts";

const principal: Principal = { medium: "cli", chatType: "direct", userId: "owner" };
type Item = { role?: string; type?: string; content?: unknown; output?: unknown; name?: string };
type Body = { model: string; tools: { name: string; description?: string }[]; input: Item[]; prompt_cache_key?: string };
type Wire = { body: Body; sessionHeader: string | string[] | undefined };

const text = (item: Item | undefined): string => typeof item?.content === "string" ? item.content
  : Array.isArray(item?.content) ? item.content.map((part: { text?: string }) => part.text ?? "").join("") : typeof item?.output === "string" ? item.output : JSON.stringify(item?.output ?? "");
const lastUser = (input: Item[]) => input.findLastIndex(({ role }) => role === "user");
/** Tool outputs the model has seen since the turn's latest user message (its step within the turn). */
const outputsSinceUser = (input: Item[]) => input.slice(lastUser(input) + 1).filter(({ type }) => type === "function_call_output");
/** Any user message, not the last one: a tool hint can follow the handoff. */
const isWorkerFork = (body: Body) => body.input.some((item) => item.role === "user" && text(item).includes("focused worker forked"));
/** Tool outputs since the parent's own prompt: subagent-update steers may land mid-turn as later user messages. */
const outputsSincePrompt = (input: Item[], prompt: string) =>
  input.slice(input.findIndex((item) => item.role === "user" && text(item) === prompt) + 1).filter(({ type }) => type === "function_call_output");

const lookup: Parameters<OodaDaemon["tools"]["register"]>[0] = {
  name: "lookup", label: "Lookup", description: "Read a repo fact", readOnly: true,
  parameters: { type: "object", properties: { key: { type: "string" } }, required: ["key"] },
  async execute(args) { return { content: [{ type: "text", text: `fact:${String(args.key)}` }] }; },
};

async function forkDaemon(t: TestContext, reply: (body: Body) => ResponsesReply | Promise<ResponsesReply>, configure?: (cfg: ReturnType<typeof defaultConfig>) => void,
  onCliWake?: () => void) {
  const dir = await mkdtemp(join(tmpdir(), "ooda-v034-"));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir: dir, skillsDirs: [], systemPrompt: "Base" });
  cfg.runtime.timeoutSec = 10;
  // Parent turns think "high"; a fresh worker would get "low" on fixture-worker. A fork must inherit the parent's route.
  Object.assign(cfg.runtime, { model: "fixture-parent", thinkingLevel: "high", thinkingLevelByLane: { subagent: "low" } });
  cfg.subagents.defaultModel = "fixture-worker";
  const wire: Wire[] = [];
  const { baseUrl } = await responsesServer<Body>(t, (body, headers) => {
    wire.push({ body, sessionHeader: headers.session_id });
    return reply(body);
  });
  cfg.runtime.providers["codex-lb"] = { api: "openai-responses", baseUrl, apiKey: "fixture",
    models: [{ id: "fixture-parent" }, { id: "fixture-worker" }] };
  configure?.(cfg);
  const configPath = join(dir, "ooda.json");
  await writeFile(configPath, JSON.stringify(cfg));
  const daemon = new OodaDaemon(cfg, { localOnly: true, configPath, onCliWake });
  t.after(async () => {
    try { await daemon.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
  });
  daemon.tools.register(lookup);
  await daemon.start();
  return { wire, engine: daemon.engine, subagents: daemon.subagents, daemon };
}

test("scout once, then batch-forked workers replay the parent's exact prefix, route, and cache key", { timeout: 20_000 }, async (t) => {
  const scoutPrompt = "Scout the repo, then split it";
  const forbidden = "return await tools.subagents({ action: 'spawn', task: 'nested', wakeOnComplete: false });";
  const { wire, engine, subagents } = await forkDaemon(t, (body) => {
    const step = outputsSinceUser(body.input).length;
    if (isWorkerFork(body)) {
      const slice = text(body.input[lastUser(body.input)]).includes("Slice A") ? "A" : "B";
      // Worker A probes tools that are declared for cache parity but outside a leaf worker's grant.
      if (slice === "A" && step === 0) {
        return { calls: [{ name: "subagents", args: { action: "list" } }, { name: "codemode", args: { code: forbidden } }] };
      }
      return `${slice} done`;
    }
    const parentStep = outputsSincePrompt(body.input, scoutPrompt).length;
    if (parentStep === 0) return { call: { name: "codemode", args: { code: "return await tools.lookup({ key: 'layout' });" } } };
    if (parentStep === 1) {
      return { calls: ["Slice A", "Slice B"].map((task) => ({ name: "subagents", args: { action: "spawn", task, fork: true, wakeOnComplete: false } })) };
    }
    return "Parent done";
  }, (cfg) => { cfg.runtime.codemode.mode = "only"; });

  const parent = await engine.runTurn({ sessionKey: "v034-fork", principal, prompt: scoutPrompt });
  assert.equal(parent.text, "Parent done");
  await subagents.settleSession(parent.sessionId);
  const children = subagents.list(parent.sessionId);
  assert.equal(children.length, 2);

  const parentWire = wire.filter(({ body }) => !isWorkerFork(body));
  const spawnRequest = parentWire[1].body; // The request the model answered with both spawn calls.
  const spawned = outputsSincePrompt(parentWire[2].body.input, scoutPrompt).slice(1).map((item) => JSON.parse(text(item)) as { forked: boolean });
  assert.deepEqual(spawned.map(({ forked }) => forked), [true, true]);
  // tools[] is the parent's, verbatim: spawning is still declared, and the retired aliases never reach the model.
  assert.ok(spawnRequest.tools.some(({ name }) => name === "subagents"));
  assert.doesNotMatch(JSON.stringify(spawnRequest.tools), /sessions_spawn|spawn_orchestrator|report_progress/);

  for (const slice of ["A", "B"]) {
    const first = wire.find(({ body }) => isWorkerFork(body) && text(body.input[lastUser(body.input)]).includes(`Slice ${slice}`));
    assert.ok(first, `worker ${slice} sent a request`);
    const { body, sessionHeader } = first;
    assert.deepEqual(body.tools, spawnRequest.tools);
    const system = (b: Body) => b.input.filter(({ role }) => role === "system" || role === "developer");
    assert.ok(system(body).length);
    assert.deepEqual(system(body), system(spawnRequest));
    const prefix = spawnRequest.input.length;
    assert.deepEqual(body.input.slice(0, prefix), spawnRequest.input);
    assert.equal(body.input.length, prefix + 1);
    const handoff = text(body.input[prefix]);
    assert.match(handoff, /^You are a focused worker forked from the parent conversation — not the orchestrator/);
    assert.ok(handoff.includes(observeFirst));
    // The child may call report (registered deferred, callable from codemode), though the parent never declared it.
    assert.ok(handoff.includes("tools.report("), "a forked worker's handoff follows its own grant, not its parent's declarations");
    assert.match(handoff, new RegExp(`Your slice:\\nSlice ${slice}`));
    assert.equal(sessionHeader, parent.sessionId);
    assert.equal(body.prompt_cache_key, parent.sessionId);
    assert.equal(body.model, "fixture-parent");
  }
  for (const child of children) {
    assert.equal(child.status, "completed", child.error ?? undefined);
    assert.equal(child.model, "fixture-parent");
    assert.equal(child.telemetry?.thinkingLevel, "high");
    assert.equal(child.telemetry?.forked, true);
  }

  // Runtime enforcement: declared for parity but refused directly, and never even visible inside codemode.
  const workerA = children.find(({ resultText }) => resultText === "A done")!;
  const probe = wire.filter(({ body }) => isWorkerFork(body) && text(body.input[lastUser(body.input)]).includes("Slice A")).at(-1)!;
  const refusals = outputsSinceUser(probe.body.input).map(text);
  assert.equal(refusals.length, 2);
  assert.match(refusals[0], /Tool subagents is not available in this run/);
  assert.match(refusals[1], /tools\.subagents does not exist/);
  assert.deepEqual(subagents.list(workerA.childSessionId), []);
});

test("explicit fork: true fails loudly with an actionable error when the worker cannot fork", { timeout: 20_000 }, async (t) => {
  const { wire, engine, subagents } = await forkDaemon(t, (body) => outputsSinceUser(body.input).length ? "ok"
    : { call: { name: "subagents", args: { action: "spawn", task: "Slice", fork: true, runner: "claude-cli", wakeOnComplete: false } } });
  const { sessionId } = await engine.runTurn({ sessionKey: "v034-loud", principal, prompt: "Spawn on another backend" });
  assert.match(text(outputsSinceUser(wire.at(-1)!.body.input)[0]),
    /Cannot fork: the worker runs on the "claude-cli" backend[^]*Retry with fork: false and a self-contained task/);
  assert.throws(() => subagents.spawn({ parentSessionId: sessionId, principal, task: "Slice", fork: true, isOrchestrator: false, wakeOnComplete: false }),
    /Cannot fork: this parent is not a live Pi turn[^]*Retry with fork: false/);
  assert.deepEqual(subagents.list(sessionId), []);
});

test("subagents.workerForkDefault forks by default, fork: false still starts fresh, and non-forkable spawns fall back", { timeout: 20_000 }, async (t) => {
  const { wire, engine, subagents } = await forkDaemon(t, (body) => {
    if (isWorkerFork(body) || !body.input.some((item) => item.role === "user" && text(item) === "Split the work")) return "worker done";
    return outputsSincePrompt(body.input, "Split the work").length ? "Parent done" : { calls: [
      { name: "subagents", args: { action: "spawn", task: "Slice A", wakeOnComplete: false } },
      { name: "subagents", args: { action: "spawn", task: "Slice B", fork: false, wakeOnComplete: false } },
    ] };
  }, (cfg) => { cfg.subagents.workerForkDefault = true; });

  const parent = await engine.runTurn({ sessionKey: "v034-default", principal, prompt: "Split the work" });
  await subagents.settleSession(parent.sessionId);
  const parentWire = wire.filter(({ body }) => !isWorkerFork(body) && body.input.some((item) => item.role === "user" && text(item) === "Split the work"));
  const outputs = outputsSincePrompt(parentWire[1].body.input, "Split the work");
  assert.deepEqual(outputs.map((item) => (JSON.parse(text(item)) as { forked: boolean }).forked), [true, false]);
  const fresh = wire.find(({ body }) => text(body.input[lastUser(body.input)]).includes("Slice B"))!;
  assert.doesNotMatch(JSON.stringify(fresh.body.input), /Split the work/);
  assert.equal(fresh.body.model, "fixture-worker");
  assert.ok(wire.some(({ body }) => isWorkerFork(body) && text(body.input[lastUser(body.input)]).includes("Slice A")));

  // Default-on but not forkable (no live parent turn): a fresh worker, not an error.
  const fallback = subagents.spawn({ parentSessionId: parent.sessionId, principal, task: "Slice C", isOrchestrator: false, wakeOnComplete: false });
  assert.notEqual(fallback.telemetry?.forked, true);
  await subagents.settleSession(parent.sessionId);
});

test("a forked worker can call exactly its own grant: child-only tools deferred, parent-only tools hidden, tools[] byte-identical", { timeout: 20_000 }, async (t) => {
  const prompt = "Fork one worker";
  const probe = `const progress = await tools.report({ kind: "progress", phase: "verify", summary: "slice checked" });
    return JSON.stringify({ all: ALL_TOOLS.map((tool) => tool.name).sort(), reported: progress.reported });`;
  let probed: { all: string[]; reported: boolean } | undefined;
  const { wire, engine, subagents, daemon } = await forkDaemon(t, (body) => {
    if (isWorkerFork(body)) {
      const [output] = outputsSinceUser(body.input);
      if (!output) return { call: { name: "codemode", args: { code: probe } } };
      probed = JSON.parse(text(output).match(/\{"all".*\}/)![0]);
      return "A done";
    }
    return outputsSincePrompt(body.input, prompt).length ? "Parent done"
      : { call: { name: "subagents", args: { action: "spawn", task: "Slice A", fork: true, wakeOnComplete: false } } };
  }, (cfg) => { Object.assign(cfg.runtime.codemode, { mode: "only", inlineBudget: 1 }); }); // Leaves tools unlisted to whisper.
  const whispered: { lane: string; names: string[] }[] = [];
  Reflect.get(daemon, "toolScorers").set("probe", { id: "probe", async score(input: { lane: string; candidates: { name: string }[] }) {
    whispered.push({ lane: input.lane, names: input.candidates.map(({ name }) => name) });
    return [];
  } });

  const parent = await engine.runTurn({ sessionKey: "v041-fork-grant", principal, prompt });
  await subagents.settleSession(parent.sessionId);
  assert.equal(subagents.list(parent.sessionId)[0]?.resultText, "A done");
  const spawnRequest = wire.find(({ body }) => !isWorkerFork(body))!.body;
  const worker = wire.find(({ body }) => isWorkerFork(body))!.body;
  assert.equal(JSON.stringify(worker.tools), JSON.stringify(spawnRequest.tools), "the fork's tools[] bytes are the parent's");
  assert.ok(!JSON.stringify(spawnRequest.tools).includes('"name":"report"'), "the parent never declared report");

  assert(probed);
  assert.equal(probed.reported, true, "a child-only tool is callable from codemode on a fork");
  assert.ok(probed.all.includes("report") && probed.all.includes("lookup"));
  assert.ok(probed.all.includes("objectives"), "a child may read goals");
  for (const parentOnly of ["sessions_spawn", "subagents"]) assert.ok(!probed.all.includes(parentOnly), parentOnly);
  assert.ok(!probed.all.includes("report_outcome"), "a worker has no objective to report on");
  const childWhisper = whispered.find(({ lane }) => lane === "subagent");
  assert(childWhisper);
  for (const name of childWhisper.names) assert.ok(probed.all.includes(name), `whispered ${name} is callable on the fork`);
});

test("a worker keeps its parent's exact objectives schema: Mouth's full one, an orchestrator's read-only one", { timeout: 20_000 }, async (t) => {
  const isOrchestrator = (body: Body) => body.input.some((item) => item.role !== "user" && text(item).includes("OODA Loop Orchestrator"));
  const split = new Set<boolean>();
  const fork = (task: string) => ({ name: "subagents", args: { action: "spawn", task, fork: true, wakeOnComplete: false } });
  const { wire, engine, subagents } = await forkDaemon(t, (body) => {
    if (isWorkerFork(body)) return "slice done";
    const orchestrator = isOrchestrator(body);
    if (split.has(orchestrator)) return "ok";
    split.add(orchestrator);
    return { calls: orchestrator ? [fork("Inner slice")]
      : [fork("Outer slice"), { name: "objectives", args: { action: "start", objective: "Split the repo" } }] };
  }, (cfg) => { cfg.runtime.codemode.mode = "off"; cfg.subagents.cliOrchestration = true; }, () => {});
  const { sessionId } = await engine.runTurn({ sessionKey: "fork-objectives", principal, prompt: "Split it" });
  await subagents.settleSession(sessionId);
  const objectivesTool = (body: Body) => JSON.stringify(body.tools.find(({ name }) => name === "objectives"));
  const schemas = [false, true].map((orchestrator) => {
    const mine = wire.map(({ body }) => body).filter((body) => isOrchestrator(body) === orchestrator);
    const [parent, worker] = [mine.find((body) => !isWorkerFork(body))!, mine.find(isWorkerFork)!];
    assert.ok(parent && worker, `orchestrator=${orchestrator}`);
    assert.equal(JSON.stringify(worker.tools), JSON.stringify(parent.tools));
    return objectivesTool(parent);
  });
  assert.match(schemas[0], /"finish"/);
  assert.match(schemas[1], /Only the main session can change a goal/);
  assert.doesNotMatch(schemas[1], /"finish"/);
});

test("a forked worker's scribe starts on the turns it inherited before its own first turn ends", { timeout: 20_000 }, async (t) => {
  const isScribe = (body: Body) => JSON.stringify(body.input).includes("Raw Observation");
  let release = () => {};
  const scribed = new Promise<void>((resolve) => { release = resolve; });
  let scribedFirst = false;
  const { engine, subagents, daemon } = await forkDaemon(t, async (body) => {
    if (isScribe(body)) { release(); return "### Turn - logged"; }
    if (isWorkerFork(body)) {
      // The worker's first reply waits for the scribe, so a scribe that waited for the reply would never start.
      scribedFirst = await Promise.race([scribed.then(() => true), new Promise<boolean>((resolve) => { setTimeout(resolve, 5_000, false).unref(); })]);
      return "worker done";
    }
    if (!body.input.some((item) => text(item) === "Split it")) return "ok";
    return outputsSincePrompt(body.input, "Split it").length ? "Parent done"
      : { call: { name: "subagents", args: { action: "spawn", task: "Slice", fork: true, wakeOnComplete: false } } };
  }, (cfg) => {
    // The parent's own lane has no notebook, so the fork inherits an unlogged branch.
    Object.assign(cfg.runtime.compaction!, { strategy: "shadow-notebook",
      shadowNotebook: { model: "fixture-worker", requireCodemode: false, lanes: ["subagent"], minSessionTokens: 1_000_000, keepRecentTurns: 2 } });
  });
  const run = (prompt: string) => engine.runTurn({ sessionKey: "v034-scribe", principal, prompt });
  for (const prompt of ["one", "two", "three"]) await run(prompt);
  const { sessionId } = await run("Split it");
  await subagents.settleSession(sessionId);
  const [child] = subagents.list(sessionId);
  assert.equal(child!.telemetry?.forked, true);
  assert.equal(child!.resultText, "worker done");
  assert.equal(scribedFirst, true);
  assert.equal(daemon.db.notebookMeta(sessionId), undefined);
  assert.ok(daemon.db.notebookEntries(child!.childSessionId).length >= 1);
});

test("a restarted daemon recognizes the objective block its Pi transcript still replays", { timeout: 20_000 }, async (t) => {
  let cfg: ReturnType<typeof defaultConfig>;
  const { wire, engine, daemon } = await forkDaemon(t, () => "ok", (c) => { cfg = c; c.objectives.enabled = true; c.runtime.persistWakeContext = true; });
  const run = (on: typeof engine, prompt: string) => on.runTurn({ sessionKey: "v034-restart", principal, prompt });
  const blocks = () => wire.at(-1)!.body.input.filter((item) => /<open_objectives>[^]*"otherThreads":\[/.test(text(item))).length;
  const elsewhere = daemon.db.commitIngress({ eventKey: "x", sessionKey: "elsewhere", prompt: "hi", principal: { ...principal, channelId: "other" } });
  daemon.db.createObjective({ title: "Elsewhere", objective: "Blocked elsewhere", originConversationId: elsewhere.conversationId,
    originPrincipal: principal, originMedium: "cli", originAccountId: null, originChannelId: null, originThreadId: null,
    originChatType: "direct", authorityCeiling: { toolCap: ["read_file"], spawnerLane: "user" }, now: Date.now() });
  await run(engine, "one");
  assert.equal(blocks(), 1);
  await run(engine, "two");
  assert.equal(blocks(), 1, "replayed, not sent twice");
  await daemon.stop();

  const restart = async (register: boolean) => {
    const next = new OodaDaemon(cfg!, { localOnly: true, configPath: join(cfg!.agent.workspace, "ooda.json") });
    t.after(() => next.stop());
    if (register) next.tools.register(lookup);
    await next.start();
    return next;
  };
  const same = await restart(true);
  const { sessionId } = await run(same.engine, "three");
  assert.equal(blocks(), 1, "a restart does not send it again");
  assert.equal(same.db.persistedWakeContext(sessionId).length, 1);
  await same.stop();

  // Without `lookup` the grant differs: the runner drops the old block, so this very turn needs it again.
  await run((await restart(false)).engine, "four");
  assert.equal(blocks(), 1);
});
