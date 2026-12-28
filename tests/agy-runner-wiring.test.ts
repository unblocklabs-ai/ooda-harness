import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import test, { type TestContext } from "node:test";
import type { Principal, RunnerTurnRequest } from "@unblocklabs/ooda-sdk";
import { defaultConfig, loadConfig } from "../src/config.ts";
import { mouthPrompt, orchestratorPrompt } from "../src/core/roles.ts";
import { describeCronRouting } from "../src/cron/routing.ts";
import { OodaDaemon } from "../src/daemon.ts";
import type { OodaConfig } from "../src/types.ts";
import { responsesServer } from "./helpers/responses-server.ts";
import { waitForChild } from "./helpers/subagents.ts";

const agyPackage = fileURLToPath(new URL("../packages/ooda-runner-agy", import.meta.url));
const principal: Principal = { medium: "api", chatType: "internal", userId: "tester" };

async function setup(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), "ooda-agy-wiring-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir: join(dir, "state"), skillsDirs: [] });
  Object.assign(cfg.api, { port: 0, socketPath: join(dir, "ooda.sock") });
  cfg.config.hotReload = false;
  cfg.cron.heartbeat.enabled = false;
  const configPath = join(dir, "ooda.json");
  const save = (next: OodaConfig) => writeFile(configPath, JSON.stringify(next));
  const boot = async () => {
    await save(cfg);
    const daemon = new OodaDaemon(loadConfig(configPath).config, { localOnly: true, configPath });
    t.after(() => daemon.stop());
    await daemon.start();
    return daemon;
  };
  return { dir, cfg, save, boot };
}

test("runtime.agyCli has defaults, validates, and agy-cli is a fallback and cron route", () => {
  const { runtime } = defaultConfig();
  assert.equal(runtime.claudeCli.model, "claude-opus-5-6");
  assert.deepEqual(runtime.agyCli, { command: "agy", model: "gemini-4-neon-medium", dangerouslySkipPermissions: true, mode: null,
    sandbox: false, agent: null, settings: null, idleTimeoutSec: 600 });
  const load = (value: unknown) => loadConfig(undefined, { authored: JSON.stringify({ runtime: value }) }).config;
  const cfg = load({ agyCli: { idleTimeoutSec: 0, extraArgs: ["--x"] }, fallbacks: [{ runner: "agy-cli" }, { runner: "agy-cli", model: "gemini-4-carbon-high" }] });
  assert.deepEqual([cfg.runtime.agyCli.command, cfg.runtime.agyCli.idleTimeoutSec, cfg.runtime.agyCli.extraArgs], ["agy", 0, ["--x"]]);
  assert.equal(cfg.runtime.fallbacks.length, 2);
  assert.throws(() => load({ agyCli: { idleTimeoutSec: -1 } }), /runtime/);
  assert.throws(() => load({ fallbacks: [{ runner: "agy-cli", provider: "google" }] }), /runtime/);
  assert.deepEqual(describeCronRouting(load({}), { payloadKind: "agentTurn", runner: "agy-cli", model: "gemini-4-carbon-high" } as never)?.routes[0],
    { runner: "agy-cli", model: "gemini-4-carbon-high" });
});

test("the daemon runs agy with runtime.agyCli merged under the plugin config, and fails over on a quota rejection", { timeout: 30_000 }, async (t) => {
  const { dir, cfg, boot } = await setup(t);
  const command = join(dir, "agy.mjs");
  await writeFile(command, `#!${process.execPath}
    let input = ""; for await (const chunk of process.stdin) input += chunk;
    const args = process.argv.slice(2);
    const send = (event) => console.log(JSON.stringify(event));
    send({ event: "init", conversation_id: "conv-1", init: {} });
    send({ event: "result", result: args.includes("--conversation")
      ? { conversation_id: "conv-1", status: "ERROR", response: "", error: "RESOURCE_EXHAUSTED: quota exceeded" }
      : { conversation_id: "conv-1", status: "SUCCESS", response: args.slice(args.indexOf("--model")).join(" ") } });`, { mode: 0o755 });
  const { baseUrl } = await responsesServer<unknown>(t, () => "pi fallback answer");
  cfg.runtime.backend = "agy-cli";
  Object.assign(cfg.runtime.agyCli, { command, model: "legacy-model", mode: "plan" });
  cfg.runtime.providers.backup = { baseUrl, api: "openai-responses", apiKey: "fixture", models: [{ id: "m" }] };
  cfg.runtime.fallbacks = [{ runner: "pi", provider: "backup", model: "m" }];
  cfg.plugins = [{ id: "ooda-runner-agy", package: agyPackage, config: { model: "plugin-model" } }];
  const daemon = await boot();
  const first = await daemon.engine.runTurn({ sessionKey: "agy:1", principal, prompt: "hi" });
  assert.match(first.text, /^--model plugin-model .*--mode plan$/);
  assert.equal(daemon.db.getBackendHandle(first.sessionId, "agy-cli")?.nativeHandleId, "conv-1");
  const second = await daemon.engine.runTurn({ sessionKey: "agy:1", principal, prompt: "again" });
  assert.deepEqual([second.runner, second.text], ["pi", "pi fallback answer"]);
  assert.equal(daemon.db.getBackendHandle(first.sessionId, "agy-cli"), null, "the unanswered prompt's conversation is never resumed");
});

test("a failed ooda-runner-agy reload keeps the applied runtime.agyCli", { timeout: 20_000 }, async (t) => {
  const { dir, cfg, save, boot } = await setup(t);
  const plugin = join(dir, "agy-plugin");
  await mkdir(plugin);
  await writeFile(join(plugin, "ooda.plugin.json"), JSON.stringify({ id: "ooda-runner-agy", name: "Agy", version: "1.0.0", sdkApiVersion: 1, entry: "./main.mjs" }));
  await writeFile(join(plugin, "main.mjs"), `export default { register(api) {
    api.registerService({ id: "agy", async start() {}, async stop() {}, onConfigReload() { throw new Error("no reload"); } }); } };`);
  cfg.plugins = [{ id: "ooda-runner-agy", package: plugin }];
  const daemon = await boot();
  const next = structuredClone(cfg);
  next.runtime.agyCli.model = "gemini-4-carbon-high";
  await save(next);
  const { failedPlugins, restartRequired } = await daemon.reloadConfig();
  assert.deepEqual(failedPlugins, ["ooda-runner-agy"]);
  assert.ok(restartRequired.includes("runtime"));
  assert.equal(daemon.cfg.runtime.agyCli.model, "gemini-4-neon-medium");
});

test("objectives assignments and spawn_orchestrator route each orchestrator to its own runner, model, and thinking level", { timeout: 20_000 }, async (t) => {
  const { cfg, boot } = await setup(t);
  // Only an owner may override the route of a pass on an existing goal (every assignment after a wave's first).
  const owner: Principal = { medium: "slack", channelId: "D1", chatType: "direct", userId: "U-owner", senderVerified: true };
  cfg.permissions.admin = ["U-owner"];
  const daemon = await boot();
  const children: Pick<RunnerTurnRequest, "model" | "thinkingLevel" | "sessionId">[] = [];
  let mouth: (req: RunnerTurnRequest) => Promise<void> = async () => {};
  for (const id of ["mouth", "claude-cli", "agy-cli"]) daemon.engine.registerRunner({
    id, capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false, enforcesHarnessToolList: true, supportsImages: false },
    async runTurn(req) {
      if (req.lane === "subagent") children.push(req);
      else await mouth(req);
      return { runId: req.runId, sessionId: req.sessionId, runner: id, model: req.model ?? "", durationMs: 0, text: "done" };
    },
    async steer() { return false; }, async abort() { return false; }, async dispose() {},
  });
  daemon.cfg.runtime.backend = "mouth";
  /** Calls one tool from a user turn, then reports [runner, model, thinkingLevel] for each orchestrator it started. */
  const started = async (tool: string, args: Record<string, unknown>) => {
    let details: { objective?: { objectiveId: string }; runs?: { runId: string }[]; runId?: string } = {};
    mouth = async (req) => {
      const out = await daemon.engine.executeTool(tool, args, req);
      assert.ok(!out.isError, JSON.stringify(out.content));
      details = out.details as typeof details;
    };
    await daemon.engine.runTurn({ sessionKey: "slack:D1", lane: "user", principal: owner, prompt: "go" });
    mouth = async () => {};
    const routes = [];
    for (const runId of details.runs?.map((run) => run.runId) ?? [details.runId!]) {
      const child = await waitForChild(daemon.subagents, runId);
      assert.ok(child);
      const request = children.find(({ sessionId }) => sessionId === child.childSessionId);
      routes.push([child.runner, request?.model, request?.thinkingLevel]);
    }
    return { routes, objectiveId: details.objective?.objectiveId };
  };

  const wave = await started("objectives", { action: "start", objective: "Compare vendors", assignments: [
    { task: "Claude pass", runner: "claude-cli", model: "claude-fable-5-2", thinkingLevel: "xhigh" },
    { task: "Gemini pass", runner: "agy-cli", model: "gemini-4-neon-high", thinkingLevel: "low" }] });
  assert.deepEqual(wave.routes, [["claude-cli", "claude-fable-5-2", "xhigh"], ["agy-cli", "gemini-4-neon-high", "low"]]);
  const next = await started("objectives", { action: "continue", objectiveId: wave.objectiveId,
    assignments: [{ task: "Follow up", runner: "agy-cli", model: "gemini-4-carbon-low", thinkingLevel: "high" }] });
  assert.deepEqual(next.routes, [["agy-cli", "gemini-4-carbon-low", "high"]]);

  const spawned = async (args: Record<string, unknown>) =>
    (await started("spawn_orchestrator", { objective: `Goal ${JSON.stringify(args)}`, ...args })).routes[0][0];
  assert.equal(await spawned({ runner: "agy-cli" }), "agy-cli");
  assert.equal(await spawned({ backend: "claude-cli" }), "claude-cli");
  assert.equal(await spawned({ runner: "agy-cli", backend: "claude-cli" }), "agy-cli");
  assert.equal(await spawned({}), "mouth", "no override keeps the default backend");
});

/** A daemon with the real agy plugin over a fake `agy` that logs each stdin message, and a scripted Mouth runner. */
async function realAgy(t: TestContext, edit: (cfg: OodaConfig) => void = () => {}) {
  const { dir, cfg, boot } = await setup(t);
  const command = join(dir, "agy.mjs");
  await writeFile(command, `#!${process.execPath}
    import { appendFileSync } from "node:fs";
    let input = ""; for await (const chunk of process.stdin) input += chunk;
    const args = process.argv.slice(2);
    appendFileSync(${JSON.stringify(join(dir, "agy.jsonl"))}, JSON.stringify({ model: args[args.indexOf("--model") + 1], content: JSON.parse(input).message.content }) + "\\n");
    console.log(JSON.stringify({ event: "result", result: { conversation_id: "conv-1", status: "SUCCESS", response: "agy finished" } }));`, { mode: 0o755 });
  cfg.plugins = [{ id: "ooda-runner-agy", package: agyPackage, config: { command } }];
  edit(cfg);
  const daemon = await boot();
  let mouth: (req: RunnerTurnRequest) => Promise<void> = async () => {};
  daemon.engine.registerRunner({
    id: "mouth", capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false, enforcesHarnessToolList: true, supportsImages: false },
    async runTurn(req) {
      if (req.lane === "user") await mouth(req);
      return { runId: req.runId, sessionId: req.sessionId, runner: "mouth", model: req.model ?? "", durationMs: 0, text: "done" };
    },
    async steer() { return false; }, async abort() { return false; }, async dispose() {},
  });
  if (daemon.cfg.runtime.backend === "pi") daemon.cfg.runtime.backend = "mouth";
  const user: Principal = { medium: "slack", channelId: "D1", chatType: "direct", userId: "U1", senderVerified: true };
  const turn = () => daemon.engine.runTurn({ sessionKey: "slack:D1", lane: "user", principal: user, prompt: "go" });
  const call = async (tool: string, args: Record<string, unknown>) => {
    let out: Awaited<ReturnType<typeof daemon.engine.executeTool>> | undefined;
    mouth = async (req) => { out = await daemon.engine.executeTool(tool, args, req); };
    const { sessionId } = await turn();
    mouth = async () => {};
    assert.ok(out);
    return { sessionId, isError: out.isError === true, text: JSON.stringify(out.content), details: out.details as { runId?: string; runs?: { runId: string }[] } };
  };
  const child = async ({ details }: Awaited<ReturnType<typeof call>>) => {
    const run = await waitForChild(daemon.subagents, details.runs?.[0].runId ?? details.runId!);
    assert.ok(run);
    return run;
  };
  const seen = async () => (await readFile(join(dir, "agy.jsonl"), "utf8")).trim().split("\n")
    .map((line) => JSON.parse(line) as { model: string; content: string });
  return { daemon, turn, call, child, seen };
}

test("the real agy plugin completes an objectives assignment whose prompt names no host tool", { timeout: 30_000 }, async (t) => {
  const f = await realAgy(t);
  const run = await f.child(await f.call("objectives", { action: "start", objective: "Review the parser",
    assignments: [{ task: "Read it and list bugs", runner: "agy-cli" }] }));
  assert.deepEqual([run.runner, run.status, run.resultText], ["agy-cli", "completed", "agy finished"]);
  const [{ content }] = await f.seen();
  assert.match(content, /You are the OODA Loop Orchestrator[^]*Read it and list bugs/);
  assert.doesNotMatch(content, /report\(|subagents\(|objectives\(|report_progress|Wait for or kill/);
});

test("Mouth on a runner without host tools is not told to delegate", { timeout: 30_000 }, async (t) => {
  const f = await realAgy(t, (cfg) => { cfg.runtime.backend = "agy-cli"; });
  await f.turn();
  const [{ content }] = await f.seen();
  assert.doesNotMatch(content, /You are Mouth|Worker fan-out|objectives\(|subagents\(/);
});

test("a runner-only override uses that runner's default model, and an unknown or unforkable one fails before anything is created", { timeout: 30_000 }, async (t) => {
  const f = await realAgy(t, (cfg) => {
    cfg.subagents.profiles.orchestrator = { model: "gpt-6.3-astra", provider: "openai" };
    cfg.subagents.defaultModel = "gpt-default";
  });
  const run = await f.child(await f.call("spawn_orchestrator", { objective: "Review it", runner: "agy-cli" }));
  assert.deepEqual([run.runner, run.model, run.status], ["agy-cli", null, "completed"]);
  assert.equal((await f.seen())[0].model, "gemini-4-neon-medium");
  const same = await f.child(await f.call("spawn_orchestrator", { objective: "Naming the default runner", runner: "mouth" }));
  assert.equal(same.model, "gpt-6.3-astra", "naming the configured runner is not a switch");

  const { db } = f.daemon;
  const count = () => db.listObjectives({}).length;
  const before = count();
  const unknown = await f.call("objectives", { action: "start", objective: "Never created", assignments: [{ task: "x", runner: "gemini" }] });
  assert.equal(unknown.isError, true);
  assert.match(unknown.text, /No runner registered: gemini \(registered: .*agy-cli.*mouth.*\)/);
  const forked = await f.call("spawn_orchestrator", { objective: "Never forked", runner: "agy-cli", fork: true });
  assert.equal(forked.isError, true);
  assert.match(forked.text, /Cannot fork: the orchestrator runs on the .*agy-cli.* backend/);
  assert.equal(count(), before);
  assert.equal(f.daemon.subagents.list(unknown.sessionId).length, 2);
});

test("orchestratorPrompt drops delegation only when told the runner cannot delegate", () => {
  assert.match(orchestratorPrompt({}), /subagents\([^]*Wait for or kill every child/);
  assert.doesNotMatch(orchestratorPrompt({}, { canDelegate: false }), /subagents\(|every child/);
});

test("Mouth is told runner and model are optional overrides", () => {
  assert.match(mouthPrompt({ objectives: true, director: false }),
    /profile, runner, model, and thinkingLevel are optional overrides of the profile default\./);
});

test("an unregistered profile runner fails over instead of throwing at spawn, and failover rebuilds the child role prompt per runner", { timeout: 30_000 }, async (t) => {
  // Direction 1: unregistered profile runner (claude-cli) fails over to real agy-cli -> role prompt omits host tools.
  const toAgy = await realAgy(t, (cfg) => {
    cfg.subagents.profiles.orchestrator = { runner: "claude-cli", fallbacks: [{ runner: "agy-cli" }] };
  });
  const runToAgy = await toAgy.child(await toAgy.call("spawn_orchestrator", { objective: "Fail over into agy" }));
  assert.deepEqual([runToAgy.status, runToAgy.resultText], ["completed", "agy finished"]);
  const [{ content: agyPrompt }] = await toAgy.seen();
  assert.match(agyPrompt, /You are the OODA Loop Orchestrator/);
  assert.doesNotMatch(agyPrompt, /report\(|subagents\(|objectives\(|Wait for or kill/);

  // Direction 2: agy-cli profile runner fails over to bridging runner -> role prompt restores delegation/reporting instructions.
  const { dir, cfg, boot } = await setup(t);
  const failingAgy = join(dir, "agy-fail.mjs");
  await writeFile(failingAgy, `#!${process.execPath}
    for await (const _ of process.stdin) {}
    console.log(JSON.stringify({ event: "result", result: { conversation_id: "conv-fail", status: "ERROR", response: "", error: "RESOURCE_EXHAUSTED: quota exceeded" } }));`, { mode: 0o755 });
  cfg.plugins = [{ id: "ooda-runner-agy", package: agyPackage, config: { command: failingAgy } }];
  cfg.subagents.profiles.orchestrator = { runner: "agy-cli", fallbacks: [{ runner: "codex-cli" }] };
  const daemon = await boot();
  const captured: RunnerTurnRequest[] = [];
  let mouthAction: (req: RunnerTurnRequest) => Promise<void> = async () => {};
  daemon.engine.registerRunner({
    id: "mouth", capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false, enforcesHarnessToolList: true, supportsImages: false },
    async runTurn(req) {
      await mouthAction(req);
      return { runId: req.runId, sessionId: req.sessionId, runner: "mouth", model: "m", durationMs: 0, text: "done" };
    },
    async steer() { return false; }, async abort() { return false; }, async dispose() {},
  });
  daemon.engine.registerRunner({
    id: "codex-cli", capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false, enforcesHarnessToolList: true, supportsImages: false },
    async runTurn(req) {
      captured.push(req);
      return { runId: req.runId, sessionId: req.sessionId, runner: "codex-cli", model: "m", durationMs: 0, text: "codex recovered" };
    },
    async steer() { return false; }, async abort() { return false; }, async dispose() {},
  });
  daemon.cfg.runtime.backend = "mouth";
  let spawnedRunId = "";
  mouthAction = async (req) => {
    const out = await daemon.engine.executeTool("spawn_orchestrator", { objective: "Fail over out of agy" }, req);
    assert.ok(!out.isError, JSON.stringify(out.content));
    spawnedRunId = (out.details as { runId: string }).runId;
  };
  await daemon.engine.runTurn({ sessionKey: "slack:D2", lane: "user",
    principal: { medium: "slack", channelId: "D2", chatType: "direct", userId: "U1", senderVerified: true }, prompt: "go" });
  const runFromAgy = await waitForChild(daemon.subagents, spawnedRunId);
  assert.deepEqual([runFromAgy?.status, runFromAgy?.resultText], ["completed", "codex recovered"]);
  assert.equal(captured.length, 1);
  assert.match(captured[0].systemPrompt, /subagents\(|report\(/);
});
