import assert from "node:assert/strict";
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import type { OodaRunner } from "@unblocklabs/ooda-sdk";
import codexPlugin from "../src/index.ts";

/**
 * Run one turn against a mock Codex app-server; `afterStart` is JS run after turn/start (with `send`, `sleep`, `ev`, `done`,
 * and `onReply(id)`, called when the host answers a server request).
 */
async function runTurn(t: TestContext, afterStart: string) {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-codex-idle-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const script = path.join(dir, "mock-codex.mjs");
  await writeFile(script, `#!/usr/bin/env node
import { createInterface } from "node:readline";
const send = (msg) => console.log(JSON.stringify(msg));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const ev = (method, params = {}) => send({ method, params: { threadId: "thr-1", turnId: "turn-1", ...params } });
const cmd = { type: "commandExecution", id: "cmd-1", command: "sleep 1" };
const done = () => send({ method: "turn/completed", params: { threadId: "thr-1",
  turn: { id: "turn-1", status: "completed", items: [{ type: "agentMessage", id: "m1", text: "done" }] } } });
let onReply = (_id) => {};
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method } = JSON.parse(line);
  if (method === undefined) onReply(id);
  else if (method === "initialize") send({ id, result: {} });
  else if (method === "thread/start") send({ id, result: { thread: { id: "thr-1" } } });
  else if (method === "turn/start") {
    send({ id, result: { turn: { id: "turn-1", status: "inProgress", items: [] } } });
    void (async () => { ${afterStart} })();
  }
}
`, "utf8");
  await chmod(script, 0o755);
  let runner: OodaRunner | undefined;
  await codexPlugin.register({
    host: {
      sdkApiVersion: 1, sdkMinorVersion: 6, agentId: "test", workspace: dir, stateDir: dir, configPath: path.join(dir, "ooda.json"),
      pluginConfig: { command: script, killGraceMs: 0, idleTimeoutSec: 0.3 },
      defaults: { autoApproveRunnerPrompts: true, claudeIdleTimeoutSec: 0, thinkingLevel: "off" },
      logger: { debug() {}, info() {}, warn() {}, error() {} },
      listTools: () => [{ name: "slow", label: "slow", description: "slow", parameters: { type: "object", properties: {} } }],
      executeTool: async () => { await delay(900); return { content: [{ type: "text", text: "ok" }] }; },
    } as never,
    registerRunner(r: OodaRunner) { runner = r; },
    registerTool() {}, registerService() {}, registerMedium() {}, registerWakeContributor() {}, registerObservationSink() {},
  } as never);
  assert.ok(runner);
  t.after(() => runner?.dispose());
  return runner.runTurn({
    runId: "r1", sessionId: "s1", sessionKey: "s1", lane: "cli", principal: { medium: "cli", chatType: "internal" },
    prompt: "go", systemPrompt: "", contextStrategy: "situated", wakeContextBlocks: [], recentEvents: [],
  });
}

test("codex idle watchdog pauses through native and host tool calls longer than the idle window", { timeout: 10_000 }, async (t) => {
  const res = await runTurn(t, `
    ev("item/started", { item: cmd }); await sleep(900); ev("item/completed", { item: { ...cmd, status: "completed", exitCode: 0 } });
    onReply = (id) => { if (id === 99) done(); };
    send({ id: 99, method: "item/tool/call", params: { threadId: "thr-1", turnId: "turn-1", callId: "c1", tool: "slow", arguments: {} } });`);
  assert.equal(res.text, "done");
  assert.deepEqual(res.toolCalls?.map(({ toolCallId }) => toolCallId), ["cmd-1", "c1"]);
});

test("codex idle watchdog resumes once tools complete and fires on a later stall", { timeout: 10_000 }, async (t) => {
  // The completed tool in partialToolCalls proves the timeout fired after the 600ms tool, not during it.
  await assert.rejects(runTurn(t, `
    ev("item/started", { item: cmd }); await sleep(600); ev("item/completed", { item: { ...cmd, status: "completed", exitCode: 0 } });`),
  (err: { failure?: { code?: string }; partialToolCalls?: { toolCallId: string; isError: boolean }[] }) => {
    assert.equal(err.failure?.code, "idle_timeout");
    assert.deepEqual(err.partialToolCalls?.map(({ toolCallId, isError }) => ({ toolCallId, isError })), [{ toolCallId: "cmd-1", isError: false }]);
    return true;
  });
});
