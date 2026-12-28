import assert from "node:assert/strict";
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import type { OodaRunner, RunnerTurnRequest } from "@unblocklabs/ooda-sdk";
import claudePlugin from "../src/index.ts";

test("claude runner defaults to Opus 5.6 and maps thinkingLevel to the CLI effort environment", async (t) => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-claude-effort-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const command = path.join(dir, "claude.mjs");
  await writeFile(command, `#!${process.execPath}
import { createInterface } from "node:readline";
const { CLAUDE_CODE_EFFORT_LEVEL: effort = null, MAX_THINKING_TOKENS: tokens = null } = process.env;
const send = (msg) => console.log(JSON.stringify(msg));
for await (const line of createInterface({ input: process.stdin })) {
  const msg = JSON.parse(line);
  if (msg.type === "control_request") send({ type: "control_response", response: { subtype: "success", request_id: msg.request_id } });
  else send({ type: "result", subtype: "success", result: JSON.stringify([process.argv[process.argv.indexOf("--model") + 1], effort, tokens]) });
}
`);
  await chmod(command, 0o755);
  for (const key of ["CLAUDE_CODE_EFFORT_LEVEL", "MAX_THINKING_TOKENS"]) {
    const saved = process.env[key];
    delete process.env[key];
    t.after(() => { if (saved !== undefined) process.env[key] = saved; });
  }
  let runner: OodaRunner | undefined;
  await claudePlugin.register({
    host: { workspace: dir, pluginConfig: { command }, defaults: { autoApproveRunnerPrompts: true, claudeIdleTimeoutSec: 0 },
      logger: { debug() {}, info() {}, warn() {}, error() {} }, listTools: () => [] } as never,
    registerRunner(r: OodaRunner) { runner = r; },
  } as never);
  assert.ok(runner);
  t.after(() => runner?.dispose());
  assert.equal(runner.defaultModel, "claude-opus-5-6");
  for (const model of [undefined, "claude-fable-5-2"]) {
    for (const [thinkingLevel, effort, tokens] of [[undefined, null, null], ["off", "auto", "0"], ["minimal", "low", null], ["low", "low", null],
      ["medium", "medium", null], ["high", "high", null], ["xhigh", "xhigh", null], ["max", "max", null]] as const) {
      const { text } = await runner.runTurn({ runId: "r1", sessionId: "s1", sessionKey: "s1", lane: "cli", model, thinkingLevel,
        principal: { medium: "cli", chatType: "internal" }, prompt: "go", systemPrompt: "", contextStrategy: "situated",
        wakeContextBlocks: [], recentEvents: [] } as RunnerTurnRequest);
      assert.deepEqual(JSON.parse(text), [model ?? "claude-opus-5-6", effort, tokens]);
    }
  }
});
