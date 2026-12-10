import assert from "node:assert/strict";
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import type { OodaRunner, TurnEvent } from "@unblocklabs/ooda-sdk";
import codexPlugin from "../src/index.ts";

async function runCodexWithConfig(dir: string, pluginConfig: Record<string, unknown>, payloadLength: number) {
  const script = path.join(dir, `mock-codex-${payloadLength}-${String(pluginConfig.toolSummaryMaxChars ?? "default")}.mjs`);
  await writeFile(script, `#!/usr/bin/env node
import { createInterface } from "node:readline";
const send = (msg) => console.log(JSON.stringify(msg));
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method } = JSON.parse(line);
  if (method === "initialize") send({ id, result: {} });
  else if (method === "thread/start") send({ id, result: { thread: { id: "thr-1" } } });
  else if (method === "turn/start") {
    send({ id, result: { turn: { id: "turn-1", status: "inProgress", items: [] } } });
    send({ method: "item/started", params: { threadId: "thr-1", turnId: "turn-1", item: { type: "commandExecution", id: "cmd-1", command: "cat big.txt" } } });
    send({ method: "item/completed", params: { threadId: "thr-1", turnId: "turn-1", item: { type: "commandExecution", id: "cmd-1", command: "cat big.txt", status: "completed", exitCode: 0, aggregatedOutput: "Y".repeat(${payloadLength}) } } });
    send({ method: "turn/completed", params: { threadId: "thr-1", turn: { id: "turn-1", status: "completed", items: [{ type: "agentMessage", id: "m1", text: "done" }] } } });
  }
}
`, "utf8");
  await chmod(script, 0o755);

  let runner: OodaRunner | undefined;
  await codexPlugin.register({
    host: {
      sdkApiVersion: 1,
      sdkMinorVersion: 6,
      agentId: "test",
      workspace: dir,
      stateDir: dir,
      configPath: path.join(dir, "ooda.json"),
      pluginConfig: { command: script, killGraceMs: 0, ...pluginConfig },
      defaults: { autoApproveRunnerPrompts: true, claudeIdleTimeoutSec: 0, thinkingLevel: "off" },
      logger: { debug() {}, info() {}, warn() {}, error() {} },
      listTools: () => [],
      executeTool: async () => ({ content: [] }),
    } as never,
    registerRunner(r: OodaRunner) { runner = r; },
    registerTool() {},
    registerService() {},
    registerMedium() {},
    registerWakeContributor() {},
    registerObservationSink() {},
  } as never);
  assert.ok(runner);

  const events: TurnEvent[] = [];
  const res = await runner.runTurn({
    runId: "r1",
    sessionId: "s1",
    sessionKey: "s1",
    lane: "cli",
    principal: { medium: "cli", chatType: "internal" },
    prompt: "read file",
    systemPrompt: "",
    contextStrategy: "situated",
    wakeContextBlocks: [],
    recentEvents: [],
    onEvent: (e) => events.push(e),
  });
  await runner.dispose();
  return { res, events };
}

test("codex runner bounds tool_end.summary by default (500 chars), honors toolSummaryMaxChars and 0 = unlimited, while keeping full toolCalls[].resultText", async (t) => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-codex-summary-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  const def = await runCodexWithConfig(dir, {}, 1200);
  const defEnd = def.events.find((e) => e.type === "tool_end");
  assert.equal(defEnd?.type, "tool_end");
  assert.equal(defEnd.summary?.length, 500);
  assert.ok(defEnd.summary?.endsWith("…"));
  assert.equal(def.res.toolCalls?.[0]?.resultText.length, 1200);

  const custom = await runCodexWithConfig(dir, { toolSummaryMaxChars: 80 }, 1200);
  const customEnd = custom.events.find((e) => e.type === "tool_end");
  assert.equal(customEnd?.type, "tool_end");
  assert.equal(customEnd.summary?.length, 80);
  assert.equal(custom.res.toolCalls?.[0]?.resultText.length, 1200);

  const unlimited = await runCodexWithConfig(dir, { toolSummaryMaxChars: 0 }, 1200);
  const unlimitedEnd = unlimited.events.find((e) => e.type === "tool_end");
  assert.equal(unlimitedEnd?.type, "tool_end");
  assert.equal(unlimitedEnd.summary?.length, 1200);
});
