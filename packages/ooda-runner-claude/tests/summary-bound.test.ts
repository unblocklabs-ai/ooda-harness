import assert from "node:assert/strict";
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import type { OodaRunner, TurnEvent } from "@unblocklabs/ooda-sdk";
import claudePlugin from "../src/index.ts";

async function runClaudeWithConfig(dir: string, pluginConfig: Record<string, unknown>, payloadLength: number) {
  const script = path.join(dir, `mock-claude-${payloadLength}-${String(pluginConfig.toolSummaryMaxChars ?? "default")}.mjs`);
  await writeFile(script, `#!/usr/bin/env node
import { createInterface } from "node:readline";
const send = (msg) => console.log(JSON.stringify(msg));
for await (const line of createInterface({ input: process.stdin })) {
  const msg = JSON.parse(line);
  if (msg.type === "control_request") {
    send({ type: "control_response", response: { subtype: "success", request_id: msg.request_id } });
  } else if (msg.type === "user") {
    send({ type: "assistant", message: { content: [{ type: "tool_use", id: "t1", name: "Read", input: { file_path: "big.txt" } }] } });
    send({ type: "user", message: { content: [{ type: "tool_result", tool_use_id: "t1", content: "X".repeat(${payloadLength}) }] } });
    send({ type: "result", subtype: "success", result: "done" });
  }
}
`, "utf8");
  await chmod(script, 0o755);

  let runner: OodaRunner | undefined;
  await claudePlugin.register({
    host: {
      sdkApiVersion: 1,
      sdkMinorVersion: 6,
      agentId: "test",
      workspace: dir,
      stateDir: dir,
      configPath: path.join(dir, "ooda.json"),
      pluginConfig: { command: script, ...pluginConfig },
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

test("claude runner bounds tool_end.summary by default (500 chars), honors toolSummaryMaxChars and 0 = unlimited, while keeping full toolCalls[].resultText", async (t) => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-claude-summary-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  const def = await runClaudeWithConfig(dir, {}, 1200);
  const defEnd = def.events.find((e) => e.type === "tool_end");
  assert.equal(defEnd?.type, "tool_end");
  assert.equal(defEnd.summary?.length, 500);
  assert.ok(defEnd.summary?.endsWith("…"));
  assert.equal(def.res.toolCalls?.[0]?.resultText.length, 1200);

  const custom = await runClaudeWithConfig(dir, { toolSummaryMaxChars: 80 }, 1200);
  const customEnd = custom.events.find((e) => e.type === "tool_end");
  assert.equal(customEnd?.type, "tool_end");
  assert.equal(customEnd.summary?.length, 80);
  assert.equal(custom.res.toolCalls?.[0]?.resultText.length, 1200);

  const unlimited = await runClaudeWithConfig(dir, { toolSummaryMaxChars: 0 }, 1200);
  const unlimitedEnd = unlimited.events.find((e) => e.type === "tool_end");
  assert.equal(unlimitedEnd?.type, "tool_end");
  assert.equal(unlimitedEnd.summary?.length, 1200);
});
