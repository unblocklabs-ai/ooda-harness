import assert from "node:assert/strict";
import { test } from "node:test";
import type { AgentMessage } from "@earendil-works/pi-agent-core";
import type { CanonicalEvent } from "@unblocklabs/ooda-sdk";
import { defaultConfig, laneThinkingLevel } from "../src/config.ts";
import { collapseErrorText, foreignToolContext, headTailText, pruneColdToolResults } from "../src/runners/pi-history.ts";
import { piSessionSettings } from "../src/runners/pi-runner.ts";
import { createToolWhisperer } from "../src/tools/whisperer.ts";
import type { ToolRegistry } from "../src/tools/registry.ts";

test("v0.0.28 defaults: unlimited codemode output, raised check-in, debounces, and lean Pi session settings", () => {
  const cfg = defaultConfig();
  assert.equal(cfg.runtime.codemode.maxOutputTokens, 0);
  assert.equal(cfg.subagents.defaultWaitCheckInSec, 900);
  assert.equal(cfg.subagents.completionDebounceMs, 2000);
  assert.equal(cfg.cron.heartbeat.skipUnchanged, false);
  assert.deepEqual(cfg.runtime.compaction, { thresholdRatio: 0.8, thresholdTokens: 0, keepRecentTokens: 20_000 });
  assert.deepEqual(cfg.runtime.toolResultPruning, { enabled: true, minAgeTurns: 6, minChars: 2000, cacheTtlSec: 300 });
  assert.equal(cfg.runtime.cacheWarming, "off");

  const reserve = (window: number) => piSessionSettings(cfg.runtime, window).compaction?.reserveTokens;
  assert.deepEqual(piSessionSettings(cfg.runtime, 200_000),
    { compaction: { reserveTokens: 40_000, keepRecentTokens: 20_000 }, cacheWarming: "off" });
  assert.equal(reserve(500_000), 100_000);
  assert.equal(reserve(1_048_576), 209_716);
  cfg.runtime.compaction.thresholdTokens = 150_000;
  assert.equal(reserve(500_000), 350_000);
  assert.equal(reserve(128_000), 25_600);
  cfg.runtime.compaction.thresholdRatio = 0;
  assert.equal(reserve(160_000), 16_384);
  assert.equal(reserve(128_000), undefined);
  assert.deepEqual(piSessionSettings({ compaction: { thresholdTokens: 0, thresholdRatio: 0, keepRecentTokens: 0 }, cacheWarming: "idle" }, 500_000),
    { cacheWarming: "idle" });
});

test("thinkingLevelByLane: heartbeat/cron default low (never above runtime), configured lanes win", () => {
  const runtime = { thinkingLevel: "high" as const };
  assert.equal(laneThinkingLevel(runtime, "heartbeat"), "low");
  assert.equal(laneThinkingLevel(runtime, "cron"), "low");
  assert.equal(laneThinkingLevel(runtime, "user"), "high");
  assert.equal(laneThinkingLevel(runtime, "subagent"), "high");
  assert.equal(laneThinkingLevel({ thinkingLevel: "minimal" }, "heartbeat"), "minimal", "a lane default never raises thinking");
  const configured = { thinkingLevel: "high" as const, thinkingLevelByLane: { heartbeat: "medium" as const, cli: "xhigh" as const } };
  assert.equal(laneThinkingLevel(configured, "heartbeat"), "medium");
  assert.equal(laneThinkingLevel(configured, "cli"), "xhigh");
  assert.equal(laneThinkingLevel(configured, "cron"), "low");
});

test("head+tail truncation keeps the failure tail, and error collapse has no fixed 512-char tail cap", () => {
  const text = `HEAD${"x".repeat(10_000)}FATAL: boom`;
  const kept = headTailText(text, 200);
  assert.ok(kept.length <= 200);
  assert.ok(kept.startsWith("HEAD"));
  assert.ok(kept.endsWith("FATAL: boom"));
  assert.match(kept, /chars omitted/);
  assert.equal(headTailText("short", 200), "short");
  assert.equal(headTailText(text, 0), "");

  const collapsed = collapseErrorText(`${"a".repeat(5_000)}${"z".repeat(5_000)}`, 4096);
  assert.ok(collapsed.length <= 4096);
  const tail = collapsed.slice(collapsed.lastIndexOf("\n") + 1);
  assert.ok(tail.length > 512, `tail ${tail.length} is proportional to the budget`);
  assert.match(tail, /^z+$/);
});

test("foreign tool context says how many earlier results the budget dropped", () => {
  const events = Array.from({ length: 5 }, (_, index) => ({
    eventId: `e${index}`, seq: index + 1, kind: "tool_result", visibility: { sourceTool: "shell" },
    payload: { text: `result ${index} `.repeat(20), runner: "codex-cli" },
  })) as unknown as CanonicalEvent[];
  const [all] = foreignToolContext(events, { maxChars: 0, maxExcerptChars: 0, maxLabelChars: 0 });
  assert.doesNotMatch(all, /omitted/);
  const [capped] = foreignToolContext(events, { maxChars: 400, maxExcerptChars: 0, maxLabelChars: 0 });
  const omitted = Number(/\[… (\d+) earlier foreign tool result\(s\) omitted\]/.exec(capped)?.[1]);
  const shown = capped.split("\n").filter((line) => line.startsWith("{")).length;
  assert.ok(omitted > 0);
  assert.equal(omitted + shown, 5);
  assert.match(capped.split("\n")[1], /omitted/, "the marker sits where the dropped (earlier) results were");
});

test("dead tool results are pruned only on a cold cache, stay pruned once hot, and never touch errors or recent turns", () => {
  const now = 10_000_000;
  const settings = { enabled: true, minAgeTurns: 2, minChars: 100, cacheTtlSec: 300 };
  const big = "y".repeat(500);
  const messages = (lastAssistantAt: number): AgentMessage[] => [
    { role: "user", content: "go", timestamp: 1 },
    { role: "toolResult", toolCallId: "old", toolName: "web_fetch", content: [{ type: "text", text: big }], isError: false, timestamp: 2 },
    { role: "toolResult", toolCallId: "err", toolName: "process", content: [{ type: "text", text: big }], isError: true, timestamp: 2 },
    { role: "assistant", content: [{ type: "text", text: "a" }], timestamp: 3 },
    { role: "toolResult", toolCallId: "small", toolName: "read_file", content: [{ type: "text", text: "tiny" }], isError: false, timestamp: 4 },
    { role: "assistant", content: [{ type: "text", text: "b" }], timestamp: 5 },
    { role: "toolResult", toolCallId: "recent", toolName: "process", content: [{ type: "text", text: big }], isError: false, timestamp: 6 },
    { role: "assistant", content: [{ type: "text", text: "c" }], timestamp: lastAssistantAt },
  ] as unknown as AgentMessage[];
  const text = (list: AgentMessage[], id: string) => {
    const found = list.find((message) => message.role === "toolResult" && message.toolCallId === id);
    return found?.role === "toolResult" ? (found.content[0] as { text: string }).text : undefined;
  };

  const pruned = new Set<string>();
  const hot = messages(now - 1_000);
  assert.equal(pruneColdToolResults(hot, settings, pruned, now), hot, "a hot cache prefix is never rewritten");
  assert.equal(pruned.size, 0);

  const cold = pruneColdToolResults(messages(now - 301_000), settings, pruned, now);
  assert.equal(text(cold, "old"), "[pruned old web_fetch output (500 chars) — re-run or inspect spill if needed]");
  assert.equal(text(cold, "err"), big, "errors are kept");
  assert.equal(text(cold, "small"), "tiny", "small results are kept");
  assert.equal(text(cold, "recent"), big, "results newer than minAgeTurns are kept");
  assert.deepEqual([...pruned], ["old"]);

  // The next (now hot) call keeps the same pruned prefix so it stays cacheable.
  const after = pruneColdToolResults(messages(now - 1_000), settings, pruned, now);
  assert.equal(text(after, "old"), text(cold, "old"));
  assert.equal(text(after, "recent"), big);

  const off = messages(now - 301_000);
  assert.equal(pruneColdToolResults(off, { ...settings, minChars: 0 }, new Set(), now), off);
  assert.equal(pruneColdToolResults(off, { ...settings, enabled: false }, new Set(), now), off);
});

test("the tool whisperer never scores or injects tools on child-completion or reminder wakes", async () => {
  let scored = 0;
  const whisperer = createToolWhisperer({
    cfg: () => defaultConfig(), tools: {} as ToolRegistry,
    getScorer: () => { scored++; return undefined; },
    getRunCodemode: () => undefined, getRunRunner: () => "pi",
  });
  for (const internalWake of ["child_completion", "orchestrator_reminder"] as const) {
    const contribution = await whisperer.contribute({ internalWake, lane: "user", runId: "r", sessionId: "s", sessionKey: "k",
      conversationId: "c", agentId: "a", prompt: "Background agent finished", principal: { medium: "cli", chatType: "internal" },
    } as unknown as Parameters<typeof whisperer.contribute>[0]);
    assert.equal(contribution, null);
  }
  assert.equal(scored, 0);
});
