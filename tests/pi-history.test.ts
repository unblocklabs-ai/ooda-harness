import assert from "node:assert/strict";
import { test } from "node:test";
import type { AgentMessage } from "@earendil-works/pi-agent-core";
import type { AssistantMessage, ImageContent, ToolResultMessage } from "@earendil-works/pi-ai";
import { SessionManager, type SessionEntry } from "@earendil-works/pi-coding-agent";
import type { CanonicalEvent } from "@unblocklabs/ooda-sdk";
import { cacheWarmUsage, collapseErrorDetails, isCacheCold, lastCacheWarmAt, projectImages, pruneColdToolResults, recoveredPiToolContext,
  withoutNestedRecords, type ImageRetention } from "../src/runners/pi-history.ts";

const image = (name: string): ImageContent => ({ type: "image", mimeType: "image/png", data: Buffer.from(name).toString("base64") });
const result = (toolCallId: string, ...content: ImageContent[]): ToolResultMessage => ({
  role: "toolResult", toolName: "screenshot", toolCallId, content, timestamp: 0, isError: false,
});
const assistant = (timestamp: number): AssistantMessage => ({
  role: "assistant", content: [{ type: "text", text: "ok" }], api: "openai-responses", provider: "test", model: "test",
  stopReason: "stop", timestamp,
  usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
});
const shown = (messages: AgentMessage[]) => messages.flatMap((message) => message.role === "toolResult"
  ? message.content.filter((part) => part.type === "image").map((part) => Buffer.from(part.data, "base64").toString()) : []);
const omitted = (messages: AgentMessage[]) => messages.flatMap((message) => message.role === "toolResult"
  && message.content.some((part) => part.type === "text" && /Earlier image omitted/.test(part.text)) ? [message.toolCallId] : []);
/** A conversation of `n` image tool results, each followed by an assistant reply at `now` (warm). */
const conversation = (n: number, at: number) => Array.from({ length: n }, (_, i) =>
  [result(`call-${i}`, image(`img-${i}`)), assistant(at)]).flat();
const NOW = 1_000_000_000;
const warm: ImageRetention = { maxRetainedImages: 8, maxWarmImages: 40, cacheTtlSec: 300 };

test("Pi retains the most recently seen image and never points to an omitted copy", () => {
  const a = image("A"), b = image("B"), c = image("C");
  const messages = [result("first", a, b), result("second", { ...a })];
  const strict: ImageRetention = { maxRetainedImages: 1, maxWarmImages: 1, cacheTtlSec: 300 };
  const evicted = new Set<string>();
  const projected = projectImages(messages, strict, evicted, NOW);
  assert.deepEqual(projected.flatMap((message) => message.role === "toolResult"
    ? message.content.filter((part) => part.type === "image") : []), [a]);
  const [first, second] = projected;
  assert.ok(first.role === "toolResult" && second.role === "toolResult");
  assert.deepEqual(first.content.find((part) => part.type === "image"), a);
  assert.match(second.content[0].type === "text" ? second.content[0].text : "", /duplicate image.*tool call first/i);

  const [, earlierCopy, newest] = projectImages([...messages, result("third", c)], strict, evicted, NOW);
  assert.ok(earlierCopy.role === "toolResult" && newest.role === "toolResult");
  assert.match(earlierCopy.content[0].type === "text" ? earlierCopy.content[0].text : "", /earlier image omitted/i);
  assert.deepEqual(newest.content, [c]);
});

test("isCacheCold uses the last assistant reply against the TTL", () => {
  assert.equal(isCacheCold([result("x")], NOW, 300), false);
  assert.equal(isCacheCold(conversation(1, NOW - 300_000), NOW, 300), false);
  assert.equal(isCacheCold(conversation(1, NOW - 300_001), NOW, 300), true);
});

test("a Pi cache_warm refresh keeps an old prefix warm until its own TTL runs out", () => {
  const branch = SessionManager.inMemory();
  const { usage } = assistant(0);
  assert.equal(lastCacheWarmAt(branch.getBranch()), 0);
  const warmed = Date.parse(branch.appendUsage("cache_warm", "test", "test", usage).timestamp);
  branch.appendUsage("other", "test", "test", usage);
  assert.equal(lastCacheWarmAt(branch.getBranch()), warmed);

  const malformed = branch.getBranch().map((entry) => ({ ...entry, timestamp: "not a date" }));
  assert.equal(lastCacheWarmAt(malformed), 0);
  assert.equal(isCacheCold(conversation(1, NOW - 300_001), NOW, 300, lastCacheWarmAt(malformed)), true);

  const old = conversation(9, warmed - 600_000);
  const evicted = new Set<string>();
  assert.equal(shown(projectImages(old, warm, evicted, warmed + 300_000, warmed)).length, 9);
  assert.equal(shown(projectImages(old, warm, evicted, warmed + 300_001, warmed)).length, 8);
});

test("warm image turns at or below maxWarmImages evict nothing and keep the prefix byte-identical", () => {
  const evicted = new Set<string>();
  let previous: AgentMessage[] = [];
  for (let n = 1; n <= 40; n++) {
    const projected = projectImages(conversation(n, NOW), warm, evicted, NOW);
    assert.equal(shown(projected).length, n);
    assert.equal(evicted.size, 0);
    // Every earlier projected message is unchanged: the cached prefix survives each new image.
    assert.deepEqual(projected.slice(0, previous.length), previous);
    previous = projected;
  }
});

test("crossing maxWarmImages while warm evicts once, in a single batch down to maxRetainedImages", () => {
  const evicted = new Set<string>();
  projectImages(conversation(40, NOW), warm, evicted, NOW);
  assert.equal(evicted.size, 0);
  const batch = projectImages(conversation(41, NOW), warm, evicted, NOW);
  assert.equal(evicted.size, 33);
  assert.deepEqual(shown(batch), Array.from({ length: 8 }, (_, i) => `img-${33 + i}`));
  assert.deepEqual(omitted(batch), Array.from({ length: 33 }, (_, i) => `call-${i}`));
  // The next 32 warm image turns evict nothing: the post-batch prefix stays byte-identical.
  let previous = batch;
  for (let n = 42; n <= 73; n++) {
    const projected = projectImages(conversation(n, NOW), warm, evicted, NOW);
    assert.equal(evicted.size, 33, `turn ${n} must not evict`);
    assert.deepEqual(projected.slice(0, previous.length), previous);
    previous = projected;
  }
  projectImages(conversation(74, NOW), warm, evicted, NOW);
  assert.equal(evicted.size, 66);
});

test("a cold cache evicts the oldest images down to maxRetainedImages, and eviction is sticky once warm again", () => {
  const evicted = new Set<string>();
  const cold = conversation(12, NOW - 301_000);
  const projected = projectImages(cold, warm, evicted, NOW);
  assert.deepEqual(omitted(projected), ["call-0", "call-1", "call-2", "call-3"]);
  assert.equal(shown(projected).length, 8);
  // The next (warm) turn keeps the same four images evicted and evicts nothing new.
  const next = [...cold, result("call-12", image("img-12")), assistant(NOW)];
  const warmTurn = projectImages(next, warm, evicted, NOW);
  assert.deepEqual(omitted(warmTurn), ["call-0", "call-1", "call-2", "call-3"]);
  assert.equal(shown(warmTurn).length, 9);
  assert.deepEqual(warmTurn.slice(0, projected.length), projected);
});

test("sticky eviction uses stable identities, not array positions", () => {
  const evicted = new Set<string>();
  const strict: ImageRetention = { maxRetainedImages: 1, maxWarmImages: 1, cacheTtlSec: 300 };
  projectImages([result("a", image("A")), result("b", image("B"))], strict, evicted, NOW);
  assert.deepEqual([...evicted], ["tool:a#0"]);
  // A message removed from the front (e.g. a filtered stall retry) shifts indexes but not identities.
  const shifted = projectImages([result("b", image("B"))], strict, evicted, NOW);
  assert.deepEqual(shown(shifted), ["B"]);
  // A later re-capture of an evicted image is a new image and is shown again.
  const recaptured = projectImages([result("a", image("A")), assistant(NOW), result("c", image("A"))],
    { ...strict, maxRetainedImages: 0 }, evicted, NOW);
  assert.deepEqual(shown(recaptured), ["A"]);
  assert.deepEqual(omitted(recaptured), ["a"]);
});

test("maxRetainedImages = 0 never evicts, and maxWarmImages = 0 never evicts while warm", () => {
  const evicted = new Set<string>();
  projectImages(conversation(100, NOW - 999_000), { ...warm, maxRetainedImages: 0 }, evicted, NOW);
  assert.equal(evicted.size, 0);
  projectImages(conversation(100, NOW), { ...warm, maxWarmImages: 0 }, evicted, NOW);
  assert.equal(evicted.size, 0);
  projectImages(conversation(100, NOW - 999_000), { ...warm, maxWarmImages: 0 }, evicted, NOW);
  assert.equal(evicted.size, 92);
});

test("recoveredPiToolContext preserves parentToolCallId on nested codemode calls and distinguishes receipts from unknown outcomes", () => {
  const base = { sessionId: "s1", parentEventId: null, runId: "run-1", trustTier: "internal" as const,
    senderId: null, senderName: null, visibility: {}, occurredAt: NOW, observedAt: NOW, idempotencyKey: null };
  const events: CanonicalEvent[] = [
    { ...base, eventId: "e1", seq: 1, kind: "tool_call", role: "assistant",
      payload: { toolCallId: "cm-1", toolName: "codemode", args: { code: "..." } } },
    { ...base, eventId: "e2", seq: 2, kind: "tool_call", role: "assistant",
      payload: { toolCallId: "cm-1/1", parentToolCallId: "cm-1", toolName: "write_item", args: { id: 1 } } },
    { ...base, eventId: "e3", seq: 3, kind: "tool_result", role: "tool", trustTier: "tool_output",
      payload: { toolCallId: "cm-1/1", parentToolCallId: "cm-1", toolName: "write_item", text: "ok-1", isError: false } },
    { ...base, eventId: "e4", seq: 4, kind: "tool_call", role: "assistant",
      payload: { toolCallId: "cm-1/2", parentToolCallId: "cm-1", toolName: "write_item", args: { id: 2 } } },
  ];
  const lines = recoveredPiToolContext(events).split("\n").slice(1).map((line) => JSON.parse(line));
  assert.equal(lines.length, 4);
  // Top-level call omits parentToolCallId and has no receipt (codemode crashed before completing).
  assert.equal("parentToolCallId" in lines[0], false);
  assert.equal(lines[0].outcome, "outcome unknown");
  // Completed nested call carries parentToolCallId and shows "receipt recorded".
  assert.equal(lines[1].parentToolCallId, "cm-1");
  assert.equal(lines[1].outcome, "receipt recorded");
  assert.equal(lines[2].parentToolCallId, "cm-1");
  assert.equal(lines[2].receipt, "ok-1");
  // Interrupted nested call carries parentToolCallId and shows "outcome unknown".
  assert.equal(lines[3].parentToolCallId, "cm-1");
  assert.equal(lines[3].outcome, "outcome unknown");
});

test("projectImages distinguishes equal-length distinct images, groups structuredClone duplicates, and collapseErrorDetails avoids cloning clean objects", () => {
  const imgA: ImageContent = { type: "image", mimeType: "image/png", data: "A".repeat(256) };
  const imgB: ImageContent = { type: "image", mimeType: "image/png", data: "B".repeat(256) };
  const strict: ImageRetention = { maxRetainedImages: 2, maxWarmImages: 2, cacheTtlSec: 300 };
  const evicted = new Set<string>();
  const clonedMessages = structuredClone([result("c1", imgA, imgB), result("c2", imgA)]);
  const projected = projectImages(clonedMessages, strict, evicted, NOW);
  const kept = projected.flatMap((m) => m.role === "toolResult" ? m.content.filter((p) => p.type === "image").map((p) => p.data[0]) : []);
  assert.deepEqual(kept, ["A", "B"], "equal-length distinct images must not collide; adjacent duplicate A keeps first copy and deduplicates second");
  assert.equal(evicted.size, 0, "adjacent duplicate is deduplicated, not evicted");

  const cleanDetails = { exitCode: 1, command: "npm test", meta: { nested: ["ok"] } };
  assert.equal(collapseErrorDetails(cleanDetails, 4000), undefined, "clean in-budget details returns undefined without cloning");
  const oversized = { exitCode: 1, output: "X".repeat(5000) };
  const collapsed = collapseErrorDetails(oversized, 128) as Record<string, unknown>;
  assert.notEqual(collapsed, oversized);
  assert.ok(String(collapsed.output).length < 5000);
});

test("cacheWarmUsage totals only cache_warm entries", () => {
  const branch = SessionManager.inMemory();
  const usage = { input: 3, output: 1, cacheRead: 90, cacheWrite: 4, totalTokens: 98, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0.25 } };
  branch.appendUsage("other", "test", "test", usage);
  assert.equal(cacheWarmUsage(branch.getEntries()), undefined);
  branch.appendUsage("cache_warm", "test", "test", usage);
  branch.appendUsage("cache_warm", "test", "test", usage);
  assert.deepEqual(cacheWarmUsage(branch.getEntries()),
    { count: 2, inputTokens: 6, outputTokens: 2, cacheReadTokens: 180, cacheWriteTokens: 8, cost: 0.5 });
});

test("a stored codemode result keeps only its spill and valid shield metadata, and a pruned one still points at the raw output", () => {
  const stored = (toolName: string, details: unknown) => {
    const entry = { type: "message", id: "e", parentId: null, timestamp: "", message: {
      ...result("call"), toolName, content: [{ type: "text", text: "p".repeat(500) }], details } } as SessionEntry;
    const kept = withoutNestedRecords(entry);
    assert.ok(kept.type === "message" && kept.message.role === "toolResult");
    return kept.message;
  };
  const pruned = (message: ToolResultMessage) => {
    const [first] = pruneColdToolResults([message, assistant(0)], { enabled: true, minAgeTurns: 1, minChars: 100, cacheTtlSec: 1 }, new Set(), NOW);
    assert.ok(first.role === "toolResult" && first.content[0].type === "text");
    return first.content[0].text;
  };
  const shield = { shieldStrategy: "spill", spillPath: "/spills/raw.txt", shieldReason: "low-adequacy", escalationOutcome: "timeout" };
  const shielded = stored("codemode", { ...shield, nestedCalls: [1], preview: "x" });
  assert.deepEqual(shielded.details, shield);
  assert.match(pruned(shielded), /full output: \/spills\/raw\.txt\]$/);

  // Pi's own spill is still reported as such, and comes first: a shield saw only what Pi had left of the output.
  const both = stored("codemode", { ...shield, fullOutputPath: "/pi/full.txt" });
  assert.deepEqual(both.details, { fullOutputPath: "/pi/full.txt", ...shield });
  assert.match(pruned(both), /full output: \/pi\/full\.txt\]$/);

  assert.deepEqual(stored("codemode", { shieldStrategy: "d1", spillPath: 7, shieldReason: { a: 1 } }).details, { shieldStrategy: "d1" });
  assert.equal("details" in stored("codemode", { spillPath: "/not/a/shield.txt", preview: "x" }), false);
  assert.match(pruned(stored("codemode", undefined)), /re-run or inspect spill if needed\]$/);
});
