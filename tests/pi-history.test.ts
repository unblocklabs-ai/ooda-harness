import assert from "node:assert/strict";
import { test } from "node:test";
import type { AgentMessage } from "@earendil-works/pi-agent-core";
import type { AssistantMessage, ImageContent, ToolResultMessage } from "@earendil-works/pi-ai";
import { isCacheCold, projectImages, type ImageRetention } from "../src/runners/pi-history.ts";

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
