import assert from "node:assert/strict";
import { test } from "node:test";
import type { ImageContent, ToolResultMessage } from "@earendil-works/pi-ai";
import { projectImages } from "../src/runners/pi-history.ts";

test("Pi retains the most recently seen image and never points to an omitted copy", () => {
  const image = (name: string): ImageContent => ({ type: "image", mimeType: "image/png", data: Buffer.from(name).toString("base64") });
  const result = (toolCallId: string, ...content: ImageContent[]): ToolResultMessage => ({
    role: "toolResult", toolName: "screenshot", toolCallId, content, timestamp: 0, isError: false,
  });
  const a = image("A"), b = image("B"), c = image("C");
  const messages = [result("first", a, b), result("second", { ...a })];
  const projected = projectImages(messages, 1);
  assert.deepEqual(projected.flatMap((message) => message.role === "toolResult"
    ? message.content.filter((part) => part.type === "image") : []), [a]);
  const [first, second] = projected;
  assert.ok(first.role === "toolResult" && second.role === "toolResult");
  assert.deepEqual(first.content.find((part) => part.type === "image"), a);
  assert.match(second.content[0].type === "text" ? second.content[0].text : "", /duplicate image.*tool call first/i);

  const [, earlierCopy, newest] = projectImages([...messages, result("third", c)], 1);
  assert.ok(earlierCopy.role === "toolResult" && newest.role === "toolResult");
  assert.match(earlierCopy.content[0].type === "text" ? earlierCopy.content[0].text : "", /image omitted/i);
  assert.deepEqual(newest.content, [c]);
});
