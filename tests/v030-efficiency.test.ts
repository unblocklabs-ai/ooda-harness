import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { ToolCallContext } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { unwrapToolEnvelopes } from "../src/runners/pi-history.ts";
import { scrubInlineBase64 } from "../src/tools/inline-base64.ts";
import { ToolRegistry } from "../src/tools/registry.ts";

async function tempDir(t: TestContext): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), "ooda-v030-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

const payload = (chars: number) => "QUJD".repeat(Math.ceil(chars / 4)).slice(0, chars);
const text = (value: string) => ({ type: "text" as const, text: value });

test("inline base64 data URIs at or above the threshold spill; short ones, images, and a zero threshold stay", async (t) => {
  const stateDir = await tempDir(t);
  const big = payload(3000);
  const wrapped = `${payload(1200)}\n${payload(1200)}`;
  const image = { type: "image" as const, data: payload(4000), mimeType: "image/png" };
  const content = [text(`before data:image/jpg;base64,${big}== after\nsmall data:text/plain;base64,${payload(40)} end`),
    image, text(`data:application/pdf;base64,${wrapped}\n/usr/local/lib/python3/site-packages/foo.py:12: error here\nDone`)];
  const scrubbed = await scrubInlineBase64(content, 2048, stateDir, "session-a");
  assert.ok(scrubbed);
  const [first, kept, second] = scrubbed as [{ text: string }, typeof image, { text: string }];
  const spill = /full output saved to (\S+)\]/.exec(first.text)?.[1];
  assert.ok(spill);
  assert.equal(first.text, `before [base64 image/jpg omitted: 3002 chars; full output saved to ${spill}] after\n` +
    `small data:text/plain;base64,${payload(40)} end`);
  // A payload wrapped across lines is one payload; a path or log line after it is never swallowed.
  assert.equal(second.text, `[base64 application/pdf omitted: ${wrapped.length} chars; full output saved to ${spill}]\n/usr/local/lib/python3/site-packages/foo.py:12: error here\nDone`);
  assert.equal(kept, image);
  const original = await readFile(spill, "utf8");
  assert.ok(original.includes(big) && original.includes(wrapped));
  assert.equal(await scrubInlineBase64(content, 0, stateDir, "session-a"), undefined);
  assert.equal(await scrubInlineBase64([text(`data:image/png;base64,${payload(2047)}`)], 2048, stateDir, "session-a"), undefined);
});

test("the base64 scrubber fails open when the spill cannot be written", async (t) => {
  const dir = await tempDir(t);
  const blocked = join(dir, "not-a-directory");
  await writeFile(blocked, "file");
  const warn = t.mock.method(console, "warn", () => {});
  const content = [text(`data:image/png;base64,${payload(5000)}`)];
  assert.equal(await scrubInlineBase64(content, 2048, blocked, "session-a"), undefined);
  assert.equal(warn.mock.callCount(), 1);
});

// Scrub-before-transform ordering is owned by harness-enhancements.test.ts; this guards the returned result.
test("the registry spills direct tool text but keeps structuredContent, codemode-nested results, and a zero threshold raw", async (t) => {
  const workspace = await tempDir(t);
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace, stateDir: join(workspace, "state") });
  const registry = new ToolRegistry(cfg);
  const uri = `data:image/png;base64,${payload(4096)}`;
  registry.register({ name: "emit", label: "emit", description: "emit", parameters: { type: "object", properties: {} },
    async execute() { return { content: [text(`plot: ${uri}`)], structuredContent: { output: uri } }; } });
  const ctx: ToolCallContext = { agentId: cfg.agent.id, sessionId: "session", sessionKey: "cli:session", conversationId: "conversation",
    runId: "run", lane: "cli", principal: { medium: "cli", chatType: "internal" }, workspace };
  const direct = await registry.execute("emit", {}, ctx);
  assert.match((direct.content[0] as { text: string }).text, /^plot: \[base64 image\/png omitted: 4096 chars; full output saved to .+codemode-output/);
  assert.deepEqual(direct.structuredContent, { output: uri });
  const nested = await registry.execute("emit", {}, { ...ctx, isCodemodeNested: true });
  assert.equal((nested.content[0] as { text: string }).text, `plot: ${uri}`);
  cfg.tools.inlineBase64MaxChars = 0;
  assert.equal(((await registry.execute("emit", {}, ctx)).content[0] as { text: string }).text, `plot: ${uri}`);
});

test("codemode unwraps only multi-line read_file and process result lines", () => {
  const log = { action: "log", id: "proc_1", running: false, exitCode: 0, output: "a\nb \"c\"", truncated: true, droppedChars: 9, status: "exited" };
  const waitDone = { action: "wait", id: "build", running: false, exitCode: 0, timedOut: false, output: "head\ntail\n", truncated: false, status: "exited" };
  const waitTimedOut = { action: "wait", id: "build", running: true, exitCode: null, timedOut: true, output: "step 1\nstep 2\n", truncated: false, status: "running" };
  const run = { action: "run", exitCode: 0, signal: null, timedOut: false, output: "ok\nfine\n", truncated: false };
  const read = { path: "src/a.ts", kind: "text", startLine: 3, endLine: 4, totalLines: 9, truncated: false, bytes: 40, content: "x\ny\n" };
  const lines = [
    "Script completed\nWall time 0.1 seconds\nOutput:\n",
    ["==> text 1/7 <==", JSON.stringify(log), "==> text 2/7 <==", JSON.stringify(run), "==> text 3/7 <==", JSON.stringify(read),
      "==> text 4/7 <==", JSON.stringify({ ...run, output: "single line" }), "==> text 5/7 <==", JSON.stringify({ action: "run", output: "user\ndata" }),
      "==> text 6/7 <==", JSON.stringify(waitDone), "==> text 7/7 <==", JSON.stringify(waitTimedOut)].join("\n"),
  ];
  const output = { content: lines.map(text), details: { kept: true } };
  const unwrapped = unwrapToolEnvelopes(output);
  assert.equal(unwrapped.content[0], output.content[0]);
  assert.deepEqual(unwrapped.details, { kept: true });
  assert.equal((unwrapped.content[1] as { text: string }).text, [
    "==> text 1/7 <==", "[process proc_1 exit 0, truncated 9 chars]", "a", "b \"c\"",
    "==> text 2/7 <==", "ok", "fine", "",
    "==> text 3/7 <==", "[src/a.ts lines 3-4/9]", "x", "y", "",
    // Single-line output gains nothing; arbitrary JSON that is not a full tool result is never altered.
    "==> text 4/7 <==", JSON.stringify({ ...run, output: "single line" }),
    "==> text 5/7 <==", JSON.stringify({ action: "run", output: "user\ndata" }),
    "==> text 6/7 <==", "[process build exit 0]", "head", "tail", "",
    "==> text 7/7 <==", "[process build running, timedOut]", "step 1", "step 2", "",
  ].join("\n"));
  const plain = { content: [text('{"rows":["a\\nb"]}')], details: {} };
  assert.equal(unwrapToolEnvelopes(plain), plain);
});
