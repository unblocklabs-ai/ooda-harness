import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { setImmediate } from "node:timers/promises";
import { test, type TestContext } from "node:test";
import type { WebClient } from "@slack/web-api";
import { defaultConfig } from "../src/config.ts";
import { OodaEngine } from "../src/core/engine.ts";
import { HarnessEventBus } from "../src/core/events.ts";
import { StateDb } from "../src/store/db.ts";
import { SlackAdapter } from "../src/surfaces/slack/adapter.ts";
import { classifySlackEvent, type SlackInboundEvent } from "../src/surfaces/slack/classify.ts";
import { createSlackTools, type SlackBlocks } from "../src/surfaces/slack/tools.ts";
import { ToolRegistry } from "../src/tools/registry.ts";
import type { ChildRunRecord, SlackConfig, ToolCallContext, TurnRequest, TurnRunner } from "../src/types.ts";

const BOT = "UBOT";
const USER = "U123";
const CHANNEL = "C123";
const TS = "1700000000.000001";
const MESSAGE: SlackInboundEvent = { type: "message", channel: CHANNEL, ts: TS, user: USER, text: "Hello", channel_type: "channel" };
const DM = { ...MESSAGE, channel: "D123", channel_type: "im" };

function gate() {
  let release!: () => void;
  const promise = new Promise<void>((resolve) => { release = resolve; });
  return { promise, release };
}

class MockSocket extends EventEmitter {
  acks = 0;
  async start() {}
  async disconnect() {}
  deliver(event: SlackInboundEvent) {
    this.emit(event.type, { event, ack: async () => { this.acks++; } });
  }
}

function mockSlack(t: TestContext) {
  let sequence = 0;
  const delays: { post?: Promise<void>; update?: Promise<void> } = {};
  type MessagePayload = { channel: string; text?: string; blocks?: SlackBlocks };
  const client = {
    auth: { test: t.mock.fn(async () => ({ ok: true, user_id: BOT })) },
    chat: {
      postMessage: t.mock.fn(async (_args: MessagePayload & { thread_ts?: string }) => {
        const ts = `reply.${++sequence}`;
        await delays.post;
        return { ok: true, ts };
      }),
      update: t.mock.fn(async (args: MessagePayload & { ts: string }) => {
        await delays.update;
        return { ok: true, ts: args.ts };
      }),
      delete: t.mock.fn(async (_args: Parameters<WebClient["chat"]["delete"]>[0]) => ({ ok: true })),
    },
    users: {
      info: t.mock.fn(async (_args: Parameters<WebClient["users"]["info"]>[0]) => ({ ok: true, user: { profile: { display_name: "Ada Lovelace" } } })),
      list: t.mock.fn(async (_args: Parameters<WebClient["users"]["list"]>[0]) => ({ ok: true, members: [{ id: USER }] })),
    },
    conversations: {
      history: t.mock.fn(async (_args: Parameters<WebClient["conversations"]["history"]>[0]) => ({ ok: true, messages: [{ text: "History" }] })),
      replies: t.mock.fn(async (_args: Parameters<WebClient["conversations"]["replies"]>[0]) => ({ ok: true, messages: [{ text: "Thread" }] })),
      open: t.mock.fn(async (_args: Parameters<WebClient["conversations"]["open"]>[0]) => ({ ok: true, channel: { id: "D123" } })),
    },
    reactions: {
      add: t.mock.fn(async (_args: Parameters<WebClient["reactions"]["add"]>[0]) => ({ ok: true })),
      get: t.mock.fn(async (_args: Parameters<WebClient["reactions"]["get"]>[0]) => ({ ok: true, message: { reactions: [{ name: "eyes" }] } })),
    },
    files: {
      info: t.mock.fn(async (_args: Parameters<WebClient["files"]["info"]>[0]) => ({
        ok: true, file: { name: "notes.txt", mimetype: "text/plain", url_private_download: "https://files.slack.com/private/notes.txt" },
      })),
      uploadV2: t.mock.fn(async (_args: Parameters<WebClient["files"]["uploadV2"]>[0]) => ({ ok: true })),
    },
  };
  return { client, delays };
}

async function setup(t: TestContext, slack: Partial<SlackConfig>, run: (request: TurnRequest) => string | Promise<string> = () => "Done") {
  const cfg = defaultConfig();
  Object.assign(cfg.slack, { enabled: true, botToken: "test-token", turnPresenceSec: 0 }, slack);
  const db = new StateDb(":memory:");
  const bus = new HarnessEventBus();
  const engine = new OodaEngine(cfg, db, bus);
  const requests: TurnRequest[] = [];
  const steer = t.mock.fn(async (_sessionId: string, _text: string) => true);
  const runner: TurnRunner = {
    kind: "pi",
    async runTurn(request) {
      requests.push(request);
      const text = await run(request);
      return { text, runId: request.runId, sessionId: request.sessionId, backend: "pi", model: "test", durationMs: 10 };
    },
    steer,
    async abort() { return true; },
    async dispose() {},
  };
  engine.registerRunner(runner);
  const socket = new MockSocket();
  const { client, delays } = mockSlack(t);
  const adapter = new SlackAdapter(cfg, db, engine, bus, { webClient: client, socketClient: socket });
  await adapter.start();
  t.after(async () => {
    await adapter.stop();
    db.close();
  });
  return { adapter, cfg, db, bus, engine, socket, client, delays, requests, steer };
}

test("classifies Slack DMs, rooms and thread roots by policy", () => {
  const slack = defaultConfig().slack;
  const classify = (event: SlackInboundEvent, config?: Partial<SlackConfig>) => classifySlackEvent(event, { ...slack, ...config }, BOT);

  for (const [dmPolicy, allowFrom, accepts] of [
    ["open", [], true], ["allowlist", ["slack:user:U123"], true],
    ["allowlist", ["UOTHER"], false], ["disabled", ["*"], false],
  ] as const) {
    assert.equal(classify(DM, { dmPolicy, allowFrom: [...allowFrom] })?.conversationKey, accepts ? "slack:dm:D123" : undefined);
  }
  assert.equal(classify({ ...DM, channel_type: undefined, type: "app_mention", thread_ts: "parent" })?.conversationKey, "slack:dm:D123:thread:parent");
  assert.equal(classify(MESSAGE)?.conversationKey, `slack:channel:${CHANNEL}:thread:${TS}`);
  assert.equal(classify(MESSAGE, { channels: { [CHANNEL]: { replyInThreads: false } } })?.conversationKey, `slack:channel:${CHANNEL}`);
  assert.equal(classify({ ...MESSAGE, thread_ts: "parent" }, { replyInThreads: false })?.conversationKey, `slack:channel:${CHANNEL}:thread:parent`);

  const requireMention = { channels: { [CHANNEL]: { requireMention: true } } };
  assert.equal(classify(MESSAGE, requireMention), null);
  assert.equal(classify({ ...MESSAGE, text: `Hi <@${BOT}> please check <@UOTHER>` }, requireMention)?.prompt, "Hi please check <@UOTHER>");
  assert.ok(classify({ ...MESSAGE, type: "app_mention" }, requireMention));
  assert.equal(classify(MESSAGE, { channels: { [CHANNEL]: { enabled: false } } }), null);

  const privateRoom = { ...MESSAGE, channel: "G123", channel_type: "group" };
  assert.equal(classify(privateRoom, { groupPolicy: "open" })?.principal.chatType, "group");
  assert.equal(classify(privateRoom, { groupPolicy: "disabled", channels: { G123: { enabled: true } } }), null);
  assert.equal(classify(privateRoom, { groupPolicy: "allowlist" }), null);
  assert.ok(classify(privateRoom, { groupPolicy: "allowlist", channels: { G123: { allowFrom: [USER] } } }));
  assert.equal(classify(privateRoom, { channels: { G123: { allowFrom: ["UOTHER"] } } }), null);
  assert.equal(classify({ ...privateRoom, channel_type: "mpim" })?.conversationKey, `slack:channel:G123:thread:${TS}`);
});

test("admits attachment-only file_share but rejects bot and mutation events", () => {
  const slack = defaultConfig().slack;
  assert.equal(classifySlackEvent({ ...MESSAGE, subtype: "file_share", text: "", files: [{ name: "picture.png" }] }, slack, BOT)?.prompt, "");
  for (const event of [
    { ...MESSAGE, subtype: "message_changed" }, { ...MESSAGE, subtype: "message_deleted" },
    { ...MESSAGE, bot_id: "B123" }, { ...MESSAGE, user: BOT },
  ]) assert.equal(classifySlackEvent(event, slack, BOT), null);
});

test("acknowledges both Socket Mode deliveries, runs one turn per message, and caches sender labels", async (t) => {
  const { adapter, socket, client, requests } = await setup(t, {});
  socket.deliver(DM);
  socket.deliver({ ...DM, channel_type: undefined, type: "app_mention", text: `<@${BOT}> Hello` });
  socket.deliver({ ...DM, ts: "1700000000.000002", text: "Follow-up" });
  await adapter.stop();

  assert.equal(socket.acks, 3);
  assert.deepEqual(requests.map(({ prompt }) => prompt), ["From: Ada Lovelace (U123)\nHello", "From: Ada Lovelace (U123)\nFollow-up"]);
  assert.equal(requests[0].sessionId, requests[1].sessionId);
  assert.equal(requests[0].principal.userName, "Ada Lovelace");
  assert.equal(client.users.info.mock.callCount(), 1);
  assert.deepEqual(client.chat.postMessage.mock.calls.map(({ arguments: [args] }) => [args.channel, args.thread_ts]), [["D123", undefined], ["D123", undefined]]);
});

test("downloads authenticated images into the Slack session and rejects untrusted attachment URLs", async (t) => {
  const directory = await mkdtemp(path.join(tmpdir(), "ooda-slack-test-"));
  t.after(() => rm(directory, { recursive: true }));
  const bytes = new Uint8Array([137, 80, 78, 71]);
  const fetch = t.mock.method(globalThis, "fetch", async (endpoint: URL, options: RequestInit) => {
    assert.equal(endpoint.href, "https://files.slack.com/private/image.png");
    assert.equal(new Headers(options.headers).get("authorization"), "Bearer test-token");
    assert.equal(options.redirect, "error");
    return new Response(bytes);
  });
  const { adapter, socket, client, requests } = await setup(t, { downloadsDir: directory, labelSenders: false });
  socket.deliver({ ...DM, text: "", subtype: "file_share", files: [
    { name: "../../image.png", mimetype: "image/png", url_private_download: "https://files.slack.com/private/image.png" },
    { name: "bad.txt", url_private_download: "https://bad.example/file" },
  ] });
  await adapter.stop();

  const [request] = requests;
  const sessionDir = path.join(directory, request.sessionId);
  const [name] = await readdir(sessionDir);
  const localPath = path.join(sessionDir, name);
  assert.deepEqual(await readFile(localPath), Buffer.from(bytes));
  assert.deepEqual(request.images, [{ data: Buffer.from(bytes).toString("base64"), mimeType: "image/png" }]);
  assert.equal(request.prompt, `[Attached file: ${localPath} (image.png, image/png)]\n[Slack attachment unavailable: bad.txt]`);
  assert.equal(fetch.mock.callCount(), 1);
  assert.equal(client.users.info.mock.callCount(), 0);
});

test("coalesces streaming edits, waits for in-flight writes, and delivers every final character", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"] });
  const finish = gate();
  const posting = gate();
  const editing = gate();
  t.after(() => { finish.release(); posting.release(); editing.release(); });
  // The emoji straddles the hard split if the implementation slices UTF-16 blindly.
  const final = `${"a".repeat(3899)}🙂\n${"word ".repeat(1200)}end`;
  const { adapter, socket, client, delays, requests } = await setup(t, { streamThrottleMs: 100 }, async () => {
    await finish.promise;
    return final;
  });
  delays.post = posting.promise;
  delays.update = editing.promise;
  socket.deliver(MESSAGE);
  await setImmediate();
  const send = (text: string) => requests[0].onEvent?.({ type: "delta", text });
  send("A");
  t.mock.timers.tick(0);
  assert.equal(client.chat.postMessage.mock.calls[0].arguments[0].text, "A");
  send("B");
  send("C");
  assert.equal(client.chat.postMessage.mock.callCount(), 1);
  posting.release();
  await setImmediate();
  t.mock.timers.tick(99);
  assert.equal(client.chat.update.mock.callCount(), 0);
  t.mock.timers.tick(1);
  assert.equal(client.chat.update.mock.calls[0].arguments[0].text, "ABC");
  finish.release();
  await setImmediate();
  assert.equal(client.chat.update.mock.callCount(), 1);
  editing.release();
  await adapter.stop();

  const posts = client.chat.postMessage.mock.calls.map(({ arguments: [args] }) => args);
  const updates = client.chat.update.mock.calls.map(({ arguments: [args] }) => args);
  assert.equal(updates.length, 2);
  assert.equal(updates[1].ts, "reply.1");
  assert.ok(posts.every(({ channel, thread_ts }) => channel === CHANNEL && thread_ts === TS));
  const chunks = [updates[1].text ?? "", ...posts.slice(1).map(({ text }) => text ?? "")];
  assert.ok(chunks.length > 2);
  assert.ok(chunks.every((chunk) => chunk.length <= 3900 && Buffer.from(chunk).toString("utf8") === chunk));
  assert.equal(chunks.join(""), final);
});

test("shows active and completed tools without streaming assistant deltas when streamEdits is off", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"] });
  const finish = gate();
  t.after(() => finish.release());
  const { adapter, socket, client, requests } = await setup(t, { streamEdits: false, streamThrottleMs: 10 }, async () => {
    await finish.promise;
    return "Final answer";
  });
  socket.deliver(MESSAGE);
  await setImmediate();
  const onEvent = requests[0].onEvent;
  onEvent?.({ type: "delta", text: "Hidden draft" });
  t.mock.timers.tick(0);
  assert.equal(client.chat.postMessage.mock.callCount(), 0);
  onEvent?.({ type: "tool_start", toolCallId: "a", toolName: "read", args: {} });
  t.mock.timers.tick(0);
  await setImmediate();
  assert.equal(client.chat.postMessage.mock.calls[0].arguments[0].text, "Running: read");
  onEvent?.({ type: "tool_end", toolCallId: "a", toolName: "read", isError: false, durationMs: 5 });
  t.mock.timers.tick(10);
  await setImmediate();
  finish.release();
  await adapter.stop();
  assert.deepEqual(client.chat.update.mock.calls.map(({ arguments: [args] }) => args.text), ["Completed: read ×1", "Final answer"]);
});

test("serializes child card writes and persists its timestamp without reverting a completed child", async (t) => {
  const posting = gate();
  t.after(() => posting.release());
  const { adapter, db, bus, client, delays } = await setup(t, {});
  delays.post = posting.promise;
  const child: ChildRunRecord = {
    runId: "child", childSessionId: "cs", parentSessionId: "ps", label: "Research", task: "Check facts",
    backend: "pi", model: null, status: "running", slackChannel: CHANNEL, slackThreadTs: TS,
    slackCardTs: null, startedAt: 100, endedAt: null, resultText: null, error: null,
  };
  db.upsertChildRun(child);
  bus.emit("child.spawned", { child });
  await setImmediate();
  for (const isError of [false, true]) {
    bus.emit("child.progress", { runId: child.runId, childSessionId: "cs", parentSessionId: "ps", toolName: "read", isError });
  }
  const ended: ChildRunRecord = { ...child, status: "completed", endedAt: 200, resultText: `Found evidence. ${"x".repeat(3000)}` };
  db.upsertChildRun(ended);
  bus.emit("child.ended", { child: ended });
  assert.equal(client.chat.update.mock.callCount(), 0);
  posting.release();
  await adapter.stop();

  const posts = client.chat.postMessage.mock.calls.map(({ arguments: [args] }) => args);
  assert.equal(posts.length, 1);
  assert.equal(posts[0].thread_ts, TS);
  assert.match(JSON.stringify(posts[0]), /Research — running/);
  const updates = client.chat.update.mock.calls.map(({ arguments: [args] }) => args);
  const [last] = updates.slice(-1);
  assert.ok(updates.every(({ ts }) => ts === "reply.1"));
  assert.ok(updates.slice(0, -1).some(({ text }) => text?.includes("read ×2 (1 failed)")));
  assert.match(last.text ?? "", /Research — completed[\s\S]*Found evidence\./);
  assert.match(last.text ?? "", /…$/);
  assert.ok(JSON.stringify(last).includes('"type":"section"'));
  assert.deepEqual(db.getChildRun(child.runId), { ...ended, slackCardTs: "reply.1" });
});

test("steers only the running Slack turn after a full quiet interval following a visible tool update", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"] });
  const queuedBehind = gate();
  const finish = gate();
  t.after(() => { queuedBehind.release(); finish.release(); });
  const { adapter, cfg, db, engine, socket, requests, steer } = await setup(t, { turnPresenceSec: 1 }, async (req) => {
    await (req.prompt === "Other turn" ? queuedBehind : finish).promise;
    return "Done";
  });
  const conversationKey = "slack:dm:D123";
  const other = engine.runTurn({ conversationKey, prompt: "Other turn", principal: { channel: "api" } });
  socket.deliver(DM);
  await setImmediate();
  t.mock.timers.tick(2000);
  assert.equal(steer.mock.callCount(), 0);
  queuedBehind.release();
  await other;
  await setImmediate();
  const [, request] = requests;
  t.mock.timers.tick(600);
  const registry = new ToolRegistry();
  registry.registerMany(createSlackTools(adapter.webClient, cfg, db));
  const ctx = { ...request, workspace: cfg.agent.workspace };
  await registry.execute("progress_card", { action: "create", title: "Checked the input" }, ctx);
  t.mock.timers.tick(999);
  assert.equal(steer.mock.callCount(), 0);
  t.mock.timers.tick(1);
  assert.deepEqual(steer.mock.calls[0].arguments, [request.sessionId, "[System: Still working — post a brief progress update for the user in Slack if helpful.]"]);
  finish.release();
  await adapter.stop();
  t.mock.timers.tick(2000);
  assert.equal(steer.mock.callCount(), 1);
});

test("message tool routes Slack actions with the correct arguments and returns Slack receipts", async (t) => {
  const { cfg, db, client } = await setup(t, {});
  const registry = new ToolRegistry();
  registry.registerMany(createSlackTools(client, cfg, db));
  const ctx: ToolCallContext = {
    sessionId: "test", conversationKey: "test", runId: "test", workspace: "/private/tmp",
    principal: { channel: "slack", channelId: CHANNEL, threadTs: TS },
  };
  const exec = async (action: string, params: Record<string, unknown> = {}) => {
    const result = await registry.execute("message", { action, ...params }, ctx);
    assert.notEqual(result.isError, true, result.content[0].type === "text" ? result.content[0].text : undefined);
    return result.details;
  };
  const blocks = [{ type: "section", text: { type: "plain_text", text: "Hi" } }];
  assert.equal((await exec("send", { target: "<#C456|elsewhere>", text: "Hi", threadTs: "root", blocks: JSON.stringify(blocks) }))?.ts, "reply.1");
  assert.deepEqual(client.chat.postMessage.mock.calls[0].arguments, [{ channel: "C456", text: "Hi", thread_ts: "root", blocks }]);
  assert.deepEqual((await exec("read", { limit: 9 }))?.messages, [{ text: "History" }]);
  assert.deepEqual(client.conversations.history.mock.calls[0].arguments, [{ channel: CHANNEL, limit: 9 }]);
  assert.deepEqual((await exec("read", { threadTs: TS, limit: 12 }))?.messages, [{ text: "Thread" }]);
  assert.deepEqual(client.conversations.replies.mock.calls[0].arguments, [{ channel: CHANNEL, ts: TS, limit: 12 }]);
  await exec("react", { ts: TS, emoji: ":eyes:" });
  assert.deepEqual(client.reactions.add.mock.calls[0].arguments, [{ channel: CHANNEL, timestamp: TS, name: "eyes" }]);
  assert.deepEqual((await exec("reactions", { ts: TS }))?.message, { reactions: [{ name: "eyes" }] });
  assert.deepEqual(client.reactions.get.mock.calls[0].arguments, [{ channel: CHANNEL, timestamp: TS }]);
  assert.deepEqual((await exec("member-info", { userId: `<@${USER}>` }))?.user, { profile: { display_name: "Ada Lovelace" } });
  assert.deepEqual(client.users.info.mock.calls[0].arguments, [{ user: USER }]);
  assert.deepEqual((await exec("member-info", { limit: 7 }))?.members, [{ id: USER }]);
  assert.deepEqual(client.users.list.mock.calls[0].arguments, [{ limit: 7 }]);
  await exec("edit", { ts: "reply.1", text: "Updated" });
  assert.deepEqual(client.chat.update.mock.calls[0].arguments, [{ channel: CHANNEL, ts: "reply.1", text: "Updated", blocks: undefined }]);
  await exec("delete", { ts: "reply.1" });
  assert.deepEqual(client.chat.delete.mock.calls[0].arguments, [{ channel: CHANNEL, ts: "reply.1" }]);
  assert.deepEqual((await exec("conversation-open", { userId: USER }))?.channel, { id: "D123" });
  assert.deepEqual(client.conversations.open.mock.calls[0].arguments, [{ users: USER }]);
  await exec("upload-file", { path: "artifact.txt", text: "Results" });
  assert.deepEqual(client.files.uploadV2.mock.calls[0].arguments, [{
    file: "/private/tmp/artifact.txt", filename: "artifact.txt", channel_id: CHANNEL, initial_comment: "Results", thread_ts: TS,
  }]);
});

test("download-file resolves private URLs by file ID and saves within downloadsDir", async (t) => {
  const directory = await mkdtemp(path.join(tmpdir(), "ooda-slack-tool-test-"));
  t.after(() => rm(directory, { recursive: true }));
  const fetch = t.mock.method(globalThis, "fetch", async (_url: URL) => new Response("notes", { headers: { "content-type": "text/plain" } }));
  const { cfg, db, client } = await setup(t, { downloadsDir: directory });
  const registry = new ToolRegistry();
  registry.registerMany(createSlackTools(client, cfg, db));
  const ctx = { sessionId: "test", conversationKey: "test", runId: "test", workspace: directory, principal: { channel: "api" } } satisfies ToolCallContext;

  for (const input of [{ fileId: "F123" }, { url: "https://files.slack.com/private/direct.txt" }]) {
    const result = await registry.execute("message", { action: "download-file", ...input }, ctx);
    const localPath = result.details?.localPath;
    assert.equal(typeof localPath, "string");
    assert.equal(path.dirname(String(localPath)), directory);
    assert.equal(await readFile(String(localPath), "utf8"), "notes");
  }
  assert.deepEqual(client.files.info.mock.calls[0].arguments, [{ file: "F123" }]);
  assert.deepEqual(fetch.mock.calls.map(({ arguments: [url] }) => {
    assert.ok(url instanceof URL);
    return url.pathname;
  }), ["/private/notes.txt", "/private/direct.txt"]);
});

test("progress_card creates a threaded Block Kit message, then updates and completes that card", async (t) => {
  const { cfg, db, client } = await setup(t, {});
  const registry = new ToolRegistry();
  registry.registerMany(createSlackTools(client, cfg, db));
  const ctx = {
    sessionId: "test", conversationKey: "test", runId: "test", workspace: cfg.agent.workspace,
    principal: { channel: "slack", channelId: CHANNEL, threadTs: TS },
  } satisfies ToolCallContext;
  const initial = await registry.execute("progress_card", { action: "create", title: "Import", steps: ["Read rows"] }, ctx);
  assert.equal(initial.details?.ts, "reply.1");
  const [post] = client.chat.postMessage.mock.calls[0].arguments;
  assert.equal(post.thread_ts, TS);
  assert.match(JSON.stringify(post), /"type":"section".*Import — In progress.*Read rows/);
  await registry.execute("progress_card", { action: "update", ts: initial.details?.ts, title: "Import", steps: [{ label: "Read rows", status: "done" }] }, ctx);
  await registry.execute("progress_card", { action: "complete", ts: initial.details?.ts, title: "Import", text: "20 rows imported" }, ctx);
  const [update, complete] = client.chat.update.mock.calls.map(({ arguments: [args] }) => args);
  assert.equal(update.ts, "reply.1");
  assert.equal(complete.ts, "reply.1");
  assert.match(JSON.stringify(update), /Read rows — done/);
  assert.match(JSON.stringify(complete), /Import — Complete.*20 rows imported/);
});
