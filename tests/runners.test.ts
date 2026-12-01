import assert from "node:assert/strict";
import { access, mkdir, mkdtemp, readFile, rm, stat, symlink, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { TestContext } from "node:test";
import { Type } from "typebox";
import { defaultConfig } from "../src/config.ts";
import { OodaEngine } from "../src/core/engine.ts";
import { HarnessEventBus } from "../src/core/events.ts";
import { buildSystemPrompt } from "../src/core/prompt.ts";
import { ClaudeCliRunner } from "../src/runners/claude-cli-runner.ts";
import { CodexCliRunner } from "../src/runners/codex-cli-runner.ts";
import { startMcpBridge } from "../src/runners/mcp-bridge.ts";
import { PiRunner } from "../src/runners/pi-runner.ts";
import { StateDb } from "../src/store/db.ts";
import { ToolRegistry } from "../src/tools/registry.ts";
import type { BackendKind, Principal, ToolCallContext, TurnEvent, TurnRunner } from "../src/types.ts";

const principal = { channel: "api", userId: "test-user" } satisfies Principal;

async function fixture(t: TestContext, backend: BackendKind, toolName = "lookup") {
  const dir = await mkdtemp(join(tmpdir(), "ooda-runners-test-"));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir: dir, sessionsDir: join(dir, "sessions"), skillsDirs: [] });
  cfg.runtime.backend = backend;
  cfg.runtime.timeoutSec = 5;
  const db = new StateDb(join(dir, "state.sqlite"));
  const engine = new OodaEngine(cfg, db, new HarnessEventBus());
  const calls: ToolCallContext[] = [];
  const tools = new ToolRegistry();
  tools.register({
    name: toolName, label: "Lookup", description: "Retrieve a value",
    parameters: Type.Object({ key: Type.String() }),
    async execute(args, ctx) {
      calls.push(ctx);
      return { content: [{ type: "text", text: `${ctx.principal.userId}:${args.key}` }] };
    },
  });
  t.after(async () => {
    try { await engine.dispose(); } finally {
      db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });
  const install = <T extends TurnRunner>(runner: T): T => { engine.registerRunner(runner); return runner; };
  const command = async (script: string) => {
    const file = join(dir, "mock.mjs");
    await writeFile(file, `#!/usr/bin/env node\n${script}`, { mode: 0o700 });
    return file;
  };
  return { cfg, db, engine, tools, calls, install, command, dir };
}

function toolEvents(events: TurnEvent[]) {
  return events.filter((e) => e.type === "tool_start" || e.type === "tool_end").map((event) => {
    if (event.type === "tool_end") assert.ok(event.durationMs >= 0);
    return [event.type, event.toolName, event.toolCallId];
  });
}

test("workspace bootstrap is ordered, scoped, replaceable, and read fresh on each turn", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-bootstrap-test-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const workspace = join(dir, "workspace");
  await mkdir(workspace);
  await Promise.all([
    writeFile(join(workspace, "SOUL.md"), "Act with care.\n"),
    writeFile(join(workspace, "AGENTS.md"), "Follow the SOP."),
    writeFile(join(workspace, "TOOLS.md"), " \n"),
    writeFile(join(workspace, "USER.md"), "Private preferences."),
    writeFile(join(workspace, "CUSTOM.md"), "Custom rules."),
    writeFile(join(dir, "outside.md"), "Outside the workspace."),
  ]);
  await symlink(join(dir, "outside.md"), join(workspace, "escape.md"));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace, systemPrompt: "Base instructions" });
  cfg.agent.bootstrapFiles.push({ path: "missing.md" }, { path: "escape.md" });
  const publicPrompt = "Base instructions\n\n## SOUL.md\n\nAct with care.\n\n## AGENTS.md\n\nFollow the SOP.";
  for (const chatType of ["channel", "group"] as const) {
    assert.equal(await buildSystemPrompt(cfg, { channel: "slack", chatType }), publicPrompt);
  }
  for (const chatType of ["direct", "internal", "cli"] as const) {
    assert.equal(await buildSystemPrompt(cfg, { channel: "cli", chatType }), publicPrompt + "\n\n## USER.md\n\nPrivate preferences.");
  }
  await writeFile(join(workspace, "SOUL.md"), "Updated persona.");
  cfg.agent.bootstrapFiles = [{ path: "CUSTOM.md" }, { path: "SOUL.md" }];
  assert.equal(await buildSystemPrompt(cfg, principal, "Turn override"),
    "Turn override\n\n## CUSTOM.md\n\nCustom rules.\n\n## SOUL.md\n\nUpdated persona.");
  cfg.agent.bootstrapFiles = [];
  assert.equal(await buildSystemPrompt(cfg, principal), "Base instructions");
});

test("MCP bridge requires a bearer token and maps JSON-RPC calls to the run context", async (t) => {
  const { tools, calls, dir } = await fixture(t, "claude-cli");
  const context = { sessionId: "s", conversationKey: "c", runId: "r", principal, workspace: dir };
  const bridge = await startMcpBridge(tools, context);
  t.after(() => bridge.close());
  const request = (method: string, params = {}, token = bridge.token) => fetch(bridge.url, {
    method: "POST", headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
  });
  assert.equal(new URL(bridge.url).hostname, "127.0.0.1");
  assert.equal((await request("tools/call", { name: "lookup", arguments: { key: "a" } }, "wrong")).status, 401);
  const initialized = await (await request("initialize", { protocolVersion: "2025-03-26" })).json();
  assert.equal(initialized.result.protocolVersion, "2025-03-26");
  assert.deepEqual(initialized.result.capabilities, { tools: {} });
  const listed = await (await request("tools/list")).json();
  assert.equal(listed.result.tools[0].name, "lookup");
  assert.equal(listed.result.tools[0].inputSchema.properties.key.type, "string");
  const invalid = await (await request("tools/call", { name: "lookup", arguments: { key: 1 } })).json();
  assert.equal(invalid.error.code, -32602);
  const reply = await (await request("tools/call", { name: "lookup", arguments: { key: "a" } })).json();
  assert.deepEqual(reply.result, { content: [{ type: "text", text: "test-user:a" }], isError: false });
  assert.equal(calls.length, 1);
  assert.equal(calls[0]?.runId, "r");
  assert.deepEqual(calls[0]?.principal, principal);
  const config = await bridge.writeClaudeMcpConfigFile();
  assert.equal((await stat(config)).mode & 0o777, 0o600);
  await bridge.close();
  await assert.rejects(access(config), { code: "ENOENT" });
  await assert.rejects(request("ping"));
});

const claudeScript = String.raw`
import assert from 'node:assert/strict';
import { readFileSync, writeFileSync } from 'node:fs';
import { createInterface } from 'node:readline';
const args = process.argv.slice(2);
const arg = (flag) => args[args.indexOf(flag) + 1];
const resumed = args.includes('--resume');
const session_id = resumed ? arg('--resume') : arg('--session-id');
assert.ok(args.includes('--strict-mcp-config'));
assert.equal(arg('--permission-prompt-tool'), 'stdio');
assert.equal(arg('--model'), 'fixture-claude');
assert.equal(arg('--system-prompt-snapshot'), 'off');
assert.match(session_id, /^[a-f0-9-]{36}$/);
const { mcpServers: { ooda: bridge } } = JSON.parse(readFileSync(arg('--mcp-config'), 'utf8'));
const send = (data) => console.log(JSON.stringify({ session_id, ...data }));
const stream = (delta) => send({ type: 'stream_event', event: { type: 'content_block_delta', delta } });
const assistant = (content) => send({ type: 'assistant', message: { content } });
process.on('SIGINT', () => { writeFileSync('claude-interrupted', 'SIGINT'); process.exit(0); });
const input = createInterface({ input: process.stdin });
for await (const line of input) {
  const m = JSON.parse(line);
  if (m.type === 'control_request') {
    assert.equal(m.request.subtype, 'initialize');
    const persona = resumed ? 'Updated persona' : 'Original persona';
    assert.equal(m.request.appendSystemPrompt, 'test instructions\n\n## SOUL.md\n\n' + persona + '\n\nrecalled memory');
    send({ type: 'control_response', response: { subtype: 'success', request_id: m.request_id } });
  } else if (m.type === 'user') {
    const prompt = m.message.content[0].text;
    if (prompt === 'stop') {
      stream({ type: 'text_delta', text: 'waiting' });
    } else if (resumed) {
      assert.equal(prompt, 'next');
      assistant([{ type: 'text', text: 'resumed' }]);
      send({ type: 'result', subtype: 'success', result: 'resumed' });
    } else {
      assert.equal(prompt, 'lookup');
      stream({ type: 'thinking_delta', thinking: 'checking' });
      stream({ type: 'text_delta', text: 'work' });
      assistant([{ type: 'text', text: 'work' }, { type: 'tool_use', id: 'c1', name: 'mcp__ooda__lookup', input: { key: 'claude' } }]);
      send({ type: 'control_request', request_id: 'outside', request: { subtype: 'can_use_tool', tool_name: 'Write', input: { file_path: '../outside' } } });
      send({ type: 'control_request', request_id: 'inside', request: { subtype: 'can_use_tool', tool_name: 'Read', input: { file_path: 'mock.mjs' } } });
    }
  } else if (m.type === 'control_response') {
    if (m.response.request_id === 'outside') assert.equal(m.response.response.behavior, 'deny');
    if (m.response.request_id === 'inside') assert.equal(m.response.response.behavior, 'allow');
    if (m.response.request_id === 'outside' || m.response.request_id === 'inside') {
      if (!globalThis.seenPermission) { globalThis.seenPermission = true; continue; }
      send({ type: 'control_request', request_id: 'mcp1', request: { subtype: 'can_use_tool', tool_name: 'mcp__ooda__lookup', input: { key: 'claude' } } });
      continue;
    }
    assert.equal(m.response.request_id, 'mcp1');
    assert.equal(m.response.response.behavior, 'allow');
    const response = await fetch(bridge.url, {
      method: 'POST', headers: { ...bridge.headers, 'content-type': 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name: 'lookup', arguments: m.response.response.updatedInput } }),
    });
    assert.equal(response.status, 200);
    const { result } = await response.json();
    send({ type: 'user', message: { content: [{ type: 'tool_result', tool_use_id: 'c1', content: result.content }] } });
    stream({ type: 'text_delta', text: result.content[0].text });
    send({ type: 'result', subtype: 'success', result: result.content[0].text, usage: { output_tokens: 3 } });
  }
}`;

test("Claude CLI streams, calls the MCP bridge, resumes, and terminates on abort", { timeout: 15_000 }, async (t) => {
  const { cfg, db, engine, tools, calls, install, command, dir } = await fixture(t, "claude-cli");
  cfg.runtime.claudeCli.command = await command(claudeScript);
  cfg.runtime.claudeCli.model = "fixture-claude";
  cfg.agent.systemPrompt = "test instructions";
  await writeFile(join(dir, "SOUL.md"), "Original persona");
  engine.setMemoryHook({ async recallForPrompt() { return "recalled memory"; } });
  install(new ClaudeCliRunner(cfg, db, tools));
  const events: TurnEvent[] = [];
  const input = { conversationKey: "claude", principal };
  const { sessionId } = engine.getOrCreateSession(input);
  let steering: Promise<boolean> | undefined;
  const first = await engine.runTurn({ ...input, prompt: "lookup", onEvent(event) {
    events.push(event);
    if (event.type === "tool_start") steering = engine.steer(sessionId, "live adjustment");
  } });
  assert.equal(await steering, false);
  assert.equal(first.text, "test-user:claude");
  assert.equal(first.usage?.outputTokens, 3);
  assert.ok(first.nativeSessionId);
  assert.equal(db.getSessionById(sessionId)?.nativeSessionId, first.nativeSessionId);
  assert.deepEqual(events.filter((e) => e.type === "delta").map((e) => e.text), ["work", "test-user:claude"]);
  assert.ok(events.some((e) => e.type === "thinking" && e.text === "checking"));
  assert.deepEqual(toolEvents(events), [["tool_start", "mcp__ooda__lookup", "c1"], ["tool_end", "mcp__ooda__lookup", "c1"]]);
  assert.equal(calls[0]?.runId, first.runId);
  await writeFile(join(dir, "SOUL.md"), "Updated persona");
  const resumed = await engine.runTurn({ ...input, prompt: "next" });
  assert.equal(resumed.text, "resumed");
  assert.equal(resumed.nativeSessionId, first.nativeSessionId);
  let aborting: Promise<boolean> | undefined;
  const aborted = await engine.runTurn({ ...input, prompt: "stop", onEvent(event) {
    if (event.type === "delta") aborting = engine.abort(sessionId);
  } });
  assert.equal(await aborting, true);
  assert.equal(aborted.aborted, true);
  assert.equal(aborted.text, "waiting");
  assert.equal(await readFile(join(dir, "claude-interrupted"), "utf8"), "SIGINT");
});

const codexScript = String.raw`
import assert from 'node:assert/strict';
import { readFileSync, writeFileSync } from 'node:fs';
import { createInterface } from 'node:readline';
assert.deepEqual(process.argv.slice(2), ['app-server', '--listen', 'stdio://']);
const threadId = 'persisted-thread';
const turnId = 'active-turn';
const send = (message) => console.log(JSON.stringify(message));
const reply = (id, result) => send({ id, result });
const notify = (method, params) => send({ method, params: { threadId, turnId, ...params } });
const complete = (status, items = []) => notify('turn/completed', { turn: { id: turnId, status, items } });
let initialized = false, resumed = false, responses = 0, steering = false;
let tool;
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params, result } = JSON.parse(line);
  switch (method) {
    case 'initialize':
      assert.equal(params.capabilities.experimentalApi, true);
      reply(id, {});
      break;
    case 'initialized':
      initialized = true;
      break;
    case 'thread/start':
      assert.ok(initialized);
      assert.equal(params.ephemeral, false);
      tool = params.dynamicTools[0].name;
      assert.match(tool, /^[A-Za-z0-9_-]{1,64}$/);
      assert.equal(params.dynamicTools[0].inputSchema.properties.key.type, 'string');
      assert.equal(params.developerInstructions, 'test instructions\n\n## SOUL.md\n\nOriginal persona');
      assert.equal(params.config.project_doc_max_bytes, 0);
      writeFileSync('persisted-tool', tool);
      reply(id, { thread: { id: threadId } });
      break;
    case 'thread/resume':
      assert.ok(initialized);
      assert.equal(params.threadId, threadId);
      assert.equal(params.developerInstructions, 'test instructions\n\n## SOUL.md\n\nUpdated persona');
      tool = readFileSync('persisted-tool', 'utf8');
      resumed = true;
      reply(id, { thread: { id: threadId } });
      break;
    case 'turn/start': {
      assert.equal(params.threadId, threadId);
      const input = params.input[0].text;
      reply(id, { turn: { id: turnId, status: 'inProgress' } });
      if (input === 'stop') {
        assert.ok(resumed);
        notify('item/agentMessage/delta', { itemId: 'm', delta: 'waiting' });
      } else if (resumed) {
        assert.equal(input, 'next');
        send({ id: 'resumedTool', method: 'item/tool/call', params: { threadId, turnId, callId: 'c2', tool, arguments: { key: 'resumed' } } });
      } else {
        assert.equal(input, 'lookup');
        notify('item/agentMessage/delta', { itemId: 'm', delta: 'checking ' });
        for (const requestId of ['tool1', 'retry1']) {
          send({ id: requestId, method: 'item/tool/call', params: { threadId, turnId, callId: 'c1', tool, arguments: { key: 'codex' } } });
        }
      }
      break;
    }
    case 'turn/steer':
      assert.equal(params.expectedTurnId, turnId);
      assert.equal(params.threadId, threadId);
      assert.equal(params.input[0].text, 'keep going');
      steering = true;
      reply(id, { turnId });
      break;
    case 'turn/interrupt':
      assert.equal(params.turnId, turnId);
      assert.equal(params.threadId, threadId);
      reply(id, {});
      complete('interrupted', [{ type: 'agentMessage', id: 'm', text: 'interrupted over RPC' }]);
      break;
    default:
      if (id === 'resumedTool') {
        assert.deepEqual(result, { success: true, contentItems: [{ type: 'inputText', text: 'test-user:resumed' }] });
        complete('completed', [{ type: 'agentMessage', id: 'm', text: 'resumed' }]);
        break;
      }
      assert.ok(id === 'tool1' || id === 'retry1');
      assert.ok(steering);
      assert.deepEqual(result, { success: true, contentItems: [{ type: 'inputText', text: 'test-user:codex' }] });
      if (++responses === 2) {
        notify('item/agentMessage/delta', { itemId: 'm', delta: result.contentItems[0].text });
        complete('completed', [{ type: 'agentMessage', id: 'm', text: 'checking test-user:codex' }]);
      }
  }
}`;

test("Codex CLI resumes its thread, dedupes app-server calls, and steers and interrupts over RPC", { timeout: 15_000 }, async (t) => {
  const { cfg, db, tools, engine, calls, install, command, dir } = await fixture(t, "codex-cli", "remote.lookup");
  cfg.runtime.codexCli.command = await command(codexScript);
  cfg.agent.systemPrompt = "test instructions";
  await writeFile(join(dir, "SOUL.md"), "Original persona");
  install(new CodexCliRunner(cfg, db, tools));
  const input = { conversationKey: "codex", principal };
  const { sessionId } = engine.getOrCreateSession(input);
  const events: TurnEvent[] = [];
  let steering: Promise<boolean> | undefined;
  const first = await engine.runTurn({ ...input, prompt: "lookup", onEvent(event) {
    events.push(event);
    if (event.type === "delta" && !steering) steering = engine.steer(sessionId, "keep going");
  } });
  assert.equal(await steering, true);
  assert.equal(first.nativeSessionId, "persisted-thread");
  assert.equal(first.text, "checking test-user:codex");
  assert.equal(db.getSessionById(sessionId)?.nativeSessionId, first.nativeSessionId);
  assert.deepEqual(events.filter((e) => e.type === "delta").map((e) => e.text), ["checking ", "test-user:codex"]);
  const toolName = await readFile(join(dir, "persisted-tool"), "utf8");
  assert.deepEqual(toolEvents(events), [["tool_start", toolName, "c1"], ["tool_end", toolName, "c1"]]);
  assert.equal(calls.length, 1);
  assert.equal(calls[0]?.runId, first.runId);
  await writeFile(join(dir, "SOUL.md"), "Updated persona");
  const resumed = await engine.runTurn({ ...input, prompt: "next" });
  assert.equal(resumed.text, "resumed");
  assert.equal(resumed.nativeSessionId, first.nativeSessionId);
  assert.equal(calls[1]?.runId, resumed.runId);
  let aborting: Promise<boolean> | undefined;
  const aborted = await engine.runTurn({ ...input, prompt: "stop", onEvent(event) {
    if (event.type === "delta" && !aborting) aborting = engine.abort(sessionId);
  } });
  assert.equal(await aborting, true);
  assert.equal(aborted.aborted, true);
  assert.equal(aborted.text, "interrupted over RPC");
});

test("Pi sends custom Responses credentials, turn instructions and registry tools through the installed SDK", { timeout: 15_000 }, async (t) => {
  const { cfg, db, tools, engine, calls, install, dir } = await fixture(t, "pi");
  const wire: Array<{ path?: string; auth?: string; body: string }> = [];
  let fleetFetches = 0;
  const server = createServer(async (req, res) => {
    if (req.url === "/fleet") {
      fleetFetches++;
      res.end("fleet rules");
      return;
    }
    req.setEncoding("utf8");
    let body = "";
    for await (const chunk of req) body += chunk;
    wire.push({ path: req.url, auth: req.headers.authorization, body });
    const attempt = wire.length;
    const message = {
      type: "message", id: `msg_${attempt}`, role: "assistant", status: "completed",
      content: [{ type: "output_text", text: attempt === 2 ? "looked up" : "again", annotations: [] }],
    };
    const thought = { type: "reasoning", id: "rs_1", summary: [{ type: "summary_text", text: "need lookup" }] };
    const tool = { type: "function_call", id: "fc_1", call_id: "call_1", name: "lookup", arguments: '{"key":"pi"}', status: "completed" };
    const output = attempt === 1 ? [thought, tool] : [message];
    res.writeHead(200, { "content-type": "text/event-stream" });
    const event = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
    event("response.created", { response: { id: `resp_${attempt}`, status: "in_progress" } });
    for (const [output_index, item] of output.entries()) {
      event("response.output_item.added", { output_index, item: item === message ? { ...item, content: [] } : item });
      if (item === message) event("response.output_text.delta", { output_index, delta: message.content[0]?.text });
      if (item === thought) event("response.reasoning_summary_text.delta", { output_index, delta: "need lookup" });
      event("response.output_item.done", { output_index, item });
    }
    event("response.completed", { response: { id: `resp_${attempt}`, status: "completed", output, usage: { input_tokens: 23, output_tokens: 4 } } });
    res.end();
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  t.after(() => {
    server.closeAllConnections();
    return new Promise<void>((resolve) => server.close(() => resolve()));
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const base = `http://127.0.0.1:${address.port}`;
  cfg.agent.fleetPromptUrl = `${base}/fleet`;
  cfg.agent.systemPrompt = "default instructions";
  await writeFile(join(dir, "SOUL.md"), "Original Pi persona");
  await writeFile(join(dir, "AGENTS.md"), "Pi workspace SOP");
  await writeFile(join(dir, "USER.md"), "Pi private sentinel");
  cfg.runtime.providers["codex-lb"] = {
    api: "openai-responses", baseUrl: `${base}/provider`, apiKey: "pi-fixture-key", authHeader: true,
    models: [{ id: "fixture-pi", name: "Fixture", reasoning: true, input: ["text", "image"], maxTokens: 1024, contextWindow: 32000 }],
  };
  cfg.runtime.model = "fixture-pi";
  cfg.runtime.thinkingLevel = "low";
  engine.setMemoryHook({ async recallForPrompt(prompt) { return prompt === "first prompt" ? "turn-local context" : null; } });
  install(new PiRunner(cfg, db, tools));
  const events: TurnEvent[] = [];
  const input = { conversationKey: "pi", principal: { ...principal, chatType: "channel" } as const };
  const record = engine.getOrCreateSession(input);
  await assert.rejects(access(record.sessionFile), { code: "ENOENT" });
  const first = await engine.runTurn({ ...input, prompt: "first prompt", systemPromptOverride: "override instructions", onEvent: (event) => events.push(event) });
  assert.equal(first.text, "looked up");
  assert.equal(first.usage?.outputTokens, 8);
  assert.equal(calls.length, 1);
  assert.equal(calls[0]?.runId, first.runId);
  assert.ok(events.some((event) => event.type === "thinking" && event.text === "need lookup"));
  assert.deepEqual(events.filter((event) => event.type === "delta").map((event) => event.text), ["looked up"]);
  assert.deepEqual(toolEvents(events), [["tool_start", "lookup", "call_1|fc_1"], ["tool_end", "lookup", "call_1|fc_1"]]);
  assert.equal(wire[0]?.path, "/provider/responses");
  assert.equal(wire[0]?.auth, "Bearer pi-fixture-key");
  const request = JSON.parse(wire[0]?.body ?? "{}");
  assert.equal(request.model, "fixture-pi");
  assert.ok(request.tools.some((tool: { name?: string }) => tool.name === "lookup"));
  assert.match(JSON.stringify(request.input), /override instructions/);
  assert.match(JSON.stringify(request.input), /Original Pi persona/);
  assert.equal(JSON.stringify(request.input).match(/Pi workspace SOP/g)?.length, 1);
  assert.doesNotMatch(wire[0].body, /Pi private sentinel/);
  assert.match(JSON.stringify(request.input), /fleet rules/);
  assert.ok(request.input.some((entry: { role: string; content: unknown }) => entry.role === "user" && JSON.stringify(entry.content).includes("turn-local context")));
  assert.match(wire[1]?.body ?? "", /test-user:pi/);
  assert.match(await readFile(record.sessionFile, "utf8"), /looked up/);
  await writeFile(join(dir, "SOUL.md"), "Updated Pi persona");
  cfg.runtime = { ...cfg.runtime, providers: {
    ...cfg.runtime.providers, "codex-lb": { ...cfg.runtime.providers["codex-lb"], apiKey: "updated-key" },
  } };
  const resumed = await engine.runTurn({ ...input, prompt: "second prompt" });
  assert.equal(resumed.text, "again");
  assert.match(wire[2]?.body ?? "", /default instructions/);
  assert.match(wire[2]?.body ?? "", /Updated Pi persona/);
  assert.doesNotMatch(wire[2]?.body ?? "", /Original Pi persona|Pi private sentinel/);
  assert.equal(wire[2]?.auth, "Bearer updated-key");
  assert.match(wire[2]?.body ?? "", /first prompt/);
  assert.equal(fleetFetches, 1);
});
