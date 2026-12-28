import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { chmod, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import type { OodaRunner, RunnerTurnRequest, TurnEvent, TypedRunnerFailure } from "@unblocklabs/ooda-sdk";
import agyPlugin, { agyApiFailure } from "../src/index.ts";

type TurnError = Error & { code?: string; failure?: TypedRunnerFailure; partialToolCalls?: { toolName: string }[] };
type Seen = { args: string[]; lines: string[]; cwd: string };

/**
 * A fake `agy`: records its argv and everything written to stdin until EOF (`seen`), then runs `body` with `send`,
 * `init`, `step`, `say`, `tool`, `result`, `sleep`.
 */
async function fixture(t: TestContext, body: string, pluginConfig: Record<string, unknown> = {}, autoApprove = true) {
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-agy-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const command = path.join(dir, "agy.mjs");
  await writeFile(command, `#!${process.execPath}
import { writeFileSync } from "node:fs";
import { createInterface } from "node:readline";
const args = process.argv.slice(2);
const lines = [];
for await (const line of createInterface({ input: process.stdin })) lines.push(line);
writeFileSync("seen.json", JSON.stringify({ args, lines, cwd: process.cwd() }));
const send = (event) => console.log(JSON.stringify(event));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const init = (conversation_id = "conv-1") => send({ event: "init", conversation_id, init: { cwd: process.cwd(), tools: [], permission_mode: "always-proceed" } });
const step = (step_update) => send({ event: "step_update", step_update: { conversation_id: "conv-1", ...step_update } });
const say = (text_delta, state = "ACTIVE", step_index = 2) => step({ step_index, state, step_type: "agent_response", text_delta });
const tool = (step_index, state, extra = {}) => step({ step_index, state, step_type: "tool", tool_name: "run_command", ...extra });
const result = (fields = {}) => send({ event: "result", result: { conversation_id: "conv-1", status: "SUCCESS", response: "done", ...fields } });
${body}
`);
  await chmod(command, 0o755);
  let runner: OodaRunner | undefined;
  await agyPlugin.register({
    host: {
      sdkApiVersion: 1, sdkMinorVersion: 15, agentId: "test", workspace: dir, stateDir: dir, configPath: path.join(dir, "ooda.json"),
      pluginConfig: { command, ...pluginConfig },
      defaults: { autoApproveRunnerPrompts: autoApprove, claudeIdleTimeoutSec: 0, thinkingLevel: "off" },
      logger: { debug() {}, info() {}, warn() {}, error() {} }, listTools: () => [], executeTool: async () => ({ content: [] }),
    } as never,
    registerRunner(r: OodaRunner) { runner = r; },
  } as never);
  assert.ok(runner);
  const agy = runner;
  t.after(() => agy.dispose());
  const events: TurnEvent[] = [];
  const run = (req: Partial<RunnerTurnRequest> = {}) => agy.runTurn({
    runId: "r1", sessionId: "s1", sessionKey: "s1", lane: "cli", principal: { medium: "cli", chatType: "internal" },
    prompt: "go", systemPrompt: "Be brief.", contextStrategy: "resume", wakeContextBlocks: [], recentEvents: [],
    onEvent: (event) => events.push(event), ...req,
  } as RunnerTurnRequest);
  const failed = async (req?: Partial<RunnerTurnRequest>) => {
    try { await run(req); } catch (err) { return err as TurnError; }
    throw new Error("expected the turn to fail");
  };
  const seen = async () => JSON.parse(await readFile(path.join(dir, "seen.json"), "utf8")) as Seen;
  return { dir, runner: agy, run, failed, seen, events };
}

const flag = ({ args }: Seen, name: string) => args.includes(name) ? args[args.indexOf(name) + 1] : undefined;
const content = ({ lines }: Seen) => (JSON.parse(lines[0]) as { message: { content: string } }).message.content;

test("a fresh turn sends the system prompt and prompt on stdin, streams deltas, and reports usage and the conversation", async (t) => {
  const f = await fixture(t, `
    init(); step({ step_index: 0, state: "DONE", step_type: "user_input" });
    say("Hel"); say("lo\\n", "DONE");
    result({ response: "Hello\\n", usage: { input_tokens: 10, output_tokens: 4, thinking_tokens: 2, cache_read_tokens: 7, total_tokens: 14 } });`);
  const res = await f.run();
  assert.deepEqual([res.runner, res.model, res.text, res.nativeHandleId, res.aborted], ["agy-cli", "gemini-4-neon-medium", "Hello\n", "conv-1", undefined]);
  assert.deepEqual(res.usage, { inputTokens: 10, outputTokens: 4, cacheReadTokens: 7 });
  assert.deepEqual(f.events, [{ type: "delta", text: "Hel" }, { type: "delta", text: "lo\n" }]);
  const seen = await f.seen();
  assert.equal(seen.lines.length, 1);
  assert.deepEqual(JSON.parse(seen.lines[0]), { event: "user", message: { content: "Be brief.\n\ngo" } });
  assert.deepEqual(seen.args, ["--input-format", "stream-json", "--output-format", "stream-json", "--disable-slash-commands",
    "--model", "gemini-4-neon-medium", "--dangerously-skip-permissions"]);
  assert.deepEqual(f.runner.capabilities, { supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: false,
    enforcesHarnessToolList: false, supportsImages: false, bridgesHarnessTools: false });
  assert.equal(await f.runner.steer("s1", "x"), false);
});

test("a result with no streamed text is emitted once as a delta", async (t) => {
  const f = await fixture(t, `init(); result({ response: "whole" });`);
  assert.equal((await f.run()).text, "whole");
  assert.deepEqual(f.events, [{ type: "delta", text: "whole" }]);
});

test("a resumed turn passes --conversation and omits an unchanged system prompt; a situated one neither resumes nor keeps a handle", async (t) => {
  const f = await fixture(t, `init(); result();`);
  await f.run();
  assert.equal((await f.run({ nativeHandleId: "conv-1" })).nativeHandleId, "conv-1");
  let seen = await f.seen();
  assert.deepEqual([flag(seen, "--conversation"), content(seen)], ["conv-1", "go"]);
  assert.equal((await f.run({ nativeHandleId: "conv-1", contextStrategy: "situated" })).nativeHandleId, undefined);
  seen = await f.seen();
  assert.deepEqual([flag(seen, "--conversation"), content(seen)], [undefined, "Be brief.\n\ngo"]);
});

test("a resumed conversation gets the system prompt again when it changed, was never confirmed, or the runner restarted", async (t) => {
  const f = await fixture(t, `init(); result(lines[0].includes("fail") ? { status: "ERROR", error: "odd" } : {});`);
  const sent = async (req: Partial<RunnerTurnRequest>) => {
    await f.run({ nativeHandleId: "conv-1", ...req }).catch(() => {});
    return content(await f.seen());
  };
  assert.equal(await sent({}), "Be brief.\n\ngo", "a new process does not know what the conversation holds");
  assert.equal(await sent({}), "go");
  assert.equal(await sent({ systemPrompt: "Be thorough." }), "Be thorough.\n\ngo");
  assert.equal(await sent({ systemPrompt: "Be thorough." }), "go");
  assert.equal(await sent({ prompt: "fail", systemPrompt: "Be odd." }), "Be odd.\n\nfail");
  assert.equal(await sent({ systemPrompt: "Be odd." }), "Be odd.\n\ngo", "a failed turn confirms nothing");
  assert.equal(await sent({ systemPrompt: "" }), "go");
});

test("omitted images are named in the prompt", async (t) => {
  const f = await fixture(t, `init(); result();`);
  const image = { mimeType: "image/png", data: "AAAA" };
  await f.run({ images: [image, image] });
  assert.equal(content(await f.seen()),
    "Be brief.\n\ngo\n\n[Note: 2 image attachment(s) omitted because agy-cli stream-json input supports text only.]");
});

test("an empty result.response keeps the streamed text", async (t) => {
  const f = await fixture(t, `init(); say("streamed"); result({ response: "" });`);
  assert.equal((await f.run()).text, "streamed");
});

test("a missing conversation is MISSING_NATIVE_HANDLE only on a resume that made no progress", async (t) => {
  const error = `result({ status: "ERROR", response: "", error: "conversation conv-1 not found" });`;
  const f = await fixture(t, error);
  assert.equal((await f.failed({ nativeHandleId: "conv-1" })).code, "MISSING_NATIVE_HANDLE");
  assert.equal((await f.failed()).code, undefined);
  const progressed = await fixture(t, `init(); say("partial"); ${error}`);
  assert.equal((await progressed.failed({ nativeHandleId: "conv-1" })).code, undefined);
  const stderr = await fixture(t, `console.error("Error: no conversation found with ID conv-1"); process.exitCode = 1;`);
  assert.equal((await stderr.failed({ nativeHandleId: "conv-1" })).code, "MISSING_NATIVE_HANDLE");
});

test("ACTIVE + DONE and lone DONE tool steps are each recorded and emitted once", async (t) => {
  const f = await fixture(t, `
    init();
    const info = { name: "run_command", parameters: { CommandLine: "ls" } };
    tool(4, "ACTIVE", { tool_info: info }); tool(4, "ACTIVE", { tool_info: info });
    tool(4, "DONE", { duration_seconds: 0.07, tool_info: { ...info, output: "X".repeat(1200) } });
    tool(5, "DONE", { tool_info: { ...info, error: { type: "EXIT", message: "boom" } } });
    tool(undefined, "ACTIVE", { tool_info: info }); tool(undefined, "DONE", { tool_info: { ...info, output: "ok" } });
    result();`);
  const res = await f.run();
  assert.deepEqual(res.toolCalls?.map(({ toolName, args, resultText, isError }) => [toolName, args, resultText, isError]), [
    ["run_command", { CommandLine: "ls" }, "X".repeat(1200), false],
    ["run_command", { CommandLine: "ls" }, "EXIT: boom", true],
    ["run_command", { CommandLine: "ls" }, "ok", false],
  ]);
  assert.equal(res.toolCalls?.[0].durationMs, 70);
  assert.deepEqual(f.events.map(({ type }) => type), ["tool_start", "tool_end", "tool_start", "tool_end", "tool_start", "tool_end", "delta"]);
  const ends = f.events.filter((event) => event.type === "tool_end");
  assert.deepEqual(ends.map(({ toolCallId }) => toolCallId), res.toolCalls?.map(({ toolCallId }) => toolCallId));
  assert.equal(ends[0].summary?.length, 500);
});

test("toolSummaryMaxChars 0 leaves tool_end summaries unbounded", async (t) => {
  const f = await fixture(t, `init(); tool(1, "DONE", { tool_info: { output: "X".repeat(1200) } }); result();`, { toolSummaryMaxChars: 0 });
  await f.run();
  const end = f.events.find((event) => event.type === "tool_end");
  assert.equal(end?.type === "tool_end" && end.summary?.length, 1200);
});

test("--effort follows thinkingLevel, except off, unset, and fixed-effort orchestrator models", async (t) => {
  const f = await fixture(t, `init(); result();`);
  for (const [thinkingLevel, model, effort] of [
    ["minimal", undefined, "low"], ["low", undefined, "low"], ["medium", undefined, "medium"], ["high", undefined, "high"],
    ["xhigh", undefined, "xhigh"], ["max", "gemini-4-carbon-high", "max"], ["off", undefined, undefined], [undefined, undefined, undefined],
    ["high", "gemini-pro-orchestrator", undefined], ["high", "gemini-pro-orchestrator-neon", undefined],
  ] as const) {
    const res = await f.run({ thinkingLevel, model });
    const seen = await f.seen();
    assert.deepEqual([flag(seen, "--model"), flag(seen, "--effort")], [model ?? "gemini-4-neon-medium", effort], `${model} ${thinkingLevel}`);
    assert.equal(res.model, model ?? "gemini-4-neon-medium");
  }
});

test("permission skipping needs both auto-approval and the config, and optional flags come from config", async (t) => {
  const skips = async (config: Record<string, unknown>, autoApprove: boolean, req?: Partial<RunnerTurnRequest>) => {
    const f = await fixture(t, `init(); result();`, config, autoApprove);
    await f.run(req);
    return (await f.seen()).args.includes("--dangerously-skip-permissions");
  };
  assert.equal(await skips({}, false), false);
  assert.equal(await skips({}, false, { autoApproveRunnerPrompts: true }), true);
  assert.equal(await skips({}, true, { autoApproveRunnerPrompts: false }), false);
  assert.equal(await skips({ dangerouslySkipPermissions: false }, true), false);

  const f = await fixture(t, `init(); result();`, { model: "gemini-4-hydrogen-low", dangerouslySkipPermissions: false, mode: "plan",
    sandbox: true, agent: "reviewer", settings: { a: 1 }, extraArgs: ["--add-dir", "/x", 7] });
  assert.equal(f.runner.defaultModel, "gemini-4-hydrogen-low");
  await f.run();
  assert.deepEqual((await f.seen()).args.slice(5), ["--model", "gemini-4-hydrogen-low", "--mode", "plan", "--sandbox", "--agent", "reviewer",
    "--settings", '{"a":1}', "--add-dir", "/x"]);
  const file = await fixture(t, `init(); result();`, { settings: "agy.json", mode: "", agent: null, sandbox: false });
  await file.run();
  assert.deepEqual((await file.seen()).args.slice(7), ["--dangerously-skip-permissions", "--settings", "agy.json"]);
});

test("the idle watchdog pauses during an active tool and fires on a later stall", { timeout: 20_000 }, async (t) => {
  const slowTool = `init(); tool(1, "ACTIVE"); await sleep(1500); tool(1, "DONE", { tool_info: { output: "ok" } });`;
  const ok = await fixture(t, `${slowTool} result();`, { idleTimeoutSec: 1, killGraceMs: 0 });
  assert.deepEqual([(await ok.run()).text, ok.events.length], ["done", 3]);
  const stalled = await fixture(t, `${slowTool} await sleep(60_000);`, { idleTimeoutSec: 1, killGraceMs: 0 });
  const res = await stalled.run() as Awaited<ReturnType<OodaRunner["runTurn"]>> & { idleTimedOut?: boolean; failure?: TypedRunnerFailure };
  assert.deepEqual([res.aborted, res.idleTimedOut, res.failure?.kind, res.failure?.stage, res.failure?.code, res.toolCalls?.length],
    [true, true, "timeout", "tool", "idle_timeout", 1]);
});

test("an ended, canceled, or orphaned tool step never holds the idle watchdog, and step numbers are per conversation", { timeout: 20_000 }, async (t) => {
  const stall = async (steps: string) => {
    const f = await fixture(t, `init(); ${steps} await sleep(60_000);`, { idleTimeoutSec: 0.5, killGraceMs: 0 });
    const res = await f.run() as Awaited<ReturnType<OodaRunner["runTurn"]>> & { idleTimedOut?: boolean };
    assert.equal(res.idleTimedOut, true, steps);
    return res;
  };
  const [canceled] = await Promise.all([
    stall(`tool(1, "ACTIVE"); tool(1, "CANCELED");`),
    stall(`tool(1, "ACTIVE"); say("moving on");`),
  ]);
  assert.deepEqual(canceled.toolCalls?.map(({ isError }) => isError), [true]);

  // A subagent's step 1 ends while the parent's step 1 is still running; a late chunk of the reply before it frees nothing.
  const busy = await fixture(t, `init(); say("x", "ACTIVE", 0); tool(1, "ACTIVE");
    tool(1, "ACTIVE", { conversation_id: "sub" }); tool(1, "DONE", { conversation_id: "sub" }); say("y", "DONE", 0);
    await sleep(1200); tool(1, "DONE"); result();`, { idleTimeoutSec: 0.5, killGraceMs: 0 });
  const res = await busy.run();
  assert.deepEqual([res.aborted, res.toolCalls?.length, busy.events.filter(({ type }) => type === "tool_start").length], [undefined, 2, 2]);
});

test("abort settles the turn, keeps the conversation, and kills agy's whole process group", { timeout: 20_000 }, async (t) => {
  const f = await fixture(t, `
    const { spawn } = await import("node:child_process");
    const child = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"], { stdio: "ignore" });
    writeFileSync("pids.json", JSON.stringify([process.pid, child.pid]));
    process.on("SIGINT", () => {}); process.on("SIGTERM", () => {});
    init(); say("working"); await sleep(60_000);`, { killGraceMs: 100 });
  const pending = f.run();
  while (!f.events.length) await delay(10);
  assert.equal(await f.runner.abort("s1"), true);
  const res = await pending;
  assert.deepEqual([res.aborted, res.text, res.nativeHandleId], [true, "working", "conv-1"]);
  assert.equal(await f.runner.abort("s1"), false);
  const pids = JSON.parse(await readFile(path.join(f.dir, "pids.json"), "utf8")) as number[];
  const alive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };
  for (const deadline = Date.now() + 5_000; pids.some(alive) && Date.now() < deadline;) await delay(20);
  assert.deepEqual(pids.filter(alive), []);
});

test("a turn aborted before it starts never spawns agy", async (t) => {
  const f = await fixture(t, `init(); result();`);
  const res = await f.run({ signal: AbortSignal.abort() });
  assert.equal(res.aborted, true);
  assert.equal(existsSync(path.join(f.dir, "seen.json")), false);
});

test("a missing or non-executable agy is an unavailable candidate", async (t) => {
  const f = await fixture(t, "", { command: "/nonexistent/agy" });
  const { failure } = await f.failed();
  assert.deepEqual([failure?.kind, failure?.scope, failure?.stage, failure?.code], ["candidate_unavailable", "runner", "preflight", "ENOENT"]);
  const plain = path.join(f.dir, "plain");
  await writeFile(plain, "not executable", { mode: 0o644 });
  const denied = await fixture(t, "", { command: plain });
  assert.equal((await denied.failed()).failure?.code, "EACCES");
});

test("an admission rejection before any output is a replayable connect failure; after output it is not", async (t) => {
  const quota = `result({ status: "ERROR", response: "", error: "RESOURCE_EXHAUSTED: quota exceeded" });`;
  const clean = (await (await fixture(t, `init(); ${quota}`)).failed()).failure;
  assert.deepEqual([clean?.kind, clean?.stage, clean?.nativeSessionDirty], ["rate_limit", "connect", true]);
  const spoke = (await (await fixture(t, `init(); say("hi"); ${quota}`)).failed()).failure;
  assert.deepEqual([spoke?.stage, spoke?.nativeSessionDirty], ["stream", undefined]);
  // A tool that started but never finished may have had effects too.
  const active = (await (await fixture(t, `init(); tool(1, "ACTIVE"); ${quota}`)).failed()).failure;
  assert.deepEqual([active?.stage, active?.nativeSessionDirty], ["tool", undefined]);
  // Any non-user_input step update also counts as progress and blocks connect-stage replay.
  const customStep = (await (await fixture(t, `init(); send({ event: "step_update", step_update: { conversation_id: "conv-1", step_index: 1, state: "DONE", step_type: "checkpoint" } }); ${quota}`)).failed()).failure;
  assert.deepEqual([customStep?.stage, customStep?.nativeSessionDirty], ["stream", undefined]);
  const ran = await (await fixture(t, `init(); tool(1, "DONE"); ${quota}`)).failed();
  assert.deepEqual([ran.failure?.stage, ran.partialToolCalls?.map(({ toolName }) => toolName)], ["tool", ["run_command"]]);
});

test("subagent agent_response deltas on another conversation_id do not stream into the parent reply", async (t) => {
  const f = await fixture(t, `
    init();
    send({ event: "step_update", step_update: { conversation_id: "sub-99", step_index: 1, state: "DONE", step_type: "agent_response", text_delta: "subagent chatter" } });
    say("parent answer");
    result({ response: "parent answer" });
  `);
  const deltas: string[] = [];
  const res = await f.run({ onEvent: (ev) => { if (ev.type === "delta") deltas.push(ev.text); } });
  assert.deepEqual(deltas, ["parent answer"]);
  assert.equal(res.text, "parent answer");
});

test("exits, early EOF, non-JSON output, and non-SUCCESS statuses fail the turn with their cause", async (t) => {
  const exited = await (await fixture(t, `console.error("Error: authentication required"); process.exitCode = 1;`)).failed();
  assert.match(exited.message, /before result: Error: authentication required/);
  assert.deepEqual([exited.failure?.kind, exited.failure?.stage], ["auth_invalid", "connect"]);
  const garbage = await (await fixture(t, `console.log("not logged in"); await sleep(60_000);`, { killGraceMs: 0 })).failed();
  assert.equal(garbage.failure?.kind, "auth_invalid");
  for (const status of ["CANCELED", "INTERRUPTED", "INVALID", "WAITING", "RUNNING"]) {
    assert.match((await (await fixture(t, `init(); result({ status: "${status}" });`)).failed()).message, new RegExp(`turn failed: ${status}$`));
  }
});

test("an exit is classified by agy's last stderr lines, not by earlier log noise", async (t) => {
  const noisy = await fixture(t, `console.error(["HTTP 401 from telemetry", "no conversation found", "a", "b", "", "panic: odd"].join("\\n")); process.exitCode = 1;`);
  const err = await noisy.failed({ nativeHandleId: "conv-1" });
  assert.deepEqual([err.failure, err.code], [undefined, undefined]);
  assert.match(err.message, /HTTP 401 from telemetry[^]*panic: odd/);
});

test("a large prompt survives agy exiting without reading stdin", async (t) => {
  const f = await fixture(t, "");
  const command = path.join(f.dir, "early.sh");
  await writeFile(command, "#!/bin/sh\necho 'invalid model selection' >&2\nexit 1\n", { mode: 0o755 });
  const early = await fixture(t, "", { command });
  assert.equal((await early.failed({ prompt: "x".repeat(2_000_000) })).failure?.kind, "bad_request");
});

test("agyApiFailure classifies agy's free-text errors", () => {
  for (const [details, kind, scope, retryable, httpStatus] of [
    ["authentication required", "auth_invalid", "credential", false], ["OAuth token has expired", "auth_invalid", "credential", false],
    ["HTTP 401", "auth_invalid", "credential", false, 401], ["status 403", "auth_invalid", "credential", false, 403],
    ["insufficient credits", "billing", "credential", false], ["code=402 payment required", "billing", "credential", false, 402],
    ["Quota exceeded", "rate_limit", "credential", true], ["HTTP 429 RESOURCE_EXHAUSTED", "rate_limit", "credential", true, 429],
    ["You exceeded your current quota, please check your plan and billing details", "rate_limit", "credential", true],
    ['{"error":{"code":429}}', "rate_limit", "endpoint", true, 429], ["Too many requests", "rate_limit", "endpoint", true],
    ["model is overloaded", "overload", "endpoint", true], ["status: 503 UNAVAILABLE", "overload", "endpoint", true, 503], ["503 UNAVAILABLE", "overload", "endpoint", true],
    ["status 529", "overload", "endpoint", true, 529], ["internal error", "server_error", "endpoint", true], ["HTTP 502", "server_error", "endpoint", true, 502],
    ["prompt is too long", "context_overflow", "turn", false],
    ["Prompt is too long: context window exceeded by 401 tokens", "context_overflow", "turn", false],
    ["HTTP 400: maximum context reached", "context_overflow", "turn", false, 400], ["exceeds the context window", "context_overflow", "turn", false],
    ['invalid model selection (--model "x" --effort "")', "bad_request", "turn", false], ["HTTP 400 INVALID_ARGUMENT", "bad_request", "turn", false, 400],
    ["connect ECONNREFUSED 127.0.0.1:443", "network", "endpoint", true], ["fetch failed", "network", "endpoint", true],
  ] as const) {
    const failure = agyApiFailure(details, "stream");
    assert.deepEqual([failure?.kind, failure?.scope, failure?.retryable, failure?.httpStatus, failure?.stage],
      [kind, scope, retryable, httpStatus, "stream"], details);
  }
  for (const odd of [
    "something odd after 14290 ms", "failed after 401 ms", "wrote 503 files", "429",
    "model gemini-4-neon is unavailable in your region", "see billing docs for details",
  ]) {
    assert.equal(agyApiFailure(odd, "stream"), undefined, odd);
  }
});
