import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import { writeFileSync } from "node:fs";
import { access, mkdir, mkdtemp, readdir, readFile, rm, stat, symlink, utimes, writeFile } from "node:fs/promises";
import { createServer, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import type { TestContext } from "node:test";
import { AgentSession, DefaultResourceLoader, ModelRegistry, ModelRuntime, SessionManager, SettingsManager,
  type AgentSessionEvent, type FileEntry, type SessionEntry } from "@earendil-works/pi-coding-agent";
import type { ObservationSignal, ObservationSink, OodaHostContext, OodaPluginApi, OodaPluginDefinition, OodaRunner, Principal, RunnerTurnRequest, ToolCallContext, TurnCompletionGate, TurnCompletionGateResult, TurnEvent } from "@unblocklabs/ooda-sdk";
import otelPlugin from "@unblocklabs/ooda-otel";
import claudePlugin from "@unblocklabs/ooda-runner-claude";
import codexPlugin from "@unblocklabs/ooda-runner-codex";
import { defaultConfig, loadConfig } from "../src/config.ts";
import { buildSystemPrompt, executionStyle, fleetDirectives, observeFirst, sharedChatContext, shieldDiscipline, styleDirectives } from "../src/core/prompt.ts";
import { OodaDaemon, type OodaDaemonOptions } from "../src/daemon.ts";
import { codemodePrompt, createPiModelRuntime, isProviderProgress, StreamDegeneracyError, StreamResponseLimitError, wakeContextPrincipalKey, WhitespaceRunTracker, type PiRunner } from "../src/runners/pi-runner.ts";
import { collapseErrorDetails, collapseErrorText, collapseToolErrorContent, collapseToolErrors, piToolResultEvent, withNestedImages } from "../src/runners/pi-history.ts";
import { clampThinkingLevel, getSupportedThinkingLevels, type AssistantMessage } from "@earendil-works/pi-ai";
import { StreamIdleError } from "../src/runners/stream-idle.ts";
import type { OodaConfig } from "../src/types.ts";
import { startMcpBridge, wireTools } from "../packages/ooda-runner-claude/src/mcp-bridge.ts";
import { encodePng } from "../packages/ooda-macos/src/vnc.ts";
import { canonicalJson, redactSecretText, withTimeoutSignal } from "@unblocklabs/ooda-sdk";
import { buildRunnerPrompt, recordHostToolCall, RunnerTurnSlots, wireToolNames } from "@unblocklabs/ooda-sdk/runner";
import { controlBundlePayloads, isControlBundle } from "@unblocklabs/ooda-sdk/control-bundle";
import { Type } from "typebox";
import { Check } from "typebox/value";
import { controlPolicySchemas } from "../src/config.ts";
import { responsesServer } from "./helpers/responses-server.ts";
import { waitForChild } from "./helpers/subagents.ts";

const principal = { medium: "api", chatType: "internal", userId: "test-user" } satisfies Principal;
/** Opens a forked orchestrator's handoff, and appears nowhere else. */
const FORKED_ORCHESTRATOR = "The conversation above is inherited context";
/** Every stored Pi entry body, inline or content-addressed in `pi_entry_blobs`. */
const piBodies = `SELECT e.session_id, e.entry_seq, e.entry_id, COALESCE(b.body_json, e.entry_json) AS entry_json
  FROM pi_entries e LEFT JOIN pi_entry_blobs b ON b.sha256 = e.blob_hash`;

async function registerFixturePlugin(plugin: OodaPluginDefinition, host: Partial<OodaHostContext>,
  registrations: Partial<Omit<OodaPluginApi, "host">>): Promise<void> {
  await plugin.register({ host, ...registrations } as OodaPluginApi);
}

async function fixture(t: TestContext, backend: "pi" | "claude-cli" | "codex-cli", toolName = "lookup",
  options: OodaDaemonOptions = { localOnly: true },
) {
  const dir = await mkdtemp(join(tmpdir(), "ooda-runners-test-"));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir: dir, skillsDirs: [] });
  cfg.runtime.backend = backend;
  cfg.runtime.timeoutSec = 10;
  if (backend !== "pi") {
    const id = `ooda-runner-${backend.split("-")[0]}`;
    cfg.plugins.push({ id, package: `@unblocklabs/${id}` });
  }
  const daemon = new OodaDaemon(cfg, options);
  const { db, engine, tools, transcripts } = daemon;
  t.after(async () => {
    try { await daemon.stop(); } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
  const calls: ToolCallContext[] = [];
  tools.register({
    name: toolName, label: "Lookup", description: "Retrieve a value",
    parameters: { type: "object", properties: { key: { type: "string" } }, required: ["key"] },
    async execute(args, ctx) {
      calls.push(ctx);
      return { content: [{ type: "text", text: `${ctx.principal.userId}:${args.key}` }] };
    },
  });
  const start = () => daemon.start();
  const command = async (script: string, filename = "mock.mjs") => {
    const file = join(dir, filename);
    await writeFile(file, `#!/usr/bin/env node\n${script}`, { mode: 0o700 });
    return file;
  };
  return { cfg, db, engine, tools, calls, start, command, dir, transcripts, daemon, subagents: daemon.subagents };
}

function toolEvents(events: TurnEvent[]) {
  return events.filter((e) => e.type === "tool_start" || e.type === "tool_end").map((event) => {
    if (event.type === "tool_end") assert.ok(event.durationMs >= 0);
    return [event.type, event.toolName, event.toolCallId];
  });
}

test("CLI runners use their own shutdown grace, including explicit immediate kill", { timeout: 10_000 }, async (t) => {
  for (const backend of ["claude-cli", "codex-cli"] as const) {
    for (const immediate of [false, true]) await t.test(`${backend} ${immediate ? "immediate" : "default"}`, async (t) => {
      const { cfg, dir, engine, start, command } = await fixture(t, backend);
      const executable = await command(`
        import { writeFileSync } from "node:fs";
        import { createInterface } from "node:readline";
        import { setTimeout as delay } from "node:timers/promises";
        process.on("SIGTERM", () => {});
        const send = (message) => console.log(JSON.stringify(message));
        for await (const line of createInterface({ input: process.stdin })) {
          const { id, method, type, request_id } = JSON.parse(line);
          if (type === "control_request") send({ type: "control_response", response: { subtype: "success", request_id } });
          if (type === "user") send({ type: "result", subtype: "success", result: "done" });
          if (method === "initialize") send({ id, result: {} });
          if (method === "thread/start") send({ id, result: { thread: { id: "grace-thread" } } });
          if (method === "turn/start") send({ id, result: { turn: { id: "grace-turn", status: "completed",
            items: [{ type: "agentMessage", id: "grace-message", text: "done" }] } } });
        }
        await delay(650);
        writeFileSync("graceful-exit", "flushed");
      `);
      cfg.tools.killGraceMs = immediate ? 500 : 0;
      cfg.plugins[0].config = { command: executable, ...(immediate && { killGraceMs: 0 }) };
      await start();
      assert.equal((await engine.runTurn({ principal, sessionKey: "test-grace", prompt: "Finish" })).text, "done");
      const marker = join(dir, "graceful-exit");
      if (immediate) await assert.rejects(access(marker), { code: "ENOENT" });
      else assert.equal(await readFile(marker, "utf8"), "flushed");
    });
  }
});

test("chat turns get no built-in style; prompt.style and matching modelStyles are opt-in, and headless turns get the execution note", () => {
  const cfg = defaultConfig();
  const gpt = "codex-lb/gpt-6.2-sol";
  for (const [lane, medium] of [[undefined, undefined], ["user", "slack"], ["cli", "slack"]] as const) {
    assert.deepEqual(styleDirectives(cfg, gpt, lane, medium), [], `${lane}/${medium}`);
  }
  for (const [lane, medium] of [["cli", "cli"], ["user", "cli"], ["subagent", "subagent"], ["cron", "slack"]] as const) {
    assert.deepEqual(styleDirectives(cfg, gpt, lane, medium), [executionStyle], `${lane}/${medium}`);
  }
  cfg.prompt.modelStyles = [
    { match: "^gpt", text: "First" }, { match: "^codex-lb/", text: "Provider must not match" },
    { match: "-sol$", text: "Second" },
  ];
  assert.deepEqual(styleDirectives(cfg, gpt, "user", "slack"), ["First", "Second"]);
  assert.deepEqual(styleDirectives(cfg, "anthropic/claude-opus-5-5", "user", "slack"), []);
  cfg.prompt.style = "Base style";
  assert.deepEqual(styleDirectives(cfg, "gateway/codex-lb/ GPT-6.2-SOL "), ["Base style", "First", "Second"]);
  assert.deepEqual(styleDirectives(cfg, gpt, "subagent"), ["Base style", "First", "Second"], "an explicit style wins on headless lanes too");
  // Codemode names only tools the run declares; the String.raw tip is always there.
  const plain = codemodePrompt({ extract: false });
  assert.doesNotMatch(plain, /tools\.extract|tools\.decide/);
  assert.match(plain, /template literals interpret backslashes.*String\.raw`\.\.\.`.*do not double-escape.*write_file/);
  const full = codemodePrompt({ extract: true });
  assert.match(full, /tools\.extract\/tools\.decide outputs/);
  assert.doesNotMatch(full, /head\/tail|spills the raw text/, "shieldDiscipline is the only shield instruction");
});

test("reply style config preserves opt-outs and env precedence, and rejects invalid match patterns", (t) => {
  const previous = process.env.OODA_PROMPT_STYLE;
  t.after(() => { if (previous === undefined) delete process.env.OODA_PROMPT_STYLE; else process.env.OODA_PROMPT_STYLE = previous; });
  delete process.env.OODA_PROMPT_STYLE;
  const read = (prompt: Partial<OodaConfig["prompt"]>) =>
    loadConfig(undefined, { authored: JSON.stringify({ prompt }) }).config;
  const modelStyles = [{ match: "^gpt", text: "Calibration" }];
  const model = "codex-lb/gpt-6.2-sol";
  assert.deepEqual(styleDirectives(read({}), model), []);
  assert.deepEqual(styleDirectives(read({ style: "", modelStyles }), model, "subagent"), ["Calibration"], "an empty style drops the headless note");
  process.env.OODA_PROMPT_STYLE = "Style from env";
  assert.deepEqual(styleDirectives(read({ style: "", modelStyles: [] }), model), ["Style from env"]);
  process.env.OODA_PROMPT_STYLE = "";
  assert.deepEqual(styleDirectives(read({ style: "Style from file" }), model), []);
  assert.throws(() => read({ modelStyles: [{ match: "[", text: "Invalid" }] }),
    /Invalid regex in prompt\.modelStyles\[0\]\.match/);
});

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
  const publicPrompt = `Base instructions\n\n${observeFirst}\n\n` + "## SOUL.md\n\nAct with care.\n\n## AGENTS.md\n\nFollow the SOP.";
  const privatePrompt = publicPrompt + "\n\n## USER.md\n\nPrivate preferences.";
  // Default (audienceIsolation: "off") loads USER.md across internal channels and DMs alike.
  for (const chatType of ["channel", "group", "direct", "internal"] as const) {
    assert.equal((await buildSystemPrompt(cfg, { medium: "slack", chatType })).text, privatePrompt);
  }
  // Strict mode strips privateOnly files in shared channels/groups while keeping them in DMs/internal.
  cfg.permissions.audienceIsolation = "strict";
  for (const chatType of ["channel", "group"] as const) {
    assert.equal((await buildSystemPrompt(cfg, { medium: "slack", chatType })).text, publicPrompt);
  }
  for (const chatType of ["direct", "internal"] as const) {
    assert.equal((await buildSystemPrompt(cfg, { medium: "cli", chatType })).text, privatePrompt);
  }
  await writeFile(join(workspace, "SOUL.md"), "Updated persona.");
  cfg.agent.bootstrapFiles = [{ path: "CUSTOM.md" }, { path: "SOUL.md" }];
  assert.equal((await buildSystemPrompt(cfg, principal, "Turn override")).text,
    `Turn override\n\n${observeFirst}\n\n## CUSTOM.md\n\nCustom rules.\n\n## SOUL.md\n\nUpdated persona.`);
  cfg.agent.bootstrapFiles = [];
  assert.equal((await buildSystemPrompt(cfg, principal)).text, `Base instructions\n\n${observeFirst}`);
  assert.equal((await buildSystemPrompt(cfg, principal, undefined, "user", undefined, undefined, true)).text,
    `Base instructions\n\n${observeFirst}\n\n${shieldDiscipline}`, "the shield promise only while a shield is active");
});

test("aborting the first fleet prompt caller leaves the shared fetch alive for another turn", { timeout: 5000 }, async (t) => {
  const { cfg, engine, start } = await fixture(t, "pi");
  const server = createServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); return new Promise<void>((resolve) => server.close(() => resolve())); });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  cfg.agent.fleetPromptUrl = `http://127.0.0.1:${address.port}/fleet`;
  cfg.prompt.fleetFetchTimeoutMs = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, ({ input }) => {
    assert.match(JSON.stringify(input), /Shared fleet instructions/);
    return "Live turn completed";
  }));
  await start();
  const accepted = once(server, "request", { signal: t.signal });
  const controller = new AbortController();
  const reason = new Error("Caller canceled turn");
  const rejected = assert.rejects(engine.runTurn({ principal, sessionKey: "fleet-abort", prompt: "Hold", signal: controller.signal }), reason);
  const [, response] = await accepted;
  const live = engine.runTurn({ principal, sessionKey: "fleet-live", prompt: "Wait for shared rules" });
  await new Promise<void>((resolve) => setImmediate(resolve));
  controller.abort(reason);
  await rejected;
  response.end("Shared fleet instructions");
  assert.equal((await live).text, "Live turn completed");
});

test("the last fleet prompt cancellation disconnects the fetch and a later turn can retry", { timeout: 5000 }, async (t) => {
  const { cfg, engine, start } = await fixture(t, "pi");
  const server = createServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); return new Promise<void>((resolve) => server.close(() => resolve())); });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  cfg.agent.fleetPromptUrl = `http://127.0.0.1:${address.port}/fleet`;
  cfg.prompt.fleetFetchTimeoutMs = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, ({ input }) => {
    assert.match(JSON.stringify(input), /Recovered fleet instructions/);
    return "Retried turn completed";
  }));
  await start();
  const accepted = once(server, "request", { signal: t.signal });
  const controller = new AbortController();
  const reason = new Error("Last caller canceled");
  const rejected = assert.rejects(engine.runTurn({ principal, sessionKey: "fleet-lost", prompt: "Hold", signal: controller.signal }), reason);
  const [, response] = await accepted;
  const disconnected = once(response, "close", { signal: t.signal });
  controller.abort(reason);
  await rejected;
  await disconnected;
  server.once("request", (_, response) => response.end("Recovered fleet instructions"));
  assert.equal((await engine.runTurn({ principal, sessionKey: "fleet-retry", prompt: "Try again" })).text, "Retried turn completed");
});

test("duplicate ingress and failed turn observations use the selected runner model default", async (t) => {
  const { engine, start } = await fixture(t, "pi");
  const model = "runner-specific-model";
  const observations: ObservationSignal[] = [];
  engine.registerObservationSink({ id: "model-default", offer: (signal) => { observations.push(signal); } });
  engine.registerRunner({
    id: "fixture-default", defaultModel: model,
    capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false,
      enforcesHarnessToolList: true, supportsImages: false },
    async runTurn(req) {
      if (req.prompt === "Fail") throw new Error("Fixture failed");
      return { runId: req.runId, sessionId: req.sessionId, runner: "fixture-default", model: req.model!, text: "Done", durationMs: 0 };
    },
    async steer() { return false; }, async abort() { return false; }, async dispose() {},
  });
  await start();
  const input = { sessionKey: "runner-default", principal, prompt: "Do work", runner: "fixture-default" };
  const receipt = engine.commitIngress({ ...input, eventKey: "runner-default-event" });
  const accepted = { ...input, sessionId: receipt.sessionId, ingressEventId: receipt.eventId };
  assert.equal((await engine.dispatchTurn(accepted)).model, model);
  const duplicate = await engine.dispatchTurn(accepted);
  assert.equal(duplicate.noReply, true);
  assert.equal(duplicate.model, model);
  await assert.rejects(engine.runTurn({ ...input, prompt: "Fail" }), /Fixture failed/);
  await new Promise<void>((resolve) => setImmediate(resolve));
  const failed = observations.find((observation) => observation.kind === "turn" && observation.phase === "end" && observation.isError);
  assert.equal(failed?.kind === "turn" && failed.model, model);
});

test("full owner turns admit CLI workers without requiring lane-ineligible tools", async (t) => {
  const { cfg, engine, start, subagents } = await fixture(t, "pi");
  const owner = { medium: "slack", workspaceId: "T1", userId: "UOWNER", senderVerified: true, chatType: "direct" } as const;
  cfg.permissions.admin = ["slack:T1:UOWNER"];
  cfg.toolAccess = [{ who: ["slack:T1:UOWNER"], policy: "full" }];
  const dispatches: string[] = [];
  const makeRunner = (id: string, enforcesHarnessToolList: boolean, respond: (req: RunnerTurnRequest) => Promise<string>): OodaRunner => ({
    id, capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false,
      supportsImages: false, enforcesHarnessToolList },
    async runTurn(req) {
      return { runId: req.runId, sessionId: req.sessionId, runner: id, model: "fixture", text: await respond(req), durationMs: 0 };
    },
    async steer() { return false; }, async abort() { return false; }, async dispose() {},
  });
  const ids = ["codex-cli", "claude-cli"];
  for (const id of ids) engine.registerRunner(makeRunner(id, false, async ({ lane }) => {
    dispatches.push(`${lane}:${id}`);
    return "worker completed";
  }));
  engine.registerRunner(makeRunner("spawn-fixture", true, async (req) => {
    const children = [];
    for (const id of ids) {
      const result = await engine.executeTool("sessions_spawn", { task: id, runner: id, wakeOnComplete: false }, req);
      assert.equal(result.isError, undefined, JSON.stringify(result.content));
      children.push(result.structuredContent?.runId);
    }
    return JSON.stringify(children);
  }));
  await start();
  const parent = await engine.runTurn({ lane: "user", sessionKey: "owner:spawn", principal: owner, prompt: "Spawn both", runner: "spawn-fixture" });
  for (const id of JSON.parse(parent.text) as string[]) {
    const child = await waitForChild(subagents, id);
    assert.equal(child?.status, "completed", child?.error ?? undefined);
  }
  const cli = { medium: "cli", chatType: "direct" } as const;
  await engine.runTurn({ lane: "cli", sessionKey: "cli:no-sink", principal: cli, prompt: "CLI full", runner: "codex-cli" });
  cfg.subagents.enabled = false;
  await engine.runTurn({ lane: "user", sessionKey: "owner:disabled", principal: owner, prompt: "Subagents disabled", runner: "claude-cli" });
  assert.deepEqual(dispatches.sort(), ["cli:codex-cli", "subagent:claude-cli", "subagent:codex-cli", "user:claude-cli"]);
});

test("runner wire names are byte-identical goldens for Claude (reserved prefix) and Codex", () => {
  const names = ["lookup", "mcp.github/search issues", "ooda_tool_lookup", "x".repeat(65), "a-b_c", "üñí/çødé", "ooda_tool_mcp_github_search_issues_"];
  const tools = names.map((name) => ({ name, label: name, description: "", parameters: { type: "object" as const } }));
  const wire = (map: Map<string, { name: string }>) => [...map].map(([wireName, tool]) => [wireName, tool.name]);
  const claude = [
    ["lookup", "lookup"],
    ["ooda_tool_mcp_github_search_issues_ad299d0154d5768030c1e32c", "mcp.github/search issues"],
    ["ooda_tool_ooda_tool_lookup_3d183d427e13ed96bdc3f4af", "ooda_tool_lookup"],
    ["ooda_tool_xxxxxxxxxxxxxxxxxxxxxxxxxxxxx_9537c5fdf120482f7d58d25e", "x".repeat(65)],
    ["a-b_c", "a-b_c"],
    ["ooda_tool_______d__65b6f4ff4bfb1b580a319392", "üñí/çødé"],
    ["ooda_tool_ooda_tool_mcp_github_search_i_a07aa96bf0f003bfa40386e8", "ooda_tool_mcp_github_search_issues_"],
  ];
  assert.deepEqual(wire(wireTools(tools)), claude);
  assert.deepEqual(wire(wireToolNames(tools, { reservePrefix: false })), [
    ["lookup", "lookup"],
    ["ooda_tool_lookup", "ooda_tool_lookup"],
    ["a-b_c", "a-b_c"],
    ["ooda_tool_mcp_github_search_issues_", "ooda_tool_mcp_github_search_issues_"],
    ["ooda_tool_mcp_github_search_issues_ad299d0154d5768030c1e32c", "mcp.github/search issues"],
    ["ooda_tool_xxxxxxxxxxxxxxxxxxxxxxxxxxxxx_9537c5fdf120482f7d58d25e", "x".repeat(65)],
    ["ooda_tool_______d__65b6f4ff4bfb1b580a319392", "üñí/çødé"],
  ]);
  // Codex: a direct name claims its slot first; the colliding alias takes a numeric suffix.
  const alias = "ooda_tool_a_b_2e7336dc8eba87ef472df568";
  assert.deepEqual(wire(wireToolNames([{ name: "a.b" }, { name: alias }], { reservePrefix: false })),
    [[alias, alias], [`${alias}_1`, "a.b"]]);
});

test("SDK runner helpers keep prompt, slot, and host tool-call invariants", async () => {
  const base = { wakeContextBlocks: ["wake"], prompt: "ask", contextStrategy: "append", nativeHandleId: "h", coveredThroughSeq: 1,
    recentEvents: [{ seq: 1, role: "user", payload: { text: "old" } }, { seq: 2, role: "assistant", payload: { text: "new" } }] } as unknown as RunnerTurnRequest;
  assert.equal(buildRunnerPrompt(base), `wake\n\nRecent transcript (context only):\n${JSON.stringify([{ role: "assistant", text: "new" }])}\n\nask`);
  assert.equal(buildRunnerPrompt({ ...base, contextStrategy: "situated" }).includes('"old"'), true);

  const slots = new RunnerTurnSlots("Test");
  let observed = false;
  const req = { sessionId: "s", runId: "r" } as RunnerTurnRequest;
  const run = slots.run(req, async (signal, slot) => {
    observed = slots.abort("s"); // The slot is registered before execute runs.
    assert.equal(signal.aborted, true);
    slot.steer = async () => true;
    return { runId: "r", sessionId: "s", text: "", runner: "t", model: "m", durationMs: 0 };
  });
  await assert.rejects(slots.run(req, async () => { throw new Error("unreachable"); }), /Test turn already active for s/);
  await run;
  assert.equal(observed, true);
  assert.equal(await slots.steer("s", "x"), false);
  await slots.dispose();
  await assert.rejects(slots.run(req, async () => { throw new Error("unreachable"); }), /Test CLI runner is disposed/);

  const events: TurnEvent[] = [];
  const toolCalls: NonNullable<Awaited<ReturnType<OodaRunner["runTurn"]>>["toolCalls"]> = [];
  let active = 0;
  const common = { toolName: "t", args: {}, toolCalls, onEvent: (event: TurnEvent) => events.push(event), onActive: (d: 1 | -1) => { active += d; } };
  const rejected = await recordHostToolCall({ ...common, toolCallId: "deferred", deferStartUntilAccepted: true,
    execute: async () => ({ content: [{ type: "text", text: "denied" }], isError: true }) });
  assert.deepEqual([rejected.recorded, rejected.resultText, events.length, toolCalls.length, active], [false, "denied", 0, 0, 0]);
  const thrown = await recordHostToolCall({ ...common, toolCallId: "thrown", execute: async () => { throw new Error("boom"); } });
  assert.equal(thrown.ok, false);
  assert.deepEqual(events.map((event) => event.type), ["tool_start", "tool_end"]);
  assert.deepEqual([toolCalls[0]?.toolCallId, toolCalls[0]?.isError, toolCalls[0]?.resultText, active], ["thrown", true, "Error: boom", 0]);
});

test("SDK redaction, canonical JSON, and timeout signals preserve shared semantics", async () => {
  const pem = "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----";
  const input = `key ${pem} Bearer abc.def ghp_123 token=xyz https://user:pass@host/x LITERAL`;
  assert.equal(redactSecretText(input, { credential: "LITERAL" }),
    "key [redacted] [redacted] [redacted] token=[redacted] https://[redacted]@host/x [redacted]");
  assert.equal(redactSecretText(input, { privateKeyLabel: "[redacted private key]", credentialLabel: "[redacted credential]" }),
    "key [redacted private key] [redacted credential] [redacted credential] token=[redacted] https://[redacted]@host/x LITERAL");
  assert.equal(redactSecretText("password: '$1$&'", { replacement: "[REDACTED]" }), "password: [REDACTED]");
  assert.equal(
    redactSecretText("transport rejected Bearer v1:secretPart Bearer 17|SanctumTail Bearer abc%2Ftail", { replacement: "[REDACTED]", includeBasicAuth: false }),
    "transport rejected [REDACTED] [REDACTED] [REDACTED]",
  );
  assert.equal(
    redactSecretText("write a basic script", { replacement: "[REDACTED]", includeBasicAuth: false }),
    "write a basic script",
  );
  assert.equal(
    redactSecretText("DB_PASSWORD=}secret&tail", { greedyAssignments: true }),
    "DB_PASSWORD=[redacted]",
  );
  assert.equal(
    redactSecretText('{"db_password":"secret","accessCode":123}', { greedyAssignments: true, quoteJsonAssignments: true }),
    '{"db_password":"[redacted]","accessCode":"[redacted]"}',
  );

  assert.equal(canonicalJson({ b: [1, undefined, { d: 1, c: new Date(0) }], a: "x", z: undefined }),
    '{"a":"x","b":[1,null,{"c":"1970-01-01T00:00:00.000Z","d":1}]}');
  assert.throws(() => canonicalJson({ n: Infinity }), /Invalid canonical JSON number/);

  const parent = new AbortController();
  let listeners = 0;
  const { addEventListener, removeEventListener } = parent.signal;
  parent.signal.addEventListener = (...args: Parameters<AbortSignal["addEventListener"]>) => { listeners++; addEventListener.apply(parent.signal, args); };
  parent.signal.removeEventListener = (...args: Parameters<AbortSignal["removeEventListener"]>) => { listeners--; removeEventListener.apply(parent.signal, args); };
  for (let i = 0; i < 3; i++) assert.equal(await withTimeoutSignal(0, parent.signal, () => new Error("t"), async () => i), i);
  assert.equal(listeners, 0);
  await assert.rejects(withTimeoutSignal(1, parent.signal, () => new Error("timed out"),
    (signal) => new Promise((_, reject) => signal.addEventListener("abort", () => reject(signal.reason)))), /timed out/);
  assert.equal(listeners, 0);
});

test("SDK control-bundle shape matches the core TypeBox schema and digests canonically", () => {
  const text = Type.String({ minLength: 1 });
  const strings = Type.Array(Type.String());
  // The previous core schema, rebuilt from the live controlPolicySchemas so drift fails this test.
  const schema = Type.Object({
    schemaVersion: Type.Literal(1), bundleVersion: Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER }),
    workspaceId: text, profileId: text, issuedAt: text,
    signature: Type.Optional(Type.String({ pattern: "^ed25519:[A-Za-z0-9+/]{86}==$" })),
    digest: Type.Optional(Type.String({ pattern: "^sha256:[a-f0-9]{64}$" })),
    identities: Type.Optional(Type.Object({ version: Type.Literal(1), people: Type.Optional(Type.Record(Type.String(), Type.Unknown())),
      groups: Type.Optional(Type.Record(Type.String(), Type.Unknown())) }, { additionalProperties: false })),
    permissions: Type.Optional(Type.Object({ admin: Type.Optional(strings), deny: Type.Optional(strings) }, { additionalProperties: false })),
    ...controlPolicySchemas,
  }, { additionalProperties: false });
  const legacy = (value: unknown) => Check(schema, value) && Boolean(value.workspaceId.trim()) && Boolean(value.profileId.trim()) &&
    Number.isFinite(Date.parse(value.issuedAt));
  const valid = {
    schemaVersion: 1, bundleVersion: 3, workspaceId: "w", profileId: "p", issuedAt: "2026-01-01T00:00:00Z",
    signature: `ed25519:${"A".repeat(86)}==`, digest: `sha256:${"a".repeat(64)}`,
    identities: { version: 1, people: { ada: { name: "Ada" } }, groups: {} },
    permissions: { admin: ["ada"], deny: [] },
    toolPolicies: { base: { allow: ["read"], deny: ["x"], guard: [], allowUnenforcedRunners: false } },
    toolAccess: [{ who: ["ada"], where: ["slack"], policy: "base" }],
    surfaceCeilings: [{ where: ["slack"], policy: "base" }],
  };
  const variants: unknown[] = [valid, null, [], "x", { ...valid, extra: 1 }, JSON.parse(`{"__proto__":{},${JSON.stringify(valid).slice(1)}`)];
  const values = [undefined, null, 0, 1, 1.5, -1, 2 ** 53, "", " ", "x", "not a date", true, [], ["a"], [1], {}, { a: 1 }, [{}],
    { allow: [] }, { allow: ["a"], extra: 1 }, [{ policy: "" }], [{ policy: "p" }], [{ where: ["a"], policy: "p" }], [{ where: "a", policy: "p" }],
    { version: 1 }, { version: 2 }, { version: 1, people: [] }, { admin: "a" }, { base: { allow: "a" } }, { base: [] },
    `ed25519:${"A".repeat(86)}==\n`, `sha256:${"A".repeat(64)}`];
  for (const key of Object.keys(valid)) {
    for (const value of values) variants.push({ ...valid, [key]: value });
  }
  for (const value of [{ ...valid.toolPolicies.base, deny: "x" }, { ...valid.toolPolicies.base, allowUnenforcedRunners: 1 }]) {
    variants.push({ ...valid, toolPolicies: { base: value } });
  }
  variants.push({ ...valid, toolAccess: [{ policy: "p", who: ["a"], where: "slack" }] }, { ...valid, surfaceCeilings: [{ policy: "p" }] });
  for (const variant of variants) assert.equal(isControlBundle(variant), legacy(variant), JSON.stringify(variant));
  // Stricter than TypeBox: record values under keys with line terminators are still validated.
  assert.equal(isControlBundle({ ...valid, toolPolicies: { "a\nb": { allow: "x" } } }), false);

  const { digest: _digest, signature: _signature, ...document } = valid;
  const payloads = controlBundlePayloads({ ...valid, digest: undefined });
  assert.deepEqual(payloads.document, { ...document });
  assert.equal(payloads.fingerprint, createHash("sha256").update(canonicalJson(document)).digest("hex"));
  assert.equal(payloads.digestMatches, true);
  assert.equal(controlBundlePayloads(valid).digestMatches, false);
  assert.equal(controlBundlePayloads(valid).signedPayload, canonicalJson({ ...document, digest: valid.digest }));
  assert.throws(() => controlBundlePayloads({ ...valid, identities: { version: 1, people: { a: Infinity } } }), /Control bundle contains a non-finite number/);
});

test("MCP bridge requires a bearer token and maps JSON-RPC calls to the run context", async (t) => {
  const { tools, calls, dir } = await fixture(t, "claude-cli");
  const context = { agentId: "ooda", sessionId: "s", sessionKey: "key", conversationId: "c", runId: "r", lane: "api", principal, workspace: dir } satisfies ToolCallContext;
  const bridge = await startMcpBridge(wireTools(tools.list(["lookup"])), { runId: context.runId },
    (name, args, call) => tools.execute(name, args, { ...context, ...call }));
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
  assert.equal(calls[0]?.toolCallId, "1");
  assert.deepEqual(calls[0]?.principal, principal);
  const config = await bridge.writeClaudeMcpConfigFile();
  assert.equal((await stat(config)).mode & 0o777, 0o600);
  await bridge.close();
  await assert.rejects(access(config), { code: "ENOENT" });
  await assert.rejects(request("ping"));
});

const claudeScript = String.raw`
import assert from 'node:assert/strict';
import { readFileSync, renameSync, writeFileSync } from 'node:fs';
import { createInterface } from 'node:readline';
const args = process.argv.slice(2);
const arg = (flag) => args[args.indexOf(flag) + 1];
const resumed = args.includes('--resume');
const session_id = resumed ? arg('--resume') : arg('--session-id');
assert.ok(args.includes('--strict-mcp-config'));
assert.equal(arg('--permission-prompt-tool'), 'stdio');
assert.equal(arg('--model'), 'fixture-claude');
assert.equal(process.env.CLAUDE_CODE_EFFORT_LEVEL, resumed ? 'high' : 'max');
assert.equal(arg('--system-prompt-snapshot'), 'off');
assert.match(session_id, /^[a-f0-9-]{36}$/);
const { mcpServers: { ooda: bridge } } = JSON.parse(readFileSync(arg('--mcp-config'), 'utf8'));
const send = (data) => console.log(JSON.stringify({ session_id, ...data }));
const stream = (delta) => send({ type: 'stream_event', event: { type: 'content_block_delta', delta } });
const assistant = (content) => send({ type: 'assistant', message: { content } });
// Record the first signal. A CLI descheduled past the runner's SIGTERM escalation still has the earlier SIGINT
// pending; without a SIGTERM handler the default action would kill it before the SIGINT handler could run.
// Publish by rename so a reader (or a kill mid-write) never sees a created-but-empty marker.
let signaled = false;
const interrupted = (signal) => {
  if (!signaled) {
    writeFileSync('claude-interrupted.tmp', signal);
    renameSync('claude-interrupted.tmp', 'claude-interrupted');
  }
  signaled = true;
  process.exit(0);
};
process.on('SIGINT', interrupted);
process.on('SIGTERM', interrupted);
const input = createInterface({ input: process.stdin });
for await (const line of input) {
  const m = JSON.parse(line);
  if (m.type === 'control_request') {
    assert.equal(m.request.subtype, 'initialize');
    const persona = resumed ? 'Updated persona' : 'Original persona';
    assert.equal(m.request.appendSystemPrompt, 'test instructions\n\n' + ${JSON.stringify(observeFirst)} + '\n\n## SOUL.md\n\n' + persona);
    send({ type: 'control_response', response: { subtype: 'success', request_id: m.request_id } });
  } else if (m.type === 'user') {
    const context = 'recalled memory\n\n';
    const text = m.message.content[0].text;
    assert.ok(text.startsWith(context));
    const prompt = text.slice(context.length);
    if (prompt === 'stop') {
      stream({ type: 'text_delta', text: 'waiting' });
      // Stay open until SIGINT/SIGTERM arrives; otherwise child.stdin.end() exits the loop before the signal handler runs.
      await new Promise(() => {});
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
  const { cfg, db, engine, calls, start, command, dir } = await fixture(t, "claude-cli");
  cfg.runtime.claudeCli.command = await command(claudeScript);
  cfg.runtime.claudeCli.model = "fixture-claude";
  // A loaded CI host can deschedule the child past the default 1.25 s SIGKILL escalation before its SIGINT handler runs.
  cfg.plugins[0].config = { ...cfg.plugins[0].config, killGraceMs: 10_000 };
  cfg.agent.systemPrompt = "test instructions";
  await writeFile(join(dir, "SOUL.md"), "Original persona");
  engine.registerWakeContributor({ id: "test:recall", async contribute() { return { contextBlocks: ["recalled memory"] }; } });
  await start();
  const events: TurnEvent[] = [];
  const input = { sessionKey: "claude", principal };
  let steering: Promise<boolean> | undefined;
  const first = await engine.runTurn({ ...input, prompt: "lookup", thinkingLevel: "max", onEvent(event) {
    events.push(event);
    if (event.type === "tool_start") steering = engine.steer(db.getSessionByKey(input.sessionKey)!.sessionId, "live adjustment");
  } });
  assert.equal(await steering, false);
  assert.equal(first.text, "test-user:claude");
  assert.equal(first.usage?.outputTokens, 3);
  assert.ok(first.nativeHandleId);
  const { sessionId } = first;
  assert.equal(db.getBackendHandle(sessionId, "claude-cli")?.nativeHandleId, first.nativeHandleId);
  assert.deepEqual(events.filter((e) => e.type === "delta").map((e) => e.text), ["work", "test-user:claude"]);
  assert.ok(events.some((e) => e.type === "thinking" && e.text === "checking"));
  assert.deepEqual(toolEvents(events), [["tool_start", "lookup", "1"], ["tool_end", "lookup", "1"]]);
  assert.deepEqual(first.toolCalls?.map((call) => call.toolName), ["lookup"]);
  assert.equal(calls[0]?.runId, first.runId);
  assert.equal(calls[0]?.toolCallId, "1");
  await writeFile(join(dir, "SOUL.md"), "Updated persona");
  // Live sessions keep their static prompt snapshot; a config reload is what publishes bootstrap edits.
  engine.clearPromptSnapshots();
  const resumed = await engine.runTurn({ ...input, prompt: "next" });
  assert.equal(resumed.text, "resumed");
  assert.equal(resumed.nativeHandleId, first.nativeHandleId);
  let aborting: Promise<boolean> | undefined;
  const aborted = await engine.runTurn({ ...input, prompt: "stop", onEvent(event) {
    if (event.type === "delta") aborting = engine.abort(sessionId);
  } });
  assert.equal(await aborting, true);
  assert.equal(aborted.aborted, true);
  assert.equal(aborted.text, "waiting");
  let interrupted = "";
  const deadline = Date.now() + 10_000;
  while (!interrupted && Date.now() < deadline) {
    interrupted = await readFile(join(dir, "claude-interrupted"), "utf8").catch(() => "");
    if (!interrupted) await new Promise((r) => setTimeout(r, 20));
  }
  assert.equal(interrupted, "SIGINT");
});

test("Claude interrupts an idle child with no core turn timeout", { timeout: 12_000 }, async (t) => {
  const { cfg, db, engine, start, command, dir } = await fixture(t, "claude-cli");
  cfg.runtime.timeoutSec = 0;
  cfg.runtime.claudeCli.idleTimeoutSec = 12;
  cfg.plugins[0].config = { idleTimeoutSec: 1 };
  cfg.runtime.claudeCli.command = await command(`
    import { writeFileSync } from 'node:fs';
    import { createInterface } from 'node:readline';
    process.on('SIGINT', () => { writeFileSync('idle-interrupted', 'SIGINT'); process.exit(0); });
    setInterval(() => {}, 1000);
    for await (const line of createInterface({ input: process.stdin })) {
      const { type, request_id } = JSON.parse(line);
      if (type === 'control_request') {
        console.log(JSON.stringify({ type: 'control_response', response: { subtype: 'success', request_id } }));
      } else if (type === 'user') writeFileSync('idle-prompt', 'received');
    }
  `);
  await start();
  const sessionKey = "claude-idle";
  let watchdogFired = false;
  const watchdog = setTimeout(() => {
    watchdogFired = true;
    const session = db.getSessionByKey(sessionKey);
    if (session) void engine.abort(session.sessionId);
  }, 8_000);
  try {
    const result = await engine.runTurn({ sessionKey, prompt: "wait silently", principal });
    assert.equal(watchdogFired, false, "runner should interrupt the child before the test watchdog");
    assert.equal(result.aborted, true);
    assert.equal("idleTimedOut" in result && result.idleTimedOut, true);
    assert.equal(await readFile(join(dir, "idle-prompt"), "utf8"), "received");
    assert.equal(await readFile(join(dir, "idle-interrupted"), "utf8"), "SIGINT");
  } finally {
    clearTimeout(watchdog);
  }
});

test("Claude applies the configured permission policy and pauses idle expiry during MCP execution", { timeout: 10_000 }, async (t) => {
  const { command, dir } = await fixture(t, "claude-cli");
  const executable = await command(String.raw`
    import assert from 'node:assert/strict';
    import { readFileSync } from 'node:fs';
    import { createInterface } from 'node:readline';
    import { setTimeout as delay } from 'node:timers/promises';
    const args = process.argv.slice(2);
    const arg = (flag) => args[args.indexOf(flag) + 1];
    if (args.includes('--resume')) {
      console.error('No conversation found with session ID: ' + arg('--resume'));
      process.exit(1);
    }
    const { mcpServers: { ooda: bridge } } = JSON.parse(readFileSync(arg('--mcp-config'), 'utf8'));
    const send = (event) => console.log(JSON.stringify(event));
    const rpc = async (method, params) => {
      const response = await fetch(bridge.url, {
        method: 'POST', headers: { ...bridge.headers, 'content-type': 'application/json' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
      });
      assert.equal(response.status, 200);
      return (await response.json()).result;
    };
    for await (const line of createInterface({ input: process.stdin })) {
      const { type, request_id, message } = JSON.parse(line);
      if (type === 'control_request') {
        send({ type: 'control_response', response: { subtype: 'success', request_id } });
        continue;
      }
      const scenario = message.content[0].text;
      if (scenario === 'slow tool') {
        const { tools: [tool] } = await rpc('tools/list');
        send({ type: 'assistant', message: { content: [{ type: 'tool_use', id: 'slow', name: 'mcp__ooda__' + tool.name, input: {} }] } });
        const { content } = await rpc('tools/call', { name: tool.name, arguments: {} });
        send({ type: 'user', message: { content: [{ type: 'tool_result', tool_use_id: 'slow', content: 'provider summary' }] } });
        assert.equal(content[0].text, 'tool finished');
      }
      if (scenario === 'idle disabled') await delay(1250);
      send({ type: 'result', subtype: 'success', result: arg('--permission-mode') });
    }
  `);
  const pluginConfig: Record<string, unknown> = { command: executable, idleTimeoutSec: 1 };
  let runner!: OodaRunner;
  await registerFixturePlugin(claudePlugin, {
    workspace: dir, pluginConfig, defaults: { autoApproveRunnerPrompts: true, claudeIdleTimeoutSec: 5, thinkingLevel: "off" },
    listTools: () => [{ name: "remote.slow", label: "Slow", description: "Slow tool", parameters: { type: "object" } }],
    async executeTool(name) {
      assert.equal(name, "remote.slow");
      await delay(1250);
      return { content: [{ type: "text", text: "tool finished" }] };
    },
    logger: console,
  }, {
    registerRunner(value: OodaRunner) { runner = value; },
  });
  t.after(() => runner.dispose());
  const events: TurnEvent[] = [];
  const req: RunnerTurnRequest = {
    agentId: "agent", sessionId: "session", sessionKey: "session", conversationId: "conversation", runId: "run",
    lane: "api", contextStrategy: "append", principal, prompt: "slow tool", idleTimeoutSec: 1,
    systemPrompt: "", wakeContextBlocks: [], signal: t.signal, onEvent: (event) => events.push(event),
  };
  const result = await runner.runTurn(req);
  assert.equal(result.aborted, undefined);
  assert.equal(result.text, "bypassPermissions");
  assert.deepEqual(result.toolCalls?.map(({ toolCallId, toolName, resultText }) => [toolCallId, toolName, resultText]),
    [["1", "remote.slow", "tool finished"]]);
  assert.deepEqual(toolEvents(events), [["tool_start", "remote.slow", "1"], ["tool_end", "remote.slow", "1"]]);

  pluginConfig.idleTimeoutSec = 0;
  assert.equal((await runner.runTurn({ ...req, prompt: "idle disabled", autoApproveRunnerPrompts: false })).text, "default");
  for (const permissionMode of ["plan", "default"]) {
    pluginConfig.permissionMode = permissionMode;
    assert.equal((await runner.runTurn({ ...req, prompt: "restrictive" })).text, permissionMode);
  }
  pluginConfig.permissionMode = "bypassPermissions";
  assert.equal((await runner.runTurn({ ...req, prompt: "restricted", autoApproveRunnerPrompts: false })).text, "default");
  await assert.rejects(runner.runTurn({ ...req, nativeHandleId: "missing" }), { code: "MISSING_NATIVE_HANDLE" });
});

async function claudeRegressionFixture(t: TestContext, script: string, host: Partial<OodaHostContext> = {}) {
  const { dir, command } = await fixture(t, "claude-cli");
  const executable = await command(script);
  const { pluginConfig, ...overrides } = host;
  let runner!: OodaRunner;
  await registerFixturePlugin(claudePlugin, {
    workspace: dir, pluginConfig: { command: executable, idleTimeoutSec: 0, ...pluginConfig },
    defaults: { autoApproveRunnerPrompts: true, claudeIdleTimeoutSec: 0, thinkingLevel: "off" },
    listTools: () => [], logger: console, ...overrides,
  }, { registerRunner(value) { runner = value; } });
  const request: RunnerTurnRequest = {
    agentId: "agent", sessionId: "session", sessionKey: "session", conversationId: "conversation", runId: "run",
    lane: "api", contextStrategy: "append", principal, prompt: "test", systemPrompt: "", wakeContextBlocks: [], signal: t.signal,
  };
  t.after(() => runner.dispose());
  return { dir, request, runner };
}

const claudeFixtureProtocol = String.raw`
import { createInterface } from 'node:readline';
import { closeSync, existsSync, readFileSync, writeFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
const args = process.argv.slice(2);
const arg = (flag) => args[args.indexOf(flag) + 1];
const send = (event) => console.log(JSON.stringify(event));
const lines = createInterface({ input: process.stdin });
const initialized = (request_id) => send({ type: 'control_response', response: { subtype: 'success', request_id } });
const success = (result) => send({ type: 'result', subtype: 'success', result });
`;

test("Claude regression: seals admission and drains an admitted MCP call on success and abort", { timeout: 10_000 }, async (t) => {
  for (const stop of ["result", "abort"] as const) await t.test(stop, async (t) => {
    let entered!: (signal: AbortSignal) => void;
    const toolStarted = new Promise<AbortSignal>((resolve) => { entered = resolve; });
    let release!: () => void;
    const cleanup = new Promise<void>((resolve) => { release = resolve; });
    const executed: string[] = [];
    const { dir, request, runner } = await claudeRegressionFixture(t, claudeFixtureProtocol + String.raw`
      const { mcpServers: { ooda: bridge } } = JSON.parse(readFileSync(arg('--mcp-config'), 'utf8'));
      const call = async (id) => {
        const reply = await fetch(bridge.url, {
          method: 'POST', headers: { ...bridge.headers, 'content-type': 'application/json' },
          body: JSON.stringify({ jsonrpc: '2.0', id, method: 'tools/call', params: { name: 'lookup', arguments: {} } }),
        });
        return reply.ok && Boolean((await reply.json()).result);
      };
      let closing = false;
      async function lateCall() {
        if (closing) return;
        closing = true;
        let admitted;
        try { admitted = await call('late'); } catch { admitted = false; }
        writeFileSync('late-call', String(admitted));
        process.exit(0);
      }
      process.on('SIGINT', lateCall);
      process.on('SIGTERM', () => {});
      lines.on('close', lateCall);
      for await (const line of lines) {
        const { type, request_id } = JSON.parse(line);
        if (type === 'control_request') initialized(request_id);
        if (type === 'user') {
          void call('first').catch(() => {});
          const timer = setInterval(() => {
            if (!existsSync('settle-turn')) return;
            clearInterval(timer);
            success('finished');
          }, 10);
        }
      }
    `, {
      pluginConfig: { killGraceMs: 4_000 },
      listTools: () => [{ name: "lookup", label: "Lookup", description: "Look up a value", parameters: { type: "object" } }],
      async executeTool(_name, _args, call) {
        assert.ok(call.toolCallId && call.signal);
        executed.push(call.toolCallId);
        if (call.toolCallId === "first") {
          entered(call.signal);
          await cleanup;
        }
        return { content: [{ type: "text", text: "tool finished" }] };
      },
    });
    const done = runner.runTurn(request);
    void done.catch(() => {});
    try {
      const toolSignal = await Promise.race([toolStarted, done.then(() => { throw new Error("Turn completed before the tool started"); })]);
      if (stop === "result") await writeFile(join(dir, "settle-turn"), "ready");
      else assert.equal(await runner.abort(request.sessionId), true);
      let lateCall: string | undefined;
      while (lateCall === undefined) {
        lateCall = await readFile(join(dir, "late-call"), "utf8").catch((error: NodeJS.ErrnoException) => {
          if (error.code !== "ENOENT") throw error;
          return undefined;
        });
        if (lateCall === undefined) await delay(10, undefined, { signal: t.signal });
      }
      assert.equal(lateCall, "false", "tearing down the child must not admit another tool call");
      assert.deepEqual(executed, ["first"]);
      assert.equal(toolSignal.aborted, true);
      assert.equal(await Promise.race([done.then(() => "returned"), delay(100, "draining")]), "draining");
    } finally {
      release();
    }
    const result = await done;
    assert.equal(result.aborted, stop === "abort" ? true : undefined);
    assert.deepEqual(result.toolCalls?.map(({ toolCallId, toolName, resultText }) => [toolCallId, toolName, resultText]),
      [["first", "lookup", "tool finished"]]);
  });
});

test("Claude keeps the idle watchdog armed until native arguments finish streaming", { timeout: 12_000 }, async (t) => {
  const { request, runner } = await claudeRegressionFixture(t, claudeFixtureProtocol + String.raw`
    for await (const line of lines) {
      const { type, request_id, message } = JSON.parse(line);
      if (type === 'control_request') { initialized(request_id); continue; }
      const part = { type: 'tool_use', id: 'native', name: 'Read', input: { file_path: 'mock.mjs' } };
      const prompt = message.content[0].text;
      const assistant = (content) => send({ type: 'assistant', message: { content } });
      send({ type: 'stream_event', event: { type: 'content_block_start', index: 0, content_block: { ...part, input: {} } } });
      if (prompt === 'incomplete') {
        send({ type: 'stream_event', event: { type: 'content_block_delta', index: 0, delta: { type: 'input_json_delta', partial_json: '{"file' } } });
        continue;
      }
      if (prompt === 'streamed') send({ type: 'stream_event', event: { type: 'content_block_stop', index: 0 } });
      else assistant([part]);
      await delay(1250);
      if (prompt === 'streamed') assistant([part]);
      send({ type: 'user', message: { content: [{ type: 'tool_result', tool_use_id: part.id, content: 'read finished' }] } });
      if (prompt !== 'mcp') success('finished');
      else {
        // An MCP name in the model stream is not itself an active bridge request.
        assistant([{ ...part, id: 'mcp', name: 'mcp__ooda__lookup' }]);
      }
    }
  `, { pluginConfig: { idleTimeoutSec: 1, killGraceMs: 0 } });
  for (const prompt of ["streamed", "assistant", "incomplete", "mcp"]) await t.test(prompt, async (t) => {
    const events: TurnEvent[] = [];
    const signal = AbortSignal.any([t.signal, AbortSignal.timeout(4_000)]);
    const result = await runner.runTurn({ ...request, prompt, signal, onEvent: (event) => events.push(event) });
    if (prompt === "streamed" || prompt === "assistant") {
      assert.equal(result.text, "finished");
      assert.deepEqual(toolEvents(events), [["tool_start", "Read", "native"], ["tool_end", "Read", "native"]]);
    } else {
      assert.equal("idleTimedOut" in result && result.idleTimedOut, true);
    }
  });
});

test("Claude fails on stdout EOF when idle is disabled and the child remains alive", { timeout: 5_000 }, async (t) => {
  const { request, runner } = await claudeRegressionFixture(t, claudeFixtureProtocol + String.raw`
    for await (const line of lines) {
      const { type, request_id } = JSON.parse(line);
      if (type === 'control_request') initialized(request_id);
      if (type === 'user') closeSync(1);
      // Keep waiting on stdin after closing stdout.
    }
  `);
  await assert.rejects(runner.runTurn({ ...request, signal: AbortSignal.any([t.signal, AbortSignal.timeout(1_500)]) }),
    /stdout closed unexpectedly/);
});

test("Claude regression: initialization gates terminal frames and missing-resume recovery", { timeout: 10_000 }, async (t) => {
  const { request, runner } = await claudeRegressionFixture(t, claudeFixtureProtocol + String.raw`
    const session = args.includes('--session-id') ? arg('--session-id') : undefined;
    for await (const line of lines) {
      const { type, request_id, session_id, message } = JSON.parse(line);
      if (type === 'control_request') {
        if (session) success('not prompted yet');
        initialized(request_id);
      } else if (args.includes('--resume')) {
        send({ type: 'stream_event', event: { type: 'message_start' } });
        if (message.content[0].text === 'content') send({ type: 'stream_event', event: { type: 'content_block_delta', delta: { type: 'text_delta', text: 'real content' } } });
        send({ type: 'result', subtype: 'error', result: 'No conversation found with session ID: ' + arg('--resume') });
      } else {
        if (session_id !== session) throw new Error('Prompt did not use the allocated session ID');
        send({ session_id: 'unrelated-session', type: 'result', subtype: 'success', result: 'stale result' });
        success(session);
      }
    }
  `);
  await t.test("only a prompted, matching session can complete", async () => {
    const fresh = await runner.runTurn(request);
    assert.match(fresh.text, /^[a-f0-9-]{36}$/);
    assert.equal(fresh.nativeHandleId, fresh.text);
  });
  await t.test("stream framing alone does not consume the resume attempt", async () => {
    await assert.rejects(runner.runTurn({ ...request, nativeHandleId: "missing" }), { code: "MISSING_NATIVE_HANDLE" });
    await assert.rejects(runner.runTurn({ ...request, prompt: "content", nativeHandleId: "missing" }),
      (error: Error & { code?: string }) => /No conversation found/.test(error.message) && error.code === undefined);
  });
});

test("Claude regression: disposal from synchronous tool discovery owns the starting turn", { timeout: 10_000 }, async (t) => {
  let disposing: Promise<void> | undefined;
  const { dir, request, runner } = await claudeRegressionFixture(t, claudeFixtureProtocol + String.raw`
    writeFileSync('spawned', 'yes');
    for await (const line of lines) {
      const { type, request_id } = JSON.parse(line);
      if (type === 'control_request') initialized(request_id);
      if (type === 'user') success('unexpected turn');
    }
  `, { listTools() { disposing = runner.dispose(); return []; } });
  const result = await runner.runTurn(request);
  assert.ok(disposing);
  await disposing;
  assert.equal(result.aborted, true);
  await assert.rejects(access(join(dir, "spawned")), { code: "ENOENT" });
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
let approvals = 0;
const form = { serverName: 'computer-use', mode: 'form', requestedSchema: {
  type: 'object', properties: { confirm: { type: 'boolean' } }, required: ['confirm'],
} };
const approve = (id, method, params = {}) => send({ id, method, params: { threadId, turnId, itemId: id, ...params } });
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
      const lookup = params.dynamicTools.find((item) => item.description === 'Retrieve a value');
      tool = lookup.name;
      assert.match(tool, /^[A-Za-z0-9_-]{1,64}$/);
      assert.equal(lookup.inputSchema.properties.key.type, 'string');
      assert.equal(params.model, 'gpt-5-fixture');
      assert.equal(params.developerInstructions, 'test instructions\n\n' + ${JSON.stringify(observeFirst)} + '\n\n## SOUL.md\n\nOriginal persona');
      assert.equal(params.config.project_doc_max_bytes, 0);
      writeFileSync('persisted-tool', tool);
      reply(id, { thread: { id: threadId } });
      break;
    case 'thread/resume':
      assert.ok(initialized);
      assert.equal(params.threadId, threadId);
      assert.equal(params.model, 'gpt-5-fixture');
      assert.equal(params.developerInstructions, 'test instructions\n\n' + ${JSON.stringify(observeFirst)} + '\n\n## SOUL.md\n\nUpdated persona');
      if (readFileSync('persisted-tool', 'utf8') === 'missing') {
        send({ id, error: { code: -32600, message: 'no rollout found for thread id ' + threadId } });
        break;
      }
      tool = readFileSync('persisted-tool', 'utf8');
      resumed = true;
      reply(id, { thread: { id: threadId } });
      break;
    case 'turn/start': {
      assert.equal(params.threadId, threadId);
      const input = params.input[0].text;
      assert.equal(params.effort, input === 'lookup' ? 'xhigh' : 'high');
      reply(id, { turn: { id: turnId, status: 'inProgress' } });
      if (input === 'stop') {
        assert.ok(resumed);
        notify('item/agentMessage/delta', { itemId: 'm', delta: 'waiting' });
      } else if (input === 'disabled') {
        approve('approval-disabled', 'item/commandExecution/requestApproval');
      } else if (resumed) {
        assert.ok(input === 'next' || input === 'fail' || input === 'total-only');
        notify('thread/tokenUsage/updated', { tokenUsage: {
          total: { inputTokens: 2500, outputTokens: 90, cachedInputTokens: 1800 },
        } });
        if (input === 'total-only') {
          complete('completed', [{ type: 'agentMessage', id: 'm', text: 'usage unknown' }]);
          break;
        }
        if (input === 'fail') responses = -1;
        notify('item/agentMessage/delta', { itemId: 'narration', delta: 'Checking first' });
        notify('thread/tokenUsage/updated', { tokenUsage: {
          total: { inputTokens: 2500, outputTokens: 90, cachedInputTokens: 1800 },
          last: { inputTokens: 100, outputTokens: 10, cachedInputTokens: 20 },
        } });
        send({ id: 'resumedTool', method: 'item/tool/call', params: { threadId, turnId, callId: 'c2', tool, arguments: { key: 'resumed' } } });
      } else {
        assert.equal(input, 'lookup');
        approve('approval-command', 'item/commandExecution/requestApproval', { kind: 'command', command: 'printf fixture', availableDecisions: ['accept', 'decline'] });
        approve('approval-file', 'item/fileChange/requestApproval');
        approve('approval-form', 'mcpServer/elicitation/request', form);
        approve('approval-node-repl', 'mcpServer/elicitation/request', { ...form, serverName: 'node_repl', mode: 'openai/form', turnId: null });
        approve('approval-stale', 'item/commandExecution/requestApproval', { turnId: 'foreign-turn' });
        approve('approval-expansion', 'item/commandExecution/requestApproval', { additionalPermissions: { network: { enabled: true } } });
        approve('approval-untrusted', 'mcpServer/elicitation/request', { ...form, serverName: 'untrusted' });
        approve('approval-url', 'mcpServer/elicitation/request', { ...form, mode: 'url' });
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
      if (id.startsWith('approval-')) {
        if (id === 'approval-form' || id === 'approval-node-repl') assert.deepEqual(result, { action: 'accept', content: { confirm: true }, _meta: null });
        else if (id === 'approval-url' || id === 'approval-untrusted') assert.deepEqual(result, { action: 'decline', content: null, _meta: null });
        else assert.deepEqual(result, { decision: id === 'approval-command' || id === 'approval-file' ? 'accept' : 'decline' });
        if (id === 'approval-disabled') {
          notify('thread/tokenUsage/updated', { tokenUsage: { last: { outputTokens: 3 } } });
          complete('completed', [{ type: 'agentMessage', id: 'm', text: 'approval disabled' }]);
        }
        ++approvals;
        break;
      }
      if (id === 'resumedTool') {
        assert.deepEqual(result, { success: true, contentItems: [{ type: 'inputText', text: 'test-user:resumed' }] });
        if (responses === -1) {
          notify('error', { error: { message: 'failed after tool' } });
          break;
        }
        notify('thread/tokenUsage/updated', { tokenUsage: {
          total: { inputTokens: 2700, outputTokens: 120, cachedInputTokens: 1840 },
          last: { inputTokens: 200, outputTokens: 30, cachedInputTokens: 40 },
        } });
        complete('completed', [{ type: 'agentMessage', id: 'narration', text: 'Checking first' },
          { type: 'agentMessage', id: 'm', text: String.fromCharCode(96) + 'NO_REPLY' + String.fromCharCode(96) }]);
        break;
      }
      assert.ok(id === 'tool1' || id === 'retry1');
      assert.ok(steering);
      assert.deepEqual(result, { success: true, contentItems: [{ type: 'inputText', text: 'test-user:codex' }] });
      if (++responses === 2) {
        assert.equal(approvals, 8);
        notify('thread/tokenUsage/updated', { tokenUsage: {
          total: { inputTokens: 2400, outputTokens: 80, cachedInputTokens: 1780 },
          last: { inputTokens: 1200, outputTokens: 45, cachedInputTokens: 900 },
        } });
        notify('item/agentMessage/delta', { itemId: 'm', delta: result.contentItems[0].text });
        complete('completed', [{ type: 'agentMessage', id: 'm', text: 'checking test-user:codex' }]);
      }
  }
}`;

test("Codex app-server resumes, dedupes tools, scopes approvals, and steers and interrupts", { timeout: 15_000 }, async (t) => {
  const { cfg, db, engine, calls, start, command, dir } = await fixture(t, "codex-cli");
  cfg.runtime.codexCli.command = await command(codexScript);
  cfg.runtime.codexCli.model = "fixture-codex-legacy";
  cfg.plugins[0].config = { model: "gpt-5-fixture" };
  cfg.agent.systemPrompt = "test instructions";
  await writeFile(join(dir, "SOUL.md"), "Original persona");
  await start();
  const input = { sessionKey: "codex", principal };
  const runner = engine.getRunner("codex-cli");
  const runTurn = t.mock.method(runner, "runTurn");
  const events: TurnEvent[] = [];
  let steering: Promise<boolean> | undefined;
  const first = await engine.runTurn({ ...input, prompt: "lookup", thinkingLevel: "max", onEvent(event) {
    events.push(event);
    if (event.type === "delta" && !steering) steering = engine.steer(db.getSessionByKey(input.sessionKey)!.sessionId, "keep going");
  } });
  assert.equal(await steering, true);
  assert.equal(first.nativeHandleId, "persisted-thread");
  assert.equal(first.text, "checking test-user:codex");
  const { sessionId } = first;
  assert.equal(db.getBackendHandle(sessionId, "codex-cli")?.nativeHandleId, first.nativeHandleId);
  assert.deepEqual(events.filter((e) => e.type === "delta").map((e) => e.text), ["checking ", "test-user:codex"]);
  const toolName = await readFile(join(dir, "persisted-tool"), "utf8");
  assert.equal(toolName, "lookup");
  assert.deepEqual(toolEvents(events), [["tool_start", "lookup", "c1"], ["tool_end", "lookup", "c1"]]);
  assert.deepEqual(first.toolCalls?.map((call) => call.toolName), ["lookup"]);
  assert.deepEqual(first.usage, { inputTokens: 2400, outputTokens: 80, cacheReadTokens: 1780, cacheReadIncludedInInput: true });
  assert.equal(calls.length, 1);
  assert.equal(calls[0]?.runId, first.runId);
  assert.equal(calls[0]?.toolCallId, "c1");
  await writeFile(join(dir, "SOUL.md"), "Updated persona");
  // Live sessions keep their static prompt snapshot; a config reload is what publishes bootstrap edits.
  engine.clearPromptSnapshots();
  const resumed = await engine.runTurn({ ...input, prompt: "next" });
  assert.equal((await runTurn.mock.calls[1].result)?.noReply, true);
  assert.equal(resumed.noReply, true);
  assert.deepEqual(resumed.usage, { inputTokens: 300, outputTokens: 40, cacheReadTokens: 60, cacheReadIncludedInInput: true });
  assert.equal(resumed.nativeHandleId, first.nativeHandleId);
  assert.equal(calls[1]?.runId, resumed.runId);
  const unknown = await engine.runTurn({ ...input, prompt: "total-only" });
  assert.equal(unknown.text, "usage unknown");
  assert.equal(unknown.usage, undefined);
  cfg.permissions.autoApproveRunnerPrompts = false;
  const disabled = await engine.runTurn({ ...input, prompt: "disabled" });
  assert.equal(disabled.text, "approval disabled");
  assert.equal(disabled.usage?.outputTokens, 3);
  let aborting: Promise<boolean> | undefined;
  const aborted = await engine.runTurn({ ...input, prompt: "stop", onEvent(event) {
    if (event.type === "delta" && !aborting) aborting = engine.abort(sessionId);
  } });
  assert.equal(await aborting, true);
  assert.equal(aborted.aborted, true);
  assert.equal(aborted.text, "interrupted over RPC");
  await assert.rejects(engine.runTurn({ ...input, prompt: "fail" }), (error: unknown) => {
    assert.ok(error instanceof Error && error.message === "failed after tool");
    assert.ok("partialToolCalls" in error && Array.isArray(error.partialToolCalls));
    assert.deepEqual(error.partialToolCalls.map(({ toolName, resultText }) => [toolName, resultText]), [["lookup", "test-user:resumed"]]);
    return true;
  });
  await writeFile(join(dir, "persisted-tool"), "missing");
  await assert.rejects(runner.runTurn({
    ...input, agentId: cfg.agent.id, sessionId, runId: "resume-check", conversationId: "conversation",
    lane: "api", contextStrategy: "append", prompt: "next", nativeHandleId: first.nativeHandleId,
    systemPrompt: `test instructions\n\n${observeFirst}\n\n## SOUL.md\n\nUpdated persona`, wakeContextBlocks: [],
  }), { code: "MISSING_NATIVE_HANDLE" });
});

test("Codex keeps fallback tool aliases on the app-server wire", { timeout: 5_000 }, async (t) => {
  const { command, dir } = await fixture(t, "codex-cli");
  const executable = await command(`
    import assert from 'node:assert/strict';
    import { createInterface } from 'node:readline';
    const send = (msg) => console.log(JSON.stringify(msg));
    const threadId = 'thread', turnId = 'turn';
    let tool;
    const call = (id, value) => send({ id, method: 'item/tool/call',
      params: { threadId, turnId, callId: id, tool, arguments: { key: value } } });
    for await (const line of createInterface({ input: process.stdin })) {
      const { id, method, params, result } = JSON.parse(line);
      if (method === 'initialize') send({ id, result: {} });
      else if (method === 'thread/start') {
        tool = params.dynamicTools[0].name;
        assert.match(tool, /^[A-Za-z0-9_-]{1,64}$/);
        send({ id, result: { thread: { id: threadId } } });
      } else if (method === 'turn/start') {
        send({ id, result: { turn: { id: turnId, status: 'inProgress' } } });
        call('invalid', 42);
      } else if (id === 'invalid') {
        assert.equal(result.success, false);
        call('lookup', 'test');
      } else if (id === 'lookup') {
        assert.equal(result.success, true);
        send({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status: 'completed' } } });
      }
    }
  `);
  let runner!: OodaRunner;
  await registerFixturePlugin(codexPlugin, {
    workspace: dir, pluginConfig: { command: executable },
    defaults: { autoApproveRunnerPrompts: false, claudeIdleTimeoutSec: 0, thinkingLevel: "off" },
    listTools: () => [{ name: "remote.lookup", label: "Lookup", description: "Remote lookup", parameters: {
      type: "object", properties: { key: { type: "string" } }, required: ["key"],
    } }],
    async executeTool(name, args) {
      assert.equal(name, "remote.lookup");
      assert.deepEqual(args, { key: "test" });
      return { content: [{ type: "text", text: "found" }] };
    },
  }, {
    registerRunner(value: OodaRunner) { runner = value; },
  });
  t.after(() => runner.dispose());
  const events: TurnEvent[] = [];
  const result = await runner.runTurn({
    agentId: "agent", sessionId: "session", sessionKey: "session", conversationId: "conversation", runId: "run",
    lane: "api", contextStrategy: "append", principal, prompt: "lookup",
    systemPrompt: "", wakeContextBlocks: [], signal: t.signal, onEvent: (event) => events.push(event),
  });
  assert.deepEqual(toolEvents(events), [["tool_start", "remote.lookup", "lookup"], ["tool_end", "remote.lookup", "lookup"]]);
  assert.deepEqual(result.toolCalls?.map((call) => [call.toolName, call.resultText]), [["remote.lookup", "found"]]);
});

test("Codex ignores unsupported requests and notifications before the turn ID is known", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, start, command } = await fixture(t, "codex-cli", "ooda_tool_lookup");
  cfg.runtime.codexCli.command = await command(`
    import assert from 'node:assert/strict';
    import { createInterface } from 'node:readline';
    const send = (message) => console.log(JSON.stringify(message));
    const threadId = 'thread';
    const finish = (id) => send({ id, result: { turn: { id: 'real-turn', status: 'completed', items: [
      { type: 'agentMessage', id: 'message', text: 'real reply' },
    ] } } });
    let pending;
    for await (const line of createInterface({ input: process.stdin })) {
      const { id, method, params, error } = JSON.parse(line);
      switch (method) {
        case 'initialize': send({ id, result: {} }); break;
        case 'initialized': break;
        case 'thread/start':
          assert.ok(params.dynamicTools.some((tool) => tool.name === 'ooda_tool_lookup'));
          send({ id, result: { thread: { id: threadId } } });
          break;
        case 'turn/start': {
          const request = params.input[0].text === 'unsupported request';
          if (request) pending = id;
          send({ ...(request && { id: 'unsupported' }), method: 'unknown/method', params: { threadId, turnId: 'foreign-turn' } });
          if (!request) finish(id);
          break;
        }
        default:
          assert.equal(id, 'unsupported');
          assert.equal(error.code, -32601);
          finish(pending);
      }
    }
  `);
  await start();
  for (const prompt of ["unsupported request", "unsupported notification"]) {
    assert.equal((await engine.runTurn({ sessionKey: prompt, prompt, principal })).text, "real reply");
  }
});

async function codexRegressionFixture(t: TestContext, body: string, host: Partial<OodaHostContext> = {}) {
  const { dir, command } = await fixture(t, "codex-cli");
  const executable = await command(String.raw`
    import assert from 'node:assert/strict';
    import { writeFileSync, writeSync, closeSync } from 'node:fs';
    import { createInterface } from 'node:readline';
    const threadId = 'fixture-thread', turnId = 'real-turn';
    const send = (message) => writeSync(1, JSON.stringify(message) + '\n');
    const reply = (id, result) => send({ id, result });
    const event = (method, params = {}) => send({ method, params: { threadId, turnId, ...params } });
    const complete = (text, status = 'completed') => event('turn/completed', {
      turn: { id: turnId, status, items: [{ type: 'agentMessage', id: 'message', text }] },
    });
    const tool = (id, scopedTo = turnId) => send({ id, method: 'item/tool/call', params: {
      threadId, turnId: scopedTo, callId: id, tool: 'lookup', arguments: {},
    } });
    for await (const line of createInterface({ input: process.stdin })) {
      const { id, method, params, result, error } = JSON.parse(line);
      if (method === 'initialize') { reply(id, {}); continue; }
      if (method === 'thread/start' || method === 'thread/resume') { reply(id, { thread: { id: threadId } }); continue; }
      ${body}
    }
  `);
  const { pluginConfig, ...overrides } = host;
  let runner!: OodaRunner;
  await registerFixturePlugin(codexPlugin, {
    workspace: dir, pluginConfig: { command: executable, ...pluginConfig },
    defaults: { autoApproveRunnerPrompts: true, claudeIdleTimeoutSec: 0, thinkingLevel: "off" },
    listTools: () => [{ name: "lookup", label: "Lookup", description: "Look up a value", parameters: { type: "object" } }],
    ...overrides,
  }, { registerRunner(value) { runner = value; } });
  const request: RunnerTurnRequest = {
    agentId: "agent", sessionId: "session", sessionKey: "session", conversationId: "conversation", runId: "run",
    lane: "api", contextStrategy: "append", principal, prompt: "test", systemPrompt: "", wakeContextBlocks: [], signal: t.signal,
  };
  t.after(() => runner.dispose());
  return { dir, request, runner };
}

test("Codex grants effects and consumes provisional events only for the confirmed turn", { timeout: 5_000 }, async (t) => {
  const calls: string[] = [];
  const { dir, request, runner } = await codexRegressionFixture(t, String.raw`
    if (method === 'turn/start') {
      globalThis.startId = id;
      const scenario = params.input[0].text;
      globalThis.scenario = scenario;
      const approve = (id, scopedTo) => send({ id, method: 'item/commandExecution/requestApproval', params: {
        threadId, turnId: scopedTo, itemId: id, command: 'printf fixture',
      } });
      if (scenario === 'test') {
        tool('stale-tool', 'previous-turn');
        approve('stale-approval', 'previous-turn');
        event('turn/completed', { turnId: 'previous-turn', turn: { id: 'previous-turn', status: 'failed', error: { message: 'stale completion' } } });
        event('turn/completed', { turn: { id: 'previous-turn', status: 'failed', error: { message: 'conflicting turn ID' } } });
      }
      event('item/agentMessage/delta', { itemId: 'message', delta: 'early ' });
      event('thread/tokenUsage/updated', { tokenUsage: { total: { inputTokens: 7 } } });
      tool('early-tool');
      approve('early-approval', turnId);
      if (scenario === 'buffered completion') complete('early reply');
      send({ id: 'barrier', method: 'unsupported/request', params: { threadId, turnId } });
    } else if (id === 'barrier') {
      assert.equal(error.code, -32601);
      writeFileSync('correlated', 'yes');
      globalThis.confirmed = true;
      reply(globalThis.startId, { turn: { id: turnId, status: globalThis.scenario === 'terminal' ? 'completed' : 'inProgress' } });
    } else if (id) {
      assert.ok(globalThis.confirmed, 'responses require turn correlation');
      const running = globalThis.scenario === 'test';
      const actual = result.decision ?? result.success;
      const expected = ({ 'stale-tool': false, 'stale-approval': 'decline',
        'early-tool': running, 'early-approval': running ? 'accept' : 'decline' })[id];
      assert.equal(actual, expected);
      if (!running) writeFileSync(globalThis.scenario + '-' + id, String(actual));
      globalThis.replies = (globalThis.replies ?? 0) + 1;
      if (globalThis.replies === 4) complete('early reply');
    }
  `, { async executeTool(_name, _args, ctx) {
    calls.push(ctx.toolCallId ?? "missing id");
    await access(join(dir, "correlated"));
    return { content: [{ type: "text", text: "found" }] };
  } });
  const result = await runner.runTurn(request);
  assert.equal(result.text, "early reply");
  assert.equal(result.usage?.inputTokens, 7);
  assert.deepEqual(calls, ["early-tool"]);
  for (const [prompt, text] of [["buffered completion", "early reply"], ["terminal", "early "]]) {
    const terminal = await runner.runTurn({ ...request, prompt });
    assert.equal(terminal.text, text);
    assert.equal(terminal.usage?.inputTokens, 7);
    assert.deepEqual(calls, ["early-tool"]);
    assert.equal(await readFile(join(dir, `${prompt}-early-tool`), "utf8"), "false");
    assert.equal(await readFile(join(dir, `${prompt}-early-approval`), "utf8"), "decline");
  }
});

test("Codex preserves provisional text when cancelled before turn/start replies", { timeout: 5_000 }, async (t) => {
  const { dir, request, runner } = await codexRegressionFixture(t, String.raw`
    if (method === 'turn/start') {
      globalThis.startId = id;
      event('item/agentMessage/delta', { itemId: 'message', delta: 'before ' });
      send({ id: 'barrier', method: 'unsupported/request', params: { threadId, turnId } });
    } else if (id === 'barrier') {
      const { existsSync } = await import('node:fs');
      const { setTimeout: delay } = await import('node:timers/promises');
      writeFileSync('provisional', 'seen');
      while (!existsSync('reply')) await delay(10);
      event('item/agentMessage/delta', { itemId: 'message', delta: 'confirming' });
      reply(globalThis.startId, { turn: { id: turnId, status: 'inProgress' } });
    } else if (method === 'turn/interrupt') {
      reply(id, {});
      event('turn/completed', { turn: { id: turnId, status: 'interrupted' } });
    }
  `);
  const done = runner.runTurn(request);
  void done.catch(() => {});
  while (!(await access(join(dir, "provisional")).then(() => true, () => false))) {
    await delay(10, undefined, { signal: t.signal });
  }
  assert.equal(await runner.abort(request.sessionId), true);
  await writeFile(join(dir, "reply"), "");
  const result = await done;
  assert.equal(result.aborted, true);
  assert.equal(result.text, "before confirming");
});

test("Codex settles a pending same-session steer before draining the host tool that awaits it", { timeout: 5_000 }, async (t) => {
  const outcomes: unknown[] = [];
  const { request, runner } = await codexRegressionFixture(t, String.raw`
    if (method === 'turn/start') {
      reply(id, { turn: { id: turnId, status: 'inProgress' } });
      tool('self-steer');
    } else if (method === 'turn/steer') {
      complete('done'); // The peer never answers the steer, regardless of its configured timeout.
    }
  `, { pluginConfig: { rpcTimeoutMs: 0 }, async executeTool() {
    const fallback = new AbortController();
    try {
      outcomes.push(await Promise.race([
        runner.steer(request.sessionId, "correction"),
        delay(1_500, "stalled", { signal: fallback.signal }),
      ]));
    } finally {
      fallback.abort();
    }
    return { content: [{ type: "text", text: "steer settled" }] };
  } });
  const result = await runner.runTurn(request);
  assert.equal(result.text, "done");
  assert.deepEqual(outcomes, [false]);
  assert.deepEqual(result.toolCalls?.map(({ toolCallId, resultText }) => [toolCallId, resultText]),
    [["self-steer", "steer settled"]]);
});

test("Codex seals host tools and retains the thread lease through tool cleanup", { timeout: 8_000 }, async (t) => {
  for (const stop of ["complete", "abort"] as const) await t.test(stop, async (t) => {
    let entered!: (signal: AbortSignal) => void;
    const toolStarted = new Promise<AbortSignal>((resolve) => { entered = resolve; });
    let release!: () => void;
    const cleanup = new Promise<void>((resolve) => { release = resolve; });
    const { request, runner } = await codexRegressionFixture(t, String.raw`
      if (method === 'turn/start') {
        const prompt = params.input[0].text;
        if (prompt === 'second') { reply(id, { turn: { id: turnId, status: 'completed' } }); continue; }
        reply(id, { turn: { id: turnId, status: 'inProgress' } });
        tool('admitted');
        if (prompt === 'complete') { complete('done'); tool('late'); }
      } else if (method === 'turn/interrupt') {
        reply(id, {});
        tool('late');
      } else if (id === 'late') {
        assert.equal(result.success, false);
        complete('done', 'interrupted');
      }
    `, { async executeTool(_name, _args, ctx) {
      assert.equal(ctx.toolCallId, "admitted");
      assert.ok(ctx.signal);
      entered(ctx.signal);
      await cleanup;
      throw new Error("cleanup failed");
    } });
    const events: TurnEvent[] = [];
    const done = runner.runTurn({ ...request, prompt: stop, onEvent: (event) => events.push(event) });
    void done.catch(() => {});
    try {
      const toolSignal = await Promise.race([toolStarted, done.then(() => { throw new Error("Turn returned before tool admission"); })]);
      if (stop === "abort") assert.equal(await runner.abort(request.sessionId), true);
      if (!toolSignal.aborted) await once(toolSignal, "abort");
      assert.equal(await Promise.race([done.then(() => "returned"), delay(180, "draining")]), "draining");
      await assert.rejects(runner.runTurn({ ...request, sessionId: "second", runId: "second", prompt: "second",
        nativeHandleId: "fixture-thread" }), /thread already has an active turn/);
    } finally {
      release();
    }
    const result = await done;
    assert.equal(result.aborted, stop === "abort" ? true : undefined);
    assert.equal(result.text, "done");
    assert.deepEqual(toolEvents(events), [["tool_start", "lookup", "admitted"], ["tool_end", "lookup", "admitted"]]);
    assert.deepEqual(result.toolCalls?.map(({ resultText, isError }) => [resultText, isError]), [["Error: cleanup failed", true]]);
  });
});

test("Codex records rejected host tools while the turn is still running", { timeout: 5_000 }, async (t) => {
  const { request, runner } = await codexRegressionFixture(t, String.raw`
    if (method === 'turn/start') { reply(id, { turn: { id: turnId, status: 'inProgress' } }); tool('rejected'); }
    if (id === 'rejected') {
      assert.deepEqual(result, { success: false, contentItems: [{ type: 'inputText', text: 'Error: host rejected tool' }] });
      complete('handled');
    }
  `, { async executeTool() { throw new Error("host rejected tool"); } });
  const events: TurnEvent[] = [];
  const result = await runner.runTurn({ ...request, onEvent: (event) => events.push(event) });
  assert.equal(result.text, "handled");
  assert.deepEqual(toolEvents(events), [["tool_start", "lookup", "rejected"], ["tool_end", "lookup", "rejected"]]);
  assert.deepEqual(result.toolCalls?.map(({ resultText, isError }) => [resultText, isError]), [["Error: host rejected tool", true]]);
});

test("Codex fails an active turn when stdout closes before the child exits", { timeout: 6_000 }, async (t) => {
  const { request, runner } = await codexRegressionFixture(t, String.raw`
    if (method === 'turn/start') {
      reply(id, { turn: { id: turnId, status: 'inProgress' } });
      closeSync(1);
      // Keep reading stdin: there's no terminal frame or process exit for the runner to rely on.
    }
  `, { pluginConfig: { rpcTimeoutMs: 0 } });
  await assert.rejects(runner.runTurn({ ...request, signal: AbortSignal.any([t.signal, AbortSignal.timeout(1_500)]) }),
    /stdout closed unexpectedly/);
});

test("Codex disposal re-entered from listTools cancels startup", { timeout: 5_000 }, async (t) => {
  let disposed: Promise<void> | undefined;
  const { dir, request, runner } = await codexRegressionFixture(t, String.raw`
    if (method === 'initialized') writeFileSync('spawned', 'yes');
    if (method === 'turn/start') reply(id, { turn: { id: turnId, status: 'completed' } });
  `, { listTools() { disposed = runner.dispose(); return []; } });
  const result = await runner.runTurn(request);
  assert.ok(disposed);
  await disposed;
  assert.equal(result.aborted, true);
  await assert.rejects(access(join(dir, "spawned")), { code: "ENOENT" });
});

test("OTLP evicts orphaned turn and child spans and reports losses left at shutdown", { timeout: 8_000 }, async (t) => {
  const packets: Array<Array<{ name: string; parentSpanId?: string }>> = [];
  const warnings: Array<{ message: string; meta?: Record<string, unknown> }> = [];
  let notifyFirstWarning!: () => void;
  const firstWarning = new Promise<void>((resolve) => { notifyFirstWarning = resolve; });
  const server = createServer(async (req, res) => {
    req.setEncoding("utf8");
    let body = "";
    for await (const chunk of req) body += chunk;
    packets.push(JSON.parse(body).resourceSpans[0].scopeSpans[0].spans);
    res.writeHead(503).end();
  });
  t.after(() => {
    server.closeAllConnections();
    return new Promise<void>((resolve) => server.close(() => resolve()));
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  let sink!: ObservationSink;
  await registerFixturePlugin(otelPlugin, {
    agentId: "test-agent",
    pluginConfig: { endpoint: `http://127.0.0.1:${address.port}`, activeSpanTtlMs: 100, flushBatchSize: 0, metrics: false, logs: false },
    logger: { ...console, warn(message, meta) { warnings.push({ message, meta }); notifyFirstWarning(); } },
  }, {
    registerObservationSink(value: ObservationSink) { sink = value; },
  });
  t.after(() => sink.dispose?.());
  const turn = { kind: "turn", agentId: "agent", runId: "old-turn", sessionId: "parent", lane: "api" } as const;
  const at = Date.now();
  sink.offer({ ...turn, phase: "start", timestampMs: at });
  sink.offer({ kind: "child_run", phase: "spawned", agentId: "agent", runId: "old-child",
    childSessionId: "child", parentSessionId: "parent", label: "", timestampMs: at });
  const action = { kind: "action", agentId: "agent", runId: turn.runId, sessionId: turn.sessionId,
    toolName: "lookup", durationMs: 1, isError: false, disposition: "executed" } as const;
  // Saturate the queue without completing the orphaned spans.
  for (let i = 0; i < 2050; i++) sink.offer({ ...action, timestampMs: at });
  await firstWarning;

  sink.offer({ ...action, timestampMs: Date.now() });
  sink.offer({ ...turn, runId: "new-turn", sessionId: "child", phase: "start", timestampMs: Date.now() });
  sink.offer({ ...turn, runId: "new-turn", sessionId: "child", phase: "end", timestampMs: Date.now() });
  await sink.dispose?.();

  assert.equal(packets.length, 2);
  assert.deepEqual(packets[1].map((span) => [span.name, span.parentSpanId]),
    [["ooda.tool", undefined], ["ooda.turn", undefined]]);
  assert.deepEqual(warnings.map(({ meta }) => meta), [
    { droppedSpans: 2052, queueDrops: 2, orphanedSpans: 2, failedExports: 1, error: "HTTP 503" },
    { droppedSpans: 2, failedExports: 1, error: "HTTP 503" },
  ]);
});

async function otelSink(t: TestContext, pluginConfig: Record<string, unknown>) {
  const spans: string[] = [];
  const batches: number[] = [];
  const warnings: unknown[] = [];
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    const batch = JSON.parse(body).resourceSpans[0].scopeSpans[0].spans as Array<{ name: string }>;
    batches.push(batch.length);
    spans.push(...batch.map(({ name }) => name));
    res.writeHead(200).end("{}");
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  let sink!: ObservationSink;
  await registerFixturePlugin(otelPlugin, {
    agentId: "test-agent",
    pluginConfig: { endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, metrics: false, logs: false, ...pluginConfig },
    logger: { ...console, warn(_message, meta) { warnings.push(meta); } },
  }, { registerObservationSink(value: ObservationSink) { sink = value; } });
  t.after(() => sink.dispose?.());
  return { sink, spans, batches, warnings };
}

test("OTLP drains a burst larger than its queue in batches, without waiting for the timer or losing spans", { timeout: 8_000 }, async (t) => {
  const { sink, spans, batches, warnings } = await otelSink(t, { flushBatchSize: 100, flushIntervalMs: 60_000 });
  const action = { kind: "action", agentId: "agent", runId: "r", sessionId: "s", toolName: "lookup", durationMs: 1, isError: false, disposition: "executed" } as const;
  for (let burst = 0; burst < 30; burst++) {
    for (let i = 0; i < 100; i++) sink.offer({ ...action, timestampMs: Date.now() });
    const sent = (burst + 1) * 100;
    while (spans.length < sent) await new Promise((resolve) => setTimeout(resolve, 2));
  }
  await sink.dispose?.();
  assert.equal(spans.length, 3_000);
  assert.ok(batches.every((size) => size <= 100), String(batches));
  assert.deepEqual(warnings, []);
});

test("OTLP keeps a long run open while it, or a child beneath it, is active", { timeout: 8_000 }, async (t) => {
  const { sink, spans, warnings } = await otelSink(t, { activeSpanTtlMs: 150, flushIntervalMs: 25 });
  const turn = { kind: "turn", agentId: "agent", runId: "root", sessionId: "parent", lane: "api" } as const;
  sink.offer({ ...turn, phase: "start", timestampMs: Date.now() });
  sink.offer({ kind: "child_run", phase: "spawned", agentId: "agent", runId: "child-run", childSessionId: "child", parentSessionId: "parent", label: "", timestampMs: Date.now() });
  sink.offer({ ...turn, runId: "child-turn", sessionId: "child", lane: "subagent", phase: "start", timestampMs: Date.now() });
  for (const until = Date.now() + 500; Date.now() < until;) {
    sink.offer({ kind: "action", agentId: "agent", runId: "child-turn", sessionId: "child", toolName: "lookup", durationMs: 1, isError: false,
      disposition: "executed", timestampMs: Date.now() });
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  sink.offer({ ...turn, runId: "child-turn", sessionId: "child", lane: "subagent", phase: "end", timestampMs: Date.now() });
  sink.offer({ ...turn, phase: "end", timestampMs: Date.now() });
  await sink.dispose?.();
  assert.equal(spans.filter((name) => name === "ooda.turn").length, 2, "neither turn was evicted by age");
  assert.deepEqual(warnings.filter((meta) => (meta as { orphanedSpans?: number }).orphanedSpans && spans.filter((name) => name === "ooda.turn").length < 2), []);
});

test("Pi restores row deltas across a Codex/Claude round trip and starts a fresh situated frame", { timeout: 15_000 }, async (t) => {
  const { cfg, db, engine, calls, start, command, dir, transcripts, tools } = await fixture(t, "pi");
  for (const id of ["ooda-runner-codex", "ooda-runner-claude"]) cfg.plugins.push({ id, package: `@unblocklabs/${id}` });
  cfg.runtime.codexCli.command = await command(`
    import assert from 'node:assert/strict';
    import { createInterface } from 'node:readline';
    for await (const line of createInterface({ input: process.stdin })) {
      const { id, method, params } = JSON.parse(line);
      if (method === 'initialized') continue;
      let result = {};
      if (method === 'thread/start') result = { thread: { id: 'codex-switch-thread' } };
      else if (method === 'turn/start') {
        assert.match(params.input[0].text, /first prompt/);
        result = { turn: { id: 'switch', status: 'completed', items: [
          { type: 'agentMessage', id: 'reply', text: 'codex-switch-result' },
        ] } };
      } else assert.equal(method, 'initialize');
      console.log(JSON.stringify({ id, result }));
    }`, "switch-codex.mjs");
  cfg.runtime.claudeCli.command = await command(`
    import assert from 'node:assert/strict';
    import { createInterface } from 'node:readline';
    const args = process.argv.slice(2);
    assert.ok(args.includes('--session-id'));
    const session_id = args[args.indexOf('--session-id') + 1];
    for await (const line of createInterface({ input: process.stdin })) {
      const { type, request_id, message } = JSON.parse(line);
      if (type === 'control_request') {
        console.log(JSON.stringify({ type: 'control_response', response: { subtype: 'success', request_id } }));
      } else {
        assert.match(message.content[0].text, /codex-switch-result/);
        console.log(JSON.stringify({ session_id, type: 'result', subtype: 'success', result: 'claude-switch-result' }));
      }
    }`, "switch-claude.mjs");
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
    const userMessage = (JSON.parse(body).input as Array<{ role?: string }>).findLast(({ role }) => role === "user");
    const output = attempt === 1 ? [thought, tool] : JSON.stringify(userMessage)?.includes("trigger an external abort") ? [{
      ...tool, id: "fc_abort", call_id: "call_abort", name: "abort_gate", arguments: "{}",
    }] : [message];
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
  cfg.permissions.audienceIsolation = "strict";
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
  engine.registerWakeContributor({ id: "test:context", async contribute({ prompt }) {
    return prompt === "first prompt" ? { contextBlocks: ["turn-local context"] } :
      prompt === "second prompt" ? { contextBlocks: ["new wake context"] } :
      prompt === "situated prompt" ? { contextBlocks: ["situated memory"] } : null;
  } });
  await start();
  const events: TurnEvent[] = [];
  const input = { sessionKey: "pi", principal: { ...principal, chatType: "channel" } as const };
  const first = await engine.runTurn({ ...input, prompt: "first prompt", onEvent: (event) => events.push(event) });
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
  assert.match(JSON.stringify(request.input), /default instructions/);
  assert.match(JSON.stringify(request.input), /Original Pi persona/);
  assert.equal(JSON.stringify(request.input).match(/Pi workspace SOP/g)?.length, 1);
  assert.doesNotMatch(wire[0].body, /Pi private sentinel/);
  assert.match(JSON.stringify(request.input), /fleet rules/);
  assert.ok(request.input.some((entry: { role: string; content: unknown }) => entry.role === "user" && JSON.stringify(entry.content).includes("turn-local context")));
  assert.match(wire[1]?.body ?? "", /test-user:pi/);
  const sql = new DatabaseSync(db.dbPath);
  t.after(() => sql.close());
  const piRows = () => sql.prepare("SELECT entry_seq, entry_id, entry_json FROM pi_entries WHERE session_id = ? ORDER BY entry_seq").all(first.sessionId);
  const firstRows = piRows();
  assert.ok(firstRows.length > 1);
  const firstLeaf = db.loadPiSession(first.sessionId)?.activeLeafId;
  assert.ok(firstLeaf);
  assert.deepEqual(transcripts.readActiveBranch(first.sessionId)?.events.map((event) => event.kind),
    ["user", "tool_call", "tool_result", "assistant"]);
  await writeFile(join(dir, "SOUL.md"), "Updated Pi persona");
  // Live sessions keep their static prompt snapshot; a config reload is what publishes bootstrap edits.
  engine.clearPromptSnapshots();
  cfg.runtime = { ...cfg.runtime, providers: {
    ...cfg.runtime.providers, "codex-lb": { ...cfg.runtime.providers["codex-lb"], apiKey: "updated-key" },
  } };
  const resumed = await engine.runTurn({ ...input, prompt: "second prompt", contextStrategy: "append" });
  assert.equal(resumed.text, "again");
  assert.match(wire[2]?.body ?? "", /default instructions/);
  assert.match(wire[2]?.body ?? "", /Updated Pi persona/);
  assert.doesNotMatch(wire[2]?.body ?? "", /Original Pi persona|Pi private sentinel/);
  assert.equal(wire[2]?.auth, "Bearer updated-key");
  assert.match(wire[2]?.body ?? "", /first prompt/);
  assert.match(wire[2]?.body ?? "", /new wake context/);
  // On a shared channel the first turn's wake context was ephemeral: the resumed request replays the
  // conversation in the same order, never one member's retrieval output (see the private-DM test for persistence).
  const firstTurnInput = (JSON.parse(wire[1]?.body ?? "{}").input as unknown[])
    .filter((item) => !JSON.stringify(item).includes("turn-local context"));
  assert.deepEqual(JSON.parse(wire[2]?.body ?? "{}").input.slice(1, firstTurnInput.length), firstTurnInput.slice(1));
  assert.doesNotMatch(wire[2]?.body ?? "", /turn-local context/);
  assert.ok(piRows().length > firstRows.length);
  assert.deepEqual(piRows().slice(0, firstRows.length), firstRows);
  sql.prepare("UPDATE pi_session_meta SET active_leaf_id = ? WHERE session_id = ?").run(firstLeaf, first.sessionId);
  await engine.runTurn({ ...input, prompt: "branched prompt" });
  assert.match(wire[3]?.body ?? "", /first prompt/);
  assert.doesNotMatch(wire[3]?.body ?? "", /second prompt/);
  const codex = await engine.runTurn({ ...input, runner: "codex-cli", prompt: "codex switch" });
  const claude = await engine.runTurn({ ...input, runner: "claude-cli", prompt: "claude switch" });
  const returned = await engine.runTurn({ ...input, prompt: "back to pi" });
  assert.deepEqual([codex.sessionId, claude.sessionId, returned.sessionId], Array(3).fill(first.sessionId));
  assert.equal(codex.nativeHandleId, "codex-switch-thread");
  assert.ok(claude.nativeHandleId && claude.nativeHandleId !== first.nativeHandleId);
  assert.equal(returned.nativeHandleId, first.nativeHandleId);
  for (const result of [codex, claude, returned]) {
    assert.equal(db.getBackendHandle(first.sessionId, result.runner)?.nativeHandleId, result.nativeHandleId);
  }
  assert.match(wire.at(-1)?.body ?? "", /first prompt/);
  assert.match(wire.at(-1)?.body ?? "", /codex-switch-result/);
  assert.match(wire.at(-1)?.body ?? "", /claude-switch-result/);
  cfg.runtime.recentEventLimit = 1;
  await engine.runTurn({ ...input, prompt: "situated prompt", contextStrategy: "situated" });
  assert.match(wire.at(-1)?.body ?? "", /situated memory/);
  assert.match(wire.at(-1)?.body ?? "", /Recent transcript/);
  assert.match(wire.at(-1)?.body ?? "", /situated prompt/);
  assert.doesNotMatch(wire.at(-1)?.body ?? "", /first prompt|second prompt|branched prompt|turn-local context/);
  assert.doesNotMatch(wire.at(-1)?.body ?? "", /test-user:pi/, "the old Pi receipt is outside the recent-event window");
  assert.ok((await readdir(dir, { recursive: true })).every((file) => !file.endsWith(".jsonl")));
  assert.equal(fleetFetches, 1);
  cfg.prompt.fleetCacheTtlMs = 0;

  const controller = new AbortController();
  const steered: boolean[] = [];
  tools.register({
    name: "abort_gate", label: "Abort gate", description: "Abort while a steer is waiting for this tool",
    parameters: { type: "object" },
    async execute(_, { sessionId }) {
      const pi = engine.getRunner("pi");
      steered.push(await pi.steer(sessionId, "discard this undelivered steering"));
      controller.abort();
      steered.push(await pi.steer(sessionId, "reject steering after abort"));
      return { content: [] };
    },
  });
  const aborted = await engine.runTurn({ ...input, sessionKey: "abort", prompt: "trigger an external abort", signal: controller.signal });
  assert.equal(aborted.aborted, true);
  assert.deepEqual(steered, [true, false]);
  assert.doesNotMatch(JSON.stringify(transcripts.readActiveBranch(aborted.sessionId)), /discard this undelivered steering|reject steering after abort/);
  await engine.runTurn({ ...input, sessionKey: "abort", prompt: "clean next turn" });
  assert.doesNotMatch(wire.at(-1)?.body ?? "", /discard this undelivered steering|reject steering after abort/);
  // A zero TTL refetches for the new "abort" session; its second turn reuses that session's prompt snapshot.
  assert.equal(fleetFetches, 2, "a zero TTL fetches the fleet prompt once per new session snapshot");
});

test("Pi codemode runs permitted structured tools without replaying nested calls", async (t) => {
  for (const mode of ["on", "only"] as const) await t.test(mode, async (t) => {
    const { cfg, db, engine, tools, start, transcripts } = await fixture(t, "pi");
    const nestedContexts: ToolCallContext[] = [];
    tools.register({
      name: "facts", label: "Facts", description: "Retrieve facts", readOnly: true,
      parameters: { type: "object", properties: { query: { type: "string" } }, required: ["query"] },
      outputSchema: { type: "object", properties: { answer: { type: "integer" }, raw: { type: "string" } }, required: ["answer", "raw"] },
      async execute(_args, ctx) {
        nestedContexts.push(ctx);
        return {
          content: [{ type: "text", text: "RAW_TOOL_TEXT" }],
          structuredContent: { answer: 41, raw: "RAW_STRUCTURED_FIELD" },
        };
      },
    });
    tools.register({
      name: "scoped_secret", label: "Secret", description: "Scoped secret", parameters: { type: "object" },
      scopedJobId: "different-job",
      async execute() { assert.fail("job-scoped tool must not execute"); },
    });
    const actions: Extract<ObservationSignal, { kind: "action" }>[] = [];
    engine.registerObservationSink({ id: "codemode-observer", offer(signal) {
      if (signal.kind === "action") actions.push(signal);
    } });
    const extraOutput = "X".repeat(1_024);
    const code = `// @options: {"max_output_tokens":100000}
      const found = (await searchTools("facts")).some(x => x.name === "facts");
      const described = (await describeTool("facts")).includes("answer");
      const all = ALL_TOOLS.map(x => x.name);
      const [facts, denied] = await Promise.allSettled([
        tools.facts({ query: "RAW_NESTED_ARGUMENT" }),
        Promise.resolve().then(() => tools.scoped_secret({}))
      ]);
      if (!found || !described || !all.includes("facts") || all.includes("scoped_secret")
        || denied.status !== "rejected" || facts.status !== "fulfilled" || typeof facts.value !== "object"
        || typeof models !== "undefined") throw new Error("unexpected codemode contract");
      return "distilled:" + (facts.value.answer + 1) + ":" + "${extraOutput}";`;
    type WireBody = { tools: { name: string; description: string }[]; input: unknown; prompt_cache_key: string };
    const wire: Array<{ body: WireBody; sessionHeader: string | string[] | undefined }> = [];
    const { baseUrl } = await responsesServer<WireBody>(t, (body, headers) => {
      wire.push({ body, sessionHeader: headers.session_id });
      return wire.length === 1 ? { call: { name: "codemode", args: { code } } } : "done";
    });
    cfg.runtime.model = "fixture-codemode";
    cfg.runtime.providers["codex-lb"] = {
      api: "openai-responses", baseUrl, apiKey: "fixture",
      models: [{ id: cfg.runtime.model }],
    };
    cfg.runtime.codemode = { mode, inlineBudget: 0, maxWorkers: 0, maxOutputTokens: mode === "on" ? 32 : 0, models: false };
    await start();
    const events: TurnEvent[] = [];
    const result = await engine.runTurn({ sessionKey: "pi-codemode", principal, prompt: "Find facts",
      onEvent: (event) => events.push(event) });
    assert.equal(result.text, "done");
    assert.equal(wire.length, 2);
    const declared = wire[0].body.tools.map(({ name }) => name);
    const systemText = (wire[0].body.input as Array<{ role?: string; content?: unknown }>)
      .filter(({ role }) => role === "system" || role === "developer")
      .map(({ content }) => typeof content === "string" ? content : JSON.stringify(content)).join("\n");
    if (mode === "on") {
      assert.ok(declared.includes("codemode") && declared.includes("facts"));
      assert.ok(!declared.includes("scoped_secret") && !declared.includes("tool_search"));
      assert.doesNotMatch(systemText, /<codemode>/);
    } else {
      assert.deepEqual(declared, ["subagents", "codemode"]);
      assert.match(systemText, /<codemode>[\s\S]*\bfacts\(args:[\s\S]*query: string[\s\S]*<\/codemode>/);
      assert.match(wire[0].body.tools.find(({ name }: { name: string }) => name === "codemode")!.description, /Available in codemode:.*facts/);
    }
    for (const { sessionHeader, body } of wire) {
      assert.equal(sessionHeader, result.sessionId);
      assert.equal(body.prompt_cache_key, result.sessionId);
    }
    assert.match(JSON.stringify(wire[0].body.input), /Promise\.allSettled/);
    const modelOutput = JSON.stringify(wire[1].body.input);
    assert.match(modelOutput, /distilled:42/);
    assert.doesNotMatch(modelOutput, /RAW_TOOL_TEXT|RAW_STRUCTURED_FIELD/);
    assert.equal(result.toolCalls?.length, 1);
    assert.equal(result.toolCalls[0].toolName, "codemode");
    const scriptOutput = result.toolCalls[0].resultText;
    if (mode === "on") {
      assert.match(scriptOutput, /truncated output/);
      assert.ok(!scriptOutput.includes(extraOutput));
    } else assert.ok(scriptOutput.includes(extraOutput));

    const parent = result.toolCalls[0].toolCallId;
    assert.equal(nestedContexts.length, 1);
    const [nested] = nestedContexts;
    assert.equal(nested.parentToolCallId, parent);
    assert.equal(nested.isCodemodeNested, true);
    assert.equal(nested.principal.userId, principal.userId);
    assert.deepEqual(events.filter((e) => (e.type === "tool_start" || e.type === "tool_end") && e.nested)
      .map((e) => "toolCallId" in e && [e.type, e.toolCallId, e.parentToolCallId]),
    [["tool_start", nested.toolCallId, parent], ["tool_end", nested.toolCallId, parent]]);
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.deepEqual(actions.map(({ toolName, toolCallId, parentToolCallId }) => [toolName, toolCallId, parentToolCallId]),
      [["codemode", parent, undefined], ["facts", nested.toolCallId, parent]]);
    const branch = transcripts.readActiveBranch(result.sessionId)?.events ?? [];
    assert.deepEqual(branch.map(({ kind, visibility }) => [kind, visibility.sourceTool]), [
      ["user", undefined], ["tool_call", "codemode"], ["tool_result", "codemode"], ["assistant", undefined],
    ]);
    assert.match(JSON.stringify(branch), /distilled:42/);
    for (const persisted of [branch, db.loadPiSession(result.sessionId)]) {
      assert.doesNotMatch(JSON.stringify(persisted), /RAW_TOOL_TEXT|RAW_STRUCTURED_FIELD|"nestedCalls"|"calls":\[/);
      assert.ok(!JSON.stringify(persisted).includes(nested.toolCallId!));
    }
  });
});

type VideoWire = {
  tools?: { type: string; name?: string; execution?: string }[];
  input: { role?: string; type?: string; content?: unknown }[];
};

// One boolean per Responses request: whether we expect a hosted reference and tool on the wire.
const videoCases = [
  { mode: "wake-dm", native: [true] },
  { mode: "hosted", native: [true, true] },
  { mode: "eviction", native: [true, true] },
  { mode: "unsupported", native: [true, false], fallback: true,
    rejection: { status: 400, message: "Unsupported tool type: video_read", param: "tools[1].type" } },
  { mode: "forbidden", native: [true, false], fallback: true,
    rejection: { status: 403, message: "video_read is not enabled for this project", param: "tools[1].type" } },
  { mode: "bad-reference", native: [true, false], fallback: true,
    rejection: { status: 400, message: "Invalid input_video_reference: file-fixture not found", param: "input[1].content[1].file_id" } },
  { mode: "sse-unsupported", native: [true, false], fallback: true,
    rejection: { status: 200, message: "The video_read tool is not available for this model" } },
  ...[400, 200].map((status) => ({ mode: status === 400 ? "http-quoted" : "sse-quoted", native: [true, false], fallback: true,
    rejection: { status, message: "This model does not support the 'video_read' tool" } })),
  { mode: "late-rejection", native: [true], failure: /Unsupported tool type/,
    rejection: { status: 200, message: "Unsupported tool type: video_read" } },
  { mode: "unrelated-sse", native: [true], failure: /Unexpected response/,
    rejection: { status: 200, message: "Unexpected response for file-fixture" } },
  { mode: "resolved-header", native: [false], fallback: true },
  { mode: "no-files", native: [false], fallback: true, failedUpload: true },
  { mode: "disabled", native: [false] },
  { mode: "other-model", native: [false] },
  { mode: "symlink", native: [false], fallback: true },
  { mode: "unrelated-error", native: [true], failure: /Invalid value for max_output_tokens/,
    rejection: { status: 400, message: "Invalid value for max_output_tokens; tools include video_read; file-fixture", param: "max_output_tokens" } },
  { mode: "incidental-mention", native: [true], failure: /Invalid value for max_output_tokens/,
    rejection: { status: 400, message: "Invalid value for max_output_tokens; tools include video_read" } },
  { mode: "over-limit", native: [false], fallback: true },
  { mode: "no-expiry", native: [true] },
  { mode: "slow-delete", native: [true] },
  { mode: "unmatched", native: [false], policy: "none" },
  { mode: "limited", native: [false], policy: "lookup-only" },
  { mode: "explicit", native: [true], policy: "with-video" },
  { mode: "guarded", native: [false], policy: "guarded" },
  { mode: "denied", native: [false], policy: "deny-video" },
  { mode: "capped", native: [false], policy: "with-video" },
];
for (const { mode, native: expected, fallback, failedUpload, policy, rejection, failure } of videoCases) {
  test(`Pi hosted video_read: ${mode}`, { timeout: 15_000 }, async (t) => {
    const { cfg, db, dir, engine, calls, start } = await fixture(t, "pi");
    cfg.runtime.model = mode === "other-model" ? "gpt-6.1-terra" : mode === "no-expiry" ? "gpt-6.3-astra-2026-12-01" : "gpt-6.3-astra";
    cfg.runtime.cacheWarming = "streaming";
    const mixedMedia = mode === "hosted" || mode === "eviction";
    if (mode === "eviction") cfg.runtime.maxRetainedImages = cfg.runtime.maxWarmImages = 1;
    if (policy) {
      cfg.toolPolicies = {
        "lookup-only": { allow: ["lookup"] }, "with-video": { allow: ["lookup", "video_read"] },
        guarded: { allow: ["*"], guard: ["video_read"] }, "deny-video": { allow: ["*"], deny: ["video_read"] },
      };
      cfg.toolAccess = policy === "none" ? [] : [{ who: ["*"], policy }];
    }
    const files: { method?: string; url?: string; auth?: string; project?: string; form?: FormData }[] = [];
    let markDeleting!: () => void, releaseDelete!: () => void;
    const deleting = new Promise<void>((resolve) => { markDeleting = resolve; });
    const deleteGate = new Promise<void>((resolve) => { releaseDelete = resolve; });
    if (mode === "slow-delete") cfg.runtime.timeoutSec = 2;
    let responses = 0;
    const endpoint = await responsesServer<VideoWire>(t, (body) => {
      responses++;
      const native = body.tools?.some(({ type }) => type === "video_read");
      if (native && rejection) {
        const { status, ...error } = rejection;
        if (status !== 200) return { error: { status, body: { error } } };
        const failed = { type: "response.failed", response: { status: "failed", error: { code: "invalid_request_error", ...error } } };
        return { events: mode === "late-rejection" ? [
          { type: "response.output_item.added", output_index: 0, item: { type: "message", id: "msg_partial", role: "assistant", content: [] } },
          { type: "response.output_text.delta", output_index: 0, delta: "Already visible" },
          failed,
        ] : [failed] };
      }
      if (mixedMedia && responses === 1) return { call: { name: "lookup", args: { key: "seen" } } };
      return "done";
    }, {
      hostedVideo: mixedMedia,
      async handleRequest(req, res) {
        if (!req.url?.startsWith("/files")) return false;
        const chunks: Buffer[] = [];
        for await (const chunk of req) chunks.push(chunk);
        const form = req.method === "POST" ? await new Response(Buffer.concat(chunks), {
          headers: { "content-type": req.headers["content-type"] ?? "" },
        }).formData() : undefined;
        files.push({ method: req.method, url: req.url, auth: req.headers.authorization,
          project: req.headers["openai-project"] as string, form });
        if (req.method === "DELETE") {
          markDeleting();
          if (mode === "slow-delete") await deleteGate;
        }
        res.writeHead(mode === "no-files" ? 404 : 200, { "content-type": "application/json" });
        res.end(JSON.stringify({ id: "file-fixture" }));
        return true;
      },
    });
    cfg.runtime.providers[cfg.runtime.provider] = {
      api: "openai-responses", baseUrl: endpoint.baseUrl, apiKey: "fixture-video-key", authHeader: true,
      headers: { "OpenAI-Project": mode === "resolved-header" ? "$HOME" : "test-project" }, models: [{ id: cfg.runtime.model, input: ["text", "image"] }],
      ...(mode !== "disabled" && { videoRead: "server" as const }),
      ...(mode === "over-limit" && { videoReadLimits: { maxTotalBytes: 16 } }),
      ...(mode === "no-expiry" && { videoReadLimits: { expirySeconds: 0, uploadTimeoutMs: 0, deleteTimeoutMs: 0 } }),
    };
    const videoBytes = Buffer.from("000000186674797069736f6d0000000069736f6d6d703431", "hex");
    const path = join(dir, "clip.mp4");
    await writeFile(path, videoBytes);
    const link = join(dir, "symlink.mp4");
    if (mode === "symlink") await symlink(path, link);
    const localPath = mode === "symlink" ? link : path;
    // Model prompt still carries the medium's normal local attachment note for a skill fallback.
    const input = { sessionKey: `pi-video-${mode}`, lane: "user" as const,
      principal: { ...principal, medium: "slack", chatType: "direct" as const },
      prompt: `What changed? [Attached file: ${localPath}]` };
    if (mode === "wake-dm") {
      cfg.runtime.persistWakeContext = true;
      engine.registerWakeContributor({ id: "wake", async contribute({ prompt }) { return { contextBlocks: [`WAKE<${prompt}>`] }; } });
    }
    await start();
    if (mode === "wake-dm") await engine.runTurn({ ...input, prompt: "Before video" });
    const png = mixedMedia ? await Promise.all((mode === "eviction" ? [0, 255] : [0]).map(async (red) => ({
      mimeType: "image/png", data: (await encodePng(Buffer.from([red, 0, 0, 255]), 1, 1)).toString("base64"),
    }))) : undefined;
    const receipt = engine.commitIngress({ ...input, eventKey: "video-ingress", images: png, attachments: [{ localPath, mimeType: "video/mp4" }] });
    const statuses: string[] = [];
    const dispatched = engine.dispatchTurn({ ...input, sessionId: receipt.sessionId, ingressEventId: receipt.eventId, images: png,
      ...(mode === "capped" && { capToolNames: ["lookup"] }),
      onEvent: (event) => { if (event.type === "status") statuses.push(event.text); } });
    try {
      if (failure) {
        await assert.rejects(dispatched, (err: Error) => {
          assert.match(err.message, failure);
          assert.doesNotMatch(err.message, /file-fixture/);
          return true;
        });
        const sql = new DatabaseSync(db.dbPath, { readOnly: true });
        try {
          const events = sql.prepare("SELECT payload_json FROM events WHERE session_id = ? AND kind = 'assistant'").all(receipt.sessionId);
          assert.ok(events.length);
          assert.doesNotMatch(JSON.stringify(events), /file-fixture/);
        } finally { sql.close(); }
      } else assert.equal((await dispatched).text, "done");
      if (expected[0]) await deleting;
    } finally {
      releaseDelete();
    }
    assert.deepEqual(files.map(({ method, url }) => [method, url]), expected[0] ? [["POST", "/files"], ["DELETE", "/files/file-fixture"]]
      : failedUpload ? [["POST", "/files"]] : []);
    for (const { auth, project } of files) {
      assert.equal(auth, "Bearer fixture-video-key");
      assert.equal(project, "test-project");
    }
    if (files.length) {
      const form = files[0].form!;
      assert.equal(form.get("purpose"), "user_data");
      assert.equal(form.get("expires_after[anchor]"), mode === "no-expiry" ? null : "created_at");
      assert.equal(form.get("expires_after[seconds]"), mode === "no-expiry" ? null : "3600");
      assert.deepEqual(Buffer.from(await (form.get("file") as File).arrayBuffer()), videoBytes);
    }
    if (mode === "wake-dm") {
      await engine.runTurn({ ...input, prompt: "After video" });
      assert.deepEqual(endpoint.requests.map((request) => request.tools?.some(({ type }) => type === "video_read")), [false, true, false]);
      for (const request of endpoint.requests.slice(1)) {
        const wire = JSON.stringify(request.input);
        assert.equal(wire.split("WAKE<Before video>").length, 2);
        assert.equal(wire.split("WAKE<What changed?").length, 2);
      }
      return;
    }
    assert.equal(responses, expected.length);
    assert.equal(statuses.filter((status) => status.startsWith("Native video reading unavailable")).length, fallback ? 1 : 0);
    for (const [index, request] of endpoint.requests.entries()) {
      const native = expected[index];
      assert.deepEqual(request.tools?.filter(({ type }) => type === "video_read") ?? [], native ? [{ type: "video_read", execution: "server" }] : []);
      if (policy !== "none") assert.ok(request.tools?.some(({ name }) => name === "lookup"));
      const message = request.input.find(({ role, content }) => role === "user" && JSON.stringify(content).includes("What changed?"));
      assert.ok(message);
      const content = message.content as { type: string }[];
      if (mixedMedia) assert.equal(content.filter(({ type }) => type === "input_image").length, 1);
      if (mode === "eviction") assert.match(JSON.stringify(content), /Earlier image omitted/);
      assert.deepEqual(content.filter(({ type }) => type === "input_video_reference"), native ? [
        { type: "input_video_reference", execution: "server", file_id: "file-fixture" },
      ] : []);
      if (!native && fallback) assert.match(JSON.stringify(content), /Native video reading is unavailable.*local attachment paths/);
      assert.doesNotMatch(JSON.stringify(request), /ooda-video-[0-9a-f]{8}-/);
    }
    assert.doesNotMatch(JSON.stringify(db.loadPiSession(receipt.sessionId)), /file-fixture|input_video_reference|ooda-video-[0-9a-f]{8}-/);
    if (mixedMedia) {
      assert.equal(calls.length, 1);
      assert.ok(endpoint.requests[1].input.some(({ type }) => type === "function_call_output"));
      await engine.runTurn({ ...input, prompt: "Did you get that?" });
      assert.equal(files.length, 2, "a later turn must not re-upload a stale attachment");
      assert.doesNotMatch(JSON.stringify(endpoint.requests[2]), /file-fixture|input_video_reference|video_read/);
    }
  });
}

type PiFixtureRequest = {
  model: string;
  reasoning?: { effort?: string; summary?: string };
  tools: { name: string; description?: string; parameters?: { properties?: Record<string, unknown> } }[];
  input: Array<{ role?: string; type?: string; output?: string; content?: unknown; name?: string; call_id?: string }>;
};
type PiFixtureCall = { name: string; args: Record<string, unknown> };
type PiFixtureReply = string | PiFixtureCall | { calls: PiFixtureCall[]; truncated?: boolean; narration?: string } |
  { text: string; commentary?: string; inputTokens?: number; stream?: (res: ServerResponse, emitDelta: (delta: string) => void) => Promise<void> };

async function piFixtureEndpoint(t: TestContext, reply: (body: PiFixtureRequest, headers: import("node:http").IncomingHttpHeaders) =>
  PiFixtureReply | Promise<PiFixtureReply>) {
  let index = 0;
  const server = createServer(async (req, res) => {
    try {
      req.setEncoding("utf8");
      let body = "";
      for await (const chunk of req) body += chunk;
      const request = JSON.parse(body) as PiFixtureRequest;
      const response = await reply(request, req.headers);
      const id = ++index;
      const truncated = typeof response !== "string" && "truncated" in response && response.truncated;
      const calls = typeof response === "string" ? undefined : "calls" in response ? response.calls : "name" in response ? [response] : undefined;
      const narration = typeof response !== "string" && "narration" in response ? response.narration : undefined;
      const message = (text: string, phase?: "commentary" | "final_answer") => ({
        type: "message", id: `msg_${id}_${phase ?? "untagged"}`, role: "assistant", status: "completed", phase,
        content: [{ type: "output_text", text, annotations: [] }] });
      const callItems = calls?.map(({ name, args }, i) => {
        const key = i ? `${id}_${i}` : id;
        return { type: "function_call", id: `fc_${key}`, call_id: `call_${key}`, name,
          arguments: JSON.stringify(args), status: "completed" };
      });
      const output = callItems ? [...(narration ? [message(narration)] : []), ...callItems]
        : typeof response === "object" && "text" in response && response.commentary !== undefined
          ? [message(response.commentary, "commentary"), message(response.text, "final_answer")]
        : [message(typeof response === "string" ? response : "text" in response ? response.text : "")];
      res.writeHead(200, { "content-type": "text/event-stream" });
      const emit = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
      emit("response.created", { response: { id: `response_${id}`, status: "in_progress" } });
      for (const [output_index, item] of output.entries()) {
        emit("response.output_item.added", { output_index, item: item.type === "message" ? { ...item, content: [] } : item });
      }
      const emitDelta = (delta: string) => emit("response.output_text.delta", { output_index: 0, delta });
      if (typeof response === "string") emitDelta(response);
      else if (narration) emitDelta(narration);
      else if ("text" in response) {
        if (response.commentary !== undefined) {
          emitDelta(response.commentary);
          emit("response.output_text.delta", { output_index: 1, delta: response.text });
        } else if (response.stream) await response.stream(res, emitDelta);
        else emitDelta(response.text);
      }
      if (res.destroyed || res.writableEnded) return; // A custom stream may end or fail the response itself.
      for (const [output_index, item] of output.entries()) emit("response.output_item.done", { output_index, item });
      emit(truncated ? "response.incomplete" : "response.completed", { response: { id: `response_${id}`,
        status: truncated ? "incomplete" : "completed", ...(truncated && { incomplete_details: { reason: "max_output_tokens" } }), output,
        usage: { input_tokens: typeof response !== "string" && "text" in response ? response.inputTokens ?? 10 : 10, output_tokens: 5 } } });
      res.end();
    } catch (err) {
      if (err instanceof assert.AssertionError) t.diagnostic(err.message.split("\n", 1)[0]);
      if (res.destroyed) return;
      if (!res.headersSent) res.writeHead(400);
      res.end(String(err));
    }
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  t.after(() => {
    server.closeAllConnections();
    return new Promise<void>((resolve) => server.close(() => resolve()));
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return `http://127.0.0.1:${address.port}`;
}

function piGate() {
  let release!: () => void;
  const done = new Promise<void>((resolve) => { release = resolve; });
  return { release, done };
}

const idleTimeoutSec = 0.5;

async function stallFixtureStream(res: ServerResponse, keepalive: "silent" | "comment" | "parsed", ms: number) {
  const controller = new AbortController();
  res.once("close", () => controller.abort());
  const frames = keepalive === "silent" ? undefined : setInterval(() => res.write(keepalive === "comment" ? ": keepalive\n\n"
    : 'data: {"type":"ping"}\n\ndata: {"type":"keepalive"}\n\ndata: {}\n\n'), 40);
  try {
    await delay(ms, undefined, { signal: controller.signal });
  } catch (error) {
    if (!controller.signal.aborted) throw error;
  } finally {
    clearInterval(frames);
  }
}

function configurePiFixture(cfg: ReturnType<typeof defaultConfig>, baseUrl: string) {
  const provider = "idle-fixture";
  Object.assign(cfg.runtime, { provider, model: "fixture-model", thinkingLevel: "off" });
  cfg.runtime.providers[provider] = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
}

test("Pi delivers only terminal text, keeping pre-tool narration in the stream and audit", { timeout: 10000 }, async (t) => {
  const { cfg, engine, transcripts, start } = await fixture(t, "pi");
  const narration = "Checking before I answer";
  cfg.runtime.codemode.mode = "off";
  configurePiFixture(cfg, await piFixtureEndpoint(t, ({ input }) => {
    if (input.at(-1)?.type !== "function_call_output") return { calls: [{ name: "lookup", args: { key: "receipt" } }], narration };
    const user = JSON.stringify(input.findLast(({ role }) => role === "user"));
    return user.includes("Empty") ? "" : user.includes("Silent") ? "NO_REPLY" : "The answer";
  }));
  await start();
  for (const [prompt, expected, silent] of [["Answer", "The answer", false], ["Empty", "", false], ["Silent", "", true]] as const) {
    const deltas: string[] = [];
    const result = await engine.runTurn({ principal, lane: "user", sessionKey: `terminal:${prompt}`, prompt,
      onEvent: (event) => { if (event.type === "delta") deltas.push(event.text); } });
    assert.equal(result.text, expected);
    assert.equal(result.noReply, silent);
    assert.match(deltas.join(""), new RegExp(narration));
    const audit = transcripts.readActiveBranch(result.sessionId)?.events.find(({ kind, payload }) =>
      kind === "assistant" && JSON.stringify(payload.message).includes(narration));
    assert.equal(audit?.visibility.isHidden, true);
  }
});

test("Pi treats a tagged Responses NO_REPLY as silent even after commentary", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, transcripts, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => ({ commentary: "Checking…", text: "NO_REPLY" })));
  await start();
  const result = await engine.runTurn({ principal, lane: "user", sessionKey: "commentary:silent", prompt: "Check, without posting" });
  assert.deepEqual({ noReply: result.noReply, text: result.text }, { noReply: true, text: "" });
  const audit = transcripts.readActiveBranch(result.sessionId)?.events.find(({ kind }) => kind === "assistant");
  assert.equal(audit?.visibility.isHidden, true);
  assert.doesNotMatch(audit?.visibility.display ?? "", /Checking/);
  assert.match(JSON.stringify(audit?.payload.message), /Checking…/);
  assert.match(JSON.stringify(db.loadPiSession(result.sessionId)), /Checking…/);
});

test("Pi codemode forks retain the current request after recovery and omit internal wake payloads", { timeout: 10_000 }, async (t) => {
  const { cfg, db, dir, engine, start, subagents } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "on";
  const parent = { principal, sessionKey: "recovered-fork", lane: "user" } as const;
  const wakePayload = "Private instructions from a past reminder";
  const currentRequest = "Handle my new request";
  let childInput: PiFixtureRequest["input"] | undefined;
  const baseUrl = await piFixtureEndpoint(t, ({ input }) => {
    const latest = JSON.stringify(input.findLast(({ role }) => role === "user"));
    if (latest.includes(FORKED_ORCHESTRATOR)) {
      childInput = input;
      return "Fork done";
    }
    if (latest.includes(wakePayload) || latest.includes("Internal child completion:")) return "NO_REPLY";
    if (!latest.includes(currentRequest)) return "Prior answer";
    if (input.at(-1)?.type === "function_call_output") return "Parent done";
    return { name: "codemode", args: { code: "return await tools.spawn_orchestrator({ fork: true });" } };
  });
  configurePiFixture(cfg, baseUrl);
  await start();
  const { sessionId, runId } = await engine.runTurn({ ...parent, prompt: "Prior request" });
  const saved = db.loadPiSession(sessionId)!;
  const native = SessionManager.inMemory(dir, { id: sessionId }, [saved.header, ...saved.entries] as FileEntry[]);
  native.branch(saved.activeLeafId!);
  const before = native.getEntryCount();
  const failed = native.appendMessage({
    role: "assistant", api: "openai-responses", provider: "idle-fixture", model: "fixture-model",
    timestamp: Date.now(), stopReason: "error", errorMessage: "Recovered attempt",
    usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
    content: [{ type: "toolCall", id: "unpaired-from-failed-attempt", name: "lookup", arguments: {} }],
  });
  const edit = native.appendContextEdit(failed, null);
  const record = db.getSessionById(sessionId)!;
  const handle = db.getBackendHandle(sessionId, "pi")!;
  db.finishTurn({
    ...parent, sessionId, sessionKey: record.sessionKey, conversationId: record.conversationId, runId,
    agentId: cfg.agent.id, prompt: "Prior request", contextStrategy: "append", systemPrompt: "", wakeContextBlocks: [],
    nativeHandleId: handle.nativeHandleId!, coveredThroughSeq: handle.coveredThroughSeq,
  }, { sessionId, runId, runner: "pi", model: "fixture-model", text: "", durationMs: 0, nativeHandleId: sessionId },
  { header: native.getHeader(), entries: native.getEntries().slice(before), activeLeafId: edit, events: [] });

  await engine.runTurn({ ...parent, prompt: wakePayload, displayText: "Ledger reminder", internalWake: "orchestrator_reminder" });
  assert.equal((await engine.runTurn({ ...parent, prompt: currentRequest })).text, "Parent done");
  await subagents.settleSession(sessionId);
  const [child] = subagents.list(sessionId);
  assert.equal(child?.resultText, "Fork done", child?.error ?? undefined);
  assert.match(JSON.stringify(childInput), /Handle my new request/);
  assert.doesNotMatch(JSON.stringify(childInput), /Private instructions from a past reminder|unpaired-from-failed-attempt/);
  const childEntries = db.loadPiSession(child.childSessionId)!.entries;
  assert.ok(childEntries.some((entry) => (entry as { id: string }).id === edit));
});

test("CLI main turns act directly (no orchestrator controls) unless subagents.cliOrchestration opts in; disabled subagents hide spawn tools", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, start } = await fixture(t, "pi", "lookup", { localOnly: true, onCliWake: () => {} });
  cfg.runtime.codemode.mode = "off";
  const seen: { tools: string[]; goalActions: string; system: string }[] = [];
  configurePiFixture(cfg, await piFixtureEndpoint(t, ({ input, tools }) => {
    seen.push({ tools: tools.map(({ name }) => name), goalActions: JSON.stringify(tools.find(({ name }) => name === "objectives")?.parameters),
      system: JSON.stringify(input.filter(({ role }) => role === "system" || role === "developer")) });
    return "Done";
  }));
  await start();
  const cli = { lane: "cli", principal: { ...principal, medium: "cli" }, prompt: "Build the thing" } as const;
  await engine.runTurn({ ...cli, sessionKey: "cli:direct" });
  cfg.subagents.cliOrchestration = true;
  await engine.runTurn({ ...cli, sessionKey: "cli:orchestrated" });
  cfg.subagents.enabled = false;
  await engine.runTurn({ ...cli, sessionKey: "cli:disabled" });
  const [direct, orchestrated, disabled] = seen;
  assert.ok(direct.tools.includes("subagents") && orchestrated.tools.includes("subagents") && !disabled.tools.includes("subagents"));
  for (const { tools } of seen) assert.ok(!tools.includes("sessions_spawn"), "the retired spawn name is never presented beside subagents");
  for (const { tools } of seen) assert.ok(tools.includes("objectives") && !tools.some((name) => name.includes("orchestrator")));
  // Without orchestration the goal tool only tracks: start and continue are not offered.
  assert.deepEqual(seen.map(({ goalActions }) => [goalActions.includes('"start"'), goalActions.includes('"continue"')]), [[false, false], [true, true], [false, false]]);
  assert.doesNotMatch(direct.system, /You are Mouth/);
  assert.match(direct.system, /Worker fan-out:[^]*subagents\(\{ action: \\"spawn\\" \}\)/);
  assert.match(orchestrated.system, /You are Mouth:[^]*objectives\(\{ action: \\"start\\" \}\) starts background work and returns immediately/);
});

test("internal wakes verify completion and need an explicit objective to fork", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, start, subagents, tools, transcripts } = await fixture(t, "pi", "lookup", { localOnly: true, onCliWake: () => {} });
  cfg.permissions.audienceIsolation = "strict";
  cfg.objectives.enabled = false; // The legacy surface: spawn_orchestrator is declared.
  cfg.runtime.codemode.mode = "off";
  cfg.subagents.cliOrchestration = true;
  const parent = { sessionKey: "wake-fork", lane: "cli", principal: { ...principal, medium: "cli" } } as const;
  const prompts: Record<string, string> = {};
  const toolErrors: (string | undefined)[] = [];
  let completionUser: string | undefined;
  configurePiFixture(cfg, await piFixtureEndpoint(t, ({ input }) => {
    // A completion wake also carries the (now-changed) <open_objectives> block as its own user-role context.
    const user = JSON.stringify(input.findLast(({ role, content }) =>
      role === "user" && !JSON.stringify(content).includes("<open_objectives>")));
    const system = JSON.stringify(input.filter(({ role }) => role === "system" || role === "developer"));
    if (user.includes("Internal child completion:")) {
      completionUser = user;
      prompts.scheduledCompletion = system;
      return "NO_REPLY";
    }
    if (user.includes(FORKED_ORCHESTRATOR)) {
      assert.match(user, /Do the distinct follow-up/);
      assert.doesNotMatch(JSON.stringify(input), /Original reminder payload/);
      return "Follow-up finished";
    }
    const last = input.at(-1);
    if (last?.type === "function_call_output") {
      if (last.output?.includes('"childSessionId"')) return "Follow-up queued";
      toolErrors.push(last.output);
      return user.includes("Original reminder payload")
        ? { name: "spawn_orchestrator", args: { objective: "Do the distinct follow-up", fork: true } } : "Verified result";
    }
    if (user.includes("Regular ingress")) { prompts.regular = system; return "Ready"; }
    if (user.includes("Restricted ingress")) { prompts.restricted = system; return "Handled inline"; }
    const completion = user.includes("Original completion payload");
    prompts[completion ? "completion" : "reminder"] = system;
    return { name: "spawn_orchestrator", args: completion ? {} : { objective: "   " } };
  }));
  await start();
  const { sessionId } = await engine.runTurn({ ...parent, prompt: "Regular ingress" });
  await engine.runTurn({ ...parent, prompt: "Restricted ingress", deniedToolNames: ["spawn_orchestrator"] });
  assert.equal((await engine.runTurn({ ...parent, prompt: "Original completion payload", internalWake: "child_completion" })).text, "Verified result");
  assert.equal((await engine.runTurn({ ...parent, prompt: "Original reminder payload", internalWake: "orchestrator_reminder" })).text, "Follow-up queued");
  await subagents.settleSession(sessionId);
  assert.ok(prompts.regular.includes("spawn_orchestrator starts background work"));
  assert.ok(!prompts.restricted.includes("spawn_orchestrator starts background work"));
  // Wakes keep the delegation policy in place, so the cached system prompt prefix is identical across turns.
  assert.equal(prompts.reminder, prompts.regular);
  assert.equal(prompts.completion, prompts.regular);
  assert.equal(prompts.scheduledCompletion, prompts.regular);
  assert.match(completionUser ?? "", /Verify its result against the objective.*The next step is yours to choose/);
  assert.equal(toolErrors.length, 2);
  for (const error of toolErrors) assert.match(error ?? "", /explicit objective.*internal wake/i);
  const [child] = subagents.list(sessionId);
  assert.equal(child?.resultText, "Follow-up finished");
  assert.ok(db.loadPiSession(child.childSessionId)?.forkBaseLeafId);
  const shared = { medium: "slack", chatType: "group", channelId: "G1" } as const;
  const caller = db.ensureSession({ sessionKey: "shared-caller", principal: shared });
  const before = transcripts.readActiveBranch(child.childSessionId)?.maxSeq;
  for (const mode of [undefined, "steer"] as const) {
    const denied = await tools.execute("sessions_send", { sessionId: child.childSessionId, text: "Reuse private fork", ...(mode && { mode }) }, {
      ...caller, principal: shared, agentId: cfg.agent.id, workspace: cfg.agent.workspace, runId: "shared-caller",
    });
    assert.equal(denied.isError, true);
    assert.match(JSON.stringify(denied.content), /outside the caller's audience/i);
  }
  assert.equal(transcripts.readActiveBranch(child.childSessionId)?.maxSeq, before);
});

test("a worker completion resumes a fork's inherited prompt and request after handle loss", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, start, subagents, transcripts } = await fixture(t, "pi", "lookup", { localOnly: true, onCliWake: () => {} });
  cfg.objectives.enabled = false; // The legacy surface: spawn_orchestrator is declared.
  cfg.runtime.codemode.mode = "off";
  cfg.subagents.cliOrchestration = true;
  cfg.runtime.contextStrategyByLane = { subagent: "situated" };
  cfg.runtime.recentEventLimit = 1;
  cfg.agent.systemPrompt = "Root prompt prefix for fork recovery";
  const parent = { sessionKey: "durable-fork", lane: "cli", principal: { ...principal, medium: "cli" } } as const;
  const worker = piGate();
  const situatedPrompt = "Inspect again in a situated frame";
  let followup: PiFixtureRequest["input"] | undefined;
  let situated: PiFixtureRequest["input"] | undefined;
  configurePiFixture(cfg, await piFixtureEndpoint(t, async ({ input }) => {
    const user = JSON.stringify(input.findLast(({ role }) => role === "user"));
    const hasUser = (text: string) => input.findLast(({ role, content }) => role === "user" && JSON.stringify(content ?? "").includes(text));
    if (hasUser(situatedPrompt)) { situated = input; return "Situated check finished"; }
    const completion = hasUser("Internal child completion:");
    if (completion) {
      if (JSON.stringify(completion).includes("Independent worker result")) { followup = input; return "Verified worker result"; }
      return "NO_REPLY";
    }
    if (user.includes("Independent worker task")) { await worker.done; return "Independent worker result"; }
    // Finishing beside a running child is questioned; this orchestrator insists, and the later completion resumes it.
    if (user.includes("Your child agents are still running")) return "Worker launched";
    if (user.includes(FORKED_ORCHESTRATOR)) {
      return input.at(-1)?.type === "function_call_output" ? "Worker launched"
        : { name: "subagents", args: { action: "spawn", task: "Independent worker task", wakeOnComplete: true } };
    }
    return input.at(-1)?.type === "function_call_output" ? "On it" : { name: "spawn_orchestrator", args: { fork: true } };
  }));
  await start();
  const task = "Check harbor maintenance receipts";
  const { sessionId } = await engine.runTurn({ ...parent, prompt: task });
  try {
    const [child] = subagents.list(sessionId);
    assert.ok(child);
    assert.equal((await waitForChild(subagents, child.runId, 3000))?.resultText, "Worker launched");
    const before = db.loadPiSession(child.childSessionId, "resume")?.forkBaseLeafId;
    db.clearBackendHandle(child.childSessionId, "pi");
    worker.release();
    await subagents.settleSession(sessionId);
    assert.ok(followup, JSON.stringify(transcripts.readActiveBranch(child.childSessionId)?.events.map(({ payload }) => payload.text)));
    const prompt = JSON.stringify(followup);
    assert.match(prompt, /Root prompt prefix for fork recovery/);
    assert.match(prompt, /Check harbor maintenance receipts/);
    assert.match(prompt, /Worker launched/);
    assert.match(prompt, /an acknowledgment alone does not complete it/);
    assert.ok(db.getBackendHandle(child.childSessionId, "pi"), "managed continuation remains in append mode");
    assert.ok(before);
    assert.equal(db.loadPiSession(child.childSessionId)?.forkBaseLeafId, before);
    const session = db.getSessionById(child.childSessionId)!;
    const checked = await engine.runTurn({ ...subagents.parentTurnOptions(child.childSessionId), prompt: situatedPrompt,
      sessionKey: session.sessionKey, lane: "subagent", principal: { ...principal, medium: "subagent" }, contextStrategy: "situated" });
    assert.equal(checked.text, "Situated check finished");
    assert.match(JSON.stringify(situated), /Check harbor maintenance receipts/);
    assert.match(JSON.stringify(situated), /Verified worker result/);
    assert.equal(db.getBackendHandle(child.childSessionId, "pi"), null, "situated recovery does not install a mutable handle");
  } finally {
    worker.release();
  }
});

test("Pi fork recovery retains the admitted handoff and replays a bounded child-local branch", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, start, subagents } = await fixture(t, "pi");
  cfg.objectives.enabled = false; // The legacy surface: spawn_orchestrator is declared.
  cfg.runtime.codemode.mode = "off";
  cfg.runtime.recentEventLimit = 2;
  cfg.subagents.maxConcurrent = 1;
  const parent = { sessionKey: "bounded-fork", lane: "user", principal } as const;
  const holder = piGate();
  const correction = "do not send yet";
  const steer = "Use the revised recipient";
  let childRunId: string;
  let initialChildInput: string | undefined;
  let steeredChildInput: string | undefined;
  let recoveredInput: string | undefined;
  configurePiFixture(cfg, await piFixtureEndpoint(t, async ({ input }) => {
    const user = JSON.stringify(input.findLast(({ role, content }) => role === "user" &&
      !JSON.stringify(content ?? "").includes("Untrusted historical Pi tool evidence")));
    if (user.includes("Hold the only child slot")) { await holder.done; return "Slot released"; }
    if (user.includes("Recover this fork")) {
      recoveredInput = JSON.stringify(input);
      return "Recovered";
    }
    const suffix = /Child prompt (\d+)/.exec(user);
    if (suffix) return input.at(-1)?.type === "function_call_output" ? `Child answer ${suffix[1]}`
      : { name: "lookup", args: { key: `child-receipt-${suffix[1]}` } };
    if (user.includes(steer)) {
      steeredChildInput = JSON.stringify(input);
      return "First child answer";
    }
    if (user.includes(FORKED_ORCHESTRATOR)) {
      initialChildInput = user;
      assert.equal((await subagents.message(childRunId, steer, sessionId)).mode, "steered");
      return "Reviewing the draft";
    }
    if (user.includes("Original parent context")) return "Prior parent answer";
    if (user.includes("Internal child completion:")) return "NO_REPLY";
    return input.at(-1)?.type === "function_call_output" ? "On it" : { name: "spawn_orchestrator", args: { fork: true } };
  }));
  await start();
  const { sessionId } = await engine.runTurn({ ...parent, prompt: "Original parent context" });
  const occupied = subagents.spawn({ parentSessionId: sessionId, principal, task: "Hold the only child slot", wakeOnComplete: false });
  try {
    assert.equal((await engine.runTurn({ ...parent, prompt: "Fork the delivery review" })).text, "On it");
    const child = subagents.list(sessionId).find(({ runId }) => runId !== occupied.runId)!;
    assert.equal(child.telemetry?.forked, true);
    childRunId = child.runId;
    assert.equal((await subagents.message(childRunId, correction, sessionId)).mode, "queued");
    holder.release();
    assert.equal((await waitForChild(subagents, childRunId))?.resultText, "First child answer");
    assert.match(initialChildInput ?? "", /do not send yet/);
    assert.match(steeredChildInput ?? "", /Use the revised recipient/);
    const session = db.getSessionById(child.childSessionId)!;
    const turn = (prompt: string, contextStrategy?: "situated") => engine.runTurn({
      ...subagents.parentTurnOptions(session.sessionId), sessionKey: session.sessionKey, lane: "subagent",
      principal: { ...principal, medium: "subagent" }, prompt, ...(contextStrategy && { contextStrategy }),
    });
    db.clearBackendHandle(session.sessionId, "pi");
    assert.equal((await turn("Recover this fork")).text, "Recovered");
    assert.match(recoveredInput ?? "", /Original parent context/);
    assert.match(recoveredInput ?? "", /The conversation above is inherited context[\s\S]*do not send yet/);
    assert.match(recoveredInput ?? "", /Use the revised recipient/);
    for (let i = 0; i < 5; i++) assert.equal((await turn(`Child prompt ${i}`)).text, `Child answer ${i}`);
    assert.equal((await turn("Recover this fork in situated mode", "situated")).text, "Recovered");
    assert.match(recoveredInput ?? "", /Original parent context[\s\S]*do not send yet/);
    assert.match(recoveredInput ?? "", /Child prompt 4[\s\S]*Child answer 4/);
    assert.match(recoveredInput ?? "", /child-receipt-4/);
    assert.doesNotMatch(recoveredInput ?? "", /Child (?:prompt|answer) [0-3]|child-receipt-[0-3]/);
    cfg.runtime.recentEventLimit = 0;
    assert.equal((await turn("Recover this fork with unlimited history", "situated")).text, "Recovered");
    assert.match(recoveredInput ?? "", /Child prompt 0/);
    assert.match(recoveredInput ?? "", /child-receipt-0/);
  } finally { holder.release(); }
});

test("an orchestrator is fresh by default: it gets the user's own request and nothing else of the conversation", { timeout: 10_000 }, async (t) => {
  for (const runner of ["pi", "other"] as const) await t.test(runner, async (t) => {
    const { cfg, engine, start, subagents } = await fixture(t, "pi");
    cfg.objectives.enabled = false;
    cfg.runtime.codemode.mode = "off";
    const calls = [{}, { focus: "Only the second one" }, { objective: "Verify the new objective" }, { objective: "Cannot fork here", fork: true }];
    const childInputs: string[] = [];
    engine.registerRunner({
      id: "other",
      capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false,
        enforcesHarnessToolList: true, supportsImages: false },
      async runTurn(req) {
        for (const [index, args] of calls.entries()) {
          const spawned = await engine.executeTool("spawn_orchestrator", args, { runId: req.runId, toolCallId: `call-${index}` });
          assert.ok(spawned.structuredContent?.childSessionId, JSON.stringify(spawned.content));
        }
        return { sessionId: req.sessionId, runId: req.runId, runner: "other", model: "fixture", text: "Parent done", durationMs: 0 };
      },
      async steer() { return false; }, async abort() { return false; }, async dispose() {},
    });
    configurePiFixture(cfg, await piFixtureEndpoint(t, ({ input }) => {
      const raw = JSON.stringify(input);
      if (raw.includes("OODA Loop Orchestrator")) { childInputs.push(raw); return "Child done"; }
      if (raw.includes("Internal child completion:") || !raw.includes("Fork gating probe")) return "NO_REPLY";
      return input.at(-1)?.type === "function_call_output" ? "Parent done"
        : { calls: calls.map((args) => ({ name: "spawn_orchestrator", args })) };
    }));
    await start();
    const input = { principal, sessionKey: "parent-with-pi-history", lane: "user" } as const;
    const { sessionId } = await engine.runTurn({ ...input, prompt: "Prior native history" });
    const parent = await engine.runTurn({ ...input, runner, prompt: "Fork gating probe",
      contextStrategy: runner === "pi" ? "situated" : "append" });
    assert.equal(parent.text, "Parent done");
    await subagents.settleSession(sessionId);
    assert.deepEqual(subagents.list(sessionId).map(({ resultText, telemetry }) => [resultText, telemetry?.forked ?? false]), calls.map(() => ["Child done", false]));
    for (const child of childInputs) assert.doesNotMatch(child, /Prior native history|The conversation above is inherited context/);
    const child = (text: string) => childInputs.find((input) => input.includes(text)) ?? "";
    assert.equal(childInputs.filter((input) => input.includes("Fork gating probe")).length, 2, "an explicit objective is self-contained");
    assert.match(child("Only the second one"), /Fork gating probe/);
    assert.ok(child("Verify the new objective"));
  });
});

test("concurrent Pi orchestrator forks resume a clean mid-turn parent branch and then diverge", { timeout: 10_000 }, async (t) => {
  const { cfg, db, dir, engine, start, subagents } = await fixture(t, "pi");
  cfg.permissions.audienceIsolation = "strict";
  cfg.objectives.enabled = false; // The legacy surface: spawn_orchestrator is declared.
  // A fork is append-mode even on nodes that otherwise use situated children.
  cfg.runtime.contextStrategyByLane = { subagent: "situated" };
  cfg.subagents.maxConcurrent = 2;
  cfg.prompt.modelStyles = [
    { match: "^fixture-", text: "Shared model calibration" },
    { match: "^fixture-model$", text: "Main model calibration" },
    { match: "^fixture-blue$", text: "Blue model calibration" },
  ];
  cfg.subagents.profiles.orchestrator = { systemPrompt: "Fork profile instruction" };
  cfg.subagents.profiles.blue = { model: "fixture-blue", systemPrompt: "Fork profile instruction", bootstrapFiles: ["BLUE.md"], codemode: { mode: "only" } };
  cfg.agent.bootstrapFiles.push(
    { path: "SHARED.md", lanes: ["user", "subagent"] },
    { path: "CHILD.md", lanes: ["subagent"], privateOnly: true },
    { path: "CHILD.md", lanes: ["subagent"] },
    { path: "PRIVATE.md", lanes: ["subagent"], privateOnly: true },
  );
  engine.registerWakeContributor({ id: "shared-policy", contribute: async () => ({ systemPromptAdditions: ["Shared policy"] }) });
  engine.registerWakeContributor({ id: "blue-policy", lanes: ["subagent"], contribute: async ({ prompt }) =>
    prompt.includes("Only cover the blue slice") ? { systemPromptAdditions: ["Blue policy"] } : null });
  await Promise.all([
    writeFile(join(dir, "BLUE.md"), "Use the blue checklist."),
    writeFile(join(dir, "SHARED.md"), "Inherited shared checklist"),
    writeFile(join(dir, "CHILD.md"), "Child lane checklist"),
    writeFile(join(dir, "PRIVATE.md"), "Never expose private checklist"),
  ]);
  const request = { principal: { ...principal, chatType: "channel" }, sessionKey: "fork-parent", lane: "user" } as const;
  let previous: { sessionId: string; leaf: string } | undefined;
  let parentSystem: PiFixtureRequest["input"] | undefined;
  let continued: PiFixtureRequest["input"] | undefined;
  const childrenEntered = piGate();
  const children: string[] = [];
  const baseUrl = await piFixtureEndpoint(t, async ({ input, model }) => {
    const user = JSON.stringify(input.findLast(({ role, content }) =>
      role === "user" && !JSON.stringify(content ?? "").includes("<shared_chat>")));
    const system = input.filter(({ role }) => role === "system" || role === "developer");
    const raw = JSON.stringify(input);
    if (user.includes("Internal child completion:")) return "NO_REPLY";
    if (user.includes("Continue the blue slice")) { continued = input; return "Blue follow-up finished"; }
    if (user.includes(FORKED_ORCHESTRATOR)) {
      const scope = user.includes("Only cover the blue slice") ? "blue" : "default";
      children.push(scope);
      if (children.length === 2) childrenEntered.release();
      await childrenEntered.done; // Both branches must be live before either can finish.
      assert.ok(parentSystem);
      if (scope === "blue") {
        assert.equal(model, "fixture-blue");
        const joined = (items: PiFixtureRequest["input"]) => items.map(({ content }) => content).join("\n\n");
        const prompt = (items: PiFixtureRequest["input"]) => joined(items).split(/\n\n<(?:model|cwd)>/)[0];
        const parentText = prompt(parentSystem);
        assert.match(parentText, /Shared policy[\s\S]*Shared model calibration\n\nMain model calibration/);
        const frozenPrefix = parentText.split("\n\nShared model calibration")[0];
        assert.equal(prompt(system).slice(0, frozenPrefix.length), frozenPrefix);
        assert.match(prompt(system).slice(frozenPrefix.length), /^\n\nBlue policy\n\nShared model calibration\n\nBlue model calibration\n\n/);
        assert.doesNotMatch(prompt(system), /Main model calibration/, "cross-model forks must not inherit stale parent model styles");
        assert.match(joined(parentSystem), /<model>[\s\S]*fixture-model[\s\S]*<\/model>/);
        assert.match(joined(system), /<model>[\s\S]*fixture-blue[\s\S]*<\/model>/);
        assert.match(user, /Only cover the blue slice/);
        assert.match(user, /Use the blue checklist/);
      } else {
        assert.deepEqual(system, parentSystem);
        assert.doesNotMatch(user, /Use the blue checklist/);
      }
      assert.match(user, /Fork profile instruction/);
      assert.match(user, /Child lane checklist/);
      assert.doesNotMatch(user, /Inherited shared checklist|Never expose private checklist/);
      assert.match(JSON.stringify(system), /Inherited shared checklist/);
      assert.match(raw, /Prior user detail/);
      assert.match(raw, /Prior assistant answer/);
      assert.match(raw, /Handle both slices/);
      const calls = input.filter(({ type }) => type === "function_call");
      const results = input.filter(({ type }) => type === "function_call_output");
      assert.deepEqual(calls.map(({ name }) => name), ["lookup"]);
      assert.deepEqual(results.map(({ output, call_id }) => [output, call_id]), [["test-user:fork-value", calls[0].call_id]]);
      return `Finished ${scope} fork`;
    }
    if (user.includes("Prior user detail")) return "Prior assistant answer";
    assert.match(user, /Handle both slices/);
    const last = input.at(-1);
    if (last?.output?.includes('"childSessionId"')) return "on it";
    if (last?.output === "test-user:fork-value") {
      assert.ok(previous);
      assert.equal(db.loadPiSession(previous.sessionId)?.activeLeafId, previous.leaf);
      parentSystem = system;
      return { calls: [
        { name: "spawn_orchestrator", args: { fork: true } },
        { name: "spawn_orchestrator", args: { focus: "Only cover the blue slice", profile: "blue", fork: true } },
      ] };
    }
    return { name: "lookup", args: { key: "fork-value" } };
  });
  configurePiFixture(cfg, baseUrl);
  cfg.runtime.providers[cfg.runtime.provider].models.push({ id: "fixture-blue" });
  await start();
  const { sessionId } = await engine.runTurn({ ...request, prompt: "Prior user detail" });
  const leaf = db.loadPiSession(sessionId)?.activeLeafId;
  assert.ok(leaf);
  previous = { sessionId, leaf };
  assert.equal((await engine.runTurn({ ...request, prompt: "Handle both slices" })).text, "on it");
  await subagents.settleSession(sessionId);
  const runs = subagents.list(sessionId);
  assert.deepEqual(children.sort(), ["blue", "default"]);
  assert.deepEqual(runs.map(({ label }) => label).sort(), ["Handle both slices", "Only cover the blue slice"]);
  assert.deepEqual(runs.map(({ status, resultText, error }) => [status, resultText, error]).sort(), [
    ["completed", "Finished blue fork", null], ["completed", "Finished default fork", null],
  ]);
  assert.equal(new Set(runs.map(({ childSessionId }) => childSessionId)).size, 2);
  for (const run of runs) {
    const saved = db.loadPiSession(run.childSessionId, "resume");
    assert.equal((saved?.header as { id?: string })?.id, run.childSessionId);
    const branch = JSON.stringify(saved?.entries);
    assert.ok(branch.includes(run.resultText!));
    assert.ok(runs.every((other) => other === run || !branch.includes(other.resultText!)));
  }
  assert.doesNotMatch(JSON.stringify(db.loadPiSession(sessionId)?.entries), /The conversation above is inherited context/);
  const blue = runs.find(({ label }) => label === "Only cover the blue slice")!;
  const session = db.getSessionById(blue.childSessionId)!;
  const next = await engine.runTurn({ ...subagents.parentTurnOptions(session.sessionId), sessionKey: session.sessionKey,
    lane: session.lane, principal: request.principal, prompt: "Continue the blue slice" });
  assert.equal(next.text, "Blue follow-up finished");
  assert.ok(continued);
  const messages = continued.filter(({ role }) => role === "user");
  assert.match(JSON.stringify(messages.at(-1)), /Continue the blue slice/);
  assert.doesNotMatch(JSON.stringify(messages.at(-1)), /Use the blue checklist|Child lane checklist/);
  assert.equal(messages.filter((item) => JSON.stringify(item).includes("Use the blue checklist")).length, 1);
});

test("Pi journals parallel tool results before the batch or turn settles, without duplicating native or canonical rows", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, tools, transcripts, start } = await fixture(t, "pi");
  const held = piGate();
  const fastCompleted = piGate();
  const deltaSeen = piGate();
  const finish = piGate();
  const screenshot = Buffer.from("audit image bytes").toString("base64");
  tools.register({
    name: "journal_probe", label: "Journal probe", description: "Return a receipt", parameters: { type: "object" },
    async execute({ slow }) {
      if (slow) {
        await held.done;
        return { content: [{ type: "text", text: "slow receipt" }] };
      }
      return { content: [{ type: "image", mimeType: "image/png", data: screenshot }] };
    },
  });
  let request = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => {
    if (++request === 1) return "Warm route";
    if (request === 2) return { calls: [true, false].map((slow) => ({ name: "journal_probe", args: { slow } })) };
    return { text: "Final answer", async stream(_, emit) {
      emit("Final ");
      await finish.done;
      emit("answer");
    } };
  }));
  await start();
  const sessionKey = "pi:live-journal";
  const { sessionId } = await engine.runTurn({ sessionKey, principal, prompt: "Warm up" });
  const priorHandle = db.getBackendHandle(sessionId, "pi");
  const priorLeaf = db.loadPiSession(sessionId)?.activeLeafId;
  assert.ok(priorHandle && priorLeaf);
  const sql = new DatabaseSync(db.dbPath, { readOnly: true });
  t.after(() => sql.close());
  const status = () => sql.prepare("SELECT status FROM ingress_dispatches WHERE session_id = ? ORDER BY seq DESC LIMIT 1").get(sessionId)?.status;
  const turn = engine.runTurn({ sessionKey, principal, prompt: "Journal this batch", onEvent(event) {
    if (event.type === "tool_end" && event.summary === "") fastCompleted.release();
    if (event.type === "delta") deltaSeen.release();
  } });
  // Reject quickly if the turn fails before reaching a gate.
  const reached = (gate: ReturnType<typeof piGate>) => Promise.race([gate.done, turn.then(() => assert.fail("turn settled too early"))]);
  let resultId: string | undefined;
  try {
    await reached(fastCompleted);
    const active = transcripts.readActiveBranch(sessionId)!.events.slice(2);
    assert.deepEqual(active.map(({ kind }) => kind), ["user", "tool_call", "tool_call", "tool_result"]);
    resultId = active.at(-1)?.eventId;
    assert.match(JSON.stringify(db.loadPiSession(sessionId)?.entries), new RegExp(screenshot));
    assert.deepEqual(db.getBackendHandle(sessionId, "pi"), priorHandle);
    assert.equal(db.loadPiSession(sessionId)?.activeLeafId, priorLeaf);
    assert.equal(status(), "dispatched");
    held.release();
    await reached(deltaSeen);
    assert.deepEqual(transcripts.readActiveBranch(sessionId)!.events.slice(2).map(({ kind }) => kind),
      ["user", "tool_call", "tool_call", "tool_result", "tool_result"]);
    assert.equal(status(), "dispatched");
  } finally {
    held.release();
    finish.release();
  }
  const result = await turn;
  assert.equal(result.text, "Final answer");
  const finished = transcripts.readActiveBranch(sessionId)!.events.slice(2);
  assert.deepEqual(finished.map(({ kind }) => kind), ["user", "tool_call", "tool_call", "tool_result", "tool_result", "assistant"]);
  assert.equal(finished[3].eventId, resultId);
  const results = sql.prepare(`SELECT entry_id FROM (${piBodies}) WHERE session_id = ? AND json_extract(entry_json, '$.message.role') = 'toolResult'`).all(sessionId);
  assert.equal(results.length, 2);
  assert.equal(status(), "settled");
  assert.equal(db.getBackendHandle(sessionId, "pi")?.coveredThroughSeq, finished.at(-1)?.seq);
});

test("Pi flushes token-truncated tool calls and their native parent before emitting a failure receipt", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, calls, transcripts, start } = await fixture(t, "pi");
  let step = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => ++step === 1
    ? { calls: [{ name: "lookup", args: { key: "must not execute" } }], truncated: true, narration: "Starting a truncated tool call" }
    : "Recovered"));
  await start();
  const sessionKey = "pi:truncated-call";
  let live: string[] = [];
  let nativeParentPresent = false;
  const result = await engine.runTurn({ sessionKey, principal, prompt: "Look up a value", onEvent(event) {
    if (event.type !== "tool_end") return;
    const { sessionId } = db.getSessionByKey(sessionKey)!;
    live = transcripts.readActiveBranch(sessionId)!.events.map(({ kind }) => kind);
    const entries = db.loadPiSession(sessionId)?.entries as { id: string; parentId?: string; message?: { role: string } }[];
    const receipt = entries.find(({ message }) => message?.role === "toolResult");
    nativeParentPresent = !!receipt && entries.some(({ id, message }) => id === receipt.parentId && message?.role === "assistant");
  } });
  assert.deepEqual(live, ["user", "assistant", "tool_call", "tool_result"]);
  assert.equal(nativeParentPresent, true);
  assert.equal(calls.length, 0);
  const narration = transcripts.readActiveBranch(result.sessionId)?.events.find(({ kind }) => kind === "assistant");
  assert.equal(narration?.visibility.isHidden, true);
  assert.doesNotMatch(narration?.visibility.display ?? "", /Starting a truncated tool call/);
});

test("queued Pi recovery sees a receipt committed after ingress without exposing aborted prose or prematurely covering it", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, calls, transcripts, start } = await fixture(t, "pi");
  const controller = new AbortController();
  const recoveryReached = piGate();
  const finishRecovery = piGate();
  const requests: PiFixtureRequest[] = [];
  const partial = "Unfinished prose must not be a completed reply.";
  const receipt = "unique-receipt-from-executed-tool";
  configurePiFixture(cfg, await piFixtureEndpoint(t, async (request) => {
    requests.push(request);
    switch (requests.length) {
      case 1: return "Warm";
      case 2: return { name: "lookup", args: { key: receipt } };
      case 3: return { text: partial, async stream(res, emit) {
        const closed = once(res, "close");
        emit(partial);
        await closed;
      } };
      case 4:
        recoveryReached.release();
        await finishRecovery.done;
        return "Reconciled";
      default: return "Still reconciled";
    }
  }));
  await start();
  const sessionKey = "pi:abort-recovery";
  const run = (prompt: string) => engine.runTurn({ sessionKey, principal, prompt });
  const { sessionId } = await run("Warm up");
  const beforeAbort = db.getBackendHandle(sessionId, "pi");
  assert.ok(beforeAbort);
  const queued = { sessionKey, principal, eventKey: "pi-queued-recovery", prompt: "Reconcile the interrupted change" };
  let queuedEventId: string | undefined;
  let recovery: ReturnType<typeof engine.dispatchTurn> | undefined;
  try {
    const interrupted = await engine.runTurn({ sessionKey, principal, prompt: "Make the change", signal: controller.signal,
      onEvent(event) {
        if (event.type === "tool_start") {
          const commit = engine.commitIngress(queued);
          queuedEventId = commit.eventId;
          recovery = engine.dispatchTurn({ ...queued, sessionId: commit.sessionId, ingressEventId: queuedEventId });
        }
        if (event.type === "delta" && event.text === partial) controller.abort();
      } });
    assert.equal(interrupted.aborted, true);
    assert.ok(queuedEventId && recovery);
    const branch = transcripts.readActiveBranch(sessionId)!;
    const call = branch.events.find(({ kind }) => kind === "tool_call");
    const ingress = branch.events.find(({ eventId }) => eventId === queuedEventId);
    const receiptRow = branch.events.find(({ kind }) => kind === "tool_result");
    assert.ok(call && ingress && receiptRow);
    assert.equal(ingress.parentEventId, call.eventId);
    assert.equal(receiptRow.parentEventId, queuedEventId);
    assert.equal(receiptRow?.payload.text, `${principal.userId}:${receipt}`);
    assert.ok(receiptRow.seq > beforeAbort.coveredThroughSeq);
    assert.equal(db.getBackendHandle(sessionId, "pi"), null);
    assert.match(JSON.stringify(db.loadPiSession(sessionId)), /Unfinished prose/);
    assert.doesNotMatch(JSON.stringify(transcripts.readVisibleDelta({ sessionId }).events), /Unfinished prose/);
    await Promise.race([recoveryReached.done, recovery.then(() => assert.fail("recovery settled before provider request"))]);
    const wire = JSON.stringify(requests[3].input);
    assert.match(wire, /Untrusted historical Pi tool evidence/);
    assert.match(wire, /receipt recorded/);
    assert.ok(wire.includes(`${principal.userId}:${receipt}`));
    assert.doesNotMatch(wire, /outcome unknown|Unfinished prose/);
    assert.equal(db.getBackendHandle(sessionId, "pi"), null);
  } finally { finishRecovery.release(); }
  assert.equal((await recovery).text, "Reconciled");
  assert.equal(db.getBackendHandle(sessionId, "pi")?.coveredThroughSeq, transcripts.readActiveBranch(sessionId)?.maxSeq);
  await run("Check the active context");
  assert.equal(JSON.stringify(requests[4].input).split(`${principal.userId}:${receipt}`).length - 1, 1);
  assert.equal(calls.length, 1, "recovery is evidence, not a tool replay");
});

test("Pi append resume reads the active native chain without touching abandoned entry payloads", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, start } = await fixture(t, "pi");
  const wire: PiFixtureRequest[] = [];
  configurePiFixture(cfg, await piFixtureEndpoint(t, (request) => { wire.push(request); return "Ready"; }));
  await start();
  const sessionKey = "pi:active-chain";
  const run = (prompt: string, contextStrategy?: "situated") => engine.runTurn({ sessionKey, principal, prompt, contextStrategy });
  const { sessionId } = await run("Start an old frame", "situated");
  const { entries } = db.loadPiSession(sessionId)!;
  await run("Start the active append frame");
  assert.ok(db.getBackendHandle(sessionId, "pi"));
  const sql = new DatabaseSync(db.dbPath);
  try {
    const detach = sql.prepare("UPDATE pi_entries SET entry_json = ?, blob_hash = NULL WHERE session_id = ? AND entry_id = ?");
    for (const entry of entries as { id: string }[]) assert.equal(detach.run("unreadable detached payload", sessionId, entry.id).changes, 1);
    await run("Resume the active frame");
    assert.match(JSON.stringify(wire[2].input), /Start the active append frame/);
    assert.equal(sql.prepare("SELECT count(*) AS n FROM pi_entries WHERE session_id = ? AND entry_json = ?")
      .get(sessionId, "unreadable detached payload")?.n, entries.length);
  } finally { sql.close(); }
});

test("Pi fences a live branch rewrite before executing the stale model's tool call", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, calls, transcripts, start } = await fixture(t, "pi");
  const entered = piGate();
  const release = piGate();
  let request = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, async () => {
    if (++request === 1) return "Ready";
    if (request > 2) return "Unexpected completion";
    entered.release();
    await release.done;
    return { name: "lookup", args: { key: "stale operation" } };
  }));
  await start();
  const run = (prompt: string) => engine.runTurn({ sessionKey: "pi:rewrite", principal, prompt });
  const { sessionId } = await run("Warm up");
  const prior = db.getSessionById(sessionId)?.activeLeafEventId;
  assert.ok(prior);
  const stale = run("Do a lookup");
  const rejected = assert.rejects(stale, /Session branch changed during the turn/);
  try {
    await Promise.race([entered.done, rejected.then(() => assert.fail("turn did not reach provider"))]);
    db.appendEvent(sessionId, { parentEventId: prior, kind: "assistant", role: "assistant", payload: { text: "Edited" } });
  } finally { release.release(); }
  await rejected;
  assert.equal(calls.length, 0);
  assert.deepEqual(transcripts.readActiveBranch(sessionId)?.events.map(({ payload }) => payload.text), ["Warm up", "Ready", "Edited"]);
  assert.equal(db.getBackendHandle(sessionId, "pi"), null);
});

test("reload applies revocation and new guards to stale Pi declarations, nested codemode and host calls", { timeout: 12_000 }, async (t) => {
  const configDir = await mkdtemp(join(tmpdir(), "ooda-live-policy-"));
  t.after(() => rm(configDir, { recursive: true, force: true }));
  const configPath = join(configDir, "ooda.json");
  const { cfg, engine, tools, calls, daemon, start } = await fixture(t, "pi", "lookup", { configPath, localOnly: true });
  cfg.toolAccess = [{ who: ["*"], policy: "external" }];
  cfg.toolPolicies = { external: { allow: ["lookup", "slack_probe", "mcp_probe"] } };
  const identityPath = join(configDir, "people.json");
  await writeFile(identityPath, JSON.stringify({ version: 1, people: { reporter: { handles: ["slack:T_LOCAL:U_REPORT"] } } }), { mode: 0o600 });
  cfg.identities = { files: [identityPath] };
  cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "on", inlineBudget: 1 };
  const actions: Extract<ObservationSignal, { kind: "action" }>[] = [];
  engine.registerObservationSink({ id: "policy-audit", offer(signal) {
    if (signal.kind === "action") actions.push(signal);
  } });
  const executions: string[] = [];
  for (const [name, pluginId, mcpServer] of [
    ["slack_probe", "ooda-slack", undefined], ["mcp_probe", "ooda-mcp", "docs"], ["forbidden_probe", "other", undefined],
  ] as const) tools.register({ name, label: name, description: name, parameters: { type: "object" }, async execute() {
    executions.push(name);
    return { content: [{ type: "text", text: name }] };
  } }, { pluginId, mcpServer });
  const guarded: Array<[string, boolean]> = [];
  const rewrite = async (allow: string[], guard: string[] = []) => {
    await writeFile(configPath, JSON.stringify({ ...cfg, toolPolicies: { external: { allow, guard } } }));
    await daemon.reloadConfig();
  };
  tools.registerToolGuard(async ({ toolName, ctx }) => {
    guarded.push([toolName, ctx.isCodemodeNested === true]);
    if (toolName === "mcp_probe") {
      if (!ctx.isCodemodeNested) await rewrite([]);
      return { allow: true };
    }
    return { allow: false, reason: "fixture not approved" };
  });
  const wire: PiFixtureRequest[] = [];
  configurePiFixture(cfg, await piFixtureEndpoint(t, async (request) => {
    wire.push(request);
    switch (wire.length) {
      case 1: {
        const description = request.tools.find(({ name }) => name === "codemode")?.description;
        assert.match(description ?? "", /Available in codemode: core\(lookup\), mcp:docs\(mcp_probe\), ooda-slack\(slack_probe\)/);
        assert.doesNotMatch(description ?? "", /forbidden_probe/);
        await rewrite(["slack_probe", "mcp_probe"], ["slack_probe", "mcp_probe"]);
        const [{ runId }] = engine.listActiveTurns();
        const host = await engine.executeTool("lookup", { key: "host" }, { runId });
        assert.equal(host.isError, true);
        await assert.rejects(engine.executeTool("forbidden_probe", {}, { runId }), /not available for run/);
        return { name: "lookup", args: { key: "RAW_TOOL_ARGUMENT" } };
      }
      case 2: return { name: "codemode", args: { code: 'return await tools.lookup({ key: "nested" });' } };
      case 3: return { name: "codemode", args: { code: "return await tools.slack_probe({});" } };
      case 4: return { name: "codemode", args: { code: "return await tools.mcp_probe({});" } };
      case 5: {
        await rewrite(["mcp_probe"], ["mcp_probe"]);
        const [{ runId }] = engine.listActiveTurns();
        const host = await engine.executeTool("mcp_probe", {}, { runId });
        assert.deepEqual(host.content, [{ type: "text", text: "Tool not available: mcp_probe" }]);
        return "Done";
      }
      case 6:
        assert.deepEqual(request.tools ?? [], [], "a zero-tool turn must not expose the codemode wrapper");
        return "No tools";
      default: return "Done";
    }
  }));
  await writeFile(configPath, JSON.stringify(cfg));
  await start();
  const result = await engine.runTurn({ sessionKey: "slack:policy", lane: "user", prompt: "RAW_USER_PROMPT",
    principal: { medium: "slack", userId: "U_REPORT", workspaceId: "T_LOCAL", senderVerified: true,
      channelId: "D_REPORT", chatType: "direct" } });
  assert.equal(result.text, "Done");
  assert.deepEqual(calls, []);
  assert.deepEqual(executions, ["mcp_probe"]);
  assert.deepEqual(guarded, [["slack_probe", true], ["mcp_probe", true], ["mcp_probe", false]]);
  assert.match(JSON.stringify(wire[1].input), /Tool not available: lookup/);
  // Scripts only see tools the run allows now: the revoked tool is neither discoverable nor callable.
  assert.match(JSON.stringify(wire[2].input), /tools\.lookup does not exist/);
  assert.match(JSON.stringify(wire[3].input), /blocked by guard: fixture not approved/);
  await new Promise<void>((resolve) => setImmediate(resolve));
  const registryActions = actions.filter(({ toolName }) => toolName !== "codemode");
  assert.deepEqual(registryActions.map(({ toolName, disposition, blockSource, toolProvenance, guarded }) =>
    [toolName, disposition, blockSource, toolProvenance, guarded]), [
    ["lookup", "blocked", "policy", "plugin:core", false],
    ["forbidden_probe", "blocked", "policy", "plugin:other", false],
    ["lookup", "blocked", "policy", "plugin:core", false],
    ["slack_probe", "blocked", "guard", "plugin:ooda-slack", true],
    ["mcp_probe", "executed", undefined, "mcp:docs", true],
    ["mcp_probe", "blocked", "policy", "mcp:docs", true],
  ]);
  for (const { personId, senderHandle, policyName, medium, channelId, lane, targetSummary } of registryActions) {
    assert.deepEqual([personId, senderHandle, policyName, medium, channelId, lane],
      ["reporter", "slack:T_LOCAL:U_REPORT", "external", "slack", "D_REPORT", "user"]);
    assert.ok(targetSummary);
  }
  const guardedAction = registryActions.find(({ blockSource }) => blockSource === "guard");
  assert.equal(guardedAction?.guardReason, "action not approved");
  assert.ok(guardedAction?.parentToolCallId);
  assert.doesNotMatch(JSON.stringify(actions), /RAW_USER_PROMPT|RAW_TOOL_ARGUMENT|fixture not approved/);
  const empty = await engine.runTurn({ sessionKey: "slack:no-access", lane: "user", prompt: "No tool grant",
    principal: { medium: "slack", chatType: "direct" } });
  assert.equal(empty.text, "No tools");
});

test("Pi sends in-limit read_file PNGs unchanged, suppresses duplicates and retains original bytes through replay", { timeout: 10_000 }, async (t) => {
  const images = await Promise.all([0, 1, 1, 2].map(async shade => {
    const png = await encodePng(Buffer.alloc(1920 * 1080 * 4, Buffer.from([shade, shade, shade, 255])), 1920, 1080);
    return png.toString("base64");
  }));
  for (const maxRetainedImages of [2, 0]) await t.test(`maxRetainedImages=${maxRetainedImages}`, async (t) => {
    const { cfg, db, dir, engine, start } = await fixture(t, "pi");
    for (const [i, data] of images.entries()) await writeFile(join(dir, `${i}.png`), data, "base64");
    const wire: PiFixtureRequest["input"][] = [];
    configurePiFixture(cfg, await piFixtureEndpoint(t, ({ input }) => {
      wire.push(input);
      return wire.length <= images.length ? { name: "read_file", args: { path: `${wire.length - 1}.png` } } : "Done";
    }));
    cfg.runtime.providers[cfg.runtime.provider].models[0].input = ["text", "image"];
    cfg.runtime.maxRetainedImages = maxRetainedImages;
    // Hysteresis at the retained count: evict as soon as the warm window overflows.
    cfg.runtime.maxWarmImages = maxRetainedImages;
    await start();
    const { sessionId } = await engine.runTurn({ sessionKey: "pi:images", principal, prompt: "Compare frames" });
    const payload = JSON.stringify(wire.at(-1));
    const sent = [...payload.matchAll(/data:image\/png;base64,([A-Za-z0-9+/=]+)/g)].map((match) => match[1]);
    assert.deepEqual(sent, maxRetainedImages ? [images[1], images[3]] : [images[0], images[1], images[3]]);
    assert.match(payload, /Duplicate image; first shown in tool call/);
    if (!maxRetainedImages) {
      const firstCopy = wire[2].find((entry) => JSON.stringify(entry).includes(images[1]));
      assert.ok(firstCopy);
      assert.deepEqual(wire[3].slice(0, wire[2].length), wire[2], "new duplicates may not rewrite the transmitted prefix");
    }
    if (maxRetainedImages) assert.match(payload, /Earlier image omitted from context from tool call/);
    const history = db.loadPiSession(sessionId, "resume")!.entries as SessionEntry[];
    assert.deepEqual(history.flatMap(entry => entry.type === "message" && entry.message.role === "toolResult"
      ? entry.message.content.flatMap(part => part.type === "image" ? [part.data] : []) : []), images);
  });
});

test("a failed Pi attempt reports the usage it was billed for, once", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  Object.assign(cfg.runtime, { streamIdleTimeoutSec: 0.2, streamFirstTokenTimeoutSec: 0.2, streamStallMaxRetries: 0 });
  let requests = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => requests++ ? { text: "", stream: (res) => stallFixtureStream(res, "silent", 4_000) }
    : { name: "lookup", args: { key: "k" } }));
  const models: unknown[] = [];
  const ended = piGate();
  engine.registerObservationSink({ id: "usage-audit", offer(signal) {
    if (signal.kind === "turn" && signal.phase === "end") ended.release();
    if (signal.kind === "model") models.push([signal.runner, signal.inputTokens, signal.outputTokens]);
  } });
  await start();
  await assert.rejects(engine.runTurn({ sessionKey: "pi:failed-usage", principal, prompt: "Go" }));
  await ended.done;
  assert.deepEqual([requests, models], [2, [["pi", 10, 5]]]);
});

test("Pi warms a custom model's declared prompt cache during a long tool, and the warmed prefix is not pruned", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, tools, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  cfg.runtime.cacheWarming = "streaming";
  cfg.runtime.toolResultPruning = { enabled: true, minAgeTurns: 1, minChars: 100, cacheTtlSec: 1 };
  const warmed = piGate();
  const wire: PiFixtureRequest["input"][] = [];
  let toolRunning = false;
  configurePiFixture(cfg, await piFixtureEndpoint(t, ({ input }) => {
    if (toolRunning) { warmed.release(); return "x"; }
    wire.push(input);
    return wire.length === 1 ? { name: "big_report", args: {} } : wire.length === 2 ? { name: "slow", args: {} } : "Done";
  }));
  // Both tiers, so an ambient PI_CACHE_RETENTION=long changes nothing.
  // Pi refreshes 10s before expiry, so 0.5s into the request; the rates make a 10-token refresh worth its cost.
  Object.assign(cfg.runtime.providers[cfg.runtime.provider].models[0],
    { promptCache: { short: 10.5, long: 10.5 }, cost: { input: 1e6, output: 0, cacheRead: 0, cacheWrite: 0 } });
  const parameters = { type: "object" } as const;
  tools.register({ name: "big_report", label: "Report", description: "Report", parameters,
    async execute() { return { content: [{ type: "text", text: "r".repeat(500) }] }; } });
  tools.register({ name: "slow", label: "Slow", description: "Slow", parameters, async execute() {
    toolRunning = true;
    await warmed.done;
    await delay(1_100); // Past cacheTtlSec, within the declared lifetime.
    toolRunning = false;
    return { content: [{ type: "text", text: "ok" }] };
  } });
  await start();
  const { sessionId, usage } = await engine.runTurn({ sessionKey: "pi:cache-warm", principal, prompt: "Go" });
  assert.equal(wire.length, 3);
  assert.deepEqual(wire[2].slice(0, wire[1].length), wire[1], "the warmed prefix is resent byte-identical");
  assert.match(JSON.stringify(wire[2]), /r{500}/);
  const entries = db.loadPiSession(sessionId)?.entries as { type: string; kind?: string }[];
  const warmings = entries.filter(({ type, kind }) => type === "usage" && kind === "cache_warm").length;
  assert.ok(warmings > 0);
  // Each fixture request reports 10 input and 5 output tokens at $1 per input token.
  const warm = { count: warmings, inputTokens: 10 * warmings, outputTokens: 5 * warmings, cacheReadTokens: 0, cacheWriteTokens: 0, cost: 10 * warmings };
  assert.deepEqual(usage, { inputTokens: 30 + warm.inputTokens, outputTokens: 15 + warm.outputTokens, cacheReadTokens: 0, cacheWriteTokens: 0,
    cost: 30 + warm.cost, cacheWarm: warm });
  // The next turn resumes a branch that holds those refreshes, and must not bill them again.
  const next = await engine.runTurn({ sessionKey: "pi:cache-warm", principal, prompt: "Again" });
  assert.equal(next.sessionId, sessionId);
  assert.deepEqual(next.usage, { inputTokens: 10, outputTokens: 5, cacheReadTokens: 0, cacheWriteTokens: 0, cost: 10 });
});

test("codemode forwards nested tool screenshots to the model, deduplicated and within maxRetainedImages", { timeout: 10_000 }, async (t) => {
  for (const maxRetainedImages of [0, 1]) await t.test(`maxRetainedImages=${maxRetainedImages}`, async (t) => {
    const { cfg, db, engine, tools, start } = await fixture(t, "pi");
    const png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a5k0AAAAASUVORK5CYII=";
    const frames = { first: png, second: Buffer.from("second-frame").toString("base64"), later: Buffer.from("later-frame").toString("base64") };
    tools.register({ name: "browser", label: "Browser", description: "Capture a screenshot", parameters: { type: "object" },
      async execute({ frame }) {
        return { content: [{ type: "image", mimeType: "image/png", data: frames[frame as keyof typeof frames] }] };
      } });
    const wire: PiFixtureRequest[] = [];
    configurePiFixture(cfg, await piFixtureEndpoint(t, (request) => {
      wire.push(request);
      // Two captures of the same frame, a second frame, and an explicit image() of the first frame again.
      if (wire.length === 1) return { name: "codemode", args: { code: `await tools.browser({ frame: "first" });
        await tools.browser({ frame: "first" });
        await tools.browser({ frame: "second" });
        image(${JSON.stringify({ type: "image", data: png, mimeType: "image/png" })});
        return "Captured";` } };
      if (wire.length === 2) return { name: "codemode", args: { code: 'await tools.browser({ frame: "later" }); return "Again";' } };
      return "Done";
    }));
    cfg.runtime.codemode.mode = "only";
    cfg.runtime.maxRetainedImages = maxRetainedImages;
    // Hysteresis at the retained count: evict as soon as the warm window overflows.
    cfg.runtime.maxWarmImages = maxRetainedImages;
    cfg.runtime.providers[cfg.runtime.provider].models[0].input = ["text", "image"];
    await start();
    const { sessionId } = await engine.runTurn({ sessionKey: "pi:nested-screenshot", principal, prompt: "Capture an image" });
    const sent = (request: PiFixtureRequest) => [...JSON.stringify(request.input).matchAll(/data:image\/png;base64,([A-Za-z0-9+/=]+)/g)]
      .map((match) => match[1]);
    // The script's own image() and both nested captures of that frame collapse to one copy.
    assert.deepEqual(sent(wire[1]), maxRetainedImages ? [frames.second] : [frames.first, frames.second]);
    assert.deepEqual(sent(wire[2]), maxRetainedImages ? [frames.later] : [frames.first, frames.second, frames.later]);
    if (maxRetainedImages) assert.match(JSON.stringify(wire[2].input), /Earlier image omitted from context/);
    const entries = db.loadPiSession(sessionId)?.entries as { oodaOriginalImages?: { data: string }[];
      message?: { toolName?: string; content?: { type: string; data?: string }[] } }[];
    const codemode = entries.filter(({ message }) => message?.toolName === "codemode");
    const stored = codemode.map(({ message, oodaOriginalImages }) =>
      (oodaOriginalImages ?? message?.content?.filter(({ type }) => type === "image") ?? []).map(({ data }) => data));
    assert.deepEqual(stored, [[frames.first, frames.second], [frames.later]]);
  });
});

test("legacy worker profiles expose no codemode for an empty allow list and retain wildcard tools", { timeout: 10_000 }, async (t) => {
  const { cfg, db, start, subagents } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "only";
  cfg.subagents.profiles = { empty: { toolsAllow: [] }, wildcard: { toolsAllow: ["*"] } };
  const wire: PiFixtureRequest[] = [];
  configurePiFixture(cfg, await piFixtureEndpoint(t, (request) => { wire.push(request); return "Done"; }));
  await start();
  const parent = db.ensureSession({ sessionKey: "legacy:workers", principal });
  for (const profile of ["empty", "wildcard"]) {
    const child = subagents.spawn({ parentSessionId: parent.sessionId, principal, task: profile, profile, wakeOnComplete: false });
    assert.equal((await waitForChild(subagents, child.runId))?.status, "completed");
  }
  assert.deepEqual(wire[0].tools ?? [], []);
  assert.ok(wire[1].tools.some(({ name }) => name === "codemode"));
});

test("a guarded Pi tool does not dispatch when no guard is registered", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, calls, start } = await fixture(t, "pi");
  cfg.toolPolicies = { guarded: { allow: ["lookup"], guard: ["lookup"] } };
  cfg.toolAccess = [{ who: ["*"], policy: "guarded" }];
  const wire: PiFixtureRequest[] = [];
  const actions: Extract<ObservationSignal, { kind: "action" }>[] = [];
  engine.registerObservationSink({ id: "guard-audit", offer(signal) {
    if (signal.kind === "action") actions.push(signal);
  } });
  configurePiFixture(cfg, await piFixtureEndpoint(t, (request) => {
    wire.push(request);
    return wire.length === 1 ? { name: "lookup", args: { key: "denial probe" } } : "Done";
  }));
  await start();
  const result = await engine.runTurn({ lane: "user", sessionKey: "guard:missing", principal, prompt: "Look it up" });
  assert.equal(result.text, "Done");
  assert.match(JSON.stringify(wire[1].input), /lookup.*is guarded by policy, but no tool guard is registered/);
  assert.deepEqual(calls, []);
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.deepEqual(actions.map(({ disposition, blockSource, guardReason }) => [disposition, blockSource, guardReason]),
    [["blocked", "guard", "no tool guard registered"]]);
});

test("codemode-only offers direct file and skill tools and keeps large output by default", { timeout: 10_000 }, async (t) => {
  const { cfg, dir, engine, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "only";
  cfg.runtime.codemode.inlineBudget = 1;
  const wire: PiFixtureRequest[] = [];
  const file = "keep `backticks` and ${interpolation} literally";
  const output = "output-line\n".repeat(1_100) + "unique tail";
  configurePiFixture(cfg, await piFixtureEndpoint(t, (request) => {
    wire.push(request);
    switch (wire.length) {
      case 1: return { name: "write_file", args: { path: "direct.txt", content: file } };
      case 2: return { name: "edit_file", args: { path: "direct.txt", oldText: "keep", newText: "preserve" } };
      case 3: return { name: "codemode", args: { code: `return ${JSON.stringify(output)};` } };
      default: return "Done";
    }
  }));
  await start();
  const turn = await engine.runTurn({ sessionKey: "pi:direct-files", principal, prompt: "Write and edit a file" });
  for (const name of ["process", "write_file", "edit_file", "skills_read"]) {
    assert.ok(wire[0].tools.some((tool) => tool.name === name), name);
  }
  const description = wire[0].tools.find(({ name }) => name === "codemode")?.description ?? "";
  assert.match(description, /Direct tools are also callable in scripts/);
  assert.match(description, /Available in codemode:/);
  assert.doesNotMatch(description, /Pinned: tools\.process/);
  assert.doesNotMatch(description, /tools\.(?:write_file|edit_file|skills_read)\(/);
  assert.equal(await readFile(join(dir, "direct.txt"), "utf8"), file.replace("keep", "preserve"));
  assert.ok(turn.toolCalls?.find(({ toolName }) => toolName === "codemode")?.resultText.trimEnd().endsWith(output));
});

test("outer codemode results pass host result transforms before compaction", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, tools, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "only";
  const code = `return await tools.lookup({ key: "k" });`;
  const seen: unknown[] = [];
  tools.registerResultTransform(({ toolName, params, result, ctx }) => {
    seen.push([toolName, ctx.isCodemodeNested, params, ctx.objective]);
    return toolName === "codemode" ? { ...result, content: [{ type: "text", text: "shielded" }] } : result;
  });
  let calls = 0;
  let firstRequest = "";
  configurePiFixture(cfg, await piFixtureEndpoint(t, (request) => {
    firstRequest ||= JSON.stringify(request);
    return calls++ % 2 ? "Done" : { name: "codemode", args: { code } };
  }));
  await start();
  const turn = await engine.runTurn({ sessionKey: "pi:outer-transform", principal, prompt: "Look it up" });
  // A registered result transform (the Output Shield) turns on its prompt promises, in the system prompt and codemode alike.
  assert.ok(firstRequest.includes(JSON.stringify(shieldDiscipline).slice(1, -1)));
  assert.equal(firstRequest.split("head/tail").length - 1, 1, "the shield instruction is sent once");
  assert.deepEqual(seen, [["lookup", true, { key: "k" }, "Look it up"], ["codemode", false, { code }, "Look it up"]]);
  assert.equal(turn.toolCalls?.find(({ toolName }) => toolName === "codemode")?.resultText, "shielded");

  // Explicit objective overrides prompt; internal wakes omit ctx.objective so synthetic JSON never enters shield focus.
  seen.length = 0;
  await engine.runTurn({ sessionKey: "pi:outer-transform-obj", principal, prompt: "Run lookup", objective: "Verify tax rate" });
  assert.deepEqual(seen, [["lookup", true, { key: "k" }, "Verify tax rate"], ["codemode", false, { code }, "Verify tax rate"]]);

  seen.length = 0;
  await engine.runTurn({
    sessionKey: "pi:outer-transform-wake", principal,
    prompt: '{"kind":"child_completion","runId":"r1"}', internalWake: "child_completion",
  });
  assert.deepEqual(seen, [["lookup", true, { key: "k" }, undefined], ["codemode", false, { code }, undefined]]);
});

test("a codemode result transform sees the calls its script really made without their payloads, and its shield metadata is stored", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, tools, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "only";
  const seen: unknown[] = [];
  tools.registerResultTransform(({ toolName, result, ctx }) => {
    if (toolName !== "codemode") return result;
    seen.push(ctx.nestedToolCalls);
    return { ...result, content: [{ type: "text", text: "shielded" }], details: { ...result.details,
      shieldStrategy: "spill", spillPath: "/spills/raw.txt", shieldReason: "low-adequacy", escalationOutcome: "timeout", private: "x" } };
  });
  const wrapped = `const run = c => tools.process({ action: "run", command: c, input: "payload" });
    for (const c of ["one", "two"]) await run("echo " + c);
    await tools.lookup({ key: "k" }); return "ok";`;
  const replies: PiFixtureReply[] = [{ calls: [wrapped, `return await tools.lookup({ key: "k" });`].map((code) => ({ name: "codemode", args: { code } })) }];
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => replies.shift() ?? "Done"));
  await start();
  const { sessionId } = await engine.runTurn({ sessionKey: "pi:nested-calls", principal, prompt: "Run" });
  // Parallel scripts never see each other's calls.
  assert.equal(seen.length, 2);
  const lookup = { name: "lookup" };
  assert.deepEqual(seen.sort((a, b) => (a as unknown[]).length - (b as unknown[]).length), [[lookup],
    [...["one", "two"].map((word) => ({ name: "process", action: "run", command: `echo ${word}` })), lookup]]);
  const stored = (db.loadPiSession(sessionId)?.entries as { message?: { role: string; details?: unknown } }[])
    .flatMap(({ message }) => message?.role === "toolResult" ? [message.details] : []);
  assert.deepEqual(stored, Array(2).fill({ shieldStrategy: "spill", spillPath: "/spills/raw.txt", shieldReason: "low-adequacy", escalationOutcome: "timeout" }));
});

test("Pi pins nested process and file tools under a tight budget and spills oversized script output unless disabled", { timeout: 10_000 }, async (t) => {
  const { cfg, dir, engine, start } = await fixture(t, "pi");
  const wire: PiFixtureRequest[] = [];
  const body = "output-line\n".repeat(200);
  configurePiFixture(cfg, await piFixtureEndpoint(t, (request) => {
    wire.push(request);
    return wire.length % 2 ? { name: "codemode", args: { code: `
      await tools.process({ action: "list" });
      const written = await tools.write_file({ path: "fixture.txt", content: "Before" });
      const edited = await tools.edit_file({ path: "fixture.txt", oldText: "Before", newText: "After" });
      if (!written.ok || edited.replacements !== 1) throw new Error("Missing structured file tool results");
      return ${JSON.stringify(body)};
    ` } } : "Done";
  }));
  cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 1, maxResultChars: 400, directTools: [] };
  await start();
  const run = (sessionKey: string) => engine.runTurn({ sessionKey, principal, prompt: "Inspect the result" });
  const compact = await run("pi:compact");
  const description = wire[0].tools.find(({ name }) => name === "codemode")?.description ?? "";
  assert.match(description, /Pinned: tools\.process\(\{ action\?: "run" \| "start" \| "wait" \|/);
  assert.match(description, /tools\.write_file\(\{ path: string, content: string, createDirs\?: boolean \}\)/);
  assert.match(description, /tools\.edit_file\(\{ path: string, oldText\?: string, newText\?: string, replaceAll\?: boolean, edits\?: Array<\{ oldText: string, newText: string, replaceAll\?: boolean \}> \}\)/);
  assert.equal(await readFile(join(dir, "fixture.txt"), "utf8"), "After");
  const summary = compact.toolCalls?.[0]?.resultText ?? "";
  const spill = /\[Full codemode output: (.+) \(\d+ chars\)\]/.exec(summary)?.[1];
  assert.ok(spill);
  assert.ok((await readFile(spill, "utf8")).trimEnd().endsWith(body.trimEnd()));
  assert.ok(summary.length <= 400);
  assert.match(JSON.stringify(wire[1].input), /Full codemode output/);
  cfg.runtime.codemode.maxResultChars = 0;
  const unlimited = await run("pi:unlimited");
  assert.ok(unlimited.toolCalls?.[0]?.resultText.trimEnd().endsWith(body.trimEnd()));
  assert.doesNotMatch(unlimited.toolCalls?.[0]?.resultText ?? "", /Full codemode output/);
});

test("codemode shows nested process and read_file results as raw text, keeps script JSON, and spills inline base64", { timeout: 10_000 }, async (t) => {
  const { cfg, dir, engine, start } = await fixture(t, "pi");
  await writeFile(join(dir, "notes.txt"), 'first "line"\nsecond line\n');
  const image = "iVBORw0KGgo" + "A".repeat(5000);
  const code = [
    `const run = await tools.process({ action: "run", command: ${JSON.stringify(`printf 'one\\ntwo "q"\\n'; exit 2`)} });`,
    // Scripts still get the structured result.
    `if (run.exitCode !== 2 || run.timedOut || !run.output.includes('two "q"')) throw new Error("structured process result changed");`,
    "text(run);",
    `text(await tools.read_file({ path: "notes.txt" }));`,
    `text(JSON.stringify({ rows: ["kept\\nas json"] }));`,
    `text(${JSON.stringify(`data:image/png;base64,${image}`)});`,
  ].join("\n");
  let calls = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => calls++ ? "Done" : { name: "codemode", args: { code } }));
  cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", maxResultChars: 0 };
  await start();
  const processEnds: { exitCode?: number | null; isError: boolean }[] = [];
  const turn = await engine.runTurn({ sessionKey: "pi:raw-envelopes", principal, prompt: "Inspect",
    onEvent: (event) => { if (event.type === "tool_end" && event.toolName === "process") processEnds.push(event); } });
  // Telemetry carries the exit code; a non-zero exit is still not a tool error.
  assert.deepEqual(processEnds.map(({ exitCode, isError }) => ({ exitCode, isError })), [{ exitCode: 2, isError: false }]);
  const text = turn.toolCalls?.find(({ toolName }) => toolName === "codemode")?.resultText ?? "";
  assert.match(text, /==> text 1\/4 <==\n\[exit 2\]\none\ntwo "q"\n/);
  assert.match(text, /==> text 2\/4 <==\n\[\S*notes\.txt lines 1-2\/2\]\nfirst "line"\nsecond line\n/);
  assert.ok(text.includes('{"rows":["kept\\nas json"]}'), text);
  const spill = /\[base64 image\/png omitted: 5011 chars; full output saved to (\S+)\]/.exec(text)?.[1];
  assert.ok(spill, text);
  assert.ok((await readFile(spill, "utf8")).includes(`data:image/png;base64,${image}`));
  assert.ok(!text.includes(image.slice(0, 200)));
});

test("codemode returns valid JSON spill envelopes and keeps Pi's original file under session retention", { timeout: 10_000 }, async (t) => {
  const { cfg, daemon, engine, start, dir } = await fixture(t, "pi");
  const payload = { rows: ['quoted "data"\n'.repeat(200)], final: "unique full tail" };
  const full = JSON.stringify(payload);
  const wire: PiFixtureRequest[] = [];
  configurePiFixture(cfg, await piFixtureEndpoint(t, (request) => {
    wire.push(request);
    return wire.length % 2 ? { name: "codemode", args: { code: `return ${full};` } } : "Done";
  }));
  cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", maxResultChars: 400, spillRetentionSec: 0 };
  await start();
  const paths: string[] = [];
  for (const [label, maxOutputTokens, maxResultChars] of [["harness", 0, 400], ["pi", 16, 0]] as const) {
    Object.assign(cfg.runtime.codemode, { maxOutputTokens, maxResultChars });
    const result = await engine.runTurn({ sessionKey: `pi:json-spill:${label}`, principal, prompt: "Return rows" });
    const summary = result.toolCalls?.[0]?.resultText ?? "";
    const envelope = JSON.parse(summary);
    assert.equal(envelope.truncated, true);
    assert.equal(envelope.bytes, Buffer.byteLength(full));
    assert.equal(dirname(envelope.spillPath), join(dir, "codemode-output", `session-${result.sessionId}`));
    assert.deepEqual(JSON.parse(await readFile(envelope.spillPath, "utf8")), payload);
    assert.match(JSON.stringify(wire.at(-1)?.input), /spillPath/);
    if (maxResultChars) assert.ok(summary.length <= maxResultChars);
    paths.push(envelope.spillPath);
  }
  await daemon.stop();
  for (const path of paths) await utimes(path, new Date(0), new Date(0));
  const unrelated = join(dirname(paths[0]), "notes.txt");
  await writeFile(unrelated, "keep");
  await utimes(unrelated, new Date(0), new Date(0));
  const restart = async (spillRetentionSec: number) => {
    cfg.runtime.codemode.spillRetentionSec = spillRetentionSec;
    const daemon = new OodaDaemon(cfg, { localOnly: true });
    try { await daemon.start(); } finally { await daemon.stop(); }
  };
  await restart(0);
  for (const path of paths) await access(path);
  await restart(60);
  for (const path of paths) await assert.rejects(access(path), { code: "ENOENT" });
  assert.equal(await readFile(unrelated, "utf8"), "keep");
});

test("Pi preserves SQLite failures across explicit timeout and rejects steering after a journal failure", { timeout: 10_000 }, async (t) => {
  for (const phase of ["step journal", "terminal commit"] as const) await t.test(phase, async (t) => {
    const { cfg, db, engine, start } = await fixture(t, "pi");
    const journal = phase === "step journal";
    const role = journal ? "toolResult" : "assistant";
    const failure = `injected ${phase} failure`;
    cfg.runtime.codemode.mode = "off";
    configurePiFixture(cfg, await piFixtureEndpoint(t, () => journal ? { name: "lookup", args: { key: "receipt" } } : {
      text: "partial reply",
      async stream(res, emitDelta) {
        emitDelta("partial reply");
        await stallFixtureStream(res, "silent", 3000);
      },
    }));
    await start();
    const sql = new DatabaseSync(db.dbPath);
    try {
      sql.exec(`CREATE TRIGGER reject_pi_write BEFORE INSERT ON pi_entries
        WHEN json_extract(NEW.entry_json, '$.message.role') = '${role}'
        BEGIN SELECT RAISE(ABORT, '${failure}'); END`);
    } finally { sql.close(); }
    t.mock.timers.enable({ apis: ["setTimeout"] });
    let now = Math.ceil(performance.now());
    t.mock.method(performance, "now", () => now);
    const sessionKey = `pi:${phase}`;
    let deadlineFired = false;
    let steer: Promise<boolean> | undefined;
    await assert.rejects(engine.runTurn({ sessionKey, principal, prompt: "Do work", timeoutSec: 1,
      onEvent(event) {
        if (event.type !== (journal ? "tool_end" : "delta") || deadlineFired) return;
        const { sessionId } = db.getSessionByKey(sessionKey)!;
        if (journal) steer = engine.steer(sessionId, "Do not enqueue after journal failure");
        now += 1001;
        t.mock.timers.tick(1000);
        deadlineFired = engine.activeTurnSignal(sessionId)?.aborted === true;
      },
    }), { message: failure });
    assert.equal(deadlineFired, true);
    if (journal) assert.equal(await steer, false);
  });
});

test("Pi rejects an error stop that has no provider message", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, start } = await fixture(t, "pi");
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => { throw new Error("Provider error fixture"); }));
  const subscribe = AgentSession.prototype.subscribe;
  t.mock.method(AgentSession.prototype, "subscribe", function (this: AgentSession, listen: Parameters<typeof subscribe>[0]) {
    return subscribe.call(this, (event) => listen(event.type === "message_end" && event.message.role === "assistant" &&
      event.message.stopReason === "error" ? { ...event, message: { ...event.message, errorMessage: "" } } : event));
  });
  await start();
  const sessionKey = "pi:empty-error";
  await assert.rejects(engine.runTurn({ sessionKey, principal, prompt: "Request a reply" }), { message: "Pi model request failed" });
  const record = db.getSessionByKey(sessionKey);
  assert.ok(record);
  assert.equal(db.getBackendHandle(record.sessionId, "pi"), null);
});

test("Pi retries runtime creation on the next turn after a rejection", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, start } = await fixture(t, "pi");
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => "Recovered"));
  await start();
  const failure = new Error("Transient runtime initialization failure");
  const create = t.mock.method(ModelRuntime, "create", async () => { throw failure; });
  const run = (prompt: string) => engine.runTurn({ sessionKey: "pi:runtime-retry", principal, prompt });
  await assert.rejects(run("First attempt"), (err) => err === failure);
  create.mock.restore();
  assert.equal((await run("Try again")).text, "Recovered");
});

test("Pi rejects silent and keepalive-only streams, even during a late abort", { timeout: 10_000 }, async (t) => {
  for (const scenario of ["silent", "comment", "parsed", "late abort"] as const) await t.test(scenario, async (t) => {
    const { cfg, db, engine, start } = await fixture(t, "pi");
    const user = new AbortController();
    let request = 0;
    const baseUrl = await piFixtureEndpoint(t, () => ++request === 2 ? {
      text: "late reply",
      async stream(res, emitDelta) {
        await stallFixtureStream(res, scenario === "late abort" ? "silent" : scenario, idleTimeoutSec * 4000);
        if (!res.destroyed) emitDelta("late reply");
      },
    } : "ready");
    configurePiFixture(cfg, baseUrl);
    await start();
    const run = (prompt: string, signal?: AbortSignal) => engine.runTurn({ sessionKey: "pi:idle", principal, prompt, signal });
    const { sessionId } = await run("Warm up");
    const previous = db.loadPiSession(sessionId);
    assert.ok(previous);
    assert.ok(db.getBackendHandle(sessionId, "pi")?.nativeHandleId);
    // The stream stalls before any content: only the first-token deadline can end it.
    cfg.runtime.streamFirstTokenTimeoutSec = idleTimeoutSec;
    cfg.runtime.streamIdleTimeoutSec = 60;
    cfg.runtime.streamStallMaxRetries = 0; // Fresh-session stall retries are covered separately.
    // A stall trips the route breaker and nothing bypasses a cooling route; this proof is about the runner's stall
    // handling, so the "Recover" turn runs with no cooldown.
    cfg.runtime.failover = { cooldownBaseSec: 0, cooldownMaxSec: 0 };
    let steering: Promise<boolean> | undefined;
    if (scenario === "late abort") {
      const abort = AgentSession.prototype.abort;
      t.mock.method(AgentSession.prototype, "abort", async function (this: AgentSession) {
        // Stall is already latched, but the caller hasn't aborted and Pi is still busy.
        steering = engine.steer(sessionId, "Too late");
        const teardown = abort.call(this);
        // Let the runner start stall teardown, then abort before it settles.
        await Promise.resolve();
        user.abort();
        await teardown;
      });
    }
    await assert.rejects(run("Stall this stream", user.signal), (error) =>
      error instanceof StreamIdleError && error.code === "STREAM_IDLE_TIMEOUT" && error.retryable === true);
    if (scenario === "late abort") assert.equal(await steering, false);
    assert.equal(user.signal.aborted, scenario === "late abort");
    assert.equal(db.getBackendHandle(sessionId, "pi"), null);
    assert.ok((db.loadPiSession(sessionId)?.entries.length ?? 0) > previous.entries.length);
    assert.equal((await run("Recover")).text, "ready");
  });
});

test("Pi excludes prompt preflight from stream idle and forwards preflight abort to the new run", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, start } = await fixture(t, "pi");
  let requests = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => { requests++; return "provider reply"; }));
  cfg.runtime.streamIdleTimeoutSec = idleTimeoutSec;
  await start();
  const prompt = AgentSession.prototype.prompt;
  const controller = new AbortController();
  t.mock.method(AgentSession.prototype, "prompt", async function (this: AgentSession, ...args: Parameters<typeof prompt>) {
    // Hold the SDK at prompt entry, before it has an abortable agent run.
    if (args[0] === "cancel before run") controller.abort();
    else await delay(idleTimeoutSec * 2000);
    return prompt.apply(this, args);
  });
  const run = (prompt: string, signal?: AbortSignal) =>
    engine.runTurn({ sessionKey: "pi:preflight", principal, prompt, signal });
  assert.equal((await run("slow preflight")).text, "provider reply");
  assert.equal((await run("cancel before run", controller.signal)).aborted, true);
  assert.equal(requests, 1);
});

test("Pi gives hidden compaction streams bounded grace despite late message updates", { timeout: 12_000 }, async (t) => {
  const inMemory = SettingsManager.inMemory;
  t.mock.method(SettingsManager, "inMemory", (settings?: Parameters<typeof inMemory>[0]) =>
    inMemory({ ...settings, compaction: { enabled: true, reserveTokens: 128, keepRecentTokens: 40 } }));
  for (const hung of [false, true]) await t.test(hung ? "hung summary" : "slow healthy summary", async (t) => {
    const { cfg, db, engine, start } = await fixture(t, "pi");
    const subscribe = AgentSession.prototype.subscribe;
    let lastUpdate: Extract<AgentSessionEvent, { type: "message_update" }> | undefined;
    let deliveredLateUpdate = false;
    t.mock.method(AgentSession.prototype, "subscribe", function (this: AgentSession, listen: Parameters<typeof subscribe>[0]) {
      return subscribe.call(this, (event) => {
        listen(event);
        if (event.type === "message_update" && event.assistantMessageEvent.type === "text_delta") lastUpdate = event;
        if (event.type === "compaction_start" && lastUpdate) {
          deliveredLateUpdate = true;
          listen(lastUpdate);
        }
      });
    });
    let replies = 0;
    let summaries = 0;
    let onSummaryClose!: (disconnected: boolean) => void;
    const summaryClosed = new Promise<boolean>((resolve) => { onSummaryClose = resolve; });
    configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
      if (JSON.stringify(body.input).includes("<conversation>")) {
        summaries++;
        return { text: "compacted history", async stream(res, emitDelta) {
          res.once("close", () => { onSummaryClose(!res.writableEnded); });
          await stallFixtureStream(res, "silent", idleTimeoutSec * (hung ? 14_000 : 2400));
          if (!res.destroyed) emitDelta("compacted history");
        } };
      }
      return { text: ++replies === 1 ? "old history" : "current reply", inputTokens: replies === 1 ? 10 : 1000 };
    }));
    cfg.runtime.providers["idle-fixture"].models![0].contextWindow = 1024;
    cfg.runtime.streamIdleTimeoutSec = idleTimeoutSec;
    await start();
    const run = (prompt: string) => engine.runTurn({ sessionKey: "pi:compaction", principal, prompt });
    const { sessionId } = await run("Old turn");
    const next = run(`Current turn ${"context ".repeat(100)}`);
    if (hung) {
      await assert.rejects(next, StreamIdleError);
      assert.equal(await summaryClosed, true);
    } else {
      assert.equal((await next).text, "current reply");
      const entries = db.loadPiSession(sessionId)?.entries as Array<{ type: string; summary?: string }> | undefined;
      assert.ok(entries?.some((entry) => entry.type === "compaction" && entry.summary === "compacted history"));
    }
    assert.equal(summaries, 1);
    assert.ok(deliveredLateUpdate);
  });
});

test("Pi's stream idle watchdog pauses during a tool lasting five idle windows", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, tools, start } = await fixture(t, "pi");
  let request = 0;
  const baseUrl = await piFixtureEndpoint(t, () => ++request === 1 ? { name: "slow_tool", args: {} } : "tool complete");
  configurePiFixture(cfg, baseUrl);
  cfg.runtime.streamIdleTimeoutSec = idleTimeoutSec;
  tools.register({
    name: "slow_tool", label: "Slow tool", description: "Complete a long operation",
    parameters: { type: "object" },
    async execute(_args, { signal }) {
      await delay(idleTimeoutSec * 5000, undefined, { signal });
      return { content: [{ type: "text", text: "finished" }] };
    },
  });
  await start();
  const turn = await engine.runTurn({ sessionKey: "pi:idle-tool", principal, prompt: "Use the slow tool" });
  assert.equal(turn.text, "tool complete");
  assert.equal(turn.toolCalls?.[0]?.resultText, "finished");
});

test("Pi's stream idle watchdog recovers from missing tool end events", { timeout: 10_000 }, async (t) => {
  for (const scenario of ["nested", "assistant restart", "turn restart"] as const) await t.test(scenario, async (t) => {
    const { cfg, engine, calls, start } = await fixture(t, "pi");
    cfg.runtime.streamIdleTimeoutSec = idleTimeoutSec;
    cfg.runtime.streamStallMaxRetries = 0;
    cfg.runtime.codemode.mode = scenario === "nested" ? "on" : "off";
    let request = 0;
    configurePiFixture(cfg, await piFixtureEndpoint(t, () => {
      if (++request === 1) return scenario === "nested"
        ? { name: "codemode", args: { code: 'return await tools.lookup({ key: "probe" });' } }
        : { name: "lookup", args: { key: "probe" } };
      return { text: "partial reply", async stream(res, emitDelta) {
        emitDelta("partial");
        await stallFixtureStream(res, "silent", idleTimeoutSec * 3000);
        if (!res.destroyed) emitDelta(" reply");
      } };
    }));
    const subscribe = AgentSession.prototype.subscribe;
    let missedEnd = false;
    t.mock.method(AgentSession.prototype, "subscribe", function (this: AgentSession, listen: Parameters<typeof subscribe>[0]) {
      return subscribe.call(this, (event) => {
        // Drop the SDK's end notification at the runner boundary, leaving real tool execution and streaming intact.
        if (event.type === "tool_execution_end" && event.toolName === "lookup") {
          missedEnd = true;
          return;
        }
        // Isolate each recovery path: the nested case must rearm without either reset.
        if (missedEnd && event.type === "turn_start" && scenario !== "turn restart") return;
        if (missedEnd && event.type === "message_start" && event.message.role === "assistant" && scenario !== "assistant restart") return;
        return listen(event);
      });
    });
    await start();
    await assert.rejects(engine.runTurn({ sessionKey: "pi:idle-missed-tool-end", principal, prompt: "Look up a value" }),
      { code: "STREAM_IDLE_TIMEOUT" });
    assert.ok(missedEnd);
    assert.equal(calls.length, 1);
    assert.equal(calls[0].isCodemodeNested === true, scenario === "nested");
    assert.equal(request, 2);
  });
});

test("Pi with stream idle timeout disabled completes a quiet stream", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, start } = await fixture(t, "pi");
  const baseUrl = await piFixtureEndpoint(t, () => ({
    text: "late reply",
    async stream(res, emitDelta) {
      await stallFixtureStream(res, "silent", idleTimeoutSec * 2000);
      if (!res.destroyed) emitDelta("late reply");
    },
  }));
  configurePiFixture(cfg, baseUrl);
  cfg.runtime.streamIdleTimeoutSec = 0;
  await start();
  const turn = await engine.runTurn({ sessionKey: "pi:idle-off", principal, prompt: "Wait for the reply" });
  assert.equal(turn.text, "late reply");
  assert.ok(turn.nativeHandleId);
});

test("steady Pi SSE deltas keep a slow stream alive", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, start } = await fixture(t, "pi");
  const parts = ["One ", "piece ", "at ", "a ", "time."];
  const baseUrl = await piFixtureEndpoint(t, () => ({
    text: parts.join(""),
    async stream(res, emitDelta) {
      for (const part of parts) {
        await delay(idleTimeoutSec * 300);
        if (res.destroyed) return;
        emitDelta(part);
      }
    },
  }));
  configurePiFixture(cfg, baseUrl);
  cfg.runtime.streamIdleTimeoutSec = idleTimeoutSec;
  await start();
  const turn = await engine.runTurn({ sessionKey: "pi:idle-deltas", principal, prompt: "Stream a slow reply" });
  assert.equal(turn.text, parts.join(""));
  assert.ok(turn.nativeHandleId);
});

function statusTexts(events: TurnEvent[]): string[] {
  return events.flatMap((event) => event.type === "status" ? [event.text] : []);
}

// Every Pi session that starts a model run must be disposed by the time the turn settles.
function trackPiSessions(t: TestContext) {
  const { prompt, sendCustomMessage, dispose } = AgentSession.prototype;
  const opened = new Set<AgentSession>();
  const disposed = new Set<AgentSession>();
  t.mock.method(AgentSession.prototype, "prompt", function (this: AgentSession, ...args: Parameters<typeof prompt>) {
    opened.add(this);
    return prompt.apply(this, args);
  });
  t.mock.method(AgentSession.prototype, "sendCustomMessage", function (this: AgentSession, ...args: Parameters<typeof sendCustomMessage>) {
    opened.add(this);
    return sendCustomMessage.apply(this, args);
  });
  t.mock.method(AgentSession.prototype, "dispose", function (this: AgentSession) {
    disposed.add(this);
    return dispose.call(this);
  });
  return () => ({ opened: opened.size, disposed: disposed.size, leaked: [...opened].filter((s) => !disposed.has(s)).length });
}

// Raw history keeps each stalled partial reply for audit, while a Pi context edit omits it from projection.
function assertStalledRepliesOmitted(db: { loadPiSession(sessionId: string): { entries: unknown[] } | null | undefined }, sessionId: string,
  expected: number) {
  const entries = (db.loadPiSession(sessionId)?.entries ?? []) as Array<{ id: string; type: string; targetId?: string;
    replacement?: unknown; message?: { role: string; stopReason?: string } }>;
  const stalled = entries.filter(({ type, message }) => type === "message" && message?.role === "assistant" && message.stopReason === "aborted");
  assert.equal(stalled.length, expected);
  for (const { id } of stalled) {
    assert.ok(entries.some((entry) => entry.type === "context_edit" && entry.targetId === id && entry.replacement === null),
      `stalled reply ${id} is omitted from model context`);
  }
}

function userTexts(body: PiFixtureRequest, text: string) {
  return body.input.filter(({ role, content }) => role === "user" && JSON.stringify(content).includes(text)).length;
}

test("Pi treats response.in_progress as a keepalive, not stream progress", () => {
  assert.equal(isProviderProgress({ type: "response.in_progress", response: { id: "resp_1", status: "in_progress" } }), false);
  assert.equal(isProviderProgress({ type: "response.queued" }), false);
  for (const type of ["response.created", "response.completed", "response.output_item.added", "response.output_item.done",
    "response.content_part.added", "response.content_part.done", "content_block_start", "content_block_stop", "message_start", "message_stop"]) {
    assert.equal(isProviderProgress({ type }), true, type);
  }
  // Content deltas re-arm the watchdog only through Pi's stateful merged stream (message_update).
  assert.equal(isProviderProgress({ type: "response.output_text.delta", delta: "x" }), false);
  assert.equal(isProviderProgress({ type: "response.reasoning_summary_text.delta", delta: "x" }), false);
  assert.equal(isProviderProgress({ type: "response.function_call_arguments.delta", delta: "{" }), false);
  assert.equal(isProviderProgress({ type: "content_block_delta", delta: { type: "text_delta", text: "x" } }), false);
  assert.equal(isProviderProgress({ type: "message_delta", delta: { stop_reason: "end_turn", stop_sequence: null } }), false);
  assert.equal(isProviderProgress({ type: "response.output_item.added.extra" }), false);
  assert.equal(isProviderProgress({ type: "ping" }), false);
});

test("Pi's stream idle watchdog fires through repeated response.in_progress keepalives", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, start } = await fixture(t, "pi");
  let keepalives = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => ({
    text: "never finishes",
    async stream(res, emitDelta) {
      res.write(`event: response.reasoning_summary_text.delta\ndata: ${JSON.stringify({
        type: "response.reasoning_summary_text.delta", output_index: 0, delta: "thinking" })}\n\n`);
      emitDelta("partial");
      // Like codex-lb while the upstream Responses stream hangs: a synthetic in_progress every tick, forever.
      while (!res.destroyed) {
        res.write(`event: response.in_progress\ndata: ${JSON.stringify({
          type: "response.in_progress", response: { id: "resp_hung", status: "in_progress" } })}\n\n`);
        keepalives++;
        await delay(20);
      }
    },
  })));
  Object.assign(cfg.runtime, { streamIdleTimeoutSec: idleTimeoutSec, streamStallMaxRetries: 0 });
  await start();
  const started = performance.now();
  const deadline = new AbortController();
  t.after(() => deadline.abort());
  await assert.rejects(Promise.race([
    engine.runTurn({ sessionKey: "pi:in-progress", principal, prompt: "Hang politely" }),
    delay(idleTimeoutSec * 8000, undefined, { signal: deadline.signal })
      .then(() => assert.fail("response.in_progress keepalives kept resetting the stream idle watchdog")),
  ]), (error) => error instanceof StreamIdleError && error.message === `Provider stream stalled for ${idleTimeoutSec}s`);
  deadline.abort();
  const elapsed = performance.now() - started;
  assert.ok(elapsed < idleTimeoutSec * 4000, `watchdog took ${elapsed}ms`);
  assert.ok(keepalives >= idleTimeoutSec * 1000 / 20 / 2, `only ${keepalives} keepalives were sent`);
});

test("Pi waits for the first token on its own deadline, which heartbeats and announcements never extend", { timeout: 15_000 }, async (t) => {
  const reasoning = { type: "reasoning", id: "rs_quiet", summary: [] };
  for (const [name, firstTokenSec, thinksForSec, stalls] of [
    ["longer than the idle timeout", 60, idleTimeoutSec * 3, false],
    ["unlimited at 0", 0, idleTimeoutSec * 3, false],
    ["expired", idleTimeoutSec, 60, true],
  ] as const) await t.test(name, async (t) => {
    const { cfg, engine, start } = await fixture(t, "pi");
    configurePiFixture(cfg, await piFixtureEndpoint(t, () => ({ text: "answer", async stream(res, emitDelta) {
      const emit = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
      emit("response.output_item.added", { output_index: 1, item: reasoning });
      const until = performance.now() + thinksForSec * 1000;
      while (!res.destroyed && performance.now() < until) {
        emit("response.in_progress", { response: { id: "resp_quiet", status: "in_progress" } });
        await delay(20);
      }
      if (!res.destroyed) emitDelta("answer");
    } })));
    Object.assign(cfg.runtime, { streamFirstTokenTimeoutSec: firstTokenSec, streamIdleTimeoutSec: stalls ? 60 : idleTimeoutSec, streamStallMaxRetries: 0 });
    await start();
    const run = engine.runTurn({ sessionKey: "pi:first-token", principal, prompt: "Think first" });
    if (!stalls) return assert.equal((await run).text, "answer");
    const started = performance.now();
    await assert.rejects(run, (error) => error instanceof StreamIdleError && error.message === `Provider stream stalled for ${firstTokenSec}s`);
    assert.ok(performance.now() - started < idleTimeoutSec * 4000);
  });
});

test("Pi logs every stall retry to stderr with its phase, even without an event consumer", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, start } = await fixture(t, "pi");
  let request = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => ++request > 2 ? "recovered" : { text: "unused", async stream(res, emitDelta) {
    if (request === 2) emitDelta("partial");
    await stallFixtureStream(res, "silent", 20_000);
  } }));
  Object.assign(cfg.runtime, { streamFirstTokenTimeoutSec: idleTimeoutSec * 1.5, streamIdleTimeoutSec: idleTimeoutSec,
    streamStallMaxRetries: 2, streamStallRetryDelayMs: 0 });
  await start();
  const warn = t.mock.method(console, "warn", () => {});
  const stdout = t.mock.method(console, "log", () => {});
  const result = await engine.runTurn({ sessionKey: "pi:stall-log", principal, prompt: "Answer" });
  assert.equal(result.text, "recovered");
  const logged = warn.mock.calls.filter(({ arguments: [message] }) => message === "[pi] stream stall retry").map(({ arguments: [, info] }) => info);
  assert.equal(stdout.mock.callCount(), 0);
  assert.deepEqual(logged.map(({ elapsedMs, lastEvent, ...info }) => info), [
    { phase: "first-token", timeoutSec: idleTimeoutSec * 1.5 }, { phase: "streaming", timeoutSec: idleTimeoutSec },
  ].map((info, i) => ({ sessionId: result.sessionId, runId: result.runId, attempt: i + 1, maxRetries: 2, reason: "STREAM_IDLE_TIMEOUT", ...info })));
  for (const { elapsedMs, timeoutSec } of logged) assert.ok(elapsedMs >= timeoutSec * 1000 - 20 && elapsedMs < timeoutSec * 1000 + 3_000, `${elapsedMs}ms`);
  assert.deepEqual(logged.map(({ lastEvent }) => lastEvent), ["text_start", "text_delta"]);
});

test("Pi retries a stalled first model call on a fresh session without duplicating the prompt", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, start } = await fixture(t, "pi");
  const bodies: PiFixtureRequest[] = [];
  let stalledClosed: Promise<boolean> | undefined;
  configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
    bodies.push(body);
    if (bodies.length > 1) return bodies.length === 2 ? "recovered" : "follow-up reply";
    return { text: "unused", async stream(res, emitDelta) {
      stalledClosed = new Promise((resolve) => res.once("close", () => resolve(!res.writableEnded)));
      emitDelta("partial stalled draft");
      await stallFixtureStream(res, "silent", idleTimeoutSec * 20_000);
    } };
  }));
  Object.assign(cfg.runtime, { streamIdleTimeoutSec: idleTimeoutSec, streamStallMaxRetries: 2, streamStallRetryDelayMs: 50 });
  const sessions = trackPiSessions(t);
  await start();
  const events: TurnEvent[] = [];
  const sessionKey = "pi:stall-first-call";
  const result = await engine.runTurn({ sessionKey, principal, prompt: "Answer once", onEvent: (event) => events.push(event) });
  assert.equal(result.text, "recovered");
  assert.ok(result.nativeHandleId);
  assert.equal(await stalledClosed, true, "the stalled transport is closed");
  assert.deepEqual(statusTexts(events), [`Model provider stalled (${idleTimeoutSec}s) — reconnecting (retry 1/2)...`]);
  assert.equal(bodies.length, 2);
  assert.equal(userTexts(bodies[1], "Answer once"), 1);
  assert.doesNotMatch(JSON.stringify(bodies[1].input), /partial stalled draft|stream stalled/);
  assert.equal(bodies[1].input.at(-1)?.role, "user");
  assert.deepEqual(sessions(), { opened: 2, disposed: 2, leaked: 0 });
  assertStalledRepliesOmitted(db, result.sessionId, 1);
  assert.match(JSON.stringify(db.loadPiSession(result.sessionId)), /partial stalled draft/, "raw audit history keeps the partial reply");
  // An idle stall is an unexpected end, never "degenerate whitespace".
  assert.match(JSON.stringify(db.loadPiSession(result.sessionId)),
    /The model provider stream ended unexpectedly; its incomplete response was discarded\. Continue from the last completed step\./);
  assert.doesNotMatch(JSON.stringify(db.loadPiSession(result.sessionId)), /degenerate whitespace/);

  // The omission and the hidden retry trigger stay out of the resumed native session.
  assert.equal((await engine.runTurn({ sessionKey, principal, prompt: "Follow up" })).text, "follow-up reply");
  assert.equal(userTexts(bodies[2], "Answer once"), 1);
  assert.equal(userTexts(bodies[2], "Follow up"), 1);
  assert.match(JSON.stringify(bodies[2].input), /recovered/);
  assert.doesNotMatch(JSON.stringify(bodies[2].input), /partial stalled draft|stream stalled/);
});

test("Pi resumes stalls after completed tools without re-running them, resetting the retry budget on progress",
  { timeout: 10_000 }, async (t) => {
    const { cfg, db, engine, calls, transcripts, start } = await fixture(t, "pi");
    cfg.runtime.codemode.mode = "off";
    const bodies: PiFixtureRequest[] = [];
    const stall: PiFixtureReply = { text: "unused", async stream(res, emitDelta) {
      emitDelta("half-written answer");
      await stallFixtureStream(res, "silent", idleTimeoutSec * 20_000);
    } };
    configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
      bodies.push(body);
      return [{ name: "lookup", args: { key: "one" } }, stall, { name: "lookup", args: { key: "two" } }, stall][bodies.length - 1] ?? "finished";
    }));
    // One retry per stall: the second stall only recovers if the first step's progress reset the budget.
    Object.assign(cfg.runtime, { streamIdleTimeoutSec: idleTimeoutSec, streamStallMaxRetries: 1, streamStallRetryDelayMs: 0 });
    const sessions = trackPiSessions(t);
    await start();
    const events: TurnEvent[] = [];
    const result = await engine.runTurn({ sessionKey: "pi:stall-mid-turn", principal, prompt: "Look up two values",
      onEvent: (event) => events.push(event) });
    assert.equal(result.text, "finished");
    assert.equal(bodies.length, 5);
    assert.equal(calls.length, 2, "completed tools are not executed again");
    assert.deepEqual(result.toolCalls?.map(({ args, resultText }) => [args.key, resultText]), [["one", "test-user:one"], ["two", "test-user:two"]]);
    assert.equal(events.filter(({ type }) => type === "tool_start").length, 2);
    assert.deepEqual(statusTexts(events), Array(2).fill(`Model provider stalled (${idleTimeoutSec}s) — reconnecting (retry 1/1)...`));
    // Each retry sends exactly the request that stalled: it continues from the last tool result.
    assert.deepEqual(bodies[2].input, bodies[1].input);
    assert.deepEqual(bodies[4].input, bodies[3].input);
    assert.equal(bodies[2].input.at(-1)?.type, "function_call_output");
    assert.equal(bodies[4].input.filter(({ type }) => type === "function_call_output").length, 2);
    assert.equal(userTexts(bodies[4], "Look up two values"), 1);
    assert.doesNotMatch(JSON.stringify(bodies[4].input), /half-written answer|stream stalled/);
    assert.deepEqual(sessions(), { opened: 3, disposed: 3, leaked: 0 });
    assertStalledRepliesOmitted(db, result.sessionId, 2);
    const branch = transcripts.readActiveBranch(result.sessionId)?.events ?? [];
    assert.equal(branch.filter(({ kind }) => kind === "tool_result").length, 2);
    assert.equal(branch.filter(({ kind }) => kind === "user").length, 1);
  });

test("Pi keeps wake context aligned after stall retries without splitting tool call pairs", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  const bodies: PiFixtureRequest[] = [];
  const stall: PiFixtureReply = { text: "unused", async stream(res, emitDelta) {
    emitDelta("partial");
    await stallFixtureStream(res, "silent", idleTimeoutSec * 20_000);
  } };
  configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
    bodies.push(body);
    return [{ name: "lookup", args: { key: "ctx" } }, stall][bodies.length - 1] ?? "done";
  }));
  Object.assign(cfg.runtime, { streamIdleTimeoutSec: idleTimeoutSec, streamStallMaxRetries: 1, streamStallRetryDelayMs: 0 });
  engine.registerWakeContributor({ id: "ctx-test", contribute: async () => ({ contextBlocks: ["WAKE_CONTEXT_MARKER"] }) });
  await start();
  const result = await engine.runTurn({ sessionKey: "pi:stall-wake-ctx", principal, prompt: "Check wake ctx" });
  assert.equal(result.text, "done");
  assert.equal(bodies.length, 3);
  // After the stall retry, the wake context must stay right after the user prompt, never between function_call and function_call_output.
  const input = bodies[2].input;
  const wakeIdx = input.findIndex((item) => JSON.stringify(item).includes("WAKE_CONTEXT_MARKER"));
  const callIdx = input.findIndex((item) => item.type === "function_call");
  const outIdx = input.findIndex((item) => item.type === "function_call_output");
  assert.ok(wakeIdx > 0 && wakeIdx < callIdx && callIdx + 1 === outIdx, `unexpected message order: wake=${wakeIdx}, call=${callIdx}, out=${outIdx}`);
});

test("Pi fails cleanly after exhausting stall retries, and a caller abort cancels the retry delay", { timeout: 15_000 }, async (t) => {
  for (const scenario of ["exhausted", "disabled", "abort during delay"] as const) await t.test(scenario, async (t) => {
    const { cfg, db, engine, start } = await fixture(t, "pi");
    let requests = 0;
    configurePiFixture(cfg, await piFixtureEndpoint(t, () => {
      requests++;
      return { text: "unused", async stream(res, emitDelta) {
        emitDelta("draft");
        await stallFixtureStream(res, "silent", idleTimeoutSec * 20_000);
      } };
    }));
    const retryDelayMs = scenario === "abort during delay" ? 5_000 : 10;
    Object.assign(cfg.runtime, { streamIdleTimeoutSec: idleTimeoutSec,
      streamStallMaxRetries: scenario === "disabled" ? 0 : 2, streamStallRetryDelayMs: retryDelayMs });
    const sessions = trackPiSessions(t);
    await start();
    const user = new AbortController();
    const events: TurnEvent[] = [];
    const sessionKey = `pi:stall-${scenario}`;
    const run = engine.runTurn({ sessionKey, principal, prompt: "Keep trying", signal: user.signal, onEvent(event) {
      events.push(event);
      if (event.type === "status" && scenario === "abort during delay") setTimeout(() => user.abort(), 30);
    } });
    const started = performance.now();
    if (scenario === "abort during delay") {
      const result = await run;
      assert.equal(result.aborted, true);
      assert.ok(performance.now() - started < retryDelayMs / 2, "the retry delay is cancelled");
      assert.equal(requests, 1);
      assert.equal(statusTexts(events).length, 1);
    } else {
      await assert.rejects(run, (error) => error instanceof StreamIdleError && error.message === `Provider stream stalled for ${idleTimeoutSec}s`);
      const retries = scenario === "disabled" ? 0 : 2;
      assert.equal(requests, retries + 1);
      assert.deepEqual(statusTexts(events), Array.from({ length: retries }, (_, i) =>
        `Model provider stalled (${idleTimeoutSec}s) — reconnecting (retry ${i + 1}/2)...`));
    }
    const { sessionId } = db.getSessionByKey(sessionKey)!;
    assert.equal(engine.activeTurnSignal(sessionId), undefined);
    assert.equal(db.getBackendHandle(sessionId, "pi"), null);
    assert.deepEqual(sessions(), { opened: requests, disposed: requests, leaked: 0 });
  });
});

test("whitespace run tracker counts raw and JSON-escaped whitespace across chunk boundaries", () => {
  const feed = (limit: number, chunks: string[]) => {
    const tracker = new WhitespaceRunTracker(limit);
    return chunks.map((chunk) => tracker.push(chunk));
  };
  // Raw whitespace and every escape form count as one unit each.
  assert.deepEqual(feed(8, [" \t\r\n", "\\t\\r\\n", "\\u0020"]).map(({ degenerate }) => degenerate), [false, false, false]);
  assert.equal(feed(8, [" \t\r\n", "\\t\\r\\n", "\\u0020\\u0009"]).at(-1)?.degenerate, true);
  assert.equal(feed(3, ["\\u000A\\u000d\\U0020".replace("\\U", "\\u"), " "]).at(-1)?.degenerate, true);
  // Escapes split mid-sequence across chunks still count, and only once the escape completes.
  assert.deepEqual(feed(2, ["\\", "u0", "02", "0", "\\", "t", " "]).map(({ degenerate, meaningful }) => [degenerate, meaningful]),
    [[false, false], [false, false], [false, false], [false, false], [false, false], [false, false], [true, false]]);
  // Any other unit resets the run: text, an escaped backslash before "n", a non-whitespace escape, or a quote.
  for (const breaker of ["x", "\\\\n", "\\u0041", "\\\"", "\\/"]) {
    const [, middle, last] = feed(4, ["    ", breaker, "    "]);
    assert.equal(middle.meaningful, true, breaker);
    assert.equal(last.degenerate, false, breaker);
  }
  // A limit of 0 never latches, but still reports whether a chunk carried content.
  assert.deepEqual(feed(0, [" ".repeat(100_000), "a"]), [{ meaningful: false, degenerate: false }, { meaningful: true, degenerate: false }]);
  // Each content block is its own tracker; one push is linear in the chunk.
  const huge = new WhitespaceRunTracker(512);
  const started = performance.now();
  assert.equal(huge.push("\\u0020 \\t".repeat(200_000)).degenerate, true);
  assert.ok(performance.now() - started < 1_000);
});

test("tool error collapsing bounds argumentsError and error results without touching valid output", () => {
  const junk = "Expected ',' or '}' after property value in JSON at position 9\n\n{\"code\":\"" + " ".repeat(131_072);
  const bounded = collapseErrorText(junk, 4096);
  assert.ok(bounded.length <= 4096, `${bounded.length}`);
  assert.ok(bounded.startsWith("Expected ',' or '}' after property value in JSON at position 9"));
  assert.match(bounded, new RegExp(`\\[truncated \\d+ of ${junk.length} chars to 4096\\]`));
  assert.equal(collapseErrorText(junk, 0), junk);
  assert.equal(collapseErrorText("short", 4096), "short");
  assert.equal(collapseToolErrorContent([{ type: "text", text: "plain failure" }], 0), undefined);
  const usage = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } };
  const assistant: AssistantMessage = { role: "assistant", api: "openai-responses", provider: "p", model: "m", usage, stopReason: "toolUse",
    timestamp: 0, content: [{ type: "toolCall", id: "call_1", name: "codemode", arguments: {}, argumentsError: junk },
      { type: "toolCall", id: "call_2", name: "lookup", arguments: { key: " ".repeat(10_000) } }] };
  const collapsed = collapseToolErrors(assistant, 4096);
  assert.ok(collapsed?.role === "assistant");
  const [malformed, valid] = collapsed.content;
  assert.ok(malformed.type === "toolCall" && malformed.id === "call_1" && (malformed.argumentsError?.length ?? 0) <= 4096);
  assert.deepEqual(valid, assistant.content[1], "valid arguments are never mutated");
  const result = (isError: boolean) => ({ role: "toolResult" as const, toolCallId: "call_1", toolName: "codemode", isError, timestamp: 0,
    content: [{ type: "text" as const, text: junk }, { type: "image" as const, data: "AAAA", mimeType: "image/png" }] });
  const failed = collapseToolErrors(result(true), 4096);
  assert.ok(failed?.role === "toolResult" && failed.toolCallId === "call_1");
  assert.ok(failed.content[0].type === "text" && failed.content[0].text.length <= 4096);
  assert.deepEqual(failed.content[1], result(true).content[1]);
  assert.equal(collapseToolErrors(result(false), 4096), undefined, "successful output is left to its own limits");
  assert.equal(collapseToolErrors(result(true), 0), undefined);
});

test("codemode nested images merge into the outer result without duplicating script images", () => {
  const image = (data: string) => ({ type: "image" as const, data, mimeType: "image/png" });
  const output = { content: [{ type: "text" as const, text: "done" }, image("A")], details: {} };
  assert.equal(withNestedImages(output, []), output);
  assert.equal(withNestedImages(output, [image("A")]), output);
  // Images rank by their last capture. The script re-emitted A, captured before B: B is newer and goes last.
  assert.deepEqual(withNestedImages(output, [image("A"), image("B"), image("B"), { ...image("B"), mimeType: "image/jpeg" }]).content,
    [...output.content, image("B"), { ...image("B"), mimeType: "image/jpeg" }]);
  // The script re-emitted B, the newest capture: the older A goes before it, and before Pi's saved-path label.
  const labelled = { content: [{ type: "text" as const, text: "done" }, { type: "text" as const, text: "[Image saved to /tmp/b.png (image/png, 1 KB)]" },
    image("B"), { type: "text" as const, text: "tail" }], details: {} };
  assert.deepEqual(withNestedImages(labelled, [image("A"), image("B")]).content,
    [labelled.content[0], image("A"), ...labelled.content.slice(1)]);
  // A, B, A ranks A newest.
  assert.deepEqual(withNestedImages({ content: [], details: {} }, [image("A"), image("B"), image("A")]).content, [image("B"), image("A")]);
  // An image only the script produced (never captured) is newer than every capture.
  const generated = { content: [{ type: "text" as const, text: "[Image saved to /tmp/g.png (image/png, 1 KB)]" }, image("G")], details: {} };
  assert.deepEqual(withNestedImages(generated, [image("A"), image("B")]).content, [image("A"), image("B"), ...generated.content]);
});

/** Streams raw function-call argument text and completes the response, unless the stream is left open. */
function rawToolCallReply(name: string, callId: string, chunks: () => AsyncIterable<string>, sent?: { chunks: number }): PiFixtureReply {
  return { text: "", async stream(res) {
    const emit = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
    const item = { type: "function_call", id: `fc_${callId}`, call_id: callId, name, arguments: "", status: "in_progress" };
    emit("response.output_item.added", { output_index: 1, item });
    let args = "";
    for await (const delta of chunks()) {
      if (res.destroyed) return;
      args += delta;
      if (sent) sent.chunks++;
      emit("response.function_call_arguments.delta", { output_index: 1, item_id: item.id, delta });
    }
    const done = { ...item, arguments: args, status: "completed" };
    emit("response.function_call_arguments.done", { output_index: 1, item_id: item.id, arguments: args });
    emit("response.output_item.done", { output_index: 1, item: done });
    emit("response.completed", { response: { id: `response_${callId}`, status: "completed", output: [done],
      usage: { input_tokens: 10, output_tokens: 5 } } });
    res.end();
  } };
}

/** A degenerate codemode-style argument stream: raw and escaped whitespace, split escapes, forever. */
function degenerateArguments(res: { destroyed: boolean }) {
  return async function* () {
    yield '{"code":"await tools.lookup({ key: \\"x\\" });';
    const pieces = ["  ", "\\t\\n", "\\u00", "20", " \t", "\\r\\n", "\\u0009", "\n"];
    for (let i = 0; !res.destroyed && i < 1_000_000; i++) {
      yield pieces[i % pieces.length];
      if (i % 4 === 3) await delay(1);
    }
  };
}

function degenerateReply(sent?: { chunks: number; closed?: Promise<boolean> }): PiFixtureReply {
  const reply = { text: "", async stream(res: ServerResponse, emitDelta: (delta: string) => void) {
    if (sent) sent.closed = new Promise((resolve) => res.once("close", () => resolve(!res.writableEnded)));
    await (rawToolCallReply("lookup", `call_ws_${Math.random().toString(36).slice(2)}`, degenerateArguments(res), sent) as {
      stream: (res: ServerResponse, emitDelta: (delta: string) => void) => Promise<void> }).stream(res, emitDelta);
  } };
  return reply;
}

test("Pi aborts degenerate whitespace tool arguments and resumes after the last completed tool", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, calls, start, transcripts } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  const bodies: PiFixtureRequest[] = [];
  const sent = { chunks: 0 } as { chunks: number; closed?: Promise<boolean> };
  configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
    bodies.push(body);
    return [{ name: "lookup", args: { key: "one" } }, degenerateReply(sent)][bodies.length - 1] ?? "finished";
  }));
  // The idle watchdog is far away: only the degeneracy guard can end the hung stream in time.
  Object.assign(cfg.runtime, { streamIdleTimeoutSec: 60, streamStallMaxRetries: 2, streamStallRetryDelayMs: 0,
    streamDegeneracyMaxWhitespaceChars: 64 });
  const sessions = trackPiSessions(t);
  await start();
  const events: TurnEvent[] = [];
  const started = performance.now();
  const result = await engine.runTurn({ sessionKey: "pi:degenerate", principal, prompt: "Look it up",
    onEvent: (event) => events.push(event) });
  assert.equal(result.text, "finished");
  assert.ok(performance.now() - started < 5_000);
  assert.equal(await sent.closed, true, "the degenerate transport is closed");
  assert.ok(sent.chunks < 2_000, `${sent.chunks} chunks streamed before the abort`);
  assert.equal(calls.length, 1, "completed tools are not executed again");
  assert.deepEqual(statusTexts(events), ["Model provider emitted degenerate whitespace — reconnecting (retry 1/2)..."]);
  assert.match(JSON.stringify(db.loadPiSession(result.sessionId)),
    /The model provider stream emitted degenerate whitespace; its incomplete response was discarded/);
  // The retry keeps the cached prefix, drops the aborted partial, and appends one corrective hint instead of re-sampling blind.
  assert.deepEqual(bodies[2].input.slice(0, -1), bodies[1].input);
  assert.equal(bodies[2].input.at(-2)?.type, "function_call_output");
  assert.match(JSON.stringify(bodies[2].input.at(-1)), /compact output and tool arguments: no padding/);
  assert.doesNotMatch(JSON.stringify(bodies[2].input), /call_ws_/);
  assert.deepEqual(sessions(), { opened: 2, disposed: 2, leaked: 0 });
  assertStalledRepliesOmitted(db, result.sessionId, 1);
  const branch = transcripts.readActiveBranch(result.sessionId)?.events ?? [];
  assert.equal(branch.filter(({ kind }) => kind === "tool_result").length, 1);
});

test("whitespace never re-arms the idle watchdog, and a zero degeneracy limit leaves only the watchdog", { timeout: 15_000 }, async (t) => {
  for (const limit of [0, 64]) await t.test(`streamDegeneracyMaxWhitespaceChars=${limit}`, async (t) => {
    const { cfg, engine, start } = await fixture(t, "pi");
    let whitespace = 0;
    configurePiFixture(cfg, await piFixtureEndpoint(t, () => ({ text: "unused", async stream(res, emitDelta) {
      emitDelta("Thinking it over");
      while (!res.destroyed) {
        emitDelta(" \n\t  ");
        whitespace++;
        await delay(20);
      }
    } })));
    Object.assign(cfg.runtime, { streamIdleTimeoutSec: idleTimeoutSec, streamStallMaxRetries: 0, streamDegeneracyMaxWhitespaceChars: limit });
    await start();
    const started = performance.now();
    await assert.rejects(engine.runTurn({ sessionKey: `pi:whitespace-${limit}`, principal, prompt: "Hang on whitespace" }),
      limit ? StreamDegeneracyError : StreamIdleError);
    const elapsed = performance.now() - started;
    if (limit) assert.ok(elapsed < idleTimeoutSec * 1000, `the guard fired after ${elapsed}ms`);
    else {
      assert.ok(elapsed < idleTimeoutSec * 4000, `watchdog took ${elapsed}ms`);
      assert.ok(whitespace >= idleTimeoutSec * 1000 / 20 / 2, `only ${whitespace} whitespace deltas were sent`);
    }
  });
});

test("a length-truncated tool call does not reset the consecutive degeneracy retry budget", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, calls, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  const bodies: PiFixtureRequest[] = [];
  configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
    bodies.push(body);
    return [degenerateReply(), { calls: [{ name: "lookup", args: { key: "cut" } }], truncated: true }, degenerateReply()][bodies.length - 1]
      ?? "should not be reached";
  }));
  Object.assign(cfg.runtime, { streamIdleTimeoutSec: 60, streamStallMaxRetries: 1, streamStallRetryDelayMs: 0,
    streamDegeneracyMaxWhitespaceChars: 64 });
  await start();
  const events: TurnEvent[] = [];
  await assert.rejects(engine.runTurn({ sessionKey: "pi:degenerate-length", principal, prompt: "Try",
    onEvent: (event) => events.push(event) }), StreamDegeneracyError);
  assert.equal(bodies.length, 3);
  assert.equal(calls.length, 0, "a truncated tool call never executes");
  assert.match(JSON.stringify(bodies[2].input), /output token limit/);
  assert.deepEqual(statusTexts(events), ["Model provider emitted degenerate whitespace — reconnecting (retry 1/1)..."]);
});

test("Pi aborts runaway text+toolcall output, discards the partial, and retries with a self-healing hint", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, calls, start, transcripts } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  const bodies: PiFixtureRequest[] = [];
  const sent = { chunks: 0 } as { chunks: number; closed?: Promise<boolean> };
  const runawayReply: PiFixtureReply = { text: "", async stream(res, emitDelta) {
    sent.closed = new Promise((resolve) => res.once("close", () => resolve(!res.writableEnded)));
    const emit = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
    // 70 chars of text_delta alone is under the 120-char limit; combined with toolcall_delta it exceeds it.
    emitDelta("n".repeat(70));
    const item = { type: "function_call", id: "fc_runaway", call_id: "call_runaway_1", name: "lookup", arguments: "", status: "in_progress" };
    emit("response.output_item.added", { output_index: 1, item });
    for (let i = 0; !res.destroyed && i < 10_000; i++) {
      sent.chunks++;
      emit("response.function_call_arguments.delta", { output_index: 1, item_id: item.id, delta: i === 0 ? '{"key":"' : "x".repeat(20) });
      await delay(1);
    }
  } };
  configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
    bodies.push(body);
    return [{ name: "lookup", args: { key: "one" } }, runawayReply][bodies.length - 1] ?? "finished";
  }));
  Object.assign(cfg.runtime, { streamIdleTimeoutSec: 60, streamStallMaxRetries: 2, streamStallRetryDelayMs: 0,
    streamMaxResponseChars: 120 });
  const sessions = trackPiSessions(t);
  await start();
  const events: TurnEvent[] = [];
  const result = await engine.runTurn({ sessionKey: "pi:runaway-output", principal, prompt: "Look it up",
    onEvent: (event) => events.push(event) });
  assert.equal(result.text, "finished");
  assert.equal(await sent.closed, true, "the runaway transport is closed");
  assert.ok(sent.chunks < 500, `${sent.chunks} chunks streamed before the abort`);
  assert.equal(calls.length, 1, "completed tools are not executed again");
  assert.deepEqual(statusTexts(events), ["Model provider exceeded max response size (120 chars) — reconnecting (retry 1/2)..."]);
  const retryInput = JSON.stringify(bodies[2].input);
  assert.match(retryInput, /Your previous response exceeded 120 characters and was aborted as runaway output/);
  assert.match(retryInput, /Split large payloads across smaller tool calls or generate large files with a script/);
  assert.doesNotMatch(retryInput, /call_runaway_1|nnnnnnnnnn|xxxxxxxxxx/, "aborted runaway partial is omitted from retry");
  assert.deepEqual(sessions(), { opened: 2, disposed: 2, leaked: 0 });
  assertStalledRepliesOmitted(db, result.sessionId, 1);
  const branch = transcripts.readActiveBranch(result.sessionId)?.events ?? [];
  assert.equal(branch.filter(({ kind }) => kind === "tool_result").length, 1);
});

test("thinking_delta larger than streamMaxResponseChars and exact-limit output never trip the guard", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, start } = await fixture(t, "pi");
  const exactReply = "a".repeat(64);
  const longThought = "r".repeat(300);
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => ({ text: exactReply, async stream(res, emitDelta) {
    const emit = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
    const thought = { type: "reasoning", id: "rs_long", summary: [{ type: "summary_text", text: longThought }] };
    emit("response.output_item.added", { output_index: 1, item: { type: "reasoning", id: "rs_long", summary: [] } });
    for (let i = 0; i < 10; i++) emit("response.reasoning_summary_text.delta", { output_index: 1, delta: "r".repeat(30) });
    emit("response.output_item.done", { output_index: 1, item: thought });
    emitDelta(exactReply);
  } })));
  Object.assign(cfg.runtime, { streamIdleTimeoutSec: 60, streamStallMaxRetries: 0, streamMaxResponseChars: 64 });
  await start();
  const events: TurnEvent[] = [];
  const result = await engine.runTurn({ sessionKey: "pi:runaway-thinking", principal, prompt: "Think deeply",
    onEvent: (event) => events.push(event) });
  assert.equal(result.text, exactReply);
  assert.deepEqual(statusTexts(events), []);
  assert.ok(JSON.stringify(db.loadPiSession(result.sessionId)).includes(longThought),
    "thinking_delta stream was actually delivered to Pi");
});

test("streamMaxResponseChars resets per assistant message and 0 disables the guard", { timeout: 10_000 }, async (t) => {
  await t.test("multi-message turn resets budget on each assistant message", async (t) => {
    const { cfg, engine, calls, start } = await fixture(t, "pi");
    cfg.runtime.codemode.mode = "off";
    let step = 0;
    const finalReply = "c".repeat(75);
    configurePiFixture(cfg, await piFixtureEndpoint(t, () => {
      step++;
      if (step <= 2) {
        const key = `${step === 1 ? "a" : "b"}`.repeat(45);
        return rawToolCallReply("lookup", `call_step_${step}`, async function* () {
          yield '{"key":"';
          yield key;
          yield '"}';
        });
      }
      return finalReply;
    }));
    // Each message streams 55-75 chars (<= 80), while their combined total across the turn is > 180 chars.
    Object.assign(cfg.runtime, { streamIdleTimeoutSec: 60, streamStallMaxRetries: 0, streamMaxResponseChars: 80 });
    await start();
    const result = await engine.runTurn({ sessionKey: "pi:runaway-per-message", principal, prompt: "Multi step" });
    assert.equal(result.text, finalReply);
    assert.equal(calls.length, 2);
  });

  await t.test("streamMaxResponseChars=0 disables the guard and retries=0 surfaces StreamResponseLimitError when enabled", async (t) => {
    const { cfg, engine, start } = await fixture(t, "pi");
    const largeReply = "z".repeat(5_000);
    configurePiFixture(cfg, await piFixtureEndpoint(t, () => largeReply));
    Object.assign(cfg.runtime, { streamIdleTimeoutSec: 60, streamStallMaxRetries: 0, streamMaxResponseChars: 0 });
    await start();
    const ok = await engine.runTurn({ sessionKey: "pi:runaway-disabled", principal, prompt: "Big output" });
    assert.equal(ok.text, largeReply);

    cfg.runtime.streamMaxResponseChars = 100;
    await assert.rejects(engine.runTurn({ sessionKey: "pi:runaway-rejected", principal, prompt: "Big output" }),
      StreamResponseLimitError);
  });
});

test("Pi collapses malformed-argument echoes before they reach the model or SQLite", { timeout: 15_000 }, async (t) => {
  const garbage = "A".repeat(60_000);
  for (const maxToolErrorChars of [4096, 0]) await t.test(`maxToolErrorChars=${maxToolErrorChars}`, async (t) => {
    const { cfg, db, engine, calls, start } = await fixture(t, "pi");
    cfg.runtime.codemode.mode = "off";
    cfg.runtime.maxToolErrorChars = maxToolErrorChars;
    const bodies: PiFixtureRequest[] = [];
    configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
      bodies.push(body);
      switch (bodies.length) {
        // Unterminated JSON: Pi records argumentsError with the full text and fails validation with it.
        case 1: return rawToolCallReply("lookup", "call_malformed", async function* () { yield '{"key":"'; yield garbage; });
        // Valid JSON that fails the schema: the validation error echoes the arguments.
        case 2: return { name: "lookup", args: { key: { nested: true }, junk: garbage } };
        default: return "Done";
      }
    }));
    await start();
    const result = await engine.runTurn({ sessionKey: `pi:tool-errors-${maxToolErrorChars}`, principal, prompt: "Call it" });
    assert.equal(result.text, "Done");
    assert.equal(calls.length, 0);
    const outputs = bodies[2].input.filter(({ type }) => type === "function_call_output").map(({ output }) => String(output));
    assert.equal(outputs.length, 2);
    // Pi's received-arguments dump is stripped at any bound, so neither failure echoes the payload;
    // the parse error and validation paths above it survive.
    assert.match(outputs[0], /Invalid arguments for tool "lookup": Unterminated string/);
    assert.match(outputs[1], /Validation failed for tool "lookup"[\s\S]*key/);
    for (const output of outputs) {
      assert.ok(!output.includes(garbage) && !output.includes("Received arguments:\n"));
      if (maxToolErrorChars) assert.ok(output.length <= maxToolErrorChars, `${output.length}`);
    }
    // Valid arguments are kept verbatim on the replayed call; only the error echo is bounded.
    assert.ok(bodies[2].input.some(({ type, ...item }) => type === "function_call" && JSON.stringify(item).includes(garbage)));
    assert.ok(result.toolCalls?.every(({ resultText }) => !resultText.includes(garbage)));
    const sql = new DatabaseSync(db.dbPath, { readOnly: true });
    try {
      const echoes = (query: string) => (sql.prepare(query).all(result.sessionId) as { text: string }[])
        .reduce((count, { text }) => count + text.split(garbage).length - 1, 0);
      const stored = {
        entries: echoes(`SELECT entry_json AS text FROM (${piBodies}) WHERE session_id = ?`),
        payloads: echoes("SELECT payload_json AS text FROM events WHERE session_id = ?"),
        searchable: echoes("SELECT searchable_text AS text FROM events WHERE session_id = ?"),
      };
      // Bounded: only the valid call's own arguments keep the bytes (native entry + canonical tool_call payload).
      assert.deepEqual(stored, { entries: 1, payloads: 1, searchable: 0 });
    } finally { sql.close(); }
  });
});

test("Pi strips the raw received-arguments dump from short validation errors on the wire, in results, and in SQLite", { timeout: 15_000 }, async (t) => {
  const secret = "sk-SENTINEL-7f3a9c";
  for (const maxToolErrorChars of [4096, 0]) await t.test(`maxToolErrorChars=${maxToolErrorChars}`, async (t) => {
    const { cfg, db, engine, calls, start } = await fixture(t, "pi");
    cfg.runtime.codemode.mode = "off";
    cfg.runtime.maxToolErrorChars = maxToolErrorChars;
    const bodies: PiFixtureRequest[] = [];
    configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
      bodies.push(body);
      // `key` must be a string: a short schema failure whose upstream diagnostic echoes `token` verbatim.
      return bodies.length === 1 ? { name: "lookup", args: { key: { nested: true }, token: secret } } : "Done";
    }));
    await start();
    const events: TurnEvent[] = [];
    const result = await engine.runTurn({ sessionKey: `pi:received-args-${maxToolErrorChars}`, principal, prompt: "Call it",
      onEvent: (event) => events.push(event) });
    assert.equal(result.text, "Done");
    assert.equal(calls.length, 0);
    const [output] = bodies[1].input.filter(({ type }) => type === "function_call_output").map(({ output }) => String(output));
    assert.ok(output.length < 4096, "short enough that no length bound applies");
    assert.match(output, /Validation failed for tool "lookup"[\s\S]*key/, "the validation paths survive");
    assert.ok(!output.includes(secret), "wire projection");
    assert.ok(!output.includes("Received arguments:\n"));
    assert.ok(result.toolCalls?.length && result.toolCalls.every(({ resultText }) => !resultText.includes(secret)), "tool result");
    const wire = JSON.stringify(events.filter(({ type }) => type !== "tool_start"));
    assert.ok(!wire.includes(secret), "streamed tool events");
    const sql = new DatabaseSync(db.dbPath, { readOnly: true });
    try {
      const rows = (query: string) => (sql.prepare(query).all(result.sessionId) as { text: string | null }[]).map(({ text }) => text ?? "");
      const results = rows(`SELECT entry_json AS text FROM (${piBodies}) WHERE session_id = ?
        AND json_extract(entry_json, '$.message.role') = 'toolResult'`);
      assert.ok(results.length >= 1);
      for (const text of results) assert.ok(!text.includes(secret) && !text.includes("Received arguments:\\n"), "native tool result");
      const stored = rows("SELECT payload_json AS text FROM events WHERE session_id = ? AND kind = 'tool_result'");
      assert.ok(stored.length >= 1);
      for (const text of stored) assert.ok(!text.includes(secret), "canonical tool_result payload");
      for (const text of rows("SELECT searchable_text AS text FROM events WHERE session_id = ?")) assert.ok(!text.includes(secret));
    } finally { sql.close(); }
  });
});

test("Pi tool_result events keep a bounded receipt while pi_entries keeps the full result for the next turn", { timeout: 15_000 }, async (t) => {
  const output = Array.from({ length: 2_000 }, (_, i) => `row-${i}`).join(" ");
  // The search limit applies to the full result, independent of the event preview.
  for (const [eventMax, searchMax] of [[1_000, 300], [300, 0], [0, 0]]) await t.test(`event=${eventMax} search=${searchMax}`, async (t) => {
    const { cfg, db, engine, tools, start } = await fixture(t, "pi");
    cfg.runtime.codemode.mode = "off";
    Object.assign(cfg.storage, { toolResultEventMaxChars: eventMax, toolResultSearchMaxChars: searchMax });
    tools.register({ name: "dump", label: "Dump", description: "Return a large result", parameters: { type: "object" },
      async execute() { return { content: [{ type: "text", text: output }] }; } });
    const bodies: PiFixtureRequest[] = [];
    configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
      bodies.push(body);
      return bodies.length === 1 ? { name: "dump", args: {} } : "Done";
    }));
    await start();
    const sessionKey = `pi:tool-diet-${eventMax}-${searchMax}`;
    const first = await engine.runTurn({ sessionKey, principal, prompt: "Dump it" });
    const sql = new DatabaseSync(db.dbPath, { readOnly: true });
    t.after(() => sql.close());
    const [event] = sql.prepare(`SELECT payload_json, searchable_text FROM events WHERE session_id = ? AND kind = 'tool_result'`)
      .all(first.sessionId) as { payload_json: string; searchable_text: string }[];
    const payload = JSON.parse(event.payload_json);
    assert.deepEqual(payload.message, { role: "toolResult", toolCallId: payload.toolCallId, toolName: "dump", isError: false,
      timestamp: payload.message.timestamp }, "a content-free marker of Pi's own result");
    if (eventMax) {
      assert.equal(payload.text, `${output.slice(0, eventMax)}\n[… ${output.length - eventMax} more characters truncated]`);
      assert.equal(payload.textChars, output.length);
    } else {
      assert.equal(payload.text, output, "0 = unlimited");
    }
    assert.equal(event.searchable_text, searchMax ? output.slice(0, searchMax) : output);
    const fts = sql.prepare("SELECT count(*) AS n FROM events_fts WHERE events_fts MATCH ? AND session_id = ?");
    assert.equal(fts.get('"row-10"', first.sessionId)?.n, 1);
    assert.equal(fts.get('"row-1999"', first.sessionId)?.n, searchMax ? 0 : 1, "only the search limit bounds the index");
    // The full result stays in the Pi transcript and reaches the model on the resumed turn.
    assert.equal(sql.prepare(`SELECT count(*) AS n FROM (${piBodies}) WHERE session_id = ? AND instr(entry_json, ?) > 0`)
      .get(first.sessionId, output)?.n, 1);
    await engine.runTurn({ sessionKey, principal, prompt: "Again", contextStrategy: "append" });
    assert.ok(JSON.stringify(bodies.at(-1)).includes(output));
  });
});

test("Pi tool_result receipts never end on half a surrogate pair and mark image-only results", () => {
  const req = { runId: "r1" } as RunnerTurnRequest;
  const result = (content: Parameters<typeof piToolResultEvent>[0]["content"], max = 0) => piToolResultEvent({ role: "toolResult",
    toolCallId: "c1", toolName: "probe", isError: false, timestamp: 0, content }, req, "k", { toolResultEventMaxChars: max, toolResultSearchMaxChars: max });
  const clipped = result([{ type: "text", text: "ab\u{1F600}cd" }], 3); // the emoji spans UTF-16 units 2-3
  assert.equal(clipped.payload.text, "ab\n[… 4 more characters truncated]");
  assert.equal(clipped.searchableText, "ab");
  const image = { type: "image" as const, data: "AAAA", mimeType: "image/png" };
  assert.equal(result([image]).payload.text, "[image omitted]");
  assert.equal(result([image, image]).payload.text, "[2 images omitted]");
});

test("Pi anchors wake context to the turn's prompt through mid-turn steers and persists it for later turns", { timeout: 15_000 }, async (t) => {
  for (const persistWakeContext of [true, false]) await t.test(`persistWakeContext=${persistWakeContext}`, async (t) => {
    const { cfg, db, engine, tools, start } = await fixture(t, "pi");
    cfg.runtime.codemode.mode = "off";
    cfg.runtime.persistWakeContext = persistWakeContext;
    const sessionKey = `pi:wake-anchor-${persistWakeContext}`;
    tools.register({ name: "steer_probe", label: "Steer probe", description: "Steer the running turn", parameters: { type: "object" },
      async execute() {
        assert.equal(await engine.steer(db.getSessionByKey(sessionKey)!.sessionId, "Mid-turn steer"), true);
        return { content: [{ type: "text", text: "steered" }] };
      } });
    const bodies: PiFixtureRequest[] = [];
    configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
      bodies.push(body);
      return [{ name: "steer_probe", args: {} }, "First done"][bodies.length - 1] ?? "Second done";
    }));
    engine.registerWakeContributor({ id: "anchor", async contribute({ prompt }) { return { contextBlocks: [`WAKE<${prompt}>`] }; } });
    await start();
    await engine.runTurn({ sessionKey, principal, prompt: "First turn" });
    const text = (item: PiFixtureRequest["input"][number]) => JSON.stringify(item);
    const index = (input: PiFixtureRequest["input"], marker: string) => input.findIndex((item) => text(item).includes(marker));
    assert.equal(bodies.length, 2);
    // The steer lands after the tool result, and the wake block keeps its place right after the original prompt.
    assert.ok(index(bodies[1].input, "Mid-turn steer") > index(bodies[1].input, "function_call_output"));
    assert.ok(index(bodies[1].input, "function_call_output") > 0);
    assert.equal(index(bodies[1].input, "WAKE<First turn>"), index(bodies[1].input, "First turn") + 1);
    assert.deepEqual(bodies[1].input.slice(0, bodies[0].input.length), bodies[0].input, "the steer did not rewrite the cached prefix");
    await engine.runTurn({ sessionKey, principal, prompt: "Second turn" });
    const [, , next] = bodies;
    if (persistWakeContext) {
      // The previous turn's exact request is a prefix of the next one: system prompt, prompt, wake context, tools, steer.
      assert.deepEqual(next.input.slice(0, bodies[1].input.length), bodies[1].input);
      assert.equal(index(next.input, "WAKE<Second turn>"), index(next.input, "Second turn") + 1);
      const entries = db.loadPiSession(db.getSessionByKey(sessionKey)!.sessionId)?.entries as { type: string; customType?: string }[];
      assert.equal(entries.filter(({ type, customType }) => type === "custom_message" && customType === "ooda-context").length, 2);
    } else {
      assert.equal(index(next.input, "WAKE<First turn>"), -1);
      assert.equal(index(next.input, "WAKE<Second turn>"), index(next.input, "Second turn") + 1);
    }
  });
});

test("Pi persists wake context only for private audiences and replays it only to the same principal and tool grant", { timeout: 20_000 }, async (t) => {
  const text = (item: PiFixtureRequest["input"][number]) => JSON.stringify(item);
  const index = (input: PiFixtureRequest["input"], marker: string) => input.findIndex((item) => text(item).includes(marker));
  const setup = async (t: TestContext) => {
    const env = await fixture(t, "pi");
    env.cfg.runtime.codemode.mode = "off";
    env.cfg.runtime.persistWakeContext = true;
    const bodies: PiFixtureRequest[] = [];
    configurePiFixture(env.cfg, await piFixtureEndpoint(t, (body) => { bodies.push(body); return `Reply ${bodies.length}`; }));
    env.engine.registerWakeContributor({ id: "wake", async contribute({ prompt }) { return { contextBlocks: [`WAKE<${prompt}>`] }; } });
    await env.start();
    const wakeEntries = (sessionKey: string) => (env.db.loadPiSession(env.db.getSessionByKey(sessionKey)!.sessionId)?.entries as {
      type: string; customType?: string; details?: { principalKey?: unknown } }[])
      .filter(({ type, customType }) => type === "custom_message" && customType === "ooda-context");
    return { ...env, bodies, wakeEntries };
  };

  for (const chatType of ["channel", "group"] as const) await t.test(`shared ${chatType} keeps wake context ephemeral`, async (t) => {
    const { engine, bodies, wakeEntries } = await setup(t);
    const shared = { medium: "slack", workspaceId: "T1", chatType } as const;
    const sessionKey = `pi:wake-shared-${chatType}`;
    await engine.runTurn({ sessionKey, principal: { ...shared, userId: "UOWNER" }, prompt: "Owner turn" });
    await engine.runTurn({ sessionKey, principal: { ...shared, userId: "UMEMBER" }, prompt: "Member turn" });
    // Each turn still sees its own wake context, injected right after its prompt.
    assert.equal(index(bodies[0].input, "WAKE<Owner turn>"), index(bodies[0].input, "Owner turn") + 1);
    assert.equal(index(bodies[1].input, "WAKE<Member turn>"), index(bodies[1].input, "Member turn") + 1);
    // The owner's retrieval never becomes history for the next member's turn.
    assert.ok(index(bodies[1].input, "Owner turn") >= 0, "the shared conversation itself is still history");
    assert.equal(index(bodies[1].input, "WAKE<Owner turn>"), -1);
    assert.deepEqual(wakeEntries(sessionKey), []);
  });

  for (const medium of ["api", "cli"] as const) await t.test(`private ${medium} DM persists per principal and tool grant`, async (t) => {
    const { engine, bodies, wakeEntries } = await setup(t);
    const owner = { medium, chatType: "direct", userId: "owner" } as const;
    const sessionKey = `pi:wake-private-${medium}`;
    await engine.runTurn({ sessionKey, principal: owner, prompt: "First turn" });
    await engine.runTurn({ sessionKey, principal: owner, prompt: "Second turn" });
    // Same principal and grant: the previous request is a byte-identical prefix, wake context included.
    assert.deepEqual(bodies[1].input.slice(0, bodies[0].input.length), bodies[0].input);
    assert.equal(index(bodies[1].input, "WAKE<First turn>"), index(bodies[1].input, "First turn") + 1);
    const stamped = wakeEntries(sessionKey);
    assert.equal(stamped.length, 2);
    assert.ok(stamped.every(({ details }) => typeof details?.principalKey === "string" && details.principalKey === stamped[0].details?.principalKey));

    // Another principal resuming the same session sees the conversation, not the owner's retrieval.
    await engine.runTurn({ sessionKey, principal: { ...owner, userId: "intruder" }, prompt: "Third turn" });
    assert.ok(index(bodies[2].input, "Second turn") >= 0);
    assert.equal(index(bodies[2].input, "WAKE<First turn>"), -1);
    assert.equal(index(bodies[2].input, "WAKE<Second turn>"), -1);
    assert.equal(index(bodies[2].input, "WAKE<Third turn>"), index(bodies[2].input, "Third turn") + 1);

    // So does the owner under a narrower tool grant.
    await engine.runTurn({ sessionKey, principal: owner, prompt: "Fourth turn", allowedToolNames: ["lookup"] });
    for (const prior of ["First", "Second", "Third"]) assert.equal(index(bodies[3].input, `WAKE<${prior} turn>`), -1, prior);
    assert.equal(index(bodies[3].input, "WAKE<Fourth turn>"), index(bodies[3].input, "Fourth turn") + 1);

    // The original principal and grant get their own persisted context back, and nobody else's.
    await engine.runTurn({ sessionKey, principal: owner, prompt: "Fifth turn" });
    assert.equal(index(bodies[4].input, "WAKE<First turn>"), index(bodies[4].input, "First turn") + 1);
    assert.equal(index(bodies[4].input, "WAKE<Second turn>"), index(bodies[4].input, "Second turn") + 1);
    assert.equal(index(bodies[4].input, "WAKE<Third turn>"), -1);
    assert.equal(index(bodies[4].input, "WAKE<Fourth turn>"), -1);
  });

  await t.test("group, sender verification, or person changes drop the prior private wake context", async (t) => {
    const { engine, bodies, wakeEntries } = await setup(t);
    const member = { medium: "api", chatType: "direct", userId: "owner", personId: "p1", senderVerified: true,
      groups: ["finance", "eng"] } as const satisfies Principal;
    const key = (principal: Principal) => wakeContextPrincipalKey(principal, ["lookup"]);
    assert.equal(key(member), key({ ...member, groups: ["eng", "finance", "eng"] }), "group order and duplicates are irrelevant");
    for (const changed of [{ ...member, groups: ["eng"] }, { ...member, senderVerified: false }, { ...member, personId: "p2" }]) {
      assert.notEqual(key(changed), key(member), JSON.stringify(changed));
    }
    // Core resolves person and groups from identity files at execution; simulate a membership change there.
    let groups = ["finance", "eng"];
    t.mock.method(engine, "resolvePrincipalIdentity", (principal: Principal) => ({ ...principal, personId: "p1", groups }));
    const sessionKey = "pi:wake-groups";
    const verified = { medium: "api", chatType: "direct", userId: "owner", senderVerified: true } as const;
    await engine.runTurn({ sessionKey, principal: verified, prompt: "Finance turn" });
    const [stamp] = wakeEntries(sessionKey);
    // Removed from a group with user, trust tier, and tools unchanged: a new stamp, and no replay.
    groups = ["eng"];
    await engine.runTurn({ sessionKey, principal: verified, prompt: "Demoted turn" });
    assert.ok(index(bodies[1].input, "Finance turn") >= 0, "the conversation itself is still history");
    assert.equal(index(bodies[1].input, "WAKE<Finance turn>"), -1);
    assert.equal(index(bodies[1].input, "WAKE<Demoted turn>"), index(bodies[1].input, "Demoted turn") + 1);
    const stamps = wakeEntries(sessionKey).map(({ details }) => details?.principalKey);
    assert.equal(stamps.length, 2);
    assert.notEqual(stamps[1], stamp.details?.principalKey);
  });
});

test("Pi commits a shadow notebook through the native compaction hook and keeps the request pin", async (t) => {
  const inMemory = SettingsManager.inMemory;
  t.mock.method(SettingsManager, "inMemory", (settings?: Parameters<typeof inMemory>[0]) =>
    inMemory({ ...settings, compaction: { enabled: true, reserveTokens: 128, keepRecentTokens: 40 } }));
  const { cfg, db, engine, start } = await fixture(t, "pi");
  Object.assign(cfg.runtime.compaction!, { strategy: "shadow-notebook",
    shadowNotebook: { model: "fixture-model", minSessionTokens: 0, requireCodemode: false } });
  let replies = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, ({ input }) => {
    if (JSON.stringify(input).includes("Raw Observation")) return "### Turn 1 — verified old history";
    return { text: "reply", inputTokens: ++replies === 1 ? 10 : 1000 };
  }));
  cfg.runtime.providers["idle-fixture"].models[0].contextWindow = 1024;
  await start();
  const run = (prompt: string) => engine.runTurn({ sessionKey: "pi:notebook", principal, lane: "user", prompt });
  const { sessionId } = await run("Original request");
  await run("Current request " + "context ".repeat(100));
  const entries = db.loadPiSession(sessionId)!.entries as { type: string; summary?: string; customType?: string }[];
  assert.match(entries.find(e => e.type === "compaction")?.summary ?? "", /Shadow Lab Notebook.*verified old history/s);
  assert.ok(entries.some(e => e.customType === "ooda-compaction-pin"));
  const sql = new DatabaseSync(db.dbPath, { readOnly: true });
  try {
    const row = sql.prepare("SELECT payload_json, searchable_text FROM events WHERE session_id = ? AND kind = 'compaction'").get(sessionId);
    assert.ok(row);
    assert.equal(row.searchable_text, "");
    const compact = db.loadPiSession(sessionId)!.entries.find(e => (e as SessionEntry).type === "compaction") as SessionEntry;
    assert.deepEqual(JSON.parse(String(row.payload_json)), { piEntryId: compact.id });
  } finally { sql.close(); }
});

test("Pi keeps persisted wake context out of compaction summaries", { timeout: 12_000 }, async (t) => {
  const inMemory = SettingsManager.inMemory;
  t.mock.method(SettingsManager, "inMemory", (settings?: Parameters<typeof inMemory>[0]) =>
    inMemory({ ...settings, compaction: { enabled: true, reserveTokens: 128, keepRecentTokens: 40 } }));
  const { cfg, db, engine, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  cfg.runtime.persistWakeContext = true;
  const summaries: string[] = [];
  let replies = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
    const input = JSON.stringify(body.input);
    if (input.includes("<conversation>")) {
      summaries.push(input);
      return "compacted history";
    }
    return { text: ++replies === 1 ? "old history" : "current reply", inputTokens: replies === 1 ? 10 : 1000 };
  }));
  cfg.runtime.providers["idle-fixture"].models![0].contextWindow = 1024;
  engine.registerWakeContributor({ id: "wake", async contribute({ prompt }) {
    return { contextBlocks: [`WAKE<${prompt.slice(0, 8)}> retrieved owner notes`] };
  } });
  await start();
  const owner = { medium: "api", chatType: "direct", userId: "owner" } as const;
  const run = (prompt: string) => engine.runTurn({ sessionKey: "pi:wake-compaction", principal: owner, prompt });
  const { sessionId } = await run("Old turn");
  assert.equal((await run(`Current turn ${"context ".repeat(100)}`)).text, "current reply");
  assert.ok(summaries.length > 0, "compaction ran");
  assert.ok(summaries.every((input) => input.includes("Old turn")), "the conversation itself is summarized");
  for (const input of summaries) assert.doesNotMatch(input, /WAKE<|retrieved owner notes/);
  const entries = db.loadPiSession(sessionId)?.entries as { type: string; customType?: string }[];
  assert.ok(entries.some(({ type }) => type === "compaction"));
  assert.ok(entries.some(({ type, customType }) => type === "custom_message" && customType === "ooda-context"),
    "the private branch still persists its wake context");
});

test("Pi pins the verbatim request after mid-run compaction so T+1 sees it immediately", { timeout: 12_000 }, async (t) => {
  const inMemory = SettingsManager.inMemory;
  t.mock.method(SettingsManager, "inMemory", (settings?: Parameters<typeof inMemory>[0]) =>
    inMemory({ ...settings, compaction: { enabled: true, reserveTokens: 128, keepRecentTokens: 40 } }));
  const { cfg, db, engine, tools, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  tools.register({
    name: "big_probe", label: "Big Probe", description: "Returns a large probe output.",
    parameters: { type: "object", properties: {} },
    async execute() { return { content: [{ type: "text", text: "probe-data ".repeat(400) }] }; },
  });
  const requests: string[] = [];
  let compacted = false;
  let step = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
    const input = JSON.stringify(body.input);
    if (input.includes("<conversation>") || input.includes("# Conversation")) {
      compacted = true;
      return "Next Steps: stale plan";
    }
    requests.push(input);
    step++;
    if (step === 1) return { text: "old history", inputTokens: 10 };
    if (step === 2) return { name: "big_probe", args: {} };
    return { text: "done after compaction", inputTokens: 400 };
  }));
  cfg.runtime.providers["idle-fixture"].models![0].contextWindow = 1024;
  await start();
  const run = (prompt: string) => engine.runTurn({ sessionKey: "pi:compaction-pin", principal, prompt });
  const request = "Fix the exact temporal merge edge case in anon.py";
  await run("Old turn");
  const { sessionId, text } = await run(request);
  assert.equal(text, "done after compaction");
  assert.equal(compacted, true, "mid-run compaction ran before T+1");
  // requests[2] is T+1 (the very first LLM call after mid-run compaction, inside the same turn).
  assert.equal(requests.length, 3);
  assert.ok(requests[2]!.includes("Next Steps: stale plan"), "T+1 carries the compaction summary");
  assert.ok(requests[2]!.includes(`Original request (verbatim):\\n${request}`),
    "T+1 sees the verbatim request pin immediately on mid-run compaction");
  const entries = db.loadPiSession(sessionId)?.entries as { type: string; customType?: string; content?: unknown; display?: boolean }[];
  const compaction = entries.findIndex(({ type }) => type === "compaction");
  assert.ok(compaction >= 0, "compaction ran");
  const pin = entries.slice(compaction).find(({ customType }) => customType === "ooda-compaction-pin");
  assert.ok(pin, "the pin is persisted after the compaction");
  assert.equal(pin.display, false);
  assert.equal(pin.content, `Original request (verbatim):\n${request}\n\n` +
    "The recent transcript kept after the compaction summary overrides any stale 'Next Steps' or status claims in that summary.");
  await run("Next turn");
  assert.ok(requests.at(-1)!.includes("Original request (verbatim)"), "later turns replay the pin");
});

test("split JSON whitespace escapes never re-arm the idle watchdog with the degeneracy guard off", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, calls, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  let pairs = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => ({ text: "", async stream(res: ServerResponse, emitDelta: (delta: string) => void) {
    // ` ` split as `\u00` + `20`: judged chunk by chunk, `20` would look like content.
    await (rawToolCallReply("lookup", "call_split_escape", async function* () {
      yield '{"key":"x';
      while (!res.destroyed) {
        yield "\\u00";
        yield "20";
        pairs++;
        await delay(10);
      }
    }) as { stream: (res: ServerResponse, emitDelta: (delta: string) => void) => Promise<void> }).stream(res, emitDelta);
  } })));
  Object.assign(cfg.runtime, { streamIdleTimeoutSec: idleTimeoutSec, streamStallMaxRetries: 0, streamDegeneracyMaxWhitespaceChars: 0 });
  await start();
  const started = performance.now();
  await assert.rejects(engine.runTurn({ sessionKey: "pi:split-escape", principal, prompt: "Hang on split escapes" }), StreamIdleError);
  const elapsed = performance.now() - started;
  assert.ok(elapsed < idleTimeoutSec * 4000, `watchdog took ${elapsed}ms`);
  assert.ok(pairs >= idleTimeoutSec * 1000 / 10 / 4, `only ${pairs} split escapes were sent`);
  assert.equal(calls.length, 0);
});

test("tool error bounds hold for tiny caps, combined text parts and error details", () => {
  const long = "E".repeat(8_000);
  for (const cap of [1, 2, 10, 50, 100, 101, 4096]) {
    const out = collapseErrorText(long, cap);
    assert.ok(out.length <= cap && out.length > 0, `cap ${cap}: ${out.length}`);
  }
  assert.equal(collapseErrorText(long, 1), "E");
  assert.equal(collapseErrorText("Fatal: boom", 10), "Fatal: boo");

  const image = { type: "image" as const, data: "AAAA", mimeType: "image/png" };
  const parts = [{ type: "text" as const, text: "a".repeat(3000) }, image, { type: "text" as const, text: "b".repeat(3000) }];
  const bounded = collapseToolErrorContent(parts, 4096);
  assert.ok(bounded);
  const texts = bounded.flatMap((part) => part.type === "text" ? [part.text] : []);
  assert.ok(texts.reduce((sum, part) => sum + part.length, 0) <= 4096, "one budget across all text parts");
  assert.ok(texts[0].startsWith("aaa") && texts[1].startsWith("bbb"), "every part keeps its head");
  assert.deepEqual(bounded[1], image);
  assert.equal(collapseToolErrorContent([{ type: "text", text: "x".repeat(2000) }, { type: "text", text: "y".repeat(2000) }], 4096), undefined);
  const mixed = collapseToolErrorContent([{ type: "text", text: "Tool failed:" }, { type: "text", text: long }], 100)!;
  assert.deepEqual(mixed[0], { type: "text", text: "Tool failed:" }, "short parts survive whole");
  assert.ok(mixed.reduce((sum, part) => sum + part.text.length, 0) <= 100);
  for (const cap of [1, 3]) {
    const tiny = collapseToolErrorContent([{ type: "text", text: long }, { type: "text", text: long }, { type: "text", text: long }], cap)!;
    assert.ok(tiny.reduce((sum, part) => sum + part.text.length, 0) <= cap, `cap ${cap}`);
  }

  const shared = { copy: long };
  const details = { stderr: long, fullOutputPath: "/tmp/spill.txt", exitCode: 1, nested: [shared, shared] };
  const result = (isError: boolean) => ({ role: "toolResult" as const, toolCallId: "call_1", toolName: "shell", isError, timestamp: 0,
    content: [{ type: "text" as const, text: "Command failed" }, image], details });
  const failed = collapseToolErrors(result(true), 100);
  assert.ok(failed?.role === "toolResult");
  assert.deepEqual(failed.content, result(true).content, "short content is untouched");
  const kept = failed.details as typeof details;
  assert.equal(kept.fullOutputPath, "/tmp/spill.txt");
  assert.equal(kept.exitCode, 1);
  const leaves = [kept.stderr, kept.nested[0].copy, kept.nested[1].copy, kept.fullOutputPath];
  assert.ok(leaves.reduce((sum, leaf) => sum + leaf.length, 0) <= 100, "one budget across every details string");
  assert.equal(details.stderr, long, "the input is not mutated");
  assert.equal(collapseToolErrors(result(false), 100), undefined, "successful details are never touched");
  assert.equal(collapseErrorDetails({ path: "/tmp/x" }, 100), undefined);
  assert.equal(collapseErrorDetails(undefined, 100), undefined);
  assert.equal(collapseErrorDetails(details, 0), undefined);
});

test("Pi bounds error details and historical error echoes, and keeps recovery screenshots of failed tools", { timeout: 15_000 }, async (t) => {
  const garbage = "Z".repeat(8_000);
  const png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a5k0AAAAASUVORK5CYII=";
  const { cfg, db, engine, tools, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  cfg.runtime.maxToolErrorChars = 0;
  cfg.runtime.providers[cfg.runtime.provider].models[0].input = ["text", "image"];
  tools.register({ name: "click", label: "Click", description: "Click and capture the screen", parameters: { type: "object" },
    async execute() {
      return { isError: true, details: { log: garbage, screenshotPath: "/tmp/recovery.png" },
        content: [{ type: "text", text: `Click missed: ${garbage}` }, { type: "image", mimeType: "image/png", data: png }] };
    } });
  const bodies: PiFixtureRequest[] = [];
  configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
    bodies.push(body);
    return body.input.at(-1)?.type === "function_call_output" || JSON.stringify(body.input.at(-1)).includes("Recap") ? "Done"
      : { name: "click", args: {} };
  }));
  cfg.runtime.providers["idle-fixture"].models![0].input = ["text", "image"];
  await start();
  const sessionKey = "pi:error-details";
  const first = await engine.runTurn({ sessionKey, principal, prompt: "Click it" });
  assert.equal(first.text, "Done");
  const errorOutput = (body: PiFixtureRequest) => JSON.stringify(body.input.filter(({ type }) => type === "function_call_output"));
  // The failed action's recovery screenshot reaches the model with its error text.
  assert.match(errorOutput(bodies[1]), /data:image\/png;base64,/);
  assert.ok(errorOutput(bodies[1]).includes(garbage), "unbounded while maxToolErrorChars is 0");

  // Turning the bound on protects the very next request on the existing branch.
  cfg.runtime.maxToolErrorChars = 100;
  assert.equal((await engine.runTurn({ sessionKey, principal, prompt: "Recap" })).text, "Done");
  const historical = errorOutput(bodies[2]);
  assert.ok(!historical.includes(garbage), "the historical error echo is bounded on the wire");
  assert.match(historical, /Click missed/);
  assert.match(historical, /data:image\/png;base64,/);

  // A new failure under the bound keeps neither the echo nor its details copy in SQLite.
  const fresh = await engine.runTurn({ sessionKey: "pi:error-details-bounded", principal, prompt: "Click it" });
  assert.match(errorOutput(bodies[4]), /data:image\/png;base64,/);
  assert.ok(!errorOutput(bodies[4]).includes(garbage));
  const sql = new DatabaseSync(db.dbPath, { readOnly: true });
  try {
    const rows = sql.prepare(`SELECT entry_json FROM (${piBodies}) WHERE session_id = ?
      AND json_extract(entry_json, '$.message.role') = 'toolResult'`).all(fresh.sessionId) as { entry_json: string }[];
    assert.ok(rows.length >= 1);
    for (const { entry_json } of rows) {
      assert.ok(!entry_json.includes("Z".repeat(200)), "no error copy survives in content or details");
      const { message } = JSON.parse(entry_json) as { message: { isError: boolean; details: { screenshotPath?: string; log?: string } } };
      assert.equal(message.isError, true);
      assert.equal(message.details.screenshotPath, "/tmp/recovery.png");
      assert.ok((message.details.log?.length ?? 0) <= 100);
    }
    const payloads = sql.prepare("SELECT payload_json FROM events WHERE session_id = ?").all(fresh.sessionId) as { payload_json: string }[];
    assert.ok(payloads.every(({ payload_json }) => !payload_json.includes("Z".repeat(200))));
  } finally { sql.close(); }
});

test("codemode ranks nested screenshots by their last capture, so maxRetainedImages keeps the newest", { timeout: 15_000 }, async (t) => {
  // Real PNGs (bytes after IEND keep them distinct): the sandbox's image() sniffs the type.
  const png = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a5k0AAAAASUVORK5CYII=", "base64");
  const frames = { A: Buffer.concat([png, Buffer.from("A")]).toString("base64"), B: Buffer.concat([png, Buffer.from("B")]).toString("base64") };
  const scripts = {
    // A is captured again after B: A is the newest screenshot.
    recaptured: 'await tools.browser({ frame: "A" }); await tools.browser({ frame: "B" }); await tools.browser({ frame: "A" }); return "ok";',
    // The script re-emits B, the newest capture; A must not jump ahead of it.
    reemitted: `await tools.browser({ frame: "A" }); await tools.browser({ frame: "B" });
      image(${JSON.stringify({ type: "image", data: frames.B, mimeType: "image/png" })}); return "ok";`,
  };
  for (const [name, code] of Object.entries(scripts)) await t.test(name, async (t) => {
    const { cfg, engine, tools, start } = await fixture(t, "pi");
    tools.register({ name: "browser", label: "Browser", description: "Capture a screenshot", parameters: { type: "object" },
      async execute({ frame }) {
        return { content: [{ type: "image", mimeType: "image/png", data: frames[frame as keyof typeof frames] }] };
      } });
    const wire: PiFixtureRequest[] = [];
    configurePiFixture(cfg, await piFixtureEndpoint(t, (request) => {
      wire.push(request);
      return wire.length === 1 ? { name: "codemode", args: { code } } : "Done";
    }));
    cfg.runtime.codemode.mode = "only";
    cfg.runtime.maxRetainedImages = 1;
    cfg.runtime.maxWarmImages = 1;
    cfg.runtime.providers[cfg.runtime.provider].models[0].input = ["text", "image"];
    await start();
    await engine.runTurn({ sessionKey: `pi:image-recency-${name}`, principal, prompt: "Capture" });
    const sent = [...JSON.stringify(wire[1].input).matchAll(/data:image\/png;base64,([A-Za-z0-9+/=]+)/g)].map((match) => match[1]);
    assert.deepEqual(sent, [name === "recaptured" ? frames.A : frames.B]);
  });
});

test("Pi reports its built-in provider retries as visible status events", { timeout: 10_000 }, async (t) => {
  const inMemory = SettingsManager.inMemory;
  t.mock.method(SettingsManager, "inMemory", (settings?: Parameters<typeof inMemory>[0]) =>
    inMemory({ ...settings, retry: { enabled: true, maxRetries: 2, baseDelayMs: 10 } }));
  const { cfg, engine, start } = await fixture(t, "pi");
  let requests = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => ++requests > 1 ? "after retry" : {
    text: "unused",
    async stream(res) {
      res.end(`event: response.failed\ndata: ${JSON.stringify({ type: "response.failed", response: { id: "resp_failed", status: "failed",
        error: { code: "server_is_overloaded", message: "Overloaded. request_id=req_SECRET123 key=sk-test-SECRET" } } })}\n\n`);
    },
  }));
  await start();
  const events: TurnEvent[] = [];
  const result = await engine.runTurn({ sessionKey: "pi:auto-retry", principal, prompt: "Retry me", onEvent: (event) => events.push(event) });
  assert.equal(result.text, "after retry");
  assert.equal(requests, 2);
  const statuses = statusTexts(events);
  assert.deepEqual(statuses, [
    "Waiting on model provider (provider overloaded) — retrying in 1s (attempt 1/2)...",
    "Model provider recovered — resuming...",
  ]);
  assert.doesNotMatch(statuses.join("\n"), /SECRET|req_|sk-/);
});

test("Pi codemode script deadlines include profile admission", { timeout: 12_000 }, async (t) => {
  const { cfg, db, tools, subagents, start } = await fixture(t, "pi");
  cfg.runtime.provider = "deadline-fixture";
  cfg.runtime.model = "deadline-model";
  cfg.runtime.codemode.mode = "on";
  cfg.subagents.profiles.worker = { codemode: { maxWorkers: 1 } };
  let workerHolding!: () => void;
  let workerRelease!: () => void;
  const holding = new Promise<void>((resolve) => { workerHolding = resolve; });
  const release = new Promise<void>((resolve) => { workerRelease = resolve; });
  tools.register({
    name: "hold_worker", label: "Hold worker", description: "Coordinate competing scripts", parameters: { type: "object" },
    async execute(_, ctx) {
      workerHolding();
      await Promise.race([release, new Promise<void>((resolve) => ctx.signal?.addEventListener("abort", () => resolve(), { once: true }))]);
      return { content: [{ type: "text", text: "released" }] };
    },
  });
  const headersByPrompt = new Map<string, string | string[] | undefined>();
  const baseUrl = await piFixtureEndpoint(t, ({ input }, headers) => {
    const short = JSON.stringify(input.find(({ role }) => role === "user")).includes("short deadline");
    headersByPrompt.set(short ? "short" : "long", headers["x-ooda-session"]);
    const result = input.findLast(({ type }) => type === "function_call_output")?.output;
    if (result !== undefined) {
      if (short) assert.match(result, /timed out after 100 ms/i);
      else assert.match(result, /worker finished/);
      return short ? "Expired in queue." : "Worker finished.";
    }
    return { name: "codemode", args: {
      code: short ? '// @options: {"timeout_ms":100}\nreturn "should not run";'
        : 'await tools.hold_worker({}); return "worker finished";',
    } };
  });
  cfg.runtime.providers[cfg.runtime.provider] = {
    api: "openai-responses", baseUrl, apiKey: "fixture", sessionHeader: "x-ooda-session", models: [{ id: cfg.runtime.model }],
  };
  await start();
  const parent = db.ensureSession({ sessionKey: "deadline-parent", lane: "cli", principal });
  const spawn = (task: string) => subagents.spawn({ task, profile: "worker", parentSessionId: parent.sessionId, principal });
  const long = spawn("hold profile slot");
  const longDone = waitForChild(subagents, long.runId);
  try {
    await holding;
    const short = spawn("short deadline");
    const result = await waitForChild(subagents, short.runId, 2500);
    assert.equal(result?.resultText, "Expired in queue.");
    assert.equal(subagents.get(long.runId)?.status, "running");
    assert.equal(headersByPrompt.get("short"), short.childSessionId);
    assert.equal(headersByPrompt.get("long"), long.childSessionId);
  } finally { workerRelease(); }
  assert.equal((await longDone)?.resultText, "Worker finished.");
});

test("Pi claims one ordered mailbox across tool waits and native steering", { timeout: 12_000 }, async (t) => {
  const { cfg, db, engine, tools, subagents, start } = await fixture(t, "pi");
  let releaseWorker!: () => void;
  const workerHeld = new Promise<void>((resolve) => { releaseWorker = resolve; });
  let firstSteerConsumed!: () => void;
  const steerObserved = new Promise<void>((resolve) => { firstSteerConsumed = resolve; });
  const beforeWait = ["Use metric units.", "Check both readings."];
  const nativeSteer = "Also report the source.";
  const duringWake = "Wake preparation correction.";
  const duringInit = "Pi session initialization correction.";
  let effects = 0;
  tools.register({
    name: "apply_change", label: "Apply change", description: "Record a simulated change", parameters: { type: "object" },
    async execute() { effects++; return { content: [{ type: "text", text: "changed" }] }; },
  });
  let runId: string;
  let workerId: string;
  let step = 0;
  let postedWait: { wakeReason: string; parentMessages: string[] } | undefined;
  const baseUrl = await piFixtureEndpoint(t, async ({ model, input }) => {
    if (model === "mailbox-worker") {
      await workerHeld;
      return "Measured.";
    }
    const userMessages = JSON.stringify(input.filter(({ role }) => role === "user"));
    const output = input.findLast(({ type }) => type === "function_call_output")?.output;
    const send = async (message: string) => {
      assert.deepEqual((await tools.execute("message_orchestrator", { runId, message }, ctx)).structuredContent,
        { accepted: true, delivery: "queued", delivered: true, mode: "steered" });
    };
    switch (step++) {
      case 0:
        assert.equal(userMessages.split(duringWake).length, 2);
        assert.equal(userMessages.split(duringInit).length, 2);
        return { name: "subagents", args: { action: "spawn", profile: "worker", task: "Measure a worker reading" } };
      case 1:
        workerId = JSON.parse(output!).runId;
        for (const message of beforeWait) await send(message);
        return { name: "subagents", args: { action: "wait", runIds: [workerId], checkInSec: 0 } };
      case 2: {
        const waited = JSON.parse(output!);
        assert.equal(waited.wakeReason, "parent_message");
        assert.deepEqual(waited.parentMessages, beforeWait);
        for (const message of beforeWait) assert.ok(!userMessages.includes(message), "Pi must not replay corrections returned by wait");
        await send(nativeSteer);
        return { name: "apply_change", args: {} };
      }
      case 3:
        // An ordinary steer never discards the already-generated call: it runs, then the correction arrives.
        assert.equal(userMessages.split(nativeSteer).length, 2);
        assert.equal(output, "changed");
        firstSteerConsumed();
        return { name: "subagents", args: { action: "wait", runIds: [workerId], checkInSec: 0 } };
      default:
        postedWait = JSON.parse(output!);
        assert.equal(userMessages.split(nativeSteer).length, 2);
        return "Verified.";
    }
  });
  cfg.runtime.model = "mailbox-orchestrator";
  cfg.runtime.providers["codex-lb"] = {
    api: "openai-responses", baseUrl, apiKey: "fixture", models: [{ id: cfg.runtime.model }, { id: "mailbox-worker" }],
  };
  cfg.subagents.profiles.worker = { model: "mailbox-worker" };
  await start();
  const parent = db.ensureSession({ sessionKey: "mailbox-parent", lane: "cli", principal });
  const ctx: ToolCallContext = {
    sessionId: parent.sessionId, sessionKey: parent.sessionKey, conversationId: parent.conversationId,
    agentId: cfg.agent.id, workspace: cfg.agent.workspace, lane: "cli", principal, runId: "mailbox-parent",
  };
  let spawnedReady!: () => void;
  const spawnedIdReady = new Promise<void>((resolve) => { spawnedReady = resolve; });
  const sendBeforeAdmission = async (message: string) => {
    await spawnedIdReady;
    assert.deepEqual((await tools.execute("message_orchestrator", { runId, message }, ctx)).structuredContent,
      { accepted: true, delivery: "queued", delivered: false, mode: "queued" });
  };
  engine.registerWakeContributor({ id: "wake-mailbox", lanes: ["subagent"], async contribute({ prompt }) {
    if (prompt.includes("Verify readings")) await sendBeforeAdmission(duringWake);
    return null;
  } });
  const reload = DefaultResourceLoader.prototype.reload;
  let firstLoad = true;
  t.mock.method(DefaultResourceLoader.prototype, "reload", async function (this: DefaultResourceLoader) {
    if (firstLoad) {
      firstLoad = false;
      await sendBeforeAdmission(duringInit);
    }
    await reload.call(this);
  });
  const spawned = await tools.execute("spawn_orchestrator", { objective: "Verify readings", context: "" }, ctx);
  runId = String(spawned.structuredContent?.runId);
  spawnedReady();
  const finished = waitForChild(subagents, runId);
  await Promise.race([steerObserved, finished.then(() => { throw new Error(JSON.stringify(subagents.get(runId))); })]);
  releaseWorker();
  assert.equal((await finished)?.resultText, "Verified.");
  assert.equal(effects, 1);
  assert.equal(subagents.get(runId)?.telemetry?.unconsumedParentMessages, undefined);
  assert.equal(postedWait?.wakeReason, "completed");
  assert.deepEqual(postedWait?.parentMessages, []);
});

test("Pi drops a queued sessions_send steer if the sender is revoked before delivery", { timeout: 10_000 }, async (t) => {
  const configDir = await mkdtemp(join(tmpdir(), "ooda-steer-policy-"));
  t.after(() => rm(configDir, { recursive: true, force: true }));
  const configPath = join(configDir, "ooda.json");
  const { cfg, db, daemon, engine, tools, start, transcripts } = await fixture(t, "pi", "lookup", { configPath, localOnly: true });
  cfg.config.hotReload = false;
  cfg.runtime.codemode.mode = "off";
  cfg.toolPolicies = { shared: { allow: ["sessions_send", "lookup"] } };
  cfg.toolAccess = [{ who: ["*"], policy: "shared" }];
  const entered = piGate();
  const release = piGate();
  const retained = "A still-authorized sender correction";
  const revoked = "A revoked sender correction";
  const requests: PiFixtureRequest[] = [];
  configurePiFixture(cfg, await piFixtureEndpoint(t, async (request) => {
    requests.push(request);
    if (requests.length === 1) {
      entered.release();
      await release.done;
      return "First answer";
    }
    return "Corrected answer";
  }));
  await start();
  const slack = { medium: "slack", chatType: "channel", channelId: "C1", workspaceId: "T1", threadId: "1",
    senderVerified: true, userId: "UTARGET" } as const;
  const turn = engine.runTurn({ sessionKey: "pi:revoked-steer", lane: "user", principal: slack, prompt: "Hold for corrections" });
  try {
    await Promise.race([entered.done, turn.then(() => assert.fail("target turn exited before the steers"))]);
    const target = db.getSessionByKey("pi:revoked-steer")!;
    const send = async (userId: string, text: string) => {
      const principal = { ...slack, userId };
      const session = db.ensureSession({ sessionKey: "sender:" + userId, lane: "user", principal });
      const ctx: ToolCallContext = { runId: "sender:" + userId, agentId: cfg.agent.id, lane: "user", principal, workspace: cfg.agent.workspace,
        sessionId: session.sessionId, sessionKey: session.sessionKey, conversationId: session.conversationId };
      const result = await tools.execute("sessions_send", { sessionId: target.sessionId, mode: "steer", text }, ctx);
      assert.equal(result.details?.status, "steered", JSON.stringify(result.content));
    };
    await send("UREVOKED", revoked);
    await send("URETAINED", retained);
    await writeFile(configPath, JSON.stringify({
      ...cfg, toolAccess: [{ who: ["slack:T1:UREVOKED"], policy: "none" }, ...cfg.toolAccess!],
    }));
    await daemon.reloadConfig();
  } finally { release.release(); }
  const result = await turn;
  assert.equal(result.text, "Corrected answer");
  assert.equal(requests.length, 2);
  assert.ok(JSON.stringify(requests[1].input).includes(retained));
  assert.ok(!JSON.stringify(requests[1].input).includes(revoked));
  assert.ok(!JSON.stringify(transcripts.readActiveBranch(result.sessionId)).includes(revoked));
});

test("sessions_send wakes a parked root Pi wait and the next provider request sees the correction once", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, tools, start } = await fixture(t, "pi");
  const parked = piGate();
  const worker = piGate();
  const correction = "Use the corrected measurement.";
  const sessionKey = "pi:session-steer";
  let nextInput: PiFixtureRequest["input"] | undefined;
  tools.register({ name: "park_probe", label: "Park probe", description: "Signal that the parallel wait started", parameters: { type: "object" },
    async execute() { parked.release(); return { content: [{ type: "text", text: "probe complete" }] }; } });
  let step = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, async ({ model, input }) => {
    if (model === "parked-worker") { await worker.done; return "Worker done"; }
    if (++step === 1) return { name: "subagents", args: { action: "spawn", task: "Remain active", profile: "worker", wakeOnComplete: false } };
    if (step === 2) {
      const result = input.findLast(({ type }) => type === "function_call_output");
      const { runId } = JSON.parse(String(result?.output));
      return { calls: [{ name: "subagents", args: { action: "wait", runIds: [runId], checkInSec: 0 } },
        { name: "park_probe", args: {} }] };
    }
    nextInput = input;
    return "Correction accepted";
  }));
  cfg.runtime.providers[cfg.runtime.provider].models.push({ id: "parked-worker" });
  cfg.subagents.profiles.worker = { model: "parked-worker" };
  await start();
  const turn = engine.runTurn({ sessionKey, principal, prompt: "Wait for work" });
  try {
    await Promise.race([parked.done, turn.then(() => assert.fail("turn did not park"))]);
    const target = db.getSessionByKey(sessionKey)!;
    const sent = await tools.execute("sessions_send", { sessionId: target.sessionId, text: correction, mode: "steer" }, {
      agentId: cfg.agent.id, sessionId: target.sessionId, sessionKey, conversationId: target.conversationId,
      runId: "steering-source", toolCallId: "correction", lane: "api", principal, workspace: cfg.agent.workspace,
    });
    assert.deepEqual(sent.details, { sessionId: target.sessionId, status: "steered" }, JSON.stringify(sent.content));
    const result = await Promise.race([turn, delay(2000, undefined, { ref: false }).then(() => assert.fail("parked wait did not wake"))]);
    assert.equal(result.text, "Correction accepted");
    const waited = nextInput?.find(({ output }) => typeof output === "string" && output.includes('"wakeReason"'));
    const { wakeReason, parentMessages } = JSON.parse(String(waited?.output));
    assert.deepEqual({ wakeReason, parentMessages }, { wakeReason: "parent_message", parentMessages: [correction] });
    assert.equal(JSON.stringify(nextInput).split(correction).length - 1, 1);
  } finally { worker.release(); await turn.catch(() => {}); }
});

test("Pi Main can use codemode and delegate directly without blocking its thread", { timeout: 12000 }, async (t) => {
  for (const lane of ["cli", "user"] as const) await t.test(lane, async (t) => {
    const { cfg, dir, engine, start, subagents, tools, transcripts } = await fixture(t, "pi", "lookup", {});
    cfg.api.enabled = false;
    cfg.agent.systemPrompt = "Full execution bootstrap marker";
    cfg.agent.fleetPromptUrl = "data:text/plain,Fleet policy marker";
    await writeFile(join(dir, "AGENTS.md"), "Heavy execution policy marker");
    await writeFile(join(dir, "TOOLS.md"), "Heavy tool documentation marker");
    await mkdir(join(dir, "nested"));
    await writeFile(join(dir, "nested", "AGENTS.md"), "Nested execution policy marker");
    cfg.agent.bootstrapFiles.push({ path: "nested/AGENTS.md" });
    await writeFile(join(dir, "SOUL.md"), "Routing persona marker");
    cfg.runtime.codemode.mode = "only";
    cfg.runtime.codemode.maxWorkers = 1;
    cfg.runtime.codemode.directTools?.push("lookup");
    // CLI keeps the default leaf worker; the user lane opts workers into spawning (and so into nested waits).
    const leaf = lane === "cli";
    cfg.subagents.allowWorkerSpawns = !leaf;
    const mainModel = "gpt-6.2-sol";
    const orchestratorModel = "orchestrator-model";
    const workerModel = "gpt-5-worker";
    const workerPolicy = "Own only the assigned slice.";
    cfg.subagents.profiles = {
      orchestrator: { model: orchestratorModel, codemode: { mode: "only" }, directTools: ["sessions_spawn", "subagents", "lookup"] },
      worker: { model: workerModel, codemode: { mode: "only" }, systemPrompt: workerPolicy },
    };
    for (const name of ["memory_search", "memory_get", "scoped_recall"]) tools.register({
      name, label: name, description: "Recall fixture memory", parameters: { type: "object" },
      ...(name === "scoped_recall" && { scopedJobId: "other-job" }),
      async execute() { return { content: [{ type: "text", text: "recalled" }] }; },
    });
    const delivered = join(dir, "deliveries.jsonl");
    await writeFile(delivered, "");
    await writeFile(join(dir, "ooda.plugin.json"), JSON.stringify({
      id: "fixture-slack", name: "Fixture Slack", version: "1.0.0", sdkApiVersion: 1, entry: "slack.mjs",
    }));
    await writeFile(join(dir, "slack.mjs"), `
      import { appendFile } from "node:fs/promises";
      export default { register({ registerMedium }) {
        registerMedium({ id: "slack", async start() {}, async stop() {},
          async deliver(target, text, options) {
            await appendFile(${JSON.stringify(delivered)}, JSON.stringify({ target, text, runId: options?.runId }) + "\\n");
            return { messageId: "posted" };
          },
        });
      }};
    `);
    cfg.plugins.push({ id: "fixture-slack", package: dir });

    const abortTest = AbortSignal.timeout(6000);
    let parentSessionId: string | undefined;
    let completionRunId: string | undefined;
    let wakeRequests = 0;
    const retrieval: string[] = [];
    const wakeKinds: Array<[string | undefined, boolean | undefined, string | undefined]> = [];
    engine.registerWakeContributor({ id: "optional-recall", kind: "retrieval", lanes: [lane],
      async contribute(ctx) { retrieval.push(ctx.cleanUserText ?? "missing"); return null; } });
    engine.registerWakeContributor({ id: "unmarked-policy", lanes: [lane],
      async contribute(ctx) {
        wakeKinds.push([ctx.internalWake, ctx.principal.isBot, ctx.cleanUserText]);
        if (ctx.internalWake === "child_completion") completionRunId = ctx.runId;
        return { systemPromptAdditions: ["Wake policy marker"] };
      } });
    let originalSystem: PiFixtureRequest["input"] | undefined;
    let workerRanWhileWaiting = false;
    let releaseWorker!: () => void;
    const workerAllowed = new Promise<void>((resolve) => { releaseWorker = resolve; });
    const baseUrl = await piFixtureEndpoint(t, async ({ model, tools, input }) => {
      const declared = tools.map(({ name }) => name).sort();
      const raw = JSON.stringify(input);
      const user = JSON.stringify(input.findLast(({ role, content }) =>
        role === "user" && !JSON.stringify(content).includes("<open_objectives>")));
      const output = input.at(-1)?.output;
      const system = input.filter(({ role }) => role === "system" || role === "developer");
      // Pi adds cwd metadata after the harness-authored prompt.
      const systemPrompt = system.map(({ content }) => content).join("\n\n").replace(/\n+<cwd>[\s\S]*?<\/cwd>$/, "");
      if (model === mainModel) {
        assert.deepEqual(declared, ["codemode", "edit_file", "lookup", "objectives", "process", "read_file",
          "skills_read", "subagents", "write_file"]);
        for (const marker of ["Full execution bootstrap marker", "Heavy execution policy marker", "Heavy tool documentation marker",
          "Nested execution policy marker", "Routing persona marker", "Fleet policy marker", "Wake policy marker"]) assert.ok(systemPrompt.includes(marker), marker);
        assert.ok(!systemPrompt.includes(executionStyle), "a chat turn gets no built-in style");
        if (user.includes("[Director]")) {
          if (!output) {
            wakeRequests++;
            const objectiveId = user.match(/## Goal ([a-f0-9-]+)/)?.[1];
            assert.ok(objectiveId);
            return { name: "objectives", args: { action: "finish", objectiveId, outcome: "achieved", summary: "Verified." } };
          }
          assert.deepEqual(system, originalSystem);
          assert.match(user, /Nothing is running on the goal now, the next step is yours to choose/);
          assert.match(user, /orchestrator receipt verified/);
          assert.match(output, /achieved/);
          return "Verified and complete.";
        }
        assert.match(systemPrompt, /objectives\(\{ action: "start" \}\) starts background work and returns immediately/);
        originalSystem ??= system;
        assert.deepEqual(system, originalSystem);
        if (user.includes("Can you still respond?")) {
          if (!output) return { name: "codemode", args: { code: `
            const value = await tools.memory_search({});
            const scoped = await searchTools("scoped_recall");
            if (JSON.stringify(scoped).includes("scoped_recall")) throw new Error("Job-scoped tool leaked");
            return value;
          ` } };
          assert.match(output, /recalled/);
          return "Yes.";
        }
        if (output) {
          assert.equal(JSON.parse(output).runs[0].status, "running");
          return "On it.";
        }
        return { name: "objectives", args: { action: "start", assignments: [{ task: "Verify the fixture", context: "Use a worker" }] } };
      }
      if (model === orchestratorModel) {
        assert.match(user, /Verify the fixture/);
        assert.match(user, /Use a worker/);
        assert.match(raw, /Please delegate the work/);
        assert.doesNotMatch(raw, /Can you still respond/);
        assert.match(systemPrompt, /OODA Loop Orchestrator/);
        assert.ok(systemPrompt.includes("\n\n" + executionStyle));
        assert.deepEqual(declared, ["codemode", "lookup", "report", "subagents"]);
        assert.match(tools.find(({ name }) => name === "codemode")?.description ?? "", /tools\.write_file\(/);
        const wait = tools.find(({ name }) => name === "subagents")?.parameters?.properties;
        assert.ok(wait?.checkInSec);
        assert.ok(!("timeoutMs" in wait));
        if (!output) return { name: "subagents", args: { action: "spawn", task: "Return a receipt", profile: "worker" } };
        const data = JSON.parse(output);
        if (data.runId) return { name: "subagents", args: { action: "wait", runIds: [data.runId], checkInSec: 0 } };
        assert.equal(data.wakeReason, "completed");
        assert.equal(data.completed[0].resultText, "worker receipt verified");
        assert.equal(wakeRequests, 0, "worker completion must not wake Main");
        return "orchestrator receipt verified";
      }
      assert.equal(model, workerModel);
      assert.ok(systemPrompt.includes([workerPolicy, executionStyle].join("\n\n")));
      assert.deepEqual(declared, leaf ? ["codemode", "edit_file", "lookup", "process", "read_file", "report", "skills_read", "write_file"]
        : ["codemode", "edit_file", "lookup", "process", "read_file", "report", "skills_read", "subagents", "write_file"]);
      if (output) {
        assert.match(output, /worker script completed/);
        assert.ok(parentSessionId);
        workerRanWhileWaiting = subagents.getStatus(parentSessionId)[0]?.lastTool === "subagents";
        return "worker receipt verified";
      }
      await workerAllowed;
      return { name: "codemode", args: { code: `
        const progress = await tools.report_progress({ phase: "verify", summary: "receipt generated" });
        if (!progress.reported) throw new Error("Expected structured report_progress result");
        const canWait = (() => { try { return typeof tools.subagents === "function"; } catch { return false; } })();
        if (${leaf} === canWait) throw new Error("A leaf worker must not see subagents in codemode");
        const [wait] = canWait ? await Promise.allSettled([tools.subagents({ action: "wait", checkInSec: 0 })]) : [];
        if (canWait && wait.status !== "rejected") throw new Error("Nested waits must not hold a codemode slot");
        return "worker script completed";
      ` } };
    });
    cfg.runtime.model = mainModel;
    cfg.runtime.providers["codex-lb"] = {
      api: "openai-responses", baseUrl, apiKey: "fixture",
      models: [mainModel, orchestratorModel, workerModel].map((id) => ({ id })),
    };
    await start();
    const input = {
      sessionKey: `slack:fixture:${lane}`, lane,
      principal: { medium: "slack", chatType: "channel", channelId: "C-fixture", threadId: "1.23", accountId: "fixture-account" } as const,
      signal: abortTest,
    };
    const acknowledged = await engine.runTurn({ ...input, prompt: "Please delegate the work." });
    parentSessionId = acknowledged.sessionId;
    assert.equal(acknowledged.text, "On it.");
    assert.equal(subagents.getStatus(parentSessionId)[0].status, "running");
    assert.equal(subagents.getStatus(parentSessionId)[0].label, "Verify the fixture");
    assert.equal((await engine.runTurn({ ...input, prompt: "Can you still respond?" })).text, "Yes.");
    while (subagents.getStatus(parentSessionId)[0]?.lastTool !== "subagents") await delay(5, undefined, { signal: abortTest });
    assert.equal(wakeRequests, 0);
    releaseWorker();
    let deliveryText: string;
    while (!(deliveryText = await readFile(delivered, "utf8")).endsWith("\n")) await delay(5, undefined, { signal: abortTest });
    assert.equal(workerRanWhileWaiting, true, "worker codemode must finish while the orchestrator's direct wait is still parked");
    assert.equal(wakeRequests, 1);
    assert.deepEqual(retrieval, ["Please delegate the work.", "Can you still respond?"]);
    assert.deepEqual(wakeKinds.at(-1), ["child_completion", true, ""]);
    assert.ok(completionRunId);
    assert.deepEqual(deliveryText.trim().split("\n").map((line) => JSON.parse(line)), [
      { target: { channelId: "C-fixture", threadId: "1.23", accountId: "fixture-account" }, text: "Verified and complete.", runId: completionRunId },
    ]);
    await subagents.settleSession(parentSessionId);
    const receipts = transcripts.listOutboundIntents({ runId: completionRunId });
    assert.deepEqual(receipts.map(({ sessionId, medium, status, externalId }) => ({ sessionId, medium, status, externalId })),
      [{ sessionId: parentSessionId, medium: "slack", status: "committed", externalId: "posted" }]);
    assert.equal(subagents.getStatus(parentSessionId)[0].workers.length, 0);
  });
});

// --- v0.0.31 Track A: live subagent status and interrupt steering on Pi ---------------------------------------------

/** A text reply that streams one delta and then hangs until the client drops the connection. */
function hangingReply(started: () => void, closed: { value?: Promise<boolean> }): PiFixtureReply {
  return { text: "unused", async stream(res, emitDelta) {
    closed.value = new Promise((resolve) => res.once("close", () => resolve(!res.writableEnded)));
    emitDelta("partial draft that should never be kept");
    started();
    await closed.value;
  } };
}

test("Pi delivers a child's completion to its active parent as a persisted append-only steer, never an ephemeral tail", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, tools, subagents, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  const release = piGate();
  let runId = "";
  tools.register({ name: "start_worker", label: "Start", description: "Start a worker", parameters: { type: "object", properties: {} },
    async execute(_, ctx) {
      ({ runId } = subagents.spawn({ parentSessionId: ctx.sessionId, principal: ctx.principal, task: "Measure the reading",
        label: "measure", profile: "worker", wakeOnComplete: false }));
      return { content: [{ type: "text", text: runId }] };
    } });
  tools.register({ name: "finish_worker", label: "Finish", description: "Let the worker finish", parameters: { type: "object", properties: {} },
    async execute() {
      release.release();
      await waitForChild(subagents, runId);
      return { content: [{ type: "text", text: "finished" }] };
    } });
  const inputs: string[][] = [];
  configurePiFixture(cfg, await piFixtureEndpoint(t, async ({ model, input }) => {
    assert.doesNotMatch(JSON.stringify(input), /Live subagent status/, "no ephemeral block on any request");
    if (model === "worker-model") {
      await release.done;
      return "Measured 42";
    }
    inputs.push(input.map((item) => JSON.stringify(item)));
    const output = input.findLast(({ type }) => type === "function_call_output")?.output;
    if (!output) return { name: "start_worker", args: {} };
    return output === "finished" ? "Parent done" : { name: "finish_worker", args: {} };
  }));
  cfg.runtime.providers["idle-fixture"].models.push({ id: "worker-model" });
  cfg.subagents.profiles.worker = { model: "worker-model" };
  await start();
  const result = await engine.runTurn({ sessionKey: "pi:live-status", principal, prompt: "Measure it" });
  assert.equal(result.text, "Parent done");
  assert.equal(inputs.length, 3);
  // Every request only appends to the previous one, so the provider's cached prefix never moves.
  for (const [i, next] of inputs.slice(1).entries()) assert.deepEqual(next.slice(0, inputs[i].length), inputs[i], `request ${i + 2} rewrote its prefix`);
  // The completion arrives once, right after the tool step it finished during, as a real user message.
  const [update, ...repeats] = inputs[2].filter((item) => item.includes("[Subagent update"));
  assert.equal(repeats.length, 0);
  assert.equal(inputs[2].at(-1), update);
  assert.match(update, new RegExp(`\\[Subagent update — completed\\]\\\\n- ${runId} \\\\"measure\\\\" completed \\d+s:\\\\n  TrustedReceipt: turns=1 [^"]+\\\\n  \\\\"Measured 42\\\\"`));
  // Persisted in the native session, so later turns keep the same prefix.
  assert.match(JSON.stringify(db.loadPiSession(result.sessionId)), /\[Subagent update — completed\]/);
});

test("Pi interrupt steering cuts off the child's in-flight response and resumes with the correction", { timeout: 10_000 }, async (t) => {
  const { cfg, db, tools, subagents, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "off";
  Object.assign(cfg.runtime, { streamIdleTimeoutSec: 60 });
  const correction = "Stop drafting; answer in one word.";
  const streaming = piGate();
  const hung: { value?: Promise<boolean> } = {};
  const bodies: PiFixtureRequest[] = [];
  configurePiFixture(cfg, await piFixtureEndpoint(t, ({ input }) => {
    bodies.push({ input } as PiFixtureRequest);
    if (bodies.length === 1) return hangingReply(streaming.release, hung);
    assert.match(JSON.stringify(input), new RegExp(correction));
    assert.doesNotMatch(JSON.stringify(input), /partial draft/);
    return "Done.";
  }));
  await start();
  const parent = db.ensureSession({ sessionKey: "interrupt-parent", lane: "cli", principal });
  const ctx: ToolCallContext = { sessionId: parent.sessionId, sessionKey: parent.sessionKey, conversationId: parent.conversationId,
    agentId: cfg.agent.id, workspace: cfg.agent.workspace, lane: "cli", principal, runId: "interrupt-parent" };
  const child = subagents.spawn({ parentSessionId: parent.sessionId, principal, task: "Write a long essay", profile: "worker" });
  await streaming.done;
  await delay(50); // Let Pi register the streamed delta.
  const started = performance.now();
  const steered = await tools.execute("subagents", { action: "steer", runId: child.runId, text: correction, interrupt: true }, ctx);
  assert.equal(steered.structuredContent?.steered, true, JSON.stringify(steered.content));
  const done = await waitForChild(subagents, child.runId, 5_000);
  assert.equal(done?.resultText, "Done.", done?.error ?? undefined);
  assert.ok(performance.now() - started < 5_000, "did not wait for the hung stream");
  assert.equal(await hung.value, true, "the in-flight stream was aborted");
  assert.equal(bodies.length, 2);
});

test("Pi interrupt steering skips a not-yet-started mutating call; a read-only call still runs", { timeout: 10_000 }, async (t) => {
  const { cfg, tools, db, subagents, start } = await fixture(t, "pi");
  cfg.runtime.codemode.mode = "on";
  const holding = piGate();
  const resume = piGate();
  let effects = 0;
  let reads = 0;
  tools.register({ name: "hold_probe", label: "Hold", description: "Wait", parameters: { type: "object", properties: {} }, readOnly: true,
    async execute() { holding.release(); await resume.done; return { content: [{ type: "text", text: "held" }] }; } });
  tools.register({ name: "read_probe", label: "Read", description: "Read", parameters: { type: "object", properties: {} }, readOnly: true,
    async execute() { reads++; return { content: [{ type: "text", text: "read" }] }; } });
  tools.register({ name: "apply_change", label: "Apply", description: "Mutate", parameters: { type: "object", properties: {} },
    async execute() { effects++; return { content: [{ type: "text", text: "changed" }] }; } });
  const correction = "Do not apply that change.";
  let finalInput = "";
  configurePiFixture(cfg, await piFixtureEndpoint(t, ({ input }) => {
    const output = input.findLast(({ type }) => type === "function_call_output")?.output;
    if (!output) return { name: "codemode", args: {
      code: "await tools.hold_probe({}); await tools.read_probe({}); return await tools.apply_change({});",
    } };
    finalInput = JSON.stringify(input);
    return "Acknowledged.";
  }));
  await start();
  const parent = db.ensureSession({ sessionKey: "interrupt-tools-parent", lane: "cli", principal });
  const ctx: ToolCallContext = { sessionId: parent.sessionId, sessionKey: parent.sessionKey, conversationId: parent.conversationId,
    agentId: cfg.agent.id, workspace: cfg.agent.workspace, lane: "cli", principal, runId: "interrupt-tools-parent" };
  const child = subagents.spawn({ parentSessionId: parent.sessionId, principal, task: "Apply the change", profile: "worker" });
  await holding.done;
  const steered = await tools.execute("subagents", { action: "steer", runId: child.runId, text: correction, interrupt: true }, ctx);
  assert.equal(steered.structuredContent?.steered, true, JSON.stringify(steered.content));
  resume.release();
  const done = await waitForChild(subagents, child.runId, 5_000);
  assert.equal(done?.resultText, "Acknowledged.", done?.error ?? undefined);
  assert.equal(reads, 1);
  assert.equal(effects, 0);
  assert.match(finalInput, /Tool skipped for an urgent correction/);
  assert.match(finalInput, new RegExp(correction));
});

// --- Turn completion gate (ooda.turnCompletionGate.v1) on the real Pi loop ---

const gateResult = (over: Partial<TurnCompletionGateResult> = {}): TurnCompletionGateResult =>
  ({ verdict: "release", outcome: "achieved", notAchievedProb: 0.05, externalBlockerProb: 0.02, flags: [], ...over });
const gateBounce = gateResult({ verdict: "bounce", outcome: "incomplete", notAchievedProb: 0.9, reason: "not_achieved=0.90" });

function scriptGate(engine: { getRunner(id?: string): unknown }, verdicts: Array<TurnCompletionGateResult | null>) {
  const seen: Parameters<TurnCompletionGate>[0][] = [];
  (engine.getRunner("pi") as PiRunner).completionGate = () => async (input) => { seen.push(input); return verdicts.shift() ?? null; };
  return seen;
}

test("Pi completion gate continues an unfinished turn in the same session with one tail bounce, and keeps it in history",
  { timeout: 10_000 }, async (t) => {
    const { cfg, db, engine, start } = await fixture(t, "pi");
    Object.assign(cfg.completionGate, { enabled: true, lanes: ["user"] });
    cfg.runtime.codemode.mode = "off";
    const bodies: PiFixtureRequest[] = [];
    configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
      bodies.push(body);
      return [{ name: "lookup", args: { key: "one" } }, "Mostly done.", { name: "lookup", args: { key: "two" } }, "Done and verified."][bodies.length - 1]
        ?? "Follow-up answer.";
    }));
    const seen = scriptGate(engine, [gateBounce, gateResult()]);
    await start();
    const events: TurnEvent[] = [];
    const stderr = t.mock.method(process.stderr, "write", () => true);
    const sessionKey = "pi:completion-gate";
    const result = await engine.runTurn({ sessionKey, principal, lane: "user", prompt: "Look up two values", onEvent: (event) => events.push(event) });
    assert.equal(result.text, "Done and verified.");
    assert.deepEqual(result.completionGateVerdict, { ...gateResult(), bounces: 1 });
    assert.equal(bodies.length, 4);
    // A pure tail append: the bounced request starts with the previous request byte for byte (cached prefix intact).
    assert.deepEqual(bodies[2]!.input.slice(0, bodies[1]!.input.length), bodies[1]!.input);
    const tail = JSON.stringify(bodies[2]!.input.slice(bodies[1]!.input.length));
    assert.match(tail, /Mostly done\./);
    assert.match(tail, /\[Completion check\] This turn is not done yet/);
    assert.deepEqual(statusTexts(events), ["Completion check: continuing unfinished work..."]);
    assert.deepEqual(seen.map(({ objective, finalText, lane, harnessFacts }) => [objective, finalText, lane, harnessFacts.toolsOk]),
      [["Look up two values", "Mostly done.", "user", 1], ["Look up two values", "Done and verified.", "user", 2]]);
    assert.equal(db.listObjectives({ statuses: ["open", "blocked"], includeParked: true }).length, 0, "an achieved turn opens no objective");

    // The bounce is never stripped: the resumed session replays it, and a tool-less follow-up skips the gate.
    assert.equal((await engine.runTurn({ sessionKey, principal, lane: "user", prompt: "Thanks" })).text, "Follow-up answer.");
    const checks = stderr.mock.calls.map(({ arguments: [line] }) => String(line)).filter(line => line.includes("completion_gate"));
    assert.deepEqual(checks.map(line => JSON.parse(line).verdict), ["bounce"]);
    assert.match(JSON.stringify(bodies[4]!.input), /\[Completion check\]/);
    assert.equal(seen.length, 2);
  });

test("Pi completion gate releases when a bounce runs no new tools, without opening a root Objective", { timeout: 10_000 }, async (t) => {
  const { cfg, db, engine, start } = await fixture(t, "pi");
  Object.assign(cfg.completionGate, { enabled: true, lanes: ["user"] });
  cfg.runtime.codemode.mode = "off";
  const bodies: PiFixtureRequest[] = [];
  configurePiFixture(cfg, await piFixtureEndpoint(t, (body) => {
    bodies.push(body);
    return [{ name: "lookup", args: { key: "one" } }, "Mostly done.", "Still mostly done."][bodies.length - 1] ?? "unexpected";
  }));
  const seen = scriptGate(engine, [gateBounce, gateBounce]);
  await start();
  const result = await engine.runTurn({ sessionKey: "pi:completion-gate-stuck", principal, lane: "user", prompt: "Reconcile the ledger" });
  assert.equal(result.text, "Still mostly done.");
  assert.equal(bodies.length, 3);
  assert.equal(seen.length, 1, "no second d1 call once the bounce made no progress");
  assert.deepEqual([result.completionGateVerdict?.verdict, result.completionGateVerdict?.outcome, result.completionGateVerdict?.reason,
    result.completionGateVerdict?.bounces], ["release", "incomplete", "no_progress_after_bounce", 1]);
  assert.deepEqual(db.listObjectives({ statuses: ["open", "blocked"], includeParked: true }), []);
  scriptGate(engine, [gateResult({ outcome: "blocked", externalBlockerProb: 0.9, notAchievedProb: 0.9 })]);
  bodies.length = 0;
  await engine.runTurn({ sessionKey: "pi:completion-gate-stuck", principal, lane: "user", prompt: "Try again" });
  assert.equal(db.listObjectives({ statuses: ["open", "blocked"], includeParked: true }).length, 0);
});

test("Pi completion gate skips an internal wake's tool-using turn: no gate call, no Objective from its wake prompt",
  { timeout: 10_000 }, async (t) => {
    const { cfg, db, engine, start } = await fixture(t, "pi");
    Object.assign(cfg.completionGate, { enabled: true, lanes: ["user"] });
    cfg.runtime.codemode.mode = "off";
    let requests = 0;
    configurePiFixture(cfg, await piFixtureEndpoint(t, () => ++requests % 2 ? { name: "lookup", args: { key: "one" } } : "Relayed."));
    const seen = scriptGate(engine, [gateBounce]);
    await start();
    const result = await engine.runTurn({ sessionKey: "pi:gate-wake", principal, lane: "user",
      prompt: "Internal child completion: {\"runId\":\"r1\"}", internalWake: "child_completion" });
    assert.equal(result.text, "Relayed.");
    assert.equal(seen.length, 0);
    assert.equal(result.completionGateVerdict, undefined);
    assert.equal(db.listObjectives({ statuses: ["open", "blocked"], includeParked: true }).length, 0);
  });

test("Pi completion gate: incomplete cron turns do not open objectives",
  { timeout: 10_000 }, async (t) => {
    const { cfg, db, engine, start } = await fixture(t, "pi");
    cfg.completionGate.enabled = true;
    cfg.runtime.codemode.mode = "off";
    let requests = 0;
    configurePiFixture(cfg, await piFixtureEndpoint(t, () => ++requests % 2 ? { name: "lookup", args: { key: "one" } } : "Partly done."));
    const unfinished = gateResult({ outcome: "incomplete", notAchievedProb: 0.9 });
    scriptGate(engine, Array.from({ length: 4 }, () => unfinished));
    await start();
    const cronRun = (jobId: string, run: string) => engine.runTurn({ sessionKey: `cron:${jobId}:${run}`, principal, lane: "cron", jobId,
      prompt: "Reconcile the ledger", cleanUserText: "Reconcile the ledger" });
    await cronRun("job-a", "run-1");
    await cronRun("job-a", "run-2");
    const opened = db.listObjectives({ statuses: ["open", "blocked"], includeParked: true });
    assert.deepEqual(opened, []);

    cfg.objectives.cron.mode = "off";
    await cronRun("job-b", "run-1");
    await cronRun("job-b", "run-2");
    assert.equal(db.listObjectives({ statuses: ["open", "blocked"], includeParked: true, cronJobId: "job-b" }).length, 0);
  });

test("Pi completion gate fails open: with no registered gate or a failing one, the turn ends normally", { timeout: 10_000 }, async (t) => {
  const { cfg, engine, start } = await fixture(t, "pi");
  Object.assign(cfg.completionGate, { enabled: true, lanes: ["user"] });
  cfg.runtime.codemode.mode = "off";
  let requests = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => ++requests % 2 ? { name: "lookup", args: { key: "one" } } : "Done."));
  await start();
  assert.equal((await engine.runTurn({ sessionKey: "pi:gate-none", principal, lane: "user", prompt: "Look it up" })).completionGateVerdict, undefined);
  (engine.getRunner("pi") as PiRunner).completionGate = () => async () => { throw new Error("d1 down"); };
  const failed = await engine.runTurn({ sessionKey: "pi:gate-down", principal, lane: "user", prompt: "Look it up" });
  assert.equal(failed.text, "Done.");
  assert.equal(failed.completionGateVerdict, undefined);
  assert.equal(requests, 4);
});

test("Pi custom provider models pass xhigh/max through when reasoning is true, honor null overrides, and skip non-reasoning models",
  { timeout: 10_000 }, async (t) => {
    const runtime = await createPiModelRuntime({
      custom: {
        baseUrl: "http://127.0.0.1:1/v1",
        api: "openai-responses",
        apiKey: "fixture",
        models: [
          { id: "reasoning-default", reasoning: true },
          { id: "reasoning-no-extended", reasoning: true, thinkingLevelMap: { xhigh: null, max: null } },
          { id: "reasoning-remapped", reasoning: true, thinkingLevelMap: { off: null, max: "xhigh" } },
          { id: "plain-model", reasoning: false },
          { id: "implicit-plain" },
          { id: "cached", cost: { input: 3, output: 15, cacheRead: 0.3, cacheWrite: 3.75 }, promptCache: { short: 300, long: 3600 } },
        ],
      },
      "custom-google": {
        baseUrl: "http://127.0.0.1:1/v1beta",
        api: "google-generative-ai",
        apiKey: "fixture",
        models: [{ id: "gemini-4-neon", reasoning: true }],
      },
    });
    const registry = new ModelRegistry(runtime);
    const find = (id: string, provider = "custom") => {
      const model = registry.find(provider, id);
      assert.ok(model, `missing registered model ${provider}/${id}`);
      return model;
    };

    const def = find("reasoning-default");
    assert.deepEqual(getSupportedThinkingLevels(def), ["off", "minimal", "low", "medium", "high", "xhigh", "max"]);
    assert.equal(clampThinkingLevel(def, "xhigh"), "xhigh");
    assert.equal(clampThinkingLevel(def, "max"), "max");

    const google = find("gemini-4-neon", "custom-google");
    assert.deepEqual(getSupportedThinkingLevels(google), ["off", "minimal", "low", "medium", "high", "xhigh"]);
    assert.equal(clampThinkingLevel(google, "xhigh"), "xhigh");
    assert.equal(clampThinkingLevel(google, "max"), "xhigh");

    const capped = find("reasoning-no-extended");
    assert.deepEqual(getSupportedThinkingLevels(capped), ["off", "minimal", "low", "medium", "high"]);
    assert.equal(clampThinkingLevel(capped, "xhigh"), "high");
    assert.equal(clampThinkingLevel(capped, "max"), "high");

    const remapped = find("reasoning-remapped");
    assert.deepEqual(getSupportedThinkingLevels(remapped), ["minimal", "low", "medium", "high", "xhigh", "max"]);
    assert.equal(clampThinkingLevel(remapped, "off"), "minimal");
    assert.equal(remapped.thinkingLevelMap?.max, "xhigh");

    for (const id of ["plain-model", "implicit-plain"]) {
      const plain = find(id);
      assert.equal(plain.thinkingLevelMap, undefined);
      assert.deepEqual(getSupportedThinkingLevels(plain), ["off"]);
      assert.equal(clampThinkingLevel(plain, "xhigh"), "off");
      assert.equal(clampThinkingLevel(plain, "max"), "off");
    }

    assert.deepEqual(find("cached").promptCache, { short: 300, long: 3600 });
    assert.deepEqual(find("cached").cost, { input: 3, output: 15, cacheRead: 0.3, cacheWrite: 3.75 });
    assert.equal(def.promptCache, undefined);
    const configured = (promptCache: object) => loadConfig(undefined, { authored: JSON.stringify({ runtime: { providers: {
      custom: { baseUrl: "http://127.0.0.1:1/v1", api: "openai-responses", models: [{ id: "cached", promptCache }] } } } }) });
    assert.deepEqual(configured({ short: 300 }).config.runtime.providers.custom.models[0].promptCache, { short: 300 });
    assert.throws(() => configured({ short: 0 }), /Invalid ooda config section: runtime/); // Pi's own schema requires a positive lifetime.

    // End-to-end wire check through PiRunner: xhigh/max arrive intact on the provider request (and null clamps to high).
    const { cfg, engine, start } = await fixture(t, "pi");
    cfg.runtime.codemode.mode = "off";
    const efforts: Array<[string, string | undefined]> = [];
    const baseUrl = await piFixtureEndpoint(t, (body) => {
      efforts.push([body.model, body.reasoning?.effort]);
      return "ok";
    });
    cfg.runtime.provider = "custom";
    cfg.runtime.model = "reasoning-default";
    cfg.runtime.providers.custom = {
      baseUrl, api: "openai-responses", apiKey: "fixture",
      models: [
        { id: "reasoning-default", reasoning: true },
        { id: "reasoning-capped", reasoning: true, thinkingLevelMap: { xhigh: null, max: null } },
      ],
    };
    await start();
    await engine.runTurn({ sessionKey: "pi:thinking-xhigh", principal, lane: "user", prompt: "hi", thinkingLevel: "xhigh" });
    await engine.runTurn({ sessionKey: "pi:thinking-max", principal, lane: "user", prompt: "hi", thinkingLevel: "max" });
    await engine.runTurn({ sessionKey: "pi:thinking-capped", principal, lane: "user", prompt: "hi", model: "reasoning-capped", thinkingLevel: "xhigh" });
    assert.deepEqual(efforts, [
      ["reasoning-default", "xhigh"],
      ["reasoning-default", "max"],
      ["reasoning-capped", "high"],
    ]);
  });

test("Pi does not credit a parallel check that started before an edit landed", { timeout: 10_000 }, async (t) => {
  const { cfg, dir, engine, start } = await fixture(t, "pi");
  Object.assign(cfg.completionGate, { enabled: true, lanes: ["user"] });
  cfg.runtime.codemode.mode = "off";
  await writeFile(join(dir, "a.ts"), "old");
  let request = 0;
  configurePiFixture(cfg, await piFixtureEndpoint(t, () => ++request === 1 ? { calls: [
    // An unknown program counts as a check: this one exits 0 only once the parallel edit has landed.
    { name: "process", args: { command: "node -e 'const f=()=>require(\"fs\").existsSync(\"edited\")||setTimeout(f,10);f()'" } },
    { name: "edit_file", args: { path: "a.ts", oldText: "old", newText: "new" } },
  ] } : "Done."));
  const seen = scriptGate(engine, [gateResult()]);
  await start();
  await engine.runTurn({ sessionKey: "pi:raced-check", principal, lane: "user", prompt: "Fix and test",
    onEvent: (event) => { if (event.type === "tool_end" && event.toolName === "edit_file") writeFileSync(join(dir, "edited"), ""); } });
  assert.equal(seen[0]?.harnessFacts.editedAfterLastShellCheck, true);
  assert.deepEqual(seen[0]?.harnessFacts.filesEdited, ["a.ts"]);
  assert.deepEqual(seen[0]?.harnessFacts.shellCommands?.map(({ exitCode, afterLastEdit }) => [exitCode, afterLastEdit]), [[0, undefined]]);
});

test("shared_chat wake context reflects persisted addressing on shared user turns and never leaks into DMs, internal wakes, or crons", async (t) => {
  const { db, engine, start } = await fixture(t, "pi");
  const seen: { sessionKey: string; lane: string; systemPrompt: string; blocks: string[] }[] = [];
  engine.registerRunner({
    id: "capture", capabilities: {
      supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false, enforcesHarnessToolList: false, supportsImages: false,
    },
    async runTurn(req) {
      seen.push({ sessionKey: req.sessionKey, lane: req.lane, systemPrompt: req.systemPrompt, blocks: [...req.wakeContextBlocks] });
      return { sessionId: req.sessionId, runId: req.runId, runner: "capture", model: "m", durationMs: 1, text: "NO_REPLY" };
    },
    async steer() { return false; },
    async abort() { return false; },
    async dispose() {},
  });
  await start();
  const groupPrincipal = { medium: "slack", accountId: "T1", channelId: "C1", threadId: "1.0", chatType: "group" as const, userId: "U1" };
  const dmPrincipal = { medium: "slack", accountId: "T1", channelId: "D1", chatType: "direct" as const, userId: "U1" };
  const dispatch = async (eventKey: string, sessionKey: string, p: typeof groupPrincipal | typeof dmPrincipal,
    addressing?: { mentioned: boolean; selfMention?: string; allowSilentReply: boolean }, lane?: "user" | "cron") => {
    const receipt = db.commitIngress({ eventKey, sessionKey, prompt: "just a test msg is fine", principal: p, addressing, lane });
    assert.ok(receipt.eventId);
    await engine.dispatchTurn({ sessionId: receipt.sessionId, sessionKey, prompt: "just a test msg is fine", principal: p,
      ingressEventId: receipt.eventId, runner: "capture" });
    return receipt;
  };

  // 1. Unmentioned shared turn with allowSilentReply: true gets selfMention + teammate norm + NO_REPLY clause.
  await dispatch("ev-1", "slack:group:C1:thread:1.0", groupPrincipal, { mentioned: false, selfMention: "<@UBOT>", allowSilentReply: true });
  assert.equal(seen[0].blocks.length, 1);
  assert.match(seen[0].blocks[0], /<shared_chat>[\s\S]*Your mention tag here is <@UBOT>\./);
  assert.match(seen[0].blocks[0], /Don't relay or parrot/);
  assert.match(seen[0].blocks[0], /reply with exactly NO_REPLY/);
  assert.doesNotMatch(seen[0].systemPrompt, /shared_chat|NO_REPLY/);

  // 2. Mentioned shared turn gets selfMention + teammate norm, without the unmentioned NO_REPLY clause.
  await dispatch("ev-2", "slack:group:C1:thread:1.0", groupPrincipal, { mentioned: true, selfMention: "<@UBOT>", allowSilentReply: false });
  assert.match(seen[1].blocks[0], /Your mention tag here is <@UBOT>\./);
  assert.doesNotMatch(seen[1].blocks[0], /you were not directly addressed/);

  // 3. Unmentioned shared turn with allowSilentReply: false respects the opt-out.
  await dispatch("ev-3", "slack:group:C1:thread:1.0", groupPrincipal, { mentioned: false, selfMention: "<@UBOT>", allowSilentReply: false });
  assert.doesNotMatch(seen[2].blocks[0], /reply with exactly NO_REPLY/);

  // 4. Persisted addressing survives actual requeue + re-dispatch recovery.
  const requeued = db.commitIngress({ eventKey: "ev-recover", sessionKey: "slack:group:C1:thread:2.0", prompt: "just a test msg is fine",
    principal: groupPrincipal, addressing: { mentioned: false, selfMention: "<@UBOT>", allowSilentReply: true } });
  assert.equal(db.claimIngressDispatch(requeued.eventId!, "interrupted-run"), true);
  db.settleIngressDispatch(requeued.eventId!, "interrupted");
  assert.equal(db.requeueIngressForRecovery(requeued.eventId!), true);
  await engine.dispatchTurn({ sessionId: requeued.sessionId, sessionKey: "slack:group:C1:thread:2.0",
    prompt: "just a test msg is fine", principal: groupPrincipal, ingressEventId: requeued.eventId!, runner: "capture" });
  assert.match(seen[3].blocks[0], /Your mention tag here is <@UBOT>\.[\s\S]*On this message, you were not directly addressed/);

  // 5. DMs, internal wakes (Director), suppressHumanIngress (sessions_send), and cron turns never receive <shared_chat>.
  await dispatch("ev-4", "slack:dm:D1", dmPrincipal, { mentioned: true, selfMention: "<@UBOT>", allowSilentReply: false });
  await engine.runTurn({ sessionKey: "slack:group:C1:thread:1.0", principal: groupPrincipal, lane: "user", prompt: "[Director] Goal update",
    internalWake: "child_completion", runner: "capture" });
  await engine.runTurn({ sessionKey: "slack:group:C1:thread:1.0", principal: groupPrincipal, lane: "user", prompt: "Cross-session note",
    suppressHumanIngress: true, runner: "capture" });
  await dispatch("ev-5", "cron:job-1", groupPrincipal, { mentioned: false, allowSilentReply: true }, "cron");
  for (const turn of seen.slice(4)) {
    assert.ok(!turn.blocks.some((b) => b.includes("<shared_chat>")), `unexpected <shared_chat> on ${turn.sessionKey}/${turn.lane}`);
  }
  assert.equal(sharedChatContext({ mentioned: false, selfMention: "<@UBOT>", allowSilentReply: true }).includes("<@UBOT>"), true);
});

test("fleetPromptUrl supports JSON bundles, ETag/304 revalidation, malformed-JSON retention, and exact plain-text bytes", { timeout: 10_000 }, async (t) => {
  const seenIfNoneMatch: Array<string | undefined> = [];
  let mode: "v1" | "304" | "bad-json-with-etag" | "v2-no-etag" | "bad-json" | "error-envelope" | "plain" | "brace-plain" = "v1";
  const server = createServer((req, res) => {
    seenIfNoneMatch.push(typeof req.headers["if-none-match"] === "string" ? req.headers["if-none-match"] : undefined);
    if (mode === "v1") {
      res.writeHead(200, { "content-type": "application/json; charset=utf-8", etag: '"rev-1"' });
      res.end(JSON.stringify({
        base: "Fleet base v1",
        models: [
          { match: "^gpt-6", text: "GPT-6 fleet rule" },
          { match: "[unclosed", text: "Ignored bad regex" },
        ],
        runners: { pi: "Pi fleet rule" },
      }));
      return;
    }
    if (mode === "304") {
      res.writeHead(304, { etag: '"rev-1"' });
      res.end();
      return;
    }
    if (mode === "bad-json-with-etag") {
      res.writeHead(200, { "content-type": "application/json", etag: '"bad-rev"' });
      res.end("{not valid json");
      return;
    }
    if (mode === "v2-no-etag") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ base: "Fleet base v2", models: [{ match: "^gpt-6", text: "GPT-6 v2" }] }));
      return;
    }
    if (mode === "bad-json") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end("{not valid json");
      return;
    }
    if (mode === "error-envelope") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: "upstream unavailable" }));
      return;
    }
    if (mode === "brace-plain") {
      res.writeHead(200, { "content-type": "text/plain" });
      res.end("{note} plain text starting with a brace");
      return;
    }
    res.writeHead(200, { "content-type": "text/plain" });
    res.end("  Exact plain text\nwith spaces  ");
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); return new Promise<void>((resolve) => server.close(() => resolve())); });
  const { port } = server.address() as AddressInfo;

  const dir = await mkdtemp(join(tmpdir(), "ooda-fleet-bundle-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const cfg = defaultConfig();
  cfg.agent.workspace = dir;
  cfg.agent.systemPrompt = "Base";
  cfg.agent.bootstrapFiles = [];
  cfg.agent.fleetPromptUrl = `http://127.0.0.1:${port}/bundle`;
  cfg.prompt.fleetCacheTtlMs = 0;
  cfg.prompt.fleetErrorBackoffMs = 0;

  // 1. Initial JSON bundle fetch + prototype-safe runner lookup.
  const first = await buildSystemPrompt(cfg, principal);
  assert.equal(first.fleet.base, "Fleet base v1");
  assert.deepEqual(fleetDirectives(first.fleet, "openai/gpt-6.3-astra", "pi"), ["GPT-6 fleet rule", "Pi fleet rule"]);
  assert.deepEqual(fleetDirectives(first.fleet, "openai/gpt-6.3-astra", "constructor"), ["GPT-6 fleet rule"]);

  // 2. Revalidation sends If-None-Match and 304 keeps the cached bundle.
  mode = "304";
  const revalidated = await buildSystemPrompt(cfg, principal);
  assert.equal(seenIfNoneMatch.at(-1), '"rev-1"');
  assert.equal(revalidated.fleet.base, "Fleet base v1");

  // 3. A 200 with a new ETag but malformed JSON retains BOTH the previous bundle and previous ETag.
  mode = "bad-json-with-etag";
  const afterBadWithEtag = await buildSystemPrompt(cfg, principal);
  assert.equal(afterBadWithEtag.fleet.base, "Fleet base v1");
  mode = "v2-no-etag";
  const v2 = await buildSystemPrompt(cfg, principal);
  assert.equal(seenIfNoneMatch.at(-1), '"rev-1"', "malformed 200 must not overwrite cached ETag");
  assert.equal(v2.fleet.base, "Fleet base v2");

  // 4. A 200 without ETag clears the cached ETag so the following request sends no stale If-None-Match.
  mode = "bad-json";
  const afterBadJson = await buildSystemPrompt(cfg, principal);
  assert.equal(seenIfNoneMatch.at(-1), undefined, "stale ETag must be cleared when a 200 omits ETag");
  assert.equal(afterBadJson.fleet.base, "Fleet base v2", "malformed JSON must retain last valid bundle");

  // 5. An HTTP 200 JSON error envelope without bundle fields also fails closed and retains v2.
  mode = "error-envelope";
  const afterEnvelope = await buildSystemPrompt(cfg, principal);
  assert.equal(afterEnvelope.fleet.base, "Fleet base v2");
  assert.doesNotMatch(afterEnvelope.text, /upstream unavailable/);

  // 6. Plain text responses preserve exact bytes without trimming, including brace-prefixed text/plain.
  mode = "plain";
  assert.equal((await buildSystemPrompt(cfg, principal)).fleet.base, "  Exact plain text\nwith spaces  ");
  mode = "brace-plain";
  assert.equal((await buildSystemPrompt(cfg, principal)).fleet.base, "{note} plain text starting with a brace");
});

test("fleet bundle pins base across parent model A -> forked child model B -> fallback runner C without leaking stale overlays", { timeout: 15_000 }, async (t) => {
  let revision = 1;
  const fleetServer = createServer((_, res) => {
    res.writeHead(200, { "content-type": "application/json", etag: `"r${revision}"` });
    res.end(JSON.stringify({
      revision: `rev-${revision}`,
      base: `Fleet base rev-${revision}`,
      models: [
        { match: "^fixture-model$", text: "Fleet overlay A" },
        { match: "^fixture-blue$", text: "Fleet overlay B" },
        { match: "^fallback-model-c$", text: "Fleet overlay C" },
      ],
      runners: {
        pi: "Fleet runner PI",
        "claude-cli": "Fleet runner C",
      },
    }));
  }).listen(0, "127.0.0.1");
  await once(fleetServer, "listening");
  t.after(() => { fleetServer.closeAllConnections(); return new Promise<void>((resolve) => fleetServer.close(() => resolve())); });
  const { port: fleetPort } = fleetServer.address() as AddressInfo;

  const { cfg, db, engine, start, subagents } = await fixture(t, "pi");
  cfg.objectives.enabled = false;
  cfg.agent.fleetPromptUrl = `http://127.0.0.1:${fleetPort}/fleet`;
  cfg.prompt.fleetCacheTtlMs = 0;
  cfg.prompt.modelStyles = [
    { match: "^fixture-model$", text: "Local style A" },
    { match: "^fixture-blue$", text: "Local style B" },
    { match: "^fallback-model-c$", text: "Local style C" },
  ];
  cfg.subagents.profiles.blue = {
    model: "fixture-blue",
    systemPrompt: "Blue fork profile",
    fallbacks: [{ runner: "claude-cli", model: "fallback-model-c" }],
  };

  let parentSystem = "";
  let childPiSystem = "";
  let childFallbackSystem = "";

  const baseUrl = await piFixtureEndpoint(t, ({ input, model }) => {
    const systemText = input.filter(({ role }) => role === "system" || role === "developer").map(({ content }) => content).join("\n\n");
    const last = input.at(-1);
    if (model === "fixture-blue") {
      childPiSystem = systemText;
      return {
        text: "",
        stream: async (res) => {
          res.write(`event: response.failed\ndata: ${JSON.stringify({
            type: "response.failed",
            response: { status: "failed", error: { code: "model_not_found", message: "model_not_found: fixture-blue unavailable" } },
          })}\n\n`);
          res.end();
        },
      };
    }
    if (last?.output?.includes('"childSessionId"')) return "parent handed off";
    if (JSON.stringify(input).includes("Follow-up on parent")) { parentSystem = systemText; return "parent follow-up ok"; }
    if (JSON.stringify(input).includes("Internal child completion:")) return "NO_REPLY";
    parentSystem = systemText;
    // Bump remote fleet revision BEFORE the fork executes: the fork must keep pinned rev-1.
    revision = 2;
    return { name: "spawn_orchestrator", args: { focus: "Run on B then fail over to C", profile: "blue", fork: true } };
  });

  configurePiFixture(cfg, baseUrl);
  cfg.runtime.providers[cfg.runtime.provider].models.push({ id: "fixture-blue" });
  engine.registerRunner({
    id: "claude-cli",
    defaultModel: "fallback-model-c",
    capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false, enforcesHarnessToolList: true, supportsImages: false },
    async runTurn(req) {
      childFallbackSystem = req.systemPrompt;
      return { runId: req.runId, sessionId: req.sessionId, runner: "claude-cli", model: req.model ?? "fallback-model-c", text: "Finished on C", durationMs: 1 };
    },
    async steer() { return false; },
    async abort() { return false; },
    async dispose() {},
  });
  await start();

  const reply = await engine.runTurn({ principal, sessionKey: "fleet-fork-failover", prompt: "Start parent on A" });
  assert.equal(reply.text, "parent handed off");
  await subagents.settleSession(reply.sessionId);
  const runs = subagents.list(reply.sessionId);
  assert.equal(runs.length, 1);
  assert.equal(runs[0].status, "completed");
  assert.equal(runs[0].resultText, "Finished on C");

  // Parent (model A on pi): pinned rev-1 + A + pi only.
  assert.match(parentSystem, /Fleet base rev-1/);
  assert.match(parentSystem, /Fleet overlay A/);
  assert.match(parentSystem, /Fleet runner PI/);
  assert.match(parentSystem, /Local style A/);
  assert.doesNotMatch(parentSystem, /Fleet overlay [BC]|Fleet runner C|Local style [BC]/);

  // Forked child attempt 1 (model B on pi): pinned rev-1 + B + pi only (no A, no C, no rev-2).
  assert.match(childPiSystem, /Fleet base rev-1/);
  assert.match(childPiSystem, /Fleet overlay B/);
  assert.match(childPiSystem, /Fleet runner PI/);
  assert.match(childPiSystem, /Local style B/);
  assert.doesNotMatch(childPiSystem, /Fleet base rev-2|Fleet overlay [AC]|Fleet runner C|Local style [AC]/);

  // Forked child failover attempt 2 (model C on claude-cli): pinned rev-1 + C + claude-cli only (no A, no B, no pi, no rev-2).
  assert.match(childFallbackSystem, /Fleet base rev-1/);
  assert.match(childFallbackSystem, /Fleet overlay C/);
  assert.match(childFallbackSystem, /Fleet runner C/);
  assert.match(childFallbackSystem, /Local style C/);
  assert.doesNotMatch(childFallbackSystem, /Fleet base rev-2|Fleet overlay [AB]|Fleet runner PI|Local style [AB]/);

  // Persisted fork snapshot stores only overlays (no duplicated fleet base).
  const childSessionId = runs[0].childSessionId;
  const storedForkPrompt = db.getPiForkPrompt(childSessionId);
  assert.ok(storedForkPrompt?.fleet);
  assert.equal("base" in storedForkPrompt.fleet, false, "fork snapshot must not duplicate fleet.base");

  // Non-fork session keeps its pinned rev-1 bundle on turn 2 even after remote switched to rev-2.
  await engine.runTurn({ principal, sessionKey: "fleet-fork-failover", prompt: "Follow-up on parent" });
  assert.match(parentSystem, /Fleet base rev-1/);
  assert.doesNotMatch(parentSystem, /Fleet base rev-2/);

  // Legacy fork row written before PromptSnapshot hydrates cleanly and does not duplicate already-baked styles on resume.
  const sql = new DatabaseSync(db.dbPath);
  t.after(() => sql.close());
  sql.prepare(`UPDATE pi_session_meta SET header_json = json_set(header_json, '$.oodaForkPrompt', json(?)) WHERE session_id = ?`)
    .run(JSON.stringify({ text: "LEGACY PREFIX\n\nLocal style C", additions: ["Local style C"], bootstrapPaths: ["SOUL.md"] }), childSessionId);
  const legacy = db.getPiForkPrompt(childSessionId);
  assert.deepEqual(legacy, {
    prefix: "LEGACY PREFIX\n\nLocal style C",
    bootstrapPaths: ["SOUL.md"],
    staticAdditions: ["Local style C"],
  });
  await engine.runTurn({
    sessionKey: "legacy-fork-resume",
    lane: "subagent",
    principal,
    prompt: "Resume legacy fork",
    runner: "claude-cli",
    model: "fallback-model-c",
    inheritedSystemPrompt: legacy,
  });
  assert.equal(childFallbackSystem.match(/Local style C/g)?.length, 1, "legacy fork resume must not duplicate baked styles");
});
