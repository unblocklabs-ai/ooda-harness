import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { TestContext } from "node:test";
import type { OodaTool, Principal, ToolCallContext } from "@unblocklabs/ooda-sdk";
import { Type } from "typebox";
import { ModelRegistry } from "@earendil-works/pi-coding-agent";
import { defaultConfig, loadConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { codemodePrompt } from "../src/runners/pi-runner.ts";
import { recoveredPiToolContext } from "../src/runners/pi-history.ts";
import { toolParameters } from "../src/tools/params.ts";
import { describeInvalidArguments, ToolRegistry } from "../src/tools/registry.ts";
import { startMcpBridge } from "../packages/ooda-runner-claude/src/mcp-bridge.ts";

const principal = { medium: "api", chatType: "internal", userId: "test-user" } satisfies Principal;

type WireTool = { name: string; description?: string };
type WireRequest = { tools?: WireTool[]; input: Array<{ type?: string; output?: string; role?: string; content?: unknown }> };
type Call = { name: string; args: Record<string, unknown> };

async function fixture(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), "ooda-wave2-"));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir: dir, skillsDirs: [] });
  cfg.runtime.backend = "pi";
  cfg.runtime.timeoutSec = 10;
  const daemon = new OodaDaemon(cfg, { localOnly: true });
  t.after(async () => {
    try { await daemon.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
  });
  return { cfg, daemon, engine: daemon.engine, tools: daemon.tools, dir };
}

/** A minimal OpenAI Responses endpoint: each request is answered with text or one tool call. */
async function endpoint(t: TestContext, reply: (request: WireRequest) => string | Call | Promise<string | Call>) {
  let index = 0;
  const server = createServer(async (req, res) => {
    req.setEncoding("utf8");
    let body = "";
    for await (const chunk of req) body += chunk;
    let response: string | Call;
    try { response = await reply(JSON.parse(body)); } catch (err) {
      if (err instanceof assert.AssertionError) t.diagnostic(err.message.split("\n", 1)[0]);
      res.writeHead(400).end(String(err));
      return;
    }
    const id = ++index;
    const item = typeof response === "string"
      ? { type: "message", id: `msg_${id}`, role: "assistant", status: "completed", content: [{ type: "output_text", text: response, annotations: [] }] }
      : { type: "function_call", id: `fc_${id}`, call_id: `call_${id}`, name: response.name, arguments: JSON.stringify(response.args), status: "completed" };
    res.writeHead(200, { "content-type": "text/event-stream" });
    const emit = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
    emit("response.created", { response: { id: `response_${id}`, status: "in_progress" } });
    emit("response.output_item.added", { output_index: 0, item: item.type === "message" ? { ...item, content: [] } : item });
    if (typeof response === "string") emit("response.output_text.delta", { output_index: 0, delta: response });
    emit("response.output_item.done", { output_index: 0, item });
    emit("response.completed", { response: { id: `response_${id}`, status: "completed", output: [item], usage: { input_tokens: 10, output_tokens: 5 } } });
    res.end();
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

function configureProvider(cfg: ReturnType<typeof defaultConfig>, baseUrl: string) {
  Object.assign(cfg.runtime, { provider: "wave2-fixture", model: "fixture-model", thinkingLevel: "off" });
  cfg.runtime.providers["wave2-fixture"] = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
}

const lastOutput = (request: WireRequest) => request.input.findLast(({ type }) => type === "function_call_output")?.output ?? "";
const scriptValue = (request: WireRequest) => JSON.parse(lastOutput(request).replace(/^Script completed\nWall time [^\n]+\nOutput:\n/u, ""));
const codemodeDescription = (request: WireRequest) => request.tools?.find(({ name }) => name === "codemode")?.description ?? "";
const codemodeCatalog = (request: WireRequest) => {
  const system = request.input
    .filter(({ role }) => role === "system" || role === "developer")
    .map(({ content }) => typeof content === "string" ? content : JSON.stringify(content ?? ""))
    .join("\n");
  return /<codemode>\n?([\s\S]*?)\n?<\/codemode>/.exec(system)?.[1] ?? "";
};
const toolNames = (request: WireRequest) => (request.tools ?? []).map(({ name }) => name);

/** Scopes API-lane runs to a named policy that allows exactly `allow`. */
function scopeTools(cfg: ReturnType<typeof defaultConfig>, allow: string[]) {
  cfg.toolPolicies = { scoped: { allow } };
  cfg.toolAccess = [];
  cfg.api.policyName = "scoped";
}

function probe(name: string, description: string, text = name): OodaTool {
  return { name, label: name, description, parameters: { type: "object", properties: { key: { type: "string" } } },
    async execute() { return { content: [{ type: "text", text }] }; } };
}

const context = (runId = "run-1"): ToolCallContext => ({ agentId: "agent", sessionId: "session", sessionKey: "key", conversationId: "conversation",
  runId, toolCallId: "call", lane: "user", principal, workspace: tmpdir() });

test("codemode namespaces follow tool provenance and discovery never reveals tools the run no longer allows", { timeout: 15_000 }, async (t) => {
  const { cfg, daemon, engine, tools } = await fixture(t);
  cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 0 };
  tools.register(probe("browse_probe", "Open a page in the browser"), { pluginId: "ooda-browser" });
  tools.register(probe("mac_probe", "Drive the desktop"), { pluginId: "ooda-macos" });
  tools.register(probe("render_views", "Render benchmark views"), { pluginId: "ooda-mcp", mcpServer: "benchmax" });
  tools.register(probe("secret_probe", "Reveal SECRET_DESCRIPTION material"), { pluginId: "ooda-secret" });
  const granted = ["read_file", "browse_probe", "mac_probe", "render_views", "secret_probe"];
  scopeTools(cfg, granted);
  const wire: WireRequest[] = [];
  configureProvider(cfg, await endpoint(t, (request) => {
    wire.push(request);
    if (wire.length === 1) {
      const description = codemodeDescription(request);
      const catalog = codemodeCatalog(request);
      for (const heading of ["- mcp:benchmax", "- ooda-browser", "- ooda-macos", "- ooda-secret"]) {
        assert.ok(catalog.includes(heading), heading);
      }
      // The only core tool, read_file, is a direct tool: declared once, not listed again in the catalog.
      assert.doesNotMatch(catalog, /^- core\b/m);
      assert.match(description, /Available in codemode: core\(read_file\), mcp:benchmax\(render_views\), ooda-browser\(browse_probe\), ooda-macos\(mac_probe\), ooda-secret\(secret_probe\)/);
      // Revoke one tool mid-run, as a config reload does.
      const [{ runId }] = engine.listActiveTurns();
      tools.updateRunPolicy(runId, { allowed: new Set(granted.filter((name) => name !== "secret_probe")), guarded: new Set(),
        isOwner: false, policyName: "scoped" });
      return { name: "codemode", args: { code: `
        const ns = {};
        for (const name of ["core", "ooda-browser", "ooda-macos", "mcp:benchmax", "ooda-secret"]) ns[name] = (await describeNamespace(name)) ?? null;
        return {
          ns,
          all: ALL_TOOLS.map((tool) => tool.name),
          search: (await searchTools("SECRET_DESCRIPTION reveal material")).map((tool) => tool.name),
          scoped: (await searchTools("page", { namespace: "ooda-browser" })).map((tool) => tool.name),
          described: (await describeTool("secret_probe")) ?? null,
          called: await tools.render_views({}),
          revoked: "secret_probe" in tools,
        };` } };
    }
    return "Done";
  }));
  await daemon.start();
  const result = await engine.runTurn({ sessionKey: "wave2:namespaces", principal, prompt: "Discover tools" });
  assert.equal(result.text, "Done");
  const value = scriptValue(wire[1]);
  assert.deepEqual(value.ns.core, { name: "core", tools: ["read_file"] });
  assert.deepEqual(value.ns["ooda-browser"], { name: "ooda-browser", tools: ["browse_probe"] });
  assert.deepEqual(value.ns["ooda-macos"], { name: "ooda-macos", tools: ["mac_probe"] });
  assert.deepEqual(value.ns["mcp:benchmax"], { name: "mcp:benchmax", tools: ["render_views"] });
  assert.equal(value.ns["ooda-secret"], null);
  assert.deepEqual(value.scoped, ["browse_probe"]);
  assert.equal(value.described, null);
  assert.equal(value.called, "render_views");
  assert.equal(value.revoked, false);
  assert.ok(!value.all.includes("secret_probe"));
  assert.ok(!value.search.includes("secret_probe"));
  assert.doesNotMatch(lastOutput(wire[1]), /SECRET_DESCRIPTION/);
});

test("codemode-only lists direct tools once, keeps them callable, and gives their budget to script-only tools", { timeout: 15_000 }, async (t) => {
  for (const deduplicated of [true, false]) await t.test(deduplicated ? "configured direct tool" : "no direct tools (baseline)", async (t) => {
    const { cfg, daemon, engine, tools } = await fixture(t);
    // Roughly 160 and 310 estimated tokens: a 400-token budget fits the script-only tool alone, not both.
    tools.register(probe("direct_small", `DIRECT_MARKER ${"d".repeat(600)}`, "direct ran"));
    tools.register(probe("script_big", `SCRIPT_MARKER ${"s".repeat(1_200)}`, "script ran"));
    scopeTools(cfg, ["direct_small", "script_big"]);
    cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 400, directTools: deduplicated ? ["direct_small"] : [] };
    const wire: WireRequest[] = [];
    configureProvider(cfg, await endpoint(t, (request) => {
      wire.push(request);
      if (wire.length === 1) return { name: "codemode", args: { code: "return [await tools.direct_small({}), await tools.script_big({})];" } };
      return "Done";
    }));
    await daemon.start();
    await engine.runTurn({ sessionKey: `wave2:direct:${deduplicated}`, principal, prompt: "Use both tools" });
    const description = codemodeDescription(wire[0]);
    const catalog = codemodeCatalog(wire[0]);
    assert.deepEqual(scriptValue(wire[1]), ["direct ran", "script ran"]);
    assert.equal(codemodeDescription(wire[1]), description, "the codemode description is stable across requests");
    assert.equal(codemodeCatalog(wire[1]), catalog, "the codemode catalog section is stable across requests");
    if (!deduplicated) {
      // Without the fix's exclusion, a listed direct tool spends the budget and crowds out the script-only tool.
      assert.match(catalog, /### `direct_small`/);
      assert.doesNotMatch(catalog, /### `script_big`/);
      return;
    }
    assert.deepEqual(toolNames(wire[0]).sort(), ["codemode", "direct_small"]);
    assert.doesNotMatch(catalog, /### `direct_small`|DIRECT_MARKER/);
    assert.match(catalog, /### `script_big`/);
    assert.match(description, /Direct tools are also callable in scripts as tools\.<name>\(args\)[^\n]*: direct_small$/m);
    assert.match(description, /return structured objects \(e\.g\., tools\.read_file\(\.\.\.\)\.content, tools\.process\(\.\.\.\)\.output\).*text\(r\)/);
    assert.equal(JSON.stringify(wire[0]).split("DIRECT_MARKER").length - 1, 1, "the direct schema is sent exactly once across tools[] and <codemode>");
    assert.match(description, /Available in codemode: core\(direct_small, script_big\)/);
  });
});

test("cron and automations present one declaration when both are allowed, and alias-only grants keep automations", { timeout: 20_000 }, async (t) => {
  const status = (output: string) => JSON.parse(output.replace(/^Script completed\nWall time [^\n]+\nOutput:\n/u, ""));

  await t.test("direct declarations with both tools", async (t) => {
    const { cfg, daemon, engine } = await fixture(t);
    cfg.runtime.codemode.mode = "off";
    const wire: WireRequest[] = [];
    configureProvider(cfg, await endpoint(t, (request) => {
      wire.push(request);
      return wire.length === 1 ? { name: "cron", args: { action: "status" } } : "Done";
    }));
    await daemon.start();
    await engine.runTurn({ sessionKey: "wave2:cron-direct", principal, prompt: "Cron status" });
    assert.ok(toolNames(wire[0]).includes("cron"));
    assert.ok(!toolNames(wire[0]).includes("automations"));
    assert.equal(typeof status(lastOutput(wire[1])).totalJobs, "number");
  });

  await t.test("codemode lists cron only while both stay callable", async (t) => {
    const { cfg, daemon, engine } = await fixture(t);
    cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 0 };
    const wire: WireRequest[] = [];
    configureProvider(cfg, await endpoint(t, (request) => {
      wire.push(request);
      return wire.length === 1 ? { name: "codemode", args: { code:
        'return { cron: await tools.cron({ action: "status" }), automations: await tools.automations({ action: "status" }) };' } } : "Done";
    }));
    await daemon.start();
    await engine.runTurn({ sessionKey: "wave2:cron-codemode", principal, prompt: "Cron status" });
    const description = codemodeDescription(wire[0]);
    const catalog = codemodeCatalog(wire[0]);
    assert.match(catalog, /### `cron`/);
    assert.doesNotMatch(catalog, /automations/);
    assert.doesNotMatch(description, /automations/);
    assert.ok(!toolNames(wire[0]).includes("automations"));
    const { cron, automations } = scriptValue(wire[1]);
    assert.deepEqual(automations, cron);
    assert.equal(typeof cron.totalJobs, "number");
  });

  await t.test("direct calls to deferred tools get codemode hint only while allowed", async (t) => {
    const { cfg, daemon, engine, tools } = await fixture(t);
    cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 0 };
    scopeTools(cfg, ["cron", "automations"]);
    const wire: WireRequest[] = [];
    configureProvider(cfg, await endpoint(t, (request) => {
      wire.push(request);
      if (wire.length === 1) return { name: "automations", args: { action: "status" } };
      if (wire.length === 2) {
        const [{ runId }] = engine.listActiveTurns();
        tools.updateRunPolicy(runId, { allowed: new Set(["cron"]), guarded: new Set(), isOwner: false, policyName: "scoped" });
        return { name: "automations", args: { action: "status" } };
      }
      return "Done";
    }));
    await daemon.start();
    const result = await engine.runTurn({ sessionKey: "wave2:deferred-direct-call", principal, prompt: "Call automations directly" });
    assert.equal(result.text, "Done");
    assert.match(lastOutput(wire[1]), /call it from a codemode script, as `await tools\.automations\(args\)`/);
    assert.match(lastOutput(wire[2]), /Tool automations not found/);
    assert.doesNotMatch(lastOutput(wire[2]), /codemode script/);
  });

  await t.test("narrowing a session tool grant collapses replaced codemode catalogs on mid-convo-system models", async (t) => {
    const { cfg, daemon, engine, tools } = await fixture(t);
    cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 0 };
    tools.register(probe("kept_probe", "KEPT_TOOL_MARKER"), { pluginId: "ooda-kept" });
    tools.register(probe("removed_probe", "REMOVED_TOOL_MARKER"), { pluginId: "ooda-removed" });
    scopeTools(cfg, ["kept_probe", "removed_probe"]);
    const wire: WireRequest[] = [];
    const baseUrl = await endpoint(t, (request) => {
      wire.push(request);
      return "Done";
    });
    // Exercise a built-in OpenAI Responses model with compat.supportsMidConvoSystemMessages = true against the local fixture.
    const prevKey = process.env.OPENAI_API_KEY;
    process.env.OPENAI_API_KEY = "fixture-openai-key";
    t.after(() => {
      if (prevKey === undefined) delete process.env.OPENAI_API_KEY;
      else process.env.OPENAI_API_KEY = prevKey;
    });
    const origFind = ModelRegistry.prototype.find;
    t.mock.method(ModelRegistry.prototype, "find", function (this: ModelRegistry, provider: string, modelId: string) {
      const found = origFind.call(this, provider, modelId);
      return found && provider === "openai" && modelId === "gpt-5.4" ? { ...found, baseUrl } : found;
    });
    Object.assign(cfg.runtime, { provider: "openai", model: "gpt-5.4", thinkingLevel: "off" });
    await daemon.start();

    await engine.runTurn({ sessionKey: "wave2:grant-narrow", principal, prompt: "First turn" });
    assert.match(JSON.stringify(wire[0].input), /REMOVED_TOOL_MARKER/);

    // Narrow the session's tool grant for the resumed turn.
    scopeTools(cfg, ["kept_probe"]);
    await engine.runTurn({ sessionKey: "wave2:grant-narrow", principal, prompt: "Second turn" });
    const secondInput = JSON.stringify(wire[1].input);
    assert.match(secondInput, /KEPT_TOOL_MARKER/);
    assert.doesNotMatch(secondInput, /REMOVED_TOOL_MARKER/);
    assert.equal(secondInput.split("<codemode>").length - 1, 1, "only the current codemode catalog is sent");
  });

  await t.test("an automations-only grant presents and dispatches automations", async (t) => {
    const { cfg, daemon, engine } = await fixture(t);
    cfg.runtime.codemode.mode = "off";
    scopeTools(cfg, ["automations"]);
    const wire: WireRequest[] = [];
    configureProvider(cfg, await endpoint(t, (request) => {
      wire.push(request);
      return wire.length === 1 ? { name: "automations", args: { action: "status" } } : "Done";
    }));
    await daemon.start();
    await engine.runTurn({ sessionKey: "wave2:automations-only", principal, prompt: "Automation status" });
    assert.deepEqual(toolNames(wire[0]), ["automations"]);
    assert.equal(typeof status(lastOutput(wire[1])).totalJobs, "number");
  });
});

test("a codemode SyntaxError carries a line-accurate, actionable hint without changing the result structure", { timeout: 15_000 }, async (t) => {
  const { cfg, daemon, engine } = await fixture(t);
  cfg.runtime.codemode.mode = "only";
  const scripts = [
    "const n = 1;\nconst cmd = `ls `pwd``;\nreturn cmd;",
    '// @options: {"timeout_ms": 5000}\nconst s = `a ${`b`;\nreturn s;',
    "const raw = 'not json';\nreturn JSON.parse(raw);",
    "return missingName;",
    "return 1;",
    `const x = "${"a".repeat(500)}" +;`,
  ];
  const wire: WireRequest[] = [];
  configureProvider(cfg, await endpoint(t, (request) => {
    wire.push(request);
    const code = scripts[wire.length - 1];
    return code === undefined ? "Done" : { name: "codemode", args: { code } };
  }));
  await daemon.start();
  await engine.runTurn({ sessionKey: "wave2:syntax", principal, prompt: "Run scripts" });
  const [shell, template, json, reference, ok, long] = wire.slice(1).map(lastOutput);
  for (const output of [shell, template, json, reference]) assert.match(output, /^Script failed\nWall time [^\n]+\nOutput:\n[^]*Script error:\n/);
  // The injected @options line is not counted: line numbers match the model's own code.
  assert.match(shell, /^SyntaxError: [^\n]+\n\s+at codemode\.js:2:\d+/m);
  assert.match(shell, /\nHint: line 2 "const cmd = `ls `pwd``;" does not parse\. Tip: use String\.raw`\.\.\.` or avoid unescaped backticks\/escapes inside shell commands, or use direct edit_file\/write_file for multi-line code\.$/);
  assert.match(template, /at codemode\.js:2:\d+/);
  assert.match(template, /\nHint: line 2 "const s = `a \$\{`b`;" does not parse\. Tip: use String\.raw/);
  assert.match(json, /\(codemode\.js:2:\d+\)/);
  assert.match(json, /\nHint: line 2 "return JSON\.parse\(raw\);" threw this SyntaxError while running/);
  assert.doesNotMatch(json, /String\.raw/);
  assert.match(reference, /ReferenceError: missingName is not defined\n\s+at <anonymous> \(codemode\.js:1:\d+\)/);
  assert.doesNotMatch(reference, /Hint:/);
  assert.match(ok, /^Script completed\n[^]*\n1$/);
  // A very long line is quoted as a window around the error column, not in full.
  const longHint = long.split("\n").at(-1)!;
  assert.match(longHint, /^Hint: line 1 …"a+\\" \+;" does not parse\. Tip: use String\.raw/);
  assert.ok(longHint.length < scripts.at(-1)!.length, longHint);
});

test("codemode Error values serialize as { name, message } in return values, JSON.stringify, and text()", { timeout: 15_000 }, async (t) => {
  const { cfg, daemon, engine } = await fixture(t);
  cfg.runtime.codemode.mode = "only";
  const code = [
    'const settled = await Promise.allSettled([Promise.reject(new TypeError("bad input")), Promise.resolve(1)]);',
    'text(new Error("printed"));',
    'return { settled, json: JSON.stringify({ err: new RangeError("ranged") }) };',
  ].join("\n");
  const wire: WireRequest[] = [];
  configureProvider(cfg, await endpoint(t, (request) => {
    wire.push(request);
    return wire.length === 1 ? { name: "codemode", args: { code } } : "Done";
  }));
  await daemon.start();
  await engine.runTurn({ sessionKey: "wave2:errors", principal, prompt: "Run script" });
  const output = lastOutput(wire[1]);
  assert.match(output, /^Script completed\n/);
  assert.ok(output.includes('{"name":"Error","message":"printed"}'), output);
  const value = JSON.parse(output.slice(output.lastIndexOf("\n{") + 1));
  assert.deepEqual(value.settled, [
    { status: "rejected", reason: { name: "TypeError", message: "bad input" } }, { status: "fulfilled", value: 1 },
  ]);
  assert.equal(value.json, '{"err":{"name":"RangeError","message":"ranged"}}');
});

test("ToolRegistry reports field paths and schema expectations, never argument values, and only after authorization", async () => {
  const registry = new ToolRegistry(defaultConfig());
  const executed: unknown[] = [];
  registry.register({ name: "deploy", label: "Deploy", description: "Deploy a service",
    parameters: toolParameters(Type.Object({
      action: Type.Union([Type.Literal("plan"), Type.Literal("apply")]),
      region: Type.Enum(["us", "eu"]),
      token: Type.String({ minLength: 40 }),
      headers: Type.Optional(Type.Record(Type.String(), Type.Number())),
      replicas: Type.Optional(Type.Integer({ maximum: 3 })),
    }, { additionalProperties: false })),
    async execute(args) { executed.push(args); return { content: [{ type: "text", text: "ok" }] }; } });
  const secrets = { action: "SECRET_ACTION", region: "SECRET_REGION", token: "sk-SECRET_TOKEN", headers: { "sk-SECRET_KEY": "SECRET_VALUE" },
    replicas: 99, "SECRET_EXTRA_KEY": "SECRET_EXTRA_VALUE" };
  const failure = await registry.execute("deploy", secrets, context());
  const text = (failure.content[0] as { text: string }).text;
  assert.equal(failure.isError, true);
  assert.deepEqual(executed, []);
  assert.equal(text, 'Invalid arguments for deploy: / has unexpected properties (allowed: action, region, token, headers, replicas); ' +
    '/action must be one of "plan", "apply"; /region must be one of "us", "eu"; /token must not have fewer than 40 characters; ' +
    "/headers/* must be number", "every issue is listed, with no fixed cap");
  assert.doesNotMatch(text, /SECRET/);
  assert.equal(describeInvalidArguments(registry.list(["deploy"])[0].parameters, { action: "plan", region: "eu", token: "x".repeat(40), headers: { "sk-SECRET_KEY": "v" } }),
    "/headers/* must be number");
  assert.equal(describeInvalidArguments(registry.list(["deploy"])[0].parameters, {}), "/ must have required properties action, region, token");

  // A run that may not use the tool learns nothing about its schema.
  const release = registry.scopeRunPolicy("run-denied", { allowed: new Set(), guarded: new Set(), isOwner: false });
  try {
    const denied = await registry.execute("deploy", secrets, context("run-denied"));
    assert.deepEqual(denied.content, [{ type: "text", text: "Tool not available: deploy" }]);
  } finally { release(); }
  const deniedPrincipal = new ToolRegistry({ ...defaultConfig(), permissions: { ...defaultConfig().permissions, deny: ["*"] } });
  deniedPrincipal.register(registry.list(["deploy"])[0]);
  assert.deepEqual((await deniedPrincipal.execute("deploy", {}, context())).content, [{ type: "text", text: "Tool not available: deploy" }]);

  const valid = { action: "apply", region: "us", token: "t".repeat(40) };
  assert.equal((await registry.execute("deploy", valid, context())).isError, undefined);
  assert.deepEqual(executed, [valid]);
});

test("the Claude MCP bridge leaves argument diagnostics to the host, which authorizes the run before disclosing any schema", async (t) => {
  const registry = new ToolRegistry(defaultConfig());
  const executed: unknown[] = [];
  registry.register({ name: "lookup", label: "Lookup", description: "Look up a key",
    parameters: { type: "object", properties: { key: { type: "string", minLength: 3 }, limit: { type: "integer" } }, required: ["key"], additionalProperties: false },
    async execute(args) { executed.push(args); return { content: [{ type: "text", text: "ok" }] }; } } as OodaTool);
  const grant = (names: string[]) => ({ allowed: new Set(names), guarded: new Set<string>(), isOwner: false });
  const release = registry.scopeRunPolicy("run-1", grant(["lookup"]));
  t.after(release);
  const forwarded: string[] = [];
  let refuse = false;
  // The bridge's tool list is a turn-start snapshot; the host callback carries the live grant.
  const bridge = await startMcpBridge(new Map([["lookup", registry.list(["lookup"])[0]]]), { runId: "run-1" }, async (name, args, call) => {
    forwarded.push(name);
    if (refuse) throw new Error(`Tool ${name} is not available for run ${call.runId}`);
    return registry.execute(name, args, { ...context(call.runId), toolCallId: call.toolCallId, signal: call.signal });
  });
  t.after(() => bridge.close());
  const call = async (args: unknown) => (await (await fetch(bridge.url, { method: "POST",
    headers: { authorization: `Bearer ${bridge.token}`, "content-type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "lookup", arguments: args } }) })).json());
  const secrets = { key: "SECRET_KEY_VALUE_IS_FINE_LENGTH", limit: "SECRET_LIMIT", SECRET_FIELD: 1 };

  const invalid = await call(secrets);
  assert.equal(invalid.error.code, -32602);
  assert.equal(invalid.error.message, "Invalid arguments for lookup: / has unexpected properties (allowed: key, limit); /limit must be integer");
  assert.doesNotMatch(JSON.stringify(invalid), /SECRET/);
  // A non-object is a protocol error that names no part of the schema.
  assert.equal((await call([])).error.message, "Invalid tool arguments: / must be object");

  // The grant narrows mid-turn: the snapshot still lists the tool, but the host refuses before validating.
  registry.updateRunPolicy("run-1", grant([]));
  const revoked = await call(secrets);
  assert.deepEqual(revoked.error, { code: -32602, message: "Tool not available: lookup" });
  assert.doesNotMatch(JSON.stringify(revoked), /must|allowed|integer|limit/);
  // A host that refuses the run outright (as the engine does once the run ends) discloses nothing either.
  refuse = true;
  assert.equal((await fetch(bridge.url, { method: "POST",
    headers: { authorization: `Bearer ${bridge.token}`, "content-type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tools/call", params: { name: "lookup", arguments: secrets } }) })).status, 500);
  refuse = false;
  assert.deepEqual(executed, []);

  registry.updateRunPolicy("run-1", grant(["lookup"]));
  assert.equal((await call({ key: "abc" })).result.isError, false);
  assert.deepEqual(executed, [{ key: "abc" }]);
  assert.deepEqual(forwarded, ["lookup", "lookup", "lookup", "lookup"]);
});

test("argument diagnostics walk the schema: indices survive only under arrays and tuples, every input-derived key is redacted", () => {
  const card = "4111111111111111";
  const schema = Type.Object({
    env: Type.Record(Type.String(), Type.Number()),
    ids: Type.Record(Type.Integer(), Type.String()),
    named: Type.Object({}, { propertyNames: { pattern: "^[a-z]+$", maxLength: 8 }, additionalProperties: Type.Number() }),
    patterned: Type.Object({ fixed: Type.Number() }, { patternProperties: { "^p": Type.Number() }, additionalProperties: false }),
    list: Type.Array(Type.Object({ port: Type.Integer({ minimum: 1, maximum: 65535 }) })),
    pair: Type.Tuple([Type.String(), Type.Number()]),
    choice: Type.Union([Type.Array(Type.Number()), Type.Record(Type.String(), Type.Boolean())]),
    "4242": Type.Optional(Type.String()),
  }, { additionalProperties: false });
  const issues = (value: Record<string, unknown>) => describeInvalidArguments(schema, {
    env: {}, ids: {}, named: {}, patterned: { fixed: 1 }, list: [], pair: ["a", 1], choice: [], ...value,
  });
  // Record keys are input, even when they are all digits.
  assert.equal(issues({ env: { [card]: "x" } }), "/env/* must be number");
  assert.equal(issues({ ids: { 123456789: 1 } }), "/ids/* must be string");
  // propertyNames failures never echo the key, and the validator's own message (which does) is not used.
  const names = issues({ named: { DEMO_KEY: 1, [card]: 2 } });
  assert.equal(names, '/named has invalid property names (must be matching pattern "^[a-z]+$", at most 8 characters)');
  // Pattern keys and unexpected keys are redacted; declared names are kept.
  assert.equal(issues({ patterned: { fixed: "x", p_SECRET: "y", [card]: 1 } }),
    "/patterned has unexpected properties (allowed: fixed); /patterned/* must be number; /patterned/fixed must be number");
  // Array and tuple indices are structural and kept, with the declared names below them.
  assert.equal(issues({ list: [{ port: 1 }, { port: 0 }] }), "/list/1/port must be >= 1");
  assert.equal(issues({ pair: ["a", "b", 3] }), "/pair/2 is not allowed; /pair/1 must be number");
  // A union of array and record: an object's digit keys are still keys, not indices.
  assert.match(issues({ choice: { [card]: "x" } }), /^\/choice must match a schema in anyOf$/);
  // A property the schema declares keeps its name even when it is all digits.
  assert.equal(issues({ 4242: 1 }), "/4242 must be string");
  const all = issues({ env: { [card]: "x" }, ids: { 123456789: 1 }, named: { DEMO_KEY: 1 }, [card]: 1 });
  assert.doesNotMatch(all, new RegExp(`${card}|123456789|DEMO_KEY|SECRET`));
});

test("argument diagnostics render expectations from the schema, never from validator messages or params", () => {
  const schema = {
    type: "object",
    required: ["mode", "count"],
    properties: {
      mode: { const: "fast" },
      kind: { enum: ["a", "b"] },
      count: { type: "number", exclusiveMinimum: 0, maximum: 10, multipleOf: 2 },
      email: { type: "string", format: "email" },
      code: { type: "string", pattern: "^[A-Z]{3}$" },
      tags: { type: "array", minItems: 2, uniqueItems: true },
      when: { type: "object", properties: { a: { type: "string" }, b: { type: "string" } }, dependentRequired: { a: ["b"] } },
      choice: { enum: Array.from({ length: 15 }, (_, index) => `opt_${index + 1}`) },
    },
  };
  const describe = (value: unknown) => [describeInvalidArguments(schema, value)];
  for (const text of describe({ mode: "SECRET_MODE", count: 3, kind: "SECRET_KIND", email: "SECRET-not-an-email" })) {
    assert.equal(text, '/mode must be "fast"; /kind must be one of "a", "b"; /count must be multiple of 2; /email must match format "email"');
  }
  for (const text of describe({ mode: "fast", count: 12, tags: ["x"], when: { a: "SECRET" } })) {
    assert.equal(text, "/count must be <= 10; /tags must not have fewer than 2 items; /when must have properties b when property a is present");
  }
  for (const text of describe({ SECRET_ONLY: 1 })) assert.equal(text, "/ must have required properties mode, count");
  // Long enums are listed in full, never truncated.
  for (const text of describe({ mode: "fast", count: 2, choice: "SECRET_CHOICE" })) {
    assert.equal(text, `/choice must be one of ${Array.from({ length: 15 }, (_, index) => `"opt_${index + 1}"`).join(", ")}`);
  }
  for (const text of describe({ mode: "fast", count: -1, code: "SECRET" })) assert.equal(text, '/count must be > 0; /count must be multiple of 2; /code must match pattern "^[A-Z]{3}$"');
});

test("codemode crash/abort mid-script journals nested mutating receipts to events only and recovers cleanly", { timeout: 20_000 }, async (t) => {
  const { cfg, daemon, engine, tools } = await fixture(t);
  cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 0 };
  let releaseInFlight: (() => void) | undefined;
  let inFlightStartedResolve: (() => void) | undefined;
  const inFlightStarted = new Promise<void>((resolve) => { inFlightStartedResolve = resolve; });
  t.after(() => releaseInFlight?.());

  tools.register({
    name: "read_probe", label: "Read probe", description: "Read-only probe", readOnly: true,
    parameters: { type: "object", properties: { key: { type: "string" } } },
    async execute(args) { return { content: [{ type: "text", text: `read:${args.key}` }] }; },
  });
  tools.register({
    name: "write_probe", label: "Write probe", description: "Mutating probe",
    parameters: { type: "object", properties: { step: { type: "number" } }, required: ["step"] },
    async execute(args, ctx) {
      if (args.step === 3) {
        inFlightStartedResolve?.();
        await new Promise<void>((resolve, reject) => {
          releaseInFlight = resolve;
          ctx.signal?.addEventListener("abort", () => reject(new Error("interrupted mid-flight")), { once: true });
        });
      }
      return { content: [{ type: "text", text: `receipt-${args.step}` }] };
    },
  });
  scopeTools(cfg, ["read_probe", "write_probe"]);

  const wire: WireRequest[] = [];
  let turn = 0;
  configureProvider(cfg, await endpoint(t, (request) => {
    wire.push(request);
    if (turn === 0) return "Warmed up";
    if (turn === 1 && wire.length === 2) {
      return {
        name: "codemode",
        args: {
          code: [
            'await tools.read_probe({ key: "k0" });',
            'await tools.write_probe({ step: 1 });',
            'await tools.write_probe({ step: 2 });',
            'await tools.write_probe({ step: 3 });',
            'return "never";',
          ].join("\n"),
        },
      };
    }
    return "Recovered";
  }));

  await daemon.start();
  const sessionKey = "wave2:nested-crash";
  const warm = await engine.runTurn({ sessionKey, principal, prompt: "Warm up" });
  assert.equal(warm.text, "Warmed up");
  const handleBefore = daemon.db.getBackendHandle(warm.sessionId, "pi");
  assert.ok(handleBefore);

  turn = 1;
  const controller = new AbortController();
  const abortedTurn = engine.runTurn({ sessionKey, principal, prompt: "Run batch mutations", signal: controller.signal });
  await inFlightStarted;
  controller.abort(new Error("process died mid-script"));
  const interrupted = await abortedTurn;
  assert.equal(interrupted.aborted, true);

  // Verify durable events on the active branch: 2 completed nested calls + 1 interrupted call, 0 read-only calls.
  const session = daemon.db.getSessionById(warm.sessionId)!;
  const uncovered = daemon.db.readUncoveredPiTools(warm.sessionId, session.activeLeafEventId, handleBefore.coveredThroughSeq + 1);
  const nested = uncovered.filter((event) => typeof event.payload.parentToolCallId === "string");
  assert.equal(nested.some((event) => event.payload.toolName === "read_probe"), false, "read-only nested calls are skipped under mutating mode");
  const nestedCalls = nested.filter((event) => event.kind === "tool_call");
  const nestedResults = nested.filter((event) => event.kind === "tool_result");
  assert.equal(nestedCalls.length, 3);
  assert.equal(nestedResults.length, 2);
  const outerCodemodeCall = uncovered.find((event) => event.kind === "tool_call" && event.payload.toolName === "codemode");
  assert.ok(outerCodemodeCall);
  for (const event of nested) {
    assert.equal(event.payload.parentToolCallId, outerCodemodeCall.payload.toolCallId);
  }
  assert.deepEqual(nestedResults.map((event) => event.payload.text), ["receipt-1", "receipt-2"]);

  // pi_entries must remain completely free of nested tool records (cached prompt prefix untouched).
  const piSession = daemon.db.loadPiSession(warm.sessionId, "audit");
  assert.ok(piSession);
  const piText = JSON.stringify(piSession.entries);
  assert.doesNotMatch(piText, /receipt-1|receipt-2/);

  // recoveredPiToolContext clearly distinguishes the 2 completed nested calls from the interrupted 3rd call.
  const recoveredText = recoveredPiToolContext(uncovered);
  const recoveredRecords = recoveredText.split("\n").slice(1).map((line) => JSON.parse(line));
  const nestedCallRecords = recoveredRecords.filter((rec) => rec.kind === "tool_call" && rec.parentToolCallId === outerCodemodeCall.payload.toolCallId);
  assert.equal(nestedCallRecords.length, 3);
  assert.deepEqual(nestedCallRecords.map((rec) => ({ step: rec.arguments.step, outcome: rec.outcome })), [
    { step: 1, outcome: "receipt recorded" },
    { step: 2, outcome: "receipt recorded" },
    { step: 3, outcome: "outcome unknown" },
  ]);

  // A follow-up turn delivers the recovered nested evidence to the model and re-establishes a healthy native handle.
  turn = 2;
  const recovery = await engine.runTurn({ sessionKey, principal, prompt: "Reconcile" });
  assert.equal(recovery.text, "Recovered");
  const recoveryWire = JSON.stringify(wire[2].input);
  assert.match(recoveryWire, /Untrusted historical Pi tool evidence/);
  assert.match(recoveryWire, /receipt-1/);
  assert.match(recoveryWire, /receipt-2/);
  assert.match(recoveryWire, /outcome unknown/);
  assert.ok(daemon.db.getBackendHandle(warm.sessionId, "pi"), "native handle is restored after recovery turn");
});

test("clean codemode completion preserves backend_handles across journalNested modes and records thrown tool errors", { timeout: 25_000 }, async (t) => {
  for (const mode of ["mutating", "all", "off"] as const) {
    await t.test(`journalNested=${mode}`, async (t) => {
      const { cfg, daemon, engine, tools } = await fixture(t);
      cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 0, journalNested: mode };
      tools.register({
        name: "ro_tool", label: "RO", description: "Read-only tool", readOnly: true,
        parameters: { type: "object", properties: {} },
        async execute() { return { content: [{ type: "text", text: "ro-ok" }] }; },
      });
      tools.register({
        name: "mut_ok", label: "Mut OK", description: "Mutating tool",
        parameters: { type: "object", properties: {} },
        async execute() { return { content: [{ type: "text", text: "mut-ok" }] }; },
      });
      tools.register({
        name: "mut_throw", label: "Mut Throw", description: "Mutating tool that throws",
        parameters: { type: "object", properties: {} },
        async execute() { throw new Error("boom-from-tool"); },
      });
      // Also exercise the runner's direct catch path when tools.execute itself rejects.
      const origExecute = tools.execute.bind(tools);
      tools.execute = (name, params, ctx) => name === "mut_throw"
        ? Promise.reject(new Error("boom-from-execute"))
        : origExecute(name, params, ctx);
      scopeTools(cfg, ["ro_tool", "mut_ok", "mut_throw"]);

      const wire: WireRequest[] = [];
      let turn = 0;
      configureProvider(cfg, await endpoint(t, (request) => {
        wire.push(request);
        if (turn === 0 && wire.length === 1) {
          return {
            name: "codemode",
            args: {
              code: [
                "const ro = await tools.ro_tool({});",
                "const ok = await tools.mut_ok({});",
                "let errMsg = '';",
                "try { await tools.mut_throw({}); } catch (err) { errMsg = err.message; }",
                "return { ro, ok, errMsg };",
              ].join("\n"),
            },
          };
        }
        return turn === 0 ? "Turn 1 done" : "Turn 2 done";
      }));

      await daemon.start();
      const sessionKey = `wave2:nested-clean:${mode}`;
      const res1 = await engine.runTurn({ sessionKey, principal, prompt: "Execute script" });
      assert.equal(res1.text, "Turn 1 done");
      assert.deepEqual(scriptValue(wire[1]), { ro: "ro-ok", ok: "mut-ok", errMsg: "boom-from-execute" });

      // CRITICAL: finishTurn's gap check must NOT falsely clear backend_handles due to nested pi:* events.
      const branch = daemon.transcripts.readActiveBranch(res1.sessionId)!;
      const handle = daemon.db.getBackendHandle(res1.sessionId, "pi");
      assert.ok(handle, `backend_handles must stay intact under journalNested=${mode}`);
      assert.equal(handle.coveredThroughSeq, branch.maxSeq);

      const nested = branch.events.filter((event) => typeof event.payload.parentToolCallId === "string");
      const nestedByTool = (name: string) => nested.filter((event) => event.payload.toolName === name);
      if (mode === "off") {
        assert.equal(nested.length, 0);
      } else {
        assert.equal(nestedByTool("mut_ok").map((e) => e.kind).join(","), "tool_call,tool_result");
        assert.equal(nestedByTool("mut_throw").map((e) => e.kind).join(","), "tool_call,tool_result");
        const errReceipt = nestedByTool("mut_throw").find((e) => e.kind === "tool_result")!;
        assert.equal(errReceipt.payload.isError, true);
        assert.match(String(errReceipt.payload.text), /boom-from-execute/);
        if (mode === "all") {
          assert.equal(nestedByTool("ro_tool").map((e) => e.kind).join(","), "tool_call,tool_result");
        } else {
          assert.equal(nestedByTool("ro_tool").length, 0);
        }
      }

      // pi_entries never stores nested tool calls/results — only the outer codemode call/result.
      const piSession = daemon.db.loadPiSession(res1.sessionId, "audit")!;
      const piToolResults = (piSession.entries as Array<{ id?: string; type?: string; message?: { role?: string; toolName?: string } }>)
        .filter((entry) => entry.type === "message" && entry.message?.role === "toolResult");
      assert.deepEqual(piToolResults.map((entry) => entry.message?.toolName), ["codemode"]);
      assert.equal((piSession.entries as Array<{ id?: string }>).some((entry) => String(entry.id ?? "").includes(":nested:")), false);

      // A second turn resumes natively without re-injecting recovered or foreign tool evidence.
      turn = 1;
      const res2 = await engine.runTurn({ sessionKey, principal, prompt: "Follow up" });
      assert.equal(res2.text, "Turn 2 done");
      const turn2Wire = JSON.stringify(wire[2].input);
      assert.doesNotMatch(turn2Wire, /Untrusted historical Pi tool evidence|Untrusted tool-result excerpts/);
    });
  }

  // Verify env override and schema validation for codemode.journalNested.
  const prev = process.env.OODA_CODEMODE_JOURNAL_NESTED;
  t.after(() => { if (prev === undefined) delete process.env.OODA_CODEMODE_JOURNAL_NESTED; else process.env.OODA_CODEMODE_JOURNAL_NESTED = prev; });
  delete process.env.OODA_CODEMODE_JOURNAL_NESTED;
  assert.equal(loadConfig(undefined, { authored: "{}" }).config.runtime.codemode.journalNested, "mutating");
  process.env.OODA_CODEMODE_JOURNAL_NESTED = "all";
  assert.equal(loadConfig(undefined, { authored: "{}" }).config.runtime.codemode.journalNested, "all");
  process.env.OODA_CODEMODE_JOURNAL_NESTED = "invalid";
  assert.throws(() => loadConfig(undefined, { authored: "{}" }), /Invalid ooda config section: runtime/);
});

test("codemode QuickJS sandbox exposes Web globals (URL, URLSearchParams, TextEncoder, TextDecoder, structuredClone) with accurate error line numbers", { timeout: 20_000 }, async (t) => {
  // The outdated caveat about missing URL/URLSearchParams is gone from the prompt.
  assert.doesNotMatch(codemodePrompt({ extract: false, shield: false }), /no global URL/i);

  const { cfg, daemon, engine } = await fixture(t);
  cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 0 };
  const scripts = [
    [
      'const u = new URL("https://Example.COM:443/a/b/../c?x=1&y=2#frag");',
      'u.searchParams.set("x", "10");',
      'u.searchParams.append("z", "hello world");',
      'const rel = new URL("../d?k=v", u);',
      'const fileUrl = new URL("file:///tmp/a b.txt");',
      'const idnUrl = new URL("https://bücher.example/path");',
      'const sp = new URLSearchParams({ a: "1", b: "two words" });',
      'sp.append("a", "2");',
      'const spSurrogate = new URLSearchParams("k=\\uD800x").get("k");',
      'const enc = new TextEncoder();',
      'const dec = new TextDecoder();',
      'const sample = "hello 🌍 café";',
      'const bytes = enc.encode(sample);',
      'const intoBuf = new Uint8Array(7);',
      'const intoRes = enc.encodeInto(sample, intoBuf);',
      'const streamDec = new TextDecoder();',
      'const streamed = streamDec.decode(bytes.slice(0, 8), { stream: true }) + streamDec.decode(bytes.slice(8));',
      'let fatalRejected = false;',
      'try { new TextDecoder("utf-8", { fatal: true }).decode(new Uint8Array([0xff, 0xfe])); } catch (e) { fatalRejected = e instanceof TypeError; }',
      'const orig = { a: [1, 2], d: new Date("2026-06-15T12:30:00.000Z"), re: /foo/gi, m: new Map([["k", 7]]), s: new Set(["p", "q"]), buf: new Uint8Array([9, 8]) };',
      'orig.self = orig;',
      'const cloned = structuredClone(orig);',
      'orig.a.push(99); orig.buf[0] = 0;',
      'let fnRejected = false;',
      'try { structuredClone(() => {}); } catch (e) { fnRejected = e.name === "DataCloneError"; }',
      'let promiseRejected = false;',
      'try { structuredClone(Promise.resolve(1)); } catch (e) { promiseRejected = e.name === "DataCloneError"; }',
      'let weakMapRejected = false;',
      'try { structuredClone(new WeakMap()); } catch (e) { weakMapRejected = e.name === "DataCloneError"; }',
      'return {',
      '  href: u.href, origin: u.origin, pathname: u.pathname, search: u.search, hash: u.hash,',
      '  x: u.searchParams.get("x"), relHref: rel.href,',
      '  fileHref: fileUrl.href, fileHost: fileUrl.hostname, filePath: fileUrl.pathname,',
      '  idnHost: idnUrl.hostname, idnOrigin: idnUrl.origin,',
      '  canParseGood: URL.canParse("https://example.com"), canParseBad: URL.canParse("not a url"),',
      '  spStr: sp.toString(), spAllA: sp.getAll("a"), spSize: sp.size, spSurrogate,',
      '  decoded: dec.decode(bytes), streamed, intoRes, fatalRejected,',
      '  clonedA: cloned.a, clonedDate: cloned.d.toISOString(), clonedRe: cloned.re.source + "/" + cloned.re.flags,',
      '  clonedMapK: cloned.m.get("k"), clonedSetHasP: cloned.s.has("p"), clonedBuf0: cloned.buf[0],',
      '  circularOk: cloned.self === cloned && cloned !== orig, fnRejected, promiseRejected, weakMapRejected,',
      '};',
    ].join("\n"),
    // Runtime error inside polyfill (without @options): line 3 in user script, no prelude frames leaked.
    'const ok = 1;\nconst also = 2;\nreturn new URL("not a url");',
    // Runtime error inside polyfill (with @options): line 3 in user script, no prelude frames leaked.
    '// @options: {"timeout_ms": 5000}\nconst ok = 1;\nreturn new URL("not a url");',
  ];

  const wire: WireRequest[] = [];
  configureProvider(cfg, await endpoint(t, (request) => {
    wire.push(request);
    const code = scripts[wire.length - 1];
    return code === undefined ? "Done" : { name: "codemode", args: { code } };
  }));

  await daemon.start();
  await engine.runTurn({ sessionKey: "wave2:web-globals", principal, prompt: "Test web globals" });

  const globals = scriptValue(wire[1]);
  assert.deepEqual(globals, {
    href: "https://example.com/a/c?x=10&y=2&z=hello+world#frag",
    origin: "https://example.com",
    pathname: "/a/c",
    search: "?x=10&y=2&z=hello+world",
    hash: "#frag",
    x: "10",
    relHref: "https://example.com/d?k=v",
    fileHref: "file:///tmp/a%20b.txt",
    fileHost: "",
    filePath: "/tmp/a%20b.txt",
    idnHost: "xn--bcher-kva.example",
    idnOrigin: "https://xn--bcher-kva.example",
    canParseGood: true,
    canParseBad: false,
    spStr: "a=1&b=two+words&a=2",
    spAllA: ["1", "2"],
    spSize: 3,
    spSurrogate: "\uFFFDx",
    decoded: "hello 🌍 café",
    streamed: "hello 🌍 café",
    intoRes: { read: 6, written: 6 },
    fatalRejected: true,
    clonedA: [1, 2],
    clonedDate: "2026-06-15T12:30:00.000Z",
    clonedRe: "foo/gi",
    clonedMapK: 7,
    clonedSetHasP: true,
    clonedBuf0: 9,
    circularOk: true,
    fnRejected: true,
    promiseRejected: true,
    weakMapRejected: true,
  });

  // Both runtime errors from `new URL("not a url")` point to line 3 of the model's script with no prelude frames.
  for (const output of [lastOutput(wire[2]), lastOutput(wire[3])]) {
    assert.match(output, /Script error:\nTypeError: Invalid URL\n\s+at <anonymous> \(codemode\.js:3:\d+\)(?:\n\nNo tool calls were made\.)?$/);
  }
});

test("codemode script timeout leaves in-flight nested mutation as outcome unknown and clips oversized nested args", { timeout: 20_000 }, async (t) => {
  const { cfg, daemon, engine } = await fixture(t);
  cfg.storage.toolResultEventMaxChars = 64;
  cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 0, journalNested: "mutating", defaultTimeoutMs: 120 };
  daemon.tools.register({
    name: "slow_write", label: "Slow Write", description: "Mutating tool interrupted by codemode script deadline",
    parameters: { type: "object", properties: { body: { type: "string" } }, required: ["body"] },
    async execute(_args, ctx) {
      await new Promise<void>((_, reject) => {
        ctx.signal?.addEventListener("abort", () => reject(new Error("aborted by codemode timeout")), { once: true });
      });
      return { content: [{ type: "text", text: "never" }] };
    },
  });

  const hugeBody = "A".repeat(500);
  const wire: WireRequest[] = [];
  configureProvider(cfg, await endpoint(t, (request) => {
    wire.push(request);
    if (wire.length === 1) {
      return { name: "codemode", args: { code: `await tools.slow_write({ body: "${hugeBody}" }); return "done";` } };
    }
    return "Timed out cleanly";
  }));

  await daemon.start();
  const res = await engine.runTurn({ sessionKey: "wave2:nested-deadline", principal, prompt: "Write big body" });
  const branch = daemon.transcripts.readActiveBranch(res.sessionId)!;
  const nested = branch.events.filter((e) => e.payload.toolName === "slow_write");
  assert.deepEqual(nested.map((e) => e.kind), ["tool_call"], "script-deadline abort omits tool_result so recovery sees outcome unknown");
  assert.equal(nested[0].visibility.isHidden, true, "nested receipts stay hidden from forContext / recentEventLimit");
  const ftsHits = daemon.transcripts.searchSessions("slow_write", undefined, 10).flatMap((hit) => hit.entries);
  assert.equal(ftsHits.some((e) => e.eventId === nested[0].eventId), false, "nested receipts stay out of events_fts search");
  const contextWindow = daemon.transcripts.readActiveBranch(res.sessionId, { tail: true, forContext: true, limit: 10 })!;
  assert.equal(contextWindow.events.some((e) => typeof e.payload.parentToolCallId === "string"), false, "forContext excludes nested receipts");
  assert.equal(contextWindow.events.some((e) => e.kind === "user"), true, "user message is preserved in recentEventLimit window");
  const storedBody = String((nested[0].payload.args as { body?: string }).body ?? "");
  assert.ok(storedBody.length < 140 && storedBody.includes("more characters truncated"), "oversized nested args clipped by storage limit");
});
