import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { TestContext } from "node:test";
import type { OodaTool, Principal, ToolCallContext } from "@unblocklabs/ooda-sdk";
import { Type } from "typebox";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { toolParameters } from "../src/tools/params.ts";
import { describeInvalidArguments, ToolRegistry } from "../src/tools/registry.ts";
import { startMcpBridge } from "../packages/ooda-runner-claude/src/mcp-bridge.ts";

const principal = { medium: "api", chatType: "internal", userId: "test-user" } satisfies Principal;

type WireTool = { name: string; description?: string };
type WireRequest = { tools?: WireTool[]; input: Array<{ type?: string; output?: string; role?: string }> };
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
      for (const heading of ["## mcp:benchmax", "## ooda-browser", "## ooda-macos", "## ooda-secret"]) {
        assert.ok(description.includes(heading), heading);
      }
      // The only core tool, read_file, is a direct tool: declared once, not listed again in the catalog.
      assert.doesNotMatch(description, /## core/);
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
    assert.deepEqual(scriptValue(wire[1]), ["direct ran", "script ran"]);
    assert.equal(codemodeDescription(wire[1]), description, "the codemode description is stable across requests");
    if (!deduplicated) {
      // Without the fix's exclusion, a listed direct tool spends the budget and crowds out the script-only tool.
      assert.match(description, /### `direct_small`/);
      assert.doesNotMatch(description, /### `script_big`/);
      return;
    }
    assert.deepEqual(toolNames(wire[0]).sort(), ["codemode", "direct_small"]);
    assert.doesNotMatch(description, /### `direct_small`|DIRECT_MARKER/);
    assert.match(description, /### `script_big`/);
    assert.match(description, /Direct tools are also callable in scripts as tools\.<name>\(args\)[^\n]*: direct_small$/m);
    assert.match(description, /return structured objects \(e\.g\., tools\.read_file\(\.\.\.\)\.content, tools\.process\(\.\.\.\)\.output\).*text\(r\)/);
    assert.equal(JSON.stringify(wire[0].tools).split("DIRECT_MARKER").length - 1, 1, "the direct schema is sent exactly once");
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
    assert.match(description, /### `cron`/);
    assert.doesNotMatch(description, /automations/);
    assert.ok(!toolNames(wire[0]).includes("automations"));
    const { cron, automations } = scriptValue(wire[1]);
    assert.deepEqual(automations, cron);
    assert.equal(typeof cron.totalJobs, "number");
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
