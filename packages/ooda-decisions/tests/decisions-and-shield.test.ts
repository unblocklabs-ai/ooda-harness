import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import type { OodaPluginApi, OodaTool, ToolCallContext, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import plugin, { createOutputShield, type OodaDecisionsConfig } from "../dist/index.js";
import { shieldToolOutput, type ShieldResult } from "../dist/shield.js";

const model = "liquid/d1.2-ultra";
const returnedModel = `${model}-20261116`;
const png = { data: "aW1hZ2U=", mimeType: "image/png" };
const runContext: ToolCallContext = {
  agentId: "agent", sessionId: "session", sessionKey: "session", conversationId: "conversation",
  runId: "run", lane: "api", principal: { medium: "test", chatType: "direct" }, workspace: import.meta.dirname,
};

type Request = { path: string; auth?: string; body: Record<string, unknown> };
type Reply = { status?: number; retryAfter?: string; body?: unknown };

async function mockHttp(t: TestContext, reply: (req: Request, index: number) => Reply | Promise<Reply>) {
  const requests: Request[] = [];
  let active = 0;
  let peak = 0;
  let handlerError: unknown;
  const server = createServer(async (req, res) => {
    try {
      const buffers: Buffer[] = [];
      for await (const part of req) buffers.push(part);
      const request = { path: req.url ?? "", auth: req.headers.authorization, body: JSON.parse(Buffer.concat(buffers).toString("utf8")) };
      const index = requests.push(request) - 1;
      peak = Math.max(peak, ++active);
      try {
        const response = await reply(request, index);
        const headers = { "content-type": "application/json", ...(response.retryAfter !== undefined && { "retry-after": response.retryAfter }) };
        res.writeHead(response.status ?? 200, headers).end(JSON.stringify(response.body ?? {}));
      } finally { active--; }
    } catch (error) {
      handlerError = error;
      res.writeHead(500).end();
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(async () => {
    const closed = once(server, "close");
    server.close();
    server.closeAllConnections();
    await closed;
    if (handlerError) throw handlerError;
  });
  const address = server.address();
  assert(address && typeof address !== "string");
  const origin = `http://127.0.0.1:${address.port}`;
  return { origin, config: { endpoint: `${origin}/v1/decisions`, apiKey: "mock-key" }, requests, peak: () => peak };
}

async function register(config: OodaDecisionsConfig) {
  const tools = new Map<string, OodaTool>();
  await plugin.register({
    host: { pluginConfig: { ...config } } as OodaPluginApi["host"],
    registerTool: tool => tools.set(tool.name, tool),
    registerMedium() {}, registerRunner() {}, registerWakeContributor() {}, registerObservationSink() {}, registerService() {},
  });
  return tools;
}

function structured(result: ToolExecutionResult) {
  const content = result.content[0];
  assert(content?.type === "text");
  assert("structuredContent" in result && result.structuredContent);
  assert.deepEqual(JSON.parse(content.text), result.structuredContent);
  assert.equal(typeof Reflect.get(result.structuredContent, "latencyMs"), "number");
  return result.structuredContent;
}

async function testDir(t: TestContext) {
  const dir = await mkdtemp(join(import.meta.dirname, ".tmp-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

async function checkSpill(result: ShieldResult, raw: string) {
  assert(result.spillPath);
  assert(result.text.includes(`[Full raw output saved to ${result.spillPath} (${raw.length} chars) — use read or codemode to inspect exact lines]`));
  assert.equal(await readFile(result.spillPath, "utf8"), raw);
  assert.equal((await stat(result.spillPath)).mode & 0o777, 0o600);
}

test("decide normalizes all three primitives and retries a confirmed pre-dispatch 503", async t => {
  const answers = {
    yes: { type: "noul", noul: 0.9 },
    route: { type: "choice", choice: "now", confidence: 0.8, probabilities: { now: 0.8, later: 0.2 } },
    queue: { type: "choice", choice: "skip", confidence: 1, probabilities: { skip: 1, send: 0 } },
    urgency: { type: "score", score: 2.5, confidence: 0.5, probabilities: { 0: 0, 1: 0, 2: 0.5, 3: 0.5 } },
  };
  const server = await mockHttp(t, (_, index) => index === 0
    ? { status: 503, retryAfter: "0" } : { body: { model: returnedModel, answers } });
  const decide = (await register({ ...server.config, preDispatchRetryAfterOrigins: [server.origin] })).get("decide");
  assert(decide && "outputSchema" in decide && decide.outputSchema);
  const output = structured(await decide.execute({
    state: { event: "new" }, images: [png], timeoutMs: 0,
    questions: {
      yes: { type: "noul", instructions: "Is it new?", options: ["New", "Already seen"] },
      route: { type: "choice", instructions: "When?", options: { now: "Work now", later: "Defer" } },
      queue: { type: "choice", instructions: "Queue it?", criteria: ["skip", "send"] },
      urgency: { type: "score", instructions: "How urgent?", criteria: { 3: "urgent", 0: "none", 1: "low", 2: "high" } },
    },
  }, runContext));
  assert.deepEqual(output, { model: returnedModel, answers, latencyMs: Reflect.get(output, "latencyMs") });
  const expected = {
    path: "/v1/decisions", auth: "Bearer mock-key",
    body: {
      model, state: [{ event: "new" }, { type: "image", ...png }], questions: {
        yes: { type: "noul", instructions: "Is it new?", criteria: { true: "New", false: "Already seen" } },
        route: { type: "choice", instructions: "When?", criteria: { now: "Work now", later: "Defer" } },
        queue: { type: "choice", instructions: "Queue it?", criteria: { skip: "skip", send: "send" } },
        urgency: { type: "score", instructions: "How urgent?", criteria: ["none", "low", "high", "urgent"] },
      },
    },
  };
  assert.deepEqual(server.requests, [expected, expected]);
});

test("decide does not retry untrusted or ambiguous responses, or retry past its deadline", async t => {
  const server = await mockHttp(t, (_, index) => [
    { status: 503, retryAfter: "0" }, { status: 500, retryAfter: "0" }, { status: 503, retryAfter: "120" },
  ][index] ?? { status: 400 });
  const params = { state: "hello", questions: { yes: { type: "noul", instructions: "Is there a greeting?" } } };
  const untrusted = (await register(server.config)).get("decide")!;
  const trusted = (await register({ ...server.config, preDispatchRetryAfterOrigins: [server.origin] })).get("decide")!;
  await assert.rejects(untrusted.execute(params, runContext), { status: 503, retryAfter: false });
  await assert.rejects(trusted.execute(params, runContext), { status: 500 });
  await assert.rejects(trusted.execute(params, runContext), { status: 503, retryAfter: true });
  assert.equal(server.requests.length, 3);
  assert.deepEqual(server.requests[0]?.body.state, ["hello"]);
});

test("extract derives its endpoint, normalizes d1.2 fields, and preserves verbatim offsets with confidence", async t => {
  const answers = {
    vendor: { type: "text", value: "Acme", span: [0, 4], confidence: 0.9 },
    quote: { type: "list", value: ["XL"], spans: [[10, 12]], confidences: [0.85] },
    quantity: { type: "number", value: 2.5 },
    day: { type: "date", value: null },
  };
  const server = await mockHttp(t, () => ({ body: { model, answers } }));
  const dir = await testDir(t);
  const apiKeyFile = join(dir, "secrets.env");
  await writeFile(apiKeyFile, "CODEX_LB_API_KEY=file-key\n", { mode: 0o600 });
  const extract = (await register({ ...server.config, apiKey: "", apiKeyFile })).get("extract");
  assert(extract && "outputSchema" in extract && extract.outputSchema);
  const state = "Acme sold XL, qty 2.50";
  const output = structured(await extract.execute({ state, fields: {
    vendor: { type: "text" }, quote: { type: "list", null_threshold: 0.75 },
    quantity: { type: "number", null_threshold: 0.8, decimals: 2 }, day: { type: "date" },
  } }, runContext));
  assert.deepEqual(output, {
    model, fields: answers, spans: { vendor: [0, 4], quote: [[10, 12]] }, confidences: { quote: [0.85] },
    latencyMs: Reflect.get(output, "latencyMs"),
  });
  assert.deepEqual(server.requests, [{ path: "/v1/extractions", auth: "Bearer file-key", body: {
    model, state, fields: {
      vendor: { type: "text", null_threshold: 0.5 }, quote: { type: "list", items: "text" },
      quantity: { type: "number", null_threshold: 0.8, decimals: 2 }, day: { type: "date", null_threshold: 0.5 },
    },
  } }]);
});

test("extract only dispatches images with estimate-only fields and rejects a cross-origin override", async t => {
  const estimate = { type: "estimate", mean: 12, median: 13, p10: 9, p90: 15 };
  const server = await mockHttp(t, () => ({ body: { model, answers: { boxes: estimate } } }));
  const extract = (await register({ ...server.config, extractionsEndpoint: `${server.origin}/estimate` })).get("extract")!;
  await assert.rejects(extract.execute({ state: "boxes", assets: [png], fields: { name: { type: "text" } } }, runContext), /estimate-only/);
  assert.equal(server.requests.length, 0);
  const output = structured(await extract.execute({ state: { shipment: 42 }, assets: [png], fields: {
    boxes: { type: "estimate", null_threshold: 0.2, unit: "boxes" },
  } }, runContext));
  assert.deepEqual(output, { model, fields: { boxes: estimate }, latencyMs: Reflect.get(output, "latencyMs") });
  assert.deepEqual(server.requests, [{ path: "/estimate", auth: "Bearer mock-key", body: {
    model, state: '{"shipment":42}', assets: [{ type: "image", ...png }], fields: { boxes: { type: "estimate", unit: "boxes" } },
  } }]);
  await assert.rejects(register({ ...server.config, extractionsEndpoint: "https://example.com/v1/extractions" }), /same origin/);
  assert.equal((await register({ ...server.config, exposeTools: false })).size, 0);
});

const filler = (count: number, start = 0) => Array.from({ length: count }, (_, i) =>
  `Item ${start + i}: standard service notes with no matching information for this inquiry.\r\n`).join("");

test("shield bypasses protected tools, nesting, structured formats, exact threshold, and disabled modes without IO", async t => {
  const stateDir = await testDir(t);
  const server = await mockHttp(t, () => ({ status: 500 }));
  const base = { stateDir, sessionId: "s", toolName: "process", text: filler(200) };
  for (const input of [
    { ...base, toolName: "read" }, { ...base, toolName: "unknown" }, { ...base, isCodemodeNested: true },
    { ...base, text: "█▀▄".repeat(5_000) }, { ...base, text: "Small" }, { ...base, text: "x".repeat(12_000) },
    { ...base, text: JSON.stringify({ output: base.text }) },
    { ...base, text: "a,b,c\nv,2,3\n".repeat(1_500) },
    { ...base, text: "const word = 1;\n".repeat(1_000) },
    { ...base, text: "+----+\n| hi |\n+----+\n".repeat(1_000) },
  ]) {
    const shield = createOutputShield(server.config);
    assert.deepEqual(await shield(input), { text: input.text, strategy: "passthrough" });
  }
  for (const shield of [{ enabled: false }, { thresholdChars: 0 }, { eligibleTools: ["*"], bypassTools: ["process"] }]) {
    assert.deepEqual(await createOutputShield({ ...server.config, shield })(base), { text: base.text, strategy: "passthrough" });
  }
  assert.equal(server.requests.length, 0);
  assert.deepEqual(await readdir(stateDir), []);
});

test("shield keeps exact failure blocks and line numbers in a 50 KB log without RPCs", async t => {
  const stateDir = await testDir(t);
  const server = await mockHttp(t, () => ({ status: 500 }));
  const failure = "FAIL render layout 🧪\r\nAssertionError: expected exact spacing\r\n    at layout.test.ts:21:4\r\n";
  const text = `Test run started\r\n${filler(320)}${failure}${filler(320)}Test run finished\r\n`;
  assert(text.length > 50_000);
  const result = await createOutputShield(server.config)({ stateDir, sessionId: "run-50", toolName: "process", text, focus: "Why did the test fail?" });
  assert.equal(result.strategy, "deterministic");
  assert(result.text.length < text.length * 0.2);
  assert.match(result.text, /\[lines 321-325\]/);
  for (const evidence of [failure, "Test run started", "Test run finished"]) assert(result.text.includes(evidence));
  assert.equal(dirname(result.spillPath!), join(stateDir, "spills", "run-50"));
  await checkSpill(result, text);
  assert.equal(server.requests.length, 0);
});

const answer = (n: number) => ({ model, answers: { relevance: {
  type: "score", score: n, confidence: 1, probabilities: { 0: Number(n === 0), 1: 0, 2: 0, 3: Number(n === 3) },
} } });
const page = () => {
  const relevant = "## Refunds\r\n\r\nExactly 27 days after delivery — keep the original slip. 📦\r\n";
  const raw = `Catalog reference page\r\n${filler(249)}\r\n${relevant}\r\n${filler(249, 249)}End of catalog page\r\n`;
  return { raw, relevant };
};

test("shield scores a 40 KB web page within concurrency and chunk limits, then returns verbatim evidence", async t => {
  const stateDir = await testDir(t);
  const { raw, relevant } = page();
  assert(raw.length >= 39_000);
  const focus = "What is the refund deadline?";
  const server = await mockHttp(t, async ({ body, path }) => {
    assert.equal(path, "/v1/decisions");
    const state = body.state;
    assert(Array.isArray(state) && typeof state[1] === "string");
    assert.equal(state[0], focus);
    assert(raw.includes(state[1]));
    assert.equal(Reflect.get(Reflect.get(body.questions as object, "relevance"), "type"), "score");
    await delay(20);
    return { body: answer(state[1].includes("Exactly 27 days") ? 3 : 0) };
  });
  const result = await createOutputShield({ ...server.config, shield: { maxChunks: 12, maxConcurrency: 2 } })(
    { stateDir, sessionId: "web", toolName: "web_fetch", text: raw, hint: focus },
  );
  assert.equal(result.strategy, "d1");
  assert(result.text.includes(relevant));
  assert(result.text.includes("Catalog reference page") && result.text.includes("End of catalog page"));
  assert(result.text.length < 6_300);
  assert.equal(server.peak(), 2);
  assert(server.requests.length <= 12);
  const chunks = server.requests.map(request => (request.body.state as string[])[1]!);
  assert.equal(chunks.sort((a, b) => raw.indexOf(a) - raw.indexOf(b)).join(""), raw);
  await checkSpill(result, raw);
});

test("shield fails open on HTTP error, low scores, and a collective scoring timeout", async t => {
  const stateDir = await testDir(t);
  const { raw, relevant } = page();
  const input = { stateDir, sessionId: "fallback", toolName: "web_fetch", text: raw, focus: "Refund deadline" };
  for (const mode of ["500", "low", "timeout"]) {
    await t.test(mode, async t => {
      const server = await mockHttp(t, async () => {
        if (mode === "timeout") await delay(350);
        return mode === "500" ? { status: 500 } : { body: answer(mode === "low" ? 0 : 3) };
      });
      const result = await createOutputShield({ ...server.config, timeoutMs: mode === "timeout" ? 150 : 5000 })(input);
      assert.equal(result.strategy, "deterministic");
      assert(server.requests.length > 0);
      assert(!result.text.includes(relevant));
      assert(result.text.includes("Catalog reference page") && result.text.includes("End of catalog page"));
      await checkSpill(result, raw);
    });
  }
  const blocked = join(stateDir, "not-a-directory");
  await writeFile(blocked, "sentinel");
  let calls = 0;
  assert.deepEqual(await shieldToolOutput(input, { spillDir: blocked }, {
    async scoreChunk() { calls++; return 3; },
  }), { text: raw, strategy: "passthrough" });
  assert.equal(calls, 0);
  assert.equal(await readFile(blocked, "utf8"), "sentinel");
});

test("shield treats zero selection, concurrency, chunk, and preview limits as unlimited", async t => {
  const stateDir = await testDir(t);
  const text = filler(700);
  let active = 0;
  let peak = 0;
  let scored = 0;
  const result = await shieldToolOutput({ stateDir, sessionId: "unlimited", toolName: "custom", text },
    { eligibleTools: ["*"], targetChars: 0, maxChunks: 0, maxSelectedChunks: 0, maxConcurrency: 0 }, {
      async scoreChunk() {
        scored++;
        peak = Math.max(peak, ++active);
        await delay(5);
        active--;
        return 3;
      },
    });
  assert.equal(result.strategy, "d1");
  assert(scored > 16);
  assert.equal(peak, scored);
  assert(result.text.includes(text));
  await checkSpill(result, text);
});

test("plugin tool-result transform unwraps process JSON envelopes and strips raw details.output bloat", async t => {
  const stateDir = await testDir(t);
  const server = await mockHttp(t, () => ({ status: 500 }));
  let transform: ((input: {
    toolName: string;
    params: Record<string, unknown>;
    result: { content: { type: "text"; text: string }[]; structuredContent?: Record<string, unknown>; details?: Record<string, unknown> };
    ctx: { sessionId: string; isCodemodeNested?: boolean };
  }) => Promise<{ content: { type: "text"; text: string }[]; structuredContent?: Record<string, unknown>; details?: Record<string, unknown> }>) | undefined;
  await plugin.register({
    host: { pluginConfig: server.config, stateDir },
    registerTool() {},
    registerToolResultTransform(fn: typeof transform) { transform = fn; return () => {}; },
  } as never);
  assert(transform, "expected registerToolResultTransform to be registered");

  const failure = "FAIL tests/billing/tax.test.ts\nAssertionError: expected 825 to equal 850\n    at src/billing/tax.ts:142:11\n";
  const rawLog = `Build start\n${filler(340)}${failure}${filler(340)}Build end\n`;
  assert(rawLog.length > 50_000);
  const envelope = { exitCode: 1, signal: null, timedOut: false, output: rawLog };
  const transformed = await transform!({
    toolName: "process",
    params: { action: "run", command: "npm test" },
    result: {
      content: [{ type: "text", text: JSON.stringify(envelope) }],
      structuredContent: { action: "run", ...envelope },
      details: { ...envelope },
    },
    ctx: { sessionId: "proc-env" },
  });
  const parsed = JSON.parse(transformed.content[0]!.text);
  assert.equal(parsed.exitCode, 1);
  assert.equal(parsed.shieldStrategy, "deterministic");
  assert(parsed.output.length < rawLog.length * 0.2);
  assert(parsed.output.includes("AssertionError: expected 825 to equal 850"));
  assert(typeof transformed.details?.output === "string" && (transformed.details.output as string).length < rawLog.length * 0.2);
  assert(typeof transformed.details?.spillPath === "string");
  assert.equal(server.requests.length, 0);
});
