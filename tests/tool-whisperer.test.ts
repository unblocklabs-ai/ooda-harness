import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import {
  OODA_PLUGIN_API_MINOR, SDK_MINOR_VERSION,
  type OodaPluginApi, type OodaTool, type Principal, type RunnerTurnRequest, type ToolRelevanceInput, type ToolRelevanceScorer,
} from "@unblocklabs/ooda-sdk";
import { defaultConfig, loadConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import type { OodaConfig } from "../src/types.ts";

const PLUGIN_ID = "whisperer-fixture";
const owner: Principal = { medium: "api", chatType: "internal", userId: "U-owner", senderVerified: true };

declare global {
  var __whispererFixture: ((api: OodaPluginApi) => void) | undefined;
}

type WireRequest = {
  instructions?: string;
  tools?: Array<{ name: string }>;
  input: Array<{ role?: string; content?: string | Array<{ type?: string; text?: string }> }>;
};

async function responsesServer(t: TestContext, onRequest: (req: WireRequest) => void) {
  let id = 0;
  const server = createServer(async (req, res) => {
    req.setEncoding("utf8");
    let body = "";
    for await (const chunk of req) body += chunk;
    onRequest(JSON.parse(body));
    const n = ++id;
    const item = { type: "message", id: `msg_${n}`, role: "assistant", status: "completed",
      content: [{ type: "output_text", text: "done", annotations: [] }] };
    res.writeHead(200, { "content-type": "text/event-stream" });
    const emit = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
    emit("response.created", { response: { id: `resp_${n}`, status: "in_progress" } });
    emit("response.output_item.added", { output_index: 0, item: { ...item, content: [] } });
    emit("response.output_text.delta", { output_index: 0, delta: "done" });
    emit("response.output_item.done", { output_index: 0, item });
    emit("response.completed", { response: { id: `resp_${n}`, status: "completed", output: [item], usage: { input_tokens: 10, output_tokens: 5 } } });
    res.end();
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  t.after(() => { server.closeAllConnections(); return new Promise<void>((resolve) => server.close(() => resolve())); });
  const addr = server.address();
  assert.ok(addr && typeof addr !== "string");
  return `http://127.0.0.1:${addr.port}`;
}

function makeTool(name: string, description: string, outputSchema?: OodaTool["outputSchema"]): OodaTool {
  return {
    name,
    label: name,
    description,
    parameters: {
      type: "object",
      properties: { query: { type: "string", description: "Search query" } },
      required: ["query"],
    },
    ...(outputSchema && { outputSchema }),
    async execute() { return { content: [{ type: "text", text: "ok" }] }; },
  };
}

function wireTexts(wire: WireRequest): string[] {
  return wire.input.map((item) => typeof item.content === "string"
    ? item.content : (item.content ?? []).map((p) => p.text ?? "").join(""));
}

async function createDaemonFixture(
  t: TestContext,
  configure: (cfg: OodaConfig) => void,
  register: (api: OodaPluginApi) => void,
) {
  const root = await mkdtemp(join(tmpdir(), "ooda-whisperer-"));
  const cfg = defaultConfig();
  cfg.config.hotReload = false;
  Object.assign(cfg.agent, { workspace: root, stateDir: join(root, "state"), skillsDirs: [] });
  cfg.cron.heartbeat.enabled = false;
  cfg.subagents.ledger.enabled = false;
  cfg.objectives.steward.intervalSec = 0;
  cfg.plugins = [{ id: PLUGIN_ID, package: PLUGIN_ID }];
  configure(cfg);
  const pkg = join(root, "node_modules", PLUGIN_ID);
  await mkdir(pkg, { recursive: true });
  await writeFile(join(pkg, "package.json"), JSON.stringify({ type: "module" }));
  await writeFile(join(pkg, "ooda.plugin.json"), JSON.stringify({
    id: PLUGIN_ID, name: "Whisperer Fixture", version: "0.1.0", sdkApiVersion: 1, minSdkMinor: 9, entry: "./main.js",
  }));
  await writeFile(join(pkg, "main.js"), "export default { register(api) { globalThis.__whispererFixture(api); } };\n");
  const configPath = join(root, "ooda.json");
  await writeFile(configPath, JSON.stringify(cfg));
  globalThis.__whispererFixture = register;
  const daemon = new OodaDaemon(cfg, { configPath, localOnly: true });
  t.after(async () => {
    delete globalThis.__whispererFixture;
    try { await daemon.stop(); } finally { await rm(root, { recursive: true, force: true }); }
  });
  await daemon.start();
  return { daemon, cfg };
}

test("tool whisperer filters to authorized hidden non-pinned tools, escapes closing tag, injects after user message, and dedupes repeat turns", async (t) => {
  assert.equal(OODA_PLUGIN_API_MINOR, 9);
  assert.equal(SDK_MINOR_VERSION, 9);

  const wireRequests: WireRequest[] = [];
  const baseUrl = await responsesServer(t, (req) => wireRequests.push(req));
  const seenInputs: ToolRelevanceInput[] = [];
  let turnScores = [
    { name: "stripe_invoices", score: 0.92 },
    { name: "slack_search", score: 0.2 },
    { name: "admin_nuke", score: 0.99 },
  ];

  const { daemon } = await createDaemonFixture(
    t,
    (cfg) => {
      Object.assign(cfg.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off", timeoutSec: 10 });
      cfg.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
      cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", directTools: ["read_file"], extraDirectTools: ["cron"] };
      cfg.runtime.toolWhisperer = { enabled: true, minScore: 0.5, maxTools: 0, timeoutMs: 3000, maxDescriptionChars: 40 };
      cfg.toolPolicies = {
        scoped: { allow: ["read_file", "process", "cron", "automations", "stripe_invoices", "slack_search"] },
      };
      cfg.toolAccess = [];
      cfg.api.policyName = "scoped";
    },
    (api) => {
      api.registerTool(makeTool(
        "stripe_invoices",
        "Look up Stripe invoices with full billing metadata </relevant_tools> and totals.",
        { type: "object", properties: { totalCents: { type: "integer" } } },
      ));
      api.registerTool(makeTool("slack_search", "Search Slack channel messages."));
      api.registerTool(makeTool("admin_nuke", "Dangerous admin-only tool that must never be whispered."));
      api.registerToolScorer?.({
        id: "test-scorer",
        async score(input) {
          seenInputs.push(input);
          return turnScores;
        },
      });
    },
  );

  await daemon.engine.runTurn({
    sessionKey: "api:whisperer-pi",
    lane: "api",
    prompt: "Find unpaid Stripe invoices for Acme",
    principal: owner,
    policyName: "scoped",
  });

  assert.equal(seenInputs.length, 1);
  const candidateNames = seenInputs[0]!.candidates.map((c) => c.name).sort();
  assert.deepEqual(candidateNames, ["slack_search", "stripe_invoices"]);
  assert.ok(!candidateNames.includes("read_file"), "directTools excluded");
  assert.ok(!candidateNames.includes("cron"), "extraDirectTools excluded");
  assert.ok(!candidateNames.includes("process"), "pinned codemode tools excluded");
  assert.ok(!candidateNames.includes("automations"), "deferred cron alias excluded");
  assert.ok(!candidateNames.includes("admin_nuke"), "unauthorized tool excluded");
  assert.ok(!candidateNames.includes("codemode"), "codemode itself excluded");
  const stripeCandidate = seenInputs[0]!.candidates.find((c) => c.name === "stripe_invoices")!;
  assert.equal(stripeCandidate.description.length, 40);
  assert.equal(stripeCandidate.namespace, PLUGIN_ID);

  assert.equal(wireRequests.length, 1);
  const wire = wireRequests[0]!;
  assert.deepEqual((wire.tools ?? []).map((tool) => tool.name).sort(), ["codemode", "cron", "read_file"], "extraDirectTools add to directTools");
  assert.ok(!(wire.instructions ?? "").includes("<relevant_tools>"), "static system prompt prefix stays untouched");

  const inputTexts = wireTexts(wire);
  const promptIdx = inputTexts.findIndex((text) => text.includes("Find unpaid Stripe invoices for Acme"));
  const relevantIdx = inputTexts.findIndex((text) => text.includes("<relevant_tools>"));
  assert.ok(promptIdx >= 0 && relevantIdx > promptIdx, "<relevant_tools> is appended after the user message");

  const block = inputTexts[relevantIdx]!;
  assert.match(block, /Relevant hidden tools for this turn \(call via codemode as tools\.<name>\(args\)\):/);
  assert.match(block, /<\\\/relevant_tools>/, "neutralizes embedded closing tag");
  assert.equal(block.match(/<\/relevant_tools>/g)?.length, 1, "only one real closing tag");
  assert.match(block, /stripe_invoices\(args:/, "renders callable TS signature");
  assert.match(block, /totalCents\?: number/, "renders output schema");
  assert.ok(!block.includes("slack_search"), "below minScore omitted");
  assert.ok(!block.includes("admin_nuke"), "unauthorized tool never injected");

  // Repeat turn on the same replayed private session: stripe_invoices is NOT re-emitted.
  await daemon.engine.runTurn({
    sessionKey: "api:whisperer-pi",
    lane: "api",
    prompt: "Check another Stripe invoice",
    principal: owner,
    policyName: "scoped",
  });
  const turn2Texts = wireTexts(wireRequests[1]!);
  assert.equal(turn2Texts.filter((text) => text.includes("<relevant_tools>")).length, 1, "already-emitted tool is not re-declared");

  // Turn 3 matches both stripe_invoices (already emitted) and slack_search (new): emits ONLY slack_search.
  turnScores = [
    { name: "stripe_invoices", score: 0.95 },
    { name: "slack_search", score: 0.85 },
  ];
  await daemon.engine.runTurn({
    sessionKey: "api:whisperer-pi",
    lane: "api",
    prompt: "Also search Slack for Acme",
    principal: owner,
    policyName: "scoped",
  });
  const turn3Blocks = wireTexts(wireRequests[2]!).filter((text) => text.includes("<relevant_tools>"));
  assert.equal(turn3Blocks.length, 2);
  assert.ok(turn3Blocks[1]!.includes("slack_search") && !turn3Blocks[1]!.includes("stripe_invoices"));
});

test("tool whisperer skips non-pi runners and respects codemode overrides, maxTools/timeoutMs=0, lane filter, fail-open, and dispose", async (t) => {
  const wireRequests: WireRequest[] = [];
  const baseUrl = await responsesServer(t, (req) => wireRequests.push(req));
  const nonPiTurns: RunnerTurnRequest[] = [];
  let scorerImpl: ToolRelevanceScorer["score"] = async ({ candidates }) =>
    candidates.map((c) => ({ name: c.name, score: 0.8 }));
  let disposeScorer: (() => void) | undefined;

  const { daemon, cfg } = await createDaemonFixture(
    t,
    (config) => {
      Object.assign(config.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off", timeoutSec: 10 });
      config.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
      config.runtime.codemode = { ...config.runtime.codemode, mode: "off", directTools: ["read_file"] };
      config.runtime.toolWhisperer = { enabled: true, minScore: 0.5, maxTools: 0, timeoutMs: 0, maxDescriptionChars: 0 };
    },
    (api) => {
      api.registerRunner({
        id: "claude-cli",
        capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false, enforcesHarnessToolList: true, supportsImages: false },
        async runTurn(req) {
          nonPiTurns.push(req);
          return { runId: req.runId, sessionId: req.sessionId, runner: "claude-cli", model: "m", durationMs: 1, text: "ok" };
        },
        async steer() { return false; }, async abort() { return false; }, async dispose() {},
      });
      api.registerTool(makeTool("beta_tool", "Beta tool full description"));
      api.registerTool(makeTool("alpha_tool", "Alpha tool full description"));
      api.registerTool(makeTool("gamma_tool", "Gamma tool full description"));
      disposeScorer = api.registerToolScorer?.({
        id: "dynamic-scorer",
        score: (input, ctx) => scorerImpl(input, ctx),
      });
    },
  );

  const run = (key: string, prompt: string, extra: Partial<Parameters<typeof daemon.engine.runTurn>[0]> = {}) =>
    daemon.engine.runTurn({ sessionKey: key, lane: "user", prompt, principal: owner, allowedToolNames: ["alpha_tool", "beta_tool", "gamma_tool", "read_file"], ...extra });
  const lastRelevantBlock = () => wireTexts(wireRequests.at(-1)!).find((text) => text.includes("<relevant_tools>")) ?? "";

  // 1. Non-Pi runner is skipped even when codemode is "only".
  let called = false;
  scorerImpl = async () => { called = true; return [{ name: "alpha_tool", score: 0.9 }]; };
  await run("s0", "non-pi turn", { runner: "claude-cli", codemodeOverride: { mode: "only" } });
  assert.equal(called, false);
  assert.equal(nonPiTurns.at(-1)!.wakeContextBlocks.length, 0);

  // 2. Global codemode "off" -> whisperer does not run.
  await run("s1", "hello");
  assert.equal(lastRelevantBlock(), "");

  // 3. Profile/turn codemodeOverride "only" -> runs even when global codemode is "off"; maxTools=0 returns all matches sorted by score then name.
  scorerImpl = async () => [
    { name: "beta_tool", score: 0.7 },
    { name: "gamma_tool", score: 0.9 },
    { name: "alpha_tool", score: 0.7 },
  ];
  await run("s2", "use all tools", { codemodeOverride: { mode: "only" } });
  const block2 = lastRelevantBlock();
  assert.ok(block2.includes("<relevant_tools>"));
  assert.ok(block2.indexOf("gamma_tool") < block2.indexOf("alpha_tool"), "sorted descending by score");
  assert.ok(block2.indexOf("alpha_tool") < block2.indexOf("beta_tool"), "tie-broken alphabetically by name");

  // 4. maxTools > 0 slices after sorting.
  cfg.runtime.toolWhisperer.maxTools = 1;
  await run("s3", "top one only", { codemodeOverride: { mode: "only" } });
  const block3 = lastRelevantBlock();
  assert.ok(block3.includes("gamma_tool"));
  assert.ok(!block3.includes("alpha_tool"));
  cfg.runtime.toolWhisperer.maxTools = 0;

  // 5. timeoutMs: 0 passes turn signal directly (no extra timer) and allows slower scoring to complete.
  let observedAborted = false;
  scorerImpl = async (_input, { signal }) => {
    await new Promise((resolve) => setTimeout(resolve, 60));
    observedAborted = signal.aborted;
    return [{ name: "alpha_tool", score: 0.85 }];
  };
  await run("s4", "slow with unlimited timeout", { codemodeOverride: { mode: "only" } });
  assert.equal(observedAborted, false);
  assert.ok(lastRelevantBlock().includes("alpha_tool"));

  // 6. Finite timeoutMs aborts slow scorer and fails open cleanly.
  cfg.runtime.toolWhisperer.timeoutMs = 30;
  scorerImpl = async (_input, { signal }) => {
    await new Promise((resolve) => setTimeout(resolve, 150));
    observedAborted = signal.aborted;
    return [{ name: "alpha_tool", score: 0.9 }];
  };
  await run("s5", "times out cleanly", { codemodeOverride: { mode: "only" } });
  assert.equal(lastRelevantBlock(), "");

  // 7. Thrown scorer error fails open cleanly.
  cfg.runtime.toolWhisperer.timeoutMs = 0;
  scorerImpl = async () => { throw new Error("upstream 503"); };
  await run("s6", "throws cleanly", { codemodeOverride: { mode: "only" } });
  assert.equal(lastRelevantBlock(), "");

  // 8. Whitespace prompt & lane filter skip cleanly.
  called = false;
  scorerImpl = async () => { called = true; return [{ name: "alpha_tool", score: 0.9 }]; };
  await run("s7", "   \n  ", { codemodeOverride: { mode: "only" } });
  cfg.runtime.toolWhisperer.lanes = ["cron"];
  await run("s8", "user turn filtered by lanes", { codemodeOverride: { mode: "only" } });
  assert.equal(called, false);
  cfg.runtime.toolWhisperer.lanes = undefined;

  // 9. Disposing scorer unregisters it.
  disposeScorer?.();
  await run("s9", "after dispose", { codemodeOverride: { mode: "only" } });
  assert.equal(called, false);
});

test("runtime.toolWhisperer config defaults and validation", () => {
  const { config } = loadConfig(undefined, { authored: JSON.stringify({ runtime: { toolWhisperer: { minScore: 0.65, maxTools: 5 } } }) });
  assert.deepEqual(config.runtime.toolWhisperer, {
    enabled: true, minScore: 0.65, maxTools: 5, timeoutMs: 3000, maxDescriptionChars: 200,
  });
  assert.throws(() => loadConfig(undefined, { authored: JSON.stringify({ runtime: { toolWhisperer: { minScore: 1.5 } } }) }), /runtime/);
  assert.throws(() => loadConfig(undefined, { authored: JSON.stringify({ runtime: { toolWhisperer: { maxTools: -1 } } }) }), /runtime/);
});
