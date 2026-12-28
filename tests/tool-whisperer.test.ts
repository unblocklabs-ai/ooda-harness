import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import {
  OODA_PLUGIN_API_MINOR, SDK_MINOR_VERSION,
  type OodaPluginApi, type OodaTool, type Principal, type RunnerTurnRequest, type ToolRelevanceInput, type ToolRelevanceScorer,
} from "@unblocklabs/ooda-sdk";
import { createToolWhispererScorer } from "@unblocklabs/ooda-decisions";
import { defaultConfig, loadConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { rankToolsBm25, tokenize } from "../src/tools/bm25.ts";
import type { ToolRegistry } from "../src/tools/registry.ts";
import { lifecycleAliases } from "../src/subagents/tool-names.ts";
import { createToolWhisperer } from "../src/tools/whisperer.ts";
import type { OodaConfig } from "../src/types.ts";
import { responsesServer } from "./helpers/responses-server.ts";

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
  assert.ok(OODA_PLUGIN_API_MINOR >= 9);
  assert.equal(SDK_MINOR_VERSION, OODA_PLUGIN_API_MINOR);

  const { baseUrl, requests: wireRequests } = await responsesServer<WireRequest>(t, () => "done");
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
      cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 1, directTools: ["read_file"], extraDirectTools: ["cron"] };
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
  const { baseUrl, requests: wireRequests } = await responsesServer<WireRequest>(t, () => "done");
  const nonPiTurns: RunnerTurnRequest[] = [];
  let scorerImpl: ToolRelevanceScorer["score"] = async ({ candidates }) =>
    candidates.map((c) => ({ name: c.name, score: 0.8 }));
  let disposeScorer: (() => void) | undefined;

  const { daemon, cfg } = await createDaemonFixture(
    t,
    (config) => {
      Object.assign(config.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off", timeoutSec: 10 });
      config.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
      config.runtime.codemode = { ...config.runtime.codemode, mode: "off", inlineBudget: 1, directTools: ["read_file"] };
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
  let slowSignal: AbortSignal | undefined;
  scorerImpl = async (_input, { signal }) => {
    slowSignal = signal;
    await new Promise((resolve) => setTimeout(resolve, 150));
    return [{ name: "alpha_tool", score: 0.9 }];
  };
  await run("s5", "times out cleanly", { codemodeOverride: { mode: "only" } });
  assert.equal(slowSignal?.aborted, true);
  assert.equal(lastRelevantBlock(), "");

  // 7. Thrown scorer error fails open cleanly.
  cfg.runtime.toolWhisperer.timeoutMs = 0;
  scorerImpl = async () => { throw new Error("upstream 503"); };
  await run("s6", "throws cleanly", { codemodeOverride: { mode: "only" } });
  assert.equal(lastRelevantBlock(), "");

  // 8. Whitespace prompt & lane filter each skip an otherwise-eligible codemode "only" turn.
  let calls = 0;
  scorerImpl = async () => { calls += 1; return [{ name: "alpha_tool", score: 0.9 }]; };
  await run("s7", "   \n  ", { codemodeOverride: { mode: "only" } });
  assert.equal(calls, 0, "whitespace prompt skipped");
  cfg.runtime.toolWhisperer.lanes = ["cron"];
  await run("s8", "user turn filtered by lanes", { codemodeOverride: { mode: "only" } });
  assert.equal(calls, 0, "lane filter skipped");
  cfg.runtime.toolWhisperer.lanes = undefined;

  // 9. Disposing scorer unregisters it: it fires before dispose, then never again.
  await run("s9", "before dispose", { codemodeOverride: { mode: "only" } });
  assert.equal(calls, 1, "positive control: scorer fires before dispose");
  disposeScorer?.();
  await run("s10", "after dispose", { codemodeOverride: { mode: "only" } });
  assert.equal(calls, 1, "disposed scorer no longer fires");
});

test("runtime.toolWhisperer config defaults and validation", () => {
  const { config } = loadConfig(undefined, { authored: JSON.stringify({ runtime: { toolWhisperer: { minScore: 0.65, maxTools: 5 } } }) });
  assert.deepEqual(config.runtime.toolWhisperer, {
    enabled: true, minScore: 0.65, maxTools: 5, timeoutMs: 3000, maxDescriptionChars: 200,
    fallback: "off", bm25FallbackTopK: 5, bm25MinScore: 0,
  });
  const { config: bm25Cfg } = loadConfig(undefined, {
    authored: JSON.stringify({
      runtime: { toolWhisperer: { namedToolFastPath: false, fallback: "bm25", bm25FallbackTopK: 4, bm25MinScore: 1.25 } },
    }),
  });
  assert.equal(bm25Cfg.runtime.toolWhisperer.namedToolFastPath, false);
  assert.equal(bm25Cfg.runtime.toolWhisperer.fallback, "bm25");
  assert.equal(bm25Cfg.runtime.toolWhisperer.bm25FallbackTopK, 4);
  assert.equal(bm25Cfg.runtime.toolWhisperer.bm25MinScore, 1.25);
  assert.throws(() => loadConfig(undefined, { authored: JSON.stringify({ runtime: { toolWhisperer: { minScore: 1.5 } } }) }), /runtime/);
  assert.throws(() => loadConfig(undefined, { authored: JSON.stringify({ runtime: { toolWhisperer: { maxTools: -1 } } }) }), /runtime/);
  assert.throws(() => loadConfig(undefined, { authored: JSON.stringify({ runtime: { toolWhisperer: { fallback: "fuzzy" } } }) }), /runtime/);
  assert.throws(() => loadConfig(undefined, { authored: JSON.stringify({ runtime: { toolWhisperer: { bm25FallbackTopK: -1 } } }) }), /runtime/);
  assert.throws(() => loadConfig(undefined, { authored: JSON.stringify({ runtime: { toolWhisperer: { bm25MinScore: -0.1 } } }) }), /runtime/);
});

test("tool whisperer 0ms named-tool fast path skips scorer for explicit direct/hidden tools unless another domain is hinted", async (t) => {
  const { baseUrl, requests: wireRequests } = await responsesServer<WireRequest>(t, () => "done");
  let scorerCalls = 0;

  const { daemon, cfg } = await createDaemonFixture(
    t,
    (c) => {
      Object.assign(c.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off", timeoutSec: 10 });
      c.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
      c.runtime.codemode = { ...c.runtime.codemode, mode: "only", inlineBudget: 1, directTools: ["read_file"], extraDirectTools: ["macos_live"] };
      c.runtime.toolWhisperer = { enabled: true, minScore: 0.5, maxTools: 0, timeoutMs: 3000, maxDescriptionChars: 100 };
      c.toolPolicies = { scoped: { allow: ["read_file", "macos_live", "stripe_invoices", "slack_search"] } };
      c.toolAccess = [];
      c.api.policyName = "scoped";
    },
    (api) => {
      api.registerTool(makeTool("macos_live", "Direct macOS live pilot"));
      api.registerTool(makeTool("stripe_invoices", "Fetch Stripe invoices"));
      api.registerTool(makeTool("slack_search", "Search Slack messages"));
      api.registerToolScorer?.({
        id: "counting-scorer",
        async score() {
          scorerCalls += 1;
          return [{ name: "slack_search", score: 0.9 }];
        },
      });
    },
  );

  // 1. Explicit direct tool with no other domain hint -> 0ms skip (0 scorer calls, no <relevant_tools>).
  await daemon.engine.runTurn({
    sessionKey: "api:fast-direct",
    lane: "api",
    prompt: "Call macos_live to open TextEdit and save /tmp/demo.txt",
    principal: owner,
    policyName: "scoped",
  });
  assert.equal(scorerCalls, 0);
  assert.ok(!wireTexts(wireRequests.at(-1)!).some((text) => text.includes("<relevant_tools>")));

  // 2. Explicit hidden tool with no other domain hint -> 0ms direct emit (0 scorer calls, stripe_invoices injected).
  await daemon.engine.runTurn({
    sessionKey: "api:fast-hidden",
    lane: "api",
    prompt: "Use stripe_invoices to fetch Acme billing",
    principal: owner,
    policyName: "scoped",
  });
  assert.equal(scorerCalls, 0);
  const relevantBlock = (req: WireRequest) =>
    /<relevant_tools>[\s\S]*?<\/relevant_tools>/.exec(wireTexts(req).join("\n"))?.[0] ?? "";
  const hiddenRelevant = relevantBlock(wireRequests.at(-1)!);
  assert.match(hiddenRelevant, /<relevant_tools>/);
  assert.match(hiddenRelevant, /stripe_invoices/);
  assert.doesNotMatch(hiddenRelevant, /slack_search/);

  // 3. Explicit direct tool PLUS another hidden domain hint ("Slack") -> runs scorer so slack_search is whispered!
  await daemon.engine.runTurn({
    sessionKey: "api:fast-mixed",
    lane: "api",
    prompt: "Use macos_live to read Numbers and then search Slack for the owner",
    principal: owner,
    policyName: "scoped",
  });
  assert.equal(scorerCalls, 1);
  assert.match(relevantBlock(wireRequests.at(-1)!), /slack_search/);

  // 4. Disabling namedToolFastPath forces scorer even on explicit direct tool prompt.
  cfg.runtime.toolWhisperer.namedToolFastPath = false;
  await daemon.engine.runTurn({
    sessionKey: "api:fast-disabled",
    lane: "api",
    prompt: "Call macos_live to open Calculator",
    principal: owner,
    policyName: "scoped",
  });
  assert.equal(scorerCalls, 2);

  // 5. Re-enable fast path: basic direct tools (read_file), file paths (stripe_invoices.csv), and domain cues ("email") must NOT skip scorer!
  cfg.runtime.toolWhisperer.namedToolFastPath = true;
  await daemon.engine.runTurn({
    sessionKey: "api:fast-basic-direct",
    lane: "api",
    prompt: "Use read_file on spec.md",
    principal: owner,
    policyName: "scoped",
  });
  assert.equal(scorerCalls, 3);

  await daemon.engine.runTurn({
    sessionKey: "api:fast-filepath",
    lane: "api",
    prompt: "Check /tmp/stripe_invoices.csv for errors",
    principal: owner,
    policyName: "scoped",
  });
  assert.equal(scorerCalls, 4);

  await daemon.engine.runTurn({
    sessionKey: "api:fast-domain-cue",
    lane: "api",
    prompt: "Use macos_live to copy the report then email Bob",
    principal: owner,
    policyName: "scoped",
  });
  assert.equal(scorerCalls, 5);
});

test("tool whisperer BM25 fallback triggers on scorer error/timeout, stays off by default, and never overrides clean d1 rejection", async (t) => {
  const { baseUrl, requests: wireRequests } = await responsesServer<WireRequest>(t, () => "done");
  let scorerImpl: ToolRelevanceScorer["score"] = async () => [];

  const { daemon, cfg } = await createDaemonFixture(
    t,
    (c) => {
      Object.assign(c.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off", timeoutSec: 10 });
      c.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
      c.runtime.codemode = { ...c.runtime.codemode, mode: "only", inlineBudget: 1, directTools: ["read_file"] };
      c.runtime.toolWhisperer = {
        enabled: true, minScore: 0.5, maxTools: 0, timeoutMs: 0, maxDescriptionChars: 200,
        fallback: "off", bm25FallbackTopK: 0, bm25MinScore: 0,
      };
      c.toolPolicies = { scoped: { allow: ["read_file", "stripe_invoices", "slack_search", "calendar_events"] } };
      c.toolAccess = [];
      c.api.policyName = "scoped";
    },
    (api) => {
      api.registerTool(makeTool("stripe_invoices", "List and inspect Stripe invoices and billing charges."));
      api.registerTool(makeTool("slack_search", "Search Slack channel messages and threads."));
      api.registerTool(makeTool("calendar_events", "List upcoming Google Calendar meetings and invites."));
      api.registerToolScorer?.({
        id: "flaky-scorer",
        score: (input, ctx) => scorerImpl(input, ctx),
      });
    },
  );

  const run = (sessionKey: string, prompt: string) =>
    daemon.engine.runTurn({ sessionKey, lane: "api", prompt, principal: owner, policyName: "scoped" });
  const lastRelevantBlock = () => wireTexts(wireRequests.at(-1)!).find((text) => text.includes("<relevant_tools>")) ?? "";

  // 1. Default fallback="off": scorer error emits nothing.
  scorerImpl = async () => { throw new Error("upstream 503"); };
  await run("api:bm25-off-err", "Find unpaid Stripe invoices");
  assert.equal(lastRelevantBlock(), "");

  // 2. fallback="bm25": scorer error falls back to BM25 and emits relevant tool only.
  cfg.runtime.toolWhisperer.fallback = "bm25";
  await run("api:bm25-on-err", "Find unpaid Stripe invoices");
  const errBlock = lastRelevantBlock();
  assert.match(errBlock, /stripe_invoices/);
  assert.doesNotMatch(errBlock, /calendar_events/);

  // 3. fallback="bm25": scorer timeout aborts scorer and falls back to BM25.
  cfg.runtime.toolWhisperer.timeoutMs = 30;
  let slowSignal: AbortSignal | undefined;
  scorerImpl = async (_input, { signal }) => {
    slowSignal = signal;
    await new Promise((resolve) => setTimeout(resolve, 150));
    return [];
  };
  await run("api:bm25-on-timeout", "Search Slack channel threads from Bob");
  const timeoutBlock = lastRelevantBlock();
  assert.equal(slowSignal?.aborted, true);
  assert.match(timeoutBlock, /slack_search/);
  assert.doesNotMatch(timeoutBlock, /stripe_invoices/);
  cfg.runtime.toolWhisperer.timeoutMs = 0;

  // 4. fallback="bm25": clean d1 rejection (all-zero / below minScore) MUST NOT be overridden by BM25.
  scorerImpl = async ({ candidates }) => candidates.map((c) => ({ name: c.name, score: 0.1 }));
  await run("api:bm25-clean-reject", "Find unpaid Stripe invoices and search Slack");
  assert.equal(lastRelevantBlock(), "");

  scorerImpl = async () => [];
  await run("api:bm25-clean-empty", "hey how are you doing today");
  assert.equal(lastRelevantBlock(), "");

  // 5. Explicitly named hidden tool keeps top priority ahead of BM25 matches when scorer fails.
  scorerImpl = async () => { throw new Error("scorer down"); };
  await run("api:bm25-named-priority", "Use calendar_events and also check Stripe invoices billing");
  const mergedBlock = lastRelevantBlock();
  assert.ok(mergedBlock.includes("calendar_events") && mergedBlock.includes("stripe_invoices"));
  assert.ok(mergedBlock.indexOf("calendar_events") < mergedBlock.indexOf("stripe_invoices"), "named hidden tool stays first");
});

test("tool whisperer runs BM25 fallback with no scorer registered and enforces topK, minScore, runAllows, and alreadyEmitted", async (t) => {
  const { baseUrl, requests: wireRequests } = await responsesServer<WireRequest>(t, () => "done");

  const { daemon, cfg } = await createDaemonFixture(
    t,
    (c) => {
      Object.assign(c.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off", timeoutSec: 10 });
      c.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
      c.runtime.codemode = { ...c.runtime.codemode, mode: "only", inlineBudget: 1, directTools: ["read_file"] };
      c.runtime.toolWhisperer = {
        enabled: true, minScore: 0.5, maxTools: 0, timeoutMs: 0, maxDescriptionChars: 200,
        fallback: "off", bm25FallbackTopK: 0, bm25MinScore: 0,
      };
      c.toolPolicies = {
        scoped: { allow: ["read_file", "stripe_invoices", "stripe_customers", "billing_notes", "slack_search"] },
      };
      c.toolAccess = [];
      c.api.policyName = "scoped";
    },
    (api) => {
      // Intentionally register NO tool scorer.
      api.registerTool(makeTool("stripe_invoices", "Fetch unpaid Stripe invoices and billing statements."));
      api.registerTool(makeTool("stripe_customers", "Look up Stripe customer accounts and billing profiles."));
      api.registerTool(makeTool("billing_notes", "Read internal billing notes mentioning Stripe."));
      api.registerTool(makeTool("slack_search", "Search Slack channel messages."));
      api.registerTool(makeTool("admin_stripe_audit", "Restricted admin audit of Stripe invoices."));
    },
  );

  const run = (sessionKey: string, prompt: string) =>
    daemon.engine.runTurn({ sessionKey, lane: "api", prompt, principal: owner, policyName: "scoped" });
  const relevantBlocks = () => wireTexts(wireRequests.at(-1)!).filter((text) => text.includes("<relevant_tools>"));

  // 1. No scorer + fallback="off" -> silent null.
  await run("api:no-scorer-off", "Check unpaid Stripe invoices");
  assert.equal(relevantBlocks().length, 0);

  // 2. No scorer + fallback="bm25" -> ranks allowed matches, excludes unauthorized admin_stripe_audit.
  cfg.runtime.toolWhisperer.fallback = "bm25";
  await run("api:no-scorer-all", "Check unpaid Stripe invoices billing");
  const allBlock = relevantBlocks()[0] ?? "";
  assert.match(allBlock, /stripe_invoices/);
  assert.match(allBlock, /stripe_customers/);
  assert.ok(allBlock.indexOf("stripe_invoices") < allBlock.indexOf("stripe_customers"));
  assert.doesNotMatch(allBlock, /admin_stripe_audit/, "unauthorized tool excluded by runAllows");

  // 3. bm25FallbackTopK caps BM25 candidates independently when maxTools=0.
  cfg.runtime.toolWhisperer.bm25FallbackTopK = 1;
  await run("api:no-scorer-topk", "Check unpaid Stripe invoices billing");
  const topKBlock = relevantBlocks()[0] ?? "";
  assert.match(topKBlock, /stripe_invoices/);
  assert.doesNotMatch(topKBlock, /stripe_customers/);
  assert.doesNotMatch(topKBlock, /billing_notes/);

  // 4. bm25MinScore filters out matches below threshold.
  cfg.runtime.toolWhisperer.bm25FallbackTopK = 0;
  cfg.runtime.toolWhisperer.bm25MinScore = 50;
  await run("api:no-scorer-minscore", "Check unpaid Stripe invoices billing");
  assert.equal(relevantBlocks().length, 0);
  cfg.runtime.toolWhisperer.bm25MinScore = 0;

  // 5. alreadyEmitted dedupes across turns on the same replayed session.
  cfg.runtime.toolWhisperer.bm25FallbackTopK = 1;
  await run("api:no-scorer-dedupe", "Check unpaid Stripe invoices");
  assert.equal(relevantBlocks().length, 1);
  assert.match(relevantBlocks()[0]!, /stripe_invoices/);

  await run("api:no-scorer-dedupe", "Check another Stripe invoice");
  assert.equal(relevantBlocks().length, 1, "already-emitted tool is not re-emitted");

  await run("api:no-scorer-dedupe", "Now search Slack channel messages");
  const dedupeBlocks = relevantBlocks();
  assert.equal(dedupeBlocks.length, 2);
  assert.match(dedupeBlocks[1]!, /slack_search/);
  assert.doesNotMatch(dedupeBlocks[1]!, /stripe_invoices/);
});

test("multi-field BM25 ranker tokenizes identifiers, weights name and namespace over description, and tie-breaks deterministically", () => {
  // Tokenization across camelCase, PascalCase/acronyms, snake_case, kebab-case, and plural stemming.
  assert.deepEqual(tokenize("getStripeInvoices HTMLParser2 dev-tools"), ["get", "stripe", "invoice", "html", "parser2", "dev", "tool"]);
  assert.deepEqual(tokenize("the and of"), []);
  assert.deepEqual(rankToolsBm25("the and of", [{ name: "stripe_invoices", description: "Stripe invoices" }]), []);

  // Exact compound tool name in a multi-word prompt beats higher description overlap.
  const exactRanked = rankToolsBm25("run stripe_invoices for Acme billing", [
    { name: "acme_helper", namespace: "misc", description: "Find unpaid Stripe invoices for Acme billing records" },
    { name: "stripe_invoices", namespace: "stripe", description: "List records" },
  ]);
  assert.equal(exactRanked[0]?.name, "stripe_invoices");
  assert.equal(exactRanked[0]?.exact, true);

  // Distinct query term coverage beats single-term name match for multi-word queries.
  const coverageRanked = rankToolsBm25("screenshot window", [
    { name: "window", namespace: "macos", description: "Focus a desktop window" },
    { name: "capture_screen", namespace: "macos", description: "Take a screenshot of a window" },
  ]);
  assert.equal(coverageRanked[0]?.name, "capture_screen");
  assert.equal(coverageRanked[0]?.covered, 2);

  // Namespace match beats weak description-only overlap.
  const nsRanked = rankToolsBm25("github", [
    { name: "misc_notes", namespace: "notes", description: "Store personal project notes and occasional github links for reference" },
    { name: "create_issue", namespace: "mcp:github", description: "Create a new issue in a repository" },
  ]);
  assert.equal(nsRanked[0]?.name, "create_issue");

  // Exact name match beats namespace-only match and description overlap.
  const nameVsNs = rankToolsBm25("github issues", [
    { name: "repo_helper", namespace: "github", description: "General helper for issues and pull requests" },
    { name: "github_issues", namespace: "github", description: "Manage tracker items" },
    { name: "plain_notes", namespace: "notes", description: "Notes about github issues" },
  ]);
  assert.equal(nameVsNs[0]?.name, "github_issues");

  // Deterministic tie-breaking ascending by tool name regardless of input order.
  const docsA = [
    { name: "zeta_sync", namespace: "sync", description: "Synchronize remote records" },
    { name: "alpha_sync", namespace: "sync", description: "Synchronize remote records" },
    { name: "mid_sync", namespace: "sync", description: "Synchronize remote records" },
  ];
  const docsB = [...docsA].reverse();
  const tiedA = rankToolsBm25("synchronize remote records", docsA).map((m) => m.name);
  const tiedB = rankToolsBm25("synchronize remote records", docsB).map((m) => m.name);
  assert.deepEqual(tiedA, ["alpha_sync", "mid_sync", "zeta_sync"]);
  assert.deepEqual(tiedB, tiedA);

  // Adding unrelated query terms must not inflate a matched tool's full-name bonus score.
  const shortScore = rankToolsBm25("stripe invoices", [{ name: "stripe_invoices", description: "Fetch invoices" }])[0]!.score;
  const paddedScore = rankToolsBm25(
    "stripe invoices xylophone quasar nebula zeppelin permafrost",
    [{ name: "stripe_invoices", description: "Fetch invoices" }],
  )[0]!.score;
  assert.equal(paddedScore, shortScore);
});

test("BM25 per-document cache recomputes corpus-dependent IDF and averageLength per authorized candidate slice", () => {
  // Description lengths (stop words removed): target 4, distractor 3, unrelated 3, longUnrelated 6.
  const target = { name: "audit_ledger", namespace: "finance", description: "Inspect ledger entries and anomalies" };
  const distractor = { name: "ledger_export", namespace: "finance", description: "Export ledger reports" };
  const unrelated = { name: "weather_now", namespace: "misc", description: "Current temperature forecast" };
  const longUnrelated = { name: "weather_hourly", namespace: "misc", description: "Current temperature forecast with hourly humidity readings" };
  const targetScore = (slice: Parameters<typeof rankToolsBm25>[1]) =>
    rankToolsBm25("ledger", slice).find((match) => match.name === "audit_ledger")!.score;
  // Same cached target in every slice. "ledger" in 2/2 docs (avg length 3.5).
  const shared = targetScore([target, distractor]);
  // Only document frequency changes: "ledger" in 1/2 docs, avg length still 3.5 -> higher IDF.
  const rarer = targetScore([target, unrelated]);
  // Only average length changes: still 1/2 docs, avg length 5 -> target is relatively shorter.
  const longerCorpus = targetScore([target, longUnrelated]);
  assert.ok(rarer > shared, "IDF must reflect the current authorized candidate slice, not a prior corpus");
  assert.ok(longerCorpus > rarer, "averageLength must reflect the current authorized candidate slice, not a prior corpus");
  assert.equal(targetScore([target, distractor]), shared, "re-ranking the first slice reproduces its score");
});

test("tool whisperer scores only the tools the inline budget left out of the prompt, and nothing when all fit", async (t) => {
  const { baseUrl, requests: wireRequests } = await responsesServer<WireRequest>(t, () => "done");
  const seen: string[][] = [];
  const names = ["stripe_invoices", "slack_search", "calendar_events", "linear_issues"];
  const { daemon, cfg } = await createDaemonFixture(
    t,
    (c) => {
      Object.assign(c.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off", timeoutSec: 10 });
      c.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
      c.runtime.codemode = { ...c.runtime.codemode, mode: "only", directTools: ["read_file"] };
      c.toolPolicies = { scoped: { allow: ["read_file", "process", ...names] } };
      c.toolAccess = [];
      c.api.policyName = "scoped";
    },
    (api) => {
      // Growing descriptions give each declaration its own cost; the cheapest are inlined first.
      names.forEach((name, i) => api.registerTool(makeTool(name, `Tool ${name}. ${"detail ".repeat(100 * i)}`)));
      api.registerToolScorer?.({
        id: "recording-scorer",
        async score({ candidates }) {
          seen.push(candidates.map(({ name }) => name).sort());
          return candidates.map(({ name }) => ({ name, score: 0.9 }));
        },
      });
    },
  );
  const run = async (inlineBudget: number, prompt = "hey there") => {
    cfg.runtime.codemode.inlineBudget = inlineBudget;
    seen.length = 0;
    await daemon.engine.runTurn({ sessionKey: `api:budget-${inlineBudget}-${prompt}`, lane: "api", prompt, principal: owner, policyName: "scoped" });
    const texts = [wireRequests.at(-1)!.instructions ?? "", ...wireTexts(wireRequests.at(-1)!)];
    const block = texts.find((text) => text.includes("<relevant_tools>")) ?? "";
    const catalog = texts.filter((text) => text !== block).join("\n");
    return { inlined: names.filter((name) => catalog.includes(`### \`${name}\``)), whispered: names.filter((name) => block.includes(name)) };
  };

  for (const budget of [0, 100_000]) { // 0 = unlimited
    assert.deepEqual(await run(budget), { inlined: names, whispered: [] });
    assert.deepEqual(seen, [], `inlineBudget ${budget} leaves nothing to score`);
  }

  const sizes = new Set<number>();
  for (const budget of [1, 700, 900, 1_100, 1_300]) {
    const { inlined, whispered } = await run(budget);
    const unlisted = names.filter((name) => !inlined.includes(name));
    sizes.add(inlined.length);
    assert.deepEqual(whispered, unlisted, `inlineBudget ${budget} never re-whispers an inlined tool`);
    assert.deepEqual(seen, unlisted.length ? [[...unlisted].sort()] : [], `inlineBudget ${budget} scores exactly the unlisted tools`);
  }
  assert.ok([...sizes].some((size) => size > 0 && size < names.length), "a budget splits the tools");
});

test("retired lifecycle aliases cost nothing: a CLI run never declares, lists, scores, or whispers them", async (t) => {
  const { baseUrl, requests } = await responsesServer<WireRequest>(t, () => "done");
  const seen: string[] = [];
  const { daemon } = await createDaemonFixture(t, (cfg) => {
    Object.assign(cfg.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off", timeoutSec: 10 });
    cfg.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
    cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 1 };
  }, (api) => api.registerToolScorer?.({
    id: "recording-scorer",
    async score({ candidates }) {
      seen.push(...candidates.map(({ name }) => name));
      return candidates.map(({ name }) => ({ name, score: 0.9 }));
    },
  }));
  await daemon.engine.runTurn({ sessionKey: "cli:aliases", lane: "cli", principal: { ...owner, medium: "cli" },
    prompt: "Spawn an orchestrator session, check its status, and send me a progress report" });
  assert.ok(seen.length, "other hidden tools are still scored");
  assert.deepEqual(seen.filter((name) => name in lifecycleAliases || name === "subagents"), []);
  assert.doesNotMatch(JSON.stringify(requests[0]), new RegExp(Object.keys(lifecycleAliases).join("|")));
  assert.ok(requests[0].tools?.some(({ name }) => name === "subagents"));
});

test("tool whisperer counts a forked run's inherited tool surface as inlined, not its own grant", async () => {
  const tools = [makeTool("inherited_tool", "Parent tool"), makeTool("child_only", "Only the child may call this")];
  const cfg = defaultConfig();
  cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 0 };
  const seen: string[][] = [];
  const whisperer = createToolWhisperer({
    cfg: () => cfg,
    tools: { list: (names: string[]) => tools.filter(({ name }) => names.includes(name)), runAllows: () => true, source: () => "core" } as unknown as ToolRegistry,
    getScorer: () => ({ id: "s", async score({ candidates }) { seen.push(candidates.map(({ name }) => name)); return []; } }),
    getRunCodemode: () => undefined, getRunRunner: () => "pi", getRunDeclaredTools: () => ["inherited_tool"],
  });
  await whisperer.contribute({ lane: "subagent", runId: "r", sessionId: "s", sessionKey: "k", conversationId: "c", agentId: "a", prompt: "go",
    principal: owner, allowedToolNames: ["inherited_tool", "child_only"] } as unknown as Parameters<typeof whisperer.contribute>[0]);
  assert.deepEqual(seen, [["child_only"]]);
});

test("tool whisperer scores a forked run's direct and pinned tools that the inherited prompt does not declare", async () => {
  const names = ["read_file", "parent_direct", "child_direct", "process", "edit_file"];
  const tools = names.map((name) => makeTool(name, `Tool ${name}`));
  const cfg = defaultConfig();
  cfg.runtime.codemode = { ...cfg.runtime.codemode, mode: "only", inlineBudget: 0, directTools: ["read_file"], extraDirectTools: ["parent_direct", "child_direct"] };
  let declared: string[] | undefined = ["read_file", "parent_direct", "process"];
  const seen: string[][] = [];
  const whisperer = createToolWhisperer({
    cfg: () => cfg,
    tools: { list: (wanted: string[]) => tools.filter(({ name }) => wanted.includes(name)), runAllows: () => true, source: () => "core" } as unknown as ToolRegistry,
    getScorer: () => ({ id: "s", async score({ candidates }) { seen.push(candidates.map(({ name }) => name)); return []; } }),
    getRunCodemode: () => undefined, getRunRunner: () => "pi", getRunDeclaredTools: () => declared,
  });
  const contribute = (prompt = "go") => whisperer.contribute({ lane: "subagent", runId: "r", sessionId: "s", sessionKey: "k", conversationId: "c", agentId: "a", prompt,
    principal: owner, allowedToolNames: names } as unknown as Parameters<typeof whisperer.contribute>[0]);
  await contribute();
  assert.deepEqual(seen, [["child_direct", "edit_file"]]);
  const named = await contribute("Email the report, then call child_direct");
  assert.equal(seen.length, 2, "naming an undeclared direct tool does not skip scoring when the prompt hints at another domain");
  assert.match(named?.contextBlocks?.[0] ?? "", /child_direct\(/);
  declared = undefined; // Not a fork: every direct and pinned tool is in the run's own prompt.
  await contribute();
  assert.equal(seen.length, 2);
});

test("a tool whisperer timeout is logged apart from an empty result", async (t) => {
  const { baseUrl } = await responsesServer<WireRequest>(t, () => "done");
  let scorerImpl: ToolRelevanceScorer["score"] = async () => [];
  const { daemon, cfg } = await createDaemonFixture(
    t,
    (c) => {
      Object.assign(c.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off", timeoutSec: 10 });
      c.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
      c.runtime.codemode = { ...c.runtime.codemode, mode: "only", inlineBudget: 1 };
      c.runtime.toolWhisperer.timeoutMs = 20;
    },
    (api) => {
      api.registerTool(makeTool("slack_search", "Search Slack messages"));
      api.registerToolScorer?.({ id: "slow-scorer", score: (input, ctx) => scorerImpl(input, ctx) });
    },
  );
  const stderr = t.mock.method(process.stderr, "write", () => true);
  const warn = t.mock.method(console, "warn", () => undefined);
  const run = async (prompt: string) => {
    stderr.mock.resetCalls();
    warn.mock.resetCalls();
    await daemon.engine.runTurn({ sessionKey: `api:${prompt}`, lane: "api", prompt, principal: owner, allowedToolNames: ["slack_search"] });
    const outcomes = [...stderr.mock.calls, ...warn.mock.calls].map(({ arguments: [line] }) => String(line)).filter((line) => line.includes('"wake_contributor"'))
      .map((line) => JSON.parse(line) as { contributorId: string; outcome: string }).filter(({ contributorId }) => contributorId === "ooda-tool-whisperer");
    return { outcome: outcomes[0]?.outcome, warnings: warn.mock.calls.map(({ arguments: args }) => args.map(String).join(" ")).join("\n") };
  };

  const empty = await run("nothing relevant");
  assert.equal(empty.outcome, undefined);
  assert.doesNotMatch(empty.warnings, /timed out/);

  scorerImpl = () => new Promise(() => {});
  const timedOut = await run("too slow");
  assert.equal(timedOut.outcome, "timeout");
  assert.match(timedOut.warnings, /ooda-tool-whisperer.*Tool whisperer timed out/);

  // The decisions plugin's own `toolWhisperer.timeoutMs` fires first: still a timeout, not an empty result.
  const hostTimeoutMs = cfg.runtime.toolWhisperer.timeoutMs;
  cfg.runtime.toolWhisperer.timeoutMs = 0;
  const hung = createServer(() => {}).listen(0, "127.0.0.1");
  t.after(() => { hung.closeAllConnections(); hung.close(); });
  await once(hung, "listening");
  const endpoint = `http://127.0.0.1:${(hung.address() as { port: number }).port}/v1/decisions`;
  const plugin = createToolWhispererScorer({ endpoint, apiKey: "mock-key-123456" }, { timeoutMs: 20 });
  scorerImpl = (input, ctx) => plugin.score(input, ctx);
  const pluginTimedOut = await run("plugin too slow");
  assert.equal(pluginTimedOut.outcome, "timeout");
  assert.match(pluginTimedOut.warnings, /Tool whisperer scorer timed out/);
  cfg.runtime.toolWhisperer.timeoutMs = hostTimeoutMs;
  scorerImpl = () => new Promise(() => {});

  // A fallback still contributes; the timeout behind it is not lost.
  cfg.runtime.toolWhisperer.fallback = "bm25";
  cfg.service.logLevel = "debug";
  const fallback = await run("search the messages");
  assert.equal(fallback.outcome, "contributed");
  assert.match(fallback.warnings, /\[tool-whisperer\] scorer timed out; using bm25/);
});

test("persisted wake context survives a restart, and a dropped one makes every contributor start over", async (t) => {
  const { baseUrl, requests } = await responsesServer<WireRequest>(t, () => "done");
  const inputs: ToolRelevanceInput[] = [];
  const persisted: unknown[] = [];
  const resets: string[] = [];
  const { daemon, cfg } = await createDaemonFixture(t, (c) => {
    Object.assign(c.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off", timeoutSec: 10 });
    c.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
    c.runtime.codemode = { ...c.runtime.codemode, mode: "only", inlineBudget: 1 };
    c.runtime.toolWhisperer = { ...c.runtime.toolWhisperer, enabled: true, recentTurns: 1, recentTurnMaxChars: 20 };
  }, (api) => {
    api.registerTool(makeTool("stripe_invoices", "Look up Stripe invoices."));
    api.registerTool(makeTool("slack_search", "Search Slack messages."));
    api.registerToolScorer?.({ id: "s", async score(input) { inputs.push(input); return [{ name: "stripe_invoices", score: 0.9 }, { name: "slack_search", score: 0.6 }]; } });
    api.registerWakeContributor({ id: "broken", async contribute() { return null; }, onWakeContextReset() { throw new Error("ignored"); } });
    api.registerWakeContributor({ id: "probe", async contribute(ctx) { persisted.push(ctx.wakeContextPersisted); return null; }, onWakeContextReset(id) { resets.push(id); } });
  });
  t.mock.method(console, "warn", () => {});
  const both = ["stripe_invoices", "slack_search"];
  const run = (host: OodaDaemon, prompt: string, principal: Principal = owner, allowedToolNames = both) =>
    host.engine.runTurn({ sessionKey: `api:persisted-${principal.chatType}`, lane: "api", prompt, principal, allowedToolNames });
  const blocks = () => wireTexts(requests.at(-1)!).filter((text) => text.includes("<relevant_tools>")).length;

  const { sessionId } = await run(daemon, "First question about the unpaid ones");
  assert.equal(blocks(), 1);
  assert.doesNotMatch(wireTexts(requests.at(-1)!).join(""), /slack_search\(/, "0.6 is under the default minScore");
  await run(daemon, "yes");
  assert.equal(blocks(), 1);
  assert.equal(inputs[1]!.medium, "api");
  assert.deepEqual(inputs[1]!.recentTurns, [{ role: "user", text: "First ques … npaid ones" }, { role: "assistant", text: "done" }]);
  await run(daemon, "shared", { ...owner, chatType: "channel" });
  assert.deepEqual(persisted, [true, true, false]);
  assert.deepEqual(resets, []);

  await daemon.stop();
  const next = new OodaDaemon(cfg, { configPath: join(cfg.agent.workspace, "ooda.json"), localOnly: true });
  t.after(() => next.stop());
  await next.start();
  await run(next, "After the restart");
  assert.equal(blocks(), 1, "the transcript still declares the tool");
  assert.equal(next.db.persistedWakeContext(sessionId).length, 1);

  // A changed grant strips the replayed blocks.
  await run(next, "With fewer tools", owner, ["stripe_invoices"]);
  assert.deepEqual(resets, [sessionId]);
  await run(next, "And again", owner, ["stripe_invoices"]);
  assert.equal(blocks(), 1, "whispered afresh");
});

test("a failed turn, or one with no session to resume, makes delta-only contributors send in full again", async (t) => {
  let fail = false;
  const { baseUrl, requests } = await responsesServer<WireRequest>(t, () =>
    fail ? { error: { status: 400, body: { error: { message: "bad request" } } } } : "done");
  const sent = new Map<string, string>();
  const flags: unknown[] = [];
  let skill = "skill-v1";
  const { daemon } = await createDaemonFixture(t, (c) => {
    Object.assign(c.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off", timeoutSec: 10 });
    c.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
  }, (api) => api.registerWakeContributor({
    id: "skills",
    async contribute({ sessionId, wakeContextPersisted }) {
      flags.push(wakeContextPersisted);
      if (sent.get(sessionId) === skill) return null;
      sent.set(sessionId, skill);
      return { contextBlocks: [`<skill>${skill}</skill>`] };
    },
    onWakeContextReset(sessionId) { sent.delete(sessionId); },
  }));
  t.mock.method(console, "warn", () => {});
  t.mock.method(console, "error", () => {});
  const run = (prompt: string) => daemon.engine.runTurn({ sessionKey: "api:failed", lane: "api", prompt, principal: owner });
  const shown = (name: string) => wireTexts(requests.at(-1)!).filter((text) => text.includes(`<skill>${name}</skill>`)).length;

  const { sessionId } = await run("one");
  await run("two");
  assert.equal(shown("skill-v1"), 1, "resumed: replayed, not sent twice");
  skill = "skill-v2";
  fail = true;
  await assert.rejects(run("three"));
  assert.equal(shown("skill-v2"), 1);
  assert.equal(sent.has(sessionId), false, "the failed turn never committed what it was shown");
  fail = false;
  await run("four");
  assert.equal(shown("skill-v2"), 1, "sent again after the failure");

  await run("five");
  daemon.db.clearBackendHandle(sessionId, "pi");
  await run("six");
  assert.equal(shown("skill-v2"), 1, "nothing to resume: this very turn has it in full");
  assert.ok(flags.every((flag) => flag === true));
});
