import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import type { OodaPluginApi, ToolRelevanceCandidate, ToolRelevanceScorer } from "@unblocklabs/ooda-sdk";
import plugin, { createToolWhispererScorer, TOOL_WHISPERER_SCORER_ID } from "../dist/index.js";

const model = "liquid/d1.3-ultra";

async function mockHttp(
  t: TestContext,
  reply: (body: Record<string, any>) => { status?: number; body?: unknown; delayMs?: number },
) {
  const bodies: Array<Record<string, any>> = [];
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    bodies.push(body);
    const response = reply(body);
    if (response.delayMs) await delay(response.delayMs);
    res.writeHead(response.status ?? 200, { "content-type": "application/json" }).end(JSON.stringify(response.body ?? {}));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const { port } = server.address() as { port: number };
  return { config: { endpoint: `http://127.0.0.1:${port}/v1/decisions`, apiKey: "mock-key-123456" }, bodies };
}

function registerWith(pluginConfig: Record<string, unknown>): ToolRelevanceScorer | undefined {
  let scorer: ToolRelevanceScorer | undefined;
  plugin.register({
    host: { pluginConfig, registerCapability() {} } as unknown as OodaPluginApi["host"],
    registerTool() {},
    registerMedium() {},
    registerRunner() {},
    registerWakeContributor() {},
    registerObservationSink() {},
    registerService() {},
    registerToolScorer(next) { scorer = next; return () => {}; },
  });
  return scorer;
}

const ctx = () => ({ signal: new AbortController().signal });

test("tool whisperer scorer registers only with credentials + enabled, batches noul on d1.3-ultra (the default), and redacts prompt secrets", async (t) => {
  const server = await mockHttp(t, (body) => ({
    body: {
      model,
      answers: Object.fromEntries(Object.keys(body.questions).map((key, idx) => [
        key, { type: "noul", noul: idx === 0 ? 0.91 : 0.12 },
      ])),
    },
  }));

  // Without apiKey (loopback endpoint has no ambient env), scorer is not registered.
  assert.equal(registerWith({ endpoint: server.config.endpoint, exposeTools: false, shield: { enabled: false } }), undefined);
  // Explicitly disabled -> not registered.
  assert.equal(registerWith({ ...server.config, exposeTools: false, shield: { enabled: false }, toolWhisperer: { enabled: false } }), undefined);

  const scorer = registerWith({ ...server.config, exposeTools: false, shield: { enabled: false } });
  assert.ok(scorer);
  assert.equal(scorer.id, TOOL_WHISPERER_SCORER_ID);

  const scores = await scorer.score({
    prompt: "Check Stripe balance using api_key=sk-live-SECRET and token=mock-key-123456",
    lane: "user",
    candidates: [
      { name: "stripe_balance", namespace: "mcp:stripe", description: "Fetch Stripe balance" },
      { name: "calendar_list", namespace: "mcp:gcal", description: "List calendar events" },
    ],
  }, ctx());

  assert.equal(server.bodies.length, 1, "single batched /v1/decisions request");
  assert.equal(server.bodies[0]!.model, model);
  assert.doesNotMatch(JSON.stringify(server.bodies[0]), /sk-live-SECRET|mock-key-123456/, "secrets redacted before dispatch");
  assert.deepEqual(scores, [
    { name: "stripe_balance", score: 0.91 },
    { name: "calendar_list", score: 0.12 },
  ]);
});

test("tool whisperer scorer chunks >128 candidates into parallel batches of 128 without dropping tools", async (t) => {
  const server = await mockHttp(t, (body) => ({
    body: {
      model,
      answers: Object.fromEntries(Object.keys(body.questions).map((key) => [key, { type: "noul", noul: 0.75 }])),
    },
  }));
  const scorer = createToolWhispererScorer(server.config);
  const candidates: ToolRelevanceCandidate[] = Array.from({ length: 140 }, (_, i) => ({
    name: `tool_${i}`, namespace: "mcp:bulk", description: `Bulk tool #${i}`,
  }));

  const scores = await scorer.score({ prompt: "run bulk tools", lane: "api", candidates }, ctx());
  assert.equal(server.bodies.length, 2);
  assert.deepEqual(server.bodies.map((b) => Object.keys(b.questions).length).sort((a, b) => b - a), [128, 12]);
  assert.equal(scores.length, 140);
  assert.equal(scores[0]!.name, "tool_0");
  assert.equal(scores[139]!.name, "tool_139");
});

test("tool whisperer scorer honors timeoutMs=0 (unlimited) fails open on HTTP error, and signals its own timeout", async (t) => {
  const input = {
    prompt: "check invoices",
    lane: "user" as const,
    candidates: [{ name: "stripe_invoices", namespace: "mcp:stripe", description: "List invoices" }],
  };

  const failing = await mockHttp(t, () => ({ status: 500 }));
  assert.deepEqual(await createToolWhispererScorer(failing.config).score(input, ctx()), []);

  const slow = await mockHttp(t, (body) => ({
    delayMs: 1_700,
    body: { model, answers: Object.fromEntries(Object.keys(body.questions).map((k) => [k, { type: "noul", noul: 0.88 }])) },
  }));
  // timeoutMs: 0 defers to caller signal (never capped at the SDK's 1500 ms default).
  assert.deepEqual(
    await createToolWhispererScorer(slow.config, { timeoutMs: 0 }).score(input, ctx()),
    [{ name: "stripe_invoices", score: 0.88 }],
  );
  // Its own timeout reaches the host, which logs it and falls back; a caller abort stays fail-open.
  await assert.rejects(createToolWhispererScorer(slow.config, { timeoutMs: 80 }).score(input, ctx()), { name: "TimeoutError" });
  const aborting = new AbortController();
  setTimeout(() => aborting.abort(), 20);
  assert.deepEqual(await createToolWhispererScorer(slow.config, { timeoutMs: 1_000 }).score(input, { signal: aborting.signal }), []);
});

test("the scorer asks whether a tool is necessary, given the medium and masked recent turns", async (t) => {
  const server = await mockHttp(t, () => ({ body: { model, answers: { t0: { type: "noul", noul: 0.1 } } } }));
  const candidates = [{ name: "imessage_send", namespace: "imessage", description: "Send an iMessage" }] as ToolRelevanceCandidate[];
  const scorer = createToolWhispererScorer(server.config);
  await scorer.score({ prompt: "yes", lane: "user", medium: "slack", candidates,
    recentTurns: [{ role: "user", text: "Tell the team, token=abcdefgh12345678" }, { role: "assistant", text: "Post it here?" }] }, ctx());
  await scorer.score({ prompt: "yes", lane: "user", candidates }, ctx());
  const [withContext, bare] = server.bodies.map((body) => JSON.stringify(body));
  assert.match(withContext!, /Conversation medium: slack.*user: Tell the team.*assistant: Post it here\?.*User request/);
  assert.match(withContext!, /actually necessary/);
  assert.doesNotMatch(withContext!, /abcdefgh12345678/);
  assert.doesNotMatch(bare!, /Conversation medium:|Recent conversation, oldest/);
});
