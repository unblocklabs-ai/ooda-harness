import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ATTENTION_GATE_CAPABILITY, OBJECTIVE_JUDGE_CAPABILITY, type AttentionGateCapability, type AttentionGateRequest, type ObjectiveOutcomeJudge, type OodaPluginApi } from "@unblocklabs/ooda-sdk";
import plugin, { createAttentionGate, createObjectiveJudge } from "../dist/index.js";

const model = "liquid/d1.3-ultra";
/** A well-formed choice answer: every label the request asked about gets a probability. */
const choice = (body: Record<string, any>, name: string, value: string, confidence: number) => {
  const labels = Object.keys(body.questions[name].criteria);
  const rest = (1 - confidence) / (labels.length - 1);
  return { [name]: { type: "choice", choice: value, confidence, probabilities: Object.fromEntries(labels.map((label) => [label, label === value ? confidence : rest])) } };
};

/** The gate's action answer, plus its target answer when the same request asked for one. */
const gateAnswers = (body: Record<string, any>, action: string, confidence: number, target = "candidate_1") => ({
  ...choice(body, "action", action, confidence), ...("target" in body.questions ? choice(body, "target", target, 0.8) : {}),
});

async function mockHttp(t: TestContext, reply: (body: Record<string, any>, path: string) => { status?: number; body?: unknown; delayMs?: number }) {
  const bodies: Array<Record<string, any>> = [];
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    bodies.push(body);
    const response = reply(body, req.url ?? "");
    if (response.delayMs) await delay(response.delayMs);
    res.writeHead(response.status ?? 200, { "content-type": "application/json" }).end(JSON.stringify(response.body ?? {}));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const { port } = server.address() as { port: number };
  return { config: { endpoint: `http://127.0.0.1:${port}/v1/decisions`, apiKey: "mock-key-123456" }, bodies };
}

const request = (over: Partial<AttentionGateRequest> = {}): AttentionGateRequest => ({
  allowOpen: false,
  candidates: [
    { objectiveId: "o1", title: "Standup notes", objective: "Summarize standup", status: "blocked", blockerSummary: "No transcript", waitingOn: "Loggie" },
    { objectiveId: "o2", title: "Invoice", objective: "Pay Rico", status: "open", blockerSummary: null, waitingOn: null },
  ],
  signal: { seq: 1, signalId: "s", source: "ooda-loggie", kind: "meeting.transcript_ready", key: "meeting:m1", dedupeKey: null, actor: null,
    ts: 0, createdAt: 0, audience: { scope: "owner" }, payload: { note: "token=mock-key-123456" }, pointer: null,
    summary: "Standup transcript ready api_key=sk-live-SECRET", gate: "auto", selfCaused: false, runId: null, sessionId: null,
    expiresAt: null, disposition: "pending", dispositionMeta: null },
  ...over,
});
const ctx = () => ({ signal: new AbortController().signal });

test("attention gate registers, redacts credentials, resolves wake to a validated candidate, and clamps open", async (t) => {
  const server = await mockHttp(t, (body) => ({ body: { model, answers: gateAnswers(body, body.state[0].kind === "x.open" ? "open" : "wake", 0.95) } }));
  const capabilities = new Map<string, unknown>();
  await plugin.register({ host: { pluginConfig: { ...server.config, exposeTools: false, shield: { enabled: false } },
    registerCapability: (name: string, impl: unknown) => capabilities.set(name, impl) } as unknown as OodaPluginApi["host"],
    registerTool() {}, registerMedium() {}, registerRunner() {}, registerWakeContributor() {}, registerObservationSink() {}, registerService() {} });
  const gate = capabilities.get(ATTENTION_GATE_CAPABILITY) as AttentionGateCapability;
  assert.equal(typeof gate, "function");
  assert.deepEqual(await gate(request(), ctx()), { action: "wake", objectiveId: "o1", confidence: 0.8 });
  assert.equal(server.bodies[0]!.model, model);
  assert.equal(server.bodies.length, 1, "action and target share one round trip over the same state");
  assert.deepEqual(Object.keys(server.bodies[0]!.questions), ["action", "target"]);
  assert.doesNotMatch(JSON.stringify(server.bodies), /sk-live-SECRET|mock-key-123456/, "credentials never reach the model");
  assert.match(JSON.stringify(server.bodies[0]), /candidate_1/);
  assert.doesNotMatch(JSON.stringify(server.bodies[0]), /"o1"/, "objective ids are replaced by labels");
  const open = request();
  open.signal = { ...open.signal, kind: "x.open" };
  assert.deepEqual(await gate(open, ctx()), { action: "note", confidence: 0.95, reason: "open_not_allowed" });
  assert.deepEqual(await gate({ ...open, allowOpen: true }, ctx()), { action: "open", confidence: 0.95 });
  assert.deepEqual(await gate({ ...request(), candidates: [] }, ctx()), { action: "note", confidence: 0, reason: "no_candidate" });
  const single = server.bodies.length;
  assert.deepEqual(await gate({ ...request(), candidates: request().candidates.slice(1) }, ctx()), { action: "wake", objectiveId: "o2", confidence: 0.95 });
  assert.deepEqual(Object.keys(server.bodies[single]!.questions), ["action"], "one candidate needs no target question");
});

test("attention gate fails open to note, and timeoutMs 0 is unlimited (never the library's 1.5 s / 60 s caps)", async (t) => {
  const down = await mockHttp(t, () => ({ status: 500 }));
  assert.deepEqual(await createAttentionGate(down.config)(request(), ctx()), { action: "note", confidence: 0, reason: "gate_unavailable" });
  const slow = await mockHttp(t, (body) => ({ delayMs: 1_700, body: { model, answers: gateAnswers(body, "ignore", 0.9) } }));
  assert.deepEqual(await createAttentionGate({ ...slow.config, timeoutMs: 0 })(request(), ctx()), { action: "ignore", confidence: 0.9 });
  const capped = await createAttentionGate({ ...slow.config, timeoutMs: 100 })(request(), ctx());
  assert.equal(capped?.action, "note", "a finite budget still fails open");
});

test("objective judge proposes a zero-token watch only for an exact, credential-free URL grounded in the evidence", async (t) => {
  const answer = (waitingOn: string) => (body: Record<string, any>, path: string) => path.endsWith("/v1/extractions")
    ? { body: { model, answers: { blockerSummary: { type: "text", value: "WDA offline", confidence: 0.9 },
      waitingOn: { type: "text", value: waitingOn, confidence: 0.9 }, unblockHint: { type: "text", value: null, confidence: 0.1 } } } }
    : { body: { model, answers: "outcome" in body.questions ? choice(body, "outcome", "blocked", 0.9) : choice(body, "blockerKind", "external_state", 0.9) } };
  const input = { objectiveId: "o", title: "t", objective: "o", runId: "r", runStatus: "completed" as const, error: null,
    declaredOutcome: "blocked" as const, resultText: "WDA at http://10.0.0.5:8100/status is not responding" };
  const grounded = await mockHttp(t, answer("WDA at http://10.0.0.5:8100/status"));
  const verdict = await createObjectiveJudge(grounded.config)(input, ctx());
  assert.deepEqual(verdict?.proposedWatches, [{ kind: "world.changed", key: "http:http://10.0.0.5:8100/status" }]);
  const invented = await mockHttp(t, answer("http://attacker.example/x"));
  assert.equal((await createObjectiveJudge(invented.config)(input, ctx()))?.proposedWatches, undefined);
  const secret = await mockHttp(t, answer("http://10.0.0.5:8100/status?token=abc"));
  assert.equal((await createObjectiveJudge(secret.config)({ ...input, resultText: "http://10.0.0.5:8100/status?token=abc down" }, ctx()))
    ?.proposedWatches, undefined);
});

test("attention gate and objective judge honor the configured decision and extraction models", async (t) => {
  const server = await mockHttp(t, (body, path) => ({ body: { model: body.model, answers: path.endsWith("/v1/extractions")
    ? { blockerSummary: { type: "text", value: "offline" }, waitingOn: { type: "text", value: null }, unblockHint: { type: "text", value: null } }
    : "outcome" in body.questions ? choice(body, "outcome", "blocked", 0.9)
    : "blockerKind" in body.questions ? choice(body, "blockerKind", "external_state", 0.9) : gateAnswers(body, "ignore", 0.9) } }));
  const capabilities = new Map<string, unknown>();
  await plugin.register({ host: { pluginConfig: { ...server.config, model: "liquid/d1.3-ultra", extractionModel: "liquid/x1", exposeTools: false,
    shield: { enabled: false }, toolWhisperer: { enabled: false } }, registerCapability: (name: string, impl: unknown) => capabilities.set(name, impl) } as unknown as OodaPluginApi["host"],
    registerTool() {}, registerMedium() {}, registerRunner() {}, registerWakeContributor() {}, registerObservationSink() {}, registerService() {} });
  const gate = capabilities.get(ATTENTION_GATE_CAPABILITY) as AttentionGateCapability;
  assert.deepEqual(await gate(request(), ctx()), { action: "ignore", confidence: 0.9 });
  const judge = capabilities.get(OBJECTIVE_JUDGE_CAPABILITY) as ObjectiveOutcomeJudge;
  const verdict = await judge({ objectiveId: "o", title: "t", objective: "o", runId: "r", runStatus: "completed", error: null,
    declaredOutcome: "blocked", resultText: "service offline" }, ctx());
  assert.equal(verdict?.blockerSummary, "offline");
  assert.deepEqual(server.bodies.filter(b => "fields" in b).map(b => b.model), ["liquid/x1"]);
  assert(server.bodies.filter(b => "questions" in b).every(b => b.model === "liquid/d1.3-ultra"));
});
