import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import {
  WORKER_COMPLETION_AUDITOR_CAPABILITY, WORKER_HEALTH_MONITOR_CAPABILITY,
  type OodaPluginApi, type WorkerCompletionAuditor, type WorkerHealthMonitor,
} from "@unblocklabs/ooda-sdk";
import plugin from "../dist/index.js";

async function mockHttp(t: TestContext, reply: (body: Record<string, any>) => { status?: number; body?: unknown; delayMs?: number }) {
  const bodies: Array<Record<string, any>> = [];
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    bodies.push(body);
    const response = reply(body);
    if (response.delayMs) await delay(response.delayMs);
    if (!res.destroyed) res.writeHead(response.status ?? 200, { "content-type": "application/json" }).end(JSON.stringify(response.body ?? {}));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const { port } = server.address() as { port: number };
  return { config: { endpoint: `http://127.0.0.1:${port}/v1/decisions`, apiKey: "mock-key-123456" }, bodies };
}

function register(pluginConfig: Record<string, unknown>) {
  const capabilities = new Map<string, unknown>();
  plugin.register({
    host: { pluginConfig, registerCapability(name: string, impl: unknown) { capabilities.set(name, impl); } } as unknown as OodaPluginApi["host"],
    registerTool() {}, registerMedium() {}, registerRunner() {}, registerWakeContributor() {},
    registerObservationSink() {}, registerService() {}, registerToolScorer() { return () => {}; },
  });
  return {
    auditor: capabilities.get(WORKER_COMPLETION_AUDITOR_CAPABILITY) as WorkerCompletionAuditor | undefined,
    monitor: capabilities.get(WORKER_HEALTH_MONITOR_CAPABILITY) as WorkerHealthMonitor | undefined,
  };
}

const base = { exposeTools: false, shield: { enabled: false }, toolWhisperer: { enabled: false } };
const ctx = () => ({ signal: new AbortController().signal });
const facts = { turns: 4, toolsOk: 1, toolsErr: 0, lastExitCode: 1, filesReadCount: 0, filesEdited: [], shellOk: 3 };
const auditInput = {
  task: "Fix the build; token=sk-live-SECRET", label: "fixer",
  resultText: "All verified with api_key=sk-live-SECRET and mock-key-123456", harnessFacts: facts,
};
const healthInput = {
  task: "Fix flaky test", label: "digger", turns: 8,
  recentSteps: [{ role: "tool", toolName: "process", isError: true, text: "password=hunter22 failed" }],
};

test("completion audit: one batched noul call, flags at or above minConfidence, secrets masked", async (t) => {
  const server = await mockHttp(t, (body) => ({ body: { model: body.model, answers: {
    gave_up_early: { type: "noul", noul: 0.2 }, unverified_claim: { type: "noul", noul: 0.84 },
  } } }));
  assert.equal(register({ endpoint: server.config.endpoint, ...base }).auditor, undefined, "no credentials, no hook");
  assert.equal(register({ ...server.config, ...base, completionAudit: { enabled: false } }).auditor, undefined);
  const { auditor } = register({ ...server.config, ...base });
  assert.ok(auditor);
  assert.deepEqual(await auditor(auditInput, ctx()), { flags: [{ kind: "unverified_claim", confidence: 0.84 }] });
  assert.equal(server.bodies.length, 1, "one batched /v1/decisions request");
  assert.deepEqual(Object.keys(server.bodies[0]!.questions).sort(), ["gave_up_early", "unverified_claim"]);
  assert.doesNotMatch(JSON.stringify(server.bodies[0]), /sk-live-SECRET|mock-key-123456/);
  assert.match(JSON.stringify(server.bodies[0]!.state), /"lastExitCode":1/);
  // shellOk reaches the auditor, and the rubric explains that shell commands can read, edit, and test files.
  assert.match(JSON.stringify(server.bodies[0]!.state), /"shellOk":3/);
  assert.match(JSON.stringify(server.bodies[0]!.questions.unverified_claim), /shellOk.*read files, edit files, and run tests/);
});

test("worker monitor: one 3-way choice call, abstains below minConfidence, exposes its turn schedule", async (t) => {
  let confidence = 0.59;
  const server = await mockHttp(t, (body) => ({ body: { model: body.model, answers: {
    status: { type: "choice", choice: "rabbit_hole", confidence, probabilities: { routine: 0.3, rabbit_hole: confidence, breakthrough: 0.11 } },
  } } }));
  const { monitor } = register({ ...server.config, ...base, workerMonitor: { minTurns: 6, everyTurns: 0 } });
  assert.ok(monitor);
  assert.equal(monitor.minTurns, 6);
  assert.equal(monitor.everyTurns, 0);
  assert.deepEqual(await monitor.check(healthInput, ctx()), { status: "rabbit_hole", confidence: 0.59 });
  const question = server.bodies[0]!.questions.status;
  assert.deepEqual(Object.keys(question.options ?? question.criteria ?? {}).sort(), ["breakthrough", "rabbit_hole", "routine"]);
  assert.doesNotMatch(JSON.stringify(server.bodies[0]), /hunter22|mock-key-123456/);
  confidence = 0.49;
  assert.equal(await monitor.check(healthInput, ctx()), null);
  assert.equal(register({ ...server.config, ...base, workerMonitor: { enabled: false } }).monitor, undefined);
});

test("both hooks inherit the plugin's decision model unless overridden, with no model of their own", async (t) => {
  const server = await mockHttp(t, (body) => ({ body: { model: body.model, answers: Object.fromEntries(Object.keys(body.questions).map((key) =>
    [key, key === "status" ? { type: "choice", choice: "routine", confidence: 0.9, probabilities: { routine: 0.9 } } : { type: "noul", noul: 0.1 }])) } }));
  const inherited = register({ ...server.config, ...base, model: "plugin-model", decisionModel: "plugin-decision" });
  await inherited.auditor!(auditInput, ctx());
  await inherited.monitor!.check(healthInput, ctx());
  const overridden = register({ ...server.config, ...base, decisionModel: "plugin-decision",
    completionAudit: { model: "audit-model" }, workerMonitor: { decisionModel: "monitor-decision", model: "ignored" } });
  await overridden.auditor!(auditInput, ctx());
  await overridden.monitor!.check(healthInput, ctx());
  assert.deepEqual(server.bodies.map(({ model }) => model), ["plugin-decision", "plugin-decision", "audit-model", "monitor-decision"]);
});

test("both hooks fail open to null on HTTP errors and timeouts", async (t) => {
  let mode: "error" | "slow" = "error";
  const server = await mockHttp(t, () => mode === "error" ? { status: 500, body: { error: "down" } } : { delayMs: 500, body: {} });
  const { auditor, monitor } = register({ ...server.config, ...base, maxRetries: 0,
    completionAudit: { timeoutMs: 50 }, workerMonitor: { timeoutMs: 50 } });
  assert.equal(await auditor!(auditInput, ctx()), null);
  assert.equal(await monitor!.check(healthInput, ctx()), null);
  mode = "slow";
  const started = performance.now();
  assert.equal(await auditor!(auditInput, ctx()), null);
  assert.equal(await monitor!.check(healthInput, ctx()), null);
  assert.ok(performance.now() - started < 450, "bounded by each hook's timeoutMs");
});
