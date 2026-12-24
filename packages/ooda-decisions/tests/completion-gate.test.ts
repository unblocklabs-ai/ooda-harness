import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { test, type TestContext } from "node:test";
import { DEFAULT_DECISIONS_MODEL } from "@unblocklabs/decisions";
import { TURN_COMPLETION_GATE_CAPABILITY, type OodaPluginApi, type TurnCompletionGate } from "@unblocklabs/ooda-sdk";
import plugin, { createTurnCompletionGate } from "../dist/index.js";

type Probabilities = { achieved: number; blocked: number; incomplete: number };
type RemediationChoice = "complete" | "unverified_work" | "opt_in_default_broken" | "premature_infeasible" | "unfinished_steps";
type Answers = {
  outcome: Probabilities;
  external?: number;
  gaveUp?: number;
  unverified?: number;
  remediation?: { choice: RemediationChoice; confidence?: number };
};

async function mockHttp(t: TestContext, reply: (body: Record<string, any>) => { status?: number; body?: unknown }) {
  const bodies: Array<Record<string, any>> = [];
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    bodies.push(body);
    const response = reply(body);
    res.writeHead(response.status ?? 200, { "content-type": "application/json" }).end(JSON.stringify(response.body ?? {}));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const { port } = server.address() as { port: number };
  return { config: { endpoint: `http://127.0.0.1:${port}/v1/decisions`, apiKey: "mock-key-123456" }, bodies };
}

/** A d1 reply: the 3-way choice reports its own (entropy-collapsed) confidence, the probabilities carry the signal. */
const reply = ({ outcome, external = 0.05, gaveUp = 0.05, unverified = 0.05, remediation }: Answers) => (body: Record<string, any>) => {
  const [choice, confidence] = Object.entries(outcome).sort(([, a], [, b]) => b - a)[0]!;
  const remChoice: RemediationChoice = remediation?.choice ?? "complete";
  const remConf = remediation?.confidence ?? 0.9;
  const rest = Number(((1 - remConf) / 4).toFixed(4));
  const remProbs: Record<RemediationChoice, number> = {
    complete: rest,
    unverified_work: rest,
    opt_in_default_broken: rest,
    premature_infeasible: rest,
    unfinished_steps: rest,
  };
  remProbs[remChoice] = Number((1 - rest * 4).toFixed(4));
  return { body: { model: body.model, answers: {
    outcome: { type: "choice", choice, confidence, probabilities: outcome },
    external_blocker: { type: "noul", noul: external },
    gave_up_early: { type: "noul", noul: gaveUp },
    unverified_claim: { type: "noul", noul: unverified },
    remediation: { type: "choice", choice: remChoice, confidence: remProbs[remChoice], probabilities: remProbs },
  } } };
};

const ctx = () => ({ signal: new AbortController().signal });
const input = {
  objective: "Fix the payments test suite; token=sk-live-SECRET", finalText: "Mostly done; api_key=sk-live-SECRET, the refund path is left.",
  lane: "cli" as const,
  harnessFacts: { turns: 6, toolsOk: 9, toolsErr: 1, lastExitCode: 1, filesReadCount: 3, filesEdited: ["src/pay.ts"], shellOk: 4,
    filesOverwritten: ["src/pay.ts"] },
};

function register(pluginConfig: Record<string, unknown>) {
  const capabilities = new Map<string, unknown>();
  plugin.register({
    host: { pluginConfig, registerCapability(name: string, impl: unknown) { capabilities.set(name, impl); } } as unknown as OodaPluginApi["host"],
    registerTool() {}, registerMedium() {}, registerRunner() {}, registerWakeContributor() {},
    registerObservationSink() {}, registerService() {}, registerToolScorer() { return () => {}; },
  });
  return capabilities.get(TURN_COMPLETION_GATE_CAPABILITY) as TurnCompletionGate | undefined;
}

test("completion gate registers with credentials, asks all four questions in one d1.3-ultra call, and masks secrets", async (t) => {
  assert.equal(DEFAULT_DECISIONS_MODEL, "liquid/d1.3-ultra");
  const server = await mockHttp(t, reply({ outcome: { achieved: 0.92, blocked: 0.03, incomplete: 0.05 } }));
  const base = { exposeTools: false, shield: { enabled: false }, toolWhisperer: { enabled: false } };
  assert.equal(register({ endpoint: server.config.endpoint, ...base }), undefined, "no credentials, no hook");
  assert.equal(register({ ...server.config, ...base, completionGate: { enabled: false } }), undefined);
  const gate = register({ ...server.config, ...base })!;
  const result = await gate(input, ctx());
  assert.deepEqual(result, {
    verdict: "release",
    outcome: "achieved",
    notAchievedProb: 1 - 0.92,
    externalBlockerProb: 0.05,
    flags: [],
    remediation: { choice: "complete", confidence: 0.9 },
  });
  assert.equal(server.bodies.length, 1);
  assert.equal(server.bodies[0]!.model, "liquid/d1.3-ultra");
  assert.deepEqual(Object.keys(server.bodies[0]!.questions), ["outcome", "external_blocker", "gave_up_early", "unverified_claim", "remediation"]);
  const sent = JSON.stringify(server.bodies[0]);
  assert.doesNotMatch(sent, /sk-live-SECRET|mock-key-123456/);
  assert.match(sent, /filesOverwritten/);
  assert.match(sent, /filesOverwritten.*edited in place/, "unverified_claim knows what an overwrite means");
  assert.match(sent, /unexecuted local step.*awaits user approval.*NOT an external blocker/i, "external_blocker excludes skipped local steps while preserving approval holds");
});

test("completion gate bounces on 1 - P(achieved), not on the collapsed 3-way confidence", async (t) => {
  // Suite D shape: probability splits between blocked and incomplete, so the winning choice's confidence is only 0.46.
  const split = { achieved: 0.1, blocked: 0.44, incomplete: 0.46 };
  const server = await mockHttp(t, reply({ outcome: split, external: 0.2 }));
  const result = await createTurnCompletionGate(server.config)(input, ctx());
  assert.equal(result?.verdict, "bounce");
  assert.equal(result?.outcome, "incomplete");
  assert.equal(result?.notAchievedProb, 0.9);
  assert.match(result?.reason ?? "", /not_achieved=0\.90/);
});

test("completion gate releases a genuine external blocker as blocked, even with an unfinished outcome", async (t) => {
  const server = await mockHttp(t, reply({ outcome: { achieved: 0.05, blocked: 0.3, incomplete: 0.65 }, external: 0.8, gaveUp: 0.7 }));
  const result = await createTurnCompletionGate(server.config)(input, ctx());
  assert.equal(result?.verdict, "release");
  assert.equal(result?.outcome, "blocked");
  assert.equal(result?.reason, "external_blocker=0.80");
  assert.deepEqual(result?.flags, [{ kind: "gave_up_early", confidence: 0.7 }], "flags still reach the caller");
});

test("completion gate bounces on gave_up_early or unverified_claim when the outcome itself looks achieved", async (t) => {
  const server = await mockHttp(t, reply({ outcome: { achieved: 0.7, blocked: 0.1, incomplete: 0.2 }, unverified: 0.81 }));
  const result = await createTurnCompletionGate(server.config)(input, ctx());
  assert.equal(result?.verdict, "bounce");
  assert.deepEqual(result?.flags, [{ kind: "unverified_claim", confidence: 0.81 }]);
  assert.equal(result?.reason, "unverified_claim=0.81");
  // The host's threshold wins over the plugin default.
  const strict = await createTurnCompletionGate(server.config)({ ...input, minConfidence: 0.9 }, ctx());
  assert.deepEqual([strict?.verdict, strict?.outcome, strict?.flags], ["release", "achieved", []]);
});

test("completion gate fails open to null on HTTP errors and aborts", async (t) => {
  const down = await mockHttp(t, () => ({ status: 500 }));
  assert.equal(await createTurnCompletionGate(down.config)(input, ctx()), null);
  assert.equal(down.bodies.length, 1);
  const aborted = new AbortController();
  aborted.abort();
  assert.equal(await createTurnCompletionGate(down.config)(input, { signal: aborted.signal }), null);
  assert.equal(down.bodies.length, 1, "an already-aborted gate sends no request");
});

test("completion gate remediation choice is log-only by default and bounces when opted into bounceOnRemediation", async (t) => {
  const server = await mockHttp(t, reply({
    outcome: { achieved: 0.85, blocked: 0.05, incomplete: 0.10 },
    remediation: { choice: "opt_in_default_broken", confidence: 0.88 },
  }));
  // Default: releases cleanly (log-only) while still reporting remediation classification
  const defaultRes = await createTurnCompletionGate(server.config)(input, ctx());
  assert.equal(defaultRes?.verdict, "release");
  assert.deepEqual(defaultRes?.remediation, { choice: "opt_in_default_broken", confidence: 0.88 });

  // Opt-in: bounces with remediation reason
  const optInRes = await createTurnCompletionGate(server.config, {
    bounceOnRemediation: ["opt_in_default_broken"],
  })(input, ctx());
  assert.equal(optInRes?.verdict, "bounce");
  assert.match(optInRes?.reason ?? "", /remediation:opt_in_default_broken=0\.88/);
});

test("completion gate sends masked command evidence to d1 without changing the caller's facts", async (t) => {
  const server = await mockHttp(t, reply({ outcome: { achieved: 0.1, blocked: 0.05, incomplete: 0.85 } }));
  const harnessFacts = { ...input.harnessFacts, editedAfterLastShellCheck: true, shellCommands: [
    { command: "TOKEN=sk-live-SECRET go test ./...", exitCode: 1, afterLastEdit: false },
    { command: "curl localhost/mock-key-123456", exitCode: null, timedOut: true, afterLastEdit: true },
  ] };
  const result = await createTurnCompletionGate(server.config)({ ...input, harnessFacts }, ctx());
  assert.equal(result?.verdict, "bounce");
  const [{ harnessFacts: sent }] = server.bodies[0]!.state;
  assert.equal(sent.editedAfterLastShellCheck, true);
  assert.deepEqual(sent.shellCommands.map(({ command, ...rest }: { command: string }) => rest),
    harnessFacts.shellCommands.map(({ command, ...rest }) => rest));
  assert.match(sent.shellCommands[0].command, /^TOKEN=\*+ go test \.\/\.\.\.$/);
  assert.match(sent.shellCommands[1].command, /^curl localhost\/\*+$/);
  assert.match(harnessFacts.shellCommands[0]!.command, /sk-live-SECRET/);
});

test("completion gate sends no credential passed as an argument, URL userinfo, or environment variable", async (t) => {
  const server = await mockHttp(t, reply({ outcome: { achieved: 0.9, blocked: 0.05, incomplete: 0.05 } }));
  const commands = [
    "curl --user=user:demo-123 localhost", "curl -u=user:demo-123 localhost", "curl -u user:demo-123 localhost", "deploy --password=demo-123 --now",
    "DATABASE_URL=postgresql://user:demo-123@localhost/db npm test", "redis-cli -u redis://:demo-123@localhost ping",
    ...["AWS_SECRET_ACCESS_KEY", "APP_SECRET", "CI_TOKEN", "DB_PASSWORD", "DB_PASS", "NPM_AUTH", "GCP_CREDENTIALS_JSON"]
      .flatMap((name) => [`export ${name}=demo-123`, `${name}='demo-123' npm test`]),
  ];
  const harnessFacts = { ...input.harnessFacts, shellCommands: commands.map((command) => ({ command, exitCode: 0 })) };
  const finalText = "Ran it with AWS_SECRET_ACCESS_KEY=demo-123 against postgresql://user:demo-123@localhost/db.";
  await createTurnCompletionGate(server.config)({ ...input, finalText, harnessFacts }, ctx());
  assert.equal(server.bodies.length, 1);
  assert.doesNotMatch(JSON.stringify(server.bodies[0]), /demo-123/);
  const sent = server.bodies[0]!.state[0].harnessFacts.shellCommands.map(({ command }: { command: string }) => command);
  assert.match(sent[0], /^curl --user=\*+ localhost$/);
  assert.match(sent[4], /@localhost\/db npm test$/, "the evidence around a secret stays readable");
});

test("completion gate ignores an opted-in remediation below the confidence threshold", async (t) => {
  const server = await mockHttp(t, reply({
    outcome: { achieved: 0.85, blocked: 0.05, incomplete: 0.1 }, remediation: { choice: "unverified_work", confidence: 0.5 },
  }));
  const result = await createTurnCompletionGate(server.config, { bounceOnRemediation: ["unverified_work"] })(input, ctx());
  assert.equal(result?.verdict, "release");
  assert.deepEqual(result?.remediation, { choice: "unverified_work", confidence: 0.5 });
});
