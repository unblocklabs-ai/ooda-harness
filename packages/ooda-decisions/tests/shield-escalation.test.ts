import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { createOutputShield, shieldToolOutput } from "../dist/index.js";

async function mockCodexLb(t: TestContext, handlers: {
  extractions: (body: Record<string, any>) => { status?: number; body?: unknown };
  decisions: (body: Record<string, any>) => { status?: number; body?: unknown };
  responses?: (body: Record<string, any>) => { status?: number; body?: unknown };
}) {
  const hits: Array<{ path: string; body: Record<string, any> }> = [];
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    const urlPath = req.url ?? "";
    hits.push({ path: urlPath, body });
    const reply = urlPath.endsWith("/extractions")
      ? handlers.extractions(body)
      : urlPath.endsWith("/decisions")
        ? handlers.decisions(body)
        : handlers.responses?.(body) ?? { status: 404, body: { error: "not found" } };
    res.writeHead(reply.status ?? 200, { "content-type": "application/json" }).end(JSON.stringify(reply.body ?? {}));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const { port } = server.address() as { port: number };
  return { endpoint: `http://127.0.0.1:${port}/v1/decisions`, hits };
}

test("shield escalates via @unblocklabs/decisions client.escalate on low-adequacy and always spills full raw output", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-shield-esc-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  const server = await mockCodexLb(t, {
    extractions: (b) => ({
      body: { model: b.model, answers: { excerpts: { type: "list", value: ["line 1"], spans: [[0, 6]], confidences: [0.6] } } },
    }),
    decisions: (b) => ({
      body: { model: b.model, answers: { adequate: { type: "noul", noul: 0.17 } } },
    }),
    responses: (b) => ({
      body: {
        model: b.model,
        status: "completed",
        output: [{ type: "message", content: [{ type: "output_text", text: "Escalated summary: 3 matching regulation clauses found." }] }],
        usage: { input_tokens: 4000, output_tokens: 30 },
      },
    }),
  });

  const shield = createOutputShield({
    endpoint: server.endpoint,
    apiKey: "sk-test-secret",
    escalation: { model: "gpt-6-luna", reasoningEffort: "low", timeoutMs: 10_000 },
    shield: { thresholdChars: 1000, escalateMinChars: 0, minAdequacy: 0.5 },
  });

  const raw = Array.from({ length: 200 }, (_, i) => `row ${i}: sk-test-secret dense output payload`).join("\n");
  const out = await shield({
    text: raw,
    toolName: "process",
    hint: "curl https://example.com | grep clause",
    stateDir: dir,
    sessionId: "sess-1",
  });

  assert.equal(out.strategy, "escalated");
  assert.equal(out.escalatedModel, "gpt-6-luna");
  assert.equal(out.reason, "low-adequacy");
  assert.ok(out.spillPath);
  assert.match(out.text, /Escalated summary: 3 matching regulation clauses found\./);
  assert.match(out.text, /escalated to gpt-6-luna after d1 low-adequacy/);
  assert.equal(await readFile(out.spillPath, "utf8"), raw, "full raw output is preserved on disk");

  const escReq = server.hits.find((h) => h.path.endsWith("/responses"));
  assert.ok(escReq, "posted to derived /v1/responses");
  assert.equal(escReq.body.model, "gpt-6-luna");
  assert.doesNotMatch(JSON.stringify(escReq.body), /sk-test-secret/, "secret masked before leaving host");
});

test("shield falls back to fallbackSpillChars on low-adequacy when escalation is not configured, but stays fail-open on timeout/error", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-shield-fb-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const raw = Array.from({ length: 1200 }, (_, i) => `line-${i}: ${"x".repeat(45)}`).join("\n");
  assert.ok(raw.length > 50_000);

  const lowAdeq = await shieldToolOutput(
    { text: raw, toolName: "process", hint: "curl https://example.com | grep foo", stateDir: dir, sessionId: "s1" },
    { thresholdChars: 12_000, fallbackSpillChars: 48_000, maxInlineChars: 180_000 },
    {
      extract: async () => [[0, 20]],
      adequacy: async () => 0.15,
    },
  );
  assert.equal(lowAdeq.strategy, "spill");
  assert.equal(lowAdeq.reason, "low-adequacy");
  assert.ok(lowAdeq.spillPath);
  assert.ok(lowAdeq.text.length < 15_000);

  const errored = await shieldToolOutput(
    { text: raw, toolName: "process", hint: "curl https://example.com | grep foo", stateDir: dir, sessionId: "s1" },
    { thresholdChars: 12_000, fallbackSpillChars: 48_000, maxInlineChars: 180_000 },
    {
      extract: async () => { throw new Error("d1 outage"); },
      adequacy: async () => 1,
    },
  );
  assert.equal(errored.strategy, "passthrough", "d1 outage stays fail-open when escalation is unconfigured");
  assert.equal(errored.reason, "error");
  assert.equal(errored.text, raw);
});

test("shield skips codemode reads that also load() stored values but still shields shell json.load()", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-shield-load-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const raw = Array.from({ length: 400 }, (_, i) => `article line ${i}: ${"a".repeat(40)}`).join("\n");
  let extractCalls = 0;
  const runner = {
    extract: async () => { extractCalls++; return [[0, 50]] as const; },
    adequacy: async () => 0.9,
  };

  const cmRead = await shieldToolOutput(
    { text: raw, toolName: "codemode", hint: "for (const a of load('ids')) text(await tools.web_fetch({ url: a }));", stateDir: dir, sessionId: "s1" },
    { thresholdChars: 1000 },
    runner,
  );
  assert.equal(cmRead.strategy, "passthrough");
  assert.equal(cmRead.reason, "read-intent");
  assert.equal(extractCalls, 0);

  const pyShell = await shieldToolOutput(
    { text: raw, toolName: "process", hint: "python3 -c 'import json; print(json.load(open(\"f.json\")))'", stateDir: dir, sessionId: "s1" },
    { thresholdChars: 1000 },
    runner,
  );
  assert.equal(pyShell.strategy, "d1");
  assert.equal(extractCalls, 1, "python json.load() in process is NOT treated as codemode read-intent");

  const jpegBlob = `image metadata\ndata:image/jpeg;base64,${"A".repeat(27_000)}\ndone`;
  const b64 = await shieldToolOutput(
    { text: jpegBlob, toolName: "process", hint: "python3 dump_img.py", stateDir: dir, sessionId: "s1" },
    { thresholdChars: 12_000, maxLineChars: 0 },
    runner,
  );
  assert.equal(b64.strategy, "passthrough");
  assert.equal(b64.reason, "inline-base64");
  assert.equal(extractCalls, 1, "raw inline base64 JPEG does not trigger a wasted d1 extraction call");
});

test("shield defaults escalation to gpt-6.1-terra (low) on /decisions endpoints, allows opt-out, and leaves no orphan spills on failure", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-shield-default-esc-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  const server = await mockCodexLb(t, {
    extractions: (b) => ({
      body: { model: b.model, answers: { excerpts: { type: "list", value: ["line 1"], spans: [[0, 6]], confidences: [0.5] } } },
    }),
    decisions: (b) => ({
      body: { model: b.model, answers: { adequate: { type: "noul", noul: 0.2 } } },
    }),
    responses: (b) => ({
      body: {
        model: b.model,
        status: "completed",
        output: [{ type: "message", content: [{ type: "output_text", text: "Default terra summary." }] }],
      },
    }),
  });

  const raw = Array.from({ length: 120 }, (_, i) => `row ${i}: verbose build output line`).join("\n");

  // 1) Default enabled without any escalation block in config
  const defaultShield = createOutputShield({
    endpoint: server.endpoint,
    apiKey: "sk-default-test",
    shield: { thresholdChars: 1000, escalateMinChars: 0, minAdequacy: 0.5 },
  });
  const res = await defaultShield({ text: raw, toolName: "process", hint: "make all", stateDir: dir, sessionId: "s-def" });
  assert.equal(res.strategy, "escalated");
  assert.equal(res.escalatedModel, "gpt-6.1-terra");
  const escReq = server.hits.find((h) => h.path.endsWith("/responses"));
  assert.ok(escReq);
  assert.equal(escReq.body.model, "gpt-6.1-terra");
  assert.deepEqual(escReq.body.reasoning, { effort: "low" });

  // 2) Explicit opt-out disables /v1/responses call
  const beforeOptOut = server.hits.length;
  const optOutShield = createOutputShield({
    endpoint: server.endpoint,
    apiKey: "sk-default-test",
    escalation: { enabled: false },
    shield: { thresholdChars: 1000, escalateMinChars: 0, minAdequacy: 0.5 },
  });
  const optOutRes = await optOutShield({ text: raw, toolName: "process", hint: "make all", stateDir: dir, sessionId: "s-off" });
  assert.equal(optOutRes.strategy, "passthrough");
  assert.equal(server.hits.slice(beforeOptOut).some((h) => h.path.endsWith("/responses")), false);

  // 3) Legacy /systemone endpoint never throws invalid_config for default escalation
  assert.doesNotThrow(() => createOutputShield({
    endpoint: "https://api.typesafe.ai/v1/systemone",
    apiKey: "sk-legacy",
  }));
});

test("shield escalation requests shield_distill JSON, renders it as plain text with the [process] header, and retries prose on HTTP 400", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-shield-distill-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const header = "[process green-cdal exit 1]";
  const raw = [header, ...Array.from({ length: 150 }, (_, i) => `PASSED tests/test_mod.py::test_${i}`), "FAILED src/a.py:12 test_x - assert 1 == 2"].join("\n");
  const distilled = {
    status: "exit 1: 1 failed, 150 passed",
    summary: "One assertion failure in test_x.",
    items: [{ kind: "failure", location: "src/a.py:12", detail: "assert 1 == 2" }, { kind: "result", location: "", detail: "150 passed" }],
    noise_omitted: "150 PASSED lines",
  };
  const reply = (text: string) => ({ body: { model: "gpt-6.1-terra", status: "completed", output: [{ type: "message", content: [{ type: "output_text", text }] }] } });
  const run = async (responses: (b: Record<string, any>) => { status?: number; body?: unknown }) => {
    const server = await mockCodexLb(t, {
      extractions: (b) => ({ body: { model: b.model, answers: { excerpts: { type: "list", value: ["x"], spans: [[30, 31]], confidences: [0.5] } } } }),
      decisions: (b) => ({ body: { model: b.model, answers: { adequate: { type: "noul", noul: 0.1 } } } }),
      responses,
    });
    const shield = createOutputShield({ endpoint: server.endpoint, apiKey: "sk-x", shield: { thresholdChars: 1000, escalateMinChars: 0 } });
    const out = await shield({ text: raw, toolName: "process", hint: "pytest -q", stateDir: dir, sessionId: "d" });
    return { out, esc: server.hits.filter((h) => h.path.endsWith("/responses")) };
  };

  const structured = await run(() => reply(JSON.stringify(distilled)));
  assert.equal(structured.out.strategy, "escalated");
  assert.equal(structured.esc[0].body.text.format.type, "json_schema");
  assert.equal(structured.esc[0].body.text.format.name, "shield_distill");
  assert.equal(structured.esc[0].body.text.format.strict, true);
  assert.deepEqual(structured.esc[0].body.text.format.schema.required, ["status", "summary", "items", "noise_omitted", "verbatim"]);
  assert.match(JSON.stringify(structured.esc[0].body.input), /never restate, echo, or comment on the task/);
  assert.equal(structured.out.text.split("\n\n[Full raw output")[0], [
    header, "exit 1: 1 failed, 150 passed", "One assertion failure in test_x.",
    "- [failure] src/a.py:12: assert 1 == 2", "- [result] 150 passed", "[omitted: 150 PASSED lines]",
  ].join("\n"));

  const fallback = await run((b) => b.text?.format ? { status: 400, body: { error: "json_schema unsupported" } } : reply("1 failed: src/a.py:12 assert 1 == 2"));
  assert.equal(fallback.esc.length, 2, "one prose retry after HTTP 400");
  assert.equal(fallback.esc[1].body.text?.format, undefined);
  assert.equal(fallback.out.strategy, "escalated");
  assert.match(fallback.out.text, /^\[process green-cdal exit 1\]\n1 failed: src\/a\.py:12 assert 1 == 2\n/);
});

test("shield strips ANSI before d1 (passthrough without remote calls when that alone fits) and pins the [process] header line", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-shield-ansi-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const sent: string[] = [];
  const runner = {
    extract: async (text: string) => { sent.push(text); const at = text.indexOf("row 100"); return [[at, at + 7]] as const; },
    adequacy: async (text: string) => { sent.push(text); return 0.9; },
  };
  const colored = (i: number) => `\x1b[32mrow ${i}\x1b[0m \x1b]8;;https://x.test\x07link\x1b]8;;\x07 ok`;

  const small = Array.from({ length: 60 }, (_, i) => colored(i)).join("\n");
  const plain = await shieldToolOutput({ text: small, toolName: "process", hint: "ls", stateDir: dir, sessionId: "a" }, { thresholdChars: 1000 }, runner);
  assert.ok(small.length > 1000);
  assert.deepEqual([plain.strategy, plain.reason, sent.length], ["passthrough", "ansi-stripped", 0]);
  assert.equal(plain.text, small.replace(/\x1b\[[0-9;]*m|\x1b\]8;;[^\x07]*\x07/gu, ""));

  const raw = ["[process green-cdal exit 0]", ...Array.from({ length: 200 }, (_, i) => colored(i))].join("\n");
  const out = await shieldToolOutput({ text: raw, toolName: "process", hint: "ls", stateDir: dir, sessionId: "a" },
    { thresholdChars: 1000, anchorPattern: "", anchorTailLines: 0, contextLines: 1 }, runner);
  assert.equal(out.strategy, "d1");
  assert.ok(sent.every((text) => !text.includes("\x1b")), "no ANSI leaves the host");
  assert.match(out.text, /^\[lines 1-2\]\n\[process green-cdal exit 0\]\n/u, "line 0 survives even though d1 only quoted row 100");
  assert.doesNotMatch(out.text, /\x1b/u);
  assert.equal(await readFile(out.spillPath!, "utf8"), raw, "spill keeps the untouched raw output");
});
