import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { loadConfig } from "../src/config.ts";
import { completionGateRun, type CompletionGateLogEntry } from "../src/runners/completion-gate.ts";
import { createBuiltinTools, ProcessManager } from "../src/tools/builtins.ts";
import { ToolRegistry } from "../src/tools/registry.ts";

test("web_fetch flags HTTP 202 empty body and WAF challenge pages without breaking 204 or JSON 202 APIs", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-webfetch-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  const server = createServer((req, res) => {
    if (req.url === "/eurlex-202") {
      res.writeHead(202, { "content-type": "text/html" }).end("");
      return;
    }
    if (req.url === "/waf-challenge") {
      res.writeHead(202, { "content-type": "text/html", "x-amzn-waf-action": "challenge" }).end("<html><body><script>aws-waf-captcha</script></body></html>");
      return;
    }
    if (req.url === "/async-json-202") {
      res.writeHead(202, { "content-type": "application/json" }).end(JSON.stringify({ jobId: "j-1", status: "queued" }));
      return;
    }
    if (req.url === "/no-content-204") {
      res.writeHead(204).end();
      return;
    }
    res.writeHead(200, { "content-type": "text/html" }).end("<html><body><script>window.__APP__=1;</script></body></html>");
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const { port } = server.address() as { port: number };
  const base = `http://127.0.0.1:${port}`;

  const cfg = loadConfig(undefined, { authored: JSON.stringify({ agent: { workspace: dir, stateDir: dir } }) }).config;
  const registry = new ToolRegistry(cfg);
  for (const tool of createBuiltinTools(cfg, new ProcessManager())) registry.register(tool);
  const ctx = {
    agentId: cfg.agent.id,
    runId: "r1",
    sessionId: "s1",
    sessionKey: "cli:default",
    conversationId: "conv-1",
    lane: "cli" as const,
    workspace: dir,
    principal: { medium: "cli", chatType: "internal" as const },
  };

  const eurlex = await registry.execute("web_fetch", { url: `${base}/eurlex-202` }, ctx);
  assert.equal(eurlex.isError, false);
  assert.equal(eurlex.structuredContent?.ok, false);
  assert.match(String(eurlex.structuredContent?.hint), /HTTP 202.*empty body/i);

  const waf = await registry.execute("web_fetch", { url: `${base}/waf-challenge` }, ctx);
  assert.equal(waf.isError, true);
  assert.equal(waf.structuredContent?.ok, false);
  assert.equal(waf.structuredContent?.blocked, true);

  const json202 = await registry.execute("web_fetch", { url: `${base}/async-json-202` }, ctx);
  assert.equal(json202.isError, false);
  assert.equal(json202.structuredContent?.ok, true);
  assert.match(String(json202.structuredContent?.text), /queued/);

  const res204 = await registry.execute("web_fetch", { url: `${base}/no-content-204` }, ctx);
  assert.equal(res204.isError, false);
  assert.equal(res204.structuredContent?.ok, true);

  const emptyHtml = await registry.execute("web_fetch", { url: `${base}/js-shell` }, ctx);
  assert.equal(emptyHtml.isError, false);
  assert.equal(emptyHtml.structuredContent?.ok, true);
  assert.match(String(emptyHtml.structuredContent?.hint), /no readable text/i);
});

test("ToolRegistry scrubs oversized inline base64 in content BEFORE shield transforms while keeping structuredContent intact", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-b64-order-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  const cfg = loadConfig(undefined, {
    authored: JSON.stringify({ agent: { workspace: dir, stateDir: dir }, tools: { inlineBase64MaxChars: 100 } }),
  }).config;
  const registry = new ToolRegistry(cfg);
  const blob = `data:image/jpeg;base64,${"A".repeat(400)}`;
  registry.register({
    name: "noisy_tool",
    label: "Noisy",
    description: "Returns inline base64 across content + mirrored fields",
    parameters: { type: "object", properties: {} },
    async execute() {
      return {
        content: [
          { type: "text", text: `before ${blob} after` },
          { type: "image", mimeType: "image/png", data: "iVBORw0KGgo=" },
        ],
        structuredContent: { output: `before ${blob} after` },
      };
    },
  });

  let seenByTransform: { text: string; structured: string; hasImagePart: boolean } | undefined;
  registry.registerResultTransform(async ({ result }) => {
    const textPart = result.content.find((p) => p.type === "text");
    seenByTransform = {
      text: textPart && "text" in textPart ? textPart.text : "",
      structured: String(result.structuredContent?.output ?? ""),
      hasImagePart: result.content.some((p) => p.type === "image"),
    };
    return result;
  });

  await registry.execute("noisy_tool", {}, {
    agentId: cfg.agent.id,
    runId: "r1",
    sessionId: "s1",
    sessionKey: "cli:default",
    conversationId: "conv-1",
    lane: "cli",
    workspace: dir,
    principal: { medium: "cli", chatType: "internal" },
  });

  assert.ok(seenByTransform);
  assert.doesNotMatch(seenByTransform.text, /A{100}/);
  assert.match(seenByTransform.text, /\[base64 image\/jpeg omitted: 400 chars/);
  assert.equal(seenByTransform.structured, `before ${blob} after`, "structuredContent stays intact for programmatic callers");
  assert.equal(seenByTransform.hasImagePart, true, "native image content blocks stay untouched");
});

test("completionGateRun emits structured onCheck telemetry and uses targeted remediation bounce instructions", async () => {
  const logs: CompletionGateLogEntry[] = [];
  const cfg = loadConfig(undefined, { authored: JSON.stringify({ completionGate: { enabled: true, minToolCalls: 1, timeoutMs: 200 } }) }).config.completionGate;
  const facts = { turns: 2, toolsOk: 1, toolsErr: 0, lastExitCode: 0, filesReadCount: 1, filesEdited: ["a.ts"], shellOk: 1, filesOverwritten: [] };

  // 1) Skip telemetry (chat)
  const chatGate = completionGateRun({
    config: () => cfg,
    gate: () => async () => null,
    lane: "cli",
    objective: "Fix bug",
    toolCalls: [],
    facts: () => facts,
    signal: new AbortController().signal,
    onCheck: (e) => logs.push(e),
  });
  assert.equal(await chatGate.check("hello"), undefined);
  assert.equal(logs.at(-1)?.verdict, "skip");
  assert.equal(logs.at(-1)?.reason, "chat");

  // 2) Targeted bounce text from each d1 remediation choice
  for (const [choice, guidance] of [
    ["opt_in_default_broken", /opt-in parameter, flag, or new API/],
    ["premature_infeasible", /re-check unused inputs, constraints, and assumptions once/],
  ] as const) {
    const bounceGate = completionGateRun({
      config: () => cfg,
      gate: () => async () => ({
        verdict: "bounce",
        outcome: "incomplete",
        notAchievedProb: 0.85,
        externalBlockerProb: 0.05,
        flags: [],
        remediation: { choice, confidence: 0.91 },
        reason: `not_achieved=0.85 remediation:${choice}=0.91`,
      }),
      lane: "cli",
      objective: "Fix idle watermark bug",
      toolCalls: [{ toolCallId: "tc-1", toolName: "edit_file", args: {}, resultText: "ok", isError: false, durationMs: 10 }],
      facts: () => facts,
      signal: new AbortController().signal,
      onCheck: (e) => logs.push(e),
    });
    const bounceText = await bounceGate.check("Callers can opt into idle_timeout");
    assert.ok(bounceText);
    assert.match(bounceText, guidance);
    assert.equal(logs.at(-1)?.verdict, "bounce");
    assert.equal(logs.at(-1)?.remediation, choice);
  }

  // 3) Timeout vs error telemetry distinction
  const timeoutGate = completionGateRun({
    config: () => ({ ...cfg, timeoutMs: 20 }),
    gate: () => async (_input, { signal }) => new Promise((_res, rej) => {
      signal.addEventListener("abort", () => rej(signal.reason), { once: true });
    }),
    lane: "cli",
    objective: "Fix bug",
    toolCalls: [{ toolCallId: "tc-2", toolName: "process", args: {}, resultText: "ok", isError: false, durationMs: 10 }],
    facts: () => facts,
    signal: new AbortController().signal,
    onCheck: (e) => logs.push(e),
  });
  assert.equal(await timeoutGate.check("done"), undefined);
  assert.equal(logs.at(-1)?.verdict, "unavailable");
  assert.equal(logs.at(-1)?.reason, "gate_timeout");
});
