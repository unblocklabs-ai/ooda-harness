import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { loadConfig } from "../src/config.ts";
import { createTurnCompletionGate } from "@unblocklabs/ooda-decisions";
import { maskSecretText, type ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import { completionGateRun, type CompletionGateLogEntry } from "../src/runners/completion-gate.ts";
import { createFacts, harnessFacts, observeTool } from "../src/subagents/harness-facts.ts";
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
    const { durationMs: _, ...entry } = logs.at(-1)!;
    assert.deepEqual(entry, { lane: "cli", verdict: "bounce", reason: `not_achieved=0.85 remediation:${choice}=0.91`, bounces: 1, toolCalls: 1,
      outcome: "incomplete", notAchievedProb: 0.85, externalBlockerProb: 0.05,
      remediation: choice, remediationChoice: choice, remediationConfidence: 0.91, flags: [] });
  }

  // A remediation below minConfidence falls back to the generic guidance.
  const unsure = await completionGateRun({
    config: () => cfg,
    gate: () => async () => ({
      verdict: "bounce", outcome: "incomplete", notAchievedProb: 0.8514, externalBlockerProb: 0.05, flags: [],
      remediation: { choice: "premature_infeasible", confidence: 0.1884 },
    }),
    lane: "cli",
    objective: "Fix idle watermark bug",
    toolCalls: [{ toolCallId: "tc-1", toolName: "edit_file", args: {}, resultText: "ok", isError: false, durationMs: 10 }],
    facts: () => facts,
    signal: new AbortController().signal,
  }).check("Done.");
  assert.match(unsure ?? "", /List each explicit requirement and constraint of the objective that is not yet met or verified/);
  assert.doesNotMatch(unsure ?? "", /premature_infeasible|impossible or infeasible/);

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

/** Replays tool calls through the real observer, as the Pi runner does, and returns what the gate receives. */
function gateFacts(...calls: Array<{ edit: string } | { run: string; exit?: number | null; timedOut?: boolean } | { process: Record<string, unknown>; details: Record<string, unknown> }>) {
  const { monitor } = loadConfig(undefined, { authored: "{}" }).config.subagents;
  const facts = createFacts("run");
  const observe = (name: string, params: Record<string, unknown>, details: Record<string, unknown>) =>
    observeTool(facts, name, params, { content: [{ type: "text", text: "output" }], details } as ToolExecutionResult, "/work", monitor);
  for (const call of calls) {
    if ("edit" in call) observe("edit_file", { path: call.edit }, {});
    else if ("run" in call) observe("process", { command: call.run }, { exitCode: call.exit === undefined ? 0 : call.exit, timedOut: call.timedOut ?? false });
    else observe("process", call.process, call.details);
  }
  return { full: harnessFacts(facts, { shellEvidence: true }), counts: harnessFacts(facts) };
}

test("zero evidence limits keep all commands, full masked text and long-command verification", () => {
  const { monitor, evidence } = loadConfig(undefined, { authored: JSON.stringify({ subagents: {
    evidence: { maxShellCommands: 0, shellCommandChars: 0, maxClassifiedChars: 0 },
  } }) }).config.subagents;
  const facts = createFacts("run", evidence);
  observeTool(facts, "edit_file", { path: "a.ts" }, { content: [] }, "/work", monitor);
  const command = "npm test " + "x".repeat(20_001);
  for (let i = 0; i < 21; i++) observeTool(facts, "process", { command: i ? "pwd" : command },
    { content: [], details: { exitCode: 0 } }, "/work", monitor);
  const result = harnessFacts(facts, { shellEvidence: true });
  assert.equal(result.shellCommands?.length, 21);
  assert.equal(result.shellCommands?.[0]?.command, command);
  assert.equal(result.editedAfterLastShellCheck, false);
});

test("harnessFacts tells a trivial command, a passing check, and a failing check apart", () => {
  const commands = (run: string, exit = 0) => gateFacts({ run, exit }).full.shellCommands;
  assert.deepEqual(commands("pwd"), [{ command: "pwd", exitCode: 0 }]);
  assert.deepEqual(commands("go test ./..."), [{ command: "go test ./...", exitCode: 0 }]);
  assert.deepEqual(commands("go test ./...", 1), [{ command: "go test ./...", exitCode: 1 }]);
  assert.deepEqual(gateFacts({ run: "npm test", exit: null, timedOut: true }).full.shellCommands, [{ command: "npm test", exitCode: null, timedOut: true }]);
  // Callers that do not ask for evidence (the stored child-run telemetry) keep the counts-only payload.
  assert.deepEqual(Object.keys(gateFacts({ edit: "a.go" }, { run: "pwd" }).counts),
    ["turns", "toolsOk", "toolsErr", "lastExitCode", "filesReadCount", "filesEdited", "shellOk"]);
});

test("harnessFacts orders checks against file-tool and shell edits", () => {
  const edit = { edit: "a.go" };
  const pass = { run: "go test ./..." };
  const cases: Array<[string, Parameters<typeof gateFacts>, boolean | undefined]> = [
    ["no edit", [pass], undefined],
    ["edit, then a passing check", [edit, pass], false],
    ["passing check, then an edit", [pass, edit], true],
    ["edit, then a failing check", [edit, { ...pass, exit: 1 }], true],
    ["edit, then only a read", [edit, { run: "false; cat helpers_test.go" }], true],
    ["shell edit after the check", [edit, pass, { run: "sed -i '' 's/a/b/' a.go" }], true],
    ["heredoc edit whose body names a test runner", [pass, { run: "cat > ci.sh <<'EOF'\nnpm test\nEOF" }], true],
    ["inline script edit", [pass, { run: "python3 - <<'PY'\nopen('a.go', 'w').write('x')\nPY" }], true],
    ["edit and check in one command", [{ run: "sed -i 's/a/b/' a.go && go test ./..." }], false],
    ["check with captured output", [edit, { run: "go test ./... 2>&1 | tee /tmp/out.txt | tail -5" }], false],
    ["check output kept with tee", [edit, { run: "npm test 2>&1 | tee results.txt" }], false],
    ["filtered check output kept with tee", [edit, { run: "go test ./... |\n  grep FAIL | tee out.txt" }], false],
    ["tee after a check, in another pipeline", [edit, { run: "npm test && echo x | tee a.go" }], true],
    ["tee as the fallback of a check", [edit, { run: "npm test || tee a.go" }], true],
    ["read-only git plumbing after the check", [edit, pass, { run: "git merge-base --is-ancestor main HEAD; git merge-tree a b" }], false],
    ["git merge after the check", [edit, pass, { run: "git merge main" }], true],
    ["heredoc with a punctuated delimiter", [pass, { run: "cat > ci.sh <<'END-SCRIPT'\nnpm test\nEND-SCRIPT not yet\ngo test ./...\nEND-SCRIPT" }], true],
    ["check after a heredoc edit", [{ run: "cat > ci.sh <<'END-SCRIPT'\necho\nEND-SCRIPT\nnpm test" }], false],
    ["heredoc closed after tabs", [pass, { run: "cat > ci.sh <<-EOF\n\tnpm test\n\tEOF" }], true],
    ["shift operator is not a heredoc", [edit, { run: "node -e 'console.log(1 << 2)'\nnpm test" }], false],
    ["cleanup and reads after the check", [edit, pass, { run: "rm -rf build; git status; rg '=> x' src" }], false],
  ];
  for (const [name, calls, expected] of cases) assert.equal(gateFacts(...calls).full.editedAfterLastShellCheck, expected, name);
  assert.deepEqual(gateFacts(pass, edit, pass).full.shellCommands?.map(({ afterLastEdit }) => afterLastEdit), [false, true]);
});

test("harnessFacts classifies huge commands full of `<<` in linear time", () => {
  const body = Array.from({ length: 12_000 }, (_, i) => `  std::cout << value${i} << x;`).join("\n"); // ~370 KB
  const started = performance.now();
  assert.equal(gateFacts({ run: "npm test" }, { run: `cat > main.cpp <<'END-CPP'\n${body}\nEND-CPP` }).full.editedAfterLastShellCheck, true);
  const unknown = gateFacts({ edit: "a.cpp" }, { run: body }).full.shellCommands![0]!;
  assert.ok(performance.now() - started < 500);
  assert.equal("afterLastEdit" in unknown, false, "too long to classify: its position is unknown");
});

test("harnessFacts omits afterLastEdit when a command's position is unknown", () => {
  const wait = { process: { action: "wait", id: "p9" }, details: { action: "wait", id: "p9", command: "npm test", exitCode: 0 } };
  for (const call of [wait, { run: "sed -i 's/a/b/' a.ts" }]) {
    const { shellCommands, editedAfterLastShellCheck } = gateFacts({ edit: "a.ts" }, call).full;
    assert.equal("afterLastEdit" in shellCommands![0]!, false);
    assert.equal(editedAfterLastShellCheck, true);
  }
});

test("harnessFacts resolves a background check on wait, at the position it started", () => {
  const start = { process: { action: "start", command: "npm test" }, details: { action: "start", id: "p1", command: "npm test" } };
  const wait = { process: { action: "wait", id: "p1" }, details: { action: "wait", id: "p1", command: "npm test", exitCode: 0, timedOut: false } };
  assert.deepEqual(gateFacts(start).full.shellCommands, [{ command: "npm test", exitCode: null }]);
  const passed = gateFacts({ edit: "a.ts" }, start, wait).full;
  assert.deepEqual(passed.shellCommands, [{ command: "npm test", exitCode: 0, afterLastEdit: true }]);
  assert.equal(passed.editedAfterLastShellCheck, false);
  assert.equal(gateFacts(start, { edit: "a.ts" }, wait).full.editedAfterLastShellCheck, true, "it tested the code from before the edit");
});

test("a check that was already running when an edit landed does not verify that edit", () => {
  const { monitor } = loadConfig(undefined, { authored: "{}" }).config.subagents;
  const replay = (command: string) => {
    const facts = createFacts("run");
    const end = (name: string, params: Record<string, unknown>, details: Record<string, unknown>, startedAt: number) =>
      observeTool(facts, name, params, { content: [], details } as ToolExecutionResult, "/work", monitor, startedAt);
    end("edit_file", { path: "a.ts" }, {}, facts.clock);
    const testStart = facts.clock;
    end("edit_file", { path: "b.ts" }, {}, facts.clock);
    end("process", { command }, { exitCode: 0 }, testStart);
    const raced = harnessFacts(facts, { shellEvidence: true });
    end("process", { command }, { exitCode: 0 }, facts.clock);
    return { raced, rerun: harnessFacts(facts, { shellEvidence: true }) };
  };
  for (const command of ["npm test", "sed -i 's/a/b/' c.ts && npm test"]) {
    const { raced, rerun } = replay(command);
    assert.equal(raced.editedAfterLastShellCheck, true, command);
    assert.equal("afterLastEdit" in raced.shellCommands![0]!, false, `${command}: the order is unknown`);
    assert.equal(rerun.editedAfterLastShellCheck, false, command);
    assert.equal(rerun.shellCommands?.[1]?.afterLastEdit, true, command);
  }
});

test("no credential in a recorded command reaches the outgoing d1 request, even next to the cut", async (t) => {
  const bodies: string[] = [];
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    bodies.push(body);
    res.writeHead(500).end();
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const { port } = server.address() as { port: number };
  const gate = createTurnCompletionGate({ endpoint: `http://127.0.0.1:${port}/v1/decisions`, apiKey: "mock-key-123456" });
  const secrets = ["curl --user=user:demo-123 localhost", "DATABASE_URL=postgresql://user:demo-123@localhost/db npm test",
    "AWS_SECRET_ACCESS_KEY=demo-123 npm test", "export AWS_SECRET_ACCESS_KEY=demo-123"];
  const runs = secrets.flatMap((command) => [0, 60, 80].map((pad) => ({ run: pad ? `echo ${"x".repeat(pad)}; ${command}; echo ${"y ".repeat(100)}` : command })));
  await gate({ objective: "Fix it", finalText: "Done", lane: "cli", harnessFacts: gateFacts(...runs).full }, { signal: new AbortController().signal });
  assert.equal(bodies.length, 1);
  assert.equal(JSON.parse(bodies[0]!).state[0].harnessFacts.shellCommands.length, runs.length);
  assert.doesNotMatch(bodies[0]!, /demo|123@/);
});

test("harnessFacts masks and bounds recorded commands", () => {
  const secret = "hunter2-SECRET";
  const { full } = gateFacts(
    { run: `API_TOKEN=${secret} npm test` }, { run: `curl -H "Authorization: Bearer ${secret}" localhost` },
    { run: `deploy --password ${secret} --api-key "${secret}"` }, { run: `curl -u bek:${secret} localhost` },
  );
  assert.equal(full.shellCommands?.length, 4);
  assert.doesNotMatch(JSON.stringify(full), /hunter2|SECRET/);

  // Every cut lands between words, so a credential only the gate plugin knows cannot survive as an unmaskable fragment.
  const credential = "opaque0credential1value2";
  for (let pad = 60; pad < 110; pad++) {
    const [entry] = gateFacts({ run: `echo ${"x".repeat(pad)} ${credential} ${"y ".repeat(150)} && npm test` }).full.shellCommands!;
    assert.ok(entry!.command.length <= 200);
    assert.match(entry!.command, /&& npm test$/, "the end of a long command stays visible");
    assert.doesNotMatch(maskSecretText(entry!.command, { credential }), /opaque0|value2/);
  }

  const many = gateFacts(...Array.from({ length: 23 }, (_, i) => ({ run: `./check ${i}` }))).full;
  assert.deepEqual([many.shellCommands?.length, many.shellCommands?.[0]?.command, many.shellCommandsOmitted], [20, "./check 3", 3]);

  // Adversarial repeated `=` after -u / --user must stay linear (no quadratic backtracking).
  const t0 = performance.now();
  assert.ok(gateFacts({ run: `curl -u${"=".repeat(100_000)}` }, { run: `curl --user${"=".repeat(100_000)}` }).full.shellCommands?.length === 2);
  assert.ok(performance.now() - t0 < 500, "maskSecretCommand must stay linear on 100 KB repeated '='");
});
