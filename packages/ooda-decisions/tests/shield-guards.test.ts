import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import plugin, { createOutputShield, shieldToolOutput, type OutputShieldConfig, type ShieldInput, type ShieldRunner } from "../dist/index.js";
import { hasLogIntent, resolveOutputShieldConfig } from "../dist/shield.js";

async function harness(t: TestContext, overrides: Partial<ShieldRunner> = {}) {
  const stateDir = await mkdtemp(join(tmpdir(), "ooda-shield-guards-"));
  t.after(() => rm(stateDir, { recursive: true, force: true }));
  const calls = { d1: 0, escalate: 0 };
  const runner: ShieldRunner = {
    async extract() { calls.d1++; return [[0, 5]]; },
    async adequacy() { return 0.1; },
    async escalate() { calls.escalate++; return { text: "distilled", model: "terra" }; },
    ...overrides,
  };
  const run = (input: Partial<ShieldInput> & { text: string }, config: Partial<OutputShieldConfig> = {}) =>
    shieldToolOutput({ stateDir, sessionId: "s", toolName: "process", ...input }, config, runner);
  return { stateDir, calls, run };
}

test("a giant line is cut to head + tail even in a small read, keeping the lines around it and the raw output on disk", async t => {
  const { run, calls } = await harness(t);
  const giant = `START${"x".repeat(6_000)}END`;
  const text = `before\n${giant}\r\nafter\n`;
  // Below every size threshold, and a deliberate read: neither lets the line through.
  const out = await run({ text, hint: "grep -n foo a.ts; cat bundle.min.js" });
  assert.deepEqual([out.strategy, out.reason, out.giantLines], ["spill", "giant-line", 1]);
  const cut = /^before\n(START x*x|STARTx+) \.\.\. \[(\d+) chars omitted; full output: (.+)\] \.\.\. (x+END)\r\nafter\n$/u.exec(out.text);
  assert.ok(cut, out.text.slice(0, 200));
  assert.equal(cut[1]!.length + cut[4]!.length, 4_000);
  assert.equal(Number(cut[2]), giant.length - 4_000);
  assert.equal(cut[3], out.spillPath);
  assert.equal(await readFile(out.spillPath!, "utf8"), text);
  assert.deepEqual(calls, { d1: 0, escalate: 0 });

  // Capping alone can bring a large output under the threshold.
  const large = await run({ text: `head\n${"y".repeat(30_000)}\ntail`, hint: "curl https://x.test" });
  assert.equal(large.reason, "giant-line");
  assert.ok(large.text.length < 5_000);
  assert.equal(calls.d1, 0);

  // Otherwise the capped text goes on to d1, and the one spill keeps the untouched output.
  const rest = Array.from({ length: 400 }, (_, i) => `row ${i}: ${"z".repeat(40)}`).join("\n");
  const both = `${"y".repeat(30_000)}\n${rest}`;
  const gated = await run({ text: both, hint: "./job" }, { minAdequacy: 0.05 });
  assert.deepEqual([gated.strategy, gated.giantLines, calls.d1], ["d1", 1, 1]);
  assert.equal(await readFile(gated.spillPath!, "utf8"), both);
});

test("giant lines stay whole with maxLineChars 0, in read_file results, for other tools, and when the spill fails", async t => {
  const { run, stateDir } = await harness(t);
  const text = `a\n${"x".repeat(9_000)}\nb`;
  const cases: [Partial<ShieldInput>, Partial<OutputShieldConfig>?][] = [
    [{ hint: "cat a.js" }, { maxLineChars: 0 }], [{ toolName: "read_file" }], [{ toolName: "web_fetch" }],
    [{ toolName: "codemode", hint: "text((await tools.read_file({ path })).content)" }],
    [{ isCodemodeNested: true }],
  ];
  for (const [input, config] of cases) {
    assert.deepEqual(await run({ text, ...input }, config), { text, strategy: "passthrough" }, JSON.stringify([input, config]));
  }
  assert.deepEqual(await readdir(stateDir), [], "no spill is written for an untouched output");
  const blocked = join(stateDir, "file");
  await writeFile(blocked, "");
  const failed = await run({ text, hint: "cat a.js" }, { spillDir: blocked });
  assert.deepEqual([failed.text, failed.strategy, failed.reason], [text, "passthrough", "spill-failed"]);
  // A line barely over the limit is not worth a note longer than the cut.
  const barely = "x".repeat(4_010);
  assert.equal((await run({ text: barely })).text, barely);
});

test("codemode JSON is judged by its decoded lines and stays valid JSON", async t => {
  const { run } = await harness(t);
  const input = { toolName: "codemode", hint: `text(await tools.process({ command: "./job" }))` };
  const lines = Array.from({ length: 200 }, (_, i) => `line ${i} with "quotes" and more`).join("\n");
  // One physical line of ~7K, no logical line over 40 chars; and an array of many small rows.
  for (const packed of [JSON.stringify({ output: lines }), JSON.stringify(Array.from({ length: 900 }, (_, id) => ({ id })))]) {
    assert.ok(packed.length > 4_000 && packed.length < 12_000);
    assert.deepEqual(await run({ ...input, text: `==> text 1/2\n${packed}` }), { text: `==> text 1/2\n${packed}`, strategy: "passthrough" });
    assert.deepEqual(await run({ ...input, text: packed }), { text: packed, strategy: "passthrough" });
  }
  // Only the giant decoded line is cut; the big integer would not survive a parse and re-serialize.
  const giant = `{"id":12345678901234567890,"output":${JSON.stringify(`first\n${"q".repeat(6_000)}\nlast`)}}`;
  const pretty = `{\n  "id": 12345678901234567890,\n  "output": ${JSON.stringify(`first\n${"q".repeat(6_000)}\nlast`)}\n}`;
  for (const text of [giant, `prologue\n${giant}`, pretty, `prologue\n${pretty}`]) {
    const out = await run({ ...input, text });
    assert.deepEqual([out.strategy, out.giantLines], ["spill", 1]);
    assert.ok(out.text.includes("12345678901234567890"));
    const { output } = JSON.parse(out.text.replace(/^prologue\n/u, "")) as { output: string };
    assert.match(output, /^first\nq+ \.\.\. \[2000 chars omitted; full output: .+\] \.\.\. q+\nlast$/u);
  }
});

test("each part of a multi-part codemode result is judged as its own JSON", async t => {
  const { run } = await harness(t);
  const giant = "q".repeat(6_000);
  const parts = [JSON.stringify({ rows: [["a", `first\n${giant}`], { b: 1 }] }, null, 1).replace(/\[\s+"a",\s+/u, '["a", '), JSON.stringify({ output: "two\nlines" })];
  const text = `==> text 1/2 <==\n${parts[0]}\n==> text 2/2 <==\n${parts[1]}\n<console_output>\nlogged\n</console_output>`;
  const out = await run({ toolName: "codemode", hint: `text(await tools.process({ command: "./job" }))`, text });
  assert.equal(out.giantLines, 1);
  const [, first, second] = /^==> text 1\/2 <==\n([^]*)\n==> text 2\/2 <==\n([^]*)\n<console_output>\nlogged\n<\/console_output>$/u.exec(out.text)!;
  assert.match((JSON.parse(first!) as { rows: string[][] }).rows[0]![1]!, /^first\nq+ \.\.\. \[2000 chars omitted; full output: .+\] \.\.\. q+$/u);
  assert.equal(second, parts[1]);
});

test("no piece of a secret in a cut line reaches extraction, adequacy, or escalation", async t => {
  const sent: string[] = [];
  const { run } = await harness(t, {
    async extract(text) { sent.push(text); return [[0, 5]]; },
    async adequacy(text, { extracted }) { sent.push(text, extracted); return 0.1; },
    async escalate(text) { sent.push(text); return { text: "distilled", model: "terra" }; },
  });
  const secret = "Zq7".repeat(1_763); // With its name, a 5,300-char line.
  const rest = Array.from({ length: 800 }, (_, i) => `row ${i}: ${"r".repeat(50)}`).join("\n");
  const filler = "f ".repeat(3_000);
  const lines = [
    `ACCESS_TOKEN=${secret}`,
    `${filler}ACCESS_TOKEN=${secret} after`,
    `password="${"Zq7 ".repeat(1_500)}" after`, // Only its quotes make the later words secret.
    `Authorization: Digest ${"Zq7 ".repeat(1_500)}`,
    `\x1b[32mACCESS_TOKEN\x1b[0m=${secret}`,
    // The cut falls inside the name, or between the scheme and its token.
    ...[2, 8, 13].map(kept => `${filler}ACCESS_TOKEN=${"Zq7".repeat(660)}`.concat(" ", "e ".repeat(1_000)).slice(0, filler.length + 2_000 - kept)),
  ];
  for (const line of lines) {
    for (const input of [{ text: `${line}\n${rest}` }, { toolName: "codemode", text: `==> text 1/2 <==\n${JSON.stringify({ output: `${line}\n${rest}` })}\n==> text 2/2 <==\nx` }]) {
      sent.length = 0;
      const out = await run({ hint: "./job", ...input });
      assert.deepEqual([out.strategy, out.giantLines, sent.length], ["escalated", 1, 4], line.slice(0, 40));
      assert.ok(sent.every(text => !text.includes("Zq7")), line.slice(0, 40));
      assert.equal(await readFile(out.spillPath!, "utf8"), input.text);
    }
  }
});

test("the read_file exemption follows the calls a codemode script made, not the names it used", async t => {
  const { run } = await harness(t);
  const text = `a\n${"x".repeat(9_000)}\nb`;
  const codemode = { toolName: "codemode", text };
  const read = "const { read_file } = tools; text((await read_file({ path })).content)";
  assert.equal((await run({ ...codemode, hint: read, nestedCalls: [{ name: "read_file" }] })).text, text);
  const mixed = "const run = tools.process; await tools.read_file({ path }); text(await run({ command }))";
  assert.equal((await run({ ...codemode, hint: mixed, nestedCalls: [{ name: "read_file" }, { name: "process", command: "./job" }] })).giantLines, 1);
  // Without the calls, the source decides.
  assert.equal((await run({ ...codemode, hint: "text(await tools.read_file({ path }))" })).text, text);
  assert.equal((await run({ ...codemode, hint: "text(await tools.process({ command }))", nestedCalls: [] })).giantLines, 1);
});

const listing = (files: number, perFile: number) => Array.from({ length: files }, (_, f) =>
  Array.from({ length: perFile }, (_, i) => `src/module-${f}/index.ts:${i + 10}:  const error${i} = lookup("key-${i}");`)).flat().join("\n");

test("a rejected code-search listing gets a bounded per-file preview without the reader LLM", async t => {
  const { run, calls } = await harness(t);
  const text = `[exit 0]\n${listing(30, 40)}\ngrep: secret: Permission denied`;
  assert.ok(text.length > 48_000);
  for (const input of [
    { hint: "rg -n 'const error' src" }, { hint: "export A=1; cd app && git grep -n error | sort" }, { hint: "find src -name '*.ts' | xargs grep -n error" },
    { toolName: "codemode", hint: `const r = await tools.process({ command: "grep -rn error src" }); text(r)` },
    { toolName: "codemode", hint: "text(await run(cmd))", nestedCalls: [{ name: "process", action: "run", command: "grep -rn error src" }] },
  ]) {
    const out = await run({ text, ...input });
    assert.deepEqual([out.strategy, out.reason, out.adequacy], ["spill", "search-listing", 0.1], input.hint);
    assert.ok(out.text.length < 12_300, `${out.text.length} chars`);
    assert.match(out.text, /^\[exit 0\]\ngrep: secret: Permission denied\n\[code search: 1200 matches in 30 files, grouped by file\]\n/u);
    for (let f = 0; f < 30; f++) assert.ok(out.text.includes(`src/module-${f}/index.ts (40)\n  10:  const error0 = lookup("key-0");`), `file ${f}`);
    assert.match(out.text, / {2}… \d+ more\n/u);
    assert.equal(await readFile(out.spillPath!, "utf8"), text);
  }
  assert.equal(calls.escalate, 0);
  // Too many files to show any match: names and counts, still bounded.
  const wide = await run({ text: listing(1_500, 1), hint: "rg -n error" });
  assert.ok(wide.text.length < 12_300);
  assert.match(wide.text, /src\/module-0\/index\.ts \(1\)\nsrc\/module-1\/index\.ts \(1\)\n[^]*\n… \d+ more files\n/u);
});

test("anything but a pure, large code-search listing still escalates", async t => {
  const { run, calls } = await harness(t);
  const hits = listing(20, 40);
  const cases: [string, string][] = [
    ["npm test; rg -n error src", hits], ["./run.sh", hits], ["./build.sh | grep -n error", hits],
    ["rg -n x src", `${hits}\nFAIL tests/tax.test.ts`],
    ["rg -n x src", `${hits}\n    at compute (src/tax.ts:142:11)`],
    ["rg -n x src; ./show-diff", `${hits}\ndiff --git a/a.ts b/a.ts\n@@ -1 +1 @@\n-old\n+new`],
    ["rg -nH TODO main.go; go tool compile main.go", `${hits}\nmain.go:101:8: undefined: MissingSymbol`],
    ["rg -n x src; ./compile", `${hits}\nsrc/tax.c:12:3: error: expected ';'`],
    ["rg -n x src; ./lint", `${hits}\nsrc/tax.py:1:1: F401 'os' imported but unused`],
    ["grep -n x out/*", `${hits}\nout/report.txt:9:FAILED tests/test_tax.py::test_rate`],
    ["grep -n x logs/*", `${hits}\nlogs/server.log:9:connection refused`],
  ];
  for (const [hint, text] of cases) {
    const before = calls.escalate;
    const out = await run({ text, hint });
    assert.equal(out.strategy, "escalated", `${hint}\n${text.slice(hits.length)}`);
    assert.equal(calls.escalate, before + 1);
  }
  for (const other of [{ name: "process", command: "go tool compile main.go" }, { name: "process", action: "poll" }, { name: "lookup" }]) {
    const nestedCalls = [{ name: "process", command: "rg -n x src" }, other];
    assert.equal((await run({ text: hits, toolName: "codemode", hint: "text(await run())", nestedCalls })).strategy, "escalated", JSON.stringify(other));
  }
  assert.equal((await run({ text: hits, hint: "rg -n x src", focus: "Which callers ignore the result?" })).strategy, "escalated");
  const small = listing(4, 60);
  assert.ok(small.length > 12_000 && small.length < 16_000);
  assert.deepEqual(await run({ text: small, hint: "rg -n x src" }, { searchListingMinChars: 16_000 }).then(out => [out.strategy, out.text]), ["passthrough", small]);
});

test("every escalation attempt records how it ended", async t => {
  const text = Array.from({ length: 700 }, (_, i) => `row ${i}: ${"r".repeat(50)}`).join("\n");
  const outcome = async (escalate: ShieldRunner["escalate"], signal?: AbortSignal) => {
    const { run } = await harness(t, { escalate });
    const out = await run({ text, hint: "./job", signal });
    assert.ok(Number.isInteger(out.escalatedDurationMs));
    return [out.strategy, out.escalationOutcome, out.escalationError];
  };
  assert.deepEqual(await outcome(async () => ({ text: "short", model: "terra" })), ["escalated", "ok", undefined]);
  assert.deepEqual(await outcome(async () => ({ text: " ", model: "terra" })), ["passthrough", "rejected", "empty summary"]);
  const [, rejected, why] = await outcome(async () => ({ text, model: "terra" }));
  assert.deepEqual([rejected, /^summary too long/u.test(String(why))], ["rejected", true]);
  assert.deepEqual(await outcome(async () => { throw new Error("bad key sk-abcdefghijklmnopqrstuvwxyz123456\nstack"); }),
    ["passthrough", "error", `bad key ${"*".repeat(35)}`]);
  const user = new AbortController();
  assert.deepEqual((await outcome(async () => { user.abort(); throw new Error("cancelled"); }, user.signal))[1], "aborted");

  // Through the real client: an HTTP failure and the configured escalation deadline, on the shield's log line and result details.
  for (const [mode, expected, error] of [["http", "http_error", /^HTTP 503$/u], ["slow", "timeout", /timed out/u]] as const) {
    const server = createServer(async (req, res) => {
      let body = "";
      for await (const chunk of req) body += chunk;
      const { model } = JSON.parse(body);
      const json = (status: number, body: unknown) => res.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
      if (req.url!.endsWith("/extractions")) json(200, { model, answers: { excerpts: { type: "list", value: ["row 1"], spans: [[0, 5]], confidences: [0.9] } } });
      else if (req.url!.endsWith("/decisions")) json(200, { model, answers: { adequate: { type: "noul", noul: 0.1 } } });
      else if (mode === "http") json(503, {});
      else { await delay(400); res.destroy(); }
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    t.after(() => { server.closeAllConnections(); server.close(); });
    const { port } = server.address() as { port: number };
    const config = { endpoint: `http://127.0.0.1:${port}/v1/decisions`, apiKey: "k", escalation: { timeoutMs: 100 }, shield: { fallbackSpillChars: 20_000 } };
    const { stateDir } = await harness(t);
    const direct = await createOutputShield(config)({ stateDir, sessionId: "s", toolName: "process", hint: "./job", text });
    assert.equal(direct.escalationOutcome, expected);
    assert.match(direct.escalationError!, error);

    const logged: Record<string, unknown>[] = [];
    let transform: any;
    await plugin.register({
      host: { pluginConfig: config, stateDir, logger: { debug: assert.fail, warn: (_: string, meta: Record<string, unknown>) => { logged.push(meta); } } },
      registerTool() {}, registerService() {}, registerToolResultTransform(fn: unknown) { transform = fn; return () => {}; },
    } as any);
    const result = await transform({ toolName: "process", params: { action: "run", command: "./job" }, ctx: { sessionId: "s" },
      result: { content: [{ type: "text", text }] } });
    assert.deepEqual([result.details.shieldStrategy, result.details.escalationOutcome], ["spill", expected]);
    assert.equal(logged[0]!.escalationOutcome, expected);
    assert.match(String(logged[0]!.escalationError), error);
  }
});

test("wc counts rather than reads, and dune exec runs a program", async t => {
  const { run } = await harness(t, { async adequacy() { return 0.9; } });
  const text = Array.from({ length: 400 }, (_, i) => `row ${i}: ${"r".repeat(50)}`).join("\n");
  assert.equal((await run({ text, hint: "cat a.ts | wc -l" })).strategy, "d1");
  assert.equal((await run({ text, hint: "cat a.ts | wc -l; cat b.ts" })).reason, "read-intent");
  const config = resolveOutputShieldConfig({});
  assert.equal(hasLogIntent(config, { toolName: "process", hint: "dune exec ./main.exe" }), true);
  assert.equal(hasLogIntent(config, { toolName: "process", hint: "dune fmt" }), false);
});

test("codemode is also judged by the process calls it really made, however its helpers hid them", async t => {
  const { run } = await harness(t, { async adequacy() { return 0.9; } });
  const hint = "const run = c => tools.process({ command: c }); text(await run(cmds[0]))";
  const ran = (...params: { action?: string; command?: string }[]) => ({ toolName: "codemode", hint, nestedCalls: params.map(p => ({ name: "process", ...p })) });
  const config = resolveOutputShieldConfig({});
  assert.equal(hasLogIntent(config, ran()), false);
  assert.equal(hasLogIntent(config, ran({ action: "run", command: "ls" })), false);
  assert.equal(hasLogIntent(config, ran({ command: "ls" }, { command: "cd web && npm test" })), true);
  for (const action of ["poll", "log", "wait"]) assert.equal(hasLogIntent(config, ran({ action })), true, action);
  const custom = resolveOutputShieldConfig({ runnerPattern: "^special-check" });
  assert.equal(hasLogIntent(custom, ran({ command: "special-check --all" })), true);
  assert.equal(hasLogIntent(custom, ran({ command: "npm test" })), false);

  const text = Array.from({ length: 400 }, (_, i) => `row ${i}: ${"r".repeat(50)}`).join("\n");
  assert.equal((await run({ text, ...ran({ command: "cat a.ts" }) })).reason, "read-intent");
  assert.equal((await run({ text, ...ran({ command: "cat a.ts" }, { command: "npm test" }) })).strategy, "d1", "a runner vetoes the read");
});

test("the calls a codemode script made decide whether it only read, never one read among them", async t => {
  const { run } = await harness(t, { async adequacy() { return 0.9; } });
  const text = Array.from({ length: 400 }, (_, i) => `row ${i}: ${"r".repeat(50)}`).join("\n");
  const reason = async (hint: string, nestedCalls: ShieldInput["nestedCalls"], config: Partial<OutputShieldConfig> = {}) => {
    const out = await run({ text, toolName: "codemode", hint, nestedCalls }, config);
    return out.reason ?? out.strategy;
  };
  const evaluated = "eval(load('ssh')); text(await ssh('box'))";
  const read = { name: "read_file" };
  const cat = { name: "process", action: "run", command: "cd app; cat a.ts" };
  const job = { name: "process", action: "run", command: "ssh box ./report" };
  for (const calls of [undefined, [], [job], [read, job], [cat, job], [read, { name: "lookup" }]]) {
    assert.equal(await reason(evaluated, calls), "d1", JSON.stringify(calls));
  }
  for (const calls of [[read], [cat], [read, cat, { name: "process", command: "mkdir -p out" }]]) {
    assert.equal(await reason(evaluated, calls), "read-intent", JSON.stringify(calls));
  }
  // The source shows only the read; the job ran through a helper.
  assert.equal(await reason("text(await tools.read_file({ path })); text(await job())", [read, job]), "d1");
  assert.equal(await reason("text(load('ids')); await tools.read_file({ path }); await job()", [read, job], { readIntentPattern: "^cat" }), "d1");
});

test("a rejected listing over thresholdChars gets the local preview, with leading date and pwd lines kept", async t => {
  const { run, calls } = await harness(t);
  const hits = listing(6, 50);
  assert.ok(hits.length > 12_000 && hits.length < 24_000);
  for (const [hint, head] of [
    ["date -u; rg -n error src", "Sat Dec 26 09:30:00 UTC 2026\n"], ["date; rg -n error src", "Sat 26 Dec 2026 09:30:00 GMT\n"],
    ["date -Iseconds && pwd && rg -n error src", "2026-12-26T09:30:00+00:00\n/srv/app\n"], ["date +%s; rg -n error src", "1798277400\n"],
  ] as const) {
    const out = await run({ text: head + hits, hint });
    assert.deepEqual([out.reason, out.text.startsWith(`${head}[code search: 300 matches in 6 files`)], ["search-listing", true], hint);
    assert.equal(await readFile(out.spillPath!, "utf8"), head + hits);
  }
  assert.equal(calls.escalate, 0);
  assert.equal((await run({ text: listing(1, 60), hint: "rg -n error src" }, { thresholdChars: 1_000, searchListingMinChars: 0 })).reason, "search-listing");
});

test("a request d1 cannot fit skips it for escalation, counting the text, the excerpt, and the call", async t => {
  let extracted = 0, checked = 0;
  const { run, calls } = await harness(t, {
    async extract(text) { extracted++; return [[0, Math.floor(text.length * 0.6)]]; },
    async adequacy() { checked++; return 0.9; },
  });
  const rows = (count: number) => Array.from({ length: count }, (_, i) => `row ${i}: ${"r".repeat(50)}`).join("\n");
  const outcome = async (text: string, config: Partial<OutputShieldConfig> = {}, hint = "./job") => {
    extracted = checked = calls.escalate = 0;
    const out = await run({ text, hint }, config);
    return [out.strategy, out.reason, extracted, checked, calls.escalate];
  };
  assert.ok(rows(1_600).length > 90_000 && rows(1_200).length < 90_000);
  assert.deepEqual(await outcome(rows(1_600)), ["escalated", "d1-input-limit", 0, 0, 1]);
  // The text fits alone, but not next to its excerpt.
  assert.deepEqual(await outcome(rows(1_200)), ["escalated", "d1-input-limit", 1, 0, 1]);
  assert.deepEqual(await outcome(rows(1_600), { d1MaxInputChars: 0 }), ["d1", undefined, 1, 1, 0]);
  assert.deepEqual(await outcome(rows(400), { d1MaxInputChars: 25_000, maxQueryChars: 0 }, `./job ${"a".repeat(5_000)}`), ["escalated", "d1-input-limit", 0, 0, 1]);
  assert.deepEqual(await outcome(rows(1_600), { escalateOn: ["low-adequacy"] }), ["spill", "d1-input-limit", 0, 0, 0]);
});

test("a timed-out escalation of a large output falls back to head + tail even after d1 itself failed", async t => {
  const failWith = (name: string) => async (): Promise<never> => { throw new DOMException("late", name); };
  const text = Array.from({ length: 900 }, (_, i) => `row ${i}: ${"r".repeat(50)}`).join("\n");
  for (const [escalation, bound, strategy] of [
    ["TimeoutError", text.length, "spill"], ["TimeoutError", text.length + 1, "passthrough"], ["TimeoutError", 0, "passthrough"], ["NetworkError", text.length, "passthrough"],
  ] as const) {
    const { run } = await harness(t, { extract: failWith("NetworkError"), escalate: failWith(escalation) });
    const out = await run({ text, hint: "./job" }, { fallbackSpillChars: bound });
    assert.deepEqual([out.strategy, out.reason], [strategy, "error"], `${escalation} ${bound}`);
    if (strategy === "spill") assert.equal(await readFile(out.spillPath!, "utf8"), text);
  }
});

test("the escalation request bounds its answer and never asks for whole files or listings back", async t => {
  const sent: any[] = [];
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    if (req.url!.endsWith("/responses")) sent.push(JSON.parse(body));
    res.writeHead(503).end("{}");
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const { stateDir } = await harness(t);
  const text = Array.from({ length: 700 }, (_, i) => `row ${i}: ${"r".repeat(50)}`).join("\n");
  await createOutputShield({ endpoint: `http://127.0.0.1:${(server.address() as { port: number }).port}/v1/decisions`, apiKey: "k",
    escalation: { maxOutputTokens: 1_234 } })({ stateDir, sessionId: "s", toolName: "process", hint: "./job", text });
  assert.equal(sent[0].max_output_tokens, 1_234);
  assert.match(JSON.stringify(sent[0]), /never copy whole files, diffs, or search listings/u);
});

/** A runner that counts its calls and would pass every output it is asked about. */
function counting() {
  const calls = { extract: 0, adequacy: 0, reasons: [] as string[] };
  return { calls, runner: {
    async extract() { calls.extract++; return [[0, 5]] as const; },
    async adequacy() { calls.adequacy++; return 0.9; },
    async escalate(_, { reason }) { calls.reasons.push(reason); return { text: "distilled", model: "terra" }; },
  } satisfies ShieldRunner };
}
const rowsOf = (count: number, row = "row") => Array.from({ length: count }, (_, i) => `${row} ${i}: ${"r".repeat(50)}`).join("\n");

test("anchors that alone reach maxExtractedRatio skip d1; just under it, or with the ratio off, d1 still runs", async t => {
  const { calls, runner } = counting();
  const { run } = await harness(t, runner);
  const noisy = rowsOf(400, "warning: row");
  const out = await run({ text: noisy, hint: "./job" });
  assert.deepEqual([out.strategy, out.reason, out.preflightSkipped], ["escalated", "max-ratio", true]);
  assert.deepEqual(calls, { extract: 0, adequacy: 0, reasons: ["max-ratio"] });
  assert.equal(out.mandatoryChars, noisy.length);
  assert.equal(await readFile(out.spillPath!, "utf8"), noisy);
  assert.equal((await run({ text: noisy, hint: "./job" }, { maxExtractedRatio: 0 })).strategy, "d1");
  assert.equal(calls.extract, 1);

  // Every 9th line anchors 7 of each 9: under 0.85, so only extraction can tell.
  const sparse = Array.from({ length: 450 }, (_, i) => `${i % 9 ? "row" : "error"} ${i}: ${"r".repeat(50)}`).join("\n");
  const near = await run({ text: sparse, hint: "./job" });
  assert.deepEqual([near.strategy, near.preflightSkipped, calls.extract], ["d1", undefined, 2]);
  assert.ok(near.mandatoryChars! > sparse.length * 0.75 && near.mandatoryChars! < near.text.length);
});

test("anchors that cannot fit next to the text in one d1 request skip extraction for escalation", async t => {
  const { calls, runner } = counting();
  const { run } = await harness(t, runner);
  const text = Array.from({ length: 900 }, (_, i) => `${i < 450 ? "error" : "row"} ${i}: ${"r".repeat(50)}`).join("\n");
  assert.ok(text.length < 70_000);
  const out = await run({ text, hint: "./job" }, { d1MaxInputChars: 70_000 });
  assert.deepEqual([out.strategy, out.reason, out.preflightSkipped], ["escalated", "d1-input-limit", true]);
  assert.deepEqual(calls, { extract: 0, adequacy: 0, reasons: ["d1-input-limit"] });
  assert.equal((await run({ text, hint: "./job" }, { d1MaxInputChars: 0 })).strategy, "d1");
  assert.equal(calls.extract, 1);
});

test("directEscalateTools skips d1 for its tools from directEscalateMinChars on, after the local fast paths", async t => {
  const { calls, runner } = counting();
  const { run } = await harness(t, runner);
  const config = { directEscalateTools: ["codemode"] };
  const outcome = async (input: Partial<ShieldInput> & { text: string }, overrides: Partial<OutputShieldConfig> = config) => {
    Object.assign(calls, { extract: 0, adequacy: 0, reasons: [] });
    const out = await run({ toolName: "codemode", hint: "text(await tools.process({ command: './job' }))", ...input }, overrides);
    return [out.strategy, out.reason, calls.extract + calls.adequacy, calls.reasons.length];
  };
  const large = rowsOf(400);
  const small = rowsOf(230);
  assert.ok(large.length > 16_000 && small.length > 12_000 && small.length < 16_000);
  assert.deepEqual(await outcome({ text: large }), ["escalated", "direct-escalate", 0, 1]);
  assert.match((await run({ text: large, toolName: "codemode" }, config)).text, /escalated to terra directly\]$/u);
  assert.deepEqual(await outcome({ text: small }), ["d1", undefined, 2, 0], "defaults to escalateMinChars");
  assert.deepEqual(await outcome({ text: small }, { ...config, directEscalateMinChars: 0 }), ["escalated", "direct-escalate", 0, 1]);
  assert.deepEqual(await outcome({ text: large, toolName: "process", hint: "./job" }), ["d1", undefined, 2, 0]);
  assert.deepEqual(await outcome({ text: large }, {}), ["d1", undefined, 2, 0], "opt-in");
  assert.deepEqual(await outcome({ text: large, hint: "text(await tools.read_file({ path }))" }), ["passthrough", "read-intent", 0, 0]);
  assert.deepEqual(await outcome({ text: listing(6, 80), hint: `text(await tools.process({ command: "rg -n error src" }))` }), ["spill", "search-listing", 0, 0]);

  // Fail open: raw below fallbackSpillChars, a local excerpt from it on; without a reader LLM, d1 as before.
  Object.assign(calls, { extract: 0, adequacy: 0 });
  const { stateDir, run: offline } = await harness(t, { ...runner, async escalate() { throw new Error("offline"); } });
  for (const [fallbackSpillChars, strategy] of [[48_000, "passthrough"], [20_000, "spill"]] as const) {
    const out = await offline({ text: large, toolName: "codemode" }, { ...config, fallbackSpillChars });
    assert.deepEqual([out.strategy, out.reason, calls.extract], [strategy, "direct-escalate", 0]);
  }
  const { escalate: _, ...d1Only } = runner;
  assert.equal((await shieldToolOutput({ stateDir, sessionId: "s", toolName: "codemode", text: large }, config, d1Only)).strategy, "d1");
});

test("telemetry separates the two d1 calls and counts returned and located spans, on the result and the log line", async t => {
  const text = rowsOf(400);
  const { run } = await harness(t, {
    async extract() { await delay(30); return { spans: [[0, 5], [70, 75], [-1, 4]], returned: 5 }; },
    async adequacy() { await delay(60); return 0.9; },
  });
  const out = await run({ text, hint: "./job" }, { anchorTailLines: 1, contextLines: 0 });
  assert.deepEqual([out.strategy, out.returnedSpans, out.reconciledSpans, out.preflightSkipped], ["d1", 5, 2, undefined]);
  assert.equal(out.mandatoryChars, text.length - text.lastIndexOf("\n") - 1, "only the tail line is mandatory");
  assert.ok(out.extractDurationMs! >= 25 && out.adequacyDurationMs! >= 55 && out.durationMs! >= out.extractDurationMs! + out.adequacyDurationMs! - 2);

  const stalled = await harness(t, { extract: (_text, _context, signal) => new Promise((_, reject) => { signal.addEventListener("abort", () => reject(signal.reason)); }) });
  const timedOut = await stalled.run({ text, hint: "./job" }, { timeoutMs: 40 });
  assert.equal(timedOut.reason, "timeout");
  assert.ok(timedOut.extractDurationMs! >= 35);
  assert.equal(timedOut.adequacyDurationMs, undefined);

  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    const { model } = JSON.parse(body);
    res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ model, answers: req.url!.endsWith("/extractions")
      ? { excerpts: { type: "list", value: ["row 1:", "never printed"], spans: [[0, 6], [0, 13]], confidences: [0.9, 0.9] } }
      : { adequate: { type: "noul", noul: 0.9 } } }));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const { port } = server.address() as { port: number };
  const logged: Record<string, unknown>[] = [];
  let transform: any;
  await plugin.register({
    host: { pluginConfig: { endpoint: `http://127.0.0.1:${port}/v1/decisions`, apiKey: "k" }, stateDir: stalled.stateDir,
      logger: { warn: assert.fail, info: (_: string, meta: Record<string, unknown>) => { logged.push(meta); } } },
    registerTool() {}, registerService() {}, registerToolResultTransform(fn: unknown) { transform = fn; return () => {}; },
  } as any);
  await transform({ toolName: "process", params: { action: "run", command: "./job" }, ctx: { sessionId: "s" }, result: { content: [{ type: "text", text }] } });
  const { returnedSpans, reconciledSpans, mandatoryChars, extractDurationMs, adequacyDurationMs } = logged[0]!;
  assert.deepEqual([returnedSpans, reconciledSpans], [2, 1], "a passage that is not in the output is not located");
  for (const value of [mandatoryChars, extractDurationMs, adequacyDurationMs]) assert.equal(typeof value, "number");
  assert.doesNotMatch(JSON.stringify(logged), /rrrr|never printed/);
});
