import assert from "node:assert/strict";
import { link, mkdir, mkdtemp, readFile, readdir, rm, stat, symlink, utimes, writeFile } from "node:fs/promises";
import os from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import type { ToolCallContext } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { createBuiltinTools, ProcessManager } from "../src/tools/builtins.ts";
import { appendProcessOutput, closeProcessOutput, type ProcessOutput } from "../src/tools/shell.ts";
import { ToolRegistry } from "../src/tools/registry.ts";

async function fixture(t: TestContext) {
  const workspace = await mkdtemp(join(os.tmpdir(), "ooda-builtins-"));
  t.after(() => rm(workspace, { recursive: true, force: true }));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace, stateDir: join(workspace, "state"), skillsDirs: [join(workspace, "skills")] });
  const registry = new ToolRegistry(cfg);
  registry.registerMany(createBuiltinTools(cfg, new ProcessManager()));
  const context: ToolCallContext = {
    agentId: cfg.agent.id, sessionId: "session", sessionKey: "cli:session", conversationId: "conversation",
    runId: "run", lane: "cli", principal: { medium: "cli", chatType: "internal" }, workspace,
  };
  return { workspace, cfg, call: (name: string, params: Record<string, unknown>) => registry.execute(name, params, context) };
}

test("write_file creates parent directories and publishes literal UTF-8 by replacing the file", async (t) => {
  const { workspace, call } = await fixture(t);
  const path = "nested/site/index.html";
  const target = join(workspace, path);
  const content = '<script>const template = `hello ${name}`;</script>\r\n<p>☃ & "$&"</p>\r\n';
  const written = await call("write_file", { path, content });
  assert.deepEqual(written.structuredContent, { ok: true, path: target, bytes: Buffer.byteLength(content), lines: 2, overwrote: false });
  assert.deepEqual(await readFile(target), Buffer.from(content));

  // A hard link still points at the old inode after an atomic replacement.
  const old = join(workspace, "old.html");
  await link(target, old);
  assert.deepEqual((await call("write_file", { path: target, content: "" })).structuredContent,
    { ok: true, path: target, bytes: 0, lines: 0, overwrote: true });
  assert.equal(await readFile(target, "utf8"), "");
  assert.equal(await readFile(old, "utf8"), content);
  assert.deepEqual(await readdir(join(workspace, "nested/site")), ["index.html"]);

  const denied = await call("write_file", { path: "missing/file", content, createDirs: false });
  assert.equal(denied.isError, true);
  const error = denied.content[0];
  assert.equal(error?.type, "text");
  assert.ok(error.text.includes(join(workspace, "missing/file")), error.text);
  await assert.rejects(readdir(join(workspace, "missing")), { code: "ENOENT" });
});

test("write_file and edit_file resolve ~/ against HOME outside the workspace", async (t) => {
  const home = await mkdtemp(join(os.tmpdir(), "ooda-builtins-home-"));
  t.mock.method(os, "homedir", () => home);
  t.after(() => rm(home, { recursive: true, force: true }));
  const { call } = await fixture(t);

  await t.test("write_file", async () => {
    const target = join(home, "project/new.txt");
    const result = await call("write_file", { path: "~/project/new.txt", content: "new" });
    assert.equal(result.structuredContent?.path, target);
    assert.equal(await readFile(target, "utf8"), "new");
  });

  await t.test("edit_file", async () => {
    const target = join(home, "existing.txt");
    await writeFile(target, "before");
    const result = await call("edit_file", { path: "~/existing.txt", oldText: "before", newText: "after" });
    assert.equal(result.structuredContent?.path, target, JSON.stringify(result.content));
    assert.equal(await readFile(target, "utf8"), "after");
  });
});

test("edit_file matches and replaces text literally without changing an ambiguous or missing match", async (t) => {
  const { workspace, call } = await fixture(t);
  const path = "page.txt";
  const target = join(workspace, path);
  const original = "☃\r\n[a]\r\n[a]\r\nunique";
  await writeFile(target, original);
  const edit = (oldText: string, newText: string, replaceAll?: boolean) =>
    call("edit_file", { path, oldText, newText, ...(replaceAll !== undefined && { replaceAll }) });
  for (const [oldText, error] of [["", /empty/i], ["not present", /not found/i], ["[a]", /multiple/i]] as const) {
    const refused = await edit(oldText, "new");
    assert.equal(refused.isError, true);
    assert.match(JSON.stringify(refused.content), error);
    assert.equal(await readFile(target, "utf8"), original);
  }
  const missing = await call("edit_file", { path: "missing.txt", oldText: "x", newText: "y" });
  assert.equal(missing.isError, true);
  assert.match(JSON.stringify(missing.content), /does not exist/i);

  const old = join(workspace, "old.txt");
  await link(target, old);
  assert.deepEqual((await edit("unique", "")).structuredContent,
    { ok: true, path: target, replacements: 1, editsApplied: 1, bytes: Buffer.byteLength("☃\r\n[a]\r\n[a]\r\n") });
  assert.equal(await readFile(old, "utf8"), original);
  const next = "☃\r\n$&\r\n$&\r\n";
  assert.deepEqual((await edit("[a]", "$&", true)).structuredContent,
    { ok: true, path: target, replacements: 2, editsApplied: 1, bytes: Buffer.byteLength(next) });
  assert.equal(await readFile(target, "utf8"), next);
});

test("edit_file applies multi-hunk edits atomically and rejects missing, overlapping, or invalid batch inputs", async (t) => {
  const { workspace, call } = await fixture(t);
  const path = "batch.txt";
  const target = join(workspace, path);
  const original = "header: v1\nfoo\nbar\ntag\ntag\nabcd\n";
  await writeFile(target, original);

  // Validation errors (empty edits, both forms, neither form, missing newText, empty edit oldText).
  for (const [args, pattern] of [
    [{ path, edits: [] }, /edits must not be empty/i],
    [{ path, oldText: "foo", newText: "FOO", edits: [{ oldText: "bar", newText: "BAR" }] }, /not both/i],
    [{ path }, /oldText.*edits/i],
    [{ path, oldText: "foo" }, /oldText and newText are required/i],
    [{ path, edits: [{ oldText: "", newText: "x" }] }, /edits\[0\]\.oldText must not be empty/i],
    // Strict tool-calling defaults: all-empty is still a clear error; non-empty text plus non-empty edits is ambiguous.
    [{ path, oldText: "", newText: "", replaceAll: false, edits: [] }, /oldText must not be empty/i],
    [{ path, oldText: "foo", newText: "", edits: [{ oldText: "bar", newText: "BAR" }] }, /not both/i],
  ] as const) {
    const res = await call("edit_file", args as Record<string, unknown>);
    assert.equal(res.isError, true, JSON.stringify(args));
    assert.match(JSON.stringify(res.content), pattern);
    assert.equal(await readFile(target, "utf8"), original);
  }

  // Missing targets report all failures and leave the file untouched.
  const missing = await call("edit_file", {
    path,
    edits: [
      { oldText: "foo", newText: "FOO" },
      { oldText: "absent-1", newText: "x" },
      { oldText: "tag", newText: "ambiguous" },
      { oldText: "absent-2", newText: "y" },
    ],
  });
  assert.equal(missing.isError, true);
  const missingText = (missing.content[0] as { text: string }).text;
  assert.match(missingText, /edits\[1\]\.oldText not found/);
  assert.match(missingText, /edits\[2\]\.oldText matches multiple times/);
  assert.match(missingText, /edits\[3\]\.oldText not found/);
  assert.equal(await readFile(target, "utf8"), original);

  // Overlapping targets (including identical targets) fail atomically without modifying disk.
  const overlap = await call("edit_file", {
    path,
    edits: [
      { oldText: "abc", newText: "ABC" },
      { oldText: "bcd", newText: "BCD" },
    ],
  });
  assert.equal(overlap.isError, true);
  assert.match((overlap.content[0] as { text: string }).text, /overlap/i);
  assert.equal(await readFile(target, "utf8"), original);

  // Valid multi-hunk batch: non-overlapping against original (including adjacent hunks, replaceAll, and literal $&).
  // Edit 0 turns "foo" -> "bar" while Edit 1 replaces original "bar" -> "baz"; no chaining into Edit 0's output.
  const applied = await call("edit_file", {
    path,
    edits: [
      { oldText: "foo", newText: "bar" },
      { oldText: "bar", newText: "baz" },
      { oldText: "tag", newText: "$&", replaceAll: true },
      { oldText: "ab", newText: "AB" },
      { oldText: "cd", newText: "CD" },
    ],
  });
  assert.equal(applied.isError, undefined, JSON.stringify(applied.content));
  const expected = "header: v1\nbar\nbaz\n$&\n$&\nABCD\n";
  assert.deepEqual(applied.structuredContent, {
    ok: true,
    path: target,
    replacements: 6,
    editsApplied: 5,
    bytes: Buffer.byteLength(expected),
  });
  assert.equal(await readFile(target, "utf8"), expected);
});

test("edit_file accepts OpenAI strict tool-call shapes that fill omitted params with empty defaults", async (t) => {
  const { workspace, call } = await fixture(t);
  const path = "strict.txt";
  const target = join(workspace, path);
  await writeFile(target, "one\ntwo\nthree\n");

  const multi = await call("edit_file", { path, oldText: "", newText: "", replaceAll: false,
    edits: [{ oldText: "one", newText: "ONE" }, { oldText: "three", newText: "THREE" }] });
  assert.equal(multi.isError, undefined, JSON.stringify(multi.content));
  assert.equal(await readFile(target, "utf8"), "ONE\ntwo\nTHREE\n");

  const single = await call("edit_file", { path, oldText: "two", newText: "TWO", replaceAll: false, edits: [] });
  assert.equal(single.isError, undefined, JSON.stringify(single.content));
  assert.equal(await readFile(target, "utf8"), "ONE\nTWO\nTHREE\n");
});

test("parallel edit_file calls retain every edit through canonical path aliases", async (t) => {
  const { workspace, call } = await fixture(t);
  const dir = join(workspace, "original");
  const target = join(dir, "page.txt");
  await mkdir(dir);
  await symlink(dir, join(workspace, "alias"), "dir");
  await symlink(target, join(workspace, "link.txt"), "file");
  const originals = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta"];
  await writeFile(target, originals.join("\n"));

  const aliases = [target, "alias/page.txt", "link.txt"];
  const edits = await Promise.all(originals.map((oldText, i) => call("edit_file", {
    path: aliases[i % aliases.length], oldText, newText: oldText.toUpperCase(),
  })));
  for (const edit of edits) assert.equal(edit.structuredContent?.replacements, 1, JSON.stringify(edit.content));
  assert.equal(await readFile(target, "utf8"), "ALPHA\nBETA\nGAMMA\nDELTA\nEPSILON\nZETA");
});

test("edit_file rejects invalid UTF-8 and identifies the file", async (t) => {
  const { workspace, call } = await fixture(t);
  const target = join(workspace, "invalid.txt");
  const bytes = Buffer.from([0x61, 0xff, 0x62]);
  await writeFile(target, bytes);

  const result = await call("edit_file", { path: "invalid.txt", oldText: "a", newText: "c" });
  assert.equal(result.isError, true);
  const error = result.content[0];
  assert.equal(error?.type, "text");
  assert.ok(error.text.includes(target), error.text);
  assert.match(error.text, /UTF-8/i);
  assert.deepEqual(await readFile(target), bytes);
});

test("web_fetch privately downloads NUL-free invalid UTF-8 without a content type", async (t) => {
  const { workspace, call } = await fixture(t);
  const bytes = Uint8Array.of(0xff, 0xfe, 0xfd);
  t.mock.method(globalThis, "fetch", async () => new Response(bytes));

  const result = await call("web_fetch", { url: "https://example.test/download" });
  const summary = result.structuredContent;
  assert.equal(summary?.ok, true);
  assert.equal(summary.contentType, "");
  assert.equal(summary.binary, true);
  assert.equal(summary.text, undefined);
  assert.equal(summary.bytes, bytes.length);
  assert.match(String(summary.hint), /\bprocess\b/);
  const savedPath = summary.savedPath;
  assert.ok(typeof savedPath === "string");
  assert.equal(dirname(savedPath), join(workspace, "state/downloads"));
  assert.deepEqual(await readFile(savedPath), Buffer.from(bytes));
  assert.equal((await stat(savedPath)).mode & 0o777, 0o600);
});

test("skills_search narrows exact names without treating SKILL.md as a skill name", async (t) => {
  const { workspace, call } = await fixture(t);
  for (const [folder, name, description] of [
    ["browser-read", "read-web", "Read sites"],
    ["browser-write", "browser-write", "Write in the browser"],
    ["read-docs", "read-docs", "Read documentation"],
  ]) {
    const dir = join(workspace, "skills", folder);
    await mkdir(dir, { recursive: true });
    await writeFile(join(dir, "SKILL.md"), `---\nname: ${name}\ndescription: ${description}\n---\nUse this skill for ${description}.\n`);
  }
  const file = join(workspace, "skills/browser-read/SKILL.md");
  const updatedAt = "2025-07-01T12:00:00.000Z";
  const date = new Date(updatedAt);
  await utimes(file, date, date);
  for (const query of ["browser-read", "  BROWSER-READ  ", "read-web", "sites"]) {
    const result = await call("skills_search", { query });
    const item = result.content[0];
    assert.equal(item?.type, "text");
    assert.deepEqual(JSON.parse(item.text), [{ name: "browser-read", file, description: "Read sites", updatedAt }]);
  }
  const ranked = (await call("skills_search", { query: "skill" })).content[0];
  assert.equal(ranked?.type, "text");
  assert.deepEqual((JSON.parse(ranked.text) as { name: string }[]).map(({ name }) => name).sort(),
    ["browser-read", "browser-write", "read-docs"]);
});

test("process run honors tools.childEnvStrip: the default strips CODEX_LB_API_KEY, [] passes it through", async (t) => {
  const saved = process.env.CODEX_LB_API_KEY;
  t.after(() => { saved === undefined ? delete process.env.CODEX_LB_API_KEY : process.env.CODEX_LB_API_KEY = saved; });
  process.env.CODEX_LB_API_KEY = "sk-codex-lb";
  const { cfg, call } = await fixture(t);
  const echo = async () => String((await call("process", { action: "run", command: "echo \"key=$CODEX_LB_API_KEY\"" })).structuredContent?.output);
  assert.deepEqual(cfg.tools.childEnvStrip, ["CODEX_LB_API_KEY", "OODA_DECISIONS_API_KEY", "DECISION_MODEL_API_KEY"]);
  assert.equal((await echo()).trim(), "key=");
  cfg.tools.childEnvStrip = [];
  assert.equal((await echo()).trim(), "key=sk-codex-lb");
});

test("process keeps inherited PATH entries a login profile resets, without changing the command's shell", { skip: process.platform === "win32" }, async (t) => {
  const { workspace, call } = await fixture(t);
  const inherited = join(workspace, "tool chain*");
  const profiled = join(workspace, "profile bin");
  for (const [dir, tools] of [[inherited, ["only-inherited", "both"]], [profiled, ["both"]]] as const) {
    await mkdir(dir);
    for (const tool of tools) await writeFile(join(dir, tool), `#!/bin/sh\necho "${dir}"\n`, { mode: 0o755 });
  }
  await writeFile(join(workspace, ".bash_profile"), `export PATH="${profiled}:/usr/bin:/bin"\nfrom_profile() { echo profile-function; }\n`);
  const saved = { HOME: process.env.HOME, PATH: process.env.PATH };
  t.after(() => { for (const [key, value] of Object.entries(saved)) value === undefined ? delete process.env[key] : process.env[key] = value; });
  Object.assign(process.env, { HOME: workspace, PATH: `${inherited}:/usr/bin::${saved.PATH}:${inherited}` });

  const run = async (command: string, input?: string) => (await call("process", { action: "run", command, input })).structuredContent!;
  assert.equal((await run("only-inherited")).output, `${inherited}\n`);
  assert.equal((await run("both")).output, `${profiled}\n`, "the profile's own entries win");
  const entries = String((await run('printf %s "$PATH"')).output).split(":");
  assert.deepEqual(entries.slice(0, 4), [profiled, "/usr/bin", "/bin", inherited]);
  assert.deepEqual(entries, [...new Set(entries)].filter(Boolean), "no duplicate or empty entries");

  assert.equal((await run('echo "$0|$#|$?|${OODA_INHERITED_PATH-unset}"; from_profile; cat', "in\n")).output, "bash|0|0|unset\nprofile-function\nin\n");
  assert.equal((await run("cat <<'EOF'\n$x \"q\" 'q'\nEOF\nexit 7")).output, "$x \"q\" 'q'\n");
  assert.equal((await run("exit 7")).exitCode, 7);
  assert.equal((await run("if then")).exitCode, 2);
  assert.equal((await run("sh -c 'kill -KILL $$'")).signal, "SIGKILL", "bash still execs the last command");

  await call("process", { action: "start", id: "bg", command: 'only-inherited; echo "${OODA_INHERITED_PATH-unset}"' });
  const waited = await call("process", { action: "wait", id: "bg" });
  assert.match(JSON.stringify(waited.structuredContent), /tool chain\*\\nunset/);
});

test("process run pipes input to stdin and closes cleanly when input is empty or unread", async (t) => {
  const { call } = await fixture(t);
  const piped = await call("process", { action: "run", command: "cat", input: "hello stdin\n" });
  assert.equal(piped.isError, undefined);
  assert.equal(piped.structuredContent?.exitCode, 0);
  assert.equal(piped.structuredContent?.output, "hello stdin\n");

  const empty = await call("process", { action: "run", command: "cat", input: "" });
  assert.equal(empty.isError, undefined);
  assert.equal(empty.structuredContent?.exitCode, 0);
  assert.equal(empty.structuredContent?.output, "");

  const ignored = await call("process", { action: "run", command: "true", input: "unused\n" });
  assert.equal(ignored.isError, undefined);
  assert.equal(ignored.structuredContent?.exitCode, 0);
});

test("action telemetry reports isError when post-execute processing (the base64 scrub) throws", async (t) => {
  const { cfg } = await fixture(t);
  cfg.tools.inlineBase64MaxChars = 16;
  const registry = new ToolRegistry(cfg);
  registry.register({ name: "shot", label: "shot", description: "shot", parameters: { type: "object", properties: {} },
    execute: async () => ({ content: [{ type: "text", text: `data:image/png;base64,${"A".repeat(64)}` }] }) });
  registry.scrubInlineBase64 = async () => { throw new Error("disk full"); };
  const actions: { isError: boolean }[] = [];
  registry.observeActions((action) => actions.push(action));
  const result = await registry.execute("shot", {}, {
    agentId: cfg.agent.id, sessionId: "s", sessionKey: "cli:s", conversationId: "c", runId: "r", lane: "cli",
    principal: { medium: "cli", chatType: "internal" }, workspace: cfg.agent.workspace,
  });
  assert.equal(result.isError, true);
  assert.deepEqual(actions.map(({ isError }) => isError), [true]);
});

test("process keeps at most tools.maxExitedProcesses finished records (oldest first; 0 = unlimited), never running ones", async (t) => {
  const { cfg, workspace } = await fixture(t);
  const manager = new ProcessManager();
  t.after(() => manager.stop());
  const tool = manager.tool(cfg);
  const ctx: ToolCallContext = { agentId: cfg.agent.id, sessionId: "s", sessionKey: "cli:s", conversationId: "c", runId: "r",
    lane: "cli", principal: { medium: "cli", chatType: "internal" }, workspace };
  const call = (params: Record<string, unknown>) => tool.execute(params, ctx);
  const ids = async () => ((await call({ action: "list" })).structuredContent?.processes as { id: string }[]).map(({ id }) => id).sort();
  const finish = async (id: string) => {
    await call({ action: "start", id, command: "true" });
    assert.equal((await call({ action: "wait", id })).structuredContent?.running, false);
  };
  assert.equal(cfg.tools.maxExitedProcesses, 100);
  cfg.tools.maxExitedProcesses = 2;
  await call({ action: "start", id: "live", command: "sleep 30" });
  for (const id of ["a", "b", "c"]) await finish(id);
  assert.deepEqual(await ids(), ["b", "c", "live"]);
  cfg.tools.maxExitedProcesses = 0;
  for (const id of ["d", "e"]) await finish(id);
  assert.deepEqual(await ids(), ["b", "c", "d", "e", "live"]);
});

test("skills_search invalidates cached SKILL.md metadata on in-place edits and matches sorted token prefixes", async (t) => {
  const { workspace, call } = await fixture(t);
  const skillDir = join(workspace, "skills", "deploy-ops");
  await mkdir(skillDir, { recursive: true });
  const file = join(skillDir, "SKILL.md");
  const textOf = (res: Awaited<ReturnType<typeof call>>) => {
    const item = res.content[0];
    assert.equal(item?.type, "text");
    return item.text;
  };
  await writeFile(file, "---\nname: deploy-ops\ndescription: Initial canary rollouts\n---\nalpha checklist\n");
  const first = JSON.parse(textOf(await call("skills_search", { query: "canar" }))) as { name: string; description: string }[];
  assert.deepEqual(first.map((r) => [r.name, r.description]), [["deploy-ops", "Initial canary rollouts"]]);

  await writeFile(file, "---\nname: deploy-ops\ndescription: Updated bluegreen migrations\n---\nzebra checklist\n");
  const updated = JSON.parse(textOf(await call("skills_search", { query: "bluegr" }))) as { name: string; description: string }[];
  assert.deepEqual(updated.map((r) => [r.name, r.description]), [["deploy-ops", "Updated bluegreen migrations"]]);
  const stale = JSON.parse(textOf(await call("skills_search", { query: "canary" }))) as unknown[];
  assert.deepEqual(stale, []);
});

test("appendProcessOutput ring buffer preserves exact tail retention, droppedChars, and first-overflow spill file", async (t) => {
  const dir = await mkdtemp(join(os.tmpdir(), "ooda-tail-buf-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const spillPath = join(dir, "full.log");
  const tail: ProcessOutput = { output: "", droppedChars: 0 };
  const chunks = Array.from({ length: 120 }, (_, i) => `[${String(i).padStart(3, "0")}]payload\n`);
  const full = chunks.join("");
  for (const chunk of chunks) appendProcessOutput(tail, chunk, 100, () => spillPath);
  closeProcessOutput(tail);
  assert.equal(tail.output, full.slice(-100));
  assert.equal(tail.droppedChars, full.length - 100);
  assert.equal(tail.fullOutputPath, spillPath);
  assert.equal(await readFile(spillPath, "utf8"), full);
});
