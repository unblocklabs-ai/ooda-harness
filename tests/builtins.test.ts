import assert from "node:assert/strict";
import { link, mkdir, mkdtemp, readFile, readdir, rm, symlink, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { ToolCallContext } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { createBuiltinTools, ProcessManager } from "../src/tools/builtins.ts";
import { ToolRegistry } from "../src/tools/registry.ts";

async function fixture(t: TestContext) {
  const workspace = await mkdtemp(join(tmpdir(), "ooda-builtins-"));
  t.after(() => rm(workspace, { recursive: true, force: true }));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace, skillsDirs: [join(workspace, "skills")] });
  const registry = new ToolRegistry(cfg);
  registry.registerMany(createBuiltinTools(cfg, new ProcessManager()));
  const context: ToolCallContext = {
    agentId: cfg.agent.id, sessionId: "session", sessionKey: "cli:session", conversationId: "conversation",
    runId: "run", lane: "cli", principal: { medium: "cli", chatType: "internal" }, workspace,
  };
  return { workspace, call: (name: string, params: Record<string, unknown>) => registry.execute(name, params, context) };
}

test("write_file creates parent directories and publishes literal UTF-8 by replacing the file", async (t) => {
  const { workspace, call } = await fixture(t);
  const path = "nested/site/index.html";
  const target = join(workspace, path);
  const content = '<script>const template = `hello ${name}`;</script>\r\n<p>☃ & "$&"</p>\r\n';
  const written = await call("write_file", { path, content });
  assert.deepEqual(written.structuredContent, { ok: true, path: target, bytes: Buffer.byteLength(content), lines: 2 });
  assert.deepEqual(await readFile(target), Buffer.from(content));

  // A hard link still points at the old inode after an atomic replacement.
  const old = join(workspace, "old.html");
  await link(target, old);
  assert.deepEqual((await call("write_file", { path: target, content: "" })).structuredContent,
    { ok: true, path: target, bytes: 0, lines: 0 });
  assert.equal(await readFile(target, "utf8"), "");
  assert.equal(await readFile(old, "utf8"), content);
  assert.deepEqual(await readdir(join(workspace, "nested/site")), ["index.html"]);

  const denied = await call("write_file", { path: "missing/file", content, createDirs: false });
  assert.equal(denied.isError, true);
  await assert.rejects(readdir(join(workspace, "missing")), { code: "ENOENT" });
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
    { ok: true, path: target, replacements: 1, bytes: Buffer.byteLength("☃\r\n[a]\r\n[a]\r\n") });
  assert.equal(await readFile(old, "utf8"), original);
  const next = "☃\r\n$&\r\n$&\r\n";
  assert.deepEqual((await edit("[a]", "$&", true)).structuredContent,
    { ok: true, path: target, replacements: 2, bytes: Buffer.byteLength(next) });
  assert.equal(await readFile(target, "utf8"), next);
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
