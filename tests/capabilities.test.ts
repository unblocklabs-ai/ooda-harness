import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { AgentCapability, Principal } from "@unblocklabs/ooda-sdk";
import { defaultConfig, loadConfig } from "../src/config.ts";
import { AgentCapabilities } from "../src/core/capabilities.ts";
import { buildSystemPrompt, observeFirst, SessionPromptSnapshots, shieldDiscipline } from "../src/core/prompt.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { inspectPlugin } from "../src/plugins/loader.ts";
import type { OodaConfig, PluginConfig } from "../src/types.ts";
import { responsesServer } from "./helpers/responses-server.ts";

const principal: Principal = { medium: "api", chatType: "internal", userId: "tester" };

async function tempDir(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), "ooda-capabilities-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

async function writePlugin(root: string, id: string, { register = "", capability }: { register?: string; capability?: unknown } = {}) {
  await mkdir(join(root, id), { recursive: true });
  await writeFile(join(root, id, "main.mjs"), `
    const tool = (name) => ({ name, label: name, description: name, parameters: { type: "object" }, async execute() { return { content: [] }; } });
    export default { register(api) { ${register} } };`);
  await writeFile(join(root, id, "ooda.plugin.json"), JSON.stringify({ id, name: `${id} name`, version: "1.0.0", sdkApiVersion: 1,
    entry: "./main.mjs", ...(capability !== undefined && { capability }) }));
  return { id, package: `./${id}` } satisfies PluginConfig;
}

const lines = (text?: string) => (text ?? "").split("\n").filter((line) => line.startsWith("- "));

test("the registry keeps order, replaces by (plugin, id), and disposers never remove a replacement", () => {
  const cfg = defaultConfig();
  const registry = new AgentCapabilities();
  const render = () => lines(registry.render(cfg, new Set(), () => []));
  assert.equal(registry.render(cfg, new Set(), () => []), undefined);
  const first = registry.register("a", { summary: "one" });
  registry.register("b", { id: "extra", title: "Extra", summary: "two", skills: ["x", "y"] });
  registry.register("a", { id: "extra", summary: "three" });
  const codemodeCfg = { ...cfg, runtime: { ...cfg.runtime, codemode: { ...cfg.runtime.codemode, mode: "only" as const } } };
  assert.equal(registry.render(codemodeCfg, new Set(["skills_read"]), () => []), ["<capabilities>",
    "Available capabilities in this environment (specialized tools may be called via codemode (use describeTool/searchTools); bundled skills can be loaded with skills_read):",
    "- a (`a`): one", "- Extra (`extra`): two Skills: x, y.", "- extra (`extra`): three", "</capabilities>"].join("\n"));
  // Without skills_read, neither the skills_read hint nor Skills suffixes are promised.
  const withoutSkills = registry.render(codemodeCfg, new Set(), () => [])!;
  assert.doesNotMatch(withoutSkills, /skills_read|Skills:/);
  // With codemode off (default), codemode is not promised either.
  assert.match(registry.render(cfg, new Set(), () => [])!, /^<capabilities>\nAvailable capabilities in this environment:\n/);
  const second = registry.register("a", { title: "A", summary: "replaced" });
  first();
  assert.equal(render()[0], "- A (`a`): replaced");
  assert.equal(registry.has("a"), true);
  second();
  assert.equal(registry.has("a"), false);
  assert.equal(render().length, 2);
  for (const bad of [{ summary: " " }, { id: "", summary: "x" }, { summary: "x", tools: "nope" }]) {
    assert.throws(() => registry.register("a", bad as unknown as AgentCapability), /Invalid agent capability from plugin "a"/);
  }
});

test("rendering filters by the caller's tools and applies operator overrides", () => {
  const cfg = defaultConfig();
  const registry = new AgentCapabilities();
  registry.register("listed", { summary: "listed", tools: ["a", "b"] });
  registry.register("implicit", { summary: "implicit" });
  registry.register("implicit", { id: "second", summary: "second", tools: [] });
  registry.register("toolless", { summary: "toolless" });
  const pluginTools = (id: string) => id === "implicit" ? ["c"] : [];
  const ids = (...allowed: string[]) => lines(registry.render(cfg, new Set(allowed), pluginTools))
    .map((line) => /`(.+?)`/.exec(line)![1]);
  assert.deepEqual(ids(), ["toolless"]);
  assert.deepEqual(ids("b"), ["listed", "toolless"]);
  assert.deepEqual(ids("c"), ["implicit", "second", "toolless"]);

  cfg.plugins = [{ id: "listed", package: "x", capability: false }, { id: "implicit", package: "x", capability: "custom" }];
  assert.deepEqual(lines(registry.render(cfg, new Set(["a", "c"]), pluginTools)),
    ["- implicit (`implicit`): custom", "- second (`second`): second", "- toolless (`toolless`): toolless"], "a string only replaces the default capability");
  cfg.plugins[1].capability = false;
  assert.deepEqual(ids("a", "c"), ["toolless"], "false hides every capability of the plugin");
  cfg.prompt.capabilities = false;
  assert.equal(registry.render(cfg, new Set(["a", "c"]), () => []), undefined);
});

test("manifest and config capability fields are validated", async (t) => {
  const root = await tempDir(t);
  for (const capability of ["Does things", { summary: "Does things", title: "T", tools: ["x"], skills: ["y"] }]) {
    const config = await writePlugin(root, "probe", { capability });
    assert.deepEqual((await inspectPlugin(config, root)).manifest.capability, capability);
  }
  for (const capability of ["", "  ", false, null, [], {}, { summary: " " }, { summary: "x", title: "" }, { summary: "x", tools: "x" }, { summary: "x", skills: [1] }]) {
    const config = await writePlugin(root, "probe", { capability });
    await assert.rejects(inspectPlugin(config, root), /Invalid capability for plugin "probe"/, JSON.stringify(capability));
  }
  const read = (value: unknown) => loadConfig(undefined, { authored: JSON.stringify(value) }).config;
  const withPlugin = (capability: unknown) => ({ plugins: [{ id: "p", package: "./p", capability }] });
  assert.equal(read({}).prompt.capabilities, true);
  assert.equal(read({ prompt: { capabilities: false } }).prompt.capabilities, false);
  assert.equal(read(withPlugin(false)).plugins[0].capability, false);
  assert.equal(read(withPlugin("custom")).plugins[0].capability, "custom");
  for (const bad of [true, "", "   ", 1]) assert.throws(() => read(withPlugin(bad)));
  assert.throws(() => read({ prompt: { capabilities: "yes" } }));
});

test("the prompt places capabilities after bootstrap files so MCP changes preserve bootstrap cache, and snapshots are keyed by them", async (t) => {
  const workspace = await tempDir(t);
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace, systemPrompt: "Base" });
  await writeFile(join(workspace, "SOUL.md"), "v1");
  assert.equal((await buildSystemPrompt(cfg, principal, undefined, "user", undefined, undefined, true, "CAPS")).text,
    `Base\n\n${observeFirst}\n\n${shieldDiscipline}\n\n## SOUL.md\n\nv1\n\nCAPS`);
  const snapshots = new SessionPromptSnapshots();
  const build = async (caps?: string) => (await snapshots.build("s", cfg, principal, "user", undefined, undefined, false, caps)).text;
  const first = await build("CAPS");
  await writeFile(join(workspace, "SOUL.md"), "v2");
  assert.equal(await build("CAPS"), first, "same capabilities: byte-identical prefix");
  assert.match(await build("OTHER"), /## SOUL\.md\n\nv2\n\nOTHER/);
  assert.doesNotMatch(await build(), /CAPS|OTHER/);
  assert.equal(await build("CAPS"), first, "returning to a caller's earlier grant reuses its frozen prefix");
});

test("a daemon propagates plugin capabilities per caller and hot-reloads overrides without a restart", { timeout: 30_000 }, async (t) => {
  const dir = await tempDir(t);
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir: join(dir, "state"), skillsDirs: [], systemPrompt: "Base" });
  cfg.config.hotReload = false;
  cfg.cron.heartbeat.enabled = false;
  const prompts: string[] = [];
  const { baseUrl } = await responsesServer<unknown>(t, (body) => { prompts.push(JSON.stringify(body)); return "ok"; });
  cfg.runtime.model = "fixture-capabilities";
  cfg.runtime.provider = "fixture";
  cfg.runtime.providers.fixture = { api: "openai-responses", baseUrl, apiKey: "fixture", models: [{ id: cfg.runtime.model }] };
  cfg.toolPolicies = { scoped: { allow: ["static_tool", "runtime_tool", "stubborn_tool"] } };
  cfg.toolAccess = [];
  cfg.api.policyName = "scoped";
  cfg.plugins = [
    await writePlugin(dir, "static", { capability: "Static summary", register: `api.registerTool(tool("static_tool"));` }),
    await writePlugin(dir, "runtime", { capability: "Never shown", register: `
      api.registerTool(tool("runtime_tool"));
      api.registerAgentCapability({ title: "Runtime", summary: "Runtime summary" });
      api.registerAgentCapability({ id: "gone", summary: "Disposed" })();` }),
    { ...await writePlugin(dir, "stubborn", { capability: { title: "Stubborn", summary: "Stubborn summary" }, register: `
      api.registerTool(tool("stubborn_tool"));
      api.registerService({ id: "stubborn", async start() {}, async stop() {}, onConfigReload() { throw new Error("no reload"); } });` }), config: { v: 1 } },
    await writePlugin(dir, "toolless", { capability: "Toolless summary" }),
  ];
  const configPath = join(dir, "ooda.json");
  const save = (edit: (next: OodaConfig) => void) => {
    const next = structuredClone(cfg);
    edit(next);
    return writeFile(configPath, JSON.stringify(next));
  };
  await save(() => {});
  const daemon = new OodaDaemon(loadConfig(configPath).config, { localOnly: true, configPath });
  t.after(() => daemon.stop());
  await daemon.start();
  let session = 0;
  /** The capability lines of one turn's request. */
  const turn = async (sessionKey = `caps:${session++}`) => {
    await daemon.engine.runTurn({ sessionKey, principal, prompt: "hi" });
    const section = /<capabilities>(.*?)<\/capabilities>/.exec(prompts.at(-1)!)?.[1] ?? "";
    return section.split("\\n").filter((line) => line.startsWith("- ")).map((line) => line.slice(2));
  };
  const reload = async (edit: (next: OodaConfig) => void) => { await save(edit); return daemon.reloadConfig(); };

  const all = ["static name (`static`): Static summary", "Runtime (`runtime`): Runtime summary",
    "Stubborn (`stubborn`): Stubborn summary", "toolless name (`toolless`): Toolless summary"];
  assert.deepEqual(await turn("caps:live"), all);
  assert.deepEqual(await turn("caps:live"), all);

  // Overrides apply to a live session, even for a plugin with no reload handler.
  assert.deepEqual((await reload((next) => { next.plugins[0].capability = "Custom"; next.plugins[1].capability = false; })).restartRequired, []);
  assert.deepEqual(await turn("caps:live"), ["static name (`static`): Custom", ...all.slice(2)]);

  // They also apply when the rest of the plugin's edit cannot: no reload handler, or one that fails.
  const mixed = await reload((next) => {
    next.plugins[0] = { ...next.plugins[0], config: { v: 2 }, capability: "Custom 2" };
    next.plugins[2] = { ...next.plugins[2], config: { v: 2 }, capability: "Custom 3" };
  });
  assert.deepEqual([mixed.restartRequired, mixed.failedPlugins], [["plugins"], ["stubborn"]]);
  assert.deepEqual(await turn(), ["static name (`static`): Custom 2", all[1], "Stubborn (`stubborn`): Custom 3", all[3]]);
  assert.deepEqual(daemon.cfg.plugins.map(({ config }) => config), [undefined, undefined, { v: 1 }, undefined]);

  // A caller sees only what its tools can reach; a plugin without tools is always listed.
  await reload((next) => { next.toolPolicies = { scoped: { allow: ["runtime_tool"] } }; });
  assert.deepEqual(await turn(), [all[1], all[3]]);

  const off = await reload((next) => { next.prompt.capabilities = false; });
  assert.ok(!off.restartRequired.includes("prompt"));
  assert.deepEqual(await turn(), []);
  assert.doesNotMatch(prompts.at(-1)!, /<capabilities>/);
});
