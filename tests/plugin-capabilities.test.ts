import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { AgentCapability, OodaPluginApi, OodaPluginDefinition, OodaService, OodaTool } from "@unblocklabs/ooda-sdk";
import browser from "../packages/ooda-browser/dist/index.js";
import decisions from "../packages/ooda-decisions/dist/index.js";
import loggie from "../packages/ooda-loggie/dist/index.js";
import macos from "../packages/ooda-macos/dist/index.js";

async function register(t: TestContext, plugin: OodaPluginDefinition, pluginConfig: Record<string, unknown> = {}) {
  const stateDir = await mkdtemp(join(tmpdir(), "ooda-plugin-caps-"));
  t.after(() => rm(stateDir, { recursive: true, force: true }));
  const tools: string[] = [];
  const services: OodaService[] = [];
  const capabilities = new Map<string | undefined, AgentCapability>();
  await plugin.register({
    host: { pluginConfig, stateDir, logger: { debug() {}, info() {}, warn() {}, error() {} } },
    registerTool: ({ name }: OodaTool) => { tools.push(name); }, registerService: (service: OodaService) => { services.push(service); },
    registerMedium() {}, registerRunner() {}, registerWakeContributor() {}, registerObservationSink() {},
    registerAgentCapability(capability: AgentCapability) {
      capabilities.set(capability.id, capability);
      return () => { if (capabilities.get(capability.id) === capability) capabilities.delete(capability.id); };
    },
  } as unknown as OodaPluginApi);
  return { tools, services, capability: () => capabilities.get(undefined) };
}

/** Every tool a summary names must be registered, and the ACL list must match the registered tools exactly. */
function assertMatchesTools({ tools, capability }: Awaited<ReturnType<typeof register>>, mentioned: string[]) {
  assert.deepEqual(capability()?.tools, tools);
  const named = new Set([...capability()!.summary.matchAll(/`([a-z_]+)`/g)].map(([, name]) => name));
  assert.deepEqual([...named].sort(), mentioned.sort());
  for (const name of named) assert.ok(tools.includes(name), name);
}

function onPlatform(t: TestContext, value: string) {
  const platform = Object.getOwnPropertyDescriptor(process, "platform")!;
  Object.defineProperty(process, "platform", { ...platform, value });
  t.after(() => Object.defineProperty(process, "platform", platform));
}

test("ooda-macos declares exactly its registered tools, and nothing off macOS", async (t) => {
  await t.test("darwin", async (t) => {
    onPlatform(t, "darwin");
    assertMatchesTools(await register(t, macos), ["macos_desktop", "macos_exec"]);
    assertMatchesTools(await register(t, macos, { live: { enabled: true } }), ["macos_desktop", "macos_exec", "macos_live"]);
    const structured = ["macos_desktop", "macos_app", "macos_screen", "macos_act", "macos_read_ui"];
    assertMatchesTools(await register(t, macos, { toolMode: "tools" }), structured);
    assertMatchesTools(await register(t, macos, { toolMode: "both" }), [...structured, "macos_exec"]);
  });
  await t.test("linux", async (t) => {
    onPlatform(t, "linux");
    const { tools, capability } = await register(t, macos, { live: { enabled: true } });
    assert.deepEqual([tools, capability()], [[], undefined]);
  });
});

test("ooda-browser mentions browser_live only when it is enabled", async (t) => {
  assertMatchesTools(await register(t, browser, { live: { enabled: true } }), ["browser", "browser_exec", "browser_live"]);
  assertMatchesTools(await register(t, browser, { live: { enabled: false } }), ["browser", "browser_exec"]);
});

test("ooda-decisions declares its tools only when they are exposed", async (t) => {
  assertMatchesTools(await register(t, decisions, { shield: { enabled: false } }), ["decide", "extract"]);
  assert.equal((await register(t, decisions, { shield: { enabled: false }, exposeTools: false })).capability(), undefined);
});

test("ooda-loggie's capability follows its live config", async (t) => {
  const home = await mkdtemp(join(tmpdir(), "ooda-loggie-caps-"));
  t.after(() => rm(home, { recursive: true, force: true }));
  // Nothing here opens a socket: only the tools (and, below, approvals) are on, against an unroutable server.
  const base = { baseUrl: "http://127.0.0.1:9", token: "fixture", cursorFile: join(home, "cursor.json"), meetings: { enabled: false } };
  const plugin = await register(t, loggie, { ...base, tools: { enabled: true } });
  const [service] = plugin.services;
  t.after(() => service.stop());
  assert.equal(plugin.capability(), undefined, "unavailable until started");
  await service.start();
  assertMatchesTools(plugin, ["loggie_discover", "loggie_call"]);
  assert.doesNotMatch(plugin.capability()!.summary, /human approval|Linear|meeting/);
  await service.onConfigReload!({ ...base, tools: { enabled: true }, approvals: { enabled: true } });
  assert.match(plugin.capability()!.summary, /wait for a human approval/);
  await service.onConfigReload!({ ...base, tools: { enabled: false } });
  assert.equal(plugin.capability(), undefined);
  await service.onConfigReload!({ ...base, tools: { enabled: true } });
  assert.ok(plugin.capability());
  await service.stop();
  assert.equal(plugin.capability(), undefined);
});
