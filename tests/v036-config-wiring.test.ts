import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import { defaultConfig, loadConfig } from "../src/config.ts";
import { doctorReport } from "../src/cli/checks.ts";
import { OodaDaemon } from "../src/daemon.ts";

async function tempDir(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), "ooda-v036-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

test("v0.0.36 defaults: the objective judge outlives two d1 calls; skipUnchanged still re-runs periodically", () => {
  const cfg = defaultConfig();
  assert.equal(cfg.objectives.judge.timeoutMs, 15_000);
  assert.equal(cfg.cron.heartbeat.skipUnchangedMaxSec, 21_600);
});

test("cron.heartbeat.targetChannel without targetMedium still loads, and ooda doctor flags it", { timeout: 20_000 }, async (t) => {
  const load = (heartbeat: Record<string, unknown>) => loadConfig(undefined, { authored: JSON.stringify({ cron: { heartbeat } }) });
  assert.equal(load({ targetChannel: "C1" }).config.cron.heartbeat.targetChannel, "C1", "an upgraded node still boots");
  assert.equal(load({ targetChannel: "C1", targetMedium: "slack" }).config.cron.heartbeat.targetMedium, "slack");
  assert.equal(load({ targetChannel: null }).config.cron.heartbeat.targetChannel, null);

  const dir = await tempDir(t);
  const configPath = join(dir, "ooda.json");
  const doctor = async (heartbeat: Record<string, unknown>) => {
    await writeFile(configPath, JSON.stringify({ agent: { workspace: dir, stateDir: dir }, api: { socketPath: join(dir, "ooda.sock") },
      cron: { heartbeat } }));
    const { checks } = await doctorReport(configPath, true);
    assert.equal(checks.find(({ id }) => id === "config-valid")?.status, "pass");
    return checks.find(({ id }) => id === "heartbeat-target");
  };
  assert.match((await doctor({ targetChannel: "C1" }))?.detail ?? "", /targetMedium is required/);
  assert.equal((await doctor({ targetChannel: "C1" }))?.status, "warn");
  assert.equal(await doctor({ targetChannel: "C1", targetMedium: "slack" }), undefined);
});

test("ooda doctor checks a runner plugin's own command before runtime.*Cli.command", { timeout: 20_000 }, async (t) => {
  const dir = await tempDir(t);
  const configPath = join(dir, "ooda.json");
  await writeFile(configPath, JSON.stringify({
    agent: { workspace: dir, stateDir: dir }, api: { socketPath: join(dir, "ooda.sock") },
    runtime: { claudeCli: { command: join(dir, "missing-claude") }, codexCli: { command: join(dir, "missing-codex") } },
    plugins: [{ id: "ooda-runner-claude", package: "@unblocklabs/ooda-runner-claude", config: { command: process.execPath } }],
  }));
  const { binaries } = await doctorReport(configPath, false);
  assert.equal(binaries.claude, process.execPath, "the plugin override is what the daemon runs");
  assert.equal(binaries.codex, null, "no plugin override: falls back to runtime.codexCli.command");
});

test("a resident daemon is a CLI completion sink only under subagents.cliOrchestration", { timeout: 20_000 }, async (t) => {
  for (const cliOrchestration of [false, true]) {
    const dir = await tempDir(t);
    const cfg = defaultConfig();
    Object.assign(cfg.agent, { workspace: dir, stateDir: dir, skillsDirs: [] });
    cfg.subagents.cliOrchestration = cliOrchestration;
    const daemon = new OodaDaemon(cfg);
    t.after(() => daemon.stop());
    daemon.db.migrate(); // Not started: no API server on the default port.
    assert.equal(daemon.engine.hasCompletionSink({ medium: "cli", chatType: "direct" }), cliOrchestration);
    assert.deepEqual(await daemon.settleCliSession("no-children"), []);
  }
});
