import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { defaultConfig, loadConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { classifySlackEvent } from "../src/surfaces/slack/classify.ts";
import type { ToolCallContext, TurnRequest, TurnResult, TurnRunner } from "../src/types.ts";

class EchoRunner implements TurnRunner {
  readonly kind = "pi" as const;

  async runTurn(req: TurnRequest): Promise<TurnResult> {
    const reply = `echo:${req.prompt}${req.prependContext ? ` [recalled]` : ""}`;
    req.onEvent?.({ type: "delta", text: reply });
    return {
      runId: req.runId,
      sessionId: req.sessionId,
      text: reply,
      backend: "pi",
      model: "mock",
      durationMs: 1,
    };
  }

  async steer(): Promise<boolean> {
    return true;
  }

  async abort(): Promise<boolean> {
    return true;
  }

  async dispose(): Promise<void> {}
}

function localConfig(tmp: string) {
  const cfg = defaultConfig();
  cfg.agent.workspace = path.join(tmp, "workspace");
  cfg.agent.stateDir = path.join(tmp, "state");
  cfg.agent.sessionsDir = path.join(tmp, "sessions");
  cfg.agent.skillsDirs = [path.join(tmp, "skills")];
  cfg.slack.enabled = false;
  cfg.slack.downloadsDir = path.join(tmp, "downloads");
  cfg.api.enabled = true;
  cfg.api.host = "127.0.0.1";
  cfg.api.port = 0; // ephemeral
  cfg.api.socketPath = path.join(tmp, "ooda.sock");
  cfg.api.token = "test-secret";
  cfg.browser.profiles.main.userDataDir = path.join(tmp, "chrome");
  return cfg;
}

test("OodaDaemon boots all subsystems, serves loopback API, indexes memory, and runs crons", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "ooda-daemon-test-"));
  const cfg = localConfig(tmp);
  fs.mkdirSync(cfg.agent.workspace, { recursive: true });
  fs.writeFileSync(
    path.join(cfg.agent.workspace, "MEMORY.md"),
    "# Fleet Facts\nBlastoise pilot VM is worker-ooda-pilot running on production-2.\n",
  );

  const daemon = new OodaDaemon(cfg, { skipSlackStart: true });
  daemon.engine.registerRunner(new EchoRunner());

  try {
    const bound = await daemon.start();
    assert.ok(bound.apiPort && bound.apiPort > 0);
    assert.ok(bound.apiSocket && fs.existsSync(bound.apiSocket));

    // Verify core tool registration across all subsystems
    const names = new Set(daemon.tools.names());
    for (const expected of [
      "process",
      "web_search",
      "web_fetch",
      "skills_search",
      "skills_read",
      "browser",
      "memory_search",
      "memory_get",
      "cron",
      "automations",
      "sessions_spawn",
      "subagents",
      "sessions_list",
      "sessions_history",
      "sessions_send",
      "sessions_search",
      "session_status",
    ]) {
      assert.ok(names.has(expected), `expected registered tool ${expected}`);
    }

    // Verify /healthz (public) & /status (bearer auth)
    const health = await fetch(`http://127.0.0.1:${bound.apiPort}/healthz`);
    assert.equal(health.status, 200);

    const unauth = await fetch(`http://127.0.0.1:${bound.apiPort}/status`);
    assert.equal(unauth.status, 401);

    const status = await fetch(`http://127.0.0.1:${bound.apiPort}/status`, {
      headers: { authorization: "Bearer test-secret" },
    });
    assert.equal(status.status, 200);
    const statusJson = (await status.json()) as { ok: boolean; toolsRegistered: number };
    assert.equal(statusJson.ok, true);
    assert.ok(statusJson.toolsRegistered >= 17);

    // Verify /v1/turns invokes memory auto-recall + runner
    const turnRes = await fetch(`http://127.0.0.1:${bound.apiPort}/v1/turns`, {
      method: "POST",
      headers: {
        authorization: "Bearer test-secret",
        "content-type": "application/json",
      },
      body: JSON.stringify({
        conversationKey: "api:test-1",
        prompt: "Where is worker-ooda-pilot running?",
      }),
    });
    assert.equal(turnRes.status, 200);
    const turnJson = (await turnRes.json()) as TurnResult;
    assert.ok(turnJson.text.includes("worker-ooda-pilot"));
    assert.ok(turnJson.text.includes("[recalled]"));
  } finally {
    await daemon.stop();
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test("SIGHUP reloads the running daemon even with file watching disabled", { timeout: 10_000 }, async (t) => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "ooda-sighup-test-"));
  const configPath = path.join(tmp, "ooda.json");
  const cfg = localConfig(tmp);
  cfg.config.hotReload = false;
  const save = () => fs.writeFileSync(configPath, JSON.stringify(cfg));
  save();
  const child = spawn(process.execPath, ["src/main.ts", "--config", configPath], {
    stdio: ["ignore", "pipe", "inherit"],
  });
  const exited = once(child, "exit");
  const output = createInterface({ input: child.stdout });
  const lines = output[Symbol.asyncIterator]();
  t.after(async () => {
    output.close();
    child.kill("SIGTERM");
    await exited;
    fs.rmSync(tmp, { recursive: true, force: true });
  });
  const nextEvent = async (event: string) => {
    for (;;) {
      const line = await lines.next();
      assert.equal(line.done, false, `daemon exited before ${event}`);
      const value = JSON.parse(line.value) as { event?: string; apiPort?: number };
      if (value.event === event) return value;
    }
  };
  const started = await nextEvent("ooda_daemon_started");
  cfg.runtime.model = "sighup-model";
  save();
  assert.equal(child.kill("SIGHUP"), true);
  await nextEvent("ooda_config_reloaded");
  const res = await fetch(`http://127.0.0.1:${started.apiPort}/status`, {
    headers: { authorization: `Bearer ${cfg.api.token}` },
  });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).model, "sighup-model");
});

test("reload API and atomic file saves update live policies without interrupting turns", { timeout: 10_000 }, async (t) => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "ooda-config-test-"));
  const configPath = path.join(tmp, "ooda.json");
  const next = localConfig(tmp);
  next.config = { hotReload: false, reloadDebounceMs: 20 };
  Object.assign(next.slack, { enabled: true, botToken: "test-bot", appToken: "test-app" });
  const save = (value: unknown) => {
    const staging = path.join(tmp, "staging.json");
    fs.writeFileSync(staging, JSON.stringify(value));
    fs.renameSync(staging, configPath);
  };
  save(next);
  const { config } = loadConfig(configPath);
  const daemon = new OodaDaemon(config, { configPath, skipSlackStart: true });
  const originalSlack = daemon.slack;
  assert.ok(originalSlack);
  let release!: () => void;
  const hold = new Promise<void>((resolve) => { release = resolve; });
  t.after(async () => {
    release();
    await daemon.stop();
    fs.rmSync(tmp, { recursive: true, force: true });
  });
  const runner = new EchoRunner();
  const echo = runner.runTurn.bind(runner);
  const runTurn = t.mock.method(runner, "runTurn", async (req: TurnRequest) => {
    if (req.prompt === "in flight") {
      await hold;
      req.signal?.throwIfAborted();
    }
    return echo(req);
  });
  daemon.engine.registerRunner(runner);
  const { apiPort } = await daemon.start();
  const reload = (key?: string) => fetch(`http://127.0.0.1:${apiPort}/v1/reload`, {
    method: "POST", headers: key ? { authorization: `Bearer ${key}` } : {},
  });
  const ctx: ToolCallContext = {
    sessionId: "cron-check", conversationKey: "cron-check", runId: "cron-check", workspace: next.agent.workspace,
    principal: { channel: "slack", channelId: "C1", userId: "U1" },
  };
  const event = { type: "message", channel: "D1", user: "U1", text: "hello", ts: "100.1" };
  const threadTs = () => classifySlackEvent(event, daemon.cfg.slack, "UBOT")?.principal.threadTs;
  const cronStatus = () => daemon.tools.execute("cron", { action: "status" }, ctx);
  assert.equal((await cronStatus()).isError, false);
  assert.equal(threadTs(), "100.1");

  const active = daemon.engine.runTurn({ conversationKey: "active", principal: ctx.principal, prompt: "in flight" });
  const session = daemon.db.getSessionByKey("active");
  assert.ok(session);
  assert.equal((await reload()).status, 401);
  save({ ...next, slack: { ...next.slack, replyToMode: "off" }, permissions: { cron: { allowFrom: false } } });
  const bad = await reload(next.api.token);
  assert.equal(bad.status, 500);
  assert.match(await bad.text(), /permissions/);
  assert.equal(threadTs(), "100.1");
  assert.equal((await cronStatus()).isError, false);

  next.config.hotReload = true;
  next.slack.replyToMode = "off";
  next.slack.botToken = "requires-restart";
  next.permissions.cron.allowFrom = ["UOTHER"];
  next.runtime.thinkingLevel = "low";
  next.memory.enabled = false;
  save(next);
  const response = await reload(next.api.token);
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), { ok: true, restartRequired: ["slack"] });
  assert.equal(daemon.slack, originalSlack);
  assert.equal(daemon.cfg.slack.botToken, "test-bot");
  assert.equal(threadTs(), undefined);
  assert.equal((await cronStatus()).isError, true);
  assert.equal(daemon.memory.status().enabled, false);
  assert.equal(daemon.tools.get("memory_search"), undefined);
  assert.equal(daemon.engine.isRunning(session.sessionId), true);

  release();
  assert.equal((await active).text, "echo:in flight");
  await daemon.engine.runTurn({ conversationKey: "active", principal: ctx.principal, prompt: "next turn" });
  assert.equal(runTurn.mock.calls.at(-1)?.arguments[0].thinkingLevel, "low");

  const waitFor = async (predicate: () => boolean) => {
    const signal = AbortSignal.timeout(3000);
    while (!predicate()) await delay(10, undefined, { signal });
  };
  next.slack.botToken = "test-bot";
  next.slack.replyToMode = "first";
  next.permissions.cron.allowFrom = ["U1"];
  next.memory.enabled = true;
  save(next);
  await waitFor(() => threadTs() === "100.1");
  assert.equal((await cronStatus()).isError, false);
  assert.equal(daemon.memory.status().enabled, true);
  assert.ok(daemon.tools.get("memory_search"));

  const { replyToMode: _mode, ...slack } = next.slack;
  save({ ...next, slack: { ...slack, replyInThreads: false } });
  await waitFor(() => threadTs() === undefined);
});
