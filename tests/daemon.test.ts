import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import type { TurnRequest, TurnResult, TurnRunner } from "../src/types.ts";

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

test("OodaDaemon boots all subsystems, serves loopback API, indexes memory, and runs crons", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "ooda-daemon-test-"));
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
