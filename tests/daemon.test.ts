import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setImmediate as settled } from "node:timers/promises";
import { promisify } from "node:util";
import test, { type TestContext } from "node:test";
import type { ObservationSignal, RunnerTurnResult, ToolCallContext } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";

const exec = promisify(execFile);
const pluginId = "fixture-medium";
const principal = { medium: "fixture", channelId: "room", chatType: "channel", userId: "user" } as const;

async function fixture(t: TestContext, sdkApiVersion = 1) {
  const root = await mkdtemp(join(tmpdir(), "ooda-daemon-test-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const configPath = join(root, "ooda.json");
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: root, stateDir: join(root, "state"), skillsDirs: [] });
  Object.assign(cfg.api, { port: 0, socketPath: join(root, "ooda.sock"), token: "fixture-token" });
  cfg.cron.heartbeat.enabled = false;
  cfg.runtime.backend = "fixture-model";
  cfg.plugins = [{ id: pluginId, package: pluginId, config: { copy: "first" } }];
  const pkg = join(root, "node_modules", pluginId);
  await mkdir(pkg, { recursive: true });
  const manifest = { id: pluginId, name: "Fixture", version: "0.1.0", sdkApiVersion, entry: "./main.js" };
  await writeFile(join(pkg, "package.json"), JSON.stringify({ type: "module" }));
  await writeFile(join(pkg, "ooda.plugin.json"), JSON.stringify(manifest));
  if (sdkApiVersion === 1) await writeFile(join(pkg, "main.js"), `
    export default {
      register({host, registerRunner, registerWakeContributor, registerObserver, registerTool, registerMedium}) {
        const state = { wake: [], observations: [], committed: [], deliveries: [], handles: [], reload: [] };
        registerObserver({ id: 'broken', offer() { throw Error('observer offline') } });
        registerObserver({ id: 'fixture', offer(signal) { state.observations.push(signal) } });
        registerWakeContributor({
          id: 'fixture', lanes: ['user', 'cron', 'subagent'], deadlineMs: 0,
          async contribute({lane, prompt}) {
            state.wake.push(lane);
            return { contextBlocks: ['wake-' + lane], systemPromptAdditions: ['wake-system'], noReplyHint: prompt === 'silent' };
          }
        });
        registerWakeContributor({id: 'slow', lanes: ['user'], deadlineMs: 5,
          contribute: () => new Promise(() => {}) });
        host.onMessageCommitted(({sessionId, eventId}) => {
          const branch = host.transcripts.readActiveBranch(sessionId);
          state.committed.push(branch.events.some((event) => event.eventId === eventId));
        });
        host.onConfigReload((_, plugin) => state.reload.push(plugin.copy));
        for (const id of ['fixture-model', 'codex-cli', 'claude-cli']) registerRunner({
          id, capabilities: {supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: false,
            enforcesHarnessToolList: true, supportsImages: false},
          async runTurn(req) {
            state.handles.push([id, req.nativeHandleId ?? null]);
            req.onEvent?.({ type: 'tool_end', toolCallId: 'tool-call', toolName: 'example', isError: false,
              durationMs: 1, summary: 'private-tool-output' });
            return {runId: req.runId, sessionId: req.sessionId, text: [req.prompt, ...req.wakeContextBlocks,
              req.systemPrompt.includes('wake-system') ? 'enriched' : 'plain'].join('|'), runner: id,
              model: 'fixture', nativeHandleId: id + '-thread', durationMs: 2, usage: {inputTokens: 7}};
          },
          async steer() { return false }, async abort() { return false }, async dispose() {},
        });
        registerTool({name: 'fixture_ingress', label: 'Ingress', description: 'Fixture ingress',
          parameters: {type: 'object'},
          async execute({ eventKey, sessionKey, prompt, runner }, {principal}) {
            const receipt = host.commitIngress({eventKey, sessionKey, prompt, principal, lane: 'user'});
            const result = receipt.accepted ? await host.dispatchTurn({
              sessionId: receipt.sessionId, sessionKey, prompt, principal, runner, lane: 'user',
            }) : null;
            return {content: [], details: {receipt, result}};
          }
        });
        registerTool({name: 'fixture_capture', label: 'State', description: 'Fixture state', parameters: { type: 'object' },
          async execute() { return { content: [], details: structuredClone(state) } }});
        registerMedium({id: 'fixture', async start() {}, async stop() {},
          async deliver(target, text) { state.deliveries.push({target, text}); return {messageId: 'platform-receipt'} }});
      }
    };
  `);
  await writeFile(configPath, JSON.stringify(cfg));
  return { cfg, configPath };
}

test("daemon loads a compiled node_modules plugin and unifies ingress, loopback, cron and subagents", { timeout: 12_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const { apiPort, apiSocket } = await daemon.start();
  assert.ok(apiPort && apiSocket);
  const base = `http://127.0.0.1:${apiPort}`;
  const headers = { authorization: "Bearer fixture-token", "content-type": "application/json" };
  assert.equal((await fetch(base + "/status")).status, 401);
  const body = await fetch(base + "/v1/turns", {
    method: "POST", headers, body: JSON.stringify({ sessionKey: "api:gate", prompt: "api-private" }),
  });
  assert.equal(body.status, 200);
  const apiResult: RunnerTurnResult = await body.json();
  assert.equal(apiResult.text, "api-private|plain");
  assert.deepEqual(daemon.transcripts.readActiveBranch(apiResult.sessionId)?.events.map(({ kind }) => kind), ["user", "assistant"]);
  const session = daemon.transcripts.getSession(apiResult.sessionId);
  assert.ok(session);

  const ctx: ToolCallContext = { agentId: cfg.agent.id, sessionId: session.sessionId, sessionKey: session.sessionKey,
    conversationId: session.conversationId, lane: "user", runId: "fixture-tool-run", principal, workspace: cfg.agent.workspace };
  const call = (name: string, args: Record<string, unknown> = {}) => daemon.tools.execute(name, args, ctx);
  const turn = { eventKey: "ingress:1", sessionKey: "fixture:gate", prompt: "private-user-prompt", runner: "codex-cli" };
  const first = await call("fixture_ingress", turn);
  assert.match(JSON.stringify(first.details?.result), /private-user-prompt\|wake-user\|enriched/);
  assert.match(JSON.stringify((await call("fixture_ingress", turn)).details?.receipt), /"accepted":false/);
  const canonical = daemon.transcripts.getSessionByKey(turn.sessionKey);
  assert.ok(canonical);
  await call("fixture_ingress", { ...turn, eventKey: "ingress:2", runner: "claude-cli" });
  const silent = await call("fixture_ingress", { ...turn, eventKey: "ingress:3", prompt: "silent" });
  assert.match(JSON.stringify(silent.details?.result), /"noReply":true/);
  assert.equal(daemon.transcripts.readVisibleDelta({ sessionId: canonical.sessionId }).events.length, 5);
  assert.equal(daemon.db.getBackendHandle(canonical.sessionId, "claude-cli")?.nativeHandleId, "claude-cli-thread");
  assert.equal(daemon.db.getBackendHandle(canonical.sessionId, "codex-cli")?.nativeHandleId, "codex-cli-thread");

  const job = daemon.cron.upsertJob({ name: "Parity", scheduleKind: "every", scheduleExpr: "5m", payloadKind: "agentTurn",
    payloadText: "cron-private", deliveryMode: "announce", deliveryMedium: "fixture", deliveryChannel: "room" });
  assert.equal((await daemon.cron.runNow(job.id)).status, "ok");
  const child = daemon.subagents.spawn({ parentSessionId: canonical.sessionId, principal, task: "child-private" });
  assert.equal((await daemon.subagents.wait(child.runId))?.resultText, "child-private|wake-subagent|enriched");
  await settled();

  const captured = (await call("fixture_capture")).details;
  assert.deepEqual(captured?.wake, ["user", "user", "user", "cron", "subagent"]);
  assert.deepEqual(captured?.committed, [true, true, true, true, true, true]);
  assert.deepEqual((captured?.handles as unknown[]).slice(1, 4), [
    ["codex-cli", null], ["claude-cli", null], ["codex-cli", "codex-cli-thread"],
  ]);
  assert.match(JSON.stringify(captured?.deliveries), /cron-private\|wake-cron\|enriched/);
  const observations = captured?.observations as ObservationSignal[];
  assert.deepEqual([...new Set(observations.map(({ kind }) => kind))].sort(), ["action", "child_run", "model", "turn"]);
  assert.doesNotMatch(JSON.stringify(observations), /private|wake-system|enriched|tool-call/);

  cfg.plugins = [{ ...cfg.plugins[0], config: { copy: "second" } }];
  const replacement = configPath + ".new";
  await writeFile(replacement, JSON.stringify(cfg));
  await rename(replacement, configPath);
  const reload = await fetch(base + "/v1/reload", { method: "POST", headers });
  assert.equal(reload.status, 200);
  assert.deepEqual((await reload.json()).restartRequired, []);
  assert.ok(((await call("fixture_capture")).details?.reload as string[]).includes("second"));
});

test("an incompatible manifest is rejected before loading its entry", async (t) => {
  const { cfg, configPath } = await fixture(t, 200);
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  await assert.rejects(daemon.start(), /targets OODA SDK API v200, but host requires v1/);
});

test("compiled daemon reloads on SIGHUP and compiled doctor reports effective permissions", { timeout: 12_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.config.hotReload = false;
  cfg.plugins = [];
  cfg.runtime.backend = "pi";
  cfg.permissions.deny = ["fixture:user:blocked"];
  const save = () => writeFile(configPath, JSON.stringify(cfg));
  await save();
  const doctor = await exec(process.execPath, ["dist/cli.js", "doctor", "--permissions", "--config", configPath]);
  assert.deepEqual(JSON.parse(doctor.stdout), cfg.permissions);

  const child = spawn(process.execPath, ["dist/main.js", "--config", configPath], { stdio: ["ignore", "pipe", "inherit"] });
  const exited = once(child, "exit");
  const output = createInterface({ input: child.stdout });
  t.after(async () => {
    output.close();
    child.kill("SIGTERM");
    await exited;
  });
  const next = output[Symbol.asyncIterator]();
  const started = await next.next();
  assert.equal(started.done, false);
  const boot = JSON.parse(started.value ?? "{}");
  assert.equal(boot.event, "ooda_daemon_started");
  cfg.runtime.model = "reloaded-model";
  await save();
  assert.equal(child.kill("SIGHUP"), true);
  assert.equal(JSON.parse((await next.next()).value ?? "{}").event, "ooda_config_reloaded");
  const status = await fetch(`http://127.0.0.1:${boot.apiPort}/status`, { headers: { authorization: "Bearer fixture-token" } });
  assert.equal((await status.json()).model, "reloaded-model");
});
