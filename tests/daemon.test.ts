import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, rename, rm, unlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setImmediate as settled } from "node:timers/promises";
import { promisify } from "node:util";
import test, { type TestContext } from "node:test";
import type { IngestCommitReceipt, ObservationSignal, Principal, RunnerTurnResult, ToolCallContext } from "@unblocklabs/ooda-sdk";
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
      register({host, registerRunner, registerWakeContributor, registerObservationSink, registerTool, registerMedium}) {
        const state = { wake: [], observations: [], committed: [], deliveries: [], handles: [], reload: [] };
        registerObservationSink({ id: 'broken', offer() { throw Error('observer offline') } });
        registerObservationSink({ id: 'fixture', offer(signal) { state.observations.push(signal) } });
        registerWakeContributor({
          id: 'fixture', lanes: ['user', 'cron', 'subagent'], deadlineMs: 0,
          async contribute({lane}) {
            state.wake.push(lane);
            return { contextBlocks: ['wake-' + lane], systemPromptAdditions: ['wake-system'] };
          }
        });
        registerWakeContributor({id: 'slow', lanes: ['user'], deadlineMs: 5,
          contribute: () => new Promise(() => {}) });
        host.transcripts.onCommitted(({sessionId, eventId, kind, seq, conversationId, rewriteGeneration}) => {
          const branch = host.transcripts.readActiveBranch(sessionId);
          state.committed.push([kind, branch.conversation.conversationId === conversationId &&
            branch.rewriteGeneration === rewriteGeneration &&
            branch.events.some((event) => event.eventId === eventId && event.seq === seq && event.kind === kind)]);
        });
        registerTool({name: 'fixture_tool_context', label: 'Tool context', description: 'Expose the context for this run',
          parameters: {type: 'object'}, async execute(_, {signal, ...context}) {
            return {content: [], details: {...context, hasSignal: !!signal}};
          }});
        for (const id of ['fixture-model', 'codex-cli', 'claude-cli']) registerRunner({
          id, capabilities: {supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: false,
            enforcesHarnessToolList: true, supportsImages: false},
          async runTurn(req) {
            state.handles.push([id, req.nativeHandleId ?? null]);
            let details;
            if (req.prompt === 'probe') {
              req.principal.trustTier = 'tool_output';
              req.principal.userId = 'forged-runner-user';
              const tool = await host.executeTool('fixture_tool_context', {}, {
                runId: req.runId, toolCallId: 'host-call-42', signal: req.signal,
                sessionId: 'wrong-session', principal: {trustTier: 'tool_output'},
              });
              details = { context: tool.details, recent: req.recentEvents.map(({eventId}) => eventId),
                configExposed: 'config' in host, dbPathExposed: 'dbPath' in host.transcripts,
                executableListed: 'execute' in host.listTools(['fixture_tool_context'])[0] };
            }
            req.onEvent?.({ type: 'tool_end', toolCallId: 'tool-call', toolName: 'example', isError: false,
              durationMs: 1, summary: 'private-tool-output' });
            const text = details ? JSON.stringify(details) : req.prompt === 'silent' ? 'NO_REPLY' :
              [req.prompt, ...req.wakeContextBlocks, req.systemPrompt.includes('wake-system') ? 'enriched' : 'plain'].join('|');
            return {runId: req.runId, sessionId: req.sessionId, text, runner: id,
              model: 'fixture', nativeHandleId: id + '-thread', durationMs: 2, usage: {inputTokens: 7}};
          },
          async steer() { return false }, async abort() { return false }, async dispose() {},
        });
        registerTool({name: 'fixture_ingress', label: 'Ingress', description: 'Fixture ingress',
          parameters: {type: 'object'},
          async execute({ eventKey, sessionKey, prompt, runner, commitOnly }, {principal}) {
            const receipt = host.commitIngress({eventKey, sessionKey, prompt, principal, lane: 'user'});
            const result = receipt.accepted && !commitOnly ? await host.dispatchTurn({
              sessionId: receipt.sessionId, ingressEventId: receipt.eventId, sessionKey, prompt, principal, runner, lane: 'user',
            }) : null;
            return {content: [], details: {receipt, result}};
          }
        });
        registerTool({name: 'fixture_dispatch', label: 'Dispatch', description: 'Dispatch the supplied ingress receipt',
          parameters: {type: 'object'},
          async execute({sessionId, sessionKey, ingressEventId}) {
            const result = await host.dispatchTurn({sessionId, sessionKey, ingressEventId, prompt: 'probe',
              principal: {medium: 'forged', chatType: 'internal', userId: 'wrong-user', trustTier: 'internal'}, lane: 'api'});
            return {content: [], details: {result}};
          }});
        registerTool({name: 'fixture_closed_run', label: 'Closed run', description: 'Attempt a call after a run ends',
          parameters: {type: 'object'},
          async execute({runId}) { return host.executeTool('fixture_tool_context', {}, { runId }); }});
        registerTool({name: 'fixture_capture', label: 'State', description: 'Fixture state', parameters: { type: 'object' },
          async execute() { return { content: [], details: structuredClone(state) } }});
        registerMedium({id: 'fixture', async start() {}, async stop() {},
          async onConfigReload(plugin) { await new Promise((resolve) => setTimeout(resolve, 20)); state.reload.push(plugin.copy); },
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
  const child = daemon.subagents.spawn({ parentSessionId: canonical.sessionId, principal, task: "child-private", label: "fixture-child" });
  assert.equal((await daemon.subagents.wait(child.runId))?.resultText, "child-private|wake-subagent|enriched");
  await settled();

  const captured = (await call("fixture_capture")).details;
  assert.deepEqual(captured?.wake, ["user", "user", "user", "cron", "subagent"]);
  assert.deepEqual(captured?.committed, Array.from({ length: 6 }, () => [["user", true], ["assistant", true]]).flat());
  assert.deepEqual((captured?.handles as unknown[]).slice(1, 4), [
    ["codex-cli", null], ["claude-cli", null], ["codex-cli", "codex-cli-thread"],
  ]);
  assert.match(JSON.stringify(captured?.deliveries), /cron-private\|wake-cron\|enriched/);
  const observations = captured?.observations as ObservationSignal[];
  assert.deepEqual([...new Set(observations.map(({ kind }) => kind))].sort(), ["action", "child_run", "model", "turn"]);
  assert.ok(observations.some((signal) => signal.kind === "child_run" && signal.label === "fixture-child"));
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

test("SDK host binds delegated tool authority to the exact committed ingress and live run", async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.permissions.admin = ["fixture:user:user"];
  const daemon = new OodaDaemon(cfg, { configPath, localOnly: true });
  t.after(() => daemon.stop());
  await daemon.start();

  const admin = { ...principal, trustTier: "external_untrusted" as const, isBot: true };
  const origin = daemon.db.ensureSession({ sessionKey: "fixture:origin", principal });
  const ctx: ToolCallContext = { agentId: cfg.agent.id, sessionId: origin.sessionId, sessionKey: origin.sessionKey,
    conversationId: origin.conversationId, lane: "user", runId: "fixture-probe", principal: admin, workspace: cfg.agent.workspace };
  const sessionKey = "fixture:exact";
  const commit = async (eventKey: string, sender: Principal = admin) => {
    const { details } = await daemon.tools.execute("fixture_ingress", { eventKey, sessionKey, prompt: "same", commitOnly: true },
      { ...ctx, principal: sender });
    return details?.receipt as IngestCommitReceipt;
  };
  const first = await commit("probe:first");
  await commit("probe:second");
  const outsider = await commit("probe:outsider", { ...admin, userId: "outsider", trustTier: "trusted_operator" });
  const events = daemon.transcripts.readActiveBranch(first.sessionId)?.events;
  assert.deepEqual(events?.map((event) => event.trustTier), ["trusted_operator", "trusted_operator", "external_untrusted"]);
  assert.equal(events?.[0].visibility.isBot, true);
  assert.equal(events?.[2].eventId, outsider.eventId);

  const dispatch = (ingressEventId: string | undefined) => daemon.tools.execute("fixture_dispatch",
    { sessionId: first.sessionId, sessionKey, ingressEventId }, ctx);
  assert.equal((await dispatch("nonexistent")).isError, true);
  const { details } = await dispatch(first.eventId);
  const result = details?.result as RunnerTurnResult;
  assert.deepEqual(JSON.parse(result.text), {
    context: {
      agentId: cfg.agent.id, sessionId: first.sessionId, sessionKey, conversationId: first.conversationId,
      runId: result.runId, lane: "user", principal: { ...admin, trustTier: "trusted_operator" },
      workspace: cfg.agent.workspace, toolCallId: "host-call-42", hasSignal: true,
    },
    recent: [], configExposed: false, dbPathExposed: false, executableListed: false,
  });
  assert.equal((await daemon.tools.execute("fixture_closed_run", { runId: result.runId }, ctx)).isError, true);
});

test("an incompatible manifest is rejected before loading its entry", async (t) => {
  const { cfg, configPath } = await fixture(t, 200);
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  await assert.rejects(daemon.start(), /targets OODA SDK API v200, but host requires v1/);
});

test("a compiled entry is not imported without its disk manifest", async (t) => {
  const { cfg, configPath } = await fixture(t);
  const pkg = join(cfg.agent.workspace, "node_modules", pluginId);
  await unlink(join(pkg, "ooda.plugin.json"));
  await writeFile(join(pkg, "index.js"), "throw Error('entry must not run');");
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  await assert.rejects(daemon.start(), /Missing ooda.plugin.json/);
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
