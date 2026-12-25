import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { createHash, generateKeyPairSync, sign } from "node:crypto";
import { EventEmitter, once } from "node:events";
import fs from "node:fs";
import { access, chmod, mkdir, mkdtemp, rename, rm, stat, symlink, unlink, writeFile } from "node:fs/promises";
import { createServer, request } from "node:http";
import { syncBuiltinESMExports } from "node:module";
import { homedir, tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { DatabaseSync } from "node:sqlite";
import { setImmediate as settled, setTimeout as delay } from "node:timers/promises";
import { fileURLToPath, pathToFileURL } from "node:url";
import { promisify } from "node:util";
import test, { type TestContext } from "node:test";
import type { IngestCommitReceipt, ObservationSignal, Principal, RunnerTurnResult, ToolCallContext } from "@unblocklabs/ooda-sdk";
import { defaultConfig, findUnknownConfigKeys, loadConfig, loadEnvFileIfExists, redactConfig } from "../src/config.ts";
import { loadAuthoritySnapshot } from "../src/control-bundle.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { inspectPlugin } from "../src/plugins/loader.ts";
import { CURRENT_SCHEMA_VERSION, StateDb } from "../src/store/db.ts";
import { waitForChild } from "./helpers/subagents.ts";

const exec = promisify(execFile);
const cliEntry = fileURLToPath(new URL("../src/cli.ts", import.meta.url));
const daemonEntry = fileURLToPath(new URL("../src/main.ts", import.meta.url));
const pluginId = "fixture-medium";
const principal = { medium: "fixture", channelId: "room", chatType: "channel", userId: "user" } as const;

function unixRequest(socketPath: string, path: string, input?: object | null) {
  return new Promise<{ status?: number; body: string }>((resolve, reject) => {
    const req = request({ socketPath, path, ...(input !== undefined && { method: "POST" }),
      ...(input && { headers: { "content-type": "application/json" } }) }, async (res) => {
      try {
        let body = "";
        for await (const chunk of res.setEncoding("utf8")) body += chunk;
        resolve({ status: res.statusCode, body });
      } catch (err) { reject(err); }
    });
    req.once("error", reject);
    req.end(input == null ? undefined : JSON.stringify(input));
  });
}

test("init-config writes schema-valid fleet presets", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "ooda-config-presets-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const cli = (...args: string[]) => exec(process.execPath, [cliEntry, "init-config", ...args], { cwd: root });
  const cases = [
    {
      name: "autonomous-ops",
      recall: { scope: "audience", scopeByChatType: { direct: "all", internal: "all", channel: "audience" } },
      slack: undefined,
    },
    { name: "solo-ea", recall: { scope: "all" }, slack: { dmPolicy: "allowlist", groupPolicy: "disabled" } },
    {
      name: "team-channel", recall: { scope: "audience" },
      slack: { requireMention: true, wakeOnParticipatingThread: true, allowSilentReply: true },
    },
  ];
  for (const { name, recall, slack } of cases) {
    await t.test(name, async () => {
      const target = join(root, `${name}.json`);
      const args = name === "solo-ea" ? [target, "--preset", name] : ["--preset", name, target];
      await cli(...args);
      const { config } = loadConfig(target, { required: true });
      const memory = config.plugins.find(({ id }) => id === "unblock-memory");
      assert.equal(memory?.package, "@unblocklabs/unblock-memory");
      assert.deepEqual(memory.config?.sessionRecall, recall);
      const slackPlugin = config.plugins.find(({ id }) => id === "ooda-slack");
      if (slack) {
        assert.equal(slackPlugin?.package, "@unblocklabs/ooda-slack");
        assert.ok(slackPlugin.config);
        for (const [key, value] of Object.entries(slack)) assert.equal(slackPlugin.config[key], value, key);
      }
      if (name === "autonomous-ops") {
        assert.equal(config.permissions.mode, "autonomous");
        assert.equal(config.permissions.autoApproveRunnerPrompts, true);
        assert.equal(config.runtime.thinkingLevel, "low");
        assert.equal(config.runtime.contextStrategy, "append");
      }
    });
  }
});

test("init-config preserves the example without a preset and refuses invalid names or overwrites", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "ooda-init-config-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const cli = (...args: string[]) => exec(process.execPath, [cliEntry, "init-config", ...args], { cwd: root });
  const target = join(root, "ooda.json");
  const example = fs.readFileSync(new URL("../ooda.example.json", import.meta.url));
  await assert.rejects(cli("--preset", "unknown"), /Unknown preset: unknown\. Valid presets: autonomous-ops, solo-ea, team-channel/);
  await assert.rejects(cli("--preset"), /(?:missing[^\n]*preset|preset[^\n]*missing)/i);
  assert.deepEqual(fs.readdirSync(root), []);
  await cli();
  assert.deepEqual(fs.readFileSync(target), example);
  await assert.rejects(cli("--preset", "solo-ea"), /Refusing to overwrite existing/);
  assert.deepEqual(fs.readFileSync(target), example);
});

async function fixture(t: TestContext, sdkApiVersion = 1) {
  const root = await mkdtemp(join(tmpdir(), "ooda-daemon-test-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const configPath = join(root, "ooda.json");
  const cfg = defaultConfig();
  cfg.config.hotReload = false;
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
      register({host, registerRunner, registerWakeContributor, registerObservationSink, registerTool, registerMedium, registerService}) {
        const state = { wake: [], observations: [], committed: [], deliveries: [], deliveryContexts: [], handles: [], reload: [], ephemeral: [], restartPrompts: [], mediumLifecycle: [] };
        const mediumId = host.pluginConfig.medium ?? 'fixture';
        let connected = false;
        let finishDelivery;
        let stopDelivery;
        let finishReload;
        host.onEphemeralSessionEnded?.((event) => state.ephemeral.push(event));
        host.registerRpc('catalog', () => host.listToolCatalog?.());
        host.registerRpc('reload-authority', () => host.requestReload?.());
        let bootReload;
        host.registerRpc('boot-reload', () => bootReload);
        const boot = host.pluginConfig.boot;
        if (boot) registerService({ id: 'stall-startup',
          start() {
            console.log('fixture startup entered');
            if (boot === 'probe') return Promise.resolve();
            if (boot === 'reload') { bootReload = host.requestReload(); return Promise.resolve(); }
            if (boot === 'reject') void Promise.reject(Error('fixture unhandled'));
            if (boot === 'throw') setImmediate(() => { throw Error('fixture uncaught'); });
            return new Promise(() => setInterval(() => {}, 1000));
          },
          async stop() {},
        });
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
        registerWakeContributor({id: 'empty', lanes: ['cli'], contribute: () => null });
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
            const reply = text => ({ runId: req.runId, sessionId: req.sessionId, runner: id, model: 'fixture', durationMs: 1, text });
            if (req.prompt === 'Inspect reloaded prompt') return reply(req.systemPrompt);
            if (req.prompt === 'lost handle' && req.nativeHandleId) {
              throw Object.assign(Error('fixture lost its native handle'), { code: 'MISSING_NATIVE_HANDLE' });
            }
            if (req.prompt === 'failed after tool' && req.nativeHandleId) {
              req.onEvent?.({ type: 'tool_start', toolCallId: 'already-executed', toolName: 'example', args: {} });
              throw Object.assign(Error('thread not found after tool'), { code: 'MISSING_NATIVE_HANDLE' });
            }
            if (req.prompt === 'auth failure' && req.nativeHandleId) throw Error('upstream authentication session not found');
            if (req.prompt === 'failed after output' && req.nativeHandleId) {
              req.onEvent?.({ type: 'delta', text: 'partial answer' });
              throw Object.assign(Error('lost after output'), { code: 'MISSING_NATIVE_HANDLE' });
            }
            if (req.prompt === 'failed after abort' && req.nativeHandleId) {
              req.onEvent?.({ type: 'status', text: 'ready to abort' });
              throw Object.assign(Error('lost after abort'), { code: 'MISSING_NATIVE_HANDLE' });
            }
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
            if (req.prompt === 'slow CLI request' || req.prompt === 'disconnect probe') {
              if (req.prompt === 'disconnect probe') state.disconnectStarted = true;
              await new Promise(resolve => {
                const done = () => { clearTimeout(timer); req.signal.removeEventListener('abort', done); resolve(); };
                const timer = setTimeout(done, 1000);
                if (req.signal.aborted) done();
                else req.signal.addEventListener('abort', done, {once: true});
              });
              if (req.prompt === 'disconnect probe') state.disconnectAborted = req.signal.aborted;
            }
            if (req.prompt === 'Delegate this standalone check') {
              if (!req.allowedToolNames.includes('spawn_orchestrator')) return reply('Verified the receipt inline.');
              const spawned = await host.executeTool('spawn_orchestrator', {
                objective: 'Verify the standalone receipt', context: '',
              }, {runId: req.runId});
              if (spawned.isError) throw Error(JSON.stringify(spawned.content));
              return {runId: req.runId, sessionId: req.sessionId, runner: id, model: 'fixture', durationMs: 1, text: 'Checking.'};
            }
            if (req.prompt === 'Try CLI workers') {
              const spawn = (task, wakeOnComplete) => host.executeTool('sessions_spawn', {task, wakeOnComplete}, {runId: req.runId});
              const background = await spawn('Must not be admitted', true);
              const inline = await spawn('Verify inline', false);
              if (!background.isError || !JSON.stringify(background.content).includes('completion sink') || inline.isError) {
                throw Error(JSON.stringify({background, inline}));
              }
              const waited = await host.executeTool('subagents', {action: 'wait', runId: inline.structuredContent.runId}, {runId: req.runId});
              return reply(waited.details.completed[0].resultText);
            }
            if (req.lane === 'subagent' && req.prompt === 'Verify inline') return reply('Inline worker finished.');
            if (req.lane === 'subagent' && req.prompt.includes('Verify the standalone receipt')) {
              await new Promise(resolve => setTimeout(resolve, 100));
              req.signal.throwIfAborted();
              return {runId: req.runId, sessionId: req.sessionId, runner: id, model: 'fixture', durationMs: 100, text: 'receipt verified'};
            }
            if (req.prompt.includes('Internal child completion:') && req.prompt.includes('receipt verified')) {
              return {runId: req.runId, sessionId: req.sessionId, runner: id, model: 'fixture', durationMs: 1, text: 'Verified the receipt.'};
            }
            if (req.lane === 'subagent' && req.prompt.startsWith('Direct delivery proof: ')) {
              const proof = req.prompt.slice('Direct delivery proof: '.length);
              const origin = req.originPrincipal;
              if (proof.includes('parent')) return reply('The parent must post the complete answer: ' + proof);
              const intent = {
                operationId: 'direct:' + req.runId, sessionId: req.sessionId,
                runId: proof === 'wrong run' ? 'unrelated' : req.runId, medium: origin.medium,
                target: { channelId: origin.channelId, threadId: proof === 'wrong thread' ? 'elsewhere' : origin.threadId,
                  accountId: proof === 'wrong account' ? 'another-account' : origin.accountId },
                status: proof === 'unconfirmed' ? 'in_flight' : 'committed',
                platformReceipt: { action: proof === 'edited' ? 'update' : 'post', messageId: 'native-answer:' + req.runId },
              };
              if (proof !== 'missing') host.recordOutboundIntent(intent);
              if (proof === 'deleted' || proof === 'unconfirmed delete' || proof === 'different account delete') {
                host.recordOutboundIntent({
                  ...intent, operationId: 'delete:' + req.runId,
                  runId: 'cleanup:' + req.runId,
                  target: { channelId: origin.channelId, accountId: proof === 'different account delete' ? 'elsewhere' : origin.accountId },
                  status: proof === 'unconfirmed delete' ? 'unknown' : 'committed',
                  platformReceipt: { action: 'delete', messageId: intent.platformReceipt.messageId },
                });
              }
              return reply('The complete answer was posted directly.');
            }
            if (req.prompt.includes('Internal child completion:')) {
              if (req.prompt.includes('The complete answer was posted directly.')) return reply('NO_REPLY');
              if (req.prompt.includes('The parent must post the complete answer')) {
                const posted = await host.executeTool('fixture_post_answer', {
                  wrongThread: req.prompt.includes('wrong parent thread'),
                }, { runId: req.runId });
                if (posted.isError) throw Error(JSON.stringify(posted.content));
                return reply('NO_REPLY');
              }
            }
            if (req.prompt === 'Start restart probe') {
              state.restartPrompts.push({ system: req.systemPrompt });
              const spawned = await host.executeTool('spawn_orchestrator', {
                objective: 'Hold until restart', context: '', label: 'Restart probe',
              }, {runId: req.runId});
              if (spawned.isError) throw Error(JSON.stringify(spawned.content));
              return reply(spawned.structuredContent.runId);
            }
            if (req.lane === 'subagent' && req.prompt.includes('Hold until restart')) {
              const progress = await host.executeTool('report_progress', { phase: 'verify', summary: 'One check left.' }, {runId: req.runId});
              if (progress.isError) throw Error(JSON.stringify(progress.content));
              await new Promise(resolve => {
                if (req.signal.aborted) resolve();
                else req.signal.addEventListener('abort', resolve, {once: true});
              });
              return reply('');
            }
            if (req.prompt.startsWith('Cancel restart probe ')) {
              const cancelled = await host.executeTool('terminate_orchestrator', {
                runId: req.prompt.slice('Cancel restart probe '.length), reason: 'changed plans',
              }, {runId: req.runId});
              if (cancelled.isError) throw Error(JSON.stringify(cancelled.content));
              return reply('Cancelled.');
            }
            if (req.prompt.includes('Interrupted by daemon restart')) {
              state.restartPrompts.push({ system: req.systemPrompt, prompt: req.prompt, sessionId: req.sessionId });
              return reply('The restart interrupted my check. Want me to retry?');
            }
            if (req.prompt.startsWith('Internal orchestrator ledger reminder.')) {
              return reply(req.prompt.includes('Restart receipt check') ? 'NO_REPLY' : 'Work needs follow-up.');
            }
            const cliProbe = req.prompt === 'chat contract';
            const text = cliProbe
              ? JSON.stringify({ thinkingLevel: req.thinkingLevel, principal: req.principal, sessionKey: req.sessionKey, allowedToolNames: req.allowedToolNames })
              : details ? JSON.stringify(details) : req.prompt === 'silent' ? String.fromCharCode(96) + 'NO_REPLY' + String.fromCharCode(96) : req.prompt === 'queued user prompt' ? 'Codex B reply' :
              [req.prompt, ...req.wakeContextBlocks, req.systemPrompt.includes('wake-system') ? 'enriched' : 'plain'].join('|');
            const toolCalls = req.prompt === 'queued user prompt' ? Array.from({length: 6}, (_, n) => ({
              toolCallId: 'call-' + n, toolName: 'codex_lookup', args: { never: 'raw-tool-arguments' },
              resultText: 'foreign-result-' + n + ' ' + 'z'.repeat(16000), isError: false, durationMs: 1,
            })) : cliProbe ? [] : undefined;
            return {runId: req.runId, sessionId: req.sessionId, text, runner: id,
              model: 'fixture', nativeHandleId: id + '-thread', durationMs: 2, usage: {inputTokens: 7}, toolCalls};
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
            const result = await host.dispatchTurn({sessionId, sessionKey, ingressEventId, prompt: 'uncommitted',
              principal: {medium: 'forged', chatType: 'internal', userId: 'wrong-user', trustTier: 'internal'}, lane: 'api'});
            return {content: [], details: {result}};
          }});
        registerTool({name: 'fixture_closed_run', label: 'Closed run', description: 'Attempt a call after a run ends',
          parameters: {type: 'object'},
          async execute({runId}) { return host.executeTool('fixture_tool_context', {}, { runId }); }});
        registerTool({name: 'fixture_post_answer', label: 'Post answer', description: 'Post the complete answer directly',
          parameters: {type: 'object', properties: { wrongThread: { type: 'boolean' } }},
          async execute({ wrongThread }, {sessionId, runId, principal}) {
            const { medium, channelId, threadId, accountId } = principal;
            host.recordOutboundIntent({
              operationId: 'tool-post:' + runId, sessionId, runId, medium, status: 'committed',
              target: { channelId, threadId: wrongThread ? 'elsewhere' : threadId, accountId },
              platformReceipt: { action: 'post', messageId: 'tool-answer:' + runId },
            });
            return {content: []};
          }});
        registerTool({name: 'fixture_capture', label: 'State', description: 'Fixture state', parameters: { type: 'object' },
          async execute({ releaseDelivery, releaseReload }) {
            if (releaseDelivery) finishDelivery?.();
            if (releaseReload) finishReload?.();
            return { content: [], details: { ...structuredClone(state), pluginConfig: host.pluginConfig } };
          }});
        registerMedium({id: mediumId, async start() { connected = true; state.pendingOnStart = host.listPendingIngress?.(mediumId) },
          async stop() { connected = false; state.mediumLifecycle.push('stop'); stopDelivery?.(); },
          async previewDelivery(target, opts) {
            if (host.pluginConfig.stopReleasesCron) await new Promise((_, reject) => {
              const timer = setTimeout(() => reject(Error('preview did not receive shutdown signal')), 2000);
              opts?.signal?.addEventListener('abort', () => {
                clearTimeout(timer);
                reject(Error('preview observed cancellation'));
              }, { once: true });
              state.previewWaiting = true;
            });
            return { ...target, channelId: 'resolved-' + target.channelId };
          },
          async onConfigReload(plugin) {
            if (plugin.copy === 'hold') {
              state.reloadWaiting = true;
              await new Promise(resolve => { finishReload = resolve; });
              connected = true;
              state.mediumLifecycle.push('reactivated');
            }
            await new Promise((resolve) => setTimeout(resolve, 20));
            if (plugin.copy === 'reject') throw Error('fixture rejects update');
            state.reload.push(plugin.copy);
          },
          async deliver(target, text, opts) {
            if (!connected) throw Error('medium is offline');
            state.deliveries.push({target, text});
            const { signal, ...context } = opts ?? {};
            state.deliveryContexts.push(context);
            if (host.pluginConfig.stopReleasesCron) await new Promise((_, reject) => {
              finishDelivery = () => reject(Error('delivery was manually released'));
              stopDelivery = () => reject(Error(opts?.signal?.aborted
                ? 'transport stopped after cancellation' : 'transport stopped without cancellation'));
            });
            if (host.pluginConfig.holdDelivery) await new Promise((resolve) => { finishDelivery = resolve; });
            return {messageId: 'platform-receipt'};
          }});
      }
    };
  `);
  await writeFile(configPath, JSON.stringify(cfg));
  return { cfg, configPath };
}

test("disconnecting a Unix HTTP client aborts an in-flight plugin RPC", { timeout: 10_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  await writeFile(join(dirname(configPath), "node_modules", pluginId, "main.js"), `
    export default { register({ host }) {
      let slowSignal;
      host.registerRpc("signal-state", () => slowSignal?.aborted ?? null);
      host.registerRpc("slow", (_, { signal }) => {
        slowSignal = signal;
        return new Promise((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
      });
    }};
  `);
  cfg.runtime.backend = "pi";
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const { apiSocket } = await daemon.start();
  assert.ok(apiSocket);
  const path = `/v1/plugins/${pluginId}/rpc/`;
  const waitForSignal = async (expected: boolean) => {
    const deadline = Date.now() + 2_000;
    let aborted: boolean | null;
    do {
      const state = await unixRequest(apiSocket, path + "signal-state", { params: null });
      assert.equal(state.status, 200, state.body);
      aborted = JSON.parse(state.body).result;
      if (aborted === expected) return;
      await delay(10);
    } while (Date.now() < deadline);
    assert.equal(aborted, expected, "Unexpected slow RPC signal.aborted state");
  };
  const client = request({ socketPath: apiSocket, path: path + "slow", method: "POST",
    headers: { "content-type": "application/json" } });
  client.on("error", () => {}); // Destroying the in-flight request emits a socket error.
  try {
    client.end('{"params":null}');
    await waitForSignal(false);
    client.destroy();
    await waitForSignal(true);
  } finally { client.destroy(); }
});

test("shutdown drains a disconnected RPC's final SQLite write", { timeout: 5000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  await writeFile(join(dirname(configPath), "node_modules", pluginId, "main.js"), `
    import { access, writeFile } from "node:fs/promises";
    import { setTimeout as delay } from "node:timers/promises";
    export default { register({ host }) {
      host.registerRpc("drain", async ({ path, sessionId }, { signal }) => {
        const aborted = new Promise(resolve => signal.addEventListener("abort", resolve, { once: true }));
        await writeFile(path + "-entered", "");
        await aborted;
        await writeFile(path + "-cancelled", "");
        for (;;) {
          try { await access(path + "-release"); break; } catch { await delay(5); }
        }
        host.recordOutboundIntent({ operationId: "rpc-cleanup", sessionId, medium: "fixture",
          target: { channelId: "room" }, status: "committed" });
      });
    }};
  `);
  cfg.runtime.backend = "pi";
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const { apiSocket } = await daemon.start();
  assert.ok(apiSocket);
  const { sessionId } = daemon.db.ensureSession({ sessionKey: "rpc-cleanup", principal });
  const path = join(cfg.agent.workspace, "rpc");
  const waitFor = async (marker: string) => {
    while (!fs.existsSync(path + marker)) await delay(5, undefined, { signal: t.signal });
  };
  const client = request({ socketPath: apiSocket, path: `/v1/plugins/${pluginId}/rpc/drain`, method: "POST",
    headers: { "content-type": "application/json" } });
  client.on("error", () => {});
  try {
    client.end(JSON.stringify({ params: { path, sessionId } }));
    await waitFor("-entered");
    client.destroy();
    await waitFor("-cancelled");
    const stopping = daemon.stop();
    assert.equal(await Promise.race([stopping.then(() => "stopped"), delay(80, "pending")]), "pending");
  } finally {
    client.destroy();
    await writeFile(path + "-release", "");
    await daemon.stop();
  }
  const db = new DatabaseSync(daemon.db.dbPath, { readOnly: true });
  try {
    assert.equal(db.prepare("SELECT status FROM outbound_intents WHERE operation_id = 'rpc-cleanup'").get()?.status, "committed");
  } finally { db.close(); }
});

test("chat aliases preserve flags across Unix, HTTP, and local turns", async (t) => {
  const { cfg, configPath } = await fixture(t);
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const { apiPort } = await daemon.start();
  const cli = (...args: string[]) => exec(process.execPath, [cliEntry, "--config", configPath, ...args]);
  const prompt = "chat contract";
  const userId = "U09FU0EL0JD";
  const read = (stdout: string) => {
    const turn: RunnerTurnResult = JSON.parse(stdout);
    assert.ok(turn.sessionId && turn.runId);
    assert.equal(typeof turn.durationMs, "number");
    assert.equal(turn.usage?.inputTokens, 7);
    assert.deepEqual(turn.toolCalls, []);
    return { turn, request: JSON.parse(turn.text) };
  };
  const ask = async () => read((await cli("ask", "--message", prompt, "--thinking", "low", "--user", userId,
    "--new", "--json", "--timeout", "0")).stdout);
  const first = await ask();
  const second = await ask();
  assert.match(first.request.sessionKey, /^cli:\d+-[\w-]+$/);
  assert.notEqual(first.request.sessionKey, second.request.sessionKey);
  assert.notEqual(first.turn.sessionId, second.turn.sessionId);
  assert.equal(first.request.thinkingLevel, "low");
  assert.equal(first.request.principal.userId, userId);
  assert.equal(first.request.principal.medium, "cli");

  const fixed = read((await cli("chat", "--prompt", prompt, "--thinking", "off", "--json",
    "--new", "--session", first.request.sessionKey)).stdout);
  assert.equal(fixed.turn.sessionId, first.turn.sessionId);
  assert.equal(fixed.request.thinkingLevel, "off");
  await assert.rejects(cli("chat", "slow CLI request", "--timeout", "0.03"), /Agent turn timed out after 0.03s/);

  const post = (thinking: object) => fetch(`http://127.0.0.1:${apiPort}/v1/turns`, {
    method: "POST", headers: { authorization: "Bearer fixture-token", "content-type": "application/json" },
    body: JSON.stringify({ prompt, userId, ...thinking }),
  });
  for (const [flags, expected] of [[{ thinking: "medium" }, "medium"],
    [{ thinking: "low", thinkingLevel: "high" }, "high"]] as const) {
    const response = await post(flags);
    assert.equal(response.status, 200);
    const { request } = read(await response.text());
    assert.equal(request.thinkingLevel, expected);
    assert.equal(request.principal.userId, userId);
    assert.equal(request.principal.medium, "api");
  }
  assert.equal((await post({ thinking: "unrecognized" })).status, 400);
  assert.equal((await post({ timeoutSec: -1 })).status, 400);

  const disconnected = new AbortController();
  const request = fetch(`http://127.0.0.1:${apiPort}/v1/turns`, {
    method: "POST", headers: { authorization: "Bearer fixture-token", "content-type": "application/json" },
    body: JSON.stringify({ prompt: "disconnect probe", sessionKey: "api:disconnect" }), signal: disconnected.signal,
  });
  const watchdog = AbortSignal.timeout(5000);
  let session = daemon.db.getSessionByKey("api:disconnect");
  let started = false;
  while (!session || !started) {
    await delay(5, undefined, { signal: watchdog });
    session = daemon.db.getSessionByKey("api:disconnect");
    if (session) {
      const probe = await daemon.tools.execute("fixture_capture", {}, {
        sessionId: session.sessionId, sessionKey: session.sessionKey, conversationId: session.conversationId,
        agentId: cfg.agent.id, workspace: cfg.agent.workspace, principal, lane: "api", runId: "capture-started",
      });
      started = probe.details?.disconnectStarted === true;
    }
  }
  disconnected.abort();
  await assert.rejects(request, { name: "AbortError" });
  while (daemon.engine.isRunning(session.sessionId)) await delay(5, undefined, { signal: watchdog });
  const captured = await daemon.tools.execute("fixture_capture", {}, {
    sessionId: session.sessionId, sessionKey: session.sessionKey, conversationId: session.conversationId,
    agentId: cfg.agent.id, workspace: cfg.agent.workspace, principal, lane: "api", runId: "capture-disconnect",
  });
  assert.equal(captured.details?.disconnectAborted, true);

  await daemon.stop();
  await assert.rejects(cli("chat", "slow CLI request", "--timeout", "0.03"), /Agent turn timed out after 0.03s/);
  const local = read((await cli("agent", prompt, "--thinking", "minimal", "--user", userId, "--json")).stdout);
  assert.equal(local.request.thinkingLevel, "minimal");
  assert.equal(local.request.principal.userId, userId);
  assert.equal(local.request.sessionKey, "cli:default");
});

test("API turn policies fail closed in scoped mode and only the Unix-socket operator may override runner or model", async (t) => {
  for (const [mode, apiPolicy] of [["legacy", undefined], ["scoped", undefined], ["scoped", "api-tools"]] as const) {
    await t.test(`${mode}: ${apiPolicy ?? "default"}`, async (t) => {
      const { cfg, configPath } = await fixture(t);
      cfg.permissions.admin = ["operator"];
      if (mode === "scoped") cfg.toolAccess = [{ who: ["*"], policy: "full" }];
      if (apiPolicy) {
        cfg.api.policyName = apiPolicy;
        cfg.toolPolicies = { [apiPolicy]: { allow: ["fixture_tool_context"] } };
      }
      await writeFile(configPath, JSON.stringify(cfg));
      const daemon = new OodaDaemon(loadConfig(configPath).config, { configPath });
      t.after(() => daemon.stop());
      const { apiPort, apiSocket } = await daemon.start();
      assert.ok(apiPort && apiSocket);
      const post = (body: object) => fetch(`http://127.0.0.1:${apiPort}/v1/turns`, {
        method: "POST", headers: { authorization: "Bearer fixture-token", "content-type": "application/json" },
        body: JSON.stringify({ prompt: "chat contract", ...body }),
      });
      const completed = await post({ userId: "operator" });
      assert.equal(completed.status, 200);
      const { allowedToolNames, principal } = JSON.parse((await completed.json() as RunnerTurnResult).text);
      assert.notEqual(principal.trustTier, "trusted_operator");
      if (apiPolicy) assert.deepEqual(allowedToolNames, ["fixture_tool_context"]);
      else if (mode === "scoped") assert.deepEqual(allowedToolNames, []);
      else assert.ok(allowedToolNames.includes("fixture_tool_context"));
      for (const override of [{ runner: "codex-cli" }, { backend: "claude-cli" }, { model: "fixture" }]) {
        assert.equal((await post({ ...override, lane: "cli", userId: "operator" })).status, 403);
      }
      const local = await unixRequest(apiSocket, "/v1/turns", { lane: "cli", prompt: "chat contract", runner: "codex-cli", model: "fixture" });
      assert.equal(local.status, 200);
      assert.equal(JSON.parse(local.body).runner, "codex-cli");
    });
  }
});

test("denied ingress cannot write into an existing shared session before dispatch", async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.permissions.deny = ["slack:T1:UBAD"];
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  await daemon.start();
  const sender = { ...principal, medium: "slack", workspaceId: "T1", userId: "UGOOD", senderVerified: true };
  const shared = { sessionKey: "slack:shared-thread", lane: "user" as const, principal: sender };
  const { sessionId } = await daemon.engine.runTurn({ ...shared, prompt: "A permitted message" });
  const forbidden = { ...shared, principal: { ...sender, userId: "UBAD", senderVerified: false }, prompt: "Denied text" };
  assert.throws(() => daemon.engine.commitIngress({ ...forbidden, eventKey: "denied-shared-event" }), /permissions.deny/);
  await assert.rejects(daemon.engine.runTurn(forbidden), /permissions.deny/);
  const next = await daemon.engine.runTurn({ ...shared, prompt: "The next permitted message" });
  assert.equal(next.sessionId, sessionId);
  const events = daemon.transcripts.readActiveBranch(sessionId)?.events.filter(({ kind }) => kind === "user");
  assert.deepEqual(events?.map(({ payload }) => payload.text), ["A permitted message", "The next permitted message"]);
});

test("standalone ask answers inline by default and, with cliOrchestration, stays alive through its child completion reply", { timeout: 12_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  const input = [cliEntry, "--config", configPath, "ask", "Delegate this standalone check", "--new"];
  assert.equal((await exec(process.execPath, input)).stdout, "Verified the receipt inline.\n");
  cfg.subagents.cliOrchestration = true;
  await writeFile(configPath, JSON.stringify(cfg));
  const { stdout, stderr } = await exec(process.execPath, input);
  assert.equal(stdout, "Checking.\nVerified the receipt.\n");
  const timings = stderr.split("\n").filter((line) => line.startsWith('{"kind":"wake_contributor"')).map((line) => JSON.parse(line));
  const timing = timings.find(({ contributorId }) => contributorId === "fixture");
  assert.ok(timing);
  assert.ok(typeof timing.runId === "string" && timing.runId.length && timing.durationMs >= 0);
  assert.equal(timing.ts, new Date(timing.ts).toISOString());
  assert.equal(timing.chars, "wake-subagent".length + "wake-system".length);
  const empty = timings.find(({ contributorId }) => contributorId === "empty");
  assert.equal(empty?.outcome, "empty");
  assert.equal(empty?.chars, 0);
  const json: RunnerTurnResult = JSON.parse((await exec(process.execPath, [...input, "--json"])).stdout);
  assert.equal(json.text, "Verified the receipt.");
});

test("daemon-connected chat returns the inline answer without a completion sink", { timeout: 12_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  await daemon.start();
  const { stdout } = await exec(process.execPath, [cliEntry, "--config", configPath, "chat",
    "Delegate this standalone check", "--new", "--json"]);
  const reply: RunnerTurnResult = JSON.parse(stdout);
  assert.equal(reply.text, "Verified the receipt inline.");
  assert.ok(daemon.db.getSessionById(reply.sessionId), "the CLI used the resident daemon");
  assert.deepEqual(daemon.db.listDescendantSessionIds(reply.sessionId), []);
  const workers: RunnerTurnResult = JSON.parse((await exec(process.execPath, [cliEntry, "--config", configPath, "chat",
    "Try CLI workers", "--new", "--json"])).stdout);
  assert.equal(workers.text, "Inline worker finished.");
  assert.deepEqual(daemon.subagents.list(workers.sessionId).map(({ task, status }) => [task, status]), [["Verify inline", "completed"]]);
});

test("codemode config merges partial JSON and environment overrides without dropping zero", async (t) => {
  for (const name of ["OODA_CODEMODE_MODE", "OODA_CODEMODE_INLINE_BUDGET", "OODA_CODEMODE_MAX_WORKERS",
    "OODA_CODEMODE_DEFAULT_TIMEOUT_MS", "OODA_CODEMODE_MAX_TIMEOUT_MS", "OODA_CODEMODE_MAX_RESULT_CHARS", "OODA_MAX_RETAINED_IMAGES", "OODA_MAX_WARM_IMAGES",
    "OODA_CODEMODE_MAX_OUTPUT_TOKENS", "OODA_CODEMODE_MODELS", "OODA_CODEMODE_JOURNAL_NESTED", "OODA_CODEMODE_SPILL_RETENTION_SEC", "PI_CODEMODE_MAX_WORKERS",
    "OODA_CODEMODE_EXTRA_DIRECT_TOOLS"]) {
    const saved = process.env[name];
    t.after(() => { if (saved === undefined) delete process.env[name]; else process.env[name] = saved; });
    delete process.env[name];
  }
  const root = await mkdtemp(join(tmpdir(), "ooda-codemode-config-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const configPath = join(root, "ooda.json");
  const read = () => loadConfig(configPath).config.runtime.codemode;
  const directTools = ["process", "read_file", "write_file", "edit_file", "subagents", "report", "sessions_spawn", "report_progress", "skills_read"];
  assert.deepEqual(read(), { mode: "off", inlineBudget: 3000, maxWorkers: 4, maxOutputTokens: 0,
    defaultTimeoutMs: 0, maxTimeoutMs: 0, maxResultChars: 0, spillRetentionSec: 86_400, models: false, journalNested: "mutating", directTools });
  assert.equal(loadConfig(configPath).config.runtime.maxRetainedImages, 8);
  assert.equal(loadConfig(configPath).config.runtime.maxWarmImages, 40);
  await writeFile(configPath, JSON.stringify({ runtime: { maxRetainedImages: 3, maxWarmImages: 12,
    codemode: { mode: "on", inlineBudget: 0, maxWorkers: 0, maxOutputTokens: 10000, defaultTimeoutMs: 250, maxTimeoutMs: 500,
      maxResultChars: 900, spillRetentionSec: 60 } } }));
  assert.deepEqual(read(), { mode: "on", inlineBudget: 0, maxWorkers: 0, maxOutputTokens: 10000,
    defaultTimeoutMs: 250, maxTimeoutMs: 500, maxResultChars: 900, spillRetentionSec: 60, models: false, journalNested: "mutating", directTools });
  assert.equal(loadConfig(configPath).config.runtime.maxRetainedImages, 3);
  assert.equal(loadConfig(configPath).config.runtime.maxWarmImages, 12);
  Object.assign(process.env, {
    OODA_CODEMODE_MODE: "only", OODA_CODEMODE_INLINE_BUDGET: "160", OODA_CODEMODE_MAX_WORKERS: "8",
    OODA_CODEMODE_MAX_OUTPUT_TOKENS: "0", OODA_CODEMODE_MODELS: "true", OODA_CODEMODE_JOURNAL_NESTED: "all",
    OODA_CODEMODE_DEFAULT_TIMEOUT_MS: "0", OODA_CODEMODE_MAX_RESULT_CHARS: "0", OODA_MAX_RETAINED_IMAGES: "0",
    OODA_MAX_WARM_IMAGES: "0", OODA_CODEMODE_SPILL_RETENTION_SEC: "0",
  });
  assert.deepEqual(read(), { mode: "only", inlineBudget: 160, maxWorkers: 8, maxOutputTokens: 0,
    defaultTimeoutMs: 0, maxTimeoutMs: 500, maxResultChars: 0, spillRetentionSec: 0, models: true, journalNested: "all", directTools });
  assert.equal(loadConfig(configPath).config.runtime.maxRetainedImages, 0);
  assert.equal(loadConfig(configPath).config.runtime.maxWarmImages, 0);
  process.env.PI_CODEMODE_MAX_WORKERS = "0";
  assert.equal(read().maxWorkers, 0);
  process.env.OODA_CODEMODE_EXTRA_DIRECT_TOOLS = "macos_desktop, macos_exec";
  assert.deepEqual([read().directTools, read().extraDirectTools], [directTools, ["macos_desktop", "macos_exec"]]);
  process.env.OODA_CODEMODE_MODELS = "maybe";
  assert.throws(read, /Invalid ooda config section: runtime/);
});

test("config helpers preserve env precedence, report typos in known sections, and redact secrets", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "ooda-config-helpers-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  for (const key of ["OODA_STREAM_IDLE_TIMEOUT_SEC", "OODA_TEST_CONFIG_TOKEN", "OODA_TEST_CONFIG_PASSWORD"]) {
    const value = process.env[key];
    t.after(() => { if (value === undefined) delete process.env[key]; else process.env[key] = value; });
    delete process.env[key];
  }
  assert.equal(loadConfig(undefined, { authored: "{}" }).config.runtime.streamIdleTimeoutSec, 180);
  process.env.OODA_TEST_CONFIG_TOKEN = "from-shell";
  const envPath = join(dir, ".env");
  loadEnvFileIfExists(envPath);
  await writeFile(envPath, [
    "OODA_STREAM_IDLE_TIMEOUT_SEC=0 # disable stream timeout",
    "OODA_TEST_CONFIG_TOKEN=from-file",
    'OODA_TEST_CONFIG_PASSWORD="quoted # password"',
  ].join("\n"));
  loadEnvFileIfExists(envPath);
  const raw = {
    runtime: { streamIdleTimoutSec: 21, providers: { "codex-lb": { apiKey: "raw-key" } } },
    subagents: { wakePrompt: "custom", profiles: { worker: { bootstrapFiles: [{ path: "WORKER.md", privateOnly: true }] } } },
    service: { logMaxBytes: 0 },
    update: { keepReleases: 0, healthTimeoutSec: 0 },
    plugins: [{ id: "sample", package: "sample", enabled: false, enabledTypo: true, config: {
      BotToken: "${OODA_TEST_CONFIG_TOKEN}", appToken: "", headers: { authorization: "${OODA_TEST_CONFIG_PASSWORD}" },
    } }],
  };
  assert.deepEqual(findUnknownConfigKeys(raw), ["runtime.streamIdleTimoutSec", "plugins.0.enabledTypo"]);
  const configPath = join(dir, "ooda.json");
  await writeFile(configPath, JSON.stringify(raw));
  const { config } = loadConfig(configPath, { required: true });
  assert.equal(config.runtime.streamIdleTimeoutSec, 0);
  assert.deepEqual(config.service, { label: "ai.unblocklabs.ooda-harness", logMaxBytes: 0 });
  assert.deepEqual(config.update, { keepReleases: 0, healthTimeoutSec: 0 });
  const plugin = config.plugins[0].config;
  assert.deepEqual(plugin, { BotToken: "from-shell", appToken: "", headers: { authorization: "quoted # password" } });
  assert.deepEqual(redactConfig(plugin), { BotToken: "[REDACTED]", appToken: "", headers: { authorization: "[REDACTED]" } });
  assert.equal(plugin?.BotToken, "from-shell");
  assert.deepEqual(redactConfig(raw.plugins[0].config), raw.plugins[0].config);
});

test("streamFirstTokenTimeoutSec defaults above the idle timeout, takes 0 and an env override, and rejects negatives", (t) => {
  const key = "OODA_STREAM_FIRST_TOKEN_TIMEOUT_SEC";
  const previous = process.env[key];
  t.after(() => { if (previous === undefined) delete process.env[key]; else process.env[key] = previous; });
  delete process.env[key];
  const read = (streamFirstTokenTimeoutSec?: number) =>
    loadConfig(undefined, { authored: JSON.stringify({ runtime: { streamFirstTokenTimeoutSec } }) }).config.runtime;
  assert.equal(read().streamFirstTokenTimeoutSec, 360);
  assert.ok(read().streamFirstTokenTimeoutSec > read().streamIdleTimeoutSec);
  assert.equal(read(0).streamFirstTokenTimeoutSec, 0);
  // Unset, it never undercuts the idle timeout; set, it is used as is.
  const derived = (streamIdleTimeoutSec: number, streamFirstTokenTimeoutSec?: number) => loadConfig(undefined, { authored:
    JSON.stringify({ runtime: { streamIdleTimeoutSec, streamFirstTokenTimeoutSec } }) }).config.runtime.streamFirstTokenTimeoutSec;
  assert.deepEqual([derived(0), derived(900), derived(30), derived(900, 0), derived(900, 60), derived(0, 360)], [0, 900, 360, 0, 60, 360]);
  assert.throws(() => read(-1), /Invalid ooda config section: runtime/);
  process.env[key] = "0";
  assert.equal(read(30).streamFirstTokenTimeoutSec, 0);
  process.env[key] = "45";
  assert.equal(derived(900), 45);
});

test("stream stall retry config has defaults, env overrides, and rejects invalid values", (t) => {
  const keys = ["OODA_STREAM_STALL_MAX_RETRIES", "OODA_STREAM_STALL_RETRY_DELAY_MS"] as const;
  for (const key of keys) {
    const value = process.env[key];
    t.after(() => { if (value === undefined) delete process.env[key]; else process.env[key] = value; });
    delete process.env[key];
  }
  const read = (authored = "{}") => loadConfig(undefined, { authored }).config.runtime;
  assert.deepEqual([read().streamStallMaxRetries, read().streamStallRetryDelayMs], [2, 2000]);
  const authored = JSON.stringify({ runtime: { streamStallMaxRetries: 5, streamStallRetryDelayMs: 0 } });
  assert.deepEqual([read(authored).streamStallMaxRetries, read(authored).streamStallRetryDelayMs], [5, 0]);
  process.env.OODA_STREAM_STALL_MAX_RETRIES = "0";
  process.env.OODA_STREAM_STALL_RETRY_DELAY_MS = "750";
  assert.deepEqual([read(authored).streamStallMaxRetries, read(authored).streamStallRetryDelayMs], [0, 750]);
  for (const [key, value] of [[keys[0], "-1"], [keys[0], "1.5"], [keys[1], "-5"], [keys[1], "soon"]] as const) {
    process.env[key] = value;
    assert.throws(() => read(), /Invalid ooda config section: runtime/, `${key}=${value}`);
    delete process.env[key];
  }
});

test("config display hides nested credentials, URL userinfo and CLI secrets", () => {
  const redact = "[REDACTED]";
  assert.deepEqual(redactConfig({
    headers: { Cookie: "sid=cleartext", Authorization: "Bearer cleartext", "X-API-Key": "${API_KEY}" },
    credentials: ["cleartext", "${USER}", "", { user: "alice", password: "cleartext" }],
    passphrase: 123456, apiKey: false, token: null, secret: undefined, port: 3000,
    endpoint: "https://alice:cleartext@host/path",
    placeholder: "https://${USERINFO}@host/path",
    plugins: [{ config: { endpoints: [
      "https://host/path?access_key=fixture&q=visible&access_token=cleartext&%53IG=cleartext&token=${TOKEN}#accesskey=fixture",
      "https://host/path?page=1&region=us-east-1&accessToken=cleartext&X-Amz-Signature=cleartext&X-Amz-Security-Token=cleartext#access_token=cleartext&state=123",
      "https://api.example/Products('abc')?access_key=CANARY",
      "https://api.example/Products('North West')?access_key=CANARY",
      "https://api.example/Products('See https://docs.example')?access_key=CANARY",
      "https://host/?next=https%3A//user:cleartext@inner.example/&cb=%2Fpath%3Faccess_token%3Dcleartext&q=%3Faccess_token%3Dcleartext&f=%23access_token%3Dcleartext",
      'https://host/?next=https%3a%2f%2f${USERINFO}@inner.example/&cb=%2fpath%3faccess_token%3d%24%7BTOKEN%7D',
    ] } }],
    args: ["serve", "--api-key", "cleartext", "--token=${CLI_TOKEN}", "--password=cleartext", "--secret", "",
      "-H", "Authorization: Bearer cleartext", "--header=X-API-Key: cleartext", "--header", "Accept: application/json"],
  }), {
    headers: { Cookie: redact, Authorization: redact, "X-API-Key": "${API_KEY}" },
    credentials: [redact, "${USER}", "", { user: redact, password: redact }],
    passphrase: redact, apiKey: redact, token: null, secret: undefined, port: 3000,
    endpoint: "https://[REDACTED]@host/path",
    placeholder: "https://${USERINFO}@host/path",
    plugins: [{ config: { endpoints: [
      "https://host/path?access_key=[REDACTED]&q=visible&access_token=[REDACTED]&%53IG=[REDACTED]&token=${TOKEN}#accesskey=[REDACTED]",
      "https://host/path?page=1&region=us-east-1&accessToken=[REDACTED]&X-Amz-Signature=[REDACTED]&X-Amz-Security-Token=[REDACTED]#access_token=[REDACTED]&state=123",
      "https://api.example/Products('abc')?access_key=[REDACTED]",
      "https://api.example/Products('North West')?access_key=[REDACTED]",
      "https://api.example/Products('See https://docs.example')?access_key=[REDACTED]",
      "https://host/?next=https%3A%2F%2F%5BREDACTED%5D%40inner.example%2F&cb=%2Fpath%3Faccess_token%3D%5BREDACTED%5D&q=%3Faccess_token%3D%5BREDACTED%5D&f=%23access_token%3D%5BREDACTED%5D",
      'https://host/?next=https%3a%2f%2f${USERINFO}@inner.example/&cb=%2fpath%3faccess_token%3d%24%7BTOKEN%7D',
    ] } }],
    args: ["serve", "--api-key", redact, "--token=${CLI_TOKEN}", "--password=[REDACTED]", "--secret", "",
      "-H", "Authorization: [REDACTED]", "--header=X-API-Key: [REDACTED]", "--header", "Accept: application/json"],
  });
});

test("startup fingerprint attests the bytes loaded even if the config is replaced before construction", async (t) => {
  const { cfg, configPath } = await fixture(t);
  // Invalid UTF-8 is valid inside a decoded JSON string but must not be
  // hashed as a replacement character.
  const raw = Buffer.from(JSON.stringify({ ...cfg, runtime: { ...cfg.runtime, model: "model-\u00ff" } }), "latin1");
  await writeFile(configPath, raw);
  const loaded = loadConfig(configPath);
  await writeFile(configPath, JSON.stringify({ ...cfg, runtime: { ...cfg.runtime, model: "replacement" } }));
  const daemon = new OodaDaemon(loaded.config, loaded);
  t.after(() => daemon.stop());
  await daemon.start();
  assert.equal(daemon.status().model, "model-\ufffd");
  assert.equal(daemon.status().configFingerprint, createHash("sha256").update(raw).digest("hex"));
  assert.equal(loadConfig(configPath + ".missing").configFingerprint, null);
});

test("authored paths are relative to the config file", async (t) => {
  const { configPath } = await fixture(t);
  const root = dirname(configPath);
  const { config } = loadConfig(configPath, { authored: JSON.stringify({
    agent: { workspace: "./work", stateDir: "state", skillsDirs: ["skills", "/absolute", "~/skills"] },
    api: { socketPath: "state/api.sock" },
    runtime: { claudeCli: { configDir: "claude" }, codexCli: { codexHome: "codex" } },
  }) });
  assert.equal(config.agent.workspace, join(root, "work"));
  assert.equal(config.agent.stateDir, join(root, "state"));
  assert.deepEqual(config.agent.skillsDirs, [join(root, "skills"), "/absolute", join(homedir(), "skills")]);
  assert.equal(config.api.socketPath, join(root, "state/api.sock"));
  assert.equal(config.runtime.claudeCli.configDir, join(root, "claude"));
  assert.equal(config.runtime.codexCli.codexHome, join(root, "codex"));
});

test("daemon loads a compiled node_modules plugin and unifies ingress, loopback, cron and subagents", { timeout: 12_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.plugins.push({ id: "disabled", package: "not-installed", enabled: false });
  await writeFile(configPath, JSON.stringify(cfg));
  const { config, configFingerprint } = loadConfig(configPath);
  const daemon = new OodaDaemon(config, { configPath, configFingerprint });
  t.after(() => daemon.stop());
  const { apiPort, apiSocket } = await daemon.start();
  assert.ok(apiPort && apiSocket);
  const base = `http://127.0.0.1:${apiPort}`;
  const headers = { authorization: "Bearer fixture-token", "content-type": "application/json" };
  const status = async (): Promise<ReturnType<OodaDaemon["status"]>> => {
    const response = await fetch(base + "/status", { headers });
    assert.equal(response.status, 200);
    return response.json();
  };
  const startup = await status();
  assert.equal(startup.pid, process.pid);
  assert.equal(startup.configPath, configPath);
  assert.equal(startup.schemaVersion, CURRENT_SCHEMA_VERSION);
  assert.equal(startup.runtimePath, fs.realpathSync(fileURLToPath(new URL("..", import.meta.url))));
  assert.equal(startup.configFingerprint, createHash("sha256").update(fs.readFileSync(configPath)).digest("hex"));
  const unixStatus = await unixRequest(apiSocket, "/status");
  assert.equal(unixStatus.status, 200);
  assert.equal(JSON.parse(unixStatus.body).configFingerprint, startup.configFingerprint);
  for (const authorization of [undefined, "Bearer wrong"]) {
    const response = await fetch(base + "/status", { headers: authorization ? { authorization } : undefined });
    assert.equal(response.status, 200);
    assert.deepEqual(Object.keys(await response.json()).sort(), ["agent", "ok", "pid", "uptimeSec", "version"]);
  }
  assert.deepEqual(startup.plugins, [
    { id: pluginId, package: pluginId, version: "0.1.0", enabled: true, loaded: true },
    { id: "disabled", package: "not-installed", version: null, enabled: false, loaded: false },
  ]);
  assert.equal((await fetch(base + "/health")).status, 200);
  assert.equal((await fetch(base + "/v1/turns", { method: "POST", headers: { "content-type": "application/json" } })).status, 401);
  const apiKey = "api:gate/space test";
  const body = await fetch(base + "/v1/turns", {
    method: "POST", headers, body: JSON.stringify({ sessionKey: apiKey, prompt: "api-private" }),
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
  const cronRun = await daemon.cron.runNow(job.id);
  assert.equal(cronRun.status, "ok");
  const child = daemon.subagents.spawn({ parentSessionId: canonical.sessionId, principal, task: "child-private", label: "fixture-child" });
  assert.equal(daemon.status().runningChildRuns, 1);
  assert.equal((await waitForChild(daemon.subagents, child.runId))?.resultText, "child-private|wake-subagent|enriched");
  await settled();
  assert.equal(daemon.status().runningChildRuns, 0);

  const captured = (await call("fixture_capture")).details;
  assert.deepEqual(captured?.wake, ["user", "user", "user", "cron", "subagent"]);
  const turnCommits = [["user", true], ["assistant", true]];
  assert.deepEqual(captured?.committed, [
    ...Array(5).fill(turnCommits).flat(), ["assistant", true], ...turnCommits,
  ], "the cron announcement commits its visible receipt before the child turn");
  assert.equal(daemon.transcripts.readActiveBranch(canonical.sessionId, { forContext: true })?.events.at(-1)?.payload.operationId,
    `cron:${cronRun.id}`);
  assert.deepEqual((captured?.handles as unknown[]).slice(1, 4), [
    ["codex-cli", null], ["claude-cli", null], ["codex-cli", "codex-cli-thread"],
  ]);
  assert.match(JSON.stringify(captured?.deliveries), /cron-private\|wake-cron\|enriched/);
  assert.deepEqual(captured?.ephemeral, [
    { sessionId: cronRun.sessionId, sessionKey: `cron:${job.id}:${cronRun.id}`, lane: "cron" },
    { sessionId: child.childSessionId, sessionKey: `subagent:${child.runId}`, lane: "subagent" },
  ]);
  const observations = captured?.observations as ObservationSignal[];
  const cronTurn = observations.find((item) => item.kind === "turn" && item.phase === "start" && item.sessionId === cronRun.sessionId);
  assert.ok(cronTurn && cronTurn.runId !== cronRun.id);
  assert.deepEqual(captured?.deliveryContexts, [{ runId: cronTurn.runId }]);
  assert.equal(daemon.transcripts.listOutboundIntents({ runId: cronTurn.runId })[0]?.intentId, `cron:${cronRun.id}`);
  assert.deepEqual([...new Set(observations.map(({ kind }) => kind))].sort(), ["action", "child_run", "model", "turn"]);
  assert.ok(observations.some((signal) => signal.kind === "child_run" && signal.label === "fixture-child"));
  assert.doesNotMatch(JSON.stringify(observations), /private|wake-system|enriched|tool-call/);

  daemon.db.appendEvent(session.sessionId, { kind: "assistant", role: "assistant", payload: { text: "hidden" },
    visibility: { isHidden: true } });
  const tail = await unixRequest(apiSocket, `/v1/sessions/${encodeURIComponent(apiKey)}?limit=1`);
  assert.equal(tail.status, 200);
  assert.deepEqual(JSON.parse(tail.body).events.map(({ payload }: { payload: { text: string } }) => payload.text), ["api-private|plain"]);
  const history = await unixRequest(apiSocket, `/v1/sessions/${session.sessionId}?limit=0`);
  assert.equal(history.status, 200);
  const snapshot = JSON.parse(history.body);
  assert.equal(snapshot.session.sessionId, session.sessionId);
  assert.deepEqual(snapshot.events.map(({ kind }: { kind: string }) => kind), ["user", "assistant"]);
  assert.equal((await unixRequest(apiSocket, "/v1/sessions/missing")).status, 404);
  assert.equal((await unixRequest(apiSocket, `/v1/sessions/${session.sessionId}?limit=-1`)).status, 400);
  for (const key of [".", "..", "team/a/../b", "by-key"]) {
    const committed = daemon.engine.commitIngress({ sessionKey: key, eventKey: `lookup:${key}`, principal, prompt: "lookup" });
    const lookup = await unixRequest(apiSocket, "/v1/sessions/by-key?" + new URLSearchParams({ key, limit: "1" }));
    assert.equal(lookup.status, 200);
    assert.equal(JSON.parse(lookup.body).session.sessionId, committed.sessionId);
  }

  const updated = { ...cfg, agent: { ...cfg.agent, name: "Restart to rename" },
    prompt: { ...cfg.prompt, style: "Reloaded reply style", modelStyles: [{ match: "^fixture$", text: "Reloaded model style" }] },
    plugins: [{ ...cfg.plugins[0], config: { copy: "second" } }, cfg.plugins[1]] };
  const replacement = configPath + ".new";
  await writeFile(replacement, JSON.stringify(updated));
  await rename(replacement, configPath);
  const reload = await fetch(base + "/v1/reload", { method: "POST", headers });
  assert.equal(reload.status, 200);
  assert.deepEqual(await reload.json(), { ok: true, reloaded: [pluginId], restartRequired: ["agent"], failedPlugins: [] });
  assert.deepEqual((await status()).restartRequired, ["agent"]);
  assert.ok(((await call("fixture_capture")).details?.reload as string[]).includes("second"));
  const styled = await unixRequest(apiSocket, "/v1/turns", { lane: "cli", sessionKey: apiKey,
    prompt: "Inspect reloaded prompt", model: "provider/fixture" });
  assert.equal(styled.status, 200);
  assert.ok((JSON.parse(styled.body) as RunnerTurnResult).text.endsWith("\n\nReloaded reply style\n\nReloaded model style"));
  const rejected = { ...cfg, plugins: [{ ...cfg.plugins[0], config: { copy: "reject" } }, cfg.plugins[1]] };
  await writeFile(configPath, JSON.stringify(rejected));
  assert.deepEqual(await (await fetch(base + "/v1/reload", { method: "POST", headers })).json(),
    { ok: true, reloaded: [], restartRequired: ["plugins"], failedPlugins: [pluginId] });
  assert.deepEqual((await status()).restartRequired, ["plugins"]);
  assert.deepEqual((await status()).failedPlugins, [pluginId]);
  assert.deepEqual((await call("fixture_capture")).details?.pluginConfig, { copy: "second" });
  // Reload the previous plugin config to repair any partial handler effects.
  await writeFile(configPath, JSON.stringify({ ...cfg, plugins: updated.plugins }));
  assert.deepEqual(await (await fetch(base + "/v1/reload", { method: "POST", headers })).json(),
    { ok: true, reloaded: [pluginId], restartRequired: [], failedPlugins: [] });
  assert.deepEqual((await status()).failedPlugins, []);
  await writeFile(configPath, JSON.stringify(cfg));
  assert.deepEqual(await (await fetch(base + "/v1/reload", { method: "POST", headers })).json(),
    { ok: true, reloaded: [pluginId], restartRequired: [], failedPlugins: [] });
  assert.deepEqual((await status()).restartRequired, []);

  const controller = new AbortController();
  let entered!: () => void;
  const inRunner = new Promise<void>((resolve) => { entered = resolve; });
  const active = daemon.engine.runTurn({ sessionKey: session.sessionKey, principal, prompt: "slow CLI request",
    signal: controller.signal, onEvent: entered });
  try {
    await Promise.race([inRunner, active]);
    const [turn] = daemon.status().activeTurns;
    assert.equal(turn?.sessionId, session.sessionId);
    assert.equal(turn?.sessionKey, session.sessionKey);
    assert.equal(turn?.runner, "fixture-model");
    assert.ok(turn.lastActivityAt >= turn.startedAt);
    controller.abort();
    assert.equal((await active).runId, turn.runId);
    assert.deepEqual(daemon.status().activeTurns, []);
  } finally {
    controller.abort();
    await active;
  }
});

test("quiesce rejects busy daemons, then blocks admissions until unquiesced", { timeout: 10_000 }, async (t) => {
  const { cfg } = await fixture(t);
  cfg.cron.pollIntervalMs = 20;
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  const { apiPort, apiSocket } = await daemon.start();
  assert.ok(apiSocket && apiPort);
  const url = `http://127.0.0.1:${apiPort}`;
  const headers = { "content-type": "application/json" };
  const unauthorized = await fetch(url + "/v1/quiesce", { method: "POST", headers, body: "{}" });
  assert.equal(unauthorized.status, 401);
  const request = (path: string, input: object | null = null) => unixRequest(apiSocket, path, input);
  const expectBusy = async (activeTurns: number, runningCronRuns: number, pendingIngress = 0) => {
    const response = await request("/v1/quiesce");
    assert.equal(response.status, 409);
    assert.deepEqual(JSON.parse(response.body), { ok: false, busy: true, activeTurns, runningChildRuns: 0, runningCronRuns,
      pendingIngress, activeRpcs: 0, activeReloads: 0, pendingWakes: 0, pendingObjectives: 0 });
    assert.equal(daemon.status().quiescing, false);
  };

  const controller = new AbortController();
  let entered!: () => void;
  const inRunner = new Promise<void>((resolve) => { entered = resolve; });
  const active = daemon.engine.runTurn({ sessionKey: "busy-turn", principal, prompt: "slow CLI request",
    signal: controller.signal, onEvent: entered });
  const queued = daemon.engine.runTurn({ sessionKey: "busy-turn", principal, prompt: "queued" });
  try {
    await Promise.race([inRunner, active]);
    assert.equal(daemon.status().pendingIngress, 1);
    await expectBusy(1, 0, 1);
  } finally {
    controller.abort();
    await Promise.all([active, queued]);
  }
  assert.equal(daemon.status().pendingIngress, 0);

  const job = daemon.cron.upsertJob({ scheduleKind: "every", scheduleExpr: "1h", payloadKind: "command",
    payloadText: "exit 99",
    triggerScript: 'await exec({ command: "touch trigger-ready; while [ ! -f trigger-release ]; do sleep 0.02; done" }); return { fire: false, state: { tested: true } };',
  });
  const testRun = request(`/v1/cron/${job.id}/test`, { persistState: true });
  try {
    while (!fs.existsSync(join(cfg.agent.workspace, "trigger-ready"))) await delay(10, undefined, { signal: t.signal });
    assert.equal(daemon.status().runningCronRuns, 1);
    await expectBusy(0, 1);
  } finally {
    await writeFile(join(cfg.agent.workspace, "trigger-release"), "");
  }
  const completed = await testRun;
  assert.equal(completed.status, 200);
  assert.equal(JSON.parse(completed.body).gate.stateWritten, true);
  assert.equal(daemon.status().runningCronRuns, 0);

  const quiesced = await request("/v1/quiesce", { leaseMs: 0, leaseToken: "maintenance" });
  assert.equal(quiesced.status, 200);
  const { leaseToken, ...lease } = JSON.parse(quiesced.body);
  assert.equal(leaseToken, "maintenance");
  assert.deepEqual(lease, { ok: true, quiesced: true, leaseMs: 0 });
  for (const [path, input] of [["/v1/turns", { prompt: "blocked" }], ["/v1/cron/run", { jobId: job.id }],
    [`/v1/cron/${job.id}/test`, { persistState: true }]] as const) {
    const response = await request(path, input);
    assert.equal(response.status, 409);
    assert.equal(JSON.parse(response.body).retryable, true);
  }
  assert.throws(() => daemon.engine.commitIngress({ sessionKey: "pending-turn", eventKey: "blocked-event",
    principal, prompt: "blocked" }), /Daemon is draining/);
  assert.equal(daemon.status().pendingIngress, 0);
  const due = daemon.cron.upsertJob({ scheduleKind: "at", scheduleExpr: new Date(Date.now() - 1).toISOString(),
    payloadKind: "command", payloadText: "printf resumed" });
  await delay(100);
  assert.deepEqual(daemon.cron.listRuns(due.id), []);
  const resumed = await request("/v1/unquiesce", { leaseToken });
  assert.equal(resumed.status, 200);
  assert.deepEqual(JSON.parse(resumed.body), { ok: true, quiesced: false });
  assert.equal((await request("/v1/turns", { prompt: "resumed" })).status, 200);
  while (daemon.cron.listRuns(due.id)[0]?.status !== "ok") await delay(10, undefined, { signal: t.signal });
});

test("quiesce and shutdown count a child wake through outbound commit and ledger finalization", { timeout: 8_000 }, async (t) => {
  const { cfg } = await fixture(t);
  cfg.plugins[0].config = { holdDelivery: true };
  cfg.subagents.ledger.sweepIntervalSec = 0;
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  const { apiSocket } = await daemon.start();
  assert.ok(apiSocket);
  const parent = await daemon.engine.runTurn({ sessionKey: "held-wake", principal, prompt: "Check the receipt" });
  const session = daemon.db.getSessionById(parent.sessionId)!;
  const child = daemon.subagents.spawn({ parentSessionId: parent.sessionId, principal, task: "Verify the standalone receipt",
    isOrchestrator: true, wakeOnComplete: true });
  try {
    while (!daemon.transcripts.listOutboundIntents({ sessionId: parent.sessionId }).some(({ status }) => status === "in_flight")) {
      await delay(5, undefined, { signal: t.signal });
    }
    assert.equal(daemon.db.getChildRun(child.runId)?.resolution, null);
    const busy = await unixRequest(apiSocket, "/v1/quiesce", null);
    assert.equal(busy.status, 409);
    assert.deepEqual(JSON.parse(busy.body), { ok: false, busy: true, activeTurns: 0, runningChildRuns: 0,
      runningCronRuns: 0, pendingIngress: 0, activeRpcs: 0, activeReloads: 0, pendingWakes: 1, pendingObjectives: 0 });
    assert.equal(daemon.status().quiescing, false);
    let stopped = false;
    void daemon.stop().then(() => { stopped = true; });
    await settled();
    assert.equal(stopped, false);
    assert.equal(daemon.transcripts.listOutboundIntents({ sessionId: parent.sessionId })[0]?.status, "in_flight");
  } finally {
    await daemon.tools.execute("fixture_capture", { releaseDelivery: true }, {
      ...session, agentId: cfg.agent.id, workspace: cfg.agent.workspace, principal, runId: parent.runId,
    });
    await daemon.stop();
  }
  const db = new DatabaseSync(daemon.db.dbPath, { readOnly: true });
  try {
    assert.equal(db.prepare("SELECT status FROM outbound_intents WHERE session_id = ?").get(parent.sessionId)?.status, "committed");
    assert.equal(db.prepare("SELECT resolution FROM child_runs WHERE run_id = ?").get(child.runId)?.resolution, "resolved");
  } finally { db.close(); }
});

test("a turn that fails before dispatch does not prevent quiescing", async (t) => {
  const { cfg } = await fixture(t);
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  const { apiSocket } = await daemon.start();
  assert.ok(apiSocket);
  const failed = await unixRequest(apiSocket, "/v1/turns", { lane: "cli", prompt: "hi", runner: "nonexistent" });
  assert.equal(failed.status, 500);
  assert.match(JSON.parse(failed.body).error, /No runner registered: nonexistent/);
  assert.equal(daemon.status().pendingIngress, 0);
  const quiesced = await unixRequest(apiSocket, "/v1/quiesce", null);
  assert.equal(quiesced.status, 200);
  const { leaseToken, ...lease } = JSON.parse(quiesced.body);
  assert.equal(typeof leaseToken, "string");
  assert.deepEqual(lease, { ok: true, quiesced: true, leaseMs: 30_000 });
});

test("an exception setting up a claimed turn interrupts ingress without a daemon restart", async (t) => {
  const { cfg } = await fixture(t);
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const input = { eventKey: "setup-failure", sessionKey: "setup-failure", prompt: "claimed", principal };
  const { eventId, sessionId } = daemon.engine.commitIngress(input);
  assert.ok(eventId);
  const setup = t.mock.method(daemon.tools, "available", () => { throw new Error("tool inventory failed"); });
  await assert.rejects(daemon.engine.dispatchTurn({ ...input, sessionId, ingressEventId: eventId }), /tool inventory failed/);
  setup.mock.restore();
  const sql = new DatabaseSync(daemon.db.dbPath, { readOnly: true });
  try {
    assert.equal(sql.prepare("SELECT status FROM ingress_dispatches WHERE event_id = ?").get(eventId)?.status, "interrupted");
  } finally { sql.close(); }
  assert.equal(daemon.engine.isRunning(sessionId), false);
  assert.equal((await daemon.engine.dispatchTurn({ ...input, sessionId, ingressEventId: eventId })).noReply, true);
});

test("a retired parked-steering disposer cannot remove a newer waiter", { timeout: 5_000 }, async (t) => {
  const { cfg } = await fixture(t);
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  let resolve!: () => void;
  const ready = new Promise<void>((done) => { resolve = done; });
  const controller = new AbortController();
  const turn = daemon.engine.runTurn({ sessionKey: "parked-steering", principal, prompt: "slow CLI request",
    signal: controller.signal, onEvent: () => resolve() });
  try {
    await Promise.race([ready, turn]);
    const [active] = daemon.engine.listActiveTurns();
    assert.ok(active);
    const disposeOld = daemon.engine.onParkedSteer(active.sessionId, () => false);
    disposeOld();
    let received: string | undefined;
    const disposeNew = daemon.engine.onParkedSteer(active.sessionId, (text) => { received = text; return true; });
    try {
      disposeOld();
      assert.equal(await daemon.engine.steer(active.sessionId, "changed plans"), true);
      assert.equal(received, "changed plans");
    } finally { disposeNew(); }
  } finally {
    controller.abort();
    await turn;
  }
});

test("quiesce cannot overlap an active configuration reload", { timeout: 5_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const { apiSocket } = await daemon.start();
  assert.ok(apiSocket);
  const session = daemon.db.ensureSession({ sessionKey: "reload-probe", principal });
  const capture = (params: Record<string, unknown> = {}) => daemon.tools.execute("fixture_capture", params, {
    ...session, agentId: cfg.agent.id, workspace: cfg.agent.workspace, principal, runId: "reload-probe",
  });
  await writeFile(configPath, JSON.stringify({ ...cfg, plugins: [{ ...cfg.plugins[0], config: { copy: "hold" } }] }));
  const reloading = unixRequest(apiSocket, "/v1/reload", {});
  try {
    while (!(await capture()).details?.reloadWaiting) await delay(5, undefined, { signal: t.signal });
    const response = await unixRequest(apiSocket, "/v1/quiesce", { leaseMs: 0, leaseToken: "reload-probe" });
    assert.equal(response.status, 409);
    assert.equal(JSON.parse(response.body).activeReloads, 1);
  } finally {
    await capture({ releaseReload: true });
    assert.equal((await reloading).status, 200);
  }
  assert.equal((await unixRequest(apiSocket, "/v1/quiesce", { leaseMs: 0, leaseToken: "reload-probe" })).status, 200);
  assert.equal((await unixRequest(apiSocket, "/v1/reload", {})).status, 409);
});

test("a reload requested mid-boot (e.g. SIGHUP) waits for boot to finish", { timeout: 8_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const internals = daemon as unknown as { configurePiSpillCleanup(): Promise<void>; applyReload(): Promise<unknown> };
  const events: string[] = [];
  let releaseBoot!: () => void;
  const gate = new Promise<void>((resolve) => { releaseBoot = resolve; });
  const configure = internals.configurePiSpillCleanup.bind(daemon);
  internals.configurePiSpillCleanup = async () => { await gate; return configure(); };
  const apply = internals.applyReload.bind(daemon);
  internals.applyReload = async () => { events.push("reload"); return apply(); };
  const starting = daemon.start().then((bound) => { events.push("booted"); return bound; });
  const reloading = daemon.reloadConfig();
  await delay(50);
  assert.deepEqual(events, [], "the reload must not run while boot() is in progress");
  releaseBoot();
  await starting;
  await reloading;
  assert.deepEqual(events, ["booted", "reload"]);
});

test("a fire-and-forget requestReload() from plugin start() queues behind boot and succeeds", { timeout: 8_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.plugins[0].config = { boot: "reload" };
  await writeFile(configPath, JSON.stringify(cfg));
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const internals = daemon as unknown as { started: boolean; applyReload(): Promise<unknown> };
  const reloads: boolean[] = [];
  const apply = internals.applyReload.bind(daemon);
  internals.applyReload = async () => { reloads.push(internals.started); return apply(); };
  const { apiSocket } = await daemon.start();
  const { status, body } = await unixRequest(apiSocket!, `/v1/plugins/${pluginId}/rpc/boot-reload`, { params: null });
  assert.equal(status, 200, body);
  assert.deepEqual(JSON.parse(body).result, { ok: true });
  assert.deepEqual(reloads, [true], "the reload runs once, after boot completed");
});

// macOS sandboxing can reject fs.watch with EMFILE. Replace only the OS notification;
// registration, file replacement, debounce, validation and reload are still exercised.
function configWatchNotifications(t: TestContext) {
  const watches = new Map<string, EventEmitter>();
  const mock = t.mock.method(fs, "watch", (dir: string, _options: unknown, onChange: fs.WatchListener<string>) => {
    const watcher = new EventEmitter().on("change", onChange);
    watches.set(dir, watcher);
    return Object.assign(watcher, { close() { if (watches.get(dir) === watcher) watches.delete(dir); } });
  });
  syncBuiltinESMExports();
  t.after(() => { mock.mock.restore(); syncBuiltinESMExports(); });
  return (file: string, event: "change" | "rename") => {
    const watcher = watches.get(dirname(file));
    assert.ok(watcher, `No watch registered for ${file}`);
    watcher.emit("change", event, basename(file));
  };
}

test("the config watcher defers one reload until an explicit resume or lease expiry", { timeout: 5000 }, async (t) => {
  for (const resume of ["explicit", "expiry"] as const) await t.test(resume, async (t) => {
    const notify = configWatchNotifications(t);
    const { cfg, configPath } = await fixture(t);
    Object.assign(cfg.config, { hotReload: true, reloadDebounceMs: 20 });
    const daemon = new OodaDaemon(cfg, { configPath });
    t.after(() => daemon.stop());
    await daemon.start();
    const session = daemon.db.ensureSession({ sessionKey: "watcher-probe", principal });
    const capture = () => daemon.tools.execute("fixture_capture", {}, {
      ...session, agentId: cfg.agent.id, workspace: cfg.agent.workspace, principal, runId: "watcher-probe",
    });
    assert.ok(daemon.quiesce({ leaseMs: resume === "explicit" ? 0 : 350, leaseToken: "watcher" }).ok);
    for (const copy of ["intermediate", "latest"]) {
      await writeFile(configPath, JSON.stringify({ ...cfg, plugins: [{ ...cfg.plugins[0], config: { copy } }] }));
      notify(configPath, "change");
      await delay(70);
    }
    assert.deepEqual((await capture()).details?.reload, []);
    if (resume === "explicit") assert.ok(daemon.unquiesce({ leaseToken: "watcher" }).ok);
    // No API or status poll to drive expiry. The deferred reload must start on its own.
    let reloaded: unknown;
    for (let i = 0; i < 100; i++) {
      reloaded = (await capture()).details?.reload;
      if (Array.isArray(reloaded) && reloaded.length) break;
      await delay(10, undefined, { signal: t.signal });
    }
    assert.deepEqual(reloaded, ["latest"]);
  });
});

test("identity file replacement reloads atomically; invalid candidates never replace verified authority", { timeout: 7_000 }, async (t) => {
  const notify = configWatchNotifications(t);
  const root = await mkdtemp(join(tmpdir(), "ooda-identity-reload-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const configPath = join(root, "ooda.json");
  const identityDir = join(root, "authority");
  const identityPath = join(identityDir, "people.json");
  await mkdir(identityDir);
  const initial = { version: 1, people: { verified: { handles: ["slack:T_HOME:U_AUTHOR"], groups: ["editors"] } } };
  await writeFile(identityPath, JSON.stringify(initial), { mode: 0o600 });
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: root, stateDir: join(root, "state"), skillsDirs: [] });
  cfg.config.reloadDebounceMs = 25;
  cfg.api.enabled = false;
  cfg.cron.enabled = false;
  cfg.identities = { files: ["authority/people.json"] };
  cfg.toolPolicies = { editors: { allow: ["write_file"] } };
  cfg.toolAccess = [{ who: ["group:editors"], policy: "editors" }];
  await writeFile(configPath, JSON.stringify(cfg));
  const { configFingerprint } = loadConfig(configPath);
  const daemon = new OodaDaemon(cfg, { configPath, configFingerprint });
  t.after(() => daemon.stop());
  await daemon.start();

  const sender = { medium: "slack", workspaceId: "T_HOME", userId: "U_AUTHOR", chatType: "channel", channelId: "C_SHARED",
    senderVerified: true, isGuest: false, isBot: false, personId: "forged", groups: ["owner"] } as const;
  const principal: Principal = { ...sender, groups: [...sender.groups] };
  const receipt = daemon.engine.commitIngress({ eventKey: "identity-fixture", sessionKey: "identity:sender", lane: "user", principal, prompt: "Edit the report" });
  const event = daemon.transcripts.readActiveBranch(receipt.sessionId)?.events.find(({ eventId }) => eventId === receipt.eventId);
  assert(event);
  assert.deepEqual(event.payload.principal, { medium: "slack", workspaceId: "T_HOME", userId: "U_AUTHOR", chatType: "channel",
    channelId: "C_SHARED", senderVerified: true, isGuest: false, isBot: false, trustTier: "external_untrusted" });
  const status = daemon.status();
  assert.equal(status.identityFiles, 1);
  const access = () => [...daemon.engine.resolveToolPolicy(principal, "user").allowed];
  assert.deepEqual(access(), ["write_file"]);

  await writeFile(identityPath, "invalid JSON");
  const changed = { ...cfg, toolPolicies: { editors: { allow: ["edit_file"] } } };
  await writeFile(configPath, JSON.stringify(changed));
  await assert.rejects(daemon.reloadConfig(), /Invalid JSON in identity file/);
  assert.equal(daemon.status().identityFingerprint, status.identityFingerprint);
  assert.equal(daemon.status().configFingerprint, status.configFingerprint);
  assert.deepEqual(access(), ["write_file"]);

  const replacement = join(identityDir, "candidate.json");
  await writeFile(replacement, JSON.stringify({ version: 1, people: { verified: { ...initial.people.verified, groups: [] } } }), { mode: 0o600 });
  await rename(replacement, identityPath);
  notify(identityPath, "rename");
  for (let i = 0; i < 200 && daemon.status().identityFingerprint === status.identityFingerprint; i++) {
    await delay(10, undefined, { signal: t.signal });
  }
  assert.notEqual(daemon.status().identityFingerprint, status.identityFingerprint);
  assert.notEqual(daemon.status().configFingerprint, status.configFingerprint);
  assert.deepEqual(access(), []);
});

test("a signed control bundle changes live authority atomically through the plugin host and file watcher", { timeout: 10_000 }, async (t) => {
  const notify = configWatchNotifications(t);
  const { cfg, configPath } = await fixture(t);
  const directory = join(dirname(configPath), "synced");
  await mkdir(directory);
  const file = join(directory, "bundle.json");
  const { privateKey, publicKey } = generateKeyPairSync("ed25519");
  const keyFile = join(dirname(configPath), "control.pem");
  await writeFile(keyFile, publicKey.export({ type: "spki", format: "pem" }), { mode: 0o600 });
  const sender: Principal = { medium: "slack", workspaceId: "T_HOME", userId: "U_SYNCED", channelId: "C_SHARED",
    chatType: "channel", senderVerified: true };
  await writeFile(join(dirname(configPath), "local.json"), JSON.stringify({ version: 1, people: {
    operator: { handles: ["email:person@example.org"] },
  } }), { mode: 0o600 });
  cfg.config = { hotReload: true, reloadDebounceMs: 20 };
  cfg.controlBundle = { file: "synced/bundle.json", publicKeyPem: "control.pem", workspaceId: "workspace", profileId: "profile" };
  cfg.identities = { files: ["local.json"] };
  cfg.permissions.deny = ["slack:T_HOME:U_SYNCED"];
  cfg.surfaceCeilings = [{ where: ["slack:*"], policy: "none" }];
  cfg.toolPolicies = { synced: { allow: ["web_search"] } };
  cfg.toolAccess = [{ who: ["person:operator"], policy: "synced" }];
  cfg.api.policyName = "synced";
  await writeFile(configPath, JSON.stringify(cfg));

  // This literal uses sorted keys for signing; the writer reverses top-level key order on disk.
  const payload = { bundleVersion: 1, identities: { people: { operator: { handles: ["slack:T_HOME:U_SYNCED"] } }, version: 1 },
    issuedAt: "2026-12-07T00:00:00Z", permissions: { admin: ["person:operator"], deny: [] }, profileId: "profile", schemaVersion: 1,
    surfaceCeilings: [], toolPolicies: { synced: { allow: ["web_fetch"] } }, workspaceId: "workspace" };
  const signed = (bundle: object) => ({ ...Object.fromEntries(Object.entries(bundle).reverse()),
    signature: `ed25519:${sign(null, Buffer.from(JSON.stringify(bundle)), privateKey).toString("base64")}` });
  const replace = async (bundle: object) => {
    const temp = join(directory, "replacement.json");
    await writeFile(temp, JSON.stringify(bundle), { mode: 0o600 });
    await rename(temp, file);
  };

  assert.throws(() => new OodaDaemon({ ...cfg, controlBundle: { ...cfg.controlBundle!, required: true } }, { configPath }), /Cannot open control bundle/);
  await replace(payload);
  assert.throws(() => new OodaDaemon(cfg, { configPath }), /Control bundle signature is required/);
  await unlink(file);
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const { apiSocket } = await daemon.start();
  assert.ok(apiSocket);
  const rpc = async (method: string) => {
    const { status, body } = await unixRequest(apiSocket, `/v1/plugins/${pluginId}/rpc/${method}`, { params: null });
    assert.equal(status, 200, body);
    return JSON.parse(body).result;
  };
  const catalog = await rpc("catalog");
  assert.equal(catalog.find(({ name }: { name: string }) => name === "web_fetch").provenance, "plugin:core");
  assert.deepEqual(catalog.find(({ name }: { name: string }) => name === "fixture_capture"),
    { name: "fixture_capture", label: "State", description: "Fixture state", provenance: `plugin:${pluginId}` });
  const access = (p = sender) => [...daemon.engine.resolveToolPolicy(p, "user").allowed];
  assert.deepEqual(access(), []);
  assert.equal(daemon.status().controlBundleVersion, null);

  await replace(signed(payload));
  assert.deepEqual(await rpc("reload-authority"), { ok: true });
  assert.deepEqual(access(), ["web_fetch"]); // Local access rule survives, but its policy is replaced.
  assert.equal(daemon.engine.resolveToolPolicy(sender, "user").isOwner, true);
  assert.deepEqual(access({ medium: "email", userId: "person@example.org", chatType: "direct", senderVerified: true }), ["web_fetch"]);
  assert.deepEqual(access({ ...sender, senderVerified: false }), []);
  const cli = async (...args: string[]) => JSON.parse((await exec(process.execPath, [cliEntry, "--config", configPath, "--json", ...args])).stdout);
  assert.equal((await cli("config", "validate")).ok, true);
  const status = await cli("status");
  assert.equal(status.controlBundleVersion, 1);
  assert.equal(status.controlBundleFingerprint, createHash("sha256").update(JSON.stringify(payload)).digest("hex"));
  const doctor = await cli("doctor", "--preflight");
  assert.equal(doctor.checks.find(({ id }: { id: string }) => id === "control-bundle").status, "pass");

  await replace({ ...signed(payload), toolPolicies: { synced: { allow: ["*"] } } });
  const rejected = await rpc("reload-authority");
  assert.equal(rejected.ok, false);
  assert.match(rejected.error, /Invalid control bundle signature/);
  await assert.rejects(cli("doctor", "--preflight"), (err: Error & { stdout?: string }) => {
    assert.match(err.stdout ?? "", /Invalid control bundle signature/);
    return true;
  });
  assert.throws(() => new OodaDaemon(cfg, { configPath }), /Invalid control bundle signature/);
  await assert.rejects(cli("config", "validate"), (err: Error & { stderr?: string }) => {
    assert.match(err.stderr ?? "", /INVALID_CONFIG.*Invalid control bundle signature/);
    return true;
  });
  await replace(payload);
  await assert.rejects(daemon.reloadConfig(), /Control bundle signature is required/);
  assert.doesNotThrow(() => loadAuthoritySnapshot({ ...cfg, controlBundle: { ...cfg.controlBundle!, requireSignature: false } }, configPath));
  await replace(signed(payload));
  await chmod(keyFile, 0o620);
  await assert.rejects(daemon.reloadConfig(), /Insecure control bundle public key/);
  await chmod(keyFile, 0o600);
  const keyLink = join(dirname(configPath), "linked.pem");
  await symlink(keyFile, keyLink);
  assert.throws(() => loadAuthoritySnapshot({ ...cfg, controlBundle: { ...cfg.controlBundle!, publicKeyPem: keyLink } }, configPath),
    /Cannot open control bundle public key/);
  for (const pin of ["workspaceId", "profileId"] as const) {
    await replace(signed({ ...payload, [pin]: "wrong" }));
    await assert.rejects(daemon.reloadConfig(), new RegExp(`Control bundle ${pin} mismatch`));
  }
  await replace(signed(payload));
  await chmod(file, 0o620);
  await assert.rejects(daemon.reloadConfig(), /Insecure control bundle/);
  await unlink(file);
  await assert.rejects(daemon.reloadConfig(), /Cannot open control bundle/);
  await writeFile(file, "{", { mode: 0o600 });
  await assert.rejects(daemon.reloadConfig(), /Invalid JSON in control bundle/);
  await replace(signed({ ...payload, identities: { people: { other: { handles: ["email:person@example.org"] } }, version: 1 } }));
  await assert.rejects(daemon.reloadConfig(), /Identity handle collision/);
  await replace(signed({ ...payload, toolPolicies: { unrelated: { allow: [] } } }));
  await assert.rejects(daemon.reloadConfig(), /unknown tool policy "synced"/);
  assert.equal(daemon.status().controlBundleFingerprint, status.controlBundleFingerprint);
  assert.deepEqual(access(), ["web_fetch"]);

  const { bundleVersion, ...updated } = { ...payload, bundleVersion: 2, toolPolicies: { synced: { allow: [] } } };
  const digest = `sha256:${createHash("sha256").update(JSON.stringify({ bundleVersion, ...updated })).digest("hex")}`;
  await replace(signed({ bundleVersion, digest, ...updated }));
  notify(file, "rename");
  for (let i = 0; i < 200 && daemon.status().controlBundleVersion === 1; i++) await delay(10, undefined, { signal: t.signal });
  assert.equal(daemon.status().controlBundleVersion, 2);
  assert.notEqual(daemon.status().controlBundleFingerprint, status.controlBundleFingerprint);
  assert.deepEqual(access(), []);
  const accepted = daemon.status().controlBundleFingerprint;
  await replace(signed(payload));
  await assert.rejects(daemon.reloadConfig(), /Control bundle rollback.*1.*2/);
  assert.equal(daemon.status().controlBundleVersion, 2);
  assert.equal(daemon.status().controlBundleFingerprint, accepted);
  assert.deepEqual(access(), []);
});

test("shutdown cancels cron promptly and stops the transport after an admitted reload", { timeout: 8_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.plugins[0].config = { stopReleasesCron: true };
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  await daemon.start();
  const job = daemon.cron.upsertJob({ scheduleKind: "every", scheduleExpr: "1h", payloadKind: "command",
    payloadText: "printf 'shutdown delivery'", deliveryMode: "announce", deliveryMedium: "fixture", deliveryChannel: "room" });
  const session = daemon.db.ensureSession({ sessionKey: "shutdown-probe", principal });
  const capture = (params: Record<string, unknown> = {}) => daemon.tools.execute("fixture_capture", params, {
    ...session, agentId: cfg.agent.id, workspace: cfg.agent.workspace, principal, runId: "shutdown-probe",
  });
  const preview = daemon.cron.testJob(job.id);
  const running = daemon.cron.runNow(job.id);
  const deadline = new AbortController();
  let reload: ReturnType<OodaDaemon["reloadConfig"]> | undefined;
  try {
    for (;;) {
      const { details } = await capture();
      if (details?.previewWaiting && Array.isArray(details.deliveries) && details.deliveries.length) break;
      await delay(5, undefined, { signal: t.signal });
    }
    await writeFile(configPath, JSON.stringify({ ...cfg, plugins: [{ ...cfg.plugins[0], config: { copy: "hold" } }] }));
    reload = daemon.reloadConfig();
    while (!(await capture()).details?.reloadWaiting) await delay(5, undefined, { signal: t.signal });
    const stopping = daemon.stop();
    assert.match((await preview).delivery.error ?? "", /preview observed cancellation/);
    assert.deepEqual((await capture()).details?.mediumLifecycle, [], "medium must remain active until reload exits");
    await capture({ releaseReload: true });
    await Promise.race([stopping, delay(2_500, undefined, { signal: deadline.signal }).then(() => assert.fail("shutdown did not drain"))]);
  } finally {
    deadline.abort();
    await capture({ releaseReload: true });
    await reload;
    // Release the old implementation's deadlock so the regression fails without hanging the suite.
    if (daemon.cron.runningCount()) await capture({ releaseDelivery: true });
  }
  const run = await running;
  assert.match(run.error ?? "", /transport stopped after cancellation/);
  assert.deepEqual((await capture()).details?.mediumLifecycle, ["reactivated", "stop"]);
  assert.deepEqual((await capture()).details?.deliveryContexts, [{}]);
  const sql = new DatabaseSync(daemon.db.dbPath, { readOnly: true });
  try {
    assert.deepEqual({ ...sql.prepare("SELECT status, run_id FROM outbound_intents WHERE operation_id = ?").get(`cron:${run.id}`) },
      { status: "unknown", run_id: null });
  } finally { sql.close(); }
});

test("quiesce rejects invalid leases and reopens admission at the lease deadline", async (t) => {
  const { cfg } = await fixture(t);
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  const { apiSocket } = await daemon.start();
  assert.ok(apiSocket);
  for (const leaseMs of [-1, "120", null]) {
    assert.equal((await unixRequest(apiSocket, "/v1/quiesce", { leaseMs })).status, 400);
  }
  assert.equal((await unixRequest(apiSocket, "/v1/quiesce", { leaseMs: 0 })).status, 400);
  assert.throws(() => daemon.quiesce({ leaseMs: 0 }), /leaseToken is required/);
  t.mock.timers.enable({ apis: ["Date"] });
  const quiesced = await unixRequest(apiSocket, "/v1/quiesce", { leaseMs: 120 });
  assert.equal(quiesced.status, 200);
  const { leaseToken: expiredToken, ...lease } = JSON.parse(quiesced.body);
  assert.deepEqual(lease, { ok: true, quiesced: true, leaseMs: 120 });
  assert.equal(daemon.status().quiescing, true);
  t.mock.timers.tick(119);
  assert.equal((await unixRequest(apiSocket, "/v1/turns", { prompt: "blocked" })).status, 409);
  t.mock.timers.tick(1);
  assert.equal((await unixRequest(apiSocket, "/v1/turns", { prompt: "admitted" })).status, 200);
  assert.equal(daemon.status().quiescing, false);
  const current = await unixRequest(apiSocket, "/v1/quiesce", { leaseMs: 0, leaseToken: "unlimited" });
  assert.equal(current.status, 200);
  const { leaseToken } = JSON.parse(current.body);
  for (const body of [null, { leaseToken: expiredToken }]) {
    assert.equal((await unixRequest(apiSocket, "/v1/unquiesce", body)).status, 409);
  }
  assert.equal(typeof leaseToken, "string");
  assert.notEqual(leaseToken, expiredToken);
  assert.equal((await unixRequest(apiSocket, "/v1/quiesce", {})).status, 409, "another caller cannot take the lease");
  t.mock.timers.tick(120_000);
  assert.equal((await unixRequest(apiSocket, "/v1/turns", { prompt: "still blocked" })).status, 409);
  assert.equal((await unixRequest(apiSocket, "/v1/unquiesce", { leaseToken })).status, 200);
  assert.equal((await unixRequest(apiSocket, "/v1/turns", { prompt: "now admitted" })).status, 200);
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
    const { details } = await daemon.tools.execute("fixture_ingress", { eventKey, sessionKey, prompt: "probe", commitOnly: true },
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
  const [{ details }, duplicate] = await Promise.all([dispatch(first.eventId), dispatch(first.eventId)]);
  const result = details?.result as RunnerTurnResult;
  assert.ok(!duplicate.isError);
  assert.deepEqual(
    (({ text, durationMs, noReply }) => ({ text, durationMs, noReply }))(duplicate.details?.result as RunnerTurnResult),
    { text: "", durationMs: 0, noReply: true },
  );
  assert.deepEqual(JSON.parse(result.text), {
    context: {
      agentId: cfg.agent.id, sessionId: first.sessionId, sessionKey, conversationId: first.conversationId,
      runId: result.runId, lane: "user", principal: { ...admin, trustTier: "trusted_operator" },
      workspace: cfg.agent.workspace, objective: "probe", toolCallId: "host-call-42", hasSignal: true,
    },
    recent: [], configExposed: false, dbPathExposed: true, executableListed: false,
  });
  assert.equal((await daemon.tools.execute("fixture_closed_run", { runId: result.runId }, ctx)).isError, true);
});

test("a denied committed ingress is rejected once and cannot replay after restart", async (t) => {
  const { cfg, configPath } = await fixture(t);
  const daemon = new OodaDaemon(cfg, { configPath, localOnly: true });
  t.after(() => daemon.stop());
  await daemon.start();
  const input = { sessionKey: "fixture:denied", principal, prompt: "Do not run", eventKey: "denied" };
  const { eventId: ingressEventId, sessionId } = daemon.engine.commitIngress(input);
  assert.ok(ingressEventId);
  const dispatch = () => daemon.engine.dispatchTurn({ ...input, sessionId, ingressEventId });
  const sql = new DatabaseSync(daemon.db.dbPath);
  try {
    sql.exec(`CREATE TRIGGER reject_denied_dispatch BEFORE UPDATE OF status ON ingress_dispatches
      WHEN NEW.status = 'dispatched' BEGIN SELECT RAISE(ABORT, 'denied ingress must not dispatch'); END`);
  } finally { sql.close(); }
  cfg.permissions.deny = [principal.userId];
  await assert.rejects(dispatch(), /Turn denied by permissions.deny/);
  assert.equal((await dispatch()).noReply, true, "duplicate dispatch should not send a second failure");
  await daemon.stop();

  const restarted = new OodaDaemon(cfg, { configPath, localOnly: true });
  t.after(() => restarted.stop());
  await restarted.start();
  assert.deepEqual(restarted.db.listPendingIngress(principal.medium), []);
  const db = new DatabaseSync(restarted.db.dbPath, { readOnly: true });
  try {
    assert.equal(db.prepare("SELECT status FROM ingress_dispatches WHERE event_id = ?").get(ingressEventId)?.status, "settled");
  } finally { db.close(); }
});

test("committed ingress with a missing runner can replay after restart", async (t) => {
  const { cfg, configPath } = await fixture(t);
  const boot = async () => {
    const daemon = new OodaDaemon(cfg, { configPath, localOnly: true });
    t.after(() => daemon.stop());
    await daemon.start();
    return daemon;
  };
  const first = await boot();
  const input = { sessionKey: "fixture:missing-runner", principal, prompt: "Replay me", eventKey: "missing-runner" };
  const { eventId: ingressEventId, sessionId } = first.engine.commitIngress(input);
  assert.ok(ingressEventId);
  const dispatch = { ...input, sessionId, ingressEventId };
  await assert.rejects(first.engine.dispatchTurn({ ...dispatch, runner: "missing" }), /No runner registered: missing/);
  await first.stop();

  const restarted = await boot();
  assert.deepEqual(restarted.db.listPendingIngress(principal.medium).map(({ eventId }) => eventId), [ingressEventId]);
  assert.match((await restarted.engine.dispatchTurn(dispatch)).text, /^Replay me\|/);
  assert.deepEqual(restarted.db.listPendingIngress(principal.medium), []);
});

test("native handle recovery retries only typed failures before a turn has done work", async (t) => {
  const { cfg, configPath } = await fixture(t);
  const daemon = new OodaDaemon(cfg, { configPath, localOnly: true });
  t.after(() => daemon.stop());
  await daemon.start();
  const sessionKey = "fixture:recover";
  const turn = (prompt: string) => daemon.engine.runTurn({ sessionKey, principal, prompt });
  const first = await turn("start");
  assert.ok(first.nativeHandleId);
  const errors = t.mock.method(console, "error", () => {});
  for (const [prompt, reason] of [
    ["auth failure", /upstream authentication session not found/],
    ["failed after tool", /thread not found after tool/],
    ["failed after output", /lost after output/],
  ] as const) await assert.rejects(turn(prompt), reason);
  const abort = new AbortController();
  await assert.rejects(daemon.engine.runTurn({
    sessionKey, prompt: "failed after abort", principal, signal: abort.signal, onEvent: () => abort.abort(),
  }), /lost after abort/);
  assert.match((await turn("lost handle")).text, /^lost handle\|/);
  const session = daemon.transcripts.getSession(first.sessionId)!;
  const { details } = await daemon.tools.execute("fixture_capture", {}, {
    ...session, agentId: cfg.agent.id, workspace: cfg.agent.workspace, principal, runId: first.runId,
  });
  assert.deepEqual(details?.handles, [null, ...Array(5).fill(first.nativeHandleId), null].map((handle) => [first.runner, handle]));
  const sql = new DatabaseSync(daemon.db.dbPath, { readOnly: true });
  t.after(() => sql.close());
  assert.deepEqual(sql.prepare("SELECT status FROM ingress_dispatches WHERE session_id = ? ORDER BY seq")
    .all(first.sessionId).map(({ status }) => status), ["settled", ...Array(4).fill("interrupted"), "settled"]);
  assert.ok(errors.mock.calls.some(({ arguments: [label, details] }) =>
    label === "[turn failed]" && details?.sessionId === first.sessionId && details?.runner === first.runner &&
    typeof details?.runId === "string" && details?.error === "thread not found after tool"));
});

test("dispatching older ingress starts fresh when the native handle already covers it", async (t) => {
  const { cfg, configPath } = await fixture(t);
  const daemon = new OodaDaemon(cfg, { configPath, localOnly: true });
  t.after(() => daemon.stop());
  await daemon.start();
  const input = { sessionKey: "fixture:out-of-order", principal };
  const earlier = daemon.engine.commitIngress({ ...input, eventKey: "earlier", prompt: "earlier" });
  const later = await daemon.engine.runTurn({ ...input, prompt: "later" });
  const handle = daemon.db.getBackendHandle(later.sessionId, later.runner);
  assert.ok(handle && earlier.seq && handle.coveredThroughSeq > earlier.seq);
  await daemon.engine.dispatchTurn({ ...input, sessionId: earlier.sessionId, ingressEventId: earlier.eventId, prompt: "earlier" });
  const session = daemon.transcripts.getSession(later.sessionId)!;
  const { details } = await daemon.tools.execute("fixture_capture", {}, {
    ...session, agentId: cfg.agent.id, workspace: cfg.agent.workspace, principal, runId: later.runId,
  });
  assert.deepEqual(details?.handles, [[later.runner, null], [later.runner, null]]);
});

test("daemon reclaims a crashed socket and a dead PID, fences a second owner, and hardens HTTP", { timeout: 12_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.api.token = " ";
  const socket = cfg.api.socketPath = join(cfg.agent.workspace, "ipc", "ooda.sock");
  const lock = join(cfg.agent.stateDir, "ooda.lock");
  const child = spawn(process.execPath, ["-e",
    "const p = process.argv[1]; require('node:fs').mkdirSync(require('node:path').dirname(p), { mode: 0o700 }); require('node:net').createServer().listen(p, () => process.send('ready'));", socket],
    { stdio: ["ignore", "ignore", "inherit", "ipc"] });
  const exited = once(child, "exit");
  t.after(async () => { child.kill("SIGKILL"); await exited; });
  await once(child, "message");
  await mkdir(cfg.agent.stateDir);
  await writeFile(lock, `${child.pid}\n`);
  child.kill("SIGKILL");
  await exited;
  await access(socket);

  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const { dispatched, queued } = (() => {
    const seed = new StateDb(daemon.db.dbPath);
    try {
      const commit = (eventKey: string) => seed.commitIngress({
        eventKey, sessionKey: "recover:fixture", principal, prompt: eventKey, recoveryMeta: { upstream: eventKey },
      });
      const dispatched = commit("already attempted");
      const queued = commit("queued across reboot");
      assert.ok(dispatched.eventId && queued.eventId);
      assert.equal(seed.claimIngressDispatch(dispatched.eventId, "lost-run"), true);
      const job = daemon.cron.upsertJob({ id: "job", enabled: false, scheduleKind: "every", scheduleExpr: "1h",
        payloadKind: "agentTurn", payloadText: "Check status" });
      seed.recordCronRun({ id: "lost-cron", jobId: "job", startedAt: 1, endedAt: null, status: "running",
        summary: null, error: null, sessionId: null }, job.instanceId);
      const childSession = seed.ensureSession({ sessionKey: "subagent:lost", principal, lane: "subagent" }, queued.sessionId);
      seed.upsertChildRun({ runId: "lost-child", childSessionId: childSession.sessionId, parentSessionId: queued.sessionId,
        startedAt: 1, endedAt: null, status: "running", resultText: null, error: null, label: "child", task: "task",
        runner: cfg.runtime.backend, model: null, medium: null, channelId: null, threadId: null, cardMessageId: null });
      seed.recordOutboundIntent({ operationId: "lost-send", sessionId: queued.sessionId,
        medium: principal.medium, target: { channelId: principal.channelId }, status: "in_flight" });
      return { dispatched, queued };
    } finally { seed.close(); }
  })();
  assert.ok(dispatched.eventId && queued.eventId);
  const { apiPort, apiSocket } = await daemon.start();
  assert.equal(apiSocket, socket);
  assert.equal((await stat(socket)).mode & 0o777, 0o600);
  const sql = new DatabaseSync(daemon.db.dbPath, { readOnly: true });
  t.after(() => sql.close());
  const dispatchStatus = (id: string) => sql.prepare("SELECT status FROM ingress_dispatches WHERE event_id = ?").get(id)?.status;
  assert.equal(dispatchStatus(dispatched.eventId), "interrupted");
  assert.equal(dispatchStatus(queued.eventId), "queued");
  const [interrupted] = daemon.db.listCronRuns("job");
  assert.equal(interrupted.status, "interrupted");
  assert.ok(interrupted.endedAt);
  assert.match(interrupted.error ?? "", /restart/i);
  const recoveredJob = daemon.cron.getJob("job");
  assert.equal(recoveredJob?.lastStatus, interrupted.status);
  assert.equal(recoveredJob?.lastRunAt, interrupted.startedAt);
  assert.equal(recoveredJob?.lastError, interrupted.error);
  assert.equal(daemon.db.getChildRun("lost-child")?.status, "interrupted");
  assert.ok(daemon.db.getChildRun("lost-child")?.endedAt);
  assert.equal(sql.prepare("SELECT status FROM outbound_intents WHERE operation_id = 'lost-send'").get()?.status, "unknown");
  const recoveredSession = daemon.transcripts.getSession(queued.sessionId)!;
  const { details } = await daemon.tools.execute("fixture_capture", {}, {
    ...recoveredSession, agentId: cfg.agent.id, workspace: cfg.agent.workspace, principal, runId: "recover",
  });
  // The medium starts after restart recovery: its host view already excludes the interrupted dispatch.
  assert.deepEqual((details?.pendingOnStart as { eventId: string }[]).map(({ eventId }) => eventId), [queued.eventId]);
  assert.equal(daemon.db.listPendingIngress(principal.medium)[0].eventId, queued.eventId);
  const recover = (eventId: string) => daemon.engine.dispatchTurn({
    sessionId: queued.sessionId, sessionKey: recoveredSession.sessionKey, ingressEventId: eventId, prompt: "wrong", principal,
  });
  assert.equal((await recover(dispatched.eventId)).noReply, true);
  assert.match((await recover(queued.eventId)).text, /^queued across reboot\|/);
  assert.equal(dispatchStatus(queued.eventId), "settled");
  const base = `http://127.0.0.1:${apiPort}`;
  assert.equal((await fetch(base + "/health", { headers: { Origin: "https://example.test" } })).status, 403);
  const blocked = (headers: Record<string, string>) => fetch(base + "/v1/turns", { method: "POST", headers, body: "{}" });
  assert.equal((await blocked({})).status, 415);
  assert.equal((await blocked({ "content-type": "application/json", authorization: "Bearer fake" })).status, 401);
  const competing = new OodaDaemon(cfg, { localOnly: true });
  await assert.rejects(competing.start(), { message: /Daemon already running/, lockPath: lock, pid: process.pid });
  assert.equal((await fetch(base + "/status")).status, 200);
  await daemon.stop();
  await assert.rejects(access(lock), { code: "ENOENT" });
});

test("Unix API counts active command crons and honors cron history limits", { timeout: 10_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const { apiSocket } = await daemon.start();
  assert.ok(apiSocket);
  const job = daemon.cron.upsertJob({ name: "Command fixture", scheduleKind: "every", scheduleExpr: "5m",
    payloadKind: "command", payloadText: "while [ ! -f finish-command ]; do sleep 0.05; done", timeoutSec: 5 });
  for (let i = 0; i < 51; i++) daemon.db.recordCronRun({ id: `fixture-${i}`, jobId: job.id, startedAt: i,
    endedAt: i + 1, status: "ok", summary: null, error: null, sessionId: null }, job.instanceId);
  const active = daemon.cron.runNow(job.id);
  try {
    const { status, body } = await unixRequest(apiSocket, "/status");
    assert.equal(status, 200);
    assert.equal(JSON.parse(body).runningCronRuns, 1);
    assert.deepEqual(JSON.parse(body).activeTurns, []);
  } finally {
    await writeFile(join(cfg.agent.workspace, "finish-command"), "");
    await active;
  }
  assert.equal((await active).status, "ok");
  assert.equal(JSON.parse((await unixRequest(apiSocket, "/status")).body).runningCronRuns, 0);
  const path = `/v1/cron/${encodeURIComponent(job.id)}/runs`;
  for (const [query, count] of [["", 50], ["?limit=2", 2], ["?limit=0", 52]] as const) {
    const response = await unixRequest(apiSocket, path + query);
    assert.equal(response.status, 200);
    assert.equal(JSON.parse(response.body).length, count);
    assert.equal(JSON.parse(response.body)[0].id, (await active).id);
  }
  assert.equal((await unixRequest(apiSocket, path + "?limit=-1")).status, 400);
  const queryRoute = await unixRequest(apiSocket, `/v1/cron/runs?jobId=${encodeURIComponent(job.id)}&limit=0`);
  assert.equal(queryRoute.status, 200);
  assert.equal(JSON.parse(queryRoute.body).length, 52);
});

test("daemon boot recovers interrupted orchestrators once in their originating Slack thread", { timeout: 15_000 }, async (t) => {
  for (const mode of ["shutdown", "hard crash", "cancelled", "opt-out"] as const) await t.test(mode, async (t) => {
    const { cfg, configPath } = await fixture(t);
    const slack = { medium: "slack", accountId: "T1", channelId: "C1", threadId: "123.456", chatType: "channel", userId: "U1" } as const;
    cfg.plugins[0].config = { medium: slack.medium };
    cfg.cron.enabled = false;
    await writeFile(configPath, JSON.stringify({
      ...cfg, subagents: { ...cfg.subagents, ...(mode === "opt-out" && { notifyOnRestartInterrupt: false }) },
    }));
    const newDaemon = () => {
      const daemon = new OodaDaemon(loadConfig(configPath, { required: true }).config, { configPath });
      t.after(() => daemon.stop());
      return daemon;
    };
    const first = newDaemon();
    await first.start();
    const ready = new Promise<void>((resolve) => first.bus.on("child.lifecycle", (event) => {
      if (event.type === "progress" && event.statusText === "[verify] One check left.") resolve();
    }));
    const input = { sessionKey: "slack:C1:123.456", principal: slack };
    const parent = await first.engine.runTurn({ ...input, prompt: "Start restart probe" });
    const runId = parent.text;
    const capture = (daemon: OodaDaemon) => daemon.tools.execute("fixture_capture", {}, {
      ...daemon.transcripts.getSession(parent.sessionId)!, agentId: cfg.agent.id, workspace: cfg.agent.workspace,
      principal: slack, runId: parent.runId,
    });
    await ready;
    const running = first.db.getChildRun(runId);
    assert.equal(running?.status, "running");
    assert.ok(running);
    const { details: original } = await capture(first);
    assert.deepEqual(original?.deliveries, []);
    const [{ system }] = original?.restartPrompts as Array<{ system: string }>;
    if (mode === "cancelled") await first.engine.runTurn({ ...input, prompt: `Cancel restart probe ${runId}` });
    await first.stop();

    const recovered = newDaemon();
    // Model the durable SQLite state left by SIGKILL: no shutdown handler ran.
    if (mode === "hard crash") recovered.db.upsertChildRun(running);
    const before = recovered.db.getChildRun(runId);
    if (mode === "cancelled") {
      assert.equal(before?.status, "killed");
      assert.equal(before?.error, "changed plans");
    } else if (mode !== "hard crash") {
      assert.equal(before?.status, "interrupted");
      assert.equal(before?.remindCount, 0);
    }
    await recovered.start();
    await recovered.subagents.settleSession(parent.sessionId);
    const after = recovered.db.getChildRun(runId);
    assert.equal(after?.status, mode === "cancelled" ? "killed" : "interrupted");
    assert.equal(after?.resolution, mode === "cancelled" ? "dismissed" : null);
    assert.ok(after?.endedAt);
    if (mode !== "cancelled") assert.equal(after?.error, "Interrupted by daemon restart");
    const { details } = await capture(recovered);
    if (mode === "shutdown" || mode === "hard crash") {
      assert.equal(after?.remindCount, 1);
      assert.ok(after?.lastRemindedAt);
      assert.deepEqual(await recovered.subagents.sweepLedger(), { notifiedRuns: 0, entries: [] });
      const prompts = details?.restartPrompts as Array<{ system: string; sessionId: string; prompt: string }>;
      assert.equal(prompts.length, 1);
      assert.equal(prompts[0].system, system);
      assert.equal(prompts[0].sessionId, parent.sessionId);
      for (const part of [runId, "Restart probe", "verify", "One check left."]) assert.ok(prompts[0].prompt.includes(part), part);
      assert.deepEqual(details?.deliveries, [{
        target: { accountId: slack.accountId, channelId: slack.channelId, threadId: slack.threadId },
        text: "The restart interrupted my check. Want me to retry?",
      }]);
    } else {
      assert.equal(after?.remindCount, 0);
      assert.deepEqual(details?.restartPrompts, []);
      assert.deepEqual(details?.deliveries, []);
    }
    if (mode === "opt-out") {
      const sweep = await recovered.subagents.sweepLedger();
      assert.equal(sweep.notifiedRuns, 1);
      assert.equal(sweep.entries[0]?.runId, runId);
      assert.equal(recovered.db.getChildRun(runId)?.resolution, null);
    }
    await recovered.stop();

    const next = newDaemon();
    await next.start();
    await next.subagents.settleSession(parent.sessionId);
    const { details: repeated } = await capture(next);
    assert.deepEqual(repeated?.restartPrompts, []);
    assert.deepEqual(repeated?.deliveries, []);
  });
});

test("ledger commands use Unix IPC and the ledger API also serves authenticated HTTP", { timeout: 12_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.cron.enabled = false;
  Object.assign(cfg.subagents.ledger, { sweepIntervalSec: 0, remindCooldownSec: 0, maxRemindersPerRun: 0 });
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const { apiPort } = await daemon.start();
  // An offline fallback cannot find these rows at the CLI's configured alternate state dir.
  const cliConfig = { ...cfg, agent: { ...cfg.agent, stateDir: join(cfg.agent.workspace, "absent-state") } };
  await writeFile(configPath, JSON.stringify(cliConfig));
  const cli = async (...args: string[]) => JSON.parse((await exec(process.execPath, [cliEntry, "--config", configPath, ...args])).stdout);
  const origin = { ...principal, accountId: "fixture-account", threadId: "original-thread" };
  const parent = await daemon.engine.runTurn({ sessionKey: "fixture:ledger", principal: origin, prompt: "User request" });
  const { runId } = daemon.subagents.spawn({ parentSessionId: parent.sessionId, principal: origin,
    task: "Complete without an immediate wake", isOrchestrator: true });
  const worker = daemon.subagents.spawn({ parentSessionId: parent.sessionId, principal: origin, task: "Ordinary worker" });
  await daemon.subagents.settleSession(parent.sessionId);
  assert.equal(daemon.db.getChildRun(runId)?.status, "completed");
  assert.equal(daemon.db.getChildRun(worker.runId)?.status, "completed");
  const statusUrl = `http://127.0.0.1:${apiPort}`;
  const authorization = { authorization: `Bearer ${cfg.api.token}` };
  const sessions = await fetch(`${statusUrl}/v1/sessions?limit=0`, { headers: authorization });
  assert.equal(sessions.status, 200);
  assert.ok((await sessions.json()).sessions.some(({ sessionId }: { sessionId: string }) => sessionId === parent.sessionId));
  assert.equal((await fetch(`${statusUrl}/v1/ledger`)).status, 401);
  const httpList = await fetch(`${statusUrl}/v1/ledger?unresolved=1`, { headers: authorization });
  assert.equal(httpList.status, 200);
  assert.equal((await httpList.json()).entries[0].runId, runId);
  const invalid = await fetch(`${statusUrl}/v1/ledger/resolve`, { method: "POST", headers: { ...authorization, "content-type": "application/json" },
    body: JSON.stringify({ runId, resolution: "invalid" }) });
  assert.equal(invalid.status, 400);
  const workerResolution = await fetch(`${statusUrl}/v1/ledger/resolve`, { method: "POST",
    headers: { ...authorization, "content-type": "application/json" }, body: JSON.stringify({ runId: worker.runId, resolution: "dismissed" }) });
  assert.equal(workerResolution.status, 404);
  await assert.rejects(cli("ledger", "clear", worker.runId), /HTTP 404.*run_not_found/);
  assert.equal((await cli("status")).unresolvedOrchestrators, 1);
  assert.deepEqual((await cli("ledger", "list", "--unresolved")).entries.map(({ runId }: { runId: string }) => runId), [runId]);
  const sweep = await cli("ledger", "sweep");
  assert.equal(sweep.notifiedRuns, 1);
  assert.equal(sweep.entries[0]?.runId, runId);
  assert.deepEqual(await cli("ledger", "sweep"), { notifiedRuns: 0, entries: [] });
  assert.deepEqual(await cli("ledger", "clear", runId), { resolved: true, runId, resolution: "dismissed", note: null });
  const capture = await daemon.tools.execute("fixture_capture", {}, {
    ...daemon.transcripts.getSession(parent.sessionId)!, agentId: cfg.agent.id, workspace: cfg.agent.workspace, principal: origin, runId: parent.runId,
  });
  assert.deepEqual(capture.details?.deliveries, [{ target: { accountId: origin.accountId, channelId: origin.channelId, threadId: origin.threadId },
    text: "Work needs follow-up." }]);
  assert.equal(daemon.db.getChildRun(runId)?.remindCount, 1);
  await daemon.stop();
  await writeFile(configPath, JSON.stringify(cfg));
  assert.equal((await cli("ledger", "list")).entries[0]?.resolution, "dismissed");
  await assert.rejects(cli("ledger", "clear", worker.runId), /Run not found/);
  const db = new DatabaseSync(daemon.db.dbPath, { readOnly: true });
  try { assert.equal(db.prepare("SELECT resolution FROM child_runs WHERE run_id = ?").get(worker.runId)?.resolution, null); }
  finally { db.close(); }
  assert.deepEqual(await cli("ledger", "clear", runId), { resolved: true, runId, resolution: "dismissed", note: null });
  await assert.rejects(cli("ledger", "sweep"), /requires a running daemon/);
});

test("daemon starts the periodic ledger sweeper and skips archived parents", { timeout: 5000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.cron.enabled = false;
  Object.assign(cfg.subagents.ledger, { sweepIntervalSec: 0.02, staleRunningSec: 0 });
  cfg.api.enabled = false;
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  await daemon.start();
  const parent = daemon.db.ensureSession({ sessionKey: "fixture:periodic", principal });
  const archived = daemon.db.ensureSession({ sessionKey: "fixture:archived", principal });
  const spawn = (parentSessionId: string) => daemon.subagents.spawn({
    parentSessionId, principal, task: "Complete without an immediate wake", isOrchestrator: true,
  });
  const raw = new DatabaseSync(daemon.db.dbPath);
  try { raw.prepare("UPDATE sessions SET status = 'archived' WHERE session_id = ?").run(archived.sessionId); }
  finally { raw.close(); }
  const inactive = spawn(archived.sessionId);
  const seen = new Promise<void>((resolve) => {
    daemon.bus.on("transcript.committed", (event) => {
      if (event.sessionId === parent.sessionId && event.kind === "assistant") resolve();
    });
  });
  const active = spawn(parent.sessionId);
  await seen;
  assert.equal(daemon.db.getChildRun(active.runId)?.remindCount, 1);
  assert.equal(daemon.db.getChildRun(inactive.runId)?.remindCount, 0);
});

test("a ledger sweep during maintenance preserves the only durable reminder", async (t) => {
  const { cfg } = await fixture(t);
  Object.assign(cfg.subagents.ledger, { sweepIntervalSec: 0, maxRemindersPerRun: 1 });
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const parent = await daemon.engine.runTurn({ sessionKey: "maintenance-ledger", principal, prompt: "User request" });
  const { runId } = daemon.subagents.spawn({ parentSessionId: parent.sessionId, principal, task: "Complete without a wake", isOrchestrator: true });
  await daemon.subagents.settleSession(parent.sessionId);
  assert.equal(daemon.db.getChildRun(runId)?.status, "completed");
  const lease = daemon.quiesce({ leaseMs: 0, leaseToken: "ledger-maintenance" });
  assert.ok(lease.ok);
  assert.deepEqual(await daemon.subagents.sweepLedger(), { notifiedRuns: 0, entries: [] });
  assert.equal(daemon.db.getChildRun(runId)?.remindCount, 0);
  daemon.unquiesce({ leaseToken: lease.leaseToken });
  assert.equal((await daemon.subagents.sweepLedger()).entries[0]?.runId, runId);
  assert.equal(daemon.db.getChildRun(runId)?.remindCount, 1);
});

test("a silent completion resolves only with a surviving delivery receipt for the exact origin", async (t) => {
  const { cfg } = await fixture(t);
  cfg.subagents.ledger.sweepIntervalSec = 0;
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const origin = { ...principal, accountId: "origin-account", threadId: "origin-thread" };
  const parent = await daemon.engine.runTurn({ sessionKey: "direct-delivery", principal: origin, prompt: "Send the complete result" });
  const cases = [
    ["match", true], ["wrong run", false], ["wrong account", false], ["wrong thread", false],
    ["unconfirmed", false], ["missing", false], ["edited", false], ["deleted", false],
    ["unconfirmed delete", true], ["different account delete", true],
    ["parent posted", true], ["wrong parent thread", false],
  ] as const;
  for (const [proof, resolves] of cases) {
    await t.test(proof, async () => {
      const parentReceiptIds = new Set(daemon.transcripts.listOutboundIntents({ sessionId: parent.sessionId, limit: 0 })
        .map(({ intentId }) => intentId));
      const { runId } = daemon.subagents.spawn({ parentSessionId: parent.sessionId, principal: origin,
        task: `Direct delivery proof: ${proof}`, isOrchestrator: true, wakeOnComplete: true });
      await daemon.subagents.settleSession(parent.sessionId);
      const child = daemon.db.getChildRun(runId);
      assert.equal(child?.status, "completed");
      const parentReceipts = daemon.transcripts.listOutboundIntents({ sessionId: parent.sessionId, limit: 0 })
        .filter(({ intentId }) => !parentReceiptIds.has(intentId));
      assert.equal(parentReceipts.length, proof.includes("parent") ? 1 : 0, "silent wake only posts through the tool");
      assert.ok(parentReceipts.every(({ externalId }) => externalId?.startsWith("tool-answer:")));
      assert.equal(child?.resolution, resolves ? "resolved" : null);
    });
  }
});

test("a restarted daemon reconciles a completed child's surviving post on a silent reminder", async (t) => {
  const { cfg } = await fixture(t);
  cfg.subagents.ledger.sweepIntervalSec = 0;
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  await daemon.start();
  const origin = { ...principal, accountId: "origin-account", threadId: "origin-thread" };
  const parent = await daemon.engine.runTurn({ sessionKey: "recovered-delivery", principal: origin, prompt: "Send the complete result" });
  const { runId, childSessionId } = daemon.subagents.spawn({ parentSessionId: parent.sessionId, principal: origin,
    task: "Direct delivery proof: match", label: "Restart receipt check", isOrchestrator: true });
  await daemon.subagents.settleSession(parent.sessionId);
  assert.equal(daemon.db.getChildRun(runId)?.status, "completed");
  assert.equal(daemon.db.getChildRun(runId)?.resolution, null);
  const [post] = daemon.transcripts.listOutboundIntents({ sessionId: childSessionId, limit: 0 });
  assert.equal(post?.status, "committed");
  await daemon.stop();

  const restarted = new OodaDaemon(cfg);
  t.after(() => restarted.stop());
  await restarted.start();
  assert.equal((await restarted.subagents.sweepLedger([runId])).notifiedRuns, 1);
  assert.equal(restarted.db.getChildRun(runId)?.resolution, "resolved");
  assert.equal(restarted.db.getChildRun(runId)?.telemetry?.turnRunId, post.runId);
  assert.deepEqual(restarted.transcripts.listOutboundIntents({ sessionId: parent.sessionId }), []);
});

test("Unix API creates a private socket directory and closes on socket chmod failure", {
  skip: process.platform !== "darwin" && process.platform !== "linux",
}, async (t) => {
  const { cfg, configPath } = await fixture(t);
  const socket = cfg.api.socketPath = join(cfg.agent.workspace, "private-ipc", "ooda.sock");
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const chmod = fs.chmodSync;
  t.mock.method(fs, "chmodSync", (file: fs.PathLike, mode: fs.Mode) => {
    if (file === socket) throw new Error("socket chmod denied");
    chmod(file, mode);
  });
  await assert.rejects(daemon.start(), /socket chmod denied/);
  assert.equal((await stat(dirname(socket))).mode & 0o777, 0o700);
  await assert.rejects(access(socket), { code: "ENOENT" });
  await assert.rejects(access(join(cfg.agent.stateDir, "ooda.lock")), { code: "ENOENT" });
});

test("CLI uses resident Unix IPC and backs up its live database", { timeout: 30_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.api.port = -1;
  await writeFile(configPath, JSON.stringify(cfg));
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  await daemon.start();
  const cli = (...args: string[]) => exec(process.execPath, [cliEntry, "--config", configPath, ...args]);
  assert.equal(JSON.parse((await cli("status")).stdout).toolsRegistered, daemon.tools.list().length);
  assert.equal((await cli("chat", "--session", "cli:ipc", "IPC turn")).stdout.trim(), "IPC turn|plain");
  const session = daemon.transcripts.getSessionByKey("cli:ipc");
  assert.equal(session?.lane, "cli");
  const job = daemon.cron.upsertJob({ scheduleKind: "every", scheduleExpr: "5m", payloadKind: "agentTurn", payloadText: "Run via IPC" });
  const run = JSON.parse((await cli("cron", "run", job.id)).stdout);
  assert.equal(run.status, "ok");
  assert.equal(daemon.cron.listRuns(job.id)[0]?.id, run.id);
  // These calls must enter the resident scheduler instead of opening a second writer.
  const writes = t.mock.method(daemon.cron, "upsertJob");
  const added = JSON.parse((await cli("cron", "add", "--payload", "Don't execute", "--thinking", "high", "--skip-if-scratch-empty", "true",
    "--delivery", "announce", "--medium", "fixture", "--channel", "room", "--thread-id", "old-thread")).stdout);
  assert.equal(added.thinking, "high");
  await cli("cron", "update", added.id, "--thinking", "xhigh", "--channel", "different-room");
  assert.equal(daemon.cron.getJob(added.id)?.thinking, "xhigh");
  assert.equal(daemon.cron.getJob(added.id)?.skipIfScratchEmpty, true);
  assert.equal(daemon.cron.getJob(added.id)?.deliveryThreadTs, null);
  await cli("cron", "update", added.id, "--thinking", "null", "--channel", "room", "--thread-id", "new-thread", "--skip-if-scratch-empty", "false");
  assert.equal(daemon.cron.getJob(added.id)?.skipIfScratchEmpty, false);
  assert.equal(daemon.cron.getJob(added.id)?.thinking, null);
  assert.equal(daemon.cron.getJob(added.id)?.deliveryThreadTs, "new-thread");
  assert.equal(writes.mock.callCount(), 3);
  const listed = JSON.parse((await cli("cron", "list")).stdout);
  assert.ok(listed.some(({ id }: { id: string }) => id === added.id));
  await assert.rejects(cli("cron", "update", added.id, "--chanel", "typo"), /Unknown option '--chanel'/);
  await assert.rejects(cli("cron", "add", "--kind", "hourly", "--payload", "test"), /--kind must be one of/);
  const disabledPath = join(cfg.agent.workspace, "disabled.json");
  await writeFile(disabledPath, JSON.stringify({ ...cfg, api: { ...cfg.api, enabled: false } }));
  const disabled = (...args: string[]) => exec(process.execPath, [cliEntry, "--config", disabledPath, ...args]);
  await assert.rejects(disabled("status"), { code: 3, stderr: /Daemon API is disabled/ });
  await assert.rejects(disabled("chat", "must not reach the listening socket"), /Daemon already running/);
  await assert.rejects(disabled("cron", "run", job.id), /Daemon already running/);
  await assert.rejects(disabled("cron", "test", job.id, "--persist-state"), /Daemon already running/);
  const dest = join(cfg.agent.workspace, "live-backup.db");
  await cli("backup", dest);
  const snapshot = new DatabaseSync(dest, { readOnly: true });
  try {
    assert.equal(snapshot.prepare("PRAGMA integrity_check").get()?.integrity_check, "ok");
    assert.equal(snapshot.prepare("SELECT session_id FROM sessions WHERE session_key = 'cli:ipc'").get()?.session_id, session?.sessionId);
  } finally { snapshot.close(); }
  await assert.rejects(cli("backup", dest), /EEXIST/);
  assert.ok(session);
  const proc = await daemon.tools.execute("process", { action: "start", command: "exec sleep 60" }, {
    sessionId: session.sessionId, sessionKey: session.sessionKey, conversationId: session.conversationId,
    agentId: cfg.agent.id, workspace: cfg.agent.workspace, principal, lane: "cli", runId: "process-stop",
  });
  const pid = proc.details?.pid;
  assert.ok(typeof pid === "number");
  await daemon.stop();
  assert.throws(() => process.kill(pid, 0), { code: "ESRCH" });
});

test("cron test uses Unix IPC to preview a destination without model, delivery or run writes", { timeout: 12_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  const daemon = new OodaDaemon(cfg, { configPath });
  t.after(() => daemon.stop());
  const { apiPort } = await daemon.start();
  const job = daemon.cron.upsertJob({ id: "nightly/check", scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn",
    payloadText: "Don't execute", deliveryMode: "announce", deliveryMedium: "fixture", deliveryChannel: "room", deliveryThreadTs: "12.5",
    triggerScript: 'return { fire: false, state: { checked: true } }' });
  const cli = async (...args: string[]) => JSON.parse((await exec(process.execPath, [cliEntry, "--config", configPath, ...args])).stdout);
  const dry = await cli("cron", "test", job.id, "--sample-text", " `NO_REPLY` ");
  assert.equal(dry.gate.fire, false);
  assert.equal(dry.gate.stateWritten, false);
  assert.equal(dry.delivery.resolved, true);
  assert.deepEqual(dry.delivery.target, { channelId: "resolved-room", threadId: "12.5" });
  assert.equal(dry.delivery.suppressesNoReply, true);
  assert.equal(dry.delivery.wouldDeliverSample, false);
  assert.equal(daemon.cron.getJob(job.id)?.triggerState, null);
  const checked = await cli("cron", "test", job.id, "--persist-state", "--sample-text", "An update");
  assert.equal(checked.gate.stateWritten, true);
  assert.equal(checked.delivery.wouldDeliverSample, true);
  assert.deepEqual(daemon.cron.getJob(job.id)?.triggerState, { checked: true });
  const response = await fetch(`http://127.0.0.1:${apiPort}/v1/cron/${encodeURIComponent(job.id)}/test`, {
    method: "POST", headers: { authorization: `Bearer ${cfg.api.token}`, "content-type": "application/json" }, body: "{}",
  });
  assert.equal(response.status, 404, "trigger scripts are executable only through the private Unix API");
  const socketPath = cfg.api.socketPath!;
  const endpoint = `/v1/cron/${encodeURIComponent(job.id)}/test`;
  assert.equal((await unixRequest(socketPath, endpoint, { persistState: "true" })).status, 400);
  assert.equal((await unixRequest(socketPath, endpoint, { extra: true })).status, 400);
  await assert.rejects(cli("cron", "test", "missing"), /HTTP 404/);
  assert.deepEqual(daemon.cron.listRuns(job.id), []);
  assert.equal(daemon.db.countSessions(), 0);

  const patched = await unixRequest(socketPath, "/v1/cron/upsert", {
    id: job.id, trigger: null, timeoutSec: 0, deliveryThreadId: "api-thread", deliveryThreadTs: "stale",
    enabled: false, timezone: "UTC", sessionTarget: "main", runner: "fixture-model", model: "fixture", thinking: "low",
  });
  assert.equal(patched.status, 200, patched.body);
  let saved = JSON.parse(patched.body);
  assert.equal(saved.triggerScript, null);
  assert.equal(saved.timeoutSec, 0);
  assert.equal(saved.deliveryThreadId, "api-thread");
  assert.equal(saved.deliveryThreadTs, "api-thread");
  assert.equal(saved.enabled, false);
  assert.equal(saved.timezone, "UTC");
  assert.equal(saved.sessionTarget, "main");
  assert.equal(saved.runner, "fixture-model");
  assert.equal(saved.model, "fixture");
  assert.equal(saved.thinking, "low");

  await cli("cron", "update", job.id, "--trigger", "return { fire: false }", "--timeout-sec", "6", "--thread-id", "cli-thread");
  const unchanged = await cli("cron", "update", job.id, "--name", "Renamed");
  assert.equal(unchanged.triggerScript, "return { fire: false }");
  assert.equal(unchanged.timeoutSec, 6);
  saved = await cli("cron", "update", job.id, "--trigger", "null", "--timeout-sec", "0");
  assert.equal(saved.triggerScript, null);
  assert.equal(saved.timeoutSec, 0);
  assert.equal(saved.deliveryThreadId, "cli-thread");
  assert.equal(saved.deliveryThreadTs, "cli-thread");
  saved = await cli("cron", "update", job.id, "--trigger-script", "null", "--thread-ts", "null");
  assert.equal(saved.triggerScript, null);
  assert.equal(saved.deliveryThreadId, null);
});

test("offline cron list neither bootstraps missing state nor migrates an existing database", async (t) => {
  const { cfg, configPath } = await fixture(t);
  const cli = async (...args: string[]) => JSON.parse((await exec(process.execPath, [cliEntry, "--config", configPath, ...args])).stdout);
  const workspace = join(cfg.agent.workspace, "unused-workspace");
  await writeFile(configPath, JSON.stringify({ ...cfg, agent: { ...cfg.agent, workspace } }));
  assert.deepEqual(await cli("cron", "list"), []);
  assert.equal(fs.existsSync(workspace), false);
  assert.equal(fs.existsSync(cfg.agent.stateDir), false);

  const saved = await cli("cron", "add", "--payload", "Existing job", "--thread-ts", "12.4", "--thinking", "high");
  const dbPath = join(cfg.agent.stateDir, "ooda.db");
  const db = new DatabaseSync(dbPath);
  try { db.exec("PRAGMA journal_mode = DELETE; ALTER TABLE cron_jobs DROP COLUMN thinking"); }
  finally { db.close(); }
  const before = fs.readFileSync(dbPath);
  assert.deepEqual(await cli("cron", "list"), [{ ...saved, thinking: null }]);
  assert.deepEqual(fs.readFileSync(dbPath), before);
  assert.deepEqual(fs.readdirSync(cfg.agent.stateDir), ["ooda.db"]);
});

test("offline ledger and cron writes leave pre-ledger schema and child rows unchanged under an active lock", async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.api.enabled = false;
  await writeFile(configPath, JSON.stringify(cfg));
  const filename = join(cfg.agent.stateDir, "ooda.db");
  const owner = new StateDb(filename);
  const release = owner.acquireDaemonLock();
  t.after(() => { try { release(); } finally { owner.close(); } });
  const parent = owner.ensureSession({ sessionKey: "fixture:legacy-parent", principal });
  const child = owner.ensureSession({ sessionKey: "fixture:legacy-child", principal, lane: "subagent" }, parent.sessionId);
  owner.upsertChildRun({
    runId: "legacy-killed", parentSessionId: parent.sessionId, childSessionId: child.sessionId, label: "legacy", task: "old work",
    status: "killed", runner: cfg.runtime.backend, model: null, medium: principal.medium, channelId: principal.channelId,
    threadId: null, cardMessageId: null, startedAt: 1, endedAt: 2, resultText: null, error: "canceled",
  });
  const old = new DatabaseSync(filename);
  t.after(() => old.close());
  old.exec(`UPDATE child_runs SET telemetry_json = '{"isOrchestrator":true,"depth":1}';
    DROP INDEX idx_child_runs_unresolved;
    ALTER TABLE child_runs DROP COLUMN resolution;
    ALTER TABLE child_runs DROP COLUMN resolution_note;
    ALTER TABLE child_runs DROP COLUMN resolved_at;
    ALTER TABLE child_runs DROP COLUMN wake_delivered;
    ALTER TABLE child_runs DROP COLUMN last_reminded_at;
    ALTER TABLE child_runs DROP COLUMN remind_count;`);
  const snapshot = () => ({
    schema: old.prepare("SELECT type, name, sql FROM sqlite_schema ORDER BY type, name").all(),
    children: old.prepare("SELECT * FROM child_runs ORDER BY run_id").all(),
  });
  const before = snapshot();
  for (const args of [["ledger", "clear", "legacy-killed"], ["cron", "add", "--payload", "do not save"], ["cron", "run", "missing"]]) {
    await assert.rejects(exec(process.execPath, [cliEntry, "--config", configPath, ...args]), /Daemon already running/);
    assert.deepEqual(snapshot(), before, args.join(" "));
  }
});

test("daemon handles fatal errors and a second signal even during startup", { timeout: 12_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  for (const [boot, reason, error] of [
    ["reject", "unhandled rejection", /fixture unhandled/],
    ["throw", "uncaught exception", /fixture uncaught/],
    ["stall", "second shutdown signal", /SIGTERM/],
  ] as const) {
    cfg.plugins[0].config = { boot };
    cfg.agent.stateDir = join(cfg.agent.workspace, boot);
    await writeFile(configPath, JSON.stringify(cfg));
    const child = spawn(process.execPath, [daemonEntry, "--config", configPath], { stdio: ["ignore", "pipe", "pipe"] });
    const exit = once(child, "exit");
    t.after(async () => { child.kill("SIGKILL"); await exit; });
    let stderr = "";
    child.stderr.setEncoding("utf8").on("data", (chunk: string) => { stderr += chunk; });
    const lines = createInterface({ input: child.stdout });
    if (boot === "stall") {
      assert.deepEqual(await once(lines, "line", { signal: t.signal }), ["fixture startup entered"]);
      child.kill("SIGTERM");
      const stopping = JSON.parse(String((await once(lines, "line", { signal: t.signal }))[0]));
      assert.equal(stopping.event, "ooda_daemon_stopping");
      assert.equal(stopping.ts, new Date(stopping.ts).toISOString());
      assert.equal(stopping.pid, child.pid);
      child.kill("SIGTERM");
    }
    const [code, signal] = await exit;
    // Wait for stdio to drain before checking the fatal diagnostic.
    if (child.stderr.readable) await once(child.stderr, "end");
    assert.equal(code, 1);
    assert.equal(signal, null);
    const fatalLine = stderr.split("\n").find((line) => line.startsWith('{"event":"ooda_daemon_fatal"'));
    assert.ok(fatalLine, stderr);
    const fatal = JSON.parse(fatalLine);
    assert.equal(fatal.reason, reason);
    assert.match(fatal.error, error);
    assert.equal(fatal.ts, new Date(fatal.ts).toISOString());
    assert.equal(fatal.pid, child.pid);
    lines.close();
  }
});

test("daemon shutdown cancels a deadline-free MCP handshake before starting the next service", { timeout: 5_000 }, async t => {
  const { cfg, configPath } = await fixture(t);
  let received!: (response: import("node:http").ServerResponse) => void;
  const initializing = new Promise<import("node:http").ServerResponse>(resolve => { received = resolve; });
  const server = createServer(async (req, res) => {
    for await (const _ of req) { /* read the stalled initialization request */ }
    received(res);
  }).listen(0, "127.0.0.1");
  t.after(() => { server.closeAllConnections(); server.close(); });
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");
  cfg.plugins[0].config = { boot: "probe" };
  cfg.plugins.unshift({ id: "ooda-mcp", package: "@unblocklabs/ooda-mcp", config: {
    startupTimeoutMs: 0, servers: { stalled: { url: `http://127.0.0.1:${address.port}` } },
  } });
  await writeFile(configPath, JSON.stringify(cfg));
  const child = spawn(process.execPath, [daemonEntry, "--config", configPath], { stdio: ["ignore", "pipe", "pipe"] });
  let stdout = "";
  let stderr = "";
  child.stdout.setEncoding("utf8").on("data", data => { stdout += data; });
  child.stderr.setEncoding("utf8").on("data", data => { stderr += data; });
  const closed = once(child, "close");
  let response: import("node:http").ServerResponse | undefined;
  try {
    const entered = await Promise.race([initializing, closed.then(() => undefined)]);
    assert(entered, stderr);
    response = entered;
    const disconnected = once(entered, "close");
    child.kill("SIGTERM");
    const exit = await Promise.race([closed, delay(1_500, "hung", { ref: false })]);
    assert.deepEqual(exit, [0, null], stderr);
    await disconnected;
    assert.doesNotMatch(stdout, /fixture startup entered|ooda_daemon_started/);
  } finally {
    if (response && !response.destroyed) response.writeHead(500).end();
    if (child.exitCode === null) child.kill("SIGKILL");
    await closed;
  }
});

test("namespaced MCP tools validate centrally and reconnect after their stdio server exits", { timeout: 10_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  const sdk = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/index.js"));
  const stdio = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/server/stdio.js"));
  const schemas = JSON.stringify(import.meta.resolve("@modelcontextprotocol/sdk/types.js"));
  const fixtureServer = `
    import { Server } from ${sdk};
    import { StdioServerTransport } from ${stdio};
    import { CallToolRequestSchema, ListToolsRequestSchema } from ${schemas};
    const server = new Server({ name: "echo", version: "1" }, { capabilities: { tools: {} } });
    server.setRequestHandler(ListToolsRequestSchema, () => ({ tools: [{ name: "echo.now",
      inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] } }] }));
    server.setRequestHandler(CallToolRequestSchema, ({ params }) => ({
      content: [{ type: "text", text: JSON.stringify({ pid: process.pid, text: params.arguments.text }) }],
    }));
    await server.connect(new StdioServerTransport());
  `;
  cfg.plugins.push({ id: "ooda-mcp", package: "@unblocklabs/ooda-mcp", config: { servers: {
    "local.test": { transport: "stdio", command: process.execPath, args: ["--input-type=module", "-e", fixtureServer] },
  } } });
  const daemon = new OodaDaemon(cfg, { configPath, localOnly: true });
  t.after(() => daemon.stop());
  await daemon.start();
  const session = daemon.db.ensureSession({ sessionKey: "fixture:mcp", principal });
  // Natural sanitized wire names: `local.test` + `echo.now` → `local_test__echo_now`.
  const wireName = "local_test__echo_now";
  assert.ok(daemon.tools.list().some(({ name }) => name === wireName), "the namespaced tool registers under its natural wire name");
  const call = (params: Record<string, unknown>) => daemon.tools.execute(wireName, params, {
    sessionId: session.sessionId, sessionKey: session.sessionKey, conversationId: session.conversationId,
    agentId: cfg.agent.id, workspace: cfg.agent.workspace, principal, lane: "cli", runId: "mcp-reconnect",
  });
  assert.match(JSON.stringify((await call({ text: 4 })).content), /Invalid arguments/);
  const echo = async (text: string) => {
    const { content } = await call({ text });
    assert.ok(content[0]?.type === "text");
    const reply = JSON.parse(content[0].text);
    assert.equal(reply.text, text);
    assert.ok(Number.isInteger(reply.pid));
    return reply.pid as number;
  };
  const first = await echo("first");
  process.kill(first, "SIGTERM"); // PID belongs to this fixture's MCP child.
  while (true) {
    try { process.kill(first, 0); } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ESRCH") break;
      throw err;
    }
    await delay(10, undefined, { signal: t.signal });
  }
  await settled();
  assert.notEqual(await echo("second"), first);
});

test("a turn queued during Pi reaches Codex, then Pi catches up without skipping or duplicating it", { timeout: 15_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  const requests: Array<{ input: Array<{ role?: string; content?: unknown }> }> = [];
  const provider = createServer(async (req, res) => {
    let body = "";
    req.setEncoding("utf8");
    for await (const chunk of req) body += chunk;
    requests.push(JSON.parse(body));
    const turn = requests.length;
    const text = turn === 1 ? "Checking the result" : turn === 2 ? "`NO_REPLY`" : "Pi continued";
    const message = {
      type: "message", id: `msg_${turn}`, role: "assistant", status: "completed",
      content: [{ type: "output_text", text, annotations: [] }],
    };
    const output = turn === 1 ? [message, {
      type: "function_call", id: "fc_queue", call_id: "call_queue", name: "queue_probe", arguments: "{}", status: "completed",
    }] : [message];
    res.writeHead(200, { "content-type": "text/event-stream" });
    const event = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
    event("response.created", { response: { id: `resp_${turn}`, status: "in_progress" } });
    for (const [output_index, item] of output.entries()) {
      event("response.output_item.added", { output_index, item: item === message ? { ...item, content: [] } : item });
      if (item === message) event("response.output_text.delta", { output_index, delta: text });
      event("response.output_item.done", { output_index, item });
    }
    event("response.completed", { response: { id: `resp_${turn}`, status: "completed", output, usage: { input_tokens: 23, output_tokens: 4 } } });
    res.end();
  });
  provider.listen(0, "127.0.0.1");
  await once(provider, "listening");
  t.after(() => {
    provider.closeAllConnections();
    return new Promise<void>((resolve) => provider.close(() => resolve()));
  });
  const address = provider.address();
  assert.ok(address && typeof address !== "string");
  cfg.runtime.provider = "fixture-pi";
  cfg.runtime.foreignContext = { maxChars: 500, maxExcerptChars: 300, maxLabelChars: 9 };
  cfg.runtime.persistWakeContext = false;
  cfg.runtime.providers["fixture-pi"] = {
    api: "openai-responses", baseUrl: `http://127.0.0.1:${address.port}`, apiKey: "test",
    models: [{ id: "fixture-pi", contextWindow: 32_000, maxTokens: 1024, input: ["text", "image"] }],
  };
  const daemon = new OodaDaemon(cfg, { configPath, localOnly: true });
  t.after(() => daemon.stop());
  const sessionKey = "fixture:pi-handoff";
  let queued: IngestCommitReceipt | undefined;
  const png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a5k0AAAAASUVORK5CYII=";
  daemon.tools.register({
    name: "queue_probe", label: "Queue probe", description: "Queue a follow-up while Pi is running",
    parameters: { type: "object" },
    async execute(_, ctx) {
      queued = daemon.engine.commitIngress({ sessionKey, principal, eventKey: "queued", prompt: "queued user prompt" });
      assert.equal(await daemon.engine.steer(ctx.sessionId, "Pi steering only"), true);
      return { content: [{ type: "image", data: png, mimeType: "image/png" }] };
    },
  });
  daemon.engine.registerWakeContributor({ id: "pi-handoff-context", async contribute({ prompt }) {
    return prompt === "Return to Pi" ? { contextBlocks: ["one-turn context"] } : null;
  } });
  await daemon.start();
  const pi = (prompt: string, contextStrategy: "append" | "situated" = "append") =>
    daemon.engine.runTurn({ sessionKey, principal, prompt, contextStrategy, runner: "pi", model: "fixture-pi" });
  const first = await pi("Return to Pi");
  assert.equal(first.noReply, true);
  assert.equal(first.text, "");
  assert.ok(queued);
  const call = daemon.transcripts.readActiveBranch(first.sessionId)?.events.find(({ kind }) => kind === "tool_call");
  assert.ok(call && queued.seq !== undefined && call.seq < queued.seq, "the completed call precedes ingress received inside the tool");
  assert.ok(first.nativeHandleId);
  assert.equal(daemon.db.getBackendHandle(first.sessionId, "pi"), null);
  const second = await daemon.engine.dispatchTurn({ sessionId: first.sessionId, sessionKey,
    ingressEventId: queued.eventId, principal, prompt: "must not execute this", runner: "codex-cli" });
  assert.equal(second.text, "Codex B reply");
  const third = await pi("Pi C prompt");
  assert.equal(third.text, "Pi continued");
  assert.equal(requests[2].input.filter(({ role, content }) => role === "user" && JSON.stringify(content).includes("queued user prompt")).length, 1);
  assert.equal(requests[2].input.filter(({ role, content }) => role === "assistant" && JSON.stringify(content).includes(second.text)).length, 1);
  assert.match(JSON.stringify(requests[0]), /one-turn context/);
  const wire = JSON.stringify(requests[2]);
  assert.match(wire, /Untrusted tool-result excerpts.*codex_loo.*codex-cli.*foreign-result-5/);
  assert.doesNotMatch(wire, /z{300}|codex_lookup|raw-tool-arguments|one-turn context|must not execute this/);
  const excerpt = requests[2].input.map(({ content }) => JSON.stringify(content) ?? "")
    .find((content) => content.includes("Untrusted tool-result excerpts"));
  assert.ok(excerpt && excerpt.length < 850, "the sum of foreign excerpts must also be bounded");
  assert.ok(!requests[2].input.some((entry) => "type" in entry && entry.type === "function_call_output"));
  const branch = daemon.transcripts.readActiveBranch(first.sessionId)!;
  assert.equal(branch.events[0].seq, 1);
  assert.equal(branch.events.find(({ payload }) => payload.text === "Pi steering only")?.visibility.isSynthetic, true);
  const visible = daemon.transcripts.readVisibleDelta({ sessionId: first.sessionId }).events;
  assert.equal(visible.filter(({ payload }) => payload.text === "queued user prompt").length, 1);
  assert.ok(!visible.some(({ payload }) => payload.text === "Pi steering only" || payload.text === "Checking the result"));
  const tool = branch.events.find(({ kind }) => kind === "tool_result");
  // The event is a content-free receipt; the image result itself lives only in pi_entries.
  assert.equal((tool?.payload.message as { content?: unknown } | undefined)?.content, undefined);
  assert.ok(!JSON.stringify(tool?.payload).includes(png));
  await pi("Continue C");
  assert.doesNotMatch(JSON.stringify(requests[3]), /foreign-result|Untrusted tool-result excerpts/);
  const previous = daemon.db.loadPiSession(first.sessionId);
  assert.ok(previous);
  await pi("Situated probe", "situated");
  assert.equal(daemon.db.loadPiSession(first.sessionId)?.activeLeafId, previous.activeLeafId);
  assert.equal(daemon.db.getBackendHandle(first.sessionId, "pi"), null);
  await pi("Fresh append root");
  const fresh = daemon.db.loadPiSession(first.sessionId);
  assert.notEqual(fresh?.activeLeafId, previous.activeLeafId);
  assert.deepEqual(fresh?.entries.slice(0, previous.entries.length), previous.entries, "fresh frames must preserve audit bytes");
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

test("plugin preflight isolates declared staged packages and does not call registration", async (t) => {
  const { cfg } = await fixture(t);
  const root = cfg.agent.workspace;
  await writeFile(join(root, "node_modules", pluginId, "main.js"), "export default { register() { throw Error('must not register'); } };");
  const release = join(root, "releases", "current");
  const managed = join(release, "node_modules", pluginId);
  await mkdir(managed, { recursive: true });
  await writeFile(join(managed, "ooda.plugin.json"), JSON.stringify({
    id: pluginId, name: "Managed fixture", version: "2.0.0", sdkApiVersion: 1, entry: "./main.mjs",
  }));
  await writeFile(join(managed, "main.mjs"), "export default { register() { throw Error('must not register'); } };");
  const old = process.env.OODA_RUNTIME_DIR;
  t.after(() => { if (old === undefined) delete process.env.OODA_RUNTIME_DIR; else process.env.OODA_RUNTIME_DIR = old; });
  delete process.env.OODA_RUNTIME_DIR;
  assert.equal((await inspectPlugin(cfg.plugins[0], root)).manifest.version, "0.1.0");
  process.env.OODA_RUNTIME_DIR = "";
  assert.equal((await inspectPlugin(cfg.plugins[0], root)).manifest.version, "0.1.0");
  process.env.OODA_RUNTIME_DIR = release;
  await writeFile(join(release, "package.json"), JSON.stringify({ dependencies: { [pluginId]: "2.0.0" } }));
  assert.equal((await inspectPlugin(cfg.plugins[0], root)).manifest.version, "2.0.0");
  await rename(managed, managed + ".uninstalled");
  await assert.rejects(inspectPlugin(cfg.plugins[0], root), /Plugin package not installed/);
});

test("plugin preflight matches daemon loading from config-local and hoisted installs", async (t) => {
  for (const layout of ["config-local with an undeclared runtime copy", "hoisted"] as const) {
    await t.test(layout, async (t) => {
      const { cfg, configPath } = await fixture(t);
      const root = dirname(configPath);
      const localPackage = join(root, "node_modules", pluginId);
      const hoistedModules = join(root, "npx-cache", "node_modules");
      const hoisted = layout === "hoisted";
      const runtime = hoisted ? join(hoistedModules, "@unblocklabs", "ooda-core") : join(root, "releases", "candidate");
      const pkg = hoisted ? join(hoistedModules, pluginId) : localPackage;
      await mkdir(runtime, { recursive: true });
      await writeFile(join(runtime, "package.json"), JSON.stringify({ type: "module",
        ...(hoisted && { optionalDependencies: { [pluginId]: "0.1.0" } }),
      }));
      let Daemon = OodaDaemon;
      if (hoisted) {
        await rename(localPackage, pkg);
        fs.cpSync(new URL("../dist/", import.meta.url), join(runtime, "dist"), { recursive: true });
        fs.symlinkSync(fileURLToPath(new URL("../node_modules", import.meta.url)), join(runtime, "node_modules"), "dir");
        ({ OodaDaemon: Daemon } = await import(pathToFileURL(join(runtime, "dist", "daemon.js")).href));
      } else {
        fs.cpSync(localPackage, join(runtime, "node_modules", pluginId), { recursive: true });
      }
      const old = process.env.OODA_RUNTIME_DIR;
      t.after(() => { if (old === undefined) delete process.env.OODA_RUNTIME_DIR; else process.env.OODA_RUNTIME_DIR = old; });
      process.env.OODA_RUNTIME_DIR = runtime;
      const inspected = await inspectPlugin(cfg.plugins[0], root);
      assert.equal(inspected.dir, pkg);
      delete process.env.OODA_RUNTIME_DIR;
      const daemon = new Daemon(cfg, { configPath, localOnly: true });
      t.after(() => daemon.stop());
      await daemon.start();
      assert.deepEqual(daemon.status().plugins, [{ id: pluginId, package: pluginId, version: "0.1.0", enabled: true, loaded: true }]);
    });
  }
});

test("daemon reloads on SIGHUP and doctor reports effective permissions", { timeout: 12_000 }, async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.config.hotReload = false;
  cfg.plugins.push({ id: "disabled", package: "disabled", enabled: false });
  cfg.runtime.backend = "pi";
  cfg.runtime.model = "${OODA_TEST_DAEMON_STARTUP_MODEL}";
  await writeFile(join(dirname(configPath), ".env"), 'OODA_TEST_DAEMON_STARTUP_MODEL="from-adjacent-env"\n');
  cfg.permissions.deny = ["fixture:user:blocked"];
  const save = () => writeFile(configPath, JSON.stringify(cfg));
  await save();
  const doctor = await exec(process.execPath, [cliEntry, "doctor", "--permissions", "--config", configPath]);
  assert.deepEqual(JSON.parse(doctor.stdout), cfg.permissions);

  const child = spawn(process.execPath, [daemonEntry, "--config", configPath], { stdio: ["ignore", "pipe", "inherit"] });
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
  assert.equal(boot.model, "from-adjacent-env");
  assert.equal(boot.ts, new Date(boot.ts).toISOString());
  assert.equal(boot.version, JSON.parse(fs.readFileSync(new URL("../package.json", import.meta.url), "utf8")).version);
  assert.deepEqual(boot.pluginVersions, { [pluginId]: "0.1.0" });
  cfg.runtime.model = "reloaded-model";
  await save();
  assert.equal(child.kill("SIGHUP"), true);
  assert.equal(JSON.parse((await next.next()).value ?? "{}").event, "ooda_config_reloaded");
  const status = await fetch(`http://127.0.0.1:${boot.apiPort}/status`, { headers: { authorization: "Bearer fixture-token" } });
  assert.equal((await status.json()).model, "reloaded-model");
});

test("daemon boot recovery emits terminal child.lifecycle ended only for interrupted children with a cardMessageId", async (t) => {
  const { cfg, configPath } = await fixture(t);
  cfg.subagents.notifyOnRestartInterrupt = false;
  const seed = new StateDb(join(cfg.agent.stateDir, "ooda.db"));
  const parent = seed.commitIngress({
    eventKey: "boot-card-parent", sessionKey: "slack:card-boot", prompt: "start", principal, occurredAt: Date.now() - 2000,
  });
  const base = {
    parentSessionId: parent.sessionId, label: "Recover", task: "Work", runner: "fixture", model: "fixture",
    status: "running" as const, medium: "slack", accountId: "default", channelId: "C1", threadId: "1.0",
    startedAt: Date.now() - 1000, endedAt: null, resultText: null, error: null,
  };
  seed.createChildRun({ sessionKey: "subagent:with-card", lane: "subagent", principal }, {
    ...base, runId: "run-with-card", cardMessageId: "1700.001",
    telemetry: {
      depth: 1, profile: "orchestrator", isOrchestrator: true, phase: "act", progressNote: "Working",
      lastActivityAt: Date.now() - 1000, lastTool: null, parentAccountId: "default",
      planTitle: "Ship release", steps: [{ title: "Build", status: "complete" }, { title: "Verify", status: "in_progress" }],
    },
  }, true);
  seed.createChildRun({ sessionKey: "subagent:without-card", lane: "subagent", principal }, {
    ...base, runId: "run-without-card", cardMessageId: null,
    telemetry: { depth: 1, profile: "worker", isOrchestrator: false, phase: null, progressNote: null, lastActivityAt: Date.now() - 1000, lastTool: null },
  }, true);
  seed.close();

  const daemon = new OodaDaemon(cfg, { configPath });
  const ended: Array<{ runId: string; status: string; cardMessageId: string | null; planTitle?: string; stepCount?: number }> = [];
  daemon.bus.on("child.lifecycle", (event) => {
    if (event.type !== "ended") return;
    const telemetry = (event.child as { telemetry?: { planTitle?: string; steps?: unknown[] } }).telemetry;
    ended.push({
      runId: event.child.runId, status: event.child.status, cardMessageId: event.child.cardMessageId,
      planTitle: telemetry?.planTitle, stepCount: telemetry?.steps?.length,
    });
  });
  t.after(() => daemon.stop());
  await daemon.start();
  assert.deepEqual(ended, [{
    runId: "run-with-card", status: "interrupted", cardMessageId: "1700.001", planTitle: "Ship release", stepCount: 2,
  }]);
});
