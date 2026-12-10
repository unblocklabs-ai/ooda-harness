import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdir, mkdtemp, realpath, rm, stat, symlink, writeFile } from "node:fs/promises";
import { request } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { OODA_PLUGIN_API_MINOR, type WakeContext } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { inspectPlugin } from "../src/plugins/loader.ts";
import { waitForChild } from "./helpers/subagents.ts";

async function workspace(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), "ooda-sdk14-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

async function plugin(root: string, id: string, entry: string, extra: Record<string, unknown>) {
  const pkg = join(root, id);
  await mkdir(pkg, { recursive: true });
  const manifest = { id, name: id, version: "1.0.0", sdkApiVersion: 1, entry: "./main.mjs" };
  await writeFile(join(pkg, "main.mjs"), entry);
  const writeManifest = (fields: Record<string, unknown>) =>
    writeFile(join(pkg, "ooda.plugin.json"), JSON.stringify({ ...manifest, ...fields }));
  await writeManifest(extra);
  return { pkg, config: { id, package: "./" + id }, writeManifest };
}

test("plugin loader checks minimum minor and confines declared skill directories", async (t) => {
  const root = await workspace(t);
  const futureMinor = OODA_PLUGIN_API_MINOR + 1;
  const { pkg, config, writeManifest } = await plugin(root, "probe", "export default { register() {} };", {
    minSdkMinor: futureMinor,
  });
  await assert.rejects(inspectPlugin(config, root), new RegExp(`probe.*requires OODA SDK minor ${futureMinor}.*host provides minor ${OODA_PLUGIN_API_MINOR}`));
  await writeManifest({ minSdkMinor: 3 });
  assert.equal((await inspectPlugin(config, root)).manifest.minSdkMinor, 3);
  await symlink(root, join(pkg, "escape"));
  for (const path of ["../", "./escape"]) {
    await writeManifest({ minSdkMinor: 4, skills: [path] });
    await assert.rejects(inspectPlugin(config, root), /skills directory must be inside its package/);
  }
});

test("SDK 1.4 plugins compose through a real daemon turn and authenticated operator RPC", async (t) => {
  const root = await workspace(t);
  const cfg = defaultConfig();
  const configPath = join(root, "ooda.json");
  const socketPath = join(root, "ooda.sock");
  const configuredSkills = join(root, "skills");
  Object.assign(cfg.agent, { workspace: root, stateDir: join(root, "state"), skillsDirs: [configuredSkills] });
  Object.assign(cfg.api, { port: 0, socketPath, token: "rpc-test-token" });
  cfg.config.hotReload = false;
  cfg.runtime.backend = "fixture";
  cfg.subagents.profiles.scoped = { toolsDeny: ["web_search"] };
  cfg.subagents.allowWorkerSpawns = true; // The scoped child spawns its own grandchild.
  cfg.cron.heartbeat.enabled = false;

  const provider = await plugin(root, "provider", `
    export default { register({ host, registerService }) {
      host.registerCapability("format", (value) => "first:" + value);
      registerService({ id: "provider", async start() {}, async stop() {},
        onConfigReload({ prefix }) {
          host.registerCapability("format", (value) => prefix + ":" + value);
          if (prefix === "fail") {
            host.registerCapability("uncommitted", true);
            host.registerRpc("uncommitted", () => "never published");
            throw new Error("failed plugin reload");
          }
          if (prefix === "second") host.registerRpc("temporary", () => prefix);
        }
      });
    }};
  `, { minSdkMinor: 4, skills: ["./skills"] });
  const consumer = await plugin(root, "consumer", `
    export default { register({ host, registerRunner, registerWakeContributor, registerToolResultTransform }) {
      const wakes = new Map(), results = new Map();
      const registrationErrors = [];
      for (const name of ["", "format"]) {
        try { host.registerCapability(name, () => "overwritten"); }
        catch (err) { registrationErrors.push(err.message); }
      }
      host.registerRpc("call", async (params) => ({ formatted: host.capability("format")(params),
        registrationErrors, agent: host.agent, configPath: host.configPath }));
      host.registerRpc("invalid", () => {
        throw Object.assign(new Error("wrong input"), { status: 400, code: "wrong_input" });
      });
      host.registerRpc("broken", () => { throw new Error("handler failed"); });
      host.registerRpc("uncommitted-capability", () => host.capability("uncommitted"));
      host.registerRpc("capture", async () => {
        const { openOodaTranscriptReader } = await import(host.transcripts.readerModuleUrl);
        const reader = openOodaTranscriptReader({ dbPath: host.transcripts.dbPath });
        try { return { wakes: [...wakes.values()], results: [...results], sessions: reader.listSessions(),
          events: host.transcripts.eventsSince({ limit: 0 }),
          outbound: host.transcripts.listOutboundIntents({ limit: 0 }) }; }
        finally { reader.close(); }
      });
      host.registerRpc("ingress", async ({ principal, probe, cleanUserText = probe ? undefined : "SDK14 task" }) => {
        const sessionKey = probe ? "sdk14-probe" : "sdk14";
        const prompt = "hydrated history\\nSDK14 task";
        const receipt = host.commitIngress({ eventKey: "sdk14:" + (probe ?? "main"), sessionKey,
          lane: probe ? "api" : "user", principal, prompt, displayText: "SDK14 task" });
        const turn = await host.dispatchTurn({ ...receipt, ingressEventId: receipt.eventId, sessionKey,
          prompt: "not the committed prompt", principal, cleanUserText });
        return { receipt, turn };
      });
      registerWakeContributor({ id: "mutating-wake", async contribute({ recentEvents }) {
        if (recentEvents.length) {
          recentEvents.reverse();
          recentEvents[0].kind = "mutated";
        }
      }});
      registerWakeContributor({ id: "wake", deadlineMs: 0, async contribute({
        runId, sessionId, prompt, cleanUserText, ingressEventId, principal, originPrincipal, allowedToolNames, recentEvents,
      }) {
        wakes.set(runId, { runId, sessionId, prompt, cleanUserText, ingressEventId, principal, originPrincipal, allowedToolNames, recentEvents });
        return null;
      }});
      registerToolResultTransform(({ toolName, params, result }) => {
        if (toolName === "skills_read" && !result.isError) results.set(params.name, result.details);
        return result;
      });
      registerRunner({
        id: "fixture",
        capabilities: { supportsFreshFrame: true, enforcesHarnessToolList: true },
        async runTurn(req) {
          const call = async (name, params) => {
            const result = await host.executeTool(name, params, { runId: req.runId });
            if (result.isError) throw new Error(JSON.stringify(result.content));
            return result;
          };
          const child = (task, profile) => call("sessions_spawn", { task, profile, wakeOnComplete: false });
          let text = req.prompt;
          if (req.lane === "user") {
            const search = await call("skills_search", {});
            const ranked = await call("skills_search", { query: "3D print Bambu CAD" });
            const shared = await call("skills_read", { name: "shared" });
            const bundled = await call("skills_read", { name: "bundled" });
            const badSkills = await Promise.all(["escaped", "directory"].map(async (name) => {
              const result = await host.executeTool("skills_read", { name }, { runId: req.runId });
              return [result.isError, result.content[0].text];
            }));
            await call("events_list", { limit: 0 });
            await call("sessions_list", { limit: 0 });
            host.recordOutboundIntent({ operationId: "plugin:1", sessionId: req.sessionId, runId: req.runId,
              medium: "fixture", target: { channelId: "room" }, status: "committed", platformReceipt: { messageId: "sent" } });
            const spawned = await child("child", "scoped");
            text = JSON.stringify({ search: JSON.parse(search.content[0].text), ranked: JSON.parse(ranked.content[0].text), shared: shared.content[0].text,
              bundled: bundled.content[0].text, badSkills, tools: req.allowedToolNames, childId: spawned.structuredContent.runId });
          }
          if (req.prompt === "child") {
            const spawned = await call("sessions_spawn", { task: "grandchild", wakeOnComplete: true });
            const run = await call("cron", { action: "run", jobId: "origin-probe" });
            text = JSON.stringify({ childId: spawned.structuredContent.runId, cronSessionId: run.structuredContent.run.sessionId,
              tools: req.allowedToolNames });
          }
          if (req.lane === "api") text = JSON.stringify(req.recentEvents.map(({ kind }) => kind));
          if (req.prompt.includes("Internal child completion:")) text = "NO_REPLY";
          return { runId: req.runId, sessionId: req.sessionId, runner: "fixture", model: "fake", text, durationMs: 0 };
        },
        async steer() { return false }, async abort() { return false }, async dispose() {},
      });
    }};
  `, { minSdkMinor: 3 });
  cfg.plugins = [{ ...provider.config, config: { prefix: "first" } }, consumer.config];
  const saveConfig = () => writeFile(configPath, JSON.stringify(cfg));
  await saveConfig();
  const skill = async (dir: string, name: string, text: string) => {
    const path = join(dir, name, "SKILL.md");
    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, text);
    return realpath(path);
  };
  const text = { configured: "---\ndescription: |\n  workspace\n  version\n---\n",
    bundled: "---\ndescription: >\n  bundled 3D print\n  CAD tools\n---\n" };
  const shared = await skill(configuredSkills, "shared", text.configured);
  const bundled = await skill(join(provider.pkg, "skills"), "bundled", text.bundled);
  const bambu = await skill(configuredSkills, "bambu", `---\ndescription: Prepare 3D models\n---\n${" ".repeat(1300)}Printing from CAD.\n`);
  await skill(join(provider.pkg, "skills"), "shared", "description: shadowed plugin version\n");
  const escaped = join(provider.pkg, "skills", "escaped", "SKILL.md");
  await mkdir(dirname(escaped), { recursive: true });
  await symlink(shared, escaped);
  await mkdir(join(provider.pkg, "skills", "directory", "SKILL.md"), { recursive: true });

  // Load a separate config object so file edits exercise the production reload path.
  const daemon = new OodaDaemon(structuredClone(cfg), { configPath });
  t.after(() => daemon.stop());
  const { apiPort } = await daemon.start();
  daemon.cron.upsertJob({ id: "origin-probe", scheduleKind: "every", scheduleExpr: "1h",
    payloadKind: "agentTurn", payloadText: "cron payload" });
  const rpcPath = (name: string, id = "consumer") => `/v1/plugins/${id}/rpc/${name}`;
  const rpc = (path: string, body = '{"params":null}', beforeBody?: () => Promise<void>) =>
    new Promise<{ status?: number; body: Record<string, unknown> }>((resolve, reject) => {
    const req = request({ socketPath, path, method: "POST", headers: { "content-type": "application/json",
      ...(beforeBody && { expect: "100-continue", "content-length": Buffer.byteLength(body) }) } }, async (res) => {
      try { resolve({ status: res.statusCode, body: JSON.parse(await res.setEncoding("utf8").toArray().then((parts) => parts.join(""))) }); }
      catch (err) { reject(err); }
    });
    req.once("error", reject);
    if (beforeBody) {
      const continued = once(req, "continue");
      req.flushHeaders();
      void continued.then(beforeBody).then(() => req.end(body)).catch((err) => { req.destroy(); reject(err); });
    } else req.end(body);
  });
  const call = () => rpc(rpcPath("call"), '{"params":"value"}');
  assert.deepEqual((await call()), { status: 200, body: { ok: true, result: { formatted: "first:value",
    registrationErrors: ["Capability name must not be empty", 'Capability "format" is already registered by plugin "provider"'],
    agent: cfg.agent.id, configPath } } });
  const overTcp = (token?: string) => fetch(`http://127.0.0.1:${apiPort}${rpcPath("call")}`, {
    method: "POST", headers: { "content-type": "application/json", ...(token && { authorization: `Bearer ${token}` }) },
    body: '{"params":"value"}',
  });
  assert.equal((await overTcp()).status, 401);
  assert.equal((await overTcp(cfg.api.token ?? undefined)).status, 200);
  const error = (status: number, code: string, message: string) => ({ status, body: { ok: false, error: { code, message } } });
  for (const path of [rpcPath("no-such-method"), rpcPath("call", "no-such-plugin")]) {
    assert.deepEqual(await rpc(path), error(404, "rpc_not_found", "Plugin or RPC method not found"));
  }
  assert.deepEqual(await rpc(rpcPath("call"), "{}"), error(400, "invalid_params", 'Expected a JSON object with a "params" field'));
  assert.deepEqual(await rpc(rpcPath("call"), "{"), error(400, "invalid_params", "Invalid JSON"));
  assert.deepEqual(await rpc(rpcPath("invalid")), error(400, "wrong_input", "wrong input"));
  assert.deepEqual(await rpc(rpcPath("broken")), error(500, "rpc_failed", "handler failed"));

  const principal = { medium: "fixture", chatType: "channel", accountId: "team", channelId: "room", userId: "root", messageId: "1" };
  const admitted = await rpc(rpcPath("ingress"), JSON.stringify({ params: { principal } }));
  assert.equal(admitted.status, 200, JSON.stringify(admitted.body));
  const { receipt, turn } = admitted.body.result as { receipt: { eventId: string }; turn: { runId: string; text: string } };
  const reply = JSON.parse(turn.text);
  assert.deepEqual(reply.search, [
    { name: "bambu", description: "Prepare 3D models", updatedAt: (await stat(bambu)).mtime.toISOString() },
    { name: "shared", description: "workspace\nversion", updatedAt: (await stat(shared)).mtime.toISOString() },
    { name: "bundled", description: "bundled 3D print CAD tools", updatedAt: (await stat(bundled)).mtime.toISOString() },
  ]);
  assert.deepEqual(reply.ranked.map(({ name }: { name: string }) => name), ["bambu", "bundled"]);
  assert.equal(reply.shared, text.configured);
  assert.equal(reply.bundled, text.bundled);
  assert.deepEqual(reply.badSkills, [[true, "Skill not found: escaped"], [true, "Skill not found: directory"]]);
  const child = await waitForChild(daemon.subagents, reply.childId);
  assert.equal(child?.status, "completed", child?.error ?? undefined);
  const childReply = JSON.parse(child!.resultText!);
  const grandchild = await waitForChild(daemon.subagents, childReply.childId);
  assert.equal(grandchild?.status, "completed", grandchild?.error ?? undefined);
  await daemon.subagents.settleSession(child!.childSessionId);
  const probes: Array<{ runId: string; text: string }> = [];
  for (const [probe, cleanUserText] of [["legacy", undefined], ["empty", ""]]) {
    const result = await rpc(rpcPath("ingress"), JSON.stringify({ params: { principal, probe, cleanUserText } }));
    assert.equal(result.status, 200, JSON.stringify(result.body));
    probes.push((result.body.result as { turn: { runId: string; text: string } }).turn);
  }
  const bot = await rpc(rpcPath("ingress"), JSON.stringify({ params: {
    principal: { ...principal, medium: "slack", userId: "admitted-bot", isBot: true }, probe: "bot", cleanUserText: "Admitted bot input",
  } }));
  assert.equal(bot.status, 200, JSON.stringify(bot.body));
  const botRunId = (bot.body.result as { turn: { runId: string } }).turn.runId;
  const capture = await rpc(rpcPath("capture"));
  assert.equal(capture.status, 200, JSON.stringify(capture.body));
  const observed = capture.body.result as { wakes: WakeContext[]; results: unknown; events: Array<{ eventId: string }>;
    sessions: Array<{ sessionKey: string }>; outbound: Array<{ intentId: string; externalId: string }> };
  assert.deepEqual(observed.results, [
    ["shared", { skillName: "shared", skillPath: shared }], ["bundled", { skillName: "bundled", skillPath: bundled }],
  ]);
  assert.ok(observed.sessions.some(({ sessionKey }) => sessionKey === "sdk14"));
  assert.deepEqual(observed.outbound.map(({ intentId, externalId }) => [intentId, externalId]), [["plugin:1", "sent"]]);
  const parentWake = observed.wakes.find(({ runId }) => runId === turn.runId);
  assert.ok(parentWake);
  assert.equal(parentWake.ingressEventId, receipt.eventId);
  assert.equal(parentWake.prompt, "hydrated history\nSDK14 task");
  assert.equal(parentWake.cleanUserText, "SDK14 task");
  const botWake = observed.wakes.find(({ runId }) => runId === botRunId);
  assert.equal(botWake?.cleanUserText, "Admitted bot input");
  assert.equal(botWake?.principal.isBot, true);
  assert.equal(parentWake.originPrincipal, undefined);
  assert.deepEqual(parentWake.allowedToolNames, reply.tools);
  assert.ok(reply.tools.includes("events_list") && reply.tools.includes("sessions_list") && reply.tools.includes("web_search"));
  assert.equal(observed.wakes.find(({ runId }) => runId === probes[0].runId)?.cleanUserText, "SDK14 task");
  const emptyWake = observed.wakes.find(({ runId }) => runId === probes[1].runId);
  assert.equal(emptyWake?.cleanUserText, "");
  assert.deepEqual(emptyWake.recentEvents.map(({ kind }) => kind), ["user", "assistant"]);
  assert.deepEqual(JSON.parse(probes[1].text), ["user", "assistant"]);
  const completion = observed.wakes.find(({ prompt }) => prompt.includes("Internal child completion:"));
  assert.equal(completion?.sessionId, child?.childSessionId);
  assert.equal(completion?.cleanUserText, "");
  assert.deepEqual(completion?.originPrincipal, { ...principal, trustTier: "external_untrusted" });
  assert.deepEqual(completion?.allowedToolNames, childReply.tools);
  for (const [id, cleanText] of [[child?.childSessionId, "child"], [grandchild?.childSessionId, "grandchild"],
    [childReply.cronSessionId, "cron payload"]]) {
    const wake = observed.wakes.find(({ sessionId }) => sessionId === id);
    assert.ok(wake);
    assert.equal(wake.principal.medium, "subagent");
    assert.deepEqual(wake.originPrincipal, { ...principal, trustTier: "external_untrusted" });
    assert.equal(wake.cleanUserText, cleanText);
    assert.ok(observed.events.some(({ eventId }) => eventId === wake.ingressEventId));
    const tools = wake.allowedToolNames;
    assert.ok(tools);
    assert.ok(tools.includes("events_list") && tools.includes("sessions_list"));
    if (id === child?.childSessionId) {
      assert.deepEqual(tools, childReply.tools);
    }
    if (id === child?.childSessionId || id === childReply.cronSessionId) assert.ok(!tools.includes("web_search"));
  }

  const reload = async (prefix: string) => {
    cfg.plugins[0].config = { prefix };
    await saveConfig();
    return rpc("/v1/reload");
  };
  const temporary = rpcPath("temporary", "provider");
  assert.equal((await reload("second")).status, 200);
  assert.deepEqual(await rpc(temporary), { status: 200, body: { ok: true, result: "second" } });
  assert.match(JSON.stringify(await call()), /second:value/);
  assert.deepEqual((await reload("fail")).body.failedPlugins, ["provider"]);
  assert.match(JSON.stringify(await call()), /second:value/);
  assert.equal((await rpc(rpcPath("uncommitted-capability"))).body.result, null);
  assert.equal((await rpc(temporary)).status, 200);
  assert.equal((await rpc(rpcPath("uncommitted", "provider"))).status, 404);
  assert.deepEqual(await rpc(temporary, '{"params":null}', async () => {
    assert.equal((await reload("third")).status, 200);
  }), error(404, "rpc_not_found", "Plugin or RPC method not found"));
  assert.equal((await rpc(temporary)).status, 404);
  assert.match(JSON.stringify(await call()), /third:value/);
});

test("plugin RPC blocks quiesce while active and receives shutdown abort before HTTP drain", { timeout: 10_000 }, async (t) => {
  const root = await workspace(t);
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: root, stateDir: join(root, "state"), skillsDirs: [join(root, "skills")] });
  Object.assign(cfg.api, { port: 0, token: "rpc-test-token", socketPath: join(root, "ooda.sock") });
  cfg.cron.heartbeat.enabled = false;
  const fixture = await plugin(root, "lifecycle", `
    export default { register({ host }) {
      const entered = Promise.withResolvers();
      host.registerRpc("ready", () => entered.promise);
      host.registerRpc("blocked", (_, ctx) => new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("RPC was never aborted")), 2_000);
        ctx?.signal.addEventListener("abort", () => {
          clearTimeout(timer);
          resolve("observed shutdown abort");
        }, { once: true });
        entered.resolve(true);
      }));
      host.registerRpc("ping", () => "pong");
    }};
  `, {});
  cfg.plugins = [fixture.config];
  const daemon = new OodaDaemon(cfg);
  t.after(() => daemon.stop());
  const { apiPort } = await daemon.start();
  const post = async (path: string, body: object) => {
    const response = await fetch("http://127.0.0.1:" + apiPort + path, { method: "POST", body: JSON.stringify(body),
      headers: { authorization: "Bearer rpc-test-token", "content-type": "application/json", connection: "close" },
      signal: AbortSignal.timeout(5_000) });
    return { status: response.status, body: await response.json() };
  };
  const rpc = (method: string) => post("/v1/plugins/lifecycle/rpc/" + method, { params: null });
  const quiesced = await post("/v1/quiesce", { leaseMs: 0, leaseToken: "sdk-maintenance" });
  assert.equal(quiesced.status, 200);
  const draining = await rpc("ping");
  assert.equal((await post("/v1/unquiesce", { leaseToken: quiesced.body.leaseToken })).status, 200);
  const active = rpc("blocked");
  assert.equal((await rpc("ready")).body.result, true);
  const busy = await post("/v1/quiesce", {});
  const stopped = daemon.stop();
  const finished = await active;
  await stopped;
  assert.deepEqual(draining, { status: 409, body: { ok: false, error: {
    code: "DAEMON_DRAINING", message: "Daemon is draining; retry after it resumes",
  } } });
  assert.equal(busy.status, 409);
  assert.equal(busy.body.activeRpcs, 1);
  assert.deepEqual(finished, { status: 200, body: { ok: true, result: "observed shutdown abort" } });
});
