import assert from "node:assert/strict";
import { access, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { OodaRunner, Principal, RunnerTurnRequest, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import type { DispatchTurnInput } from "../src/core/engine.ts";
import { parseCronJobPatch } from "../src/cron/schema.ts";
import { OodaDaemon } from "../src/daemon.ts";
import type { ToolAuthority } from "../src/tool-policy.ts";
import type { OodaConfig } from "../src/types.ts";

const creator: Principal = { medium: "slack", userId: "UCREATOR", workspaceId: "TCREATOR", senderVerified: true,
  isGuest: false, isBot: false, chatType: "channel", channelId: "C1", threadId: "100.1" };
const operator: Principal = { medium: "cli", chatType: "internal" };
const schedule = { scheduleKind: "every", scheduleExpr: "1h" } as const;
const reminder = { ...schedule, payloadKind: "agentTurn", payloadText: "Review open issues" } as const;

async function configuration(t: TestContext) {
  const workspace = await mkdtemp(join(tmpdir(), "ooda-cron-policy-"));
  const daemons: OodaDaemon[] = [];
  t.after(async () => {
    for (const daemon of daemons.toReversed()) await daemon.stop();
    await rm(workspace, { recursive: true, force: true });
  });
  const identities = join(workspace, "identities.json");
  await writeFile(identities, JSON.stringify({ version: 1, people: { alice: { handles: ["slack:TCREATOR:UCREATOR"] } } }), { mode: 0o600 });
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace, stateDir: workspace, bootstrapFiles: [] });
  cfg.identities = { files: [identities] };
  cfg.runtime.backend = "fixture";
  cfg.toolPolicies = { narrow: { allow: ["cron", "web_fetch"] }, broad: { allow: ["cron", "web_fetch", "process"] } };
  cfg.toolAccess = [{ who: ["person:alice"], policy: "broad" }, { who: ["*"], policy: "narrow" }];
  return { cfg, identities, boot: () => daemonFixture(cfg, daemons) };
}

async function daemonFixture(cfg: OodaConfig, daemons: OodaDaemon[]) {
  const daemon = new OodaDaemon(structuredClone(cfg), { localOnly: true });
  daemons.push(daemon);
  const received: RunnerTurnRequest[] = [];
  const answers = new Map<string, { tool: string; params: Record<string, unknown> }>();
  const outputs = new Map<string, Awaited<ReturnType<typeof daemon.engine.executeTool>>>();
  for (const id of ["fixture", "claude-cli", "codex-cli"]) {
    const runner: OodaRunner = {
      id,
      capabilities: { supportsFreshFrame: true, supportsNativeResume: false, supportsLiveSteer: false,
        enforcesHarnessToolList: id === "fixture", supportsImages: false },
      async runTurn(req) {
        received.push(req);
        const answer = answers.get(req.prompt);
        if (answer) outputs.set(req.prompt, await daemon.engine.executeTool(answer.tool, answer.params, req));
        return { runId: req.runId, sessionId: req.sessionId, runner: id, model: "fixture", text: "Done", durationMs: 0 };
      },
      async steer() { return false; }, async abort() { return false; }, async dispose() {},
    };
    daemon.engine.registerRunner(runner);
  }
  await daemon.start();
  let turns = 0;
  type CallOptions = Pick<DispatchTurnInput, "toolConstraints" | "capToolNames" | "guardToolNames" | "lane" | "originPrincipal"> & { tool?: string };
  async function call(params: Record<string, unknown>, principal = creator, { tool = "cron", ...scope }: CallOptions = {}) {
    const prompt = `cron-request-${++turns}`;
    answers.set(prompt, { tool, params });
    await daemon.engine.runTurn({ prompt, lane: principal.medium === "cli" ? "cli" : "user", sessionKey: `fixture:${principal.medium}:${turns}`, principal,
      ...scope });
    const output = outputs.get(prompt);
    assert.ok(output);
    return output;
  }
  async function jobId(params: Record<string, unknown>, principal = creator, options?: CallOptions) {
    const output = await call({ action: "add", ...params }, principal, options);
    assert.equal(output.isError, false, JSON.stringify(output.content));
    const job = output.structuredContent?.job;
    assert.ok(job && typeof job === "object" && "id" in job && typeof job.id === "string");
    return job.id;
  }
  return { daemon, received, call, jobId };
}

function message(output: ToolExecutionResult): string {
  return JSON.stringify(output.content);
}

test("cron tools restrict non-owner mutation, shell creation, runner overrides and delivery", async (t) => {
  const { cfg, boot } = await configuration(t);
  cfg.toolAccess = [{ who: ["*"], policy: "narrow" }];
  const { daemon, call, jobId } = await boot();
  const ownerJob = await jobId(reminder, operator);
  for (const action of ["update", "run", "remove"]) {
    const result = await call({ action, id: ownerJob });
    assert.equal(result.isError, true);
    assert.match(message(result), /Cron job access denied/);
  }
  const blocked: ReadonlyArray<readonly [Record<string, unknown>, RegExp]> = [
    [{ ...schedule, payloadKind: "command", payloadText: "printf harmless" }, /requires process/],
    [{ ...reminder, triggerScript: "return { fire: true }" }, /requires process/],
    [{ ...reminder, sessionTarget: "other-user-session" }, /isolated or main/],
    [{ ...reminder, deliveryMode: "announce", deliveryChannel: "private-channel" }, /originating conversation/],
    [{ ...reminder, runner: "claude-cli" }, /owner-only/],
    [{ ...reminder, policyName: "full" }, /owner-only/],
  ];
  for (const [fields, denied] of blocked) {
    assert.match(message(await call({ action: "add", ...fields })), denied);
  }
  const own = await jobId({ ...reminder, deliveryMode: "announce", sessionTarget: "main" });
  assert.deepEqual(daemon.cron.getJob(own)?.toolCap, ["cron", "web_fetch"]);
  assert.deepEqual(daemon.cron.getJob(own)?.creatorPrincipal?.principal.workspaceId, creator.workspaceId);
  assert.equal(daemon.cron.getJob(own)?.deliveryThreadTs, creator.threadId);
  // A Slack Connect sender with the same user ID in another home workspace owns nothing here.
  assert.match(message(await call({ action: "run", id: own }, { ...creator, workspaceId: "TOTHER" })), /access denied/);
});

test("cron creator demotion after restart narrows agent runs and blocks shell entry points", async (t) => {
  const { cfg, identities, boot } = await configuration(t);
  cfg.permissions.admin = ["person:alice"];
  const first = await boot();
  let ids: { command: string; trigger: string; agent: string; crossSession: string };
  try {
    const command = await first.jobId({ ...schedule, payloadKind: "command", payloadText: "printf verified" });
    assert.equal((await first.daemon.cron.runNow(command)).command?.stdout, "verified");
    const trigger = await first.jobId({ ...reminder,
      triggerScript: 'await exec({ command: "printf entered > trigger-ran" }); return { fire: false };' });
    const agent = await first.jobId(reminder);
    const crossSession = await first.jobId({ ...reminder, sessionTarget: "another-conversation-session" });
    ids = { command, trigger, agent, crossSession };
  } finally { await first.daemon.stop(); }
  await writeFile(identities, '{"version":1}');
  const second = await boot();
  assert.equal(second.daemon.cron.getJob(ids.agent)?.creatorPrincipal?.principal.personId, undefined);
  const manual = await second.call({ action: "run", id: ids.agent });
  assert.equal(manual.isError, false, message(manual));
  assert.deepEqual(second.received.at(-1)?.allowedToolNames?.toSorted(), ["cron", "web_fetch"]);
  assert.match(message(await second.call({ action: "remove", id: ids.agent })), /exceeds caller/);
  const recapped = await second.call({ action: "update", id: ids.agent, name: "Revise this job" });
  assert.equal(recapped.isError, false, message(recapped));
  assert.deepEqual(second.daemon.cron.getJob(ids.agent)?.toolCap, ["cron", "web_fetch"]);
  const run = await second.daemon.cron.runNow(ids.agent);
  assert.equal(run.status, "ok");
  assert.deepEqual(second.received.at(-1)?.allowedToolNames?.toSorted(), ["cron", "web_fetch"]);
  for (const id of [ids.command, ids.trigger]) {
    const blocked = await second.daemon.cron.runNow(id);
    assert.equal(blocked.status, "error");
    assert.match(blocked.error ?? "", /requires process/);
  }
  await assert.rejects(second.daemon.cron.testJob(ids.trigger), /requires process/);
  const crossSession = await second.daemon.cron.runNow(ids.crossSession);
  assert.equal(crossSession.status, "error");
  assert.match(crossSession.error ?? "", /may only target isolated or main sessions/);
  await assert.rejects(access(join(cfg.agent.workspace, "trigger-ran")), { code: "ENOENT" });
});

test("cron shell authority also follows a secondary creator's demotion after restart", async (t) => {
  const { cfg, identities, boot } = await configuration(t);
  const alice = { handles: ["slack:TCREATOR:UCREATOR"] };
  const bob = { handles: ["slack:TCREATOR:USECONDARY"], groups: ["staff"] };
  await writeFile(identities, JSON.stringify({ version: 1, people: { alice, bob } }));
  cfg.toolAccess = [{ who: ["person:alice", "person:bob"], policy: "broad" }, { who: ["*"], policy: "narrow" }];
  const first = await boot();
  const command = { ...schedule, payloadKind: "command", payloadText: "printf verified" };
  const secondary: ToolAuthority = { principal: { ...creator, userId: "USECONDARY", personId: "injected", groups: ["injected"] }, lane: "user" };
  const mixed = await first.jobId(command, creator, { toolConstraints: [secondary] });
  const primary = await first.jobId(command);
  assert.equal((await first.daemon.cron.runNow(mixed)).command?.stdout, "verified");
  await first.daemon.stop();

  await writeFile(identities, JSON.stringify({ version: 1, people: { alice } }));
  const second = await boot();
  const stored = second.daemon.cron.getJob(mixed)?.creatorPrincipal?.constraints?.[0];
  assert.equal(stored?.principal.userId, "USECONDARY");
  assert.equal(stored?.principal.personId, undefined);
  assert.equal(stored?.principal.groups, undefined);
  const blocked = await second.daemon.cron.runNow(mixed);
  assert.equal(blocked.status, "error");
  assert.match(blocked.error ?? "", /requires process/);
  assert.equal((await second.daemon.cron.runNow(primary)).command?.stdout, "verified");
});

test("restricted cron runner dispatch requires explicit unenforced-runner opt-in", async (t) => {
  const { cfg, boot } = await configuration(t);
  cfg.toolPolicies!.unenforced = { allow: ["web_fetch"], allowUnenforcedRunners: true };
  const { daemon, received } = await boot();
  for (const runner of ["claude-cli", "codex-cli"]) {
    const denied = daemon.cron.saveCliJob(parseCronJobPatch({ ...reminder, runner, policyName: "narrow" }));
    const run = await daemon.cron.runNow(denied.id);
    assert.equal(run.status, "error");
    assert.match(run.error ?? "", /does not enforce the harness tool list/);
    const allowed = daemon.cron.saveCliJob(parseCronJobPatch({ ...reminder, runner, policyName: "unenforced" }));
    assert.equal((await daemon.cron.runNow(allowed.id)).status, "ok");
  }
  assert.deepEqual(received.map((req) => req.allowedToolNames), [["web_fetch"], ["web_fetch"]]);
});

test("an external creator's named cron loses revoked tools after restart", async (t) => {
  const { cfg, identities, boot } = await configuration(t);
  cfg.permissions.admin = ["person:alice"];
  const first = await boot();
  const id = await first.jobId({ ...reminder, policyName: "broad" });
  assert.equal((await first.daemon.cron.runNow(id)).status, "ok");
  assert.ok(first.received.at(-1)?.allowedToolNames?.includes("process"));
  await first.daemon.stop();

  await writeFile(identities, '{"version":1}');
  const second = await boot();
  assert.equal((await second.daemon.cron.runNow(id)).status, "ok");
  assert.deepEqual(second.received.at(-1)?.allowedToolNames?.toSorted(), ["cron", "web_fetch"]);
});

test("the default named cron policy preserves the actual creator's ownership", async (t) => {
  const { cfg, boot } = await configuration(t);
  delete cfg.toolAccess;
  delete cfg.identities;
  cfg.cron.policyName = "narrow";
  const { daemon, call, jobId } = await boot();
  const id = await jobId(reminder);
  assert.equal(daemon.cron.getJob(id)?.policyName, "narrow");
  const removed = await call({ action: "remove", id });
  assert.equal(removed.isError, false, message(removed));
});

test("renaming a legacy cron does not adopt operator authority without a named policy", async (t) => {
  const { cfg, boot } = await configuration(t);
  const access = cfg.toolAccess;
  delete cfg.toolAccess;
  const first = await boot();
  const { id } = first.daemon.cron.saveCliJob(parseCronJobPatch(reminder));
  await first.daemon.stop();

  cfg.toolAccess = access;
  const { daemon, received } = await boot();
  const edit = daemon.cron.saveCliJob(parseCronJobPatch({ id, name: "New name", scheduleExpr: "2h" }));
  assert.equal(edit.name, "New name");
  assert.equal(edit.creatorPrincipal, undefined);
  assert.equal((await daemon.cron.runNow(id)).status, "ok");
  assert.deepEqual(received.at(-1)?.allowedToolNames, []);
  daemon.cron.saveCliJob(parseCronJobPatch({ id, policyName: "narrow" }));
  assert.equal((await daemon.cron.runNow(id)).status, "ok");
  assert.deepEqual(received.at(-1)?.allowedToolNames?.toSorted(), ["cron", "web_fetch"]);
});

test("manual cron run and test use the caller's narrower tools and additional guards", async (t) => {
  const { cfg, boot } = await configuration(t);
  cfg.permissions.admin = ["person:alice"];
  const { daemon, call, jobId, received } = await boot();
  const command = await jobId({ ...schedule, payloadKind: "command", payloadText: "printf command > command-ran" });
  const trigger = await jobId({ ...reminder, triggerOnError: "fail_open", triggerScript: "return { fire: true, state: { ran: true } }" });
  const agent = await jobId(reminder);
  const scope = { capToolNames: ["cron", "process"], guardToolNames: ["process"] };
  daemon.tools.registerToolGuard(() => ({ allow: false, reason: "manual process denied" }));
  for (const [action, id] of [["run", command], ["test", trigger]]) {
    const output = await call({ action, id, ...(action === "test" && { persistState: true }) }, creator, scope);
    assert.equal(output.isError, true);
    assert.match(message(output), /manual process denied/);
  }
  await assert.rejects(access(join(cfg.agent.workspace, "command-ran")), { code: "ENOENT" });
  assert.equal(daemon.cron.getJob(trigger)?.triggerState, null);
  const output = await call({ action: "run", id: agent }, creator, scope);
  assert.equal(output.isError, false, message(output));
  assert.deepEqual(received.at(-1)?.allowedToolNames?.toSorted(), ["cron", "process"]);
});

test("automations-only access can create an owned job but cannot create an anonymous one", async (t) => {
  const { cfg, boot } = await configuration(t);
  cfg.toolPolicies!.narrow.allow = ["automations"];
  cfg.toolAccess = [{ who: ["*"], policy: "narrow" }];
  const { daemon, call } = await boot();
  const add = { action: "add", ...reminder };
  const added = await call(add, creator, { tool: "automations" });
  assert.equal(added.isError, false, message(added));
  const anonymous = await call(add, { ...creator, workspaceId: undefined }, { tool: "automations" });
  assert.equal(anonymous.isError, true);
  assert.match(message(anonymous), /verified handle/);
  assert.equal(daemon.cron.listJobs().length, 1);
});

test("a legacy subagent creates cron as its verified Slack origin; an unverified origin fails closed", async (t) => {
  const { cfg, boot } = await configuration(t);
  Object.assign(cfg, { identities: undefined, toolAccess: undefined, toolPolicies: undefined });
  cfg.permissions.cron.allowFrom = ["*"];
  const { daemon, call } = await boot();
  const child: Principal = { ...creator, medium: "subagent" };
  const added = await call({ action: "add", ...reminder }, child, { lane: "subagent", originPrincipal: creator });
  assert.equal(added.isError, false, message(added));
  assert.equal(daemon.cron.listJobs()[0]?.createdBy, "UCREATOR");
  const unverified = await call({ action: "add", ...reminder }, child,
    { lane: "subagent", originPrincipal: { ...creator, senderVerified: false } });
  assert.match(message(unverified), /Cron creation requires a verified handle/);
  assert.equal(daemon.cron.listJobs().length, 1);
});

test("a guarded process cannot be reached through cron command or trigger dispatch", async (t) => {
  const { cfg, boot } = await configuration(t);
  cfg.toolPolicies!.broad.guard = ["process"];
  const { daemon, jobId } = await boot();
  const command = await jobId({ ...schedule, payloadKind: "command", payloadText: "printf command > command-ran" });
  const trigger = await jobId({ ...reminder, triggerOnError: "fail_open", triggerScript:
    'await exec({ command: "printf trigger > trigger-ran" }); return { fire: true };' });
  for (const id of [command, trigger]) {
    const result = await daemon.cron.runNow(id);
    assert.equal(result.status, "error");
    assert.equal(result.error, 'Tool "process" is guarded by policy, but no tool guard is registered');
  }
  await assert.rejects(daemon.cron.testJob(trigger), /no tool guard is registered/);
  const checked: unknown[] = [];
  daemon.tools.registerToolGuard(({ toolName, params, ctx }) => {
    assert.equal(toolName, "process");
    assert.equal(ctx.principal.personId, "alice");
    checked.push(params.command ?? params.triggerScript);
    return { allow: false, reason: "guard fixture denied process" };
  });
  for (const id of [command, trigger]) {
    const result = await daemon.cron.runNow(id);
    assert.equal(result.status, "error");
    assert.match(result.error ?? "", /blocked by guard: guard fixture denied process/);
  }
  assert.equal(checked.length, 2);
  for (const filename of ["command-ran", "trigger-ran"]) {
    await assert.rejects(access(join(cfg.agent.workspace, filename)), { code: "ENOENT" });
  }
});
