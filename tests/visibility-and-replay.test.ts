import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import type { MediumDeliveryTarget, OodaPluginApi, Principal } from "@unblocklabs/ooda-sdk";
import { defaultConfig, matchesPrincipalList } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import type { OodaConfig } from "../src/types.ts";
import { responsesServer } from "./helpers/responses-server.ts";

type WireRequest = { input: Array<{ role?: string; content?: unknown }> };

const ownerDm: Principal = { medium: "fx", accountId: "T1", channelId: "D-owner", chatType: "direct", userId: "U-owner", senderVerified: true };
const ownerChan: Principal = { medium: "fx", accountId: "T1", channelId: "C-ops", chatType: "channel", userId: "U-owner", senderVerified: true };
const aliceDm: Principal = { medium: "fx", accountId: "T1", channelId: "D-alice", chatType: "direct", userId: "U-alice", senderVerified: true };
const aliceChan: Principal = { medium: "fx", accountId: "T1", channelId: "C-ext", chatType: "channel", userId: "U-alice", senderVerified: true };
const bobDm: Principal = { medium: "fx", accountId: "T1", channelId: "D-bob", chatType: "direct", userId: "U-bob", senderVerified: true };
const guestChan: Principal = { medium: "fx", accountId: "T1", channelId: "C-ops", chatType: "channel", userId: "U-guest", senderVerified: true };

function wireTexts(req: WireRequest): string[] {
  return req.input.flatMap((item) => {
    if (typeof item.content === "string") return [item.content];
    if (Array.isArray(item.content)) {
      return item.content.flatMap((part) => typeof (part as { text?: unknown }).text === "string" ? [(part as { text: string }).text] : []);
    }
    return [];
  });
}

function wireSystem(req: WireRequest): string {
  return req.input
    .filter(({ role }) => role === "system" || role === "developer")
    .flatMap((item) => typeof item.content === "string" ? [item.content] : [])
    .join("\n\n");
}

declare global {
  // eslint-disable-next-line no-var
  var __visReplaySetup: ((api: OodaPluginApi) => void) | undefined;
}

async function piDaemonFixture(
  t: TestContext,
  opts: {
    configure?: (cfg: OodaConfig) => void;
    previewDelivery?: (target: MediumDeliveryTarget) => Promise<MediumDeliveryTarget>;
    setup?: (api: OodaPluginApi) => void;
  } = {},
) {
  const root = await mkdtemp(join(tmpdir(), "ooda-vis-replay-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  await writeFile(join(root, "SOUL.md"), "Shared soul instructions.");
  await writeFile(join(root, "USER.md"), "OWNER_PRIVATE_PREFS_SENTINEL");

  const { baseUrl, requests } = await responsesServer<WireRequest>(t, () => "ack");
  const cfg = defaultConfig();
  cfg.config.hotReload = false;
  Object.assign(cfg.agent, { workspace: root, stateDir: join(root, "state"), skillsDirs: [] });
  Object.assign(cfg.api, { enabled: false, port: 0, socketPath: null, token: "" });
  Object.assign(cfg.cron, { pollIntervalMs: 3_600_000 });
  cfg.cron.heartbeat.enabled = false;
  Object.assign(cfg.runtime, { backend: "pi", provider: "fixture", model: "fixture-model", thinkingLevel: "off", timeoutSec: 10 });
  cfg.runtime.providers.fixture = { baseUrl, api: "openai-responses", models: [{ id: "fixture-model" }] };
  cfg.runtime.codemode.mode = "off";
  cfg.permissions.admin = ["U-owner"];
  cfg.plugins = [{ id: "vis-fx", package: "vis-fx" }];
  opts.configure?.(cfg);

  const pkg = join(root, "node_modules", "vis-fx");
  await mkdir(pkg, { recursive: true });
  await writeFile(join(pkg, "package.json"), JSON.stringify({ name: "vis-fx", type: "module", main: "index.mjs" }));
  await writeFile(join(pkg, "ooda.plugin.json"), JSON.stringify({ id: "vis-fx", name: "Vis FX", version: "0.1.0", sdkApiVersion: 1, entry: "./index.mjs" }));
  await writeFile(join(pkg, "index.mjs"), `export default { id: "vis-fx", register(api) { globalThis.__visReplaySetup?.(api); } };`);
  globalThis.__visReplaySetup = (api) => {
    api.registerMedium({
      id: "fx",
      async start() {},
      async stop() {},
      async deliver() { return { messageId: "m1" }; },
      ...(opts.previewDelivery && { previewDelivery: opts.previewDelivery }),
    });
    opts.setup?.(api);
  };
  t.after(() => { globalThis.__visReplaySetup = undefined; });

  const daemon = new OodaDaemon(cfg, { configPath: join(root, "ooda.json"), localOnly: false });
  await daemon.start();
  t.after(() => daemon.stop());

  const say = (principal: Principal, prompt: string, sessionKey = `fx:${principal.channelId}`) =>
    daemon.engine.runTurn({ sessionKey, lane: "user", principal, prompt });

  return { root, cfg, daemon, requests, say };
}

test("invariant 1: trusted mode (default) retains authorized owner context across DM -> internal Slack -> DM without promoting guests", { timeout: 15_000 }, async (t) => {
  const { daemon, requests, say } = await piDaemonFixture(t, {
    configure: (cfg) => { cfg.objectives.enabled = true; cfg.situation.enabled = true; },
  });
  // slack:channel:* must never match Slack DMs.
  assert.equal(matchesPrincipalList(["slack:channel:*"], { medium: "slack", channelId: "D123", chatType: "direct", userId: "U1", senderVerified: true }, { kind: "surface" }), false);
  assert.equal(matchesPrincipalList(["slack:channel:*"], { medium: "slack", channelId: "C123", chatType: "channel", userId: "U1", senderVerified: true }, { kind: "surface" }), true);

  const dmTurn = await say(ownerDm, "Seed owner DM");
  const ownerConv = daemon.db.getSessionById(dmTurn.sessionId)!.conversationId;
  daemon.db.createObjective({
    title: "OWNER_DM_GOAL", objective: "Close Q4 renewal",
    originConversationId: ownerConv, originMedium: "fx", originAccountId: "T1", originChannelId: "D-owner",
    originThreadId: null, originChatType: "direct", originPrincipal: ownerDm,
    authorityCeiling: { toolCap: ["objectives"], spawnerLane: "user" }, now: Date.now(),
  });
  daemon.db.recordWorldState({ key: "owner-billing", value: 0, status: "degraded", summary: "Billing alert", audience: { scope: "owner" } }, null, 0);

  // Owner in internal Slack channel: keeps USER.md + cross-thread DM objective.
  await say(ownerChan, "Check status in #ops");
  const chanReq = requests.at(-1)!;
  assert.match(wireSystem(chanReq), /OWNER_PRIVATE_PREFS_SENTINEL/);
  assert.match(wireTexts(chanReq).join("\n"), /OWNER_DM_GOAL/);

  // Non-owner guest in internal Slack channel: does NOT see owner's objective or owner-scoped world state.
  await say(guestChan, "Guest checking #ops");
  const guestReq = requests.at(-1)!;
  assert.doesNotMatch(wireTexts(guestReq).join("\n"), /OWNER_DM_GOAL/);
  assert.doesNotMatch(wireTexts(guestReq).join("\n"), /owner-billing/);

  // Owner back in DM: still sees USER.md and authorized context.
  await say(ownerDm, "Back in DM");
  assert.match(wireSystem(requests.at(-1)!), /OWNER_PRIVATE_PREFS_SENTINEL/);
});

test("invariant 2: strict mode isolates personal bootstrap, objectives, notes, signals, and session discovery across Alice DM -> external channel -> Bob DM", { timeout: 15_000 }, async (t) => {
  const { daemon, requests, say } = await piDaemonFixture(t, {
    configure: (cfg) => {
      cfg.permissions.audienceIsolation = "strict";
      cfg.objectives.enabled = true;
      cfg.situation.enabled = true;
    },
  });
  const aliceTurn = await say(aliceDm, "Alice DM start");
  const bobTurn = await say(bobDm, "Bob DM start");
  const aliceConv = daemon.db.getSessionById(aliceTurn.sessionId)!.conversationId;
  const bobConv = daemon.db.getSessionById(bobTurn.sessionId)!.conversationId;
  const aliceGoal = daemon.db.createObjective({
    title: "ALICE_SECRET_GOAL", objective: "Alice private plan",
    originConversationId: aliceConv, originMedium: "fx", originAccountId: "T1", originChannelId: "D-alice",
    originThreadId: null, originChatType: "direct", originPrincipal: aliceDm,
    authorityCeiling: { toolCap: ["objectives"], spawnerLane: "user" }, now: Date.now(),
  });
  daemon.db.recordWorldState({
    key: "alice-inbox", value: 1, status: "degraded", summary: "Alice private alert",
    audience: { scope: "principal", principalId: "handle:fx:T1:U-alice" },
  }, null, 0);
  daemon.db.recordWorldState({
    key: "owner-secret", value: 1, status: "degraded", summary: "Owner private alert",
    audience: { scope: "owner" },
  }, null, 0);

  // Alice DM gets private bootstrap.
  assert.match(wireSystem(requests[0]!), /OWNER_PRIVATE_PREFS_SENTINEL/);

  // External channel: strips USER.md and never leaks ALICE_SECRET_GOAL or owner-secret.
  await say(aliceChan, "Alice talking in external channel");
  const extReq = requests.at(-1)!;
  assert.doesNotMatch(wireSystem(extReq), /OWNER_PRIVATE_PREFS_SENTINEL/);
  assert.doesNotMatch(wireTexts(extReq).join("\n"), /ALICE_SECRET_GOAL|alice-inbox|owner-secret/);

  // Bob DM: never sees Alice's objective or signal.
  await say(bobDm, "Bob checking his DM");
  const bobReq = requests.at(-1)!;
  assert.doesNotMatch(wireTexts(bobReq).join("\n"), /ALICE_SECRET_GOAL|alice-inbox|owner-secret/);

  // Even owner operating in an external channel cannot discover Alice's or Bob's DM sessions in strict mode.
  const ownerChanTurn = await say(ownerChan, "Owner in external channel");
  const ownerChanSession = daemon.db.getSessionById(ownerChanTurn.sessionId)!;
  const filter = daemon.subagents.createSessionDiscoveryFilter({
    runId: "r-owner-chan", sessionId: ownerChanSession.sessionId, conversationId: ownerChanSession.conversationId,
    principal: ownerChan, lane: "user",
  });
  assert.equal(filter(daemon.db.getSessionById(aliceTurn.sessionId)!), false, "strict owner in channel cannot discover Alice DM");
  assert.equal(filter(daemon.db.getSessionById(bobTurn.sessionId)!), false, "strict owner in channel cannot discover Bob DM");
  assert.ok(aliceGoal.objectiveId && bobConv);
});

test("invariant 3: WakeReplay isolates A -> B -> A in one Pi session, handles grant changes, and survives daemon restart", { timeout: 20_000 }, async (t) => {
  const { root, cfg, daemon, requests } = await piDaemonFixture(t, {
    configure: (c) => {
      c.objectives.enabled = false;
      c.situation.enabled = true;
      c.runtime.persistWakeContext = true;
    },
  });
  const sharedApiSession = "api:shared-thread";
  const speakerA: Principal = { medium: "api", chatType: "internal", userId: "U-a", senderVerified: true };
  const speakerB: Principal = { medium: "api", chatType: "internal", userId: "U-b", senderVerified: true };
  daemon.db.recordWorldState({ key: "public-svc", value: 0, status: "degraded", summary: "Service degraded", audience: { scope: "public" } }, null, 0);

  const situationBlocks = (req: WireRequest) =>
    wireTexts(req).flatMap((text) => text.match(/<situation[\s\S]*?(?:\/>|<\/situation>)/g) ?? []);

  // Turn 1 (A): fresh -> receives <situation>.
  await daemon.engine.runTurn({ sessionKey: sharedApiSession, lane: "user", principal: speakerA, prompt: "A turn 1", allowedToolNames: ["read_file"] });
  assert.equal(situationBlocks(requests.at(-1)!).length, 1);

  // Turn 2 (B in SAME session): Pi strips A's wake block, and WakeReplay loads ONLY B's blocks (empty!) -> B receives full <situation>!
  await daemon.engine.runTurn({ sessionKey: sharedApiSession, lane: "user", principal: speakerB, prompt: "B turn 1", allowedToolNames: ["read_file"] });
  assert.equal(situationBlocks(requests.at(-1)!).length, 1, "B must receive full situation instead of inheriting A's dedupe state");

  // Turn 3 (A returns): Pi strips B's block and keeps A's committed block -> WakeReplay sees A's block -> A does NOT re-emit!
  await daemon.engine.runTurn({ sessionKey: sharedApiSession, lane: "user", principal: speakerA, prompt: "A turn 2", allowedToolNames: ["read_file"] });
  assert.equal(situationBlocks(requests.at(-1)!).length, 1, "A reuses its own committed block without duplicating");

  // Turn 4 (A with a narrower/changed tool grant): key changes -> Pi strips old block, WakeReplay returns empty -> fresh emit!
  await daemon.engine.runTurn({ sessionKey: sharedApiSession, lane: "user", principal: speakerA, prompt: "A grant change", allowedToolNames: ["read_file", "web_search"] });
  assert.equal(situationBlocks(requests.at(-1)!).length, 1, "changed grant emits fresh situation");

  // Restart daemon: Turn 5 (A with the new grant) STILL sees the committed block in SQLite and does not duplicate it!
  await daemon.stop();
  const restarted = new OodaDaemon(cfg, { configPath: join(root, "ooda.json"), localOnly: false });
  await restarted.start();
  t.after(() => restarted.stop());
  await restarted.engine.runTurn({ sessionKey: sharedApiSession, lane: "user", principal: speakerA, prompt: "A after restart", allowedToolNames: ["read_file", "web_search"] });
  assert.equal(situationBlocks(requests.at(-1)!).length, 1, "restart recognizes committed block from SQLite");
});

test("invariant 4: cron destination resolution uses resolved delivery audience without mutating Principal and blocks incompatible strict DM session reuse", { timeout: 15_000 }, async (t) => {
  const { daemon, requests, say } = await piDaemonFixture(t, {
    configure: (cfg) => {
      cfg.permissions.audienceIsolation = "strict";
      cfg.objectives.enabled = true;
    },
    previewDelivery: async (target) => target.channelId === "alias-owner-dm" ? { ...target, channelId: "D-owner" } : target,
  });
  const ownerTurn = await say(ownerDm, "Seed owner DM");
  const aliceTurn = await say(aliceDm, "Seed Alice DM");
  const bobTurn = await say(bobDm, "Seed Bob DM");
  const ownerConv = daemon.db.getSessionById(ownerTurn.sessionId)!.conversationId;
  daemon.db.createObjective({
    title: "OWNER_CRON_SECRET", objective: "Private owner task",
    originConversationId: ownerConv, originMedium: "fx", originAccountId: "T1", originChannelId: "D-owner",
    originThreadId: null, originChatType: "direct", originPrincipal: ownerDm,
    authorityCeiling: { toolCap: ["objectives"], spawnerLane: "user" }, now: Date.now(),
  });

  // 1. Owner cron announcing via alias that resolves to Owner's verified DM -> private bootstrap & owner objective allowed!
  const dmAliasJob = daemon.cron.upsertJob({
    name: "owner-dm-digest", scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn", payloadText: "Check owner work",
    sessionTarget: "isolated", deliveryMode: "announce", deliveryMedium: "fx", deliveryChannel: "alias-owner-dm",
    creatorPrincipal: { lane: "user", principal: ownerDm },
  });
  const dmRun = await daemon.cron.runNow(dmAliasJob.id);
  assert.equal(dmRun.status, "ok");
  const dmCronReq = requests.at(-1)!;
  assert.match(wireSystem(dmCronReq), /OWNER_PRIVATE_PREFS_SENTINEL/);
  assert.match(wireTexts(dmCronReq).join("\n"), /OWNER_CRON_SECRET/);

  // 2. Owner cron announcing to an unknown/unseen external channel -> strict mode blocks USER.md & owner DM objective!
  const unknownDestJob = daemon.cron.upsertJob({
    name: "unknown-dest", scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn", payloadText: "Check external",
    sessionTarget: "isolated", deliveryMode: "announce", deliveryMedium: "fx", deliveryChannel: "C-unseen-client",
    creatorPrincipal: { lane: "user", principal: ownerDm },
  });
  const extRun = await daemon.cron.runNow(unknownDestJob.id);
  assert.equal(extRun.status, "ok");
  const extCronReq = requests.at(-1)!;
  assert.doesNotMatch(wireSystem(extCronReq), /OWNER_PRIVATE_PREFS_SENTINEL/);
  assert.doesNotMatch(wireTexts(extCronReq).join("\n"), /OWNER_CRON_SECRET/);

  // 3. Strict cron targeting Alice's DM session while announcing to Bob's DM -> rejected BEFORE reaching the runner!
  const beforeCalls = requests.length;
  const crossDmJob = daemon.cron.upsertJob({
    name: "alice-to-bob", scheduleKind: "every", scheduleExpr: "1h", payloadKind: "agentTurn", payloadText: "Summarize",
    sessionTarget: aliceTurn.sessionId, deliveryMode: "announce", deliveryMedium: "fx", deliveryChannel: "D-bob",
    creatorPrincipal: { lane: "user", principal: ownerDm },
  });
  const rejected = await daemon.cron.runNow(crossDmJob.id);
  assert.equal(rejected.status, "error");
  assert.match(rejected.error ?? "", /Strict audience isolation/);
  assert.equal(requests.length, beforeCalls, "incompatible strict DM session must never reach the runner");
  assert.ok(bobTurn.sessionId);
});

test("invariant 5: two audiences attaching identical sensor specs and explicit friendly keys get isolated state, firing, and deletion", { timeout: 15_000 }, async (t) => {
  let status = 503;
  const probeServer = createServer((_, res) => {
    res.writeHead(status, { "content-type": "text/plain" });
    res.end(status === 200 ? "ok" : "down");
  }).listen(0, "127.0.0.1");
  await once(probeServer, "listening");
  t.after(() => { probeServer.closeAllConnections(); return new Promise<void>((resolve) => probeServer.close(() => resolve())); });
  const { port } = probeServer.address() as AddressInfo;

  const { daemon, say } = await piDaemonFixture(t, {
    configure: (cfg) => { cfg.permissions.audienceIsolation = "strict"; cfg.objectives.enabled = true; },
  });
  const aliceTurn = await say(aliceDm, "Alice start");
  const bobTurn = await say(bobDm, "Bob start");
  const aliceConv = daemon.db.getSessionById(aliceTurn.sessionId)!.conversationId;
  const bobConv = daemon.db.getSessionById(bobTurn.sessionId)!.conversationId;
  const aliceGoal = daemon.db.createObjective({
    title: "Alice watch", objective: "Wait on service",
    originConversationId: aliceConv, originMedium: "fx", originAccountId: "T1", originChannelId: "D-alice",
    originThreadId: null, originChatType: "direct", originPrincipal: aliceDm,
    authorityCeiling: { toolCap: ["objectives"], spawnerLane: "user" }, now: Date.now(),
  });
  const bobGoal = daemon.db.createObjective({
    title: "Bob watch", objective: "Wait on service",
    originConversationId: bobConv, originMedium: "fx", originAccountId: "T1", originChannelId: "D-bob",
    originThreadId: null, originChatType: "direct", originPrincipal: bobDm,
    authorityCeiling: { toolCap: ["objectives"], spawnerLane: "user" }, now: Date.now(),
  });

  const sharedSpec = { type: "http", url: `http://127.0.0.1:${port}/health`, key: "shared-health", intervalSec: 0.05, maxBackoffSec: 0.1 };
  const aWatch = daemon.observe.watches.arm({
    objective: aliceGoal, sensor: sharedSpec, whenState: { key: "shared-health", status: "ok" },
    createdBy: "alice", allowCodeSensors: false,
  }).watch;
  const bWatch = daemon.observe.watches.arm({
    objective: bobGoal, sensor: sharedSpec, whenState: { key: "shared-health", status: "ok" },
    createdBy: "bob", allowCodeSensors: false,
  }).watch;

  // Distinct physical IDs & keys despite identical spec and explicit friendly key.
  assert.ok(aWatch.sensorId && bWatch.sensorId);
  assert.notEqual(aWatch.sensorId, bWatch.sensorId);
  assert.equal(aWatch.whenState?.key, aWatch.sensorId);
  assert.equal(bWatch.whenState?.key, bWatch.sensorId);

  // Wait for both independent sensors to record degraded state.
  const until = async (fn: () => boolean, label: string) => {
    const end = Date.now() + 5_000;
    while (!fn()) {
      if (Date.now() > end) throw new Error(`Timed out waiting for ${label}`);
      await new Promise((r) => setTimeout(r, 15));
    }
  };
  await until(() => daemon.db.getWorldState(aWatch.sensorId!)?.status === "degraded"
    && daemon.db.getWorldState(bWatch.sensorId!)?.status === "degraded", "both degraded");

  // Cancelling Alice's watch removes Alice's sensor demand without affecting Bob's watch or Bob's world_state.
  daemon.observe.watches.unwatch(aliceGoal.objectiveId, aWatch.watchId);
  assert.equal(daemon.db.getWorldState(bWatch.sensorId!)?.status, "degraded");

  // Service recovers -> Bob's watch fires cleanly, Alice's stays cancelled.
  status = 200;
  await until(() => daemon.db.getWatch(bWatch.watchId)?.status === "fired", "Bob watch fired");
  assert.equal(daemon.db.getWatch(aWatch.watchId)?.status, "cancelled");
  assert.ok(daemon.db.listObjectiveNotes(bobGoal.objectiveId).some(({ kind }) => kind === "watch_fired"));
  assert.ok(!daemon.db.listObjectiveNotes(aliceGoal.objectiveId).some(({ kind }) => kind === "watch_fired"));
});

test("regression proofs: deduped wake key on duplicate extraReaders, off-mode node watch firing, and strict linked-objective control", { timeout: 15_000 }, async (t) => {
  const { daemon, say } = await piDaemonFixture(t, {
    configure: (cfg) => { cfg.objectives.enabled = true; },
  });
  const { resolveTurnView, audienceForDestination } = await import("../src/core/visibility.ts");
  const { turnWakeContextKey } = await import("../src/core/wake-key.ts");
  const { canControlObjective, objectiveCallerFromContext } = await import("../src/objectives/access.ts");

  // 1. H2: User turn and same-DM child-completion wake with duplicate extraReader produce identical wake keys.
  const dmTurn = await say(ownerDm, "Seed DM");
  const dmSession = daemon.db.getSessionById(dmTurn.sessionId)!;
  const identities = daemon.engine.identitiesSnapshot();
  const userView = resolveTurnView({ cfg: daemon.cfg, identities, db: daemon.db, principal: ownerDm, lane: "user", conversationId: dmSession.conversationId });
  const dupReader = audienceForDestination(daemon.cfg, identities, daemon.db, { medium: "fx", accountId: "T1", channelId: "D-owner" });
  const wakeView = resolveTurnView({
    cfg: daemon.cfg, identities, db: daemon.db, principal: ownerDm, lane: "user", conversationId: dmSession.conversationId, extraReaders: [dupReader],
  });
  assert.equal(wakeView.readers.length, 1, "duplicate destination reader must be deduped");
  assert.equal(
    turnWakeContextKey(daemon.cfg, { principal: ownerDm, allowedToolNames: ["read_file"], readers: userView.readers }),
    turnWakeContextKey(daemon.cfg, { principal: ownerDm, allowedToolNames: ["read_file"], readers: wakeView.readers }),
  );

  // 2. H3: Off-mode sensor watch on a heartbeat/creator-less objective (node reader) fires cleanly when state matches.
  const hbSession = daemon.db.ensureSession({ sessionKey: "cron:anon:1", lane: "cron", principal: { medium: "cron", chatType: "internal" } });
  const hbGoal = daemon.db.createObjective({
    title: "Heartbeat goal", objective: "Watch sensor",
    originConversationId: hbSession.conversationId, originMedium: "cron", originAccountId: null, originChannelId: null,
    originThreadId: null, originChatType: "internal", originPrincipal: { medium: "cron", chatType: "internal" },
    authorityCeiling: { toolCap: ["objectives"], spawnerLane: "cron" }, now: Date.now(),
  });
  daemon.db.recordWorldState({ key: "hb-check", value: { ok: true }, status: "ok", audience: { scope: "conversation", conversationId: hbSession.conversationId } }, null, 0);
  const armed = daemon.observe.watches.arm({
    objective: hbGoal, whenState: { key: "hb-check", status: "ok" }, createdBy: "cron", allowCodeSensors: false,
  });
  assert.equal(armed.firedImmediately, true, "off-mode node reader must see its own conversation-scoped world state");
  // Non-owner node reader must NOT see another DM's conversation-scoped signal in either mode.
  const hbView = resolveTurnView({
    cfg: daemon.cfg, identities, db: daemon.db, principal: { medium: "cron", chatType: "internal" }, lane: "cron", conversationId: hbSession.conversationId,
  });
  assert.equal(hbView.canSee({ scope: "conversation", conversationId: dmSession.conversationId }), false,
    "non-owner node reader must never see another conversation's scoped signal");

  // 3. M5: In strict mode, linked objective in a shared channel can still be controlled without callers manually passing `linked`.
  daemon.cfg.permissions.audienceIsolation = "strict";
  const chanATurn = await say(ownerChan, "Chan A");
  const chanBPrincipal: Principal = { ...ownerChan, channelId: "C-ops-2" };
  const chanBTurn = await say(chanBPrincipal, "Chan B");
  const chanASession = daemon.db.getSessionById(chanATurn.sessionId)!;
  const chanBSession = daemon.db.getSessionById(chanBTurn.sessionId)!;
  const chanGoal = daemon.db.createObjective({
    title: "Linked chan goal", objective: "Track across linked channels",
    originConversationId: chanASession.conversationId, originMedium: "fx", originAccountId: "T1", originChannelId: "C-ops",
    originThreadId: null, originChatType: "channel", originPrincipal: ownerChan,
    authorityCeiling: { toolCap: ["objectives"], spawnerLane: "user" }, now: Date.now(),
  });
  daemon.db.updateObjective({ objectiveId: chanGoal.objectiveId, linkConversationId: chanBSession.conversationId, author: "user:owner", now: Date.now() });
  const callerInB = objectiveCallerFromContext({
    cfg: daemon.cfg, db: daemon.db, identities,
    policyResolver: { resolveAuthority: () => ({ allowed: new Set(["objectives"]), guarded: new Set(), isOwner: true }), catalog: () => [] } as never,
  }, { runId: "r-link", sessionId: chanBSession.sessionId, sessionKey: chanBSession.sessionKey, conversationId: chanBSession.conversationId, principal: chanBPrincipal, lane: "user" });
  assert.equal(canControlObjective(callerInB, chanGoal), true, "linked objective must be controllable in strict mode");
});
