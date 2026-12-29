import assert from "node:assert/strict";
import { test } from "node:test";
import { canonicalHandle, findSlackWorkspace, planOpenClawConfig, type Raw } from "../src/cli/openclaw-config.ts";

type Options = Parameters<typeof planOpenClawConfig>[2];
const authored = (config: Raw = {}): Raw => ({ plugins: ["ooda-slack", "ooda-imsg", "unblock-memory"].map((id) => ({ id, package: `@unblocklabs/${id}` })), ...config });
const plan = (openclaw: Raw, raw: Raw = authored(), options: Partial<Options> = {}) => planOpenClawConfig(raw, openclaw, { mode: "fill", workspace: "T1",
  coreTools: new Set(["process", "cron"]), mapModel: (ref) => `mapped/${ref}`, mapTool: (name) => name === "exec" ? "process" : name, ...options });
const plugin = (result: ReturnType<typeof plan>, id: string) => (result.raw.plugins as { id: string; config: Raw }[]).find((entry) => entry.id === id)!.config;
const withPlugin = (id: string, config: Raw) => authored({ plugins: [{ id, package: `@unblocklabs/${id}`, config }] });
const slack = (config: Raw, extra: Raw = {}) => ({ channels: { slack: { botToken: "x", ...config }, ...extra } });

test("owner entries in every OpenClaw spelling become one canonical handle", () => {
  for (const entry of ["U1", "slack:U1", "user:U1", "<@U1>", "team:T1:user:U1"]) assert.equal(canonicalHandle(entry, "T1"), "slack:T1:U1", entry);
  assert.equal(canonicalHandle("U1"), "U1", "bare while the workspace is unknown");
  assert.equal(canonicalHandle("+15165275362"), "imessage:+15165275362");
  assert.equal(canonicalHandle("*"), undefined);
  assert.equal(findSlackWorkspace({ identities: { owner: ["slack:T1:U1"] } }, { x: ["team:T1:user:U2"] }), "T1");
  assert.equal(findSlackWorkspace({ permissions: { admin: ["slack:T1:U1"] } }, { x: ["team:T2:user:U2"] }), undefined, "two workspaces are ambiguous");
});

test("wildcard grants narrow to owners even when others can issue commands", () => {
  const wild = { allowFrom: ["*"], allowCommandPayload: ["*"], manageAll: ["*"] };
  const openclaw = { commands: { ownerAllowFrom: ["U1", "+15165275362"], allowFrom: { slack: ["U3"] } } };
  const who = ["slack:T1:U1", "imessage:+15165275362"];
  for (const mode of ["fill", "replace"] as const) {
    const { raw } = plan(openclaw, authored({ permissions: { cron: wild } }), { mode });
    assert.deepEqual((raw.permissions as Raw).cron, { allowFrom: who, allowCommandPayload: who, manageAll: who }, mode);
    assert.deepEqual((raw.toolAccess as Raw[])[0], { who, policy: "full" });
    assert.deepEqual((raw.toolPolicies as Raw)["openclaw-member"], { allow: ["*"], deny: ["edit_file", "process", "read_file", "write_file"] });
    assert.deepEqual([((raw.cron as Raw).heartbeat as Raw).policyName, (raw.api as Raw).policyName], ["full", "full"], "internal lanes keep their tools");
  }
  const scoped = { allowFrom: ["U9"], allowCommandPayload: [], manageAll: ["U9"] };
  assert.deepEqual((plan(openclaw, authored({ permissions: { cron: scoped }, toolAccess: [] })).raw.permissions as Raw).cron, scoped, "authored limits win");
  const other = plan(openclaw, authored({ identities: { owner: ["slack:T1:U7"] } }));
  assert.deepEqual((other.raw.toolAccess as Raw[])[0].who, ["slack:T1:U1", "imessage:+15165275362", "person:_owner"], "a configured owner outside admin keeps full access");
  const nobody = plan({ commands: { allowFrom: { slack: ["*"] } } });
  assert.equal(nobody.raw.toolAccess, undefined);
  assert.match(nobody.warnings.join("\n"), /no OpenClaw owner.*set permissions\.admin/);
});

test("restricted command users cannot inherit owner authority", () => {
  for (const mode of ["fill", "replace"] as const) {
    const { raw } = plan({ commands: { allowFrom: { slack: ["U3"] } } }, authored(), { mode });
    const permissions = raw.permissions as Raw;
    assert.equal(permissions.admin, undefined);
    assert.deepEqual(permissions.cron, { allowFrom: ["slack:T1:U3"], allowCommandPayload: [], manageAll: [] });
    assert.deepEqual(raw.toolAccess, [{ who: ["*"], policy: "openclaw-member" }]);
  }
});

test("per-channel OpenClaw tool lists become surface ceilings", () => {
  const { raw, warnings } = plan({ commands: { ownerAllowFrom: ["U1"] }, ...slack({ channels: { C1: { tools: { deny: ["exec", "canvas"] } }, C2: {} } }) });
  assert.deepEqual(raw.surfaceCeilings, [{ where: ["slack:channel:C1"], policy: "openclaw-C1" }]);
  assert.deepEqual((raw.toolPolicies as Raw)["openclaw-C1"], { allow: ["*"], deny: ["process"] });
  assert.match(warnings.join("\n"), /C1\.tools: no OODA selector for canvas/);
});

test("Slack thread mentions, bot mentions and per-channel models keep their OpenClaw meaning", () => {
  const result = plan(slack({ allowBots: true, requireMentionInBotThreads: true, channels: {
    CSTRICT: { allowBots: "mentions" }, CWAKES: { allowBots: "mentions", requireMentionInBotThreads: false }, COPEN: { requireMention: false } } },
  { modelByChannel: { slack: { CSTRICT: "openai/m", CBLOCKED: "openai/m" } } }));
  const config = plugin(result, "ooda-slack");
  const channels = config.channels as Record<string, Raw>;
  assert.equal(config.wakeOnParticipatingThread, false);
  assert.deepEqual(channels.CSTRICT, { allowBots: true, model: "mapped/openai/m" }, "everyone must mention in this channel");
  assert.deepEqual(channels.CWAKES, { wakeOnParticipatingThread: true, allowBots: false }, "never widens to the inherited true");
  assert.equal(channels.CBLOCKED, undefined, "a model alone never opens a channel the allowlist blocks");
  assert.match(result.warnings.join("\n"), /CWAKES\.allowBots "mentions" became false[\s\S]*modelByChannel\.slack\.CBLOCKED/);
  const root = plan(slack({ allowBots: "mentions" }));
  assert.equal(plugin(root, "ooda-slack").allowBots, false);
  assert.match(root.warnings.join("\n"), /channels.slack.allowBots "mentions" became false/);
});

test("iMessage mention patterns carry over, else use the agent's name; an empty authored list counts as unset", () => {
  const imessage = (agent: Raw, extra: Raw = {}) => ({ agents: { list: [{ default: true, ...agent }] }, channels: { imessage: { groupPolicy: "open" } }, ...extra });
  const patterns = (openclaw: Raw, raw?: Raw) => plugin(plan(openclaw, raw), "ooda-imsg").mentionPatterns;
  assert.deepEqual(patterns(imessage({ groupChat: { mentionPatterns: ["@vera", "\\bvera\\b"] } })), ["@vera", "/\\bvera\\b/i"]);
  assert.deepEqual(patterns(imessage({}, { messages: { groupChat: { mentionPatterns: ["ivy"] } } })), ["ivy"]);
  const named = imessage({ identity: { name: "Fred Farryn" } });
  assert.deepEqual(patterns(named), ["Fred Farryn", "Fred"]);
  assert.deepEqual(patterns(named, withPlugin("ooda-imsg", { mentionPatterns: [] })), ["Fred Farryn", "Fred"]);
  assert.deepEqual(patterns(named, withPlugin("ooda-imsg", { mentionPatterns: ["freddy"] })), ["freddy"]);
});

test("memory settings survive intact, and DM recall is a default that config or a flag decides", () => {
  const memoryConfig = { extraction: { enabled: false }, retentionDays: 0, safetyWhisperer: { scenarios: [{ id: "s" }] }, corpora: [
    { id: "docs", kind: "files", paths: ["~/docs"] }, { id: "sessions", kind: "sessions" }, { id: "ea", kind: "sessions", chatTypes: ["direct", "group"] }] };
  const openclaw = (slackConfig: Raw) => ({ ...slack(slackConfig), plugins: { entries: { "unblock-memory": { enabled: true, config: memoryConfig } } } });
  const shared = openclaw({ allowFrom: ["U1", "U2"] });
  const { sessionRecall, corpora, ...rest } = plugin(plan(shared), "unblock-memory") as Raw & { corpora: Raw[] };
  assert.deepEqual(rest, { extraction: { enabled: false }, retentionDays: 0, safetyWhisperer: { scenarios: [{ id: "s" }] } });
  assert.deepEqual(corpora, [memoryConfig.corpora[0], { ...memoryConfig.corpora[1], chatTypes: ["channel", "group"] }, memoryConfig.corpora[2]],
    "OpenClaw's implicit channel+group is spelled out; an explicit DM opt-in is untouched");
  assert.deepEqual(sessionRecall, { scope: "audience" }, "several people: each recalls their own private sessions");
  const recall = (openclawConfig: Raw, raw?: Raw, options?: Partial<Options>) => plugin(plan(openclawConfig, raw, options), "unblock-memory").sessionRecall;
  assert.deepEqual(recall(openclaw({ allowFrom: ["U1"], dmPolicy: "allowlist", groupPolicy: "disabled" })), { scope: "all" }, "a 1:1 assistant recalls its DMs");
  const solo = { dmPolicy: "allowlist", groupPolicy: "disabled" };
  const mixed = { ...openclaw({}), channels: { slack: { ...solo, allowFrom: ["U1"] }, imessage: { ...solo, allowFrom: ["+15165275362"] } } };
  assert.deepEqual(recall(mixed), { scope: "audience" });
  assert.deepEqual(recall(mixed, undefined, { sessionRecall: "all" }), { scope: "all" });
  const chosen = withPlugin("unblock-memory", { sessionRecall: { scope: "all" } });
  assert.deepEqual(recall(mixed, chosen, { mode: "replace" }), { scope: "all" });
  assert.deepEqual(recall(shared, chosen), { scope: "all" }, "an authored opt-in stays");
  assert.match(plan(shared, chosen).warnings.join("\n"), /sessionRecall\.scope "all" kept.*--session-recall audience/);
  assert.deepEqual(recall(shared, chosen, { sessionRecall: "thread" }), { scope: "thread" });
});

test("fill keeps authored values and lists them, replace takes OpenClaw's, and a missing plugin is reported", () => {
  const openclaw = slack({ requireMention: true });
  const raw = withPlugin("ooda-slack", { requireMention: false });
  const filled = plan(openclaw, raw);
  assert.equal(plugin(filled, "ooda-slack").requireMention, false);
  assert.deepEqual(filled.kept, ["plugins.ooda-slack.config.requireMention"]);
  assert.equal(plugin(plan(openclaw, raw, { mode: "replace" }), "ooda-slack").requireMention, true);
  assert.deepEqual(raw, withPlugin("ooda-slack", { requireMention: false }), "the authored object is never modified");
  assert.equal(plan(openclaw, { plugins: [] }).unplaced["ooda-slack"].requireMention, true);
});

test("Slack ceilings warn on ambiguous IDs and deduplicate normalized IDs", () => {
  const rule = { tools: { deny: ["exec"] } };
  const { raw, warnings } = plan({ commands: { ownerAllowFrom: ["U1"] },
    ...slack({ channels: { "#general": rule, general: rule, "c-team": rule, cabcdefghij: rule, c12: rule, C12: rule, GAB: rule, "*": rule } }) });
  assert.deepEqual(raw.surfaceCeilings, [
    { where: ["slack:channel:GENERAL"], policy: "openclaw-GENERAL" },
    { where: ["slack:channel:CABCDEFGHIJ"], policy: "openclaw-CABCDEFGHIJ" },
    { where: ["slack:channel:C12"], policy: "openclaw-C12" },
    { where: ["slack:channel:GAB"], policy: "openclaw-GAB" },
    { where: ["slack:channel:*"], policy: "openclaw-all-channels" },
  ]);
  for (const name of ["#general", "c-team"]) assert.ok(warnings.some((warning) => warning.includes(`channels.${name}.tools: skipped`)));
  for (const name of ["general", "cabcdefghij"]) assert.ok(warnings.some((warning) => warning.includes(`channels.${name}.tools: ambiguous`)));
});

test("unplaced memory retains suggested recall without claiming an edit", () => {
  const result = plan({ plugins: { entries: { "unblock-memory": { enabled: true } } } }, { plugins: [] });
  assert.deepEqual(result.unplaced["unblock-memory"].sessionRecall, { scope: "audience" });
  assert.equal(Object.hasOwn(result.changes, "plugins.unblock-memory.config.sessionRecall"), false);
});
