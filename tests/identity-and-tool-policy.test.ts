import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test, type TestContext } from "node:test";
import { fileURLToPath } from "node:url";
import { canManageAllCrons, canManageCron, canRunCommandCron, isAdminPrincipal, loadConfig } from "../src/config.ts";
import { loadIdentities, principalFromHandle } from "../src/identities.ts";
import { ToolPolicyResolver } from "../src/tool-policy.ts";

const cli = fileURLToPath(new URL("../src/cli.ts", import.meta.url));

function fixture(t: TestContext) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ooda-authority-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const write = (file: string, value: unknown, mode = 0o600) => fs.writeFileSync(path.join(dir, file), JSON.stringify(value), { mode });
  const configPath = path.join(dir, "ooda.json");
  const configure = (fields: object) => write("ooda.json", { api: { enabled: false },
    agent: { stateDir: "state", workspace: "workspace", skillsDirs: [] }, ...fields });
  const run = (...args: string[]) => {
    const { status, stdout, stderr, error } = spawnSync(process.execPath, [cli, "--config", configPath, "--json", ...args], { encoding: "utf8" });
    assert.ifError(error);
    assert.ok(stdout.trim(), stderr);
    return { status, data: JSON.parse(stdout) };
  };
  return { dir, configPath, configure, write, run };
}

test("identity, tools and doctor CLI report the same layered policy without writing state", (t) => {
  const { dir, configure, write, run } = fixture(t);
  write("fleet.json", { version: 1, people: { analyst: { name: "Analyst", handles: ["SLACK:t1:u1"], groups: ["team"] } } });
  write("local.json", { version: 1, people: { analyst: { handles: ["email:Person@Example.org"], groups: ["ops"] } } }, 0o644);
  configure({
    identities: { files: ["fleet.json", "local.json"], owner: ["email:owner@example.org"] },
    toolPolicies: { collaborators: { allow: ["web_fetch", "write_file", "skills_read", "optional_plugin_tool"], guard: ["write_file"] } },
    toolAccess: [{ who: ["group:team"], policy: "collaborators" }, { who: ["person:missing"], policy: "none" }],
    runtime: { codemode: { mode: "only" } },
    subagents: { profiles: { browser: { toolsAllow: ["plugin:core"], toolsDeny: ["write_file"], toolsGuard: ["web_fetch"] } } },
  });
  const identity = run("identity", "list");
  assert.equal(identity.status, 0);
  assert.match(identity.data.identityFingerprint, /^[a-f0-9]{64}$/);
  assert.deepEqual(identity.data.people.analyst.handles, ["email:person@example.org", "slack:T1:U1"]);
  assert.deepEqual(identity.data.people.analyst.groups, ["ops", "team"]);
  assert.deepEqual(identity.data.people.analyst.sources, [path.join(dir, "fleet.json"), path.join(dir, "local.json")]);

  const verified = run("identity", "resolve", "slack:T1:U1");
  assert.equal(verified.data.identityFingerprint, identity.data.identityFingerprint);
  assert.equal(verified.data.personId, "analyst");
  assert.equal(verified.data.policy, "collaborators");
  const unverified = run("identity", "resolve", "slack:T1:U1", "--unverified");
  assert.equal(unverified.data.personId, null);
  assert.deepEqual(unverified.data.groups, []);
  assert.equal(unverified.data.policy, "none");
  assert.equal(run("identity", "resolve", "EMAIL:OWNER@EXAMPLE.ORG").data.isOwner, true);

  const report = run("tools", "--person", "analyst");
  assert.equal(report.status, 0);
  assert.equal(report.data.policy, "collaborators");
  assert.match(report.data.warnings.join("\n"), /Non-owner policy grants host-level tools: write_file/);
  assert.deepEqual(report.data.tools.filter(({ access }: { access: string }) => access !== "denied")
    .map(({ tool, source, access }: { tool: string; source: string; access: string }) => [tool, source, access]),
  [["skills_read", "core", "direct"], ["web_fetch", "core", "codemode"], ["write_file", "core", "guarded"]]);
  const profile = run("tools", "--profile", "browser");
  const access = Object.fromEntries(profile.data.tools.map(({ tool, access }: { tool: string; access: string }) => [tool, access]));
  assert.equal(access.write_file, "denied");
  assert.equal(access.web_fetch, "guarded");
  assert.equal(access.automations, "codemode");

  const doctor = run("doctor", "--preflight");
  assert.equal(doctor.status, 0);
  assert.equal(doctor.data.ok, true);
  const check = doctor.data.checks.find(({ id }: { id: string }) => id === "identity-and-tool-policy");
  assert.equal(check.status, "warn");
  assert.match(check.detail, /recommend chmod 0600/);
  assert.match(check.detail, /unknown identity person:missing/);
  assert.match(check.detail, /unknown tool optional_plugin_tool/);
  assert.match(check.detail, /non-owner policy collaborators grants host-level tools: write_file/);
  assert.equal(fs.existsSync(path.join(dir, "state")), false);
});

test("identity loader rejects collisions and insecure or invalid explicitly listed layers", (t) => {
  const { dir, configPath, configure, write } = fixture(t);
  configure({ identities: { files: ["base.json", "client.json"] } });
  write("base.json", { version: 1, people: { first: { handles: ["email:a@example.org"] } } });
  const { config } = loadConfig(configPath);
  assert.throws(() => loadIdentities(config, configPath), /Cannot open identity file.*client.json/);
  write("client.json", { version: 1, people: { second: { handles: ["EMAIL:A@EXAMPLE.ORG"] } } });
  assert.throws(() => loadIdentities(config, configPath), /collision.*first and second/);
  write("client.json", { version: 2 });
  assert.throws(() => loadIdentities(config, configPath), /identity version must be 1/);
  fs.writeFileSync(path.join(dir, "client.json"), "\nnot JSON");
  assert.throws(() => loadIdentities(config, configPath), /Invalid JSON in identity file/);
  write("client.json", { version: 1, people: { intruder: { handles: ["cli:foo"] } } });
  assert.throws(() => loadIdentities(config, configPath), /Invalid person handle/);
  write("client.json", { version: 1 });
  for (const mode of [0o620, 0o602]) {
    fs.chmodSync(path.join(dir, "client.json"), mode);
    assert.throws(() => loadIdentities(config, configPath), /Insecure identity file.*client.json/);
  }
});

test("ooda tools --cron inspects a persisted named policy and its frozen cap", (t) => {
  const { configure, run } = fixture(t);
  const config = (allow: string[]) => ({ identities: { files: [] }, toolAccess: [],
    toolPolicies: { scheduled: { allow, guard: ["web_fetch"] } } });
  configure(config(["web_fetch"]));
  const created = run("cron", "add", "--name", "view test", "--kind", "every", "--expr", "3600", "--disabled",
    "--payload-kind", "agentTurn", "--payload", "Review reports", "--policy", "scheduled");
  assert.equal(created.status, 0);
  configure(config(["web_fetch", "web_search"]));
  const view = run("tools", "--cron", created.data.id);
  assert.equal(view.status, 0);
  assert.equal(view.data.policy, "scheduled");
  assert.deepEqual(view.data.tools.filter(({ access }: { access: string }) => access !== "denied"),
    [{ tool: "web_fetch", source: "core", access: "guarded", reason: "pre-tool guard" }]);

  configure({ identities: { files: [] }, toolAccess: [] });
  const doctor = run("doctor", "--preflight");
  assert.notEqual(doctor.status, 0);
  assert.match(doctor.data.checks.find(({ id }: { id: string }) => id === "cron-tool-policy").detail, /unknown tool policy "scheduled"/);
});

test("verified sender facts, provenance, and ceilings produce an ordered external policy without catching internal lanes", (t) => {
  const { configPath, configure, write } = fixture(t);
  write("identities.json", { version: 1, groups: { team: { handles: ["slack:workspace:T1", "email:domain:example.org"] } } });
  configure({
    identities: { files: ["identities.json"] },
    plugins: [{ id: "worker-plugin", package: "fixture" }],
    permissions: { admin: ["group:team"], cron: { allowFrom: ["slack:user:U1"] } },
    toolPolicies: {
      team: { allow: ["plugin:core", "plugin:worker-plugin", "mcp:docs", "rest__*"], deny: ["erase"], guard: ["mcp:docs"] },
      shared: { allow: ["plugin:core", "mcp:docs"] },
    },
    toolAccess: [{ who: ["group:team"], policy: "team" }, { who: ["*"], policy: "none" }],
    surfaceCeilings: [{ where: ["slack:channel:shared"], policy: "shared" }],
  });
  const { config } = loadConfig(configPath);
  const snapshot = loadIdentities(config, configPath);
  const resolver = new ToolPolicyResolver(config, snapshot, () => [
    { name: "read", pluginId: "core" }, { name: "erase", pluginId: "core" },
    { name: "plugin_tool", pluginId: "worker-plugin" },
    { name: "some_name", pluginId: "mcp", mcpServer: "docs" },
    { name: "docs__fake", pluginId: "not-mcp" },
    { name: "rest__get", pluginId: "other" }, { name: "rest_get", pluginId: "other" },
  ]);
  const member = { ...principalFromHandle("slack:T1:U1"), accountId: "T2" };
  const full = resolver.resolve(member, "user");
  assert.deepEqual([...full.allowed], ["read", "plugin_tool", "some_name", "rest__get"]);
  assert.deepEqual([...full.guarded], ["some_name"]);
  assert.equal(full.isOwner, true);
  assert.deepEqual([...resolver.resolve({ ...member, channelId: "shared" }, "user").allowed], ["read", "some_name"]);
  for (const untrusted of [
    { ...member, senderVerified: undefined }, { ...member, senderVerified: false, groups: ["team"], personId: "analyst" },
    { ...member, workspaceId: "T2", accountId: "T1" }, { ...member, isGuest: true },
    { ...member, isBot: true }, { ...member, isGuest: undefined },
    principalFromHandle("email:employee@sub.example.org"),
  ]) {
    const result = resolver.resolve(untrusted, "user");
    assert.equal(result.allowed.size, 0);
    assert.equal(result.isOwner, false);
  }
  assert.equal(isAdminPrincipal(config, snapshot.enrichPrincipal(principalFromHandle("email:employee@EXAMPLE.ORG"))), true);
  assert.equal(canManageCron(config, { ...member, senderVerified: false }), false);
  assert.equal(resolver.resolve(member, "api").allowed.size, 0);
  assert.equal(resolver.resolve({ medium: "cli", chatType: "direct" }, "cli").allowed.size, 7);
});

test("exact denies survive a degraded catalog and take effect on live registration", t => {
  const { configure, configPath } = fixture(t);
  configure({ toolPolicies: { limited: { allow: ["*"], deny: ["docs__erase"] } } });
  const { config } = loadConfig(configPath);
  const catalog = [{ name: "docs__read", mcpServer: "docs", pluginId: "mcp" }];
  const resolver = new ToolPolicyResolver(config, loadIdentities(config, configPath), () => catalog);
  assert.throws(() => resolver.validateCatalog(["other"]), /unknown tool in deny/);
  resolver.validateCatalog([{ namespace: "docs", toolPrefix: "docs__" }]);
  catalog.push({ name: "docs__erase", mcpServer: "docs", pluginId: "mcp" });
  resolver.validateCatalog();
  assert.deepEqual([...resolver.resolve({ medium: "cli", chatType: "internal" }, "cli", { policyName: "limited" }).allowed], ["docs__read"]);
});

test("config rejects ambiguous grants, malformed selectors and unknown references", (t) => {
  const { configPath } = fixture(t);
  for (const [config, message] of [
    [{ toolAccess: [{ where: ["slack:*"], policy: "full" }] }, /anonymous baseline requires who/],
    [{ toolPolicies: { escape: { allow: [], allowUnenforcedRunners: true } },
      toolAccess: [{ where: ["slack:*"], policy: "escape" }] }, /anonymous baseline requires who/],
    [{ toolPolicies: { anonymous: { allow: ["process"], guard: ["process"] }, unguarded: { allow: ["process"] } },
      toolAccess: [{ where: ["slack:*"], policy: "unguarded" }, { who: ["*"], policy: "anonymous" }] }, /anonymous baseline requires who/],
    [{ toolPolicies: { scoped: { allow: ["rest*"] } } }, /malformed tool selector/],
    [{ toolPolicies: { scoped: { allow: ["plugin:missing"] } } }, /unknown configured plugin/],
    [{ surfaceCeilings: [{ where: ["slack:*"], policy: "absent" }] }, /unknown tool policy/],
    [{ surfaceCeilings: [{ where: ["slack:channel:"], policy: "none" }] }, /malformed surface selector/],
    [{ surfaceCeilings: [{ where: ["person:someone"], policy: "none" }] }, /malformed surface selector/],
    [{ identities: { files: ["first", "second", "third"] } }, /identities/],
    [{ plugins: [{ id: "core", package: "fixture" }] }, /reserved plugin id/i],
    [{ api: { policyName: "absent" } }, /unknown tool policy/],
    [{ subagents: { profiles: { worker: { toolPolicy: "absent" } } } }, /unknown tool policy/],
    [{ cron: { policyName: "absent" } }, /unknown tool policy/],
  ] as const) {
    assert.throws(() => loadConfig(configPath, { authored: JSON.stringify(config) }), message);
  }
});

test("external verification gates every legacy grant, but canonical deny still vetoes raw sender handles", (t) => {
  const { configPath } = fixture(t);
  const sender = { ...principalFromHandle("slack:T1:UBAD"), channelId: "C1" };
  for (const grant of ["*", "slack:user:UBAD", "slack:channel:C1"]) {
    const permissions = { admin: [grant], cron: { allowFrom: [grant], allowCommandPayload: [grant], manageAll: [grant] } };
    const checks = [isAdminPrincipal, canManageCron, canRunCommandCron, canManageAllCrons];
    for (const scoped of [false, true]) {
      const { config } = loadConfig(configPath, { authored: JSON.stringify({ permissions,
        ...(scoped && { toolAccess: [] }) }) });
      for (const check of checks) {
        assert.equal(check(config, { ...sender, senderVerified: false }), false, `${check.name}: ${grant}`);
        assert.equal(check(config, { ...sender, senderVerified: undefined }), !scoped, `${check.name}: ${grant}`);
        assert.equal(check(config, sender), true, `${check.name}: ${grant}`);
      }
      // Exercise the cron lists independently of admin's permission shortcut.
      config.permissions.admin = [];
      for (const check of checks.slice(1)) assert.equal(check(config, { ...sender, senderVerified: false }), false, grant);
    }
  }
  const { config } = loadConfig(configPath, { authored: JSON.stringify({ permissions: { deny: ["slack:T1:UBAD", "email:bad@x.com"] } }) });
  const resolver = new ToolPolicyResolver(config, loadIdentities(config, configPath), () => [{ name: "read", pluginId: "core" }]);
  for (const raw of [sender, principalFromHandle("email:BAD@x.com")]) {
    for (const senderVerified of [false, undefined]) {
      assert.equal(resolver.resolve({ ...raw, senderVerified }, "user").allowed.size, 0);
    }
  }
  assert.equal(resolver.resolve({ ...sender, userId: "UOTHER", senderVerified: false }, "user").allowed.size, 1);
});
