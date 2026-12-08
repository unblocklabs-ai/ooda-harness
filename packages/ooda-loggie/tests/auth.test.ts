import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, rename, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { resolveAuth } from "../src/auth.ts";
import { parseConfig } from "../src/config.ts";

test("saved credentials stay paired with their server; overrides never inherit a saved URL", async t => {
  const home = await mkdtemp(join(tmpdir(), "ooda-loggie-auth-"));
  t.after(() => rm(home, { recursive: true, force: true }));
  const dir = join(home, ".loggie");
  await mkdir(dir);
  await writeFile(join(dir, "config.json"), JSON.stringify({
    activeProfile: "work",
    profiles: [
      { name: "personal", apiKey: "personal-key", serverUrl: "https://personal.example/" },
      { name: "work", apiKey: "work-key", serverUrl: "https://work.example" },
    ],
  }));
  const active = await resolveAuth(parseConfig({}, home), { home, env: {} });
  assert.deepEqual(active.headers, { authorization: "Bearer work-key" });
  assert.equal(active.accountId, "work");
  assert.equal(active.baseUrl, "https://work.example");

  const selected = await resolveAuth(parseConfig({ profile: "personal", authHeader: "x-api-key" }, home), { home, env: {} });
  assert.deepEqual(selected.headers, { "x-api-key": "personal-key" });
  assert.equal(selected.baseUrl, "https://personal.example");
  await assert.rejects(resolveAuth(parseConfig({ profile: "missing" }, home), { home, env: {} }), /profile is not saved/);

  const allEnv = {
    LOGGIE_API_KEY: "env-key", LOGGIE_AGENT_TOKEN: "agent-token", CUSTOM_KEY: "custom-key",
    LOGGIE_BASE_URL: "https://env-base.example", LOGGIE_SERVER_URL: "https://env-server.example",
  };
  for (const [config, env, key, url] of [
    [{ token: "explicit-key", credentialEnv: "CUSTOM_KEY", baseUrl: "https://explicit.example" }, allEnv, "explicit-key", "https://explicit.example"],
    [{ credentialEnv: "CUSTOM_KEY" }, allEnv, "custom-key", "https://env-base.example"],
    [{ credentialEnv: "UNSET_KEY" }, allEnv, "env-key", "https://env-base.example"],
    [{}, { LOGGIE_AGENT_TOKEN: "agent-token", LOGGIE_SERVER_URL: "https://env-server.example" }, "agent-token", "https://env-server.example"],
    [{}, { LOGGIE_API_KEY: "env-key" }, "env-key", "https://app.loggie.ai"],
    [{ token: "explicit-key", profile: "personal" }, {}, "explicit-key", "https://app.loggie.ai"],
  ] as const) {
    const resolved = await resolveAuth(parseConfig(config, home), { home, env });
    assert.equal(resolved.headers.authorization, `Bearer ${key}`);
    assert.equal(resolved.baseUrl, url);
  }
});

test("cleartext auth requires loopback or explicit opt-in; unsafe saved files are refused", { skip: process.platform === "win32" }, async t => {
  const home = await mkdtemp(join(tmpdir(), "ooda-loggie-auth-"));
  t.after(() => rm(home, { recursive: true, force: true }));
  const dir = join(home, ".loggie");
  const file = join(dir, "config.json");
  await mkdir(dir);
  const auth = (raw: Record<string, unknown>) => resolveAuth(parseConfig(raw, home), { home, env: {} });
  await assert.rejects(auth({ token: "dummy", baseUrl: "http://127.0.0.1.example.test" }), /allowInsecureHttp/);
  assert.equal((await auth({ token: "dummy", baseUrl: "http://example.test", allowInsecureHttp: true })).baseUrl, "http://example.test");
  for (const host of ["localhost", "127.0.0.2", "[::1]"]) {
    assert.equal((await auth({ token: "dummy", baseUrl: `http://${host}` })).baseUrl, `http://${host}`);
  }
  await writeFile(file, '{"apiKey":"saved-key"}', { mode: 0o600 });
  await chmod(file, 0o622);
  await assert.rejects(auth({}), /saved Loggie configuration/);
  await chmod(file, 0o600);
  await rename(file, join(dir, "actual.json"));
  await symlink("actual.json", file);
  await assert.rejects(auth({}), /saved Loggie configuration/);
  assert.equal((await auth({ token: "dummy" })).headers.authorization, "Bearer dummy");
});

test("legacy saved auth and defaults work; missing or malformed secrets never enter diagnostics", async t => {
  const home = await mkdtemp(join(tmpdir(), "ooda-loggie-auth-"));
  t.after(() => rm(home, { recursive: true, force: true }));
  const dir = join(home, ".loggie");
  await mkdir(dir);
  const file = join(dir, "config.json");
  const config = parseConfig({}, home);
  await assert.rejects(resolveAuth(config, { home, env: {} }), /Missing Loggie credentials/);
  await writeFile(file, JSON.stringify({ apiKey: "legacy-key" }));
  const legacy = await resolveAuth(config, { home, env: {} });
  assert.deepEqual(legacy.headers, { authorization: "Bearer legacy-key" });
  assert.equal(legacy.baseUrl, "https://app.loggie.ai");
  await writeFile(file, '{"apiKey":"do-not-print-this"');
  await assert.rejects(resolveAuth(config, { home, env: {} }), (error: unknown) =>
    error instanceof Error && error.message === "Cannot read saved Loggie configuration");
  await assert.rejects(resolveAuth(parseConfig({ token: "dummy", baseUrl: "https://user:secret@example.test" }), {
    home, env: {},
  }), (error: unknown) => error instanceof Error && error.message === "Invalid Loggie baseUrl");
});
