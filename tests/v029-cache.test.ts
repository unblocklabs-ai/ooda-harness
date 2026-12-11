import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { Principal } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { observeFirst, workDiscipline, SessionPromptSnapshots } from "../src/core/prompt.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { PiRunner } from "../src/runners/pi-runner.ts";
import { responsesServer } from "./helpers/responses-server.ts";

const principal: Principal = { medium: "cli", chatType: "direct", userId: "owner" };

test("v0.0.29 defaults: 8 retained images after a batch, 40 tolerated while the cache is warm", () => {
  const cfg = defaultConfig();
  assert.equal(cfg.runtime.maxRetainedImages, 8);
  assert.equal(cfg.runtime.maxWarmImages, 40);
});

test("SessionPromptSnapshots freeze each session's bootstrap prefix until forgotten or cleared", async (t) => {
  const workspace = await mkdtemp(join(tmpdir(), "ooda-v029-snapshot-"));
  t.after(() => rm(workspace, { recursive: true, force: true }));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace, systemPrompt: "Base" });
  await writeFile(join(workspace, "SOUL.md"), "Persona v1");
  const snapshots = new SessionPromptSnapshots();
  const first = await snapshots.build("a", cfg, principal);
  assert.equal(first.text, `Base\n\n${observeFirst}\n\n${workDiscipline}\n\n` + "## SOUL.md\n\nPersona v1");
  assert.deepEqual(first.bootstrapPaths, ["SOUL.md"]);

  await writeFile(join(workspace, "SOUL.md"), "Persona v2");
  assert.equal((await snapshots.build("a", cfg, principal)).text, first.text, "same session: byte-identical prefix");
  assert.match((await snapshots.build("b", cfg, principal)).text, /Persona v2/, "a new session reads the edit");
  // A different lane or audience is a different prefix, built (and frozen) on its own.
  assert.match((await snapshots.build("a", cfg, { ...principal, chatType: "channel" })).text, /Persona v2/);
  assert.equal((await snapshots.build("a", cfg, principal)).text, first.text);
  // A config change to the prompt's inputs is never masked by an old snapshot.
  cfg.agent.systemPrompt = "Base v2";
  assert.equal((await snapshots.build("a", cfg, principal)).text, `Base v2\n\n${observeFirst}\n\n${workDiscipline}\n\n` + "## SOUL.md\n\nPersona v2");
  cfg.agent.systemPrompt = "Base";

  snapshots.forget("a");
  assert.equal(snapshots.has("a"), false);
  assert.match((await snapshots.build("a", cfg, principal)).text, /Persona v2/);
  await writeFile(join(workspace, "SOUL.md"), "Persona v3");
  snapshots.clear();
  assert.match((await snapshots.build("a", cfg, principal)).text, /Persona v3/);
  assert.match((await snapshots.build("b", cfg, principal)).text, /Persona v3/);
});

test("a failed fleet prompt fetch is never frozen into a session snapshot", async (t) => {
  const workspace = await mkdtemp(join(tmpdir(), "ooda-v029-fleet-"));
  t.after(() => rm(workspace, { recursive: true, force: true }));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace, systemPrompt: "Base", fleetPromptUrl: "http://127.0.0.1:9/unreachable" });
  cfg.prompt.fleetErrorBackoffMs = 0;
  const snapshots = new SessionPromptSnapshots();
  assert.equal((await snapshots.build("a", cfg, principal)).text, `Base\n\n${observeFirst}\n\n${workDiscipline}`);
  assert.equal(snapshots.has("a"), false);
  cfg.agent.fleetPromptUrl = "data:text/plain,Fleet rules";
  assert.equal((await snapshots.build("a", cfg, principal)).text, `Base\n\n${observeFirst}\n\n${workDiscipline}\n\nFleet rules`);
  assert.equal(snapshots.has("a"), true);
});

async function piDaemon(t: TestContext, provider = "codex-lb", sessionHeader?: string | false) {
  const dir = await mkdtemp(join(tmpdir(), "ooda-v029-daemon-"));
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir: dir, skillsDirs: [], systemPrompt: "Base" });
  cfg.runtime.timeoutSec = 10;
  const wire: { body: string; sessionHeader: string | string[] | undefined }[] = [];
  const { baseUrl } = await responsesServer<unknown>(t, (body, headers) => {
    wire.push({ body: JSON.stringify(body), sessionHeader: headers.session_id });
    return "ok";
  });
  cfg.runtime.model = "fixture-v029";
  cfg.runtime.provider = provider;
  cfg.runtime.providers[provider] = { api: "openai-responses", baseUrl, apiKey: "fixture", models: [{ id: cfg.runtime.model }],
    ...(sessionHeader !== undefined && { sessionHeader }) };
  const configPath = join(dir, "ooda.json");
  await writeFile(configPath, JSON.stringify(cfg));
  const daemon = new OodaDaemon(cfg, { localOnly: true, configPath });
  t.after(async () => {
    try { await daemon.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
  });
  await daemon.start();
  return { cfg, dir, daemon, wire, engine: daemon.engine };
}

test("a live session keeps its static prompt until reload, compaction, archive, or ephemeral end", { timeout: 20_000 }, async (t) => {
  const { dir, daemon, wire, engine } = await piDaemon(t);
  const soul = (text: string) => writeFile(join(dir, "SOUL.md"), text);
  const turn = async (sessionKey: string) => {
    const result = await engine.runTurn({ sessionKey, principal, prompt: "hi" });
    return { sessionId: result.sessionId, persona: wire.at(-1)!.body.match(/Persona v\d/)?.[0] };
  };
  await soul("Persona v1");
  const { sessionId, persona } = await turn("snap");
  assert.equal(persona, "Persona v1");
  assert.equal(engine.hasPromptSnapshot(sessionId), true);
  await soul("Persona v2");
  assert.equal((await turn("snap")).persona, "Persona v1", "a mid-session edit never rewrites the cached prefix");
  assert.equal((await turn("snap-other")).persona, "Persona v2", "new sessions pick up the edit");

  daemon.bus.emit("session.ephemeralEnded", { sessionId, sessionKey: "snap", lane: "user" });
  assert.equal(engine.hasPromptSnapshot(sessionId), false);
  assert.equal((await turn("snap")).persona, "Persona v2");

  await soul("Persona v3");
  assert.equal((await turn("snap")).persona, "Persona v2");
  await daemon.reloadConfig();
  assert.equal(engine.hasPromptSnapshot(sessionId), false);
  assert.equal((await turn("snap")).persona, "Persona v3");

  const pi = engine.getRunner("pi");
  assert.ok(pi instanceof PiRunner);
  await soul("Persona v4");
  pi.onCompaction?.(sessionId);
  assert.equal(engine.hasPromptSnapshot(sessionId), false);
  assert.equal((await turn("snap")).persona, "Persona v4");

  // Archive also drops the runner's sticky pruning and image-eviction state for the session.
  pi["prunedToolResults"].set(sessionId, new Set(["call"]));
  pi["evictedImages"].set(sessionId, new Set(["tool:call#0"]));
  daemon["steward"]["options"].onSessionArchived?.(sessionId, "snap");
  assert.equal(engine.hasPromptSnapshot(sessionId), false);
  assert.equal(pi["prunedToolResults"].has(sessionId), false);
  assert.equal(pi["evictedImages"].has(sessionId), false);

  pi["evictedImages"].set(sessionId, new Set(["tool:call#0"]));
  daemon.bus.emit("session.ephemeralEnded", { sessionId, sessionKey: "snap", lane: "user" });
  assert.equal(pi["evictedImages"].has(sessionId), false);
});

test("Pi sends the cache-affinity session id upstream, defaulting to the session's own id", { timeout: 10_000 }, async (t) => {
  const { wire, engine } = await piDaemon(t);
  const own = await engine.runTurn({ sessionKey: "affinity-default", principal, prompt: "hi" });
  assert.equal(wire.at(-1)?.sessionHeader, own.sessionId);
  await engine.runTurn({ sessionKey: "affinity-fork", principal, prompt: "hi", cacheAffinitySessionId: "root-session" });
  assert.equal(wire.at(-1)?.sessionHeader, "root-session");
});

test("every codex-lb-* alias gets the session header by default; an explicit sessionHeader (even false) wins", { timeout: 20_000 }, async (t) => {
  for (const [provider, sessionHeader, sent] of [["codex-lb-v1", undefined, true], ["openai-proxy", undefined, false],
    ["codex-lb-v1", false, false]] as const) {
    const { wire, engine } = await piDaemon(t, provider, sessionHeader);
    const { sessionId } = await engine.runTurn({ sessionKey: `header:${provider}`, principal, prompt: "hi" });
    assert.equal(wire.at(-1)?.sessionHeader, sent ? sessionId : undefined, `${provider} (sessionHeader: ${sessionHeader})`);
  }
});
