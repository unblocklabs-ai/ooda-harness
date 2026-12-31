import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { pathToFileURL } from "node:url";
import { zstdCompressSync } from "node:zlib";
import { audience, resolveSlackChannels } from "../src/cli/openclaw-audience.ts";
import { inspectOpenClawDb } from "../src/cli/openclaw-db.ts";
import { agentDirectory } from "../src/cli/openclaw-transcripts.ts";
import { defaultConfig } from "../src/config.ts";
import { planSessions } from "../src/cli/openclaw-sessions.ts";
import { publishDaemonLock } from "../src/core/pid-lock.ts";
import { StateDb } from "../src/store/db.ts";
import { openOodaTranscriptReader } from "../src/store/public-transcript-reader.ts";

function fixture(t: TestContext, openclaw = {}, browser = {}) {
  const root = fs.mkdtempSync("/tmp/ooda-history-");
  t.after(() => fs.rmSync(root, { recursive: true }));
  const source = path.join(root, ".openclaw");
  const state = path.join(root, "state-v2");
  const dbPath = path.join(state, "ooda.db");
  const config = path.join(root, "ooda.json");
  fs.mkdirSync(source);
  fs.writeFileSync(path.join(source, "openclaw.json"), JSON.stringify(openclaw));
  fs.writeFileSync(config, JSON.stringify({
    agent: { workspace: root, stateDir: state, skillsDirs: [] }, identities: { owner: ["slack:T1:U1"] },
    ownerDelivery: { medium: "slack", channelId: "U1" }, api: { enabled: false }, cron: { enabled: false },
    plugins: [{ id: "ooda-browser", package: "@unblocklabs/ooda-browser", enabled: false, config: browser }],
  }));
  const run = (...args: string[]) => {
    const result = spawnSync(process.execPath, [path.resolve(import.meta.dirname, "../src/cli.ts"), "--config", config,
      "--json", "migrate", "openclaw", "--offline", ...args], { cwd: root, encoding: "utf8",
      env: { ...process.env, HOME: root, SLACK_BOT_TOKEN: "secret-token" } });
    assert.doesNotMatch(result.stdout + result.stderr, /secret-token|hidden-draft|private-cookie/);
    assert.ok(result.stdout, result.stderr);
    return { ...JSON.parse(result.stdout), code: result.status };
  };
  const agent = (id = "main") => {
    const dir = path.join(source, "agents", id);
    const file = path.join(dir, "agent", "openclaw-agent.sqlite");
    const cold = path.join(dir, "sessions", "cold");
    fs.mkdirSync(path.dirname(file), { recursive: true });
    fs.mkdirSync(cold, { recursive: true });
    const db = new DatabaseSync(file);
    db.exec(`PRAGMA journal_mode=WAL;
      CREATE TABLE session_windows(session_id TEXT PRIMARY KEY, session_key TEXT, primary_conversation_id TEXT, created_at INT, updated_at INT);
      CREATE TABLE conversations(conversation_id TEXT PRIMARY KEY, channel TEXT, account_id TEXT, kind TEXT, native_channel_id TEXT,
        native_direct_user_id TEXT, peer_id TEXT, thread_id TEXT, label TEXT);
      CREATE TABLE session_conversations(session_id TEXT, conversation_id TEXT, role TEXT);
      CREATE TABLE session_transcript_active_events(session_id TEXT, event_seq INT, active_position INT);
      CREATE TABLE transcript_events(session_id TEXT, seq INT, created_at INT, event_json TEXT, event_zstd BLOB);
      CREATE TABLE session_transcript_cold_archives(session_id TEXT, storage TEXT, archive_name TEXT, archive_blob BLOB);`);
    return { db, file, cold };
  };
  return { root, config, state, dbPath, source, run, agent };
}

const event = (role: string, content: unknown, fields = {}) => JSON.stringify({ type: "message", message: { role, content, ...fields } });
const compress = (json: string) => zstdCompressSync(Buffer.from(json));
const user = event("user", "hello", { __openclaw: { senderId: "u123", senderUsername: "Alex", senderIdentity: { senderKind: "human" } } });
const assistant = event("assistant", "hidden-draft", { openclawDisplayContent: [{ type: "text", text: "visibleanswer" },
  { type: "text", channel: "analysis", text: "hidden-draft" }, { type: "thinking", text: "hidden-draft" }] });

test("active windows and cold archives migrate through the CLI into visible, indexed OODA branches", t => {
  const { agent, dbPath, run } = fixture(t, { agents: { entries: { custom: {} } } });
  const { db, file, cold } = agent("custom");
  db.exec(`INSERT INTO session_windows VALUES
    ('a','agent:custom:slack:direct:d1','dm',10,20),('b','agent:custom:slack:channel:c2:thread:1.2',NULL,11,21),
    ('c','agent:custom:slack:channel:g3',NULL,12,22),('empty','agent:custom:main',NULL,1,2),
    ('cli','agent:custom:cli:test',NULL,13,23),('cron','agent:custom:heartbeat',NULL,14,24);
    INSERT INTO conversations VALUES ('dm','slack',NULL,'direct','d1',NULL,'d1',NULL,'DM'),
      ('private','slack','','channel','c2',NULL,'c2',NULL,'slack:g-project');
    INSERT INTO session_conversations VALUES ('b','dm','related'),('b','private','primary');
    INSERT INTO session_transcript_active_events VALUES ('a',3,0),('a',1,1),('a',2,2),('a',4,3),('a',5,4),('a',6,5),('empty',1,0),('cli',1,0),('cron',1,0)`);
  const add = db.prepare("INSERT INTO transcript_events VALUES (?,?,?,?,?)");
  add.run("a", 3, 10, user, null);
  add.run("a", 1, 11, null, compress(assistant));
  add.run("a", 2, 12, event("assistant", "hidden-draft", { channel: "analysis" }), null);
  add.run("a", 4, 13, event("assistant", "hidden-draft", { openclawDisplayContent: null }), null);
  add.run("a", 5, 14, event("toolResult", "hidden-draft"), null);
  add.run("a", 6, 15, event("user", "bot", { senderId: "B1", senderIdentity: { senderKind: "bot" } }), null);
  add.run("a", 7, 16, event("user", "detached"), null);
  add.run("empty", 1, 1, event("user", "  "), null);
  add.run("cli", 1, 13, user, null);
  add.run("cron", 1, 14, user, null);
  for (const [id, storage] of [["b", "file"], ["c", "sqlite"]]) {
    const data = compress([{ kind: "header", sessionId: id },
      { kind: "event", row: { seq: 1, created_at: 11, event_json: user } },
      { kind: "event", row: { seq: 2, created_at: 15, event_json: event("assistant", "hidden-draft", { openclawDisplayContent: "coldreply" }) } },
      ...id === "c" ? [{ kind: "active", row: { active_position: 0, event_seq: 2 } }] : [],
    ].map(row => JSON.stringify(row)).join("\n"));
    if (storage === "file") fs.writeFileSync(path.join(cold, "b.jsonl.zst"), data);
    db.prepare("INSERT INTO session_transcript_cold_archives VALUES (?,?,?,?)").run(id, storage, id + ".jsonl.zst", storage === "sqlite" ? data : null);
  }
  db.close();
  const sourceBytes = fs.readFileSync(file);
  const migrate = (...args: string[]) => run("--config-mode", "off", ...args);
  const dry = migrate();
  assert.equal(dry.code, 0);
  assert.deepEqual(dry.sessionMigration, { windows: 6, importable: 5, messages: 8, coldArchives: 2, alreadyImported: 0, skipped: 1,
    warnings: ["Slack privacy unverified for 2 channel(s); defaulting to group"] });
  assert.equal(fs.existsSync(dbPath), false);
  assert.deepEqual(migrate("--apply").applied.sessions, { imported: 5, existing: 0, updated: 0 });
  const reader = openOodaTranscriptReader({ dbPath });
  try {
    assert.deepEqual(reader.getSessionMeta("openclaw:a"), { rewriteGeneration: "0", maxSeq: 3, archived: false });
    assert.equal(reader.getSession("openclaw:empty"), null);
    const { conversation, session, events } = reader.readBranch("openclaw:a")!;
    assert.equal(session.sessionKey, "openclaw:agent:custom:slack:direct:d1:a");
    assert.equal(session.lane, "user");
    assert.equal(session.status, "idle");
    assert.equal(session.activeLeafEventId, events[2].eventId);
    assert.deepEqual(events.map(e => e.parentEventId), [null, events[0].eventId, events[1].eventId]);
    assert.deepEqual(events.map(e => [e.seq, e.kind, e.role, e.visibility.isBot, e.occurredAt]), [
      [1, "user", "user", false, 10], [2, "assistant", "assistant", true, 11], [3, "user", "user", true, 15]]);
    assert.deepEqual([events[0].senderId, events[0].senderName], ["u123", "Alex"]);
    assert.deepEqual(events[1].payload, { text: "visibleanswer", displayText: "visibleanswer", final: true });
    assert.deepEqual([conversation.accountId, conversation.nativePeerId, conversation.nativeChannelId, conversation.chatType], ["default", "U123", "D1", "direct"]);
    assert.deepEqual(reader.readVisibleDelta({ sessionId: session.sessionId }).events, events);
    const b = reader.readBranch("openclaw:b")!;
    assert.deepEqual([b.conversation.chatType, b.conversation.nativeChannelId, b.conversation.threadId], ["group", "C2", "1.2"]);
    assert.deepEqual(b.events.map(e => e.payload.text), ["hello", "coldreply"]);
    const c = reader.readBranch("openclaw:c")!;
    assert.deepEqual([c.conversation.chatType, c.conversation.nativeChannelId, c.events[0].payload.text], ["group", "G3", "coldreply"]);
    assert.equal(reader.getSession("openclaw:cli")?.lane, "cli");
    assert.equal(reader.getSession("openclaw:cron")?.lane, "cron");
  } finally { reader.close(); }

  const target = new DatabaseSync(dbPath);
  assert.equal(target.prepare("SELECT count(*) n FROM events_fts WHERE events_fts MATCH 'visibleanswer'").get()?.n, 1);
  assert.equal(target.prepare("SELECT count(*) n FROM events_fts WHERE events_fts MATCH 'hidden OR detached'").get()?.n, 0);
  target.exec(`INSERT INTO conversations(conversation_id,medium,chat_type,created_at,updated_at) VALUES ('live','slack','direct',1,2);
    INSERT INTO sessions(session_id,session_key,conversation_id,lane,created_at,updated_at) VALUES ('a','agent:custom:slack:direct:d1','live','user',1,2);
    INSERT INTO pi_entries(session_id,entry_seq,entry_id,entry_json) VALUES ('a',1,'original','{}')`);
  target.close();
  const before = fs.readFileSync(dbPath);
  assert.equal(migrate().sessionMigration.alreadyImported, 5);
  assert.deepEqual(fs.readFileSync(dbPath), before);
  for (const args of [[], ["--update-existing"]]) assert.deepEqual(migrate("--apply", ...args).applied.sessions, { imported: 0, existing: 5, updated: 0 });
  assert.deepEqual(fs.readFileSync(file), sourceBytes);
  assert.deepEqual(fs.readdirSync(path.dirname(file)), ["openclaw-agent.sqlite"]);
  const append = new DatabaseSync(file);
  append.prepare("INSERT INTO transcript_events VALUES ('a',8,19,?,NULL)").run(user);
  append.exec("INSERT INTO session_transcript_active_events VALUES ('a',8,6)");
  append.close();
  assert.equal(migrate("--apply", "--update-existing").applied.sessions.updated, 1);
  const check = new DatabaseSync(dbPath, { readOnly: true });
  assert.equal(check.prepare("SELECT count(*) n FROM events").get()?.n, 9);
  assert.equal(check.prepare("SELECT entry_id FROM pi_entries WHERE session_id='a'").get()?.entry_id, "original");
  assert.equal(check.prepare("SELECT updated_at FROM sessions WHERE session_id='a'").get()?.updated_at, 2);
  assert.deepEqual(check.prepare("PRAGMA foreign_key_check").all(), []);
  check.close();
});

test("Slack privacy lookup overrides hints and falls back safely on network failures", async () => {
  const types = await resolveSlackChannels(new Set(["C1", "G2", "C3", "C4"]), async id => {
    if (id === "C4") throw new Error("secret-token");
    return id === "C1" ? "group" : id === "G2" ? "channel" : "direct";
  });
  const route = (suffix: string) => audience({ id: "test", key: "agent:main:" + suffix, window: {}, conversation: {},
    cold: false, messages: [{ role: "user", senderId: "u1", senderName: null, text: "hello", isBot: false, occurredAt: 1 }] }, types);
  assert.equal(route("slack:channel:c1").chatType, "group");
  assert.equal(route("slack:channel:g2").chatType, "channel");
  assert.equal(route("slack:channel:c3").nativePeerId, "U1");
  assert.equal(route("slack:channel:c4").chatType, "group");
  assert.equal(route("slack:other:direct:u2").accountId, "other");
  assert.equal(route("slack:other:direct:u2").nativePeerId, "U2");
  assert.equal(route("subagent:task").lane, "cron");
  assert.equal(route("cron:scheduled:run:1").lane, "cron");
});

test("missing agent DB is optional, corrupt DB and archive fail closed, and sessions can be disabled", t => {
  const { run, source, agent, dbPath } = fixture(t);
  const inspect = (...args: string[]) => run("--config-mode", "off", ...args);
  const missing = inspect();
  assert.equal(missing.code, 0);
  assert.equal(fs.existsSync(path.join(source, "agents")), false);
  const { db, file } = agent();
  db.exec(`INSERT INTO session_windows VALUES ('cold','agent:main:cli',NULL,1,2);
    INSERT INTO session_transcript_cold_archives VALUES ('cold','file','../outside.jsonl.zst',NULL)`);
  db.close();
  assert.match(JSON.stringify(inspect().checks), /Invalid cold archive name/);
  fs.writeFileSync(file, "not sqlite");
  const bad = inspect();
  assert.equal(bad.code, 4);
  assert.ok(bad.checks.some((check: { id: string; status: string }) => check.id === "openclaw-sessions" && check.status === "fail"));
  assert.equal(inspect("--no-sessions").code, 0);
  assert.equal(fs.existsSync(dbPath), false);
  assert.equal(fs.readFileSync(file, "utf8"), "not sqlite");
});

test("profile preflight, config modes, lock, safe copy, and no overwrite even with --update-existing", t => {
  const { root, source, config, state, run, agent, dbPath } = fixture(t, {
    browser: { profiles: { work: { cdpPort: 19880 }, auto: { cdpPort: 18800 }, team: { cdpPort: 19881 } } },
  }, { profiles: { team: { cdpPort: 19882, userDataDir: "~/team-data" } } });
  const { db } = agent();
  db.exec(`INSERT INTO session_windows VALUES ('a','agent:main:cli',NULL,1,2);
    INSERT INTO session_transcript_active_events VALUES ('a',1,0)`);
  db.prepare("INSERT INTO transcript_events VALUES ('a',1,1,?,NULL)").run(user);
  db.close();
  const home = path.join(root, ".ooda");
  const main = path.join(home, "chrome-profile");
  const named = path.join(home, "chrome-profiles");
  const profile = (name: string) => path.join(source, "browser", name, "user-data");
  for (const name of ["openclaw", "work", "auto", "team"]) {
    const dir = profile(name);
    fs.mkdirSync(path.join(dir, "Default", "Network"), { recursive: true });
    fs.writeFileSync(path.join(dir, "Default", "Network", "Cookies"), "private-cookie");
    fs.writeFileSync(path.join(dir, "Local State"), name);
    fs.writeFileSync(path.join(dir, "Default", "Login Data"), "fixture");
  }
  const src = profile("openclaw");
  fs.symlinkSync("no-such-host-999", path.join(src, "SingletonLock"));
  fs.symlinkSync(config, path.join(src, "external"));
  for (const name of ["SingletonSocket", "SingletonCookie"]) fs.writeFileSync(path.join(src, name), "");
  fs.mkdirSync(path.join(root, "team-data"));
  fs.writeFileSync(path.join(root, "team-data", "Local State"), "keep");
  const before = fs.readFileSync(config);
  const dry = run();
  assert.equal(dry.code, 0);
  assert.equal(dry.browserProfiles.length, 4);
  assert.match(JSON.stringify(dry.checks), /openclaw: SingletonLock.*Chrome.*cookies/);
  assert.equal(dry.browserProfiles.filter((item: { cookies: boolean }) => item.cookies).length, 4);
  assert.equal(dry.browserProfiles.find((item: { name: string }) => item.name === "team").skip, "target exists");
  assert.match(dry.checks.find((check: { id: string }) => check.id === "openclaw-browser-profiles").detail, /team: skipped.*target exists/i);
  const port = "plugins.ooda-browser.config.profiles.team.cdpPort";
  assert.ok(dry.configMigration.kept.includes(port));
  assert.equal(run("--config-mode", "replace").configMigration.changes[port], 19881);
  assert.deepEqual(run("--config-mode", "off").configMigration.changes, {});
  assert.equal(run("--no-browser-profiles").browserProfiles, undefined);
  assert.deepEqual(fs.readFileSync(config), before);
  assert.equal(fs.existsSync(main) || fs.existsSync(named) || fs.existsSync(dbPath), false);
  fs.mkdirSync(state);
  const unlock = publishDaemonLock(path.join(state, "ooda.lock"));
  try {
    const locked = spawnSync(process.execPath, [path.resolve(import.meta.dirname, "../src/cli.ts"), "--config", config, "--json",
      "migrate", "openclaw", "--apply"], { env: { ...process.env, HOME: root }, encoding: "utf8" });
    assert.equal(locked.status, 5, locked.stderr);
    assert.equal(JSON.parse(locked.stderr).error.code, "DAEMON_RUNNING");
    assert.equal(fs.existsSync(main) || fs.existsSync(named) || fs.existsSync(dbPath), false);
    assert.deepEqual(fs.readFileSync(config), before);
  } finally { unlock(); }
  const applied = run("--apply");
  assert.equal(applied.code, 0, JSON.stringify(applied.checks));
  assert.equal(applied.applied.sessions.imported, 1);
  assert.equal(applied.applied.browserProfiles.filter((item: { copied: boolean }) => item.copied).length, 3);
  assert.deepEqual(JSON.parse(fs.readFileSync(config, "utf8")).plugins[0].config.profiles,
    { work: { cdpPort: 19880 }, auto: {}, team: { cdpPort: 19882, userDataDir: "~/team-data" } });
  assert.equal(fs.readFileSync(path.join(root, "team-data", "Local State"), "utf8"), "keep");
  assert.equal(fs.readFileSync(path.join(main, "Default", "Network", "Cookies"), "utf8"), "private-cookie");
  assert.equal(fs.readFileSync(path.join(main, "Default", "Login Data"), "utf8"), "fixture");
  assert.deepEqual(fs.readdirSync(main).sort(), ["Default", "Local State"]);
  assert.equal(fs.readlinkSync(path.join(src, "SingletonLock")), "no-such-host-999");
  assert.equal(fs.readFileSync(path.join(named, "work", "Local State"), "utf8"), "work");
  fs.writeFileSync(path.join(main, "Local State"), "live");
  assert.equal(run("--apply", "--update-existing").applied.browserProfiles.every((item: { copied: boolean }) => !item.copied), true);
  assert.equal(fs.readFileSync(path.join(main, "Local State"), "utf8"), "live");
});

test("custom default follows the OODA userDataDir and a symlinked target parent cannot write into OpenClaw", t => {
  const { root, source, run } = fixture(t, { browser: { defaultProfile: "personal" } },
    { defaultProfile: "daily", profiles: { daily: { userDataDir: "~/custom" }, unsafe: { userDataDir: "~/alias/new" } } });
  fs.symlinkSync(source, path.join(root, "alias"));
  for (const name of ["personal", "unsafe"]) {
    const dir = path.join(source, "browser", name, "user-data", "Default");
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(path.join(dir, "Cookies"), "private-cookie");
  }
  const result = run("--config-mode", "off", "--apply");
  assert.equal(result.code, 0, JSON.stringify(result.applied?.failed ?? result.checks));
  assert.equal(fs.readFileSync(path.join(root, "custom", "Default", "Cookies"), "utf8"), "private-cookie", "custom default copied");
  assert.equal(fs.existsSync(path.join(source, "new")), false, "symlinked parent must not redirect a copy into OpenClaw");
});

test("a live source WAL is read without changing reader marks, and divergent updates skip only the affected window", t => {
  const { agent, run, dbPath } = fixture(t, { agents: { list: [{ id: "other" }, { id: "sales", default: true }] } });
  const { db, file } = agent("sales");
  t.after(() => db.close());
  db.exec(`INSERT INTO session_windows VALUES ('z','agent:sales:slack:direct:u1',NULL,1,2);
    INSERT INTO session_transcript_active_events VALUES ('z',1,0)`);
  db.prepare("INSERT INTO transcript_events VALUES ('z',1,1,?,NULL)").run(user);
  const snapshot = () => ["", "-wal", "-shm"].map(suffix => fs.readFileSync(file + suffix));
  const before = snapshot();
  assert.equal(run("--config-mode", "off").sessionMigration.importable, 1);
  assert.equal(run("--config-mode", "off", "--apply").applied.sessions.imported, 1);
  assert.deepEqual(snapshot(), before);
  db.exec(`INSERT INTO session_windows VALUES ('a','agent:sales:cli',NULL,1,2);
    INSERT INTO session_transcript_active_events VALUES ('a',1,0);
    INSERT INTO transcript_events SELECT 'a',seq,created_at,event_json,event_zstd FROM transcript_events`);
  db.prepare("UPDATE transcript_events SET event_json=? WHERE session_id='z'").run(assistant);
  const result = run("--config-mode", "off", "--apply", "--update-existing");
  assert.equal(result.code, 0);
  assert.equal(result.applied.sessions.imported, 1);
  assert.equal(result.applied.sessions.skipped[0].id, "z");
  assert.match(result.applied.sessions.skipped[0].reason, /openclaw:z.*Divergent history/);
  const reader = openOodaTranscriptReader({ dbPath });
  try {
    assert.equal(reader.readBranch("openclaw:a")?.events[0].payload.text, "hello");
    assert.equal(reader.readBranch("openclaw:z")?.events[0].payload.text, "hello");
  } finally { reader.close(); }
});

test("chunked cold branches use active order and a verified Slack lookup can correct an offline import", async t => {
  const { agent, source, dbPath } = fixture(t);
  const { db } = agent();
  db.exec(`CREATE TABLE session_transcript_cold_archive_chunks(session_id TEXT, chunk_index INT, archive_blob BLOB);
    INSERT INTO session_windows VALUES ('x','agent:main:slack:channel:c42',NULL,1,2);
    INSERT INTO session_transcript_cold_archives VALUES ('x','sqlite','manifest.jsonl.zst',NULL)`);
  for (const [i, message] of [assistant, user].entries()) {
    const data = [{ kind: "header", sessionId: "x" }, { kind: "event", row: { seq: i, created_at: i, event_json: message } },
      { kind: "active", row: { active_position: 1 - i, event_seq: i } }];
    db.prepare("INSERT INTO session_transcript_cold_archive_chunks VALUES ('x',?,?)").run(i, compress(data.map(line => JSON.stringify(line)).join("\n")));
  }
  db.close();
  const state = new StateDb(dbPath);
  const release = state.acquireDaemonLock();
  try {
    const offline = await planSessions(source, undefined, dbPath, { offline: true });
    assert.equal(offline.apply?.(false).imported, 1);
    assert.equal(state.getConversation("openclaw:conv:x")?.chatType, "group");
    const verified = await planSessions(source, undefined, dbPath, { resolveSlack: async id => {
      assert.equal(id, "C42");
      return "channel";
    } });
    assert.deepEqual(verified.report?.warnings, []);
    assert.equal(verified.apply?.(true).updated, 1);
    assert.equal(offline.apply?.(true).existing, 1);
  } finally { release(); state.close(); }
  const reader = openOodaTranscriptReader({ dbPath });
  try {
    const branch = reader.readBranch("openclaw:x")!;
    assert.equal(branch.conversation.chatType, "channel");
    assert.deepEqual(branch.events.map(e => e.payload.text), ["hello", "visibleanswer"]);
  } finally { reader.close(); }
});

function seedWindow(db: DatabaseSync, id: string, route = "cron:scheduled", json = user) {
  db.prepare("INSERT INTO session_windows VALUES (?,?,NULL,1,2)").run(id, `agent:main:${route}`);
  db.prepare("INSERT INTO session_transcript_active_events VALUES (?,1,0)").run(id);
  db.prepare("INSERT INTO transcript_events VALUES (?,1,1,?,NULL)").run(id, json);
}

test("hot and cold branches hide coordination until human steering, including in search", t => {
  const { agent, dbPath, run } = fixture(t);
  const { db } = agent();
  const provenance = { kind: "inter_session", sourceTool: " sessions_send ", sourceRole: "subagent" };
  const reply = (text: string) => event("assistant", text, { __openclaw: { runId: "child" } });
  const branch = [
    event("user", "privateprompt", { provenance, idempotencyKey: "child:user" }),
    reply("privatereply"),
    event("user", "steer", { __openclaw: { steerTargetRunId: "child" } }),
    reply("publicreply"),
    event("assistant", "suppressed", { display: false }),
  ];
  db.exec("INSERT INTO session_windows VALUES ('hot','agent:main:cli',NULL,1,2), ('cold','agent:main:cli',NULL,1,2)");
  const records: object[] = branch.flatMap((event_json, active_position) => {
    const seq = branch.length - active_position;
    db.prepare("INSERT INTO transcript_events VALUES ('hot',?,1,?,NULL)").run(seq, event_json);
    db.prepare("INSERT INTO session_transcript_active_events VALUES ('hot',?,?)").run(seq, active_position);
    return [{ kind: "event", row: { seq, created_at: 1, event_json } }, { kind: "active", row: { active_position, event_seq: seq } }];
  }).reverse();
  records.push({ kind: "index", row: { indexed_seq: branch.length, needs_rebuild: 0, active_event_count: branch.length } });
  db.prepare("INSERT INTO session_transcript_cold_archives VALUES ('cold','sqlite',NULL,?)")
    .run(compress(records.map(record => JSON.stringify(record)).join("\n")));
  db.close();
  assert.equal(run("--apply").applied.sessions.imported, 2);
  const reader = openOodaTranscriptReader({ dbPath });
  try {
    for (const id of ["hot", "cold"]) {
      assert.deepEqual(reader.readBranch(`openclaw:${id}`)?.events.map(e => e.payload.text), ["steer", "publicreply"], id);
    }
  } finally { reader.close(); }
  const target = new DatabaseSync(dbPath, { readOnly: true });
  try {
    const hits = target.prepare("SELECT count(*) n FROM events_fts WHERE events_fts MATCH ?");
    assert.equal(hits.get("privateprompt OR privatereply OR suppressed")?.n, 0);
    assert.equal(hits.get("publicreply")?.n, 2);
  } finally { target.close(); }
});

test("only ready projections migrate, and an empty cold index never revives detached events", t => {
  const { agent, dbPath, run } = fixture(t);
  const { db } = agent();
  for (const id of ["ready", "missing", "dirty", "stale"]) seedWindow(db, id);
  db.exec(`CREATE TABLE session_transcript_index_state(session_id TEXT, indexed_seq INT, needs_rebuild INT);
    INSERT INTO session_transcript_index_state VALUES ('ready',1,0), ('dirty',1,1), ('stale',1,0);
    INSERT INTO transcript_events SELECT session_id,2,2,event_json,NULL FROM transcript_events WHERE session_id='stale'`);
  for (const [id, count] of [["empty", 0], ["incomplete", 1]] as const) {
    db.prepare("INSERT INTO session_windows VALUES (?,'agent:main:cli',NULL,1,2)").run(id);
    const records = [{ kind: "event", row: { seq: 1, created_at: 1, event_json: user } },
      { kind: "index", row: { indexed_seq: 1, needs_rebuild: 0, active_event_count: count } }];
    db.prepare("INSERT INTO session_transcript_cold_archives VALUES (?,'sqlite',NULL,?)")
      .run(id, compress(records.map(record => JSON.stringify(record)).join("\n")));
  }
  db.close();
  const result = run("--apply");
  assert.deepEqual(result.applied.sessions.skipped?.map((s: { id: string }) => s.id), ["dirty", "incomplete", "missing", "stale"]);
  assert.match(result.sessionMigration.warnings.join("\n"), /openclaw:stale.*projection/i);
  const reader = openOodaTranscriptReader({ dbPath });
  try { assert.deepEqual(reader.listSessions().map(s => s.sessionId), ["openclaw:ready"]); }
  finally { reader.close(); }
});

test("update-existing refuses a new primary route even with an identical message prefix", t => {
  const { agent, dbPath, run } = fixture(t);
  const { db } = agent();
  t.after(() => db.close());
  seedWindow(db, "dm", "main");
  db.exec(`INSERT INTO conversations VALUES ('dm','slack','default','direct','D1','U1',NULL,NULL,NULL);
    UPDATE session_windows SET primary_conversation_id='dm'`);
  assert.equal(run("--apply").applied.sessions.imported, 1);
  db.exec(`UPDATE conversations SET native_direct_user_id='U2';
    INSERT INTO session_transcript_active_events VALUES ('dm',2,1)`);
  db.prepare("INSERT INTO transcript_events VALUES ('dm',2,2,?,NULL)").run(assistant);
  const result = run("--apply", "--update-existing");
  assert.match(result.applied.sessions.skipped?.[0].reason ?? "", /openclaw:dm.*route/i);
  const reader = openOodaTranscriptReader({ dbPath });
  try { assert.deepEqual(reader.readBranch("openclaw:dm")?.events.map(e => e.payload.text), ["hello"]); }
  finally { reader.close(); }
});

test("default retention preserves imported cron history and archived imports do not block appends", t => {
  const { agent, dbPath, run } = fixture(t);
  const { db } = agent();
  t.after(() => db.close());
  for (const id of ["archived", "retained"]) seedWindow(db, id);
  const apply = () => run("--config-mode", "off", "--apply", "--update-existing");
  assert.equal(apply().applied.sessions.imported, 2);
  const state = new StateDb(dbPath);
  try {
    assert.equal(state.pruneStorage(defaultConfig().storage).prunedSessions, 0);
    assert.equal(state.getSessionById("openclaw:retained")?.status, "idle");
    assert.ok(state.archiveSession("openclaw:archived"));
  } finally { state.close(); }
  db.exec("INSERT INTO session_transcript_active_events VALUES ('retained',2,1)");
  db.prepare("INSERT INTO transcript_events VALUES ('retained',2,3,?,NULL)").run(assistant);
  const result = apply();
  assert.equal(result.code, 0);
  assert.equal(result.applied.sessions.updated, 1);
  assert.equal(result.applied.sessions.skipped[0].id, "archived");
  assert.match(result.applied.sessions.skipped[0].reason, /is archived/);
  const reader = openOodaTranscriptReader({ dbPath });
  try {
    assert.equal(reader.getSessionMeta("openclaw:archived")?.archived, true);
    assert.deepEqual(reader.readBranch("openclaw:retained")?.events.map(e => e.payload.text), ["hello", "visibleanswer"]);
  } finally { reader.close(); }
});

test("live routing excludes imported conversations and roots while transcript consumers retain the branch", async t => {
  const { agent, dbPath, run } = fixture(t);
  const { db } = agent();
  seedWindow(db, "history", "slack:channel:c42:thread:1.2");
  db.close();
  assert.equal(run("--config-mode", "off", "--apply").applied.sessions.imported, 1);
  const state = new StateDb(dbPath);
  const id = "openclaw:history";
  try {
    const route = () => state.findConversationByRoute("slack", "default", "C42", "1.2");
    assert.equal(route(), null);
    assert.equal(state.getLatestActiveRootSessionForConversation("openclaw:conv:history"), null);
    const raw = new DatabaseSync(dbPath);
    try {
      raw.exec(`INSERT INTO conversations(conversation_id,medium,account_id,chat_type,native_channel_id,thread_id,created_at,updated_at)
          VALUES ('live','slack','default','group','C42','1.2',0,0);
        INSERT INTO sessions(session_id,session_key,conversation_id,lane,created_at,updated_at) VALUES
          ('live-root','live-key','live','user',1,2),
          ('openclaw:by-id','other-key','live','user',2,3),
          ('by-key','openclaw:by-key','live','user',3,4)`);
    } finally { raw.close(); }
    assert.equal(route()?.conversationId, "live");
    assert.equal(state.getLatestActiveRootSessionForConversation("live")?.sessionId, "live-root");
  } finally { state.close(); }
  const reader = openOodaTranscriptReader({ dbPath });
  try {
    assert.ok(reader.listSessions({ limit: 0 }).some(s => s.sessionId === id));
    assert.equal(reader.readBranch(id, { fromSeq: Number.MAX_SAFE_INTEGER, limit: 1 })?.conversation.chatType, "group");
    assert.deepEqual(reader.readVisibleDelta({ sessionId: id, skipOversized: true }).events.map(e => e.payload.text), ["hello"]);
  } finally { reader.close(); }

  // The external plugin is not a core dependency. Exercise its actual worker adapter when supplied.
  const plugin = process.env.UNBLOCK_MEMORY_DIR;
  if (plugin) await t.test("unblock-memory reads the imported branch", async () => {
    const { OodaTranscriptSource } = await import(pathToFileURL(path.join(plugin, "dist/src/ooda-transcript-reader.js")).href);
    const source = await OodaTranscriptSource.open({ dbPath, moduleUrl: new URL("../src/store/public-transcript-reader.ts", import.meta.url).href });
    try {
      const branch = source.branchMetadata(id);
      assert.equal(branch.conversation.nativeChannelId, "C42");
      const texts: string[] = [];
      assert.equal(await source.scanVisible(branch, (event: { payload: { text: string } }) => texts.push(event.payload.text)), "ready");
      assert.deepEqual(texts, ["hello"]);
    } finally { source[Symbol.dispose](); }
  });
});

test("bad timestamps and missing or incomplete archives are reported by ID without losing healthy windows", t => {
  const { agent, dbPath, run } = fixture(t);
  const { db } = agent();
  seedWindow(db, "a");
  seedWindow(db, "bad", "cli", event("user", "bad", { timestamp: "oops" }));
  seedWindow(db, "bad-window");
  seedWindow(db, "z");
  db.exec(`UPDATE session_windows SET updated_at=9223372036854775807 WHERE session_id='bad-window';
    INSERT INTO session_windows VALUES ('cold','agent:main:cli',NULL,1,2), ('missing','agent:main:cli',NULL,1,2);
    INSERT INTO session_transcript_cold_archives VALUES ('missing','file','missing.jsonl.zst',NULL)`);
  db.prepare("INSERT INTO session_transcript_cold_archives VALUES ('cold','sqlite',NULL,?)")
    .run(compress(JSON.stringify({ kind: "header", sessionId: "cold" })));
  db.close();
  const result = run("--config-mode", "off", "--apply");
  assert.equal(result.code, 0, JSON.stringify(result.checks));
  assert.equal(result.sessionMigration.skipped, 4);
  const { skipped, imported } = result.applied.sessions;
  assert.equal(imported, 2);
  assert.deepEqual(skipped, result.sessionMigration.skippedSessions);
  assert.deepEqual(skipped.map((s: { id: string }) => s.id), ["bad", "bad-window", "cold", "missing"]);
  assert.match(skipped[0].reason, /bad: Invalid transcript timestamp/);
  assert.match(skipped[1].reason, /bad-window: Invalid transcript timestamp/);
  assert.match(skipped[2].reason, /cold: Incomplete cold archive/);
  assert.match(skipped[3].reason, /missing: .*ENOENT/);
  const reader = openOodaTranscriptReader({ dbPath });
  try {
    assert.deepEqual(reader.listSessions().map(s => s.sessionId).sort(), ["openclaw:a", "openclaw:z"]);
  } finally { reader.close(); }
});

test("agent selection prefers marked default then first roster entry before defaultAgentId", () => {
  const select = (agents: object) => path.basename(agentDirectory("/source", { agents }));
  const list = [{ id: "Sales" }, { id: "support" }];
  assert.equal(select({ list, defaultAgentId: "other" }), "sales");
  assert.equal(select({ entries: { sales: {}, support: {} } }), "sales");
  assert.equal(select({ list: [...list, { id: "third", default: true }] }), "third");
  assert.equal(select({ defaultAgentId: "other" }), "other");
  assert.equal(select({}), "main");
});

test("Slack HTTP resolver retries after 429, verifies public channels and defaults unknown C IDs to group", async () => {
  const calls: string[] = [];
  const times: number[] = [];
  const types = await resolveSlackChannels(new Set(["C1", "C2", "C3"]), {
    token: "test", requestTimeoutMs: 0, totalTimeoutMs: 0,
    fetch: async (url, init) => {
      const id = new URL(String(url)).searchParams.get("channel")!;
      calls.push(id);
      times.push(performance.now());
      assert.equal(new Headers(init?.headers).get("Authorization"), "Bearer test");
      if (calls.length === 1) return new Response(null, { status: 429, headers: { "Retry-After": "0.05" } });
      if (id === "C2") return Response.json({ ok: false, error: "channel_not_found" });
      return Response.json({ ok: true, channel: { id, is_private: id === "C3" } });
    },
  });
  assert.deepEqual(calls, ["C1", "C1", "C2", "C3"]);
  assert.ok(times[1] - times[0] >= 45);
  assert.deepEqual([...types], [["C1", "channel"], ["C3", "group"]]);
  const noToken = await resolveSlackChannels(new Set(["C2"]), { token: "" });
  for (const resolved of [types, noToken, undefined]) {
    assert.equal(audience({ id: "x", key: "slack:channel:c2", conversation: {}, messages: [], cold: false, window: {} }, resolved).chatType, "group");
  }
});

test("Slack request timeout lets the next channel proceed and total timeout interrupts Retry-After", async () => {
  let attempts = 0;
  const ids = new Set(["C1", "C2"]);
  const types = await resolveSlackChannels(ids, {
    token: "test", requestTimeoutMs: 15, totalTimeoutMs: 0,
    fetch: async (_, init) => {
      if (++attempts === 1) return new Promise<Response>((_, reject) => {
        init!.signal!.addEventListener("abort", () => reject(init!.signal!.reason), { once: true });
      });
      return Response.json({ ok: true, channel: { id: "C2", is_private: false } });
    },
  });
  assert.deepEqual([...types], [["C2", "channel"]]);
  attempts = 0;
  const limited = await resolveSlackChannels(ids, {
    token: "test", requestTimeoutMs: 0, totalTimeoutMs: 15,
    fetch: async () => {
      attempts++;
      return new Response(null, { status: 429, headers: { "Retry-After": "1" } });
    },
  });
  assert.equal(attempts, 1);
  assert.equal(limited.size, 0);
});

test("a failed profile copy leaves its config absent while a successful sibling is persisted", t => {
  const { root, source, config, run } = fixture(t, {
    browser: { profiles: { broken: { cdpPort: 19880 }, good: { cdpPort: 19881 } } },
  }, { profiles: { good: { userDataDir: "~/good" } } });
  for (const name of ["broken", "good"]) {
    const dir = path.join(source, "browser", name, "user-data");
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(path.join(dir, "Local State"), name);
  }
  // A dangling parent symlink passes discovery but prevents creating the staging directory, even as root.
  fs.mkdirSync(path.join(root, ".ooda"));
  fs.symlinkSync("nonexistent", path.join(root, ".ooda", "chrome-profiles"));
  const result = run("--apply");
  assert.equal(result.code, 4);
  assert.equal(result.applied.failed.length, 1, JSON.stringify(result.applied.failed));
  assert.equal(result.applied.failed[0].id, "browser:broken");
  assert.doesNotMatch(JSON.stringify(result.configMigration.changes), /broken/);
  assert.deepEqual(JSON.parse(fs.readFileSync(config, "utf8")).plugins[0].config.profiles,
    { good: { cdpPort: 19881, userDataDir: "~/good" } });
  assert.equal(fs.readFileSync(path.join(root, "good", "Local State"), "utf8"), "good");
});

test("live snapshots retry a concurrent write, stay in OODA state and clean up on success and failure", t => {
  const { agent, source, state } = fixture(t);
  const { db, file } = agent();
  t.after(() => db.close());
  fs.mkdirSync(state);
  const copy = fs.copyFileSync;
  const copies: string[] = [];
  t.mock.method(fs, "copyFileSync", (src: string, dest: string, mode: number) => {
    copy(src, dest, mode);
    copies.push(dest);
    if (copies.length === 1) seedWindow(db, "late");
  });
  const count = inspectOpenClawDb(source, file, state, snapshot => snapshot.prepare("SELECT count(*) n FROM session_windows").get()?.n);
  assert.equal(count, 1);
  assert.equal(copies.length, 4);
  assert.ok(copies.every(dest => path.dirname(path.dirname(dest)) === state));
  assert.deepEqual(fs.readdirSync(state), []);
  assert.throws(() => inspectOpenClawDb(source, file, state, () => { throw new Error("read failed"); }), /read failed/);
  assert.deepEqual(fs.readdirSync(state), []);
});

test("a partial write rolls back only its session and a changed window cannot bypass preflight", async t => {
  const { source, agent, dbPath } = fixture(t);
  const { db } = agent();
  t.after(() => db.close());
  for (const id of ["a", "changed", "partial", "z"]) seedWindow(db, id);
  const state = new StateDb(dbPath);
  const release = state.acquireDaemonLock();
  try {
    const plan = await planSessions(source, undefined, dbPath, { offline: true });
    db.prepare("UPDATE transcript_events SET event_json=? WHERE session_id='changed'").run(assistant);
    const raw = new DatabaseSync(dbPath);
    try {
      raw.exec(`CREATE TRIGGER reject_partial BEFORE INSERT ON events WHEN NEW.session_id='openclaw:partial'
        BEGIN SELECT RAISE(ABORT, 'invalid event'); END`);
      const result = plan.apply!(false);
      assert.equal(result.imported, 2);
      assert.deepEqual(result.skipped?.map(s => s.id), ["changed", "partial"]);
      assert.match(result.skipped![0].reason, /changed during migration/);
      assert.match(result.skipped![1].reason, /invalid event/);
      assert.equal(state.getSessionById("openclaw:partial"), null);
      assert.equal(state.getConversation("openclaw:conv:partial"), null);
      assert.equal(state.getSessionById("openclaw:changed"), null);
      assert.deepEqual(raw.prepare("PRAGMA foreign_key_check").all(), []);
    } finally { raw.close(); }
  } finally { release(); state.close(); }
});
