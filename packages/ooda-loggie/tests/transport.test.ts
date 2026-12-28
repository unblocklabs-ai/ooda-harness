import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { createServer, type RequestListener } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { WebSocketServer, type WebSocket } from "ws";
import type { DispatchAcceptedTurnInput, IngestCommitReceipt, IngestMessageInput, OodaLogger, PendingIngressDispatch, SignalInput } from "@unblocklabs/ooda-sdk";
import { resolveAuth } from "../src/auth.ts";
import { parseConfig } from "../src/config.ts";
import { loadCursor } from "../src/cursor-store.ts";
import { ingestMeeting } from "../src/meetings.ts";
import { LoggieSocket } from "../src/socket.ts";

const TOKEN = "test-meetings-key";
const logger = (warn: OodaLogger["warn"] = () => {}) => ({ debug() {}, info() {}, error() {}, warn });
const send = (ws: WebSocket, event: unknown) => ws.send(JSON.stringify(event));

async function eventually<T>(check: () => T | Promise<T>): Promise<NonNullable<T>> {
  const end = Date.now() + 2_000;
  while (Date.now() < end) {
    const value = await check();
    if (value) return value;
    await delay(5);
  }
  assert.fail("Expected condition was not observed");
}

async function fixture(t: TestContext, onRequest: RequestListener) {
  const home = await mkdtemp(join(tmpdir(), "ooda-loggie-transport-"));
  const http = createServer(onRequest);
  const wss = new WebSocketServer({ server: http, path: "/api/events/socket" });
  await new Promise<void>(resolve => http.listen(0, "127.0.0.1", resolve));
  const address = http.address();
  assert(address && typeof address !== "string");
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const monitors: { controller: AbortController; done: Promise<void> }[] = [];
  t.after(async () => {
    for (const { controller } of monitors) controller.abort();
    await Promise.all(monitors.map(({ done }) => done));
    for (const ws of wss.clients) ws.terminate();
    await new Promise<void>(resolve => wss.close(() => http.close(() => resolve())));
    await rm(home, { recursive: true, force: true });
  });
  return {
    home, baseUrl, wss,
    async configure(overrides: Record<string, unknown> = {}) {
      const config = parseConfig({ token: TOKEN, baseUrl, reconnectMinMs: 10, reconnectMaxMs: 40, ...overrides }, home);
      const client = await resolveAuth(config, { home, env: {} });
      return { config, client };
    },
    run(socket: LoggieSocket) {
      const controller = new AbortController();
      const done = socket.run(controller.signal);
      monitors.push({ controller, done });
      return async () => { controller.abort(); await done; };
    },
  };
}

function core(dispatch: (call: DispatchAcceptedTurnInput) => Promise<void>) {
  const commits: IngestMessageInput[] = [];
  const turns: DispatchAcceptedTurnInput[] = [];
  const receipts = new Map<string, PendingIngressDispatch>();
  const queued = new Map<string, PendingIngressDispatch>();
  const host = {
    logger: logger(),
    commitIngress(input: IngestMessageInput): IngestCommitReceipt {
      const seen = receipts.get(input.eventKey);
      if (seen) return { ...seen, accepted: false };
      commits.push(input);
      const eventId = `ingress-${commits.length}`;
      const entry: PendingIngressDispatch = {
        eventId, sessionId: input.sessionKey, sessionKey: input.sessionKey, conversationId: input.sessionKey,
        seq: commits.length, occurredAt: input.occurredAt ?? 0, prompt: input.prompt,
        principal: input.principal, recoveryMeta: input.recoveryMeta,
      };
      queued.set(eventId, entry);
      receipts.set(input.eventKey, entry);
      return { ...entry, accepted: true };
    },
    listPendingIngress: () => [...queued.values()],
    async dispatchTurn(input: DispatchAcceptedTurnInput) {
      turns.push(input);
      await dispatch(input);
      if (input.ingressEventId) queued.delete(input.ingressEventId);
      return { runId: "run", sessionId: input.sessionId, runner: "fake", model: "fixture", durationMs: 0, text: "" };
    },
  };
  return { host, commits, turns };
}

function meeting(cursor: string, detailPath: string, eventId = `event-${cursor}`) {
  return {
    type: "meeting.transcript.ready", cursor, createdAt: "2026-12-07T16:00:00Z",
    payload: { eventId, workspaceId: "workspace", meetingScheduleId: "schedule", meetingId: "meeting", title: "Fallback", detailPath },
  };
}

test("latest bootstrapping, transcript replay, push delivery and same-origin detail checks use the real wire protocol", { timeout: 5_000 }, async t => {
  const requests: Array<{ path?: string; auth?: string }> = [];
  let foreignRequests = 0;
  const foreign = await fixture(t, (_req, res) => { foreignRequests++; res.end("foreign"); });
  const server = await fixture(t, (req, res) => {
    requests.push({ path: req.url, auth: req.headers.authorization });
    if (req.url === "/api/events?cursor=latest") {
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ cursor: "43", events: [meeting("43", "/structured")], hasMore: false }));
    } else if (req.url === "/structured") {
      res.setHeader("content-type", "application/json; charset=utf-8");
      res.end(JSON.stringify({
        title: "Plan", startTime: "2026-12-07T14:00:00Z", attendees: [{ email: "sam@example.com" }],
        transcript: { participants: [{ name: "Ada Lovelace" }], summary: "Decisions", outline: [["Rollout", ["Pilot first"]]], text: "Ada Lovelace: Verbatim speech\nwith a second line" },
      }));
    } else {
      res.setHeader("content-type", "text/plain");
      res.end("Plain text transcript");
    }
  });
  const { config, client } = await server.configure({ meetings: { maxDetailBytes: 0 } });
  const turn = Promise.withResolvers<void>();
  const { host, commits, turns } = core(async () => { await turn.promise; });
  const sent = Promise.withResolvers<string | null>();
  const resume = Promise.withResolvers<unknown>();
  const approval = Promise.withResolvers<{ payload: unknown; id?: string }>();
  let live: WebSocket | undefined;
  server.wss.on("connection", (ws, req) => {
    live = ws;
    assert.equal(req.headers.authorization, `Bearer ${TOKEN}`);
    sent.resolve(new URL(req.url ?? "", server.baseUrl).searchParams.get("cursor"));
    send(ws, { type: "hello" });
    send(ws, { type: "ack" });
    send(ws, meeting("43", "/structured"));
    send(ws, meeting("43", "/duplicate"));
    send(ws, meeting("41", "/regression"));
    ws.on("message", bytes => {
      const message = JSON.parse(bytes.toString());
      if (message.type === "ping") send(ws, { type: "pong" });
      if (message.type !== "resume") return;
      resume.resolve(message);
      send(ws, { type: "event", event: meeting("45", "/text") });
      send(ws, meeting("46", `${foreign.baseUrl}/never`));
    });
  });
  server.run(new LoggieSocket(config, client, logger(), (event, signal) => ingestMeeting(event, config, client, host, signal),
    (payload, id) => approval.resolve({ payload, id })));
  // An assertion failure must not strand the held runner at teardown.
  try {
    assert.equal(await sent.promise, "42");
    await eventually(() => turns.length === 1);
    assert.equal(await loadCursor(config, client), "42");
    assert(live);
    send(live, { type: "control.action_approval.resolved", cursor: "44", aggregateId: "approval-1", payload: { status: "APPROVED" } });
    send(live, { type: "loggie.events.more_available", cursor: "44" });
    assert.deepEqual(await approval.promise, { payload: { status: "APPROVED" }, id: "approval-1" });
    assert.equal(await loadCursor(config, client), "42");
    turn.resolve();
    assert.deepEqual(await resume.promise, { type: "resume", cursor: "44" });
    await eventually(async () => (await loadCursor(config, client)) === "46");
    assert.equal(commits.length, 2);
    assert.equal(turns.length, 2);
    assert.deepEqual(requests, ["/api/events?cursor=latest", "/structured", "/text"].map(path => ({ path, auth: `Bearer ${TOKEN}` })));
    assert.equal(foreignRequests, 0);
    assert.match(commits[0]!.sessionKey, /^loggie:.+:meeting:meeting$/);
    assert.match(commits[0]!.eventKey, /^loggie:.+:transcript:event-43$/);
    assert.equal(commits[0]?.title, "Plan");
    assert.equal(commits[0]?.occurredAt, Date.parse("2026-12-07T16:00:00Z"));
    assert.deepEqual(commits[0]?.principal, {
      medium: "loggie", accountId: "default", userId: "loggie", userName: "Loggie Meetings", chatType: "internal",
      senderVerified: false, messageId: "event-43", channelId: "meeting",
    });
    assert.match(commits[0]!.prompt, /2026-12-07T14:00:00Z[\s\S]*Ada Lovelace[\s\S]*sam@example.com[\s\S]*Decisions[\s\S]*Pilot first[\s\S]*Verbatim speech\n> with a second line/);
    assert.match(commits[1]!.prompt, /Plain text transcript/);
    assert.equal(turns[0]?.ingressEventId, "ingress-1");
    assert.equal(turns[0]?.lane, "user");
    assert.equal(turns[0]?.contextStrategy, "situated");
    assert.equal((await stat(config.cursorFile)).mode & 0o777, 0o600);
  } finally { turn.resolve(); }
});

test("OpenClaw migration ignores in-flight positions and a dispatch failure replays the original queued ingress on restart", { timeout: 5_000 }, async t => {
  const imported = "9007199254740993";
  const next = "9007199254740994";
  const cursors: (string | null)[] = [];
  let detailRequests = 0;
  const server = await fixture(t, (_req, res) => {
    detailRequests++;
    if (detailRequests > 1) { res.statusCode = 503; res.end(); }
    else res.end("Original transcript");
  });
  const migrationFile = join(server.home, "openclaw-cursors.json");
  await writeFile(migrationFile, JSON.stringify({
    "default:target": { accountId: "default", agentProfileId: "target", lastCursor: imported, inFlightCursor: next },
    "default:other": { accountId: "default", agentProfileId: "other", lastCursor: "1" },
  }));
  const { config, client } = await server.configure({
    importOpenClawCursorFile: migrationFile, profileId: "target", reconnectMinMs: 1_000, reconnectMaxMs: 1_000,
    meetings: { lane: "api", contextStrategy: "append" },
  });
  const { host, turns, commits } = core(async () => {
    if (turns.length === 1) throw new Error("A failed host dispatch must not be acknowledged");
  });
  server.wss.on("connection", (ws, req) => {
    cursors.push(new URL(req.url ?? "", server.baseUrl).searchParams.get("cursor"));
    send(ws, meeting(next, "/detail"));
  });
  const failure = Promise.withResolvers<void>();
  const makeMonitor = () => new LoggieSocket(config, client, logger(message => {
    if (message.includes("handling failed")) failure.resolve();
  }), (event, signal) => ingestMeeting(event, config, client, host, signal), () => {});
  const stop = server.run(makeMonitor());
  await failure.promise;
  await stop();
  assert.equal(await loadCursor(config, client), imported);
  server.run(makeMonitor());
  await eventually(async () => (await loadCursor(config, client)) === next);
  assert.deepEqual(cursors, [imported, imported]);
  assert.equal(detailRequests, 1);
  assert.equal(commits.length, 1);
  assert.equal(turns.length, 2);
  assert.equal(turns[1]?.ingressEventId, turns[0]?.ingressEventId);
  assert.equal(turns[1]?.prompt, turns[0]?.prompt);
  assert.equal(turns[1]?.lane, "api");
  assert.equal(turns[1]?.contextStrategy, "append");
});

test("stale sockets reconnect; a detail redirect is skipped without forwarding auth", { timeout: 5_000 }, async t => {
  let foreignRequests = 0;
  let attempts = 0;
  let pings = 0;
  let detailRequests = 0;
  const foreign = await fixture(t, (_req, res) => { foreignRequests++; res.end(); });
  const server = await fixture(t, (req, res) => {
    assert.equal(req.url, "/redirect");
    detailRequests++;
    res.writeHead(302, { location: `${foreign.baseUrl}/never` }).end();
  });
  const { config, client } = await server.configure({ initialCursor: "423", heartbeatIntervalMs: 10, heartbeatTimeoutMs: 80 });
  const other = await server.configure({ initialCursor: "7", accountId: "other" });
  const { host, commits } = core(async () => {});
  const warnings: string[] = [];
  server.wss.on("connection", (ws, req) => {
    assert.equal(new URL(req.url ?? "", server.baseUrl).searchParams.get("cursor"), "423");
    attempts++;
    if (attempts === 2) send(ws, meeting("424", "/redirect"));
    ws.on("message", data => { if (JSON.parse(data.toString()).type === "ping") pings++; });
  });
  const stop = server.run(new LoggieSocket(config, client, logger(message => warnings.push(message)),
    (event, signal) => ingestMeeting(event, config, client, host, signal), () => {}));
  await eventually(async () => await loadCursor(config, client) === "424");
  await stop();
  assert(pings > 0);
  assert(warnings.some(warning => warning.includes("heartbeat timed out")));
  assert(warnings.every(warning => !warning.includes(TOKEN)));
  assert.equal(attempts, 2);
  assert.equal(detailRequests, 1);
  assert.equal(commits.length, 0);
  assert.equal(foreignRequests, 0);
  assert.equal(await loadCursor(other.config, other.client), undefined);
});

test("terminal meeting failures advance the cursor; transient responses replay before the next event", { timeout: 5_000 }, async t => {
  const calls: string[] = [];
  const warnings: string[] = [];
  let retry = 0;
  const server = await fixture(t, (req, res) => {
    const path = req.url!;
    calls.push(path);
    switch (path) {
      case "/invalid": res.setHeader("content-type", "application/json").end("{"); break;
      case "/gone": res.writeHead(410).end(); break;
      case "/retry":
        if (retry < 3) { res.writeHead([408, 429, 503][retry++]).end(); break; }
        res.end("Recovered"); break;
      default: res.end("Detail");
    }
  });
  const { config, client } = await server.configure({ initialCursor: "0" });
  const { host, commits } = core(async () => {});
  const commit = host.commitIngress;
  host.logger = logger(message => warnings.push(message));
  host.commitIngress = input => {
    if (input.principal.messageId === "event-3") throw new Error("Turn denied by permissions.deny");
    if (input.principal.messageId === "event-4") return { accepted: false, sessionId: "", conversationId: "" };
    return commit(input);
  };
  const cursors: string[] = [];
  const events = [
    meeting("1", "/gone"), meeting("2", "/invalid"), meeting("3", "/denied"), meeting("4", "/rejected"),
    meeting("5", "/retry"), meeting("6", "/next"),
  ];
  server.wss.on("connection", (ws, req) => {
    const since = new URL(req.url!, server.baseUrl).searchParams.get("cursor")!;
    cursors.push(since);
    for (const event of events.slice(Number(since))) send(ws, event);
  });
  server.run(new LoggieSocket(config, client, logger(), (event, signal) => ingestMeeting(event, config, client, host, signal), () => {}));
  await eventually(async () => await loadCursor(config, client) === "6");
  assert.deepEqual(cursors, ["0", "4", "4", "4"]);
  assert.deepEqual(calls, ["/gone", "/invalid", "/denied", "/rejected", "/retry", "/retry", "/retry", "/retry", "/next"]);
  assert.deepEqual(commits.map(entry => entry.principal.messageId), ["event-5", "event-6"]);
  for (const [cursor, reason] of [[1, "410"], [2, "JSON"], [3, "permissions.deny"], [4, "rejected"]]) {
    assert(warnings.some(message => message.includes(`event-${cursor}`) && message.includes(`cursor=${cursor}`) && message.includes(String(reason))));
  }
});

test("tenant changes isolate both session and event keys even with identical meeting IDs", async t => {
  const server = await fixture(t, (_req, res) => { res.end("Transcript"); });
  const { host, commits } = core(async () => {});
  const event = { ...meeting("1", "/detail"), eventId: "same-event", meetingId: "same-meeting" };
  for (const [accountId, profileId] of [["a", "p"], ["b", "p"], ["a", "q"]]) {
    const { config, client } = await server.configure({ accountId, profileId, meetings: { senderVerified: true } });
    await ingestMeeting(event, config, client, host, t.signal);
  }
  assert.equal(new Set(commits.map(entry => entry.sessionKey)).size, 3);
  assert.equal(new Set(commits.map(entry => entry.eventKey)).size, 3);
  assert(commits.every(entry => entry.principal.senderVerified === true));
});

test("JSON byte limits emit an oversized-meeting notice and signal instead of silently dropping, while zero permits full download", async t => {
  const server = await fixture(t, (_req, res) => {
    res.setHeader("content-type", "application/json");
    res.write('{"title":"');
    res.end('a long title","transcript":{"text":"Full body"}}');
  });
  const { host, commits, turns } = core(async () => {});
  const signals: SignalInput[] = [];
  const warnings: string[] = [];
  const hostWithSignals = {
    ...host,
    logger: logger(message => warnings.push(message)),
    signals: { emit: async (input: SignalInput) => { signals.push(input); return {} as never; } },
  };
  {
    const { config, client } = await server.configure({ maxResponseBytes: 12, meetings: { maxDetailBytes: 0 } });
    const event = { ...meeting("1", "/detail"), eventId: "size-over", meetingId: "meeting-oversized" };
    await ingestMeeting(event, config, client, hostWithSignals as never, t.signal);
    assert.equal(commits.length, 1);
    assert.equal(turns.length, 1);
    assert.match(commits[0]!.prompt, /exceeded the configured size limit/i);
    assert.match(commits[0]!.prompt, /Meeting ID: meeting-oversized/);
    assert.match(commits[0]!.prompt, /exceeds the configured size limit/i);
    const oversizedSignal = signals.find(s => s.kind === "meeting.transcript_oversized");
    assert.ok(oversizedSignal, "expected meeting.transcript_oversized signal");
    assert.equal(oversizedSignal.payload?.meetingId, "meeting-oversized");
    assert.match(String(oversizedSignal.payload?.error), /exceeds the configured size limit/i);
    assert.ok(warnings.some(w => w.includes("meeting-oversized")));
  }
  {
    const { config, client } = await server.configure({ maxResponseBytes: 0, meetings: { maxDetailBytes: 0 } });
    const event = { ...meeting("2", "/detail"), eventId: "size-ok", meetingId: "meeting-ok" };
    await ingestMeeting(event, config, client, hostWithSignals as never, t.signal);
    assert.equal(commits.length, 2);
    assert.match(commits[1]!.prompt, /Full body/);
    assert.doesNotMatch(commits[1]!.prompt, /exceeded the configured size limit/i);
  }
});

test("oversized raw meeting transcripts spill to 0600 files with summary/notes/excerpt while transcriptSpillChars: 0 inlines", async t => {
  const longBody = `OPENING_LINE ${"word ".repeat(3_500)}CLOSING_LINE`;
  assert.ok(longBody.length > 15_000);
  const server = await fixture(t, (_req, res) => {
    res.setHeader("content-type", "application/json");
    res.end(JSON.stringify({
      title: "Two Hour All Hands",
      transcript: {
        summary: "Key quarterly targets agreed.",
        outline: [["Action Items", ["Ship v0.28"]]],
        text: longBody,
      },
    }));
  });

  // Default transcriptSpillChars (12_000) spills to disk with 0600 permissions.
  {
    const { host, commits } = core(async () => {});
    const { config, client } = await server.configure();
    assert.equal(config.meetings.transcriptSpillChars, 12_000);
    const stateDir = join(server.home, "state-dir");
    const event = { ...meeting("10", "/long"), eventId: "evt-spill", meetingId: "mtg-spill" };
    await ingestMeeting(event, config, client, { ...host, stateDir }, t.signal);
    assert.equal(commits.length, 1);
    const prompt = commits[0]!.prompt;
    assert.match(prompt, /Key quarterly targets agreed\./);
    assert.match(prompt, /Ship v0\.28/);
    assert.match(prompt, /spilled to disk/);
    assert.match(prompt, /OPENING_LINE/);
    assert.match(prompt, /CLOSING_LINE/);
    assert.ok(prompt.length < 4_000, `expected concise prompt, got ${prompt.length} chars`);
    const pathMatch = /Full transcript path: (.+)/.exec(prompt);
    assert.ok(pathMatch?.[1], `missing spill path in:\n${prompt}`);
    const spillPath = pathMatch[1].trim();
    assert.ok(spillPath.startsWith(join(stateDir, "meeting-transcripts")));
    assert.equal((await stat(spillPath)).mode & 0o777, 0o600);
    assert.equal(await readFile(spillPath, "utf8"), longBody);
  }

  // transcriptSpillChars: 0 disables spilling and inlines verbatim.
  {
    const { host, commits } = core(async () => {});
    const { config, client } = await server.configure({ meetings: { transcriptSpillChars: 0 } });
    const event = { ...meeting("11", "/long"), eventId: "evt-inline", meetingId: "mtg-inline" };
    await ingestMeeting(event, config, client, host, t.signal);
    assert.equal(commits.length, 1);
    assert.doesNotMatch(commits[0]!.prompt, /spilled to disk/);
    assert.ok(commits[0]!.prompt.includes(longBody));
  }
});

test("large socket byte limits and replay pages larger than the queue still allow durable progress", { timeout: 5_000 }, async t => {
  const server = await fixture(t, (_req, res) => { res.writeHead(404).end(); });
  // ws would otherwise coerce this to 1 byte and reject every JSON message.
  const { config, client } = await server.configure({ initialCursor: "20", maxPendingMessages: 1, maxSocketPayloadBytes: 2 ** 32 + 1 });
  const handled: string[] = [];
  server.wss.on("connection", (ws, req) => {
    const since = Number(new URL(req.url ?? "", server.baseUrl).searchParams.get("cursor"));
    req.socket.cork();
    try {
      for (let cursor = since + 1; cursor <= 23; cursor++) {
        send(ws, { type: "test.event", cursor: String(cursor), payload: {} });
      }
    } finally { req.socket.uncork(); }
  });
  server.run(new LoggieSocket(config, client, logger(), async event => { handled.push(event.cursor); }, () => {}));
  await eventually(async () => (await loadCursor(config, client)) === "23");
  assert.deepEqual(handled, ["21", "22", "23"]);
});

test("reconnect diagnostics coalesce close warnings, omit remote text and recover on durable progress", { timeout: 5000 }, async t => {
  const server = await fixture(t, (_, res) => res.end());
  const { config, client } = await server.configure({ initialCursor: "17", reconnectWarnEveryAttempts: 3 });
  const warnings: Record<string, unknown>[] = [], recoveries: Record<string, unknown>[] = [];
  const cursors: string[] = [];
  t.mock.method(Math, "random", () => 0.5);
  server.wss.on("connection", (ws, req) => {
    cursors.push(new URL(req.url!, server.baseUrl).searchParams.get("cursor")!);
    send(ws, { type: "hello" });
    if (cursors.length <= 4) ws.close(1012, TOKEN);
    else send(ws, { type: "fixture", cursor: "18" });
  });
  const stop = server.run(new LoggieSocket(config, client, {
    ...logger((message, meta) => warnings.push({ message, ...meta })),
    info: (message, meta) => recoveries.push({ message, ...meta }),
  }, async () => {}, () => {}));
  await eventually(() => recoveries.length > 0);
  assert.equal(await loadCursor(config, client), "18");
  await stop();
  assert.deepEqual(cursors, Array(5).fill("17"));
  assert.deepEqual(warnings.map(w => w.attempts), [1, 3]);
  const [log] = warnings;
  assert.equal(log.closeCode, 1012);
  assert.equal(log.reconnectDelayMs, 15);
  assert.equal(new Date(String(log.ts)).toISOString(), log.ts);
  assert.ok(typeof log.uptimeMs === "number" && log.uptimeMs >= 0);
  assert.ok(typeof log.lastReceiveAgeMs === "number" && log.lastReceiveAgeMs >= 0);
  assert.equal(recoveries.length, 1);
  assert.equal(recoveries[0].attempts, 4);
  assert.ok(!JSON.stringify([warnings, recoveries]).includes(TOKEN));
});

test("a rejected WebSocket upgrade reports the HTTP status without credentials", async t => {
  const server = await fixture(t, (_, res) => res.end());
  server.wss.shouldHandle = () => false;
  const { config, client } = await server.configure({ initialCursor: "0" });
  const warnings: Record<string, unknown>[] = [];
  const stop = server.run(new LoggieSocket(config, client, logger((message, meta) => warnings.push({ message, ...meta })),
    async () => {}, () => {}));
  const first = await eventually(() => warnings[0]);
  await stop();
  assert.equal(first.status, 400);
  assert.equal(first.error, "HTTP");
  assert.equal(first.uptimeMs, 0);
  assert.equal(first.lastReceiveAgeMs, null);
  assert.ok(!JSON.stringify(warnings).includes(TOKEN));
});
