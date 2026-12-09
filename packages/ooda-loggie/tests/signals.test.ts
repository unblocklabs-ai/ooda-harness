import assert from "node:assert/strict";
import test from "node:test";
import type { OodaHost, SignalInput } from "@unblocklabs/ooda-sdk";
import type { LoggieClient } from "../src/auth.ts";
import { emitLoggieSignal } from "../src/signals.ts";
import type { LoggieEvent } from "../src/socket.ts";

const client = { baseUrl: "https://loggie.test", accountId: "acct", credentialId: "cred", headers: { authorization: "Bearer sk-loggie-SECRET" } } as LoggieClient;
const transcript = (tenantId?: string): LoggieEvent => ({
  type: "meeting.transcript.ready", eventId: "evt-1", cursor: "1", meetingId: "m-1", ...(tenantId && { tenantId }),
  occurredAt: "2026-12-01T10:00:00Z",
  payload: { title: "Standup", transcript: { text: "secret roadmap discussion" }, note: "Bearer sk-loggie-SECRET" },
});

function host(fail = false) {
  const emitted: SignalInput[] = [];
  const warnings: string[] = [];
  const value = {
    logger: { warn: (msg: string) => warnings.push(msg) },
    signals: { emit: async (input: SignalInput) => { if (fail) throw new Error("bus down"); emitted.push(input); return {} as never; } },
  } as unknown as Pick<OodaHost, "signals" | "logger">;
  return { value, emitted, warnings };
}

test("meeting.transcript_ready is pointer-first and tenant-scoped; other events become loggie.event", async () => {
  const h = host();
  await emitLoggieSignal(h.value, client, transcript("tenant-a"));
  await emitLoggieSignal(h.value, client, transcript("tenant-b"));
  await emitLoggieSignal(h.value, client, transcript());
  const [a, b, none] = h.emitted;
  assert.equal(a!.kind, "meeting.transcript_ready");
  assert.equal(a!.key, "meeting:m-1");
  assert.match(a!.dedupeKey!, /:tenant-a:meeting:m-1:transcript:evt-1$/);
  assert.notEqual(a!.dedupeKey, b!.dedupeKey, "two tenants never collide");
  assert.doesNotMatch(none!.dedupeKey!, /tenant/);
  assert.deepEqual(a!.payload, { eventType: "meeting.transcript.ready", tenantId: "tenant-a", meetingId: "m-1", title: "Standup" });
  assert.deepEqual([a!.audience, a!.pointer, a!.ts], [{ scope: "owner" }, { medium: "loggie", ref: "m-1" }, Date.parse("2026-12-01T10:00:00Z")]);
  assert.doesNotMatch(JSON.stringify(h.emitted), /secret roadmap|sk-loggie-SECRET/, "no transcript body or credential");

  await emitLoggieSignal(h.value, client, { type: "meeting.started", eventId: "evt-2", cursor: "2", aggregateId: "agg-9", payload: {} });
  assert.deepEqual([h.emitted[3]!.kind, h.emitted[3]!.key], ["loggie.event", "event:agg-9"]);
});

test("a host without signals, or a failing bus, is a graceful no-op", async () => {
  await emitLoggieSignal({ logger: { warn() { throw new Error("unexpected"); } } } as unknown as Pick<OodaHost, "signals" | "logger">, client, transcript());
  const failing = host(true);
  await emitLoggieSignal(failing.value, client, transcript());
  assert.deepEqual(failing.warnings, ["Loggie signal emit failed"]);
});
