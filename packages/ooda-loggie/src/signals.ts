import type { OodaHost } from "@unblocklabs/ooda-sdk";
import type { LoggieClient } from "./auth.ts";
import { cursorScope } from "./cursor-store.ts";
import { credentialValue, redactText } from "./redact.ts";
import type { LoggieEvent } from "./socket.ts";
import { sha256, string } from "./state.ts";

/**
 * Pointer-first Loggie signals (never transcript bodies): `meeting.transcript_ready` for a ready transcript, else
 * `loggie.event`. Dedupe keys are scoped to this Loggie account and, when present, the tenant, so two tenants never
 * collide. A host without `host.signals`, or a failed emit, is a logged no-op.
 */
export async function emitLoggieSignal(host: Pick<OodaHost, "signals" | "logger">, client: LoggieClient, event: LoggieEvent): Promise<void> {
  if (!host.signals) return;
  try {
    const clean = (value: string) => redactText(value, credentialValue(client.headers));
    const meetingId = event.type === "meeting.transcript.ready" ? event.meetingId ?? event.meetingScheduleId : undefined;
    const tenantId = event.tenantId ?? event.workspaceId;
    const scope = [sha256(cursorScope(client)).slice(0, 16), ...(tenantId ? [clean(tenantId)] : [])].join(":");
    const ref = clean(meetingId ?? event.aggregateId ?? event.eventId);
    const title = string(event.payload.title);
    await host.signals.emit({
      source: "ooda-loggie", kind: meetingId ? "meeting.transcript_ready" : "loggie.event", key: meetingId ? `meeting:${ref}` : `event:${ref}`,
      dedupeKey: `${scope}:${meetingId ? `meeting:${ref}:transcript` : "event"}:${clean(event.eventId)}`,
      audience: { scope: "owner" }, pointer: { medium: "loggie", ref },
      payload: { eventType: clean(event.type), ...(tenantId && { tenantId: clean(tenantId) }), ...(meetingId && { meetingId: ref }),
        ...(title && { title: clean(title) }) },
      ...(event.occurredAt && Number.isFinite(Date.parse(event.occurredAt)) && { ts: Date.parse(event.occurredAt) }),
    });
  } catch {
    host.logger.warn("Loggie signal emit failed");
  }
}

export async function emitOversizedMeetingSignal(
  host: Pick<OodaHost, "signals" | "logger">,
  client: LoggieClient,
  event: LoggieEvent,
  meetingId: string,
  errorDetail: string,
  maxDetailBytes: number,
): Promise<void> {
  if (!host.signals) return;
  try {
    const clean = (value: string) => redactText(value, credentialValue(client.headers));
    const tenantId = event.tenantId ?? event.workspaceId;
    const scope = [sha256(cursorScope(client)).slice(0, 16), ...(tenantId ? [clean(tenantId)] : [])].join(":");
    const ref = clean(meetingId);
    const title = string(event.payload.title);
    const cleanError = clean(errorDetail);
    await host.signals.emit({
      source: "ooda-loggie",
      kind: "meeting.transcript_oversized",
      key: `meeting:${ref}`,
      dedupeKey: `${scope}:meeting:${ref}:oversized:${clean(event.eventId)}`,
      audience: { scope: "owner" },
      pointer: { medium: "loggie", ref },
      summary: `Oversized meeting transcript (${ref}): ${cleanError}`,
      payload: {
        eventType: clean(event.type),
        ...(tenantId && { tenantId: clean(tenantId) }),
        meetingId: ref,
        ...(title && { title: clean(title) }),
        error: cleanError,
        ...(maxDetailBytes > 0 && { maxDetailBytes }),
      },
      ...(event.occurredAt && Number.isFinite(Date.parse(event.occurredAt)) && { ts: Date.parse(event.occurredAt) }),
    });
  } catch {
    host.logger.warn("Loggie oversized meeting signal emit failed");
  }
}
