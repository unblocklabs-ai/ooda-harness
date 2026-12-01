import { randomBytes } from "node:crypto";
import type { HarnessEventBus, HarnessEventMap } from "../core/events.ts";
import type { ChildRunRecord, OodaConfig } from "../types.ts";

type AttributeValue = { stringValue: string } | { intValue: string } | { doubleValue: number } | { boolValue: boolean };
type Attributes = Record<string, string | number | boolean | undefined>;

function attributes(values: Attributes) {
  return Object.entries(values).flatMap(([key, value]) => {
    let encoded: AttributeValue;
    if (typeof value === "string") encoded = { stringValue: value };
    else if (typeof value === "boolean") encoded = { boolValue: value };
    else if (typeof value === "number" && Number.isFinite(value)) {
      encoded = Number.isSafeInteger(value) ? { intValue: String(value) } : { doubleValue: value };
    } else return [];
    return [{ key, value: encoded }];
  });
}

interface SpanIdentity {
  traceId: string;
  spanId: string;
  parentSpanId?: string;
}

interface ActiveSpan {
  identity: SpanIdentity;
  startedAt: number;
}

interface FinishedSpan extends SpanIdentity {
  name: string;
  kind: 1;
  startTimeUnixNano: string;
  endTimeUnixNano: string;
  attributes: ReturnType<typeof attributes>;
  status: { code: 1 | 2 };
}

interface ToolSpan extends ActiveSpan {
  name: string;
  end?: { endedAt: number; durationMs: number; isError: boolean };
}

interface TurnSpan extends ActiveSpan {
  tools: Map<string, ToolSpan>;
}

function spanIdentity(parent?: SpanIdentity): SpanIdentity {
  return {
    traceId: parent?.traceId ?? randomBytes(16).toString("hex"),
    spanId: randomBytes(8).toString("hex"),
    ...(parent ? { parentSpanId: parent.spanId } : {}),
  };
}

function nanos(ms: number): string {
  return String(BigInt(Math.max(0, Math.trunc(ms))) * 1_000_000n);
}

function finish(span: ActiveSpan, name: string, endedAt: number, fields: Attributes, isError: boolean): FinishedSpan {
  return {
    ...span.identity, name, kind: 1,
    startTimeUnixNano: nanos(span.startedAt),
    endTimeUnixNano: nanos(Math.max(span.startedAt, endedAt)),
    attributes: attributes({ ...fields, "ooda.is_error": isError }),
    status: { code: isError ? 2 : 1 },
  };
}

export class OtelExporter {
  private readonly cfg: OodaConfig;
  private readonly unsubscribers: Array<() => void> = [];
  private readonly turns = new Map<string, TurnSpan>();
  private readonly turnBySession = new Map<string, TurnSpan>();
  private readonly children = new Map<string, ActiveSpan>();
  private readonly childBySession = new Map<string, ActiveSpan>();
  private readonly pending: FinishedSpan[] = [];
  private timer?: ReturnType<typeof setInterval>;
  private inFlight?: Promise<void>;
  private disposing?: Promise<void>;

  constructor(cfg: OodaConfig, bus: HarnessEventBus) {
    this.cfg = cfg;
    if (!cfg.otel.enabled) return;
    this.unsubscribers.push(
      bus.on("turn.started", ({ runId, sessionId }) => {
        const turn: TurnSpan = {
          identity: spanIdentity(this.childBySession.get(sessionId)?.identity), startedAt: Date.now(), tools: new Map(),
        };
        this.turns.set(runId, turn);
        this.turnBySession.set(sessionId, turn);
      }),
      bus.on("turn.event", (payload) => this.trackTool(payload)),
      bus.on("turn.ended", (payload) => this.endTurn(payload)),
      bus.on("child.spawned", ({ child }) => {
        const span = {
          identity: spanIdentity(this.turnBySession.get(child.parentSessionId)?.identity), startedAt: child.startedAt,
        };
        this.children.set(child.runId, span);
        this.childBySession.set(child.childSessionId, span);
      }),
      bus.on("child.ended", ({ child }) => this.endChild(child)),
    );
    this.timer = setInterval(() => { void this.flush(); }, 1000);
    this.timer.unref();
  }

  private trackTool({ runId, event }: HarnessEventMap["turn.event"]): void {
    if (event.type !== "tool_start" && event.type !== "tool_end") return;
    const turn = this.turns.get(runId);
    if (!turn) return;
    const now = Date.now();
    if (event.type === "tool_start") {
      turn.tools.set(event.toolCallId, {
        identity: spanIdentity(turn.identity), startedAt: now, name: event.toolName,
      });
    } else {
      const tool = turn.tools.get(event.toolCallId) ?? {
        identity: spanIdentity(turn.identity), startedAt: Math.max(turn.startedAt, now - event.durationMs), name: event.toolName,
      };
      tool.end = { endedAt: now, durationMs: event.durationMs, isError: event.isError };
      turn.tools.set(event.toolCallId, tool);
    }
  }

  private endTurn({ result, error }: HarnessEventMap["turn.ended"]): void {
    const now = Date.now();
    const turn = this.turns.get(result.runId) ?? {
      identity: spanIdentity(this.childBySession.get(result.sessionId)?.identity),
      startedAt: now - result.durationMs, tools: new Map<string, ToolSpan>(),
    };
    const fields = {
      "ooda.agent_id": this.cfg.agent.id, "ooda.session_id": result.sessionId,
      "ooda.backend": result.backend, "ooda.model": result.model,
    };
    this.pending.push(finish(turn, "ooda.turn", now, {
      ...fields, "ooda.duration_ms": result.durationMs || now - turn.startedAt,
      "ooda.input_tokens": result.usage?.inputTokens,
      "ooda.output_tokens": result.usage?.outputTokens,
      "ooda.cache_read_tokens": result.usage?.cacheReadTokens,
      "ooda.cache_write_tokens": result.usage?.cacheWriteTokens,
    }, error !== undefined || result.aborted === true));
    for (const tool of turn.tools.values()) {
      this.pending.push(finish(tool, "ooda.tool", tool.end?.endedAt ?? now, {
        ...fields, "ooda.tool_name": tool.name, "ooda.duration_ms": tool.end?.durationMs ?? now - tool.startedAt,
      }, tool.end?.isError ?? true));
    }
    this.turns.delete(result.runId);
    if (this.turnBySession.get(result.sessionId) === turn) this.turnBySession.delete(result.sessionId);
  }

  private endChild(child: ChildRunRecord): void {
    const span = this.children.get(child.runId) ?? {
      identity: spanIdentity(this.turnBySession.get(child.parentSessionId)?.identity), startedAt: child.startedAt,
    };
    const end = child.endedAt ?? Date.now();
    this.pending.push(finish(span, "ooda.child", end, {
      "ooda.agent_id": this.cfg.agent.id, "ooda.session_id": child.childSessionId,
      "ooda.backend": child.backend, "ooda.model": child.model ?? undefined,
      "ooda.duration_ms": Math.max(0, end - span.startedAt),
    }, child.status === "failed" || child.status === "killed"));
    this.children.delete(child.runId);
    if (this.childBySession.get(child.childSessionId) === span) this.childBySession.delete(child.childSessionId);
  }

  private async post(spans: FinishedSpan[]): Promise<void> {
    const base = this.cfg.otel.endpoint.replace(/\/+$/, "");
    const endpoint = base.endsWith("/v1/traces") ? base : `${base}/v1/traces`;
    try {
      const headers = new Headers(this.cfg.otel.headers);
      headers.set("content-type", "application/json");
      const response = await fetch(endpoint, {
        method: "POST", headers, signal: AbortSignal.timeout(3000),
        body: JSON.stringify({ resourceSpans: [{
          resource: { attributes: attributes({ "service.name": this.cfg.otel.serviceName }) },
          scopeSpans: [{ scope: { name: "ooda-harness" }, spans }],
        }] }),
      });
      await response.body?.cancel();
    } catch { /* Telemetry is best-effort and never blocks a turn. */ }
  }

  flush(): Promise<void> {
    if (this.inFlight) return this.inFlight;
    if (!this.pending.length) return Promise.resolve();
    this.inFlight = this.post(this.pending.splice(0)).finally(() => { this.inFlight = undefined; });
    return this.inFlight;
  }

  dispose(): Promise<void> {
    return this.disposing ??= this.shutdown();
  }

  private async shutdown(): Promise<void> {
    clearInterval(this.timer);
    for (const unsubscribe of this.unsubscribers) unsubscribe();
    await this.inFlight;
    await this.flush();
    this.turns.clear();
    this.turnBySession.clear();
    this.children.clear();
    this.childBySession.clear();
  }
}
