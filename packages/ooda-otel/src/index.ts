import { randomBytes } from "node:crypto";
import { defineOodaPlugin, SDK_API_VERSION } from "@unblocklabs/ooda-sdk";
import type { ObservationSignal, ObservationSink } from "@unblocklabs/ooda-sdk";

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

interface ExportConfig {
  endpoint: string;
  serviceName: string;
  headers: Headers;
}

class OtelExporter implements ObservationSink {
  readonly id = "ooda-otel";
  private readonly cfg: ExportConfig;
  private readonly turns = new Map<string, ActiveSpan>();
  private readonly turnBySession = new Map<string, ActiveSpan>();
  private readonly children = new Map<string, ActiveSpan>();
  private readonly childBySession = new Map<string, ActiveSpan>();
  private readonly pending: FinishedSpan[] = [];
  private readonly timer: ReturnType<typeof setInterval>;
  private inFlight?: Promise<void>;
  private disposing?: Promise<void>;

  constructor(cfg: ExportConfig) {
    this.cfg = cfg;
    this.timer = setInterval(() => { void this.flush(); }, 1000);
    this.timer.unref();
  }

  offer(signal: ObservationSignal): void {
    if (this.disposing) return;
    const at = signal.timestampMs;
    const base = { "ooda.agent_id": signal.agentId, "ooda.run_id": signal.runId };
    if (signal.kind === "child_run") {
      const { childSessionId, parentSessionId, runId, phase } = signal;
      const child = this.children.get(runId) ?? {
        identity: spanIdentity(this.turnBySession.get(parentSessionId)?.identity),
        startedAt: at - (signal.durationMs ?? 0),
      };
      if (phase === "spawned") {
        this.children.set(runId, child);
        this.childBySession.set(childSessionId, child);
      } else if (phase !== "progress") {
        this.enqueue(finish(child, "ooda.child", at, {
          ...base, "ooda.session_id": childSessionId, "ooda.duration_ms": signal.durationMs,
          "ooda.phase": phase,
        }, phase !== "completed" || signal.isError === true));
        this.children.delete(runId);
        if (this.childBySession.get(childSessionId) === child) this.childBySession.delete(childSessionId);
      }
      return;
    }
    const { runId, sessionId } = signal;
    const fields = { ...base, "ooda.session_id": sessionId, "ooda.duration_ms": signal.durationMs };
    const turn = this.turns.get(runId);
    if (signal.kind === "turn") {
      const span = turn ?? {
        identity: spanIdentity(this.childBySession.get(sessionId)?.identity),
        startedAt: at - (signal.phase === "start" ? 0 : signal.durationMs ?? 0),
      };
      if (signal.phase === "start") {
        this.turns.set(runId, span);
        this.turnBySession.set(sessionId, span);
      } else {
        this.enqueue(finish(span, "ooda.turn", at, {
          ...fields, "ooda.backend": signal.runner, "ooda.model": signal.model, "ooda.lane": signal.lane,
        }, signal.isError === true || signal.aborted === true));
        this.turns.delete(runId);
        if (this.turnBySession.get(sessionId) === span) this.turnBySession.delete(sessionId);
      }
      return;
    }
    const span = { identity: spanIdentity(turn?.identity), startedAt: at - signal.durationMs };
    if (signal.kind === "action") {
      this.enqueue(finish(span, "ooda.tool", at, {
        ...fields, "ooda.tool_name": signal.toolName, "ooda.disposition": signal.disposition,
      }, signal.isError));
    } else {
      this.enqueue(finish(span, "ooda.model", at, {
        ...fields, "ooda.backend": signal.runner, "ooda.model": signal.model,
        "ooda.input_tokens": signal.inputTokens, "ooda.output_tokens": signal.outputTokens,
        "ooda.cache_read_tokens": signal.cacheReadTokens, "ooda.cache_write_tokens": signal.cacheWriteTokens,
      }, false));
    }
  }

  private enqueue(span: FinishedSpan): void {
    if (this.pending.length < 2048) this.pending.push(span);
  }

  private async post(spans: FinishedSpan[]): Promise<void> {
    const base = this.cfg.endpoint.replace(/\/+$/, "");
    const endpoint = base.endsWith("/v1/traces") ? base : `${base}/v1/traces`;
    try {
      const response = await fetch(endpoint, {
        method: "POST", headers: this.cfg.headers, signal: AbortSignal.timeout(3000),
        body: JSON.stringify({ resourceSpans: [{
          resource: { attributes: attributes({ "service.name": this.cfg.serviceName }) },
          scopeSpans: [{ scope: { name: "ooda-otel" }, spans }],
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
    await this.inFlight;
    await this.flush();
    this.turns.clear();
    this.turnBySession.clear();
    this.children.clear();
    this.childBySession.clear();
  }
}

export default defineOodaPlugin({
  manifest: { id: "ooda-otel", name: "OODA OpenTelemetry", version: "0.1.0", sdkApiVersion: SDK_API_VERSION, entry: "./dist/index.js" },
  register({ host, registerObserver }) {
    const { endpoint, serviceName = host.agentId, headers: rawHeaders } = host.pluginConfig;
    if (typeof endpoint !== "string" || typeof serviceName !== "string") throw new Error("Otel requires endpoint and serviceName strings");
    const url = new URL(endpoint);
    if (url.protocol !== "http:" && url.protocol !== "https:") throw new Error("Otel endpoint must use HTTP(S)");
    const headers = new Headers({ "content-type": "application/json" });
    if (rawHeaders && typeof rawHeaders === "object" && !Array.isArray(rawHeaders)) {
      for (const [name, value] of Object.entries(rawHeaders)) {
        if (typeof value !== "string") throw new Error("Otel headers must contain strings");
        if (name.toLowerCase() !== "content-type") headers.set(name, value);
      }
    }
    registerObserver(new OtelExporter({ endpoint, serviceName, headers }));
  },
});
