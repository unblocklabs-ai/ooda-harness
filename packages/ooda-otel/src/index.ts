import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { defineOodaPlugin } from "@unblocklabs/ooda-sdk";
import type { ObservationSignal, ObservationSink, OodaHostContext, OodaLogger } from "@unblocklabs/ooda-sdk";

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

interface SessionSpan extends ActiveSpan {
  sessionId: string;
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
  endpoint: URL;
  serviceName: string;
  headers: Headers;
  activeSpanTtlMs: number;
}

function exportConfig(host: OodaHostContext): ExportConfig {
  const { endpoint, serviceName = host.agentId, headers: rawHeaders, activeSpanTtlMs = 3_600_000 } = host.pluginConfig;
  if (typeof endpoint !== "string" || typeof serviceName !== "string") throw new Error("Otel requires endpoint and serviceName strings");
  if (typeof activeSpanTtlMs !== "number" || !Number.isFinite(activeSpanTtlMs) || activeSpanTtlMs < 0) {
    throw new Error("Otel activeSpanTtlMs must be a nonnegative number");
  }
  const url = new URL(endpoint);
  if (url.protocol !== "http:" && url.protocol !== "https:") throw new Error("Otel endpoint must use HTTP(S)");
  if (url.username || url.password) throw new Error("Otel endpoint credentials must be supplied in headers");
  const pathname = url.pathname.replace(/\/+$/, "");
  url.pathname = pathname.endsWith("/v1/traces") ? pathname : `${pathname}/v1/traces`;
  const headers = new Headers({ "content-type": "application/json" });
  if (rawHeaders !== undefined) {
    if (!rawHeaders || typeof rawHeaders !== "object" || Array.isArray(rawHeaders)) throw new Error("Otel headers must be an object");
    for (const [name, value] of Object.entries(rawHeaders)) {
      if (typeof value !== "string") throw new Error("Otel headers must contain strings");
      if (name.toLowerCase() === "content-type") continue;
      try {
        headers.set(name, value);
      } catch {
        throw new Error("Otel contains an invalid HTTP header");
      }
    }
  }
  return { endpoint: url, serviceName, headers, activeSpanTtlMs };
}

class OtelExporter implements ObservationSink {
  readonly id = "ooda-otel";
  private readonly cfg: ExportConfig;
  private readonly logger: OodaLogger;
  private readonly turns = new Map<string, SessionSpan>();
  private readonly turnBySession = new Map<string, SessionSpan>();
  private readonly children = new Map<string, SessionSpan>();
  private readonly childBySession = new Map<string, SessionSpan>();
  private readonly pending: FinishedSpan[] = [];
  private readonly timer: ReturnType<typeof setInterval>;
  private inFlight?: Promise<void>;
  private disposing?: Promise<void>;
  private queueDrops = 0;
  private orphanedSpans = 0;
  private exportDrops = 0;
  private failedExports = 0;
  private exportError?: string;
  private nextWarningAt = 0;

  constructor(cfg: ExportConfig, logger: OodaLogger) {
    this.cfg = cfg;
    this.logger = logger;
    this.timer = setInterval(() => {
      this.evictExpired();
      void this.flush().then(() => this.warnLoss());
    }, 1000);
    this.timer.unref();
  }

  offer(signal: ObservationSignal): void {
    if (this.disposing) return;
    const at = signal.timestampMs;
    const base = { "ooda.agent_id": signal.agentId, "ooda.run_id": signal.runId };
    if (signal.kind === "child_run") {
      const { childSessionId, parentSessionId, runId, phase } = signal;
      const child = this.children.get(runId) ?? {
        sessionId: childSessionId,
        identity: spanIdentity(this.turnBySession.get(parentSessionId)?.identity),
        startedAt: at - (signal.durationMs ?? 0),
      };
      if (phase === "spawned") {
        this.children.set(runId, child);
        this.childBySession.set(childSessionId, child);
      } else if (phase === "completed" || phase === "failed" || phase === "killed") {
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
        sessionId,
        identity: spanIdentity(this.childBySession.get(sessionId)?.identity),
        startedAt: at - (signal.phase === "start" ? 0 : signal.durationMs ?? 0),
      };
      if (signal.phase === "start") {
        this.turns.set(runId, span);
        this.turnBySession.set(sessionId, span);
      } else if (signal.phase === "end") {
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
    } else if (signal.kind === "model") {
      this.enqueue(finish(span, "ooda.model", at, {
        ...fields, "ooda.backend": signal.runner, "ooda.model": signal.model,
        "ooda.input_tokens": signal.inputTokens, "ooda.output_tokens": signal.outputTokens,
        "ooda.cache_read_tokens": signal.cacheReadTokens, "ooda.cache_write_tokens": signal.cacheWriteTokens,
      }, false));
    }
  }

  private enqueue(span: FinishedSpan): void {
    if (this.pending.length < 2048) this.pending.push(span);
    else this.queueDrops++;
  }

  private evictExpired(): void {
    if (this.cfg.activeSpanTtlMs === 0) return;
    const cutoff = Date.now() - this.cfg.activeSpanTtlMs;
    for (const [byRun, bySession] of [[this.turns, this.turnBySession], [this.children, this.childBySession]]) {
      for (const [runId, span] of byRun) {
        if (span.startedAt > cutoff) continue;
        byRun.delete(runId);
        if (bySession.get(span.sessionId) === span) bySession.delete(span.sessionId);
        this.orphanedSpans++;
      }
    }
  }

  private warnLoss(): void {
    const now = Date.now();
    const droppedSpans = this.queueDrops + this.orphanedSpans + this.exportDrops;
    if (!droppedSpans || now < this.nextWarningAt) return;
    const { failedExports, queueDrops, orphanedSpans, exportError: error } = this;
    this.nextWarningAt = now + 60_000;
    this.queueDrops = this.orphanedSpans = this.exportDrops = this.failedExports = 0;
    this.exportError = undefined;
    try {
      this.logger.warn(failedExports ? "OTLP export failed" : "OTLP spans dropped", {
        droppedSpans,
        ...(failedExports && { failedExports, error }),
        ...(queueDrops && { queueDrops }),
        ...(orphanedSpans && { orphanedSpans }),
      });
    } catch { /* Telemetry and its diagnostics are best-effort. */ }
  }

  private async post(spans: FinishedSpan[]): Promise<void> {
    try {
      const response = await fetch(this.cfg.endpoint, {
        method: "POST", headers: this.cfg.headers, signal: AbortSignal.timeout(3000),
        body: JSON.stringify({ resourceSpans: [{
          resource: { attributes: attributes({ "service.name": this.cfg.serviceName }) },
          scopeSpans: [{ scope: { name: "ooda-otel" }, spans }],
        }] }),
      });
      if (!response.ok) {
        await response.body?.cancel().catch(() => undefined);
        throw new Error(`HTTP ${response.status}`);
      }
      await response.body?.cancel();
    } catch (error) {
      this.failedExports++;
      this.exportDrops += spans.length;
      this.exportError = error instanceof Error ? error.message : String(error);
    }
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
    this.warnLoss();
    this.turns.clear();
    this.turnBySession.clear();
    this.children.clear();
    this.childBySession.clear();
  }
}

export default defineOodaPlugin({
  manifest: JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8")),
  register({ host, registerObservationSink }) {
    let cfg: ExportConfig;
    try {
      cfg = exportConfig(host);
    } catch (error) {
      host.logger.warn("Invalid config; OTLP export disabled", { error: error instanceof Error ? error.message : String(error) });
      return;
    }
    registerObservationSink(new OtelExporter(cfg, host.logger));
  },
});
