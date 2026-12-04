import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { defineOodaPlugin, MAX_TIMER_MS, startTimer } from "@unblocklabs/ooda-sdk";
import type { ObservationSignal, ObservationSink, OodaHostContext, OodaLogger, RunnerTurnResult } from "@unblocklabs/ooda-sdk";

type Pillar = "traces" | "metrics" | "logs";
type Status = "ok" | "error" | "aborted";
type Attributes = Partial<Record<
  | "agent_id" | "status" | "operation" | "result" | "error_type"
  | "openclaw.harness.id" | "openclaw.agent" | "openclaw.lane" | "openclaw.provider"
  | "openclaw.model" | "openclaw.toolName" | "openclaw.outcome"
  | "gen_ai.operation.name" | "gen_ai.provider.name" | "gen_ai.request.model"
  | "gen_ai.token.type" | "gen_ai.tool.name" | "error.type",
  string
>>;

function attributes(values: Record<string, string | undefined>) {
  return Object.entries(values).flatMap(([key, stringValue]) =>
    stringValue === undefined ? [] : [{ key, value: { stringValue } }]);
}

function dimensions(agentId: string): Attributes {
  return { agent_id: agentId, "openclaw.harness.id": "ooda" };
}

function nanos(ms: number): string {
  return String(BigInt(Math.max(0, Math.trunc(ms))) * 1_000_000n);
}

interface Route {
  lane?: string;
  runner?: string;
  model?: string;
}

interface SpanRef {
  traceId: string;
  spanId: string;
  parentSpanId?: string;
  startedAt: number;
}

interface SessionSpan {
  ref: SpanRef;
  sessionId: string;
  route: Route;
  tools?: Map<string, SpanRef>;
}

function spanRef(startedAt: number, parent?: SpanRef): SpanRef {
  return {
    traceId: parent?.traceId ?? randomBytes(16).toString("hex"),
    spanId: randomBytes(8).toString("hex"),
    ...(parent && { parentSpanId: parent.spanId }),
    startedAt,
  };
}

interface ExportConfig {
  endpoint: URL;
  headers: Headers;
  resource: { attributes: ReturnType<typeof attributes> };
  enabled: Record<Pillar, boolean>;
  flushIntervalMs: number;
  queueMaxSize: number;
  exportTimeoutMs: number;
  lossWarnCooldownMs: number;
  activeSpanTtlMs: number;
  agentId: string;
}

const defaultExportTimeoutMs = 3000;

function exportConfig(host: OodaHostContext): ExportConfig {
  const config = host.pluginConfig;
  const { endpoint = "http://127.0.0.1:4318", serviceName = "ooda-harness", node, headers: rawHeaders } = config;
  if (typeof endpoint !== "string" || typeof serviceName !== "string" || (node !== undefined && typeof node !== "string")) {
    throw new Error("OTLP endpoint, serviceName, and node must be strings");
  }
  const url = new URL(endpoint);
  if (url.protocol !== "http:" && url.protocol !== "https:") throw new Error("OTLP endpoint must use HTTP(S)");
  if (url.username || url.password) throw new Error("OTLP endpoint credentials must be supplied in headers");
  url.pathname = url.pathname.replace(/\/+$/, "").replace(/\/v1\/(traces|metrics|logs)$/, "") || "/";
  url.hash = "";
  const headers = new Headers({ "content-type": "application/json" });
  if (rawHeaders !== undefined) {
    if (!rawHeaders || typeof rawHeaders !== "object" || Array.isArray(rawHeaders)) throw new Error("OTLP headers must be an object");
    for (const [name, value] of Object.entries(rawHeaders)) {
      if (typeof value !== "string") throw new Error("OTLP headers must contain strings");
      if (name.toLowerCase() !== "content-type") headers.set(name, value);
    }
  }
  const enabled = { traces: true, metrics: true, logs: true };
  for (const key of ["traces", "metrics", "logs"] as const) {
    const value = config[key];
    if (value === undefined) continue;
    if (typeof value !== "boolean") throw new Error(`OTLP ${key} must be a boolean`);
    enabled[key] = value;
  }
  const integer = (key: string, fallback: number, min: number, max = Number.MAX_SAFE_INTEGER) => {
    const value = config[key] === undefined ? fallback : config[key];
    if (typeof value !== "number" || !Number.isSafeInteger(value) || value < min || value > max) {
      throw new Error(`Invalid OTLP ${key}`);
    }
    return value;
  };
  const { activeSpanTtlMs = 3_600_000 } = config;
  if (typeof activeSpanTtlMs !== "number" || !Number.isFinite(activeSpanTtlMs) || activeSpanTtlMs < 0) {
    throw new Error("OTLP activeSpanTtlMs must be a nonnegative number");
  }
  return {
    endpoint: url, headers, enabled, agentId: host.agentId,
    resource: { attributes: attributes({ "service.name": serviceName, ...dimensions(host.agentId), node }) },
    flushIntervalMs: integer("flushIntervalMs", 1000, 1, MAX_TIMER_MS),
    queueMaxSize: integer(config.queueMaxSize === undefined ? "maxQueueSize" : "queueMaxSize", 2048, 0),
    exportTimeoutMs: integer("exportTimeoutMs", defaultExportTimeoutMs, 0),
    lossWarnCooldownMs: integer("lossWarnCooldownMs", 60_000, 0),
    activeSpanTtlMs,
  };
}

const turnBuckets = [100, 500, 1000, 2500, 5000, 10000, 30000, 60000, 180000];
const modelBuckets = [100, 500, 1000, 2500, 5000, 15000, 60000];
const toolBuckets = [10, 50, 200, 1000, 5000, 30000];

interface Series {
  attributes: ReturnType<typeof attributes>;
  startTimeUnixNano: string;
  sum: number;
  count: number;
  bucketCounts: number[];
}

class Metrics {
  private readonly instruments = new Map<string, { bounds?: number[]; series: Map<string, Series> }>();
  dirty = false;

  record(name: string, fields: Attributes, value: number, bounds?: number[]): void {
    let instrument = this.instruments.get(name);
    if (!instrument) this.instruments.set(name, instrument = { bounds, series: new Map() });
    const labels = attributes(fields);
    const key = JSON.stringify(labels);
    let point = instrument.series.get(key);
    if (!point) {
      point = {
        attributes: labels, startTimeUnixNano: nanos(Date.now()), sum: 0, count: 0,
        bucketCounts: bounds ? bounds.map(() => 0).concat(0) : [],
      };
      instrument.series.set(key, point);
    }
    point.sum += value;
    if (bounds) {
      const bucket = bounds.findIndex((bound) => value <= bound);
      point.bucketCounts[bucket < 0 ? bounds.length : bucket]++;
      point.count++;
    }
    this.dirty = true;
  }

  snapshot(agentId: string, activeTurns: number) {
    this.dirty = false;
    const timeUnixNano = nanos(Date.now());
    return [
      { name: "ooda_active_turns", gauge: { dataPoints: [{
        attributes: attributes(dimensions(agentId)), timeUnixNano, asInt: String(activeTurns),
      }] } },
      ...Array.from(this.instruments, ([name, { bounds, series }]) => {
        const points = [...series.values()];
        const timed = ({ startTimeUnixNano, attributes }: Series) => ({ startTimeUnixNano, timeUnixNano, attributes });
        return bounds ? {
          name, histogram: { aggregationTemporality: 2, dataPoints: points.map((point) => ({
            ...timed(point), explicitBounds: bounds, bucketCounts: point.bucketCounts.map(String),
            count: String(point.count), sum: point.sum,
          })) },
        } : {
          name, sum: { aggregationTemporality: 2, isMonotonic: true, dataPoints: points.map((point) => ({
            ...timed(point), asInt: String(point.sum),
          })) },
        };
      }),
    ];
  }
}

type TokenType = "input" | "output" | "cache_read" | "cache_write";
function tokenCounts(signal: Extract<ObservationSignal, { kind: "model" }>) {
  const counts: Partial<Record<TokenType, number>> = {};
  for (const [key, count] of [
    ["input", signal.inputTokens], ["output", signal.outputTokens],
    ["cache_read", signal.cacheReadTokens], ["cache_write", signal.cacheWriteTokens],
  ] as const) {
    if (count !== undefined && Number.isSafeInteger(count) && count >= 0) counts[key] = count;
  }
  return counts;
}

function finish(ref: SpanRef, name: string, at: number, attrs: ReturnType<typeof attributes>, status: Status,
  tokens?: ReturnType<typeof tokenCounts>) {
  const { startedAt, ...identity } = ref;
  const endTimeUnixNano = nanos(Math.max(startedAt, at));
  return {
    ...identity, name, kind: 1, startTimeUnixNano: nanos(startedAt), endTimeUnixNano, attributes: attrs,
    status: { code: status === "ok" ? 1 : 2 },
    // The Alloy allowlist has a token type key, but no token count key.
    ...(tokens && Object.keys(tokens).length > 0 && { events: Object.entries(tokens).map(([type, count]) => ({
      name: `gen_ai.token.count=${count}`, timeUnixNano: endTimeUnixNano, attributes: attributes({ "gen_ai.token.type": type }),
    })) }),
  };
}

function logRecord(ref: SpanRef, at: number, attrs: ReturnType<typeof attributes>, status: Status, summary: object) {
  return {
    timeUnixNano: nanos(at), traceId: ref.traceId, spanId: ref.spanId,
    severityNumber: status === "error" ? 17 : status === "aborted" ? 13 : 9,
    severityText: status === "error" ? "ERROR" : status === "aborted" ? "WARN" : "INFO",
    attributes: attrs, body: { stringValue: JSON.stringify(summary) },
  };
}

class OtelExporter implements ObservationSink {
  readonly id = "ooda-otel";
  private readonly cfg: ExportConfig;
  private readonly logger: OodaLogger;
  private readonly activeTurns = new Set<string>();
  private readonly turns = new Map<string, SessionSpan>();
  private readonly turnBySession = new Map<string, SessionSpan>();
  private readonly children = new Map<string, SessionSpan>();
  private readonly childBySession = new Map<string, SessionSpan>();
  private readonly spans: ReturnType<typeof finish>[] = [];
  private readonly logs: ReturnType<typeof logRecord>[] = [];
  private readonly metrics = new Metrics();
  private readonly timer: ReturnType<typeof setInterval>;
  private readonly lifetime = new AbortController();
  private inFlight?: Promise<void>;
  private disposing?: Promise<void>;
  private queueDrops = 0;
  private orphanedSpans = 0;
  private exportDrops = 0;
  private droppedLogs = 0;
  private failedExports = 0;
  private exportError?: string;
  private nextWarningAt = 0;

  constructor(cfg: ExportConfig, logger: OodaLogger) {
    this.cfg = cfg;
    this.logger = logger;
    this.timer = setInterval(() => {
      this.evictExpired();
      void this.flush(this.lifetime.signal).then(() => this.warnLoss());
    }, cfg.flushIntervalMs);
    this.timer.unref();
  }

  offer(signal: ObservationSignal): void {
    if (this.disposing || !Number.isFinite(signal.timestampMs)) return;
    try {
      this.observe(signal);
    } catch { /* A malformed observation must never affect the harness. */ }
  }

  private observe(signal: ObservationSignal & {
    // Older hosts flatten model token counts and omit this runner usage hint.
    usage?: Pick<NonNullable<RunnerTurnResult["usage"]>, "cacheReadIncludedInInput">;
    cacheReadIncludedInInput?: boolean;
  }): void {
    const { kind, agentId, runId, timestampMs: at } = signal;
    const durationMs = signal.durationMs !== undefined && Number.isFinite(signal.durationMs)
      ? Math.max(0, signal.durationMs) : undefined;
    const base = dimensions(agentId);
    const sessionId = kind === "child_run" ? signal.childSessionId : signal.sessionId;
    const turn = this.turns.get(runId);
    const phase = kind === "turn" || kind === "child_run" ? signal.phase : undefined;
    let entry: SessionSpan;
    let status: Status;
    let name: string;
    let terminal = true;
    let toolName: string | undefined;
    let result: string | undefined;
    let tokens: ReturnType<typeof tokenCounts> | undefined;
    switch (kind) {
      case "turn": {
        if (phase !== "start" && phase !== "end") return;
        terminal = phase === "end";
        const parent = this.childBySession.get(sessionId);
        entry = turn ?? { ref: spanRef(at - (terminal ? durationMs ?? 0 : 0), parent?.ref), sessionId, route: {} };
        entry.route = { lane: signal.lane, runner: signal.runner ?? entry.route.runner, model: signal.model ?? entry.route.model };
        name = "ooda.turn";
        status = signal.aborted ? "aborted" : signal.isError ? "error" : "ok";
        if (terminal) {
          this.turns.delete(runId);
          if (this.turnBySession.get(sessionId) === entry) this.turnBySession.delete(sessionId);
        } else {
          this.turns.set(runId, entry);
          this.turnBySession.set(sessionId, entry);
        }
        if (this.cfg.enabled.metrics) {
          if (terminal) this.activeTurns.delete(runId);
          else this.activeTurns.add(runId);
          this.metrics.dirty = true;
          if (terminal) {
            const fields = {
              ...base, "openclaw.lane": entry.route.lane, "openclaw.provider": entry.route.runner,
              "gen_ai.request.model": entry.route.model, status,
            };
            this.metrics.record("ooda_turns_total", fields, 1);
            this.metrics.record("ooda_turn_duration_ms", fields, durationMs ?? Math.max(0, at - entry.ref.startedAt), turnBuckets);
          }
        }
        break;
      }
      case "child_run": {
        if (phase !== "spawned" && phase !== "progress" && phase !== "completed" && phase !== "failed" &&
          phase !== "killed" && phase !== "interrupted") return;
        terminal = phase !== "spawned" && phase !== "progress";
        const parent = this.turnBySession.get(signal.parentSessionId);
        entry = this.children.get(runId) ?? {
          ref: spanRef(at - (phase === "spawned" ? 0 : durationMs ?? 0), parent?.ref),
          sessionId, route: parent?.route ?? {},
        };
        name = "ooda.child";
        toolName = signal.toolName;
        status = phase === "killed" || phase === "interrupted" ? "aborted" : phase === "failed" || signal.isError ? "error" : "ok";
        if (phase === "spawned") {
          this.children.set(runId, entry);
          this.childBySession.set(sessionId, entry);
        } else if (terminal) {
          this.children.delete(runId);
          if (this.childBySession.get(sessionId) === entry) this.childBySession.delete(sessionId);
          if (this.cfg.enabled.metrics) this.metrics.record("ooda_child_runs_total", { ...base, status }, 1);
        }
        break;
      }
      case "model":
        if (turn) Object.assign(turn.route, { runner: signal.runner, model: signal.model });
        entry = {
          ref: spanRef(at - (durationMs ?? 0), turn?.ref), sessionId,
          route: { lane: turn?.route.lane, runner: signal.runner, model: signal.model },
        };
        name = "ooda.model";
        status = "ok";
        tokens = tokenCounts(signal);
        if (this.cfg.enabled.metrics) {
          const fields = { ...base, "openclaw.provider": signal.runner, "gen_ai.request.model": signal.model };
          for (const [type, count] of Object.entries(tokens)) {
            this.metrics.record("ooda_model_tokens_total", { ...fields, "gen_ai.token.type": type }, count);
          }
          if (durationMs !== undefined) this.metrics.record("ooda_model_duration_ms", fields, durationMs, modelBuckets);
        }
        break;
      case "action": {
        const parent = signal.parentToolCallId === undefined ? undefined : turn?.tools?.get(signal.parentToolCallId);
        entry = { ref: spanRef(at - (durationMs ?? 0), parent ?? turn?.ref), sessionId, route: turn?.route ?? {} };
        if (turn && signal.toolCallId !== undefined && (this.cfg.enabled.traces || this.cfg.enabled.logs)) {
          (turn.tools ??= new Map()).set(signal.toolCallId, entry.ref);
        }
        name = "ooda.tool";
        toolName = signal.toolName;
        result = signal.disposition;
        status = signal.isError ? "error" : "ok";
        if (this.cfg.enabled.metrics) {
          const fields = { ...base, "gen_ai.tool.name": toolName, "openclaw.toolName": toolName, result, status };
          this.metrics.record("ooda_tool_calls_total", fields, 1);
          if (durationMs !== undefined) this.metrics.record("ooda_tool_duration_ms", fields, durationMs, toolBuckets);
        }
        break;
      }
      default:
        return;
    }
    if (!this.cfg.enabled.logs && (!terminal || !this.cfg.enabled.traces)) return;
    const { ref, route: { lane, runner, model } } = entry;
    const errorType = status === "aborted" ? "aborted" : status === "error" ? `${kind}_error` : undefined;
    const fields: Attributes = {
      ...base, status, operation: kind, result, error_type: errorType, "error.type": errorType,
      "openclaw.agent": agentId, "openclaw.lane": lane, "openclaw.provider": runner, "openclaw.model": model,
      "openclaw.toolName": toolName, "openclaw.outcome": status,
      "gen_ai.operation.name": kind === "model" ? "chat" : kind === "action" ? "execute_tool" : undefined,
      "gen_ai.provider.name": runner, "gen_ai.request.model": model, "gen_ai.tool.name": toolName,
    };
    const attrs = attributes(fields);
    const { queueMaxSize } = this.cfg;
    if (terminal && this.cfg.enabled.traces) {
      if (!queueMaxSize || this.spans.length < queueMaxSize) this.spans.push(finish(ref, name, at, attrs, status, tokens));
      else this.queueDrops++;
    }
    if (this.cfg.enabled.logs) {
      if (queueMaxSize && this.logs.length >= queueMaxSize) {
        this.droppedLogs++;
        return;
      }
      const readsIncluded = signal.usage?.cacheReadIncludedInInput ?? signal.cacheReadIncludedInInput ?? runner === "codex-cli";
      const inputTotal = tokens?.input === undefined ? 0 : readsIncluded ? tokens.input
        : tokens.input + (tokens.cache_read ?? 0) + (tokens.cache_write ?? 0);
      const cacheHitPct = tokens?.cache_read === undefined || inputTotal === 0 ? undefined
        : Math.min(100, tokens.cache_read / inputTotal * 100);
      this.logs.push(logRecord(ref, at, attrs, status, {
        kind, phase, agentId, runId, sessionId, lane, runner, model, toolName,
        durationMs: durationMs ?? (terminal ? Math.max(0, at - ref.startedAt) : undefined),
        inputTokens: tokens?.input, outputTokens: tokens?.output, cacheReadTokens: tokens?.cache_read,
        cacheWriteTokens: tokens?.cache_write, cacheHitPct, result, status,
      }));
    }
  }

  private evictExpired(): void {
    if (this.cfg.activeSpanTtlMs === 0) return;
    const cutoff = Date.now() - this.cfg.activeSpanTtlMs;
    for (const [byRun, bySession] of [[this.turns, this.turnBySession], [this.children, this.childBySession]]) {
      for (const [runId, span] of byRun) {
        if (span.ref.startedAt > cutoff) continue;
        byRun.delete(runId);
        if (bySession.get(span.sessionId) === span) bySession.delete(span.sessionId);
        if (this.cfg.enabled.traces) this.orphanedSpans++;
      }
    }
  }

  private warnLoss(): void {
    const now = Date.now();
    const droppedSpans = this.queueDrops + this.orphanedSpans + this.exportDrops;
    const { failedExports, droppedLogs, queueDrops, orphanedSpans, exportError: error } = this;
    if (!(droppedSpans || droppedLogs || failedExports) || now < this.nextWarningAt) return;
    this.nextWarningAt = now + this.cfg.lossWarnCooldownMs;
    this.queueDrops = this.orphanedSpans = this.exportDrops = this.droppedLogs = this.failedExports = 0;
    this.exportError = undefined;
    try {
      this.logger.warn(failedExports ? "OTLP export failed" : "OTLP telemetry dropped", {
        ...(droppedSpans && { droppedSpans }),
        ...(failedExports && { failedExports, error }),
        ...(queueDrops && { queueDrops }),
        ...(orphanedSpans && { orphanedSpans }),
        ...(droppedLogs && { droppedLogs }),
      });
    } catch { /* Telemetry and its diagnostics are best-effort. */ }
  }

  private async post(pillar: Pillar, body: object, size: number, signal: AbortSignal): Promise<void> {
    const { endpoint, headers, exportTimeoutMs } = this.cfg;
    const deadline = exportTimeoutMs ? new AbortController() : undefined;
    const cancel = deadline && startTimer(exportTimeoutMs, () =>
      deadline.abort(new DOMException("OTLP export timed out", "TimeoutError")));
    const fetchSignal = deadline ? AbortSignal.any([signal, deadline.signal]) : signal;
    let error: string;
    try {
      const url = new URL(endpoint);
      url.pathname = `${url.pathname.replace(/\/+$/, "")}/v1/${pillar}`;
      const response = await fetch(url, {
        method: "POST", headers, signal: fetchSignal, redirect: "error",
        body: JSON.stringify(body),
      });
      await response.body?.cancel().catch(() => undefined);
      if (response.ok) return;
      error = `HTTP ${response.status}`;
    } catch (cause) {
      error = cause instanceof Error && cause.name === "TimeoutError" ? "Timeout" : "Transport error";
    } finally {
      cancel?.();
    }
    this.failedExports++;
    this.exportError = error;
    if (pillar === "traces") this.exportDrops += size;
    if (pillar === "logs") this.droppedLogs += size;
    // A cumulative snapshot can be retried without buffering failed payloads.
    if (pillar === "metrics") this.metrics.dirty = true;
  }

  private flush(signal: AbortSignal): Promise<void> {
    if (this.inFlight) return this.inFlight;
    const { resource } = this.cfg;
    const scope = { name: this.id };
    const posts: Promise<void>[] = [];
    if (this.spans.length) {
      const spans = this.spans.splice(0);
      posts.push(this.post("traces", { resourceSpans: [{ resource, scopeSpans: [{ scope, spans }] }] }, spans.length, signal));
    }
    if (this.logs.length) {
      const logRecords = this.logs.splice(0);
      posts.push(this.post("logs", { resourceLogs: [{ resource, scopeLogs: [{ scope, logRecords }] }] }, logRecords.length, signal));
    }
    if (this.cfg.enabled.metrics && (this.metrics.dirty || this.activeTurns.size)) {
      const metrics = this.metrics.snapshot(this.cfg.agentId, this.activeTurns.size);
      posts.push(this.post("metrics", { resourceMetrics: [{ resource, scopeMetrics: [{ scope, metrics }] }] }, metrics.length, signal));
    }
    if (!posts.length) return Promise.resolve();
    this.inFlight = Promise.all(posts).then(() => {}).finally(() => { this.inFlight = undefined; });
    return this.inFlight;
  }

  dispose(): Promise<void> {
    return this.disposing ??= this.shutdown();
  }

  private async shutdown(): Promise<void> {
    clearInterval(this.timer);
    const { signal } = this.lifetime;
    const unbounded = this.cfg.exportTimeoutMs === 0;
    const active = this.inFlight;
    // Preserve bounded graceful exports. Cancel a deadline-free POST rather than
    // letting it hold shutdown open, and do not retry it during disposal.
    if (unbounded && active) this.lifetime.abort();
    try {
      await active;
      if (!signal.aborted) {
        await this.flush(unbounded ? AbortSignal.any([signal, AbortSignal.timeout(defaultExportTimeoutMs)]) : signal);
      }
    } finally {
      this.lifetime.abort();
    }
    this.exportDrops += this.spans.length;
    this.droppedLogs += this.logs.length;
    this.spans.length = this.logs.length = 0;
    this.warnLoss();
    this.activeTurns.clear();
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
    } catch {
      try { host.logger.warn("Invalid config; OTLP export disabled"); }
      catch { /* A broken diagnostics sink must not prevent startup. */ }
      return;
    }
    if (Object.values(cfg.enabled).some(Boolean)) registerObservationSink(new OtelExporter(cfg, host.logger));
  },
});
