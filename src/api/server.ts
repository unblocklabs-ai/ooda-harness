import fs from "node:fs";
import http from "node:http";
import { createConnection, type ListenOptions } from "node:net";
import { dirname } from "node:path";
import { Type, type Static, type TSchema } from "typebox";
import { Check } from "typebox/value";
import { getPackageVersion, thinkingLevels } from "../config.ts";
import type { OodaEngine } from "../core/engine.ts";
import { errorMessage } from "../core/errors.ts";
import { isDuration } from "../core/timer.ts";
import { cronTestInput, parseCronJobPatch, serializeConfiguredCronJob } from "../cron/schema.ts";
import { DaemonDrainingError, type CronScheduler } from "../cron/scheduler.ts";
import { rawPrincipal } from "../identities.ts";
import { objectiveCloseStatuses, type ObjectivesOperatorApi } from "../objectives/tools.ts";
import { ObjectiveConflictError, SignalInputError } from "../store/db.ts";
import type { SignalBus } from "../signals/bus.ts";
import { watchView } from "../signals/watches.ts";
import type { StateDb } from "../store/db.ts";
import { isLedgerOrchestrator } from "../store/ledger.ts";
import { pendingDeliveryStates } from "../store/schema.ts";
import type { OodaTranscriptReader } from "../store/transcript-reader.ts";
import type { SubagentManager } from "../subagents/manager.ts";
import { rawAuthority, readAuthoritySnapshot } from "../subagents/tool-authority.ts";
import { orchestratorResolutionSchema } from "../subagents/tools.ts";
import type { ToolCatalogEntry } from "../tools/registry.ts";
import type { OodaConfig, Principal } from "../types.ts";
import { reloadIpc, type ReloadResponse, type ReloadResult } from "./reload.ts";

export interface ApiStatusProvider {
  getStatus(): Record<string, unknown>;
  /** Cheap public projection for anonymous `/status` (no DB reads); the full status is never computed for it. */
  getPublicStatus?(): { ok: boolean; agent: string; version?: string; pid: number; uptimeSec?: number };
  toolCatalog?(): ToolCatalogEntry[];
  reloadConfig?(): Promise<ReloadResult>;
  quiesce?(options?: { leaseMs?: number; leaseToken?: string; stopPid?: number }): {
    ok: true; quiesced: true; leaseMs: number; leaseToken: string; stopFence?: { pid: number; token: string };
  } | {
    ok: false; busy: true; activeTurns: number; runningChildRuns: number; runningCronRuns: number;
    pendingIngress: number; activeRpcs: number; activeReloads: number; pendingWakes: number; pendingObjectives?: number;
  };
  unquiesce?(options?: { leaseToken?: string }): { ok: true; quiesced: false } | { ok: false; quiesced: true; error: string };
  cron?: Pick<CronScheduler, "runNow" | "testJob" | "listJobs" | "saveCliJob">;
  subagents?: Pick<SubagentManager, "sweepLedger">;
  objectives?: ObjectivesOperatorApi;
  /** Observe Signal Bus; reads come straight from the store. */
  signals?: Pick<SignalBus, "emitSync">;
  invokePluginRpc?(pluginId: string, method: string, params: unknown, requestSignal?: AbortSignal): Promise<{ result: unknown } | undefined>;
  /** `subagents.cliOrchestration`: wait for a CLI session's children, then return their buffered wake replies. */
  settleCliSession?(sessionId: string): Promise<unknown[]>;
  /** Operator send through a registered medium (`ooda message send`). */
  deliverMessage?(input: DeliverMessageInput): Promise<{ operationId: string; medium: string; target: unknown; receipt: unknown }>;
  onHealthIncidentClosed?(closed: ReturnType<StateDb["listHealthIncidents"]>[number]): void;
}

/** A non-blank string. */
const nonBlank = Type.String({ minLength: 1, pattern: "\\S" });
const deliverInput = Type.Object({
  medium: nonBlank, channelId: nonBlank, text: nonBlank,
  threadId: Type.Optional(Type.Union([nonBlank, Type.Null()])), accountId: Type.Optional(Type.Union([nonBlank, Type.Null()])),
  operationId: Type.Optional(nonBlank),
}, { additionalProperties: false });
export type DeliverMessageInput = Static<typeof deliverInput> & { signal?: AbortSignal };
const incidentCloseInput = Type.Object({ scopeKey: nonBlank, reason: Type.Optional(nonBlank) }, { additionalProperties: false });
const deliveryResolveInput = Type.Object({
  operationId: nonBlank, resolution: Type.Union([Type.Literal("delivered"), Type.Literal("cancelled")]), note: Type.Optional(Type.String()),
}, { additionalProperties: false });

const ledgerResolutionInput = Type.Object({
  runId: Type.String({ minLength: 1 }), resolution: orchestratorResolutionSchema,
  note: Type.Optional(Type.Union([Type.String(), Type.Null()])),
}, { additionalProperties: false });
/** A tool name: any non-blank string (no arbitrary length or count cap; durable state validates it is known). */
const toolName = Type.String({ minLength: 1, pattern: "\\S" });
const ledgerAdoptionInput = Type.Object({
  runId: Type.String({ minLength: 1 }), title: Type.Optional(Type.String({ minLength: 1 })),
  objective: Type.Optional(Type.String({ minLength: 1 })),
  /**
   * Explicit operator overrides (Unix socket only) for a legacy run whose provenance cannot be proven. They are
   * validated against durable state: the conversation must exist, the ceiling may only name known
   * tools, and an override ceiling never grants owner authority. Without them adoption stays fail-closed.
   */
  originConversationId: Type.Optional(Type.String({ minLength: 1, maxLength: 128 })),
  toolCeiling: Type.Optional(Type.Array(toolName, { uniqueItems: true })),
  guardTools: Type.Optional(Type.Array(toolName, { uniqueItems: true })),
}, { additionalProperties: false });
export type LedgerAdoptionRequest = Static<typeof ledgerAdoptionInput>;

const objectiveCloseInput = Type.Object({
  status: Type.Optional(Type.Union(objectiveCloseStatuses.map((status) => Type.Literal(status)))),
  note: Type.Optional(Type.String({ minLength: 1 })),
}, { additionalProperties: false });
export class HttpError extends Error {
  readonly status: number;
  /** Extra JSON fields for the error body (e.g. a machine-readable `code`). */
  readonly body?: Record<string, unknown>;

  constructor(status: number, message: string, body?: Record<string, unknown>) {
    super(message);
    this.status = status;
    this.body = body;
  }
}

type RequestContext = {
  req: http.IncomingMessage;
  res: http.ServerResponse;
  url: URL;
  unix: boolean;
  id?: string;
  rpcMethod?: string;
};

type Route = {
  access?: "public" | "unix";
  handle(context: RequestContext): unknown;
};

function validate<T extends TSchema>(schema: T, input: unknown, message: string) {
  if (!Check(schema, input)) throw new HttpError(400, message);
  return input;
}

function queryLimit(url: URL): number {
  const raw = url.searchParams.get("limit");
  const limit = raw === null ? 50 : raw.trim() ? Number(raw) : NaN;
  if (!Number.isSafeInteger(limit) || limit < 0) throw new HttpError(400, "invalid limit");
  return limit;
}

function decodeRouteId(id: string | undefined, label: string): string {
  try { return decodeURIComponent(id ?? ""); }
  catch { throw new HttpError(400, `Malformed ${label} ID`); }
}

function leaseTokenParam(value: unknown): string | undefined {
  if (value !== undefined && (typeof value !== "string" || !value.trim())) throw new HttpError(400, "leaseToken must be a non-empty string");
  return value;
}

function objectiveConflict(err: unknown): unknown {
  return err instanceof ObjectiveConflictError ? new HttpError(err.code === "not_found" ? 404 : 409, err.message) : err;
}

function bind(server: http.Server, options: ListenOptions): Promise<void> {
  return new Promise((resolve, reject) => {
    const onError = (err: Error) => {
      server.off("listening", onListening);
      reject(err);
    };
    const onListening = () => {
      server.off("error", onError);
      resolve();
    };
    server.once("error", onError);
    server.once("listening", onListening);
    server.listen(options);
  });
}

async function bindUnix(server: http.Server, path: string): Promise<void> {
  try {
    await bind(server, { path });
    return;
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code !== "EADDRINUSE") throw err;
    const entry = fs.lstatSync(path, { throwIfNoEntry: false });
    if (entry && !entry.isSocket()) throw err;
    const stale = await new Promise<boolean>((resolve, reject) => {
      const socket = createConnection(path);
      socket.once("connect", () => { socket.destroy(); resolve(false); });
      socket.once("error", (error: NodeJS.ErrnoException) => {
        if (error.code === "ECONNREFUSED" || error.code === "ENOENT") resolve(true);
        else reject(error);
      });
    });
    if (!stale) throw err;
    const current = fs.lstatSync(path, { throwIfNoEntry: false });
    if (current) {
      if (!entry || !current.isSocket() || current.ino !== entry.ino || current.dev !== entry.dev) throw err;
      fs.unlinkSync(path);
    }
    await bind(server, { path });
  }
}

export class LocalApiServer {
  private httpServer: http.Server | null = null;
  private unixServer: http.Server | null = null;
  private readonly cfg: OodaConfig;
  private readonly engine: OodaEngine;
  private readonly db: StateDb;
  private readonly transcripts: OodaTranscriptReader;
  private readonly statusProvider: ApiStatusProvider;

  constructor(
    cfg: OodaConfig,
    engine: OodaEngine,
    db: StateDb,
    transcripts: OodaTranscriptReader,
    statusProvider: ApiStatusProvider,
  ) {
    this.cfg = cfg;
    this.engine = engine;
    this.db = db;
    this.transcripts = transcripts;
    this.statusProvider = statusProvider;
  }

  async start(): Promise<{ port: number | null; socketPath: string | null }> {
    if (!this.cfg.api.enabled) {
      return { port: null, socketPath: null };
    }

    try {
      let boundPort: number | null = null;
      if (this.cfg.api.port >= 0) {
        this.httpServer = http.createServer((req, res) => void this.handleRequest(req, res, false));
        await bind(this.httpServer, { port: this.cfg.api.port, host: this.cfg.api.host });
        const addr = this.httpServer.address();
        boundPort = typeof addr === "object" && addr ? addr.port : this.cfg.api.port;
      }

      const socketPath = this.cfg.api.socketPath;
      if (socketPath) {
        fs.mkdirSync(dirname(socketPath), { recursive: true, mode: 0o700 });
        let ready = false;
        this.unixServer = http.createServer((req, res) => {
          if (!ready) req.destroy();
          else void this.handleRequest(req, res, true);
        });
        await bindUnix(this.unixServer, socketPath);
        if (process.platform !== "win32") fs.chmodSync(socketPath, 0o600);
        ready = true;
      }
      return { port: boundPort, socketPath };
    } catch (err) {
      await this.stop();
      throw err;
    }
  }

  async stop(): Promise<void> {
    const closeOne = (srv: http.Server | null) =>
      srv
        ? new Promise<void>((resolve) => srv.close(() => resolve()))
        : Promise.resolve();
    await Promise.all([closeOne(this.httpServer), closeOne(this.unixServer)]);
    this.httpServer = null;
    this.unixServer = null;
  }

  private isAuthorized(req: http.IncomingMessage): boolean {
    const token = this.cfg.api.token?.trim();
    return Boolean(token) && req.headers.authorization === `Bearer ${token}`;
  }

  private async readJsonBody(req: http.IncomingMessage): Promise<Record<string, unknown>> {
    const chunks: Buffer[] = [];
    for await (const chunk of req) {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    }
    const raw = Buffer.concat(chunks).toString("utf8").trim();
    if (!raw) return {};
    let input: unknown;
    try { input = JSON.parse(raw); }
    catch { throw new HttpError(400, "Invalid JSON"); }
    if (!input || Array.isArray(input) || typeof input !== "object") throw new HttpError(400, "Expected a JSON object");
    return input as Record<string, unknown>;
  }

  private sendJson(res: http.ServerResponse, status: number, body: unknown): void {
    if (res.destroyed) return;
    const payload = JSON.stringify(body);
    res.writeHead(status, {
      "content-type": "application/json; charset=utf-8",
      "content-length": Buffer.byteLength(payload),
    });
    res.end(payload);
  }

  private readonly health: Route = {
    access: "public", handle: () => ({ ok: true, agent: this.cfg.agent.id, pid: process.pid }),
  };

  private readonly routes: Record<string, Route> = {
    "GET /health": this.health,
    "GET /healthz": this.health,
    "GET /status": { access: "public", handle: ({ req, unix }) => {
      // Anonymous callers get a cheap public projection; the full private status (DB counts, plugins, config
      // fingerprints) is computed only for an authorized caller.
      if (!unix && !this.isAuthorized(req)) {
        const { ok, agent, version, pid, uptimeSec } = this.statusProvider.getPublicStatus?.()
          ?? { ok: true, agent: this.cfg.agent.id, version: getPackageVersion(), pid: process.pid, uptimeSec: Math.floor(process.uptime()) };
        return { ok, agent, version, pid, uptimeSec };
      }
      return this.statusProvider.getStatus();
    } },
    "GET /v1/tools/catalog": { handle: () => ({ tools: this.statusProvider.toolCatalog?.() ?? [] }) },
    "GET /v1/ledger": { handle: ({ url }) => ({
      entries: url.searchParams.get("unlinked") === "1" ? this.db.listUnlinkedUnresolvedOrchestrators()
        : this.db.listOrchestratorLedger({ unresolvedOnly: url.searchParams.get("unresolved") === "1" }),
    }) },
    "GET /v1/health/incidents": { handle: ({ url }) => {
      const options = { openOnly: url.searchParams.get("openOnly") === "1" };
      return { incidents: this.db.listHealthIncidents(options) };
    } },
    "POST /v1/health/incidents/close": { access: "unix", handle: async ({ req }) => {
      const { scopeKey, reason } = validate(incidentCloseInput, await this.readJsonBody(req), "Invalid incident close options");
      const closed = this.db.closeHealthIncident(scopeKey, { now: Date.now(), reason });
      if (!closed) throw new HttpError(404, `No active incident for ${scopeKey}`);
      this.statusProvider.onHealthIncidentClosed?.(closed);
      return { ok: true, closed };
    } },
    "GET /v1/deliveries": { access: "unix", handle: ({ url }) => {
      const states = url.searchParams.getAll("state");
      const invalid = states.filter((state) => !(pendingDeliveryStates as readonly string[]).includes(state));
      if (invalid.length) throw new HttpError(400, `invalid state: ${invalid.join(", ")} (expected ${pendingDeliveryStates.join(", ")})`);
      return { deliveries: this.db.listPendingDeliveries({
        ...(states.length && { states: states as typeof pendingDeliveryStates[number][] }),
        limit: url.searchParams.has("limit") ? queryLimit(url) : 0,
      }) };
    } },
    "POST /v1/deliveries/resolve": { access: "unix", handle: async ({ req }) => {
      const { operationId, resolution, note } = validate(deliveryResolveInput, await this.readJsonBody(req), "Invalid delivery resolution");
      const delivery = this.db.resolvePendingDelivery(operationId, resolution, { note, now: Date.now() });
      if (!delivery) throw new HttpError(404, `No unresolved delivery ${operationId}`);
      return { ok: true, resolved: true, delivery };
    } },
    "POST /v1/deliver": { access: "unix", handle: async ({ req, res }) => {
      const deliver = this.statusProvider.deliverMessage;
      if (!deliver) throw new HttpError(503, "deliver_unavailable");
      const input = validate(deliverInput, await this.readJsonBody(req), "Invalid delivery: medium, channelId and text are required");
      const abort = new AbortController();
      const onClose = () => { if (!res.writableEnded) abort.abort(new Error("HTTP client disconnected")); };
      res.once("close", onClose);
      try { return { ok: true, ...await deliver({ ...input, signal: abort.signal }) }; }
      finally { res.off("close", onClose); }
    } },
    "POST /v1/signals": { handle: async ({ req }) => {
      const bus = this.statusProvider.signals;
      if (!bus) throw new HttpError(404, "signals are unavailable");
      try { return bus.emitSync(await this.readJsonBody(req) as never); }
      catch (err) { throw err instanceof SignalInputError ? new HttpError(400, err.message) : err; }
    } },
    "GET /v1/signals": { handle: ({ url }) => {
      const after = Number(url.searchParams.get("after") ?? 0);
      if (!Number.isSafeInteger(after) || after < 0) throw new HttpError(400, "invalid after");
      const kinds = url.searchParams.getAll("kind");
      return { signals: this.db.listSignalsSince(after, { limit: queryLimit(url), kinds }) };
    } },
    "GET /v1/world-state": { handle: ({ url }) => ({ worldState: this.db.listWorldState({ prefix: url.searchParams.get("prefix") ?? undefined }) }) },
    "GET /v1/watches": { handle: ({ url }) => {
      const status = url.searchParams.get("status") ?? undefined;
      if (status !== undefined && !["active", "fired", "cancelled", "expired"].includes(status)) throw new HttpError(400, "invalid status");
      return { watches: this.db.listWatches({ objectiveId: url.searchParams.get("objectiveId") ?? undefined,
        status: status as "active" | undefined, limit: queryLimit(url) }).map(watchView) };
    } },
    "POST /v1/ledger/adopt": { access: "unix", handle: async ({ req }) => {
      const input = validate(ledgerAdoptionInput, await this.readJsonBody(req), "Invalid ledger adoption options");
      if (!input.runId.trim() || input.title?.trim() === "" || input.objective?.trim() === "" || input.originConversationId?.trim() === "") {
        throw new HttpError(400, "Run ID, title, objective and origin conversation must not be blank");
      }
      if (input.guardTools && !input.toolCeiling) throw new HttpError(400, "guardTools requires an explicit toolCeiling");
      if (this.statusProvider.getStatus().quiescing === true) throw new DaemonDrainingError();
      try { return this.adoptLedger(input); }
      catch (err) { throw objectiveConflict(err); }
    } },
    "POST /v1/ledger/resolve": { handle: async ({ req }) => {
      const { runId, resolution, note } = validate(ledgerResolutionInput, await this.readJsonBody(req), "invalid ledger resolution");
      if (!runId.trim()) throw new HttpError(400, "invalid ledger resolution");
      const receipt = this.db.resolveLedgerEntry(runId, resolution, note);
      if (!receipt) throw new HttpError(404, "run_not_found");
      return receipt;
    } },
    "POST /v1/ledger/sweep": { handle: ({ req }) => {
      const subagents = this.statusProvider.subagents;
      if (!subagents) throw new HttpError(503, "ledger_sweep_unavailable");
      req.resume();
      return subagents.sweepLedger();
    } },
    "GET /v1/sessions": { handle: ({ url }) => ({ sessions: this.db.listSessions(queryLimit(url)) }) },
    "GET /v1/sessions/by-key": { handle: ({ url }) => {
      const key = url.searchParams.get("key");
      if (!key) throw new HttpError(400, "key is required");
      return this.sessionSnapshot(this.db.getSessionByKey(key), queryLimit(url));
    } },
    "GET /v1/sessions/:id": { handle: ({ id, url }) => {
      const key = decodeRouteId(id, "session");
      return this.sessionSnapshot(this.db.getSessionById(key) ?? this.db.getSessionByKey(key), queryLimit(url));
    } },
    [`${reloadIpc.method} ${reloadIpc.path}`]: { handle: async ({ req }) => {
      if (!this.statusProvider.reloadConfig) throw new HttpError(503, "config_reload_unavailable");
      req.resume();
      return { ok: true, ...await this.statusProvider.reloadConfig() } satisfies ReloadResponse;
    } },
    "POST /v1/quiesce": { handle: async ({ req, res }) => {
      if (!this.statusProvider.quiesce) throw new HttpError(503, "quiesce_unavailable");
      const { leaseMs, leaseToken: rawLeaseToken, stopPid } = await this.readJsonBody(req);
      if (leaseMs !== undefined && !isDuration(leaseMs)) {
        throw new HttpError(400, "leaseMs must be a non-negative timer duration (0 = no expiry)");
      }
      const leaseToken = leaseTokenParam(rawLeaseToken);
      if (leaseMs === 0 && leaseToken === undefined) {
        throw new HttpError(400, "leaseToken is required when leaseMs is 0");
      }
      if (stopPid !== undefined && (typeof stopPid !== "number" || !Number.isSafeInteger(stopPid) || stopPid <= 0 || leaseMs !== 0)) {
        throw new HttpError(400, "stopPid must be a positive PID and requires a non-expiring lease");
      }
      const result = this.statusProvider.quiesce({ leaseMs, leaseToken, stopPid });
      this.sendJson(res, result.ok ? 200 : 409, result);
    } },
    "POST /v1/unquiesce": { handle: async ({ req, res }) => {
      if (!this.statusProvider.unquiesce) throw new HttpError(503, "quiesce_unavailable");
      const { leaseToken } = await this.readJsonBody(req);
      const result = this.statusProvider.unquiesce({ leaseToken: leaseTokenParam(leaseToken) });
      this.sendJson(res, result.ok ? 200 : 409, result);
    } },
    "POST /v1/turns": { handle: (context) => this.runTurn(context) },
    "POST /v1/cli/settle": { access: "unix", handle: async ({ req }) => {
      const sessionId = String((await this.readJsonBody(req)).sessionId ?? "");
      if (!sessionId) throw new HttpError(400, "sessionId is required");
      return { replies: await this.statusProvider.settleCliSession?.(sessionId) ?? [] };
    } },
    "POST /v1/plugins/:id/rpc/:method": { handle: (context) => this.callPluginRpc(context) },
    "GET /v1/cron": { access: "unix", handle: () => this.cron().listJobs(true).map(job => serializeConfiguredCronJob(this.cfg, job)) },
    "GET /v1/cron/runs": { access: "unix", handle: ({ url }) => this.db.listCronRuns(url.searchParams.get("jobId") ?? undefined, queryLimit(url)) },
    "GET /v1/cron/:id/runs": { access: "unix", handle: ({ id, url }) =>
      this.db.listCronRuns(decodeRouteId(id, "cron job"), queryLimit(url)) },
    "POST /v1/cron/upsert": { access: "unix", handle: async ({ req }) => {
      const cron = this.cron();
      const body = await this.readJsonBody(req);
      try { return serializeConfiguredCronJob(this.cfg, cron.saveCliJob(parseCronJobPatch(body))); }
      catch (err) { throw new HttpError(400, errorMessage(err)); }
    } },
    "POST /v1/cron/run": { access: "unix", handle: async ({ req }) => {
      const cron = this.cron();
      const { jobId } = await this.readJsonBody(req);
      return cron.runNow(String(jobId ?? ""));
    } },
    "POST /v1/cron/:id/test": { access: "unix", handle: async ({ req, id }) => {
      const cron = this.cron();
      const input = validate(cronTestInput, await this.readJsonBody(req), "Invalid cron test options");
      const jobId = decodeRouteId(id, "cron job");
      if (!this.db.getCronJob(jobId)) throw new HttpError(404, `Cron job not found: ${jobId}`);
      return cron.testJob(jobId, input);
    } },
    "GET /v1/objectives": { access: "unix", handle: ({ url }) => this.objectives().list({
      all: url.searchParams.get("all") === "1", limit: url.searchParams.has("limit") ? queryLimit(url) : 0,
    }) },
    "GET /v1/objectives/:id": { access: "unix", handle: ({ id }) => {
      const objectiveId = decodeRouteId(id, "objective");
      const detail = this.objectives().get(objectiveId);
      if (!detail) throw new HttpError(404, `Objective not found: ${objectiveId}`);
      return detail;
    } },
    "POST /v1/objectives/sweep": { access: "unix", handle: ({ req }) => {
      const objectives = this.objectives();
      req.resume();
      return objectives.sweep();
    } },
    "POST /v1/objectives/:id/close": { access: "unix", handle: async ({ req, id }) => {
      const objectives = this.objectives();
      const { status, note } = validate(objectiveCloseInput, await this.readJsonBody(req), "Invalid objective close options");
      try { return await objectives.close(decodeRouteId(id, "objective"), { status, note }); }
      catch (err) { throw objectiveConflict(err); }
    } },
    "POST /v1/steer": { handle: async ({ req }) => {
      const { sessionId, text } = await this.readJsonBody(req);
      return { ok: await this.engine.steer(String(sessionId ?? ""), String(text ?? "")) };
    } },
    "POST /v1/abort": { handle: async ({ req }) => {
      const { sessionId } = await this.readJsonBody(req);
      return { ok: await this.engine.abort(String(sessionId ?? "")) };
    } },
  };

  private adoptLedger({ runId, title, objective, originConversationId, toolCeiling, guardTools }: LedgerAdoptionRequest):
    ReturnType<StateDb["adoptLegacyOrchestrator"]> {
    const run = this.db.getChildRun(runId);
    if (!run || !isLedgerOrchestrator(run)) throw new HttpError(404, `Unknown orchestrator run ${runId}`);
    if (run.objectiveId) {
      const linked = this.db.getObjective(run.objectiveId);
      if (!linked) throw new HttpError(409, `Orchestrator run ${runId} has a missing linked objective`);
      return { objective: linked, created: false };
    }
    if (run.resolution != null) throw new HttpError(409, `Orchestrator run ${runId} is already resolved`);

    const parent = this.db.getSessionById(run.parentSessionId);
    const telemetry: Partial<NonNullable<typeof run.telemetry>> = run.telemetry ?? {};
    const { spawnerPrincipal, spawnerLane, assignedPolicyName, policyName } = telemetry;
    // Explicit operator override of the origin: the named conversation must exist; the origin identity is derived
    // from that durable conversation row, never from request input.
    const overrideConversation = originConversationId === undefined ? undefined : this.db.getConversation(originConversationId.trim());
    if (originConversationId !== undefined && !overrideConversation) {
      throw new HttpError(404, `Unknown origin conversation ${originConversationId}`);
    }
    const conversation = overrideConversation ?? (parent && this.db.getConversation(parent.conversationId));
    const originPrincipal: Principal | undefined = overrideConversation ? {
      medium: overrideConversation.medium, chatType: overrideConversation.chatType as Principal["chatType"],
      ...(overrideConversation.accountId !== null && { accountId: overrideConversation.accountId }),
      ...(overrideConversation.nativeChannelId !== null && { channelId: overrideConversation.nativeChannelId }),
      ...(overrideConversation.threadId !== null && { threadId: overrideConversation.threadId }),
      ...(overrideConversation.chatType === "direct" && overrideConversation.nativePeerId !== null && { userId: overrideConversation.nativePeerId }),
    } : telemetry.originPrincipal;
    // Explicit operator override of the ceiling: only known tools, guards within it, and never owner authority.
    let ceiling = toolCeiling === undefined
      ? readAuthoritySnapshot({ allowed: telemetry.toolCap, guarded: telemetry.guardTools, isOwner: spawnerPrincipal?.isOwner })
      : undefined;
    if (toolCeiling !== undefined) {
      const known = new Set((this.statusProvider.toolCatalog?.() ?? []).map(({ name }) => name));
      const unknown = [...toolCeiling, ...guardTools ?? []].filter((name) => !known.has(name));
      if (unknown.length) throw new HttpError(400, `Unknown tool(s) in the override ceiling: ${unknown.slice(0, 10).join(", ")}`);
      const allowed = new Set(toolCeiling);
      if (guardTools?.some((name) => !allowed.has(name))) throw new HttpError(400, "guardTools must be within toolCeiling");
      ceiling = { allowed, guarded: new Set(guardTools ?? []), isOwner: false };
    }
    const ceilingSpawner = toolCeiling !== undefined ? (spawnerPrincipal?.medium ? spawnerPrincipal : originPrincipal) : spawnerPrincipal;
    const ceilingLane = spawnerLane ?? (toolCeiling !== undefined ? "user" : undefined);
    const toolConstraints = telemetry.toolConstraints ?? (toolCeiling !== undefined ? [] : undefined);
    // The operator authorizes adoption, not a new execution identity or tool grant.
    if (!conversation || !originPrincipal || originPrincipal.medium !== conversation.medium ||
        originPrincipal.chatType !== conversation.chatType || (originPrincipal.accountId ?? null) !== conversation.accountId ||
        (originPrincipal.channelId ?? null) !== conversation.nativeChannelId || (originPrincipal.threadId ?? null) !== conversation.threadId ||
        (originPrincipal.chatType === "direct" && (originPrincipal.userId ?? null) !== conversation.nativePeerId) ||
        !ceiling || !ceilingSpawner?.medium || !ceilingLane || !Array.isArray(toolConstraints) ||
        !toolConstraints.every(constraint => constraint?.principal?.medium && constraint.lane)) {
      throw new HttpError(409, `Orchestrator run ${runId} lacks a provable origin or tool ceiling; an explicit operator override is required`
        + " (--origin-conversation, --tool-ceiling)");
    }
    return this.db.adoptLegacyOrchestrator(runId, {
      title: title ?? (run.label.trim() || runId), objective: objective ?? (run.task.trim() || run.label.trim() || runId),
      originConversationId: conversation.conversationId, originMedium: conversation.medium, originChatType: conversation.chatType,
      originAccountId: conversation.accountId, originChannelId: conversation.nativeChannelId, originThreadId: conversation.threadId,
      originPrincipal: rawPrincipal(originPrincipal), authorityCeiling: {
        spawnerPrincipal: { ...rawPrincipal(ceilingSpawner), isOwner: ceiling.isOwner }, spawnerLane: ceilingLane,
        toolCap: [...ceiling.allowed], guardTools: [...ceiling.guarded], toolConstraints: toolConstraints.map(rawAuthority),
        assignedPolicyName, policyName,
      }, now: Date.now(), author: originConversationId !== undefined || toolCeiling !== undefined ? "operator:cli:override" : "operator:cli",
    });
  }

  private sessionSnapshot(session: ReturnType<StateDb["getSessionById"]>, limit: number) {
    const snapshot = session && this.transcripts.readActiveBranch(session.sessionId, { limit, tail: true, forContext: true });
    if (!snapshot) throw new HttpError(404, "session_not_found");
    return snapshot;
  }

  private cron(): NonNullable<ApiStatusProvider["cron"]> {
    const cron = this.statusProvider.cron;
    if (!cron) throw new HttpError(404, "not_found");
    return cron;
  }

  private objectives(): ObjectivesOperatorApi {
    const objectives = this.statusProvider.objectives;
    if (!objectives) throw new HttpError(404, "not_found");
    return objectives;
  }

  private async callPluginRpc({ req, res, id, rpcMethod }: RequestContext): Promise<void> {
    const sendError = (status: number, code: string, message: string) =>
      this.sendJson(res, status, { ok: false, error: { code, message } });
    const reqAbort = new AbortController();
    const onClose = () => { if (!res.writableEnded) reqAbort.abort(new Error("RPC client disconnected")); };
    res.once("close", onClose);
    try {
      const pluginId = decodeRouteId(id, "plugin");
      const method = decodeRouteId(rpcMethod, "RPC method");
      const body = await this.readJsonBody(req);
      if (res.writableEnded || res.destroyed) return;
      if (!Object.hasOwn(body, "params") || Object.keys(body).length !== 1) {
        throw new HttpError(400, 'Expected a JSON object with a "params" field');
      }
      const call = await this.statusProvider.invokePluginRpc?.(pluginId, method, body.params, reqAbort.signal);
      if (res.writableEnded || res.destroyed) return;
      if (!call) {
        sendError(404, "rpc_not_found", "Plugin or RPC method not found");
        return;
      }
      this.sendJson(res, 200, { ok: true, result: call.result ?? null });
    } catch (err) {
      if (res.writableEnded || res.destroyed) return;
      if (err instanceof DaemonDrainingError) {
        sendError(409, err.code, err.message);
        return;
      }
      const clientError = err instanceof HttpError ? err.status === 400
        : err instanceof Error && "status" in err && err.status === 400;
      const code = err instanceof Error && "code" in err && typeof err.code === "string"
        ? err.code : clientError ? "invalid_params" : "rpc_failed";
      sendError(clientError ? 400 : 500, code, errorMessage(err));
    } finally {
      res.off("close", onClose);
    }
  }

  private async runTurn({ req, res, unix }: RequestContext) {
    const abort = new AbortController();
    const onDisconnect = () => { if (!res.writableEnded) abort.abort(new Error("HTTP client disconnected")); };
    // A fully read request also closes; only an incomplete request or response disconnects the turn.
    req.once("close", () => { if (!req.complete) onDisconnect(); });
    res.once("close", onDisconnect);
    const body = await this.readJsonBody(req);
    if (abort.signal.aborted || res.destroyed) return;
    const cli = unix && body.lane === "cli";
    const prompt = String(body.prompt ?? "");
    if (!prompt.trim()) throw new HttpError(400, "prompt is required");
    const thinking = body.thinkingLevel ?? body.thinking;
    const thinkingLevel = thinkingLevels.find((level) => level === thinking);
    if (thinking != null && !thinkingLevel) {
      throw new HttpError(400, `thinking must be one of: ${thinkingLevels.join(", ")}`);
    }
    const timeoutSec = body.timeoutSec;
    if (timeoutSec !== undefined && !isDuration(timeoutSec, 1000)) {
      throw new HttpError(400, "timeoutSec must be non-negative and finite (0 = unlimited)");
    }
    const sessionKey = String(body.sessionKey ?? body.conversationKey ?? `api:${crypto.randomUUID()}`);
    const str = (value: unknown) => value ? String(value) : undefined;
    const principal: Principal = cli ? {
      medium: "cli", userId: str(body.userId) ?? "cli", chatType: "direct",
    } : {
      medium: "api",
      senderVerified: false,
      userId: str(body.userId),
      userName: str(body.userName),
      channelId: str(body.channelId),
      threadId: str(body.threadId),
      chatType: "internal",
    };
    const runner = str(body.runner) ?? str(body.backend);
    const model = str(body.model);
    // The private socket attests operator access; a request body's userId and lane do not.
    if (runner || model) {
      const operator: Principal = cli ? principal : { medium: "cli", userId: "cli", chatType: "direct" };
      if (!unix || !this.engine.resolveToolPolicy(operator, "cli").isOwner) {
        throw new HttpError(403, "Only an owner may override the runner or model");
      }
    }
    return this.engine.runTurn({
      sessionKey, lane: cli ? "cli" : "api", prompt: cli ? prompt : prompt.trim(), principal,
      runner, model, thinkingLevel, timeoutSec, signal: abort.signal,
      // A caller that names its runner/model pinned that route: no inherited runtime.fallbacks.
      ...((runner || model) && { explicitPin: true }),
    });
  }

  private async handleRequest(req: http.IncomingMessage, res: http.ServerResponse, unix: boolean): Promise<void> {
    try {
      const url = new URL(req.url ?? "/", "http://localhost");
      if (req.headers.origin !== undefined) throw new HttpError(403, "origin_not_allowed");
      const bodylessQuiesce = (url.pathname === "/v1/quiesce" || url.pathname === "/v1/unquiesce") &&
        req.headers["transfer-encoding"] === undefined &&
        (req.headers["content-length"] === undefined || req.headers["content-length"] === "0");
      if (req.method === "POST" && !bodylessQuiesce &&
          req.headers["content-type"]?.split(";")[0].trim().toLowerCase() !== "application/json") {
        throw new HttpError(415, "application_json_required");
      }
      const cronRoute = /^\/v1\/cron\/([^/]+)\/(test|runs)$/.exec(url.pathname);
      const sessionId = /^\/v1\/sessions\/([^/]+)$/.exec(url.pathname)?.[1];
      const rpcRoute = /^\/v1\/plugins\/([^/]+)\/rpc\/([^/]+)$/.exec(url.pathname);
      const objectiveRoute = /^\/v1\/objectives\/([^/]+)(\/close)?$/.exec(url.pathname);
      const id = rpcRoute?.[1] ?? cronRoute?.[1] ?? objectiveRoute?.[1] ?? sessionId;
      const pathname = rpcRoute ? "/v1/plugins/:id/rpc/:method" : cronRoute ? `/v1/cron/:id/${cronRoute[2]}`
        : objectiveRoute ? `/v1/objectives/:id${objectiveRoute[2] ?? ""}`
        : sessionId !== undefined ? "/v1/sessions/:id" : url.pathname;
      const route = this.routes[`${req.method} ${url.pathname}`] ?? this.routes[`${req.method} ${pathname}`];
      if (!unix && route?.access !== "public" && !this.isAuthorized(req)) throw new HttpError(401, "unauthorized");
      if (!route || (route.access === "unix" && !unix)) throw new HttpError(404, "not_found");
      const result = await route.handle({ req, res, url, unix, id, rpcMethod: rpcRoute?.[2] });
      if (result !== undefined) this.sendJson(res, 200, result);
    } catch (err) {
      if (err instanceof DaemonDrainingError) {
        this.sendJson(res, 409, { error: err.message, code: err.code, busy: true, retryable: err.retryable });
      } else {
        this.sendJson(res, err instanceof HttpError ? err.status : 500, { error: errorMessage(err), ...(err instanceof HttpError && err.body) });
      }
    }
  }
}
