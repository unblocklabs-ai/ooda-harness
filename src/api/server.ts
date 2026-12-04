import fs from "node:fs";
import http from "node:http";
import { createConnection, type ListenOptions } from "node:net";
import { dirname } from "node:path";
import { Type } from "typebox";
import { Check } from "typebox/value";
import { thinkingLevelSchema, thinkingLevels } from "../config.ts";
import type { OodaEngine } from "../core/engine.ts";
import { isDuration } from "../core/timer.ts";
import { serializeCronJob, type CronScheduler } from "../cron/scheduler.ts";
import type { StateDb } from "../store/db.ts";
import type { SubagentManager } from "../subagents/manager.ts";
import { orchestratorResolutionSchema } from "../subagents/tools.ts";
import { cronDeliveryModes, cronPayloadKinds, cronScheduleKinds, cronTriggerErrorModes, type OodaConfig, type Principal } from "../types.ts";

export interface ApiStatusProvider {
  getExtraStatus(): Record<string, unknown>;
  reloadConfig?(): Promise<{ reloaded: string[]; restartRequired: string[]; failedPlugins: string[] }>;
  cron?: Pick<CronScheduler, "runNow" | "testJob" | "listJobs" | "saveCliJob">;
  subagents?: Pick<SubagentManager, "sweepLedger">;
}

const string = Type.Optional(Type.String());
const ledgerResolutionInput = Type.Object({
  runId: Type.String({ minLength: 1 }), resolution: orchestratorResolutionSchema,
  note: Type.Optional(Type.Union([Type.String(), Type.Null()])),
}, { additionalProperties: false });
const cliCronJob = Type.Object({
  id: string, name: string, scheduleExpr: string, payloadText: string, createdBy: string,
  deliveryMedium: string, deliveryChannel: string, deliveryThreadTs: string, triggerScript: string,
  scheduleKind: Type.Optional(Type.Union(cronScheduleKinds.map((value) => Type.Literal(value)))),
  payloadKind: Type.Optional(Type.Union(cronPayloadKinds.map((value) => Type.Literal(value)))),
  deliveryMode: Type.Optional(Type.Union(cronDeliveryModes.map((value) => Type.Literal(value)))),
  triggerOnError: Type.Optional(Type.Union(cronTriggerErrorModes.map((value) => Type.Literal(value)))),
  thinking: Type.Optional(Type.Union([thinkingLevelSchema, Type.Null()])),
}, { additionalProperties: false });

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
  private readonly statusProvider?: ApiStatusProvider;

  constructor(
    cfg: OodaConfig,
    engine: OodaEngine,
    db: StateDb,
    statusProvider?: ApiStatusProvider,
  ) {
    this.cfg = cfg;
    this.engine = engine;
    this.db = db;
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
    return JSON.parse(raw) as Record<string, unknown>;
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

  private async handleRequest(
    req: http.IncomingMessage,
    res: http.ServerResponse,
    unix: boolean,
  ): Promise<void> {
    try {
      const url = new URL(req.url ?? "/", "http://localhost");
      if (req.headers.origin !== undefined) {
        this.sendJson(res, 403, { error: "origin_not_allowed" });
        return;
      }
      if (req.method === "POST" && req.headers["content-type"]?.split(";")[0].trim().toLowerCase() !== "application/json") {
        this.sendJson(res, 415, { error: "application_json_required" });
        return;
      }
      const readOnly = req.method === "GET";
      if (readOnly && (url.pathname === "/health" || url.pathname === "/healthz")) {
        this.sendJson(res, 200, { ok: true, agent: this.cfg.agent.id, pid: process.pid });
        return;
      }

      if (!unix && !(readOnly && url.pathname === "/status") && !this.isAuthorized(req)) {
        this.sendJson(res, 401, { error: "unauthorized" });
        return;
      }

      if (req.method === "GET" && url.pathname === "/status") {
        this.sendJson(res, 200, {
          ok: true,
          agent: this.cfg.agent.id,
          backend: this.cfg.runtime.backend,
          model: this.cfg.runtime.model,
          activeConversations: this.engine.queue.activeKeys(),
          sessionsCount: this.db.countSessions(),
          cronJobsCount: this.db.listCronJobs(true).length,
          unresolvedOrchestrators: this.db.countUnresolvedOrchestrators(),
          ...(this.statusProvider?.getExtraStatus() ?? {}),
        });
        return;
      }

      if (req.method === "GET" && url.pathname === "/v1/ledger") {
        const entries = this.db.listOrchestratorLedger({ unresolvedOnly: url.searchParams.get("unresolved") === "1" });
        this.sendJson(res, 200, { entries });
        return;
      }

      if (req.method === "POST" && url.pathname === "/v1/ledger/resolve") {
        const input = await this.readJsonBody(req);
        if (!Check(ledgerResolutionInput, input) || !input.runId.trim()) {
          this.sendJson(res, 400, { error: "invalid ledger resolution" });
          return;
        }
        const { runId, resolution, note } = input;
        const entry = this.db.resolveChildRun(runId, resolution, note);
        if (!entry) this.sendJson(res, 404, { error: "run_not_found" });
        else this.sendJson(res, 200, { resolved: true, runId, resolution, note: entry.resolutionNote });
        return;
      }

      if (req.method === "POST" && url.pathname === "/v1/ledger/sweep") {
        const subagents = this.statusProvider?.subagents;
        if (!subagents) this.sendJson(res, 503, { error: "ledger_sweep_unavailable" });
        else {
          // Drain the request before returning so Unix keep-alive can reuse the connection.
          req.resume();
          this.sendJson(res, 200, await subagents.sweepLedger());
        }
        return;
      }

      if (req.method === "GET" && url.pathname === "/v1/sessions") {
        const limit = Number(url.searchParams.get("limit") ?? 50);
        if (!Number.isSafeInteger(limit) || limit < 0) {
          this.sendJson(res, 400, { error: "invalid limit" });
          return;
        }
        this.sendJson(res, 200, { sessions: this.db.listSessions(limit) });
        return;
      }

      if (req.method === "POST" && url.pathname === "/v1/reload") {
        if (!this.statusProvider?.reloadConfig) {
          this.sendJson(res, 503, { error: "config_reload_unavailable" });
          return;
        }
        this.sendJson(res, 200, { ok: true, ...await this.statusProvider.reloadConfig() });
        return;
      }

      if (req.method === "POST" && url.pathname === "/v1/turns") {
        const abort = new AbortController();
        const onDisconnect = () => { if (!res.writableEnded) abort.abort(new Error("HTTP client disconnected")); };
        // IncomingMessage also closes on a fully read request. Only a premature
        // request close or an unfinished response close is a disconnect.
        req.once("close", () => { if (!req.complete) onDisconnect(); });
        res.once("close", onDisconnect);
        const body = await this.readJsonBody(req);
        if (abort.signal.aborted || res.destroyed) return;
        const cli = unix && body.lane === "cli";
        const prompt = String(body.prompt ?? "");
        if (!prompt.trim()) {
          this.sendJson(res, 400, { error: "prompt is required" });
          return;
        }
        const thinking = body.thinkingLevel ?? body.thinking;
        const thinkingLevel = thinkingLevels.find((level) => level === thinking);
        if (thinking != null && !thinkingLevel) {
          this.sendJson(res, 400, { error: `thinking must be one of: ${thinkingLevels.join(", ")}` });
          return;
        }
        const timeoutSec = body.timeoutSec;
        if (timeoutSec !== undefined && !isDuration(timeoutSec, 1000)) {
          this.sendJson(res, 400, { error: "timeoutSec must be non-negative and finite (0 = unlimited)" });
          return;
        }
        const sessionKey = String(body.sessionKey ?? body.conversationKey ?? `api:${crypto.randomUUID()}`);
        const principal: Principal = cli ? {
          medium: "cli", userId: body.userId ? String(body.userId) : "cli", chatType: "direct",
        } : {
          medium: "api",
          userId: body.userId ? String(body.userId) : undefined,
          userName: body.userName ? String(body.userName) : undefined,
          channelId: body.channelId ? String(body.channelId) : undefined,
          threadId: body.threadId ? String(body.threadId) : undefined,
          chatType: "internal",
        };
        const result = await this.engine.runTurn({
          sessionKey,
          lane: cli ? "cli" : "api",
          prompt: cli ? prompt : prompt.trim(),
          principal,
          runner: body.runner ? String(body.runner) : body.backend ? String(body.backend) : undefined,
          model: body.model ? String(body.model) : undefined,
          thinkingLevel,
          timeoutSec,
          signal: abort.signal,
        });
        this.sendJson(res, 200, result);
        return;
      }

      const cron = unix ? this.statusProvider?.cron : undefined;
      if (cron && req.method === "GET" && url.pathname === "/v1/cron") {
        this.sendJson(res, 200, cron.listJobs(true).map(serializeCronJob));
        return;
      }
      if (cron && req.method === "POST" && url.pathname === "/v1/cron/upsert") {
        try {
          const job = await this.readJsonBody(req);
          if (!Check(cliCronJob, job)) throw new Error("Invalid cron job fields");
          this.sendJson(res, 200, serializeCronJob(cron.saveCliJob(job)));
        } catch (err) {
          this.sendJson(res, 400, { error: err instanceof Error ? err.message : String(err) });
        }
        return;
      }
      if (cron && req.method === "POST" && url.pathname === "/v1/cron/run") {
        const { jobId } = await this.readJsonBody(req);
        this.sendJson(res, 200, await cron.runNow(String(jobId ?? "")));
        return;
      }

      if (cron && req.method === "POST") {
        const match = /^\/v1\/cron\/([^/]+)\/test$/.exec(url.pathname);
        if (match) {
          const body = await this.readJsonBody(req);
          if (!body || Array.isArray(body) || typeof body !== "object" ||
              (body.persistState !== undefined && typeof body.persistState !== "boolean") ||
              (body.sampleText !== undefined && typeof body.sampleText !== "string")) {
            this.sendJson(res, 400, { error: "Expected optional boolean persistState and string sampleText" });
            return;
          }
          let jobId: string;
          try { jobId = decodeURIComponent(match[1]); }
          catch {
            this.sendJson(res, 400, { error: "Malformed cron job ID" });
            return;
          }
          if (!this.db.getCronJob(jobId)) {
            this.sendJson(res, 404, { error: `Cron job not found: ${jobId}` });
            return;
          }
          const { persistState, sampleText } = body;
          this.sendJson(res, 200, await cron.testJob(jobId, { persistState, sampleText }));
          return;
        }
      }

      if (req.method === "POST" && url.pathname === "/v1/steer") {
        const body = await this.readJsonBody(req);
        const sessionId = String(body.sessionId ?? "");
        const text = String(body.text ?? "");
        const ok = await this.engine.steer(sessionId, text);
        this.sendJson(res, 200, { ok });
        return;
      }

      if (req.method === "POST" && url.pathname === "/v1/abort") {
        const { sessionId } = await this.readJsonBody(req);
        this.sendJson(res, 200, { ok: await this.engine.abort(String(sessionId ?? "")) });
        return;
      }

      this.sendJson(res, 404, { error: "not_found" });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      this.sendJson(res, 500, { error: msg });
    }
  }
}
