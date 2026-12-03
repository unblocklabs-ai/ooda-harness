import fs from "node:fs";
import http from "node:http";
import type { ListenOptions } from "node:net";
import type { OodaEngine } from "../core/engine.ts";
import type { StateDb } from "../store/db.ts";
import type { OodaConfig, Principal, ThinkingLevel } from "../types.ts";

export interface ApiStatusProvider {
  getExtraStatus(): Record<string, unknown>;
  reloadConfig?(): Promise<{ restartRequired: string[] }>;
}

function bind(server: http.Server, options: ListenOptions): Promise<void> {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(options, () => {
      server.off("error", reject);
      resolve();
    });
  });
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

    const handler = (req: http.IncomingMessage, res: http.ServerResponse) => {
      void this.handleRequest(req, res);
    };

    let boundPort: number | null = null;
    if (this.cfg.api.port >= 0) {
      this.httpServer = http.createServer(handler);
      await bind(this.httpServer, { port: this.cfg.api.port, host: this.cfg.api.host });
      const addr = this.httpServer.address();
      boundPort = typeof addr === "object" && addr ? addr.port : this.cfg.api.port;
    }

    let boundSocket: string | null = null;
    const socketPath = this.cfg.api.socketPath;
    if (socketPath) {
      this.unixServer = http.createServer(handler);
      await bind(this.unixServer, { path: socketPath });
      try {
        fs.chmodSync(socketPath, 0o600);
      } catch {
        // Ignore chmod failure on platforms without Unix permissions.
      }
      boundSocket = socketPath;
    }

    return { port: boundPort, socketPath: boundSocket };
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
    if (!token) return true;
    const auth = req.headers.authorization ?? "";
    return auth === `Bearer ${token}`;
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
  ): Promise<void> {
    try {
      const url = new URL(req.url ?? "/", "http://localhost");
      if (req.method === "GET" && url.pathname === "/healthz") {
        this.sendJson(res, 200, { ok: true, agent: this.cfg.agent.id, pid: process.pid });
        return;
      }

      if (!this.isAuthorized(req)) {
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
          ...(this.statusProvider?.getExtraStatus() ?? {}),
        });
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
        const body = await this.readJsonBody(req);
        const prompt = String(body.prompt ?? "").trim();
        if (!prompt) {
          this.sendJson(res, 400, { error: "prompt is required" });
          return;
        }
        const sessionKey = String(body.sessionKey ?? body.conversationKey ?? `api:${crypto.randomUUID()}`);
        const principal: Principal = {
          medium: "api",
          userId: body.userId ? String(body.userId) : undefined,
          userName: body.userName ? String(body.userName) : undefined,
          channelId: body.channelId ? String(body.channelId) : undefined,
          threadId: body.threadId ? String(body.threadId) : undefined,
          chatType: "internal",
        };
        const result = await this.engine.runTurn({
          sessionKey,
          lane: "api",
          prompt,
          principal,
          runner: body.runner ? String(body.runner) : body.backend ? String(body.backend) : undefined,
          model: body.model ? String(body.model) : undefined,
          thinkingLevel: body.thinkingLevel
            ? (String(body.thinkingLevel) as ThinkingLevel)
            : undefined,
        });
        this.sendJson(res, 200, result);
        return;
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
