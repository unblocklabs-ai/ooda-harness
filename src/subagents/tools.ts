import { Type, type Static, type TObject } from "typebox";
import { Check } from "typebox/value";
import type { OodaEngine } from "../core/engine.ts";
import type { OodaTranscriptReader } from "../store/transcript-reader.ts";
import { omitBlankOptionalStrings, toolParameters } from "../tools/params.ts";
import type { HarnessTool, OodaConfig, SessionRecord, ToolCallContext, ToolExecutionResult } from "../types.ts";
import type { SubagentManager } from "./manager.ts";

function result(details: Record<string, unknown>): ToolExecutionResult {
  return { content: [{ type: "text", text: JSON.stringify(details) }], details };
}

function fail(text: string): ToolExecutionResult {
  return { content: [{ type: "text", text }], isError: true };
}

function tool<T extends TObject>(
  name: string, description: string, parameters: T,
  execute: (params: Static<T>, ctx: ToolCallContext) => Promise<ToolExecutionResult> | ToolExecutionResult,
): HarnessTool {
  return {
    name, label: name, description, parameters: toolParameters(parameters),
    async execute(raw, ctx) {
      const params = omitBlankOptionalStrings(raw, parameters.required);
      if (!Check(parameters, params)) return fail(`Invalid arguments for ${name}`);
      return execute(params, ctx);
    },
  };
}

const text = Type.String({ minLength: 1 });
const limit = Type.Optional(Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER }));
const targetFields = { sessionId: Type.Optional(text), sessionKey: Type.Optional(text) };

export function createSubagentAndSessionTools(
  subagents: SubagentManager, engine: OodaEngine, db: OodaTranscriptReader, cfg: OodaConfig,
): HarnessTool[] {
  function target(params: { sessionId?: string; sessionKey?: string }, ctx: ToolCallContext): SessionRecord | null {
    if (params.sessionId) return db.getSession(params.sessionId);
    if (params.sessionKey) return db.getSessionByKey(params.sessionKey);
    return db.getSession(ctx.sessionId);
  }

  return [
    tool("sessions_spawn", "Start an isolated background agent.", Type.Object({
      task: Type.String(), label: Type.Optional(text), model: Type.Optional(text),
      backend: Type.Optional(text),
      thinkingLevel: Type.Optional(Type.Union([
        Type.Literal("off"), Type.Literal("minimal"), Type.Literal("low"), Type.Literal("medium"),
        Type.Literal("high"), Type.Literal("xhigh"), Type.Literal("max"),
      ])),
    }), (params, ctx) => {
      if (!cfg.subagents.enabled) return fail("Subagents are disabled");
      if (!params.task.trim()) return fail("task is required");
      const { runId, childSessionId, status } = subagents.spawn({ ...params, parentSessionId: ctx.sessionId, principal: ctx.principal });
      return result({ runId, childSessionId, status });
    }),
    tool("subagents", "List, inspect, wait for, steer, or kill this session's child agents. Omit runId to wait for all.", Type.Object({
      action: Type.Union([Type.Literal("list"), Type.Literal("status"), Type.Literal("wait"), Type.Literal("steer"), Type.Literal("kill")]),
      runId: Type.Optional(text), text: Type.Optional(text),
      timeoutMs: Type.Optional(Type.Integer({ minimum: 0, maximum: 2_147_483_647 })),
    }), async ({ action, runId, text, timeoutMs }, ctx) => {
      if (action === "list") return result({ children: subagents.list(ctx.sessionId) });
      if (action === "wait" && !runId) {
        const children = subagents.list(ctx.sessionId);
        return result({ children: await Promise.all(children.map((child) => subagents.wait(child.runId, timeoutMs, ctx.signal))) });
      }
      if (!runId) return fail("runId is required");
      const child = subagents.get(runId);
      if (!child || child.parentSessionId !== ctx.sessionId) return fail(`Child run not found: ${runId}`);
      switch (action) {
        case "status": return result({ child });
        case "wait": return result({ child: await subagents.wait(runId, timeoutMs, ctx.signal) });
        case "steer": return text?.trim() && await subagents.steer(runId, text)
          ? result({ steered: true }) : fail("Steering requires a running child and nonempty text");
        case "kill": return await subagents.kill(runId) ? result({ killed: true }) : fail("Child is not running");
      }
    }),
    tool("sessions_list", "List recent sessions and whether a turn is active.", Type.Object({
      channel: Type.Optional(text), limit,
    }), ({ channel, limit }) => result({
      sessions: db.listSessions({ limit, medium: channel }).map((session) => ({ ...session, running: engine.isRunning(session.sessionId) })),
    })),
    tool("sessions_history", "Read recent canonical events on the active session branch.", Type.Object({
      ...targetFields, limit,
    }), async (params, ctx) => {
      const session = target(params, ctx);
      if (!session) return fail("Session not found");
      const events = db.readActiveBranch(session.sessionId)?.events ?? [];
      return result({ sessionId: session.sessionId, entries: events.slice(-(params.limit ?? 50)) });
    }),
    tool("sessions_send", "Queue a prompt in another session, or steer its active turn with mode=steer.", Type.Object({
      ...targetFields, text: Type.Optional(text), message: Type.Optional(text),
      mode: Type.Optional(Type.Union([Type.Literal("prompt"), Type.Literal("steer")])),
    }), async (params, ctx) => {
      if (!params.sessionId && !params.sessionKey) return fail("sessionId or sessionKey is required");
      const session = target(params, ctx);
      if (!session) return fail("Session not found");
      const prompt = params.text ?? params.message;
      if (!prompt?.trim()) return fail("text is required");
      if (params.mode === "steer") {
        return await engine.steer(session.sessionId, prompt)
          ? result({ sessionId: session.sessionId, status: "steered" }) : fail("Session is not accepting steering");
      }
      // Never hold the calling turn open while the target's keyed queue drains.
      void engine.runTurn({ sessionKey: session.sessionKey, lane: session.lane, prompt, principal: ctx.principal }).catch((err: unknown) => {
        console.error(`[sessions_send] ${session.sessionId}:`, err);
      });
      return result({ sessionId: session.sessionId, status: "queued" });
    }),
    tool("sessions_search", "Search session metadata and canonical events by case-insensitive text.", Type.Object({
      query: text, channel: Type.Optional(text), limit,
    }), async ({ query, channel, limit = 20 }) => {
      const needle = query.trim().toLowerCase();
      if (!needle) return fail("query is required");
      const results: Array<{ session: SessionRecord; matchedMetadata: boolean; entries: unknown[] }> = [];
      for (const session of db.listSessions({ medium: channel })) {
        const matchedMetadata = Object.values(session).some((value) => typeof value === "string" && value.toLowerCase().includes(needle));
        const entries = db.readActiveBranch(session.sessionId)?.events ?? [];
        const matches = entries.filter(({ payload }) => JSON.stringify(payload).toLowerCase().includes(needle));
        if (matchedMetadata || matches.length) results.push({ session, matchedMetadata, entries: matches });
        if (results.length === limit) break;
      }
      return result({ results });
    }),
    tool("session_status", "Inspect a session's backend, model, active state, and child count.", Type.Object(targetFields),
      async (params, ctx) => {
        const session = target(params, ctx);
        if (!session) return fail("Session not found");
        const child = session.parentSessionId ? subagents.list(session.parentSessionId)
          .find((run) => run.childSessionId === session.sessionId) : undefined;
        const backend = child?.runner ?? cfg.runtime.backend;
        return result({ session, backend, model: child?.model ?? cfg.runtime.model,
          running: engine.isRunning(session.sessionId), childCount: subagents.list(session.sessionId).length });
      }),
  ];
}
