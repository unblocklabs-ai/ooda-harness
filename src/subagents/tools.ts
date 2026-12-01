import { readFile } from "node:fs/promises";
import { Type, type Static, type TSchema } from "typebox";
import { Check } from "typebox/value";
import type { OodaEngine } from "../core/engine.ts";
import type { StateDb } from "../store/db.ts";
import type { HarnessTool, OodaConfig, SessionRecord, ToolCallContext, ToolExecutionResult } from "../types.ts";
import type { SubagentManager } from "./manager.ts";

function result(details: Record<string, unknown>): ToolExecutionResult {
  return { content: [{ type: "text", text: JSON.stringify(details) }], details };
}

function fail(text: string): ToolExecutionResult {
  return { content: [{ type: "text", text }], isError: true };
}

function tool<T extends TSchema>(
  name: string, description: string, parameters: T,
  execute: (params: Static<T>, ctx: ToolCallContext) => Promise<ToolExecutionResult> | ToolExecutionResult,
): HarnessTool {
  return {
    name, label: name, description, parameters,
    async execute(params, ctx) {
      if (!Check(parameters, params)) return fail(`Invalid arguments for ${name}`);
      return execute(params, ctx);
    },
  };
}

const text = Type.String({ minLength: 1 });
const limit = Type.Optional(Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER }));
const targetFields = { sessionId: Type.Optional(text), conversationKey: Type.Optional(text) };

interface TranscriptEntry {
  role: "user" | "assistant" | "tool";
  timestamp: string | number | null;
  text: string;
  toolName?: string;
  toolCalls?: Array<{ name: string; arguments: unknown }>;
}

function object(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

async function transcript(session: SessionRecord): Promise<{ entries: TranscriptEntry[]; model?: string }> {
  const entries: TranscriptEntry[] = [];
  let model: string | undefined;
  let file: string;
  try {
    file = await readFile(session.sessionFile, "utf8");
  } catch (err) {
    if (object(err) && err.code === "ENOENT") return { entries };
    throw err;
  }
  for (const line of file.split("\n")) {
    if (!line.trim()) continue;
    let entry: unknown;
    try {
      entry = JSON.parse(line);
    } catch {
      continue; // An active Pi writer may not have finished the last line yet.
    }
    if (!object(entry)) continue;
    if (entry.type === "model_change" && typeof entry.modelId === "string") model = entry.modelId;
    if (entry.type !== "message" || !object(entry.message)) continue;
    const { role, content, toolName, timestamp } = entry.message;
    if (role !== "user" && role !== "assistant" && role !== "toolResult") continue;
    if (role === "assistant" && typeof entry.message.model === "string") model = entry.message.model;
    const blocks = Array.isArray(content) ? content.filter(object) : [];
    const messageText = typeof content === "string" ? content : blocks.flatMap((block) =>
      block.type === "text" && typeof block.text === "string" ? [block.text] : block.type === "image" ? ["[image]"] : [],
    ).join("\n");
    const toolCalls = blocks.flatMap((block) => block.type === "toolCall" && typeof block.name === "string"
      ? [{ name: block.name, arguments: block.arguments }] : []);
    entries.push({
      role: role === "toolResult" ? "tool" : role,
      timestamp: typeof entry.timestamp === "string" ? entry.timestamp : typeof timestamp === "number" ? timestamp : null,
      text: messageText,
      ...(typeof toolName === "string" ? { toolName } : {}),
      ...(toolCalls.length ? { toolCalls } : {}),
    });
  }
  return { entries, model };
}

export function createSubagentAndSessionTools(
  subagents: SubagentManager, engine: OodaEngine, db: StateDb, cfg: OodaConfig,
): HarnessTool[] {
  function target(params: { sessionId?: string; conversationKey?: string }, ctx: ToolCallContext): SessionRecord | null {
    if (params.sessionId) return db.getSessionById(params.sessionId);
    if (params.conversationKey) return db.getSessionByKey(params.conversationKey);
    return db.getSessionById(ctx.sessionId);
  }

  return [
    tool("sessions_spawn", "Start an isolated background agent.", Type.Object({
      task: text, label: Type.Optional(text), model: Type.Optional(text),
      backend: Type.Optional(Type.Union([Type.Literal("pi"), Type.Literal("claude-cli"), Type.Literal("codex-cli")])),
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
      sessions: db.listSessions(limit, channel).map((session) => ({ ...session, running: engine.isRunning(session.sessionId) })),
    })),
    tool("sessions_history", "Read recent user, assistant, and tool messages from a Pi session.", Type.Object({
      ...targetFields, limit,
    }), async (params, ctx) => {
      const session = target(params, ctx);
      if (!session) return fail("Session not found");
      const { entries } = await transcript(session);
      return result({ sessionId: session.sessionId, entries: entries.slice(-(params.limit ?? 50)) });
    }),
    tool("sessions_send", "Queue a prompt in another session, or steer its active turn with mode=steer.", Type.Object({
      ...targetFields, text: Type.Optional(text), message: Type.Optional(text),
      mode: Type.Optional(Type.Union([Type.Literal("prompt"), Type.Literal("steer")])),
    }), async (params, ctx) => {
      if (!params.sessionId && !params.conversationKey) return fail("sessionId or conversationKey is required");
      const session = target(params, ctx);
      if (!session) return fail("Session not found");
      const prompt = params.text ?? params.message;
      if (!prompt?.trim()) return fail("text is required");
      if (params.mode === "steer") {
        return await engine.steer(session.sessionId, prompt)
          ? result({ sessionId: session.sessionId, status: "steered" }) : fail("Session is not accepting steering");
      }
      engine.getRunner(session.backend);
      // Never hold the calling turn open while the target's keyed queue drains.
      void engine.runTurn({ conversationKey: session.conversationKey, prompt, principal: ctx.principal }).catch((err: unknown) => {
        console.error(`[sessions_send] ${session.sessionId}:`, err);
      });
      return result({ sessionId: session.sessionId, status: "queued" });
    }),
    tool("sessions_search", "Search session metadata and Pi messages by case-insensitive text.", Type.Object({
      query: text, channel: Type.Optional(text), limit,
    }), async ({ query, channel, limit = 20 }) => {
      const needle = query.trim().toLowerCase();
      if (!needle) return fail("query is required");
      const results: Array<{ session: SessionRecord; matchedMetadata: boolean; entries: TranscriptEntry[] }> = [];
      for (const session of db.listSessions(-1, channel)) {
        const matchedMetadata = Object.values(session).some((value) => typeof value === "string" && value.toLowerCase().includes(needle));
        const { entries } = await transcript(session);
        const matches = entries.filter((entry) => entry.text.toLowerCase().includes(needle)
          || entry.toolName?.toLowerCase().includes(needle) || entry.toolCalls?.some((call) =>
            call.name.toLowerCase().includes(needle) || (JSON.stringify(call.arguments) ?? "").toLowerCase().includes(needle),
          ));
        if (matchedMetadata || matches.length) results.push({ session, matchedMetadata, entries: matches });
        if (results.length === limit) break;
      }
      return result({ results });
    }),
    tool("session_status", "Inspect a session's backend, model, active state, and child count.", Type.Object(targetFields),
      async (params, ctx) => {
        const session = target(params, ctx);
        if (!session) return fail("Session not found");
        const { model } = await transcript(session);
        const child = session.parentSessionId ? subagents.list(session.parentSessionId)
          .find((run) => run.childSessionId === session.sessionId) : undefined;
        const defaultModel = session.backend === "pi" ? cfg.runtime.model
          : session.backend === "claude-cli" ? cfg.runtime.claudeCli.model : cfg.runtime.codexCli.model;
        return result({ session, backend: session.backend, model: model ?? child?.model ?? defaultModel,
          running: engine.isRunning(session.sessionId), childCount: subagents.list(session.sessionId).length });
      }),
  ];
}
