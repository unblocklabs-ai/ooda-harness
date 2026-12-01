import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import type { ChatPostMessageArguments, WebAPICallResult, WebClient } from "@slack/web-api";
import { Type } from "typebox";
import { expandHome } from "../../config.ts";
import type { StateDb } from "../../store/db.ts";
import type { HarnessTool, OodaConfig, SlackConfig, ToolCallContext, ToolExecutionResult } from "../../types.ts";
import type { SlackFile } from "./classify.ts";

export interface SlackToolClient {
  chat: Pick<WebClient["chat"], "postMessage" | "update" | "delete">;
  conversations: Pick<WebClient["conversations"], "history" | "replies" | "open">;
  reactions: Pick<WebClient["reactions"], "add" | "get">;
  users: Pick<WebClient["users"], "info" | "list">;
  files: Pick<WebClient["files"], "info" | "uploadV2">;
}

export type SlackBlocks = Extract<ChatPostMessageArguments, { blocks: unknown }>["blocks"];
type Delivery = (channel: string, threadTs?: string, messageTs?: string) => void;
const toolDeliveries = new WeakMap<SlackToolClient, Set<Delivery>>();

export function observeSlackToolDeliveries(client: SlackToolClient, listener: Delivery): () => void {
  const listeners = toolDeliveries.get(client) ?? new Set<Delivery>();
  listeners.add(listener);
  toolDeliveries.set(client, listeners);
  return () => listeners.delete(listener);
}

export function boundedText(text: string, limit: number): string {
  if (text.length <= limit) return text;
  return `${text.slice(0, limit - 1).replace(/[\uD800-\uDBFF]$/, "")}…`;
}

export function plainSection(text: string): SlackBlocks[number] {
  return { type: "section", text: { type: "plain_text", text: boundedText(text, 3000) } };
}

export async function downloadSlackFile(
  cfg: SlackConfig,
  file: SlackFile,
  sessionId?: string,
  signal?: AbortSignal,
) {
  const source = file.url_private_download || file.url_private;
  if (!source) throw new Error("Slack file has no download URL");
  const url = new URL(source);
  // Never send the bot token to a tool-supplied host or follow a redirect with it.
  if (url.origin !== "https://files.slack.com" || url.username || url.password) {
    throw new Error("Expected an HTTPS download URL on files.slack.com");
  }
  if (sessionId && !/^[\w-]+$/.test(sessionId)) throw new Error("Invalid session ID");
  const response = await fetch(url, {
    headers: { Authorization: `Bearer ${cfg.botToken}` },
    redirect: "error",
    signal,
  });
  if (!response.ok) throw new Error(`Slack file download failed (HTTP ${response.status})`);

  const name = path.basename((file.name || url.pathname.split("/").pop() || "attachment").replaceAll("\\", "/"))
    .replace(/[\x00-\x1f\x7f]/g, "_") || "attachment";
  const mimeType = file.mimetype || response.headers.get("content-type")?.split(";")[0] || "application/octet-stream";
  const directory = path.resolve(expandHome(cfg.downloadsDir), sessionId ?? "");
  const localPath = path.join(directory, `${randomUUID()}-${name}`);
  const data = Buffer.from(await response.arrayBuffer());
  await mkdir(directory, { recursive: true, mode: 0o700 });
  await writeFile(localPath, data, { flag: "wx", mode: 0o600, signal });
  return { localPath, name, mimeType, data };
}

function optionalString(params: Record<string, unknown>, key: string): string | undefined {
  const value = params[key];
  return typeof value === "string" && value.trim() ? value : undefined;
}

function required(value: string | undefined, field: string): string {
  if (!value) throw new Error(`${field} is required`);
  return value;
}

function blocksFrom(value: unknown): SlackBlocks | undefined {
  if (value === undefined) return undefined;
  const blocks: unknown = typeof value === "string" ? JSON.parse(value) : value;
  if (!Array.isArray(blocks) || !blocks.every((block: unknown): block is SlackBlocks[number] =>
    typeof block === "object" && block !== null && "type" in block && typeof block.type === "string"
  )) throw new Error("blocks must be a JSON array of Slack blocks");
  return blocks;
}

function jsonResult(value: Record<string, unknown>): ToolExecutionResult {
  return { content: [{ type: "text", text: JSON.stringify(value) }], details: value };
}

function apiResult(response: WebAPICallResult): ToolExecutionResult {
  if (!response.ok) throw new Error(typeof response.error === "string" ? response.error : "Slack API call failed");
  return jsonResult({ ...response });
}

function optionalLimit(value: unknown): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 1) throw new Error("limit must be a positive integer");
  return value;
}

export function createSlackTools(webClient: SlackToolClient, cfg: OodaConfig, db: Pick<StateDb, "getSessionById">): HarnessTool[] {
  function destination(params: Record<string, unknown>, ctx: ToolCallContext) {
    const session = ctx.principal.channelId ? null : db.getSessionById(ctx.sessionId);
    const route = session?.channel === "slack" ? session : ctx.principal;
    const { channelId: currentChannel, threadTs: currentThread } = route;
    const channel = (optionalString(params, "channel") ?? optionalString(params, "target"))
      ?.replace(/^<#([^>|]+)(?:\|[^>]+)?>$/, "$1") ?? currentChannel ?? undefined;
    const explicitThread = optionalString(params, "threadTs");
    return { channel, explicitThread, threadTs: explicitThread ?? (channel === currentChannel ? currentThread ?? undefined : undefined) };
  }

  function delivered(response: WebAPICallResult, channel: string, threadTs?: string, ts?: string) {
    const result = apiResult(response);
    for (const listener of toolDeliveries.get(webClient) ?? []) {
      listener(channel, threadTs, ts);
    }
    return result;
  }

  const optString = () => Type.Optional(Type.String());
  const addressing = { channel: optString(), target: optString(), threadTs: optString(), ts: optString() };
  const message: HarnessTool = {
    name: "message",
    label: "Slack Message",
    description: "Send, read, edit or delete Slack messages; manage reactions, find members, open DMs, or transfer files. Use Slack IDs and message timestamps.",
    parameters: Type.Object({
      action: Type.Union([
        Type.Literal("send"), Type.Literal("read"), Type.Literal("react"), Type.Literal("reactions"),
        Type.Literal("member-info"), Type.Literal("download-file"), Type.Literal("upload-file"),
        Type.Literal("edit"), Type.Literal("delete"), Type.Literal("conversation-open"),
      ]),
      ...addressing,
      text: optString(),
      blocks: Type.Optional(Type.Union([Type.String(), Type.Array(Type.Object({ type: Type.String() }, { additionalProperties: true }))])),
      limit: Type.Optional(Type.Integer({ minimum: 1 })),
      emoji: optString(),
      userId: optString(),
      fileId: optString(),
      url: optString(),
      path: optString(),
      name: optString(),
    }),
    async execute(params, ctx) {
      const get = (key: string) => optionalString(params, key);
      const { channel, explicitThread, threadTs } = destination(params, ctx);
      const channelId = () => required(channel, "channel or target");
      const messageTs = () => required(get("ts"), "ts");
      const user = get("userId")?.replace(/^<@([^>|]+)(?:\|[^>]+)?>$/, "$1");
      switch (params.action) {
        case "send": {
          const blocks = blocksFrom(params.blocks);
          const text = get("text") ?? (blocks?.length ? "Slack message" : undefined);
          const response = await webClient.chat.postMessage({ channel: channelId(), text: required(text, "text or blocks"), blocks, thread_ts: threadTs });
          return delivered(response, channelId(), threadTs, response.ts);
        }
        case "read": {
          const args = { channel: channelId(), limit: optionalLimit(params.limit) };
          return apiResult(explicitThread
            ? await webClient.conversations.replies({ ...args, ts: explicitThread })
            : await webClient.conversations.history(args));
        }
        case "react":
          return apiResult(await webClient.reactions.add({ channel: channelId(), timestamp: messageTs(), name: required(get("emoji") ?? get("name"), "emoji").replace(/^:|:$/g, "") }));
        case "reactions":
          return apiResult(await webClient.reactions.get({ channel: channelId(), timestamp: messageTs() }));
        case "member-info":
          return apiResult(user ? await webClient.users.info({ user }) : await webClient.users.list({ limit: optionalLimit(params.limit) }));
        case "download-file": {
          const fileId = get("fileId");
          const url = get("url");
          let file: SlackFile | undefined;
          if (fileId) {
            const response = await webClient.files.info({ file: fileId });
            apiResult(response);
            file = response.file;
          } else if (url) {
            file = { name: get("name"), url_private_download: url };
          }
          if (!file) throw new Error(fileId ? "Slack did not return the file" : "fileId or url is required");
          const { localPath, name, mimeType } = await downloadSlackFile(cfg.slack, file, undefined, ctx.signal);
          return jsonResult({ localPath, name, mimeType });
        }
        case "upload-file": {
          const file = path.resolve(ctx.workspace, expandHome(required(get("path"), "path")));
          const upload = { file, filename: get("name") ?? path.basename(file), channel_id: channelId(), initial_comment: get("text") };
          const response = await webClient.files.uploadV2(threadTs ? { ...upload, thread_ts: threadTs } : upload);
          return delivered(response, channelId(), threadTs);
        }
        case "edit": {
          const blocks = blocksFrom(params.blocks);
          const text = get("text");
          const address = { channel: channelId(), ts: messageTs() };
          const response = await webClient.chat.update(blocks?.length
            ? { ...address, text, blocks }
            : { ...address, text: required(text, "text or blocks"), blocks });
          const posted = response.message;
          const replyTo = posted && "thread_ts" in posted && typeof posted.thread_ts === "string" ? posted.thread_ts : threadTs;
          return delivered(response, address.channel, replyTo, response.ts);
        }
        case "delete":
          return apiResult(await webClient.chat.delete({ channel: channelId(), ts: messageTs() }));
        case "conversation-open":
          return apiResult(await webClient.conversations.open({ users: required(user, "userId") }));
        default:
          throw new Error(`Unknown message action: ${String(params.action)}`);
      }
    },
  };

  const progressCard: HarnessTool = {
    name: "progress_card",
    label: "Slack Progress Card",
    description: "Create a threaded Slack progress card, then update or complete it with the returned ts. Send the full card state on each call.",
    parameters: Type.Object({
      action: Type.Union([Type.Literal("create"), Type.Literal("update"), Type.Literal("complete")]),
      ...addressing,
      title: optString(),
      status: optString(),
      text: optString(),
      steps: Type.Optional(Type.Array(Type.Union([
        Type.String(),
        Type.Object({ label: Type.String(), status: optString() }),
      ]))),
    }),
    async execute(params, ctx) {
      const action = params.action;
      if (action !== "create" && action !== "update" && action !== "complete") throw new Error("Unknown progress_card action");
      const route = destination(params, ctx);
      const channel = required(route.channel, "channel or target");
      const title = optionalString(params, "title") ?? "Progress";
      const status = optionalString(params, "status") ?? (action === "complete" ? "Complete" : "In progress");
      const heading = `${title} — ${status}`;
      const steps = Array.isArray(params.steps) ? params.steps.map((step: unknown) => {
        if (typeof step === "string") return `• ${step}`;
        if (!step || typeof step !== "object" || !("label" in step) || typeof step.label !== "string") {
          throw new Error("Each step needs a label");
        }
        const state = "status" in step && typeof step.status === "string" ? ` — ${step.status}` : "";
        return `• ${step.label}${state}`;
      }) : [];
      const body = [optionalString(params, "text"), ...steps].filter(Boolean).join("\n");
      const blocks = [plainSection(heading), ...(body ? [plainSection(body)] : [])];
      const text = boundedText([heading, body].filter(Boolean).join("\n"), 3900);
      const response = action === "create"
        ? await webClient.chat.postMessage({ channel, thread_ts: route.threadTs, text, blocks })
        : await webClient.chat.update({ channel, ts: required(optionalString(params, "ts"), "ts"), text, blocks });
      return delivered(response, channel, route.threadTs, response.ts);
    },
  };
  return [message, progressCard];
}
