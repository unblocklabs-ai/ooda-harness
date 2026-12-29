import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { isAbsolute } from "node:path";
import type { StreamFn } from "@earendil-works/pi-agent-core";
import { createAssistantMessageEventStream, type Model } from "@earendil-works/pi-ai";
import { isRecord } from "@unblocklabs/ooda-sdk";
import { videoDestination } from "../core/video-destination.ts";
import type { TurnCommitRequest } from "../store/db.ts";
import type { CustomProviderConfig } from "../types.ts";
import { messageText } from "./pi-history.ts";

const defaults = { maxVideos: 4, maxTotalBytes: 25 * 1024 * 1024, expirySeconds: 3600, uploadTimeoutMs: 45_000, deleteTimeoutMs: 2500 };
// `0` disables a limit or timeout (and omits the upload expiry).
const limit = (value: number) => value || Infinity;
const deadline = (ms: number) => ms ? [AbortSignal.timeout(ms)] : [];
const unavailable = "[Native video reading is unavailable for the attached MP4s. Their local attachment paths are unchanged; use an available video-analysis skill if appropriate. Do not claim to have watched them without inspecting them.]";

async function readMp4(path: string, limit: number): Promise<Buffer<ArrayBuffer>> {
  // Paths come from trusted medium metadata, not the message. Reject symlinks and special files,
  // and enforce the limit on bytes read (not just stat) in case the file grows while open.
  if (!isAbsolute(path)) throw new Error("Expected an absolute attachment path");
  const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const stat = await file.stat();
    if (!stat.isFile() || stat.size < 12 || stat.size > limit) throw new Error("Invalid attachment size or type");
    const buffer = Buffer.alloc(stat.size + 1);
    let size = 0;
    while (size < buffer.length) {
      const { bytesRead } = await file.read(buffer, size, buffer.length - size, size);
      if (bytesRead === 0) break;
      size += bytesRead;
    }
    if (size !== stat.size || buffer.toString("latin1", 4, 8) !== "ftyp") throw new Error("Expected a stable MP4 file");
    return buffer.subarray(0, size);
  } finally {
    await file.close();
  }
}

/** Match the rejected value, not a video identifier elsewhere in the request or a list of supported values. */
function rejectsVideo(error: unknown): boolean {
  if (!isRecord(error)) return false;
  const { param, message, code } = error;
  if (typeof param === "string" && param && !/^(?:tools|input|video_read|input_video_reference)(?:\[|\.|$)/.test(param)) return false;
  if (typeof code === "string" && /^(?:invalid|unsupported)_(?:video_read|input_video_reference)$/.test(code)) return true;
  if (typeof message !== "string") return false;
  return /\b(?:unsupported|unknown|unrecognized|invalid|does not support(?: the)?)(?: (?:tool|type|value|content|input|reference)){0,3}[:\s'"`]+(?:video_read|input_video_reference)\b/i.test(message)
    || /\b(?:video_read|input_video_reference)\b['"`]?(?: tool)?(?: is)? (?:not (?:available|enabled|supported|permitted|allowed|found)|unsupported|invalid|expired)\b/i.test(message);
}

// Pi normalizes HTTP errors to `<provider> API error (status): <body>`. Let the SDK consume the
// response exactly once; do not clone or buffer successful streams to inspect a possible failure.
function rejectsHttpVideo(status: number, text: string): boolean {
  if (![400, 403, 404, 415, 422].includes(status)) return false;
  const body = text.replace(/^.*? API error \(\d+\):\s*/, "");
  if (!body.startsWith("{")) return rejectsVideo({ message: body });
  try {
    const parsed: unknown = JSON.parse(body);
    return rejectsVideo(isRecord(parsed) ? parsed.error ?? parsed : undefined);
  } catch { return false; }
}

type PromptAnchor = { timestamp: number; text: string };
type WireMessage = { role?: string; content?: unknown };
type WirePart = { type?: string; text?: string };

/** Turn-local hosted video projection. Neither the references nor the video bytes enter Pi history. */
export function createHostedVideoRead(
  provider: CustomProviderConfig | undefined, model: Model<string>,
  attachments: TurnCommitRequest["inboundAttachments"], scope: string, signal: AbortSignal, allowed: () => boolean, onUnavailable: () => void,
) {
  // Dated snapshots (e.g. `gpt-6.3-astra-2026-12-01`) share the family's hosted video support.
  if (provider?.videoRead !== "server" || model.api !== "openai-responses" || !/^gpt-6\.3-astra(?:-\d{4}-\d{2}-\d{2})?$/.test(model.id)) return;
  if (model.baseUrl !== provider.baseUrl || videoDestination(provider, model.provider, model.id) !== scope) return;
  const limits = { ...defaults, ...provider.videoReadLimits };
  const paths = [...new Set(attachments?.flatMap(({ localPath, mimeType }) =>
    typeof localPath === "string" && mimeType?.split(";", 1)[0].trim().toLowerCase() === "video/mp4" ? [localPath] : []) ?? [])];
  if (!paths.length || !URL.canParse(model.baseUrl)) return;
  const base = new URL(model.baseUrl);
  if (base.username || base.password || base.search || base.hash ||
      (base.protocol !== "https:" && !(base.protocol === "http:" && ["127.0.0.1", "localhost", "[::1]"].includes(base.hostname)))) return;
  const api = `${base.href.replace(/\/+$/, "")}/`;
  const filesUrl = `${api}files`;
  const responsesUrl = `${api}responses`;
  const uploaded: { id: string; headers: Headers; send: typeof fetch }[] = [];
  const marker = `ooda-video-${randomUUID()}`;
  let disabled = false;
  let preparation: Promise<void> | undefined;
  const redact = (message: string) => {
    for (const { id } of uploaded) message = message.replaceAll(id, "[video file]");
    return message;
  };
  const disable = () => {
    if (disabled) return;
    disabled = true;
    if (!signal.aborted) onUnavailable();
  };

  async function upload(send: typeof fetch, init: RequestInit, requestSignal: AbortSignal) {
    // Use the same credential/project as the Responses request, without copying body-specific headers.
    const requestHeaders = new Headers(init.headers);
    const headers = new Headers();
    // Configured provider headers (e.g. a gateway's auth header) go to the same origin; redirects are refused.
    for (const name of ["authorization", "openai-organization", "openai-project", ...Object.keys(provider?.headers ?? {})]) {
      if (/^content-/i.test(name)) continue;
      const value = requestHeaders.get(name);
      if (value) headers.set(name, value);
    }
    if (paths.length > limit(limits.maxVideos)) throw new Error("Too many videos");
    const videos: Buffer<ArrayBuffer>[] = [];
    let remaining = limit(limits.maxTotalBytes);
    for (const path of paths) {
      requestSignal.throwIfAborted();
      const video = await readMp4(path, remaining);
      videos.push(video);
      remaining -= video.length;
    }
    for (const [index, video] of videos.entries()) {
      // A live policy reload may narrow the grant while reading files or posting a prior MP4.
      if (!allowed()) throw new Error("Hosted video no longer allowed");
      const form = new FormData();
      form.set("purpose", "user_data");
      if (limits.expirySeconds) {
        form.set("expires_after[anchor]", "created_at");
        form.set("expires_after[seconds]", String(limits.expirySeconds));
      }
      form.set("file", new Blob([video], { type: "video/mp4" }), `attachment-${index + 1}.mp4`);
      const response = await send(filesUrl, { method: "POST", body: form, headers, signal: requestSignal, redirect: "error" });
      if (!response.ok) {
        void response.body?.cancel().catch(() => {});
        throw new Error("Files API rejected upload");
      }
      const { id } = await response.json() as { id?: unknown };
      if (typeof id !== "string" || !/^file-[a-zA-Z0-9_-]+$/.test(id)) throw new Error("Files API returned no usable file ID");
      uploaded.push({ id, headers, send });
    }
  }

  const wrap = (stream: StreamFn, anchor: () => PromptAnchor | undefined): StreamFn => (requestModel, context, options) => {
    const prompt = anchor();
    if (!prompt || requestModel.provider !== model.provider || requestModel.id !== model.id ||
      requestModel.api !== model.api || requestModel.baseUrl !== model.baseUrl) return stream(requestModel, context, options);
    const index = context.messages.findLastIndex((message) => message.role === "user" && message.timestamp === prompt.timestamp
      && messageText(message.content) === prompt.text);
    const message = context.messages[index];
    if (message?.role !== "user") return stream(requestModel, context, options);
    const content = typeof message.content === "string" ? [{ type: "text" as const, text: message.content }] : message.content;
    const messages = context.messages.slice();
    messages[index] = { ...message, content: [...content, { type: "text", text: marker }] };
    const send = options?.fetch ?? fetch;
    let videoStatus = 0;
    // Pi has no VideoContent type. Carry the attachment position through its normal serializer,
    // then replace the marker on the wire only; keep its auth, tools, streaming and usage accounting.
    const videoFetch: typeof fetch = async (url, init) => {
      if (typeof init?.body !== "string" || !init.body.includes(marker)) return send(url, init);
      const payload = JSON.parse(init.body) as { input?: WireMessage[]; tools?: unknown[] };
      const target = Array.isArray(payload.input) && payload.input.find((item) => item.role === "user" && Array.isArray(item.content) &&
        item.content.some((part: WirePart) => part.type === "input_text" && part.text === marker));
      if (!target) return send(url, init);
      const parts = (target.content as WirePart[]).filter((part) => part.type !== "input_text" || part.text !== marker);
      const requestSignal = init.signal ? AbortSignal.any([signal, init.signal]) : signal;
      const sendWithoutVideo = () => {
        target.content = [...parts, { type: "input_text", text: unavailable }];
        return send(url, { ...init, body: JSON.stringify(payload) });
      };
      const requestUrl = url instanceof Request ? url.url : String(url);
      if (requestUrl !== responsesUrl || init.method?.toUpperCase() !== "POST" || !allowed()
        || videoDestination(provider, model.provider, model.id, new Headers(init.headers)) !== scope) disable();
      if (disabled) return sendWithoutVideo();
      // The upload is shared by every request in the turn, so only the turn (not one aborted request) cancels it.
      preparation ??= upload(send, init, AbortSignal.any([signal, ...deadline(limits.uploadTimeoutMs)])).catch(disable);
      await preparation;
      requestSignal.throwIfAborted();
      if (!allowed()) disable();
      if (disabled) return sendWithoutVideo();
      target.content = [...parts, ...uploaded.map(({ id }) => ({
        type: "input_video_reference", execution: "server", file_id: id,
      }))];
      const response = await send(url, { ...init, redirect: "error", body: JSON.stringify({
        ...payload, tools: [...(payload.tools ?? []), { type: "video_read", execution: "server" }],
      }) });
      videoStatus = response.status;
      return response;
    };

    // Observe parsed SSE before Pi flattens errors. Even hosted output items that Pi ignores
    // can have effects, so only admission/lifecycle events may precede a transparent retry.
    let replayable = true;
    let rejected = false;
    const start = () => stream(requestModel, { ...context, messages }, { ...options, fetch: videoFetch,
      onProviderStreamEvent(data, model) {
        if (isRecord(data) && data.type === "response.failed" && isRecord(data.response)) {
          if (Array.isArray(data.response.output) && data.response.output.length) replayable = false;
          rejected = rejectsVideo(data.response.error);
        } else if (isRecord(data) && data.type === "error") {
          rejected = rejectsVideo(data.error ?? data);
        } else if (!isRecord(data) || !["response.created", "response.queued", "response.in_progress"].includes(String(data.type))) {
          replayable = false;
        }
        return options?.onProviderStreamEvent?.(data, model);
      },
    });
    const output = createAssistantMessageEventStream();
    let started = false;
    // Both attempts form one Pi message. Never journal the rejected attempt or an echoed upload ID.
    const forward = async (): Promise<void> => {
      const source = await start();
      for await (const event of source) {
        if (event.type === "start") {
          if (started) continue;
          started = true;
        } else if (event.type === "error") {
          const text = event.error.errorMessage ?? "";
          if (videoStatus && !disabled && replayable && event.reason === "error" && !signal.aborted && !options?.signal?.aborted
            && (rejected || rejectsHttpVideo(videoStatus, text))) {
            disable();
            return forward();
          }
          output.push({ ...event, error: { ...event.error, errorMessage: redact(text) } });
          return;
        } else replayable = false;
        output.push(event);
      }
      output.end(await source.result());
    };
    // A transport can throw before producing an event (e.g. auth resolution on the retry).
    // Always settle both the iterator and result(), which the agent loop awaits separately.
    void forward().catch((error: unknown) => {
      const reason = signal.aborted || options?.signal?.aborted ? "aborted" : "error";
      output.push({ type: "error", reason, error: {
        role: "assistant", content: [], timestamp: Date.now(), api: model.api, provider: model.provider, model: model.id,
        stopReason: reason, errorMessage: redact(error instanceof Error ? error.message : "Video request failed"),
        usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0,
          cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
      } });
    });
    return output;
  };

  return { wrap, async close(shutdown: AbortSignal) {
    await preparation;
    // The turn's signal may already be aborted. Deletion has its own deadline and shutdown fence.
    const cleanup = AbortSignal.any([shutdown, ...deadline(limits.deleteTimeoutMs)]);
    await Promise.allSettled(uploaded.map(async ({ send, headers, id }) => {
      const response = await send(`${filesUrl}/${id}`, { method: "DELETE", headers, redirect: "error", signal: cleanup });
      void response.body?.cancel().catch(() => {});
    }));
  } };
}
