import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { isAbsolute } from "node:path";
import type { StreamFn } from "@earendil-works/pi-agent-core";
import type { Model } from "@earendil-works/pi-ai";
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

async function rejectsVideo(response: Response): Promise<boolean> {
  if (![400, 404, 415, 422].includes(response.status) || !response.body) return false;
  // Read only a small prefix of a cloned rejection. Pass unrelated errors back to Pi as-is.
  const reader = response.clone().body!.getReader();
  const decoder = new TextDecoder();
  let body = "";
  let length = 0;
  try {
    while (length < 8192) {
      const { done, value } = await reader.read();
      if (done) break;
      body += decoder.decode(value.subarray(0, 8192 - length), { stream: true });
      length += value.length;
    }
  } catch { return false; }
  finally {
    // Do not wait for the other tee branch, which the SDK hasn't consumed yet.
    void reader.cancel().catch(() => {});
  }
  return /\b(?:video_read|input_video_reference)\b/i.test(body)
    && /unsupported|not supported|does not support|not enabled|unknown|unrecognized|invalid (?:value|tool|type)/i.test(body);
}

type PromptAnchor = { timestamp: number; text: string };
type WireMessage = { role?: string; content?: unknown };
type WirePart = { type?: string; text?: string };

/** Turn-local hosted video projection. Neither the references nor the video bytes enter Pi history. */
export function createHostedVideoRead(
  provider: CustomProviderConfig | undefined, model: Model<string>,
  attachments: TurnCommitRequest["inboundAttachments"], signal: AbortSignal, onUnavailable: () => void,
) {
  // Dated snapshots (e.g. `gpt-6.3-astra-2026-12-01`) share the family's hosted video support.
  if (provider?.videoRead !== "server" || model.api !== "openai-responses" || !/^gpt-6\.3-astra(?:-\d{4}-\d{2}-\d{2})?$/.test(model.id)) return;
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
      if (requestUrl !== responsesUrl || init.method?.toUpperCase() !== "POST") disable();
      if (disabled) return sendWithoutVideo();
      // The upload is shared by every request in the turn, so only the turn (not one aborted request) cancels it.
      preparation ??= upload(send, init, AbortSignal.any([signal, ...deadline(limits.uploadTimeoutMs)])).catch(disable);
      await preparation;
      requestSignal.throwIfAborted();
      if (disabled) return sendWithoutVideo();
      target.content = [...parts, ...uploaded.map(({ id }) => ({
        type: "input_video_reference", execution: "server", file_id: id,
      }))];
      const response = await send(url, { ...init, redirect: "error", body: JSON.stringify({
        ...payload, tools: [...(payload.tools ?? []), { type: "video_read", execution: "server" }],
      }) });
      if (!await rejectsVideo(response)) return response;
      void response.body?.cancel().catch(() => {});
      requestSignal.throwIfAborted();
      disable();
      return sendWithoutVideo();
    };
    return stream(requestModel, { ...context, messages }, { ...options, fetch: videoFetch });
  };

  return { wrap, async close() {
    await preparation;
    // The turn's signal may already be aborted. Set a separate short deadline for cleanup; TTL is the crash backstop.
    await Promise.allSettled(uploaded.map(async ({ send, headers, id }) => {
      const response = await send(`${filesUrl}/${id}`, { method: "DELETE", headers, redirect: "error", ...(limits.deleteTimeoutMs && { signal: AbortSignal.timeout(limits.deleteTimeoutMs) }) });
      void response.body?.cancel().catch(() => {});
    }));
  } };
}
