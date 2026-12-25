/**
 * @unblocklabs/ooda-sdk/responses — Shared OpenAI Responses SSE streaming and context-image
 * pruning primitives for live pilot plugins. Node built-ins and native `fetch` only.
 */
import { randomUUID } from "node:crypto";
import { isRecord } from "./index.js";

export interface ResponsesFunctionCall {
  id?: string;
  callId: string;
  name: string;
  args: Record<string, unknown>;
}

export interface ResponsesTurnResult {
  text: string;
  calls: ResponsesFunctionCall[];
  /** Exact ordered output items (reasoning / optional message + function_call + function_call_output) for store:false replay. */
  historyItems: Array<Record<string, unknown>>;
}

export interface ResponsesStreamErrorInfo {
  kind: "http" | "empty_stream" | "stream_error";
  /** Complete default human-readable error message. */
  message: string;
  /** Truncated raw HTTP error body (populated for `kind: "http"`). */
  body?: string;
  /** Raw provider error message when present in an SSE error payload (populated for `kind: "stream_error"`). */
  detail?: string;
  code: string;
  status?: number;
  retrySafe?: boolean;
}

export interface StreamResponsesTurnOptions {
  url: string;
  apiKey: string;
  body: Record<string, unknown>;
  signal: AbortSignal;
  onFunctionCall: (call: ResponsesFunctionCall) => Promise<unknown>;
  /** Include `message` output items alongside `reasoning` items in `historyItems`. Defaults to `false`. */
  includeMessages?: boolean;
  /** Serialize non-undefined tool outputs for `function_call_output.output`. Defaults to string passthrough or `JSON.stringify`. */
  serializeOutput?: (output: unknown) => string;
  /** Customize errors thrown for HTTP, empty-stream, or SSE error events. */
  makeError?: (info: ResponsesStreamErrorInfo) => Error;
}

function nonEmpty(value: unknown): string | undefined {
  return typeof value === "string" && value.trim().length > 0 ? value : undefined;
}

function nonEmptyTrimmed(value: unknown): string | undefined {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : undefined;
}

function defaultMakeError(info: ResponsesStreamErrorInfo): Error {
  const err = new Error(info.message) as Error & { code?: string; retrySafe?: boolean };
  err.code = info.code;
  if (info.retrySafe !== undefined) err.retrySafe = info.retrySafe;
  return err;
}

/**
 * Incremental Server-Sent Events parser handling chunk-split CRLF boundaries, multiline `data:`
 * fields, TextDecoder tail flushes, and unterminated trailing events.
 */
export function createSseEventParser(onEvent: (data: string) => void): {
  push(chunk: string): void;
  finish(): void;
} {
  let lineParts: string[] = [];
  let dataLines: string[] = [];
  let pendingCr = false;

  const flushLine = () => {
    const line = lineParts.length === 0 ? "" : lineParts.length === 1 ? lineParts[0]! : lineParts.join("");
    lineParts = [];
    if (line.length === 0) {
      if (dataLines.length > 0) {
        const payload = dataLines.join("\n");
        dataLines = [];
        onEvent(payload);
      }
      return;
    }
    if (line.startsWith("data:")) {
      dataLines.push(line.slice(5).trim());
    }
  };

  return {
    push(chunk: string) {
      if (!chunk) return;
      let start = 0;
      if (pendingCr) {
        pendingCr = false;
        if (chunk.charCodeAt(0) === 10) {
          flushLine();
          start = 1;
        } else {
          lineParts.push("\r");
        }
      }
      while (start < chunk.length) {
        const nl = chunk.indexOf("\n", start);
        if (nl === -1) {
          if (chunk.charCodeAt(chunk.length - 1) === 13) {
            if (chunk.length - 1 > start) lineParts.push(chunk.slice(start, chunk.length - 1));
            pendingCr = true;
          } else {
            lineParts.push(start === 0 ? chunk : chunk.slice(start));
          }
          return;
        }
        const end = nl > start && chunk.charCodeAt(nl - 1) === 13 ? nl - 1 : nl;
        if (end > start) lineParts.push(chunk.slice(start, end));
        flushLine();
        start = nl + 1;
      }
    },
    finish() {
      if (pendingCr) {
        lineParts.push("\r");
        pendingCr = false;
      }
      if (lineParts.length > 0) flushLine();
      if (dataLines.length > 0) {
        const payload = dataLines.join("\n");
        dataLines = [];
        onEvent(payload);
      }
    },
  };
}

/**
 * Stream one OpenAI Responses SSE turn, executing tool calls serially as each `response.output_item.done`
 * arrives without dropping queued calls at normal EOF or returning before in-flight work settles.
 */
export async function streamResponsesTurn(options: StreamResponsesTurnOptions): Promise<ResponsesTurnResult> {
  const {
    url,
    apiKey,
    body,
    signal: outerSignal,
    onFunctionCall,
    includeMessages = false,
    serializeOutput = (output: unknown) => (typeof output === "string" ? output : JSON.stringify(output)),
    makeError = defaultMakeError,
  } = options;

  const fetchAc = new AbortController();
  const fetchSignal = AbortSignal.any([outerSignal, fetchAc.signal]);
  const sessionId = nonEmpty(body.prompt_cache_key);

  const resp = await fetch(url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Accept: "text/event-stream",
      Authorization: `Bearer ${apiKey}`,
      ...(sessionId ? { session_id: sessionId } : {}),
    },
    body: JSON.stringify(body),
    signal: fetchSignal,
  });
  if (!resp.ok) {
    const errBody = await resp.text().catch(() => "");
    const snippet = errBody.slice(0, 300);
    throw makeError({
      kind: "http",
      status: resp.status,
      code: `LIVE_HTTP_${resp.status}`,
      retrySafe: resp.status >= 500 || resp.status === 429,
      body: snippet,
      message: snippet ? `Live Responses API HTTP ${resp.status}: ${snippet}` : `Live Responses API HTTP ${resp.status}`,
    });
  }
  if (!resp.body) {
    throw makeError({
      kind: "empty_stream",
      code: "LIVE_EMPTY_STREAM",
      message: "Live Responses API returned an empty stream",
    });
  }

  const reader = resp.body.getReader();
  const decoder = new TextDecoder();
  let text = "";
  const calls: ResponsesFunctionCall[] = [];
  const historyItems: Array<Record<string, unknown>> = [];
  const seenCallIds = new Set<string>();
  let pipelineError: unknown;
  let streamFailed = false;
  let pipeline = Promise.resolve();

  const handleEvent = (dataStr: string) => {
    if (!dataStr || dataStr === "[DONE]") return;
    let ev: Record<string, unknown>;
    try { ev = JSON.parse(dataStr) as Record<string, unknown>; } catch { return; }
    const type = nonEmptyTrimmed(ev.type);
    if (type === "response.output_text.delta" && typeof ev.delta === "string") {
      text += ev.delta;
    } else if (type === "response.output_item.done" && isRecord(ev.item)) {
      const item = ev.item;
      if (item.type === "reasoning" || (includeMessages && item.type === "message")) {
        pipeline = pipeline.then(() => {
          if (!streamFailed && pipelineError === undefined && !outerSignal.aborted) {
            historyItems.push(item);
          }
        });
      } else if (item.type === "function_call") {
        const callId = nonEmpty(item.call_id) ?? nonEmpty(item.id) ?? randomUUID();
        if (seenCallIds.has(callId)) return;
        seenCallIds.add(callId);
        const itemId = nonEmpty(item.id);
        const name = nonEmpty(item.name) ?? "";
        let parsedArgs: Record<string, unknown> = {};
        if (typeof item.arguments === "string" && item.arguments.trim()) {
          try {
            const parsed = JSON.parse(item.arguments);
            if (isRecord(parsed)) parsedArgs = parsed;
          } catch { /* fall back to empty args */ }
        }
        const call: ResponsesFunctionCall = { ...(itemId ? { id: itemId } : {}), callId, name, args: parsedArgs };
        calls.push(call);
        // Check outerSignal (NOT fetchAc!) so normal stream EOF never skips queued tool calls.
        pipeline = pipeline.then(async () => {
          if (streamFailed || pipelineError !== undefined || outerSignal.aborted) return;
          const output = await onFunctionCall(call);
          if (output !== undefined) {
            historyItems.push(
              { type: "function_call", ...(itemId ? { id: itemId } : {}), call_id: callId, name, arguments: JSON.stringify(parsedArgs) },
              { type: "function_call_output", call_id: callId, output: serializeOutput(output) },
            );
          }
        }).catch((err: unknown) => {
          pipelineError ??= err;
        });
      }
    } else if (type === "response.failed" || type === "error") {
      streamFailed = true;
      const errObj = isRecord(ev.error)
        ? ev.error
        : isRecord(ev.response) && isRecord(ev.response.error)
          ? ev.response.error
          : undefined;
      const detail = nonEmptyTrimmed(errObj?.message) ?? nonEmptyTrimmed(ev.message);
      throw makeError({
        kind: "stream_error",
        code: "LIVE_STREAM_ERROR",
        ...(detail ? { detail } : {}),
        message: detail ?? "Live Responses stream failed",
      });
    }
  };

  const sse = createSseEventParser(handleEvent);
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      const decoded = decoder.decode(value, { stream: true });
      if (decoded) sse.push(decoded);
    }
    const tail = decoder.decode();
    if (tail) sse.push(tail);
    sse.finish();
  } catch (err) {
    streamFailed = true;
    fetchAc.abort();
    throw err;
  } finally {
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
    await pipeline;
  }

  if (pipelineError !== undefined) throw pipelineError;
  return { text: text.trim(), calls, historyItems };
}

/**
 * Prune older image parts with 2x hysteresis compaction so earlier turns stay byte-for-byte
 * identical across consecutive turns (preserving prompt-prefix KV-cache hits) while bounding growth.
 */
export function pruneContextImages(input: Array<Record<string, unknown>>, maxContextImages: number): void {
  if (!(maxContextImages > 0)) return;
  const imageItemIndices: number[] = [];
  for (let i = 0; i < input.length; i += 1) {
    const item = input[i];
    if (!item || !Array.isArray(item.content)) continue;
    const content = item.content as Array<Record<string, unknown>>;
    if (content.some((p) => p.type === "input_image")) {
      imageItemIndices.push(i);
    }
  }
  if (imageItemIndices.length < maxContextImages * 2) return;
  const dropCount = imageItemIndices.length - maxContextImages;
  for (let k = 0; k < dropCount; k += 1) {
    const item = input[imageItemIndices[k]!]!;
    const content = item.content as Array<Record<string, unknown>>;
    item.content = content.filter((p) => p.type !== "input_image");
  }
}
