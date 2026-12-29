import assert from "node:assert/strict";
import { createServer, type IncomingHttpHeaders, type IncomingMessage, type ServerResponse } from "node:http";
import type { TestContext } from "node:test";

type Call = { name: string; args: Record<string, unknown> };
/** One scripted answer: assistant text, one tool call, a parallel batch of calls, raw SSE events, or an HTTP error response. */
export type ResponsesReply = string | { call: Call; text?: string; phase?: "commentary" } | { calls: Call[]; text?: string } |
  { events: { type: string; [key: string]: unknown }[] } |
  { error: { status: number; body: unknown; headers?: Record<string, string> } };

/**
 * A minimal local OpenAI Responses endpoint for Pi turns. Each request body is recorded, then answered
 * with whatever `reply` scripts for it as one streamed output item. The server closes when the test ends.
 */
export async function responsesServer<Body = { input: unknown[] }>(
  t: TestContext,
  reply: (body: Body, headers: IncomingHttpHeaders) => ResponsesReply | Promise<ResponsesReply>,
  options?: { handleRequest?: (req: IncomingMessage, res: ServerResponse) => boolean | Promise<boolean>; hostedVideo?: boolean; inputTokens?: () => number },
): Promise<{ baseUrl: string; requests: Body[] }> {
  const requests: Body[] = [];
  let index = 0;
  const server = createServer(async (req, res) => {
    if (await options?.handleRequest?.(req, res)) return;
    req.setEncoding("utf8");
    let raw = "";
    for await (const chunk of req) raw += chunk;
    const body = JSON.parse(raw) as Body;
    requests.push(body);
    const response = await reply(body, req.headers);
    const id = ++index;
    if (typeof response === "object" && "error" in response) {
      res.writeHead(response.error.status, { "content-type": "application/json", ...response.error.headers });
      res.end(JSON.stringify(response.error.body));
      return;
    }
    res.writeHead(200, { "content-type": "text/event-stream" });
    const emit = (type: string, data: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
    emit("response.created", { response: { id: `response_${id}`, status: "in_progress" } });
    if (typeof response === "object" && "events" in response) {
      for (const event of response.events) emit(event.type, event);
      res.end();
      return;
    }
    const preText = typeof response === "string" ? response : response.text;
    const messageItem = preText !== undefined ? [{ type: "message", id: `msg_${id}`, role: "assistant", status: "completed",
      ...(typeof response === "object" && "phase" in response && { phase: response.phase }),
      content: [{ type: "output_text", text: preText, annotations: [] }] }] : [];
    const callItems = typeof response === "string" ? []
      : ("calls" in response ? response.calls : [response.call]).map(({ name, args }, i) => ({ type: "function_call",
        id: `fc_${i ? `${id}_${i}` : id}`, call_id: `call_${i ? `${id}_${i}` : id}`, name, arguments: JSON.stringify(args), status: "completed" }));
    const output = [...messageItem, ...callItems];
    const hosted = options?.hostedVideo ? [
      { type: "video_read_call", id: `vrc_${id}`, call_id: `video_${id}`, execution: "server", status: "completed" },
      { type: "video_read_call_output", id: `vro_${id}`, call_id: `video_${id}`, execution: "server", status: "completed", output: { frames: [] } },
    ] : [];
    for (const [output_index, item] of hosted.entries()) {
      emit("response.output_item.added", { output_index, item });
      emit("response.output_item.done", { output_index, item });
    }
    for (const [index, item] of output.entries()) {
      emit("response.output_item.added", { output_index: hosted.length + index, item: item.type === "message" ? { ...item, content: [] } : item });
    }
    if (preText !== undefined) emit("response.output_text.delta", { output_index: hosted.length, delta: preText });
    for (const [index, item] of output.entries()) emit("response.output_item.done", { output_index: hosted.length + index, item });
    emit("response.completed", { response: { id: `response_${id}`, status: "completed", output: [...hosted, ...output],
      usage: { input_tokens: options?.inputTokens?.() ?? 10, output_tokens: 5 } } });
    res.end();
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  t.after(() => {
    server.closeAllConnections();
    return new Promise<void>((resolve) => server.close(() => resolve()));
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return { baseUrl: `http://127.0.0.1:${address.port}`, requests };
}
