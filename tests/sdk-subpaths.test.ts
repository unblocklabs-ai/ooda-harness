import assert from "node:assert/strict";
import http from "node:http";
import type { AddressInfo } from "node:net";
import test from "node:test";
import { Worker } from "node:worker_threads";
import {
  pruneContextImages,
  streamResponsesTurn,
} from "@unblocklabs/ooda-sdk/responses";
import type {
  ExecWorkerData,
  ExecWorkerMessage,
} from "@unblocklabs/ooda-sdk/exec-worker";

const DEFAULT_CONFIG: ExecWorkerData["config"] = {
  waitForTimeoutMs: 1000,
  waitForPollMs: 10,
  waitForMinPollMs: 10,
  inspectDepth: 3,
  inspectMaxStringLength: 200,
  inspectMaxArrayLength: 50,
  inspectBreakLength: 80,
};

function runShippedWorker(
  workerUrl: URL,
  code: string,
): Promise<{ done: ExecWorkerMessage & { kind: "done" }; logs: string[] }> {
  const workerData: ExecWorkerData = {
    code,
    state: "{}",
    operations: ["sleep"],
    config: DEFAULT_CONFIG,
  };
  return new Promise((resolve, reject) => {
    let settled = false;
    const logs: string[] = [];
    const worker = new Worker(workerUrl, { workerData });
    const finish = (fn: () => void) => {
      if (settled) return;
      settled = true;
      void worker.terminate().finally(fn);
    };
    worker.on("message", (msg: ExecWorkerMessage) => {
      if (msg.kind === "log") {
        logs.push(msg.line);
      } else if (msg.kind === "rpc" && msg.op === "sleep") {
        setTimeout(() => {
          if (!settled) worker.postMessage(JSON.stringify({ id: msg.id, value: null }));
        }, 1).unref();
      } else if (msg.kind === "done") {
        finish(() => resolve({ done: msg, logs }));
      }
    });
    worker.on("error", (err) => finish(() => reject(err)));
    worker.on("exit", (exitCode) => {
      if (!settled) finish(() => reject(new Error(`Worker exited before done (code ${exitCode})`)));
    });
  });
}

test("exec-worker blocks host-realm error leaks on oversized waitFor timeout and stack exhaustion", async () => {
  const workers = [
    { name: "browser", url: new URL("../packages/ooda-browser/dist/exec-worker.js", import.meta.url) },
    { name: "macos", url: new URL("../packages/ooda-macos/dist/exec-worker.js", import.meta.url) },
  ];

  for (const { name, url } of workers) {
    // 1) Oversized waitFor timeout (1e300) must clamp instead of throwing a host-realm Error from startTimer.
    const oversized = await runShippedWorker(url, `
      let leaked = false;
      let resolved = false;
      let calls = 0;
      try {
        const v = await waitFor(() => {
          calls += 1;
          return calls >= 2 ? "ok" : false;
        }, 1e300, 1);
        resolved = v === "ok";
      } catch (e) {
        try {
          if (e.constructor.constructor("return typeof process")() !== "undefined") {
            leaked = true;
          }
        } catch {}
      }
      return { leaked, resolved };
    `);
    assert.equal(oversized.done.result.error, undefined, `${name} oversized waitFor threw unexpectedly`);
    assert.deepEqual(oversized.done.result.value, { leaked: false, resolved: true }, `${name} oversized waitFor`);

    // 2) Dive-and-unwind stack exhaustion across host callbacks (console.log, log, sleep RPC, waitFor).
    // Recursing to overflow and invoking each callback frame-by-frame as the stack unwinds crosses the
    // exact boundary where execution enters the host callback and overflows inside it (~320-350 frames
    // from bottom on V8). wrapHost must replace host-realm RangeErrors with plain VM-realm Errors.
    const exhausted = await runShippedWorker(url, `
      let leaked = 0;
      let hostBoundaryHits = 0;
      let succeeded = 0;
      function inspectError(e) {
        if (!(e instanceof Error)) { leaked += 1; return; }
        if (!(e instanceof RangeError)) hostBoundaryHits += 1;
        try {
          if (e.constructor.constructor("return typeof process")() !== "undefined") leaked += 1;
        } catch {}
      }
      async function sweep(trigger, maxUnwind) {
        let unwound = 0;
        let firstSyncOk = -1;
        const pending = [];
        function dive() {
          try {
            dive();
          } catch {
            // Reached stack bottom; unwind frame-by-frame.
          }
          unwound += 1;
          if (unwound > maxUnwind) return;
          if (firstSyncOk !== -1 && unwound > firstSyncOk + 5) return;
          try {
            const res = trigger();
            if (res && typeof res.then === "function") {
              pending.push(res);
            } else {
              succeeded += 1;
              if (firstSyncOk === -1) firstSyncOk = unwound;
            }
          } catch (err) {
            inspectError(err);
          }
        }
        dive();
        for (const p of pending) {
          try {
            await p;
            succeeded += 1;
          } catch (err) {
            inspectError(err);
          }
        }
      }
      await sweep(() => console.log({ a: 1, b: [2, 3] }), 600);
      await sweep(() => log("unwind"), 600);
      await sweep(() => sleep(1), 400);
      await sweep(() => waitFor(() => true, 50, 1), 400);
      return { leaked, hostBoundaryHits, succeeded };
    `);
    assert.equal(exhausted.done.result.error, undefined, `${name} stack-exhaustion probe threw unexpectedly`);
    const stats = exhausted.done.result.value as { leaked: number; hostBoundaryHits: number; succeeded: number };
    assert.equal(stats.leaked, 0, `${name} leaked host-realm error on stack exhaustion`);
    assert.ok(stats.hostBoundaryHits > 0, `${name} sweep must actually hit host-callback boundary (got ${JSON.stringify(stats)})`);
    assert.ok(stats.succeeded > 0, `${name} sweep must also succeed as stack unwinds`);
    assert.ok(exhausted.logs.length > 0, `${name} console.log/log must actually emit logs during unwind`);
  }
});

test("streamResponsesTurn default errors, top-level SSE error message, includeMessages, and pruneContextImages", async () => {
  let mode: "empty500" | "topLevelError" | "messageItem" = "empty500";
  const server = http.createServer((_req, res) => {
    if (mode === "empty500") {
      res.writeHead(500);
      res.end();
      return;
    }
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    if (mode === "topLevelError") {
      res.end(`data: ${JSON.stringify({ type: "error", message: "Upstream overloaded" })}\n\n`);
      return;
    }
    res.end(
      `data: ${JSON.stringify({ type: "response.output_item.done", item: { type: "message", role: "assistant", content: [{ type: "output_text", text: "hi" }] } })}\n\n` +
      `data: ${JSON.stringify({ type: "response.output_text.delta", delta: "hi" })}\n\n` +
      `data: [DONE]\n\n`,
    );
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  const url = `http://127.0.0.1:${port}/responses`;

  try {
    // 1) defaultMakeError on HTTP 500 with empty body produces contextual message, code, and retrySafe.
    mode = "empty500";
    await assert.rejects(
      () => streamResponsesTurn({
        url,
        apiKey: "test-key",
        body: { model: "test", input: [] },
        signal: new AbortController().signal,
        onFunctionCall: async () => undefined,
      }),
      (err: Error & { code?: string; retrySafe?: boolean }) => {
        assert.match(err.message, /HTTP 500/);
        assert.equal(err.code, "LIVE_HTTP_500");
        assert.equal(err.retrySafe, true);
        return true;
      },
    );

    // 2) Top-level SSE `{ type: "error", message }` is surfaced instead of dropped.
    mode = "topLevelError";
    await assert.rejects(
      () => streamResponsesTurn({
        url,
        apiKey: "test-key",
        body: { model: "test", input: [] },
        signal: new AbortController().signal,
        onFunctionCall: async () => undefined,
      }),
      (err: Error & { code?: string }) => {
        assert.equal(err.message, "Upstream overloaded");
        assert.equal(err.code, "LIVE_STREAM_ERROR");
        return true;
      },
    );

    // 3) includeMessages defaults to false and includes message items when true.
    mode = "messageItem";
    const withoutMessages = await streamResponsesTurn({
      url,
      apiKey: "test-key",
      body: { model: "test", input: [] },
      signal: new AbortController().signal,
      onFunctionCall: async () => undefined,
    });
    assert.equal(withoutMessages.text, "hi");
    assert.equal(withoutMessages.historyItems.length, 0);

    const withMessages = await streamResponsesTurn({
      url,
      apiKey: "test-key",
      body: { model: "test", input: [] },
      signal: new AbortController().signal,
      includeMessages: true,
      onFunctionCall: async () => undefined,
    });
    assert.equal(withMessages.historyItems.length, 1);
    assert.equal(withMessages.historyItems[0]?.type, "message");
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }

  // 4) pruneContextImages 2x hysteresis boundary: untouched below 2x, compacts to newest max at 2x.
  const mkImgItem = (id: number) => ({
    role: "user",
    content: [{ type: "input_text", text: `t${id}` }, { type: "input_image", image_url: `img:${id}` }],
  });
  const below = [mkImgItem(1), mkImgItem(2), mkImgItem(3)];
  pruneContextImages(below, 2);
  assert.equal(below.filter((i) => i.content.some((p) => p.type === "input_image")).length, 3);

  const atTrigger = [mkImgItem(1), mkImgItem(2), mkImgItem(3), mkImgItem(4)];
  pruneContextImages(atTrigger, 2);
  assert.deepEqual(
    atTrigger.map((i) => i.content.map((p) => p.type)),
    [["input_text"], ["input_text"], ["input_text", "input_image"], ["input_text", "input_image"]],
  );
});
