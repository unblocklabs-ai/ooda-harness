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
  ExecRuntimePolicy,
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

function runWorkerScript(code: string, policy?: ExecRuntimePolicy): Promise<ExecWorkerMessage & { kind: "done" }> {
  const sdkExecWorkerUrl = new URL("../packages/ooda-sdk/dist/exec-worker.js", import.meta.url).href;
  const bootstrap = `
    import { runExecWorker } from ${JSON.stringify(sdkExecWorkerUrl)};
    runExecWorker({ filename: "test_exec.js", policy: ${JSON.stringify(policy ?? {})} });
  `;
  const workerData: ExecWorkerData = {
    code,
    state: "{}",
    operations: ["sleep"],
    config: DEFAULT_CONFIG,
  };
  return new Promise((resolve, reject) => {
    let settled = false;
    const worker = new Worker(bootstrap, { eval: true, workerData });
    const finish = (fn: () => void) => {
      if (settled) return;
      settled = true;
      void worker.terminate().finally(fn);
    };
    worker.on("message", (msg: ExecWorkerMessage) => {
      if (msg.kind === "rpc" && msg.op === "sleep") {
        setTimeout(() => {
          if (!settled) worker.postMessage(JSON.stringify({ id: msg.id, value: null }));
        }, 1).unref();
      } else if (msg.kind === "done") {
        finish(() => resolve(msg));
      }
    });
    worker.on("error", (err) => finish(() => reject(err)));
    worker.on("exit", (exitCode) => {
      if (!settled && exitCode !== 0) finish(() => reject(new Error(`Worker exited with code ${exitCode}`)));
    });
  });
}

test("exec-worker blocks host-realm error leaks on oversized waitFor timeout and stack exhaustion", async () => {
  const policies: Array<{ name: string; policy: ExecRuntimePolicy }> = [
    { name: "browser", policy: { jsonCloneArgs: true, jsonSanitizeLogs: true, functionSourceOps: ["evaluate"] } },
    { name: "macos", policy: {} },
  ];

  for (const { name, policy } of policies) {
    // 1) Oversized waitFor timeout (1e300) must clamp instead of throwing a host-realm Error from startTimer.
    let done = await runWorkerScript(`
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
          if (typeof e.constructor.constructor("return typeof process")() === "string" &&
              e.constructor.constructor("return typeof process")() !== "undefined") {
            leaked = true;
          }
        } catch {}
      }
      return { leaked, resolved };
    `, policy);
    assert.equal(done.result.error, undefined, `${name} oversized waitFor threw unexpectedly`);
    assert.deepEqual(done.result.value, { leaked: false, resolved: true }, `${name} oversized waitFor`);

    // 2) Stack exhaustion across host callbacks (console.log / log / waitFor) must never leak a host RangeError.
    done = await runWorkerScript(`
      let leaked = 0;
      let caught = 0;
      function checkErr(e) {
        caught += 1;
        if (!(e instanceof Error)) { leaked += 1; return; }
        try {
          const t = e.constructor.constructor("return typeof process")();
          if (t !== "undefined") leaked += 1;
        } catch {}
      }
      function exhaustLog(depth) {
        if (depth === 0) {
          console.log({ a: 1, b: [2, 3] });
          return;
        }
        exhaustLog(depth - 1);
      }
      // Measure approximate max recursion depth in this VM realm, then sweep the boundary window.
      let maxDepth = 0;
      function probe() { maxDepth += 1; probe(); }
      try { probe(); } catch {}
      for (let d = Math.max(0, maxDepth - 40); d <= maxDepth + 5; d += 1) {
        try { exhaustLog(d); } catch (e) { checkErr(e); }
      }
      return { leaked, caught };
    `, policy);
    assert.equal(done.result.error, undefined, `${name} stack-exhaustion probe threw unexpectedly`);
    const result = done.result.value as { leaked: number; caught: number };
    assert.equal(result.leaked, 0, `${name} leaked host-realm error on stack exhaustion`);
    assert.ok(result.caught > 0, `${name} stack-exhaustion sweep must actually hit stack limit`);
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
