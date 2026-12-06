import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, rmdirSync } from "node:fs";
import { createServer } from "node:http";
import { join } from "node:path";
import test from "node:test";
import { quiesceDaemon } from "../src/cli/ipc.ts";

test("stop promotion rejects legacy and mismatched acknowledgements", async (t) => {
  const root = mkdtempSync("/tmp/ooda-ipc-test-");
  const socket = join(root, "api.sock");
  const pid = process.pid;
  const token = "test-stop-owner";
  let stopFence: { pid: number; token: string } | undefined;
  const server = createServer((req, res) => {
    req.resume();
    if (req.method !== "POST" || req.url !== "/v1/quiesce") { res.writeHead(404).end(); return; }
    res.end(JSON.stringify({ ok: true, quiesced: true, leaseMs: 0, leaseToken: token, stopFence }));
  });
  t.after(async () => {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    rmdirSync(root);
  });
  server.listen(socket);
  await once(server, "listening");

  const promote = () => quiesceDaemon(socket, false, token, { stopPid: pid });
  for (stopFence of [undefined, { pid: pid + 1, token }, { pid, token: "wrong-token" }]) {
    await assert.rejects(promote, { code: "QUIESCE_FAILED", message: /stop fence \(HTTP 200\)/ });
  }
  stopFence = { pid, token };
  assert.equal(await promote(), true);
});
