import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { test } from "node:test";
import { parseCronJobPatch } from "../src/cron/schema.ts";

test("OpenClaw heartbeat adapter preserves opt-in without inferring idle or overriding gates", () => {
  const source = { name: "heartbeat-main", enabled: true, schedule: { kind: "every", everyMs: 1_800_000 },
    payload: { kind: "agentTurn", message: "check", skipIfScratchEmpty: true } };
  const target = { name: source.name, enabled: true, scheduleKind: "every", scheduleExpr: "1800s",
    payloadKind: "agentTurn", payloadText: "check", sessionTarget: "isolated" };
  const run = (job: object, original: object = source) => spawnSync(process.execPath, ["scripts/map-openclaw-heartbeat.mjs"], {
    input: JSON.stringify({ source: original, target: job }), encoding: "utf8",
  });
  const first = run(target);
  assert.equal(first.status, 0);
  const result = parseCronJobPatch(JSON.parse(first.stdout));
  assert.deepEqual(result, { ...target, skipIfScratchEmpty: true });
  assert.equal(run(result).stdout, first.stdout);
  assert.deepEqual(JSON.parse(run(target, { ...source, payload: { ...source.payload, skipIfScratchEmpty: false } }).stdout), target);
  for (const scheduleExpr of ["1800", "30m", "0.5h"]) assert.equal(run({ ...target, scheduleExpr }).status, 0, scheduleExpr);
  for (const change of [{ enabled: false }, { scheduleExpr: "1h" }, { scheduleExpr: "1800000ms" }, { scheduleExpr: "1d" }, { payloadText: "different" }, { triggerScript: "existing" },
    { skipIfScratchEmpty: false }, { triggerState: {} }]) {
    const blocked = run({ ...target, ...change });
    assert.notEqual(blocked.status, 0);
    assert.equal(blocked.stdout, "");
  }
});
