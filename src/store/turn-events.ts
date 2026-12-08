import type { RunnerRecordedToolCall } from "@unblocklabs/ooda-sdk";
import type { CanonicalEventInput } from "./db.ts";

export function projectToolCall(runner: string, {
  toolCallId, toolName, args, resultText, isError, durationMs,
}: Omit<RunnerRecordedToolCall, "durationMs"> & { durationMs?: number },
partial?: { runId: string; key: string }): CanonicalEventInput[] {
  return [
    { kind: "tool_call", role: "assistant", payload: { toolCallId, toolName, args }, searchableText: toolName,
      ...(partial && { runId: partial.runId, idempotencyKey: `${partial.key}:call` }) },
    { kind: "tool_result", role: "tool", trustTier: "tool_output", visibility: { sourceTool: toolName },
      ...(partial && { runId: partial.runId, idempotencyKey: `${partial.key}:result` }),
      payload: { toolCallId, toolName, text: resultText, isError, durationMs, runner, ...(partial && { partial: true }) } },
  ];
}
