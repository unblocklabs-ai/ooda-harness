import { setTimeout as delay } from "node:timers/promises";
import type { SubagentManager } from "../../src/subagents/manager.ts";
import type { ChildRunRecord } from "../../src/types.ts";

/**
 * Wait until a child run leaves `running` (or `timeoutMs` elapses) and return its stored row.
 * Reads public state only, so it never claims the parent's wait receipt or suppresses its completion wake.
 */
export async function waitForChild(manager: Pick<SubagentManager, "get">, runId: string, timeoutMs = Infinity): Promise<ChildRunRecord | null> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const child = manager.get(runId);
    if (child?.status !== "running" || Date.now() >= deadline) return child;
    await delay(Math.min(5, deadline - Date.now()));
  }
}
