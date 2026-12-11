import { isRecord } from "@unblocklabs/ooda-sdk";
import { runScriptProbe, validateProbeScript, type DispatchProbeExec } from "../core/script-probe.ts";

type TriggerResult = { fire: boolean; message?: string; stateJson?: string };

export function validateTriggerScript(script: string): void {
  validateProbeScript(script, "triggerScript", "trigger");
}

export async function runTrigger(
  script: string, trigger: { state: Record<string, unknown>; jobId: string; now: number },
  workspace: string, timeoutSec: number, shutdown: AbortSignal, killGraceMs: number, dispatchExec?: DispatchProbeExec,
  envStrip?: readonly string[],
): Promise<TriggerResult> {
  const res = await runScriptProbe({ script, inputName: "trigger", input: trigger, label: "Trigger", workspace, timeoutSec,
    shutdown, killGraceMs, dispatchExec, envStrip });
  if (!isRecord(res) || typeof res.fire !== "boolean" || (res.message != null && typeof res.message !== "string")) {
    throw new Error("Expected a trigger result with boolean fire and optional string message");
  }
  return {
    fire: res.fire, message: res.message ?? undefined,
    ...(typeof res.state === "object" && res.state !== null && { stateJson: JSON.stringify(res.state) }),
  };
}
