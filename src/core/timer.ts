export { startTimer, MAX_TIMER_MS } from "@unblocklabs/ooda-sdk";

export function isDuration(value: unknown, unitMs = 1): value is number {
  return typeof value === "number" && value >= 0 && Number.isFinite(value) && value * unitMs <= Number.MAX_SAFE_INTEGER;
}
