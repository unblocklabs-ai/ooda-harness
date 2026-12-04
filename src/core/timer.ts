export const MAX_NODE_TIMER_MS = 2_147_483_647;

export function isDuration(value: unknown, unitMs = 1): value is number {
  return typeof value === "number" && value >= 0 && Number.isFinite(value) && value * unitMs <= Number.MAX_SAFE_INTEGER;
}

// Node clamps oversized delays to 1ms. Rearm instead of imposing a time limit.
export function startTimer(delayMs: number, callback: () => void): () => void {
  if (!isDuration(delayMs)) throw new Error("Invalid timer duration");
  const start = performance.now();
  let timer: ReturnType<typeof setTimeout>;
  function arm(remaining: number): void {
    timer = setTimeout(() => {
      const left = delayMs - (performance.now() - start);
      if (left > 0) arm(left);
      else callback();
    }, Math.min(MAX_NODE_TIMER_MS, Math.ceil(remaining)));
  }
  arm(delayMs);
  return () => clearTimeout(timer);
}
