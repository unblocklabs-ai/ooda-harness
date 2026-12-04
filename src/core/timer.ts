// Node clamps oversized delays to 1ms. Rearm instead of imposing a time limit.
export function startTimer(delayMs: number, callback: () => void): () => void {
  const start = performance.now();
  let timer: ReturnType<typeof setTimeout>;
  function arm(remaining: number): void {
    timer = setTimeout(() => {
      const left = delayMs - (performance.now() - start);
      if (left > 0) arm(left);
      else callback();
    }, Math.min(2_147_483_647, Math.ceil(remaining)));
  }
  arm(delayMs);
  return () => clearTimeout(timer);
}
