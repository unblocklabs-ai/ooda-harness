import { startTimer } from "@unblocklabs/ooda-sdk";

export function startDeadline(ms: number, onExpire: () => void): () => void {
  if (!(ms > 0) || !Number.isFinite(ms)) return () => {};
  const clamped = Math.min(Math.trunc(ms), Number.MAX_SAFE_INTEGER);
  return startTimer(clamped, onExpire);
}

/** Chunked, abort-aware sleep backed by SDK startTimer (safe beyond 2^31-1 ms). */
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  if (!(ms > 0) || !Number.isFinite(ms)) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      cancel();
      reject(signal?.reason ?? new Error("Aborted"));
    };
    const cancel = startDeadline(ms, () => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    });
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}
