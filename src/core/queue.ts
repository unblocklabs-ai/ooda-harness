export function trackPending<T, P extends Promise<T>>(pending: Set<Promise<T>>, promise: P): P {
  pending.add(promise);
  const settled = () => pending.delete(promise);
  void promise.then(settled, settled);
  return promise;
}

/**
 * Per-key serial async queue (inspired by unblocklabs-ai/unblock src/core/queue.ts).
 * Tasks sharing a conversation key execute strictly in order; distinct keys run concurrently.
 */
export class KeyedQueue {
  private readonly tails = new Map<string, Promise<void>>();

  enqueue<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.tails.get(key) ?? Promise.resolve();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const tail = prev.then(() => gate);
    this.tails.set(key, tail);

    return prev
      .then(() => fn())
      .finally(() => {
        release();
        if (this.tails.get(key) === tail) {
          this.tails.delete(key);
        }
      });
  }

  activeKeys(): string[] {
    return Array.from(this.tails.keys());
  }
}
