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

  isBusy(key: string): boolean {
    return this.tails.has(key);
  }

  activeKeys(): string[] {
    return Array.from(this.tails.keys());
  }
}
