import { startDeadline } from "./deadline.ts";

export interface LeaseOptions {
  reason: string;
  /** Maximum ms to wait. 0 = wait indefinitely until abort or shutdown. */
  timeoutMs?: number;
  signal?: AbortSignal;
}

export interface DesktopLeaseHandle {
  readonly sessionId: string;
  readonly leaseId: string;
  readonly reason: string;
  readonly signal: AbortSignal;
}

interface Owner {
  sessionId: string;
  leaseId: string;
  reason: string;
  running: boolean;
  revoked?: { closing: boolean; drained: Promise<void>; finish: () => void };
  revocation: AbortController;
}

interface LeaseRequest {
  sessionId: string;
  options: LeaseOptions;
  expiresAt: number;
  timeoutError: () => Error;
  resolve: (owner: Owner) => void;
  reject: (error: unknown) => void;
}

/** Lean FIFO single-writer desktop mutex with per-session cancellation and clean shutdown drain. */
export class DesktopLease {
  private owner?: Owner;
  private closed = false;
  private readonly queue: LeaseRequest[] = [];
  private readonly endedSessions = new Set<string>();
  private seq = 0;
  private readonly defaultTimeoutMs: number;

  constructor(defaultTimeoutMs = 0) {
    this.defaultTimeoutMs = defaultTimeoutMs;
  }

  async withLease<T>(
    sessionId: string,
    options: LeaseOptions,
    fn: (handle: DesktopLeaseHandle, signal: AbortSignal) => Promise<T>,
  ): Promise<T> {
    this.checkAdmission(sessionId, options.signal);
    const owner = await this.enqueue(sessionId, options);
    try {
      const combined = options.signal
        ? AbortSignal.any([options.signal, owner.revocation.signal])
        : owner.revocation.signal;
      combined.throwIfAborted();
      if (this.owner !== owner || owner.revoked) {
        throw new Error("macOS desktop lease revoked before callback entry");
      }
      const handle: DesktopLeaseHandle = {
        sessionId: owner.sessionId,
        leaseId: owner.leaseId,
        reason: owner.reason,
        signal: owner.revocation.signal,
      };
      return await fn(handle, combined);
    } finally {
      owner.running = false;
      this.releaseOwner(owner);
    }
  }

  async releaseSession(sessionId: string): Promise<void> {
    this.endedSessions.add(sessionId);
    const error = new Error(`Session ${sessionId} ended while holding or waiting for macOS desktop lease`);
    this.cancelQueued((q) => q.sessionId === sessionId, error);
    if (this.owner?.sessionId === sessionId) await this.revoke(this.owner, error, false);
  }

  async dispose(): Promise<void> {
    const error = new Error("macOS desktop lease is shut down");
    this.cancelQueued(() => true, error);
    if (this.owner) await this.revoke(this.owner, error, true);
    else this.closed = true;
    this.endedSessions.clear();
  }

  private checkAdmission(sessionId: string, signal?: AbortSignal): void {
    if (this.closed || this.owner?.revoked?.closing) throw new Error("macOS desktop lease is shut down");
    if (this.endedSessions.has(sessionId)) throw new Error(`Session ${sessionId} already ended`);
    signal?.throwIfAborted();
  }

  private enqueue(sessionId: string, options: LeaseOptions): Promise<Owner> {
    const { timeoutMs = this.defaultTimeoutMs, signal } = options;
    const expiresAt = timeoutMs > 0 ? performance.now() + timeoutMs : Infinity;
    const timeoutError = () => new Error(`Timed out after ${timeoutMs}ms waiting for macOS desktop lease`);
    return new Promise((resolve, reject) => {
      const cancel = (error: unknown) => {
        const i = this.queue.indexOf(request);
        if (i !== -1) this.queue.splice(i, 1)[0].reject(error);
      };
      const onAbort = () => cancel(signal?.reason ?? new Error("Aborted"));
      const cancelDeadline = startDeadline(expiresAt - performance.now(), () => cancel(timeoutError()));
      const cleanup = () => {
        cancelDeadline();
        signal?.removeEventListener("abort", onAbort);
      };
      const request: LeaseRequest = {
        sessionId,
        options,
        expiresAt,
        timeoutError,
        resolve: (owner) => {
          cleanup();
          resolve(owner);
        },
        reject: (error) => {
          cleanup();
          reject(error);
        },
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      this.queue.push(request);
      this.advance();
    });
  }

  private cancelQueued(matches: (q: LeaseRequest) => boolean, error: Error): void {
    for (let i = this.queue.length - 1; i >= 0; i -= 1) {
      if (matches(this.queue[i])) this.queue.splice(i, 1)[0].reject(error);
    }
  }

  private revoke(owner: Owner, error: Error, closing: boolean): Promise<void> {
    if (owner.revoked) {
      owner.revoked.closing ||= closing;
      return owner.revoked.drained;
    }
    let finish!: () => void;
    const drained = new Promise<void>((resolve) => { finish = resolve; });
    owner.revoked = { closing, drained, finish };
    owner.revocation.abort(error);
    if (!owner.running) this.releaseOwner(owner);
    return drained;
  }

  private releaseOwner(owner: Owner): void {
    if (this.owner !== owner || owner.running) return;
    this.owner = undefined;
    owner.revoked?.finish();
    if (owner.revoked?.closing) {
      this.closed = true;
      return;
    }
    this.advance();
  }

  private advance(): void {
    while (!this.closed && !this.owner && this.queue.length > 0) {
      const request = this.queue.shift()!;
      const { signal } = request.options;
      if (signal?.aborted) {
        request.reject(signal.reason ?? new Error("Aborted"));
      } else if (performance.now() >= request.expiresAt) {
        request.reject(request.timeoutError());
      } else {
        const owner: Owner = {
          sessionId: request.sessionId,
          leaseId: `mac-lease-${++this.seq}`,
          reason: request.options.reason,
          running: true,
          revocation: new AbortController(),
        };
        this.owner = owner;
        request.resolve(owner);
      }
    }
  }
}
