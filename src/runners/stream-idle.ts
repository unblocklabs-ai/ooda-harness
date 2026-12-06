import { startTimer } from "@unblocklabs/ooda-sdk";

export class StreamIdleError extends Error {
  readonly code = "STREAM_IDLE_TIMEOUT";
  readonly retryable = true;

  constructor(timeoutSec: number) {
    super(`Provider stream stalled for ${timeoutSec}s`);
    this.name = "StreamIdleError";
  }
}

export function createStreamIdleWatchdog(timeoutSec: number, onStall: (err: StreamIdleError) => void) {
  let holdDepth = 0;
  let stopped = false;
  let cancel: (() => void) | undefined;

  function arm(extraMs = 0): void {
    cancel?.();
    if (stopped || holdDepth || !(timeoutSec > 0)) return;
    const duration = Math.min(Number.MAX_SAFE_INTEGER, timeoutSec * 1000 + Math.max(0, extraMs));
    cancel = startTimer(duration, () => {
      stop();
      onStall(new StreamIdleError(timeoutSec));
    });
  }

  function stop(): void {
    stopped = true;
    pause();
  }

  function pause(): void {
    cancel?.();
    cancel = undefined;
  }

  return {
    touch(extraMs?: number): void {
      arm(extraMs);
    },
    compaction(delayMs = 0): void {
      // Pi consumes the summary via .result(), without normal stream events.
      // Allow five idle windows per summary attempt, plus any announced retry
      // delay. A stuck summary still expires; zero disables both watchdogs.
      arm(timeoutSec * 4000 + delayMs);
    },
    hold(): void {
      if (stopped) return;
      if (holdDepth++ === 0) {
        cancel?.();
        cancel = undefined;
      }
    },
    release(): void {
      if (stopped || holdDepth === 0) return;
      if (--holdDepth === 0) arm();
    },
    resetHold(): void {
      if (holdDepth === 0) return;
      holdDepth = 0;
      arm();
    },
    pause,
    stop,
  };
}
