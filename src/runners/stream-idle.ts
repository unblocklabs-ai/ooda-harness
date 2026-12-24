import { createStreamIdleWatchdog, type StreamIdleError } from "@unblocklabs/ooda-sdk";
export { createStreamIdleWatchdog, StreamIdleError, type StreamIdleWatchdog } from "@unblocklabs/ooda-sdk";

/** `first-token`: from the start of a model request to its first content. `streaming`: everything after it. */
export type StreamPhase = "first-token" | "streaming" | "compaction";

export interface StreamStallInfo {
  phase: StreamPhase;
  /** Time since the current model request (or compaction) started. */
  elapsedMs: number;
  /** The limit in force in this phase; 0 = unlimited. */
  timeoutSec: number;
}

export type StreamWatchdog = ReturnType<typeof createStreamWatchdog>;

/**
 * Two deadlines for Pi model streams. Reasoning models can stay silent for minutes before their first token, so that
 * wait is a fixed deadline from the request's start, which only content ends. The idle watchdog covers the rest.
 */
export function createStreamWatchdog({ firstTokenTimeoutSec, idleTimeoutSec }: { firstTokenTimeoutSec: number; idleTimeoutSec: number },
  onStall: (err: StreamIdleError) => void) {
  const first = createStreamIdleWatchdog(firstTokenTimeoutSec, onStall);
  const idle = createStreamIdleWatchdog(idleTimeoutSec, onStall);
  let phase: StreamPhase = "streaming";
  let since = performance.now();
  const enter = (next: StreamPhase): void => {
    phase = next;
    if (next !== "streaming") since = performance.now();
    if (next !== "first-token") first.pause();
  };
  return {
    /** A model request begins, after `delayMs` when it is a scheduled retry. */
    requestStarted(delayMs = 0): void {
      enter("first-token");
      idle.resetTools();
      idle.pause();
      first.touch(delayMs);
    },
    /** The model produced content, or its reply ended. */
    content(): void {
      if (phase !== "streaming") enter("streaming");
      idle.touch();
    },
    /** Other activity: re-arms the idle deadline, but never extends the wait for a first token. */
    touch(): void {
      if (phase !== "first-token") idle.touch();
    },
    compaction(delayMs?: number): void {
      if (phase !== "compaction") enter("compaction");
      idle.compaction(delayMs);
    },
    toolStarted(id: string): void {
      enter("streaming");
      idle.toolStarted(id);
    },
    toolEnded: idle.toolEnded,
    resetTools(): void {
      idle.resetTools();
      if (phase === "first-token") idle.pause();
    },
    pause(): void {
      first.pause();
      idle.pause();
    },
    stop(): void {
      first.stop();
      idle.stop();
    },
    describe(): StreamStallInfo {
      return { phase, elapsedMs: Math.round(performance.now() - since),
        // The shared watchdog gives a compaction summary five idle windows.
        timeoutSec: phase === "first-token" ? firstTokenTimeoutSec : phase === "compaction" ? idleTimeoutSec * 5 : idleTimeoutSec };
    },
  };
}
