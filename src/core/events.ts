import { EventEmitter } from "node:events";
import type { ChildLifecycleEvent, EphemeralSessionEndedEvent, SignalRecord, TranscriptCommitEvent } from "@unblocklabs/ooda-sdk";

export interface HarnessEventMap {
  "transcript.committed": TranscriptCommitEvent;
  "child.lifecycle": ChildLifecycleEvent;
  "session.ephemeralEnded": EphemeralSessionEndedEvent;
  /** Published strictly after the signal's transaction commits. */
  "signal.committed": SignalRecord;
}

export class HarnessEventBus {
  private readonly emitter = new EventEmitter();

  constructor() {
    this.emitter.setMaxListeners(0); // never artificially cap listeners
  }

  emit<K extends keyof HarnessEventMap>(event: K, payload: HarnessEventMap[K]): void {
    this.emitter.emit(event, payload);
  }

  on<K extends keyof HarnessEventMap>(
    event: K,
    listener: (payload: HarnessEventMap[K]) => void | Promise<void>,
  ): () => void {
    const safely = (payload: HarnessEventMap[K]) => {
      try {
        void Promise.resolve(listener(payload)).catch((err: unknown) => console.warn(`[hook:${event}]`, err));
      } catch (err) {
        console.warn(`[hook:${event}]`, err);
      }
    };
    this.emitter.on(event, safely);
    return () => {
      this.emitter.off(event, safely);
    };
  }
}
