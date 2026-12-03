import { EventEmitter } from "node:events";
import type { OodaHostContext } from "@unblocklabs/ooda-sdk";
import type { ChildRunRecord, CronJob, Principal } from "../types.ts";

export interface HarnessEventMap {
  "message.committed": Parameters<Parameters<OodaHostContext["onMessageCommitted"]>[0]>[0];
  "turn.ended": Parameters<Parameters<OodaHostContext["onTurnEnded"]>[0]>[0];
  "turn.started": {
    runId: string;
    sessionId: string;
    principal: Principal;
  };
  "child.spawned": { child: ChildRunRecord };
  "child.progress": {
    runId: string;
    childSessionId: string;
    parentSessionId: string;
    toolName?: string;
    isError?: boolean;
    durationMs?: number;
    statusText?: string;
  };
  "child.ended": { child: ChildRunRecord };
  "cron.reconciled": { jobs: CronJob[] };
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
