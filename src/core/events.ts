import { EventEmitter } from "node:events";
import type { ChildRunRecord, CronJob, Principal, TurnEvent, TurnResult } from "../types.ts";

export interface HarnessEventMap {
  "daemon.start": { startedAt: number };
  "daemon.stop": { stoppedAt: number };
  "channel.message_received": {
    principal: Principal;
    conversationKey: string;
    text: string;
    messageTs?: string;
  };
  "channel.message_sent": {
    channel: string;
    channelId: string;
    threadTs?: string;
    messageTs?: string;
    conversationKey?: string;
  };
  "turn.started": {
    runId: string;
    sessionId: string;
    conversationKey: string;
    principal: Principal;
  };
  "turn.event": {
    runId: string;
    sessionId: string;
    event: TurnEvent;
  };
  "turn.ended": {
    result: TurnResult;
    conversationKey: string;
    error?: string;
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
    this.emitter.on(event, listener);
    return () => {
      this.emitter.off(event, listener);
    };
  }
}
