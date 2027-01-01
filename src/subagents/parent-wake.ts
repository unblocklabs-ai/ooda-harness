import { isSilentReply, type MediumDeliveryTarget, type RunnerTurnResult } from "@unblocklabs/ooda-sdk";
import type { DispatchTurnInput, OodaEngine } from "../core/engine.ts";
import { audienceForDestination } from "../core/visibility.ts";
import { childAlertWake, childCompletionWake, completionDirective, threadState } from "../core/roles.ts";
import type { StateDb } from "../store/db.ts";
import type { ChildRunRecord, ChildRunTelemetry, OodaConfig, Principal } from "../types.ts";
import { childCeiling, controlAuthority, dominatesToolAuthority, intersectTools, readAuthoritySnapshot, unionTools, uniqueAuthorities } from "./tool-authority.ts";
import { trustedReceipt } from "./harness-facts.ts";

export type Deliver = (medium: string, target: MediumDeliveryTarget, text: string,
  source: Pick<RunnerTurnResult, "sessionId" | "runId">) => Promise<{ messageId?: string } | "queued" | undefined>;
const noPendingCompletions = Symbol("all child receipts were returned inline");

export type ReplyRoute = { medium: string; target: MediumDeliveryTarget };
/** A wake Mouth's director composes: `take` runs when the turn dequeues and throws `nothingToDecide` to drop it. */
export type DirectorWake = {
  replyTo?: ReplyRoute;
  source: ChildRunRecord; principal: Principal;
  take(): ChildRunRecord[];
  compose(payloads: readonly Record<string, unknown>[]): string;
  onRunStart(runId: string): void;
  settlement(): { itemIds: number[]; runIds: string[] };
  onCommitted(): void;
  scheduleDeliveries(): void;
};
/** How a committed wake's reply fared; `error` is why a reply that should have been posted was not. */
export type WakeDelivery = { delivered: boolean; silent: boolean; error?: unknown };
/** The outbound intent of a wake's reply. A queued redelivery reuses it, so an ambiguous send is never posted twice. */
export const wakeOperationId = (runId: string) => `wake:${runId}`;
/** Commit the route with the answer. The daemon can then claim this same operation for immediate delivery. */
export function wakeCompletion(route?: ReplyRoute, director?: DirectorWake, stale?: () => boolean): NonNullable<DispatchTurnInput["completion"]> {
  return {
    get director() { return director?.settlement(); },
    plan: ({ sessionId, runId, text, noReply }) => {
      if (!route || route.medium === "cli" || stale?.() || noReply || isSilentReply(text) || !text.trim()) return {};
      return { reply: { operationId: wakeOperationId(runId), sessionId, runId, ...route,
        payload: { kind: director ? "director_reply" : "wake_reply", text }, now: Date.now() } };
    },
    onCommitted: () => director?.onCommitted(),
  };
}

export const nothingToDecide = Symbol("every inbox item was settled before its turn");

type CompletionBatch = { children: Map<string, ChildRunRecord> };
type Options = {
  cfg: OodaConfig;
  db: StateDb;
  engine: OodaEngine;
  parentTurnOptions: (sessionId: string) => Partial<DispatchTurnInput> | undefined;
  deliver?: Deliver;
  onCliWake?: (reply: RunnerTurnResult) => void;
};

export function principalKey(principal?: Principal) {
  // Delivery never uses the original message ID; all audience and sender facts still matter.
  return principal && Object.entries(principal).filter(([key]) => key !== "messageId")
    .sort(([a], [b]) => a.localeCompare(b));
}

export function ceilingKey(telemetry?: ChildRunTelemetry) {
  const { toolConstraints, ...ceiling } = childCeiling(telemetry, true);
  // A constraint equal to the authority it narrows changes nothing: a goal's later assignments repeat it, its first has none.
  const own = JSON.stringify(ceiling.toolAuthority);
  return [telemetry?.spawnerPrincipal?.isOwner, ceiling, toolConstraints?.filter((constraint) => JSON.stringify(constraint) !== own)];
}

export function objectiveSummaryForRun(db: StateDb, runId: string) {
  const objective = db.getObjectiveForRun(runId);
  if (!objective) return;
  const { objectiveId, status: objectiveStatus, blockerSummary, unblockHint } = objective;
  return { objectiveId, objectiveStatus, blockerSummary, unblockHint };
}

export class ParentWakes {
  private readonly options: Options;
  private readonly abort = new AbortController();
  private readonly wakeups = new Map<Promise<unknown>, string>();
  private readonly completions = new Map<string, CompletionBatch>();
  /** Open batching windows: how to release each one early, and the parent session it belongs to. */
  private readonly windows = new Map<() => void, string>();

  constructor(options: Options) { this.options = options; }

  stop(): void { this.abort.abort(); }

  pendingWakes(sessions?: ReadonlySet<string>): Promise<unknown>[] {
    return [...this.wakeups].filter(([, wake]) => !sessions || sessions.has(wake)).map(([wake]) => wake);
  }

  scheduleCompletion(child: ChildRunRecord, principal: Principal): void {
    const { runId, parentSessionId, medium, channelId, threadId, accountId, telemetry } = child;
    const origin = telemetry?.originPrincipal;
    const key = origin?.userId?.trim() && principal.userId?.trim()
      ? JSON.stringify([parentSessionId, medium, channelId, threadId, { accountId },
        principalKey(principal), principalKey(origin), ceilingKey(telemetry)])
      : JSON.stringify([runId]);
    const pending = this.completions.get(key);
    if (pending) {
      pending.children.set(runId, child);
      return;
    }
    const batch: CompletionBatch = { children: new Map([[runId, child]]) };
    this.completions.set(key, batch);
    const closeBatch = () => {
      if (this.completions.get(key) === batch) this.completions.delete(key);
    };
    const prompt = this.options.cfg.subagents.wakePrompt ?? childCompletionWake;
    // Batch sibling completions inside the debounce window (0 = this event-loop burst), and keep accepting
    // compatible receipts until the parent turn dequeues.
    const wake = this.window(parentSessionId, this.options.cfg.subagents.completionDebounceMs).then(async () => {
      if (!batch.children.size) return;
      const result = await this.runParentWake(child, prompt, "Background agent finished", principal, () => {
        closeBatch();
        return [...batch.children.values()];
      });
      if (!result) return;
      const { completions, delivered, silent } = result;
      for (const entry of completions) {
        if (delivered || (silent && this.hasCommittedChildDelivery(entry))) {
          this.options.db.markChildWakeDelivered(entry.runId);
        }
      }
    }).catch((err: unknown) => {
      if (err !== noPendingCompletions && !this.abort.signal.aborted) console.error(`[child wake] ${parentSessionId}:`, err);
    }).finally(closeBatch);
    this.track(wake, parentSessionId);
  }

  /** Wakes an idle parent once for a severe worker alert, under the same authority and ceiling rules as a completion wake. */
  scheduleAlert(child: ChildRunRecord, text: string, principal: Principal): void {
    const wake = this.runParentWake(child, childAlertWake(text), "Background agent alert", principal)
      .catch((err: unknown) => { if (!this.abort.signal.aborted) console.error(`[alert wake] ${child.parentSessionId}:`, err); });
    this.track(wake, child.parentSessionId);
  }

  /** Queues one director turn in Mouth's session. Undefined: the session is gone, or the turn was aborted. */
  async wakeDirector(wake: DirectorWake): Promise<WakeDelivery | undefined> {
    const { source, principal } = wake;
    // One event-loop turn: siblings ending together share a wake, and the caller's own commit finishes first.
    const run = new Promise<void>((resolve) => setImmediate(resolve))
      .then(() => this.runParentWake(source, "", "Goal update", principal, () => wake.take(), wake));
    return this.track(run, source.parentSessionId);
  }

  /** Release pending batching windows now (e.g. before settling or archiving these parent sessions). */
  flushCompletions(sessions?: ReadonlySet<string>): void {
    for (const [release, sessionId] of [...this.windows]) if (!sessions || sessions.has(sessionId)) release();
  }

  /** Waits out a batching window; 0 = this event-loop turn, so siblings ending together still share a wake. */
  private window(sessionId: string, debounceMs = 0): Promise<void> {
    return new Promise<void>((resolve) => {
      if (debounceMs <= 0 || this.abort.signal.aborted) {
        setImmediate(resolve);
        return;
      }
      const release = () => {
        clearTimeout(timer);
        this.abort.signal.removeEventListener("abort", release);
        this.windows.delete(release);
        resolve();
      };
      const timer = setTimeout(release, debounceMs);
      this.windows.set(release, sessionId);
      // Stop releases the window at once; the aborted wake then exits without a turn.
      this.abort.signal.addEventListener("abort", release, { once: true });
    });
  }

  suppressCompletions(runIds: readonly string[]): void {
    for (const { children } of this.completions.values()) {
      for (const runId of runIds) children.delete(runId);
    }
  }

  get pendingWakeCount(): number { return this.wakeups.size; }

  private childRoute({ childSessionId, medium, channelId, threadId, accountId, telemetry }: ChildRunRecord) {
    if (medium && channelId && telemetry?.turnRunId) {
      return [childSessionId, telemetry.turnRunId, medium, { channelId, threadId, accountId }] as const;
    }
  }

  private threadWrites(child: ChildRunRecord) {
    const route = this.childRoute(child);
    return route ? this.options.db.listSurvivingOutboundDeliveries(...route) : [];
  }

  private hasCommittedChildDelivery(child: ChildRunRecord): boolean {
    const route = this.childRoute(child);
    return child.status === "completed" && !!route && this.options.db.hasSurvivingAnswerDelivery(...route);
  }

  private track<T>(wake: Promise<T>, parentSessionId: string): Promise<T> {
    this.wakeups.set(wake, parentSessionId);
    const cleanup = () => this.wakeups.delete(wake);
    void wake.then(cleanup, cleanup);
    return wake;
  }

  private async runParentWake(
    child: ChildRunRecord, prompt: string, displayText: string, principal: Principal,
    takeCompletions?: () => ChildRunRecord[], director?: DirectorWake,
  ): Promise<WakeDelivery & { completions: ChildRunRecord[] } | undefined> {
    const { db, engine, deliver, onCliWake, parentTurnOptions } = this.options;
    const parent = db.getSessionById(child.parentSessionId);
    if (this.abort.signal.aborted || !parent || parent.status === "archived") return;
    const { channelId, threadId } = child;
    const medium = director?.replyTo?.medium ?? principal.medium;
    const target = director ? director.replyTo?.target
      : channelId ? { channelId, accountId: principal.accountId, threadId: threadId ?? undefined } : undefined;
    const options = parentTurnOptions(parent.sessionId);
    const wake = childCeiling(child.telemetry, true);
    // A worker can narrow the parent's saved authority but cannot replace it with
    // the synthetic wake sender or a different conversation participant.
    const inherited = wake.capToolNames === undefined ? {} : {
      capToolNames: intersectTools(wake.capToolNames, options?.capToolNames),
      guardToolNames: unionTools(wake.guardToolNames, options?.guardToolNames),
      toolAuthority: wake.toolAuthority,
      toolConstraints: uniqueAuthorities([...wake.toolConstraints ?? [], options?.toolAuthority, ...options?.toolConstraints ?? []]),
      maxIsOwner: wake.maxIsOwner === false || options?.maxIsOwner === false ? false : undefined,
    };
    const completionPayload = (entry: ChildRunRecord) => {
      const { label, runId, status, resultText, error, telemetry } = entry;
      const unconsumedParentMessages: string[] = [];
      const texts = telemetry?.unconsumedParentMessages;
      const authors = telemetry?.unconsumedParentMessageAuthors;
      if (Array.isArray(texts) && Array.isArray(authors) && texts.length === authors.length &&
          inherited.capToolNames !== undefined && inherited.toolAuthority) {
        const current = engine.resolveToolAuthority(inherited.toolAuthority, inherited.toolConstraints);
        // Use the durable ceiling, not just today's narrower grant: this wake may wait in a session queue.
        const target = controlAuthority(inherited.capToolNames, inherited.guardToolNames,
          telemetry?.spawnerPrincipal?.isOwner !== false || current.isOwner);
        for (const [index, text] of texts.entries()) {
          const author = readAuthoritySnapshot(authors[index]);
          if (typeof text === "string" && author && dominatesToolAuthority(author, target)) unconsumedParentMessages.push(text);
        }
      }
      const receipt = trustedReceipt(telemetry?.harnessFacts, telemetry?.auditFlags);
      return { label, runId, status, ...(telemetry?.phase && { phase: telemetry.phase }),
        ...(telemetry?.progressNote && { progressNote: telemetry.progressNote }),
        ...(entry.wakeDelivered && { priorWakeDelivered: true }), threadWrites: this.threadWrites(entry), ...(receipt && { trustedReceipt: receipt }),
        ...(entry.structuredReport && { report: entry.structuredReport }), resultText, error,
        ...(unconsumedParentMessages.length > 0 && { unconsumedParentMessages }),
        ...(this.options.cfg.objectives.enabled && objectiveSummaryForRun(db, runId)) };
    };
    const postedByWorker = (entry: ChildRunRecord) =>
      entry.telemetry?.isOrchestrator === false && this.hasCommittedChildDelivery(entry);
    let dispatchPrompt: string | undefined;
    let completions: ChildRunRecord[] = [];
    const stale = () => !director && (this.abort.signal.aborted || db.getSessionByKey(parent.sessionKey)?.sessionId !== parent.sessionId);
    const deliveryReader = target ? audienceForDestination(this.options.cfg, engine.identitiesSnapshot(), db, {
      medium, accountId: target.accountId ?? principal.accountId ?? null, channelId: target.channelId, threadId: target.threadId ?? null,
    }) : undefined;
    const result = await engine.runTurn({
      ...options,
      ...inherited,
      ...(deliveryReader && { extraReaders: [deliveryReader] }),
      sessionKey: parent.sessionKey, lane: parent.lane,
      expectedSessionId: parent.sessionId, signal: this.abort.signal,
      principal: { ...principal, messageId: undefined, isBot: true }, displayText, cleanUserText: "",
      get prompt() {
        if (dispatchPrompt !== undefined) return dispatchPrompt;
        const basePrompt = prompt;
        if (!takeCompletions) return dispatchPrompt = basePrompt;
        // Engine first reads prompt in its keyed queue, before committing ingress.
        completions = takeCompletions();
        if (!completions.length && !director) throw noPendingCompletions;
        const payloads = completions.map(completionPayload);
        if (director) return dispatchPrompt = director.compose(payloads);
        const directive = completionDirective(completions);
        const delivery = completions.every(postedByWorker) ? threadState.posted
          : payloads.some(({ threadWrites }) => threadWrites.length) ? threadState.partial : threadState.nothing;
        dispatchPrompt = [directive, basePrompt, delivery].join("\n\n") +
          payloads.map((payload) => `\n\nInternal child completion:\n${JSON.stringify(payload)}`).join("");
        return dispatchPrompt;
      },
      ...(director && { onRunStart: (runId: string) => director.onRunStart(runId) }),
      completion: wakeCompletion(target ? { medium, target } : undefined, director, stale),
      internalWake: "child_completion",
      originPrincipal: options?.originPrincipal ?? child.telemetry?.originPrincipal,
    });
    if (result.aborted) return;
    const silent = result.noReply === true || isSilentReply(result.text);
    // The parent saw these results, even if no user-facing reply is delivered.
    db.acknowledgeChildWaitReceipts(parent.sessionId, completions.map(({ runId }) => runId), "wake");
    // A director's reply outlives shutdown in the outbox.
    if (stale()) return;
    let delivered = false;
    let error: unknown;
    if (silent) {
      // A wake-level receipt can identify a completion only in a single-child prompt.
      delivered = completions.length === 1 && !!target
        && db.hasSurvivingAnswerDelivery(result.sessionId, result.runId, medium, target);
    } else if (result.text.trim() && (!director || target || medium === "cli")) {
      try {
        if (director) this.abort.signal.throwIfAborted();
        if (principal.medium === "cli" && onCliWake) {
          await onCliWake(result);
          delivered = true;
        } else if (target) {
          const receipt = await deliver?.(medium, target, result.text, { sessionId: result.sessionId, runId: result.runId });
          delivered = receipt !== undefined;
        }
        if (!delivered) error = new Error(target ? `Medium ${medium} is unavailable` : "The goal has no channel to answer in");
      } catch (err) {
        if (!director) throw err;
        error = err;
      }
      if (!delivered) director?.scheduleDeliveries();
    }
    return { delivered, silent, completions, ...(error !== undefined && { error }) };
  }
}
