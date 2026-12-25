import { directorEnabled } from "../config.ts";
import type { OodaEngine } from "../core/engine.ts";
import { isEffectBarrierTripped, outageHoldUntil, retryableOutage } from "../core/outage.ts";
import { blockedChallengeWake, directorCompletionWake } from "../core/roles.ts";
import type { StateDb } from "../store/db.ts";
import { inboxRuns, isDeadlineItem } from "../store/inbox.ts";
import { HARNESS_AUTHOR, isActiveObjective } from "../store/objectives.ts";
import { ceilingKey, nothingToDecide, principalKey } from "../subagents/ledger-coordinator.ts";
import type { SubagentManager } from "../subagents/manager.ts";
import type { EnqueuePendingDeliveryInput } from "../store/resilience.ts";
import type { ChildRunRecord, ChildRunTelemetry, InboxItem, ObjectiveRecord, OodaConfig, Principal } from "../types.ts";
import { iso } from "./wake.ts";

// Mouth directs every goal from a durable inbox. One invariant holds: an open goal always has running work, a pending
// inbox item, or a wait Mouth itself recorded. Everything here either moves an item into a Mouth turn or restores that.

type Route = { key: string; source: ChildRunRecord; principal: Principal };
/** One Mouth turn over the items it claimed. */
type DirectorTurn = {
  items: InboxItem[];
  /** The goals at claim time, to tell afterwards whether the turn decided anything. */
  goals: ObjectiveRecord[];
  runs: ChildRunRecord[];
  runId?: string; reminders: number; committed: boolean;
  /** The undecided goals as they stood at the last reminder. */
  remindedAt?: string;
};

export interface DirectorDeps {
  cfg: OodaConfig;
  db: StateDb;
  engine: OodaEngine;
  subagents: Pick<SubagentManager, "wakeDirector">;
  /** False while the daemon is quiesced or stopping. */
  canDispatch: () => boolean;
  isStopping: () => boolean;
  /** Puts a reply that could not be posted into the durable outbox. */
  queueReply: (reply: EnqueuePendingDeliveryInput) => void;
}

/** A failed wake's items come back after this long when stall re-asks, whose delay they normally share, are off. */
const FAILED_WAKE_RETRY_SEC = 300;

const eventText: Partial<Record<InboxItem["kind"], string>> = {
  timer: "A scheduled check is due", watch_fired: "A watch fired", cron_result: "A cron job needs attention", alert: "Alert",
  stall: "Nothing is running on this goal and no decision was recorded",
};

export class ObjectiveDirector {
  private readonly deps: DirectorDeps;
  /** Wakes waiting in a session queue: later items for the same route join them. */
  private readonly queued = new Set<string>();
  private readonly turns = new Map<string, DirectorTurn>();
  /** Turns holding inbox claims, including those whose run has not started. */
  private readonly holding = new Set<DirectorTurn>();

  constructor(deps: DirectorDeps) { this.deps = deps; }

  /** Boot: hand back items a previous daemon died holding, and wake Mouth for every goal the restart left without work. */
  recover(now = Date.now()): void {
    const { db } = this.deps;
    db.releaseClaimedInbox();
    for (const { objectiveId, originConversationId: conversationId, latestRunId } of db.listUndecidedObjectives()) {
      db.enqueueInboxItem({ conversationId, kind: "stall", eventKey: `recovery:${objectiveId}:${now}`, objectiveId, runId: latestRunId, dueAt: now, now,
        payload: { reason: "The service restarted while this goal had no recorded decision" } });
    }
    this.drain(now);
  }

  /** Admission reopened after maintenance: claims no live turn holds go back to the queue, and held work resumes. */
  resume(now = Date.now()): void {
    this.deps.db.releaseClaimedInbox({ except: [...this.holding].flatMap(({ items }) => items.map(({ id }) => id)) });
    this.drain(now);
  }

  /** Turns everything due into Mouth wakes: schedules, timers, fired watches, and goals someone left undecided. */
  drain(now = Date.now()): void {
    const { db, canDispatch } = this.deps;
    if (!canDispatch()) return;
    db.enqueueScheduledChecks(now);
    this.stall(db.listUndecidedObjectives(), now);
    for (const conversationId of new Set(db.listDueInboxItems(now).map((item) => item.conversationId))) this.dispatch(conversationId, now);
  }

  /** An assignment ended and its inbox item is committed. */
  runEnded(child: ChildRunRecord): void {
    const parent = this.deps.db.getSessionById(child.parentSessionId);
    if (parent) this.dispatch(parent.conversationId);
  }

  /** What a cleanly finished director turn still owes, or undefined to let it stop. */
  guard(runId: string): string | undefined {
    const turn = this.turns.get(runId);
    const { maxDecisionReminders } = this.deps.cfg.objectives.director;
    if (!turn || (maxDecisionReminders > 0 && turn.reminders >= maxDecisionReminders)) return;
    const undecided = this.undecided(turn);
    if (!undecided.length) return;
    // Unlimited reminders still end once one moved nothing: the durable stall asks again later, outside this turn.
    const state = JSON.stringify(undecided.map(({ objectiveId, version }) => [objectiveId, version]));
    if (maxDecisionReminders === 0 && state === turn.remindedAt) return;
    turn.remindedAt = state;
    turn.reminders++;
    return `[Director] Do not stop yet: ${undecided.map(({ objectiveId, title }) => `"${title}" (${objectiveId})`).join(", ")} ${undecided.length === 1 ? "is" : "are"} open with nothing running and no decision. `
      + "Decide now for each: objectives continue (start the next pass), wait (reason, and until if there is a time), or finish (achieved or concluded). "
      + "Your reply so far is kept and will be delivered. Do not repeat it: afterwards reply NO_REPLY unless there is something new to add.";
  }

  /** The turn's transcript is durable: its items are handled, and a goal it still left undecided is asked about again later. */
  committed(runId: string): void {
    const turn = this.turns.get(runId);
    if (!turn) return;
    const { db } = this.deps;
    turn.committed = true;
    db.markInboxDone(turn.items.map(({ id }) => id));
    // Re-read: this turn may itself have recorded a resolution (retried, dismissed) since it claimed the runs.
    for (const { runId } of turn.runs) {
      if (!db.getChildRun(runId)?.resolution) db.resolveLedgerEntry(runId, "resolved", "Handled by Mouth", { skipLegacyReschedule: true });
    }
    this.stall(this.undecided(turn), Date.now(), turn.items);
  }

  private undecided({ items, goals }: DirectorTurn): ObjectiveRecord[] {
    return this.deps.db.listUndecidedObjectives({ objectiveIds: goals.map(({ objectiveId }) => objectiveId), ignoreInboxIds: items.map(({ id }) => id) });
  }

  /** Asks again later, twice as late each time in a row; `asked` holds the stalls the ending turn just ignored. */
  private stall(objectives: readonly ObjectiveRecord[], now: number, asked: readonly InboxItem[] = []): void {
    const { db, cfg } = this.deps;
    const { stallBackoffSec, maxWaitSec } = cfg.objectives.director;
    if (stallBackoffSec === 0) return;
    for (const { objectiveId, originConversationId: conversationId } of objectives) {
      const attempt = 1 + Math.max(-1, ...asked.filter((item) => item.kind === "stall" && item.objectiveId === objectiveId)
        .map(({ payload }) => Number(payload.attempt ?? -1)));
      const delaySec = Math.min(stallBackoffSec * 2 ** attempt, maxWaitSec || 86_400);
      db.enqueueInboxItem({ conversationId, kind: "stall", eventKey: `stall:${objectiveId}:${now}`, objectiveId,
        dueAt: now + delaySec * 1000, now, payload: { attempt } });
    }
  }

  private dispatch(conversationId: string, now = Date.now()): void {
    if (!this.deps.canDispatch()) return;
    for (const { route } of this.due(conversationId, now)) {
      if (this.queued.has(route.key)) continue;
      this.queued.add(route.key);
      this.wake(conversationId, route).catch((err: unknown) => console.error("[director wake] could not hand items back:", err));
    }
  }

  /** The conversation's due items that still need Mouth, each with the session and authority its wake runs under. */
  private due(conversationId: string, now = Date.now()): { item: InboxItem; route: Route }[] {
    const { db } = this.deps;
    return db.listDueInboxItems(now, conversationId).flatMap((item) => {
      const objective = item.objectiveId === null ? null : db.getObjective(item.objectiveId);
      if (!objective || this.isSettled(item, objective)) {
        db.markInboxDone([item.id], now);
        return [];
      }
      const route = this.route(item, objective);
      return route ? [{ item, route }] : [];
    });
  }

  /** Whether events since the item was queued already answered it. */
  private isSettled(item: InboxItem, objective: ObjectiveRecord): boolean {
    const { db } = this.deps;
    if (!isActiveObjective(objective)) return true;
    if (isDeadlineItem(item)) return item.payload.deadlineAt !== objective.deadlineAt;
    const undecided = () => db.listUndecidedObjectives({ objectiveIds: [objective.objectiveId], ignoreInboxIds: [item.id] }).length > 0;
    if (item.kind === "stall") return !undecided();
    // Mouth read the result inline (a direct wait) and has already moved the goal on.
    return item.kind === "run_ended" && !!db.getChildRun(item.runId!)?.resolution && !undecided();
  }

  private route(item: InboxItem, objective: ObjectiveRecord): Route | null {
    const { db, engine } = this.deps;
    const conversation = db.getConversation(item.conversationId);
    if (!conversation) return null;
    const runId = item.runId ?? objective.latestRunId;
    const latest = runId === null ? null : db.getChildRun(runId);
    const parent = latest && db.getSessionById(latest.parentSessionId);
    // A run started from another conversation lends this wake neither its route nor its sender.
    const run = parent?.conversationId === item.conversationId ? latest : null;
    const session = run && parent && parent.status !== "archived" ? parent
      : db.getLatestActiveRootSessionForConversation(item.conversationId)
        ?? db.mintRootSessionForConversation(item.conversationId, { title: objective.title });
    const origin = { medium: objective.originMedium ?? null, accountId: objective.originAccountId ?? null, channelId: objective.originChannelId ?? null,
      threadId: objective.originThreadId ?? null };
    // A goal with no attempt from here wakes under the ceiling it was created with, as its attempts would.
    const base: ChildRunRecord = run ?? {
      runId: "", childSessionId: "", parentSessionId: session.sessionId, label: objective.title, task: objective.objective, runner: "", model: null,
      status: "completed", cardMessageId: null, startedAt: objective.createdAt, endedAt: null, resultText: null, error: null,
      telemetry: { ...objective.authorityCeiling, originPrincipal: objective.originPrincipal } as unknown as ChildRunTelemetry, ...origin,
    };
    const source = { ...base, ...(!base.medium && origin), parentSessionId: session.sessionId };
    const medium = source.medium ?? conversation.medium;
    const sender = source.telemetry?.originPrincipal;
    const principal: Principal = {
      ...(sender?.medium === medium && sender), medium, chatType: conversation.chatType, accountId: source.accountId ?? undefined,
      channelId: source.channelId ?? undefined, threadId: source.threadId ?? undefined, messageId: undefined,
    };
    // Nobody would read the reply: keep the item for a process that can deliver it.
    if (medium === "cli" && !engine.hasCompletionSink(principal)) return null;
    return { source, principal, key: JSON.stringify([source.parentSessionId, medium, source.accountId, source.channelId, source.threadId,
      principalKey(principal), ceilingKey(source.telemetry)]) };
  }

  private async wake(conversationId: string, { key, source, principal }: Route): Promise<void> {
    let turn: DirectorTurn | undefined;
    let failure: unknown;
    try {
      const result = await this.deps.subagents.wakeDirector({
        source, principal,
        take: () => {
          this.queued.delete(key);
          turn = this.claim(conversationId, key);
          if (!turn) throw nothingToDecide;
          return turn.runs;
        },
        compose: (payloads) => this.compose(turn!, payloads),
        thinkingLevel: () => turn && isBlockedChallenge(turn) ? this.deps.cfg.objectives.director.thinkingLevel : undefined,
        onRunStart: (runId) => {
          turn!.runId = runId;
          this.turns.set(runId, turn!);
        },
        queueReply: this.deps.queueReply,
      });
      if (result?.error !== undefined) console.error("[director wake] reply not posted:", result.error);
    } catch (err) {
      if (err === nothingToDecide) return;
      failure = err;
    } finally {
      this.queued.delete(key);
      if (turn?.runId) this.turns.delete(turn.runId);
      if (turn) this.holding.delete(turn);
    }
    if (!turn && failure !== undefined) this.defer(conversationId, key, failure);
    else if (turn && !turn.committed) this.release(turn, failure);
    else if (turn && failure !== undefined) console.error("[director wake] failed after its turn committed:", failure);
  }

  private claim(conversationId: string, key: string): DirectorTurn | undefined {
    const { db } = this.deps;
    const now = Date.now();
    const mine = new Set(this.due(conversationId, now).flatMap(({ item, route }) => route.key === key ? [item.id] : []));
    const items = mine.size ? db.claimDueInboxForConversation(conversationId, now, ({ id }) => mine.has(id)) : [];
    if (!items.length) return;
    try { return this.openTurn(items, now); }
    catch (err) {
      db.releaseClaimedInbox({ ids: items.map(({ id }) => id) });
      throw err;
    }
  }

  private openTurn(items: InboxItem[], now: number): DirectorTurn {
    const { db } = this.deps;
    // What Mouth was waiting for has happened (or timed out): the goal is open again until it decides.
    for (const { objectiveId, kind } of items) {
      if (kind === "run_ended" || db.getObjective(objectiveId!)?.status !== "blocked") continue;
      db.updateObjective({ objectiveId: objectiveId!, status: "open", nextCheckAt: null, author: HARNESS_AUTHOR, now,
        note: `${eventText[kind]}; the wait is over`, noteKind: "wait_ended" });
    }
    const goals = [...new Set(items.map(({ objectiveId }) => objectiveId!))].flatMap((id) => db.getObjective(id) ?? []);
    const runIds = new Set(items.flatMap(inboxRuns).map(({ runId }) => runId));
    const own = new Set(items.map(({ runId }) => runId));
    // A sibling Mouth already handled appears in the group's snapshot only; its full result is in the transcript.
    const runs = [...runIds].flatMap((id) => db.getChildRun(id) ?? [])
      .filter((run) => run.status !== "running" && (own.has(run.runId) || !run.resolution));
    const turn: DirectorTurn = { items, goals, runs, reminders: 0, committed: false };
    this.holding.add(turn);
    return turn;
  }

  private compose(turn: DirectorTurn, payloads: readonly Record<string, unknown>[]): string {
    const { items, goals, runs } = turn;
    const sections = goals.map((goal) => {
      const mine = items.filter(({ objectiveId }) => objectiveId === goal.objectiveId);
      const events = mine.flatMap(({ kind, payload, dueAt }) => kind === "run_ended" ? []
        : [`${eventText[kind]}${payload.reason ? `: ${String(payload.reason)}` : ""} (${iso(dueAt)})`]);
      const running = this.deps.db.listObjectiveRuns(goal.objectiveId).filter(({ status }) => status === "running").map(({ runId, label }) => ({ runId, label }));
      const group = mine.findLast(({ payload }) => Array.isArray(payload.assignments) && payload.assignments.length > 1)?.payload.assignments;
      const facts = JSON.stringify({ objectiveId: goal.objectiveId, title: goal.title, objective: goal.objective, status: goal.status,
        pass: goal.iterationCount + 1, continueUntil: iso(goal.continueUntil) ?? undefined, deadline: iso(goal.deadlineAt) ?? undefined,
        ...(group ? { parallelAssignments: group } : {}), ...(running.length && { stillRunning: running }) });
      return [
        `## Goal ${goal.objectiveId}\n${facts}`,
        goal.originalRequest && `Original request (verbatim):\n${goal.originalRequest}`,
        goal.deliverables.length > 0 && `Deliverables:\n${goal.deliverables.map((item) => `- ${item}`).join("\n")}`,
        events.length > 0 && `Events:\n${events.map((event) => `- ${event}`).join("\n")}`,
        ...payloads.flatMap((payload, index) => runs[index]?.objectiveId === goal.objectiveId ? [`Assignment report:\n${JSON.stringify(payload)}`] : []),
      ].filter(Boolean).join("\n\n");
    });
    return [isBlockedChallenge(turn) && blockedChallengeWake, directorCompletionWake, ...sections].filter(Boolean).join("\n\n");
  }

  /** The wake failed before it claimed anything: its route's due items wait, so the next tick does not repeat the failure. */
  private defer(conversationId: string, key: string, failure: unknown): void {
    if (this.deps.isStopping()) return;
    console.error("[director wake] failed before its turn started:", failure);
    const ids = this.due(conversationId).flatMap(({ item, route }) => route.key === key ? [item.id] : []);
    this.deps.db.deferInbox(ids, this.retryAt());
  }

  private retryAt(): number {
    return Date.now() + (this.deps.cfg.objectives.director.stallBackoffSec || FAILED_WAKE_RETRY_SEC) * 1000;
  }

  /** The turn never committed: hand its items back, except where it had already decided. */
  private release({ items, goals }: DirectorTurn, failure: unknown): void {
    const { db, cfg, isStopping } = this.deps;
    // Shutdown keeps the claims: the next boot releases them. Maintenance does not, since no boot follows it.
    if (isStopping()) return;
    const outage = failure === undefined || isEffectBarrierTripped(failure) ? undefined : retryableOutage(failure);
    if (failure !== undefined) console.error("[director wake]", outage ? outage.message : failure);
    const decided = new Set(goals.filter((goal) => {
      const now = db.getObjective(goal.objectiveId);
      return now?.status !== goal.status || now.iterationCount !== goal.iterationCount;
    }).map(({ objectiveId }) => objectiveId));
    const [done, owed] = [true, false].map((value) => items.filter(({ objectiveId }) => decided.has(objectiveId!) === value).map(({ id }) => id));
    db.markInboxDone(done);
    db.releaseClaimedInbox({ ids: owed, dueAt: Math.max(this.retryAt(), outage ? outageHoldUntil(cfg, db, outage) : 0) });
  }
}

const isBlockedChallenge = ({ items }: DirectorTurn) => items.some(({ payload }) => payload.blockerClaimed === true);

/** Pinned after compaction, when the transcript that held a conversation's goals was just summarized away. */
export function openGoalsPin(cfg: OodaConfig, db: StateDb, sessionId: string, conversationId: string): string[] {
  if (!directorEnabled(cfg) || db.getSessionById(sessionId)?.parentSessionId) return [];
  const goals = db.listObjectives({ statuses: ["open", "blocked"], originConversationId: conversationId, includeParked: false });
  if (!goals.length) return [];
  const view = goals.map(({ objectiveId, title, status, originalRequest, objective, iterationCount, blockerSummary, continueUntil, deadlineAt }) => ({
    objectiveId, title, status, request: originalRequest ?? objective, pass: iterationCount + 1, waitingFor: blockerSummary ?? undefined,
    continueUntil: iso(continueUntil) ?? undefined, deadline: iso(deadlineAt) ?? undefined,
    running: db.listObjectiveRuns(objectiveId).filter((run) => run.status === "running").map(({ runId, label }) => ({ runId, label })),
  }));
  return [`<open_objectives>\nGoals you direct in this conversation, as of now:\n${JSON.stringify(view).replaceAll("<", "\\u003c")}\n</open_objectives>`];
}
