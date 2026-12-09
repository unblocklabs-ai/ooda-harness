import type { AttentionGateCapability, ChildRunInfo, IngestCommitReceipt, Principal, SignalRecord } from "@unblocklabs/ooda-sdk";
import type { HarnessEventBus } from "../core/events.ts";
import type { IdentitySnapshot } from "../identities.ts";
import { captureAuthorityCeiling, live, resolveLivePrincipalIdentity, type Live, type ObjectiveRuntimeDeps } from "../objectives/access.ts";
import type { StateDb } from "../store/db.ts";
import { HARNESS_AUTHOR } from "../store/objectives.ts";
import type { HealthIncidentRecord } from "../store/resilience.ts";
import type { CronJobRecord, CronRunRecord, ObjectiveRecord, OodaConfig } from "../types.ts";
import { childTerminalSignal, cronRunSignal, healthIncidentSignal, messageReceivedSignal, SignalBus } from "./bus.ts";
import { AttentionGate, GATE_CONSUMER } from "./gate.ts";
import { SensorRunner } from "./sensors.ts";
import { createSituationContributor } from "./situation.ts";
import { WATCH_CONSUMER, WatchRuntime } from "./watches.ts";

export { canAudienceRead, conversationAudience, isGateCandidate, viewerForCaller, viewerForObjective } from "./access.ts";
export { HARNESS_SOURCE, SignalBus } from "./bus.ts";
export { GATE_CONSUMER } from "./gate.ts";
export { probeBuiltin, sensorKey, validateSensorSpec } from "./sensors.ts";
export { SITUATION_TOMBSTONE, SITUATION_WAKE_ID } from "./situation.ts";
export { evaluateWhenState, REDACTED_WATCH_NOTE, validateMatch, validateWhenState, WATCH_CONSUMER, watchView } from "./watches.ts";

/** A gate-opened objective runs as the owner-configured heartbeat principal under the live heartbeat policy. */
const GATE_PRINCIPAL: Principal = { medium: "heartbeat", chatType: "internal", isBot: true };
const PRUNE_EVERY_MS = 3_600_000;

export interface ObserveOptions {
  db: StateDb;
  bus: HarnessEventBus;
  cfg: Live<OodaConfig>;
  identities: Live<IdentitySnapshot>;
  objectiveDeps: ObjectiveRuntimeDeps;
  /** Make the Steward check these (now due) objectives immediately. */
  wakeObjectives: (objectiveIds: string[]) => void;
  getGate: () => AttentionGateCapability | undefined;
  escalate: (operationId: string, text: string) => void;
  logger?: Pick<Console, "warn">;
}

/**
 * Observe / delta(Env): Signal Bus, harness self-emitters, Tier-1 watches, Tier-2 gate, sensors, and the Situation
 * Board, as one unit the daemon starts after boot recovery and plugin load, and stops on shutdown.
 */
export class ObserveRuntime {
  readonly signals: SignalBus;
  readonly watches: WatchRuntime;
  readonly sensors: SensorRunner;
  readonly gate: AttentionGate;
  readonly situation: ReturnType<typeof createSituationContributor>;
  private readonly options: ObserveOptions;
  private readonly offs: Array<() => void> = [];
  private prunedAt = 0;

  constructor(options: ObserveOptions) {
    this.options = options;
    const { db, bus, cfg, identities, logger } = options;
    this.signals = new SignalBus(db, bus, cfg, logger);
    this.sensors = new SensorRunner({ db, cfg, logger });
    this.gate = new AttentionGate({ db, cfg, identities, getGate: options.getGate, wakeObjectives: options.wakeObjectives,
      escalate: options.escalate, openObjective: (signal, title, goal) => this.openObjective(signal, title, goal), logger });
    this.watches = new WatchRuntime({
      db, cfg, identities, wakeObjectives: options.wakeObjectives, logger,
      attachSensor: (raw, allowCode) => this.sensors.attach(raw, allowCode),
      onWatchesChanged: () => this.sensors.wake(),
      onDrained: () => { void this.gate.pump(); },
    }, (listener) => bus.on("signal.committed", listener));
    this.situation = createSituationContributor(options.objectiveDeps);
  }

  private get cfg() { return live(this.options.cfg); }

  /** Start consumers (catching up from their durable cursors) and the sensor scheduler. */
  start(): void {
    if (this.offs.length) return;
    this.offs.push(this.options.bus.on("child.lifecycle", (event) => { if (event.type === "ended") this.emitChildTerminal(event.child); }));
    this.prune();
    this.watches.start();
    this.sensors.start();
  }

  async stop(): Promise<void> {
    for (const off of this.offs.splice(0)) off();
    this.watches.stop();
    await Promise.allSettled([this.gate.stop(), this.sensors.stop()]);
  }

  /** Retention (`signals.retentionDays`) and TTL expiry; at most hourly. */
  prune(now = Date.now()): void {
    if (now - this.prunedAt < PRUNE_EVERY_MS) return;
    this.prunedAt = now;
    this.options.db.pruneExpiredSignals(this.cfg.signals.retentionDays, now);
  }

  // --- Harness self-emitters (best effort, pointer-first) ---

  emitChildTerminal(child: ChildRunInfo): SignalRecord | null {
    const parent = this.options.db.getSessionById(child.parentSessionId);
    const input = childTerminalSignal(child, parent ? this.options.db.getConversation(parent.conversationId) : null);
    return input && this.signals.emitHarness(input);
  }

  emitCronRun(job: Pick<CronJobRecord, "id" | "creatorPrincipal">, run: Readonly<CronRunRecord>): SignalRecord | null {
    const creator = job.creatorPrincipal?.principal;
    const keys = creator && creator.medium !== "cli" ? resolveLivePrincipalIdentity(this.cfg, live(this.options.identities), creator).keys : [];
    return this.signals.emitHarness(cronRunSignal(job, run, keys[0] ?? null));
  }

  emitHealthIncident(incident: HealthIncidentRecord, phase: "open" | "recovered"): SignalRecord | null {
    return this.signals.emitHarness(healthIncidentSignal(incident, phase));
  }

  /** Accepted medium ingress (`host.commitIngress`); the text is stored only under `signals.storeText`. */
  emitMessageReceived(receipt: IngestCommitReceipt, principal: Principal, text: string): SignalRecord | null {
    const conversation = receipt.accepted ? this.options.db.getConversation(receipt.conversationId) : null;
    if (!conversation || !receipt.eventId) return null;
    const { storeText, maxPayloadBytes } = this.cfg.signals;
    return this.signals.emitHarness(messageReceivedSignal({ eventId: receipt.eventId, sessionId: receipt.sessionId, conversation,
      principal, text, storeText, maxPayloadBytes }));
  }

  /** `open` (only under `gate.allowOpen`, only for owner/public signals): an owner objective under heartbeat policy. */
  private openObjective(signal: SignalRecord, title: string, goal: string): ObjectiveRecord | null {
    if (signal.audience.scope !== "owner" && signal.audience.scope !== "public") return null;
    const { db } = this.options;
    const toolAuthority = { principal: GATE_PRINCIPAL, lane: "heartbeat" as const };
    const grant = live(this.options.objectiveDeps.policyResolver).resolveAuthority(toolAuthority, []);
    const session = db.ensureSession({ sessionKey: "system:attention-gate", lane: "heartbeat", principal: GATE_PRINCIPAL });
    const conversation = db.getConversation(session.conversationId);
    if (!conversation || !grant.allowed.size) return null;
    const now = Date.now();
    return db.createObjective({
      source: "manual", title, objective: goal, status: "open", originConversationId: conversation.conversationId,
      originMedium: conversation.medium, originAccountId: conversation.accountId, originChannelId: conversation.nativeChannelId,
      originThreadId: conversation.threadId, originChatType: conversation.chatType, originPrincipal: GATE_PRINCIPAL,
      authorityCeiling: captureAuthorityCeiling(toolAuthority, [], grant), nextCheckAt: now, author: HARNESS_AUTHOR, now,
    });
  }

  /** Read-only counts for authenticated `/status`. */
  status() {
    const { db } = this.options;
    const cursors = db.listSignalCursors();
    return {
      enabled: this.cfg.signals.enabled, latestSeq: db.latestSignalSeq(), dispositions: db.countSignalsByDisposition(),
      cursors: { watches: cursors[WATCH_CONSUMER] ?? 0, gate: cursors[GATE_CONSUMER] ?? 0 },
      activeWatches: db.listWatches({ status: "active" }).length,
      sensors: { active: db.listSensors({ activeOnly: true }).length, defined: db.listSensors().length },
      worldState: { keys: db.listWorldState().length, degraded: db.listWorldState({ status: "degraded" }).length },
      gate: { registered: Boolean(this.options.getGate()), calls: this.gate.calls },
    };
  }
}
