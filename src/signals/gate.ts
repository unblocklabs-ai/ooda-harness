import {
  withTimeoutSignal, type AttentionGateCapability, type AttentionGateDecision, type AttentionGateRequest, type SignalRecord,
} from "@unblocklabs/ooda-sdk";
import { errorMessage } from "../core/errors.ts";
import type { IdentitySnapshot } from "../identities.ts";
import { live, type Live } from "../objectives/access.ts";
import type { StateDb } from "../store/db.ts";
import { HARNESS_AUTHOR } from "../store/objectives.ts";
import type { ObjectiveRecord, OodaConfig } from "../types.ts";
import { canAudienceRead, isGateCandidate, viewerForObjective } from "./access.ts";
import { REDACTED_WATCH_NOTE, SIGNAL_PAGE, WATCH_CONSUMER } from "./watches.ts";

// Tier 2: signals no watch claimed (still `pending`, `gate` not `skip`, not self-caused unless `force`) are offered,
// with ACL-verified candidates, to `ooda.attentionGate.v1`. No gate, an error, a timeout, an abstention, an invalid
// decision, or low confidence all fail open to `note`: a signal is never dropped and the gate never crashes Tier 1.

export const GATE_CONSUMER = "harness:gate";

export interface GateOptions {
  db: StateDb;
  cfg: Live<OodaConfig>;
  identities: Live<IdentitySnapshot>;
  getGate: () => AttentionGateCapability | undefined;
  wakeObjectives: (objectiveIds: string[]) => void;
  /** Zero-model owner alert (idempotent per operation id). */
  escalate: (operationId: string, text: string) => void;
  /** `open` under `gate.allowOpen`: create an owner objective; null when unavailable. */
  openObjective?: (signal: SignalRecord, title: string, objective: string) => ObjectiveRecord | null;
  logger?: Pick<Console, "warn">;
}

export class AttentionGate {
  private readonly options: GateOptions;
  private readonly abort = new AbortController();
  private readonly lastGated = new Map<string, number>();
  private draining?: Promise<void>;
  private again = false;
  /** Capability calls since boot (authenticated status). */
  calls = 0;

  constructor(options: GateOptions) { this.options = options; }

  private get cfg() { return live(this.options.cfg); }

  async stop(): Promise<void> {
    this.abort.abort(new Error("Attention gate stopped"));
    await this.draining?.catch(() => {});
  }

  /** Single-flight drain up to the Tier-1 cursor; a call during a drain re-runs it once. */
  pump(): Promise<void> {
    if (this.abort.signal.aborted) return Promise.resolve();
    if (this.draining) { this.again = true; return this.draining; }
    this.draining = (async () => {
      do {
        this.again = false;
        try { await this.drain(); }
        catch (err) { if (!this.abort.signal.aborted) this.options.logger?.warn("[gate] drain failed", { error: errorMessage(err) }); }
      } while (this.again && !this.abort.signal.aborted);
    })().finally(() => { this.draining = undefined; });
    return this.draining;
  }

  private async drain(): Promise<void> {
    const { db } = this.options;
    if (!this.cfg.signals.enabled) return;
    const upTo = db.getSignalCursor(WATCH_CONSUMER);
    for (;;) {
      const page = db.listSignalsSince(db.getSignalCursor(GATE_CONSUMER), { limit: SIGNAL_PAGE });
      if (!page.length) return;
      for (const listed of page) {
        if (listed.seq > upTo || this.abort.signal.aborted) return;
        const signal = db.getSignal(listed.seq); // re-read: Tier 1 may have claimed it since
        if (signal) await this.process(signal);
        if (this.abort.signal.aborted) return;
        db.ackSignalCursor(GATE_CONSUMER, listed.seq);
      }
    }
  }

  /** Triage one signal; returns the applied disposition, or null when the gate does not apply. */
  async process(signal: SignalRecord): Promise<string | null> {
    const cfg = this.cfg;
    if (signal.disposition !== "pending" || signal.gate === "skip" || (signal.selfCaused && signal.gate !== "force")) return null;
    const now = Date.now();
    if (signal.expiresAt !== null && signal.expiresAt <= now) return this.settle(signal, "expired", { reason: "expired" });
    const gate = cfg.gate.enabled ? this.options.getGate() : undefined;
    if (!gate) return this.settle(signal, "noted", { reason: cfg.gate.enabled ? "no_gate" : "gate_disabled" });
    const cooldownKey = JSON.stringify([signal.source, signal.kind, signal.key]);
    const last = this.lastGated.get(cooldownKey);
    if (cfg.gate.cooldownSec > 0 && signal.gate !== "force" && last !== undefined && now - last < cfg.gate.cooldownSec * 1000) {
      return this.settle(signal, "noted", { reason: "cooldown" });
    }
    this.lastGated.set(cooldownKey, now);
    const identities = live(this.options.identities);
    const visible = this.options.db.listObjectives({ statuses: ["open", "blocked"], includeParked: false })
      .filter((objective) => isGateCandidate(cfg, identities, objective, signal.audience));
    const candidates = cfg.gate.maxCandidates > 0 ? visible.slice(0, cfg.gate.maxCandidates) : visible;
    const request: AttentionGateRequest = {
      signal: structuredClone(signal), allowOpen: cfg.gate.allowOpen,
      candidates: candidates.map((o) => ({ objectiveId: o.objectiveId, title: o.title, objective: o.objective,
        status: o.status === "blocked" ? "blocked" : "open", blockerSummary: o.blockerSummary, waitingOn: o.waitingOn })),
    };
    let decision: AttentionGateDecision | null = null;
    this.calls++;
    try {
      decision = await withTimeoutSignal(cfg.gate.timeoutMs, this.abort.signal, () => new Error("Attention gate timed out"),
        (abort) => new Promise<AttentionGateDecision | null>((resolve, reject) => {
          abort.addEventListener("abort", () => reject(abort.reason), { once: true });
          Promise.resolve().then(() => gate(request, { signal: abort })).then(resolve, reject);
        }));
    } catch (err) {
      if (this.abort.signal.aborted) return null;
      this.options.logger?.warn("[gate] capability failed; noting", { seq: signal.seq, error: errorMessage(err) });
    }
    return this.apply(signal, decision, candidates);
  }

  private apply(signal: SignalRecord, decision: AttentionGateDecision | null, candidates: ObjectiveRecord[]): string {
    const cfg = this.cfg;
    const confidence = typeof decision?.confidence === "number" && Number.isFinite(decision.confidence)
      ? Math.min(1, Math.max(0, decision.confidence)) : 0;
    const reason = typeof decision?.reason === "string" ? decision.reason.trim() : "";
    const meta = { tier: 2, proposed: decision?.action ?? null, confidence, ...(reason && { gateReason: reason }) };
    const action = decision?.action;
    if (action !== "ignore" && action !== "wake" && action !== "open" && action !== "escalate") {
      return this.settle(signal, "noted", { ...meta, reason: decision ? "note" : "fail_open" });
    }
    // Symmetric: a low-confidence `ignore` drops nothing either; it fails open to `note` like any other action.
    if (confidence < cfg.gate.minConfidence) return this.settle(signal, "noted", { ...meta, reason: "low_confidence" });
    if (action === "ignore") return this.settle(signal, "ignored", meta);
    if (action === "wake") {
      const target = candidates.find(({ objectiveId }) => objectiveId === decision!.objectiveId);
      if (!target) return this.settle(signal, "noted", { ...meta, reason: "unknown_candidate" });
      const now = Date.now();
      const same = canAudienceRead(viewerForObjective(cfg, live(this.options.identities), target), signal.audience);
      try {
        this.options.db.updateObjective({
          objectiveId: target.objectiveId, now, author: HARNESS_AUTHOR, noteKind: "signal_wake", nextCheckAt: now, minRecheckSec: 0,
          note: same ? `Attention gate: ${signal.kind}${signal.key ? ` (${signal.key})` : ""}${reason ? `: ${reason}` : ""}` : REDACTED_WATCH_NOTE,
          noteDetail: same ? { signalSeq: signal.seq, kind: signal.kind, key: signal.key, confidence } : { signalSeq: signal.seq, redacted: true },
        });
      } catch (err) {
        return this.settle(signal, "noted", { ...meta, reason: `wake_failed: ${errorMessage(err)}` });
      }
      this.options.wakeObjectives([target.objectiveId]);
      return this.settle(signal, "woken", { ...meta, objectiveId: target.objectiveId });
    }
    if (action === "open") {
      if (!cfg.gate.allowOpen || !this.options.openObjective) return this.settle(signal, "noted", { ...meta, reason: "open_not_allowed" });
      const title = decision!.title?.trim() || `Follow up: ${signal.kind}`;
      const goal = decision!.objective?.trim() || `Review signal ${signal.kind}${signal.key ? ` (${signal.key})` : ""} from ${signal.source}.`;
      const created = this.options.openObjective(signal, title, goal);
      if (!created) return this.settle(signal, "noted", { ...meta, reason: "open_unavailable" });
      this.options.wakeObjectives([created.objectiveId]);
      return this.settle(signal, "woken", { ...meta, objectiveId: created.objectiveId, opened: true });
    }
    this.options.escalate(`signal:${signal.signalId}:escalate`, `OODA attention: ${signal.kind}${signal.key ? ` (${signal.key})` : ""} from `
      + `${signal.source} needs review.${signal.summary ? ` ${signal.summary}` : ""}${reason ? ` Reason: ${reason}` : ""}`);
    return this.settle(signal, "escalated", meta);
  }

  private settle(signal: SignalRecord, disposition: "ignored" | "noted" | "woken" | "escalated" | "expired", meta: Record<string, unknown>) {
    try { this.options.db.updateSignalDisposition(signal.seq, disposition, meta); }
    catch (err) { this.options.logger?.warn("[gate] disposition failed", { seq: signal.seq, error: errorMessage(err) }); }
    return disposition;
  }
}
