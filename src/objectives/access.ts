import type { Principal, ToolCallContext, TurnLane } from "@unblocklabs/ooda-sdk";
import { HEARTBEAT_CRON_ID } from "../cron/read.ts";
import { cronDelivery } from "../cron/schema.ts";
import type { IdentitySnapshot } from "../identities.ts";
import {
  audienceForDestination, isOwnerPrincipal, originFromConversationRecord, principalIdentityKeys, resolveLivePrincipalIdentity, resolveTurnView,
  type LivePrincipalIdentity, type ResourceOrigin, type TurnView,
} from "../core/visibility.ts";
import type { StateDb } from "../store/db.ts";
import { HARNESS_AUTHOR, isActiveObjective } from "../store/objectives.ts";
import {
  authoritySnapshot, dominatesToolAuthority, intersectTools, rawAuthority, readAuthoritySnapshot, resolveRunCaller,
  unionTools, type ControlAuthoritySnapshot,
} from "../subagents/tool-authority.ts";
import type { ToolAuthority, ToolPolicyResolver } from "../tool-policy.ts";
import type { RunToolGrant } from "../tools/registry.ts";
import type { ObjectiveAuthorityCeiling, ObjectiveNoteRecord, ObjectiveRecord, OodaConfig } from "../types.ts";
import { claimedCronJob } from "./cron-claims.ts";

export { isOwnerPrincipal, resolveLivePrincipalIdentity, type LivePrincipalIdentity };

// One host-side gate for every objective surface: wake injection, the objectives tool,
// and operator RPC. Work authorization (`canReadObjective`) and audience visibility (`caller.view`)
// stay cleanly separated; a conversation link records relevance only.

/** A value fixed at construction, or a getter that follows config/identity/policy hot reloads. */
export type Live<T> = T | (() => T);
export function live<T>(value: Live<T>): T {
  return typeof value === "function" ? (value as () => T)() : value;
}

/** Session-key prefix of Steward briefing sessions (owner/operator-only). */
export const STEWARD_SESSION_PREFIX = "objective-steward:";

export type ControlAuthority = Pick<RunToolGrant, "allowed" | "guarded" | "isOwner">;
export type ObjectiveAccessDb = Pick<StateDb, "getSessionById" | "getConversation" | "findConversationByRoute" | "getChildRunBySession" | "getChildRun" | "listObjectiveConversations">;

/** Active-run authority lookups (OodaEngine satisfies this). */
export interface RunAuthoritySource {
  getRunToolPolicy(runId: string): RunToolGrant | undefined;
  getRunToolAuthority(runId: string): ToolAuthority | undefined;
  getRunToolConstraints(runId: string): ToolAuthority[];
  /** A legacy run's flat tool cap (pre-authority runners), intersected into the caller's grant. */
  getRunLegacyToolCap?(runId: string): readonly string[] | undefined;
  /** Centrally resolved TurnView for an active run. */
  getRunView?(runId: string): TurnView | undefined;
}

/** Shared dependencies for every objective surface. */
export interface ObjectiveRuntimeDeps {
  cfg: Live<OodaConfig>;
  db: StateDb;
  identities: Live<IdentitySnapshot>;
  policyResolver: Live<ToolPolicyResolver>;
  /** Narrows a caller to its active run's live grant; without it the caller's child ceiling still applies. */
  runAuthority?: RunAuthoritySource;
}

export interface CronDeliverySpec {
  medium: string;
  accountId: string | null;
  channelId: string;
  threadId: string | null;
}

export interface ObjectiveCaller {
  cfg: OodaConfig;
  db: ObjectiveAccessDb;
  identities: IdentitySnapshot;
  principal: Principal;
  lane: TurnLane;
  sessionId: string | null;
  conversationId: string | null;
  /** Centrally resolved actor/reader visibility view for this call. */
  view: TurnView;
  /** Live caller authority, already narrowed by any child ceiling. */
  authority: ControlAuthority;
  /** Attested local operator (private Unix socket / CLI). */
  operator?: boolean;
  /** The scheduled job this turn runs, attested by the scheduler's own claim, and where its output is announced. */
  cronJob?: { jobId: string; jobInstanceId: string; delivery: CronDeliverySpec | null };
  /** Names in the live tool catalog: a frozen ceiling's retired tools are ignored. */
  liveTools?: ReadonlySet<string>;
}

// --- Identity ---

export function isLocalOperator(caller: Pick<ObjectiveCaller, "principal" | "lane" | "authority" | "operator">): boolean {
  return caller.operator === true || (caller.lane === "cli" && caller.principal.medium === "cli" && caller.authority.isOwner);
}

function identityKeys(caller: ObjectiveCaller): string[] {
  if (isLocalOperator(caller)) return ["local:cli", ...(caller.cfg.identities?.owner?.length ? ["person:_owner"] : [])];
  return resolveLivePrincipalIdentity(caller.cfg, caller.identities, caller.principal).keys;
}

function originKeys(cfg: OodaConfig, identities: IdentitySnapshot, objective: ObjectiveRecord): string[] {
  return principalIdentityKeys(cfg, identities, objective.originPrincipal).keys;
}

/** Same live-resolved verified person (or verified provider handle) as the objective's initiator. */
export function isSamePrincipal(caller: ObjectiveCaller, objective: ObjectiveRecord): boolean {
  const mine = new Set(identityKeys(caller));
  return mine.size > 0 && originKeys(caller.cfg, caller.identities, objective).some((key) => mine.has(key));
}

export function objectiveOrigin(objective: ObjectiveRecord): ResourceOrigin {
  return {
    conversationId: objective.originConversationId,
    chatType: objective.originChatType,
    medium: objective.originMedium,
    accountId: objective.originAccountId,
    channelId: objective.originChannelId,
    threadId: objective.originThreadId,
    principal: objective.originPrincipal,
  };
}

// --- Authority ---

/** An objective without a frozen ceiling can only be controlled by an owner. */
export function objectiveCeilingAuthority(objective: ObjectiveRecord): ControlAuthority {
  const ceiling: Partial<ObjectiveAuthorityCeiling> = objective.authorityCeiling ?? {};
  if (Array.isArray(ceiling.toolCap)) {
    return { allowed: new Set(ceiling.toolCap), guarded: new Set(ceiling.guardTools ?? []),
      isOwner: ceiling.spawnerPrincipal?.isOwner !== false };
  }
  return { allowed: new Set(), guarded: new Set(), isOwner: true };
}

/** The ceiling a new manual objective freezes from its creator. */
export function captureAuthorityCeiling(
  authority: ToolAuthority, constraints: readonly ToolAuthority[], grant: RunToolGrant,
): ObjectiveAuthorityCeiling {
  const spawner = rawAuthority(authority);
  return {
    spawnerPrincipal: { ...spawner.principal, isOwner: grant.isOwner }, spawnerLane: spawner.lane,
    ...(spawner.policyName !== undefined && { assignedPolicyName: spawner.policyName }),
    ...(grant.policyName !== undefined && { policyName: grant.policyName }),
    toolCap: [...grant.allowed].sort(), guardTools: [...grant.guarded].sort(),
    toolConstraints: constraints.map(rawAuthority),
  };
}

// --- Caller resolution ---

type CallerContext = Pick<ToolCallContext, "runId" | "sessionId" | "sessionKey" | "conversationId" | "principal" | "lane">;

/** Mirrors SubagentManager.callerScope: the active run's grant, else the persisted child ceiling re-resolved live. */
export function resolveCallerAuthority(deps: ObjectiveRuntimeDeps, ctx: CallerContext, allowedToolNames?: readonly string[]) {
  const policy = live(deps.policyResolver);
  const { live: current, inherited, authority, constraints, legacyCap } =
    resolveRunCaller(deps.runAuthority, ctx, deps.db.getChildRunBySession(ctx.sessionId)?.telemetry);
  let grant: RunToolGrant;
  try { grant = current ?? policy.resolveAuthority(authority, constraints); }
  catch { grant = { allowed: new Set(), guarded: new Set(), isOwner: false }; }
  let allowed = intersectTools(grant.allowed, inherited.capToolNames);
  if (legacyCap) allowed = intersectTools(allowed, legacyCap);
  if (allowedToolNames) allowed = intersectTools(allowed, allowedToolNames);
  const allowedSet = new Set(allowed);
  return {
    authority, constraints,
    grant: { ...grant, allowed: allowedSet, guarded: new Set(intersectTools(unionTools(grant.guarded, inherited.guardToolNames), allowedSet)) },
  };
}

export function objectiveCallerFromContext(
  deps: ObjectiveRuntimeDeps, ctx: CallerContext, opts: { allowedToolNames?: readonly string[] } = {},
): ObjectiveCaller & { grant: RunToolGrant; toolAuthority: ToolAuthority; toolConstraints: ToolAuthority[] } {
  const cfg = live(deps.cfg);
  const identities = live(deps.identities);
  const { authority, constraints, grant } = resolveCallerAuthority(deps, ctx, opts.allowedToolNames);
  const job = ctx.lane === "cron" || ctx.lane === "heartbeat" ? claimedCronJob(ctx.runId, ctx.sessionKey) : undefined;
  const delivery = job ? cronDelivery(job) : null;
  const childTelemetry = ctx.sessionId ? deps.db.getChildRunBySession(ctx.sessionId)?.telemetry : undefined;
  const view = deps.runAuthority?.getRunView?.(ctx.runId) ?? resolveTurnView({
    cfg, identities, db: deps.db, principal: ctx.principal, lane: ctx.lane,
    conversationId: ctx.conversationId,
    inheritedReaders: childTelemetry?.parentReaders,
    extraReaders: delivery ? [audienceForDestination(cfg, identities, deps.db, delivery)] : undefined,
    grantIsOwner: grant.isOwner,
  });
  return {
    cfg, db: deps.db, identities,
    principal: ctx.principal, lane: ctx.lane, sessionId: ctx.sessionId, conversationId: ctx.conversationId,
    view, authority: grant, grant, toolAuthority: authority, toolConstraints: constraints,
    ...(job && { cronJob: { jobId: job.id, jobInstanceId: job.instanceId, delivery } }),
    liveTools: new Set((live(deps.policyResolver).catalog?.() ?? []).map(({ name }) => name)),
  };
}

export function callerAuthoritySnapshot(caller: ObjectiveCaller): ControlAuthoritySnapshot {
  return authoritySnapshot(caller.authority);
}

// --- Read / see / control ---

function inSessionTree(caller: ObjectiveCaller, conversationId: string): boolean {
  const seen = new Set<string>();
  const start = caller.sessionId ? caller.db.getSessionById(caller.sessionId) : null;
  if (start) seen.add(start.sessionId);
  let session = start?.parentSessionId ? caller.db.getSessionById(start.parentSessionId) : null;
  while (session && !seen.has(session.sessionId)) {
    if (session.conversationId === conversationId) return true;
    seen.add(session.sessionId);
    session = session.parentSessionId ? caller.db.getSessionById(session.parentSessionId) : null;
  }
  return false;
}

/** Whether the caller may see another conversation's metadata (links, notes written there). */
export function canReadConversation(caller: ObjectiveCaller, conversationId: string): boolean {
  if (isLocalOperator(caller) || caller.authority.isOwner) return true;
  return conversationId === caller.conversationId || inSessionTree(caller, conversationId);
}

/** Whatever tool recorded it, an objective stamped by this exact incarnation of a job is that job's own. */
export function belongsToJob(objective: ObjectiveRecord, job: { jobId: string; jobInstanceId: string } | undefined): boolean {
  return job !== undefined && objective.cronJobId === job.jobId && objective.cronJobInstanceId === job.jobInstanceId;
}

export function canReadObjective(caller: ObjectiveCaller, objective: ObjectiveRecord): boolean {
  return createObjectiveReader(caller)(objective);
}

/** Request-local hoisted objective work-authorization check (independent of audience disclosure). */
export function createObjectiveReader(caller: ObjectiveCaller): (objective: ObjectiveRecord) => boolean {
  if (isLocalOperator(caller)) return () => true;
  if (caller.view.actor.denied) return () => false;
  if (caller.authority.isOwner) return () => true;

  let ancestorConversations: Set<string> | undefined;
  const getAncestorConversations = (): Set<string> => {
    if (ancestorConversations) return ancestorConversations;
    ancestorConversations = new Set<string>();
    const seen = new Set<string>();
    const start = caller.sessionId ? caller.db.getSessionById(caller.sessionId) : null;
    if (start) seen.add(start.sessionId);
    let session = start?.parentSessionId ? caller.db.getSessionById(start.parentSessionId) : null;
    while (session && !seen.has(session.sessionId)) {
      ancestorConversations.add(session.conversationId);
      seen.add(session.sessionId);
      session = session.parentSessionId ? caller.db.getSessionById(session.parentSessionId) : null;
    }
    return ancestorConversations;
  };

  let childObjectiveLoaded = false;
  let childObjectiveId: string | null = null;
  const getChildObjectiveId = (): string | null => {
    if (!childObjectiveLoaded) {
      childObjectiveLoaded = true;
      childObjectiveId = caller.sessionId ? (caller.db.getChildRunBySession(caller.sessionId)?.objectiveId ?? null) : null;
    }
    return childObjectiveId;
  };

  const mine = new Set(caller.view.actor.keys);
  const samePrincipal = (objective: ObjectiveRecord) =>
    mine.size > 0 && originKeys(caller.cfg, caller.identities, objective).some((key) => mine.has(key));

  return (objective) => {
    if (belongsToJob(objective, caller.cronJob)) return true;
    if (caller.conversationId && objective.originConversationId === caller.conversationId
      && caller.principal.medium === objective.originMedium
      && (objective.originChatType !== "direct" || samePrincipal(objective))) {
      return true;
    }
    if (getAncestorConversations().has(objective.originConversationId)) return true;
    const childId = getChildObjectiveId();
    if (childId !== null && childId === objective.objectiveId) return true;
    return samePrincipal(objective);
  };
}

/** Whether `caller`'s readers may see `objective` (single centralized audience decision via TurnView). */
export function canSeeObjective(
  caller: ObjectiveCaller, objective: ObjectiveRecord, opts?: { linked?: boolean },
): boolean {
  if (belongsToJob(objective, caller.cronJob)) return true;
  const linked = opts?.linked ?? (!!caller.conversationId
    && objective.originConversationId !== caller.conversationId
    && caller.db.listObjectiveConversations(objective.objectiveId).some((row) => row.conversationId === caller.conversationId));
  return caller.view.canSeeOrigin(objectiveOrigin(objective), { linked });
}

/** Visible AND controllable: requires work authorization, reader disclosure, and tool-authority dominance. */
export function canControlObjective(
  caller: ObjectiveCaller, objective: ObjectiveRecord, opts?: { linked?: boolean },
): boolean {
  if (!canReadObjective(caller, objective) || !canSeeObjective(caller, objective, opts)) return false;
  if (isLocalOperator(caller)) return true;
  return dominatesToolAuthority(caller.authority, objectiveCeilingAuthority(objective), caller.liveTools);
}

/** Whether a background heartbeat/cron wake may inject `objective` into `<open_objectives>`. */
export function canReadBackgroundObjective(
  caller: ObjectiveCaller,
  objective: ObjectiveRecord,
  job: { jobId: string; jobInstanceId: string; creator: Principal | null },
): boolean {
  if (!isActiveObjective(objective)) return false;
  const { cfg, identities } = caller;
  if (resolveLivePrincipalIdentity(cfg, identities, objective.originPrincipal).denied) return false;
  if (job.creator && resolveLivePrincipalIdentity(cfg, identities, job.creator).denied) return false;
  if (!caller.authority.allowed.has("objectives")) return false;
  const ownJob = belongsToJob(objective, job);
  // Individual cron jobs only see their own job's objectives (never another job's), while builtin:heartbeat surfaces all owner cron work.
  if (objective.cronJobId && !ownJob && job.jobId !== HEARTBEAT_CRON_ID) return false;
  if (!ownJob) {
    const ownerCreated = job.creator === null ? job.jobId === HEARTBEAT_CRON_ID : job.creator.medium === "cli";
    const creatorMay = ownerCreated
      ? isOwnerPrincipal(cfg, identities, objective.originPrincipal)
      : job.creator !== null && isSamePrincipal({ ...caller, principal: job.creator, lane: "user", operator: false }, objective);
    if (!creatorMay) return false;
  }
  return ownJob || caller.view.canSeeOrigin(objectiveOrigin(objective));
}

// --- Notes ---

/** Author recorded for notes written by the attested local operator (CLI / private socket). */
export const OPERATOR_CLI_AUTHOR = "operator:cli";

/** Filter notes (or runs) against each item's origin conversation using the caller's centralized TurnView. */
export function filterNotesForView<T extends Pick<ObjectiveNoteRecord, "conversationId">>(
  db: Pick<StateDb, "getConversation">, notes: readonly T[], view: TurnView, originConversationId: string,
): T[] {
  if (view.mode === "off") return [...notes];
  const allowed = new Map<string, boolean>();
  const canSeeConversation = (conversationId: string): boolean => {
    let ok = allowed.get(conversationId);
    if (ok === undefined) {
      const conv = db.getConversation(conversationId);
      ok = !conv || view.canSeeOrigin(originFromConversationRecord(conv));
      allowed.set(conversationId, ok);
    }
    return ok;
  };
  return notes.filter(({ conversationId }) =>
    !conversationId || conversationId === originConversationId || canSeeConversation(conversationId));
}

export interface TrustedObjectiveNote {
  noteId: number;
  kind: string;
  author: string;
  summary: string;
  createdAt: number;
}

/**
 * Host-written notes and notes whose author authority dominates the objective ceiling are trusted context.
 * Everything else is JSON-encoded and labeled untrusted evidence; it must never reach a tool guard as user text.
 */
export function filterTrustedNotes(
  notes: readonly ObjectiveNoteRecord[], objectiveCeiling: ControlAuthority, liveTools?: ReadonlySet<string>,
): { trusted: TrustedObjectiveNote[]; untrusted: string[] } {
  const trusted: TrustedObjectiveNote[] = [];
  const untrusted: string[] = [];
  for (const note of notes) {
    const view = { noteId: note.noteId, kind: note.kind, author: note.author, summary: note.summary, createdAt: note.createdAt };
    const author = readAuthoritySnapshot(note.authorAuthority);
    if (note.author === HARNESS_AUTHOR && note.authorAuthority == null) trusted.push(view);
    else if (note.author === OPERATOR_CLI_AUTHOR && (note.authorAuthority == null || author?.isOwner === true)) trusted.push(view);
    else if (author && dominatesToolAuthority(author, objectiveCeiling, liveTools)) trusted.push(view);
    else untrusted.push(JSON.stringify({ untrustedEvidence: view }));
  }
  return { trusted, untrusted };
}
