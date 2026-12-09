import type { ChatType, Principal, ToolCallContext, TurnLane } from "@unblocklabs/ooda-sdk";
import { classifyPrincipal, isAdminPrincipal, matchesPrincipalList } from "../config.ts";
import { HEARTBEAT_CRON_ID } from "../cron/read.ts";
import { rawPrincipal, verifiedHandle, type IdentitySnapshot } from "../identities.ts";
import type { StateDb } from "../store/db.ts";
import { HARNESS_AUTHOR } from "../store/objectives.ts";
import {
  authoritySnapshot, childCeiling, dominatesToolAuthority, intersectTools, rawAuthority, readAuthoritySnapshot, unionTools,
  type ControlAuthoritySnapshot,
} from "../subagents/tool-authority.ts";
import type { ToolAuthority, ToolPolicyResolver } from "../tool-policy.ts";
import type { RunToolGrant } from "../tools/registry.ts";
import type { ChildRunTelemetry, ObjectiveAuthorityCeiling, ObjectiveNoteRecord, ObjectiveRecord, OodaConfig } from "../types.ts";

// One host-side gate for every objective surface: wake injection, the objectives tool, Steward turns,
// and operator RPC. A conversation link records relevance only; it never grants read or control.

/** A value fixed at construction, or a getter that follows config/identity/policy hot reloads. */
export type Live<T> = T | (() => T);
export function live<T>(value: Live<T>): T {
  return typeof value === "function" ? (value as () => T)() : value;
}

export type ControlAuthority = Pick<RunToolGrant, "allowed" | "guarded" | "isOwner">;
export type ObjectiveAccessDb = Pick<StateDb, "getSessionById" | "getConversation" | "getChildRunBySession" | "getChildRun">;

/** Active-run authority lookups (OodaEngine satisfies this). */
export interface RunAuthoritySource {
  getRunToolPolicy(runId: string): RunToolGrant | undefined;
  getRunToolAuthority(runId: string): ToolAuthority | undefined;
  getRunToolConstraints(runId: string): ToolAuthority[];
  /** A legacy run's flat tool cap (pre-authority runners), intersected into the caller's grant. */
  getRunLegacyToolCap?(runId: string): readonly string[] | undefined;
}

/** Shared dependencies for every objective surface. */
export interface ObjectiveRuntimeDeps {
  cfg: Live<OodaConfig>;
  db: StateDb;
  identities: Live<IdentitySnapshot>;
  policyResolver: Live<ToolPolicyResolver>;
  /** Narrows a caller to its active run's live grant; without it the caller's child ceiling still applies. */
  runAuthority?: RunAuthoritySource;
  /** Objectives an in-flight Steward turn (keyed by session key) was dispatched to handle. */
  stewardScope?: (sessionKey: string) => ReadonlySet<string> | undefined;
}

export interface ObjectiveCaller {
  cfg: OodaConfig;
  db: ObjectiveAccessDb;
  identities: IdentitySnapshot;
  principal: Principal;
  lane: TurnLane;
  sessionId: string | null;
  conversationId: string | null;
  /** Canonical audience of the caller's conversation, never a claim from the request. */
  chatType: ChatType;
  /** Live caller authority, already narrowed by any child ceiling. */
  authority: ControlAuthority;
  /** Attested local operator (private Unix socket / CLI). */
  operator?: boolean;
  /** Set only for a Steward turn: the objectives it was claimed to handle. */
  stewardObjectiveIds?: ReadonlySet<string>;
  /** Live resolver, used to re-resolve a stewarded objective's authority at control time. */
  policyResolver?: ToolPolicyResolver;
}

// --- Identity ---

export interface LivePrincipalIdentity {
  /** Raw attested facts plus live-resolved personId/groups. */
  principal: Principal;
  denied: boolean;
  /** Present only when the medium verified the sender. */
  personId?: string;
  /** Normalized verified provider handle, e.g. `slack:T123:U456`. Internal media (cli, api, cron) never have one. */
  verifiedHandle?: string;
  /** Sorted keys used for same-principal matching. Empty means "never the same principal as anyone". */
  keys: string[];
}

/**
 * Re-resolves a durable raw principal against today's identities and denies. Only a medium-verified sender
 * yields a personId or handle, so a CLI `--user` (or any unverified userId) never proves a Slack identity.
 */
export function resolveLivePrincipalIdentity(
  cfg: OodaConfig, identities: IdentitySnapshot, raw: Principal,
): LivePrincipalIdentity {
  const base = rawPrincipal(raw);
  const principal = identities.enrichPrincipal(base);
  const denied = classifyPrincipal(cfg, principal) === "denied";
  if (denied || base.senderVerified !== true) return { principal, denied, keys: [] };
  const handle = verifiedHandle(base);
  const personId = principal.personId;
  const keys = [personId && `person:${personId}`, handle && `handle:${handle}`].filter((key): key is string => !!key).sort();
  return { principal, denied, ...(personId && { personId }), ...(handle && { verifiedHandle: handle }), keys };
}

function isLocalOperator(caller: Pick<ObjectiveCaller, "principal" | "lane" | "authority" | "operator">): boolean {
  return caller.operator === true || (caller.lane === "cli" && caller.principal.medium === "cli" && caller.authority.isOwner);
}

function identityKeys(caller: ObjectiveCaller): string[] {
  // The local CLI is the configured owner; it is never a provider identity.
  if (isLocalOperator(caller)) return ["local:cli", ...(caller.cfg.identities?.owner?.length ? ["person:_owner"] : [])];
  return resolveLivePrincipalIdentity(caller.cfg, caller.identities, caller.principal).keys;
}

function originKeys(cfg: OodaConfig, identities: IdentitySnapshot, objective: ObjectiveRecord): string[] {
  const origin = objective.originPrincipal ?? ({} as Principal);
  if (origin.medium === "cli") return ["local:cli"];
  return resolveLivePrincipalIdentity(cfg, identities, origin).keys;
}

/** Same live-resolved verified person (or verified provider handle) as the objective's initiator. */
export function isSamePrincipal(caller: ObjectiveCaller, objective: ObjectiveRecord): boolean {
  const mine = new Set(identityKeys(caller));
  return mine.size > 0 && originKeys(caller.cfg, caller.identities, objective).some((key) => mine.has(key));
}

export function isPrivateChat(chatType: string | null | undefined): boolean {
  return chatType === "direct";
}

export function canonicalChatType(value: string | null | undefined): ChatType {
  // Unknown audiences are treated as shared so private bootstrap files never load into them.
  return value === "direct" || value === "channel" || value === "group" || value === "internal" ? value : "channel";
}

// --- Authority ---

export interface LiveObjectiveAuthority {
  /** frozenCeiling ∩ liveOriginAuthority. */
  grant: RunToolGrant;
  capToolNames: string[];
  guardToolNames: string[];
  toolAuthority: ToolAuthority;
  toolConstraints: ToolAuthority[];
  /** Stable key of the effective ceiling, for grouping Steward turns. */
  key: string;
}

/**
 * Intersects an objective's frozen spawn-time ceiling with live policy: identities, denies, named policies,
 * surface ceilings, and guards are all re-resolved now. Returns null when the authority is malformed,
 * denied, revoked, or references a policy that no longer resolves; callers must then take no autonomous action.
 */
export function resolveLiveObjectiveAuthority(
  cfg: OodaConfig, policyResolver: ToolPolicyResolver, identities: IdentitySnapshot, objective: ObjectiveRecord,
): LiveObjectiveAuthority | null {
  const ceiling = objective.authorityCeiling;
  if (!ceiling || typeof ceiling !== "object") return null;
  const frozen = childCeiling(ceiling as ChildRunTelemetry);
  const { toolAuthority } = frozen;
  if (!toolAuthority?.principal || typeof toolAuthority.principal.medium !== "string" || !toolAuthority.lane) return null;
  if (frozen.capToolNames !== undefined && !Array.isArray(frozen.capToolNames)) return null;
  const toolConstraints = (frozen.toolConstraints ?? []).map(rawAuthority);
  for (const authority of [toolAuthority, ...toolConstraints]) {
    if (resolveLivePrincipalIdentity(cfg, identities, authority.principal).denied) return null;
  }
  if (resolveLivePrincipalIdentity(cfg, identities, objective.originPrincipal ?? ({} as Principal)).denied) return null;
  let current: RunToolGrant;
  try { current = policyResolver.resolveAuthority(toolAuthority, toolConstraints); }
  catch { return null; }
  const capToolNames = intersectTools(current.allowed, frozen.capToolNames).sort();
  // Nothing left to act with: every frozen tool was revoked, or the ceiling was frozen empty
  // (e.g. a cron policy that failed to resolve). A zero-tool objective never dispatches.
  if (!capToolNames.length) return null;
  const allowed = new Set(capToolNames);
  const guardToolNames = intersectTools(unionTools(current.guarded, frozen.guardToolNames), allowed).sort();
  const isOwner = current.isOwner && ceiling.spawnerPrincipal?.isOwner !== false;
  const grant: RunToolGrant = { ...current, allowed, guarded: new Set(guardToolNames), isOwner };
  const key = JSON.stringify([isOwner, capToolNames, guardToolNames, toolAuthority, toolConstraints, grant.policyName ?? null]);
  return { grant, capToolNames, guardToolNames, toolAuthority, toolConstraints, key };
}

/**
 * The objective's control ceiling. Prefers the frozen cap; without one it falls back to the live
 * authority, and with neither only an owner dominates it.
 */
export function objectiveCeilingAuthority(objective: ObjectiveRecord, liveAuthority?: LiveObjectiveAuthority | null): ControlAuthority {
  const ceiling: Partial<ObjectiveAuthorityCeiling> = objective.authorityCeiling ?? {};
  if (Array.isArray(ceiling.toolCap)) {
    return { allowed: new Set(ceiling.toolCap), guarded: new Set(ceiling.guardTools ?? []),
      isOwner: ceiling.spawnerPrincipal?.isOwner !== false };
  }
  if (liveAuthority) return liveAuthority.grant;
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
  const inherited = childCeiling(deps.db.getChildRunBySession(ctx.sessionId)?.telemetry);
  const active = deps.runAuthority?.getRunToolAuthority(ctx.runId);
  const authority = active ?? inherited.toolAuthority ?? { principal: ctx.principal, lane: ctx.lane };
  const constraints = active ? deps.runAuthority?.getRunToolConstraints(ctx.runId) ?? [] : inherited.toolConstraints ?? [];
  let grant: RunToolGrant;
  try { grant = deps.runAuthority?.getRunToolPolicy(ctx.runId) ?? policy.resolveAuthority(authority, constraints); }
  catch { grant = { allowed: new Set(), guarded: new Set(), isOwner: false }; }
  let allowed = intersectTools(grant.allowed, inherited.capToolNames);
  const legacyCap = deps.runAuthority?.getRunLegacyToolCap?.(ctx.runId);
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
  const { authority, constraints, grant } = resolveCallerAuthority(deps, ctx, opts.allowedToolNames);
  const conversation = deps.db.getConversation(ctx.conversationId);
  const stewardObjectiveIds = deps.stewardScope?.(ctx.sessionKey);
  return {
    cfg: live(deps.cfg), db: deps.db, identities: live(deps.identities),
    principal: ctx.principal, lane: ctx.lane, sessionId: ctx.sessionId, conversationId: ctx.conversationId,
    chatType: canonicalChatType(conversation?.chatType ?? ctx.principal.chatType),
    authority: grant, grant, toolAuthority: authority, toolConstraints: constraints, policyResolver: live(deps.policyResolver),
    ...(stewardObjectiveIds && { stewardObjectiveIds }),
  };
}

export function callerAuthoritySnapshot(caller: ObjectiveCaller): ControlAuthoritySnapshot {
  return authoritySnapshot(caller.authority);
}

// --- Read / control / disclose ---

function inSessionTree(caller: ObjectiveCaller, conversationId: string): boolean {
  const seen = new Set<string>();
  const start = caller.sessionId ? caller.db.getSessionById(caller.sessionId) : null;
  if (start) seen.add(start.sessionId);
  // Start at the parent session so own-conversation access must pass sameOriginConversation.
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

export function canReadObjective(caller: ObjectiveCaller, objective: ObjectiveRecord): boolean {
  // A Steward turn sees exactly the objectives it was dispatched for, whatever its principal or session.
  if (caller.stewardObjectiveIds !== undefined) return caller.stewardObjectiveIds.has(objective.objectiveId);
  if (isLocalOperator(caller)) return true;
  if (resolveLivePrincipalIdentity(caller.cfg, caller.identities, caller.principal).denied) return false;
  if (caller.authority.isOwner) return true;
  if (sameOriginConversation(caller, objective)) return true;
  if (inSessionTree(caller, objective.originConversationId)) return true;
  if (caller.sessionId && caller.db.getChildRunBySession(caller.sessionId)?.objectiveId === objective.objectiveId) return true;
  return isPrivateChat(caller.chatType) && isSamePrincipal(caller, objective);
}

/**
 * A conversation ID is a routing key the caller can name (e.g. an API session key), so it only grants read
 * on the same medium, and for a private (direct) origin only to that DM's principal or an owner/operator.
 */
function sameOriginConversation(caller: ObjectiveCaller, objective: ObjectiveRecord): boolean {
  if (!caller.conversationId || objective.originConversationId !== caller.conversationId) return false;
  if (caller.principal.medium !== objective.originMedium) return false;
  if (!isPrivateChat(objective.originChatType)) return true;
  return caller.authority.isOwner || isLocalOperator(caller) || isSamePrincipal(caller, objective);
}

const outboundVerbs = "send|post|reply|dm|notify|deliver|message|email|sms";
const readVerbList = "read|list|get|search|history|fetch|status";
/** snake/kebab segments: `slack_send`, `post-message`. */
const sendSegment = new RegExp(`(?:^|[_-])(?:${outboundVerbs})(?:$|[_-])`, "i");
const readSegment = new RegExp(`(?:^|[_-])(?:${readVerbList})(?:$|[_-])`, "i");
/** camelCase words: `sendMessage`, `postMessage`, `replyThread`, `sendEmail`, `slackSend`. */
const sendCamel = new RegExp(`(?:^|[a-z0-9])(?:${outboundVerbs.split("|").map((verb) => `${verb[0]!.toUpperCase()}${verb.slice(1)}`).join("|")})(?:$|[A-Z0-9_-])|^(?:${outboundVerbs})(?:[A-Z0-9_-]|$)`);
const readCamel = new RegExp(`(?:^|[a-z0-9])(?:${readVerbList.split("|").map((verb) => `${verb[0]!.toUpperCase()}${verb.slice(1)}`).join("|")})(?:$|[A-Z0-9_-])|^(?:${readVerbList})(?:[A-Z0-9_-]|$)`);
/** Schedulers can deliver later on the Steward's behalf. */
const schedulingTools = new Set(["cron", "automations"]);
/** Local child mailboxes, not external outreach. */
const localMessagingTools = new Set(["message_orchestrator"]);

/** General outbound messaging tools withheld from locked-down Steward turns (best effort for shell/MCP). */
export function isOutboundSendTool(name: string): boolean {
  if (localMessagingTools.has(name)) return false;
  if (schedulingTools.has(name.toLowerCase())) return true;
  const send = sendSegment.test(name) || sendCamel.test(name);
  const read = readSegment.test(name) || readCamel.test(name);
  return send && !read;
}

/** Never in a Steward turn: workers would parent to the ephemeral Steward session (use spawn_orchestrator). */
const stewardWithheldTools = new Set(["sessions_spawn"]);

/**
 * The tool ceiling a Steward turn runs with: the objective's live grant minus `sessions_spawn`, and minus general
 * outbound send tools unless outreach is agentic. Shared by dispatch and control checks so they never drift.
 */
export function stewardTurnCeiling(grant: ControlAuthority, outreachPolicy: OodaConfig["objectives"]["steward"]["outreachPolicy"]): ControlAuthority {
  const keep = (name: string) => !stewardWithheldTools.has(name) && (outreachPolicy === "agentic" || !isOutboundSendTool(name));
  return { ...grant, allowed: new Set([...grant.allowed].filter(keep)), guarded: new Set([...grant.guarded].filter(keep)) };
}

/** Read access plus tool authority that dominates the objective's ceiling. */
export function canControlObjective(
  caller: ObjectiveCaller, objective: ObjectiveRecord, liveAuthority?: LiveObjectiveAuthority | null,
): boolean {
  if (!canReadObjective(caller, objective)) return false;
  if (isLocalOperator(caller)) return true;
  // A Steward turn runs with the live intersected ceiling (minus withheld outbound send tools when locked down).
  if (caller.stewardObjectiveIds?.has(objective.objectiveId)) {
    const resolved = liveAuthority !== undefined ? liveAuthority : caller.policyResolver
      ? resolveLiveObjectiveAuthority(caller.cfg, caller.policyResolver, caller.identities, objective) : null;
    if (!resolved) return false;
    return dominatesToolAuthority(caller.authority, stewardTurnCeiling(resolved.grant, caller.cfg.objectives.steward.outreachPolicy));
  }
  return dominatesToolAuthority(caller.authority, objectiveCeilingAuthority(objective, liveAuthority));
}

/**
 * Whether an objective may appear in a destination conversation. Its own origin always may. By default a
 * `direct`-origin objective never enters a shared channel or group; only `same_principal_all` opts in.
 */
export function canDiscloseObjectiveToConversation(
  cfg: OodaConfig, objective: ObjectiveRecord, targetChatType: string | null | undefined, targetConversationId: string | null | undefined,
  linkedConversationIds?: ReadonlySet<string>,
): boolean {
  if (targetConversationId && targetConversationId === objective.originConversationId) return true;
  const scope = cfg.objectives.wake.crossThreadScope;
  if (scope === "off") return false;
  const privateTarget = isPrivateChat(targetChatType);
  if (isPrivateChat(objective.originChatType) && !privateTarget && scope !== "same_principal_all") return false;
  if (targetConversationId && linkedConversationIds?.has(targetConversationId)) return true;
  if (scope === "thread_only") return false;
  return scope === "same_principal_all" || privateTarget;
}

// --- Background (heartbeat / cron) wakes ---

/** Who a heartbeat or cron turn speaks for, and who will read what it produces. */
export interface BackgroundWakeAudience {
  lane: "heartbeat" | "cron";
  jobId: string;
  /** The cron job's live incarnation; its own failure/recovery objective is always relevant to it. */
  jobInstanceId: string;
  /** The job's creator; null for the harness-owned builtin heartbeat (configured by the owner). */
  creator: Principal | null;
  /** Where the turn's output is announced, or null when it is not delivered anywhere. */
  delivery: { medium: string; accountId: string | null; channelId: string; threadId: string | null } | null;
  /** The conversation the turn runs in and its canonical (most shared) audience. */
  conversationId: string;
  conversationChatType: ChatType;
}

/** A medium-verified owner (identities.owner, else a permissions admin), or the local CLI operator. */
export function isOwnerPrincipal(cfg: OodaConfig, identities: IdentitySnapshot, principal: Principal | null | undefined): boolean {
  if (!principal) return false;
  if (principal.medium === "cli") return true;
  const live = resolveLivePrincipalIdentity(cfg, identities, principal);
  if (live.denied || principal.senderVerified !== true) return false;
  return cfg.identities?.owner?.length
    ? live.personId === "_owner" || matchesPrincipalList(cfg.identities.owner, live.principal)
    : isAdminPrincipal(cfg, live.principal);
}

/** The job's live tool policy must let this run use the objectives tool at all; otherwise it is shown none. */
function policyAllowsObjectives(caller: ObjectiveCaller): boolean {
  return caller.authority.allowed.has("objectives");
}

/**
 * Whether a heartbeat or cron turn may see an objective in its `<open_objectives>` wake block. All of:
 * - creator: the job's own cron objective, or an objective initiated by the job's creator (the configured owner for
 *   the builtin heartbeat; the same live-verified principal for a cron job). An unverified creator sees only its own job's.
 * - policy: the job's live tool policy (heartbeat/cron policy, job cap, creator ceiling) grants the objectives tool.
 * - audience: an announced run only discloses objectives that originated in its delivery destination (unless
 *   `same_principal_all` opts in); an undelivered internal run is private to its creator; a run inside a shared
 *   conversation follows the normal disclosure rules for that conversation.
 */
export function canDiscloseObjectiveToBackgroundWake(
  caller: ObjectiveCaller, objective: ObjectiveRecord, audience: BackgroundWakeAudience,
): boolean {
  if (objective.parkedAt !== null || (objective.status !== "open" && objective.status !== "blocked")) return false;
  const { cfg, identities } = caller;
  if (resolveLivePrincipalIdentity(cfg, identities, objective.originPrincipal ?? ({} as Principal)).denied) return false;
  if (audience.creator && resolveLivePrincipalIdentity(cfg, identities, audience.creator).denied) return false;
  const ownJob = objective.source === "cron" && objective.cronJobId === audience.jobId
    && objective.cronJobInstanceId === audience.jobInstanceId;
  let creatorMay = ownJob;
  if (!creatorMay) {
    const ownerCreated = audience.creator === null ? audience.jobId === HEARTBEAT_CRON_ID : audience.creator.medium === "cli";
    creatorMay = ownerCreated
      ? isOwnerPrincipal(cfg, identities, objective.originPrincipal)
      : audience.creator !== null && isSamePrincipal({ ...caller, principal: audience.creator, lane: "user", operator: false }, objective);
  }
  if (!creatorMay || !policyAllowsObjectives(caller)) return false;
  if (audience.delivery) {
    const { medium, accountId, channelId, threadId } = audience.delivery;
    if (objective.originMedium !== medium || objective.originAccountId !== accountId ||
      objective.originChannelId !== channelId || objective.originThreadId !== threadId) return false;
  }
  if (objective.originConversationId === audience.conversationId) return true;
  // A named execution conversation is a second reader, independent of the announcement.
  const execution = caller.db.getConversation(audience.conversationId);
  if (!execution) return false;
  if (execution.chatType === "direct" && (!audience.creator || !execution.nativePeerId ||
    execution.medium !== audience.creator.medium || execution.accountId !== (audience.creator.accountId ?? null) ||
    execution.nativePeerId !== audience.creator.userId)) return false;
  const chatType = audience.conversationChatType === "internal" ? "direct" : audience.conversationChatType;
  return canDiscloseObjectiveToConversation(cfg, objective, chatType, audience.conversationId);
}

// --- Notes ---

/** Author recorded for notes written by the attested local operator (CLI / private socket). */
export const OPERATOR_CLI_AUTHOR = "operator:cli";

/**
 * Hides notes written in a private (direct) conversation when the target audience is shared. The objective's
 * own origin conversation is always visible to its audience.
 */
export function filterNotesForAudience(
  db: Pick<StateDb, "getConversation">, notes: readonly ObjectiveNoteRecord[], targetChatType: string | null | undefined,
  originConversationId: string,
): ObjectiveNoteRecord[] {
  if (isPrivateChat(targetChatType)) return [...notes];
  const privacy = new Map<string, boolean>();
  const isPrivateConversation = (conversationId: string) => {
    let value = privacy.get(conversationId);
    if (value === undefined) privacy.set(conversationId, value = isPrivateChat(db.getConversation(conversationId)?.chatType));
    return value;
  };
  return notes.filter(({ conversationId }) =>
    !conversationId || conversationId === originConversationId || !isPrivateConversation(conversationId));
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
  notes: readonly ObjectiveNoteRecord[], objectiveCeiling: ControlAuthority,
): { trusted: TrustedObjectiveNote[]; untrusted: string[] } {
  const trusted: TrustedObjectiveNote[] = [];
  const untrusted: string[] = [];
  for (const note of notes) {
    const view = { noteId: note.noteId, kind: note.kind, author: note.author, summary: note.summary, createdAt: note.createdAt };
    const author = readAuthoritySnapshot(note.authorAuthority);
    if (note.author === HARNESS_AUTHOR && note.authorAuthority == null) trusted.push(view);
    else if (note.author === OPERATOR_CLI_AUTHOR && (note.authorAuthority == null || author?.isOwner === true)) trusted.push(view);
    else if (author && dominatesToolAuthority(author, objectiveCeiling)) trusted.push(view);
    else untrusted.push(JSON.stringify({ untrustedEvidence: view }));
  }
  return { trusted, untrusted };
}
