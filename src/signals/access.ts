import type { ConversationRecord, Principal, SignalAudience } from "@unblocklabs/ooda-sdk";
import type { IdentitySnapshot } from "../identities.ts";
import {
  isOwnerPrincipal, isPrivateChat, resolveLivePrincipalIdentity, type ObjectiveCaller,
} from "../objectives/access.ts";
import type { ObjectiveRecord, OodaConfig } from "../types.ts";

// Signal ACLs, aligned with src/objectives/access.ts. A signal and everything derived from it (world state, watch
// notes, Situation Board rows, gate candidates) is visible only to a viewer its audience admits. The verified owner
// in a private audience reads every scope; nothing here grants objective read or control.

type Route = Pick<SignalAudience, "medium" | "accountId" | "channelId" | "threadId">;

export interface SignalViewer {
  denied: boolean;
  /** Verified owner (or local operator) in a private audience. */
  owner: boolean;
  /** Direct or internal audience: person-scoped data may appear. */
  privateAudience: boolean;
  /** Live verified identity keys (`person:<id>`, `handle:<...>`, `local:cli`). */
  keys: ReadonlySet<string>;
  conversationId: string | null;
  route: Route | null;
}

const PRIVATE = (chatType: string | null | undefined) => isPrivateChat(chatType) || chatType === "internal";

function principalKeys(cfg: OodaConfig, identities: IdentitySnapshot, principal: Principal | null | undefined) {
  if (!principal) return { keys: [] as string[], denied: false };
  if (principal.medium === "cli") return { keys: ["local:cli"], denied: false };
  const live = resolveLivePrincipalIdentity(cfg, identities, principal);
  return { keys: live.keys, denied: live.denied };
}

function routeMatches(route: Route | null, audience: SignalAudience): boolean {
  if (!route || !audience.medium || !audience.channelId) return false;
  if (route.medium !== audience.medium || route.channelId !== audience.channelId) return false;
  if (audience.accountId && route.accountId !== audience.accountId) return false;
  return !audience.threadId || route.threadId === audience.threadId;
}

/** Whether a viewer may see a signal (or derived row) with this audience. Unknown scopes fail closed. */
export function canAudienceRead(viewer: SignalViewer, audience: SignalAudience | null | undefined): boolean {
  const target = audience ?? { scope: "owner" };
  if (viewer.denied) return false;
  if (target.scope === "public" || viewer.owner) return true;
  if (target.scope === "principal") {
    const id = target.principalId;
    return viewer.privateAudience && !!id && (viewer.keys.has(id) || viewer.keys.has(`person:${id}`) || viewer.keys.has(`handle:${id}`));
  }
  if (target.scope === "conversation") return !!target.conversationId && viewer.conversationId === target.conversationId;
  if (target.scope === "channel") return routeMatches(viewer.route, target);
  return false;
}

const conversationRoute = (conversation: ConversationRecord | null): Route | null => conversation && {
  medium: conversation.medium, accountId: conversation.accountId ?? undefined,
  channelId: conversation.nativeChannelId ?? undefined, threadId: conversation.threadId ?? undefined,
};

/** The viewer for a turn or tool caller. */
export function viewerForCaller(caller: ObjectiveCaller): SignalViewer {
  const local = caller.operator === true || (caller.lane === "cli" && caller.principal.medium === "cli" && caller.authority.isOwner);
  const { keys, denied } = local ? { keys: ["local:cli"], denied: false } : principalKeys(caller.cfg, caller.identities, caller.principal);
  const privateAudience = local || PRIVATE(caller.chatType);
  return {
    denied, privateAudience, keys: new Set(keys), conversationId: caller.conversationId,
    owner: !denied && privateAudience && (local || isOwnerPrincipal(caller.cfg, caller.identities, caller.principal)),
    route: conversationRoute(caller.conversationId ? caller.db.getConversation(caller.conversationId) : null),
  };
}

/** Who reads what a watch writes to an objective: its origin audience. */
export function viewerForObjective(cfg: OodaConfig, identities: IdentitySnapshot, objective: ObjectiveRecord): SignalViewer {
  const { keys, denied } = principalKeys(cfg, identities, objective.originPrincipal);
  const privateAudience = PRIVATE(objective.originChatType);
  return {
    denied, privateAudience, keys: new Set(keys), conversationId: objective.originConversationId,
    owner: !denied && privateAudience && isOwnerPrincipal(cfg, identities, objective.originPrincipal),
    route: { medium: objective.originMedium ?? undefined, accountId: objective.originAccountId ?? undefined,
      channelId: objective.originChannelId ?? undefined, threadId: objective.originThreadId ?? undefined },
  };
}

/**
 * Tier-2 candidates: an owner signal sees owner objectives; a principal signal only objectives that principal
 * initiated (`isSamePrincipal`); a conversation/channel signal only objectives born in that exact place; a public
 * signal owner objectives and shared-audience objectives. Another person's private objectives never reach the gate.
 */
export function isGateCandidate(cfg: OodaConfig, identities: IdentitySnapshot, objective: ObjectiveRecord, audience: SignalAudience): boolean {
  if (objective.parkedAt !== null || (objective.status !== "open" && objective.status !== "blocked")) return false;
  const viewer = viewerForObjective(cfg, identities, objective);
  if (viewer.denied) return false;
  const ownerObjective = isOwnerPrincipal(cfg, identities, objective.originPrincipal);
  switch (audience.scope) {
    case "owner": return ownerObjective;
    // Same live-verified person as the objective's initiator (the `isSamePrincipal` key set).
    case "principal": return canAudienceRead({ ...viewer, owner: false, privateAudience: true }, audience);
    case "conversation": return objective.originConversationId === audience.conversationId;
    case "channel": return routeMatches(viewer.route, audience);
    case "public": return ownerObjective || !viewer.privateAudience;
    default: return false;
  }
}

export function conversationAudience(conversation: ConversationRecord): SignalAudience {
  return {
    scope: "conversation", conversationId: conversation.conversationId, medium: conversation.medium,
    ...(conversation.accountId && { accountId: conversation.accountId }),
    ...(conversation.nativeChannelId && { channelId: conversation.nativeChannelId }),
    ...(conversation.threadId && { threadId: conversation.threadId }),
  };
}
