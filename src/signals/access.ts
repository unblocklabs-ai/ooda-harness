import type { ConversationRecord, Principal, SignalAudience } from "@unblocklabs/ooda-sdk";
import { isSharedAudience } from "../config.ts";
import { audienceForObjective, isOwnerPrincipal, principalIdentityKeys, turnViewForObjective } from "../core/visibility.ts";
import type { IdentitySnapshot } from "../identities.ts";
import { isActiveObjective } from "../store/objectives.ts";
import type { ObjectiveRecord, OodaConfig } from "../types.ts";

export { audienceForObjective, turnViewForObjective };

function routeMatchesObjective(objective: ObjectiveRecord, audience: SignalAudience): boolean {
  if (!objective.originMedium || !objective.originChannelId || !audience.medium || !audience.channelId) return false;
  if (objective.originMedium !== audience.medium || objective.originChannelId !== audience.channelId) return false;
  if (audience.accountId && objective.originAccountId !== audience.accountId) return false;
  return !audience.threadId || objective.originThreadId === audience.threadId;
}

/**
 * Tier-2 candidates: an owner signal sees owner objectives; a principal signal only objectives that principal
 * initiated; a conversation/channel signal only objectives born in that exact place; a public signal sees owner
 * objectives and shared-audience objectives. Another person's private objectives never reach the gate.
 */
export function isGateCandidate(cfg: OodaConfig, identities: IdentitySnapshot, objective: ObjectiveRecord, audience: SignalAudience): boolean {
  if (!isActiveObjective(objective)) return false;
  const view = turnViewForObjective(cfg, identities, objective);
  if (view.actor.denied || !view.canSee(audience)) return false;
  const ownerObjective = isOwnerPrincipal(cfg, identities, objective.originPrincipal);
  switch (audience.scope) {
    case "owner": return ownerObjective;
    case "principal": {
      const id = audience.principalId;
      const { keys } = principalIdentityKeys(cfg, identities, objective.originPrincipal);
      return !!id && (keys.includes(id) || keys.includes(`person:${id}`) || keys.includes(`handle:${id}`));
    }
    case "conversation": return objective.originConversationId === audience.conversationId;
    case "channel": return routeMatchesObjective(objective, audience);
    case "public": return ownerObjective || isSharedAudience(objective.originChatType as Principal["chatType"]);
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
