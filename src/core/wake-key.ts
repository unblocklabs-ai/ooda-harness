import { createHash } from "node:crypto";
import type { Principal } from "@unblocklabs/ooda-sdk";
import { hostedVideoTool } from "../tool-policy.ts";
import type { OodaConfig } from "../types.ts";
import { audienceMode, readersFingerprint, type Audience } from "./visibility.ts";

/**
 * Identifies who may see a persisted wake context: the verified actor, effective tool grant, visibility policy,
 * and resolved reader audiences. A different principal, grant, or audience never replays it.
 */
export function wakeContextPrincipalKey(
  principal: Principal,
  allowedToolNames?: readonly string[],
  objectiveScope?: string,
  readers?: readonly Audience[],
): string {
  const { medium, accountId, workspaceId, userId, chatType, trustTier, senderVerified, personId } = principal;
  // Hosted video is attachment-scoped. Its presence can change every turn in the same private session.
  const grant = allowedToolNames ? [...new Set(allowedToolNames)].filter((name) => name !== hostedVideoTool).sort() : null;
  const groups = [...new Set(principal.groups ?? [])].sort();
  return createHash("sha256").update(JSON.stringify([medium, accountId ?? null, workspaceId ?? null, userId ?? null, chatType,
    trustTier ?? null, grant, groups, senderVerified ?? null, personId ?? null, objectiveScope ?? null,
    readers ? readersFingerprint(readers) : null])).digest("hex");
}

/** The stamp a turn's wake context is persisted under; only blocks carrying the current turn's stamp are replayed to it. */
export function turnWakeContextKey(
  cfg: OodaConfig,
  turn: { principal: Principal; allowedToolNames?: readonly string[]; readers?: readonly Audience[] },
): string {
  const policyScope = `${audienceMode(cfg)}:${cfg.objectives.enabled ? `on:${cfg.objectives.wake.crossThreadScope}` : "disabled"}`;
  return wakeContextPrincipalKey(turn.principal, turn.allowedToolNames, policyScope, turn.readers);
}
