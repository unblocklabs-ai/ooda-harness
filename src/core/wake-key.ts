import { createHash } from "node:crypto";
import type { Principal } from "@unblocklabs/ooda-sdk";
import { hostedVideoTool } from "../tool-policy.ts";
import type { OodaConfig } from "../types.ts";

/**
 * Identifies who may see a persisted wake context: the audience (including group membership,
 * sender verification, and person identity) and the tool grant it was retrieved under. A different principal, or a narrower grant, never replays it.
 */
export function wakeContextPrincipalKey(principal: Principal, allowedToolNames?: readonly string[], objectiveScope?: string): string {
  const { medium, accountId, workspaceId, userId, chatType, trustTier, senderVerified, personId } = principal;
  // Hosted video is attachment-scoped. Its presence can change every turn in the same private session.
  const grant = allowedToolNames ? [...new Set(allowedToolNames)].filter((name) => name !== hostedVideoTool).sort() : null;
  // Contributors gate on group membership, sender verification, person identity, and objective visibility policy too.
  const groups = [...new Set(principal.groups ?? [])].sort();
  return createHash("sha256").update(JSON.stringify([medium, accountId ?? null, workspaceId ?? null, userId ?? null, chatType,
    trustTier ?? null, grant, groups, senderVerified ?? null, personId ?? null, objectiveScope ?? null])).digest("hex");
}

/** The stamp a turn's wake context is persisted under; only blocks carrying the current turn's stamp are replayed to it. */
export function turnWakeContextKey(cfg: OodaConfig, turn: { principal: Principal; allowedToolNames?: readonly string[] }): string {
  return wakeContextPrincipalKey(turn.principal, turn.allowedToolNames,
    cfg.objectives.enabled ? `on:${cfg.objectives.wake.crossThreadScope}` : "disabled");
}
