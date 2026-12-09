import type { DispatchTurnInput } from "../core/engine.ts";
import { rawPrincipal } from "../identities.ts";
import type { ToolAuthority } from "../tool-policy.ts";
import type { RunToolGrant } from "../tools/registry.ts";
import type { ChildRunTelemetry, OodaConfig, Principal } from "../types.ts";

// Authority is always re-resolved. Keep only medium-attested facts in durable data.
export function rawAuthority(authority: ToolAuthority): ToolAuthority {
  return { ...authority, principal: { ...rawPrincipal(authority.principal), messageId: undefined } };
}

export function durableOrigin(principal: Principal, legacy: boolean): Principal {
  if (!legacy) return rawPrincipal(principal);
  const { personId: _personId, groups: _groups, ...legacyPrincipal } = principal;
  return legacyPrincipal;
}

type TurnCeiling = Pick<DispatchTurnInput, "capToolNames" | "guardToolNames" | "toolAuthority" | "toolConstraints" | "maxIsOwner">;

export function childCeiling(telemetry: ChildRunTelemetry | undefined, parent = false): TurnCeiling {
  if (!telemetry) return {};
  const { spawnerPrincipal, spawnerLane, assignedPolicyName } = telemetry;
  return {
    capToolNames: parent ? telemetry.parentToolCap ?? telemetry.toolCap : telemetry.toolCap,
    guardToolNames: parent ? telemetry.parentGuardTools ?? telemetry.guardTools : telemetry.guardTools,
    toolAuthority: spawnerPrincipal && spawnerLane && rawAuthority({
      principal: spawnerPrincipal, lane: spawnerLane, policyName: assignedPolicyName,
    }),
    toolConstraints: parent ? telemetry.parentToolConstraints ?? telemetry.toolConstraints : telemetry.toolConstraints,
    ...(spawnerPrincipal?.isOwner === false && { maxIsOwner: false }),
  };
}

// The spawn cap never grows. Current profile selectors can narrow it further.
export function childProfileCeiling(cfg: OodaConfig, telemetry: ChildRunTelemetry | undefined,
  expand: (selectors: string[]) => ReadonlySet<string>) {
  const name = telemetry?.profile;
  if (!name || telemetry.isOrchestrator) return {};
  const profile = Object.hasOwn(cfg.subagents.profiles, name) ? cfg.subagents.profiles[name] : undefined;
  if (!profile && name !== "worker") return { allow: new Set<string>() };
  return {
    allow: profile?.toolsAllow && expand(profile.toolsAllow),
    deny: profile?.toolsDeny && expand(profile.toolsDeny),
    guard: profile?.toolsGuard && expand(profile.toolsGuard),
  };
}

type ControlAuthority = Pick<RunToolGrant, "allowed" | "guarded" | "isOwner">;
export type ControlAuthoritySnapshot = { allowed: string[]; guarded: string[]; isOwner: boolean };

export function dominatesToolAuthority(caller: ControlAuthority, target: ControlAuthority): boolean {
  if (target.isOwner && !caller.isOwner) return false;
  for (const name of target.allowed) {
    if (!caller.allowed.has(name) || (caller.guarded.has(name) && !target.guarded.has(name))) return false;
  }
  return true;
}

export function authoritySnapshot(grant: ControlAuthority): ControlAuthoritySnapshot {
  return { allowed: [...grant.allowed], guarded: [...grant.guarded], isOwner: grant.isOwner };
}

export function readAuthoritySnapshot(value: unknown): ControlAuthority | undefined {
  if (!value || typeof value !== "object" || !("isOwner" in value) || typeof value.isOwner !== "boolean") return;
  const isToolList = (names: unknown): names is string[] =>
    Array.isArray(names) && names.every((name) => typeof name === "string" && /^[A-Za-z0-9_-]{1,64}$/.test(name));
  if (!("allowed" in value) || !isToolList(value.allowed) || !("guarded" in value) || !isToolList(value.guarded)) return;
  return { allowed: new Set(value.allowed), guarded: new Set(value.guarded), isOwner: value.isOwner };
}

export function intersectTools(a: Iterable<string>, b?: Iterable<string>): string[] {
  const cap = b instanceof Set ? b : b === undefined ? undefined : new Set(b);
  return [...a].filter((name) => cap === undefined || cap.has(name));
}

export function unionTools(...sets: (Iterable<string> | undefined)[]): string[] {
  return [...new Set(sets.flatMap((set) => set === undefined ? [] : [...set]))];
}

export function uniqueAuthorities(authorities: (ToolAuthority | undefined)[]): ToolAuthority[] {
  const byIdentity = new Map<string, ToolAuthority>();
  for (const candidate of authorities) {
    if (!candidate) continue;
    const authority = rawAuthority(candidate);
    byIdentity.set(JSON.stringify(authority), authority);
  }
  return [...byIdentity.values()];
}
