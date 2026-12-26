import type { TurnLane } from "@unblocklabs/ooda-sdk";
import type { DispatchTurnInput } from "../core/engine.ts";
import { findSubagentProfile } from "../config.ts";
import { rawPrincipal } from "../identities.ts";
import type { RunAuthoritySource } from "../objectives/access.ts";
import type { ToolAuthority } from "../tool-policy.ts";
import type { RunToolGrant } from "../tools/registry.ts";
import type { ChildRunTelemetry, ObjectiveAuthorityCeiling, OodaConfig, Principal } from "../types.ts";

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

/** A child's persisted spawn ceiling (or an objective's frozen one) as turn options; `parent` selects the spawner's own cap. */
export function childCeiling(
  telemetry: ObjectiveAuthorityCeiling & Pick<ChildRunTelemetry, "parentToolCap" | "parentGuardTools" | "parentToolConstraints"> | undefined,
  parent = false,
): TurnCeiling {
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

/** `subagents` absorbed `sessions_spawn`: an allow-list that names it may spawn workers (a deny still wins). */
export function withWorkerSpawn(allow: Iterable<string>): string[] {
  const names = [...allow];
  return names.includes("subagents") && !names.includes("sessions_spawn") ? [...names, "sessions_spawn"] : names;
}

/** Tools that let a child fan out its own children; a leaf worker never gets them. */
export const workerSpawnTools: readonly string[] = ["sessions_spawn", "subagents"];

/**
 * A non-orchestrator child is a leaf worker unless `subagents.allowWorkerSpawns` is set or its profile
 * explicitly lists `subagents` (or `sessions_spawn`) in `toolsAllow`. Orchestrators (and non-child sessions) are never leaves.
 */
export function isLeafWorker(cfg: Pick<OodaConfig, "subagents">,
  child: Pick<ChildRunTelemetry, "isOrchestrator" | "profile"> | undefined): boolean {
  if (!child || child.isOrchestrator || cfg.subagents.allowWorkerSpawns === true) return false;
  const profile = child.profile ? findSubagentProfile(cfg, child.profile) : undefined;
  return !profile?.toolsAllow?.some((name) => workerSpawnTools.includes(name));
}

// The spawn cap never grows. Current profile selectors can narrow it further.
export function childProfileCeiling(cfg: OodaConfig, telemetry: ChildRunTelemetry | undefined,
  expand: (selectors: string[]) => ReadonlySet<string>) {
  const name = telemetry?.profile;
  const leaf = isLeafWorker(cfg, telemetry) ? workerSpawnTools : undefined;
  if (!name || telemetry.isOrchestrator) return leaf ? { deny: new Set(leaf) } : {};
  const profile = findSubagentProfile(cfg, name);
  if (!profile && name !== "worker") return { allow: new Set<string>() };
  const deny = profile?.toolsDeny && expand(profile.toolsDeny);
  return {
    allow: profile?.toolsAllow && expand(withWorkerSpawn(profile.toolsAllow)),
    deny: leaf ? new Set(unionTools(deny, leaf)) : deny,
    guard: profile?.toolsGuard && expand(profile.toolsGuard),
  };
}

/**
 * The shared ingredients of a caller's tool authority: the active run's grant and authority, else the persisted
 * child ceiling, else the caller's own principal. Each caller applies its own final cap/ceiling policy.
 */
export function resolveRunCaller(runs: RunAuthoritySource | undefined,
  ctx: { runId?: string; principal: Principal; lane: TurnLane }, telemetry?: ChildRunTelemetry) {
  const { runId } = ctx;
  const live = runId ? runs?.getRunToolPolicy(runId) : undefined;
  const active = runId ? runs?.getRunToolAuthority(runId) : undefined;
  const inherited = childCeiling(telemetry);
  const authority: ToolAuthority = active ?? inherited.toolAuthority ?? { principal: ctx.principal, lane: ctx.lane };
  const constraints = active && runId ? runs?.getRunToolConstraints(runId) ?? [] : inherited.toolConstraints ?? [];
  const legacyCap = runId ? runs?.getRunLegacyToolCap?.(runId) : undefined;
  return { live, active, inherited, authority, constraints, legacyCap };
}

type ControlAuthority = Pick<RunToolGrant, "allowed" | "guarded" | "isOwner">;
export type ControlAuthoritySnapshot = { allowed: string[]; guarded: string[]; isOwner: boolean };

export function controlAuthority(cap: Iterable<string> | undefined, guard: Iterable<string> | undefined, isOwner: boolean): ControlAuthority {
  return { allowed: new Set(cap), guarded: new Set(guard), isOwner };
}

/**
 * Whether `caller` holds everything `target` does. A frozen target can name tools a later release retired: nobody can hold
 * those, so names missing from `liveTools` (the current catalog; empty or absent = unknown, ignore nothing) do not count.
 */
export function dominatesToolAuthority(caller: ControlAuthority, target: ControlAuthority, liveTools?: ReadonlySet<string>): boolean {
  if (target.isOwner && !caller.isOwner) return false;
  for (const name of target.allowed) {
    if (liveTools?.size && !liveTools.has(name)) continue;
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
