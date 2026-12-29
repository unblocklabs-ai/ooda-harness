import type { Principal, TurnLane } from "@unblocklabs/ooda-sdk";
import { classifyPrincipal, findSubagentProfile, matchesPrincipalList } from "./config.ts";
import { identityIdPattern, type IdentitySnapshot } from "./identities.ts";
import type { RunToolGrant, ToolCatalogEntry } from "./tools/registry.ts";
import { matchesJobScope } from "./tools/scope.ts";
import type { OodaConfig, SubagentProfileConfig, ToolPolicyConfig } from "./types.ts";

export type ToolAuthority = { principal: Principal; lane: TurnLane; policyName?: string };

/** `a ∩ b`, in `a`'s order. */
export function intersectSet(a: Iterable<string>, b: ReadonlySet<string>): Set<string> {
  return new Set([...a].filter((name) => b.has(name)));
}

/** A guard only applies to an allowed tool. */
function clampGuarded(grant: Pick<RunToolGrant, "allowed" | "guarded">): void {
  grant.guarded = intersectSet(grant.guarded, grant.allowed);
}

const builtinPolicies: Record<"full" | "none", ToolPolicyConfig> = { full: { allow: ["*"] }, none: { allow: [] } };
const wildcardAllow: readonly string[] = ["*"];
export const hostReach: ReadonlySet<string> = new Set(["process", "read_file", "write_file", "edit_file"]);
// A policy selector only: Responses executes this tool, never the local tool registry.
export const hostedVideoTool = "video_read";
const toolName = /^[A-Za-z0-9_-]{1,64}$/;
const namespace = /^[A-Za-z0-9_-]+__\*$/;
const provenance = /^(plugin|mcp):([A-Za-z0-9_.-]+)$/;
const surface = /^(?!(?:person|group):)[a-z][a-z0-9_-]*:(?:\*|dm:\*|channel:(?:\*|[^\s:*\x00-\x1f\x7f]+))$/;

function findToolPolicy(cfg: OodaConfig, name: string): ToolPolicyConfig | undefined {
  if (name === "full" || name === "none") return builtinPolicies[name];
  return cfg.toolPolicies && Object.hasOwn(cfg.toolPolicies, name) ? cfg.toolPolicies[name] : undefined;
}

export function requireToolPolicy(cfg: OodaConfig, name: string, source: string): ToolPolicyConfig {
  const policy = findToolPolicy(cfg, name);
  if (!policy) throw new Error(`${source}: unknown tool policy ${JSON.stringify(name)}`);
  return policy;
}

interface CompiledSelectors {
  readonly source: readonly string[];
  readonly wildcard: boolean;
  readonly exact: ReadonlySet<string>;
  readonly plugins: ReadonlySet<string>;
  readonly mcpServers: ReadonlySet<string>;
  readonly prefixes: readonly string[];
}

const selectorCache = new WeakMap<readonly string[], CompiledSelectors>();

function sameSelectorList(a: readonly string[], b: readonly string[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

function compileSelectors(selectors: readonly string[] | undefined): CompiledSelectors | undefined {
  if (!selectors || selectors.length === 0) return undefined;
  const cached = selectorCache.get(selectors);
  if (cached && sameSelectorList(cached.source, selectors)) return cached;
  let wildcard = false;
  const exact = new Set<string>();
  const plugins = new Set<string>();
  const mcpServers = new Set<string>();
  const prefixes: string[] = [];
  for (const selector of selectors) {
    if (selector === "*") {
      wildcard = true;
      break;
    }
    if (selector.startsWith("plugin:")) plugins.add(selector.slice(7));
    else if (selector.startsWith("mcp:")) mcpServers.add(selector.slice(4));
    else if (selector.endsWith("__*")) prefixes.push(selector.slice(0, -1));
    else exact.add(selector);
  }
  const compiled: CompiledSelectors = { source: selectors.slice(), wildcard, exact, plugins, mcpServers, prefixes };
  selectorCache.set(selectors, compiled);
  return compiled;
}

function matchesCompiled(compiled: CompiledSelectors | undefined, tool: ToolCatalogEntry): boolean {
  if (!compiled) return false;
  if (compiled.wildcard) return true;
  if (compiled.exact.has(tool.name)) return true;
  if (compiled.plugins.size > 0 && compiled.plugins.has(tool.pluginId)) return true;
  if (compiled.mcpServers.size > 0 && tool.mcpServer !== undefined && compiled.mcpServers.has(tool.mcpServer)) return true;
  for (let i = 0; i < compiled.prefixes.length; i++) {
    if (tool.name.startsWith(compiled.prefixes[i])) return true;
  }
  return false;
}

function selected(selectors: readonly string[] | undefined, tool: ToolCatalogEntry): boolean {
  return matchesCompiled(compileSelectors(selectors), tool);
}

function toolSelectors(cfg: OodaConfig) {
  const lists: Array<{ path: string; selectors: string[]; deny?: boolean }> = [];
  const append = (path: string, selectors: string[] | undefined, deny = false) => {
    if (selectors?.length) lists.push({ path, selectors, deny });
  };
  for (const [name, policy] of Object.entries(cfg.toolPolicies ?? {})) {
    append(`toolPolicies.${name}.allow`, policy.allow);
    append(`toolPolicies.${name}.deny`, policy.deny, true);
    append(`toolPolicies.${name}.guard`, policy.guard);
  }
  for (const [name, profile] of Object.entries(cfg.subagents.profiles)) {
    const strictDeny = cfg.toolAccess !== undefined || cfg.identities !== undefined || profile.toolPolicy !== undefined || profile.toolsGuard !== undefined;
    append(`subagents.profiles.${name}.toolsAllow`, profile.toolsAllow);
    append(`subagents.profiles.${name}.toolsDeny`, profile.toolsDeny, strictDeny);
    append(`subagents.profiles.${name}.toolsGuard`, profile.toolsGuard);
  }
  return lists;
}

/** Exact tool names in enforced deny lists. */
function exactDenySelectors(cfg: OodaConfig): Array<{ path: string; selector: string }> {
  return toolSelectors(cfg).filter(({ deny }) => deny)
    .flatMap(({ path, selectors }) => selectors.filter((selector) => toolName.test(selector)).map((selector) => ({ path, selector })));
}

function policySubset(candidate: ToolPolicyConfig, baseline: ToolPolicyConfig): boolean {
  if (candidate.allowUnenforcedRunners === true && baseline.allowUnenforcedRunners !== true) return false;
  if (candidate.deny?.includes("*")) return true;
  const possible = candidate.allow.filter((item) => !candidate.deny?.includes(item));
  if (!possible.length) return true;
  // Only accept a provable subset. Without a catalog, names can be added later.
  return possible.every((item) => baseline.allow.includes("*") || baseline.allow.includes(item)) &&
    (baseline.deny ?? []).every((item) => candidate.deny?.includes(item)) &&
    (baseline.guard ?? []).every((item) => candidate.guard?.includes(item));
}

export function validateToolPolicyConfig(cfg: OodaConfig): void {
  if (cfg.plugins.some(({ id }) => id === "core")) throw new Error('Reserved plugin id: "core"');
  const pluginIds = new Set(["core", ...cfg.plugins.map(({ id }) => id)]);
  for (const name of Object.keys(cfg.toolPolicies ?? {})) {
    if (!identityIdPattern.test(name) || name === "full" || name === "none") throw new Error(`Invalid or reserved tool policy name: ${name}`);
  }
  for (const { path, selectors } of toolSelectors(cfg)) {
    for (const selector of selectors) {
      const match = selector.match(provenance);
      if (match?.[1] === "plugin" && !pluginIds.has(match[2])) throw new Error(`${path}: unknown configured plugin ${JSON.stringify(match[2])}`);
      if (selector !== "*" && !toolName.test(selector) && !namespace.test(selector) && !match) {
        throw new Error(`${path}: malformed tool selector ${JSON.stringify(selector)}`);
      }
    }
  }
  const defaultRule = cfg.toolAccess?.find(({ who, where }) => who?.includes("*") && where === undefined);
  const baseline = defaultRule && findToolPolicy(cfg, defaultRule.policy) || builtinPolicies.none;
  for (const [index, rule] of (cfg.toolAccess ?? []).entries()) {
    const path = `toolAccess[${index}]`;
    const policy = requireToolPolicy(cfg, rule.policy, path);
    if (rule.who === undefined && !policySubset(policy, baseline)) throw new Error(`${path}: a rule granting above the anonymous baseline requires who`);
  }
  for (const [index, rule] of (cfg.surfaceCeilings ?? []).entries()) {
    const path = `surfaceCeilings[${index}]`;
    requireToolPolicy(cfg, rule.policy, path);
    for (const selector of rule.where) {
      if (selector !== "*" && !surface.test(selector)) throw new Error(`${path}.where: malformed surface selector ${JSON.stringify(selector)}`);
    }
  }
  for (const [name, profile] of Object.entries(cfg.subagents.profiles)) {
    if (profile.toolPolicy !== undefined) requireToolPolicy(cfg, profile.toolPolicy, `subagents.profiles.${name}.toolPolicy`);
  }
  if (cfg.cron.policyName !== undefined) requireToolPolicy(cfg, cfg.cron.policyName, "cron.policyName");
  if (cfg.cron.heartbeat.policyName !== undefined) requireToolPolicy(cfg, cfg.cron.heartbeat.policyName, "cron.heartbeat.policyName");
  if (cfg.api.policyName !== undefined) requireToolPolicy(cfg, cfg.api.policyName, "api.policyName");
}

function applyPolicy(grant: RunToolGrant, policy: ToolPolicyConfig, catalog: readonly ToolCatalogEntry[]): void {
  const allow = compileSelectors(policy.allow);
  const deny = compileSelectors(policy.deny);
  const guard = compileSelectors(policy.guard);
  if (allow?.wildcard && !deny && !guard) return;
  for (const tool of catalog) {
    if (!matchesCompiled(allow, tool) || matchesCompiled(deny, tool)) grant.allowed.delete(tool.name);
    if (matchesCompiled(guard, tool)) grant.guarded.add(tool.name);
  }
}

function applyToolProfile(
  cfg: OodaConfig, profile: SubagentProfileConfig, grant: RunToolGrant, catalog: readonly ToolCatalogEntry[],
): RunToolGrant {
  const next = { ...grant, allowed: new Set(grant.allowed), guarded: new Set(grant.guarded) };
  if (profile.toolPolicy !== undefined) {
    const policy = requireToolPolicy(cfg, profile.toolPolicy, "profile");
    applyPolicy(next, policy, catalog);
    // An operator may opt a profile in explicitly, but it cannot override a parent restriction.
    next.allowUnenforcedRunners = (grant.policyName === undefined || grant.allowUnenforcedRunners === true) && policy.allowUnenforcedRunners === true;
    next.policyName ??= profile.toolPolicy;
  }
  applyPolicy(next, { allow: profile.toolsAllow ?? (wildcardAllow as string[]), deny: profile.toolsDeny, guard: profile.toolsGuard }, catalog);
  clampGuarded(next);
  return next;
}

export class ToolPolicyResolver {
  readonly cfg: OodaConfig;
  readonly identities: IdentitySnapshot;
  readonly catalog: () => ToolCatalogEntry[];

  constructor(cfg: OodaConfig, identities: IdentitySnapshot, catalog: () => ToolCatalogEntry[]) {
    validateToolPolicyConfig(cfg);
    this.cfg = cfg;
    this.identities = identities;
    this.catalog = catalog;
  }

  resolve(principal: Principal, lane: TurnLane, options: { policyName?: string; jobId?: string } = {}): RunToolGrant {
    const current = this.identities.enrichPrincipal(principal);
    return this.resolveIdentity(current, lane, options);
  }

  resolveAuthority(authority: ToolAuthority, constraints: readonly ToolAuthority[] = [], jobId?: string): RunToolGrant {
    let grant = this.resolve(authority.principal, authority.lane, { policyName: authority.policyName, jobId });
    for (const constraint of constraints) {
      const extra = this.resolve(constraint.principal, constraint.lane, { policyName: constraint.policyName, jobId });
      grant = { ...grant, allowed: intersectSet(grant.allowed, extra.allowed),
        guarded: new Set([...grant.guarded, ...extra.guarded]), isOwner: grant.isOwner && extra.isOwner,
        policyName: grant.policyName ?? extra.policyName,
        allowUnenforcedRunners: extra.policyName === undefined ? grant.allowUnenforcedRunners
          : (grant.policyName === undefined || grant.allowUnenforcedRunners === true) && extra.allowUnenforcedRunners === true };
    }
    clampGuarded(grant);
    return grant;
  }

  resolvePrincipalIdentity(principal: Principal): Principal {
    return this.identities.enrichPrincipal(principal);
  }

  private policyCatalog(lane: TurnLane = "user"): ToolCatalogEntry[] {
    const catalog = this.catalog();
    if (lane !== "user" || !Object.values(this.cfg.runtime.providers).some((provider) => provider.videoRead === "server")
      || catalog.some(({ name }) => name === hostedVideoTool)) return catalog;
    return [...catalog, { name: hostedVideoTool, pluginId: "core" }];
  }

  resolveProfile(name: string, grant: RunToolGrant): RunToolGrant {
    const profile = findSubagentProfile(this.cfg, name);
    return profile ? applyToolProfile(this.cfg, profile, grant, this.policyCatalog()) : grant;
  }

  expandToolSelectors(selectors: readonly string[]): Set<string> {
    const compiled = compileSelectors(selectors);
    if (!compiled) return new Set();
    const out = new Set<string>();
    for (const tool of this.policyCatalog()) {
      if (matchesCompiled(compiled, tool)) out.add(tool.name);
    }
    return out;
  }

  /** The CLI may inspect a known person without fabricating a verified provider event. */
  resolvePerson(personId: string): RunToolGrant {
    if (!Object.hasOwn(this.identities.people, personId)) throw new Error(`Unknown person: ${personId}`);
    return this.resolveIdentity({ medium: "identity", chatType: "direct", senderVerified: true,
      personId, groups: this.identities.people[personId].groups }, "user");
  }

  private resolveIdentity(
    principal: Principal, lane: TurnLane, { policyName, jobId }: { policyName?: string; jobId?: string } = {},
  ): RunToolGrant {
    const { cfg } = this;
    const tools = this.policyCatalog(lane).filter((tool) => matchesJobScope(tool, jobId));
    const access = classifyPrincipal(cfg, principal);
    const denied = access === "denied";
    const local = lane === "cli" && principal.medium === "cli";
    const isOwner = !denied && (local || access === "admin");
    let name = policyName;
    if (local && name === undefined) name = cfg.toolAccess === undefined && cfg.surfaceCeilings === undefined ? undefined : "full";
    else if (name === undefined) {
      if (lane === "heartbeat") name = cfg.cron.heartbeat.policyName;
      if (lane === "cron") name = cfg.cron.policyName;
      if (lane === "api") name = cfg.api.policyName ?? (cfg.toolAccess === undefined ? "full" : "none");
      if (name === undefined && cfg.toolAccess !== undefined) {
        name = lane === "user" ? cfg.toolAccess.find((rule) =>
          (rule.who === undefined || matchesPrincipalList(rule.who, principal, { kind: "identity", requireVerified: true })) &&
          (rule.where === undefined || matchesPrincipalList(rule.where, principal, { kind: "surface", requireVerified: true })))?.policy ?? "none"
          : "none";
      }
    }
    const grant: RunToolGrant = { allowed: new Set(denied ? [] : tools.map((tool) => tool.name)), guarded: new Set(), isOwner, policyName: name };
    if (name !== undefined) {
      // A removed named policy on a durable cron is a denial, never a fall back to full.
      const policy = findToolPolicy(cfg, name) ?? builtinPolicies.none;
      applyPolicy(grant, policy, tools);
      grant.allowUnenforcedRunners = policy.allowUnenforcedRunners === true;
    }
    if (!local) for (const ceiling of cfg.surfaceCeilings ?? []) {
      if (!matchesPrincipalList(ceiling.where, principal, { kind: "surface", requireVerified: true })) continue;
      const policy = requireToolPolicy(cfg, ceiling.policy, "surfaceCeilings");
      applyPolicy(grant, policy, tools);
      grant.policyName ??= ceiling.policy;
      grant.allowUnenforcedRunners = grant.allowUnenforcedRunners === true && policy.allowUnenforcedRunners === true;
    }
    clampGuarded(grant);
    return grant;
  }

  validateCatalog(degradedNamespaces: Iterable<string | { namespace: string; toolPrefix?: string }> = []): void {
    const names = new Set([hostedVideoTool, ...this.catalog().map(({ name }) => name)]);
    const prefixes = Array.from(degradedNamespaces, ns => typeof ns === "string" ? ns + "__" : ns.toolPrefix ?? ns.namespace + "__");
    for (const { path, selector } of exactDenySelectors(this.cfg)) {
      if (!names.has(selector) && !prefixes.some(p => selector.length > p.length && selector.startsWith(p))) {
        throw new Error(`${path}: unknown tool in deny: ${selector}`);
      }
    }
  }

  /**
   * Exact-deny continuity for one tool namespace published after boot validation (e.g. an MCP server that was
   * degraded at boot and later rediscovered): an exact deny selector under `toolPrefix` that names none of the
   * namespace's tools means the server's catalog changed (an upgrade renamed the denied tool). Throws, so the
   * caller fails closed instead of exposing a renamed tool the operator meant to deny.
   */
  validateNamespaceDenies(toolPrefix: string, toolNames: Iterable<string>): void {
    const names = new Set(toolNames);
    for (const { path, selector } of exactDenySelectors(this.cfg)) {
      if (selector.length > toolPrefix.length && selector.startsWith(toolPrefix) && !names.has(selector)) {
        throw new Error(`${path}: unknown tool in deny: ${selector} (not in the ${toolPrefix.replace(/__$/, "")} catalog; refusing to expose it)`);
      }
    }
  }

  diagnostics(catalogComplete: boolean): string[] {
    const { cfg, identities } = this;
    const warnings = [...identities.warnings];
    const catalog = this.catalog();
    const configuredPlugins = cfg.plugins.some((plugin) => plugin.enabled !== false);
    const checkIdentity = (where: string, rules: string[] | undefined) => {
      for (const rule of rules ?? []) {
        const match = rule.trim().match(/^(person|group):(.+)$/);
        if (match && !Object.hasOwn(match[1] === "person" ? identities.people : identities.groups, match[2])) {
          warnings.push(`${where}: unknown identity ${rule}`);
        }
      }
    };
    for (const [index, rule] of (cfg.toolAccess ?? []).entries()) {
      const where = `toolAccess[${index}]`;
      checkIdentity(`${where}.who`, rule.who);
      checkIdentity(`${where}.where`, rule.where);
      const policy = requireToolPolicy(cfg, rule.policy, where);
      if (rule.who?.length === 0 || rule.where?.length === 0 || ownerOnly(cfg, identities, rule.who)) continue;
      const hostTools = catalog.filter((tool) => hostReach.has(tool.name) && selected(policy.allow, tool) && !selected(policy.deny, tool));
      if (hostTools.length) warnings.push(`${where}: non-owner policy ${rule.policy} grants host-level tools: ${hostTools.map(({ name }) => name).sort().join(", ")}`);
    }
    for (const [index, rule] of (cfg.surfaceCeilings ?? []).entries()) checkIdentity(`surfaceCeilings[${index}].where`, rule.where);
    checkIdentity("permissions.admin", cfg.permissions.admin);
    checkIdentity("permissions.deny", cfg.permissions.deny);
    for (const [name, list] of Object.entries(cfg.permissions.cron)) checkIdentity(`permissions.cron.${name}`, list);
    const catalogNames = new Set([hostedVideoTool, ...catalog.map(({ name }) => name)]);
    for (const { path, selectors, deny } of toolSelectors(cfg)) {
      if (catalogComplete && deny) continue;
      for (const selector of selectors) {
        if (toolName.test(selector) && !catalogNames.has(selector)) {
          warnings.push(`${path}: ${configuredPlugins && !catalogComplete ? "tool not in available catalog" : "unknown tool"} ${selector}` +
            (configuredPlugins && !catalogComplete ? " (plugin/MCP tools may register at service start)" : ""));
        }
      }
    }
    return warnings;
  }
}

function ownerOnly(cfg: OodaConfig, identities: IdentitySnapshot, who: string[] | undefined): boolean {
  return !!who?.length && who.every((rule) => {
    if (rule === "*") return false;
    if (cfg.permissions.admin.includes(rule)) return true;
    const id = rule.startsWith("person:") ? rule.slice(7) : undefined;
    return id !== undefined && ((id === "_owner" && !!cfg.identities?.owner?.length) ||
      (Object.hasOwn(identities.people, id) && identities.people[id].groups.some((group) => cfg.permissions.admin.includes(`group:${group}`))));
  });
}

export function hostReachTools(allowed: ReadonlySet<string>): string[] {
  return [...intersectSet(hostReach, allowed)].sort();
}
