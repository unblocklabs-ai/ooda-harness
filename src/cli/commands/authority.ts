import type { Principal, TurnLane } from "@unblocklabs/ooda-sdk";
import { directToolNames, stateDbPath } from "../../config.ts";
import { loadAuthoritySnapshot } from "../../control-bundle.ts";
import { capCronPolicy, cronPolicyInput, HEARTBEAT_CRON_ID, readCronJobs } from "../../cron/read.ts";
import { principalFromHandle } from "../../identities.ts";
import { profileDirectTools } from "../../subagents/manager.ts";
import { isLeafWorker, workerSpawnTools } from "../../subagents/tool-authority.ts";
import { orchestratorLifecycleTools, orchestratorTools } from "../../subagents/tool-names.ts";
import { hostReachTools, ToolPolicyResolver } from "../../tool-policy.ts";
import { loadCliConfig } from "../authored.ts";
import { parseArgs, printJson, usage, type CommandContext } from "../context.ts";
import { inspectToolCatalog } from "../tool-catalog.ts";

const cli: Principal = { medium: "cli", chatType: "direct" };
const handleLane = (principal: Principal): TurnLane => principal.medium === "cli" ? "cli" : "user";

export function identity(args: string[], { configPath }: CommandContext): void {
  const [sub, ...rest] = args;
  const { config, identities } = loadAuthoritySnapshot(loadCliConfig(configPath).config, configPath);
  const { identityFingerprint } = identities;
  if (sub === "list") {
    parseArgs({ args: rest });
    const { identityFiles, people, groups } = identities;
    return printJson({ identityFingerprint, identityFiles, people, groups });
  }
  if (sub !== "resolve") throw usage("Usage: ooda identity list | resolve <handle> [--unverified]");
  const { positionals, values } = parseArgs({ args: rest, allowPositionals: true, options: { unverified: { type: "boolean" } } });
  if (positionals.length !== 1) throw usage("Usage: ooda identity resolve <handle> [--unverified]");
  const handle = positionals[0];
  const principal = principalFromHandle(handle, !values.unverified);
  const resolution = identities.resolvePrincipalIdentity(principal);
  const { policyName, isOwner } = new ToolPolicyResolver(config, identities, () => []).resolve(principal, handleLane(principal));
  printJson({ handle, senderVerified: principal.medium === "cli" || principal.senderVerified === true,
    identityFingerprint, personId: resolution.personId ?? null, groups: resolution.groups,
    policy: policyName ?? "full", isOwner });
}

type Access = "direct" | "codemode" | "guarded" | "denied";

export async function tools(args: string[], { configPath, json }: CommandContext): Promise<void> {
  const string = { type: "string" } as const;
  const { values } = parseArgs({ args, options: { handle: string, person: string, cron: string, profile: string } });
  if (Object.keys(values).length > 1) throw usage("Use one of --handle, --person, --cron, or --profile");
  const { config, identities } = loadAuthoritySnapshot(loadCliConfig(configPath).config, configPath);
  const catalog = await inspectToolCatalog(config);
  const resolver = new ToolPolicyResolver(config, identities, () => catalog.tools);
  const profileName = values.profile;
  const profile = profileName && Object.hasOwn(config.subagents.profiles, profileName) ? config.subagents.profiles[profileName] : undefined;
  if (profileName && !profile && profileName !== "orchestrator" && profileName !== "worker") throw new Error(`Unknown subagent profile: ${profileName}`);
  const cronId = values.cron;
  const cron = cronId ? readCronJobs(stateDbPath(config), { inspect: true }).find(({ id }) => id === cronId) : undefined;
  if (cronId && !cron && cronId !== HEARTBEAT_CRON_ID) throw new Error(`Cron job not found: ${cronId}`);
  const handle = values.handle ? principalFromHandle(values.handle) : cli;
  const grant = cron ? (() => {
    const { authority, constraints } = cronPolicyInput(cron);
    return capCronPolicy(cron, resolver.resolveAuthority(authority, constraints, cron.id),
      config.toolAccess !== undefined);
  })() : cronId === HEARTBEAT_CRON_ID ? resolver.resolve({ medium: "heartbeat", chatType: "internal" }, "heartbeat", { jobId: cronId })
    : values.person ? resolver.resolvePerson(values.person) : resolver.resolve(handle, handleLane(handle));
  const effective = profileName && profileName !== "orchestrator" ? resolver.resolveProfile(profileName, grant) : grant;
  const mode = profile?.codemode?.mode ?? config.runtime.codemode.mode;
  const runner = cron?.runner ?? profile?.runner ?? (profileName ? config.subagents.defaultBackend : undefined) ?? config.runtime.backend;
  // A leaf worker profile never gets the spawn tools, whatever its policy grants.
  const leafDenied = profileName && isLeafWorker(config, { isOrchestrator: profileName === "orchestrator", profile: profileName })
    ? new Set(workerSpawnTools) : undefined;
  const allows = (tool: string) => effective.allowed.has(tool) && !leafDenied?.has(tool);
  const profileDirect = profileDirectTools(profile, allows);
  const direct = new Set(directToolNames({
    ...config.runtime.codemode, ...profile?.codemode, ...(profileDirect && { directTools: profileDirect }),
  }));
  if (profileName && config.subagents.enabled && allows("subagents")) direct.add("subagents");
  if (profileName) direct.add("report");
  if (!cronId && !profileName && config.subagents.enabled) for (const name of ["objectives", ...orchestratorLifecycleTools]) direct.add(name);
  const rows = catalog.tools.toSorted((a, b) => a.name.localeCompare(b.name)).map(({ name: tool, pluginId, mcpServer }) => {
    const source = mcpServer ? `mcp:${mcpServer}` : pluginId;
    const lifecycleDenied = orchestratorLifecycleTools.has(tool) && (!config.subagents.enabled ||
      (profileName !== undefined && (profileName !== "orchestrator" || tool === orchestratorTools.resolve)) ||
      (!values.handle && !values.person && !profileName && tool === orchestratorTools.spawn));
    const leaf = effective.allowed.has(tool) && leafDenied?.has(tool) === true;
    const access: Access = !allows(tool) || lifecycleDenied ? "denied"
      : effective.guarded.has(tool) ? "guarded" : runner === "pi" && mode === "only" && !direct.has(tool) ? "codemode" : "direct";
    const policy = effective.policyName ?? "full";
    const reason = lifecycleDenied ? "outside lane tool scope" : leaf ? "leaf worker (subagents.allowWorkerSpawns)"
      : access === "denied" ? `outside ${policy} or inherited ceiling`
      : access === "guarded" ? "pre-tool guard" : policy;
    return { tool, source, access, reason };
  });
  const warnings: string[] = [];
  if (!catalog.complete) warnings.push("Offline core-only catalog; plugin/MCP tools may register at service start.");
  const reach = hostReachTools(effective.allowed);
  if (!effective.isOwner && reach.length) warnings.push(`Non-owner policy grants host-level tools: ${reach.join(", ")}`);
  if (json) printJson({ policy: effective.policyName ?? "full", catalog: catalog.source, warnings, tools: rows });
  else {
    for (const warning of warnings) console.warn(warning);
    console.table(rows);
  }
}
