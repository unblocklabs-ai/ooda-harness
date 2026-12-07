import type { OodaTool, Principal, ToolCallContext, ToolExecutionResult, ToolGuard, ToolResultTransform } from "@unblocklabs/ooda-sdk";
import { Check } from "typebox/value";
import { matchesPrincipalList } from "../config.ts";
import type { OodaConfig } from "../types.ts";
import { toolFailure as failure } from "./params.ts";

type RegisteredTool = OodaTool & { scopedJobId?: string };
export type ToolCatalogEntry = { name: string; pluginId: string; mcpServer?: string; scopedJobId?: string };
export type RunToolGrant = {
  allowed: Set<string>;
  guarded: Set<string>;
  policyName?: string;
  isOwner: boolean;
  allowUnenforcedRunners?: boolean;
};
type RunPolicy = { grant: RunToolGrant; principal?: Principal; userPrompt?: string };

function matchesJobScope(tool: RegisteredTool, jobId?: string): boolean {
  return !tool.scopedJobId || tool.scopedJobId === jobId;
}

export class ToolRegistry {
  private readonly tools = new Map<string, RegisteredTool>();
  private readonly jobRuns = new Map<string, string>();
  private readonly runPolicies = new Map<string, RunPolicy>();
  private readonly provenance = new Map<string, Omit<ToolCatalogEntry, "name" | "scopedJobId">>();
  private readonly resultTransforms = new Set<ToolResultTransform>();
  private readonly guards = new Set<ToolGuard>();
  private readonly cfg: OodaConfig;

  constructor(cfg: OodaConfig) {
    this.cfg = cfg;
  }

  register(tool: RegisteredTool, source: Omit<ToolCatalogEntry, "name" | "scopedJobId"> = { pluginId: "core" }): void {
    if (!/^[A-Za-z0-9_-]{1,64}$/.test(tool.name)) throw new Error(`Invalid tool name: ${tool.name}`);
    if (this.tools.has(tool.name)) throw new Error(`Tool already registered: ${tool.name}`);
    this.tools.set(tool.name, tool);
    this.provenance.set(tool.name, { ...source });
  }

  registerMany(tools: OodaTool[]): void {
    for (const tool of tools) this.register(tool);
  }

  registerResultTransform(transform: ToolResultTransform): () => void {
    this.resultTransforms.add(transform);
    return () => {
      this.resultTransforms.delete(transform);
    };
  }

  list(allowedNames?: string[]): OodaTool[] {
    return [...this.tools.values()].filter((tool) => !allowedNames || allowedNames.includes(tool.name));
  }

  catalog(): ToolCatalogEntry[] {
    return [...this.tools.values()].map(({ name, scopedJobId }) => ({
      name, ...this.provenance.get(name)!, ...(scopedJobId && { scopedJobId }),
    }));
  }

  source(name: string): string {
    const source = this.provenance.get(name);
    return source?.mcpServer ? `mcp:${source.mcpServer}` : source?.pluginId ?? "core";
  }

  runAllows(runId: string, name: string): boolean {
    return this.runPolicies.get(runId)?.grant.allowed.has(name) ?? true;
  }

  available(principal: ToolCallContext["principal"], jobId?: string): string[] {
    if (matchesPrincipalList(this.cfg.permissions.deny, principal)) return [];
    return [...this.tools.values()].filter((tool) => matchesJobScope(tool, jobId)).map((tool) => tool.name);
  }

  scopeRun(runId: string, jobId: string): () => void {
    this.jobRuns.set(runId, jobId);
    return () => this.jobRuns.delete(runId);
  }

  scopeRunPolicy(runId: string, grant: RunToolGrant, principal?: Principal, userPrompt?: string): () => void {
    this.runPolicies.set(runId, { grant, principal, userPrompt });
    return () => this.runPolicies.delete(runId);
  }

  updateRunPolicy(runId: string, grant: RunToolGrant, principal?: Principal): void {
    const prior = this.runPolicies.get(runId);
    if (prior) this.runPolicies.set(runId, { ...prior, grant, principal: principal ?? prior.principal });
  }

  registerToolGuard(guard: ToolGuard): () => void {
    this.guards.add(guard);
    return () => this.guards.delete(guard);
  }

  async execute(name: string, params: Record<string, unknown>, ctx: ToolCallContext): Promise<ToolExecutionResult> {
    const tool = this.tools.get(name);
    if (!tool) return failure(`Unknown tool: ${name}`);
    let policy = this.runPolicies.get(ctx.runId);
    const available = (scope: RunPolicy | undefined) =>
      !matchesPrincipalList(this.cfg.permissions.deny, scope?.principal ?? ctx.principal) &&
      matchesJobScope(tool, this.jobRuns.get(ctx.runId)) && (!scope || scope.grant.allowed.has(name));
    if (!available(policy)) {
      return failure(`Tool not available: ${name}`);
    }
    try {
      if (!Check(tool.parameters, params)) return failure(`Invalid arguments for ${name}`);
      const args = policy?.grant.guarded.has(name) && this.guards.size ? structuredClone(params) : params;
      // A reload can land while a remote guard is pending. Repeat under the
      // new grant, including any newly required guards, before dispatch.
      while (policy?.grant.guarded.has(name)) {
        const { grant, principal, userPrompt } = policy;
        const decision = await this.checkToolGuards(name, args, principal ? { ...ctx, principal } : ctx, grant, userPrompt);
        if (decision) return failure(decision);
        const current = this.runPolicies.get(ctx.runId);
        if (!current || !available(current)) return failure(`Tool not available: ${name}`);
        if (policy === current) break;
        policy = current;
      }
      const call = policy?.principal ? { ...ctx, principal: { ...policy.principal, groups: policy.principal.groups?.slice() } } : ctx;
      if (policy) call.signal?.throwIfAborted();
      let result = await tool.execute(args, call);
      for (const transform of this.resultTransforms) {
        try {
          const isError = result.isError;
          result = await transform({ toolName: name, params: args, result, ctx: call });
          if (isError && !result.isError) result = { ...result, isError: true };
        } catch (err) {
          console.warn(`[tool result transform] ${name}:`, err);
        }
      }
      return result;
    } catch (err) {
      return failure(`Tool "${name}" failed: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  async checkToolGuards(name: string, params: Record<string, unknown>, ctx: ToolCallContext, grant: RunToolGrant, userPrompt?: string): Promise<string | undefined> {
    if (!grant.guarded.has(name)) return;
    if (!this.guards.size) return `Tool "${name}" is guarded by policy, but no tool guard is registered`;
    for (const guard of this.guards) {
      ctx.signal?.throwIfAborted();
      const decision = await guard({ toolName: name, pluginId: this.provenance.get(name)?.pluginId ?? "core",
        params: structuredClone(params), ctx: { ...ctx, principal: { ...ctx.principal, groups: ctx.principal.groups?.slice() } },
        policyName: grant.policyName, guarded: true, isOwner: grant.isOwner, userPrompt });
      if (decision?.allow === false) return `Tool "${name}" blocked by guard: ${decision.reason || "action not approved"}`;
    }
  }
}
