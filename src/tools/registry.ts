import type { OodaTool, ToolCallContext, ToolExecutionResult, ToolResultTransform } from "@unblocklabs/ooda-sdk";
import { Check } from "typebox/value";
import { matchesPrincipalList } from "../config.ts";
import type { OodaConfig } from "../types.ts";
import { toolFailure as failure } from "./params.ts";

type RegisteredTool = OodaTool & { scopedJobId?: string };

function matchesJobScope(tool: RegisteredTool, jobId?: string): boolean {
  return !tool.scopedJobId || tool.scopedJobId === jobId;
}

export class ToolRegistry {
  private readonly tools = new Map<string, RegisteredTool>();
  private readonly jobRuns = new Map<string, string>();
  private readonly resultTransforms = new Set<ToolResultTransform>();
  private readonly cfg: OodaConfig;

  constructor(cfg: OodaConfig) {
    this.cfg = cfg;
  }

  register(tool: RegisteredTool): void {
    if (!/^[A-Za-z0-9_-]{1,64}$/.test(tool.name)) throw new Error(`Invalid tool name: ${tool.name}`);
    if (this.tools.has(tool.name)) throw new Error(`Tool already registered: ${tool.name}`);
    this.tools.set(tool.name, tool);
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

  available(principal: ToolCallContext["principal"], jobId?: string): string[] {
    if (matchesPrincipalList(this.cfg.permissions.deny, principal)) return [];
    return [...this.tools.values()].filter((tool) => matchesJobScope(tool, jobId)).map((tool) => tool.name);
  }

  scopeRun(runId: string, jobId: string): () => void {
    this.jobRuns.set(runId, jobId);
    return () => this.jobRuns.delete(runId);
  }

  async execute(name: string, params: Record<string, unknown>, ctx: ToolCallContext): Promise<ToolExecutionResult> {
    const tool = this.tools.get(name);
    if (!tool) return failure(`Unknown tool: ${name}`);
    if (matchesPrincipalList(this.cfg.permissions.deny, ctx.principal) || !matchesJobScope(tool, this.jobRuns.get(ctx.runId))) {
      return failure(`Tool not available: ${name}`);
    }
    try {
      if (!Check(tool.parameters, params)) return failure(`Invalid arguments for ${name}`);
      let result = await tool.execute(params, ctx);
      for (const transform of this.resultTransforms) {
        try {
          const isError = result.isError;
          result = await transform({ toolName: name, params, result, ctx });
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
}
