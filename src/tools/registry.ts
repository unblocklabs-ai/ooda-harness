import type { OodaTool, ToolCallContext, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import { matchesPrincipalList } from "../config.ts";
import type { OodaConfig } from "../types.ts";

function failure(text: string): ToolExecutionResult {
  return { content: [{ type: "text", text }], isError: true };
}

export class ToolRegistry {
  private readonly tools = new Map<string, OodaTool>();
  private readonly jobRuns = new Map<string, string>();
  private readonly cfg: OodaConfig;

  constructor(cfg: OodaConfig) {
    this.cfg = cfg;
  }

  register(tool: OodaTool): void {
    if (this.tools.has(tool.name)) throw new Error(`Tool already registered: ${tool.name}`);
    this.tools.set(tool.name, tool);
  }

  registerMany(tools: OodaTool[]): void {
    for (const tool of tools) this.register(tool);
  }

  list(allowedNames?: string[]): OodaTool[] {
    return [...this.tools.values()].filter((tool) => !allowedNames || allowedNames.includes(tool.name));
  }

  available(principal: ToolCallContext["principal"], jobId?: string): string[] {
    if (matchesPrincipalList(this.cfg.permissions.deny, principal)) return [];
    return this.list().filter((tool) => !tool.scopedJobId || tool.scopedJobId === jobId).map((tool) => tool.name);
  }

  scopeRun(runId: string, jobId: string): () => void {
    this.jobRuns.set(runId, jobId);
    return () => this.jobRuns.delete(runId);
  }

  async execute(name: string, params: Record<string, unknown>, ctx: ToolCallContext): Promise<ToolExecutionResult> {
    const tool = this.tools.get(name);
    if (!tool) return failure(`Unknown tool: ${name}`);
    if (!this.available(ctx.principal, this.jobRuns.get(ctx.runId)).includes(name)) {
      return failure(`Tool not available: ${name}`);
    }
    try {
      return await tool.execute(params, ctx);
    } catch (err) {
      return failure(`Tool "${name}" failed: ${err instanceof Error ? err.message : String(err)}`);
    }
  }
}
