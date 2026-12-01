import type { ExtensionFactory } from "@earendil-works/pi-coding-agent";
import type {
  HarnessTool,
  ToolCallContext,
  ToolExecutionResult,
} from "../types.ts";

export class ToolRegistry {
  private readonly tools = new Map<string, HarnessTool>();

  register(tool: HarnessTool): void {
    this.tools.set(tool.name, tool);
  }

  registerMany(tools: HarnessTool[]): void {
    for (const tool of tools) {
      this.register(tool);
    }
  }

  unregister(name: string): void {
    this.tools.delete(name);
  }

  get(name: string): HarnessTool | undefined {
    return this.tools.get(name);
  }

  list(): HarnessTool[] {
    return Array.from(this.tools.values());
  }

  names(): string[] {
    return Array.from(this.tools.keys());
  }

  async execute(
    name: string,
    params: Record<string, unknown>,
    ctx: ToolCallContext,
  ): Promise<ToolExecutionResult> {
    const tool = this.tools.get(name);
    if (!tool) {
      return {
        content: [{ type: "text", text: `Unknown tool: ${name}` }],
        isError: true,
      };
    }
    try {
      return await tool.execute(params, ctx);
    } catch (err) {
      const msg = err instanceof Error ? err.stack || err.message : String(err);
      return {
        content: [{ type: "text", text: `Tool "${name}" failed: ${msg}` }],
        isError: true,
      };
    }
  }

  /**
   * Build a Pi ExtensionFactory that registers every HarnessTool into a Pi AgentSession,
   * bound to the active turn's ToolCallContext provider.
   */
  createPiExtension(getContext: () => ToolCallContext): ExtensionFactory {
    const registry = this;
    return (pi) => {
      for (const tool of registry.list()) {
        pi.registerTool({
          name: tool.name,
          label: tool.label,
          description: tool.description,
          parameters: tool.parameters,
          async execute(_toolCallId, params, signal) {
            const baseCtx = getContext();
            const res = await registry.execute(
              tool.name,
              (params ?? {}) as Record<string, unknown>,
              { ...baseCtx, signal },
            );
            return {
              content: res.content,
              details: res.details ?? {},
            };
          },
        });
      }
    };
  }
}
