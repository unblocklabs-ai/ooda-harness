import { isRecord, type AgentCapability } from "@unblocklabs/ooda-sdk";
import type { OodaConfig } from "../types.ts";

const isText = (value: unknown): value is string => typeof value === "string" && !!value.trim();
const isTextList = (value: unknown) => Array.isArray(value) && value.every(isText);

/** Everything but `id`: the shape shared by manifest declarations and runtime registrations. */
export function isCapabilityDeclaration(value: unknown): value is Omit<AgentCapability, "id"> {
  return isRecord(value) && isText(value.summary) && (value.title === undefined || isText(value.title)) &&
    (value.tools === undefined || isTextList(value.tools)) && (value.skills === undefined || isTextList(value.skills));
}

type Entry = { pluginId: string; id: string; capability: AgentCapability };

/** What each plugin says the agent can do, rendered as `<capabilities>` in the static system prompt. */
export class AgentCapabilities {
  /** Insertion order is the render order; replacing an entry keeps its place. */
  private readonly entries = new Map<string, Entry>();

  /** Registers or replaces `(pluginId, id)`. The disposer never removes a later replacement. */
  register(pluginId: string, capability: AgentCapability): () => void {
    const id = capability.id ?? pluginId;
    if (!isText(id) || !isCapabilityDeclaration(capability)) throw new Error(`Invalid agent capability from plugin "${pluginId}"`);
    const key = JSON.stringify([pluginId, id]);
    const entry: Entry = { pluginId, id, capability: structuredClone(capability) };
    this.entries.set(key, entry);
    return () => { if (this.entries.get(key) === entry) this.entries.delete(key); };
  }

  has(pluginId: string, id = pluginId): boolean {
    return this.entries.has(JSON.stringify([pluginId, id]));
  }

  clear(): void {
    this.entries.clear();
  }

  /**
   * The section for a caller allowed `allowedTools`, or undefined when nothing applies. `plugins[].capability: false` hides
   * all of a plugin's capabilities; a string replaces only the summary of its default one (`id` = plugin id).
   */
  render(cfg: OodaConfig, allowedTools: ReadonlySet<string>, pluginToolsFor: (pluginId: string) => readonly string[]): string | undefined {
    if (cfg.prompt.capabilities === false) return undefined;
    const hasCodemode = cfg.runtime.codemode.mode !== "off";
    const hasSkillsRead = allowedTools.has("skills_read");
    const lines: string[] = [];
    for (const { pluginId, id, capability } of this.entries.values()) {
      const override = cfg.plugins.find((plugin) => plugin.id === pluginId)?.capability;
      if (override === false) continue;
      const backing = capability.tools?.length ? capability.tools : pluginToolsFor(pluginId);
      if (backing.length && !backing.some((name) => allowedTools.has(name))) continue;
      const summary = override !== undefined && id === pluginId ? override : capability.summary;
      const skills = hasSkillsRead && capability.skills?.length ? ` Skills: ${capability.skills.join(", ")}.` : "";
      lines.push(`- ${capability.title ?? id} (\`${id}\`): ${summary}${skills}`);
    }
    if (!lines.length) return undefined;
    const hints = [
      hasCodemode && "specialized tools may be called via codemode (use describeTool/searchTools)",
      hasSkillsRead && "bundled skills can be loaded with skills_read",
    ].filter(Boolean);
    const intro = hints.length
      ? `Available capabilities in this environment (${hints.join("; ")}):`
      : "Available capabilities in this environment:";
    return ["<capabilities>", intro, ...lines, "</capabilities>"].join("\n");
  }
}
