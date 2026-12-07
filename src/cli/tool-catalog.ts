import { createBuiltinTools, ProcessManager } from "../tools/builtins.ts";
import { createEventTools } from "../tools/event-tools.ts";
import { cronToolNames } from "../cron/tools.ts";
import { subagentToolNames } from "../subagents/tools.ts";
import type { ToolCatalogEntry } from "../tools/registry.ts";
import type { OodaConfig } from "../types.ts";
import { optionalIpc } from "./context.ts";
import { CliError } from "./errors.ts";
import { ipcJson } from "./ipc.ts";

/** Offline discovery has no plugin startup or state database side effects. */
function coreCatalog(config: OodaConfig): ToolCatalogEntry[] {
  const eventTools = createEventTools(":memory:");
  try {
    return [
      ...createBuiltinTools(config, new ProcessManager()).map(({ name }) => name),
      ...eventTools.tools.map(({ name }) => name), ...subagentToolNames, ...(config.cron.enabled ? cronToolNames : []),
    ].map((name) => ({ name, pluginId: "core" }));
  } finally { eventTools.close(); }
}

export async function inspectToolCatalog(config: OodaConfig, offline = false) {
  if (!offline && config.api.enabled) {
    try {
      const running = await optionalIpc(ipcJson<{ tools: ToolCatalogEntry[] }>(config.api.socketPath, "GET", "/v1/tools/catalog",
        undefined, { timeoutMs: 1_000 }));
      if (running) return { tools: running.tools, complete: true, source: "daemon" } as const;
    } catch (err) {
      // An older daemon may be running during an upgrade preflight.
      if (!(err instanceof CliError && err.code === "HTTP_404")) throw err;
    }
  }
  return { tools: coreCatalog(config), complete: !config.plugins.some(({ enabled }) => enabled !== false), source: "core" } as const;
}
