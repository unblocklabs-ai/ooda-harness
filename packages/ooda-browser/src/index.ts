import { readFileSync } from "node:fs";
import path from "node:path";
import { defineOodaPlugin } from "@unblocklabs/ooda-sdk";
import { BrowserExecSessionStore, createBrowserExecTool, resolveBrowserExecConfig } from "./exec.ts";
import { createBrowserLiveTool, resolveBrowserLiveConfig } from "./live.ts";
import { BrowserManager } from "./manager.ts";
import { createBrowserTool } from "./tool.ts";

export { installLinuxDesktopLauncher } from "./manager.ts";
export { BrowserExecError, BrowserExecSessionStore, createBrowserExecTool, executeBrowserScript, resolveBrowserExecConfig } from "./exec.ts";
export type { BrowserExecConfig, BrowserScriptRunResult, CapturedBrowserImage, ExecuteBrowserScriptDeps, ExecuteBrowserScriptOptions } from "./exec.ts";
export { createBrowserLiveTool, resolveBrowserLiveConfig, resolveBrowserLiveEndpoint, runBrowserCodeModeMiniHarness } from "./live.ts";
export type { BrowserLiveConfig, BrowserLivePilotOptions, BrowserLivePilotResult, ResolvedBrowserLiveEndpoint } from "./live.ts";

export default defineOodaPlugin({
  manifest: JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8")),
  register({ host, registerTool, registerService, registerAgentCapability }) {
    const manager = new BrowserManager(host.pluginConfig, path.join(host.stateDir, "browser-state.db"));
    const execConfig = resolveBrowserExecConfig(host.pluginConfig);
    const liveConfig = resolveBrowserLiveConfig(host.pluginConfig);
    const execSessions = new BrowserExecSessionStore();
    let pluginLifecycle = new AbortController();
    let unsubscribe: (() => void) | undefined;
    const reapTabs = (sessionId: string) => {
      execSessions.forget(sessionId);
      return manager.endSession(sessionId).catch((error) => {
        host.logger.warn("Could not close browser tabs for ended session", { sessionId, error });
      });
    };
    registerService({
      id: "ooda-browser",
      async start() {
        if (pluginLifecycle.signal.aborted) pluginLifecycle = new AbortController();
        unsubscribe ??= host.onEphemeralSessionEnded
          ? host.onEphemeralSessionEnded((ev) => reapTabs(ev.sessionId))
          : host.children.onEvent((ev) => {
            if (ev.type === "ended") return reapTabs(ev.child.childSessionId);
          });
      },
      async stop() {
        unsubscribe?.();
        unsubscribe = undefined;
        pluginLifecycle.abort(new Error("ooda-browser service stopped"));
        execSessions.clear();
        await manager.dispose();
      },
    });
    const execDeps = {
      manager,
      config: execConfig,
      sessions: execSessions,
      getLifecycleSignal: () => pluginLifecycle.signal,
    };
    const tools = [createBrowserTool(manager), createBrowserExecTool(execDeps),
      ...(liveConfig.enabled ? [createBrowserLiveTool({ ...execDeps, liveConfig })] : [])];
    for (const tool of tools) registerTool(tool);
    registerAgentCapability?.({
      title: "Browser",
      summary: ["Drive a real Chromium browser with persistent profiles, so logins survive across sessions.",
        "`browser_exec` scripts multi-step JavaScript automation (navigate, read, fill, click, screenshot, download) in one call; `browser` does single actions and tab management.",
        liveConfig.enabled && "`browser_live` hands a whole web goal to an autonomous vision-capable pilot.",
      ].filter(Boolean).join(" "),
      tools: tools.map(({ name }) => name),
    });
  },
});
