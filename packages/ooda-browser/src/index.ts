import { readFileSync } from "node:fs";
import path from "node:path";
import { defineOodaPlugin } from "@unblocklabs/ooda-sdk";
import { BrowserManager } from "./manager.ts";
import { createBrowserTool } from "./tool.ts";

export { installLinuxDesktopLauncher } from "./manager.ts";

export default defineOodaPlugin({
  manifest: JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8")),
  register({ host, registerTool, registerService }) {
    const manager = new BrowserManager(host.pluginConfig, path.join(host.stateDir, "browser-state.db"));
    let unsubscribe: (() => void) | undefined;
    const reapTabs = (sessionId: string) =>
      manager.closeSessionAllProfiles(sessionId).catch((error) => {
        host.logger.warn("Could not close browser tabs for ended session", { sessionId, error });
      });
    registerService({
      id: "ooda-browser",
      async start() {
        unsubscribe ??= host.onEphemeralSessionEnded
          ? host.onEphemeralSessionEnded((ev) => reapTabs(ev.sessionId))
          : host.children.onEvent((ev) => {
            if (ev.type === "ended") return reapTabs(ev.child.childSessionId);
          });
      },
      async stop() {
        unsubscribe?.();
        unsubscribe = undefined;
        await manager.dispose();
      },
    });
    registerTool(createBrowserTool(manager));
  },
});
