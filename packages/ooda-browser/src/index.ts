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
    const unsubscribe: Array<() => void> = [];
    const reapTabs = (sessionId: string) => {
      void manager.closeSessionAllProfiles(sessionId).catch((error) => {
        host.logger.warn("Could not close browser tabs for ended session", { sessionId, error });
      });
    };
    registerService({
      id: "ooda-browser",
      async start() {
        unsubscribe.push(host.children.onEvent((ev) => {
          if (ev.type === "ended") reapTabs(ev.child.childSessionId);
        }));
        const stopEphemeral = host.onEphemeralSessionEnded?.((ev) => reapTabs(ev.sessionId));
        if (stopEphemeral) unsubscribe.push(stopEphemeral);
      },
      async stop() {
        for (const stop of unsubscribe.splice(0)) stop();
        await manager.dispose();
      },
    });
    registerTool(createBrowserTool(manager));
  },
});
