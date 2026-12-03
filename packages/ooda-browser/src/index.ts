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
    registerService({ id: "ooda-browser", async start() {}, stop: () => manager.dispose() });
    registerTool(createBrowserTool(manager));
  },
});
