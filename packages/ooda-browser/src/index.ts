import { defineOodaPlugin, SDK_API_VERSION } from "@unblocklabs/ooda-sdk";
import { BrowserManager } from "./manager.ts";
import { createBrowserTool } from "./tool.ts";

export { installLinuxDesktopLauncher } from "./manager.ts";

export default defineOodaPlugin({
  manifest: { id: "ooda-browser", name: "OODA Browser", version: "0.1.0", sdkApiVersion: SDK_API_VERSION, entry: "./dist/index.js" },
  register({ host, registerTool, registerService }) {
    const manager = new BrowserManager(host.pluginConfig, host.transcripts.dbPath);
    registerService({ id: "ooda-browser", async start() {}, stop: () => manager.dispose() });
    registerTool(createBrowserTool(manager));
  },
});
