import { readFileSync } from "node:fs";
import { defineOodaPlugin, type OodaPluginManifest } from "@unblocklabs/ooda-sdk";
import { resolveMacosConfig } from "./config.ts";
import { DesktopLease } from "./desktop-lease.ts";
import { PeekabooDriver, SessionFrameRegistry } from "./driver.ts";
import { MacosExecRuntime, createMacosExecTool } from "./exec.ts";
import { createMacosTools } from "./tools.ts";

export { resolveMacosConfig, resolveVncConfig } from "./config.ts";
export type { MacosConfig, MacosVncConfig } from "./config.ts";
export { inspectDesktop } from "./desktop.ts";
export { DesktopLease } from "./desktop-lease.ts";
export {
  FrameStore,
  PeekabooDriver,
  PeekabooError,
  SessionFrameRegistry,
  imageDimensions,
  parseUiReadout,
} from "./driver.ts";
export type { CaptureFrame, CapturedScreen, DisplayInfo, MacDriver, Transport, UiElement, UiReadout } from "./driver.ts";
export { VncClient } from "./vnc.ts";
export type { VncClientOptions } from "./vnc.ts";
export { MacosExecRuntime, createMacosExecTool } from "./exec.ts";
export { createMacosTools } from "./tools.ts";

export default defineOodaPlugin({
  manifest: JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8")) as OodaPluginManifest,
  register({ host, registerTool, registerService }) {
    // Injected drivers use the tool factories directly, independent of the host OS.
    if (process.platform !== "darwin") {
      host.logger.info(`ooda-macos requires macOS; skipping desktop tools on ${process.platform}`);
      return;
    }
    const config = resolveMacosConfig(host.pluginConfig);
    const driver = new PeekabooDriver(config);
    const frameRegistry = new SessionFrameRegistry(config.maxFrames);
    const execRuntime = new MacosExecRuntime();

    let unsubscribe: (() => void) | undefined;
    let lease: DesktopLease | undefined;
    let stopping: Promise<void> | undefined;

    registerService({
      id: "ooda-macos",
      async start() {
        while (stopping) await stopping;
        if (lease) return;
        const active = new DesktopLease(config.leaseTimeoutMs);
        const onSessionEnd = (sessionId: string) => {
          execRuntime.clearSession(sessionId);
          frameRegistry.clearSession(sessionId);
          return active.releaseSession(sessionId);
        };
        unsubscribe = host.onEphemeralSessionEnded
          ? host.onEphemeralSessionEnded((ev) => onSessionEnd(ev.sessionId))
          : host.children.onEvent((ev) => {
              if (ev.type === "ended") return onSessionEnd(ev.child.childSessionId);
            });
        lease = active;
      },
      async stop() {
        // Always drop the Screen Sharing session; it reconnects lazily if the service starts again.
        const disposeTransport = Promise.resolve().then(() => driver.dispose?.()).catch((err: unknown) => {
          host.logger.warn(`ooda-macos: Screen Sharing dispose failed: ${err instanceof Error ? err.message : String(err)}`);
        });
        if (!lease) {
          await disposeTransport;
          return stopping;
        }
        const active = lease;
        lease = undefined;
        const detach = unsubscribe;
        unsubscribe = undefined;
        execRuntime.clearAll();
        frameRegistry.clearAll();
        stopping = Promise.resolve().then(() => active.dispose()).finally(() => { stopping = undefined; });
        detach?.();
        await Promise.all([stopping, disposeTransport]);
      },
    });

    const getLease = () => {
      if (!lease) throw new Error("macOS service is not running");
      return lease;
    };
    const getFrames = (sessionId: string) => frameRegistry.forSession(sessionId);

    const allStructuredTools = createMacosTools({ driver, config, getFrames, getLease });
    const execTool = createMacosExecTool({ driver, config, getFrames, getLease }, execRuntime);

    if (config.toolMode === "exec") {
      const desktopTool = allStructuredTools.find((t) => t.name === "macos_desktop");
      if (desktopTool) registerTool(desktopTool);
      registerTool(execTool);
    } else if (config.toolMode === "tools") {
      for (const tool of allStructuredTools) registerTool(tool);
    } else {
      for (const tool of allStructuredTools) registerTool(tool);
      registerTool(execTool);
    }
  },
});
