import { readFileSync } from "node:fs";
import { defineOodaPlugin, errorMessage, type OodaPluginManifest } from "@unblocklabs/ooda-sdk";
import { resolveMacosConfig, vncActive } from "./config.ts";
import { DesktopLease } from "./desktop-lease.ts";
import { PeekabooDriver, SessionFrameRegistry } from "./driver.ts";
import { MacosExecRuntime, createMacosExecTool } from "./exec.ts";
import { createMacosLiveTool } from "./live.ts";
import { createMacosTools } from "./tools.ts";

export { resolveLiveConfig, resolveMacosConfig, resolveVncConfig } from "./config.ts";
export type { LiveProvider, LiveThinkingLevel, MacosConfig, MacosLiveConfig, MacosVncConfig } from "./config.ts";
export { inspectDesktop } from "./desktop.ts";
export { DesktopLease } from "./desktop-lease.ts";
export {
  FrameStore,
  PeekabooDriver,
  PeekabooError,
  SessionFrameRegistry,
  imageDimensions,
  parseSecureInputIoreg,
  parseUiReadout,
} from "./driver.ts";
export type {
  CaptureFrame,
  CapturedScreen,
  DisplayInfo,
  MacDriver,
  SecureInputInfo,
  Transport,
  UiElement,
  UiReadout,
  WindowFocusOptions,
} from "./driver.ts";
export { diffUiReadout, resolveUiElement } from "./shared.ts";
export type { UiDiffReadout, UiDiffUpdate, UiElementTarget } from "./shared.ts";
export { AdaptiveFramePump } from "./live-capture.ts";
export type { AdaptiveFramePumpOptions, AdaptivePumpStats, LiveFrameEvent } from "./live-capture.ts";
export { createMacosLiveTool, resolveLiveEndpoint, runLivePilot } from "./live.ts";
export type { LiveActionReceipt, LivePilotRequest, LivePilotResult } from "./live.ts";
export { NativeMacHelper } from "./native-helper.ts";
export type { NativeHelperCapabilities, NativeHelperOptions } from "./native-helper.ts";
export { VncClient } from "./vnc.ts";
export type { VncClientOptions } from "./vnc.ts";
export { MacosExecRuntime, createMacosExecTool } from "./exec.ts";
export { createMacosTools } from "./tools.ts";

export default defineOodaPlugin({
  manifest: JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8")) as OodaPluginManifest,
  register({ host, registerTool, registerService, registerAgentCapability }) {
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
        driver.warmUp();
      },
      async stop() {
        // Always drop the Screen Sharing session; it reconnects lazily if the service starts again.
        const disposeTransport = Promise.resolve().then(() => driver.dispose?.()).catch((err: unknown) => {
          host.logger.warn(`ooda-macos: Screen Sharing dispose failed: ${errorMessage(err)}`);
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

    const deps = { driver, config, getFrames, getLease };
    const allStructuredTools = createMacosTools(deps);
    const execTool = createMacosExecTool(deps, execRuntime);
    const structuredTools = config.toolMode === "exec"
      ? allStructuredTools.filter((tool) => tool.name === "macos_desktop")
      : allStructuredTools;
    const tools = [...structuredTools, ...(config.toolMode !== "tools" ? [execTool] : []),
      ...(config.live.enabled ? [createMacosLiveTool(deps)] : [])];
    for (const tool of tools) registerTool(tool);
    registerAgentCapability?.({
      title: "macOS Desktop",
      summary: ["See and control this Mac's desktop and native apps.",
        config.live.enabled && "`macos_live` hands a whole GUI goal to an autonomous vision-driven pilot.",
        config.toolMode !== "tools" && "`macos_exec` runs deterministic scripted UI automation (launch, click, type, menus, dialogs, UI tree reads, screenshots) in one call.",
        config.toolMode !== "exec" && "`macos_app`, `macos_screen`, `macos_act` and `macos_read_ui` do single steps: app focus/launch/quit, screenshots, input, and UI tree reads.",
        "`macos_desktop` is a read-only look at open apps, displays, dialogs and prompts, with an optional screenshot.",
        vncActive(config) && "Localhost Screen Sharing can reach protected prompts.",
      ].filter(Boolean).join(" "),
      tools: tools.map(({ name }) => name),
    });
  },
});
