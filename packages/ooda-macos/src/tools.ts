import { errorMessage, isRecord, textResult, type OodaTool, type ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import { vncActive, type MacosConfig } from "./config.ts";
import { sleep } from "./deadline.ts";
import { assertWindowFrameCurrent, getFrontmostState, inspectDesktop, isProtectedOwner, isWindowFrame, probeFrontmostState } from "./desktop.ts";
import { WindowFrameError } from "./errors.ts";
import {
  PeekabooError,
  num,
  str,
  type CaptureFrame,
  type CapturedScreen,
  type ScrollOptions,
  type Transport,
} from "./driver.ts";
import {
  captureAndRecord,
  checkAppPolicy,
  filterUiReadout,
  formatFrameHeader,
  parseTransport,
  pasteTypesOverVnc,
  pasteWithTransport,
  quitWithIdentity,
  runFileDialog,
  splitKeys,
  viaOpt,
  type MacosToolDeps,
} from "./shared.ts";

/** Appended to tool descriptions when the operator enabled the localhost Screen Sharing transport. */
export const VNC_TOOL_NOTE =
  " Localhost Screen Sharing (VNC) is enabled: protected macOS system/Keychain/SecurityAgent dialogs and floating sheets " +
  "can be observed and operated through it (frames tagged source=vnc; input on those frames is routed over Screen Sharing automatically). " +
  "Input is never sent blindly into a prompt you have not seen: if one appears, the call stops (protected_auth) and returns a source=vnc screenshot of it; " +
  "act on that frameId (or pass via:'vnc') to operate the prompt. Pass via:'peekaboo' to opt out.";

export type MacosToolsDeps = MacosToolDeps;

type FramePoint = { x: number; y: number; frameId: string | undefined };
type NormalizedStep =
  | { kind: "focus_app"; app: string }
  | ({ kind: "click" | "double_click" | "right_click"; button: "left" | "right" | "middle"; count: 1 | 2 | 3 } & FramePoint)
  | ({ kind: "drag"; toX: number; toY: number; durationMs: number | undefined } & FramePoint)
  | { kind: "scroll"; direction: ScrollOptions["direction"]; amount: number; point?: FramePoint }
  | { kind: "key"; keys: string[] }
  | { kind: "type" | "paste"; text: string }
  | { kind: "file_dialog"; path: string; submit: boolean }
  | { kind: "wait"; ms: number };

interface StepReceipt {
  index: number;
  kind: NormalizedStep["kind"];
  ok: boolean;
  detail?: Record<string, unknown>;
  error?: string;
  retrySafe?: boolean;
  mutationDispatched?: boolean;
}

function screenToolResult(
  captured: CapturedScreen,
  protectedAuth: boolean,
  payload: Record<string, unknown>,
  isError = false,
): ToolExecutionResult {
  const header = formatFrameHeader(captured.frame, protectedAuth);
  return {
    ...(isError ? { isError: true } : {}),
    content: [
      { type: "text", text: `${header}\n${JSON.stringify(payload)}` },
      { type: "image", data: captured.bytes.toString("base64"), mimeType: captured.mimeType },
    ],
  };
}

function reqString(value: unknown, field: string): string {
  const s = str(value);
  if (!s) throw new Error(`${field} must be a non-empty string`);
  return s;
}

function reqNumber(value: unknown, field: string): number {
  const n = num(value);
  if (n === undefined) throw new Error(`${field} must be a finite number`);
  return n;
}

function posInt(value: unknown): number | undefined {
  const n = num(value);
  return n !== undefined && n >= 1 ? Math.trunc(n) : undefined;
}

function nonNegInt(value: unknown): number | undefined {
  const n = num(value);
  if (n === undefined || n < 0) return undefined;
  if (n > 0 && n < 1) return undefined;
  return Math.trunc(n);
}

function parseDragEnd(rec: Record<string, unknown>, idx: number): { toX: number; toY: number } {
  const tx = num(rec.toX);
  const ty = num(rec.toY);
  if (tx !== undefined && ty !== undefined) return { toX: tx, toY: ty };
  const val = str(rec.value);
  if (val) {
    const rawParts = val.split(",").map((p) => p.trim());
    if (rawParts.length === 2 && rawParts[0].length > 0 && rawParts[1].length > 0) {
      const a = Number(rawParts[0]);
      const b = Number(rawParts[1]);
      if (Number.isFinite(a) && Number.isFinite(b)) return { toX: a, toY: b };
    }
  }
  throw new Error(`steps[${idx}] drag requires value="toX,toY" (or toX/toY numbers)`);
}

function normalizeSteps(rawSteps: unknown[], config: MacosConfig): NormalizedStep[] {
  // Report step shape errors before validating any payload, as before.
  const records = rawSteps.map((raw, i) => {
    if (!isRecord(raw)) throw new Error(`steps[${i}] must be an object`);
    const kind = str(raw.kind);
    if (!kind) throw new Error(`steps[${i}].kind is required`);
    return { rec: raw, kind };
  });
  return Array.from(records, ({ rec, kind }, i): NormalizedStep => {
    const value = `steps[${i}].value`;
    switch (kind) {
      case "focus_app": {
        const app = reqString(str(rec.value) ?? str(rec.app), value);
        checkAppPolicy(config, app);
        return { kind, app };
      }
      case "click":
      case "double_click":
      case "right_click":
        return {
          kind, x: reqNumber(rec.x, `steps[${i}].x`), y: reqNumber(rec.y, `steps[${i}].y`), frameId: str(rec.frameId),
          button: kind === "right_click" ? "right" : (rec.button === "right" || rec.button === "middle" ? rec.button : "left"),
          count: kind === "double_click" ? 2 : (rec.count === 2 || rec.count === 3 ? rec.count : 1),
        };
      case "drag":
        return {
          kind, x: reqNumber(rec.x ?? rec.fromX, `steps[${i}].x`), y: reqNumber(rec.y ?? rec.fromY, `steps[${i}].y`),
          ...parseDragEnd(rec, i), frameId: str(rec.frameId), durationMs: posInt(rec.n) ?? posInt(rec.durationMs),
        };
      case "scroll": {
        const direction = str(rec.value) ?? str(rec.direction);
        if (direction !== "up" && direction !== "down" && direction !== "left" && direction !== "right") {
          throw new Error(`steps[${i}].value must be up, down, left, or right`);
        }
        // Validate raw presence, but position only when both coordinates are finite.
        if ((rec.x !== undefined) !== (rec.y !== undefined)) {
          throw new Error(`steps[${i}] scroll requires both x and y when positioning`);
        }
        const x = num(rec.x);
        const y = num(rec.y);
        const amount = posInt(rec.n) ?? posInt(rec.amount) ?? config.defaultScrollAmount;
        return { kind, direction, amount, point: x !== undefined && y !== undefined ? { x, y, frameId: str(rec.frameId) } : undefined };
      }
      case "key":
        return { kind, keys: splitKeys(reqString(str(rec.value) ?? str(rec.keys), value)) };
      case "type":
      case "paste": {
        const text = typeof rec.value === "string" ? rec.value : rec.text;
        if (typeof text !== "string") throw new Error(`${value} must be a string`);
        return { kind, text };
      }
      case "file_dialog":
        return { kind, path: reqString(str(rec.value) ?? str(rec.path), value), submit: rec.submit !== false };
      case "wait": {
        const ms = posInt(rec.n) ?? posInt(rec.ms) ?? posInt(rec.durationMs) ?? nonNegInt(rec.n ?? rec.ms ?? rec.durationMs);
        if (ms === undefined) throw new Error(`steps[${i}] wait requires non-negative n/ms`);
        return { kind, ms };
      }
      default:
        throw new Error(`Unsupported step kind "${kind}" at steps[${i}]`);
    }
  });
}

export function createMacosTools(deps: MacosToolsDeps): OodaTool[] {
  const vnc = vncActive(deps.config);
  const vncNote = vnc ? VNC_TOOL_NOTE : "";
  /** Route through Screen Sharing when a protected auth prompt is active and the operator enabled VNC. */
  const protectedVia = (protectedAuth: boolean | undefined, requested?: Transport): Transport | undefined => {
    if (requested && requested !== "auto") return requested;
    return protectedAuth && vnc ? "vnc" : undefined;
  };
  const probeCaptureFront = (signal?: AbortSignal) => probeFrontmostState(deps.driver, deps.config, signal);

  const desktopTool: OodaTool = {
    name: "macos_desktop",
    label: "macOS Desktop",
    description:
      "Read-only snapshot of everything currently open on the macOS desktop: total unique apps, total app instances, duplicate/multi-instance apps with exact PIDs, connected displays, frontmost app, active frontmost dialog, OS-level popups/alerts, and protected auth prompts." +
      vncNote,
    parameters: {
      type: "object",
      properties: {
        screenshot: { type: "boolean", description: "Also attach a full-screen screenshot (default false)." },
        screenIndex: { type: "number", description: "Display index when screenshot is true (defaults to primary display)." },
      },
    },
    async execute(params, ctx) {
      const snapshot = await inspectDesktop(deps.driver, deps.config, ctx.signal);
      if (params.screenshot === true) {
        const frames = deps.getFrames(ctx.sessionId);
        const { captured, protectedAuth } = await captureAndRecord(
          deps.driver,
          deps.config,
          frames,
          { mode: "screen", screenIndex: nonNegInt(params.screenIndex), ...viaOpt(protectedVia(snapshot.protectedAuth)) },
          ctx.signal,
        );
        return screenToolResult(captured, snapshot.protectedAuth || protectedAuth, { ...snapshot, frame: captured.frame });
      }
      return textResult(JSON.stringify(snapshot));
    },
  };

  const appTool: OodaTool = {
    name: "macos_app",
    label: "macOS App",
    description:
      "Focus, launch, or quit a macOS application. Use pid (from macos_desktop) with action='quit' to cleanly close duplicate app instances without affecting other instances. Focus and launch return a post-action screenshot by default.",
    parameters: {
      type: "object",
      required: ["action"],
      properties: {
        action: { type: "string", enum: ["focus", "launch", "quit"] },
        app: { type: "string", description: "Application name or bundle ID (e.g., 'Microsoft Excel', 'Finder')." },
        pid: { type: "number", description: "Exact process ID (for action='quit' to kill one specific instance)." },
        force: { type: "boolean", description: "Force quit without saving (for action='quit')." },
        openPaths: { type: "array", items: { type: "string" }, description: "Files or URLs to open on launch." },
        newInstance: { type: "boolean", description: "Launch a new distinct instance (for action='launch')." },
        screenshot: { type: "boolean", description: "Return a post-action screenshot (default true for focus/launch, false for quit)." },
      },
    },
    async execute(params, ctx) {
      const action = reqString(params.action, "action");
      const app = str(params.app);
      const pid = posInt(params.pid);
      checkAppPolicy(deps.config, app);
      const frames = deps.getFrames(ctx.sessionId);

      return deps.getLease().withLease(
        ctx.sessionId,
        { reason: `macos_app:${action}:${app ?? pid ?? ""}`, timeoutMs: deps.config.leaseTimeoutMs, signal: ctx.signal },
        async (_handle, leaseSignal) => {
          if (action === "quit") {
            const res = await quitWithIdentity(
              deps.driver,
              deps.config,
              { app, pid, force: params.force === true },
              leaseSignal,
            );
            if (params.screenshot === true) {
              if (deps.config.postActionSettleMs > 0) await sleep(deps.config.postActionSettleMs, leaseSignal);
              try {
                const { captured, protectedAuth } = await captureAndRecord(
                  deps.driver,
                  deps.config,
                  frames,
                  { mode: deps.config.defaultCaptureMode },
                  leaseSignal,
                );
                return screenToolResult(captured, protectedAuth, { ok: true, action, app, pid, result: res, frame: captured.frame });
              } catch (capErr) {
                return textResult(JSON.stringify({ ok: true, action, app, pid, result: res, screenshotError: errorMessage(capErr) }));
              }
            }
            return textResult(JSON.stringify({ ok: true, action, app, pid, result: res }));
          }

          if (action !== "focus" && action !== "launch") {
            throw new Error(`Unsupported macos_app action: ${action}`);
          }
          const targetApp = reqString(app, "app");

          const preFront = await getFrontmostState(deps.driver, deps.config, leaseSignal);
          // With Screen Sharing enabled, a protected prompt no longer blocks: observe it over VNC instead.
          let captureVia = protectedVia(preFront?.protectedAuth);
          if (preFront?.protectedAuth && !captureVia) {
            const { captured } = await captureAndRecord(
              deps.driver,
              deps.config,
              frames,
              { mode: deps.config.defaultCaptureMode, observedFrontmost: preFront },
              leaseSignal,
            );
            return screenToolResult(captured, true, {
              ok: false,
              stopReason: "protected_auth",
              frontmost: preFront,
              message: `Protected macOS auth/permission prompt (${preFront.app}) is active.`,
              frame: captured.frame,
            }, true);
          }

          const openPaths = Array.isArray(params.openPaths)
            ? params.openPaths.filter((v): v is string => typeof v === "string" && v.length > 0)
            : undefined;
          const res = action === "launch"
            ? await deps.driver.appLaunch({ app: targetApp, openPaths, newInstance: params.newInstance === true }, leaseSignal)
            : await deps.driver.appFocus(targetApp, leaseSignal);

          if (deps.config.postActionSettleMs > 0) {
            await sleep(deps.config.postActionSettleMs, leaseSignal);
          }

          if (params.screenshot === false) {
            const postFront = await getFrontmostState(deps.driver, deps.config, leaseSignal);
            return textResult(JSON.stringify({ ok: true, action, app: targetApp, frontmost: postFront, result: res }));
          }

          try {
            // A focus/launch can change the active app. Only reuse observations made after it.
            const observedFrontmost = vnc && !captureVia && deps.config.vnc.mode === "fallback" && deps.config.defaultCaptureMode === "frontmost"
              ? await probeCaptureFront(leaseSignal) : undefined;
            captureVia ??= protectedVia(observedFrontmost?.protectedAuth);
            const { captured, protectedAuth } = await captureAndRecord(
              deps.driver,
              deps.config,
              frames,
              { mode: deps.config.defaultCaptureMode, observedFrontmost, ...viaOpt(captureVia) },
              leaseSignal,
            );
            return screenToolResult(captured, protectedAuth || Boolean(captureVia), {
              ok: true,
              action,
              app: targetApp,
              ...(captureVia ? { transport: captureVia, protectedAuthPrompt: (observedFrontmost ?? preFront)?.app } : {}),
              frame: captured.frame,
            });
          } catch (capErr) {
            return textResult(JSON.stringify({ ok: true, action, app: targetApp, result: res, screenshotError: errorMessage(capErr) }));
          }
        },
      );
    },
  };

  const screenTool: OodaTool = {
    name: "macos_screen",
    label: "macOS Screen",
    description:
      "Capture a screenshot of the frontmost window, a specific app/window, a full display, or a global pixel region. Returns the image pixels along with a frameId and exact pixel dimensions.",
    parameters: {
      type: "object",
      properties: {
        mode: { type: "string", enum: ["frontmost", "window", "screen"], description: "Capture mode (defaults to plugin defaultCaptureMode)." },
        app: { type: "string", description: "Target application name (implies mode='window' unless mode is set)." },
        pid: { type: "number", description: "Target process ID (implies mode='window')." },
        windowId: { type: "number", description: "Exact CoreGraphics window ID (implies mode='window')." },
        screenIndex: { type: "number", description: "Display index for mode='screen' (defaults to primary display)." },
        savePath: { type: "string", description: "Optional workspace-relative path to save a copy of the screenshot." },
        via: {
          type: "string",
          enum: ["auto", "peekaboo", "vnc"],
          description: "Capture transport (default auto). 'vnc' uses localhost Screen Sharing when enabled in config.",
        },
      },
    },
    async execute(params, ctx) {
      const requestedVia = parseTransport(params.via);
      const mode = params.mode === "frontmost" || params.mode === "window" || params.mode === "screen"
        ? params.mode
        : undefined;
      const app = str(params.app);
      const pid = posInt(params.pid);
      const windowId = posInt(params.windowId);
      const screenIndex = nonNegInt(params.screenIndex);
      const savePath = str(params.savePath);
      const frames = deps.getFrames(ctx.sessionId);
      let via = protectedVia(false, requestedVia);
      // Screen Sharing frames carry no app/bundle, so probe the prompt state whenever VNC may be used (fallback auto
      // routing, mode "always", or explicit via:'vnc') to keep the protectedAuth header accurate.
      const vncMayCapture = vnc && via !== "peekaboo";
      const protectedTarget = vncMayCapture && isProtectedOwner(deps.config.protectedAuthApps, app);
      const observedFrontmost = vncMayCapture && !protectedTarget ? await probeCaptureFront(ctx.signal) : undefined;
      const protectedPrompt = protectedTarget || Boolean(observedFrontmost?.protectedAuth);
      via ??= protectedVia(protectedPrompt);

      const { captured, protectedAuth, savedPath } = await captureAndRecord(
        deps.driver,
        deps.config,
        frames,
        { mode, app, pid, windowId, screenIndex, savePath, workspace: ctx.workspace, observedFrontmost, ...viaOpt(via) },
        ctx.signal,
      );
      return screenToolResult(captured, protectedAuth || protectedPrompt, {
        ok: true,
        frame: captured.frame,
        ...(savedPath ? { savedPath } : {}),
      });
    },
  };

  const actTool: OodaTool = {
    name: "macos_act",
    label: "macOS Act",
    description:
      "Execute one GUI action or an ordered batch of deterministic macOS GUI steps under one automatic desktop lock, then return ONE post-action screenshot + state header. " +
      "Batch deterministic steps (focus_app, key, paste, type, file_dialog, wait) in ONE call instead of spending multiple turns. " +
      "All click/double_click/right_click/drag/scroll (x, y) coordinates are exact image pixels from the most recent screenshot (or explicit frameId). " +
      "Use kind='paste' for bulk text/TSV/formulas and kind='file_dialog' for Save/Open sheets." +
      vncNote,
    parameters: {
      type: "object",
      required: ["steps"],
      properties: {
        steps: {
          type: "array",
          minItems: 1,
          description: "Ordered GUI steps. Keep only fields needed for each kind.",
          items: {
            type: "object",
            required: ["kind"],
            properties: {
              kind: {
                type: "string",
                enum: ["focus_app", "click", "double_click", "right_click", "drag", "scroll", "key", "type", "paste", "file_dialog", "wait"],
              },
              value: {
                type: "string",
                description:
                  "Payload for kind: app name (focus_app), chord(s) like 'cmd+n' or 'ctrl+shift+4' (key), literal text (type/paste), full path (file_dialog), 'up'|'down'|'left'|'right' (scroll), or 'toX,toY' (drag).",
              },
              x: { type: "number", description: "Image pixel X (for click/double_click/right_click/drag start/optional scroll)." },
              y: { type: "number", description: "Image pixel Y (for click/double_click/right_click/drag start/optional scroll)." },
              n: { type: "number", description: "Milliseconds for wait, or wheel ticks for scroll." },
              frameId: { type: "string", description: "Optional frameId for coordinate steps (defaults to latest frame)." },
            },
          },
        },
        screenshot: { type: "boolean", description: "Return a post-action screenshot (default true)." },
        settleMs: { type: "number", description: "Optional post-action settle delay override in ms (0 = skip)." },
        via: {
          type: "string",
          enum: ["auto", "peekaboo", "vnc"],
          description: "Input/capture transport for every step (default auto). 'vnc' uses localhost Screen Sharing when enabled in config.",
        },
      },
    },
    async execute(params, ctx) {
      if (!Array.isArray(params.steps) || params.steps.length === 0) {
        throw new Error("steps must be a non-empty array");
      }
      const requestedVia = parseTransport(params.via);
      const steps = normalizeSteps(params.steps, deps.config);
      const frames = deps.getFrames(ctx.sessionId);

      return deps.getLease().withLease(
        ctx.sessionId,
        { reason: `macos_act:${steps.length}`, timeoutMs: deps.config.leaseTimeoutMs, signal: ctx.signal },
        async (_handle, leaseSignal) => {
          const receipts: StepReceipt[] = [];
          let stopReason: string | undefined;
          let stopMessage: string | undefined;
          let stoppedAt: number | undefined;
          let switchedAppInBatch = false;
          const explicitVnc = requestedVia === "vnc";
          // Explicit transport wins; otherwise acting on a source=vnc frame switches input to Screen Sharing.
          let via: Transport | undefined = requestedVia && requestedVia !== "auto" ? requestedVia : undefined;
          /** Transport for the post-action screenshot when it must differ from the input transport. */
          let captureVia: Transport | undefined;
          let protectedSeen = false;
          /** Latest frontmost probe saw a protected auth prompt. */
          let promptActive = false;
          /** The current prompt was already frontmost when this batch started (so the model may have seen it). */
          let promptSinceStart = false;
          /** A step in this batch acted on a source=vnc frame while the current prompt was up. */
          let promptConfirmed = false;
          const viaDetail = () => (via === "vnc" ? { via } : {});

          /**
           * Gate a step against a protected auth prompt (SecurityAgent & co). Input is only delivered into a prompt the
           * model has actually seen: an explicit via:'vnc' batch, or a step acting on a source=vnc frame of a prompt
           * that was already up when the batch started. Anything else is a blind pre-prompt step: stop BEFORE sending
           * input and return a Screen Sharing screenshot of the prompt instead.
           */
          const gateProtected = (
            front: { protectedAuth: boolean; app?: string } | null | undefined,
            frame: CaptureFrame | undefined,
            stepIndex: number,
            describe: (app: string) => string,
          ): boolean => {
            if (!front?.protectedAuth) {
              promptActive = false;
              promptSinceStart = false;
              promptConfirmed = false;
              return true;
            }
            protectedSeen = true;
            promptActive = true;
            const app = front.app ?? "unknown";
            const stop = (message: string): false => {
              stopReason = "protected_auth";
              stopMessage = message;
              stoppedAt = stepIndex;
              return false;
            };
            if (!vnc || via === "peekaboo") return stop(describe(app));
            if (explicitVnc || promptConfirmed) {
              via = "vnc";
              return true;
            }
            if (promptSinceStart && frame?.source === "vnc") {
              promptConfirmed = true;
              via = "vnc";
              return true;
            }
            captureVia = "vnc";
            return stop(`${describe(app)} No input was sent: the step targeted ${frame ? `${frame.source === "vnc" ? "Screen Sharing" : "non-Screen-Sharing"} frame ${frame.frameId}` : "no frame"} captured before this prompt was observed. ` +
              "Inspect the attached Screen Sharing screenshot, then act on its frameId (or pass via:'vnc') to operate the prompt.");
          };

          const initialFront = await getFrontmostState(deps.driver, deps.config, leaseSignal);
          const frontBeforeStep = (index: number) => index === 0 ? initialFront : getFrontmostState(deps.driver, deps.config, leaseSignal);

          /** Frontmost probe for frame-less input steps (key/type/paste/file_dialog) while Screen Sharing is enabled. */
          const gateInput = async (stepIndex: number): Promise<boolean> => {
            if (!vnc) return true;
            const front = await frontBeforeStep(stepIndex);
            return gateProtected(front, frames.latest(), stepIndex,
              (app) => `Protected macOS auth/permission prompt (${app}) is frontmost before step ${stepIndex}.`);
          };

          promptSinceStart = Boolean(initialFront?.protectedAuth);
          promptActive = promptSinceStart;
          if (initialFront?.protectedAuth && (!vnc || via === "peekaboo")) {
            protectedSeen = true;
            stopReason = "protected_auth";
            stopMessage = `Protected macOS auth/permission prompt (${initialFront.app}) is frontmost.`;
            stoppedAt = 0;
          } else {
            protectedSeen ||= promptSinceStart;
            const ensureFrameTargetValid = async (frame: CaptureFrame, stepIndex: number): Promise<boolean> => {
              const front = await frontBeforeStep(stepIndex);
              if (frame.source === "vnc" && vnc && via !== "peekaboo") via = "vnc";
              if (!gateProtected(front, frame, stepIndex,
                (app) => `Protected macOS auth/permission prompt (${app}) took focus before step ${stepIndex}.`)) {
                return false;
              }
              if (switchedAppInBatch) {
                stopReason = "stale_frame_after_app_switch";
                stopMessage = `Step ${stepIndex} tried to use coordinates from pre-switch frame ${frame.frameId}. Inspect the fresh screenshot first.`;
                stoppedAt = stepIndex;
                return false;
              }
              if (isWindowFrame(frame)) {
                await assertWindowFrameCurrent(deps.driver, frame, front, leaseSignal);
              }
              return true;
            };

            for (const [i, step] of steps.entries()) {
              leaseSignal.throwIfAborted();
              const { kind } = step;
              let detail: Record<string, unknown> | undefined;
              try {
                switch (kind) {
                  case "focus_app": {
                    const { app } = step;
                    await deps.driver.appFocus(app, leaseSignal);
                    switchedAppInBatch = true;
                    const postFront = await getFrontmostState(deps.driver, deps.config, leaseSignal);
                    if (!gateProtected(postFront, frames.latest(), i,
                      (name) => `Protected macOS auth/permission prompt (${name}) appeared after focusing "${app}".`)) break;
                    detail = { app, frontmost: postFront?.app, ...(postFront?.protectedAuth ? { protectedAuth: true } : {}) };
                    break;
                  }
                  case "click":
                  case "double_click":
                  case "right_click": {
                    const { x, y, frameId, button, count } = step;
                    const { frame, globalX, globalY } = frames.resolvePoint(x, y, frameId);
                    if (!(await ensureFrameTargetValid(frame, i))) break;
                    await deps.driver.clickGlobal({ x: globalX, y: globalY, button, count, ...viaOpt(via) }, leaseSignal);
                    detail = { frameId: frame.frameId, imageXY: [x, y], globalXY: [globalX, globalY], button, count, ...viaDetail() };
                    break;
                  }
                  case "drag": {
                    const from = frames.resolvePoint(step.x, step.y, step.frameId);
                    const to = frames.resolvePoint(step.toX, step.toY, from.frame.frameId);
                    if (!(await ensureFrameTargetValid(from.frame, i))) break;
                    await deps.driver.dragGlobal({
                      fromX: from.globalX, fromY: from.globalY, toX: to.globalX, toY: to.globalY,
                      durationMs: step.durationMs, ...viaOpt(via),
                    }, leaseSignal);
                    detail = { frameId: from.frame.frameId, fromGlobal: [from.globalX, from.globalY], toGlobal: [to.globalX, to.globalY], ...viaDetail() };
                    break;
                  }
                  case "scroll": {
                    const { point, direction, amount } = step;
                    const resolved = point && frames.resolvePoint(point.x, point.y, point.frameId);
                    if (!(resolved ? await ensureFrameTargetValid(resolved.frame, i) : await gateInput(i))) break;
                    const { globalX, globalY } = resolved ?? {};
                    const frameId = resolved?.frame.frameId;
                    await deps.driver.scrollGlobal({ direction, amount, x: globalX, y: globalY, ...viaOpt(via) }, leaseSignal);
                    detail = { direction, amount, ...(frameId ? { frameId, globalXY: [globalX, globalY] } : {}), ...viaDetail() };
                    break;
                  }
                  case "key":
                    if (!(await gateInput(i))) break;
                    await deps.driver.pressKeys(step.keys, via ? { via } : undefined, leaseSignal);
                    detail = { keys: step.keys, ...viaDetail() };
                    break;
                  case "type":
                  case "paste":
                  case "file_dialog": {
                    if (!(await gateInput(i))) break;
                    if (kind === "type") {
                      if (via) await deps.driver.typeText(step.text, leaseSignal, { via });
                      else await deps.driver.typeText(step.text, leaseSignal);
                      detail = { chars: step.text.length, ...viaDetail() };
                    } else {
                      const typed = pasteTypesOverVnc(deps.config, via, explicitVnc || promptActive);
                      if (kind === "file_dialog") {
                        const dialog = await runFileDialog(deps.driver, deps.config, step.path, step.submit, leaseSignal, via, typed);
                        detail = { ...dialog, ...viaDetail() };
                      } else {
                        await pasteWithTransport(deps.driver, step.text, via, leaseSignal, typed);
                        detail = { chars: step.text.length, ...viaDetail(), ...(typed ? { typed: true } : {}) };
                      }
                    }
                    break;
                  }
                  case "wait":
                    if (step.ms > 0) await sleep(step.ms, leaseSignal);
                    detail = { ms: step.ms };
                    break;
                }
              } catch (err) {
                const isPb = err instanceof PeekabooError;
                const msg = errorMessage(err);
                stopReason = isPb && err.code ? err.code : "step_error";
                stopMessage = msg;
                stoppedAt = i;
                receipts.push({
                  index: i,
                  kind,
                  ok: false,
                  error: msg,
                  ...(err instanceof WindowFrameError ? { detail: err.detail } : {}),
                  ...(isPb && err.retrySafe !== undefined ? { retrySafe: err.retrySafe } : {}),
                  ...(isPb && err.mutationDispatched !== undefined ? { mutationDispatched: err.mutationDispatched } : {}),
                });
                break;
              }
              receipts.push(detail === undefined
                ? { index: i, kind, ok: false, error: stopMessage }
                : { index: i, kind, ok: true, detail });
              if (detail === undefined) break;
            }
          }

          const completedCount = receipts.filter((r) => r.ok).length;
          const allOk = stopReason === undefined && completedCount === steps.length;
          const summary: Record<string, unknown> = {
            ok: allOk,
            completed: completedCount,
            total: steps.length,
            ...(stoppedAt !== undefined ? { stoppedAt } : {}),
            ...(stopReason ? { stopReason } : {}),
            ...(stopMessage ? { message: stopMessage } : {}),
            ...(via === "vnc" || captureVia === "vnc" ? { transport: "vnc" } : {}),
            steps: receipts,
          };

          if (params.screenshot === false && allOk) {
            return textResult(JSON.stringify(summary));
          }

          const explicitSettle = nonNegInt(params.settleMs);
          const settleMs = explicitSettle !== undefined ? explicitSettle : deps.config.postActionSettleMs;
          try {
            if (settleMs > 0) await sleep(settleMs, leaseSignal);
            // A prompt may have appeared during the batch: observe it over Screen Sharing.
            const observedFrontmost = vnc && !via && !captureVia && deps.config.vnc.mode === "fallback"
              ? await probeCaptureFront(leaseSignal) : undefined;
            if (observedFrontmost?.protectedAuth) {
              protectedSeen = true;
              captureVia = "vnc";
              summary.transport = "vnc";
            }
            const { captured, protectedAuth } = await captureAndRecord(
              deps.driver,
              deps.config,
              frames,
              { mode: deps.config.defaultCaptureMode, observedFrontmost, ...viaOpt(captureVia ?? via) },
              leaseSignal,
            );
            summary.frame = captured.frame;
            return screenToolResult(captured, protectedAuth || protectedSeen || stopReason === "protected_auth", summary, !allOk);
          } catch (capErr) {
            // Preserve step receipts even if the post-action screenshot fails.
            summary.screenshotError = errorMessage(capErr);
            return textResult(JSON.stringify(summary), { isError: !allOk });
          }
        },
      );
    },
  };

  const readUiTool: OodaTool = {
    name: "macos_read_ui",
    label: "macOS Read UI",
    description:
      "Read exact native Accessibility text, labels, values, and focused control from the frontmost window or a targeted app/window. Use this to verify exact numbers, text fields, or dialog labels without OCR misreads.",
    parameters: {
      type: "object",
      properties: {
        app: { type: "string", description: "Optional target application name." },
        pid: { type: "number", description: "Optional target process ID." },
        windowId: { type: "number", description: "Optional CoreGraphics window ID." },
        query: { type: "string", description: "Optional case-insensitive substring filter over role/label/value/identifier." },
        maxElements: { type: "number", description: "Optional element cap (0 = unlimited; defaults to plugin config)." },
      },
    },
    async execute(params, ctx) {
      const readout = await deps.driver.readUi({
        app: str(params.app),
        pid: posInt(params.pid),
        windowId: posInt(params.windowId),
      }, ctx.signal);

      return textResult(JSON.stringify(filterUiReadout(readout, deps.config, {
        query: str(params.query),
        maxElements: nonNegInt(params.maxElements),
      })));
    },
  };

  return [desktopTool, appTool, screenTool, actTool, readUiTool];
}
