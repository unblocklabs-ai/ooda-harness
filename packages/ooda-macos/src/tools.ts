import type { OodaTool, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import type { MacosConfig } from "./config.ts";
import { sleep } from "./deadline.ts";
import { getFrontmostState, inspectDesktop } from "./desktop.ts";
import type { DesktopLease } from "./desktop-lease.ts";
import {
  PeekabooError,
  asRecord,
  num,
  str,
  type CaptureFrame,
  type CapturedScreen,
  type FrameStore,
  type MacDriver,
} from "./driver.ts";
import {
  captureAndRecord,
  checkAppPolicy,
  filterUiReadout,
  formatFrameHeader,
  quitWithIdentity,
  runFileDialog,
  splitKeys,
} from "./shared.ts";

export interface MacosToolsDeps {
  driver: MacDriver;
  config: MacosConfig;
  getFrames: (sessionId: string) => FrameStore;
  getLease: () => DesktopLease;
}

type StepKind =
  | "focus_app"
  | "click"
  | "double_click"
  | "right_click"
  | "drag"
  | "scroll"
  | "key"
  | "type"
  | "paste"
  | "file_dialog"
  | "wait";

interface StepReceipt {
  index: number;
  kind: StepKind;
  ok: boolean;
  detail?: Record<string, unknown>;
  error?: string;
  retrySafe?: boolean;
  mutationDispatched?: boolean;
}

function textResult(value: unknown, isError = false): ToolExecutionResult {
  return {
    ...(isError ? { isError: true } : {}),
    content: [{ type: "text", text: typeof value === "string" ? value : JSON.stringify(value) }],
  };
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

export function createMacosTools(deps: MacosToolsDeps): OodaTool[] {
  const desktopTool: OodaTool = {
    name: "macos_desktop",
    label: "macOS Desktop",
    description:
      "Read-only snapshot of everything currently open on the macOS desktop: total unique apps, total app instances, duplicate/multi-instance apps with exact PIDs, connected displays, frontmost app, active frontmost dialog, OS-level popups/alerts, and protected auth prompts.",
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
          { mode: "screen", screenIndex: nonNegInt(params.screenIndex) },
          ctx.signal,
        );
        return screenToolResult(captured, snapshot.protectedAuth || protectedAuth, { ...snapshot, frame: captured.frame });
      }
      return textResult(snapshot);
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
                return textResult({ ok: true, action, app, pid, result: res, screenshotError: capErr instanceof Error ? capErr.message : String(capErr) });
              }
            }
            return textResult({ ok: true, action, app, pid, result: res });
          }

          if (action !== "focus" && action !== "launch") {
            throw new Error(`Unsupported macos_app action: ${action}`);
          }
          const targetApp = reqString(app, "app");

          const preFront = await getFrontmostState(deps.driver, deps.config, leaseSignal);
          if (preFront?.protectedAuth) {
            const { captured } = await captureAndRecord(
              deps.driver,
              deps.config,
              frames,
              { mode: deps.config.defaultCaptureMode },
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
            return textResult({ ok: true, action, app: targetApp, frontmost: postFront, result: res });
          }

          try {
            const { captured, protectedAuth } = await captureAndRecord(
              deps.driver,
              deps.config,
              frames,
              { mode: deps.config.defaultCaptureMode },
              leaseSignal,
            );
            return screenToolResult(captured, protectedAuth, {
              ok: true,
              action,
              app: targetApp,
              frame: captured.frame,
            });
          } catch (capErr) {
            return textResult({ ok: true, action, app: targetApp, result: res, screenshotError: capErr instanceof Error ? capErr.message : String(capErr) });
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
      },
    },
    async execute(params, ctx) {
      const mode = params.mode === "frontmost" || params.mode === "window" || params.mode === "screen"
        ? params.mode
        : undefined;
      const app = str(params.app);
      const pid = posInt(params.pid);
      const windowId = posInt(params.windowId);
      const screenIndex = nonNegInt(params.screenIndex);
      const savePath = str(params.savePath);
      const frames = deps.getFrames(ctx.sessionId);

      const { captured, protectedAuth, savedPath } = await captureAndRecord(
        deps.driver,
        deps.config,
        frames,
        { mode, app, pid, windowId, screenIndex, savePath, workspace: ctx.workspace },
        ctx.signal,
      );
      return screenToolResult(captured, protectedAuth, {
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
      "Use kind='paste' for bulk text/TSV/formulas and kind='file_dialog' for Save/Open sheets.",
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
      },
    },
    async execute(params, ctx) {
      if (!Array.isArray(params.steps) || params.steps.length === 0) {
        throw new Error("steps must be a non-empty array");
      }
      const rawSteps = params.steps.map((s, i) => {
        const rec = asRecord(s);
        if (!rec) throw new Error(`steps[${i}] must be an object`);
        const kind = str(rec.kind) as StepKind | undefined;
        if (!kind) throw new Error(`steps[${i}].kind is required`);
        return { rec, kind };
      });

      const stepStr = (rec: Record<string, unknown>, ...keys: string[]): string | undefined => {
        for (const k of keys) {
          const v = str(rec[k]);
          if (v !== undefined) return v;
        }
        return undefined;
      };

      const resolveWaitMs = (rec: Record<string, unknown>): number | undefined =>
        posInt(rec.n) ?? posInt(rec.ms) ?? posInt(rec.durationMs) ?? nonNegInt(rec.n ?? rec.ms ?? rec.durationMs);

      for (let i = 0; i < rawSteps.length; i += 1) {
        const { rec, kind } = rawSteps[i];
        switch (kind) {
          case "focus_app":
            checkAppPolicy(deps.config, reqString(stepStr(rec, "value", "app"), `steps[${i}].value`));
            break;
          case "click":
          case "double_click":
          case "right_click":
            reqNumber(rec.x, `steps[${i}].x`);
            reqNumber(rec.y, `steps[${i}].y`);
            break;
          case "drag":
            reqNumber(rec.x ?? rec.fromX, `steps[${i}].x`);
            reqNumber(rec.y ?? rec.fromY, `steps[${i}].y`);
            parseDragEnd(rec, i);
            break;
          case "scroll": {
            const dir = stepStr(rec, "value", "direction");
            if (dir !== "up" && dir !== "down" && dir !== "left" && dir !== "right") {
              throw new Error(`steps[${i}].value must be up, down, left, or right`);
            }
            if ((rec.x !== undefined) !== (rec.y !== undefined)) {
              throw new Error(`steps[${i}] scroll requires both x and y when positioning`);
            }
            break;
          }
          case "key":
            splitKeys(reqString(stepStr(rec, "value", "keys"), `steps[${i}].value`));
            break;
          case "type":
          case "paste": {
            const rawText = typeof rec.value === "string" ? rec.value : typeof rec.text === "string" ? rec.text : undefined;
            if (rawText === undefined) throw new Error(`steps[${i}].value must be a string`);
            break;
          }
          case "file_dialog":
            reqString(stepStr(rec, "value", "path"), `steps[${i}].value`);
            break;
          case "wait": {
            if (resolveWaitMs(rec) === undefined) throw new Error(`steps[${i}] wait requires non-negative n/ms`);
            break;
          }
          default:
            throw new Error(`Unsupported step kind "${String(kind)}" at steps[${i}]`);
        }
      }

      const frames = deps.getFrames(ctx.sessionId);

      return deps.getLease().withLease(
        ctx.sessionId,
        { reason: `macos_act:${rawSteps.length}`, timeoutMs: deps.config.leaseTimeoutMs, signal: ctx.signal },
        async (_handle, leaseSignal) => {
          const receipts: StepReceipt[] = [];
          let stopReason: string | undefined;
          let stopMessage: string | undefined;
          let stoppedAt: number | undefined;
          let switchedAppInBatch = false;

          const initialFront = await getFrontmostState(deps.driver, deps.config, leaseSignal);
          if (initialFront?.protectedAuth) {
            stopReason = "protected_auth";
            stopMessage = `Protected macOS auth/permission prompt (${initialFront.app}) is frontmost.`;
            stoppedAt = 0;
          } else {
            const ensureFrameTargetValid = async (frame: CaptureFrame, stepIndex: number): Promise<boolean> => {
              if (switchedAppInBatch) {
                stopReason = "stale_frame_after_app_switch";
                stopMessage = `Step ${stepIndex} tried to use coordinates from pre-switch frame ${frame.frameId}. Inspect the fresh screenshot first.`;
                stoppedAt = stepIndex;
                return false;
              }
              const front = await getFrontmostState(deps.driver, deps.config, leaseSignal);
              if (front?.protectedAuth) {
                stopReason = "protected_auth";
                stopMessage = `Protected macOS auth/permission prompt (${front.app}) took focus before step ${stepIndex}.`;
                stoppedAt = stepIndex;
                return false;
              }
              if (frame.mode !== "screen" && frame.mode !== "region" && frame.app && front?.app && front.app.toLowerCase() !== frame.app.toLowerCase()) {
                stopReason = "target_changed";
                stopMessage = `Expected frontmost app "${frame.app}" (frame ${frame.frameId}) before step ${stepIndex}, but "${front.app}" is frontmost.`;
                stoppedAt = stepIndex;
                return false;
              }
              return true;
            };

            for (let i = 0; i < rawSteps.length; i += 1) {
              leaseSignal.throwIfAborted();
              const { rec, kind } = rawSteps[i];
              try {
                if (kind === "focus_app") {
                  const app = reqString(stepStr(rec, "value", "app"), "value");
                  await deps.driver.appFocus(app, leaseSignal);
                  switchedAppInBatch = true;
                  const postFront = await getFrontmostState(deps.driver, deps.config, leaseSignal);
                  if (postFront?.protectedAuth) {
                    stopReason = "protected_auth";
                    stopMessage = `Protected macOS auth/permission prompt (${postFront.app}) appeared after focusing "${app}".`;
                    stoppedAt = i;
                    receipts.push({ index: i, kind, ok: false, error: stopMessage });
                    break;
                  }
                  receipts.push({ index: i, kind, ok: true, detail: { app, frontmost: postFront?.app } });
                } else if (kind === "click" || kind === "double_click" || kind === "right_click") {
                  const { frame, globalX, globalY } = frames.resolvePoint(
                    reqNumber(rec.x, "x"),
                    reqNumber(rec.y, "y"),
                    str(rec.frameId),
                  );
                  if (!(await ensureFrameTargetValid(frame, i))) {
                    receipts.push({ index: i, kind, ok: false, error: stopMessage });
                    break;
                  }
                  const button = kind === "right_click" ? "right" : (rec.button === "right" || rec.button === "middle" ? rec.button : "left");
                  const count = kind === "double_click" ? 2 : (rec.count === 2 || rec.count === 3 ? rec.count : 1);
                  await deps.driver.clickGlobal({ x: globalX, y: globalY, button, count }, leaseSignal);
                  receipts.push({
                    index: i,
                    kind,
                    ok: true,
                    detail: { frameId: frame.frameId, imageXY: [rec.x, rec.y], globalXY: [globalX, globalY], button, count },
                  });
                } else if (kind === "drag") {
                  const frameId = str(rec.frameId);
                  const from = frames.resolvePoint(reqNumber(rec.x ?? rec.fromX, "x"), reqNumber(rec.y ?? rec.fromY, "y"), frameId);
                  const end = parseDragEnd(rec, i);
                  const to = frames.resolvePoint(end.toX, end.toY, from.frame.frameId);
                  if (!(await ensureFrameTargetValid(from.frame, i))) {
                    receipts.push({ index: i, kind, ok: false, error: stopMessage });
                    break;
                  }
                  await deps.driver.dragGlobal({
                    fromX: from.globalX,
                    fromY: from.globalY,
                    toX: to.globalX,
                    toY: to.globalY,
                    durationMs: posInt(rec.n) ?? posInt(rec.durationMs),
                  }, leaseSignal);
                  receipts.push({
                    index: i,
                    kind,
                    ok: true,
                    detail: { frameId: from.frame.frameId, fromGlobal: [from.globalX, from.globalY], toGlobal: [to.globalX, to.globalY] },
                  });
                } else if (kind === "scroll") {
                  let globalX: number | undefined;
                  let globalY: number | undefined;
                  let usedFrameId: string | undefined;
                  const sx = num(rec.x);
                  const sy = num(rec.y);
                  if (sx !== undefined && sy !== undefined && (sx > 0 || sy > 0 || Boolean(str(rec.frameId)))) {
                    const resolved = frames.resolvePoint(sx, sy, str(rec.frameId));
                    if (!(await ensureFrameTargetValid(resolved.frame, i))) {
                      receipts.push({ index: i, kind, ok: false, error: stopMessage });
                      break;
                    }
                    globalX = resolved.globalX;
                    globalY = resolved.globalY;
                    usedFrameId = resolved.frame.frameId;
                  }
                  const direction = stepStr(rec, "value", "direction") as "up" | "down" | "left" | "right";
                  const amount = posInt(rec.n) ?? posInt(rec.amount) ?? deps.config.defaultScrollAmount;
                  await deps.driver.scrollGlobal({ direction, amount, x: globalX, y: globalY }, leaseSignal);
                  receipts.push({
                    index: i,
                    kind,
                    ok: true,
                    detail: { direction, amount, ...(usedFrameId ? { frameId: usedFrameId, globalXY: [globalX, globalY] } : {}) },
                  });
                } else if (kind === "key") {
                  const keys = splitKeys(reqString(stepStr(rec, "value", "keys"), "value"));
                  await deps.driver.pressKeys(keys, undefined, leaseSignal);
                  receipts.push({ index: i, kind, ok: true, detail: { keys } });
                } else if (kind === "type") {
                  const text = typeof rec.value === "string" ? rec.value : String(rec.text);
                  await deps.driver.typeText(text, leaseSignal);
                  receipts.push({ index: i, kind, ok: true, detail: { chars: text.length } });
                } else if (kind === "paste") {
                  const text = typeof rec.value === "string" ? rec.value : String(rec.text);
                  await deps.driver.pasteText(text, leaseSignal);
                  receipts.push({ index: i, kind, ok: true, detail: { chars: text.length } });
                } else if (kind === "file_dialog") {
                  const targetPath = reqString(stepStr(rec, "value", "path"), "value");
                  const submit = rec.submit !== false;
                  const detail = await runFileDialog(deps.driver, deps.config, targetPath, submit, leaseSignal);
                  receipts.push({ index: i, kind, ok: true, detail });
                } else if (kind === "wait") {
                  const ms = resolveWaitMs(rec)!;
                  if (ms > 0) await sleep(ms, leaseSignal);
                  receipts.push({ index: i, kind, ok: true, detail: { ms } });
                }
              } catch (err) {
                const isPb = err instanceof PeekabooError;
                const msg = err instanceof Error ? err.message : String(err);
                stopReason = isPb && err.code ? err.code : "step_error";
                stopMessage = msg;
                stoppedAt = i;
                receipts.push({
                  index: i,
                  kind,
                  ok: false,
                  error: msg,
                  ...(isPb && err.retrySafe !== undefined ? { retrySafe: err.retrySafe } : {}),
                  ...(isPb && err.mutationDispatched !== undefined ? { mutationDispatched: err.mutationDispatched } : {}),
                });
                break;
              }
            }
          }

          const completedCount = receipts.filter((r) => r.ok).length;
          const allOk = stopReason === undefined && completedCount === rawSteps.length;
          const summary: Record<string, unknown> = {
            ok: allOk,
            completed: completedCount,
            total: rawSteps.length,
            ...(stoppedAt !== undefined ? { stoppedAt } : {}),
            ...(stopReason ? { stopReason } : {}),
            ...(stopMessage ? { message: stopMessage } : {}),
            steps: receipts,
          };

          if (params.screenshot === false && allOk) {
            return textResult(summary);
          }

          const explicitSettle = nonNegInt(params.settleMs);
          const settleMs = explicitSettle !== undefined ? explicitSettle : deps.config.postActionSettleMs;
          try {
            if (settleMs > 0) await sleep(settleMs, leaseSignal);
            const { captured, protectedAuth } = await captureAndRecord(
              deps.driver,
              deps.config,
              frames,
              { mode: deps.config.defaultCaptureMode },
              leaseSignal,
            );
            summary.frame = captured.frame;
            return screenToolResult(captured, protectedAuth || stopReason === "protected_auth", summary, !allOk);
          } catch (capErr) {
            // Preserve step receipts even if the post-action screenshot fails.
            summary.screenshotError = capErr instanceof Error ? capErr.message : String(capErr);
            return textResult(summary, !allOk);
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

      return textResult(filterUiReadout(readout, deps.config, {
        query: str(params.query),
        maxElements: nonNegInt(params.maxElements),
      }));
    },
  };

  return [desktopTool, appTool, screenTool, actTool, readUiTool];
}
