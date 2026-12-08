import { Worker } from "node:worker_threads";
import type { OodaTool, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import { vncActive, type MacosConfig } from "./config.ts";
import { sleep, startDeadline } from "./deadline.ts";
import { assertWindowFrameCurrent, getFrontmostState, inspectDesktop, isProtectedOwner, isWindowFrame, parseRunningApps, type FrontmostInfo } from "./desktop.ts";
import type { DesktopLease } from "./desktop-lease.ts";
import { WindowFrameError } from "./errors.ts";
import type { ExecResult, ExecWorkerData, RpcReply, ScriptError, WorkerMessage } from "./exec-worker.ts";
import {
  PeekabooError,
  asRecord,
  bool,
  num,
  str,
  type CaptureFrame,
  type CapturedScreen,
  type FrameStore,
  type MacDriver,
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
} from "./shared.ts";
import { VNC_TOOL_NOTE } from "./tools.ts";

type ViaOpt = { via?: Transport };

export interface MacosExecDeps {
  driver: MacDriver;
  config: MacosConfig;
  getFrames: (sessionId: string) => FrameStore;
  getLease: () => DesktopLease;
}

interface SessionState {
  state: string;
}

function scriptError(err: unknown): ScriptError {
  return {
    message: err instanceof Error ? err.message : String(err),
    ...(err instanceof PeekabooError && {
      code: err.code,
      retrySafe: err.retrySafe,
      mutationDispatched: err.mutationDispatched,
      ...(err.mutationDispatched === false ? { dispatched: false } : {}),
    }),
    ...(err instanceof WindowFrameError && err.detail),
  };
}

async function runWorker(data: ExecWorkerData, handlers: Map<string, (...args: never[]) => unknown>,
  logs: string[], signal: AbortSignal, cancel: () => void): Promise<ExecResult> {
  const inFlight = new Set<Promise<void>>();
  let worker: Worker | undefined;
  let revoke: (() => void) | undefined;
  try {
    signal.throwIfAborted();
    const running = worker = new Worker(new URL(import.meta.url.endsWith(".ts") ? "./exec-worker.ts" : "./exec-worker.js", import.meta.url), {
      workerData: data, env: {}, execArgv: [],
    });
    return await new Promise<ExecResult>((resolve, reject) => {
      let accepting = true;
      let desktopQueue = Promise.resolve();
      revoke = () => { accepting = false; signal.removeEventListener("abort", abort); };
      const abort = () => { revoke?.(); reject(signal.reason); };
      signal.addEventListener("abort", abort, { once: true });
      running.once("error", reject);
      running.once("exit", (code) => reject(new Error(`macos_exec worker exited without a result (code ${code})`)));
      running.on("message", (message: WorkerMessage) => {
        if (!accepting || signal.aborted) return;
        if (message.kind === "done") { revoke?.(); return resolve(message.result); }
        if (message.kind === "log") { logs.push(message.line); return; }
        if (message.kind !== "rpc") return;
        const { id, op, args } = message;
        const handler = handlers.get(op);
        const reply = (response: RpcReply) => {
          if (accepting && !signal.aborted) running.postMessage(JSON.stringify(response));
        };
        // A script can issue concurrent RPCs under one lease. Keep desktop operations ordered so
        // another RPC cannot change the target between a frame check and its input dispatch.
        const task = (op === "sleep" ? Promise.resolve() : desktopQueue).then(() => {
          signal.throwIfAborted();
          if (!accepting) return;
          if (!handler || !Array.isArray(args)) throw new Error(`Unknown macos_exec operation: ${op}`);
          return handler(...args as never[]);
        }).then((value) => reply({ id, value })).catch((err: unknown) => reply({ id, error: scriptError(err) }));
        if (op !== "sleep") desktopQueue = task;
        inFlight.add(task);
        void task.then(() => inFlight.delete(task), (err: unknown) => { inFlight.delete(task); reject(err); });
      });
    });
  } finally {
    revoke?.();
    const stopped = worker?.terminate();
    cancel();
    // Worker termination cannot cancel a daemon-side call that already entered the driver.
    // Keep the lease until those calls have settled, including fire-and-forget actions.
    await Promise.allSettled([stopped, ...inFlight]);
  }
}

export class MacosExecRuntime {
  private readonly sessions = new Map<string, SessionState>();

  getSession(sessionId: string): SessionState {
    let s = this.sessions.get(sessionId);
    if (!s) {
      s = { state: "{}" };
      this.sessions.set(sessionId, s);
    }
    return s;
  }

  clearSession(sessionId: string): void {
    this.sessions.delete(sessionId);
  }

  clearAll(): void {
    this.sessions.clear();
  }
}

export function createMacosExecTool(deps: MacosExecDeps, runtime = new MacosExecRuntime()): OodaTool {
  const vnc = vncActive(deps.config);
  return {
    name: "macos_exec",
    label: "macOS Exec",
    description:
      "Execute async JavaScript directly against this Mac with a persistent per-session `state` object and automatic desktop lock (OpenAI code-CUA pattern). " +
      "Combine multiple actions, loops, polling (`waitFor`), and conditional recovery in ONE turn, calling `await display()` whenever you want to inspect pixels.\n" +
      "Available async globals:\n" +
      "- Observation: `display(opts?)` ({ mode?: 'frontmost'|'screen'|'window'|'region', app?, windowId?, screenIndex?, region?: {x,y,width,height}, savePath? }) -> returns frame `{ frameId, app, windowId, windowTitle, imageWidth, imageHeight, logicalBounds }` and attaches the screenshot; `desktop()` (apps, duplicate PIDs, displays, dialogs, OS popups); `apps()`; `windows(appOrPid)`; `displays()`; `readUi(opts?)` ({ app?, windowId?, query?, maxElements? }); `log(...args)`.\n" +
      "- Control (click/drag/scroll x,y are exact pixels of the latest `display()` frame or `frameId`): `focus(app)`, `launch(app, opts?)`, `quit({ pid?, app?, force? })`, `click(x, y, opts?)`, `doubleClick(x, y, frameId?)`, `rightClick(x, y, frameId?)`, `drag(fromX, fromY, toX, toY, opts?)`, `scroll(dir, amount?, opts?)`, `key(chords)`, `type(text)`, `paste(text)` (atomic clipboard paste preserving tabs/newlines/formulas), `fileDialog(path, submit?, opts?)` (Cmd+Shift+G + paste + Return; or `fileDialog(path, { submit?, via? })`), `sleep(ms)`, `waitFor(fn, timeoutMs?, pollMs?)`.\n" +
      "- Speed tip: prefer `waitFor(() => ...)` checking window title / dialog / UI text over long blind `sleep(3000+)` calls.\n" +
      "- Persistence: store JSON-serializable values on `state` across turns. If you mutate without calling `display()` afterwards (or on error), one final screenshot is attached automatically." +
      (vnc
        ? "\n- Screen Sharing: `display`, `click`, `doubleClick`, `rightClick`, `drag`, `scroll`, `key`, `type`, `paste`, and `fileDialog` accept `via: 'auto'|'peekaboo'|'vnc'` " +
          "(in the options object; for doubleClick/rightClick pass `{ frameId?, via? }`, for key/type/paste/fileDialog a trailing `{ via }`). " +
          "Under auto, input aimed at a non-Screen-Sharing frame while a protected prompt is up throws PROTECTED_AUTH (nothing sent) with a source=vnc screenshot attached." + VNC_TOOL_NOTE
        : ""),
    parameters: {
      type: "object",
      required: ["code"],
      properties: {
        code: {
          type: "string",
          description: "Async JavaScript body to run (top-level `await` and `return` supported).",
        },
      },
    },
    async execute(params, ctx): Promise<ToolExecutionResult> {
      const code = typeof params.code === "string" ? params.code : "";
      if (!code.trim()) throw new Error("code must be a non-empty string");

      return deps.getLease().withLease(
        ctx.sessionId,
        { reason: "macos_exec", timeoutMs: deps.config.leaseTimeoutMs, signal: ctx.signal },
        async (_handle, leaseSignal) => {
          const run = new AbortController();
          const cancelExecTimeout = startDeadline(deps.config.execTimeoutMs, () => {
            run.abort(new Error(`macos_exec timed out after ${deps.config.execTimeoutMs}ms`));
          });
          const execSignal = AbortSignal.any([leaseSignal, run.signal]);

          const session = runtime.getSession(ctx.sessionId);
          const frames = deps.getFrames(ctx.sessionId);
          const logs: string[] = [];
          const displayed: Array<{ captured: CapturedScreen; protectedAuth: boolean }> = [];
          let mutatedSinceLastDisplay = false;
          let actionCount = 0;
          let lastVia: Transport | undefined;
          let desktopProtectedAuth = false;
          const guardActive = () => execSignal.throwIfAborted();

          /** Screen Sharing frames captured by the blind-input guard in THIS invocation (not yet seen by the model). */
          const guardFrameIds = new Set<string>();

          const requireVncEnabled = (explicit: Transport | undefined) => {
            if (explicit === "vnc" && !vnc) {
              throw new PeekabooError("Screen Sharing (vnc) transport is not enabled; set vnc.enabled in the ooda-macos config", {
                code: "VNC_DISABLED", retrySafe: false, mutationDispatched: false,
              });
            }
          };
          const probeFront = (signal: AbortSignal) => getFrontmostState(deps.driver, deps.config, signal).catch((err: unknown) => {
            if (signal.aborted) throw err;
            return null;
          });

          /**
           * Transport for display() and the final auto-capture. Explicit via wins. Under auto with VNC enabled:
           * mode "always" -> vnc; mode "fallback" -> vnc when the latest frame is a source=vnc frame (final capture),
           * when targeting a protectedAuthApps app, or when desktop()/the frontmost probe reports a protected prompt,
           * so the model sees the real prompt pixels.
           */
          const resolveCaptureVia = async (
            requested: unknown,
            hint: { app?: string; latestFrame?: boolean } = {},
            signal: AbortSignal = execSignal,
          ): Promise<{ via?: Transport; protectedAuth: boolean; observedFrontmost?: FrontmostInfo | null }> => {
            const explicit = parseTransport(requested);
            requireVncEnabled(explicit);
            if (explicit === "vnc" || explicit === "peekaboo") return { via: explicit, protectedAuth: false };
            if (!vnc) return { protectedAuth: false };
            if (deps.config.vnc.mode === "always") return { via: "vnc", protectedAuth: false };
            if (hint.latestFrame && frames.latest()?.source === "vnc") return { via: "vnc", protectedAuth: false };
            if (hint.app && isProtectedOwner(deps.config.protectedAuthApps, hint.app)) return { via: "vnc", protectedAuth: true };
            if (desktopProtectedAuth) return { via: "vnc", protectedAuth: true };
            const front = await probeFront(signal);
            return front?.protectedAuth ? { via: "vnc", protectedAuth: true } : { protectedAuth: false, observedFrontmost: front };
          };

          /**
           * Transport for one pointer/keyboard action. Explicit via wins. Under auto with VNC enabled, input goes over
           * Screen Sharing in mode "always" or when it targets a source=vnc frame (i.e. the model has seen the prompt).
           * If a protected prompt is active and the action targets anything else, nothing is sent: a fresh Screen
           * Sharing screenshot of the prompt is attached and a PROTECTED_AUTH error is thrown instead of typing blindly.
           */
          const resolveActionVia = async (
            requested: unknown,
            what: string,
            frame: CaptureFrame | undefined,
            opts: { needProtected?: boolean } = {},
          ): Promise<{ via?: Transport; protectedAuth: boolean; explicit: boolean; front?: FrontmostInfo | null }> => {
            const explicit = parseTransport(requested);
            requireVncEnabled(explicit);
            if (explicit === "vnc" || explicit === "peekaboo") return { via: explicit, protectedAuth: false, explicit: true };
            if (!vnc) return { protectedAuth: false, explicit: false };
            const seenVncFrame = frame?.source === "vnc" && !guardFrameIds.has(frame.frameId);
            if (deps.config.vnc.mode === "always" || seenVncFrame) {
              const protectedAuth = opts.needProtected ? desktopProtectedAuth || Boolean((await probeFront(execSignal))?.protectedAuth) : false;
              return { via: "vnc", protectedAuth, explicit: false };
            }
            const front = desktopProtectedAuth ? undefined : await probeFront(execSignal);
            if (!desktopProtectedAuth && !front?.protectedAuth) return { protectedAuth: false, explicit: false, front };
            let shot: CaptureFrame | undefined;
            let shotError: string | undefined;
            try {
              shot = await captureOne({ mode: "screen", via: "vnc" }, execSignal, true);
              guardFrameIds.add(shot.frameId);
            } catch (err) {
              if (execSignal.aborted) throw err;
              shotError = err instanceof Error ? err.message : String(err);
            }
            const target = frame ? `${frame.source === "vnc" ? "unconfirmed Screen Sharing" : "non-Screen-Sharing"} frame ${frame.frameId}` : "no frame";
            throw new PeekabooError(
              `Protected macOS auth/permission prompt${front?.app ? ` (${front.app})` : ""} is active; refusing to send ${what} via:'auto' targeting ${target}. No input was sent. ` +
                (shot
                  ? `Inspect the attached Screen Sharing screenshot (frame ${shot.frameId}) and act on that frameId in your next call, or pass via:'vnc' explicitly.`
                  : `Screen Sharing capture failed (${shotError}); capture the prompt with display({ via: 'vnc' }) first, or pass via:'vnc' explicitly.`),
              { code: "PROTECTED_AUTH", retrySafe: true, mutationDispatched: false },
            );
          };
          const preparePointer = async (requested: unknown, what: string, frame?: CaptureFrame, routingFrame = frame) => {
            const { via, front } = await resolveActionVia(requested, what, routingFrame);
            if (frame && isWindowFrame(frame)) {
              await assertWindowFrameCurrent(deps.driver, frame, front === undefined ? await probeFront(execSignal) : front, execSignal);
            }
            guardActive();
            return via;
          };
          const noteVia = (via?: Transport) => {
            lastVia = via;
            return via === "vnc" ? { via } : {};
          };

          const captureOne = async (opts: {
            mode?: "frontmost" | "window" | "screen" | "region";
            app?: string;
            pid?: number;
            windowId?: number;
            screenIndex?: number;
            region?: { x: number; y: number; width: number; height: number };
            savePath?: string;
            via?: Transport;
          } = {}, capSignal: AbortSignal = execSignal, knownProtected = false, observedFrontmost?: FrontmostInfo | null): Promise<CaptureFrame> => {
            capSignal.throwIfAborted();
            const { captured, protectedAuth } = await captureAndRecord(
              deps.driver,
              deps.config,
              frames,
              { ...opts, workspace: ctx.workspace, observedFrontmost },
              capSignal,
            );
            displayed.push({ captured, protectedAuth: protectedAuth || knownProtected });
            mutatedSinceLastDisplay = false;
            return captured.frame;
          };

          const markMutated = () => {
            mutatedSinceLastDisplay = true;
            actionCount += 1;
          };

          const actions = {
            display: async (opts: Parameters<typeof captureOne>[0] = {}) => {
              guardActive();
              const { via, protectedAuth, observedFrontmost } = await resolveCaptureVia(opts.via, { app: opts.app });
              const { via: _requested, ...rest } = opts;
              return captureOne({ ...rest, ...viaOpt(via) }, execSignal, protectedAuth, observedFrontmost);
            },
            desktop: async () => {
              guardActive();
              const snapshot = await inspectDesktop(deps.driver, deps.config, execSignal);
              desktopProtectedAuth = snapshot.protectedAuth;
              return snapshot;
            },
            apps: async () => {
              guardActive();
              const raw = await deps.driver.listApps(execSignal);
              const { apps, totalInstances, frontmost } = parseRunningApps(raw, deps.config.protectedAuthApps);
              return { frontmost, totalUniqueApps: apps.length, totalAppInstances: totalInstances, apps };
            },
            windows: async (appOrPid: string | number) => {
              guardActive();
              const target = typeof appOrPid === "number" ? { pid: appOrPid } : { app: String(appOrPid) };
              const raw = await deps.driver.listWindows(target, execSignal);
              const list = Array.isArray(asRecord(raw)?.windows) ? (asRecord(raw)!.windows as unknown[]) : [];
              return list.map((w) => {
                const rec = asRecord(w) ?? {};
                return {
                  windowId: num(rec.window_id ?? rec.windowId),
                  title: str(rec.window_title ?? rec.title) ?? "",
                  subrole: str(rec.subrole),
                  isKey: bool(rec.is_key),
                  isFrontmost: bool(rec.is_frontmost),
                  isOnScreen: bool(rec.is_on_screen),
                  bounds: rec.bounds,
                };
              });
            },
            displays: async () => {
              guardActive();
              return deps.driver.listScreens ? deps.driver.listScreens(execSignal) : [];
            },
            readUi: async (opts: { app?: string; pid?: number; windowId?: number; query?: string; maxElements?: number } = {}) => {
              guardActive();
              const readout = await deps.driver.readUi({ app: opts.app, pid: opts.pid, windowId: opts.windowId }, execSignal);
              return filterUiReadout(readout, deps.config, opts);
            },
            focus: async (app: string) => {
              guardActive();
              checkAppPolicy(deps.config, app);
              markMutated();
              await deps.driver.appFocus(app, execSignal);
              return getFrontmostState(deps.driver, deps.config, execSignal);
            },
            launch: async (app: string, opts: { openPaths?: string[]; newInstance?: boolean } = {}) => {
              guardActive();
              checkAppPolicy(deps.config, app);
              markMutated();
              await deps.driver.appLaunch({ app, openPaths: opts.openPaths, newInstance: opts.newInstance }, execSignal);
              return getFrontmostState(deps.driver, deps.config, execSignal);
            },
            quit: async (target: string | { app?: string; pid?: number; force?: boolean }) => {
              guardActive();
              const opts = typeof target === "string" ? { app: target } : target;
              markMutated();
              return quitWithIdentity(deps.driver, deps.config, opts, execSignal);
            },
            click: async (x: number, y: number, opts: { frameId?: string; button?: "left" | "right" | "middle"; count?: 1 | 2 | 3; modifiers?: string[] } & ViaOpt = {}) => {
              guardActive();
              const { frame, globalX, globalY } = frames.resolvePoint(x, y, opts.frameId);
              const via = await preparePointer(opts.via, "click", frame);
              markMutated();
              await deps.driver.clickGlobal({
                x: globalX,
                y: globalY,
                button: opts.button ?? "left",
                count: opts.count ?? 1,
                modifiers: opts.modifiers,
                ...viaOpt(via),
              }, execSignal);
              return { frameId: frame.frameId, imageXY: [x, y], globalXY: [globalX, globalY], ...noteVia(via) };
            },
            doubleClick: async (x: number, y: number, frameIdOrOpts?: string | ({ frameId?: string } & ViaOpt)) => {
              guardActive();
              const opts = typeof frameIdOrOpts === "object" && frameIdOrOpts !== null ? frameIdOrOpts : { frameId: frameIdOrOpts };
              const { frame, globalX, globalY } = frames.resolvePoint(x, y, opts.frameId);
              const via = await preparePointer(opts.via, "doubleClick", frame);
              markMutated();
              await deps.driver.clickGlobal({ x: globalX, y: globalY, button: "left", count: 2, ...viaOpt(via) }, execSignal);
              return { frameId: frame.frameId, imageXY: [x, y], globalXY: [globalX, globalY], ...noteVia(via) };
            },
            rightClick: async (x: number, y: number, frameIdOrOpts?: string | ({ frameId?: string } & ViaOpt)) => {
              guardActive();
              const opts = typeof frameIdOrOpts === "object" && frameIdOrOpts !== null ? frameIdOrOpts : { frameId: frameIdOrOpts };
              const { frame, globalX, globalY } = frames.resolvePoint(x, y, opts.frameId);
              const via = await preparePointer(opts.via, "rightClick", frame);
              markMutated();
              await deps.driver.clickGlobal({ x: globalX, y: globalY, button: "right", count: 1, ...viaOpt(via) }, execSignal);
              return { frameId: frame.frameId, imageXY: [x, y], globalXY: [globalX, globalY], ...noteVia(via) };
            },
            drag: async (fromX: number, fromY: number, toX: number, toY: number, opts: { frameId?: string; durationMs?: number; modifiers?: string[] } & ViaOpt = {}) => {
              guardActive();
              const from = frames.resolvePoint(fromX, fromY, opts.frameId);
              const to = frames.resolvePoint(toX, toY, from.frame.frameId);
              const via = await preparePointer(opts.via, "drag", from.frame);
              markMutated();
              await deps.driver.dragGlobal({
                fromX: from.globalX,
                fromY: from.globalY,
                toX: to.globalX,
                toY: to.globalY,
                durationMs: opts.durationMs,
                modifiers: opts.modifiers,
                ...viaOpt(via),
              }, execSignal);
              return { frameId: from.frame.frameId, fromGlobal: [from.globalX, from.globalY], toGlobal: [to.globalX, to.globalY], ...noteVia(via) };
            },
            scroll: async (direction: "up" | "down" | "left" | "right", amount?: number, opts: { x?: number; y?: number; frameId?: string } & ViaOpt = {}) => {
              guardActive();
              let gx: number | undefined;
              let gy: number | undefined;
              let frame: CaptureFrame | undefined;
              if (opts.x !== undefined || opts.y !== undefined) {
                if (opts.x === undefined || opts.y === undefined) {
                  throw new Error("scroll() requires both x and y when positioning");
                }
                const resolved = frames.resolvePoint(opts.x, opts.y, opts.frameId);
                gx = resolved.globalX;
                gy = resolved.globalY;
                frame = resolved.frame;
              }
              const ticks = amount ?? deps.config.defaultScrollAmount;
              const via = await preparePointer(opts.via, "scroll", frame, frame ?? frames.latest());
              markMutated();
              await deps.driver.scrollGlobal({ direction, amount: ticks, x: gx, y: gy, ...viaOpt(via) }, execSignal);
              return { direction, amount: ticks, ...noteVia(via) };
            },
            key: async (chords: string | string[], opts?: { delayMs?: number; holdMs?: number } & ViaOpt) => {
              guardActive();
              const keys = splitKeys(chords);
              const { via } = await resolveActionVia(opts?.via, "key", frames.latest());
              const { via: _requested, ...timing } = opts ?? {};
              markMutated();
              const keyOpts = opts === undefined && !viaOpt(via).via ? undefined : { ...timing, ...viaOpt(via) };
              await deps.driver.pressKeys(keys, keyOpts, execSignal);
              return { keys, ...noteVia(via) };
            },
            type: async (text: string, opts?: ViaOpt) => {
              guardActive();
              const { via } = await resolveActionVia(opts?.via, "type", frames.latest());
              markMutated();
              if (viaOpt(via).via) await deps.driver.typeText(String(text), execSignal, viaOpt(via));
              else await deps.driver.typeText(String(text), execSignal);
              return { chars: String(text).length, ...noteVia(via) };
            },
            paste: async (text: string, opts?: ViaOpt) => {
              guardActive();
              const { via, protectedAuth, explicit } = await resolveActionVia(opts?.via, "paste", frames.latest(), { needProtected: true });
              const typed = pasteTypesOverVnc(deps.config, via, explicit || protectedAuth);
              markMutated();
              await pasteWithTransport(deps.driver, deps.config, String(text), via, execSignal, typed);
              return { chars: String(text).length, ...noteVia(via), ...(typed ? { typed: true } : {}) };
            },
            fileDialog: async (targetPath: string, submitOrOpts: boolean | ({ submit?: boolean } & ViaOpt) = true, maybeOpts?: ViaOpt) => {
              guardActive();
              const p = str(targetPath);
              if (!p) throw new Error("fileDialog(path) requires a non-empty path");
              const opts = typeof submitOrOpts === "object" && submitOrOpts !== null ? submitOrOpts : { ...maybeOpts, submit: submitOrOpts };
              const submit = opts.submit !== false;
              const { via, protectedAuth, explicit } = await resolveActionVia(opts.via, "fileDialog", frames.latest(), { needProtected: true });
              const typed = pasteTypesOverVnc(deps.config, via, explicit || protectedAuth);
              markMutated();
              const detail = await runFileDialog(deps.driver, deps.config, p, submit, execSignal, via, typed);
              return { ...detail, ...noteVia(via) };
            },
            sleep: async (ms: number) => {
              guardActive();
              await sleep(ms, execSignal);
            },
          };

          let outcome: ExecResult;
          try {
            const handlers = new Map(Object.entries(actions));
            const { waitForTimeoutMs, waitForPollMs, waitForMinPollMs, inspectDepth, inspectMaxStringLength,
              inspectMaxArrayLength, inspectBreakLength } = deps.config;
            outcome = await runWorker({ code, state: session.state, operations: [...handlers.keys()], config: {
              waitForTimeoutMs, waitForPollMs, waitForMinPollMs, inspectDepth, inspectMaxStringLength, inspectMaxArrayLength, inspectBreakLength,
            } }, handlers, logs, execSignal, () => {
              cancelExecTimeout();
              run.abort(new Error("macos_exec invocation has ended"));
            });
            if (outcome.state !== undefined) session.state = outcome.state;
          } catch (err) {
            outcome = { error: scriptError(err) };
          }
          const { value: returnValue, error } = outcome;
          const ok = error === undefined;
          const { message: errorMessage, code: errorCode, retrySafe, mutationDispatched, dispatched, previous, current } = error ?? {};
          // Retry flags describe the whole invocation; dispatched describes only the failed operation.
          const failedAfterMutation = !ok && actionCount > 0;

          // Auto-capture ONE final screenshot if the script mutated after its last display(), or errored without displaying.
          if ((mutatedSinceLastDisplay || (!ok && displayed.length === 0)) && !leaseSignal.aborted) {
            try {
              if (deps.config.postActionSettleMs > 0) {
                await sleep(deps.config.postActionSettleMs, leaseSignal);
              }
              const route = lastVia === "vnc" ? { via: "vnc" as const, protectedAuth: false, observedFrontmost: undefined }
                : await resolveCaptureVia(undefined, { latestFrame: true }, leaseSignal);
              await captureOne({ mode: ok ? deps.config.defaultCaptureMode : "screen", ...viaOpt(route.via) }, leaseSignal, route.protectedAuth, route.observedFrontmost);
            } catch {
              // Best-effort post-capture; preserve script result/error.
            }
          }

          const attached = deps.config.maxExecImages > 0 && displayed.length > deps.config.maxExecImages
            ? displayed.slice(-deps.config.maxExecImages)
            : displayed;
          const headers = attached.map((d) => formatFrameHeader(d.captured.frame, d.protectedAuth));
          const summary: Record<string, unknown> = {
            ok,
            actions: actionCount,
            ...(returnValue !== undefined ? { result: returnValue } : {}),
            ...(logs.length ? { logs } : {}),
            ...(errorMessage ? { error: errorMessage } : {}),
            ...(errorCode ? { code: errorCode } : {}),
            ...(failedAfterMutation ? { retrySafe: false, mutationDispatched: true } : {
              ...(retrySafe !== undefined ? { retrySafe } : {}),
              ...(mutationDispatched !== undefined ? { mutationDispatched } : {}),
            }),
            ...(dispatched === false ? {
              dispatched,
              ...(previous !== undefined ? { previous } : {}),
              ...(current !== undefined ? { current } : {}),
            } : {}),
            frames: attached.map((d) => d.captured.frame),
          };

          const content: ToolExecutionResult["content"] = [
            {
              type: "text",
              text: (headers.length ? headers.join("\n") + "\n" : "") + JSON.stringify(summary),
            },
            ...attached.map((d) => ({
              type: "image" as const,
              data: d.captured.bytes.toString("base64"),
              mimeType: d.captured.mimeType,
            })),
          ];

          return {
            ...(ok ? {} : { isError: true }),
            content,
          };
        },
      );
    },
  };
}
