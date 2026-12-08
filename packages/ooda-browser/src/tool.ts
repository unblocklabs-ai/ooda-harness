import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import type { Page } from "playwright-core";
import type { JsonSchemaObject, OodaTool, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import { raceAbort } from "@unblocklabs/ooda-sdk";
import type { BrowserManager, ScreenshotFormat } from "./manager.ts";
import { dialogPending } from "./manager.ts";

const actions = ["status", "start", "stop", "profiles", "tabs", "open", "focus", "close", "navigate",
  "snapshot", "screenshot", "console", "text", "pdf", "act", "dialog", "downloads"] as const;
const kinds = ["click", "clickCoords", "type", "fill", "press", "hover", "scrollIntoView", "select",
  "wait", "evaluate"] as const;

function result(value: unknown): ToolExecutionResult {
  return { content: [{ type: "text", text: typeof value === "string" ? value : JSON.stringify(value) ?? "null" }] };
}

function string(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function required(value: unknown, field: string): string {
  const text = string(value);
  if (text === undefined) throw new Error(`${field} is required`);
  return text;
}

function number(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("request is required");
  return value as Record<string, unknown>;
}

const actRequestSchema: JsonSchemaObject = {
  type: "object",
  required: ["kind"],
  properties: {
    kind: { type: "string", enum: [...kinds] },
    ref: { type: "string" },
    selector: { type: "string" },
    text: { type: "string" },
    key: { type: "string" },
    value: { anyOf: [{ type: "string" }, { type: "array", items: { type: "string" } }] },
    fn: { type: "string" },
    timeoutMs: { type: "number", minimum: 0 },
    x: { type: "number" },
    y: { type: "number" },
  },
};

function safePageUrl(page: Page): string {
  try { return page.url(); }
  catch { return ""; }
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function abortError(signal: AbortSignal): Error {
  return signal.reason instanceof Error
    ? signal.reason
    : new DOMException(signal.reason ? String(signal.reason) : "Aborted", "AbortError");
}

function screenshotFormat(value: unknown, fallback: ScreenshotFormat): ScreenshotFormat {
  if (value === undefined) return fallback;
  if (value === "png" || value === "jpeg") return value;
  throw new Error("format must be 'png' or 'jpeg'");
}

function screenshotQuality(value: unknown, fallback: number): number {
  if (value === undefined) return fallback;
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 1 && value <= 100) return value;
  throw new Error("quality must be an integer between 1 and 100");
}

function requestArray(value: unknown): Record<string, unknown>[] {
  if (!Array.isArray(value) || value.length === 0) throw new Error("requests must be a non-empty array");
  return value.map((entry, index) => {
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
      throw new Error(`requests[${index}] must be an object`);
    }
    return entry as Record<string, unknown>;
  });
}

export function createBrowserTool(manager: BrowserManager): OodaTool {
  return {
    name: "browser",
    label: "Browser",
    description: "Manage this session's tabs in a shared Chrome profile. Only refs from a tab's latest snapshot are actionable. Use dialog to inspect or resolve a pending modal. Stop closes this session's tabs.",
    parameters: {
      type: "object",
      required: ["action"],
      properties: {
        action: { type: "string", enum: [...actions] },
        profile: { type: "string" },
        targetId: { type: "string" },
        url: { type: "string" },
        targetUrl: { type: "string" },
        path: { type: "string" },
        fullPage: { type: "boolean" },
        format: { type: "string", enum: ["png", "jpeg"], description: "Screenshot image format (defaults to plugin screenshotFormat)." },
        quality: { type: "integer", minimum: 1, maximum: 100, description: "JPEG screenshot quality (1-100; used when format is jpeg)." },
        selector: { type: "string", description: "Limit a snapshot to this selector." },
        diff: { type: "boolean", description: "Show changes from the last snapshot of the same document and selector." },
        since: { type: "number", description: "Console cursor: return entries after this timestamp (Unix milliseconds)." },
        accept: { type: "boolean", description: "Accept or dismiss the pending dialog. Omit to inspect it." },
        promptText: { type: "string" },
        request: actRequestSchema,
        requests: {
          type: "array",
          minItems: 1,
          items: actRequestSchema,
          description: "Execute a sequence of same-tab actions under one tab lock, stopping immediately on error, navigation/document change, dialog, or cancellation.",
        },
      },
    },
    async execute(params, ctx) {
      const { signal } = ctx;
      signal?.throwIfAborted();
      const owner = ctx.sessionId;
      const profile = string(params.profile);
      const id = string(params.targetId);
      const url = string(params.targetUrl) ?? string(params.url);
      const savedPath = string(params.path) ? path.resolve(ctx.workspace, required(params.path, "path")) : undefined;
      switch (params.action) {
        case "status": return result(await manager.status(profile, signal));
        case "start": return result(await manager.start(profile, signal));
        case "stop":
          await manager.closeSession(owner, profile, signal);
          return result(await manager.status(profile, signal));
        case "profiles": return result(await manager.profiles());
        case "tabs": return result(await manager.tabs(owner, profile, signal));
        case "open": return result(await manager.open(owner, url, profile, signal));
        case "focus": return result(await manager.focus(owner, id, profile, signal));
        case "close": return result(await manager.close(owner, id, profile, signal));
        case "snapshot": return result(await manager.snapshot(owner, id, profile, string(params.selector), params.diff === true, signal));
        case "navigate": return result(await manager.navigate(owner, required(url, "url"), id, profile, signal));
        case "dialog": {
          if (params.accept !== undefined && typeof params.accept !== "boolean") throw new Error("accept must be boolean");
          return result(await manager.dialog(owner, id, profile, params.accept, string(params.promptText), signal));
        }
        case "screenshot": {
          const format = screenshotFormat(params.format, manager.screenshotFormat);
          const quality = screenshotQuality(params.quality, manager.screenshotQuality);
          return manager.withTab(owner, profile, id, signal, async ({ page }, actionSignal) => {
            const image = await page.screenshot({
              type: format,
              ...(format === "jpeg" ? { quality } : {}),
              signal: actionSignal,
              fullPage: params.fullPage === true,
            });
            const mimeType = format === "jpeg" ? "image/jpeg" : "image/png";
            if (savedPath) await saveFile(savedPath, image, actionSignal);
            const meta = { ok: true, format, mimeType, bytes: image.byteLength, ...(savedPath ? { path: savedPath } : {}) };
            return {
              content: [
                { type: "image", data: image.toString("base64"), mimeType },
                { type: "text", text: JSON.stringify(meta) },
              ],
              details: meta,
              structuredContent: meta,
            };
          });
        }
        case "console": return manager.withTab(owner, profile, id, signal, async ({ messages }) => {
          const since = number(params.since);
          return result(since === undefined ? messages : messages.filter(({ timestamp }) => timestamp > since));
        });
        case "downloads": return manager.withTab(owner, profile, id, signal, async ({ downloads }) => result(downloads));
        case "text": return manager.withTab(owner, profile, id, signal, async ({ page }, actionSignal) =>
          result(await page.locator("body").innerText({ signal: actionSignal })));
        case "pdf": return manager.withTab(owner, profile, id, signal, async ({ page }, actionSignal) => {
          const file = required(savedPath, "path");
          // Page.pdf() has no signal option; the equivalent CDP command does.
          const cdp = await page.context().newCDPSession(page);
          try {
            const { data } = await cdp.send("Page.printToPDF", { printBackground: false }, { signal: actionSignal, timeout: manager.actionTimeoutMs });
            await saveFile(file, Buffer.from(data, "base64"), actionSignal);
          } finally {
            await cdp.detach().catch(() => undefined);
          }
          return result({ path: file });
        });
        case "act": {
          if (params.request !== undefined && params.requests !== undefined) {
            throw new Error("Provide either request or requests, not both");
          }
          if (params.requests !== undefined) {
            const requests = requestArray(params.requests);
            const refs: string[] = [];
            for (let i = 0; i < requests.length; i++) {
              const rawRef = requests[i].ref;
              if (rawRef !== undefined) {
                if (typeof rawRef !== "string") throw new Error(`requests[${i}].ref must be a string`);
                refs.push(rawRef);
              }
            }
            return manager.withTabBatch(owner, profile, id, refs, signal, async (tab, stepSignal, validateRef, holdLane) => {
              const initialRevision = tab.revision;
              const initialUrl = safePageUrl(tab.page);
              const results: Array<{ step: number; kind: string; ok: true; value?: unknown; url: string }> = [];
              let stoppedReason: string | undefined;
              let inFlightEffectUnknown = false;
              for (let i = 0; i < requests.length; i++) {
                const stepReq = requests[i];
                const stepKind = String(stepReq.kind ?? "unknown");
                if (signal?.aborted) {
                  stoppedReason = `Cancelled before step ${i + 1} (${stepKind})`;
                  break;
                }
                if (tab.lifetime.signal.aborted) {
                  stoppedReason = errorMessage(tab.lifetime.signal.reason ?? `Browser tab ${tab.id} closed`);
                  break;
                }
                if (tab.dialog) {
                  stoppedReason = dialogPending(tab.id).message;
                  break;
                }
                if (i > 0 && (tab.revision !== initialRevision || safePageUrl(tab.page) !== initialUrl)) {
                  stoppedReason = `Navigation or document change detected before step ${i + 1} (${stepKind})`;
                  break;
                }
                let pwRef: string | undefined;
                const reqRef = string(stepReq.ref);
                if (reqRef !== undefined) {
                  try {
                    pwRef = validateRef(reqRef);
                  } catch (error) {
                    stoppedReason = `Step ${i + 1} (${stepKind}) failed: ${errorMessage(error)}`;
                    break;
                  }
                }
                const stepRevision = tab.revision;
                const stepUrl = safePageUrl(tab.page);
                const navAbort = new AbortController();
                const navError = new Error(`Navigation or document change detected during step ${i + 1} (${stepKind})`);
                const hasDocumentChanged = () => tab.revision !== stepRevision || safePageUrl(tab.page) !== stepUrl;
                const onRevisionChange = () => {
                  if (tab.revision !== stepRevision && !navAbort.signal.aborted) {
                    navAbort.abort(navError);
                  }
                };
                tab.revisionListeners.add(onRevisionChange);
                if (hasDocumentChanged()) {
                  navAbort.abort(navError);
                }
                const docBoundSignal = AbortSignal.any([stepSignal, navAbort.signal]);
                const assertSameDocument = () => {
                  if (hasDocumentChanged()) {
                    if (!navAbort.signal.aborted) navAbort.abort(navError);
                    throw navError;
                  }
                  docBoundSignal.throwIfAborted();
                };
                try {
                  const outcome = await executeActStep(
                    tab.page,
                    stepReq,
                    stepSignal,
                    manager.actionTimeoutMs,
                    pwRef,
                    {
                      docSignal: docBoundSignal,
                      assertSameDocument,
                      holdLane,
                      markInFlightUnknown: () => { inFlightEffectUnknown = true; },
                    },
                  );
                  const stepResult = {
                    step: i,
                    kind: stepKind,
                    ok: true as const,
                    ...(outcome.hasValue ? { value: outcome.value } : {}),
                    url: safePageUrl(tab.page),
                  };
                  try {
                    JSON.stringify(stepResult);
                  } catch (serializeError) {
                    stoppedReason = `Step ${i + 1} (${stepKind}) returned a non-JSON-serializable value: ${errorMessage(serializeError)}`;
                    break;
                  }
                  results.push(stepResult);
                } catch (error) {
                  if (signal?.aborted) stoppedReason = `Step ${i + 1} (${stepKind}) cancelled`;
                  else if (tab.dialog) stoppedReason = dialogPending(tab.id).message;
                  else if (tab.lifetime.signal.aborted) stoppedReason = errorMessage(tab.lifetime.signal.reason ?? `Browser tab ${tab.id} closed`);
                  else if (navAbort.signal.aborted) stoppedReason = navError.message;
                  else stoppedReason = `Step ${i + 1} (${stepKind}) failed: ${errorMessage(error)}`;
                  break;
                } finally {
                  tab.revisionListeners.delete(onRevisionChange);
                }
                if (i + 1 < requests.length && (tab.revision !== initialRevision || safePageUrl(tab.page) !== initialUrl)) {
                  const nextKind = String(requests[i + 1].kind ?? "unknown");
                  stoppedReason = `Navigation or document change detected before step ${i + 2} (${nextKind})`;
                  break;
                }
              }
              const navigated = tab.revision !== initialRevision || safePageUrl(tab.page) !== initialUrl;
              const receipt = {
                ok: stoppedReason === undefined,
                completedSteps: results.length,
                totalSteps: requests.length,
                results,
                ...(stoppedReason !== undefined ? { stoppedReason } : {}),
                ...(inFlightEffectUnknown ? { inFlightEffectUnknown: true } : {}),
                ...(navigated ? { navigated: true } : {}),
                url: safePageUrl(tab.page),
              };
              return {
                content: [{ type: "text", text: JSON.stringify(receipt) }],
                details: receipt,
                ...(receipt.ok ? {} : { isError: true }),
              };
            });
          }
          const request = object(params.request);
          const ref = string(request.ref);
          return ref === undefined
            ? manager.withTab(owner, profile, id, signal, ({ page }, actionSignal, holdLane) =>
              act(page, request, actionSignal, manager.actionTimeoutMs, undefined, holdLane))
            : manager.withRef(owner, profile, id, ref, signal, ({ page }, actionSignal, pwRef, holdLane) =>
              act(page, request, actionSignal, manager.actionTimeoutMs, pwRef, holdLane));
        }
        default: throw new Error(`Unknown browser action: ${params.action}`);
      }
    },
  };
}

async function saveFile(file: string, data: Buffer, signal: AbortSignal): Promise<void> {
  signal.throwIfAborted();
  await mkdir(path.dirname(file), { recursive: true });
  await writeFile(file, data, { signal });
}

interface ActStepContext {
  docSignal?: AbortSignal;
  assertSameDocument?: () => void;
  holdLane?: (pending: Promise<unknown>) => void;
  markInFlightUnknown?: () => void;
}

async function raceSignalAndDeadline<T>(
  promise: Promise<T>,
  signal: AbortSignal,
  timeoutMs: number,
  onLateResolve?: (value: T) => void,
): Promise<T> {
  let completed = false;
  const guarded = promise.then(
    (value) => {
      if (completed) onLateResolve?.(value);
      return value;
    },
    (error) => {
      throw error;
    },
  );
  // Suppress unhandled rejection if caller abort or local deadline wins before RPC settlement.
  guarded.catch(() => undefined);

  const raceController = new AbortController();
  const onSignalAbort = () => raceController.abort(signal.reason);
  if (signal.aborted) raceController.abort(signal.reason);
  else signal.addEventListener("abort", onSignalAbort, { once: true });

  let timer: ReturnType<typeof setTimeout> | undefined;
  if (timeoutMs > 0) {
    timer = setTimeout(() => {
      raceController.abort(new Error(`Timeout ${timeoutMs}ms exceeded`));
    }, timeoutMs);
    timer.unref?.();
  }

  try {
    const value = await raceAbort(guarded, raceController.signal, () => abortError(raceController.signal));
    completed = true;
    return value;
  } catch (error) {
    completed = true;
    throw error;
  } finally {
    if (timer) clearTimeout(timer);
    signal.removeEventListener("abort", onSignalAbort);
  }
}

async function runUncancellableRpc<T>(
  rpc: Promise<T>,
  signal: AbortSignal,
  holdLane?: (pending: Promise<unknown>) => void,
  markInFlightUnknown?: () => void,
): Promise<T> {
  let settled = false;
  const drained = rpc.then(
    () => { settled = true; },
    () => { settled = true; },
  );
  holdLane?.(drained);
  let value: T;
  try {
    value = await raceAbort(rpc, signal, () => abortError(signal));
  } catch (error) {
    if (!settled) markInFlightUnknown?.();
    throw error;
  }
  signal.throwIfAborted();
  return value;
}

async function executeActStep(
  page: Page,
  request: Record<string, unknown>,
  signal: AbortSignal,
  actionTimeoutMs: number,
  pwRef?: string,
  stepCtx: ActStepContext = {},
): Promise<{ hasValue: true; value: unknown } | { hasValue: false }> {
  const docSignal = stepCtx.docSignal ?? signal;
  const checkDoc = () => {
    signal.throwIfAborted();
    stepCtx.assertSameDocument?.();
    docSignal.throwIfAborted();
  };
  checkDoc();
  const selector = string(request.selector);
  const timeout = number(request.timeoutMs);
  if (timeout !== undefined && timeout < 0) throw new Error("timeoutMs must be nonnegative");
  const deadlineAt = timeout !== undefined ? Date.now() + timeout : undefined;
  const remainingTimeout = () => deadlineAt === undefined
    ? undefined
    : (timeout === 0 ? 0 : Math.max(1, deadlineAt - Date.now()));
  const docOptions = { timeout, signal: docSignal };
  const element = () => {
    if (pwRef) return page.getByRef(pwRef);
    if (selector) return page.locator(selector);
    throw new Error("ref or selector is required");
  };
  switch (request.kind) {
    case "click":
      if (docSignal !== signal || stepCtx.assertSameDocument) {
        const locator = element();
        if (typeof locator.elementHandle === "function") {
          const handle = await locator.elementHandle({ timeout: remainingTimeout(), signal: docSignal });
          if (!handle) throw new Error("Target element detached before click");
          try {
            // Trial and forced dispatch run on the exact same pinned ElementHandle (single selector resolution).
            await handle.click({ timeout: remainingTimeout(), signal: docSignal, trial: true });
            checkDoc();
            await handle.click({ timeout: remainingTimeout(), signal, force: true });
          } finally {
            void handle.dispose().catch(() => undefined);
          }
        } else {
          await locator.click({ timeout: remainingTimeout(), signal: docSignal, trial: true });
          checkDoc();
          await locator.click({ timeout: remainingTimeout(), signal, force: true });
        }
      } else {
        await element().click(docOptions);
      }
      break;
    case "clickCoords": {
      const x = number(request.x), y = number(request.y);
      if (x === undefined || y === undefined) throw new Error("x and y are required");
      checkDoc();
      await runUncancellableRpc(page.mouse.click(x, y), signal, stepCtx.holdLane, stepCtx.markInFlightUnknown);
      break;
    }
    case "type": await element().pressSequentially(required(request.text, "text"), docOptions); break;
    case "fill": await element().fill(required(request.text ?? request.value, "text"), docOptions); break;
    case "press": {
      const key = required(request.key, "key");
      if (pwRef || selector) {
        if (docSignal !== signal || stepCtx.assertSameDocument) {
          const locator = element();
          await locator.waitFor({ state: "visible", timeout: remainingTimeout(), signal: docSignal });
          if (typeof locator.focus === "function") {
            await locator.focus({ timeout: remainingTimeout(), signal: docSignal });
          }
          checkDoc();
          if (typeof locator.elementHandle === "function") {
            const handle = await locator.elementHandle({ timeout: remainingTimeout(), signal: docSignal });
            if (!handle) throw new Error("Target element detached before press");
            try {
              checkDoc();
              await handle.press(key, { timeout: remainingTimeout(), signal });
            } finally {
              void handle.dispose().catch(() => undefined);
            }
          } else {
            checkDoc();
            await locator.press(key, { timeout: remainingTimeout(), signal });
          }
        } else {
          await element().press(key, docOptions);
        }
      } else {
        checkDoc();
        await runUncancellableRpc(page.keyboard.press(key), signal, stepCtx.holdLane, stepCtx.markInFlightUnknown);
      }
      break;
    }
    case "hover": await element().hover(docOptions); break;
    case "scrollIntoView": await element().scrollIntoViewIfNeeded(docOptions); break;
    case "select": {
      const value = request.value;
      if (typeof value === "string" || (Array.isArray(value) && value.every((item) => typeof item === "string"))) {
        return { hasValue: true, value: await element().selectOption(value, docOptions) };
      }
      throw new Error("value must be a string or an array of strings");
    }
    case "wait":
      if (pwRef || selector) await element().waitFor({ state: "visible", ...docOptions });
      else if (typeof request.text === "string") await page.getByText(request.text).first().waitFor(docOptions);
      else if (timeout !== undefined) await delay(timeout, undefined, { signal: docSignal });
      else throw new Error("wait requires ref, selector, text, or timeoutMs");
      break;
    case "evaluate": {
      // A truthy wrapper makes this a single evaluation even for undefined/false/zero results.
      const expression = `(${required(request.fn, "fn")}\n)`;
      checkDoc();
      const evalTimeout = timeout ?? actionTimeoutMs;
      const evalDeadlineAt = evalTimeout > 0 ? Date.now() + evalTimeout : undefined;
      const evalRemainingMs = () => {
        if (evalDeadlineAt === undefined) return 0;
        const remaining = evalDeadlineAt - Date.now();
        if (remaining <= 0) throw new Error(`Timeout ${evalTimeout}ms exceeded`);
        return remaining;
      };
      const disposeLater = (lateHandle: { dispose?: () => Promise<void> } | null | undefined) => {
        if (lateHandle && typeof lateHandle.dispose === "function") {
          void lateHandle.dispose().catch(() => undefined);
        }
      };
      // Acquire a JSHandle for the current document via waitForFunction + client-side deadline/signal
      // race so acquisition, evaluation, and jsonValue readback ALL strictly honor timeoutMs, caller
      // abort, dialog interrupts, and document revision changes (even when Playwright 1.65.2 stalls on
      // a newly-busy renderer). Pinning the subsequent waitForFunction to docHandle prevents Playwright
      // from reacquiring a replacement document's execution context on navigation, while a 50ms
      // revision-abort grace lets an in-flight synchronous history.pushState() return value settle and
      // still cancels never-settling evaluations/readbacks promptly on unrelated SPA navigations.
      if (docSignal !== signal || stepCtx.assertSameDocument) {
        const docRemaining = evalRemainingMs();
        const docHandle = await raceSignalAndDeadline(
          page.waitForFunction(() => document, undefined, { signal: docSignal, timeout: docRemaining }),
          docSignal,
          docRemaining,
          disposeLater,
        );
        try {
          checkDoc();
          const evalController = new AbortController();
          let docAbortTimer: ReturnType<typeof setTimeout> | undefined;
          const onCallerAbort = () => {
            if (docAbortTimer) {
              clearTimeout(docAbortTimer);
              docAbortTimer = undefined;
            }
            evalController.abort(signal.reason);
          };
          const onDocAbort = () => {
            if (signal.aborted) {
              onCallerAbort();
              return;
            }
            if (!docAbortTimer) {
              docAbortTimer = setTimeout(() => {
                docAbortTimer = undefined;
                evalController.abort(docSignal.reason);
              }, 50);
              docAbortTimer.unref?.();
            }
          };
          if (signal.aborted) onCallerAbort();
          else signal.addEventListener("abort", onCallerAbort, { once: true });
          if (docSignal !== signal) {
            if (docSignal.aborted) onDocAbort();
            else docSignal.addEventListener("abort", onDocAbort, { once: true });
          }
          try {
            const runRemaining = evalRemainingMs();
            const handle = await raceSignalAndDeadline(
              page.waitForFunction(async ([_doc, source]) => {
                const value: unknown = globalThis.eval(source);
                return [await (typeof value === "function" ? value() : value)];
              }, [docHandle, expression] as const, {
                signal: evalController.signal,
                timeout: runRemaining,
              }),
              evalController.signal,
              runRemaining,
              disposeLater,
            );
            try {
              const readRemaining = evalRemainingMs();
              const value: unknown = await raceSignalAndDeadline(
                handle.jsonValue(),
                evalController.signal,
                readRemaining,
              );
              if (!Array.isArray(value)) throw new Error("Invalid browser evaluation result");
              return { hasValue: true, value: value[0] };
            } finally {
              disposeLater(handle);
            }
          } finally {
            if (docAbortTimer) clearTimeout(docAbortTimer);
            signal.removeEventListener("abort", onCallerAbort);
            if (docSignal !== signal) docSignal.removeEventListener("abort", onDocAbort);
          }
        } finally {
          disposeLater(docHandle);
        }
      }
      const runRemaining = evalRemainingMs();
      const handle = await raceSignalAndDeadline(
        page.waitForFunction(async (source) => {
          const value: unknown = globalThis.eval(source);
          return [await (typeof value === "function" ? value() : value)];
        }, expression, { signal: docSignal, timeout: runRemaining }),
        docSignal,
        runRemaining,
        disposeLater,
      );
      try {
        const readRemaining = evalRemainingMs();
        const value: unknown = await raceSignalAndDeadline(
          handle.jsonValue(),
          docSignal,
          readRemaining,
        );
        if (!Array.isArray(value)) throw new Error("Invalid browser evaluation result");
        return { hasValue: true, value: value[0] };
      } finally {
        disposeLater(handle);
      }
    }
    default: throw new Error(`Unknown browser act kind: ${request.kind}`);
  }
  return { hasValue: false };
}

async function act(
  page: Page,
  request: Record<string, unknown>,
  signal: AbortSignal,
  actionTimeoutMs: number,
  pwRef?: string,
  holdLane?: (pending: Promise<unknown>) => void,
): Promise<ToolExecutionResult> {
  const outcome = await executeActStep(page, request, signal, actionTimeoutMs, pwRef, { holdLane });
  if (outcome.hasValue) return result(outcome.value);
  return result({ ok: true, url: page.url() });
}
