import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import type { Page } from "playwright-core";
import type { OodaTool, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import type { BrowserManager } from "./manager.ts";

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
        selector: { type: "string", description: "Limit a snapshot to this selector." },
        diff: { type: "boolean", description: "Show changes from the last snapshot of the same document and selector." },
        since: { type: "number", description: "Console cursor: return entries after this timestamp (Unix milliseconds)." },
        accept: { type: "boolean", description: "Accept or dismiss the pending dialog. Omit to inspect it." },
        promptText: { type: "string" },
        request: {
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
        case "screenshot": return manager.withTab(owner, profile, id, signal, async ({ page }, actionSignal) => {
          const image = await page.screenshot({ type: "png", signal: actionSignal, fullPage: params.fullPage === true });
          if (savedPath) await saveFile(savedPath, image, actionSignal);
          return {
            content: [{ type: "image", data: image.toString("base64"), mimeType: "image/png" }],
            ...(savedPath ? { details: { path: savedPath } } : {}),
          };
        });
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
          const request = object(params.request);
          const ref = string(request.ref);
          const run = ({ page }: { page: Page }, signal: AbortSignal, pwRef?: string) =>
            act(page, request, signal, manager.actionTimeoutMs, pwRef);
          return ref === undefined
            ? manager.withTab(owner, profile, id, signal, run)
            : manager.withRef(owner, profile, id, ref, signal, run);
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

async function act(page: Page, request: Record<string, unknown>, signal: AbortSignal, actionTimeoutMs: number, pwRef?: string): Promise<ToolExecutionResult> {
  const selector = string(request.selector);
  const timeout = number(request.timeoutMs);
  if (timeout !== undefined && timeout < 0) throw new Error("timeoutMs must be nonnegative");
  const options = { timeout, signal };
  const element = () => {
    if (pwRef) return page.getByRef(pwRef);
    if (selector) return page.locator(selector);
    throw new Error("ref or selector is required");
  };
  switch (request.kind) {
    case "click": await element().click(options); break;
    case "clickCoords": {
      const x = number(request.x), y = number(request.y);
      if (x === undefined || y === undefined) throw new Error("x and y are required");
      await page.mouse.click(x, y);
      break;
    }
    case "type": await element().pressSequentially(required(request.text, "text"), options); break;
    case "fill": await element().fill(required(request.text ?? request.value, "text"), options); break;
    case "press": {
      const key = required(request.key, "key");
      if (pwRef || selector) await element().press(key, options);
      else await page.keyboard.press(key);
      break;
    }
    case "hover": await element().hover(options); break;
    case "scrollIntoView": await element().scrollIntoViewIfNeeded(options); break;
    case "select": {
      const value = request.value;
      if (typeof value === "string" || (Array.isArray(value) && value.every((item) => typeof item === "string"))) {
        return result(await element().selectOption(value, options));
      }
      throw new Error("value must be a string or an array of strings");
    }
    case "wait":
      if (pwRef || selector) await element().waitFor({ state: "visible", ...options });
      else if (typeof request.text === "string") await page.getByText(request.text).first().waitFor(options);
      else if (timeout !== undefined) await delay(timeout, undefined, { signal });
      else throw new Error("wait requires ref, selector, text, or timeoutMs");
      break;
    case "evaluate": {
      // A truthy wrapper makes this a single evaluation even for undefined/false/zero results.
      const expression = `(${required(request.fn, "fn")}\n)`;
      const handle = await page.waitForFunction(async (source) => {
        const value: unknown = globalThis.eval(source);
        return [await (typeof value === 'function' ? value() : value)];
      }, expression, { signal, timeout: timeout ?? actionTimeoutMs });
      try {
        const value: unknown = await handle.jsonValue();
        if (!Array.isArray(value)) throw new Error("Invalid browser evaluation result");
        return result(value[0]);
      }
      finally { await handle.dispose().catch(() => undefined); }
    }
    default: throw new Error(`Unknown browser act kind: ${request.kind}`);
  }
  return result({ ok: true, url: page.url() });
}
