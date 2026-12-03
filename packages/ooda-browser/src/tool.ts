import path from "node:path";
import type { OodaTool, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import type { BrowserManager } from "./manager.ts";

const actions = ["status", "start", "stop", "profiles", "tabs", "open", "focus", "close", "navigate",
  "snapshot", "screenshot", "console", "text", "pdf", "act"] as const;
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

function withTimeout<T>(operation: Promise<T>, timeout: number): Promise<T> {
  if (timeout === 0) return operation;
  let timer: ReturnType<typeof setTimeout>;
  return Promise.race([operation, new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`Browser evaluation timed out after ${timeout} ms`)), timeout);
  })]).finally(() => clearTimeout(timer));
}

export function createBrowserTool(manager: BrowserManager): OodaTool {
  return {
    name: "browser",
    label: "Browser",
    description: "Manage this session's tabs in a shared Chrome profile. Use snapshot to find element refs, then act on them in the same document. Stop closes this session's tabs.",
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
      ctx.signal?.throwIfAborted();
      const owner = ctx.sessionId;
      const profile = string(params.profile);
      const id = string(params.targetId);
      const url = string(params.targetUrl) ?? string(params.url);
      const savedPath = string(params.path) ? path.resolve(ctx.workspace, required(params.path, "path")) : undefined;
      switch (params.action) {
        case "status": return result(await manager.status(profile));
        case "start": return result(await manager.start(profile));
        case "stop":
          await manager.closeSession(owner, profile);
          return result(await manager.status(profile));
        case "profiles": return result(await manager.profiles());
        case "tabs": return result(await manager.tabs(owner, profile));
        case "open": return result(await manager.open(owner, url, profile));
        case "focus": return result(await manager.focus(owner, id, profile));
        case "close": return result(await manager.close(owner, id, profile));
        case "snapshot": return result(await manager.snapshot(owner, id, profile));
        case "navigate": return result(await manager.navigate(owner, required(url, "url"), id, profile));
        case "screenshot": return manager.withTab(owner, profile, id, async ({ page }) => {
          const image = await page.screenshot({ type: "png", path: savedPath, fullPage: params.fullPage === true });
          return {
            content: [{ type: "image", data: image.toString("base64"), mimeType: "image/png" }],
            ...(savedPath ? { details: { path: savedPath } } : {}),
          };
        });
        case "console": return manager.withTab(owner, profile, id, async ({ messages }) => result(messages));
        case "text": return manager.withTab(owner, profile, id, async ({ page }) => result(await page.locator("body").innerText()));
        case "pdf": return manager.withTab(owner, profile, id, async ({ page }) => {
          const file = required(savedPath, "path");
          await page.pdf({ path: file });
          return result({ path: file });
        });
        case "act": return manager.withTab(owner, profile, id, async ({ page, refs }) => {
          const request = object(params.request);
          const ref = string(request.ref);
          const selector = string(request.selector);
          const timeout = number(request.timeoutMs);
          if (timeout !== undefined && timeout < 0) throw new Error("timeoutMs must be nonnegative");
          const element = () => {
            if (ref) {
              const entry = refs.get(ref);
              if (!entry || entry.url !== page.url()) throw new Error(`Missing or stale browser ref ${ref}; take a new snapshot`);
              return page.getByRole(entry.role, { name: entry.name, exact: true }).nth(entry.nth);
            }
            if (selector) return page.locator(selector);
            throw new Error("ref or selector is required");
          };
          switch (request.kind) {
            case "click": await element().click({ timeout }); break;
            case "clickCoords": {
              const x = number(request.x), y = number(request.y);
              if (x === undefined || y === undefined) throw new Error("x and y are required");
              await page.mouse.click(x, y);
              break;
            }
            case "type": await element().pressSequentially(required(request.text, "text"), { timeout }); break;
            case "fill": await element().fill(required(request.text ?? request.value, "text"), { timeout }); break;
            case "press": {
              const key = required(request.key, "key");
              if (ref || selector) await element().press(key, { timeout });
              else await page.keyboard.press(key);
              break;
            }
            case "hover": await element().hover({ timeout }); break;
            case "scrollIntoView": await element().scrollIntoViewIfNeeded({ timeout }); break;
            case "select": {
              const value = request.value;
              if (typeof value === "string" || (Array.isArray(value) && value.every((item) => typeof item === "string"))) {
                return result(await element().selectOption(value, { timeout }));
              }
              throw new Error("value must be a string or an array of strings");
            }
            case "wait":
              if (ref || selector) await element().waitFor({ state: "visible", timeout });
              else if (typeof request.text === "string") await page.getByText(request.text).first().waitFor({ timeout });
              else if (timeout !== undefined) await page.waitForTimeout(timeout);
              else throw new Error("wait requires ref, selector, text, or timeoutMs");
              break;
            case "evaluate": {
              const expression = `(${required(request.fn, "fn")}\n)`;
              const value = await withTimeout(page.evaluate(`(() => {
                const result = ${expression};
                return typeof result === 'function' ? result() : result;
              })()`), timeout ?? 10_000);
              return result(value);
            }
            default: throw new Error(`Unknown browser act kind: ${request.kind}`);
          }
          return result({ ok: true, url: page.url() });
        });
        default: throw new Error(`Unknown browser action: ${params.action}`);
      }
    },
  };
}
