import { randomUUID } from "node:crypto";
import { errorMessage, isRecord, startTimer, type OodaTool, type ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import {
  createSseEventParser,
  pruneContextImages,
  streamResponsesTurn as streamSdkResponsesTurn,
  type ResponsesFunctionCall,
} from "@unblocklabs/ooda-sdk/responses";
export { createSseEventParser };
import {
  BrowserExecError,
  executeBrowserScript,
  type CapturedBrowserImage,
  type ExecuteBrowserScriptDeps,
} from "./exec.ts";
import { legacyProfileAlias } from "./manager.ts";
import { safePageUrl } from "./tool.ts";

export interface BrowserLiveConfig {
  enabled: boolean;
  baseUrl?: string;
  apiKey?: string;
  apiKeyEnv?: string;
  model: string;
  thinkingLevel: "minimal" | "low" | "medium" | "high";
  maxTurns: number;
  maxActions: number;
  maxDurationMs: number;
  execTimeoutMs: number;
  maxContextImages: number;
  maxResultChars: number;
  includeFinalScreenshot: boolean;
}

export interface ResolvedBrowserLiveEndpoint {
  baseUrl: string;
  apiKey: string;
  model: string;
  thinkingLevel: "minimal" | "low" | "medium" | "high";
}

function str(value: unknown): string | undefined {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : undefined;
}

function nonNegInt(value: unknown, fallback: number): number {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? Math.trunc(value) : fallback;
}

export function resolveBrowserLiveConfig(input?: Record<string, unknown>): BrowserLiveConfig {
  const raw = isRecord(input?.live) ? input.live : {};
  const thinkingRaw = str(raw.thinkingLevel);
  const thinkingLevel: BrowserLiveConfig["thinkingLevel"] =
    thinkingRaw === "minimal" || thinkingRaw === "low" || thinkingRaw === "medium" || thinkingRaw === "high"
      ? thinkingRaw
      : "low";
  return {
    enabled: raw.enabled !== false,
    baseUrl: str(raw.baseUrl),
    apiKey: str(raw.apiKey),
    apiKeyEnv: str(raw.apiKeyEnv),
    model: str(raw.model) ?? "gpt-6.3-astra",
    thinkingLevel,
    maxTurns: nonNegInt(raw.maxTurns, 25),
    maxActions: nonNegInt(raw.maxActions, 60),
    maxDurationMs: nonNegInt(raw.maxDurationMs, 180_000),
    execTimeoutMs: nonNegInt(raw.execTimeoutMs, 60_000),
    maxContextImages: nonNegInt(raw.maxContextImages, 2),
    maxResultChars: nonNegInt(raw.maxResultChars, 24_000),
    includeFinalScreenshot: raw.includeFinalScreenshot === true,
  };
}

export function resolveBrowserLiveEndpoint(
  cfg: BrowserLiveConfig,
  overrides: { model?: string; thinkingLevel?: BrowserLiveConfig["thinkingLevel"] } = {},
): ResolvedBrowserLiveEndpoint {
  const model = str(overrides.model) ?? cfg.model;
  const thinkingLevel = overrides.thinkingLevel ?? cfg.thinkingLevel;

  const envName = cfg.apiKeyEnv;
  let apiKey = cfg.apiKey;
  let fromCodexLbEnv = false;
  if (!apiKey && envName) {
    apiKey = str(process.env[envName]);
    fromCodexLbEnv = envName === "CODEX_LB_API_KEY";
    if (!apiKey) {
      throw new BrowserExecError(
        `Missing configured API key env "${envName}" for browser_live.`,
        { code: "LIVE_AUTH_MISSING", retrySafe: false },
      );
    }
  }
  if (!apiKey) {
    const codexKey = str(process.env.CODEX_LB_API_KEY);
    if (codexKey) {
      apiKey = codexKey;
      fromCodexLbEnv = true;
    } else {
      apiKey = str(process.env.OPENAI_API_KEY);
    }
  }
  if (!apiKey) {
    throw new BrowserExecError(
      `Missing API key for browser_live (set ${envName ?? "CODEX_LB_API_KEY or OPENAI_API_KEY"}, or configure plugins.ooda-browser.live.apiKey).`,
      { code: "LIVE_AUTH_MISSING", retrySafe: false },
    );
  }

  let baseUrl = cfg.baseUrl;
  if (!baseUrl) {
    if (fromCodexLbEnv) {
      baseUrl = str(process.env.CODEX_LB_BASE_URL) ?? "https://codex.unblocklabs.ai/backend-api/codex";
    } else {
      baseUrl = "https://api.openai.com/v1";
    }
  }

  return {
    baseUrl: baseUrl.replace(/\/+$/u, ""),
    apiKey,
    model,
    thinkingLevel,
  };
}

function buildBrowserMiniHarnessPrompt(): string {
  return [
    "You are an autonomous browser execution agent controlling a real Chrome tab via a fast JS code-mode sandbox (`exec`).",
    "Your goal is to complete the user's web task accurately in the fewest possible turns and verify the final state before calling `done`.",
    "",
    "TOOLS:",
    "- `exec({ code })`: Run an async JavaScript body with top-level `await` and `return`. Batch multiple related steps into ONE script whenever deterministic.",
    "- `done({ summary, verified_result })`: Call ONLY AFTER verifying the final DOM/URL/value from a previous `exec` output. NEVER call `exec` and `done` in the same turn.",
    "- `fail({ reason })`: Call only if the task is genuinely blocked (login/CAPTCHA/2FA/unreachable page/impossible requirement).",
    "",
    "AVAILABLE ASYNC GLOBALS INSIDE `exec`:",
    "- Navigation & tabs: `open(url?)`, `navigate(url)`, `tabs()`, `focus(targetId)`, `close(targetId?)`",
    "- Reading (PREFER `snapshot()` and `text()` — instant, zero vision cost, and read-only):",
    "  - `snapshot({ selector?, diff? })` -> accessibility tree with exact scoped refs (`[ref=t1.1.1g0_e12]`). Pass `diff: false` for a full snapshot.",
    "  - `text({ selector?, maxChars? })` -> visible `innerText` of `selector` (default `body`).",
    "  - `evaluate(fn)` -> run JS in page context (accepts a function like `evaluate(() => document.title)` or string; counts toward action budget).",
    "  - `console({ since?, all? })`, `downloads()`, `dialog(accept?, promptText?)`",
    "- Acting (accepts a snapshot ref string, CSS/Playwright selector string, or `{ ref | selector }`):",
    "  - `click(target)`, `clickCoords(x, y)`, `fill(target, value)`, `type(target, text)`, `press(key, target?)`, `hover(target)`, `scrollIntoView(target)`, `select(target, value)`, `wait(ms | target | { text, timeoutMs })`, `actBatch(requests)`, `sleep(ms)`, `waitFor(fn, timeoutMs?)`",
    "- Visual (use ONLY when layout/canvas/images matter): `screenshot({ fullPage?, format?, quality?, path? })`",
    "- Persistent JSON `state` object persists across `exec` calls (JSON-serializable values only — never store functions in `state`).",
    "",
    "WORKFLOW:",
    "1. Turn 1: Navigate (or inspect existing tab) and read the page with `snapshot({ diff: false })` or `evaluate()`/`text()` in ONE `exec` script.",
    "2. Batch deterministic form fills, clicks, and verification reads into ONE `exec` script whenever selectors or refs are known.",
    "3. After navigation or DOM mutation, call `snapshot({ diff: false })` or `text()`/`evaluate()` to confirm the final state before calling `done`.",
    "4. Never attempt to solve or bypass CAPTCHAs, bot challenges, or payment/auth walls — call `fail` immediately if blocked by one.",
  ].join("\n");
}

const BROWSER_LIVE_TOOLS = [
  {
    type: "function",
    name: "exec",
    description: "Execute an async JavaScript snippet in the browser sandbox. Supports top-level await and return.",
    parameters: {
      type: "object",
      required: ["code"],
      properties: {
        code: { type: "string", description: "Async JavaScript body to run against the active browser session." },
      },
    },
  },
  {
    type: "function",
    name: "done",
    description: "Signal that the browser task is complete and verified from prior exec() output. Never call in the same turn as exec().",
    parameters: {
      type: "object",
      required: ["summary"],
      properties: {
        summary: { type: "string", description: "Concise verified summary of what was accomplished." },
        verified_result: { description: "Optional exact verified value/data extracted from the page." },
      },
    },
  },
  {
    type: "function",
    name: "fail",
    description: "Signal that the browser task cannot be completed (e.g. login wall, CAPTCHA, broken site).",
    parameters: {
      type: "object",
      required: ["reason"],
      properties: {
        reason: { type: "string", description: "Clear explanation of the blocker." },
      },
    },
  },
] as const;

async function streamResponsesTurn(
  endpoint: ResolvedBrowserLiveEndpoint,
  body: Record<string, unknown>,
  outerSignal: AbortSignal,
  onFunctionCall: (call: ResponsesFunctionCall) => Promise<unknown>,
): Promise<{ text: string; calls: ResponsesFunctionCall[]; historyItems: Array<Record<string, unknown>> }> {
  const url = endpoint.baseUrl.endsWith("/responses") ? endpoint.baseUrl : `${endpoint.baseUrl}/responses`;
  return streamSdkResponsesTurn({
    url,
    apiKey: endpoint.apiKey,
    body,
    signal: outerSignal,
    onFunctionCall,
    includeMessages: true,
    makeError: (info) => {
      if (info.kind === "http") {
        return new BrowserExecError(`Browser live Responses API HTTP ${info.status}: ${info.body ?? ""}`, {
          code: info.code,
          retrySafe: info.retrySafe,
        });
      }
      if (info.kind === "empty_stream") {
        return new BrowserExecError("Browser live Responses API returned an empty stream", { code: info.code });
      }
      return new BrowserExecError(info.detail ?? "Browser live Responses stream failed", { code: info.code });
    },
  });
}

function clampText(text: string, maxChars: number): string {
  if (!(maxChars > 0) || text.length <= maxChars) return text;
  const head = Math.floor(maxChars * 0.75);
  const tail = Math.max(0, maxChars - head - 80);
  return `${text.slice(0, head)}\n... [truncated ${text.length - maxChars} chars] ...\n${tail > 0 ? text.slice(-tail) : ""}`;
}

export interface BrowserLivePilotOptions {
  goal: string;
  url?: string;
  profile?: string;
  targetId?: string;
  model?: string;
  thinkingLevel?: BrowserLiveConfig["thinkingLevel"];
  maxTurns?: number;
  maxActions?: number;
  maxDurationMs?: number;
  includeFinalScreenshot?: boolean;
  sessionId: string;
  workspace: string;
  signal?: AbortSignal;
}

export interface BrowserLivePilotResult {
  ok: boolean;
  model: string;
  summary: string;
  verifiedResult?: unknown;
  turns: number;
  actions: number;
  screenshots: number;
  targetId?: string;
  url?: string;
  durationMs: number;
  finalImage?: CapturedBrowserImage;
  error?: string;
  code?: string;
}

export async function runBrowserCodeModeMiniHarness(
  deps: ExecuteBrowserScriptDeps & { liveConfig: BrowserLiveConfig },
  opts: BrowserLivePilotOptions,
): Promise<BrowserLivePilotResult> {
  const startedAt = Date.now();
  const cfg = deps.liveConfig;
  if (!cfg.enabled) {
    throw new BrowserExecError("browser_live is disabled in ooda-browser config (live.enabled = false).", {
      code: "LIVE_DISABLED",
      retrySafe: false,
    });
  }

  const endpoint = resolveBrowserLiveEndpoint(cfg, {
    model: opts.model,
    thinkingLevel: opts.thinkingLevel,
  });

  const clampLimit = (requested: number | undefined, operatorCap: number): number => {
    if (requested === undefined) return operatorCap;
    const n = Math.max(0, Math.trunc(requested));
    if (operatorCap === 0) return n;
    if (n === 0) return operatorCap;
    return Math.min(n, operatorCap);
  };

  const maxTurns = clampLimit(opts.maxTurns, cfg.maxTurns);
  const maxActions = clampLimit(opts.maxActions, cfg.maxActions);
  const maxDurationMs = clampLimit(opts.maxDurationMs, cfg.maxDurationMs);
  const includeFinalScreenshot = opts.includeFinalScreenshot ?? cfg.includeFinalScreenshot;

  const deadlineAc = new AbortController();
  let cancelDeadline = () => {};
  if (maxDurationMs > 0) {
    cancelDeadline = startTimer(maxDurationMs, () => {
      deadlineAc.abort(new BrowserExecError(`browser_live timed out after ${maxDurationMs}ms`, {
        code: "LIVE_TIMEOUT",
        retrySafe: false,
      }));
    });
  }
  const signal = opts.signal ? AbortSignal.any([opts.signal, deadlineAc.signal]) : deadlineAc.signal;

  // Keep the leading system prompt in input[0] (role: "developer", NO top-level instructions)
  // and bind sticky session_id === prompt_cache_key for 99.9% KV cache hit via codex-lb.
  const cacheKey = `ooda-browser-live-${randomUUID().slice(0, 12)}`;
  const input: Array<Record<string, unknown>> = [
    { role: "developer", content: buildBrowserMiniHarnessPrompt() },
    {
      role: "user",
      content: [
        `GOAL: ${opts.goal}`,
        ...(opts.url ? [`START_URL: ${opts.url}`] : []),
        ...(opts.profile ? [`PROFILE: ${opts.profile}`] : []),
        ...(opts.targetId ? [`TARGET_ID: ${opts.targetId}`] : []),
      ].join("\n"),
    },
  ];

  const effort = endpoint.thinkingLevel === "minimal" ? "low" : endpoint.thinkingLevel;
  let turns = 0;
  let totalActions = 0;
  let totalScreenshots = 0;
  let activeTargetId = opts.targetId;
  let lastUrl = opts.url;
  let lastImage: CapturedBrowserImage | undefined;
  let textOnlyRetries = 0;
  let terminal: { ok: boolean; summary: string; verifiedResult?: unknown; error?: string; code?: string } | undefined;

  try {
    while (!signal.aborted && !terminal) {
      if (maxTurns > 0 && turns >= maxTurns) {
        const msg = `browser_live reached maxTurns limit (${maxTurns})`;
        terminal = { ok: false, summary: msg, error: msg, code: "LIVE_TURN_LIMIT" };
        break;
      }
      turns += 1;
      pruneContextImages(input, cfg.maxContextImages);

      let execRanInTurn = false;
      const pendingImages: CapturedBrowserImage[] = [];

      const turn = await streamResponsesTurn(
        endpoint,
        {
          model: endpoint.model,
          input,
          tools: BROWSER_LIVE_TOOLS,
          parallel_tool_calls: false,
          stream: true,
          store: false,
          prompt_cache_key: cacheKey,
          reasoning: { effort },
          include: ["reasoning.encrypted_content"],
        },
        signal,
        async (call) => {
          if (terminal) return undefined;
          if (call.name === "done") {
            if (execRanInTurn) {
              return {
                ok: false,
                code: "VERIFY_BEFORE_DONE",
                error: "Cannot call done() in the same turn as exec(). Inspect the exec() output first, then call done() in the next turn.",
              };
            }
            const summary = str(call.args.summary) ?? "Completed";
            terminal = {
              ok: true,
              summary,
              ...(call.args.verified_result !== undefined ? { verifiedResult: call.args.verified_result } : {}),
            };
            return { ok: true, status: "done" };
          }
          if (call.name === "fail") {
            const reason = str(call.args.reason) ?? "Failed";
            terminal = { ok: false, summary: reason, error: reason, code: "LIVE_FAILED" };
            return { ok: false, status: "failed", reason };
          }
          if (call.name === "exec") {
            const code = str(call.args.code);
            if (!code) return { ok: false, error: "exec requires non-empty code" };
            execRanInTurn = true;
            // Pass remaining mutation budget (undefined = unlimited; 0 = exhausted, read-only verification ops still allowed).
            const remainingActions = maxActions > 0 ? Math.max(0, maxActions - totalActions) : undefined;
            const run = await executeBrowserScript(deps, {
              code,
              sessionId: opts.sessionId,
              workspace: opts.workspace,
              profile: opts.profile,
              targetId: activeTargetId,
              timeoutMs: cfg.execTimeoutMs,
              maxActions: remainingActions,
              signal,
            });
            totalActions += run.actions;
            activeTargetId = run.activeTargetId;
            if (run.url) lastUrl = run.url;
            if (run.images.length > 0) {
              totalScreenshots += run.images.length;
              lastImage = run.images.at(-1);
              pendingImages.push(...run.images);
            }
            if (!run.ok && run.errorCode === "BROWSER_ACTION_LIMIT") {
              const msg = `browser_live reached maxActions limit (${maxActions})`;
              terminal = { ok: false, summary: msg, error: msg, code: "LIVE_ACTION_LIMIT" };
            }
            const rawPayload = JSON.stringify({
              ok: run.ok,
              actions: run.actions,
              durationMs: run.durationMs,
              ...(run.activeTargetId ? { targetId: run.activeTargetId } : {}),
              ...(run.url ? { url: run.url } : {}),
              ...(run.value !== undefined ? { result: run.value } : {}),
              ...(run.logs.length > 0 ? { logs: run.logs } : {}),
              ...(run.images.length > 0 ? { frameIds: run.images.map((i) => i.frameId) } : {}),
              ...(!run.ok ? { error: run.error, ...(run.errorCode ? { code: run.errorCode } : {}) } : {}),
            });
            return clampText(rawPayload, cfg.maxResultChars);
          }
          return { ok: false, error: `Unknown tool: ${call.name}` };
        },
      );

      for (const item of turn.historyItems) input.push(item);

      if (pendingImages.length > 0 && !terminal) {
        const parts: Array<Record<string, unknown>> = [
          { type: "input_text", text: `Attached ${pendingImages.length} screenshot(s) from exec(): ${pendingImages.map((i) => i.frameId).join(", ")}` },
        ];
        for (const img of pendingImages) {
          parts.push({
            type: "input_image",
            image_url: `data:${img.mimeType};base64,${img.bytes.toString("base64")}`,
          });
        }
        input.push({ role: "user", content: parts });
      }

      if (terminal) break;

      if (turn.calls.length === 0) {
        textOnlyRetries += 1;
        if (textOnlyRetries >= 2) {
          const msg = turn.text || "Model stopped calling tools without calling done() or fail()";
          terminal = { ok: false, summary: msg, error: msg, code: "LIVE_NO_TOOL_CALL" };
          break;
        }
        input.push({
          role: "user",
          content: "Call `exec({ code })` to act/verify, or call `done({ summary, verified_result })` / `fail({ reason })`.",
        });
      } else {
        textOnlyRetries = 0;
      }
    }
  } catch (err) {
    const code = err instanceof BrowserExecError && err.code
      ? err.code
      : opts.signal?.aborted
        ? "LIVE_ABORTED"
        : deadlineAc.signal.aborted
          ? "LIVE_TIMEOUT"
          : "LIVE_ERROR";
    const msg = errorMessage(err);
    terminal = { ok: false, summary: msg, error: msg, code };
  } finally {
    cancelDeadline();
  }

  let finalImage = lastImage;
  if (includeFinalScreenshot && activeTargetId && !opts.signal?.aborted) {
    const freshImage = await deps.manager.withTab(opts.sessionId, opts.profile, activeTargetId, opts.signal, async ({ page }, actionSignal) => {
      const format = deps.manager.screenshotFormat;
      const quality = deps.manager.screenshotQuality;
      const bytes = await page.screenshot({
        type: format,
        ...(format === "jpeg" ? { quality } : {}),
        signal: actionSignal,
      });
      return {
        frameId: "bf_final",
        bytes,
        mimeType: format === "jpeg" ? "image/jpeg" : "image/png",
        format,
        url: safePageUrl(page),
      };
    }).catch(() => undefined);
    if (freshImage) finalImage = freshImage;
  }

  const final = terminal ?? {
    ok: false,
    summary: signal.aborted ? "browser_live aborted" : "browser_live ended without terminal tool call",
    error: signal.aborted ? errorMessage(signal.reason) : "Ended without done()/fail()",
    code: deadlineAc.signal.aborted ? "LIVE_TIMEOUT" : "LIVE_ABORTED",
  };

  return {
    ok: final.ok,
    model: endpoint.model,
    summary: final.summary,
    ...(final.verifiedResult !== undefined ? { verifiedResult: final.verifiedResult } : {}),
    turns,
    actions: totalActions,
    screenshots: totalScreenshots + (finalImage && finalImage !== lastImage ? 1 : 0),
    ...(activeTargetId ? { targetId: activeTargetId } : {}),
    ...(lastUrl ? { url: lastUrl } : {}),
    durationMs: Date.now() - startedAt,
    ...(finalImage ? { finalImage } : {}),
    ...(!final.ok ? { error: final.error ?? final.summary, code: final.code } : {}),
  };
}

export function createBrowserLiveTool(deps: ExecuteBrowserScriptDeps & { liveConfig: BrowserLiveConfig }): OodaTool {
  const profiles = deps.manager.profiles();
  const names = profiles.map(({ name }) => name);
  const fallback = profiles.find((profile) => profile.default)!.name;
  const aliased = !names.includes(legacyProfileAlias);

  return {
    name: "browser_live",
    label: "Browser Live",
    description:
      "Delegate a multi-step browser workflow to a fast, self-contained Browser Mini Code-Mode Harness (`gpt-6.3-astra` default, 99.9% KV-cache hit, zero outer whisperer/memory overhead). " +
      "Give a clear `goal` (and optional `url` / `profile` / `targetId`) and it autonomously navigates, reads DOM/accessibility snapshots, fills/clicks/evaluates in batched JS, verifies the result, and returns the verified answer in ONE outer tool call.",
    parameters: {
      type: "object",
      required: ["goal"],
      properties: {
        goal: { type: "string", description: "Clear browser goal and exact data/outcome to verify and return." },
        url: { type: "string", description: "Optional starting URL to open or navigate to." },
        profile: {
          type: "string",
          enum: aliased ? [...names, legacyProfileAlias] : names,
          description: `Browser profile (default: ${fallback}).`,
        },
        targetId: { type: "string", description: "Optional existing tab targetId to operate on." },
        model: { type: "string", description: `Optional model override (default: ${deps.liveConfig.model}).` },
        thinkingLevel: { type: "string", enum: ["minimal", "low", "medium", "high"], description: "Reasoning effort for the mini-harness worker (default: low)." },
        maxTurns: { type: "integer", minimum: 0, description: "Max mini-harness turns (0 = unlimited)." },
        maxActions: { type: "integer", minimum: 0, description: "Max mutating browser actions (0 = unlimited)." },
        maxDurationMs: { type: "integer", minimum: 0, description: "Max wall-clock duration in ms (0 = unlimited)." },
        includeFinalScreenshot: { type: "boolean", description: "Attach a final screenshot even if the worker verified purely via DOM/AX (default: false)." },
      },
    },
    async execute(params, ctx): Promise<ToolExecutionResult> {
      const goal = str(params.goal);
      if (!goal) throw new Error("goal is required");
      const thinkingRaw = str(params.thinkingLevel);
      const thinkingLevel =
        thinkingRaw === "minimal" || thinkingRaw === "low" || thinkingRaw === "medium" || thinkingRaw === "high"
          ? thinkingRaw
          : undefined;

      const res = await runBrowserCodeModeMiniHarness(deps, {
        goal,
        url: str(params.url),
        profile: str(params.profile),
        targetId: str(params.targetId),
        model: str(params.model),
        thinkingLevel,
        maxTurns: typeof params.maxTurns === "number" ? params.maxTurns : undefined,
        maxActions: typeof params.maxActions === "number" ? params.maxActions : undefined,
        maxDurationMs: typeof params.maxDurationMs === "number" ? params.maxDurationMs : undefined,
        includeFinalScreenshot: typeof params.includeFinalScreenshot === "boolean" ? params.includeFinalScreenshot : undefined,
        sessionId: ctx.sessionId,
        workspace: ctx.workspace,
        signal: ctx.signal,
      });

      const payload: Record<string, unknown> = {
        ok: res.ok,
        model: res.model,
        summary: res.summary,
        ...(res.verifiedResult !== undefined ? { verifiedResult: res.verifiedResult } : {}),
        turns: res.turns,
        actions: res.actions,
        screenshots: res.screenshots,
        durationMs: res.durationMs,
        ...(res.targetId ? { targetId: res.targetId } : {}),
        ...(res.url ? { url: res.url } : {}),
        ...(!res.ok ? { error: res.error, ...(res.code ? { code: res.code } : {}) } : {}),
      };

      const content: ToolExecutionResult["content"] = [
        { type: "text", text: JSON.stringify(payload) },
        ...(res.finalImage ? [{
          type: "image" as const,
          data: res.finalImage.bytes.toString("base64"),
          mimeType: res.finalImage.mimeType,
        }] : []),
      ];

      return {
        content,
        details: payload,
        structuredContent: payload,
        ...(!res.ok ? { isError: true } : {}),
      };
    },
  };
}
