import { randomUUID } from "node:crypto";
import { errorMessage, isRecord, type OodaTool, type ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import {
  pruneContextImages,
  streamResponsesTurn,
  type ResponsesFunctionCall,
  type ResponsesTurnResult,
} from "@unblocklabs/ooda-sdk/responses";
import { vncActive, type LivePilotMode, type LiveProvider, type LiveThinkingLevel, type MacosConfig, type MacosLiveConfig } from "./config.ts";
import { sleep, startDeadline } from "./deadline.ts";
import { assertWindowFrameCurrent, isWindowFrame, parseRunningApps, probeFrontmostState, type FrontmostInfo } from "./desktop.ts";
import { FrameStore, PeekabooError, type CaptureFrame, type CapturedScreen, type CaptureOptions, type MacDriver, type Transport, type UiReadout } from "./driver.ts";
import { vncDisabledError } from "./errors.ts";
import { executeMacosScript, MacosExecRuntime } from "./exec.ts";
import { AdaptiveFramePump, type AdaptivePumpStats, type LiveFrameEvent } from "./live-capture.ts";
import {
  checkAppPolicy,
  checkResolvedAppPolicy,
  diffUiReadout,
  explicitVia,
  filterUiReadout,
  formatFrameHeader,
  framesToolResult,
  keyOptsFor,
  parseTransport,
  pasteTypesOverVnc,
  pasteWithTransport,
  resolveUiElement,
  runFileDialog,
  settleAfterAction,
  splitKeys,
  typeWithTransport,
  viaOpt,
  type MacosToolDeps,
} from "./shared.ts";
import { nonNegInt, num, posInt, str } from "./values.ts";

const DEFAULT_GEMINI_LIVE_MODEL = "gemini-4-live";
const DEFAULT_GEMINI_LIVE_WS_BASE = "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";
const DEFAULT_OPENAI_RESPONSES_MODEL = "gpt-6.1-terra";
const DEFAULT_OPENAI_CODE_MODEL = "gpt-6.3-astra";
const DEFAULT_CODEX_LB_BASE = "https://codex.unblocklabs.ai/backend-api/codex";
const DEFAULT_OPENAI_PUBLIC_BASE = "https://api.openai.com/v1";

export interface LivePilotRequest {
  goal: string;
  app?: string;
  mode?: "frontmost" | "window" | "screen";
  pilotMode?: LivePilotMode;
  provider?: Exclude<LiveProvider, "auto">;
  model?: string;
  thinkingLevel?: LiveThinkingLevel;
  maxDurationMs?: number;
  maxActions?: number;
  via?: Transport;
  workspace?: string;
}

export interface LiveActionReceipt {
  seq: number;
  tool: string;
  ok: boolean;
  ms: number;
  detail?: unknown;
  error?: string;
}

export interface LivePilotResult {
  ok: boolean;
  provider: Exclude<LiveProvider, "auto">;
  model: string;
  summary: string;
  verifiedResult?: unknown;
  actions: number;
  durationMs: number;
  frames: AdaptivePumpStats;
  transcript?: string;
  receipts: LiveActionReceipt[];
  finalFrame?: CaptureFrame;
  finalScreen?: CapturedScreen;
  finalProtectedAuth: boolean;
  error?: string;
  code?: string;
}

interface ResolvedLiveEndpoint {
  provider: Exclude<LiveProvider, "auto">;
  model: string;
  baseUrl: string;
  apiKey: string;
  thinkingLevel: LiveThinkingLevel;
}

function envVal(name?: string): string | undefined {
  if (!name) return undefined;
  const v = process.env[name]?.trim();
  return v ? v : undefined;
}

/**
 * Resolve provider, API key, base URL, and model without EVER sending one vendor's configured key/baseUrl/model
 * to another vendor when the caller overrides `provider`.
 */
export function resolveLiveEndpoint(
  live: MacosLiveConfig,
  override: { provider?: Exclude<LiveProvider, "auto">; pilotMode?: LivePilotMode; model?: string; thinkingLevel?: LiveThinkingLevel } = {},
): ResolvedLiveEndpoint {
  const configuredProvider = live.provider;
  const requested = override.provider ?? configuredProvider;

  // Infer ownership of a literal live.apiKey when configuredProvider === "auto" without ever leaking across vendors.
  let inferredLiteralOwner: Exclude<LiveProvider, "auto"> | undefined;
  if (live.apiKey && configuredProvider === "auto") {
    if (live.baseUrl && /^wss?:/iu.test(live.baseUrl)) inferredLiteralOwner = "gemini-live";
    else if (live.baseUrl && /^https?:/iu.test(live.baseUrl)) inferredLiteralOwner = "openai-responses";
    else if (live.apiKeyEnv && /gemini|google/i.test(live.apiKeyEnv)) inferredLiteralOwner = "gemini-live";
    else if (live.apiKeyEnv && /openai|codex/i.test(live.apiKeyEnv)) inferredLiteralOwner = "openai-responses";
    else if (live.apiKey.startsWith("AIza") || live.apiKey.startsWith("AQ.")) inferredLiteralOwner = "gemini-live";
    else if (live.apiKey.startsWith("sk-")) inferredLiteralOwner = "openai-responses";
    else {
      throw new PeekabooError(
        'When setting a literal live.apiKey with provider: "auto", specify live.provider ("gemini-live" or "openai-responses") explicitly so credentials are never sent to the wrong vendor.',
        { code: "LIVE_AMBIGUOUS_PROVIDER", retrySafe: false, mutationDispatched: false },
      );
    }
  }

  const envIsGemini = Boolean(live.apiKeyEnv && /gemini|google/i.test(live.apiKeyEnv));
  const envIsOpenAi = Boolean(live.apiKeyEnv && !envIsGemini);

  const geminiConfigKey = configuredProvider === "gemini-live"
    ? (live.apiKey ?? envVal(live.apiKeyEnv))
    : configuredProvider === "auto"
      ? (inferredLiteralOwner === "gemini-live" ? live.apiKey : undefined) ?? (envIsGemini ? envVal(live.apiKeyEnv) : undefined)
      : undefined;
  const openaiConfigKey = configuredProvider === "openai-responses"
    ? (live.apiKey ?? envVal(live.apiKeyEnv))
    : configuredProvider === "auto"
      ? (inferredLiteralOwner === "openai-responses" ? live.apiKey : undefined) ?? (envIsOpenAi ? envVal(live.apiKeyEnv) : undefined)
      : undefined;

  const geminiKey = geminiConfigKey ?? envVal("GEMINI_API_KEY");
  const codexLbKey = envVal("CODEX_LB_API_KEY");
  const publicOpenAiKey = envVal("OPENAI_API_KEY");
  const openaiKey = openaiConfigKey ?? codexLbKey ?? publicOpenAiKey;

  const requestedPilotMode = override.pilotMode ?? live.pilotMode;
  let provider: Exclude<LiveProvider, "auto">;
  if (requested === "gemini-live" || requested === "openai-responses") {
    provider = requested;
  } else if (inferredLiteralOwner) {
    provider = inferredLiteralOwner;
  } else if (requestedPilotMode === "code" && openaiKey) {
    // Code-mode mini harness uses OpenAI Responses SSE; prefer openai-responses when both keys are present.
    provider = "openai-responses";
  } else if (geminiKey) {
    provider = "gemini-live";
  } else if (openaiKey) {
    provider = "openai-responses";
  } else {
    throw new PeekabooError(
      "No live VLM API key found. Set GEMINI_API_KEY (for gemini-4-live) or CODEX_LB_API_KEY / OPENAI_API_KEY (for openai-responses), or configure live.apiKeyEnv.",
      { code: "LIVE_NO_CREDENTIALS", retrySafe: false, mutationDispatched: false },
    );
  }

  const matchesConfigured = configuredProvider === provider || configuredProvider === "auto";
  const apiKey = provider === "gemini-live" ? geminiKey : openaiKey;

  if (!apiKey) {
    const expectedEnv = provider === "gemini-live"
      ? (configuredProvider === "gemini-live" ? (live.apiKeyEnv ?? "GEMINI_API_KEY") : "GEMINI_API_KEY")
      : (configuredProvider === "openai-responses" ? (live.apiKeyEnv ?? "CODEX_LB_API_KEY or OPENAI_API_KEY") : "CODEX_LB_API_KEY or OPENAI_API_KEY");
    throw new PeekabooError(`Missing API key for live provider "${provider}" (expected ${expectedEnv}).`, {
      code: "LIVE_NO_CREDENTIALS", retrySafe: false, mutationDispatched: false,
    });
  }

  const configuredBaseMatches = Boolean(
    live.baseUrl && (
      configuredProvider === provider
      || (configuredProvider === "auto" && ((provider === "gemini-live") === /^wss?:/iu.test(live.baseUrl)))
    ),
  );
  const configuredModelMatches = Boolean(live.model && matchesConfigured && !override.provider);

  const effectivePilotMode: LivePilotMode = provider === "gemini-live"
    ? "visual"
    : (override.pilotMode ?? live.pilotMode ?? "code");
  const defaultOpenAiModel = effectivePilotMode === "code" ? DEFAULT_OPENAI_CODE_MODEL : DEFAULT_OPENAI_RESPONSES_MODEL;
  const model = override.model?.trim()
    || (configuredModelMatches ? live.model! : undefined)
    || (provider === "gemini-live" ? DEFAULT_GEMINI_LIVE_MODEL : defaultOpenAiModel);

  const usingCodexLbKey = provider === "openai-responses" && (
    live.apiKeyEnv === "CODEX_LB_API_KEY"
    || (Boolean(codexLbKey) && apiKey === codexLbKey)
  );

  let baseUrl: string;
  if (configuredBaseMatches && live.baseUrl) {
    baseUrl = live.baseUrl;
  } else if (provider === "gemini-live") {
    baseUrl = DEFAULT_GEMINI_LIVE_WS_BASE;
  } else if (usingCodexLbKey) {
    baseUrl = envVal("CODEX_LB_BASE_URL") || DEFAULT_CODEX_LB_BASE;
  } else {
    baseUrl = envVal("OPENAI_BASE_URL") || DEFAULT_OPENAI_PUBLIC_BASE;
  }

  const thinkingLevel = override.thinkingLevel ?? live.thinkingLevel;
  return { provider, model, baseUrl, apiKey, thinkingLevel };
}

/** Treat operator config caps (> 0) as ceilings that a tool caller may tighten, never raise or disable (0). */
function clampLimit(requested: number | undefined, configured: number): number {
  if (configured > 0) {
    if (requested === undefined || requested <= 0) return configured;
    return Math.min(requested, configured);
  }
  return requested !== undefined && requested > 0 ? requested : 0;
}

type LiveCoordSpace = "pixels" | "normalized-1000";

function buildLiveSystemPrompt(goal: string, targetApp?: string, coordSpace: LiveCoordSpace = "pixels"): string {
  const coordRule = coordSpace === "normalized-1000"
    ? "1. All click/drag/scroll coordinates (x, y) MUST be normalized integers from 0 to 1000 on the LATEST video frame (x: 0=left edge..1000=right edge, y: 0=top edge..1000=bottom edge). Never pass pixel dimensions or frame_id."
    : "1. Every screenshot header gives exact image dimensions (WxH px) and logical bounds. All click/drag/scroll coordinates (x, y) MUST be exact pixel coordinates in the LATEST screenshot.";
  return [
    "You are a fast, precise macOS desktop operator piloting a live Mac via real-time visual frames and native desktop tools.",
    "RULES:",
    coordRule,
    "2. Prefer instant native AX tools when working in standard macOS apps (`ax_press_batch` for multi-button keypads/toolbars, `ax_set_value` for direct text fields/areas, `ax_menu` for menu bar items), `click_batch` for pixel bursts, `click_element` for single labeled controls, atomic `paste` for formulas/TSV, `focus_window` for multi-window switching, and `file_dialog` for Save/Open sheets.",
    "3. Never guess that an action succeeded—verify the visible result on the updated frame or via `read_ui` before calling `done`.",
    "4. If a protected macOS auth/Keychain prompt appears, wait for the Screen Sharing (`source=vnc`) frame before acting on it.",
    "5. As soon as the goal is completely achieved and verified, immediately call `done` with a concise summary and `verified_result`. If blocked unrecoverably, call `fail`.",
    coordSpace === "normalized-1000"
      ? "6. SILENT OPERATOR MODE: Do NOT narrate, explain, or speak aloud before or between tool calls—emit tool calls immediately with zero spoken commentary."
      : "",
    targetApp ? `Target application hint: ${targetApp}` : "",
    `GOAL: ${goal}`,
  ].filter(Boolean).join("\n");
}

interface LiveToolDef {
  name: string;
  description: string;
  parameters: Record<string, unknown>;
}

const LIVE_TOOLS: readonly LiveToolDef[] = [
  {
    name: "click",
    description: "Click at exact pixel coordinates (x, y) of the latest screenshot frame (or explicit frame_id).",
    parameters: {
      type: "object",
      required: ["x", "y"],
      properties: {
        x: { type: "number", description: "X pixel in the screenshot." },
        y: { type: "number", description: "Y pixel in the screenshot." },
        frame_id: { type: "string", description: "Optional frameId the coordinates were read from." },
        button: { type: "string", enum: ["left", "right", "middle"] },
        count: { type: "number", description: "1=single, 2=double, 3=triple." },
      },
    },
  },
  {
    name: "click_batch",
    description: "Click a fast sequence of pixel points on the latest frame with one up-front window fence (ideal for keypads, toolbars, and multi-button sequences).",
    parameters: {
      type: "object",
      required: ["points"],
      properties: {
        points: {
          type: "array",
          items: {
            type: "object",
            required: ["x", "y"],
            properties: {
              x: { type: "number" },
              y: { type: "number" },
            },
          },
        },
        frame_id: { type: "string" },
        quiet_ms: { type: "number", description: "Optional delay between clicks in ms." },
      },
    },
  },
  {
    name: "click_element",
    description: "Click a native macOS UI control by its visible label/query (and optional role) using exact Accessibility bounds.",
    parameters: {
      type: "object",
      required: ["query"],
      properties: {
        query: { type: "string", description: "Visible button/control label or text." },
        role: { type: "string", description: "Optional role filter (e.g. button, textfield)." },
        app: { type: "string", description: "Optional target app name." },
      },
    },
  },
  {
    name: "ax_press_batch",
    description: "Press a sequence of native macOS UI controls by label in ONE ~20ms Accessibility call (ideal for Calculator keypads, dialogs, toolbars).",
    parameters: {
      type: "object",
      required: ["targets"],
      properties: {
        targets: { type: "array", items: { type: "string" }, description: "Ordered list of button/control labels to press." },
        app: { type: "string", description: "Optional target app name." },
      },
    },
  },
  {
    name: "ax_set_value",
    description: "Instantly replace the full text value of the focused or named native macOS text area/field via Accessibility (~2ms, no clipboard mutation).",
    parameters: {
      type: "object",
      required: ["value"],
      properties: {
        value: { type: "string", description: "Exact text to set." },
        target: { type: "string", description: "Optional label/query of the text field." },
        app: { type: "string", description: "Optional target app name." },
      },
    },
  },
  {
    name: "ax_menu",
    description: "Directly invoke a macOS menu bar item by path (e.g. ['File', 'Save'] or ['Format', 'Make Plain Text']).",
    parameters: {
      type: "object",
      required: ["path"],
      properties: {
        path: { type: "array", items: { type: "string" }, description: "Menu path from top-level menu title to leaf item." },
        app: { type: "string", description: "Optional target app name." },
      },
    },
  },
  {
    name: "drag",
    description: "Drag from (from_x, from_y) to (to_x, to_y) in latest screenshot pixels.",
    parameters: {
      type: "object",
      required: ["from_x", "from_y", "to_x", "to_y"],
      properties: {
        from_x: { type: "number" },
        from_y: { type: "number" },
        to_x: { type: "number" },
        to_y: { type: "number" },
        frame_id: { type: "string" },
        duration_ms: { type: "number" },
      },
    },
  },
  {
    name: "scroll",
    description: "Scroll up/down/left/right, optionally at (x, y) in latest screenshot pixels.",
    parameters: {
      type: "object",
      required: ["direction"],
      properties: {
        direction: { type: "string", enum: ["up", "down", "left", "right"] },
        amount: { type: "number" },
        x: { type: "number" },
        y: { type: "number" },
        frame_id: { type: "string" },
      },
    },
  },
  {
    name: "key",
    description: "Press one or more key chords (e.g. 'cmd+n', 'shift+cmd+t', 'Return', 'cmd+s').",
    parameters: {
      type: "object",
      required: ["keys"],
      properties: {
        keys: { type: "string", description: "Space-separated key chord(s)." },
      },
    },
  },
  {
    name: "type",
    description: "Type text via synthetic keyboard events.",
    parameters: {
      type: "object",
      required: ["text"],
      properties: {
        text: { type: "string" },
      },
    },
  },
  {
    name: "paste",
    description: "Atomically paste exact text (preserving tabs, newlines, and formulas).",
    parameters: {
      type: "object",
      required: ["text"],
      properties: {
        text: { type: "string" },
      },
    },
  },
  {
    name: "focus",
    description: "Bring a macOS application to the foreground.",
    parameters: {
      type: "object",
      required: ["app"],
      properties: {
        app: { type: "string" },
      },
    },
  },
  {
    name: "focus_window",
    description: "Bring a specific macOS window directly to the foreground by window_id.",
    parameters: {
      type: "object",
      required: ["window_id"],
      properties: {
        window_id: { type: "number" },
        app: { type: "string" },
      },
    },
  },
  {
    name: "launch",
    description: "Launch a macOS application (optionally opening files).",
    parameters: {
      type: "object",
      required: ["app"],
      properties: {
        app: { type: "string" },
        open_paths: { type: "array", items: { type: "string" } },
      },
    },
  },
  {
    name: "file_dialog",
    description: "Navigate a macOS Save/Open dialog to a full file path (Cmd+Shift+G, paste path, Return).",
    parameters: {
      type: "object",
      required: ["path"],
      properties: {
        path: { type: "string" },
        submit: { type: "boolean" },
      },
    },
  },
  {
    name: "windows",
    description: "List open windows (with windowId, title, isKey, bounds) for an application.",
    parameters: {
      type: "object",
      required: ["app"],
      properties: {
        app: { type: "string" },
      },
    },
  },
  {
    name: "read_ui",
    description: "Read native Accessibility elements (with labels, values, bounds) from the frontmost window or target app.",
    parameters: {
      type: "object",
      properties: {
        app: { type: "string" },
        query: { type: "string" },
        actionable_only: { type: "boolean" },
        diff: { type: "boolean" },
      },
    },
  },
  {
    name: "wait",
    description: "Wait briefly (ms) for an animation or app launch to settle.",
    parameters: {
      type: "object",
      required: ["ms"],
      properties: {
        ms: { type: "number" },
      },
    },
  },
  {
    name: "done",
    description: "Finish the live session once the goal is completed and verified.",
    parameters: {
      type: "object",
      required: ["summary"],
      properties: {
        summary: { type: "string", description: "Concise summary of what was completed and verified." },
        verified_result: { type: "string", description: "Optional exact verified value/output requested by the goal." },
      },
    },
  },
  {
    name: "fail",
    description: "Stop the live session if the goal is genuinely blocked or impossible.",
    parameters: {
      type: "object",
      required: ["reason"],
      properties: {
        reason: { type: "string" },
      },
    },
  },
];

function toGeminiParameters(schema: Record<string, unknown>, opts: { stripFrameId?: boolean; normalizedCoords?: boolean } = {}): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(schema)) {
    if (k === "type" && typeof v === "string") {
      out[k] = v.toUpperCase();
    } else if (k === "description" && typeof v === "string" && opts.normalizedCoords) {
      out[k] = v
        .replace(/X pixel in the screenshot\./g, "Normalized X coordinate 0..1000 (0=left edge, 1000=right edge).")
        .replace(/Y pixel in the screenshot\./g, "Normalized Y coordinate 0..1000 (0=top edge, 1000=bottom edge).");
    } else if (k === "properties" && isRecord(v)) {
      const props: Record<string, unknown> = {};
      for (const [pk, pv] of Object.entries(v)) {
        if (opts.stripFrameId && pk === "frame_id") continue;
        props[pk] = isRecord(pv) ? toGeminiParameters(pv, opts) : pv;
      }
      out[k] = props;
    } else if (k === "items" && isRecord(v)) {
      out[k] = toGeminiParameters(v, opts);
    } else {
      out[k] = v;
    }
  }
  return out;
}

function geminiToolDescription(tool: LiveToolDef): string {
  switch (tool.name) {
    case "click":
      return "Click at normalized (x, y) coordinates 0..1000 on the latest video frame (x: 0=left..1000=right, y: 0=top..1000=bottom).";
    case "click_batch":
      return "Click a fast sequence of normalized (x, y) points (0..1000) on the latest video frame with one up-front window fence (ideal for keypads, toolbars, and multi-button sequences).";
    case "drag":
      return "Drag from normalized (from_x, from_y) to (to_x, to_y) in 0..1000 coordinates of the latest video frame.";
    case "scroll":
      return "Scroll up/down/left/right, optionally at normalized (x, y) in 0..1000 coordinates of the latest video frame.";
    default:
      return tool.description;
  }
}

interface LiveExecutionOutcome {
  mutated: boolean;
  response: Record<string, unknown>;
  terminal?: { ok: boolean; summary: string; verifiedResult?: unknown; error?: string; code?: string };
}

function projectUiElementToNormalized1000(el: Record<string, unknown>, frame?: CaptureFrame): Record<string, unknown> {
  const { bounds: rawBounds, center: rawCenter, ...rest } = el;
  if (!frame || frame.logicalBounds.width <= 0 || frame.logicalBounds.height <= 0) return rest;
  let cx: number | undefined;
  let cy: number | undefined;
  if (Array.isArray(rawCenter) && rawCenter.length >= 2 && typeof rawCenter[0] === "number" && typeof rawCenter[1] === "number") {
    cx = rawCenter[0];
    cy = rawCenter[1];
  } else if (isRecord(rawBounds)) {
    const bx = num(rawBounds.x);
    const by = num(rawBounds.y);
    const bw = num(rawBounds.width);
    const bh = num(rawBounds.height);
    if (bx !== undefined && by !== undefined && bw !== undefined && bh !== undefined) {
      cx = bx + bw / 2;
      cy = by + bh / 2;
    }
  }
  if (cx === undefined || cy === undefined) return rest;
  const { x, y, width, height } = frame.logicalBounds;
  if (cx < x || cx > x + width || cy < y || cy > y + height) return rest;
  const nx = Math.max(0, Math.min(1000, Math.round(((cx - x) / width) * 1000)));
  const ny = Math.max(0, Math.min(1000, Math.round(((cy - y) / height) * 1000)));
  return { ...rest, center: [nx, ny] };
}

function projectUiPayloadForCoordSpace(payload: unknown, frame: CaptureFrame | undefined, coordSpace: LiveCoordSpace): unknown {
  if (coordSpace !== "normalized-1000" || !isRecord(payload)) return payload;
  const out: Record<string, unknown> = { ...payload, coordSpace: "normalized-1000" };
  for (const key of ["elements", "added", "changed"] as const) {
    if (Array.isArray(out[key])) {
      out[key] = (out[key] as unknown[]).map((item) => isRecord(item) ? projectUiElementToNormalized1000(item, frame) : item);
    }
  }
  return out;
}

const MUTATING_LIVE_TOOLS = new Set([
  "click", "click_batch", "click_element", "ax_press_batch", "ax_set_value", "ax_menu",
  "drag", "scroll", "key", "type", "paste",
  "focus", "focus_window", "launch", "file_dialog",
]);

class LiveActionController {
  private readonly driver: MacDriver;
  private readonly config: MacosConfig;
  private readonly frames: FrameStore;
  private readonly requestedVia?: Transport;
  private readonly signal: AbortSignal;
  private readonly maxActions: number;
  private readonly coordSpace: LiveCoordSpace;
  private readonly receipts: LiveActionReceipt[] = [];
  private readonly lastDiffUi = new Map<string, UiReadout>();
  /** VNC frames sent to the model BEFORE a subsequent model turn began (safe for VNC input). */
  private readonly confirmedVncFrameIds = new Set<string>();
  /** VNC frames sent recently that are not yet confirmed observed by a subsequent model turn. */
  private readonly pendingVncFrameIds = new Set<string>();
  /** Default frameId pinned to the start of the active model turn (prevents background ticks shifting coordinates mid-flight). */
  private pinnedFrameId: string | undefined;
  private actionCount = 0;

  constructor(opts: {
    driver: MacDriver;
    config: MacosConfig;
    frames: FrameStore;
    via?: Transport;
    signal: AbortSignal;
    maxActions: number;
    coordSpace?: LiveCoordSpace;
  }) {
    this.driver = opts.driver;
    this.config = opts.config;
    this.frames = opts.frames;
    this.requestedVia = explicitVia(opts.via);
    this.signal = opts.signal;
    this.maxActions = opts.maxActions;
    this.coordSpace = opts.coordSpace ?? "pixels";
  }

  get actionsExecuted(): number {
    return this.actionCount;
  }

  get allReceipts(): LiveActionReceipt[] {
    return this.receipts;
  }

  /** Record that a frame was transmitted to the model (not yet confirmed seen until a later turn starts). */
  noteFrameSent(frame: CaptureFrame): void {
    if (frame.source === "vnc") this.pendingVncFrameIds.add(frame.frameId);
  }

  /**
   * Called at the start of a new model turn (after the model had a chance to observe previously delivered frames).
   * Promotes previously sent VNC frames to confirmed-seen and pins the default frameId for this turn's actions.
   */
  promoteDeliveredFramesForNextTurn(): void {
    for (const id of this.pendingVncFrameIds) this.confirmedVncFrameIds.add(id);
    this.pendingVncFrameIds.clear();
    this.pinnedFrameId = this.frames.latest()?.frameId;
  }

  private resolveTargetFrameId(explicitFrameId?: string): string | undefined {
    return explicitFrameId ?? this.pinnedFrameId ?? this.frames.latest()?.frameId;
  }

  private resolveCoord(x: number, y: number, explicitFrameId?: string): { frame: CaptureFrame; globalX: number; globalY: number } {
    if (this.coordSpace === "pixels") {
      return this.frames.resolvePoint(x, y, this.resolveTargetFrameId(explicitFrameId));
    }
    if (!Number.isFinite(x) || !Number.isFinite(y) || x < 0 || x > 1000 || y < 0 || y > 1000) {
      throw new PeekabooError(
        `Normalized coordinates (${x}, ${y}) must be within 0..1000 (x: 0=left..1000=right, y: 0=top..1000=bottom).`,
        { code: "OUT_OF_BOUNDS", retrySafe: false, mutationDispatched: false },
      );
    }
    const targetFid = this.resolveTargetFrameId(explicitFrameId);
    const frame = (targetFid ? this.frames.get(targetFid) : undefined) ?? this.frames.get(this.pinnedFrameId) ?? this.frames.latest();
    if (!frame) {
      throw new PeekabooError("No live frame available yet. Wait for the next frame.", {
        code: "FRAME_NOT_FOUND", retrySafe: true, mutationDispatched: false,
      });
    }
    const pxX = Math.round((x / 1000) * Math.max(1, frame.imageWidth - 1));
    const pxY = Math.round((y / 1000) * Math.max(1, frame.imageHeight - 1));
    return this.frames.resolvePoint(pxX, pxY, frame.frameId);
  }

  private async resolveActionVia(what: string, frame?: CaptureFrame): Promise<{ via?: Transport; protectedAuth: boolean; front?: FrontmostInfo | null }> {
    const vnc = vncActive(this.config);
    if (this.requestedVia === "vnc") {
      if (!vnc) throw vncDisabledError();
      return { via: "vnc", protectedAuth: false };
    }
    if (this.requestedVia === "peekaboo" || !vnc) return { via: this.requestedVia, protectedAuth: false };
    const confirmedVnc = frame?.source === "vnc" && this.confirmedVncFrameIds.has(frame.frameId);
    if (this.config.vnc.mode === "always" || confirmedVnc) {
      const front = await probeFrontmostState(this.driver, this.config, this.signal);
      return { via: "vnc", protectedAuth: Boolean(front?.protectedAuth), front };
    }
    const front = await probeFrontmostState(this.driver, this.config, this.signal);
    if (!front?.protectedAuth) return { protectedAuth: false, front };
    throw new PeekabooError(
      `Protected macOS auth prompt (${front.app}) is active before ${what}; refusing blind input against ${frame ? `${frame.source ?? "peekaboo"} frame ${frame.frameId}` : "no confirmed VNC frame"}. Wait for the Screen Sharing (source=vnc) frame first.`,
      { code: "PROTECTED_AUTH", retrySafe: true, mutationDispatched: false },
    );
  }

  private async fenceFrame(what: string, frame: CaptureFrame): Promise<Transport | undefined> {
    const shouldPrefetch = isWindowFrame(frame) && frame.pid !== undefined && frame.source !== "vnc";
    const prefetched = shouldPrefetch ? this.driver.listWindows({ pid: frame.pid! }, this.signal).catch(() => undefined) : undefined;
    const { via, front } = await this.resolveActionVia(what, frame);
    if (isWindowFrame(frame)) {
      const rawWin = prefetched ? await prefetched : undefined;
      await assertWindowFrameCurrent(
        this.driver,
        frame,
        front === undefined ? await probeFrontmostState(this.driver, this.config, this.signal) : front,
        this.signal,
        rawWin,
      );
    }
    return via;
  }

  private async enforceWindowOwnerPolicy(windowId: number, explicitApp?: string): Promise<void> {
    if (explicitApp) checkAppPolicy(this.config, explicitApp);
    const hasPolicy = this.config.deniedApps.length > 0 || this.config.allowedApps.length > 0;
    if (!hasPolicy && !explicitApp) return;
    if (this.driver.getWindowOwner) {
      const directOwner = await this.driver.getWindowOwner(windowId, this.signal);
      if (directOwner !== undefined) {
        if (directOwner === null) {
          if (hasPolicy) {
            throw new PeekabooError(`Cannot verify owning application for windowId ${windowId} under app policy.`, {
              code: "POLICY_UNVERIFIABLE", retrySafe: false, mutationDispatched: false,
            });
          }
          return;
        }
        checkResolvedAppPolicy(this.config, directOwner.app, directOwner.bundleId);
        if (explicitApp && directOwner.app.toLowerCase() !== explicitApp.trim().toLowerCase() && directOwner.bundleId?.toLowerCase() !== explicitApp.trim().toLowerCase()) {
          throw new Error(`window_id ${windowId} belongs to "${directOwner.app}", not "${explicitApp}"`);
        }
        return;
      }
    }
    const rawApps = await this.driver.listApps(this.signal);
    const { apps } = parseRunningApps(rawApps, this.config.protectedAuthApps);
    const matches = await Promise.all(
      apps.map(async (app) => {
        const rawWin = await this.driver.listWindows({ app: app.name }, this.signal).catch(() => undefined);
        const list = Array.isArray(isRecord(rawWin) ? rawWin.windows : undefined) ? (rawWin as { windows: unknown[] }).windows : [];
        return list.some((w) => isRecord(w) && num(w.window_id ?? w.windowId) === windowId) ? app : undefined;
      }),
    );
    const owner = matches.find((app): app is NonNullable<typeof app> => app !== undefined);
    if (!owner) {
      if (hasPolicy) {
        throw new PeekabooError(`Cannot verify owning application for windowId ${windowId} under app policy.`, {
          code: "POLICY_UNVERIFIABLE", retrySafe: false, mutationDispatched: false,
        });
      }
      return;
    }
    checkResolvedAppPolicy(this.config, owner.name, owner.bundleId);
    if (explicitApp && owner.name.toLowerCase() !== explicitApp.trim().toLowerCase() && owner.bundleId?.toLowerCase() !== explicitApp.trim().toLowerCase()) {
      throw new Error(`window_id ${windowId} belongs to "${owner.name}", not "${explicitApp}"`);
    }
  }

  async execute(tool: string, rawArgs: unknown, opts: { mutatedInTurn?: boolean } = {}): Promise<LiveExecutionOutcome> {
    const args = isRecord(rawArgs) ? rawArgs : {};
    if (tool === "done") {
      if (opts.mutatedInTurn) {
        const msg = "Cannot call done in the same turn as a mutating action; wait for and inspect the updated post-action frame first, then call done.";
        return {
          mutated: false,
          response: { ok: false, error: msg, code: "VERIFY_BEFORE_DONE" },
        };
      }
      const summary = str(args.summary) ?? "Goal completed.";
      const verifiedResult = args.verified_result;
      return {
        mutated: false,
        response: { ok: true, done: true },
        terminal: { ok: true, summary, ...(verifiedResult !== undefined ? { verifiedResult } : {}) },
      };
    }
    if (tool === "fail") {
      const reason = str(args.reason) ?? "Live pilot reported failure.";
      return {
        mutated: false,
        response: { ok: false, failed: true },
        terminal: { ok: false, summary: reason, error: reason, code: "LIVE_FAILED" },
      };
    }

    if (this.maxActions > 0 && this.actionCount >= this.maxActions) {
      const msg = `Live pilot reached maxActions limit (${this.maxActions})`;
      return {
        mutated: false,
        response: { ok: false, error: msg, code: "LIVE_ACTION_LIMIT" },
        terminal: { ok: false, summary: msg, error: msg, code: "LIVE_ACTION_LIMIT" },
      };
    }

    const seq = this.receipts.length + 1;
    const t0 = Date.now();
    try {
      const outcome = await this.dispatch(tool, args);
      if (outcome.mutated) this.actionCount += 1;
      this.receipts.push({ seq, tool, ok: true, ms: Date.now() - t0, detail: outcome.response });
      return outcome;
    } catch (err) {
      const msg = errorMessage(err);
      const code = err instanceof PeekabooError ? err.code : undefined;
      const mayHaveMutated = MUTATING_LIVE_TOOLS.has(tool)
        && !(err instanceof PeekabooError && err.mutationDispatched === false);
      if (mayHaveMutated) this.actionCount += 1;
      this.receipts.push({ seq, tool, ok: false, ms: Date.now() - t0, error: msg });
      return {
        mutated: mayHaveMutated,
        response: { ok: false, error: msg, ...(code ? { code } : {}) },
      };
    }
  }

  private async dispatch(tool: string, args: Record<string, unknown>): Promise<LiveExecutionOutcome> {
    const pinnedOrLatest = () => this.frames.get(this.pinnedFrameId) ?? this.frames.latest();
    switch (tool) {
      case "click": {
        const x = num(args.x);
        const y = num(args.y);
        if (x === undefined || y === undefined) throw new Error("click requires finite x and y");
        const { frame, globalX, globalY } = this.resolveCoord(x, y, str(args.frame_id));
        const via = await this.fenceFrame("click", frame);
        const button = args.button === "right" || args.button === "middle" ? args.button : "left";
        const count = args.count === 2 || args.count === 3 ? args.count : 1;
        await this.driver.clickGlobal({ x: globalX, y: globalY, button, count, ...viaOpt(via) }, this.signal);
        return { mutated: true, response: { ok: true, frameId: frame.frameId, globalXY: [globalX, globalY] } };
      }
      case "click_batch": {
        const rawPts = Array.isArray(args.points) ? args.points : [];
        if (rawPts.length === 0) throw new Error("click_batch requires a non-empty points array");
        const explicitFid = str(args.frame_id);
        const resolved = rawPts.map((pt) => {
          const rec = isRecord(pt) ? pt : {};
          const x = num(rec.x);
          const y = num(rec.y);
          if (x === undefined || y === undefined) throw new Error("Each click_batch point requires numeric x and y");
          return this.resolveCoord(x, y, explicitFid);
        });
        const via = await this.fenceFrame("click_batch", resolved[0]!.frame);
        const quietMs = nonNegInt(args.quiet_ms) ?? this.config.clickQuietPeriodMs;
        if (this.driver.clickBatchGlobal && via !== "vnc") {
          await this.driver.clickBatchGlobal(
            resolved.map((p) => ({ x: p.globalX, y: p.globalY, button: "left" as const, count: 1 as const, ...viaOpt(via) })),
            quietMs,
            this.signal,
          );
        } else {
          for (let i = 0; i < resolved.length; i += 1) {
            const p = resolved[i]!;
            await this.driver.clickGlobal({ x: p.globalX, y: p.globalY, button: "left", count: 1, ...viaOpt(via) }, this.signal);
            if (quietMs > 0 && i + 1 < resolved.length) await sleep(quietMs, this.signal);
          }
        }
        return { mutated: true, response: { ok: true, count: resolved.length, frameId: resolved[0]!.frame.frameId } };
      }
      case "click_element": {
        const query = str(args.query);
        const role = str(args.role);
        const app = str(args.app);
        if (!query && !role) throw new Error("click_element requires query or role");
        if (app) checkAppPolicy(this.config, app);
        const { via, front } = await this.resolveActionVia("click_element", pinnedOrLatest());
        const readout = await this.driver.readUi({ ...(app ? { app } : {}) }, this.signal);
        let el;
        try {
          el = resolveUiElement(readout, { query, role }, { allowIdMatch: false });
        } catch (err) {
          if (err instanceof PeekabooError && err.code === "ELEMENT_NOT_FOUND") {
            const labels = Array.from(new Set(
              readout.elements
                .filter((e) => e.actionable !== false && e.label && e.label.trim().length > 0)
                .map((e) => e.label!.trim()),
            )).slice(0, 25);
            if (labels.length > 0) {
              throw new PeekabooError(`${err.message}. Available actionable labels: ${labels.join(", ")}`, {
                code: err.code, retrySafe: true, mutationDispatched: false,
              });
            }
          }
          throw err;
        }
        const center = el.center ?? (el.bounds ? [Math.round(el.bounds.x + el.bounds.width / 2), Math.round(el.bounds.y + el.bounds.height / 2)] : undefined);
        if (!center) {
          throw new PeekabooError(`UI element "${el.label ?? el.role}" has no screen bounds; click pixels instead.`, {
            code: "ELEMENT_NO_BOUNDS", retrySafe: true, mutationDispatched: false,
          });
        }
        if (readout.app) {
          const currentFront = front !== undefined ? front : await probeFrontmostState(this.driver, this.config, this.signal);
          if (currentFront?.app && readout.app.toLowerCase() !== currentFront.app.toLowerCase()) {
            throw new PeekabooError(`UI readout app "${readout.app}" does not match frontmost "${currentFront.app}".`, {
              code: "WINDOW_CHANGED", retrySafe: true, mutationDispatched: false,
            });
          }
        }
        await this.driver.clickGlobal({ x: center[0], y: center[1], button: "left", count: 1, ...viaOpt(via) }, this.signal);
        return { mutated: true, response: { ok: true, element: el.label ?? el.role, globalXY: center } };
      }
      case "ax_press_batch": {
        const rawTargets = Array.isArray(args.targets) ? args.targets.map((t) => String(t).trim()).filter(Boolean) : [];
        if (rawTargets.length === 0) throw new Error("ax_press_batch requires a non-empty targets array");
        const app = str(args.app);
        if (app) checkAppPolicy(this.config, app);
        const { via, front } = await this.resolveActionVia("ax_press_batch", pinnedOrLatest());
        if (!app && (this.config.deniedApps.length > 0 || this.config.allowedApps.length > 0)) {
          const active = front === undefined ? await probeFrontmostState(this.driver, this.config, this.signal) : front;
          if (active?.app) checkAppPolicy(this.config, active.app);
          if (active?.bundleId) checkAppPolicy(this.config, active.bundleId);
        }
        if (via !== "vnc" && this.driver.axPressBatch) {
          try {
            const res = await this.driver.axPressBatch(rawTargets, { ...(app ? { app } : {}), quietMs: 0 }, this.signal);
            return { mutated: true, response: { ok: true, ...(isRecord(res) ? res : { count: rawTargets.length }) } };
          } catch (err) {
            if (!(err instanceof PeekabooError && err.code === "NATIVE_UNAVAILABLE")) throw err;
          }
        }
        for (const q of rawTargets) {
          await this.dispatch("click_element", { query: q, ...(app ? { app } : {}) });
        }
        return { mutated: true, response: { ok: true, count: rawTargets.length } };
      }
      case "ax_set_value": {
        const value = typeof args.value === "string" ? args.value : "";
        const target = str(args.target);
        const app = str(args.app);
        if (app) checkAppPolicy(this.config, app);
        const { via, front } = await this.resolveActionVia("ax_set_value", pinnedOrLatest());
        if (!app && (this.config.deniedApps.length > 0 || this.config.allowedApps.length > 0)) {
          const active = front === undefined ? await probeFrontmostState(this.driver, this.config, this.signal) : front;
          if (active?.app) checkAppPolicy(this.config, active.app);
          if (active?.bundleId) checkAppPolicy(this.config, active.bundleId);
        }
        if (via === "vnc" || !this.driver.axSetValue) {
          throw new PeekabooError("ax_set_value requires local native Accessibility helper (may still be warming up); use paste or type instead.", {
            code: "NATIVE_UNAVAILABLE", retrySafe: true, mutationDispatched: false,
          });
        }
        const res = await this.driver.axSetValue(value, { ...(target ? { target } : {}), ...(app ? { app } : {}) }, this.signal);
        return { mutated: true, response: { ok: true, ...(isRecord(res) ? res : { chars: value.length }) } };
      }
      case "ax_menu": {
        const rawPath = Array.isArray(args.path) ? args.path.map((p) => String(p).trim()).filter(Boolean) : [];
        if (rawPath.length < 2) throw new Error("ax_menu requires path with at least 2 menu titles");
        const app = str(args.app);
        if (app) checkAppPolicy(this.config, app);
        const { via, front } = await this.resolveActionVia("ax_menu", pinnedOrLatest());
        if (!app && (this.config.deniedApps.length > 0 || this.config.allowedApps.length > 0)) {
          const active = front === undefined ? await probeFrontmostState(this.driver, this.config, this.signal) : front;
          if (active?.app) checkAppPolicy(this.config, active.app);
          if (active?.bundleId) checkAppPolicy(this.config, active.bundleId);
        }
        if (via === "vnc" || !this.driver.axMenu) {
          throw new PeekabooError("ax_menu requires local native Accessibility helper (may still be warming up); use key shortcuts instead.", {
            code: "NATIVE_UNAVAILABLE", retrySafe: true, mutationDispatched: false,
          });
        }
        const res = await this.driver.axMenu(rawPath, { ...(app ? { app } : {}) }, this.signal);
        return { mutated: true, response: { ok: true, ...(isRecord(res) ? res : { path: rawPath }) } };
      }
      case "drag": {
        const fx = num(args.from_x);
        const fy = num(args.from_y);
        const tx = num(args.to_x);
        const ty = num(args.to_y);
        if (fx === undefined || fy === undefined || tx === undefined || ty === undefined) {
          throw new Error("drag requires from_x, from_y, to_x, to_y");
        }
        const from = this.resolveCoord(fx, fy, str(args.frame_id));
        const to = this.resolveCoord(tx, ty, from.frame.frameId);
        const via = await this.fenceFrame("drag", from.frame);
        await this.driver.dragGlobal({
          fromX: from.globalX, fromY: from.globalY, toX: to.globalX, toY: to.globalY,
          durationMs: posInt(args.duration_ms), ...viaOpt(via),
        }, this.signal);
        return { mutated: true, response: { ok: true, fromGlobal: [from.globalX, from.globalY], toGlobal: [to.globalX, to.globalY] } };
      }
      case "scroll": {
        const dir = str(args.direction);
        if (dir !== "up" && dir !== "down" && dir !== "left" && dir !== "right") {
          throw new Error("scroll direction must be up, down, left, or right");
        }
        const x = num(args.x);
        const y = num(args.y);
        const resolved = x !== undefined && y !== undefined
          ? this.resolveCoord(x, y, str(args.frame_id))
          : undefined;
        const via = resolved ? await this.fenceFrame("scroll", resolved.frame) : (await this.resolveActionVia("scroll", pinnedOrLatest())).via;
        const amount = posInt(args.amount) ?? this.config.defaultScrollAmount;
        await this.driver.scrollGlobal({
          direction: dir, amount, x: resolved?.globalX, y: resolved?.globalY, ...viaOpt(via),
        }, this.signal);
        return { mutated: true, response: { ok: true, direction: dir, amount } };
      }
      case "key": {
        const rawKeys = str(args.keys);
        if (!rawKeys) throw new Error("key requires a non-empty keys string");
        const keys = splitKeys(rawKeys);
        const { via } = await this.resolveActionVia("key", pinnedOrLatest());
        await this.driver.pressKeys(keys, keyOptsFor(via), this.signal);
        return { mutated: true, response: { ok: true, keys } };
      }
      case "type": {
        const text = typeof args.text === "string" ? args.text : "";
        const { via } = await this.resolveActionVia("type", pinnedOrLatest());
        await typeWithTransport(this.driver, text, via, this.signal);
        return { mutated: true, response: { ok: true, chars: text.length } };
      }
      case "paste": {
        const text = typeof args.text === "string" ? args.text : "";
        const { via, protectedAuth } = await this.resolveActionVia("paste", pinnedOrLatest());
        const typed = pasteTypesOverVnc(this.config, via, this.requestedVia === "vnc" || protectedAuth);
        await pasteWithTransport(this.driver, text, via, this.signal, typed);
        return { mutated: true, response: { ok: true, chars: text.length } };
      }
      case "focus": {
        const app = str(args.app);
        if (!app) throw new Error("focus requires app");
        checkAppPolicy(this.config, app);
        await this.driver.appFocus(app, this.signal);
        return { mutated: true, response: { ok: true, app } };
      }
      case "focus_window": {
        const windowId = posInt(args.window_id);
        const app = str(args.app);
        if (windowId === undefined) throw new Error("focus_window requires positive integer window_id");
        await this.enforceWindowOwnerPolicy(windowId, app);
        if (this.driver.windowFocus) await this.driver.windowFocus({ windowId, ...(app ? { app } : {}) }, this.signal);
        else if (app) await this.driver.appFocus(app, this.signal);
        else throw new Error("windowFocus not supported by driver");
        return { mutated: true, response: { ok: true, windowId } };
      }
      case "launch": {
        const app = str(args.app);
        if (!app) throw new Error("launch requires app");
        checkAppPolicy(this.config, app);
        const openPaths = Array.isArray(args.open_paths) ? args.open_paths.filter((p): p is string => typeof p === "string") : undefined;
        await this.driver.appLaunch({ app, openPaths }, this.signal);
        return { mutated: true, response: { ok: true, app } };
      }
      case "file_dialog": {
        const p = str(args.path);
        if (!p) throw new Error("file_dialog requires path");
        const submit = args.submit !== false;
        const { via, protectedAuth } = await this.resolveActionVia("file_dialog", pinnedOrLatest());
        const typed = pasteTypesOverVnc(this.config, via, this.requestedVia === "vnc" || protectedAuth);
        await runFileDialog(this.driver, this.config, p, submit, this.signal, via, typed);
        return { mutated: true, response: { ok: true, path: p, submit } };
      }
      case "windows": {
        const app = str(args.app);
        if (!app) throw new Error("windows requires app");
        checkAppPolicy(this.config, app);
        const raw = await this.driver.listWindows({ app }, this.signal);
        const list = Array.isArray(isRecord(raw) ? raw.windows : undefined) ? (raw as { windows: unknown[] }).windows : [];
        return {
          mutated: false,
          response: {
            ok: true,
            windows: list.map((w) => {
              const r = isRecord(w) ? w : {};
              return { windowId: num(r.window_id ?? r.windowId), title: str(r.window_title ?? r.title) ?? "", isKey: r.is_key === true, bounds: r.bounds };
            }),
          },
        };
      }
      case "read_ui": {
        const app = str(args.app);
        if (app) checkAppPolicy(this.config, app);
        const key = app ? `app:${app.toLowerCase()}` : "__frontmost__";
        const prev = this.lastDiffUi.get(key);
        const readout = await this.driver.readUi({ ...(app ? { app } : {}) }, this.signal);
        this.lastDiffUi.set(key, readout);
        const sameApp = prev !== undefined && (!prev.app || !readout.app || prev.app.toLowerCase() === readout.app.toLowerCase());
        const out = args.diff === true && prev && sameApp
          ? diffUiReadout(prev, readout, this.config, { query: str(args.query), actionableOnly: args.actionable_only === true })
          : filterUiReadout(readout, this.config, { query: str(args.query), actionableOnly: args.actionable_only === true });
        return { mutated: false, response: { ok: true, ui: projectUiPayloadForCoordSpace(out, pinnedOrLatest(), this.coordSpace) } };
      }
      case "wait": {
        const ms = nonNegInt(args.ms) ?? 250;
        if (ms > 0) await sleep(ms, this.signal);
        return { mutated: false, response: { ok: true, ms } };
      }
      default:
        throw new Error(`Unknown live tool: ${tool}`);
    }
  }
}

function buildGeminiWsUrl(baseUrl: string, apiKey: string): string {
  const url = new URL(baseUrl);
  if (!url.searchParams.has("key") && !url.searchParams.has("access_token")) {
    url.searchParams.set("key", apiKey);
  }
  return url.toString();
}

async function decodeWsData(data: unknown): Promise<string> {
  if (typeof data === "string") return data;
  if (data instanceof Blob) return data.text();
  if (data instanceof ArrayBuffer) return Buffer.from(data).toString("utf8");
  if (ArrayBuffer.isView(data)) return Buffer.from(data.buffer, data.byteOffset, data.byteLength).toString("utf8");
  return String(data);
}

interface SharedLiveRuntime {
  pump?: AdaptiveFramePump;
}

/**
 * Provider 1: Official Gemini 4 Live (`v1beta` `BidiGenerateContent`) continuous video + NON_BLOCKING tool streaming.
 */
async function runGeminiLivePilot(
  endpoint: ResolvedLiveEndpoint,
  req: LivePilotRequest,
  controller: LiveActionController,
  deps: { driver: MacDriver; config: MacosConfig; frames: FrameStore },
  shared: SharedLiveRuntime,
  signal: AbortSignal,
): Promise<Omit<LivePilotResult, "durationMs">> {
  const wsUrl = buildGeminiWsUrl(endpoint.baseUrl, endpoint.apiKey);
  const ws = new WebSocket(wsUrl);
  const transcripts: string[] = [];
  let terminal: { ok: boolean; summary: string; verifiedResult?: unknown; error?: string; code?: string } | undefined;
  let keepaliveCancel: (() => void) | undefined;
  let opQueue = Promise.resolve();
  let lastClientSendAt = Date.now();
  let finishLoop: ((err?: unknown) => void) | undefined;

  const sendJson = (obj: Record<string, unknown>) => {
    if (ws.readyState !== WebSocket.OPEN) return;
    lastClientSendAt = Date.now();
    ws.send(JSON.stringify(obj));
  };

  const resetKeepalive = () => {
    keepaliveCancel?.();
    const interval = deps.config.live.keepaliveMs;
    if (!(interval > 0) || signal.aborted || ws.readyState !== WebSocket.OPEN) return;
    keepaliveCancel = startDeadline(interval, () => {
      if (Date.now() - lastClientSendAt >= interval - 500 && ws.readyState === WebSocket.OPEN && shared.pump) {
        void shared.pump.captureNow({ force: true }).catch(() => undefined);
      }
      resetKeepalive();
    });
  };

  try {
    await new Promise<void>((resolve, reject) => {
      const onAbort = () => reject(signal.reason ?? new Error("Aborted"));
      signal.addEventListener("abort", onAbort, { once: true });
      ws.addEventListener("open", () => {
        signal.removeEventListener("abort", onAbort);
        resolve();
      }, { once: true });
      ws.addEventListener("error", () => {
        signal.removeEventListener("abort", onAbort);
        reject(new PeekabooError("Failed to connect to Gemini Live WebSocket", { code: "LIVE_CONNECT_ERROR", retrySafe: true }));
      }, { once: true });
    });

    const declarations = LIVE_TOOLS.map((t) => ({
      name: t.name,
      description: geminiToolDescription(t),
      behavior: "NON_BLOCKING",
      parameters: toGeminiParameters(t.parameters, { stripFrameId: true, normalizedCoords: true }),
    }));

    const modelName = endpoint.model.startsWith("models/") ? endpoint.model : `models/${endpoint.model}`;
    const generationConfig: Record<string, unknown> = {
      responseModalities: ["AUDIO"],
      thinkingConfig: { thinkingLevel: endpoint.thinkingLevel.toUpperCase() },
    };

    const setupComplete = new Promise<void>((resolve, reject) => {
      const done = (err?: unknown) => {
        ws.removeEventListener("message", onSetupMsg);
        ws.removeEventListener("close", onClose);
        signal.removeEventListener("abort", onAbort);
        if (err) reject(err);
        else resolve();
      };
      const onAbort = () => done(signal.reason ?? new Error("Aborted"));
      const onClose = (ev: CloseEvent) => done(new PeekabooError(`Gemini Live closed during setup (code ${ev.code}: ${ev.reason || "closed"})`, { code: "LIVE_CLOSED" }));
      const onSetupMsg = async (ev: MessageEvent) => {
        try {
          const msg = JSON.parse(await decodeWsData(ev.data)) as Record<string, unknown>;
          if ("setupComplete" in msg) done();
        } catch { /* wait for valid setupComplete */ }
      };
      signal.addEventListener("abort", onAbort, { once: true });
      ws.addEventListener("close", onClose, { once: true });
      ws.addEventListener("message", onSetupMsg);
    });

    sendJson({
      setup: {
        model: modelName,
        generationConfig,
        outputAudioTranscription: {},
        systemInstruction: { parts: [{ text: buildLiveSystemPrompt(req.goal, req.app, "normalized-1000") }] },
        tools: [{ functionDeclarations: declarations }],
        contextWindowCompression: { slidingWindow: {} },
        sessionResumption: {},
      },
    });
    await setupComplete;

    const captureOpts: Omit<CaptureOptions, "output" | "observedFrontmost"> = {
      mode: req.mode ?? (req.app ? "window" : deps.config.defaultCaptureMode),
      ...(req.app ? { app: req.app } : {}),
      ...viaOpt(req.via),
    };

    const pump = new AdaptiveFramePump({
      driver: deps.driver,
      config: deps.config,
      liveConfig: deps.config.live,
      frames: deps.frames,
      captureOpts,
      signal,
      onFrame: (ev: LiveFrameEvent) => {
        controller.noteFrameSent(ev.captured.frame);
        // Stream silent video frames only — never send realtimeInput.text on background ticks,
        // which interrupts Gemini Live mid-turn and triggers spurious empty turnComplete events.
        sendJson({
          realtimeInput: {
            video: { mimeType: ev.captured.mimeType, data: ev.captured.bytes.toString("base64") },
          },
        });
      },
      onFrameLimit: () => {
        if (!terminal) {
          const msg = `Live pilot reached maxFramesSent limit (${deps.config.live.maxFramesSent})`;
          terminal = { ok: false, summary: msg, error: msg, code: "LIVE_FRAME_LIMIT" };
          finishLoop?.();
        }
      },
    });
    shared.pump = pump;

    const initial = await pump.captureNow({ force: true });
    let initialUiText = "";
    if (deps.config.live.includeInitialUi) {
      const ui = await deps.driver.readUi({ ...(req.app ? { app: req.app } : {}) }, signal).catch(() => undefined);
      if (ui) {
        const filtered = filterUiReadout(ui, deps.config, { actionableOnly: true, maxElements: 40 });
        if (filtered.elements.length > 0) {
          const projected = projectUiPayloadForCoordSpace(filtered, initial?.captured.frame, "normalized-1000") as { elements?: unknown[] };
          initialUiText = `\nInitial actionable UI elements (normalized 0..1000 center coords): ${JSON.stringify(projected.elements ?? filtered.elements)}`;
        }
      }
    }

    // Initial frame was delivered before the model starts its first turn.
    controller.promoteDeliveredFramesForNextTurn();

    if (terminal) {
      await pump.captureNow({ force: true, bypassCap: true }).catch(() => undefined);
    } else {
      const header = initial ? formatFrameHeader(initial.captured.frame, initial.protectedAuth) : "";
      sendJson({
        clientContent: {
          turns: [{
            role: "user",
            parts: [{ text: `Begin executing the goal now.\n${header}${initialUiText}\nGOAL: ${req.goal}` }],
          }],
          turnComplete: true,
        },
      });

      pump.startBackground();
      resetKeepalive();

      let sawToolCallInTurn = false;
      let emptyTurnRetries = 0;

      await new Promise<void>((resolve, reject) => {
        let settled = false;
        const finish = (err?: unknown) => {
          if (settled) return;
          settled = true;
          signal.removeEventListener("abort", onAbort);
          ws.removeEventListener("message", onMsg);
          ws.removeEventListener("close", onClose);
          ws.removeEventListener("error", onErr);
          if (err) reject(err);
          else resolve();
        };
        finishLoop = finish;
        const onAbort = () => finish(signal.reason ?? new Error("Aborted"));
        const onClose = (ev: CloseEvent) => {
          if (terminal) return finish();
          finish(new PeekabooError(`Gemini Live disconnected (code ${ev.code}: ${ev.reason || "closed"})`, { code: "LIVE_CLOSED" }));
        };
        const onErr = () => finish(new PeekabooError("Gemini Live WebSocket transport error", { code: "LIVE_WS_ERROR" }));
        const onMsg = (ev: MessageEvent) => {
          opQueue = opQueue.then(async () => {
            if (settled || signal.aborted || terminal) return;
            let msg: Record<string, unknown>;
            try {
              msg = JSON.parse(await decodeWsData(ev.data)) as Record<string, unknown>;
            } catch {
              return;
            }

            if (isRecord(msg.goAway)) {
              if (!terminal) {
                terminal = { ok: false, summary: "Gemini Live server requested disconnect (goAway).", error: "LIVE_GO_AWAY", code: "LIVE_GO_AWAY" };
              }
              finish();
              return;
            }

            const tc = isRecord(msg.toolCall) && Array.isArray(msg.toolCall.functionCalls) ? msg.toolCall.functionCalls : undefined;
            if (tc && tc.length > 0) {
              sawToolCallInTurn = true;
              emptyTurnRetries = 0;
              pump.pauseBackground();
              const responses: Array<{ id: string; name: string; response: Record<string, unknown> }> = [];
              let anyMutated = false;
              let preSeq: number | undefined;
              for (const rawCall of tc) {
                if (terminal) break;
                if (!isRecord(rawCall)) continue;
                const id = str(rawCall.id) ?? randomUUID();
                const name = str(rawCall.name) ?? "";
                const callArgs = isRecord(rawCall.args) ? rawCall.args : {};
                if (MUTATING_LIVE_TOOLS.has(name) && deps.driver.getFrameSeq) {
                  preSeq = await deps.driver.getFrameSeq(signal).catch(() => undefined);
                }
                const outcome = await controller.execute(name, callArgs, { mutatedInTurn: anyMutated });
                anyMutated ||= outcome.mutated;
                responses.push({ id, name, response: outcome.response });
                if (outcome.terminal) {
                  terminal = outcome.terminal;
                  break;
                }
              }
              if (terminal) {
                sendJson({ toolResponse: { functionResponses: responses } });
                if (anyMutated && deps.config.live.postActionFrameDelayMs > 0) {
                  await settleAfterAction(deps.driver, deps.config.live.postActionFrameDelayMs, signal, { via: req.via, sinceSeq: preSeq }).catch(() => undefined);
                }
                await pump.captureNow({ force: true, bypassCap: true }).catch(() => undefined);
                finish();
                return;
              }
              if (anyMutated) {
                if (deps.config.live.postActionFrameDelayMs > 0) {
                  await settleAfterAction(deps.driver, deps.config.live.postActionFrameDelayMs, signal, { via: req.via, sinceSeq: preSeq });
                }
                await pump.captureNow({ force: true }).catch(() => undefined);
              }
              if (terminal) {
                sendJson({ toolResponse: { functionResponses: responses } });
                await pump.captureNow({ force: true, bypassCap: true }).catch(() => undefined);
                finish();
                return;
              }
              const latest = pump.latestFrame;
              if (latest && responses.length > 0) {
                responses[responses.length - 1]!.response = {
                  ...responses[responses.length - 1]!.response,
                  latestFrame: formatFrameHeader(latest, pump.latestProtectedAuth),
                };
              }
              controller.promoteDeliveredFramesForNextTurn();
              sendJson({ toolResponse: { functionResponses: responses } });
              pump.resumeBackground();
            }

            const sc = isRecord(msg.serverContent) ? msg.serverContent : undefined;
            if (sc) {
              const outTr = isRecord(sc.outputTranscription) ? str(sc.outputTranscription.text) : undefined;
              if (outTr) transcripts.push(outTr);
              const mt = isRecord(sc.modelTurn) && Array.isArray(sc.modelTurn.parts) ? sc.modelTurn.parts : [];
              for (const part of mt) {
                if (isRecord(part) && typeof part.text === "string" && part.text.trim()) {
                  transcripts.push(part.text.trim());
                }
              }
              if (sc.turnComplete === true || sc.interactionStatus === "IDLE") {
                controller.promoteDeliveredFramesForNextTurn();
                if (!sawToolCallInTurn && !terminal) {
                  if (emptyTurnRetries < 3) {
                    emptyTurnRetries += 1;
                    sendJson({
                      clientContent: {
                        turns: [{
                          role: "user",
                          parts: [{ text: "You did not call any tool. Call done(summary, verified_result) if verified complete, fail(reason) if blocked, or execute the next desktop tool." }],
                        }],
                        turnComplete: true,
                      },
                    });
                  } else {
                    terminal = {
                      ok: false,
                      summary: transcripts.join(" ").trim() || "Gemini Live ended turn without calling done or fail.",
                      error: "Gemini Live ended turn without calling done or fail.",
                      code: "LIVE_NO_TERMINAL",
                    };
                    finish();
                  }
                }
                sawToolCallInTurn = false;
              }
            }
          }).catch((err: unknown) => finish(err));
        };

        signal.addEventListener("abort", onAbort, { once: true });
        ws.addEventListener("close", onClose, { once: true });
        ws.addEventListener("error", onErr, { once: true });
        ws.addEventListener("message", onMsg);
      });
    }
  } finally {
    keepaliveCancel?.();
    await shared.pump?.stop();
    await opQueue.catch(() => undefined);
    if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
      try { ws.close(1000, "done"); } catch { /* ignore */ }
    }
  }

  return {
    ok: terminal?.ok === true,
    provider: "gemini-live",
    model: endpoint.model,
    summary: terminal?.summary ?? "Live session ended without calling done.",
    ...(terminal?.verifiedResult !== undefined ? { verifiedResult: terminal.verifiedResult } : {}),
    actions: controller.actionsExecuted,
    frames: shared.pump?.stats() ?? { framesCaptured: 0, framesSent: 0, framesSkippedDuplicate: 0, frameLimitReached: false },
    ...(transcripts.length ? { transcript: transcripts.join(" ").trim() } : {}),
    receipts: controller.allReceipts,
    finalFrame: shared.pump?.latestFrame,
    finalScreen: shared.pump?.latestScreen,
    finalProtectedAuth: shared.pump?.latestProtectedAuth ?? false,
    ...(terminal?.ok ? {} : { error: terminal?.error ?? "Live session did not complete", ...(terminal?.code ? { code: terminal.code } : {}) }),
  };
}

/** Stream one OpenAI Responses SSE turn, executing tool calls as each `response.output_item.done` arrives without dropping queued calls at EOF or leaking work past DesktopLease. */
async function streamOpenAiResponsesTurn(
  endpoint: ResolvedLiveEndpoint,
  body: Record<string, unknown>,
  outerSignal: AbortSignal,
  onFunctionCall: (call: ResponsesFunctionCall) => Promise<Record<string, unknown> | undefined>,
): Promise<ResponsesTurnResult> {
  const url = `${endpoint.baseUrl.replace(/\/+$/u, "")}/responses`;
  return streamResponsesTurn({
    url,
    apiKey: endpoint.apiKey,
    body,
    signal: outerSignal,
    onFunctionCall,
    includeMessages: false,
    serializeOutput: (output) => JSON.stringify(output),
    makeError: (info) => {
      if (info.kind === "http") {
        return new PeekabooError(`Live Responses API HTTP ${info.status}: ${info.body ?? ""}`, {
          code: info.code,
          retrySafe: info.retrySafe,
        });
      }
      if (info.kind === "empty_stream") {
        return new PeekabooError("Live Responses API returned an empty stream", { code: info.code });
      }
      return new PeekabooError(info.detail ?? "Live Responses stream failed", { code: info.code });
    },
  });
}

/**
 * Provider 2: Pipelined OpenAI Responses SSE pilot (`codex-lb` / OpenAI API compatible: `gpt-6.1-terra`, `gpt-6.3-astra`).
 * Executes tool calls as soon as each `response.output_item.done` streams in, deduplicates unchanged frames,
 * and keeps sliding image history lean for prompt-cache speed.
 */
async function runOpenAiResponsesLivePilot(
  endpoint: ResolvedLiveEndpoint,
  req: LivePilotRequest,
  controller: LiveActionController,
  deps: { driver: MacDriver; config: MacosConfig; frames: FrameStore },
  shared: SharedLiveRuntime,
  signal: AbortSignal,
): Promise<Omit<LivePilotResult, "durationMs">> {
  const useDirtyRoi = deps.config.live.dirtyRoi;
  const fullCaptureOpts: Omit<CaptureOptions, "output" | "observedFrontmost"> = {
    mode: req.mode ?? (req.app ? "window" : deps.config.defaultCaptureMode),
    ...(req.app ? { app: req.app } : {}),
    dirtyRoi: false,
    ...viaOpt(req.via),
  };
  const captureOpts: Omit<CaptureOptions, "output" | "observedFrontmost"> = {
    ...fullCaptureOpts,
    ...(useDirtyRoi ? { dirtyRoi: true } : {}),
  };

  let latestEv: LiveFrameEvent | undefined;
  let terminal: { ok: boolean; summary: string; verifiedResult?: unknown; error?: string; code?: string } | undefined;

  const pump = new AdaptiveFramePump({
    driver: deps.driver,
    config: deps.config,
    liveConfig: deps.config.live,
    frames: deps.frames,
    captureOpts,
    signal,
    onFrame: (ev) => {
      latestEv = ev;
      controller.noteFrameSent(ev.captured.frame);
    },
    onFrameLimit: () => {
      if (!terminal) {
        const msg = `Live pilot reached maxFramesSent limit (${deps.config.live.maxFramesSent})`;
        terminal = { ok: false, summary: msg, error: msg, code: "LIVE_FRAME_LIMIT" };
      }
    },
  });
  shared.pump = pump;

  const tools = LIVE_TOOLS.map((t) => ({
    type: "function",
    name: t.name,
    description: t.description,
    parameters: t.parameters,
  }));

  const cacheKey = `ooda-live-${randomUUID().slice(0, 12)}`;
  // Keep the system prompt in a leading developer item (not top-level instructions) to match pi-ai (#12273) and preserve prompt prefix caching.
  const input: Array<Record<string, unknown>> = [
    { role: "developer", content: buildLiveSystemPrompt(req.goal, req.app) },
  ];
  const transcripts: string[] = [];
  let textOnlyRetries = 0;

  try {
    const initial = await pump.captureNow({
      force: true,
      captureOpts: { ...captureOpts, ...(useDirtyRoi ? { resetDiff: true } : {}) },
    });
    let initialUiText = "";
    if (deps.config.live.includeInitialUi) {
      const ui = await deps.driver.readUi({ ...(req.app ? { app: req.app } : {}) }, signal).catch(() => undefined);
      if (ui) {
        const filtered = filterUiReadout(ui, deps.config, { actionableOnly: true, maxElements: 40 });
        if (filtered.elements.length > 0) {
          initialUiText = `\nInitial actionable UI elements: ${JSON.stringify(filtered.elements)}`;
        }
      }
    }

    const firstHeader = initial ? formatFrameHeader(initial.captured.frame, initial.protectedAuth) : "";
    const firstParts: Array<Record<string, unknown>> = [
      { type: "input_text", text: `Begin executing the goal.\n${firstHeader}${initialUiText}\nGOAL: ${req.goal}` },
    ];
    if (initial) {
      firstParts.push({
        type: "input_image",
        image_url: `data:${initial.captured.mimeType};base64,${initial.captured.bytes.toString("base64")}`,
      });
    }
    input.push({ role: "user", content: firstParts });

    const effort = endpoint.thinkingLevel === "minimal" ? "low" : endpoint.thinkingLevel;

    while (!signal.aborted && !terminal) {
      controller.promoteDeliveredFramesForNextTurn();
      pruneContextImages(input, deps.config.live.maxContextImages);
      let turnMutated = false;
      let preSeq: number | undefined;

      const turn = await streamOpenAiResponsesTurn(
        endpoint,
        {
          model: endpoint.model,
          input,
          tools,
          stream: true,
          store: false,
          prompt_cache_key: cacheKey,
          reasoning: { effort },
          include: ["reasoning.encrypted_content"],
        },
        signal,
        async (call) => {
          if (terminal) return undefined;
          if (MUTATING_LIVE_TOOLS.has(call.name) && deps.driver.getFrameSeq) {
            preSeq = await deps.driver.getFrameSeq(signal).catch(() => undefined);
          }
          const outcome = await controller.execute(call.name, call.args, { mutatedInTurn: turnMutated });
          turnMutated ||= outcome.mutated;
          if (outcome.terminal) terminal = outcome.terminal;
          return outcome.response;
        },
      );

      if (turn.text) transcripts.push(turn.text);
      for (const item of turn.historyItems) input.push(item);

      if (terminal) {
        if (turnMutated && deps.config.live.postActionFrameDelayMs > 0) {
          await settleAfterAction(deps.driver, deps.config.live.postActionFrameDelayMs, signal, { via: req.via, sinceSeq: preSeq }).catch(() => undefined);
        }
        await pump.captureNow({ force: true, bypassCap: true, captureOpts: fullCaptureOpts }).catch(() => undefined);
        break;
      }

      if (turn.calls.length === 0) {
        if (textOnlyRetries < 1) {
          textOnlyRetries += 1;
          input.push({
            role: "user",
            content: [{ type: "input_text", text: "You did not call any tool. Call done(summary, verified_result) if the goal is verified complete, fail(reason) if blocked, or issue your next desktop tool call." }],
          });
          continue;
        }
        terminal = {
          ok: false,
          summary: turn.text || "Model ended without calling done or fail.",
          error: "Model ended without calling done or fail.",
          code: "LIVE_NO_TERMINAL",
        };
        break;
      }
      textOnlyRetries = 0;

      if (turnMutated && deps.config.live.postActionFrameDelayMs > 0) {
        await settleAfterAction(deps.driver, deps.config.live.postActionFrameDelayMs, signal, { via: req.via, sinceSeq: preSeq });
      }
      const nextEv = await pump.captureNow({ force: false });
      if (terminal) {
        await pump.captureNow({ force: true, bypassCap: true, captureOpts: fullCaptureOpts }).catch(() => undefined);
        break;
      }
      const activeFrame = nextEv ?? latestEv;
      if (nextEv) {
        const frame = nextEv.captured.frame;
        const hdr = formatFrameHeader(frame, nextEv.protectedAuth);
        if (frame.unchanged === true && (frame.stallCount ?? 0) >= 1) {
          input.push({
            role: "user",
            content: [{
              type: "input_text",
              text: `Screen unchanged for ${frame.stallCount} consecutive capture(s) (${hdr}). Try a different action/target or call done/fail.`,
            }],
          });
        } else {
          const intro = frame.roiCropped
            ? "Updated dirty-region frame after actions (rest of screen unchanged; coordinates map to the frame bounds below):"
            : "Updated frame after actions:";
          input.push({
            role: "user",
            content: [
              { type: "input_text", text: `${intro}\n${hdr}` },
              { type: "input_image", image_url: `data:${nextEv.captured.mimeType};base64,${nextEv.captured.bytes.toString("base64")}` },
            ],
          });
        }
      } else if (activeFrame) {
        input.push({
          role: "user",
          content: [{
            type: "input_text",
            text: `Screen unchanged since ${activeFrame.captured.frame.frameId} (${formatFrameHeader(activeFrame.captured.frame, activeFrame.protectedAuth)}). Continue or call done/fail.`,
          }],
        });
      }
    }
  } finally {
    await pump.stop();
  }

  return {
    ok: terminal?.ok === true,
    provider: "openai-responses",
    model: endpoint.model,
    summary: terminal?.summary ?? "Live session ended without calling done.",
    ...(terminal?.verifiedResult !== undefined ? { verifiedResult: terminal.verifiedResult } : {}),
    actions: controller.actionsExecuted,
    frames: pump.stats(),
    ...(transcripts.length ? { transcript: transcripts.join("\n").trim() } : {}),
    receipts: controller.allReceipts,
    finalFrame: pump.latestFrame,
    finalScreen: pump.latestScreen,
    finalProtectedAuth: pump.latestProtectedAuth,
    ...(terminal?.ok ? {} : { error: terminal?.error ?? "Live session did not complete", ...(terminal?.code ? { code: terminal.code } : {}) }),
  };
}

const CODE_HARNESS_TOOLS: readonly LiveToolDef[] = [
  {
    name: "exec",
    description:
      "Execute async JavaScript directly against this Mac with persistent `state`. " +
      "Globals: `launch(app, opts?)`, `focus(app)`, `focusWindow(windowIdOrOpts)`, `quit(target)`, `apps()`, `windows(appOrPid)`, `desktop()`, `displays()`, " +
      "`readUi({ app?, windowId?, query?, actionableOnly?, diff? })`, `display({ mode?, app?, windowId?, region?, ui?, actionableOnly? })`, " +
      "`axPress(target, opts?)`, `axPressBatch(targets, opts?)`, `axSetValue(text, targetOrOpts?)`, `axMenu(path, opts?)`, " +
      "`click(x, y, opts?)`, `clickElement(target, opts?)`, `clickBatch(targets, opts?)`, `doubleClick(x, y)`, `rightClick(x, y)`, `drag(fx, fy, tx, ty)`, `scroll(dir, amt?)`, " +
      "`key(chords)`, `type(text)`, `paste(text)`, `fileDialog(path, submit?)`, `sleep(ms)`, `waitFor(fn, timeoutMs?, pollMs?)`, `log(...)`. " +
      "An auto-screenshot is attached after mutations if you didn't call `display()`.",
    parameters: {
      type: "object",
      required: ["code"],
      properties: {
        code: { type: "string", description: "Async JavaScript body to run (top-level `await` and `return` supported)." },
      },
    },
  },
  {
    name: "done",
    description: "Finish immediately once the goal is completely achieved and verified.",
    parameters: {
      type: "object",
      required: ["summary"],
      properties: {
        summary: { type: "string", description: "Concise summary of what was completed and verified." },
        verified_result: { type: "string", description: "Exact verified value/output requested by the goal." },
      },
    },
  },
  {
    name: "fail",
    description: "Stop if the goal is genuinely blocked or impossible.",
    parameters: {
      type: "object",
      required: ["reason"],
      properties: {
        reason: { type: "string" },
      },
    },
  },
];

function buildCodeHarnessSystemPrompt(goal: string, targetApp?: string): string {
  return [
    "You are an ultra-fast, bare-metal macOS code-mode computer-use worker.",
    "RULES:",
    "1. Batch the ENTIRE native macOS workflow into ONE `exec(code)` JS call whenever possible: `await launch(app)` -> inspect labels with `readUi({ actionableOnly: true })` if unsure -> act with `axPressBatch` / `axSetValue` / `axMenu` / `paste` / `fileDialog` / `focusWindow` -> verify the final value inside the SAME script with `readUi()` and `return` it.",
    "2. Only call `display()` first when you genuinely need raw pixels (custom graphics, visual layout, or non-AX apps). After mutations, one final screenshot is attached automatically.",
    "3. TextEdit plain-text tip: after `key('cmd+n')`, check `readUi()` — if Rich Text toolbar/font controls exist, run `key('cmd+shift+t')` (Make Plain Text) before writing/saving. Always save via `key('cmd+s')` + `fileDialog('/path/file.txt', true)`.",
    "4. Numbers tip: `launch('Numbers')`, create a blank sheet (`cmd+n` -> press 'Create' or `Return` if template chooser appears), click/focus the table cell, `paste('A\\tB\\n10\\t20')` (tabs/newlines populate cells atomically), enter formulas and verify via `readUi()` or `cmd+c`.",
    "5. `state` only persists JSON-serializable data across `exec` calls (never store functions on `state`). As soon as `exec` returns a verified result (or the attached screenshot confirms completion), IMMEDIATELY call `done(summary, verified_result)` on your next turn. Never call `done` in the same turn as `exec`.",
    targetApp ? `Target application hint: ${targetApp}` : "",
    `GOAL: ${goal}`,
  ].filter(Boolean).join("\n");
}

interface SharedCodeHarnessState {
  actions: number;
  receipts: LiveActionReceipt[];
  framesCaptured: number;
  framesSent: number;
  finalScreen?: CapturedScreen;
  finalProtectedAuth: boolean;
}

/**
 * Bare-metal Code-Mode Mini Harness ("OODA Mini-CUA"):
 * Ultra-lean (~700-token) prompt, zero outer orchestrator middleware (no SOUL/memory/whisperer/completionGate),
 * 99%+ prefix-cached via leading `role: "developer"` + `session_id`, executing multi-step `macos_exec` JS scripts.
 */
async function runCodeModeMiniHarness(
  endpoint: ResolvedLiveEndpoint,
  req: LivePilotRequest,
  deps: { driver: MacDriver; config: MacosConfig; frames: FrameStore },
  state: SharedCodeHarnessState,
  maxActions: number,
  signal: AbortSignal,
): Promise<Omit<LivePilotResult, "durationMs">> {
  const effectiveConfig: MacosConfig = req.via === "vnc" && deps.config.vnc.enabled
    ? { ...deps.config, vnc: { ...deps.config.vnc, mode: "always" } }
    : req.via === "peekaboo"
      ? { ...deps.config, vnc: { ...deps.config.vnc, enabled: false, mode: "off" } }
      : deps.config;
  const runtime = new MacosExecRuntime();
  const workerSessionId = `mini-cua-${randomUUID().slice(0, 12)}`;
  const cacheKey = `ooda-mini-cua-${randomUUID().slice(0, 12)}`;

  const tools = CODE_HARNESS_TOOLS.map((t) => ({
    type: "function",
    name: t.name,
    description: t.description,
    parameters: t.parameters,
  }));

  const input: Array<Record<string, unknown>> = [
    { role: "developer", content: buildCodeHarnessSystemPrompt(req.goal, req.app) },
    { role: "user", content: [{ type: "input_text", text: `Execute and verify this goal now:\n${req.goal}` }] },
  ];

  const effort = endpoint.thinkingLevel === "minimal" ? "low" : endpoint.thinkingLevel;
  let terminal: { ok: boolean; summary: string; verifiedResult?: unknown; error?: string; code?: string } | undefined;
  const transcripts: string[] = [];
  let textOnlyRetries = 0;

  while (!signal.aborted && !terminal) {
    pruneContextImages(input, deps.config.live.maxContextImages);
    const turnShots: Array<{ captured: CapturedScreen; protectedAuth: boolean }> = [];
    let execRanInTurn = false;

    const turn = await streamOpenAiResponsesTurn(
      endpoint,
      {
        model: endpoint.model,
        input,
        tools,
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
        const seq = state.receipts.length + 1;
        const t0 = Date.now();
        if (call.name === "done") {
          if (execRanInTurn) {
            return {
              ok: false,
              error: "Cannot call done in the same turn as exec; inspect the exec result and post-action screenshot first, then call done.",
              code: "VERIFY_BEFORE_DONE",
            };
          }
          const summary = str(call.args.summary) ?? "Goal completed.";
          const verifiedResult = call.args.verified_result;
          terminal = { ok: true, summary, ...(verifiedResult !== undefined ? { verifiedResult } : {}) };
          return { ok: true, done: true };
        }
        if (call.name === "fail") {
          const reason = str(call.args.reason) ?? "Mini harness reported failure.";
          terminal = { ok: false, summary: reason, error: reason, code: "LIVE_FAILED" };
          return { ok: false, failed: true };
        }
        if (call.name !== "exec") {
          const errMsg = `Unknown mini-harness tool "${call.name}"`;
          state.receipts.push({ seq, tool: call.name, ok: false, ms: Date.now() - t0, error: errMsg });
          return { ok: false, error: errMsg, code: "UNKNOWN_TOOL" };
        }
        if (maxActions > 0 && state.actions >= maxActions) {
          const msg = `Live pilot reached maxActions limit (${maxActions})`;
          terminal = { ok: false, summary: msg, error: msg, code: "LIVE_ACTION_LIMIT" };
          return { ok: false, error: msg, code: "LIVE_ACTION_LIMIT" };
        }
        const code = typeof call.args.code === "string" ? call.args.code : "";
        if (!code.trim()) {
          const errMsg = "exec requires non-empty JavaScript code";
          state.receipts.push({ seq, tool: "exec", ok: false, ms: Date.now() - t0, error: errMsg });
          return { ok: false, error: errMsg, code: "INVALID_PARAMS" };
        }
        execRanInTurn = true;
        try {
          const remainingBudget = maxActions > 0 ? Math.max(0, maxActions - state.actions) : 0;
          const outcome = await executeMacosScript(
            { driver: deps.driver, config: effectiveConfig, frames: deps.frames },
            runtime,
            { code, sessionId: workerSessionId, workspace: req.workspace, maxActions: remainingBudget, signal },
          );
          state.actions += outcome.actions;
          if (outcome.attached.length > 0) {
            state.framesCaptured += outcome.attached.length;
            const latest = outcome.attached[outcome.attached.length - 1]!;
            state.finalScreen = latest.captured;
            state.finalProtectedAuth = latest.protectedAuth;
            turnShots.push(latest);
          }
          state.receipts.push({
            seq,
            tool: "exec",
            ok: outcome.ok,
            ms: Date.now() - t0,
            detail: outcome.summary,
            ...(outcome.error ? { error: outcome.error } : {}),
          });
          if (outcome.code === "LIVE_ACTION_LIMIT") {
            const msg = outcome.error ?? `Live pilot reached maxActions limit (${maxActions})`;
            terminal = { ok: false, summary: msg, error: msg, code: "LIVE_ACTION_LIMIT" };
          }
          return outcome.summary;
        } catch (err) {
          const msg = errorMessage(err);
          const errCode = err instanceof PeekabooError ? err.code : undefined;
          state.receipts.push({ seq, tool: "exec", ok: false, ms: Date.now() - t0, error: msg });
          return { ok: false, error: msg, ...(errCode ? { code: errCode } : {}) };
        }
      },
    );

    if (turn.text) transcripts.push(turn.text);
    for (const item of turn.historyItems) input.push(item);

    if (terminal) break;

    if (turn.calls.length === 0) {
      if (textOnlyRetries < 1) {
        textOnlyRetries += 1;
        input.push({
          role: "user",
          content: [{ type: "input_text", text: "You did not call any tool. Call done(summary, verified_result) if verified complete, fail(reason) if blocked, or exec(code) to act." }],
        });
        continue;
      }
      terminal = {
        ok: false,
        summary: turn.text || "Model ended without calling done or fail.",
        error: "Model ended without calling done or fail.",
        code: "LIVE_NO_TERMINAL",
      };
      break;
    }
    textOnlyRetries = 0;

    if (turnShots.length > 0) {
      const latest = turnShots[turnShots.length - 1]!;
      state.framesSent += 1;
      const hdr = formatFrameHeader(latest.captured.frame, latest.protectedAuth);
      input.push({
        role: "user",
        content: [
          { type: "input_text", text: `Post-exec screenshot:\n${hdr}` },
          { type: "input_image", image_url: `data:${latest.captured.mimeType};base64,${latest.captured.bytes.toString("base64")}` },
        ],
      });
    }
  }

  return {
    ok: terminal?.ok === true,
    provider: "openai-responses",
    model: endpoint.model,
    summary: terminal?.summary ?? "Mini harness ended without calling done.",
    ...(terminal?.verifiedResult !== undefined ? { verifiedResult: terminal.verifiedResult } : {}),
    actions: state.actions,
    frames: {
      framesCaptured: state.framesCaptured,
      framesSent: state.framesSent,
      framesSkippedDuplicate: 0,
      frameLimitReached: false,
    },
    ...(transcripts.length ? { transcript: transcripts.join("\n").trim() } : {}),
    receipts: state.receipts,
    finalFrame: state.finalScreen?.frame,
    finalScreen: state.finalScreen,
    finalProtectedAuth: state.finalProtectedAuth,
    ...(terminal?.ok ? {} : { error: terminal?.error ?? "Mini harness did not complete", ...(terminal?.code ? { code: terminal.code } : {}) }),
  };
}

/** Run one Track 3 live pilot / mini code-mode harness session under an acquired DesktopLease. */
export async function runLivePilot(
  deps: { driver: MacDriver; config: MacosConfig },
  req: LivePilotRequest,
  signal: AbortSignal,
): Promise<LivePilotResult> {
  const startedAt = Date.now();
  const endpoint = resolveLiveEndpoint(deps.config.live, {
    provider: req.provider,
    pilotMode: req.pilotMode,
    model: req.model,
    thinkingLevel: req.thinkingLevel,
  });
  const effectivePilotMode: LivePilotMode = endpoint.provider === "gemini-live"
    ? "visual"
    : (req.pilotMode ?? deps.config.live.pilotMode ?? "code");

  // Operator config caps (> 0) act as ceilings that callers may tighten, never disable.
  const maxDurationMs = clampLimit(req.maxDurationMs, deps.config.live.maxDurationMs);
  const maxActions = clampLimit(req.maxActions, deps.config.live.maxActions);

  const runAc = new AbortController();
  const cancelTimeout = maxDurationMs > 0
    ? startDeadline(maxDurationMs, () => runAc.abort(new PeekabooError(`macos_live timed out after ${maxDurationMs}ms`, { code: "LIVE_TIMEOUT" })))
    : () => {};
  const combined = AbortSignal.any([signal, runAc.signal]);

  // Private FrameStore isolates live background frames from the outer session's FrameStore.
  const liveFrames = new FrameStore(deps.config.maxFrames);
  const controller = new LiveActionController({
    driver: deps.driver,
    config: deps.config,
    frames: liveFrames,
    via: req.via,
    signal: combined,
    maxActions,
    coordSpace: endpoint.provider === "gemini-live" ? "normalized-1000" : "pixels",
  });
  const shared: SharedLiveRuntime = {};
  const codeState: SharedCodeHarnessState = {
    actions: 0,
    receipts: [],
    framesCaptured: 0,
    framesSent: 0,
    finalProtectedAuth: false,
  };

  try {
    const res = endpoint.provider === "gemini-live"
      ? await runGeminiLivePilot(endpoint, req, controller, { ...deps, frames: liveFrames }, shared, combined)
      : effectivePilotMode === "code"
        ? await runCodeModeMiniHarness(endpoint, req, { ...deps, frames: liveFrames }, codeState, maxActions, combined)
        : await runOpenAiResponsesLivePilot(endpoint, req, controller, { ...deps, frames: liveFrames }, shared, combined);
    return { ...res, durationMs: Date.now() - startedAt };
  } catch (err) {
    const msg = errorMessage(err);
    const code = err instanceof PeekabooError ? err.code : undefined;
    const isCode = endpoint.provider === "openai-responses" && effectivePilotMode === "code";
    return {
      ok: false,
      provider: endpoint.provider,
      model: endpoint.model,
      summary: msg,
      actions: isCode ? codeState.actions : controller.actionsExecuted,
      durationMs: Date.now() - startedAt,
      frames: isCode
        ? { framesCaptured: codeState.framesCaptured, framesSent: codeState.framesSent, framesSkippedDuplicate: 0, frameLimitReached: false }
        : (shared.pump?.stats() ?? { framesCaptured: 0, framesSent: 0, framesSkippedDuplicate: 0, frameLimitReached: false }),
      receipts: isCode ? codeState.receipts : controller.allReceipts,
      finalFrame: isCode ? codeState.finalScreen?.frame : shared.pump?.latestFrame,
      finalScreen: isCode ? codeState.finalScreen : shared.pump?.latestScreen,
      finalProtectedAuth: isCode ? codeState.finalProtectedAuth : (shared.pump?.latestProtectedAuth ?? false),
      error: msg,
      ...(code ? { code } : {}),
    };
  } finally {
    cancelTimeout();
  }
}

export function createMacosLiveTool(deps: MacosToolDeps): OodaTool {
  return {
    name: "macos_live",
    label: "macOS Live Pilot (Mini Harness / Skydive Mode)",
    description:
      "Delegate a macOS desktop task to an ultra-lean, dedicated computer-use mini harness running under the desktop lease (zero outer SOUL/memory/whisperer/gate overhead). " +
      "Defaults to `pilotMode: 'code'` (runs multi-step `macos_exec` JS scripts with instant native AX actions in 1-2 ultra-fast turns) and also supports `pilotMode: 'visual'` (per-action VLM/continuous-video Skydive Mode). " +
      "Best for self-contained native GUI tasks (Calculator, TextEdit, Numbers/Excel, dialogs, legacy apps). Returns the verified outcome, telemetry, and final screenshot.",
    parameters: {
      type: "object",
      required: ["goal"],
      properties: {
        goal: { type: "string", description: "Clear natural-language goal and exact verification condition for the desktop task." },
        app: { type: "string", description: "Optional target application name (e.g. 'Calculator', 'Numbers', 'TextEdit')." },
        mode: { type: "string", enum: ["frontmost", "window", "screen"], description: "Capture mode for live frames." },
        pilotMode: { type: "string", enum: ["code", "visual"], description: "Execution mode: 'code' (default: ultra-lean JS code-mode mini harness) or 'visual' (per-action VLM loop)." },
        provider: { type: "string", enum: ["gemini-live", "openai-responses"], description: "Optional live backend override." },
        model: { type: "string", description: "Optional model override (e.g. 'gpt-6.3-astra', 'gpt-6.1-terra', 'gemini-4-live')." },
        thinkingLevel: { type: "string", enum: ["minimal", "low", "medium", "high"] },
        maxDurationMs: { type: "number", description: "Optional timeout override in ms (cannot exceed configured cap when cap > 0)." },
        maxActions: { type: "number", description: "Optional action limit override (cannot exceed configured cap when cap > 0)." },
        via: { type: "string", enum: ["auto", "peekaboo", "vnc"] },
      },
    },
    async execute(params, ctx): Promise<ToolExecutionResult> {
      const goal = str(params.goal);
      if (!goal) throw new Error("macos_live requires a non-empty goal");
      const app = str(params.app);
      if (app) checkAppPolicy(deps.config, app);
      const via = parseTransport(params.via);
      if (via === "vnc" && !vncActive(deps.config)) throw vncDisabledError();

      const mode = params.mode === "frontmost" || params.mode === "window" || params.mode === "screen" ? params.mode : undefined;
      const pilotMode = params.pilotMode === "code" || params.pilotMode === "visual" ? params.pilotMode : undefined;
      const provider = params.provider === "gemini-live" || params.provider === "openai-responses" ? params.provider : undefined;
      const thinkingLevel = params.thinkingLevel === "minimal" || params.thinkingLevel === "low" || params.thinkingLevel === "medium" || params.thinkingLevel === "high"
        ? params.thinkingLevel
        : undefined;

      // Fail fast on missing/ambiguous credentials BEFORE waiting on DesktopLease.
      resolveLiveEndpoint(deps.config.live, { provider, pilotMode, model: str(params.model), thinkingLevel });

      return deps.getLease().withLease(
        ctx.sessionId,
        { reason: `macos_live:${app ?? "desktop"}`, timeoutMs: deps.config.leaseTimeoutMs, signal: ctx.signal },
        async (_handle, leaseSignal) => {
          const result = await runLivePilot(
            { driver: deps.driver, config: deps.config },
            {
              goal,
              app,
              mode,
              pilotMode,
              provider,
              model: str(params.model),
              thinkingLevel,
              maxDurationMs: nonNegInt(params.maxDurationMs),
              maxActions: nonNegInt(params.maxActions),
              via,
              workspace: ctx.workspace,
            },
            leaseSignal,
          );
          const { finalScreen, finalProtectedAuth, ...summaryPayload } = result;
          // Record the final live screenshot in the outer session's FrameStore so subsequent macos_exec/macos_act calls can reference its frameId!
          let shots: Array<{ captured: CapturedScreen; protectedAuth: boolean }> = [];
          if (finalScreen) {
            const recorded = deps.getFrames(ctx.sessionId).record(finalScreen.frame);
            summaryPayload.finalFrame = recorded;
            shots = [{ captured: { ...finalScreen, frame: recorded }, protectedAuth: finalProtectedAuth }];
          }
          return framesToolResult(shots, summaryPayload, !result.ok);
        },
      );
    },
  };
}
