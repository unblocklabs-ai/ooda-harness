import { spawn } from "node:child_process";
import type { ChildProcessWithoutNullStreams } from "node:child_process";
import { createInterface } from "node:readline";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { Check, Errors } from "typebox/value";
import { defineOodaPlugin, isSilentReply, MAX_TIMER_MS, startTimer } from "@unblocklabs/ooda-sdk";
import type { OodaHostContext, OodaPluginManifest, OodaRunner, OodaToolDescriptor, RunnerRecordedToolCall, RunnerTurnRequest, RunnerTurnResult } from "@unblocklabs/ooda-sdk";

type TurnRequest = RunnerTurnRequest;
type TurnResult = RunnerTurnResult;

function textSetting(value: unknown, fallback: string): string {
  return typeof value === "string" && value.length ? value : fallback;
}

const manifest: OodaPluginManifest = JSON.parse(readFileSync(new URL("../ooda.plugin.json", import.meta.url), "utf8"));

function nonnegativeInteger(value: unknown, max = Number.MAX_SAFE_INTEGER): number | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= max ? value : undefined;
}

function nonnegativeNumber(value: unknown, max = Math.floor(Number.MAX_SAFE_INTEGER / 1_000)): number | undefined {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 && value <= max ? value : undefined;
}

function isPlainSchema(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function resolveLocalRef(root: Record<string, unknown>, ref: string): Record<string, unknown> | undefined {
  if (!ref.startsWith("#/")) return undefined;
  let current: unknown = root;
  for (const rawSeg of ref.slice(2).split("/")) {
    const seg = rawSeg.replaceAll("~1", "/").replaceAll("~0", "~");
    if (!isPlainSchema(current) || !Object.hasOwn(current, seg)) return undefined;
    current = current[seg];
  }
  return isPlainSchema(current) ? current : undefined;
}

function expandSchemaNodes(root: Record<string, unknown>, initial: unknown[]): Record<string, unknown>[] {
  const out: Record<string, unknown>[] = [];
  const seen = new Set<unknown>();
  const stack = [...initial];
  while (stack.length) {
    const node = stack.pop();
    if (!isPlainSchema(node) || seen.has(node)) continue;
    seen.add(node);
    if (typeof node.$ref === "string" && node.$ref.startsWith("#/")) {
      const resolved = resolveLocalRef(root, node.$ref);
      if (resolved) stack.push(resolved);
    }
    for (const key of ["allOf", "anyOf", "oneOf"] as const) {
      const branches = node[key];
      if (Array.isArray(branches)) {
        for (const branch of branches) stack.push(branch);
      }
    }
    out.push(node);
  }
  return out;
}

function isArraySchema(node: Record<string, unknown>): boolean {
  return node.type === "array"
    || (Array.isArray(node.type) && node.type.includes("array"))
    || Array.isArray(node.prefixItems)
    || (node.items !== undefined && typeof node.items === "object" && node.items !== null);
}

function decodePointerSegments(instancePath: string): string[] {
  if (!instancePath || instancePath === "/") return [];
  const stripped = instancePath.startsWith("/") ? instancePath.slice(1) : instancePath;
  return stripped.split("/").map((seg) => seg.replaceAll("~1", "/").replaceAll("~0", "~"));
}

function redactInstancePath(
  rootSchema: Record<string, unknown>,
  rawPath: string,
  rawInput: unknown,
): string {
  const segments = decodePointerSegments(rawPath);
  if (!segments.length) return "";
  let candidates: Record<string, unknown>[] = [rootSchema];
  let currentVal: unknown = rawInput;
  const safeSegments: string[] = [];

  for (const segment of segments) {
    const expanded = expandSchemaNodes(rootSchema, candidates);
    const isCanonicalIndex = /^(?:0|[1-9]\d*)$/.test(segment);

    if (isCanonicalIndex && Array.isArray(currentVal)) {
      const index = Number(segment);
      const nextFromArray: unknown[] = [];
      let matchedArray = false;
      for (const node of expanded) {
        if (!isArraySchema(node)) continue;
        matchedArray = true;
        if (Array.isArray(node.prefixItems) && index < node.prefixItems.length) {
          nextFromArray.push(node.prefixItems[index]);
        } else if (Array.isArray(node.items) && index < node.items.length) {
          nextFromArray.push(node.items[index]);
        } else if (isPlainSchema(node.items)) {
          nextFromArray.push(node.items);
        } else if (isPlainSchema(node.additionalItems)) {
          nextFromArray.push(node.additionalItems);
        }
      }
      if (matchedArray) {
        safeSegments.push(segment);
        candidates = expandSchemaNodes(rootSchema, nextFromArray);
        currentVal = currentVal[index];
        continue;
      }
    }

    const nextFromProps: unknown[] = [];
    let matchedProp = false;
    for (const node of expanded) {
      const props = node.properties;
      if (isPlainSchema(props) && Object.hasOwn(props, segment)) {
        matchedProp = true;
        nextFromProps.push(props[segment]);
      }
    }
    if (matchedProp) {
      safeSegments.push(segment);
      candidates = expandSchemaNodes(rootSchema, nextFromProps);
      currentVal = isPlainSchema(currentVal) && Object.hasOwn(currentVal, segment) ? currentVal[segment] : undefined;
      continue;
    }

    // Undeclared property, map key (including numeric map keys), or patternProperties key: redact as "*".
    safeSegments.push("*");
    const nextFromDynamic: unknown[] = [];
    for (const node of expanded) {
      if (isPlainSchema(node.additionalProperties)) {
        nextFromDynamic.push(node.additionalProperties);
      }
      if (isPlainSchema(node.patternProperties)) {
        for (const [pattern, sub] of Object.entries(node.patternProperties)) {
          try {
            if (new RegExp(pattern).test(segment)) nextFromDynamic.push(sub);
          } catch { /* ignore invalid regex */ }
        }
      }
    }
    candidates = expandSchemaNodes(rootSchema, nextFromDynamic);
    currentVal = isPlainSchema(currentVal) && Object.hasOwn(currentVal, segment) ? currentVal[segment] : undefined;
  }

  return safeSegments.join(".");
}

function formatSchemaLiteral(value: unknown): string {
  return typeof value === "string" ? JSON.stringify(value) : String(value);
}

function formatValidationIssue(
  rootSchema: Record<string, unknown>,
  rawInput: unknown,
  issue: {
    keyword?: string;
    schemaPath?: string;
    instancePath?: string;
    message?: string;
    params?: Record<string, unknown>;
  },
): string | undefined {
  // Skip redundant inner additionalProperties false-schema marker when the parent reports additionalProperties.
  if (issue.keyword === "boolean" && issue.message === "schema is false") return undefined;
  const rawPath = typeof issue.instancePath === "string" ? issue.instancePath : "";
  const safePath = redactInstancePath(rootSchema, rawPath, rawInput);
  const fieldPath = safePath || "$";
  const prefix = safePath ? `${safePath}: ` : "";
  const params = isPlainSchema(issue.params) ? issue.params : undefined;

  switch (issue.keyword) {
    case "required": {
      if (Array.isArray(params?.requiredProperties) && params.requiredProperties.length) {
        const missing = params.requiredProperties.filter((prop): prop is string => typeof prop === "string");
        if (missing.length) {
          return `${prefix}missing required ${missing.length === 1 ? "field" : "fields"} ${missing.join(", ")}`;
        }
      }
      return `${prefix}missing required field`;
    }
    case "additionalProperties": {
      // Never echo raw undeclared/map property names from params.additionalProperties.
      const targetNode = typeof issue.schemaPath === "string"
        ? (issue.schemaPath === "#" ? rootSchema : resolveLocalRef(rootSchema, issue.schemaPath))
        : undefined;
      if (targetNode && isPlainSchema(targetNode.additionalProperties)) {
        return `${prefix}has invalid additional property value`;
      }
      return `${prefix}unexpected additional properties`;
    }
    case "propertyNames":
      // Never echo raw property names from params.propertyNames or issue.message.
      return `${prefix}has invalid property name`;
    case "type": {
      const expected = params?.type;
      if (typeof expected === "string") return `${fieldPath}: must be ${expected}`;
      if (Array.isArray(expected) && expected.every((entry): entry is string => typeof entry === "string")) {
        return `${fieldPath}: must be ${expected.join(" or ")}`;
      }
      return `${fieldPath}: invalid type`;
    }
    case "enum": {
      if (Array.isArray(params?.allowedValues) && params.allowedValues.length) {
        const allowed = params.allowedValues.map(formatSchemaLiteral).join(", ");
        return `${fieldPath}: must be one of [${allowed}]`;
      }
      return `${fieldPath}: must match an allowed value`;
    }
    case "const":
      return params && Object.hasOwn(params, "allowedValue")
        ? `${fieldPath}: must equal ${formatSchemaLiteral(params.allowedValue)}`
        : `${fieldPath}: must match constant value`;
    case "minimum":
    case "maximum":
    case "exclusiveMinimum":
    case "exclusiveMaximum": {
      const cmp = typeof params?.comparison === "string" ? params.comparison : undefined;
      const limit = typeof params?.limit === "number" ? params.limit : undefined;
      if (cmp && limit !== undefined) return `${fieldPath}: must be ${cmp} ${limit}`;
      return `${fieldPath}: out of range`;
    }
    case "multipleOf":
      return typeof params?.multipleOf === "number"
        ? `${fieldPath}: must be a multiple of ${params.multipleOf}`
        : `${fieldPath}: invalid multiple`;
    case "minLength":
      return typeof params?.limit === "number"
        ? `${fieldPath}: must have at least ${params.limit} characters`
        : `${fieldPath}: too short`;
    case "maxLength":
      return typeof params?.limit === "number"
        ? `${fieldPath}: must have at most ${params.limit} characters`
        : `${fieldPath}: too long`;
    case "pattern":
      return typeof params?.pattern === "string"
        ? `${fieldPath}: must match pattern ${JSON.stringify(params.pattern)}`
        : `${fieldPath}: invalid format`;
    case "format":
      return typeof params?.format === "string"
        ? `${fieldPath}: must match format ${JSON.stringify(params.format)}`
        : `${fieldPath}: invalid format`;
    case "minItems":
      return typeof params?.limit === "number"
        ? `${fieldPath}: must have at least ${params.limit} items`
        : `${fieldPath}: too few items`;
    case "maxItems":
      return typeof params?.limit === "number"
        ? `${fieldPath}: must have at most ${params.limit} items`
        : `${fieldPath}: too many items`;
    case "uniqueItems":
      return `${fieldPath}: must not have duplicate items`;
    case "minProperties":
      return typeof params?.limit === "number"
        ? `${fieldPath}: must have at least ${params.limit} properties`
        : `${fieldPath}: too few properties`;
    case "maxProperties":
      return typeof params?.limit === "number"
        ? `${fieldPath}: must have at most ${params.limit} properties`
        : `${fieldPath}: too many properties`;
    case "dependentRequired": {
      const deps = Array.isArray(params?.dependencies)
        ? params.dependencies.filter((dep): dep is string => typeof dep === "string")
        : [];
      return deps.length
        ? `${prefix}missing required ${deps.length === 1 ? "field" : "fields"} ${deps.join(", ")}`
        : `${prefix}missing dependent required field`;
    }
    case "anyOf":
      return `${fieldPath}: must match at least one allowed schema`;
    case "oneOf":
      return `${fieldPath}: must match exactly one allowed schema`;
    case "not":
      return `${fieldPath}: must not match disallowed schema`;
    case "contains":
    case "minContains":
    case "maxContains":
      return `${fieldPath}: must contain a matching item`;
    default:
      return `${fieldPath}: invalid value`;
  }
}

/**
 * Field-path diagnostics for `raw` against `schema` that never echo input values or keys. The runner
 * itself uses it only for non-object arguments; invalid objects are left to the host, which authorizes
 * the call before validating.
 */
export function formatInvalidToolArguments(
  name: string,
  schema: OodaToolDescriptor["parameters"],
  raw: unknown,
): string {
  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) {
    return `Invalid arguments for ${name}: arguments must be an object`;
  }
  const rootSchema = isPlainSchema(schema) ? schema : {};
  const issues: string[] = [];
  const seen = new Set<string>();
  for (const err of Errors(schema, raw)) {
    const formatted = formatValidationIssue(rootSchema, raw, err as {
      keyword?: string;
      schemaPath?: string;
      instancePath?: string;
      message?: string;
      params?: Record<string, unknown>;
    });
    if (!formatted || seen.has(formatted)) continue;
    seen.add(formatted);
    issues.push(formatted);
  }
  if (!issues.length) return `Invalid arguments for ${name}`;
  return `Invalid arguments for ${name}: ${issues.join("; ")}`;
}

function settings({ pluginConfig: config }: OodaHostContext) {
  return {
    command: textSetting(config.command, "codex"),
    codexHome: typeof config.codexHome === "string" ? config.codexHome : null,
    approvalPolicy: textSetting(config.approvalPolicy, "never"),
    sandboxMode: textSetting(config.sandboxMode, "danger-full-access"),
    configOverrides: object(config.configOverrides),
    allowAdditionalPermissions: config.allowAdditionalPermissions === true,
    killGraceMs: nonnegativeInteger(config.killGraceMs, MAX_TIMER_MS) ?? 1_250,
    rpcTimeoutMs: nonnegativeInteger(config.rpcTimeoutMs, MAX_TIMER_MS) ?? 30_000,
    idleTimeoutSec: nonnegativeNumber(config.idleTimeoutSec) ?? 600,
    stderrMaxChars: nonnegativeInteger(config.stderrMaxChars) ?? 4096,
    computerUseServers: Array.isArray(config.computerUseServers)
      ? config.computerUseServers.filter((server): server is string => typeof server === "string")
      : ["computer-use", "node_repl", "cua_repl"],
  };
}

function object(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

const inputText = (text: string) => ({ type: "text", text, text_elements: [] });
type RpcId = string | number;
type TurnEvent = { id?: RpcId; method: string; params: Record<string, unknown> };
type Turn =
  | { phase: "starting"; threadId: string; provisionalEvents: TurnEvent[] }
  | { phase: "running"; threadId: string; turnId: string }
  | { phase: "interrupting"; threadId: string; turnId?: string; provisionalEvents?: TurnEvent[] }
  | { phase: "terminal" };
const turnRequests = new Set([
  "item/tool/call", "item/commandExecution/requestApproval", "item/fileChange/requestApproval",
  "item/permissions/requestApproval", "mcpServer/elicitation/request",
]);
const turnNotifications = new Set([
  "turn/started", "turn/completed", "item/agentMessage/delta", "item/reasoning/textDelta",
  "item/reasoning/summaryTextDelta", "item/started", "item/completed", "thread/tokenUsage/updated", "error",
]);

function killProcessGroup(child: ChildProcessWithoutNullStreams, signal: NodeJS.Signals): void {
  if (child.pid && process.platform !== "win32") {
    try {
      process.kill(-child.pid, signal);
      return;
    } catch (error) {
      if (object(error).code === "ESRCH") return;
    }
  }
  child.kill(signal);
}

class RpcError extends Error {}

class AppServer {
  private readonly child: ChildProcessWithoutNullStreams;
  private readonly lines: ReturnType<typeof createInterface>;
  private readonly closed: Promise<void>;
  private readonly pending = new Map<number, { resolve(value: unknown): void; reject(error: Error): void }>();
  private readonly config: ReturnType<typeof settings>;
  private childClosed = false;
  private closing = false;
  private nextId = 0;
  private failure?: Error;

  constructor(config: ReturnType<typeof settings>, cwd: string,
    receive: (message: Record<string, unknown>) => void, onFailure: (error: Error) => void) {
    this.config = config;
    this.child = spawn(config.command, ["app-server", "--listen", "stdio://"], {
      cwd, stdio: "pipe", detached: process.platform !== "win32",
      env: { ...process.env, ...(config.codexHome && { CODEX_HOME: config.codexHome }) },
    });
    this.closed = new Promise((resolve) => this.child.once("close", () => {
      this.childClosed = true;
      resolve();
    }));
    let stderr = "";
    this.child.stderr.setEncoding("utf8");
    this.child.stderr.on("data", (chunk: string) => {
      stderr += chunk;
      if (config.stderrMaxChars) stderr = stderr.slice(-config.stderrMaxChars);
    });
    const fail = (error: Error) => {
      if (this.failure) return;
      this.failure = error;
      for (const request of this.pending.values()) request.reject(error);
      this.pending.clear();
      onFailure(error);
    };
    this.child.on("error", fail);
    this.child.stdin.on("error", fail);
    this.child.on("close", (code, sig) => fail(new Error(`Codex app-server exited (${sig ?? code})${stderr ? `: ${stderr.trim()}` : ""}`)));
    this.lines = createInterface({ input: this.child.stdout, crlfDelay: Infinity });
    this.lines.on("error", fail);
    this.lines.on("close", () => {
      if (!this.closing) fail(new Error(`Codex app-server stdout closed unexpectedly${stderr ? `: ${stderr.trim()}` : ""}`));
    });
    this.lines.on("line", (line) => {
      if (!line.trim() || this.failure) return;
      try {
        const message = object(JSON.parse(line));
        if (typeof message.method === "string") return receive(message);
        if (typeof message.id !== "number") return;
        const request = this.pending.get(message.id);
        if (!request) return;
        this.pending.delete(message.id);
        if (message.error) request.reject(new RpcError(String(object(message.error).message ?? "Codex RPC error")));
        else try {
          request.resolve(message.result);
        } catch (err) {
          request.reject(err instanceof Error ? err : new Error(String(err)));
          throw err;
        }
      } catch (err) {
        fail(err instanceof Error ? err : new Error(String(err)));
      }
    });
  }

  allocateId(): number {
    return ++this.nextId;
  }

  write(message: Record<string, unknown>): void {
    if (this.failure) throw this.failure;
    if (this.closing || !this.child.stdin.writable) throw new Error("Codex stdin is closed");
    // Codex app-server's stdio dialect omits the jsonrpc version field.
    this.child.stdin.write(`${JSON.stringify(message)}\n`);
  }

  async request(method: string, params: Record<string, unknown>,
    onResult?: (value: Record<string, unknown>) => void): Promise<Record<string, unknown>> {
    const id = ++this.nextId;
    const { rpcTimeoutMs } = this.config;
    let cancel: (() => void) | undefined;
    try {
      const value = await new Promise<unknown>((resolve, reject) => {
        this.pending.set(id, {
          resolve(value) {
            // A response can establish authority for the very next line in the same stdout chunk.
            onResult?.(object(value));
            resolve(value);
          },
          reject,
        });
        if (rpcTimeoutMs) cancel = startTimer(rpcTimeoutMs, () => {
          this.pending.delete(id);
          reject(new Error(`Codex RPC timed out: ${method}`));
        });
        this.write({ id, method, params });
      });
      return object(value);
    } finally {
      cancel?.();
      this.pending.delete(id);
    }
  }

  async close(): Promise<void> {
    this.closing = true;
    const error = new Error("Codex app-server is closing");
    for (const request of this.pending.values()) request.reject(error);
    this.pending.clear();
    this.lines.close();
    this.child.stdin.end();
    if (this.childClosed) return;
    const { killGraceMs } = this.config;
    if (killGraceMs === 0) {
      killProcessGroup(this.child, "SIGKILL");
      await this.closed;
      return;
    }
    const term = startTimer(Math.min(250, Math.floor(killGraceMs / 2)), () => killProcessGroup(this.child, "SIGTERM"));
    const force = startTimer(killGraceMs, () => killProcessGroup(this.child, "SIGKILL"));
    try { await this.closed; } finally { term(); force(); }
  }
}

function wireTools(tools: OodaToolDescriptor[]): Map<string, OodaToolDescriptor> {
  const valid = /^[A-Za-z0-9_-]{1,64}$/;
  const registry = new Map(tools.filter(({ name }) => valid.test(name)).map((tool) => [tool.name, tool]));
  for (const tool of tools) {
    if (valid.test(tool.name)) continue;
    const stem = tool.name.replace(/[^A-Za-z0-9_-]/g, "_").slice(0, 29);
    const hash = createHash("sha256").update(tool.name).digest("hex").slice(0, 24);
    const alias = `ooda_tool_${stem}_${hash}`;
    let wireName = alias;
    for (let suffix = 1; registry.has(wireName); suffix++) {
      const tail = `_${suffix}`;
      wireName = alias.slice(0, 64 - tail.length) + tail;
    }
    registry.set(wireName, tool);
  }
  return registry;
}

const tokenKeys = { inputTokens: "inputTokens", outputTokens: "outputTokens", cachedInputTokens: "cacheReadTokens" } as const;

class TurnTracker {
  readonly toolCalls: RunnerRecordedToolCall[] = [];
  private readonly messages = new Map<string, string>();
  private readonly baseline: NonNullable<TurnResult["usage"]> = {};
  private readonly resumed: boolean;
  private readonly onEvent: TurnRequest["onEvent"];
  private usage?: TurnResult["usage"];

  constructor(resumed: boolean, onEvent: TurnRequest["onEvent"]) {
    this.resumed = resumed;
    this.onEvent = onEvent;
  }

  startMessage(id: string): void {
    if (!this.messages.has(id)) this.messages.set(id, "");
  }

  appendMessage(id: string, delta: string): void {
    this.messages.set(id, (this.messages.get(id) ?? "") + delta);
    this.onEvent?.({ type: "delta", text: delta });
  }

  completeMessage(id: string, text: string): void {
    const streamed = this.messages.get(id) ?? "";
    if (text.startsWith(streamed) && text.length > streamed.length) this.appendMessage(id, text.slice(streamed.length));
    this.messages.set(id, text);
  }

  updateUsage(tokenUsage: unknown): void {
    const { total, last } = object(tokenUsage);
    const totals = object(total);
    const latest = object(last);
    for (const [wireKey, key] of Object.entries(tokenKeys)) {
      const count = nonnegativeInteger(totals[wireKey]);
      const step = nonnegativeInteger(latest[wireKey]);
      if (count !== undefined) {
        if (this.baseline[key] === undefined) {
          // A resumed thread's total alone cannot distinguish this turn from earlier usage.
          if (!this.resumed) this.baseline[key] = 0;
          else if (step !== undefined && step <= count) this.baseline[key] = count - step;
          else continue;
        }
        const baseline = this.baseline[key];
        (this.usage ??= { cacheReadIncludedInInput: true })[key] = Math.max(0, count - baseline);
      } else if (step !== undefined && this.baseline[key] === undefined) {
        (this.usage ??= { cacheReadIncludedInInput: true })[key] = step;
      }
    }
  }

  result(lane: TurnRequest["lane"]): Pick<TurnResult, "text" | "noReply" | "usage" | "toolCalls"> {
    const messages = [...this.messages.values()];
    return {
      text: messages.filter(Boolean).join("\n\n"),
      ...(isSilentReply(messages.at(-1), lane) ? { noReply: true } : {}),
      ...(this.usage && { usage: this.usage }),
      toolCalls: this.toolCalls,
    };
  }
}

interface ActiveTurn {
  controller: AbortController;
  done: Promise<TurnResult>;
  steer?: (text: string) => Promise<boolean>;
}

function toolName(item: Record<string, unknown>): string | undefined {
  switch (item.type) {
    case "commandExecution": return "shell";
    case "fileChange": return "apply_patch";
    case "mcpToolCall": return `${item.server}/${item.tool}`;
    case "webSearch": return "web_search";
    case "collabAgentToolCall": return String(item.tool ?? "agent");
    // Dynamic calls are emitted at the registry boundary so retransmissions cannot duplicate events.
    default: return undefined;
  }
}

class CodexCliRunner implements OodaRunner {
  readonly id = "codex-cli";
  readonly capabilities = {
    supportsFreshFrame: true, supportsNativeResume: true, supportsLiveSteer: true,
    enforcesHarnessToolList: false, supportsImages: true,
  };
  private readonly active = new Map<string, ActiveTurn>();
  private readonly activeThreads = new Set<string>();
  private disposed = false;
  private readonly host: OodaHostContext;

  constructor(host: OodaHostContext) { this.host = host; }

  get defaultModel(): string { return textSetting(this.host.pluginConfig.model, "gpt-6.2-sol"); }

  async runTurn(req: TurnRequest): Promise<TurnResult> {
    if (this.disposed) throw new Error("Codex CLI runner is disposed");
    if (this.active.has(req.sessionId)) throw new Error(`Codex turn already active for ${req.sessionId}`);
    const controller = new AbortController();
    const signal = req.signal ? AbortSignal.any([req.signal, controller.signal]) : controller.signal;
    // Reserve the turn before listTools or any other synchronous host callback can re-enter dispose.
    const done = Promise.resolve().then(() => this.execute(req, signal, active));
    const active: ActiveTurn = { controller, done };
    this.active.set(req.sessionId, active);
    try {
      return await done;
    } finally {
      this.active.delete(req.sessionId);
    }
  }

  private async execute(req: TurnRequest, signal: AbortSignal, active: ActiveTurn): Promise<TurnResult> {
    const started = Date.now();
    const cfg = settings(this.host);
    const workspace = this.host.workspace;
    const model = req.model ?? this.defaultModel;
    const autoApprove = req.autoApproveRunnerPrompts ?? this.host.defaults.autoApproveRunnerPrompts;
    const situated = req.contextStrategy === "situated";
    let nativeHandleId = situated ? undefined : req.nativeHandleId ?? undefined;
    const tracker = new TurnTracker(Boolean(nativeHandleId), req.onEvent);
    const result = (aborted: boolean): TurnResult => ({
      runId: req.runId, sessionId: req.sessionId, runner: this.id, model, nativeHandleId: situated ? undefined : nativeHandleId,
      ...tracker.result(req.lane), durationMs: Date.now() - started,
      ...(aborted && { aborted: true }),
    });
    if (signal.aborted) return result(true);
    const registry = wireTools(this.host.listTools(req.allowedToolNames));
    if (signal.aborted) return result(true);
    const toolAbort = new AbortController();
    const { signal: toolSignal } = toolAbort;
    const tools = new Map<string, ReturnType<typeof callTool>>();
    const nativeTools = new Map<string, { time: number; args: Record<string, unknown> }>();
    const endedTools = new Set<string>();
    let turn: Turn | undefined;
    let cancelInterrupt: (() => void) | undefined;
    let cancelIdle: (() => void) | undefined;
    let activeHostTools = 0;
    let peerShutdown: Promise<void> | undefined;
    const stopPeer = (): Promise<void> => peerShutdown ??= peer.close();
    const clearIdleWatchdog = () => {
      cancelIdle?.();
      cancelIdle = undefined;
    };
    let settle!: (error?: Error, interrupted?: boolean) => void;
    const completion = new Promise<boolean>((resolve, reject) => {
      settle = (error, interrupted) => {
        if (turn?.phase === "terminal") return;
        turn = { phase: "terminal" };
        clearIdleWatchdog();
        stopPeer();
        toolAbort.abort();
        if (error && !signal.aborted) reject(error);
        else resolve(signal.aborted || interrupted === true);
      };
    });
    const fail = (err: unknown) => settle(err instanceof Error ? err : new Error(String(err)));
    const hasActiveToolWork = () => activeHostTools > 0 || nativeTools.size > 0;
    const refreshIdleWatchdog = () => {
      clearIdleWatchdog();
      if (!(cfg.idleTimeoutSec > 0) || turn?.phase !== "running" || hasActiveToolWork() || signal.aborted) return;
      cancelIdle = startTimer(Math.min(cfg.idleTimeoutSec * 1_000, Number.MAX_SAFE_INTEGER), () => {
        const current = turn;
        if (current?.phase !== "running" || hasActiveToolWork() || signal.aborted) return;
        this.host.logger.warn("Codex CLI turn idle timeout", { runId: req.runId, idleTimeoutSec: cfg.idleTimeoutSec });
        try {
          peer.write({
            id: peer.allocateId(),
            method: "turn/interrupt",
            params: { threadId: current.threadId, turnId: current.turnId },
          });
        } catch { /* Peer may already be closing or broken. */ }
        settle(new Error(`Codex turn stalled for ${cfg.idleTimeoutSec}s`));
      });
    };

    const toolFailure = (text: string) => ({ success: false, contentItems: [{ type: "inputText", text }] });
    const callTool = async (callId: string, wireName: string, raw: unknown) => {
      const tool = registry.get(wireName);
      if (!tool) {
        refreshIdleWatchdog();
        return toolFailure(`Unknown tool: ${wireName}`);
      }
      const { name } = tool;
      // A non-object is a protocol error that names no part of the schema.
      if (raw === null || typeof raw !== "object" || Array.isArray(raw)) {
        refreshIdleWatchdog();
        return toolFailure(formatInvalidToolArguments(name, tool.parameters, raw));
      }
      const args = object(raw);
      // `registry` is a turn-start snapshot, and the run's grant can narrow mid-turn. Schema diagnostics
      // disclose the tool's schema, so they never come from the snapshot: an invalid call goes to the
      // host, which authorizes the run first (live policy, deny list, job scope) and only then validates.
      // Its refusal or redacted diagnostics become the call's failure, with no tool event.
      const invalid = !Check(tool.parameters, args);
      const time = Date.now();
      let isError: boolean;
      let resultText: string;
      let contentItems;
      activeHostTools++;
      refreshIdleWatchdog();
      try {
        if (!invalid) req.onEvent?.({ type: "tool_start", toolCallId: callId, toolName: name, args });
        toolSignal.throwIfAborted();
        const output = await this.host.executeTool(name, args, { runId: req.runId, toolCallId: callId, signal: toolSignal });
        isError = output.isError ?? false;
        resultText = output.content.flatMap((part) => part.type === "text" ? [part.text] : []).join("\n");
        contentItems = output.content.map((item) => item.type === "text"
          ? { type: "inputText", text: item.text }
          : { type: "inputImage", imageUrl: `data:${item.mimeType};base64,${item.data}` });
      } catch (error) {
        isError = true;
        resultText = String(error);
        contentItems = toolFailure(resultText).contentItems;
      } finally {
        activeHostTools--;
        refreshIdleWatchdog();
      }
      if (invalid && isError) return toolFailure(resultText || `Invalid arguments for ${name}`);
      // The host's live schema accepted what the snapshot rejected, and the tool ran: record it as usual.
      if (invalid) req.onEvent?.({ type: "tool_start", toolCallId: callId, toolName: name, args });
      const durationMs = Date.now() - time;
      tracker.toolCalls.push({ toolCallId: callId, toolName: name, args, resultText, isError, durationMs });
      req.onEvent?.({ type: "tool_end", toolCallId: callId, toolName: name, isError, durationMs, summary: resultText });
      return { success: !isError, contentItems };
    };

    const handleItem = (item: Record<string, unknown>, complete: boolean) => {
      if (typeof item.id !== "string") return;
      if (item.type === "agentMessage") {
        if (complete && typeof item.text === "string") tracker.completeMessage(item.id, item.text);
        else if (!complete) tracker.startMessage(item.id);
        return;
      }
      const name = toolName(item);
      if (!name || endedTools.has(item.id)) return;
      const args = item.type === "commandExecution" ? { command: item.command } : object(item.arguments);
      if (!complete && !nativeTools.has(item.id)) {
        nativeTools.set(item.id, { time: Date.now(), args });
        req.onEvent?.({ type: "tool_start", toolCallId: item.id, toolName: name, args });
      } else if (complete) {
        const start = nativeTools.get(item.id);
        nativeTools.delete(item.id);
        endedTools.add(item.id);
        const durationMs = start ? Date.now() - start.time : 0;
        const isError = ["failed", "declined", "interrupted"].includes(String(item.status)) ||
          Boolean(item.error) || (typeof item.exitCode === "number" && item.exitCode !== 0);
        const output = item.aggregatedOutput ?? item.result ?? item.error ?? "";
        const resultText = typeof output === "string" ? output : JSON.stringify(output);
        tracker.toolCalls.push({ toolCallId: item.id, toolName: name, args: start?.args ?? args, resultText, isError, durationMs });
        req.onEvent?.({ type: "tool_end", toolCallId: item.id, toolName: name,
          durationMs, isError, summary: resultText });
      }
    };
    const completeTurn = (turn: Record<string, unknown>) => {
      if (Array.isArray(turn.items)) for (const item of turn.items) handleItem(object(item), true);
      if (turn.status === "interrupted") settle(undefined, true);
      else if (turn.status === "completed") settle();
      else settle(new Error(String(object(turn.error).message ?? `Codex turn ended with status ${String(turn.status)}`)));
    };

    const sendInterrupt = (threadId: string, turnId: string) => {
      void peer.request("turn/interrupt", { threadId, turnId }).catch(fail);
    };
    const interrupt = () => {
      const current = turn;
      if (current?.phase === "terminal" || current?.phase === "interrupting") return;
      if (!current || cfg.killGraceMs === 0) return settle();
      const turnId = current.phase === "running" ? current.turnId : undefined;
      turn = current.phase === "starting"
        ? { phase: "interrupting", threadId: current.threadId, provisionalEvents: current.provisionalEvents }
        : { phase: "interrupting", threadId: current.threadId, turnId };
      clearIdleWatchdog();
      toolAbort.abort();
      cancelInterrupt = startTimer(1_500, () => settle());
      if (turnId) sendInterrupt(current.threadId, turnId);
    };
    const handleRequest = (id: RpcId, method: string, params: Record<string, unknown>) => {
      const current = turn;
      const inThread = current?.phase === "running" && !signal.aborted && params.threadId === current.threadId;
      const inTurn = inThread && params.turnId === current.turnId;
      const inTurnOrNullTurn = inThread && (params.turnId === null || inTurn);
      const canApprove = inTurn && autoApprove;
      if (method !== "item/tool/call") {
        if (method === "item/commandExecution/requestApproval" || method === "item/fileChange/requestApproval") {
          const command = method === "item/commandExecution/requestApproval";
          const allowed = canApprove && typeof params.itemId === "string" && (command
            ? (params.kind === undefined || params.kind === "command") && params.networkApprovalContext == null &&
              (params.additionalPermissions == null || cfg.allowAdditionalPermissions) &&
              (!Array.isArray(params.availableDecisions) || params.availableDecisions.includes("accept"))
            : params.grantRoot == null);
          peer.write({ id, result: { decision: allowed ? "accept" : "decline" } });
        } else if (method === "item/permissions/requestApproval") {
          const allowed = canApprove && cfg.allowAdditionalPermissions;
          peer.write({ id, result: { permissions: allowed ? object(params.permissions) : {}, scope: "turn" } });
        } else if (method === "mcpServer/elicitation/request") {
          const serverName = typeof params.serverName === "string" ? params.serverName : "";
          const serverAllowed = cfg.computerUseServers.includes("*") || cfg.computerUseServers.includes(serverName);
          const modeAllowed = params.mode === "form" || params.mode === "openai/form" || params.mode === "openaiForm";
          const schema = object(params.requestedSchema);
          const properties = object(schema.properties);
          const names = Object.keys(properties);
          const field = names[0];
          const validForm = schema.type === "object" && schema.properties !== null && typeof schema.properties === "object" &&
            !Array.isArray(schema.properties) && (names.length === 0 || (names.length === 1 &&
              ["accept", "allow", "approve", "approved", "confirm", "confirmed"].includes(field) && object(properties[field]).type === "boolean")) &&
            (!Array.isArray(schema.required) || schema.required.every((key) => names.includes(key)));
          const allowed = inTurnOrNullTurn && autoApprove && serverAllowed && modeAllowed && validForm;
          const content = allowed ? (field ? { [field]: true } : {}) : null;
          peer.write({ id, result: { action: allowed ? "accept" : "decline", content, _meta: null } });
        } else peer.write({ id, error: { code: -32601, message: "Unsupported request" } });
        if (inTurnOrNullTurn) refreshIdleWatchdog();
        return;
      }
      const { callId, tool, namespace } = params;
      if (!inTurn || typeof callId !== "string" || typeof tool !== "string" || namespace != null) {
        peer.write({ id, result: toolFailure("Tool call does not belong to the active Codex turn") });
        return;
      }
      let call = tools.get(callId);
      if (!call) {
        // Own this call before onEvent or executeTool can synchronously abort the turn.
        let attach!: (work: ReturnType<typeof callTool>) => void;
        call = new Promise((resolve) => { attach = resolve; });
        tools.set(callId, call);
        attach(callTool(callId, tool, params.arguments).catch((err: unknown) => toolFailure(String(err))));
      }
      void call.then((output) => { if (turn?.phase === "running") peer.write({ id, result: output }); }).catch(fail);
    };
    const notificationTurnId = (params: Record<string, unknown>) => {
      const nestedId = object(params.turn).id;
      if (params.turnId != null && nestedId != null && params.turnId !== nestedId) return undefined;
      return params.turnId ?? nestedId;
    };
    const isTerminalNotification = ({ method, params }: TurnEvent) =>
      method === "turn/completed" || (method === "error" && params.willRetry !== true);
    const handleNotification = (method: string, params: Record<string, unknown>) => {
      switch (method) {
        case "item/agentMessage/delta":
          if (typeof params.itemId === "string" && typeof params.delta === "string") tracker.appendMessage(params.itemId, params.delta);
          break;
        case "item/reasoning/textDelta": case "item/reasoning/summaryTextDelta":
          if (typeof params.delta === "string") req.onEvent?.({ type: "thinking", text: params.delta });
          break;
        case "item/started": case "item/completed":
          handleItem(object(params.item), method === "item/completed");
          break;
        case "turn/completed":
          completeTurn(object(params.turn));
          break;
        case "thread/tokenUsage/updated":
          tracker.updateUsage(params.tokenUsage);
          break;
        case "error":
          if (params.willRetry !== true) settle(new Error(String(object(params.error).message ?? "Codex turn failed")));
          break;
      }
    };
    const receiveTurnEvent = ({ id, method, params }: TurnEvent) => {
      const current = turn;
      if (current?.phase === "terminal") return;
      const notification = id === undefined && turnNotifications.has(method);
      const eventTurn = id === undefined ? notificationTurnId(params) : params.turnId;
      const provisionalEvents = current?.phase === "starting" || current?.phase === "interrupting" ? current.provisionalEvents : undefined;
      if (provisionalEvents && params.threadId === current?.threadId && typeof eventTurn === "string" &&
        (notification || (id !== undefined && turnRequests.has(method)))) {
        provisionalEvents.push({ id, method, params });
        return;
      }
      if (id !== undefined) return handleRequest(id, method, params);
      if ((current?.phase === "running" || current?.phase === "interrupting") &&
        params.threadId === current.threadId && typeof eventTurn === "string" && eventTurn === current.turnId) {
        if (notification) {
          handleNotification(method, params);
          if (turn?.phase === "running") refreshIdleWatchdog();
        } else if (current.phase === "running") {
          refreshIdleWatchdog();
        }
      }
    };
    const peer = new AppServer(cfg, workspace, (message) => {
      if (typeof message.method !== "string") return;
      const id = typeof message.id === "string" || typeof message.id === "number" ? message.id : undefined;
      receiveTurnEvent({ id, method: message.method, params: object(message.params) });
    }, fail);

    let lockedThreadId: string | undefined;
    const isTerminal = () => turn?.phase === "terminal";
    const start = async (): Promise<boolean> => {
      await peer.request("initialize", {
        clientInfo: { name: manifest.id, version: manifest.version }, capabilities: { experimentalApi: true },
      });
      if (isTerminal()) return completion;
      peer.write({ method: "initialized", params: {} });
      const common = { cwd: workspace, model, approvalPolicy: cfg.approvalPolicy, sandbox: cfg.sandboxMode,
        // The harness owns project instructions, including private-file filtering.
        developerInstructions: req.systemPrompt, config: { ...cfg.configOverrides, project_doc_max_bytes: 0, "memories.use_memories": false } };
      if (nativeHandleId) {
        if (this.activeThreads.has(nativeHandleId)) throw new Error("Codex thread already has an active turn");
        this.activeThreads.add(nativeHandleId);
        lockedThreadId = nativeHandleId;
      }
      const thread = await (nativeHandleId
        ? peer.request("thread/resume", { ...common, threadId: nativeHandleId, excludeTurns: true }).catch((error: unknown) => {
          if (error instanceof RpcError && /^(?:thread not found\s*(?::|$)|no rollout found for thread id\s+)/i.test(error.message)) {
            Object.assign(error, { code: "MISSING_NATIVE_HANDLE" });
          }
          throw error;
        })
        : peer.request("thread/start", { ...common, ephemeral: situated, dynamicTools: [...registry].map(([name, tool]) => ({
          type: "function", name, description: tool.description, inputSchema: tool.parameters,
        })) }));
      if (isTerminal()) return completion;
      const id = object(thread.thread).id;
      if (typeof id !== "string") throw new Error("Codex did not return a thread ID");
      if (lockedThreadId && id !== lockedThreadId) throw new Error("Codex resumed an unexpected thread");
      if (!lockedThreadId) {
        if (this.activeThreads.has(id)) throw new Error("Codex thread already has an active turn");
        this.activeThreads.add(id);
        lockedThreadId = id;
      }
      nativeHandleId = id;
      const level = req.thinkingLevel;
      const background = req.recentEvents?.flatMap((event) =>
        (!req.nativeHandleId || situated || event.seq > (req.coveredThroughSeq ?? 0)) && typeof event.payload.text === "string"
          ? [{ role: event.role, text: event.payload.text }] : []) ?? [];
      const input = [inputText([...req.wakeContextBlocks,
        ...(background.length ? [`Recent transcript (context only):\n${JSON.stringify(background)}`] : []), req.prompt].filter(Boolean).join("\n\n")),
        ...(req.images ?? []).map((image) => ({ type: "image", url: `data:${image.mimeType};base64,${image.data}` }))];
      if (isTerminal()) return completion;
      turn = { phase: "starting", threadId: id, provisionalEvents: [] };
      await peer.request("turn/start", {
        threadId: id, effort: level === "off" ? "none" : level === "max" ? "xhigh" : level, input,
      }, (response) => {
        const current = turn;
        if (current?.phase !== "starting" && current?.phase !== "interrupting") return;
        const startedTurn = object(response.turn);
        const turnId = startedTurn.id;
        if (typeof turnId !== "string" || !turnId) throw new Error("Codex did not return a turn ID");
        const provisional = current.provisionalEvents ?? [];
        const passive = provisional.filter((event) => event.id === undefined && notificationTurnId(event.params) === turnId);
        if (startedTurn.status !== "inProgress" || passive.some(isTerminalNotification)) {
          // No buffered request can acquire authority after the matching turn has already ended.
          for (const event of provisional) {
            if (event.id !== undefined) handleRequest(event.id, event.method, event.params);
          }
          for (const event of passive) {
            if (isTerminal()) break;
            handleNotification(event.method, event.params);
          }
          if (!isTerminal()) completeTurn(startedTurn);
          return;
        }
        if (current.phase === "interrupting") {
          turn = { phase: "interrupting", threadId: id, turnId };
        } else {
          turn = { phase: "running", threadId: id, turnId };
        }
        for (const event of provisional) receiveTurnEvent(event);
        if (current.phase === "interrupting" && !isTerminal()) sendInterrupt(id, turnId);
        else if (turn?.phase === "running") refreshIdleWatchdog();
      });
      return completion;
    };
    try {
      active.steer = async (text) => {
        const current = turn;
        if (current?.phase !== "running" || signal.aborted) return false;
        const { threadId, turnId } = current;
        try {
          await peer.request("turn/steer", { threadId, expectedTurnId: turnId, input: [inputText(text)] });
          return true;
        } catch { return false; }
      };
      let aborted: boolean;
      try {
        signal.addEventListener("abort", interrupt, { once: true });
        if (signal.aborted) interrupt();
        aborted = await Promise.race([completion, ...(isTerminal() ? [] : [start()])]);
      } finally {
        turn = { phase: "terminal" };
        clearIdleWatchdog();
        toolAbort.abort();
        signal.removeEventListener("abort", interrupt);
        cancelInterrupt?.();
        try {
          // A host tool can await a steer on this peer, even with RPC timeouts disabled.
          const [shutdown] = await Promise.allSettled([stopPeer(), Promise.allSettled(tools.values())]);
          if (shutdown.status === "rejected") throw shutdown.reason;
        } finally {
          if (lockedThreadId) this.activeThreads.delete(lockedThreadId);
        }
      }
      return result(aborted);
    } catch (err) {
      if (signal.aborted) return result(true);
      if (err instanceof Error && tracker.toolCalls.length) Object.assign(err, { partialToolCalls: tracker.toolCalls });
      throw err;
    }
  }

  async steer(sessionId: string, text: string): Promise<boolean> {
    return this.active.get(sessionId)?.steer?.(text) ?? false;
  }

  async abort(sessionId: string): Promise<boolean> {
    const turn = this.active.get(sessionId);
    if (!turn) return false;
    turn.controller.abort();
    return true;
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    const turns = [...this.active.values()];
    for (const turn of turns) turn.controller.abort();
    await Promise.allSettled(turns.map((turn) => turn.done));
  }
}

export default defineOodaPlugin({
  manifest,
  register(api) { api.registerRunner(new CodexCliRunner(api.host)); },
});
