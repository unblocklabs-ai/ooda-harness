/**
 * @unblocklabs/ooda-sdk — Tiny, stable, compiled-JS contract between @unblocklabs/ooda-core
 * and independently released plugins (ooda-slack, unblock-memory, ooda-browser, runners, etc.).
 *
 * Design rules:
 * - Zero runtime dependencies.
 * - Plain JSON Schema for tool parameters (no TypeBox peer-version skew).
 * - Explicit runtime SDK_API_VERSION handshake on plugin load.
 * - 3 hook primitives: WakeContributor, ObservationSink, and committed EventLog cursors.
 */

export const OODA_PLUGIN_API_VERSION = 1;
export const OODA_PLUGIN_API_MINOR = 15;

export const turnReplyOperationId = (eventId: string) => `turn:${eventId}:final`;
/** @deprecated Use `OODA_PLUGIN_API_VERSION`. */
export const SDK_API_VERSION = OODA_PLUGIN_API_VERSION;
/** @deprecated Use `OODA_PLUGIN_API_MINOR`. */
export const SDK_MINOR_VERSION = OODA_PLUGIN_API_MINOR;

// ---------------------------------------------------------------------------
// Fallback routing & typed runner failures (SDK 1.7)
// ---------------------------------------------------------------------------
/** One candidate in an ordered `[primary, ...fallbacks]` route list. CLI targets omit `model` to use the plugin default. */
export type FallbackTarget =
  | { runner: "pi"; provider: string; model: string }
  | { runner: "claude-cli" | "codex-cli" | "agy-cli"; model?: string };

export type RunnerFailureKind =
  | "rate_limit" | "overload" | "server_error" | "network" | "timeout"
  | "pool_unavailable" | "auth_invalid" | "billing" | "candidate_unavailable"
  | "context_overflow" | "bad_request" | "policy_denied" | "aborted" | "unknown";
export type RunnerFailureStage = "preflight" | "connect" | "stream" | "tool" | "commit";
export type RunnerFailureScope = "endpoint" | "credential" | "model" | "runner" | "turn";

/** Safe, classified failure envelope. `message` must never carry secrets or user content. */
export interface TypedRunnerFailure {
  kind: RunnerFailureKind;
  stage: RunnerFailureStage;
  scope: RunnerFailureScope;
  retryable: boolean;
  retryAfterMs?: number;
  httpStatus?: number;
  code?: string;
  /** True when an opaque CLI runner wrote the user prompt into its native session before rejecting admission. */
  nativeSessionDirty?: boolean;
  message: string;
}

/** Failure kinds that may be reclassified to `connect` when an opaque CLI rejects admission before any assistant progress. */
export const PRE_ASSISTANT_ADMISSION_FAILURES: ReadonlySet<RunnerFailureKind> = new Set<RunnerFailureKind>([
  "auth_invalid", "billing", "rate_limit", "overload",
]);

export class OodaRunnerError extends Error {
  readonly failure: TypedRunnerFailure;

  /** `options.message` overrides the safe failure message (e.g. to keep a provider's original error text for logs). */
  constructor(failure: TypedRunnerFailure, options?: { cause?: unknown; message?: string }) {
    super(options?.message ?? failure.message, options);
    this.name = "OodaRunnerError";
    this.failure = failure;
  }
}

/** Builds a failure whose message is safe by construction: a fixed kind plus numeric status and an allow-listed code. */
export function typedRunnerFailure(kind: RunnerFailureKind, scope: RunnerFailureScope, retryable: boolean, stage: RunnerFailureStage,
  extra: Pick<TypedRunnerFailure, "httpStatus" | "code" | "retryAfterMs"> = {}): TypedRunnerFailure {
  const { httpStatus, retryAfterMs } = extra;
  const code = extra.code && /^[A-Za-z0-9_.:-]{1,64}$/.test(extra.code) ? extra.code : undefined;
  return {
    kind, stage, scope, retryable,
    message: `${kind}${httpStatus ? ` (HTTP ${httpStatus})` : ""}${code ? ` [${code}]` : ""}`,
    ...(httpStatus !== undefined && { httpStatus }),
    ...(code && { code }),
    ...(retryAfterMs !== undefined && { retryAfterMs }),
  };
}

export function isOodaRunnerError(error: unknown): error is OodaRunnerError {
  if (error instanceof OodaRunnerError) return true;
  // Plugins may bundle their own SDK copy; recognize the envelope structurally.
  const failure: unknown = error instanceof Error && error.name === "OodaRunnerError" ? Reflect.get(error, "failure") : undefined;
  return isRecord(failure) && typeof failure.kind === "string";
}

export const SILENT_SENTINELS = { NO_REPLY: "NO_REPLY", HEARTBEAT_OK: "HEARTBEAT_OK" } as const;

export function isSilentReply(text: string | null | undefined, lane?: string): boolean {
  const reply = (text?.trim() ?? "").replace(/^`([^`]*)`$/, "$1");
  return reply === SILENT_SENTINELS.NO_REPLY ||
    (reply === SILENT_SENTINELS.HEARTBEAT_OK && (lane === "cron" || lane === "heartbeat"));
}

export const MAX_TIMER_MS = 2_147_483_647;

export function startTimer(ms: number, fn: () => void): () => void {
  if (!(ms >= 0 && ms <= Number.MAX_SAFE_INTEGER)) throw new Error("Invalid timer duration");
  const start = performance.now();
  let timer: ReturnType<typeof setTimeout>;
  function arm(remaining: number): void {
    timer = setTimeout(() => {
      const left = ms - (performance.now() - start);
      if (left > 0) arm(left);
      else fn();
    }, Math.min(MAX_TIMER_MS, Math.ceil(remaining)));
  }
  arm(ms);
  return () => clearTimeout(timer);
}

export class StreamIdleError extends Error {
  readonly code = "STREAM_IDLE_TIMEOUT";
  readonly retryable = true;

  constructor(timeoutSec: number) {
    super(`Provider stream stalled for ${timeoutSec}s`);
    this.name = "StreamIdleError";
  }
}

export type StreamIdleWatchdog = ReturnType<typeof createStreamIdleWatchdog>;

/**
 * Stream idle watchdog shared by the core Pi runner and runner plugins: `touch()` re-arms on stream activity, and any
 * active tool (`toolStarted`/`toolEnded`) pauses it. `timeoutSec <= 0` disables it; it fires `onStall` at most once.
 */
export function createStreamIdleWatchdog(timeoutSec: number, onStall: (err: StreamIdleError) => void) {
  const activeTools = new Set<string>();
  let stopped = false;
  let cancel: (() => void) | undefined;
  let deadline = 0;
  let scheduledAt = 0;

  function schedule(target: number): void {
    cancel?.();
    cancel = undefined;
    const remaining = Math.min(Number.MAX_SAFE_INTEGER, Math.max(0, target - performance.now()));
    scheduledAt = target;
    cancel = startTimer(remaining, () => {
      cancel = undefined;
      scheduledAt = 0;
      if (stopped || activeTools.size || !(timeoutSec > 0)) return;
      const left = deadline - performance.now();
      if (left > 0) {
        schedule(deadline);
        return;
      }
      stop();
      onStall(new StreamIdleError(timeoutSec));
    });
  }

  function arm(extraMs = 0): void {
    if (stopped || activeTools.size || !(timeoutSec > 0)) {
      pause();
      return;
    }
    const duration = Math.min(Number.MAX_SAFE_INTEGER, timeoutSec * 1000 + Math.max(0, extraMs));
    const target = performance.now() + duration;
    deadline = target;
    // Extending forward is O(1) (no timer churn per token); arm immediately when idle or shortening an earlier deadline.
    if (!cancel || target < scheduledAt) schedule(target);
  }

  function stop(): void {
    stopped = true;
    pause();
  }

  function pause(): void {
    cancel?.();
    cancel = undefined;
    deadline = 0;
    scheduledAt = 0;
  }

  return {
    touch(extraMs?: number): void {
      arm(extraMs);
    },
    compaction(delayMs = 0): void {
      // Pi consumes the summary via .result(), without normal stream events.
      // Allow five idle windows per summary attempt, plus any announced retry
      // delay. A stuck summary still expires; zero disables both watchdogs.
      arm(timeoutSec * 4000 + delayMs);
    },
    toolStarted(id: string): void {
      if (stopped) return;
      if (activeTools.size === 0) pause();
      activeTools.add(id);
    },
    toolEnded(id: string): void {
      if (activeTools.delete(id) && !activeTools.size) arm();
    },
    resetTools(): void {
      if (!activeTools.size) return;
      activeTools.clear();
      arm();
    },
    pause,
    stop,
  };
}

export async function raceAbort<T>(
  promise: Promise<T>, signal?: AbortSignal, abortError: () => Error = () => new DOMException("Aborted", "AbortError"),
): Promise<T> {
  if (!signal) return promise;
  let abort!: () => void;
  const cancelled = new Promise<never>((_, reject) => {
    abort = () => {
      try { reject(abortError()); }
      catch (error) { reject(error); }
    };
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
  });
  try { return await Promise.race([cancelled, promise]); }
  finally { signal.removeEventListener("abort", abort); }
}

// ---------------------------------------------------------------------------
// Shared primitives (pure JS; no runtime dependencies and no node:* imports)
// ---------------------------------------------------------------------------
export function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

/** A safe integer in [0, max], else `fallback`. Limits that accept 0 treat it as unlimited/off. */
export function nonnegativeInteger<T = number>(value: unknown, fallback: T, max = Number.MAX_SAFE_INTEGER): number | T {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= max ? value : fallback;
}

export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error
    ? signal.reason
    : new DOMException(signal.reason ? String(signal.reason) : "Aborted", "AbortError");
}

/**
 * Per-key serial async queue. Tasks sharing a key execute strictly in FIFO order;
 * distinct keys run concurrently. A task rejection never poisons subsequent queued work.
 */
export class KeyedQueue {
  private readonly tails = new Map<string, Promise<void>>();

  enqueue<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.tails.get(key) ?? Promise.resolve();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const tail = prev.then(() => gate);
    this.tails.set(key, tail);

    return prev
      .then(() => fn())
      .finally(() => {
        release();
        if (this.tails.get(key) === tail) {
          this.tails.delete(key);
        }
      });
  }

  activeKeys(): string[] {
    return Array.from(this.tails.keys());
  }
}

/**
 * Run `fn` with a signal aborted by `parent` or, when `timeoutMs > 0`, by a timer whose abort reason is
 * `onTimeout()`. `timeoutMs` 0 means unlimited. The parent listener is always detached so completed calls
 * never accumulate listeners on long-lived signals.
 */
export async function withTimeoutSignal<T>(
  timeoutMs: number, parent: AbortSignal | undefined, onTimeout: () => unknown, fn: (signal: AbortSignal) => Promise<T>,
): Promise<T> {
  const controller = new AbortController();
  const forward = () => controller.abort(parent?.reason);
  if (parent?.aborted) forward();
  else parent?.addEventListener("abort", forward, { once: true });
  let cancel: (() => void) | undefined;
  try {
    if (timeoutMs > 0) cancel = startTimer(timeoutMs, () => controller.abort(onTimeout()));
    return await fn(controller.signal);
  } finally {
    cancel?.();
    parent?.removeEventListener("abort", forward);
  }
}

export function textResult(value: unknown, options: { isError?: boolean } = {}): ToolExecutionResult {
  return {
    ...(options.isError ? { isError: true } : {}),
    content: [{ type: "text", text: typeof value === "string" ? value : (JSON.stringify(value) ?? "null") }],
  };
}

/** Normalize as JSON (toJSON, omitted `undefined` fields, null array slots); rejects non-finite numbers. */
export function canonicalizeJsonValue(value: unknown): unknown {
  const json = JSON.stringify(value, (_key, item: unknown) => {
    if (typeof item === "number" && !Number.isFinite(item)) throw new Error("Invalid canonical JSON number");
    return item;
  });
  if (json === undefined) throw new Error("Invalid canonical JSON value");
  return JSON.parse(json);
}

/** Deterministic JSON with object keys sorted by UTF-16 code units at every depth. */
export function canonicalJson(value: unknown): string {
  const serialize = (input: unknown): string => {
    if (Array.isArray(input)) return `[${input.map(serialize).join(",")}]`;
    if (isRecord(input)) {
      return `{${Object.keys(input).sort().map((key) => `${JSON.stringify(key)}:${serialize(input[key])}`).join(",")}}`;
    }
    return JSON.stringify(input);
  };
  return serialize(canonicalizeJsonValue(value));
}

const SECRET_NAME = "(?:api[-_]?key|access[-_]?code|private[-_]?key|secret|token|password|passwd|credential|authorization|cookie)";
const QUOTED_SECRET_VALUE = String.raw`"(?:[^"\\]|\\[\s\S])*"|'(?:[^'\\]|\\[\s\S])*'`;
const SECRET_ASSIGNMENT = new RegExp(
  String.raw`(?<![\w-])(["']?[\w-]*${SECRET_NAME}["']?\s*[:=]\s*)(?:${QUOTED_SECRET_VALUE}|[^\s,;&}]+)`,
  "giu",
);
const JSON_SECRET_ASSIGNMENT = new RegExp(
  String.raw`(?<![\w-])("[\w-]*${SECRET_NAME}"\s*:\s*)(?:${QUOTED_SECRET_VALUE}|[^\s,;&}]+)`,
  "giu",
);
const SECRET_ASSIGNMENT_GREEDY = new RegExp(
  String.raw`(?<![\w-])(["']?[\w-]*${SECRET_NAME}["']?\s*[:=]\s*)(?:${QUOTED_SECRET_VALUE}|[^\s,;]+)`,
  "giu",
);
const PRIVATE_KEY_BLOCK = /-----BEGIN [^-\r\n]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-\r\n]*PRIVATE KEY-----|$)/gu;
/** Well-known API token prefixes (OpenAI/Anthropic, Slack, Loggie, GitHub), redacted with their token body. */
const TOKEN_PREFIXES = String.raw`(?:sk-|xox[a-z]-|loggie_sk_|gh[pousr]_|github_pat_)[\w-]+`;
const credentialToken = (schemes: string) => new RegExp(String.raw`\b(?:${schemes}\s+[^\s"',;]+|${TOKEN_PREFIXES})`, "giu");
const CREDENTIAL_TOKEN_WITH_BASIC = credentialToken("(?:bearer|basic)");
const CREDENTIAL_TOKEN_BEARER_ONLY = credentialToken("bearer");
/** Any `http(s)` userinfo; for other schemes (`postgresql://user:pass@host`) only one that carries a password. */
const URL_USERINFO = /(https?:\/\/|:\/\/(?=[^/\s@:"'`]*:[^/\s@"'`]+@))[^/\s@]+@/giu;

export interface RedactSecretTextOptions {
  /** Label for secret assignments and URL userinfo, and the default for the other labels. */
  replacement?: string;
  privateKeyLabel?: string;
  /** Label for bearer/basic credentials, well-known token prefixes, and the literal `credential`. */
  credentialLabel?: string;
  /** A known secret to remove verbatim before pattern matching. */
  credential?: string;
  /** Match `basic <token>` in addition to `bearer <token>`. Defaults to true. */
  includeBasicAuth?: boolean;
  /** Consume `&` and `}` in unquoted non-JSON secret assignments (e.g. `.env` passwords). Defaults to false. */
  greedyAssignments?: boolean;
  /** Keep double-quoted JSON secret values as JSON strings (`"key": "[redacted]"`). Defaults to false. */
  quoteJsonAssignments?: boolean;
}

/** Redact PEM private keys, auth tokens, `name=value` secret assignments, and URL userinfo. */
export function redactSecretText(text: string, options: RedactSecretTextOptions = {}): string {
  const replacement = options.replacement ?? "[redacted]";
  const privateKeyLabel = options.privateKeyLabel ?? replacement;
  const credentialLabel = options.credentialLabel ?? replacement;
  const credentialPattern = options.includeBasicAuth === false ? CREDENTIAL_TOKEN_BEARER_ONLY : CREDENTIAL_TOKEN_WITH_BASIC;
  if (options.credential) text = text.replaceAll(options.credential, () => credentialLabel);
  let out = text
    .replace(PRIVATE_KEY_BLOCK, () => privateKeyLabel)
    .replace(credentialPattern, () => credentialLabel);
  const quoted = options.quoteJsonAssignments ? JSON.stringify(replacement) : replacement;
  if (options.quoteJsonAssignments) {
    // Handle double-quoted JSON fields first so unquoted numeric/boolean values stop before `}`.
    out = out.replace(JSON_SECRET_ASSIGNMENT, (_match, name: string) => `${name}${quoted}`);
  }
  const assignmentPattern = options.greedyAssignments ? SECRET_ASSIGNMENT_GREEDY : SECRET_ASSIGNMENT;
  out = out.replace(assignmentPattern, (_match, name: string) =>
    options.quoteJsonAssignments && name.startsWith('"') && /:\s*$/u.test(name)
      ? `${name}${quoted}`
      : `${name}${replacement}`);
  return out.replace(URL_USERINFO, (_match, scheme: string) => `${scheme}${replacement}@`);
}

/** Full-line masking for HTTP Authorization / Cookie headers (all tokens to EOL, regardless of shape). */
const HEADER_SECRET_LINE = /(\b(?:proxy-)?authorization\s*:\s*|\b(?:set-)?cookie\s*:\s*)([^\r\n]+)/giu;
/** Bearer/Basic only before a credential-shaped token (16+ chars with a digit), so prose like "basic vector" stays intact. */
const CREDENTIAL_SHAPED_TOKEN = new RegExp(
  String.raw`\b(?:(?:bearer|basic)\s+(?=[\w.~+/-]{16,}=*)(?=[^\s"',;]*\d)[\w.~+/-]+=*|${TOKEN_PREFIXES})`,
  "giu",
);
/** Upper-case environment assignments whose name {@link SECRET_NAME} does not cover (`AWS_SECRET_ACCESS_KEY=`, `DB_PASS=`). */
const ENV_SECRET_ASSIGNMENT = new RegExp(
  String.raw`(?<![A-Z0-9_])([A-Z0-9_]*_(?:KEY|SECRET|TOKEN|PASS|PASSWORD|AUTH|CREDENTIAL[A-Z0-9_]*)=)(?:${QUOTED_SECRET_VALUE}|[^\s;"']+)`,
  "gu",
);
const stars = (value: string) => "*".repeat(value.length);
const maskAssignment = (match: string, name: string) => {
  const value = match.slice(name.length);
  return value === '""' || value === "''" ? match : name + stars(value); // an empty literal (`token = ""`) holds no secret
};

/**
 * Same-length variant of {@link redactSecretText}: every secret character becomes `*`, so UTF-16 offsets into the
 * masked text address the original text exactly. Uses greedy assignments, full-line auth/cookie headers, and
 * credential-shaped Bearer/Basic tokens.
 */
export function maskSecretText(text: string, options: { credential?: string } = {}): string {
  if (options.credential) text = text.replaceAll(options.credential, stars);
  return text
    .replace(PRIVATE_KEY_BLOCK, stars)
    .replace(HEADER_SECRET_LINE, (_match, name: string, value: string) => `${name}${stars(value)}`)
    .replace(CREDENTIAL_SHAPED_TOKEN, stars)
    .replace(ENV_SECRET_ASSIGNMENT, maskAssignment)
    .replace(JSON_SECRET_ASSIGNMENT, maskAssignment)
    .replace(SECRET_ASSIGNMENT_GREEDY, maskAssignment)
    .replace(URL_USERINFO, (match: string, scheme: string) => `${scheme}${stars(match.slice(scheme.length, -1))}@`);
}

/** Whitespace between two arguments of one command: a bare newline ends the command. */
const ARGUMENT_SPACE = String.raw`(?:\\\r?\n|[^\S\r\n])`;
/** The rest of a shell word. It ends at an operator, `$(`, a backtick, or a quote that closes an outer string. */
const SHELL_WORD_PART = String.raw`(?:\\\S|\$(?!\()|[^\s;&|<>()"'\x60\\$]|(?=["'][^\s;&|<>()"'\x60])(?:${QUOTED_SECRET_VALUE}|["']))`;
const SHELL_WORD = String.raw`(?:${QUOTED_SECRET_VALUE}|${SHELL_WORD_PART})${SHELL_WORD_PART}*`;
/** Secrets passed as command arguments, separated by a space or `=`: `--password x`, `--user=user:pass`, `-u user:pass`. */
const SECRET_ARGUMENT = new RegExp(
  String.raw`((?:^|\s)--?[\w-]*(?:password|passwd|passphrase|token|secret|api-?key|credentials?)(?:${ARGUMENT_SPACE}+|=)`
  + String.raw`|\s(?:-u(?:=|${ARGUMENT_SPACE}*)|--(?:proxy-)?user(?:=|${ARGUMENT_SPACE}+))(?="[^"]*:|'[^']*:|\S+:))${SHELL_WORD}`,
  "giu",
);
/** A bare value after a secret-named key: `aws configure set aws_secret_access_key x`, `:_authToken x`, `.netrc` `password x`. */
const SECRET_KEY_VALUE = new RegExp(
  String.raw`((?:(?<![\w/-])(?:aws_secret_access_key|aws_session_token|password)|:_(?:authToken|auth|password))${ARGUMENT_SPACE}+)(?![=:])${SHELL_WORD}`,
  "giu",
);
/** One simple command: everything up to an unquoted operator or newline. */
const SIMPLE_COMMAND = new RegExp(String.raw`(?:${QUOTED_SECRET_VALUE}|\\[\s\S]|[^;&|\n])+`, "gu");
/** Clients whose `-p` is a password. */
const PASSWORD_CLIENT = /(?<![\w.-])(?:(?:docker|podman)\s+login|(?:mysql|mariadb)[\w-]*|sshpass)(?=\s)/u;
/** `-p x` or `-px` (case-sensitive: `-P` is a port), but not a `docker run -p 3306:3306` port mapping. */
const PASSWORD_FLAG = new RegExp(String.raw`(\s-p${ARGUMENT_SPACE}*)(?!(?:[\d.]+:)?\d+:\d+(?:\s|$))${SHELL_WORD}`, "gu");

/** {@link maskSecretText} for a shell command, which can also carry secrets as arguments. Does not preserve length. */
export function maskSecretCommand(command: string): string {
  return maskSecretText(command
    .replace(SIMPLE_COMMAND, (part) => {
      const at = part.search(PASSWORD_CLIENT);
      return at < 0 ? part : part.slice(0, at) + part.slice(at).replace(PASSWORD_FLAG, "$1***");
    })
    .replace(SECRET_ARGUMENT, "$1***")
    .replace(SECRET_KEY_VALUE, "$1***"));
}

/** SDK 1.x may add enum and discriminator values. Consumers must tolerate unknown values. */

export type TurnLane = "user" | "cron" | "heartbeat" | "subagent" | "api" | "cli";
export type ContextStrategy = "append" | "situated";
export type ThinkingLevel = "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max";
/** Open in SDK 1.x; tolerate unknown values. */
export type ChatType = "channel" | "direct" | "group" | "internal";
/** Open in SDK 1.x; tolerate unknown values. */
export type TrustTier = "trusted_operator" | "internal" | "external_untrusted" | "tool_output";

// ---------------------------------------------------------------------------
// Plain JSON Schema (crosses package boundaries cleanly with zero peer skew)
// ---------------------------------------------------------------------------
export interface JsonSchemaObject {
  type?: "object" | "string" | "number" | "integer" | "boolean" | "array" | "null" | string[];
  description?: string;
  properties?: Record<string, JsonSchemaObject>;
  required?: string[];
  additionalProperties?: boolean | JsonSchemaObject;
  items?: JsonSchemaObject;
  enum?: unknown[];
  const?: unknown;
  anyOf?: JsonSchemaObject[];
  oneOf?: JsonSchemaObject[];
  default?: unknown;
  minimum?: number;
  maximum?: number;
  [key: string]: unknown;
}

// ---------------------------------------------------------------------------
// Principal & Audience Identity
// ---------------------------------------------------------------------------
export interface Principal {
  medium: string; // e.g. "slack", "imessage", "cron", "subagent", "api", "cli", "heartbeat"
  accountId?: string;
  userId?: string;
  userName?: string;
  channelId?: string;
  threadId?: string;
  messageId?: string;
  chatType: ChatType;
  /** Assigned by core: configured admins are trusted_operator, internal lanes are internal,
   * and other ingress is external_untrusted. Plugin-supplied ingress tiers are ignored. */
  trustTier?: TrustTier;
  isBot?: boolean;
  /** Sender's home workspace, not the plugin installation's workspace. */
  workspaceId?: string;
  isGuest?: boolean;
  /** Absent means unverified on external surfaces. */
  senderVerified?: boolean;
  /** Resolved by core at execution; ignored on ingress. */
  personId?: string;
  /** Resolved by core at execution; ignored on ingress. */
  groups?: string[];
}

// ---------------------------------------------------------------------------
// Tool Contract
// ---------------------------------------------------------------------------
export interface ToolTextContent {
  type: "text";
  text: string;
}

export interface ToolImageContent {
  type: "image";
  data: string; // base64
  mimeType: string;
}

/** Open in SDK 1.x; tolerate unknown values. */
export type ToolContentItem = ToolTextContent | ToolImageContent;

export interface ToolExecutionResult {
  content: ToolContentItem[];
  /** JSON object matching the tool's outputSchema, when declared. */
  structuredContent?: Record<string, unknown>;
  details?: Record<string, unknown>;
  isError?: boolean;
}

/** @deprecated Use `ToolExecutionResult`. */
export type ToolResult = ToolExecutionResult;

export interface ToolCallContext {
  agentId: string;
  sessionId: string;
  sessionKey: string;
  conversationId: string;
  runId: string;
  readonly toolCallId?: string;
  readonly parentToolCallId?: string;
  readonly isCodemodeNested?: boolean;
  lane: TurnLane;
  principal: Principal;
  /** Attribution only; tool permissions use principal. */
  originPrincipal?: Principal;
  workspace: string;
  /** What this turn is trying to accomplish (a spawned objective or user request; omitted on internal wakes). */
  readonly objective?: string;
  /** For a `codemode` result transform: the tool calls the script actually made, whatever helper made them. */
  readonly nestedToolCalls?: readonly { name: string; action?: string; command?: string }[];
  /** True when every resolved reader of this turn is private (DM or internal node), never a shared room or unknown destination. */
  readonly isPrivateAudience?: boolean;
  signal?: AbortSignal;
}

export interface ToolGuardDecision {
  allow: boolean;
  reason?: string;
}

export interface ToolGuardContext {
  toolName: string;
  pluginId: string;
  params: Record<string, unknown>;
  ctx: ToolCallContext;
  policyName?: string;
  guarded: boolean;
  isOwner: boolean;
  /** The current user request, when available; never the assembled system prompt. */
  userPrompt?: string;
}

export type ToolGuard = (input: ToolGuardContext) => ToolGuardDecision | void | Promise<ToolGuardDecision | void>;

export interface OodaTool {
  name: string;
  label: string;
  description: string;
  parameters: JsonSchemaObject;
  outputSchema?: JsonSchemaObject;
  /**
   * SDK 1.7: explicit declaration that executing this tool never mutates external state, so a failed
   * attempt may be replayed on a fallback route without a fenced effect barrier. Undeclared tools are
   * treated as potentially mutating.
   */
  readOnly?: boolean;
  /**
   * Optional applicability check, evaluated once per turn before tools are declared. A tool that returns false is
   * withheld from the model, codemode, and tool hints for that turn (it still counts toward the run's authority).
   * Use it for tools that cannot do anything useful in this context (feature disabled, wrong lane, no targets),
   * not for permissions. Omitted means always applicable.
   */
  isAvailable?(ctx: ToolAvailabilityContext): boolean;
  execute(
    params: Record<string, unknown>,
    ctx: ToolCallContext,
  ): Promise<ToolExecutionResult>;
}

/** What a tool's `isAvailable` check sees: the turn's identity and lane, before any tool runs. */
export type ToolAvailabilityContext = Pick<ToolCallContext, "agentId" | "sessionId" | "sessionKey" | "conversationId" | "lane" | "principal">
  & { jobId?: string };

export type OodaToolDescriptor = Pick<OodaTool, "name" | "label" | "description" | "parameters" | "outputSchema">;

// ---------------------------------------------------------------------------
// Canonical SQLite Store Records (Read-Only View Exposed to Plugins)
// ---------------------------------------------------------------------------
export interface ConversationRecord {
  conversationId: string;
  medium: string;
  accountId: string | null;
  chatType: ChatType;
  nativeChannelId: string | null;
  nativePeerId: string | null;
  threadId: string | null;
  label: string | null;
  createdAt: number;
  updatedAt: number;
}

export interface SessionRecord {
  sessionId: string;
  sessionKey: string;
  conversationId: string;
  lane: TurnLane;
  parentSessionId: string | null;
  activeLeafEventId: string | null;
  rewriteGeneration: string;
  /** Open in SDK 1.x; tolerate unknown statuses. */
  status: "active" | "idle" | "archived";
  title: string | null;
  createdAt: number;
  updatedAt: number;
}

/** Open in SDK 1.x; tolerate unknown values. */
export type CanonicalEventKind =
  | "user"
  | "assistant"
  | "tool_call"
  | "tool_result"
  | "receipt"
  | "system"
  | "compaction";

export interface EventVisibility {
  display?: string | null;
  isHidden?: boolean;
  isSynthetic?: boolean;
  isBot?: boolean;
  taint?: string | null;
  provenanceKind?: string | null;
  sourceTool?: string | null;
  deliveryMirror?: boolean;
  attachments?: Array<{ name?: string; mimeType?: string; localPath?: string }>;
}

export interface CanonicalEvent {
  eventId: string;
  sessionId: string;
  seq: number;
  parentEventId: string | null;
  runId: string | null;
  kind: CanonicalEventKind;
  role: "user" | "assistant" | "tool" | "system";
  senderId: string | null;
  senderName: string | null;
  trustTier: TrustTier;
  visibility: EventVisibility;
  payload: Record<string, unknown>;
  occurredAt: number;
  observedAt: number;
  idempotencyKey: string | null;
}

/** @deprecated Use `CanonicalEvent`. */
export type TranscriptEventRecord = CanonicalEvent;

/** Read-only projection of the durable outbound intent and its receipt. */
export interface OutboundIntentRecord {
  readonly intentId: string;
  /** Empty when the intent was recorded without a run ID. */
  readonly runId: string;
  readonly sessionId: string;
  readonly medium: string;
  readonly target: string;
  readonly threadId?: string;
  readonly status: string;
  readonly action?: string;
  readonly externalId?: string;
  readonly error?: string;
  readonly createdAt: number;
  readonly updatedAt: number;
}

export interface ActiveBranchSnapshot {
  session: SessionRecord;
  conversation: ConversationRecord;
  rewriteGeneration: string;
  maxSeq: number;
  events: CanonicalEvent[];
}

export interface VisibleDeltaPage {
  /** Open in SDK 1.x; tolerate unknown statuses. */
  status: "ok" | "reset" | "missing" | "unavailable";
  rewriteGeneration?: string;
  cursor: string | null;
  hasMore: boolean;
  events: CanonicalEvent[];
  /** The cursor advanced past an event larger than maxBytes; readBranch can retrieve it in full. */
  truncated?: boolean;
  truncatedSeq?: number;
  truncatedEventId?: string;
}

export interface TranscriptCommitEvent {
  sessionId: string;
  conversationId: string;
  eventId: string;
  seq: number;
  rewriteGeneration: string;
  kind: CanonicalEventKind;
  role: CanonicalEvent["role"];
  principal?: Principal;
}

/**
 * Read-only, snapshot-consistent transcript cursor exposed by ooda-core to plugins
 * (primary consumer: @unblocklabs/unblock-memory OodaSqliteTranscriptAdapter).
 */
export interface OodaTranscriptReader {
  readonly agentId: string;
  readonly dbPath: string;
  readonly readerModuleUrl: string;
  listSessions(opts?: { limit?: number; lane?: TurnLane; medium?: string }): SessionRecord[];
  getSession(sessionId: string): SessionRecord | null;
  getSessionByKey(sessionKey: string): SessionRecord | null;
  getConversation(conversationId: string): ConversationRecord | null;
  readActiveBranch(sessionId: string, opts?: { fromSeq?: number; limit?: number }): ActiveBranchSnapshot | null;
  readVisibleDelta(opts: {
    sessionId: string;
    cursor?: string | null;
    maxMessages?: number;
    maxBytes?: number;
    /** Advance past a single event that cannot fit even on an empty page. Defaults to false. */
    skipOversized?: boolean;
  }): VisibleDeltaPage;
  eventsSince(opts: { sinceObservedAt?: number; limit?: number; sessionId?: string }): TranscriptEventRecord[];
  listOutboundIntents(opts?: { operationId?: string; runId?: string; sessionId?: string; sinceMs?: number; limit?: number; order?: "asc" | "desc" }): OutboundIntentRecord[];
  /** Subscribe to a lossy post-commit wake hint. The cursor remains the source of truth. */
  onCommitted(listener: (ev: TranscriptCommitEvent) => void | Promise<void>): () => void;
}

/** Read-only connection opened by a plugin worker via readerModuleUrl. */
export interface PublicOodaTranscriptReader extends Pick<OodaTranscriptReader,
  "listSessions" | "getSession" | "getSessionByKey" | "readVisibleDelta" | "eventsSince" | "listOutboundIntents"> {
  readBranch: OodaTranscriptReader["readActiveBranch"];
  getSessionMeta(sessionId: string): { rewriteGeneration: string; maxSeq: number; archived: boolean } | null;
  close(): void;
}

// ---------------------------------------------------------------------------
// Turn & Runner Contracts
// ---------------------------------------------------------------------------
export interface InboundImage {
  data: string; // base64
  mimeType: string;
}

export interface InboundAttachment {
  name?: string;
  mimeType?: string;
  localPath: string;
}

/** Open in SDK 1.x; tolerate unknown values. */
export type TurnEvent =
  | { type: "delta"; text: string }
  | { type: "thinking"; text: string }
  | { type: "tool_start"; toolCallId: string; toolName: string; args: Record<string, unknown>; parentToolCallId?: string; nested?: boolean }
  | {
      type: "tool_end";
      toolCallId: string;
      toolName: string;
      isError: boolean;
      durationMs: number;
      summary?: string;
      parentToolCallId?: string;
      nested?: boolean;
      /** A subprocess result's exit code (telemetry only: a non-zero exit is not a tool error). */
      exitCode?: number | null;
    }
  | { type: "status"; text: string };

export interface RunnerTurnRequest {
  agentId: string;
  sessionId: string;
  sessionKey: string;
  conversationId: string;
  runId: string;
  lane: TurnLane;
  contextStrategy: ContextStrategy;
  prompt: string;
  images?: InboundImage[];
  principal: Principal;
  originPrincipal?: Principal;
  provider?: string;
  model?: string;
  thinkingLevel?: ThinkingLevel;
  autoApproveRunnerPrompts?: boolean;
  idleTimeoutSec?: number;
  systemPrompt: string;
  wakeContextBlocks: string[];
  recentEvents?: CanonicalEvent[];
  nativeHandleId?: string | null;
  coveredThroughSeq?: number;
  allowedToolNames?: string[];
  /**
   * What this turn must accomplish, for the completion gate (a spawned run's objective; defaults to the prompt).
   * `null`: the turn has no real objective (e.g. an internal wake), so the gate is skipped.
   */
  objective?: string | null;
  signal?: AbortSignal;
  onEvent?: (event: TurnEvent) => void;
}

export interface RunnerRecordedToolCall {
  toolCallId: string;
  toolName: string;
  args: Record<string, unknown>;
  resultText: string;
  isError: boolean;
  durationMs: number;
  /** A subprocess result's exit code (telemetry only: a non-zero exit is not a tool error). */
  exitCode?: number | null;
}

/** Provider requests that only kept a prompt cache warm. */
export interface CacheWarmUsage {
  count: number;
  inputTokens: number;
  outputTokens: number;
  cacheReadTokens: number;
  cacheWriteTokens: number;
  cost: number;
}

export interface RunnerTurnResult {
  /** The reply is committed to the outbox. */
  delivery?: { operationId: string; state: "pending" | "delivering" };
  /** Shutdown stopped this turn. It stays recoverable. Host also sets aborted + noReply. */
  interrupted?: true;
  runId: string;
  sessionId: string;
  text: string;
  runner: string;
  model: string;
  durationMs: number;
  aborted?: boolean;
  noReply?: boolean;
  nativeHandleId?: string | null;
  toolCalls?: RunnerRecordedToolCall[];
  usage?: {
    inputTokens?: number;
    outputTokens?: number;
    cacheReadTokens?: number;
    cacheWriteTokens?: number;
    cacheReadIncludedInInput?: boolean;
    /** Priced at the model's configured rates, when the runner reports it. */
    cost?: number;
    /** The part of the totals above spent on cache warming; subtract it for conversational figures. Absent when none ran. */
    cacheWarm?: CacheWarmUsage;
  };
  /** The completion gate's final verdict for this turn, when it ran, so callers need not judge it again. */
  completionGateVerdict?: TurnCompletionGateVerdict;
}

export interface RunnerCapabilities {
  supportsFreshFrame: boolean;
  supportsNativeResume: boolean;
  supportsLiveSteer: boolean;
  enforcesHarnessToolList: boolean;
  supportsImages: boolean;
  /** False when the model cannot call OODA host tools through this runner; role prompts then omit lifecycle/delegation tool instructions. Default true. */
  bridgesHarnessTools?: boolean;
  commitsOwnTranscript?: boolean;
  detectsSilentReply?: boolean;
}

export interface SteerOptions {
  /**
   * Urgent correction: cut off the in-flight model response and resume with the correction right away, and skip
   * any not-yet-started mutating tool call. Default (false): deliver after the current step and its tools finish.
   */
  interrupt?: boolean;
}

export interface MailboxSteer {
  peek(): readonly { text: string }[];
  acknowledge(messages: readonly { text: string }[]): void;
  legacy(steer: (text: string) => Promise<boolean>): Promise<boolean>;
}

export interface OodaRunner {
  readonly id: string; // e.g. "pi", "codex-cli", "claude-cli", "agy-cli"
  readonly capabilities: RunnerCapabilities;
  /** Current model used when a turn does not select one, if known before dispatch. */
  readonly defaultModel?: string;
  runTurn(req: RunnerTurnRequest): Promise<RunnerTurnResult>;
  /** Recheck canDeliver immediately before consuming a queued correction. */
  steer(sessionId: string, text: string, canDeliver?: () => boolean, options?: SteerOptions): Promise<boolean>;
  steerMailbox?(sessionId: string, mailbox: MailboxSteer, options?: SteerOptions): boolean | Promise<boolean>;
  abort(sessionId: string): Promise<boolean>;
  dispose(): Promise<void>;
}

// ---------------------------------------------------------------------------
// Hook Primitive 1: WakeContributor (fires once at turn/task start on any configured lane)
// ---------------------------------------------------------------------------
/** Open in SDK 1.x; tolerate unknown values. `"signal"` (SDK 1.8) is a Typed Watch / Attention Gate wake. */
export type InternalWakeKind = "child_completion" | "orchestrator_reminder" | "signal";

/**
 * What previously persisted wake context blocks the current turn's runner is guaranteed to replay.
 * Built once by the engine from committed transcript storage; built-in contributors emit deltas only when `kind === "resume"`.
 */
export type WakeReplay =
  | { readonly kind: "fresh" }
  | {
      readonly kind: "resume";
      readonly key: string;
      readonly blocks: readonly string[];
    };

export interface WakeContext {
  agentId: string;
  sessionId: string;
  sessionKey: string;
  conversationId: string;
  runId: string;
  lane: TurnLane;
  contextStrategy: ContextStrategy;
  prompt: string;
  principal: Principal;
  ingressEventId?: string;
  cleanUserText?: string;
  /** A harness wake, not fresh human ingress. */
  internalWake?: InternalWakeKind;
  allowedToolNames?: string[];
  /** Root ancestor for attribution, not permission checks. */
  originPrincipal?: Principal;
  /** SDK 1.7: the cron job (or `builtin:heartbeat`) that dispatched a cron/heartbeat-lane turn. */
  jobId?: string;
  /**
   * Whether this turn's context blocks stay in the session transcript and are replayed to later turns, so a contributor
   * may send only what changed. False: every turn starts without them. Absent on older hosts.
   */
  wakeContextPersisted?: boolean;
  /** Engine-verified replayed wake context blocks for this exact actor, grant, and visibility policy. */
  wakeReplay?: WakeReplay;
  /** True when every resolved reader of this turn is private (DM or internal node), never a shared room or unknown destination. */
  readonly isPrivateAudience?: boolean;
  recentEvents: CanonicalEvent[];
  deadlineMs: number;
  signal?: AbortSignal;
}

export interface WakeContribution {
  contextBlocks?: string[];
  systemPromptAdditions?: string[];
}

export interface WakeContributor {
  readonly id: string;
  /** Optional retrieval is skipped for internal wakes. Unmarked contributors still run. */
  readonly kind?: "retrieval";
  /** Which lanes this contributor participates in (omit = all lanes). */
  readonly lanes?: TurnLane[];
  /** Soft deadline in ms (0 = unlimited). */
  readonly deadlineMs?: number;
  contribute(ctx: WakeContext): Promise<WakeContribution | null>;
  /**
   * The session's persisted context blocks are gone (compaction, a change of principal or tool grant, a turn that
   * failed or was aborted, or no native session left to resume): forget what was already sent and contribute in full next turn. Only meaningful where `wakeContextPersisted` was true.
   */
  onWakeContextReset?(sessionId: string): void;
}

// ---------------------------------------------------------------------------
// Hook Primitive 2: ObservationSink (non-blocking, fail-open, metadata-only telemetry)
// ---------------------------------------------------------------------------
/** Open in SDK 1.x; tolerate unknown values. */
export type ObservationSignal =
  | {
      kind: "turn";
      phase: "start" | "end";
      agentId: string;
      runId: string;
      sessionId: string;
      lane: TurnLane;
      runner?: string;
      model?: string;
      durationMs?: number;
      isError?: boolean;
      aborted?: boolean;
      timestampMs: number;
    }
  | {
      kind: "model";
      agentId: string;
      runId: string;
      sessionId: string;
      runner: string;
      model: string;
      inputTokens?: number;
      outputTokens?: number;
      cacheReadTokens?: number;
      cacheWriteTokens?: number;
      cacheReadIncludedInInput?: boolean;
      /** The part of these token counts spent on cache warming (see `RunnerTurnResult.usage`). */
      cacheWarm?: CacheWarmUsage;
      durationMs: number;
      timestampMs: number;
    }
  | {
      kind: "action";
      agentId: string;
      runId: string;
      sessionId: string;
      toolName: string;
      /** Present when needed for parent/child tool span correlation. */
      toolCallId?: string;
      parentToolCallId?: string;
      nested?: boolean;
      disposition: "executed" | "blocked" | "duplicate" | "reconciled";
      /** Whether policy required a guard for this action (SDK 1.6). */
      guarded?: boolean;
      personId?: string | null;
      senderHandle?: string | null;
      policyName?: string | null;
      medium?: string;
      channelId?: string | null;
      lane?: TurnLane;
      /** Host-assigned plugin or MCP provenance, when the tool is registered. */
      toolProvenance?: string;
      blockSource?: "policy" | "guard";
      /** Safe host-classified reason; never the guard's free-form response. */
      guardReason?: string;
      /** Short action summary without raw arguments or content. */
      targetSummary?: string;
      isError: boolean;
      durationMs: number;
      timestampMs: number;
    }
  | {
      kind: "child_run";
      phase: "spawned" | "progress" | "completed" | "failed" | "killed" | "interrupted";
      agentId: string;
      runId: string;
      childSessionId: string;
      parentSessionId: string;
      label: string;
      toolName?: string;
      isError?: boolean;
      durationMs?: number;
      timestampMs: number;
    };

export interface ObservationSink {
  readonly id: string;
  offer(signal: ObservationSignal): void;
  dispose?(): Promise<void>;
}

// ---------------------------------------------------------------------------
// Medium, Subagent, & Service Contracts
// ---------------------------------------------------------------------------
export interface MediumDeliveryTarget {
  channelId: string;
  threadId?: string | null;
  accountId?: string | null;
}

export interface MediumDeliveryOptions {
  /** Remove any draft left under operationId and post nothing. */
  retract?: true;
  native?: unknown;
  runId?: string;
  signal?: AbortSignal;
  /**
   * SDK 1.7: stable logical delivery ID (e.g. `turn:<eventId>:final`). A medium that sees the same ID
   * again must not post a second copy; hosts retry delivery under the same ID, never inference.
   */
  operationId?: string;
}

export interface OodaMedium {
  readiness?(): "ready" | "connecting" | "degraded";
  /** Accepted ingress whose reply is not final yet. */
  pendingReplies?(): number;
  readonly id: string; // e.g. "slack", "imessage"
  start(): Promise<void>;
  stop(): Promise<void>;
  /**
   * runId, when present, identifies the turn that produced this reply. A thrown error may carry
   * `definiteNotDelivered: true` only if the entire delivery was rejected before any message was posted.
   */
  deliver(target: MediumDeliveryTarget, text: string, opts?: MediumDeliveryOptions): Promise<{ messageId?: string; externalId?: string }>;
  /** Resolve delivery aliases without posting or creating outbound intents. */
  previewDelivery?(target: MediumDeliveryTarget, opts?: { signal?: AbortSignal }): Promise<MediumDeliveryTarget>;
  onConfigReload?(nextPluginConfig: Record<string, unknown>): Promise<void> | void;
  /**
   * v0.0.22: `deliver` dedupes on `opts.operationId` at the platform (a repeated call with the same operation
   * never posts twice). Hosts retry an *ambiguous* delivery (outcome unknown after send) only when this is
   * true; otherwise an ambiguous send parks instead of risking a duplicate post. Absent means false.
   */
  readonly supportsIdempotentDelivery?: boolean;
}

export interface OodaService {
  readonly id: string;
  start(): Promise<void>;
  stop(): Promise<void>;
  onConfigReload?(nextPluginConfig: Record<string, unknown>): Promise<void> | void;
}

/** Factual addressing metadata for an inbound message in a shared conversation (SDK 1.13). */
export interface MessageAddressing {
  mentioned: boolean;
  /** Medium-native self mention token (e.g. `<@U123>` in Slack) so the model recognizes when it was tagged. */
  selfMention?: string;
  /** Whether this channel/rule allows the model to answer with NO_REPLY when unmentioned. */
  allowSilentReply: boolean;
}

export interface IngestMessageInput {
  eventKey: string; // unique idempotency key for ingress dedupe
  sessionKey: string;
  lane?: TurnLane;
  prompt: string;
  displayText?: string;
  images?: InboundImage[];
  attachments?: InboundAttachment[];
  principal: Principal;
  occurredAt?: number;
  title?: string;
  /** Factual shared-room addressing metadata (SDK 1.13); core renders the shared-chat norm from it. */
  addressing?: MessageAddressing;
  /** Optional opaque medium-owned recovery metadata persisted with queued ingress (SDK 1.1). */
  recoveryMeta?: Record<string, unknown>;
}

export interface PendingIngressDispatch {
  eventId: string;
  sessionId: string;
  sessionKey: string;
  conversationId: string;
  seq: number;
  prompt: string;
  principal: Principal;
  attachments?: InboundAttachment[];
  recoveryMeta?: Record<string, unknown>;
  occurredAt: number;
}

export interface EphemeralSessionEndedEvent {
  sessionId: string;
  sessionKey: string;
  lane: TurnLane;
}

/** Thrown by ingress/dispatch when `permissions.deny` blocks the turn's principal. */
export class IngressDeniedError extends Error {
  readonly code = "INGRESS_DENIED";

  constructor(message = "Turn denied by permissions.deny") {
    super(message);
    this.name = "IngressDeniedError";
  }
}

/** Recognizes ingress denial across SDK copies (by code) and from hosts that predate the typed error (by message). */
export function isIngressDeniedError(err: unknown): boolean {
  return (isRecord(err) && err.code === "INGRESS_DENIED") ||
    (err instanceof Error && err.message === "Turn denied by permissions.deny");
}

export interface IngestCommitReceipt {
  accepted: boolean; // false if duplicate eventKey
  sessionId: string;
  conversationId: string;
  eventId?: string;
  seq?: number;
}

export interface DispatchAcceptedTurnInput {
  /** Opt in to the core outbox. Absent = the plugin posts result.text itself, as today. */
  reply?: { owner: "host" | "medium"; native?: Record<string, unknown> };
  sessionId: string;
  /** The accepted receipt's event ID, when available. */
  ingressEventId?: string;
  sessionKey: string;
  prompt: string;
  /** Human-visible user text before the medium hydrates history. */
  cleanUserText?: string;
  images?: InboundImage[];
  principal: Principal;
  lane?: TurnLane;
  runner?: string;
  model?: string;
  thinkingLevel?: ThinkingLevel;
  contextStrategy?: ContextStrategy;
  onEvent?: (event: TurnEvent) => void;
}

export interface ChildRunInfo {
  runId: string;
  /** Presentation eligibility fixed at spawn. Absent for runs from older harnesses. */
  surface?: "card" | "none";
  childSessionId: string;
  parentSessionId: string;
  label: string;
  task: string;
  runner: string;
  model: string | null;
  /** Open in SDK 1.x; tolerate unknown statuses. */
  status: "running" | "completed" | "failed" | "killed" | "interrupted";
  medium: string | null;
  accountId?: string | null;
  channelId: string | null;
  threadId: string | null;
  cardMessageId: string | null;
  startedAt: number;
  endedAt: number | null;
  resultText: string | null;
  error: string | null;
}

export type ChildProgressStepStatus = "pending" | "in_progress" | "complete" | "error";
/** One step of a child's self-reported plan (SDK 1.11). */
export interface ChildProgressStep {
  id?: string;
  title: string;
  status: ChildProgressStepStatus;
  details?: string;
}

/** Open in SDK 1.x; tolerate unknown event types. */
export type ChildLifecycleEvent =
  | { type: "spawned"; child: ChildRunInfo }
  | { type: "ended"; child: ChildRunInfo }
  | {
      type: "progress";
      runId: string;
      surface?: ChildRunInfo["surface"];
      childSessionId: string;
      parentSessionId: string;
      label: string;
      /** Absent on older harnesses; consume by kind when present, rather than parsing statusText. */
      activityKind?: "tool_start" | "tool_end" | "routine" | "milestone";
      toolName?: string;
      isError?: boolean;
      durationMs?: number;
      statusText?: string;
      /** SDK 1.11: the full current plan, on `milestone` progress that reported steps. */
      steps?: ChildProgressStep[];
      /** Plan header title; `""` means an explicit clear on a steps-bearing update. */
      planTitle?: string;
    };

export interface ChildLifecycleEvents {
  onEvent(listener: (ev: ChildLifecycleEvent) => void | Promise<void>): () => void;
  setCardMessageId(runId: string, messageId: string): void;
}

// ---------------------------------------------------------------------------
// Objective outcome judge capability
// ---------------------------------------------------------------------------
/** Capability name a plugin registers with `host.registerCapability` to classify finished objective attempts. */
export const OBJECTIVE_JUDGE_CAPABILITY = "ooda.objectiveJudge.v1" as const;

/** Open in SDK 1.x; tolerate unknown values. */
export type ObjectiveBlockerKind = "needs_user" | "needs_third_party" | "external_state" | "missing_tool" | "failed_attempt";
/** Open in SDK 1.x; tolerate unknown values. */
export type ObjectiveJudgeOutcome = "achieved" | "blocked" | "incomplete";

export interface ObjectiveJudgeInput {
  objectiveId: string;
  /** Short human label. */
  title: string;
  /** Concrete goal and acceptance criteria. */
  objective: string;
  runId: string;
  runStatus: ChildRunInfo["status"];
  /** Head and tail of the attempt's final text, already redacted by the host. */
  resultText: string | null;
  error: string | null;
  /** What the child declared via `report_outcome`, if anything. */
  declaredOutcome: ObjectiveJudgeOutcome | null;
  declaredBlockerSummary?: string | null;
}

export interface ObjectiveJudgeResult {
  outcome: ObjectiveJudgeOutcome;
  /** In [0, 1]. Omitted means the judge did not report calibration. */
  confidence?: number;
  blockerKind?: ObjectiveBlockerKind;
  blockerSummary?: string;
  waitingOn?: string;
  unblockHint?: string;
  /** SDK 1.8: zero-token Typed Watches that would detect the unblock; the host arms only safe, valid ones. */
  proposedWatches?: SignalMatch[];
}

/**
 * Resolves `null` when the judge abstains. Implementations must honor `ctx.signal`, which carries the
 * host's single timeout budget and daemon shutdown.
 */
export type ObjectiveOutcomeJudge = (input: ObjectiveJudgeInput, ctx: { signal: AbortSignal }) => Promise<ObjectiveJudgeResult | null>;

// ---------------------------------------------------------------------------
// Worker supervision capabilities (completion audit, async health monitor)
// ---------------------------------------------------------------------------
/** One observed `process` command. */
export interface WorkerShellCommand {
  /** Secret-masked and shortened to its head and tail. */
  command: string;
  /** Exit code of the whole command line; null while it runs in the background, or when a signal or timeout ended it. */
  exitCode: number | null;
  timedOut?: boolean;
  /** Whether it ran after the last observed file edit; omitted when no edit was observed or their order is unknown (they overlapped). */
  afterLastEdit?: boolean;
}

/** Deterministic harness facts about one worker run, counted from tool execution (never model-reported). */
export interface WorkerHarnessFacts {
  /** Model requests the worker made. */
  turns: number;
  toolsOk: number;
  toolsErr: number;
  /** Failed codemode scripts, counted apart from toolsErr (their nested calls are counted there on their own). */
  scriptsErr?: number;
  /** Exit code of the last finished `process` command, or null if none finished. */
  lastExitCode: number | null;
  /** Direct `read_file` / `write_file` / `edit_file` calls only (including those made inside codemode). */
  filesReadCount: number;
  filesEdited: string[];
  /** `process` commands (direct or inside codemode) that exited 0; shell commands can read, edit, and test files too. */
  shellOk?: number;
  /** Existing files `write_file` replaced whole instead of editing in place (a subset of filesEdited). */
  filesOverwritten?: string[];
  /** The most recent `process` commands (direct or inside codemode), oldest first. */
  shellCommands?: WorkerShellCommand[];
  /** Older commands dropped from `shellCommands`. */
  shellCommandsOmitted?: number;
  /** Files were edited (by a file tool or a shell command) and no check command has exited 0 since; omitted when no edit was observed. */
  editedAfterLastShellCheck?: boolean;
}

/** Capability a plugin registers to audit a worker's completion claim against its harness facts. */
export const WORKER_COMPLETION_AUDITOR_CAPABILITY = "ooda.workerCompletionAuditor.v1" as const;
/** Open in SDK 1.x; tolerate unknown values. */
export type WorkerAuditFlagKind = "gave_up_early" | "unverified_claim";
export interface WorkerAuditFlag { kind: WorkerAuditFlagKind; confidence: number }
export interface WorkerCompletionAuditInput {
  task: string;
  label: string;
  resultText: string | null;
  harnessFacts: WorkerHarnessFacts;
}
export interface WorkerCompletionAuditResult { flags: WorkerAuditFlag[] }
/** Resolve `null` to abstain. Must honor `ctx.signal`; the host fails open on any error. */
export type WorkerCompletionAuditor = (input: WorkerCompletionAuditInput, ctx: { signal: AbortSignal }) => Promise<WorkerCompletionAuditResult | null>;

/** Capability a plugin registers to spot a running worker drifting into a rabbit hole. */
export const WORKER_HEALTH_MONITOR_CAPABILITY = "ooda.workerHealthMonitor.v1" as const;
/** Open in SDK 1.x; tolerate unknown values. */
export type WorkerHealthStatus = "routine" | "rabbit_hole" | "breakthrough";
export interface WorkerHealthStep { role: string; toolName?: string; isError?: boolean; text: string }
export interface WorkerHealthInput {
  task: string;
  label: string;
  turns: number;
  recentSteps: WorkerHealthStep[];
}
export interface WorkerHealthResult { status: WorkerHealthStatus; confidence: number }
export interface WorkerHealthMonitor {
  /** First turn to check (0 = no minimum). */
  minTurns: number;
  /** Re-check every N turns after `minTurns` (0 = check once, at `minTurns`). */
  everyTurns: number;
  /** Resolve `null` to abstain (including below the plugin's confidence floor). Must honor `ctx.signal`. */
  check(input: WorkerHealthInput, ctx: { signal: AbortSignal }): Promise<WorkerHealthResult | null>;
}

// ---------------------------------------------------------------------------
// Turn completion gate capability (root and child work turns)
// ---------------------------------------------------------------------------
/** Capability a plugin registers to judge, once per work turn, whether the agent may stop or should keep going. */
export const TURN_COMPLETION_GATE_CAPABILITY = "ooda.turnCompletionGate.v1" as const;
export interface TurnCompletionGateInput {
  /** What the turn had to accomplish: a spawned run's objective or task, else the user's request. */
  objective: string;
  /** The agent's final reply for the turn. */
  finalText: string;
  harnessFacts: WorkerHarnessFacts;
  lane: TurnLane;
  /** Calibrated probability threshold for every signal; omitted uses the plugin's default. */
  minConfidence?: number;
}
export type CompletionGateRemediationMode =
  | "complete"
  | "unverified_work"
  | "opt_in_default_broken"
  | "premature_infeasible"
  | "unfinished_steps";
export interface TurnCompletionGateResult {
  /** `bounce`: unfinished work the agent can still do itself. `release`: done, or blocked on something external. */
  verdict: "release" | "bounce";
  outcome: ObjectiveJudgeOutcome;
  /** `1 - P(achieved)`: the calibrated signal (a 3-way choice's own confidence collapses when blocked/incomplete split). */
  notAchievedProb: number;
  /** P(the remaining work waits on something outside the agent's control). */
  externalBlockerProb: number;
  /** Audit flags at or above the threshold. */
  flags: WorkerAuditFlag[];
  /** Optional mutually-exclusive failure-mode classification from d1 `choice`, used to pick a targeted bounce instruction. */
  remediation?: { choice: CompletionGateRemediationMode; confidence: number };
  reason?: string;
}
/** The runner's final verdict: the gate's result plus how many times it bounced the turn. */
export type TurnCompletionGateVerdict = TurnCompletionGateResult & { bounces: number };
/** Resolve `null` to abstain (the turn is released). Must honor `ctx.signal`; the host fails open on any error. */
export type TurnCompletionGate = (input: TurnCompletionGateInput, ctx: { signal: AbortSignal }) => Promise<TurnCompletionGateResult | null>;

// ---------------------------------------------------------------------------
// Observe / delta(Env): Signal Bus, Typed Watch predicates, world state, sensors (SDK 1.8)
// ---------------------------------------------------------------------------
/**
 * Who may see a signal and anything derived from it, mirroring objective ACLs: `owner` = the operator only;
 * `principal` = one verified person (private audiences only); `conversation` / `channel` = that exact place
 * (a channel audience with `threadId` covers only that thread); `public` = every lane. Omitted means `owner`.
 */
export interface SignalAudience {
  scope: "owner" | "principal" | "conversation" | "channel" | "public";
  principalId?: string;
  conversationId?: string;
  medium?: string;
  accountId?: string;
  channelId?: string;
  threadId?: string;
}

/** Pointer-first reference to source material: consumers fetch content on demand instead of storing it. */
export interface SignalPointer {
  medium?: string;
  channelId?: string;
  threadId?: string;
  messageId?: string;
  url?: string;
  ref?: string;
}

/** Open in SDK 1.x; tolerate unknown values. */
export type SignalDisposition = "pending" | "watched" | "ignored" | "noted" | "woken" | "escalated" | "expired";

export interface SignalInput {
  /** Emitter id, e.g. `ooda-loggie`, `sensor:wda`, `harness`. */
  source: string;
  /** Dotted kind, e.g. `world.changed`, `meeting.transcript_ready`, `expectation.resolved`. */
  kind: string;
  /** Subject key (world-state key, resource URI, ...); indexed with `kind`. */
  key?: string;
  /** Idempotency key, unique per `source`: a re-emit returns the original row with `deduplicated: true`. */
  dedupeKey?: string;
  actor?: string;
  /** Observation time (ms epoch); defaults to commit time. */
  ts?: number;
  audience?: SignalAudience;
  payload?: Record<string, unknown>;
  pointer?: SignalPointer;
  summary?: string;
  /** `auto` = Attention Gate when no watch claimed it; `skip` = never gate; `force` = gate even if self-caused. */
  gate?: "auto" | "skip" | "force";
  /** Caused by this agent's own action; ignored by watches unless they set `excludeSelfCaused: false`. */
  selfCaused?: boolean;
  runId?: string;
  sessionId?: string;
  /** Relevance window in seconds; 0/absent = no expiry. */
  ttlSec?: number;
}

export interface SignalRecord extends Required<Pick<SignalInput, "source" | "kind" | "audience" | "payload" | "gate" | "selfCaused">> {
  /** Monotonic commit order: the cursor for `since`/`ack`. */
  seq: number;
  signalId: string;
  key: string | null;
  dedupeKey: string | null;
  actor: string | null;
  ts: number;
  createdAt: number;
  pointer: SignalPointer | null;
  summary: string | null;
  runId: string | null;
  sessionId: string | null;
  expiresAt: number | null;
  disposition: SignalDisposition;
  dispositionMeta: Record<string, unknown> | null;
}

/**
 * Zero-token predicate over a signal. Every present field must hold (AND); arrays are any-of. String matchers are
 * exact, or a literal prefix when they end in `*` (`"message.*"`). `keywords` are case-insensitive substrings of
 * `summary`, `key`, and payload string leaves (any keyword). `where` maps payload dot paths (`"items.0.id"`) to
 * required values (canonical JSON equality). No regular expressions are ever compiled from a match.
 */
export interface SignalMatch {
  kind?: string | string[];
  key?: string | string[];
  source?: string | string[];
  actor?: string | string[];
  /** `pointer.*`, falling back to `audience.*`. */
  medium?: string | string[];
  channelId?: string | string[];
  threadId?: string | string[];
  conversationId?: string | string[];
  keywords?: string[];
  where?: Record<string, unknown>;
  /** Default `true`: self-caused signals never match unless this is `false`. */
  excludeSelfCaused?: boolean;
}

/** The fields `matchSignal` reads: a `SignalRecord` or a not-yet-committed `SignalInput`. */
export type MatchableSignal = Pick<SignalInput, "source" | "kind"> & {
  [K in "key" | "actor" | "audience" | "payload" | "pointer" | "summary" | "selfCaused"]?: SignalInput[K] | null;
};

function matchesText(expected: unknown, actual: unknown): boolean {
  if (expected === undefined) return true;
  const patterns = Array.isArray(expected) ? expected : [expected];
  if (typeof actual !== "string" || !actual) return false;
  return patterns.some((pattern) => typeof pattern === "string" && pattern !== ""
    && (pattern.endsWith("*") ? actual.startsWith(pattern.slice(0, -1)) : actual === pattern));
}

function readPayloadPath(root: unknown, path: string): { found: boolean; value?: unknown } {
  let current = root;
  for (const segment of path.split(".")) {
    if (current === null || typeof current !== "object" || !Object.hasOwn(current, segment)) return { found: false };
    current = (current as Record<string, unknown>)[segment];
  }
  return { found: true, value: current };
}

function sameCanonical(a: unknown, b: unknown): boolean {
  try { return canonicalJson(a) === canonicalJson(b); }
  catch { return false; }
}

function stringLeaves(value: unknown, out: string[], depth = 0): string[] {
  if (typeof value === "string") out.push(value.toLowerCase());
  else if (value !== null && typeof value === "object" && depth < 64) {
    for (const item of Object.values(value)) stringLeaves(item, out, depth + 1);
  }
  return out;
}

/** Pure, deterministic, regex-free signal predicate shared by core Typed Watches and plugins. */
export function matchSignal(match: SignalMatch, signal: MatchableSignal): boolean {
  if (!isRecord(match) || !isRecord(signal)) return false;
  if (signal.selfCaused === true && match.excludeSelfCaused !== false) return false;
  const pointer = signal.pointer ?? undefined;
  const audience = signal.audience ?? undefined;
  if (!matchesText(match.kind, signal.kind) || !matchesText(match.key, signal.key) || !matchesText(match.source, signal.source)
    || !matchesText(match.actor, signal.actor) || !matchesText(match.medium, pointer?.medium ?? audience?.medium)
    || !matchesText(match.channelId, pointer?.channelId ?? audience?.channelId)
    || !matchesText(match.threadId, pointer?.threadId ?? audience?.threadId)
    || !matchesText(match.conversationId, audience?.conversationId)) return false;
  if (match.keywords !== undefined) {
    if (!Array.isArray(match.keywords)) return false;
    const keywords = match.keywords.filter((word) => typeof word === "string" && word.trim()).map((word) => word.toLowerCase());
    const texts = stringLeaves([signal.summary, signal.key, signal.payload], []);
    if (keywords.length && !keywords.some((word) => texts.some((text) => text.includes(word)))) return false;
  }
  if (match.where !== undefined) {
    if (!isRecord(match.where)) return false;
    for (const [path, expected] of Object.entries(match.where)) {
      const actual = readPayloadPath(signal.payload, path);
      if (!actual.found || !sameCanonical(actual.value, expected)) return false;
    }
  }
  return true;
}

/** Persisted `delta(Env)` world model entry; `stateHash` covers the canonical value and status. */
export interface WorldStateRecord {
  key: string;
  value: unknown;
  stateHash: string;
  status: "ok" | "degraded" | "unknown";
  /** Consecutive observations with an identical hash ("unchanged since `changedAt`"). */
  unchangedCount: number;
  changedAt: number;
  lastSignalSeq: number | null;
  audience: SignalAudience;
  summary: string | null;
  updatedAt: number;
}

/** Host Signal Bus (`host.signals`). Plugins are owner-installed code: reads are the full durable log. */
export interface OodaSignals {
  /** Durably commit a signal; idempotent on `(source, dedupeKey)`. */
  emit(input: SignalInput): Promise<{ record: SignalRecord; deduplicated: boolean }>;
  /** Signals after a cursor: a number is an exclusive `seq`; a string is a consumer name whose acked cursor is used. */
  since(cursor: string | number, opts?: { limit?: number; kinds?: string[] }): Promise<{ signals: SignalRecord[]; nextSeq: number }>;
  /** Advance a named consumer's cursor; never moves backward. */
  ack(consumer: string, seq: number): Promise<void>;
  /** Fires after each signal commits (never for a deduplicated re-emit). Returns an unsubscribe function. */
  onCommitted(listener: (signal: SignalRecord) => void | Promise<void>): () => void;
  state(key: string): Promise<WorldStateRecord | null>;
  listState(prefix?: string): Promise<WorldStateRecord[]>;
}

export interface OodaSensorProbeResult {
  value: unknown;
  status?: WorldStateRecord["status"];
  summary?: string;
  /** Extra payload on the `world.changed` signal emitted when the hash flips. */
  payload?: Record<string, unknown>;
}

export interface OodaSensor {
  id: string;
  /** World-state key the probe writes. */
  key: string;
  /** `always` probes continuously; `on_watch` only while an active watch references `key`. */
  demand: "always" | "on_watch";
  /** Base interval; unchanged probes back off x2 up to `maxBackoffSec` (0 = uncapped; absent = host default). */
  intervalSec?: number;
  maxBackoffSec?: number;
  /** 0 = unlimited; absent = host default. */
  timeoutMs?: number;
  /** Default `owner`. */
  audience?: SignalAudience;
  /** Resolve `null` to skip a tick without touching world state. Must honor `ctx.signal`. */
  probe(ctx: { signal: AbortSignal; prev: WorldStateRecord | null }): Promise<OodaSensorProbeResult | null>;
}

// ---------------------------------------------------------------------------
// Attention Gate capability (Tier 2 triage for signals no Typed Watch claimed)
// ---------------------------------------------------------------------------
export const ATTENTION_GATE_CAPABILITY = "ooda.attentionGate.v1" as const;

/** Open in SDK 1.x; tolerate unknown values. */
export type AttentionGateAction = "ignore" | "note" | "wake" | "open" | "escalate";

export interface AttentionGateRequest {
  /** ACL-filtered by the host; carries text only when `signals.storeText` stored it. */
  signal: SignalRecord;
  /** Only objectives the signal's own principal (or audience) may touch. */
  candidates: Array<{
    objectiveId: string;
    title: string;
    objective: string;
    status: "open" | "blocked";
    blockerSummary: string | null;
    waitingOn: string | null;
  }>;
  /** Whether `open` is permitted (`gate.allowOpen`). */
  allowOpen: boolean;
}

export interface AttentionGateDecision {
  action: AttentionGateAction;
  /** Required for `wake`: one of the request's candidates. */
  objectiveId?: string;
  /** In [0, 1]; acting decisions below `gate.minConfidence` become `note`. */
  confidence?: number;
  reason?: string;
  /** Proposed title / goal for `open`. */
  title?: string;
  objective?: string;
}

/** Resolve `null` to abstain (the host fails open to `note`). Must honor `ctx.signal`. */
export type AttentionGateCapability = (request: AttentionGateRequest, ctx: { signal: AbortSignal }) => Promise<AttentionGateDecision | null>;

export interface OodaLogger {
  debug(msg: string, meta?: Record<string, unknown>): void;
  info(msg: string, meta?: Record<string, unknown>): void;
  warn(msg: string, meta?: Record<string, unknown>): void;
  error(msg: string, meta?: Record<string, unknown>): void;
}

// ---------------------------------------------------------------------------
// Plugin Manifest & Host Registration API
// ---------------------------------------------------------------------------
/** Something the agent can do in this environment, listed in the `<capabilities>` section of its system prompt (SDK 1.14). */
export interface AgentCapability {
  /** Stable id within this plugin (defaults to the plugin id for manifest declarations). */
  id?: string;
  /** Short human label (e.g., "macOS Desktop", "Browser", "MCP: solidcraft"). */
  title?: string;
  /** Concise description of what this capability enables and how to reach it (tools/skills). */
  summary: string;
  /**
   * Tool names backing this capability (for caller ACL filtering).
   * - Non-empty array: shown only when the caller is allowed at least one of these tools.
   * - Omitted: core checks tools registered by this plugin; if the plugin registered tools, requires at least one allowed; if the plugin registered 0 tools, shown unconditionally.
   */
  tools?: readonly string[];
  /** Optional bundled skill names the agent can read via `skills_read`. */
  skills?: readonly string[];
}

export interface OodaPluginManifest {
  id: string;
  name: string;
  version: string;
  sdkApiVersion: number;
  minSdkMinor?: number;
  entry: string;
  skills?: string[];
  /** Static agent capability: a summary, or its full declaration. A runtime registration with the plugin's id wins (SDK 1.14). */
  capability?: string | Omit<AgentCapability, "id">;
}

export interface OodaHostContext {
  settleReply?(input: {
    operationId: string;
    outcome: "delivered" | "retry" | "unknown" | "failed";
    messageId?: string;
    externalId?: string;
    error?: string;
  }): void;
  notifyMediumReady?(mediumId: string): void;
  readonly sdkApiVersion: number;
  readonly sdkMinorVersion: number;
  readonly agentId: string;
  readonly agent: string;
  readonly configPath: string;
  readonly agentName: string;
  readonly workspace: string;
  readonly stateDir: string;
  readonly timezone: string;
  readonly defaults: {
    readonly provider?: string;
    readonly model?: string;
    readonly thinkingLevel: ThinkingLevel;
    readonly autoApproveRunnerPrompts: boolean;
    readonly claudeIdleTimeoutSec: number;
  };
  readonly pluginConfig: Record<string, unknown>;
  readonly logger: OodaLogger;
  readonly transcripts: OodaTranscriptReader;
  readonly children: ChildLifecycleEvents;

  registerCapability<T = unknown>(name: string, impl: T): void;
  capability<T = unknown>(name: string): T | undefined;
  /**
   * Optional (hosts ≥ v0.0.22). Validates a tool namespace a plugin is about to publish after boot (e.g. a recovered
   * MCP server) against host policy: throws when an exact `deny` selector under `toolPrefix` names none of
   * `toolNames`, so the plugin can fail closed instead of exposing a renamed tool the operator denied.
   */
  validateToolNamespace?(input: { namespace: string; toolPrefix: string; toolNames: readonly string[] }): void;
  /** Handlers may use the second argument to cancel their work on daemon shutdown. */
  registerRpc(method: string, handler: (params: unknown, ctx: { signal: AbortSignal }) => Promise<unknown> | unknown): void;

  /**
   * Atomically dedupe & commit an inbound message into canonical SQLite events
   * BEFORE acknowledging the upstream transport (e.g. Slack Socket Mode ACK).
   */
  commitIngress(input: IngestMessageInput): IngestCommitReceipt;

  /** Returns false while the daemon is quiesced or stopping (admission closed). */
  isAcceptingIngress?(): boolean;

  /** Marks an uncommitted/aborted queued ingress event as settled so it never remains stuck queued. */
  settleDeniedIngress?(eventId: string): boolean;

  /** Dispatch a turn for an already-committed session. */
  dispatchTurn(input: DispatchAcceptedTurnInput): Promise<RunnerTurnResult>;

  /** Check whether a session currently has an active in-flight turn. */
  isSessionRunning(sessionId: string): boolean;

  /** Live-steer an active turn if supported by its runner. */
  steerSession(sessionId: string, text: string): Promise<boolean>;

  /** Abort an active turn. */
  abortSession(sessionId: string): Promise<boolean>;

  /** Execute a registered tool in an active run. Core supplies session identity and permissions. */
  executeTool(
    name: string,
    params: Record<string, unknown>,
    call: { runId: string; toolCallId?: string; signal?: AbortSignal },
  ): Promise<ToolExecutionResult>;

  /** List tool descriptors without executable callbacks. */
  listTools(allowedNames?: string[]): OodaToolDescriptor[];

  /** Snapshot of live tool descriptors with host-assigned provenance (SDK 1.6). */
  listToolCatalog?(): Array<{ name: string; label: string; description: string; provenance: string }>;

  /** Re-read and validate the daemon's configuration and authority files (SDK 1.6). Queues behind startup; do not await inside register() or service start(). */
  requestReload?(): Promise<{ ok: boolean; error?: string }>;

  /** Record or update an outbound intent/receipt in SQLite for crash reconciliation. */
  recordOutboundIntent(intent: {
    operationId: string;
    sessionId: string;
    runId?: string | null;
    medium: string;
    target: MediumDeliveryTarget;
    /** Open in SDK 1.x; tolerate unknown statuses. */
    status: "in_flight" | "committed" | "failed" | "unknown";
    platformReceipt?: Record<string, unknown> | null;
  }): void;

  /** List queued, never-started ingress dispatches owned by a medium for crash recovery (SDK 1.1). */
  listPendingIngress?(mediumId: string, opts?: { accountId?: string }): PendingIngressDispatch[];

  /** Subscribe to terminal completion of ephemeral runs (subagents & isolated cron runs) for resource cleanup (SDK 1.1). */
  onEphemeralSessionEnded?(listener: (ev: EphemeralSessionEndedEvent) => void | Promise<void>): () => void;

  /** Register a pre-execution guard. Older hosts may not support this hook. */
  registerToolGuard?(guard: ToolGuard): () => void;

  /** Signal Bus and world state (SDK 1.8, hosts >= v0.0.24). Absent when the host disables signals. */
  readonly signals?: OodaSignals;

  /**
   * Optional. Returns the single resolved API key of one configured `runtime.providers` entry, read from live config.
   * Matches by `provider` name and/or by `baseUrl` origin (scheme, host, port; default ports normalized). When both
   * are given the provider's configured origin must equal `baseUrl`'s. An origin-only lookup resolves only when every
   * keyed provider at that origin shares one key. Returns undefined on no match, conflict, ambiguity, or empty key.
   * The result is the configured plaintext key; `baseUrl` only selects the match, and the host does not control
   * where the caller sends the key afterwards (SDK 1.10, hosts >= v0.0.53).
   */
  resolveProviderCredential?(options: { provider?: string; baseUrl?: string }): string | undefined;
}

/** @deprecated Use `OodaHostContext`. */
export type OodaHost = OodaHostContext;

export interface ToolResultTransformInput {
  toolName: string;
  params: Record<string, unknown>;
  result: ToolExecutionResult;
  ctx: ToolCallContext;
}

export type ToolResultTransform = (
  input: ToolResultTransformInput,
) => ToolExecutionResult | Promise<ToolExecutionResult>;

// ---------------------------------------------------------------------------
// Tool Relevance Scorer (SDK 1.9, Core Tool Whisperer)
// ---------------------------------------------------------------------------
export interface ToolRelevanceCandidate {
  name: string;
  namespace: string;
  description: string;
}

export interface ToolRelevanceInput {
  prompt: string;
  lane: TurnLane;
  /** Where the user is talking, e.g. `slack`. */
  medium?: string;
  /** Visible conversation just before `prompt`, oldest first, clipped; what a short "yes, send it" refers to. */
  recentTurns?: readonly { role: "user" | "assistant"; text: string }[];
  candidates: readonly ToolRelevanceCandidate[];
}

export interface ToolRelevanceScore {
  name: string;
  score: number;
}

export interface ToolRelevanceScorer {
  id: string;
  score(input: ToolRelevanceInput, ctx: { signal: AbortSignal }): Promise<readonly ToolRelevanceScore[]>;
}

export interface OodaPluginApi {
  readonly host: OodaHostContext;
  registerTool(tool: OodaTool, provenance?: { mcpServer?: string }): void;
  registerToolResultTransform?(transform: ToolResultTransform): () => void;
  registerMedium(medium: OodaMedium): void;
  registerRunner(runner: OodaRunner): void;
  registerWakeContributor(contributor: WakeContributor): void;
  registerObservationSink(sink: ObservationSink): void;
  registerService(service: OodaService): void;
  /** Register a `delta(Env)` sensor (SDK 1.8, hosts >= v0.0.24). */
  registerSensor?(sensor: OodaSensor): void;
  /** Register a tool relevance scorer for Core Tool Whisperer (SDK 1.9). */
  registerToolScorer?(scorer: ToolRelevanceScorer): () => void;
  /**
   * Tell the agent what this plugin lets it do (SDK 1.14). The same `id` (default: the plugin id) replaces the earlier entry,
   * including the manifest's; the disposer removes it. Unrelated to `host.registerCapability`, which shares JS services.
   */
  registerAgentCapability?(capability: AgentCapability): () => void;
}

export interface OodaPluginDefinition {
  readonly manifest: OodaPluginManifest;
  register(api: OodaPluginApi): void | Promise<void>;
}

export function defineOodaPlugin(def: OodaPluginDefinition): OodaPluginDefinition {
  return def;
}

export function assertCompatibleSdkVersion(
  manifest: Pick<OodaPluginManifest, "id" | "version" | "sdkApiVersion">,
  hostApiVersion: number = SDK_API_VERSION,
): void {
  if (manifest.sdkApiVersion !== hostApiVersion) {
    throw new Error(
      `Plugin "${manifest.id}@${manifest.version}" targets OODA SDK API v${manifest.sdkApiVersion}, ` +
        `but host requires v${hostApiVersion}. Upgrade or pin a compatible plugin release.`,
    );
  }
}
