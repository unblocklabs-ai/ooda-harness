import { isRecord, type ObservationSignal, type OodaTool, type Principal, type ToolAvailabilityContext, type ToolCallContext, type ToolExecutionResult, type ToolGuard, type ToolResultTransform } from "@unblocklabs/ooda-sdk";
import { Compile } from "typebox/compile";
import { Check, Errors } from "typebox/value";
import { defaultInlineBase64MaxChars, matchesPrincipalList } from "../config.ts";
import { errorMessage } from "../core/errors.ts";
import { verifiedHandle } from "../identities.ts";
import type { OodaConfig } from "../types.ts";
import { hasOversizedInlineBase64, scrubToolResultInlineBase64 } from "./inline-base64.ts";
import { PROCESS_ACTIONS, toolFailure as failure } from "./params.ts";
import { matchesJobScope } from "./scope.ts";

type RegisteredTool = OodaTool & { scopedJobId?: string };
export type ToolCatalogEntry = { name: string; pluginId: string; mcpServer?: string; scopedJobId?: string };
export type RunToolGrant = {
  allowed: Set<string>;
  guarded: Set<string>;
  policyName?: string;
  isOwner: boolean;
  allowUnenforcedRunners?: boolean;
};
type RunPolicy = { grant: RunToolGrant; principal?: Principal; userPrompt?: string };
/**
 * Effect fence for one run, called after authorization immediately before a potentially mutating (not `readOnly`)
 * tool executes. Returning a message denies the call without running it.
 */
export type ToolEffectFence = (name: string, ctx: ToolCallContext) => string | undefined;
export type ActionObservation = Extract<ObservationSignal, { kind: "action" }>;
export type ToolResultObserver = (name: string, params: Record<string, unknown>, ctx: ToolCallContext, result: ToolExecutionResult) => void;
type ActionBlock = { blockSource: "policy" } | { blockSource: "guard"; guardReason: string };
type GuardDenial = { message: string; reason: "action not approved" | "no tool guard registered" };
const processActions = new Set<string>(PROCESS_ACTIONS);

type SchemaNode = Record<string, unknown>;

const isSchemaNode: (value: unknown) => value is SchemaNode = isRecord;

const unescapePointer = (segment: string) => segment.replaceAll("~1", "/").replaceAll("~0", "~");

/** The unescaped segments of a JSON-pointer schema path (`#/a/b` or `/a/b`). */
const pointerSegments = (path: string) => path.replace(/^#\/?/, "").split("/").filter(Boolean).map(unescapePointer);

/** `instance[key]` when it is an own property of an object (or array), else undefined. */
function ownChild(instance: unknown, key: string): unknown {
  return instance && typeof instance === "object" && Object.hasOwn(instance, key) ? (instance as Record<string, unknown>)[key] : undefined;
}

function schemaAt(root: unknown, schemaPath: string): SchemaNode | undefined {
  let node = root;
  for (const segment of pointerSegments(schemaPath)) {
    node = node && typeof node === "object" ? (node as Record<string, unknown>)[segment] : undefined;
  }
  return isSchemaNode(node) ? node : undefined;
}

/** Keywords whose next schema-path segment names a map entry or an array index, not a keyword. */
const SCHEMA_MAPS = new Set(["properties", "patternProperties", "$defs", "definitions", "dependentSchemas", "dependencies"]);
const SCHEMA_LISTS = new Set(["allOf", "anyOf", "oneOf", "prefixItems"]);

/** Whether `schemaPath` points inside a `propertyNames` subschema, whose failures concern input keys. */
function withinPropertyNames(root: unknown, schemaPath: string): boolean {
  const segments = pointerSegments(schemaPath);
  let node: unknown = root;
  for (let i = 0; i < segments.length; i++) {
    const keyword = segments[i];
    if (keyword === "propertyNames") return true;
    const container = isSchemaNode(node) ? node[keyword] : undefined;
    if ((SCHEMA_MAPS.has(keyword) || SCHEMA_LISTS.has(keyword) || (keyword === "items" && Array.isArray(container))) && i + 1 < segments.length) {
      node = (container as Record<string, unknown> | undefined)?.[segments[++i]];
    } else node = container;
  }
  return false;
}

/** Local `$ref` targets: JSON pointers, and `$id`s or `$defs` names as TypeBox emits for cyclic types. */
function refTargets(root: unknown): Map<string, SchemaNode> {
  const targets = new Map<string, SchemaNode>();
  const seen = new Set<object>();
  const visit = (node: unknown) => {
    if (!node || typeof node !== "object" || seen.has(node)) return;
    seen.add(node);
    if (isSchemaNode(node)) {
      if (typeof node.$id === "string") targets.set(node.$id, node);
      for (const key of ["$defs", "definitions"]) {
        const defs = node[key];
        if (isSchemaNode(defs)) for (const [name, def] of Object.entries(defs)) if (isSchemaNode(def) && !targets.has(name)) targets.set(name, def);
      }
    }
    for (const child of Object.values(node)) visit(child);
  };
  visit(root);
  return targets;
}

/** The schema node and every subschema that applies to the same instance (`$ref`, `allOf`, `anyOf`, `oneOf`). */
function applicable(root: unknown, refs: Map<string, SchemaNode>, nodes: Iterable<unknown>): Set<SchemaNode> {
  const out = new Set<SchemaNode>();
  const add = (node: unknown) => {
    if (!isSchemaNode(node) || out.has(node)) return;
    out.add(node);
    if (typeof node.$ref === "string") add(node.$ref.startsWith("#") ? schemaAt(root, node.$ref) : refs.get(node.$ref));
    for (const keyword of ["allOf", "anyOf", "oneOf"]) {
      const branches = node[keyword];
      if (Array.isArray(branches)) for (const branch of branches) add(branch);
    }
  };
  for (const node of nodes) add(node);
  return out;
}

function isArraySchema(node: SchemaNode): boolean {
  const { type } = node;
  return type === "array" || (Array.isArray(type) && type.includes("array")) || "items" in node || "prefixItems" in node;
}

function patternMatches(pattern: string, key: string): boolean {
  for (const flags of ["u", ""]) {
    try { return new RegExp(pattern, flags).test(key); } catch { /* Try without Unicode mode. */ }
  }
  return false;
}

/**
 * Renders `pointer` (an instance path into `value`) by walking `schema` alongside it. An array index is kept only
 * where the instance is an array that an `array`/tuple schema describes; an object key is kept only where a schema
 * applying to that object declares it under `properties`. Every other segment — record and pattern keys, unexpected
 * properties, all-digit object keys — comes from the input and shows as `*`.
 */
function redactedPath(root: unknown, refs: Map<string, SchemaNode>, value: unknown, pointer: string): string {
  let nodes = applicable(root, refs, [root]);
  let instance = value;
  const out: string[] = [];
  for (const segment of pointer.split("/").slice(1)) {
    const key = unescapePointer(segment);
    const next: unknown[] = [];
    let declared = false;
    if (Array.isArray(instance) && /^(?:0|[1-9]\d*)$/.test(key)) {
      const index = Number(key);
      for (const node of nodes) {
        if (!isArraySchema(node)) continue;
        declared = true;
        const prefix = Array.isArray(node.prefixItems) ? node.prefixItems : Array.isArray(node.items) ? node.items : undefined;
        if (!prefix) next.push(node.items);
        else if (index < prefix.length) next.push(prefix[index]);
        else next.push(Array.isArray(node.prefixItems) ? node.items : node.additionalItems);
      }
    } else if (isSchemaNode(instance)) {
      for (const node of nodes) {
        if (isSchemaNode(node.properties) && Object.hasOwn(node.properties, key)) {
          declared = true;
          next.push(node.properties[key]);
          continue;
        }
        const patterns = isSchemaNode(node.patternProperties) ? Object.entries(node.patternProperties).filter(([pattern]) => patternMatches(pattern, key)) : [];
        if (patterns.length) next.push(...patterns.map(([, child]) => child));
        else next.push(node.additionalProperties);
      }
    }
    out.push(declared ? segment : "*");
    nodes = applicable(root, refs, next);
    instance = ownChild(instance, key);
  }
  return "/" + out.join("/");
}

function instanceAt(value: unknown, pointer: string): unknown {
  let instance = value;
  for (const segment of pointer.split("/").slice(1)) {
    instance = ownChild(instance, unescapePointer(segment));
  }
  return instance;
}

const quoted = (values: unknown[]) => values.map((option) => JSON.stringify(option)).join(", ");
const isNumber = (value: unknown): value is number => typeof value === "number" && Number.isFinite(value);

/** What a schema expects of a string, for the property names it constrains. Never renders the input. */
function stringConstraints(node: unknown): string {
  if (!isSchemaNode(node)) return "";
  const parts: string[] = [];
  if (Array.isArray(node.enum)) parts.push(`one of ${quoted(node.enum)}`);
  if ("const" in node) parts.push(`equal to ${JSON.stringify(node.const)}`);
  if (typeof node.pattern === "string") parts.push(`matching pattern "${node.pattern}"`);
  if (typeof node.format === "string") parts.push(`in format "${node.format}"`);
  if (isNumber(node.minLength)) parts.push(`at least ${node.minLength} characters`);
  if (isNumber(node.maxLength)) parts.push(`at most ${node.maxLength} characters`);
  return parts.length ? ` (must be ${parts.join(", ")})` : "";
}

/**
 * The expectation that `keyword` failed, rendered only from trusted schema metadata — never from validator messages
 * or params, which can embed input keys (`propertyNames`, `additionalProperties`) or custom text (`~refine`).
 */
function expectation(keyword: string, node: SchemaNode | undefined, instance: unknown): string {
  const limit = (name: string, render: (value: number) => string, fallback: string) => isNumber(node?.[name]) ? render(node[name] as number) : fallback;
  const keys = (list: unknown) => Array.isArray(list) ? list.filter((name): name is string => typeof name === "string") : [];
  const present = (name: string) => isSchemaNode(instance) && Object.hasOwn(instance, name);
  switch (keyword) {
    case "additionalProperties": {
      const allowed = isSchemaNode(node?.properties) ? Object.keys(node.properties) : [];
      return `has unexpected properties${allowed.length ? ` (allowed: ${allowed.join(", ")})` : ""}`;
    }
    case "anyOf":
    case "oneOf": {
      const branches = node?.[keyword];
      if (Array.isArray(branches) && branches.length && branches.every((branch) => isSchemaNode(branch) && "const" in branch)) {
        return `must be one of ${quoted(branches.map((branch: SchemaNode) => branch.const))}`;
      }
      return keyword === "anyOf" ? "must match a schema in anyOf" : "must match exactly one schema in oneOf";
    }
    case "boolean": return "is not allowed";
    case "const": return node && "const" in node ? `must be ${JSON.stringify(node.const)}` : "must be equal to constant";
    case "contains": return "must contain at least 1 valid item";
    case "dependencies":
    case "dependentRequired": {
      const rules = node?.[keyword];
      for (const [name, required] of isSchemaNode(rules) ? Object.entries(rules) : []) {
        const missing = keys(required).filter((dependency) => !present(dependency));
        if (present(name) && missing.length) return `must have properties ${missing.join(", ")} when property ${name} is present`;
      }
      return "must have the properties its present properties depend on";
    }
    case "enum": return Array.isArray(node?.enum) ? `must be one of ${quoted(node.enum)}` : "must be equal to one of the allowed values";
    case "exclusiveMaximum": return limit(keyword, (value) => `must be < ${value}`, "is too large");
    case "exclusiveMinimum": return limit(keyword, (value) => `must be > ${value}`, "is too small");
    case "maximum": return limit(keyword, (value) => `must be ${node?.exclusiveMaximum === true ? "<" : "<="} ${value}`, "is too large");
    case "minimum": return limit(keyword, (value) => `must be ${node?.exclusiveMinimum === true ? ">" : ">="} ${value}`, "is too small");
    case "format": return typeof node?.format === "string" ? `must match format "${node.format}"` : "must match its format";
    case "if": return "must match its conditional schema";
    case "maxItems": return limit(keyword, (value) => `must not have more than ${value} items`, "has too many items");
    case "minItems": return limit(keyword, (value) => `must not have fewer than ${value} items`, "has too few items");
    case "maxLength": return limit(keyword, (value) => `must not have more than ${value} characters`, "is too long");
    case "minLength": return limit(keyword, (value) => `must not have fewer than ${value} characters`, "is too short");
    case "maxProperties": return limit(keyword, (value) => `must not have more than ${value} properties`, "has too many properties");
    case "minProperties": return limit(keyword, (value) => `must not have fewer than ${value} properties`, "has too few properties");
    case "multipleOf": return limit(keyword, (value) => `must be multiple of ${value}`, "must be a multiple of its step");
    case "not": return "must not be valid";
    case "pattern": return typeof node?.pattern === "string" ? `must match pattern "${node.pattern}"` : "must match its pattern";
    case "propertyNames": return `has invalid property names${stringConstraints(node?.propertyNames)}`;
    case "required": {
      const required = keys(node?.required);
      const missing = required.filter((name) => !present(name));
      return `must have required properties ${(missing.length ? missing : required).join(", ")}`;
    }
    case "type": {
      const { type } = node ?? {};
      if (typeof type === "string") return `must be ${type}`;
      const types = keys(type);
      return types.length ? `must be either ${types.join(" or ")}` : "has the wrong type";
    }
    case "unevaluatedItems": return "must not have unevaluated items";
    case "unevaluatedProperties": return "must not have unevaluated properties";
    case "uniqueItems": return "must not have duplicate items";
    default: return "is invalid";
  }
}

/**
 * Explains why `value` fails `schema` as field paths and schema expectations, e.g.
 * `/action must be one of "list", "get"`. Never echoes input: the schema is walked alongside each path, so only
 * declared property names and array indices are shown — record keys, pattern keys, and unexpected properties
 * (all-digit keys included) are `*` — and every expectation is rendered from the schema, never from validator
 * messages. Every issue is listed; the runner's `maxToolErrorChars` bounds what reaches the model. Runner plugins
 * (Claude bridge, Codex) defer invalid calls to the host, so this is the single diagnostic formatter.
 */
export function describeInvalidArguments(schema: unknown, value: unknown): string {
  const refs = refTargets(schema);
  const errors = [...Errors(schema as Parameters<typeof Errors>[0], value)];
  // A union reports once; the failures of each of its branches are noise.
  const unions = errors.flatMap(({ keyword, schemaPath }) => keyword === "anyOf" || keyword === "oneOf" ? [`${schemaPath}/${keyword}/`] : []);
  const issues = new Set<string>();
  for (const { keyword, schemaPath, instancePath } of errors) {
    if (unions.some((prefix) => schemaPath.startsWith(prefix))) continue;
    if (keyword === "boolean" && schemaPath.endsWith("/additionalProperties")) continue; // Reported by its object.
    if (withinPropertyNames(schema, schemaPath)) continue; // Reported by its object, without the offending key.
    const expected = expectation(keyword, schemaAt(schema, schemaPath), instanceAt(value, instancePath));
    issues.add(`${redactedPath(schema, refs, value, instancePath)} ${expected}`);
  }
  return [...issues].join("; ");
}

export class ToolRegistry {
  private readonly tools = new Map<string, RegisteredTool>();
  private readonly validators = new Map<string, { schema: unknown; check: (value: unknown) => boolean }>();
  private readonly jobRuns = new Map<string, string>();
  private readonly runPolicies = new Map<string, RunPolicy>();
  private readonly provenance = new Map<string, Omit<ToolCatalogEntry, "name" | "scopedJobId">>();
  private cachedCatalog?: ToolCatalogEntry[];
  private readonly resultTransforms = new Set<ToolResultTransform>();
  private readonly guards = new Set<ToolGuard>();
  private readonly effectFences = new Map<string, ToolEffectFence>();
  private actionObserver?: (action: ActionObservation) => void;
  private resultObserver?: ToolResultObserver;
  private readonly cfg: OodaConfig;

  constructor(cfg: OodaConfig) {
    this.cfg = cfg;
  }

  register(tool: RegisteredTool, source: Omit<ToolCatalogEntry, "name" | "scopedJobId"> = { pluginId: "core" }): void {
    if (!/^[A-Za-z0-9_-]{1,64}$/.test(tool.name)) throw new Error(`Invalid tool name: ${tool.name}`);
    if (this.tools.has(tool.name)) throw new Error(`Tool already registered: ${tool.name}`);
    this.tools.set(tool.name, tool);
    this.provenance.set(tool.name, { ...source });
    this.cachedCatalog = undefined;
    try {
      const compiled = Compile(tool.parameters as Parameters<typeof Compile>[0]);
      this.validators.set(tool.name, { schema: tool.parameters, check: (value) => compiled.Check(value) });
    } catch {
      this.validators.set(tool.name, { schema: tool.parameters, check: (value) => Check(tool.parameters, value) });
    }
  }

  registerMany(tools: OodaTool[]): void {
    for (const tool of tools) this.register(tool);
  }

  registerResultTransform(transform: ToolResultTransform): () => void {
    this.resultTransforms.add(transform);
    return () => {
      this.resultTransforms.delete(transform);
    };
  }

  /** Whether any result transform (today: the Output Shield) rewrites tool outputs. */
  hasResultTransforms(): boolean {
    return this.resultTransforms.size > 0;
  }

  /** Runs registered result transforms in order; a failing transform is skipped, and an error stays an error. */
  async applyResultTransforms(toolName: string, params: Record<string, unknown>, result: ToolExecutionResult,
    ctx: ToolCallContext): Promise<ToolExecutionResult> {
    for (const transform of this.resultTransforms) {
      try {
        const isError = result.isError;
        result = await transform({ toolName, params, result, ctx });
        if (isError && !result.isError) result = { ...result, isError: true };
      } catch (err) {
        console.warn(`[tool result transform] ${toolName}:`, err);
      }
    }
    return result;
  }

  /** Spills oversized inline base64 data URIs out of model-facing text and mirrored fields (`tools.inlineBase64MaxChars`). */
  async scrubInlineBase64(result: ToolExecutionResult, sessionId: string): Promise<{ result: ToolExecutionResult; failed: boolean }> {
    const { result: next, failed } = await scrubToolResultInlineBase64(result, this.inlineBase64MaxChars, this.cfg.agent.stateDir, sessionId);
    return { result: next, failed };
  }

  private get inlineBase64MaxChars(): number {
    return this.cfg.tools.inlineBase64MaxChars ?? defaultInlineBase64MaxChars;
  }

  list(allowedNames?: string[]): OodaTool[] {
    if (!allowedNames) return [...this.tools.values()];
    const allowed = new Set(allowedNames);
    const matched: OodaTool[] = [];
    for (const tool of this.tools.values()) {
      if (allowed.has(tool.name)) matched.push(tool);
    }
    return matched;
  }

  catalog(): ToolCatalogEntry[] {
    return (this.cachedCatalog ??= Object.freeze([...this.tools.values()].map(({ name, scopedJobId }) => Object.freeze({
      name, ...this.provenance.get(name)!, ...(scopedJobId && { scopedJobId }),
    }))) as ToolCatalogEntry[]);
  }

  source(name: string): string {
    const source = this.provenance.get(name);
    return source?.mcpServer ? `mcp:${source.mcpServer}` : source?.pluginId ?? "core";
  }

  toolProvenance(name: string): string | undefined {
    const source = this.provenance.get(name);
    if (source) return source.mcpServer ? `mcp:${source.mcpServer}` : `plugin:${source.pluginId}`;
  }

  actionMetadata({ principal, lane }: Pick<ToolCallContext, "principal" | "lane">, name: string, policyName?: string,
    params?: Record<string, unknown>,
  ): Pick<ActionObservation, "personId" | "senderHandle" | "policyName" | "medium" | "channelId" | "lane" | "toolProvenance" | "targetSummary"> {
    const toolProvenance = this.toolProvenance(name);
    let targetSummary = toolProvenance ? name : undefined;
    // Free-form commands, paths, URLs, and guard prose can themselves contain secrets.
    // Only fixed, recognized operation names may be added to the summary.
    if (toolProvenance === "plugin:core" && name === "process" && params) {
      const action: unknown = Object.getOwnPropertyDescriptor(params, "action")?.value;
      const command: unknown = Object.getOwnPropertyDescriptor(params, "command")?.value;
      const id: unknown = Object.getOwnPropertyDescriptor(params, "id")?.value;
      const resolved = typeof action === "string" && action ? action
        : (action === undefined || action === "") && typeof command === "string" && command.trim() && (id === undefined || id === "")
          ? "run" : undefined;
      if (resolved && processActions.has(resolved)) targetSummary = `${name}.${resolved}`;
    }
    return { personId: principal.personId ?? null, senderHandle: verifiedHandle(principal) ?? null,
      policyName: policyName ?? null, medium: principal.medium, channelId: principal.channelId ?? null, lane,
      ...(toolProvenance && { toolProvenance, targetSummary }) };
  }

  observeActions(observer: (action: ActionObservation) => void): () => void {
    this.actionObserver = observer;
    return () => { if (this.actionObserver === observer) this.actionObserver = undefined; };
  }

  /** Sees every finished call's result (harness telemetry); it must be cheap and can never affect execution. */
  observeToolResults(observer: ToolResultObserver): () => void {
    this.resultObserver = observer;
    return () => { if (this.resultObserver === observer) this.resultObserver = undefined; };
  }

  observePolicyDenial(name: string, params: Record<string, unknown>, ctx: ToolCallContext): void {
    if (!this.tools.has(name)) return;
    const policy = this.runPolicies.get(ctx.runId);
    this.reportAction(name, params, ctx, policy, performance.now(), true, policy?.grant.guarded.has(name) ?? false,
      { blockSource: "policy" });
  }

  private reportAction(name: string, params: Record<string, unknown>, ctx: ToolCallContext, policy: RunPolicy | undefined,
    started: number, isError: boolean, isGuarded: boolean, block?: ActionBlock,
  ): void {
    if (!this.actionObserver) return;
    try {
      const { agentId, runId, sessionId, toolCallId, parentToolCallId, isCodemodeNested, lane, principal } = ctx;
      const timestampMs = Date.now();
      this.actionObserver({ kind: "action", agentId, runId, sessionId, toolName: name, toolCallId,
        ...this.actionMetadata({ principal: policy?.principal ?? principal, lane }, name, policy?.grant.policyName, params),
        ...(parentToolCallId !== undefined && { parentToolCallId }),
        ...(isCodemodeNested !== undefined && { nested: isCodemodeNested }),
        disposition: block ? "blocked" : "executed", ...block, isError, guarded: isGuarded,
        durationMs: Math.round(performance.now() - started), timestampMs,
      });
    } catch { /* Metadata-only telemetry must never affect execution. */ }
  }

  runAllows(runId: string, name: string, options?: { unguardedOnly?: boolean }): boolean {
    const grant = this.runPolicies.get(runId)?.grant;
    return !grant || (grant.allowed.has(name) && !(options?.unguardedOnly && grant.guarded.has(name)));
  }

  /**
   * Tools the principal may use in this job scope. With `ctx`, tools whose `isAvailable` check says they do not apply
   * to this turn are dropped too (see `isApplicable`).
   */
  available(principal: ToolCallContext["principal"], jobId?: string, ctx?: ToolAvailabilityContext): string[] {
    if (matchesPrincipalList(this.cfg.permissions.deny, principal)) return [];
    return [...this.tools.values()]
      .filter((tool) => matchesJobScope(tool, jobId) && (!ctx || this.isApplicable(tool.name, ctx))).map((tool) => tool.name);
  }

  /**
   * The single applicability gate: whether a tool's optional `isAvailable` check admits this turn. Unknown tools and
   * tools without a check apply; a check that throws withholds the tool rather than failing the turn.
   */
  isApplicable(name: string, ctx: ToolAvailabilityContext): boolean {
    const tool = this.tools.get(name);
    if (!tool?.isAvailable) return true;
    try {
      return tool.isAvailable(ctx) !== false;
    } catch (err) {
      console.warn(`[tool availability] ${name}:`, errorMessage(err));
      return false;
    }
  }

  scopeRun(runId: string, jobId: string): () => void {
    this.jobRuns.set(runId, jobId);
    return () => this.jobRuns.delete(runId);
  }

  scopeRunPolicy(runId: string, grant: RunToolGrant, principal?: Principal, userPrompt?: string): () => void {
    this.runPolicies.set(runId, { grant, principal, userPrompt });
    return () => this.runPolicies.delete(runId);
  }

  updateRunPolicy(runId: string, grant: RunToolGrant, principal?: Principal): void {
    const prior = this.runPolicies.get(runId);
    if (prior) this.runPolicies.set(runId, { ...prior, grant, principal: principal ?? prior.principal });
  }

  /** Fence every potentially mutating tool this run executes (see ToolEffectFence). */
  scopeRunEffects(runId: string, fence: ToolEffectFence): () => void {
    this.effectFences.set(runId, fence);
    return () => { if (this.effectFences.get(runId) === fence) this.effectFences.delete(runId); };
  }

  registerToolGuard(guard: ToolGuard): () => void {
    this.guards.add(guard);
    return () => this.guards.delete(guard);
  }

  async execute(name: string, params: Record<string, unknown>, ctx: ToolCallContext): Promise<ToolExecutionResult> {
    const result = await this.dispatch(name, params, ctx);
    if (this.resultObserver) {
      try { this.resultObserver(name, params, ctx, result); }
      catch (err) { console.warn(`[tool result observer] ${name}:`, errorMessage(err)); }
    }
    return result;
  }

  private async dispatch(name: string, params: Record<string, unknown>, ctx: ToolCallContext): Promise<ToolExecutionResult> {
    const tool = this.tools.get(name);
    if (!tool) return failure(`Unknown tool: ${name}`);
    const started = performance.now();
    let policy = this.runPolicies.get(ctx.runId);
    const available = (scope: RunPolicy | undefined) =>
      !matchesPrincipalList(this.cfg.permissions.deny, scope?.principal ?? ctx.principal) &&
      matchesJobScope(tool, this.jobRuns.get(ctx.runId)) && (!scope || scope.grant.allowed.has(name));
    let block: ActionBlock | undefined;
    const denyByPolicy = () => {
      block = { blockSource: "policy" };
      return failure(`Tool not available: ${name}`);
    };
    let checkingGuard = false;
    let isGuarded = policy?.grant.guarded.has(name) ?? false;
    let isError = true;
    // Take the host context before dispatch; the tool may mutate its call context.
    const observationContext = this.actionObserver && { ...ctx, principal: { ...ctx.principal } };
    try {
      if (!available(policy)) return denyByPolicy();
      const cachedValidator = this.validators.get(name);
      const valid = cachedValidator && cachedValidator.schema === tool.parameters
        ? cachedValidator.check(params)
        : Check(tool.parameters, params);
      if (!valid) {
        // Only after authorization: the schema of a tool the caller may not use is not disclosed.
        const issues = describeInvalidArguments(tool.parameters, params);
        return failure(`Invalid arguments for ${name}${issues ? `: ${issues}` : ""}`);
      }
      const args = policy?.grant.guarded.has(name) && this.guards.size ? structuredClone(params) : params;
      // A reload can land while a remote guard is pending. Repeat under the
      // new grant, including any newly required guards, before dispatch.
      while (policy?.grant.guarded.has(name)) {
        const { grant, principal, userPrompt } = policy;
        checkingGuard = true;
        const denial = await this.guardDenial(name, args, principal ? { ...ctx, principal } : ctx, grant, userPrompt);
        checkingGuard = false;
        if (denial) {
          block = { blockSource: "guard", guardReason: denial.reason };
          return failure(denial.message);
        }
        const current = this.runPolicies.get(ctx.runId);
        const unchanged = policy === current;
        if (!current) return denyByPolicy();
        policy = current;
        isGuarded ||= current.grant.guarded.has(name);
        if (!available(current)) return denyByPolicy();
        if (unchanged) break;
      }
      const call = policy?.principal ? { ...ctx, principal: { ...policy.principal, groups: policy.principal.groups?.slice() } } : ctx;
      if (policy) call.signal?.throwIfAborted();
      const denied = tool.readOnly === true ? undefined : this.effectFences.get(ctx.runId)?.(name, call);
      if (denied) {
        block = { blockSource: "policy" };
        return failure(denied);
      }
      const executed = await tool.execute(args, call);
      // A codemode script keeps the data it asked for; direct tool outputs scrub inline base64 BEFORE shield transforms
      // so remote d1/escalation calls never waste tokens on raw base64 blobs.
      let prepared = executed;
      let skipTransforms = false;
      if (!ctx.isCodemodeNested && hasOversizedInlineBase64(executed.content, this.inlineBase64MaxChars)) {
        const scrubbed = await this.scrubInlineBase64(executed, ctx.sessionId);
        prepared = scrubbed.result;
        skipTransforms = scrubbed.failed;
      }
      const result = skipTransforms ? prepared : await this.applyResultTransforms(name, args, prepared, call);
      isError = result.isError ?? false;
      return result;
    } catch (err) {
      isError = true; // e.g. the base64 scrub threw after a successful execute
      if (checkingGuard) block = { blockSource: "guard", guardReason: "tool guard failed" };
      return failure(`Tool "${name}" failed: ${errorMessage(err)}`);
    } finally {
      if (observationContext) this.reportAction(name, params, observationContext, policy, started, isError, isGuarded, block);
    }
  }

  async checkToolGuards(name: string, params: Record<string, unknown>, ctx: ToolCallContext, grant: RunToolGrant, userPrompt?: string): Promise<string | undefined> {
    return (await this.guardDenial(name, params, ctx, grant, userPrompt))?.message;
  }

  private async guardDenial(name: string, params: Record<string, unknown>, ctx: ToolCallContext, grant: RunToolGrant,
    userPrompt?: string,
  ): Promise<GuardDenial | undefined> {
    if (!grant.guarded.has(name)) return;
    if (!this.guards.size) return {
      message: `Tool "${name}" is guarded by policy, but no tool guard is registered`, reason: "no tool guard registered",
    };
    for (const guard of this.guards) {
      ctx.signal?.throwIfAborted();
      const decision = await guard({ toolName: name, pluginId: this.provenance.get(name)?.pluginId ?? "core",
        params: structuredClone(params), ctx: { ...ctx, principal: { ...ctx.principal, groups: ctx.principal.groups?.slice() } },
        policyName: grant.policyName, guarded: true, isOwner: grant.isOwner, userPrompt });
      if (decision?.allow === false) return {
        message: `Tool "${name}" blocked by guard: ${decision.reason || "action not approved"}`, reason: "action not approved",
      };
    }
  }
}
