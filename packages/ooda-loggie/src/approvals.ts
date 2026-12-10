import { randomUUID } from "node:crypto";
import { win32 } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { raceAbort, startTimer } from "@unblocklabs/ooda-sdk";
import type { ToolGuardContext, ToolGuardDecision } from "@unblocklabs/ooda-sdk";
import { LoggieHttpError, LoggieRequestError, requireOk, type LoggieClient } from "./auth.ts";
import type { ApprovalsConfig } from "./config.ts";
import { credentialValue, redactMetadata, redactText } from "./redact.ts";
import { canonicalJson, record, sha256, string } from "./state.ts";

const endpoint = "/api/agent/action-approvals";
const deny = (reason: string): ToolGuardDecision => ({ allow: false, reason });

type Approval = ReturnType<typeof parseApproval>;

function parseApproval(value: unknown, aggregateId?: string) {
  const envelope = record(value);
  const result = record(envelope?.approval) ?? envelope;
  return {
    id: string(result?.id) ?? string(result?.approvalId) ?? string(aggregateId),
    status: string(result?.status)?.toUpperCase(),
    digest: string(result?.actionDigest),
    expiresAt: Date.parse(string(result?.expiresAt) ?? ""),
  };
}

// Tool arguments arrive as JSON. Reject non-JSON local values rather than
// binding a decision to a serialization that silently drops them.
function assertJson(value: unknown): void {
  if (value === null || typeof value === "string" || typeof value === "boolean" ||
      (typeof value === "number" && Number.isFinite(value) && !Object.is(value, -0))) return;
  if (typeof value !== "object" || Object.getOwnPropertySymbols(value).length) throw new Error("Invalid tool arguments");
  if (Array.isArray(value)) {
    if (Object.getOwnPropertyNames(value).length !== value.length + 1) throw new Error("Invalid tool arguments");
    for (let i = 0; i < value.length; i++) assertJson(Object.getOwnPropertyDescriptor(value, i)?.value);
    return;
  }
  const proto: unknown = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) throw new Error("Invalid tool arguments");
  for (const field of Object.values(Object.getOwnPropertyDescriptors(value))) {
    if (!field.enumerable) throw new Error("Invalid tool arguments");
    assertJson(field.value);
  }
}

function approvalDigest(input: ToolGuardContext): string {
  assertJson(input.params);
  return sha256(canonicalJson({ toolName: input.toolName, params: input.params }));
}

function checkApprovalMetadata(approval: Approval, digest: string, now: number): ToolGuardDecision | undefined {
  if (approval.digest !== digest) return deny("Loggie approval digest mismatch");
  if (!Number.isFinite(approval.expiresAt)) return deny("Loggie approval is missing its expiry");
  if (approval.expiresAt <= now) return deny("Loggie approval expired");
  return undefined;
}

function asDecision(approval: Approval, digest: string): ToolGuardDecision {
  const invalid = checkApprovalMetadata(approval, digest, Date.now());
  if (invalid) return invalid;
  if (approval.status === "EXPIRED") return deny("Loggie approval expired");
  if (approval.status === "APPROVED") return { allow: true };
  if (approval.status === "REJECTED" || approval.status === "CANCELLED") return deny("Loggie approval rejected");
  return deny("Loggie approval has an invalid decision");
}

const CORE_PREVIEW_KEYS = ["toolName", "action", "policyName", "command", "medium"] as const;
const CORE_PREVIEW_KEY_SET = new Set<string>(CORE_PREVIEW_KEYS);

function previewMetadata(input: ToolGuardContext, maxBytes: number, credential?: string) {
  const safe = (value: unknown) => {
    const field = string(value);
    return field && field.length <= 512 && !/[\x00-\x1f\x7f]/.test(field) ? redactText(field, credential) : undefined;
  };
  const { params, ctx } = input;
  const target: Record<string, string | string[]> = {};
  for (const key of ["path", "filePath", "channel", "action", "app", "to", "recipients"]) {
    const value = params[key];
    const field = safe(value);
    if (field) target[key] = field;
    else if ((key === "to" || key === "recipients") && Array.isArray(value)) {
      const recipients = value.slice(0, 10).flatMap(recipient => safe(recipient) ?? []);
      if (recipients.length) target[key] = recipients;
    }
  }
  const command = Array.isArray(params.command) ? string(params.command[0]) : string(params.command)?.split(/\s/, 1)[0];
  const executable = command && win32.basename(command);
  if (executable && /^[\w.-]{1,128}$/.test(executable)) target.command = redactText(executable, credential);
  if (typeof params.url === "string") {
    try {
      const url = new URL(params.url);
      if (url.protocol === "http:" || url.protocol === "https:") {
        const origin = safe(url.origin);
        if (origin) target.url = origin;
      }
    } catch { /* Don't send unparsed URL input. */ }
  }
  const rawPreview: Record<string, string | string[] | undefined> = {
    toolName: safe(input.toolName), policyName: safe(input.policyName),
    medium: safe(ctx.principal.medium), channelId: safe(ctx.principal.channelId), ...target,
  };
  const preview: Record<string, string | string[]> = {};
  for (const [key, value] of Object.entries(rawPreview)) {
    if (value !== undefined) preview[key] = value;
  }
  if (maxBytes <= 0 || Buffer.byteLength(JSON.stringify(preview)) <= maxBytes) return preview;

  const trimmed: Record<string, string | string[] | boolean> = { ...preview, truncated: true };
  const fieldBytes = (key: string) => Buffer.byteLength(JSON.stringify({ [key]: trimmed[key] }));
  while (Buffer.byteLength(JSON.stringify(trimmed)) > maxBytes) {
    const nonCore = Object.keys(trimmed).filter(key => key !== "truncated" && !CORE_PREVIEW_KEY_SET.has(key));
    if (nonCore.length) {
      nonCore.sort((a, b) => fieldBytes(b) - fieldBytes(a) || a.localeCompare(b));
      delete trimmed[nonCore[0]!];
      continue;
    }
    const nextCore = [...CORE_PREVIEW_KEYS].reverse().find(key => key in trimmed);
    if (!nextCore) break;
    delete trimmed[nextCore];
  }
  return trimmed;
}

export class Approvals {
  readonly #client: LoggieClient;
  readonly #config: ApprovalsConfig;
  readonly #lifetime: AbortSignal;
  readonly #pending = new Map<string, (approval: Approval) => void>();
  // Resolutions can arrive before the POST reply. Retain only one candidate per
  // in-flight create, and only match on the exact ID returned by the server.
  readonly #creating = new Map<string, { count: number; early: Map<string, Approval> }>();
  readonly #claimed = new Map<string, number>();
  #active = 0;

  constructor(client: LoggieClient, config: ApprovalsConfig, signal: AbortSignal) {
    this.#client = client;
    this.#config = config;
    this.#lifetime = signal;
  }

  resolved(payload: unknown, aggregateId?: string): void {
    if (this.#lifetime.aborted) return;
    const approval = parseApproval(payload, aggregateId);
    if (!approval.id || approval.status === "PENDING") return;
    const waiter = this.#pending.get(approval.id);
    if (waiter) {
      waiter(approval);
    } else if (!this.#claimed.has(approval.id)) {
      const creating = this.#creating.get(approval.digest ?? "");
      if (creating && creating.early.size < creating.count && !creating.early.has(approval.id)) {
        creating.early.set(approval.id, approval);
      }
    }
  }

  async guard(input: ToolGuardContext): Promise<ToolGuardDecision | void> {
    if (!this.#config.enabled || !input.guarded) return;
    if (input.ctx.signal?.aborted || this.#lifetime.aborted) return deny("Loggie approval cancelled");
    if (this.#config.maxConcurrent > 0 && this.#active >= this.#config.maxConcurrent) {
      return deny("Loggie approval concurrency limit reached");
    }

    this.#active++;
    const expired = new AbortController();
    const scope = new AbortController();
    const signal = AbortSignal.any([
      this.#lifetime, expired.signal, scope.signal, ...(input.ctx.signal ? [input.ctx.signal] : []),
    ]);
    const stopDeadline = this.#config.timeoutMs > 0
      ? startTimer(this.#config.timeoutMs, () => expired.abort())
      : undefined;
    let stopExpiry: (() => void) | undefined;
    let approvalId: string | undefined;
    try {
      const digest = approvalDigest(input);
      const { ctx } = input;
      // A new guard invocation must not inherit a past decision. The key is
      // only an idempotency key for this request, not an authorization cache.
      const idempotencyKey = `ooda-loggie:${randomUUID()}`;
      const creating = this.#creating.get(digest) ?? { count: 0, early: new Map<string, Approval>() };
      creating.count++;
      this.#creating.set(digest, creating);
      let created: Approval;
      let early: Approval | undefined;
      try {
        const credential = credentialValue(this.#client.headers);
        created = await this.#request(endpoint, {
          method: "POST",
          signal,
          headers: { "content-type": "application/json", "idempotency-key": idempotencyKey },
          body: JSON.stringify({
            idempotencyKey,
            actionDigest: digest,
            ...record(redactMetadata({
              runId: ctx.runId,
              toolCallId: ctx.toolCallId,
              toolName: input.toolName,
              policyName: input.policyName,
              personSlug: ctx.principal.personId,
              medium: ctx.principal.medium,
              previewSummary: `Run ${input.toolName}`,
            }, credential)),
            previewMetadata: previewMetadata(input, this.#config.maxPreviewBytes, credential),
          }),
        });
        if (created.id) {
          early = creating.early.get(created.id);
          creating.early.delete(created.id);
        }
      } finally {
        if (--creating.count === 0) this.#creating.delete(digest);
      }
      signal.throwIfAborted();
      if (!created.id || created.id === "." || created.id === "..") return deny("Loggie approval has no valid ID");
      const now = Date.now();
      const invalid = checkApprovalMetadata(created, digest, now);
      if (invalid) return invalid;
      for (const [id, expiresAt] of this.#claimed) if (now >= expiresAt) this.#claimed.delete(id);
      if (this.#claimed.has(created.id)) return deny("Loggie approval already claimed");
      this.#claimed.set(created.id, created.expiresAt);
      approvalId = created.id;

      let decision = created;
      if (created.status === "PENDING") {
        stopExpiry = startTimer(created.expiresAt - now, () => expired.abort());
        const id = approvalId;
        const pushed = new Promise<Approval>((resolve) => {
          this.#pending.set(id, resolve);
          if (early) resolve(early);
        });
        const poll = this.#config.pollIntervalMs > 0
          ? this.#poll(approvalId, digest, created.expiresAt, signal)
          : undefined;
        decision = await raceAbort(poll ? Promise.race([pushed, poll]) : pushed, signal);
      }

      signal.throwIfAborted();
      if (Date.now() >= created.expiresAt) return deny("Loggie approval expired");
      if (decision.id !== approvalId) return deny("Loggie approval ID mismatch");
      if (approvalDigest(input) !== digest) return deny("Action changed while awaiting Loggie approval");
      return asDecision(decision, digest);
    } catch {
      if (expired.signal.aborted) return deny("Loggie approval expired");
      if (signal.aborted) return deny("Loggie approval cancelled");
      return deny("Loggie approval unavailable");
    } finally {
      this.#active--;
      if (approvalId) this.#pending.delete(approvalId);
      stopDeadline?.();
      stopExpiry?.();
      scope.abort();
    }
  }

  async #request(path: string, init: RequestInit): Promise<Approval> {
    const response = await requireOk(await this.#client.request(path, init, this.#config.requestTimeoutMs));
    return parseApproval(await this.#client.json(response));
  }

  async #poll(id: string, digest: string, expiresAt: number, signal: AbortSignal): Promise<Approval> {
    for (;;) {
      await delay(this.#config.pollIntervalMs, undefined, { signal });
      signal.throwIfAborted();
      if (Date.now() >= expiresAt) throw new Error("Loggie approval expired");
      let approval: Approval;
      try { approval = await this.#request(`${endpoint}/${encodeURIComponent(id)}`, { signal }); }
      catch (error) {
        if (!signal.aborted && Date.now() < expiresAt &&
            (error instanceof LoggieRequestError || (error instanceof LoggieHttpError && error.retryable))) continue;
        throw error;
      }
      if (approval.status !== "PENDING" || approval.id !== id || checkApprovalMetadata(approval, digest, Date.now())) return approval;
    }
  }
}
