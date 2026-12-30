import { createDecisionClient, listField, type DecisionClient, type DecisionModelConfig } from "@unblocklabs/decisions";
import { redactSecretText } from "@unblocklabs/ooda-sdk";
import { reconcileSpans } from "./text.js";

export const REDACT_OPTIONS = {
  privateKeyLabel: "[redacted private key]",
  credentialLabel: "[redacted credential]",
  greedyAssignments: true,
  quoteJsonAssignments: true,
} as const;

export function redactText(value: string, credential?: string): string {
  return redactSecretText(value, { ...REDACT_OPTIONS, credential });
}

/**
 * A decisions client whose fetch (including the response body) is bound only to the caller's signal. The library
 * requires a 1..60000 ms internal timeout, so a `timeoutMs: 0` (unlimited) budget is never turned into 60 s: the
 * caller's `withTimeoutSignal(timeoutMs, ...)` owns the deadline.
 */
export function scopedDecisionClient(config: DecisionModelConfig, signal: AbortSignal, fetchImpl: typeof fetch = fetch) {
  return createDecisionClient({ ...config, timeoutMs: config.timeoutMs || undefined }, {
    fetch: (url, init) => fetchImpl(url, { ...init, signal }),
  });
}

/**
 * One `/v1/extractions` list field of verbatim passages, reconciled to valid `[start, end)` offsets into `text`.
 * `max` caps the passages returned (Liquid allows 1..64 and defaults to 16); `0`/omitted sends no `max`.
 */
export async function extractExcerpts(client: DecisionClient, text: string, instructions: string, signal: AbortSignal, max = 0) {
  const { answers } = await client.extract(text, { excerpts: listField({ items: "text", instructions, ...(max ? { max } : {}) }) }, { signal });
  const { spans, value } = answers.excerpts;
  return { spans: reconcileSpans(text, spans, value), returned: Math.max(spans?.length ?? 0, value?.length ?? 0) };
}
