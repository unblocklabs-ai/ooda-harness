import { createDecisionClient, type DecisionModelConfig } from "@unblocklabs/decisions";
import { redactSecretText } from "@unblocklabs/ooda-sdk";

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
