const replacement = "[redacted]";
const secretName = "(?:api[-_]?key|access[-_]?code|private[-_]?key|secret|token|password|passwd|credential|authorization|cookie)";
const assignment = new RegExp(
  String.raw`(?<![\w-])(["']?[\w-]*${secretName}["']?\s*[:=]\s*)(?:"(?:[^"\\]|\\[\s\S])*"|'(?:[^'\\]|\\[\s\S])*'|[^\s,;&}]+)`,
  "giu",
);

export function credentialValue(headers: Record<string, string>): string | undefined {
  return headers["x-api-key"] ?? headers.authorization?.replace(/^Bearer /i, "");
}

export function redactText(text: string, credential?: string): string {
  if (credential) text = text.replaceAll(credential, replacement);
  return text
    .replace(/-----BEGIN [^-\r\n]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-\r\n]*PRIVATE KEY-----|$)/gu, replacement)
    .replace(/\b(?:(?:bearer|basic)\s+[\w.~+/=-]+|(?:sk-|xox[a-z]-|loggie_sk_|gh[pousr]_|github_pat_)[\w-]+)/giu, replacement)
    .replace(assignment, "$1[redacted]")
    .replace(/(https?:\/\/)[^/\s@]+@/giu, "$1[redacted]@");
}

const privateField = new RegExp(secretName, "iu");
const payloadField = /^(?:body|rawBody|requestBody|prompt|userPrompt|content|headers|env|data|stdin)$/iu;

/** Redact nested values and user-controlled keys before they cross the local boundary. */
export function redactMetadata(value: unknown, credential?: string): unknown {
  const seen = new WeakSet<object>();
  function visit(input: unknown): unknown {
    if (typeof input === "string") return redactText(input, credential);
    if (input === null || typeof input === "boolean" || typeof input === "number") return input;
    if (typeof input !== "object") return undefined;
    if (seen.has(input)) return "[unavailable]";
    seen.add(input);
    try {
      if (Array.isArray(input)) return input.map(visit);
      return Object.fromEntries(Object.entries(input).map(([key, val]) => [
        redactText(key, credential),
        privateField.test(key) || payloadField.test(key) ? replacement : visit(val),
      ]));
    } finally {
      seen.delete(input);
    }
  }
  return visit(value);
}
