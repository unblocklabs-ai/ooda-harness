import { createHash } from "node:crypto";
import type { CustomProviderConfig } from "../types.ts";

/** Bind the upload to the admitted route and tenant. Only the digest reaches durable storage. */
export function videoDestination(provider: CustomProviderConfig | undefined, name: string, model: string, wire?: Headers): string | undefined {
  if (provider?.videoRead !== "server") return;
  // SDK defaults can route a request even without explicit project headers. Any gateway header can also select a tenant.
  const headers = new Headers(provider.headers);
  // Headers normalizes names and iteration order. On the wire use the resolved values, including Pi overrides.
  const keys = new Set([...headers.keys(), "openai-project", "openai-organization"]);
  if (!headers.has("openai-project") && process.env.OPENAI_PROJECT_ID) headers.set("openai-project", process.env.OPENAI_PROJECT_ID);
  if (!headers.has("openai-organization") && process.env.OPENAI_ORG_ID) headers.set("openai-organization", process.env.OPENAI_ORG_ID);
  const routing = [...keys].sort().map((key) => [key, (wire ?? headers).get(key)]);
  return createHash("sha256").update(JSON.stringify([name, model, provider.baseUrl, routing])).digest("hex");
}
