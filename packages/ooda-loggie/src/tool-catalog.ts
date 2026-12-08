import type { OodaHostContext } from "@unblocklabs/ooda-sdk";
import { cancelBody, type LoggieClient } from "./auth.ts";
import { credentialValue, redactText } from "./redact.ts";
import { canonicalJson, record, sha256, string } from "./state.ts";

export class ToolCatalog {
  private readonly client: LoggieClient;
  private readonly host: OodaHostContext & { listToolCatalog?: () => unknown };
  private readonly timeoutMs?: number;
  private lastDigest?: string;

  constructor(client: LoggieClient, host: OodaHostContext, timeoutMs?: number) {
    this.client = client;
    this.host = host;
    this.timeoutMs = timeoutMs;
  }

  async sync(signal: AbortSignal): Promise<void> {
    if (typeof this.host.listToolCatalog !== "function") return;
    const catalog = await this.host.listToolCatalog();
    if (!Array.isArray(catalog)) return;
    const credential = credentialValue(this.client.headers);
    const tools = catalog.map((value: unknown) => {
      const entry = record(value);
      const name = string(entry?.name);
      if (!name) throw new Error("Invalid OODA tool catalog entry");
      const provenance = string(entry?.provenance);
      const description = entry?.description;
      if (!provenance || typeof description !== "string") throw new Error("Incomplete OODA tool catalog entry");
      return { name, provenance: redactText(provenance, credential), description: redactText(description, credential) };
    }).sort((left, right) => left.name < right.name ? -1 : left.name > right.name ? 1 : 0);
    const digest = `sha256:${sha256(canonicalJson(tools))}`;
    if (digest === this.lastDigest) return;
    const response = await this.client.request("/api/agent/tool-catalog", {
      method: "PUT", signal, headers: { "content-type": "application/json", "idempotency-key": digest },
      body: JSON.stringify({ digest, tools }),
    }, this.timeoutMs);
    await cancelBody(response);
    if (!response.ok) throw new Error(`Loggie tool catalog request failed (HTTP ${response.status})`);
    this.lastDigest = digest;
  }
}
