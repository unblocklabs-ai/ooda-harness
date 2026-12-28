import { loadCliConfig as loadConfig } from "../authored.ts";
import { cliChoice, count, parseArgs, printJson, requireDaemon, str, usage, type CommandContext } from "../context.ts";
import { socketPath, type DaemonStatus } from "../host.ts";
import type { HealthIncidentRecord, PendingDeliveryRecord } from "../../store/resilience.ts";

const time = (ms: number | null) => ms === null ? "-" : new Date(ms).toISOString().replace(/\.\d{3}Z$/, "Z");

/** `ooda health incidents [--open]` | `ooda health close <scopeKey> [--reason <text>]` */
export async function health([sub, ...args]: string[], { configPath, json }: CommandContext): Promise<void> {
  if (!sub) {
    const socket = socketPath(loadConfig(configPath).config);
    const { unknownDeliveries = 0, failedDeliveries = 0, mediumStates = [] } =
      await requireDaemon<DaemonStatus>(socket, "/status", undefined, "Health");
    if (json) return printJson({ unknownDeliveries, failedDeliveries, mediumStates });
    console.log(`Deliveries  ${unknownDeliveries} unknown  ${failedDeliveries} failed`);
    for (const { id, state, lastError } of mediumStates) console.log(`${id}  ${state}${lastError ? `  ${lastError}` : ""}`);
    return;
  }
  if (sub !== "incidents" && sub !== "close") throw usage("Usage: ooda health incidents [--open] | close <scopeKey> [--reason <text>]");
  const { values, positionals } = parseArgs({ args, allowPositionals: true, options: {
    ...(sub === "incidents" && { open: { type: "boolean" } }), ...(sub === "close" && { reason: { type: "string" } }),
  } as const });
  const socket = socketPath(loadConfig(configPath).config);
  if (sub === "incidents") {
    if (positionals.length) throw usage("Usage: ooda health incidents [--open]");
    const result = await requireDaemon<{ incidents: HealthIncidentRecord[] }>(socket,
      `/v1/health/incidents${values.open ? "?openOnly=1" : ""}`, undefined, "Health incidents");
    if (json) return printJson(result);
    if (!result.incidents.length) return console.log("No health incidents.");
    for (const i of result.incidents) {
      console.log(`${i.scopeKey}  #${i.episode}  ${i.state.padEnd(9)} ${i.component}  failures ${i.failures}  since ${time(i.firstFailureAt)}`
        + `${i.reason ? `  ${i.reason}` : ""}`);
    }
    return;
  }
  const [scopeKey] = positionals;
  if (positionals.length !== 1 || !scopeKey.trim()) throw usage("Usage: ooda health close <scopeKey> [--reason <text>]");
  const reason = str(values.reason)?.trim();
  const result = await requireDaemon<{ ok: true; closed: HealthIncidentRecord }>(socket, "/v1/health/incidents/close",
    { scopeKey, ...(reason && { reason }) }, "Health close");
  if (json) return printJson(result);
  console.log(`Closed ${result.closed.scopeKey} incident #${result.closed.episode}`);
}

const resolutions = ["delivered", "cancelled"] as const;

/** `ooda deliveries list [--state <s>] [--limit <N>]` | `ooda deliveries resolve <operationId> --resolution delivered|cancelled` */
export async function deliveries([sub, ...args]: string[], { configPath, json }: CommandContext): Promise<void> {
  const resolveUsage = "Usage: ooda deliveries resolve <operationId> --resolution delivered|cancelled [--note <text>]";
  if (sub !== "list" && sub !== "resolve") throw usage(`Usage: ooda deliveries list [--state <state>] [--limit <N>] | ${resolveUsage.slice(7)}`);
  const { values, positionals } = parseArgs({ args, allowPositionals: true, options: {
    ...(sub === "list" && { state: { type: "string", multiple: true }, limit: { type: "string" } }),
    ...(sub === "resolve" && { resolution: { type: "string" }, note: { type: "string" } }),
  } as const });
  const socket = socketPath(loadConfig(configPath).config);
  if (sub === "list") {
    if (positionals.length) throw usage("Usage: ooda deliveries list [--state <state>] [--limit <N>]");
    const states = Array.isArray(values.state) ? values.state.map(String) : [];
    const query = new URLSearchParams([...states.map((state) => ["state", state]), ["limit", String(count(str(values.limit), 0))]]);
    const result = await requireDaemon<{ deliveries: PendingDeliveryRecord[] }>(socket, `/v1/deliveries?${query}`, undefined, "Deliveries list");
    if (json) return printJson(result);
    if (!result.deliveries.length) return console.log("No deliveries.");
    for (const d of result.deliveries) {
      console.log(`${d.operationId}  ${d.state.padEnd(9)} ${d.medium} ${d.target.channelId}  attempts ${d.attempts}  updated ${time(d.updatedAt)}`
        + `${d.lastError ? `  ${d.lastError}` : ""}`);
    }
    return;
  }
  const [operationId] = positionals;
  const resolution = cliChoice("resolution", str(values.resolution), resolutions);
  if (positionals.length !== 1 || !operationId.trim() || !resolution) throw usage(resolveUsage);
  const note = str(values.note);
  const result = await requireDaemon<{ ok: true; delivery: PendingDeliveryRecord }>(socket, "/v1/deliveries/resolve",
    { operationId, resolution, ...(note !== undefined && { note }) }, "Deliveries resolve");
  if (json) return printJson(result);
  console.log(`Resolved ${result.delivery.operationId} as ${result.delivery.state}`);
}
