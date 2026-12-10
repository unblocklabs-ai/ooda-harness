import { homedir } from "node:os";
import { join } from "node:path";
import { MAX_TIMER_MS, type ContextStrategy, type TurnLane } from "@unblocklabs/ooda-sdk";
import { record, string } from "./state.ts";

export const TURN_LANES: readonly TurnLane[] = ["user", "cron", "heartbeat", "subagent", "api", "cli"];

export function parseConfig(raw: Record<string, unknown>, home = homedir()) {
  const invalid = (key: string) => new Error(`Invalid Loggie configuration: ${key}`);
  const field = (obj: Record<string, unknown>, key: string, fallback: unknown) => obj[key] === undefined ? fallback : obj[key];
  const section = (key: string) => {
    if (raw[key] === undefined) return {};
    const value = record(raw[key]);
    if (!value) throw invalid(key);
    return value;
  };
  const text = (obj: Record<string, unknown>, key: string) => {
    const value = string(obj[key]);
    if (obj[key] !== undefined && !value) throw invalid(key);
    return value;
  };
  const path = (obj: Record<string, unknown>, key: string, fallback?: string) => {
    const value = text(obj, key) ?? fallback;
    return value?.startsWith("~/") ? join(home, value.slice(2)) : value;
  };
  const number = (obj: Record<string, unknown>, key: string, fallback: number, min: number, max = Number.MAX_SAFE_INTEGER) => {
    const value = field(obj, key, fallback);
    if (typeof value !== "number" || !Number.isSafeInteger(value) || value < min || value > max) throw invalid(key);
    return value;
  };
  const ms = (obj: Record<string, unknown>, key: string, fallback: number, min = 1) =>
    number(obj, key, fallback, min, MAX_TIMER_MS);
  const bool = (obj: Record<string, unknown>, key: string, fallback: boolean) => {
    const value = field(obj, key, fallback);
    if (typeof value !== "boolean") throw invalid(key);
    return value;
  };
  const choice = <T extends string>(obj: Record<string, unknown>, key: string, fallback: T, choices: readonly T[]): T => {
    const value = field(obj, key, fallback);
    const selected = choices.find((candidate) => candidate === value);
    if (selected === undefined) throw invalid(key);
    return selected;
  };
  const initialCursor = text(raw, "initialCursor") ?? "latest";
  if (initialCursor !== "latest" && !/^\d+$/.test(initialCursor)) throw new Error("Invalid Loggie initialCursor");
  const meetings = section("meetings");
  const control = section("controlBundle");
  const catalog = section("toolCatalog");
  const action = section("actionLogs");
  const approvals = section("approvals");
  const reconnectMinMs = ms(raw, "reconnectMinMs", 1_000);
  const reconnectMaxMs = ms(raw, "reconnectMaxMs", Math.max(60_000, reconnectMinMs), reconnectMinMs);
  const heartbeatIntervalMs = ms(raw, "heartbeatIntervalMs", 15_000);
  const heartbeatTimeoutMs = ms(raw, "heartbeatTimeoutMs", Math.max(35_000, heartbeatIntervalMs), heartbeatIntervalMs);
  const retryMinMs = ms(action, "retryMinMs", 1_000);
  const timeoutMs = ms(raw, "requestTimeoutMs", 30_000);
  const publicKeyPem = text(control, "publicKeyPem");
  return {
    token: text(raw, "token"),
    credentialEnv: text(raw, "credentialEnv"),
    profile: text(raw, "profile"),
    profileId: text(raw, "profileId"),
    accountId: text(raw, "accountId"),
    baseUrl: text(raw, "baseUrl"),
    allowInsecureHttp: bool(raw, "allowInsecureHttp", false),
    authHeader: choice(raw, "authHeader", "authorization", ["authorization", "x-api-key"]),
    requestTimeoutMs: timeoutMs,
    maxResponseBytes: number(raw, "maxResponseBytes", 16 * 1024 * 1024, 0),
    cursorFile: path(raw, "cursorFile") ?? join(home, ".ooda", "state", "loggie-cursor.json"),
    importOpenClawCursorFile: path(raw, "importOpenClawCursorFile"),
    initialCursor,
    reconnectMinMs, reconnectMaxMs, heartbeatIntervalMs, heartbeatTimeoutMs,
    handshakeTimeoutMs: ms(raw, "handshakeTimeoutMs", timeoutMs),
    // ws coerces this limit to a signed 32-bit integer.
    maxSocketPayloadBytes: Math.min(number(raw, "maxSocketPayloadBytes", 2 * 1024 * 1024, 0), MAX_TIMER_MS),
    maxPendingMessages: number(raw, "maxPendingMessages", 256, 0),
    meetings: {
      enabled: bool(meetings, "enabled", true),
      senderVerified: bool(meetings, "senderVerified", false),
      lane: choice<TurnLane>(meetings, "lane", "user", TURN_LANES),
      contextStrategy: choice<ContextStrategy>(meetings, "contextStrategy", "situated", ["situated", "append"]),
      timeoutMs: ms(meetings, "timeoutMs", timeoutMs),
      maxDetailBytes: number(meetings, "maxDetailBytes", number(raw, "maxDetailBytes", 16 * 1024 * 1024, 0), 0),
      transcriptSpillChars: number(meetings, "transcriptSpillChars", 12_000, 0),
      transcriptSpillDir: path(meetings, "transcriptSpillDir"),
    },
    controlBundle: {
      enabled: bool(control, "enabled", false),
      cacheFile: path(control, "cacheFile") ?? join(home, ".ooda", "loggie-control-bundle.json"),
      pollIntervalMs: ms(control, "pollIntervalMs", 300_000, 0),
      timeoutMs: ms(control, "timeoutMs", timeoutMs),
      publicKeyPem,
      requireSignature: bool(control, "requireSignature", publicKeyPem !== undefined),
    },
    toolCatalog: {
      enabled: bool(catalog, "enabled", false),
      timeoutMs: ms(catalog, "timeoutMs", timeoutMs),
    },
    actionLogs: {
      enabled: bool(action, "enabled", false),
      verbosity: choice(action, "verbosity", "all", ["all", "guarded_and_external", "blocked_only"]),
      queueFile: path(action, "queueFile") ?? join(home, ".ooda", "state", "loggie-action-logs.jsonl"),
      batchSize: number(action, "batchSize", 100, 1),
      concurrency: number(action, "concurrency", 1, 1),
      flushIntervalMs: ms(action, "flushIntervalMs", 5_000),
      maxQueueEntries: number(action, "maxQueueEntries", 10_000, 0),
      retryMinMs,
      retryMaxMs: ms(action, "retryMaxMs", Math.max(60_000, retryMinMs), retryMinMs),
      timeoutMs: ms(action, "timeoutMs", timeoutMs),
    },
    approvals: {
      enabled: bool(approvals, "enabled", false),
      pollIntervalMs: ms(approvals, "pollIntervalMs", 2_000, 0),
      timeoutMs: ms(approvals, "timeoutMs", 300_000, 0),
      requestTimeoutMs: ms(approvals, "requestTimeoutMs", timeoutMs),
      maxConcurrent: number(approvals, "maxConcurrent", 0, 0),
      maxPreviewBytes: number(approvals, "maxPreviewBytes", 16 * 1024, 0),
    },
  };
}

export type LoggieConfig = ReturnType<typeof parseConfig>;
export type ApprovalsConfig = LoggieConfig["approvals"];
export type ActionLogsConfig = LoggieConfig["actionLogs"];
