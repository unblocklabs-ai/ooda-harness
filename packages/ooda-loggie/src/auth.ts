import { constants } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import type { LoggieConfig } from "./config.ts";
import { isMissing, openRegularFile, record, sha256, string } from "./state.ts";

interface SavedProfile { name: string; apiKey: string; serverUrl?: string }
type AuthOptions = Pick<LoggieConfig, "token" | "credentialEnv" | "profile" | "profileId" | "accountId" | "baseUrl" |
  "allowInsecureHttp" | "authHeader" | "requestTimeoutMs" | "maxResponseBytes">;

async function savedProfile(file: string, selected?: string): Promise<SavedProfile | undefined> {
  let raw: unknown;
  try {
    raw = await openRegularFile(file, constants.O_RDONLY, async (handle, stat) => {
      if (process.platform !== "win32" && (stat.mode & 0o022) !== 0) throw new Error();
      return JSON.parse(await handle.readFile("utf8"));
    });
  } catch (error) {
    if (isMissing(error)) return;
    throw new Error("Cannot read saved Loggie configuration");
  }
  const config = record(raw);
  if (!config) throw new Error("Invalid saved Loggie configuration");
  const profile = (value: Record<string, unknown> | undefined, name: string | undefined): SavedProfile => {
    const apiKey = string(value?.apiKey);
    const serverUrl = string(value?.serverUrl);
    if (!name || !/^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$/.test(name) || !apiKey ||
        (value?.serverUrl !== undefined && !serverUrl)) throw new Error("Invalid saved Loggie configuration");
    return { name, apiKey, serverUrl };
  };
  if (Array.isArray(config.profiles)) {
    const profiles = config.profiles.map((value: unknown) => {
      const item = record(value);
      return profile(item, string(item?.name));
    });
    const active = string(config.activeProfile);
    const names = new Set(profiles.map(({ name }) => name));
    if (!active || !names.has(active) || names.size !== profiles.length) throw new Error("Invalid saved Loggie configuration");
    const match = profiles.find(({ name }) => name === (selected ?? active));
    if (!match) throw new Error("Selected Loggie profile is not saved");
    return match;
  }
  const legacy = profile(config, "default");
  if (selected && selected !== legacy.name) throw new Error("Selected Loggie profile is not saved");
  return legacy;
}

export interface LoggieClient {
  baseUrl: string;
  accountId: string;
  profileId?: string;
  credentialId: string;
  headers: Record<string, string>;
  request(path: string, init?: RequestInit, timeoutMs?: number): Promise<Response>;
  json(response: Response, maxBytes?: number): Promise<unknown>;
}

export class LoggieOriginError extends Error {
  constructor() { super("Loggie rejected an invalid or cross-origin URL"); }
}

export class LoggieRequestError extends Error {
  constructor() { super("Loggie request failed"); }
}

export class LoggieResponseSizeError extends Error {
  constructor() { super("Loggie response exceeds the configured size limit"); }
}

export class LoggieHttpError extends Error {
  readonly status: number;
  constructor(status: number) {
    super(`Loggie request failed (HTTP ${status})`);
    this.status = status;
  }

  get retryable(): boolean { return this.status === 408 || this.status === 429 || this.status >= 500; }
}

export async function cancelBody(response: Response): Promise<void> {
  await response.body?.cancel().catch(() => undefined);
}

export async function requireOk(
  response: Response,
  onError: (status: number) => Error = (status) => new LoggieHttpError(status),
): Promise<Response> {
  if (response.ok) return response;
  await cancelBody(response);
  throw onError(response.status);
}

export async function readResponseText(response: Response, maxBytes: number): Promise<string> {
  if (maxBytes > 0 && Number(response.headers.get("content-length")) > maxBytes) {
    await cancelBody(response);
    throw new LoggieResponseSizeError();
  }
  const reader = response.body?.getReader();
  if (!reader) return "";
  const chunks: Uint8Array[] = [];
  let bytes = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read().catch(() => { throw new LoggieRequestError(); });
      if (done) break;
      bytes += value.byteLength;
      if (maxBytes > 0 && bytes > maxBytes) throw new LoggieResponseSizeError();
      chunks.push(value);
    }
  } finally {
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
  return Buffer.concat(chunks, bytes).toString("utf8");
}

export async function resolveAuth(
  config: AuthOptions,
  { home = homedir(), env = process.env }: { home?: string; env?: NodeJS.ProcessEnv } = {},
): Promise<LoggieClient> {
  const tokenOverride = config.token ?? (config.credentialEnv ? string(env[config.credentialEnv]) : undefined) ??
    string(env.LOGGIE_API_KEY) ?? string(env.LOGGIE_AGENT_TOKEN);
  const urlOverride = config.baseUrl ?? string(env.LOGGIE_BASE_URL) ?? string(env.LOGGIE_SERVER_URL);
  const saved = tokenOverride ? undefined : await savedProfile(join(home, ".loggie", "config.json"), config.profile);
  const token = tokenOverride ?? saved?.apiKey;
  if (!token) throw new Error("Missing Loggie credentials; run loggie init or set LOGGIE_API_KEY");
  if (!/^[\x21-\x7e]+$/.test(token)) throw new Error("Invalid Loggie credential format");

  let base: URL;
  try {
    base = new URL(urlOverride ?? saved?.serverUrl ?? "https://app.loggie.ai");
    if (!["http:", "https:"].includes(base.protocol) || base.username || base.password || base.search || base.hash) throw new Error();
  } catch {
    throw new Error("Invalid Loggie baseUrl");
  }
  const host = base.hostname;
  const loopback = host === "localhost" || host === "localhost." || host === "[::1]" ||
    /^127(?:\.\d{1,3}){3}$/.test(host);
  if (base.protocol === "http:" && !loopback && !config.allowInsecureHttp) {
    throw new Error("Loggie baseUrl requires HTTPS or allowInsecureHttp: true");
  }
  const headers: Record<string, string> = config.authHeader === "x-api-key"
    ? { "x-api-key": token }
    : { authorization: `Bearer ${token}` };
  const credentialId = sha256(token);
  return {
    baseUrl: base.href.replace(/\/+$/, ""),
    accountId: config.accountId ?? config.profile ?? saved?.name ?? "default",
    profileId: config.profileId,
    credentialId,
    headers,
    async request(path, init, timeoutMs = config.requestTimeoutMs) {
      let url: URL;
      try {
        url = new URL(path, base);
        if (url.origin !== base.origin || url.username || url.password || !["http:", "https:"].includes(url.protocol)) throw new Error();
      } catch {
        throw new LoggieOriginError();
      }
      const requestHeaders = new Headers(init?.headers);
      for (const [name, value] of Object.entries(headers)) requestHeaders.set(name, value);
      const timeout = AbortSignal.timeout(timeoutMs);
      const signal = init?.signal ? AbortSignal.any([init.signal, timeout]) : timeout;
      try {
        return await fetch(url, { ...init, headers: requestHeaders, redirect: "manual", signal });
      } catch {
        throw new LoggieRequestError();
      }
    },
    async json(response, maxBytes = 0) {
      const limit = config.maxResponseBytes;
      const effective = limit && maxBytes ? Math.min(limit, maxBytes) : limit || maxBytes;
      return JSON.parse(await readResponseText(response, effective));
    },
  };
}
