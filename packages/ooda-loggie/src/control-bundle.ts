import { createPublicKey, verify } from "node:crypto";
import { constants } from "node:fs";
import { open, unlink } from "node:fs/promises";
import { resolve } from "node:path";
import type { LoggieClient } from "./auth.ts";
import type { LoggieConfig } from "./config.ts";
import { atomicWrite, canonicalJson, isMissing, record, sha256, string } from "./state.ts";

type BundleConfig = LoggieConfig["controlBundle"];
type Bundle = { payload: Record<string, unknown>; version: number; digest: string; workspaceId: string; profileId: string };
type Reload = () => Promise<{ ok: boolean } | undefined>;
const cacheWrites = new Map<string, Promise<boolean>>();

export class ControlBundleRollbackError extends Error {
  constructor(cause: unknown) { super("Loggie control bundle cache rollback failed", { cause }); }
}

function strings(value: unknown): boolean {
  return Array.isArray(value) && value.every((item: unknown) => typeof item === "string");
}

function onlyKeys(value: Record<string, unknown>, keys: string[]): boolean {
  return Object.keys(value).every(key => keys.includes(key));
}

function optionalList(value: unknown): boolean {
  return value === undefined || strings(value);
}

function entries(value: unknown, valid: (entry: Record<string, unknown>) => boolean): boolean {
  const map = record(value);
  return map !== undefined && Object.entries(map).every(([id, entry]) => {
    const object = record(entry);
    return /^[A-Za-z0-9_.-]+$/.test(id) && id !== "__proto__" && object !== undefined && valid(object);
  });
}

function identityShape(value: unknown): boolean {
  const ids = record(value);
  return ids !== undefined && ids.version === 1 && onlyKeys(ids, ["version", "people", "groups"]) &&
    (ids.people === undefined || entries(ids.people, person =>
      onlyKeys(person, ["name", "handles", "groups"]) && (person.name === undefined || string(person.name) !== undefined) &&
      optionalList(person.handles) && optionalList(person.groups))) &&
    (ids.groups === undefined || entries(ids.groups, group => onlyKeys(group, ["handles"]) && optionalList(group.handles)));
}

function ruleList(value: unknown, ceiling: boolean): boolean {
  return Array.isArray(value) && value.every((entry: unknown) => {
    const rule = record(entry);
    return rule !== undefined && string(rule.policy) !== undefined && (ceiling
      ? onlyKeys(rule, ["where", "policy"]) && strings(rule.where)
      : onlyKeys(rule, ["who", "where", "policy"]) && optionalList(rule.who) && optionalList(rule.where));
  });
}

function validate(value: unknown, config: BundleConfig, expectedProfileId: string | undefined): Bundle {
  const payload = record(value);
  const invalid = () => new Error("Invalid Loggie control bundle");
  if (!payload) throw invalid();
  const { signature, ...unsigned } = payload;
  const { digest, ...document } = unsigned;
  const { schemaVersion, bundleVersion, issuedAt, identities, toolPolicies, toolAccess, surfaceCeilings } = document;
  const workspaceId = string(document.workspaceId);
  const profileId = string(document.profileId);
  const permissions = record(document.permissions);
  if (!onlyKeys(document, ["schemaVersion", "bundleVersion", "issuedAt", "workspaceId", "profileId", "identities",
    "permissions", "toolPolicies", "toolAccess", "surfaceCeilings"]) ||
      schemaVersion !== 1 || typeof bundleVersion !== "number" || !Number.isSafeInteger(bundleVersion) || bundleVersion < 1 ||
      !workspaceId || !profileId || (expectedProfileId && expectedProfileId !== profileId) ||
      typeof issuedAt !== "string" || !Number.isFinite(Date.parse(issuedAt)) ||
      (identities !== undefined && !identityShape(identities)) ||
      (document.permissions !== undefined && (!permissions || !onlyKeys(permissions, ["admin", "deny"]) ||
        !optionalList(permissions.admin) || !optionalList(permissions.deny))) ||
      (toolPolicies !== undefined && !entries(toolPolicies, policy =>
        onlyKeys(policy, ["allow", "deny", "guard", "allowUnenforcedRunners"]) &&
        strings(policy.allow) && optionalList(policy.guard) && optionalList(policy.deny) &&
        (policy.allowUnenforcedRunners === undefined || typeof policy.allowUnenforcedRunners === "boolean"))) ||
      (toolAccess !== undefined && !ruleList(toolAccess, false)) ||
      (surfaceCeilings !== undefined && !ruleList(surfaceCeilings, true)) ||
      (signature !== undefined && (typeof signature !== "string" || !/^ed25519:[A-Za-z0-9+/]{86}==$/.test(signature)))) throw invalid();

  // Digest: canonical JSON excluding digest and signature. Signature: canonical JSON including any digest, excluding only signature.
  const fingerprint = `sha256:${sha256(canonicalJson(document))}`;
  if (digest !== undefined && digest !== fingerprint) throw invalid();
  if (config.publicKeyPem || config.requireSignature) {
    const pem = config.publicKeyPem;
    if (!pem?.trimStart().startsWith("-----BEGIN PUBLIC KEY-----")) throw new Error("Invalid Loggie control bundle public key");
    if (signature === undefined && config.requireSignature) throw new Error("Loggie control bundle signature required");
    let valid: boolean;
    try {
      const key = createPublicKey({ key: pem, format: "pem", type: "spki" });
      const encoded = typeof signature === "string" ? signature.slice("ed25519:".length) : undefined;
      const sig = encoded && Buffer.from(encoded, "base64");
      valid = key.asymmetricKeyType === "ed25519" && (!sig ||
        (sig.toString("base64") === encoded && verify(null, Buffer.from(canonicalJson(unsigned)), key, sig)));
    } catch { valid = false; }
    if (!valid) throw new Error("Invalid Loggie control bundle signature");
  }
  return { payload, version: bundleVersion, digest: fingerprint, workspaceId, profileId };
}

async function readCurrent(file: string, config: BundleConfig) {
  let handle;
  try { handle = await open(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK); }
  catch (error) {
    if (isMissing(error)) return;
    throw new Error("Cannot read Loggie control bundle cache");
  }
  try {
    const stat = await handle.stat();
    if (!stat.isFile()) throw new Error("Invalid Loggie control bundle cache file");
    const bytes = await handle.readFile();
    let bundle: Bundle | undefined;
    try { bundle = validate(JSON.parse(bytes.toString("utf8")), config, undefined); }
    catch { /* Never establish an ETag or rollback baseline from unverified contents. */ }
    return { bytes, bundle, privateMode: (stat.mode & 0o777) === 0o600 };
  } finally {
    await handle.close();
  }
}

export class ControlBundle {
  private readonly config: BundleConfig;
  private readonly client: LoggieClient;
  private validator?: { etag: string; digest: string };

  constructor(config: BundleConfig, client: LoggieClient) {
    this.config = config;
    this.client = client;
  }

  async sync(signal: AbortSignal, reload?: Reload): Promise<boolean> {
    // A host reload can replace the runtime while the previous instance is
    // still deciding whether to commit or restore this cache.
    const file = resolve(this.config.cacheFile);
    const previous = cacheWrites.get(file);
    const operation = (previous ?? Promise.resolve()).catch(() => {}).then(() => this.apply(signal, reload));
    cacheWrites.set(file, operation);
    try {
      return await operation;
    } finally {
      if (cacheWrites.get(file) === operation) cacheWrites.delete(file);
    }
  }

  private async apply(signal: AbortSignal, reload?: Reload): Promise<boolean> {
    signal.throwIfAborted();
    const { config, client } = this;
    const snapshot = await readCurrent(config.cacheFile, config);
    const current = snapshot?.bundle;
    const etag = current && snapshot?.privateMode && this.validator?.digest === current.digest ? this.validator.etag : undefined;
    const response = await client.request("/api/agent/control-bundle",
      { signal, headers: etag ? { "if-none-match": etag } : {} }, config.timeoutMs);
    if (response.status === 304 && etag) return false;
    if (!response.ok) {
      await response.body?.cancel();
      throw new Error(`Loggie control bundle request failed (HTTP ${response.status})`);
    }
    const next = validate(await client.json(response), config, client.profileId);
    if (current) {
      if (current.workspaceId !== next.workspaceId || current.profileId !== next.profileId) {
        throw new Error("Loggie control bundle tenant does not match existing cache; use a separate cache file");
      }
      if (next.version < current.version || (next.version === current.version && next.digest !== current.digest)) {
        throw new Error("Loggie control bundle would roll back or replace a cached revision");
      }
    }
    signal.throwIfAborted();
    const changed = !current || current.digest !== next.digest;
    if (changed || !snapshot?.privateMode) {
      try {
        await atomicWrite(config.cacheFile, `${JSON.stringify(next.payload)}\n`);
        if (changed) {
          signal.throwIfAborted();
          if ((await reload?.())?.ok === false) throw new Error("OODA rejected the Loggie control bundle");
        }
      } catch (error) {
        try {
          if (snapshot) await atomicWrite(config.cacheFile, snapshot.bytes);
          else await unlink(config.cacheFile).catch((cause: unknown) => { if (!isMissing(cause)) throw cause; });
        } catch (cause) {
          throw new ControlBundleRollbackError(cause);
        }
        throw error;
      }
    }
    // Only an accepted candidate becomes the rollback floor and ETag baseline.
    const nextEtag = response.headers.get("etag");
    this.validator = nextEtag ? { etag: nextEtag, digest: next.digest } : undefined;
    return changed;
  }
}
