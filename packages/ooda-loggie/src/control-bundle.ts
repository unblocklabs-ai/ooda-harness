import { constants } from "node:fs";
import { unlink } from "node:fs/promises";
import {
  controlBundlePayloads, isControlBundle, parseControlBundlePublicKey, verifyControlBundleSignature,
  type ControlBundleDocument,
} from "@unblocklabs/ooda-sdk/control-bundle";
import { cancelBody, requireOk, type LoggieClient } from "./auth.ts";
import type { LoggieConfig } from "./config.ts";
import { atomicWrite, isMissing, NonRegularFileError, openRegularFile, record, serializeByPath, string } from "./state.ts";

type BundleConfig = LoggieConfig["controlBundle"];
type Bundle = { payload: Record<string, unknown>; version: number; digest: string; workspaceId: string; profileId: string };
type Reload = () => Promise<{ ok: boolean } | undefined>;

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

function safeId(id: string): boolean {
  return /^[A-Za-z0-9_.-]+$/.test(id) && id !== "__proto__";
}

function entries(value: unknown, valid: (entry: Record<string, unknown>) => boolean): boolean {
  const map = record(value);
  return map !== undefined && Object.entries(map).every(([id, entry]) => {
    const object = record(entry);
    return safeId(id) && object !== undefined && valid(object);
  });
}

function identityShape(identities: NonNullable<ControlBundleDocument["identities"]>): boolean {
  return (identities.people === undefined || entries(identities.people, person =>
      onlyKeys(person, ["name", "handles", "groups"]) && (person.name === undefined || string(person.name) !== undefined) &&
      optionalList(person.handles) && optionalList(person.groups))) &&
    (identities.groups === undefined || entries(identities.groups, group => onlyKeys(group, ["handles"]) && optionalList(group.handles)));
}

function validate(value: unknown, config: BundleConfig, expectedProfileId: string | undefined): Bundle {
  const invalid = () => new Error("Invalid Loggie control bundle");
  if (!isControlBundle(value)) throw invalid();
  const workspaceId = string(value.workspaceId);
  const profileId = string(value.profileId);
  if (!workspaceId || !profileId || (expectedProfileId && expectedProfileId !== profileId) ||
      (value.identities !== undefined && !identityShape(value.identities)) ||
      (value.toolPolicies !== undefined && !Object.keys(value.toolPolicies).every(safeId)) ||
      (value.toolAccess !== undefined && !value.toolAccess.every(rule => string(rule.policy) !== undefined)) ||
      (value.surfaceCeilings !== undefined && !value.surfaceCeilings.every(rule => string(rule.policy) !== undefined))) {
    throw invalid();
  }

  const payloads = controlBundlePayloads(value);
  if (!payloads.digestMatches) throw invalid();
  if (config.publicKeyPem || config.requireSignature) {
    const pem = config.publicKeyPem;
    let publicKey;
    try {
      if (!pem) throw new Error();
      publicKey = parseControlBundlePublicKey(pem);
    } catch {
      throw new Error("Invalid Loggie control bundle public key");
    }
    if (value.signature === undefined) {
      if (config.requireSignature) throw new Error("Loggie control bundle signature required");
    } else if (!verifyControlBundleSignature(payloads.signedPayload, value.signature, publicKey)) {
      throw new Error("Invalid Loggie control bundle signature");
    }
  }
  return {
    payload: value as unknown as Record<string, unknown>,
    version: value.bundleVersion,
    digest: `sha256:${payloads.fingerprint}`,
    workspaceId,
    profileId,
  };
}

async function readCurrent(file: string, config: BundleConfig) {
  try {
    return await openRegularFile(file, constants.O_RDONLY, async (handle, stat) => {
      const bytes = await handle.readFile();
      let bundle: Bundle | undefined;
      try { bundle = validate(JSON.parse(bytes.toString("utf8")), config, undefined); }
      catch { /* Never establish an ETag or rollback baseline from unverified contents. */ }
      return { bytes, bundle, privateMode: (stat.mode & 0o777) === 0o600 };
    }, "Invalid Loggie control bundle cache file");
  } catch (error) {
    if (isMissing(error)) return;
    if (error instanceof NonRegularFileError) throw error;
    throw new Error("Cannot read Loggie control bundle cache");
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

  sync(signal: AbortSignal, reload?: Reload): Promise<boolean> {
    // A host reload can replace the runtime while the previous instance is
    // still deciding whether to commit or restore this cache.
    return serializeByPath(this.config.cacheFile, () => this.apply(signal, reload));
  }

  private async apply(signal: AbortSignal, reload?: Reload): Promise<boolean> {
    signal.throwIfAborted();
    const { config, client } = this;
    const snapshot = await readCurrent(config.cacheFile, config);
    const current = snapshot?.bundle;
    const etag = current && snapshot?.privateMode && this.validator?.digest === current.digest ? this.validator.etag : undefined;
    const response = await client.request("/api/agent/control-bundle",
      { signal, headers: etag ? { "if-none-match": etag } : {} }, config.timeoutMs);
    if (response.status === 304 && etag) {
      await cancelBody(response);
      return false;
    }
    await requireOk(response, (status) => new Error(`Loggie control bundle request failed (HTTP ${status})`));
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
