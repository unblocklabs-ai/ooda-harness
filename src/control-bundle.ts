import { createHash, createPublicKey, verify, type KeyObject } from "node:crypto";
import path from "node:path";
import { Type } from "typebox";
import { Check } from "typebox/value";
import { readAuthorityFile, readAuthorityJson } from "./authority-file.ts";
import { controlPolicySchemas, expandHome } from "./config.ts";
import { loadIdentities } from "./identities.ts";
import { validateToolPolicyConfig } from "./tool-policy.ts";
import type { OodaConfig } from "./types.ts";

const text = Type.String({ minLength: 1 });
const strings = Type.Array(Type.String());

const schema = Type.Object({
  schemaVersion: Type.Literal(1), bundleVersion: Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER }),
  workspaceId: text, profileId: text, issuedAt: text,
  signature: Type.Optional(Type.String({ pattern: "^ed25519:[A-Za-z0-9+/]{86}==$" })),
  digest: Type.Optional(Type.String({ pattern: "^sha256:[a-f0-9]{64}$" })),
  identities: Type.Optional(Type.Object({ version: Type.Literal(1), people: Type.Optional(Type.Record(Type.String(), Type.Unknown())),
    groups: Type.Optional(Type.Record(Type.String(), Type.Unknown())) }, { additionalProperties: false })),
  permissions: Type.Optional(Type.Object({ admin: Type.Optional(strings), deny: Type.Optional(strings) }, { additionalProperties: false })),
  ...controlPolicySchemas,
}, { additionalProperties: false });

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value !== null && typeof value === "object") {
    const entries = Object.entries(value).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0);
    return `{${entries.map(([key, item]) => `${JSON.stringify(key)}:${canonicalJson(item)}`).join(",")}}`;
  }
  if (typeof value === "number" && !Number.isFinite(value)) throw new Error("Control bundle contains a non-finite number");
  return JSON.stringify(value);
}

function parsePublicKey(key: string): KeyObject {
  const publicKey = createPublicKey({ key, format: "pem", type: "spki" });
  if (publicKey.asymmetricKeyType !== "ed25519" || !key.trimStart().startsWith("-----BEGIN PUBLIC KEY-----")) {
    throw new Error("Control bundle public key must be an Ed25519 SPKI PEM");
  }
  return publicKey;
}

function verifySignature(payload: string, signature: string | undefined, publicKey: KeyObject | undefined, required: boolean) {
  if (publicKey === undefined) return;
  if (!signature) {
    if (required) throw new Error("Control bundle signature is required");
    return;
  }
  const encoded = signature.slice("ed25519:".length);
  const bytes = Buffer.from(encoded, "base64");
  if (bytes.toString("base64") !== encoded || !verify(null, Buffer.from(payload), publicKey, bytes)) {
    throw new Error("Invalid control bundle signature");
  }
}

/** Resolve the complete authority candidate before publishing it to any runtime consumer. */
export function loadAuthoritySnapshot(local: OodaConfig, configPath?: string, bundlePreviouslyLoaded = false) {
  const options = local.controlBundle;
  const warnings: string[] = [];
  const resolvePath = (file: string) => path.resolve(configPath ? path.dirname(configPath) : process.cwd(), expandHome(file));
  const file = options && resolvePath(options.file);
  if (options?.requireSignature && !options.publicKeyPem) throw new Error("controlBundle.requireSignature needs publicKeyPem");
  const raw = file === undefined ? undefined : readAuthorityJson(file, "control bundle", warnings, {
    optional: !options?.required && !bundlePreviouslyLoaded, noFollow: true,
  });
  const key = options?.publicKeyPem;
  const keyPem = key === undefined || key.trimStart().startsWith("-----BEGIN ") ? key
    : readAuthorityFile(resolvePath(key), "control bundle public key", warnings, { optional: false, noFollow: true });
  const publicKey = keyPem === undefined ? undefined : parsePublicKey(keyPem);
  let config = local;
  let identitiesLayer: { file: string; data: unknown } | undefined;
  let version: number | null = null;
  let fingerprint: string | null = null;
  if (file !== undefined && raw !== undefined) {
    if (!Check(schema, raw) || !raw.workspaceId.trim() || !raw.profileId.trim() || !Number.isFinite(Date.parse(raw.issuedAt))) {
      throw new Error(`Invalid control bundle schema: ${file}`);
    }
    const { signature, ...unsigned } = raw;
    const { digest, ...bundle } = unsigned;
    for (const pin of ["workspaceId", "profileId"] as const) {
      if (options?.[pin] !== undefined && bundle[pin] !== options[pin]) throw new Error(`Control bundle ${pin} mismatch`);
    }
    const payload = canonicalJson(bundle);
    fingerprint = createHash("sha256").update(payload).digest("hex");
    if (digest !== undefined && digest !== `sha256:${fingerprint}`) throw new Error("Invalid control bundle digest");
    verifySignature(digest === undefined ? payload : canonicalJson(unsigned), signature, publicKey, options?.requireSignature !== false);
    if (bundle.identities) identitiesLayer = { file, data: bundle.identities };
    config = {
      ...local,
      ...(identitiesLayer && { identities: local.identities ?? {} }),
      ...(bundle.permissions && { permissions: { ...local.permissions, ...bundle.permissions } }),
      toolPolicies: bundle.toolPolicies ?? local.toolPolicies,
      toolAccess: bundle.toolAccess ?? local.toolAccess,
      surfaceCeilings: bundle.surfaceCeilings ?? local.surfaceCeilings,
    };
    version = bundle.bundleVersion;
  }
  validateToolPolicyConfig(config);
  const identities = loadIdentities(config, configPath, identitiesLayer);
  identities.warnings.push(...warnings);
  return { config, identities, bundle: { file, version, fingerprint } };
}
