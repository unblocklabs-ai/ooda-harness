/**
 * @unblocklabs/ooda-sdk/control-bundle — Node-only validation, digest, and Ed25519 verification shared by
 * every consumer of a signed control bundle. Consumers layer stricter, surface-specific checks on top.
 */
import { createHash, createPublicKey, verify, type KeyObject } from "node:crypto";
import { canonicalJson, isRecord } from "./index.js";

export const CONTROL_BUNDLE_SIGNATURE_PATTERN = /^ed25519:[A-Za-z0-9+/]{86}==$/;
export const CONTROL_BUNDLE_DIGEST_PATTERN = /^sha256:[a-f0-9]{64}$/;

export interface ControlBundleToolPolicy {
  allow: string[];
  deny?: string[];
  guard?: string[];
  allowUnenforcedRunners?: boolean;
}

export interface ControlBundleAccessRule {
  who?: string[];
  where?: string[];
  policy: string;
}

export interface ControlBundleSurfaceCeiling {
  where: string[];
  policy: string;
}

/** The digested document: the bundle without `digest` and `signature`. */
export interface ControlBundleDocument {
  schemaVersion: 1;
  bundleVersion: number;
  workspaceId: string;
  profileId: string;
  issuedAt: string;
  identities?: { version: 1; people?: Record<string, unknown>; groups?: Record<string, unknown> };
  permissions?: { admin?: string[]; deny?: string[] };
  toolPolicies?: Record<string, ControlBundleToolPolicy>;
  toolAccess?: ControlBundleAccessRule[];
  surfaceCeilings?: ControlBundleSurfaceCeiling[];
}

export interface ControlBundle extends ControlBundleDocument {
  digest?: string;
  signature?: string;
}

type Check = (value: unknown) => boolean;
const strings: Check = (value) => Array.isArray(value) && value.every((item) => typeof item === "string");
const nonempty: Check = (value) => typeof value === "string" && value.length > 0;
const optional = (check: Check): Check => (value) => value === undefined || check(value);
const shape = (props: Record<string, Check>): Check => (value) =>
  isRecord(value) && Object.keys(value).every((key) => Object.hasOwn(props, key)) &&
  Object.entries(props).every(([key, check]) => check(value[key]));
const record = (check: Check): Check => (value) => isRecord(value) && Object.values(value).every(check);
const list = (check: Check): Check => (value) => Array.isArray(value) && value.every(check);
const pattern = (regex: RegExp): Check => (value) => typeof value === "string" && regex.test(value);

const bundleShape = shape({
  schemaVersion: (value) => value === 1,
  bundleVersion: (value) => typeof value === "number" && Number.isSafeInteger(value) && value >= 1,
  workspaceId: nonempty, profileId: nonempty, issuedAt: nonempty,
  signature: optional(pattern(CONTROL_BUNDLE_SIGNATURE_PATTERN)),
  digest: optional(pattern(CONTROL_BUNDLE_DIGEST_PATTERN)),
  identities: optional(shape({ version: (value) => value === 1, people: optional(record(() => true)), groups: optional(record(() => true)) })),
  permissions: optional(shape({ admin: optional(strings), deny: optional(strings) })),
  toolPolicies: optional(record(shape({
    allow: strings, deny: optional(strings), guard: optional(strings),
    allowUnenforcedRunners: optional((value) => typeof value === "boolean"),
  }))),
  toolAccess: optional(list(shape({ who: optional(strings), where: optional(strings), policy: nonempty }))),
  surfaceCeilings: optional(list(shape({ where: strings, policy: nonempty }))),
});

/**
 * Closed-schema check of a parsed control bundle, including non-blank workspace/profile IDs and a parseable
 * `issuedAt`. Identity entries are opaque here; their owner validates them.
 */
export function isControlBundle(value: unknown): value is ControlBundle {
  if (!bundleShape(value)) return false;
  const { workspaceId, profileId, issuedAt } = value as ControlBundle;
  return workspaceId.trim() !== "" && profileId.trim() !== "" && Number.isFinite(Date.parse(issuedAt));
}

export interface ControlBundlePayloads<D> {
  signature?: unknown;
  digest?: unknown;
  /** The digested document (no `digest`, no `signature`). */
  document: D;
  /** Hex SHA-256 of the document's canonical JSON. */
  fingerprint: string;
  /** False only when a `digest` is present and does not equal `sha256:<fingerprint>`. */
  digestMatches: boolean;
  /** Canonical JSON covered by the signature: everything except `signature` (including any `digest`). */
  signedPayload: string;
}

function canonical(value: unknown): string {
  try { return canonicalJson(value); }
  catch { throw new Error("Control bundle contains a non-finite number"); }
}

export function controlBundlePayloads<B extends { signature?: unknown; digest?: unknown }>(
  bundle: B,
): ControlBundlePayloads<Omit<B, "digest" | "signature">> {
  const { signature, ...unsigned } = bundle;
  const { digest, ...document } = unsigned;
  const fingerprint = createHash("sha256").update(canonical(document)).digest("hex");
  return {
    signature, digest, document: document as Omit<B, "digest" | "signature">, fingerprint,
    digestMatches: digest === undefined || digest === `sha256:${fingerprint}`,
    signedPayload: canonical(unsigned),
  };
}

/** Parse an Ed25519 SPKI PEM (`-----BEGIN PUBLIC KEY-----`); throws on any other key. */
export function parseControlBundlePublicKey(pem: string): KeyObject {
  const publicKey = createPublicKey({ key: pem, format: "pem", type: "spki" });
  if (publicKey.asymmetricKeyType !== "ed25519" || !pem.trimStart().startsWith("-----BEGIN PUBLIC KEY-----")) {
    throw new Error("Control bundle public key must be an Ed25519 SPKI PEM");
  }
  return publicKey;
}

/** Verify `ed25519:<base64>` over `payload`. The base64 must round-trip exactly (no malleable encodings). */
export function verifyControlBundleSignature(payload: string, signature: string, publicKey: KeyObject): boolean {
  if (!signature.startsWith("ed25519:")) return false;
  const encoded = signature.slice("ed25519:".length);
  const bytes = Buffer.from(encoded, "base64");
  if (bytes.toString("base64") !== encoded) return false;
  try { return verify(null, Buffer.from(payload), publicKey, bytes); }
  catch { return false; }
}
