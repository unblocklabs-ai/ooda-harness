import path from "node:path";
import type { KeyObject } from "node:crypto";
import {
  controlBundlePayloads, isControlBundle, parseControlBundlePublicKey, verifyControlBundleSignature,
} from "@unblocklabs/ooda-sdk/control-bundle";
import { readAuthorityFile, readAuthorityJson } from "./authority-file.ts";
import { expandHome } from "./config.ts";
import { loadIdentities } from "./identities.ts";
import { validateToolPolicyConfig } from "./tool-policy.ts";
import type { OodaConfig } from "./types.ts";

function verifySignature(payload: string, signature: string | undefined, publicKey: KeyObject | undefined, required: boolean) {
  if (publicKey === undefined) return;
  if (!signature) {
    if (required) throw new Error("Control bundle signature is required");
    return;
  }
  if (!verifyControlBundleSignature(payload, signature, publicKey)) throw new Error("Invalid control bundle signature");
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
  const publicKey = keyPem === undefined ? undefined : parseControlBundlePublicKey(keyPem);
  let config = local;
  let identitiesLayer: { file: string; data: unknown } | undefined;
  let version: number | null = null;
  let fingerprint: string | null = null;
  if (file !== undefined && raw !== undefined) {
    if (!isControlBundle(raw)) throw new Error(`Invalid control bundle schema: ${file}`);
    for (const pin of ["workspaceId", "profileId"] as const) {
      if (options?.[pin] !== undefined && raw[pin] !== options[pin]) throw new Error(`Control bundle ${pin} mismatch`);
    }
    const payloads = controlBundlePayloads(raw);
    const bundle = payloads.document;
    fingerprint = payloads.fingerprint;
    if (!payloads.digestMatches) throw new Error("Invalid control bundle digest");
    verifySignature(payloads.signedPayload, raw.signature, publicKey, options?.requireSignature !== false);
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
