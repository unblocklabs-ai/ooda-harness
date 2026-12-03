import { existsSync, readFileSync, statSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, extname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { pathToFileURL } from "node:url";
import { assertCompatibleSdkVersion } from "@unblocklabs/ooda-sdk";
import type { OodaPluginApi, OodaPluginDefinition, OodaPluginManifest } from "@unblocklabs/ooda-sdk";
import { expandHome } from "../config.ts";
import type { PluginConfig } from "../types.ts";

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function json(file: string): unknown {
  return JSON.parse(readFileSync(file, "utf8"));
}

function checkManifest(value: unknown, id: string): asserts value is OodaPluginManifest {
  if (!record(value) || typeof value.id !== "string" || typeof value.name !== "string" ||
      typeof value.version !== "string" || typeof value.sdkApiVersion !== "number" ||
      typeof value.entry !== "string" || !value.entry) throw new Error(`Invalid OODA plugin manifest: ${id}`);
  if (value.id !== id) throw new Error(`Plugin id mismatch: expected ${id}, got ${value.id}`);
  assertCompatibleSdkVersion(value as unknown as OodaPluginManifest);
}

function exportEntry(value: unknown): string | undefined {
  if (typeof value === "string") return value;
  if (record(value)) {
    return exportEntry(value["."] ?? value.node ?? value.import ?? value.default);
  }
}

function directoryEntry(dir: string): string {
  const file = join(dir, "package.json");
  const pkg = existsSync(file) ? json(file) : null;
  const main = record(pkg) ? exportEntry(pkg.exports) ?? (typeof pkg.main === "string" ? pkg.main : undefined) : undefined;
  return resolve(dir, main ?? "index.js");
}

function findPackage(specifier: string, baseDir: string): string {
  if (!/^(?:@[a-z0-9_.-]+\/)?[a-z0-9_.-]+$/i.test(specifier) || specifier.split("/").some((part) => part === "." || part === "..")) {
    throw new Error(`Invalid npm plugin name: ${specifier}`);
  }
  const lookup = createRequire(join(baseDir, "ooda.json"));
  const hostLookup = createRequire(import.meta.url);
  for (const dir of [...lookup.resolve.paths(specifier) ?? [], ...hostLookup.resolve.paths(specifier) ?? []]) {
    const target = join(dir, specifier);
    if (existsSync(join(target, "package.json")) || existsSync(join(target, "ooda.plugin.json"))) return target;
  }
  throw new Error(`Plugin package not installed: ${specifier}`);
}

export async function loadPlugin(config: PluginConfig, baseDir: string, api: OodaPluginApi): Promise<void> {
  const specifier = expandHome(config.package);
  const target = isAbsolute(specifier) || specifier.startsWith(".")
    ? resolve(baseDir, specifier)
    : findPackage(specifier, baseDir);
  const directory = statSync(target).isDirectory();
  const dir = directory ? target : dirname(target);
  const manifestPath = join(dir, "ooda.plugin.json");
  let entry = directory ? directoryEntry(dir) : target;
  let fileManifest: OodaPluginManifest | undefined;
  if (existsSync(manifestPath)) {
    const manifest = json(manifestPath);
    checkManifest(manifest, config.id);
    fileManifest = manifest;
    entry = resolve(dir, manifest.entry);
    const rel = relative(dir, entry);
    if (rel === ".." || rel.startsWith(`..${sep}`) || isAbsolute(rel)) {
      throw new Error(`Plugin entry must be inside its package: ${config.id}`);
    }
  }
  if (![".js", ".mjs", ".cjs"].includes(extname(entry))) throw new Error(`Plugin entry must be compiled JavaScript: ${entry}`);
  const module: unknown = await import(pathToFileURL(entry).href);
  const definition = record(module) ? module.default : undefined;
  if (!record(definition) || typeof definition.register !== "function") throw new Error(`Missing plugin registration: ${config.id}`);
  if (!fileManifest || definition.manifest !== undefined) {
    checkManifest(definition.manifest, config.id);
    if (fileManifest && fileManifest.version !== definition.manifest.version) {
      throw new Error(`Plugin manifest version mismatch: ${config.id}`);
    }
  }
  await (definition as unknown as OodaPluginDefinition).register(api);
}
