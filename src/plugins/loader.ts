import { existsSync, readFileSync, realpathSync, statSync } from "node:fs";
import { createRequire } from "node:module";
import { basename, dirname, extname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { assertCompatibleSdkVersion, OODA_PLUGIN_API_MINOR } from "@unblocklabs/ooda-sdk";
import type { OodaPluginApi, OodaPluginManifest } from "@unblocklabs/ooda-sdk";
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
  assertCompatibleSdkVersion({ id: value.id, version: value.version, sdkApiVersion: value.sdkApiVersion });
  const { minSdkMinor, skills } = value;
  if (minSdkMinor !== undefined) {
    if (typeof minSdkMinor !== "number" || !Number.isSafeInteger(minSdkMinor) || minSdkMinor < 0) {
      throw new Error(`Invalid minSdkMinor for plugin "${id}": expected a non-negative integer`);
    }
    if (minSdkMinor > OODA_PLUGIN_API_MINOR) throw new Error(
      `Plugin "${id}" requires OODA SDK minor ${minSdkMinor}, but this host provides minor ${OODA_PLUGIN_API_MINOR}. ` +
      "Upgrade ooda-core or pin a compatible plugin release.",
    );
  }
  if (skills !== undefined && (!Array.isArray(skills) ||
      skills.some((dir) => typeof dir !== "string" || !dir.trim() || isAbsolute(dir)))) {
    throw new Error(`Invalid skills for plugin "${id}": expected relative directory paths`);
  }
}

function isOutside(root: string, target: string): boolean {
  const rel = relative(root, target);
  return rel === ".." || rel.startsWith(`..${sep}`) || isAbsolute(rel);
}

export type PluginSkillDir = { dir: string; packageRoot: string };

function resolveSkillDirs(dir: string, manifest: OodaPluginManifest): PluginSkillDir[] {
  if (!manifest.skills?.length) return [];
  const root = realpathSync(dir);
  return manifest.skills.map((skillDir) => {
    const entry = resolve(root, skillDir);
    const escaped = () => new Error(`Plugin "${manifest.id}" skills directory must be inside its package: ${skillDir}`);
    if (isOutside(root, entry)) throw escaped();
    if (!statSync(entry, { throwIfNoEntry: false })?.isDirectory()) {
      throw new Error(`Plugin "${manifest.id}" skills directory not found: ${skillDir}`);
    }
    const resolved = realpathSync(entry);
    if (isOutside(root, resolved)) throw escaped();
    return { dir: resolved, packageRoot: root };
  });
}

function declaresPlugin(dir: string, specifier: string): boolean {
  const file = join(dir, "package.json");
  if (!existsSync(file)) return false;
  const pkg = json(file);
  return record(pkg) && [pkg.dependencies, pkg.optionalDependencies, pkg.peerDependencies]
    .some((deps) => record(deps) && Object.hasOwn(deps, specifier));
}

function* ancestorDirs(dir: string) {
  for (let current = resolve(dir); ; current = dirname(current)) {
    yield current;
    if (current === dirname(current)) return;
  }
}

function runtimePackageDirs(specifier: string, runtimeDir: string, baseDir: string): string[] {
  const dirs: string[] = [];
  if (!declaresPlugin(runtimeDir, specifier)) {
    // Undeclared plugins use the same config-local precedence as the daemon.
    for (const dir of ancestorDirs(baseDir)) {
      if (basename(dir) !== "node_modules") dirs.push(join(dir, "node_modules"));
    }
  }
  dirs.push(join(runtimeDir, "node_modules"));
  // An installed core package may share hoisted dependencies, but a managed
  // release must not borrow packages from above its release directory.
  for (const dir of ancestorDirs(dirname(runtimeDir))) {
    if (basename(dir) === "node_modules") dirs.push(dir);
  }
  return dirs;
}

function defaultPackageDirs(specifier: string, baseDir: string): string[] {
  const core = realpathSync(resolve(import.meta.dirname, "../.."));
  const installedModules = dirname(dirname(core));
  const installedRelease = installedModules.endsWith(`${sep}node_modules`) ? dirname(installedModules) : undefined;
  const managed = [installedRelease, core].find((dir) => dir && declaresPlugin(dir, specifier));
  const lookup = (dir: string) => createRequire(resolve(dir, "ooda.json")).resolve.paths(specifier) ?? [];
  // A declared dependency belongs to the running release. Don't silently
  // substitute a config-local version if that release's installation is broken.
  return managed ? [join(managed, "node_modules"), ...(managed === core && installedRelease ? [installedModules] : [])] : [
    ...lookup(baseDir), ...lookup(process.cwd()), ...(createRequire(import.meta.url).resolve.paths(specifier) ?? []),
  ];
}

function findPackage(specifier: string, baseDir: string): string {
  if (!/^(?:@[a-z0-9_.-]+\/)?[a-z0-9_.-]+$/i.test(specifier) || specifier.split("/").some((part) => part === "." || part === "..")) {
    throw new Error(`Invalid npm plugin name: ${specifier}`);
  }
  const runtime = process.env.OODA_RUNTIME_DIR?.trim();
  const dirs = runtime ? runtimePackageDirs(specifier, resolve(runtime), baseDir) : defaultPackageDirs(specifier, baseDir);
  for (const dir of dirs) {
    const target = join(dir, specifier);
    if (existsSync(join(target, "package.json")) || existsSync(join(target, "ooda.plugin.json"))) return target;
  }
  throw new Error(`Plugin package not installed: ${specifier}`);
}

type PluginInspection = { id: string; package: string; dir: string; manifest: OodaPluginManifest; skillDirs: PluginSkillDir[] };

export function readPluginManifest(dir: string, expectedId?: string): OodaPluginManifest {
  const manifestPath = join(dir, "ooda.plugin.json");
  if (!existsSync(manifestPath)) throw new Error(`Missing ooda.plugin.json: ${dir}`);
  const manifest = json(manifestPath);
  const id = expectedId ?? (record(manifest) && typeof manifest.id === "string" ? manifest.id : dir);
  checkManifest(manifest, id);
  return manifest;
}

async function resolvePlugin(config: PluginConfig, baseDir: string) {
  const specifier = expandHome(config.package);
  const target = specifier.startsWith("file:") ? fileURLToPath(new URL(specifier, pathToFileURL(resolve(baseDir) + sep)))
    : isAbsolute(specifier) || specifier.startsWith("./") || specifier.startsWith("../")
      ? resolve(baseDir, specifier)
      : findPackage(specifier, baseDir);
  const directory = statSync(target).isDirectory();
  const dir = directory ? target : dirname(target);
  const manifest = readPluginManifest(dir, config.id);
  const skillDirs = resolveSkillDirs(dir, manifest);
  const entry = resolve(dir, manifest.entry);
  if (isOutside(dir, entry)) {
    throw new Error(`Plugin entry must be inside its package: ${config.id}`);
  }
  if (![".js", ".mjs", ".cjs"].includes(extname(entry))) throw new Error(`Plugin entry must be compiled JavaScript: ${entry}`);
  const module: unknown = await import(pathToFileURL(entry).href);
  const definition = record(module) ? module.default : undefined;
  if (!record(definition) || typeof definition.register !== "function") throw new Error(`Missing plugin registration: ${config.id}`);
  if (definition.manifest !== undefined) {
    checkManifest(definition.manifest, config.id);
    if (manifest.version !== definition.manifest.version) {
      throw new Error(`Plugin manifest version mismatch: ${config.id}`);
    }
  }
  const inspection: PluginInspection = { id: config.id, package: config.package, dir, manifest, skillDirs };
  const register = definition.register as (api: OodaPluginApi) => unknown;
  return { inspection, register: register.bind(definition) };
}

export async function inspectPlugin(config: PluginConfig, baseDir: string): Promise<PluginInspection> {
  return (await resolvePlugin(config, baseDir)).inspection;
}

export async function loadPlugin(config: PluginConfig, baseDir: string, api: OodaPluginApi): Promise<PluginInspection> {
  const { inspection, register } = await resolvePlugin(config, baseDir);
  await register(api);
  return inspection;
}
