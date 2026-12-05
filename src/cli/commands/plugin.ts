import fs from "node:fs";
import path from "node:path";
import { expandHome } from "../../config.ts";
import { errorMessage } from "../../core/errors.ts";
import { inspectPlugin, readPluginManifest } from "../../plugins/loader.ts";
import type { PluginConfig } from "../../types.ts";
import { authoredObject, loadCliConfig as loadConfig, readAuthored, validateAuthored } from "../authored.ts";
import { parseCliValue, setAtPath } from "../config-file.ts";
import { parseArgs, printJson, usage, type CommandContext } from "../context.ts";
import { CliError, EXIT } from "../errors.ts";
import { daemonStatus } from "../host.ts";
import { lockstep, npmSpec, npmVersion, Releases, takeGuardFlags } from "../releases.ts";

function localPackage(spec: string): boolean {
  return spec.startsWith("file:") || path.isAbsolute(expandHome(spec)) || spec.startsWith(".");
}

function plugins(raw: Record<string, unknown>): PluginConfig[] {
  // The full config schema was validated before resolving effective plugin IDs.
  return (raw.plugins ??= []) as PluginConfig[];
}

function getPlugin(entries: PluginConfig[], id: string): PluginConfig {
  const plugin = entries.find((entry) => entry.id === id);
  if (!plugin) throw new CliError("PLUGIN_NOT_FOUND", `Plugin not found: ${id}`, EXIT.ATTENTION);
  return plugin;
}

async function inspectNewPlugin(spec: string, id: string | undefined, dir: string, enabled: boolean, config: PluginConfig["config"]) {
  try {
    const root = fs.statSync(dir).isDirectory() ? dir : path.dirname(dir);
    const manifest = readPluginManifest(root, id);
    const plugin = { id: manifest.id, package: spec, enabled, ...(config && { config }) };
    // Disabled plugins aren't imported by doctor; still reject a broken new entry.
    if (!enabled) await inspectPlugin({ ...plugin, package: dir }, root);
    return plugin;
  } catch (err) {
    throw new CliError("PREFLIGHT_FAILED", "Plugin did not pass preflight", EXIT.ATTENTION,
      { ok: false, checks: [{ id: "plugins-preflight", status: "fail", detail: errorMessage(err) }] });
  }
}

export async function plugin([sub = "list", ...raw]: string[], { configPath }: CommandContext): Promise<void> {
  if (!["list", "add", "remove", "enable", "disable", "update"].includes(sub)) throw usage(`Unknown plugin subcommand: ${sub}`);
  const { args, guard } = takeGuardFlags(raw);
  const editing = sub !== "list";
  if (!editing && (guard.force || guard.waitSec !== undefined)) throw usage("Guard flags require a plugin change");
  const { positionals: ids, values } = parseArgs({ args, allowPositionals: true, options: {
    ...(["add", "remove", "update"].includes(sub) && { "no-restart": { type: "boolean" } }),
    ...(sub === "add" && { id: { type: "string" }, enable: { type: "boolean" }, set: { type: "string", multiple: true } }),
    ...(sub === "update" && { to: { type: "string" } }),
  } as const });
  if (sub !== "update" && ids.length !== Number(editing)) throw usage(`Usage: ooda plugin ${sub}${editing ? sub === "add" ? " <spec>" : " <id>" : ""}`);
  const { config } = loadConfig(configPath);
  const releases = new Releases(configPath, config);
  const opts = { ...guard, noRestart: values["no-restart"] === true };
  const read = () => authoredObject(configPath, readAuthored(configPath));
  const check = (authored: Record<string, unknown>) => validateAuthored(configPath, JSON.stringify(authored)).plugins;
  if (sub === "list") {
    await releases.reconcilePending();
    const effective = releases.config.plugins;
    const live = await daemonStatus(releases.config);
    const livePlugins = new Map(live?.plugins?.map((item) => [item.id, item]));
    const merged = effective.map(({ id, package: pkg, enabled }) => ({
      id, package: pkg, enabled: enabled !== false, live: livePlugins.get(id) ?? null,
    }));
    for (const item of livePlugins.values()) {
      if (!merged.some(({ id }) => id === item.id)) merged.push({ id: item.id, package: item.package ?? "", enabled: false, live: item });
    }
    return printJson({ plugins: merged });
  }
  if (sub === "add") {
    const [spec] = ids;
    const id = typeof values.id === "string" ? values.id : undefined;
    const enabled = values.enable === true;
    const settings: NonNullable<PluginConfig["config"]> = {};
    for (const pair of Array.isArray(values.set) ? values.set : []) {
      const equals = pair.indexOf("=");
      if (equals <= 0) throw usage("--set requires key=value");
      setAtPath(settings, pair.slice(0, equals), parseCliValue(pair.slice(equals + 1)));
    }
    const pluginConfig = Object.keys(settings).length ? settings : undefined;
    const add = (authored: Record<string, unknown>, entry: PluginConfig) => {
      if (check(authored).some(({ id }) => id === entry.id)) throw usage(`Plugin already exists: ${entry.id}`);
      plugins(authored).push(entry);
      return authored;
    };
    if (localPackage(spec)) {
      const dir = path.resolve(expandHome(spec.replace(/^file:/, "")));
      return printJson(await releases.changePlugins(async (authored) => {
        add(authored, await inspectNewPlugin(dir, id, dir, enabled, pluginConfig));
      }, opts));
    }
    const { name, version } = npmSpec(spec);
    if (lockstep.includes(name)) throw usage(`Use ooda update to change the bundled package ${name}`);
    return printJson(await releases.stage((dependencies) => ({
      dependencies: { ...dependencies, [name]: version },
      configure: async (dir) => add(read(), await inspectNewPlugin(name, id,
        path.join(dir, "node_modules", name), enabled, pluginConfig)),
    }), opts));
  }
  if (sub === "enable" || sub === "disable") {
    return printJson(await releases.changePlugins((authored) => {
      const entries = check(authored);
      plugins(authored)[entries.indexOf(getPlugin(entries, ids[0]))].enabled = sub === "enable";
    }, opts));
  }
  if (sub === "remove") {
    await releases.reconcilePending();
    const remove = (authored: Record<string, unknown>) => {
      const entries = check(authored);
      const entry = getPlugin(entries, ids[0]);
      plugins(authored).splice(entries.indexOf(entry), 1);
      return { authored, entry, shared: entries.some((other) => other !== entry && other.package === entry.package) };
    };
    const entry = getPlugin(releases.config.plugins, ids[0]);
    if (localPackage(entry.package) || lockstep.includes(entry.package)) {
      return printJson(await releases.changePlugins((authored) => { remove(authored); }, opts));
    }
    return printJson(await releases.stage((dependencies) => {
      const { authored, entry, shared } = remove(read());
      if (!shared && !lockstep.includes(entry.package)) delete dependencies[entry.package];
      return { dependencies, configure: async () => authored };
    }, opts));
  }
  const version = npmVersion(typeof values.to === "string" ? values.to : "latest");
  for (const name of ids) {
    if (lockstep.includes(name)) throw usage(`Use ooda update to change the bundled package ${name}`);
  }
  printJson(await releases.stage((dependencies) => {
    const entries = check(read());
    const targets = ids.length ? ids.map((id) => getPlugin(entries, id)) :
      entries.filter((entry) => !localPackage(entry.package) && !lockstep.includes(npmSpec(entry.package).name));
    if (!targets.length) throw usage("No npm plugins to update");
    for (const entry of targets) {
      if (localPackage(entry.package)) throw usage(`Local plugin has no npm version: ${entry.id}`);
      const { name } = npmSpec(entry.package);
      if (lockstep.includes(name)) throw usage(`Use ooda update to change the bundled package ${name}`);
      dependencies[name] = version;
    }
    return { dependencies };
  }, opts));
}
