import { loadCliConfig as loadConfig } from "../authored.ts";
import { parseArgs, printJson, usage, type CommandContext } from "../context.ts";
import { distTag, exactVersion, lockstep, registrySemver, Releases, resolveVersion, takeGuardFlags, type Dependencies } from "../releases.ts";

export async function update(raw: string[], { configPath }: CommandContext): Promise<void> {
  if (raw[0] === "status") {
    parseArgs({ args: raw.slice(1) });
    return printJson(await new Releases(configPath, loadConfig(configPath).config).reconcilePending());
  }
  const { args, guard } = takeGuardFlags(raw);
  const { values } = parseArgs({ args, options: {
    version: { type: "string" }, tag: { type: "string" }, all: { type: "boolean" }, rollback: { type: "boolean" },
    "dry-run": { type: "boolean" }, "no-restart": { type: "boolean" }, "discard-staged": { type: "boolean" },
  } });
  if (values.version !== undefined && values.tag !== undefined) throw usage("Use either --version or --tag");
  if (values.version !== undefined && !exactVersion.test(values.version)) {
    throw usage("--version expects an exact version; use --tag for a dist-tag");
  }
  if (values.tag !== undefined) distTag(values.tag);
  const releases = new Releases(configPath, loadConfig(configPath).config);
  if (values["discard-staged"]) {
    if (values.version !== undefined || values.tag !== undefined || values.all || values.rollback || values["no-restart"] ||
        values["dry-run"] || guard.force || guard.waitSec !== undefined) throw usage("--discard-staged must be used by itself");
    return printJson(await releases.discardStaged());
  }
  if (values.rollback) {
    if (values.version !== undefined || values.tag !== undefined || values.all || values["no-restart"]) {
      throw usage("--rollback cannot be combined with version selection or --no-restart");
    }
    return printJson(values["dry-run"] ? { rollback: releases.state().previous } : await releases.rollback(guard));
  }
  const plan = async (previous: Dependencies) => {
    const version = values.version ?? await resolveVersion(values.tag ?? "latest");
    return { dependencies: {
    ...Object.fromEntries(Object.entries(previous).map(([name, spec]) => [name, values.all && registrySemver(spec) ? "latest" : spec])),
    ...Object.fromEntries(lockstep.map((name) => [name, version])),
    } };
  };
  printJson(values["dry-run"] ? await plan(releases.dependencies()) : await releases.stage(plan, {
    ...guard, noRestart: values["no-restart"],
  }));
}
