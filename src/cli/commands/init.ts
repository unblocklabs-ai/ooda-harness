import fs from "node:fs";
import path from "node:path";
import { applyConfigPreset, configPresets } from "../../config.ts";
import { parseArgs, printJson, usage, type CommandContext } from "../context.ts";

export function init(rest: string[], { explicitConfig, json }: CommandContext): void {
  const { positionals: [file, ...extra], values } = parseArgs({
    args: rest, allowPositionals: true, options: { preset: { type: "string" } },
  });
  if (extra.length) throw usage("Usage: ooda init [path] [--preset <name>]");
  const preset = configPresets.find((entry) => entry === values.preset);
  if (values.preset !== undefined && !preset) throw usage(`Unknown preset: ${values.preset}. Valid presets: ${configPresets.join(", ")}`);
  const target = path.resolve(file ?? explicitConfig ?? "ooda.json");
  const example = path.resolve(import.meta.dirname, "../../../ooda.example.json");
  try {
    if (preset) {
      const config = applyConfigPreset(JSON.parse(fs.readFileSync(example, "utf8")), preset);
      fs.writeFileSync(target, JSON.stringify(config, null, 2) + "\n", { flag: "wx" });
    } else {
      fs.copyFileSync(example, target, fs.constants.COPYFILE_EXCL);
    }
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "EEXIST") throw new Error(`Refusing to overwrite existing ${target}`);
    throw err;
  }
  if (json) printJson({ path: target });
  else console.log(`Created ${target}`);
}
