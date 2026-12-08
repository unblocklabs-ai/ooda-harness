import { redactConfig, retiredRuntimeKeys, stateDbPath } from "../../config.ts";
import { authoredObject, backupAuthored, loadCliAuthority, loadCliConfig, readAuthored, replaceAuthored, validateAuthored } from "../authored.ts";
import { checkUnknownKeys } from "../checks.ts";
import { getAtPath, parseCliValue, parsePath, setAtPath, unsetAtPath } from "../config-file.ts";
import { parseArgs, printJson, usage, wasNotConnected, type CommandContext } from "../context.ts";
import { CliError, EXIT } from "../errors.ts";
import { socketPath } from "../host.ts";
import { ipcJson } from "../ipc.ts";
import { Releases } from "../releases.ts";
import { assertRestoreSettled } from "../snapshots.ts";

export interface ReloadResult { reloaded: string[]; restartRequired: string[]; failedPlugins: string[] }

export async function configCommand([sub = "path", ...args]: string[], { configPath, explicitConfig, json }: CommandContext) {
  if (!["path", "validate", "get", "set", "unset"].includes(sub)) throw usage(`Unknown config subcommand: ${sub}`);
  if (sub === "set" && args.length === 2 && /^-\d/.test(args[1]) && typeof parseCliValue(args[1]) === "number") {
    args = [args[0], "--", args[1]];
  }
  const { positionals: [key, value, ...extra], values } = parseArgs({ args, allowPositionals: true, options: {
    ...(sub === "get" && { effective: { type: "boolean" } }),
  } as const });
  if (extra.length || Boolean(key) !== ["get", "set", "unset"].includes(sub) || (value !== undefined) !== (sub === "set")) {
    throw usage(`Usage: ooda config ${sub}${["get", "set", "unset"].includes(sub) ? " <path>" : ""}${sub === "set" ? " <value>" : ""}`);
  }
  if (sub === "path") {
    if (json) printJson({ path: configPath });
    else console.log(configPath);
    return;
  }
  const parse = (text: string | null) => authoredObject(configPath, text);
  if (sub === "validate") {
    const text = readAuthored(configPath);
    if (explicitConfig !== undefined && text === null) {
      throw new CliError("INVALID_CONFIG", `Config file not found: ${configPath}`, EXIT.ATTENTION);
    }
    const { config, warnings } = loadCliConfig(configPath, { authored: text });
    warnings.push(...loadCliAuthority(config, configPath).identities.warnings);
    const unknown = checkUnknownKeys(parse(text));
    if (unknown.status === "warn") warnings.push(unknown.detail);
    printJson({ ok: true, path: configPath, warnings });
    return;
  }
  if (sub === "get") {
    const authored = parse(readAuthored(configPath));
    const raw = values.effective ? redactConfig(validateAuthored(configPath, JSON.stringify(authored))) : authored;
    const result = getAtPath(raw, key);
    if (result === undefined) throw new CliError("CONFIG_PATH_NOT_FOUND", `Config path not found: ${key}`, EXIT.ATTENTION);
    if (!json && typeof result === "string") console.log(result);
    else printJson(result);
    return;
  }
  const replacement = value === undefined ? undefined : parseCliValue(value);
  if (sub === "set") {
    const [section, field] = parsePath(key);
    if (section === "runtime") {
      let fields: string[] = [];
      if (typeof field === "string") fields = [field];
      else if (field === undefined && replacement && typeof replacement === "object") fields = Object.keys(replacement);
      const retired = fields.find((name) => retiredRuntimeKeys.has(name));
      if (retired) throw new CliError("INVALID_CONFIG", `Config key is retired: runtime.${retired}`, EXIT.ATTENTION);
    }
  }
  // Keep edits serialized with the config publication/rollback of plugin cutovers.
  const releases = new Releases(configPath);
  return releases.locked(async () => {
    const { pendingTransaction, pendingStop } = releases.state();
    if (pendingTransaction || pendingStop) {
      try {
        const authored = readAuthored(configPath);
        if (authored === null) throw new Error("Missing config");
        releases.config = validateAuthored(configPath, authored);
      } catch {
        throw new CliError("UPDATE_RECOVERY_REQUIRED", `Config is unreadable during an interrupted update. Repair ${configPath}, then run ooda update status before editing it.`, EXIT.ATTENTION);
      }
      await releases.recover();
    }
    const before = readAuthored(configPath);
    const raw = parse(before);
    let prior;
    try { prior = validateAuthored(configPath, before ?? "{}"); }
    catch { /* Allow a valid edit to repair invalid authored settings. */ }
    if (prior) assertRestoreSettled(stateDbPath(prior));
    if (sub === "set") setAtPath(raw, key, replacement);
    else if (!unsetAtPath(raw, key)) throw new CliError("CONFIG_PATH_NOT_FOUND", `Config path not found: ${key}`, EXIT.ATTENTION);
    const authored = JSON.stringify(raw, null, 2) + "\n";
    const next = validateAuthored(configPath, authored);
    const backup = backupAuthored(configPath, before, (file) => releases.recordBackup(file));
    replaceAuthored(configPath, before, authored);
    const result = await ipcJson<ReloadResult>(socketPath(prior ?? next), "POST", "/v1/reload", {}, { timeoutMs: 5_000 })
      .catch((err: unknown) => { if (!wasNotConnected(err)) throw err; });
    printJson({ path: configPath, backup, ...(result ?? { reloaded: [], restartRequired: [], failedPlugins: [] }) });
    return result?.restartRequired.length || result?.failedPlugins.length ? EXIT.ATTENTION : EXIT.OK;
  });
}
