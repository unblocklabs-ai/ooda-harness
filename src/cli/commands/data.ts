import fs from "node:fs";
import path from "node:path";
import { expandHome, stateDbPath } from "../../config.ts";
import { loadCliConfig as loadConfig } from "../authored.ts";
import { readLiveLockPid, tryPidLock } from "../../core/pid-lock.ts";
import { parseArgs, printJson, usage, type CommandContext } from "../context.ts";
import { CliError, EXIT } from "../errors.ts";
import { socketPath } from "../host.ts";
import { isDaemonReachable } from "../ipc.ts";
import { reconcileRestore, restoreSnapshot, snapshotDatabase, timestamp } from "../snapshots.ts";
import { Releases } from "../releases.ts";

export function backup(args: string[], { configPath, json }: CommandContext): void {
  const { positionals: [target, ...extra] } = parseArgs({ args, allowPositionals: true });
  if (extra.length) throw usage("Usage: ooda backup [dest]");
  const { config } = loadConfig(configPath);
  const backups = path.join(path.dirname(configPath), "backups");
  if (!target) fs.mkdirSync(backups, { recursive: true, mode: 0o700 });
  const dest = snapshotDatabase(stateDbPath(config), target ? expandHome(target) : path.join(backups, `ooda-${timestamp()}.db`));
  if (json) printJson({ path: dest });
  else console.log(dest);
}

export async function restore(args: string[], { configPath }: CommandContext): Promise<void> {
  const { positionals: [source, ...extra] } = parseArgs({ args, allowPositionals: true });
  if (!source || extra.length) throw usage("Usage: ooda restore <file>");
  const releases = new Releases(configPath, loadConfig(configPath).config);
  await releases.locked(async () => {
    if (releases.state().pendingTransaction) {
      throw new CliError("UPDATE_RECOVERY_REQUIRED", "Run ooda update status to reconcile the interrupted transaction", EXIT.ATTENTION);
    }
    await restoreOffline(releases.config, path.resolve(expandHome(source)));
  });
}

async function restoreOffline(config: Releases["config"], file: string): Promise<void> {
  const db = stateDbPath(config);
  const busy = () => new CliError("DAEMON_BUSY", "Stop OODA before restoring its database", EXIT.BUSY);
  const daemonLock = path.join(path.dirname(db), "ooda.lock");
  const assertOffline = async () => {
    if (readLiveLockPid(daemonLock, { reclaimTorn: true }) !== null || await isDaemonReachable(socketPath(config))) throw busy();
  };
  await assertOffline();
  fs.mkdirSync(path.dirname(db), { recursive: true, mode: 0o700 });
  const release = tryPidLock(path.join(path.dirname(db), "ooda.restore.lock"));
  if (!release) throw busy();
  try {
    await assertOffline();
    reconcileRestore(db);
    const stats = fs.statSync(file, { throwIfNoEntry: false });
    const current = fs.statSync(db, { throwIfNoEntry: false });
    if (!stats?.isFile() || (current?.ino === stats.ino && current.dev === stats.dev)) {
      throw new CliError("INVALID_SNAPSHOT", "Restore requires a separate SQLite snapshot file", EXIT.ATTENTION);
    }
    printJson({ restored: db, previous: restoreSnapshot(db, file) });
  } finally { release(); }
}
