import { randomUUID } from "node:crypto";
import { createReadStream, mkdirSync } from "node:fs";
import { lstat, mkdir, open, readdir, unlink } from "node:fs/promises";
import { join } from "node:path";
import { pipeline } from "node:stream/promises";
import { MAX_TIMER_MS } from "../core/timer.ts";

const root = (stateDir: string) => join(stateDir, "codemode-output");
const spillName = /^[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}\.txt$/u;

const sessionDir = (stateDir: string, sessionId: string) => join(root(stateDir), `session-${encodeURIComponent(sessionId)}`);

/** A fresh spill file path (directory created), for writers that stream; pruned with the other spills. */
export function piSpillPathSync(stateDir: string, sessionId: string): string {
  const dir = sessionDir(stateDir, sessionId);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  return join(dir, `${randomUUID()}.txt`);
}

export async function savePiSpill(stateDir: string, sessionId: string, input: { text: string } | { source: string }) {
  const dir = sessionDir(stateDir, sessionId);
  await mkdir(dir, { recursive: true, mode: 0o700 });
  const path = join(dir, `${randomUUID()}.txt`);
  const file = await open(path, "wx", 0o600);
  try {
    if ("text" in input) {
      await file.writeFile(input.text);
      await file.close();
    } else await pipeline(createReadStream(input.source), file.createWriteStream());
    return { path, bytes: (await lstat(path)).size };
  } catch (error) {
    await file.close().catch(() => {});
    await unlink(path).catch(() => {});
    throw error;
  }
}

function missing(error: NodeJS.ErrnoException): undefined {
  if (error.code !== "ENOENT") throw error;
}

async function prune(stateDir: string, retentionSec: number): Promise<void> {
  const expires = Date.now() - retentionSec * 1000;
  const dir = root(stateDir);
  for (const session of await readdir(dir, { withFileTypes: true }).catch(missing) ?? []) {
    if (!session.isDirectory() || !session.name.startsWith("session-")) continue;
    const sessionDir = join(dir, session.name);
    for (const file of await readdir(sessionDir, { withFileTypes: true }).catch(missing) ?? []) {
      if (!file.isFile() || !spillName.test(file.name)) continue;
      const path = join(sessionDir, file.name);
      const stat = await lstat(path).catch(missing);
      if (stat?.isFile() && stat.mtimeMs <= expires) await unlink(path).catch(missing);
    }
  }
}

export function startPiSpillCleanup(stateDir: string, retentionSec: number) {
  let pending: Promise<void> | undefined;
  const sweep = () => pending ??= prune(stateDir, retentionSec).catch((error: unknown) => {
    console.warn("[codemode spill cleanup]", error);
  }).finally(() => { pending = undefined; });
  const timer = retentionSec > 0 ? setInterval(sweep, Math.min(retentionSec * 1000, MAX_TIMER_MS)).unref() : undefined;
  return {
    ready: timer ? sweep() : undefined,
    async stop() { clearInterval(timer); await pending; },
  };
}
