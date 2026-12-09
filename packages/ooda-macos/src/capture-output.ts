import { execFile } from "node:child_process";
import { constants } from "node:fs";
import { lstat, mkdtemp, open, realpath, rm, stat } from "node:fs/promises";
import os from "node:os";
import path from "node:path";

const invalidPath = () => new Error("Capture path must be a workspace-relative file without '..' or symlink escapes");

export function isCapturePublicationError(error: unknown): boolean {
  return error instanceof Error && /workspace-relative|Could not publish macOS capture/i.test(error.message);
}

export async function workspaceOutput(workspace: string, requested: string) {
  const parts = requested.split(path.sep).filter((part) => part && part !== ".");
  if (path.isAbsolute(requested) || !parts.length || parts.includes("..")) throw invalidPath();
  const root = await realpath(workspace);
  const candidate = path.join(root, ...parts);
  const inside = (file: string) => {
    const relative = path.relative(root, file);
    return relative !== ".." && !relative.startsWith(".." + path.sep) && !path.isAbsolute(relative);
  };
  const entry = await lstat(candidate).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== "ENOENT") throw error;
  });
  const file = entry?.isSymbolicLink()
    ? await realpath(candidate).catch(() => { throw invalidPath(); })
    : path.join(await realpath(path.dirname(candidate)).catch(() => { throw invalidPath(); }), path.basename(candidate));
  if (file === root || !inside(file)) throw invalidPath();
  const parent = path.dirname(file);
  const { dev, ino } = await stat(parent, { bigint: true });
  return { file, parent, dev, ino };
}

export type WorkspaceOutput = Awaited<ReturnType<typeof workspaceOutput>>;

// Node has no openat on macOS. The child pins its cwd at spawn; after checking
// that directory against the pre-capture identity, it uses leaf names only.
// Rename publishes the complete file without opening an existing leaf or link.
const PUBLISH = `
const fs = require("node:fs");
const { randomUUID } = require("node:crypto");
const [parent, dev, ino, leaf] = process.argv.slice(1);
const bytes = fs.readFileSync(0);
const dir = fs.statSync(".", { bigint: true });
if (process.cwd() !== parent || String(dir.dev) !== dev || String(dir.ino) !== ino) process.exit(2);
const existing = fs.lstatSync(leaf, { throwIfNoEntry: false });
if (existing && !existing.isFile()) process.exit(2);
const temp = ".ooda-macos-" + randomUUID();
const { O_CREAT, O_EXCL, O_NOFOLLOW, O_WRONLY } = fs.constants;
const fd = fs.openSync(temp, O_CREAT | O_EXCL | O_NOFOLLOW | O_WRONLY, 0o600);
try {
  try { fs.writeFileSync(fd, bytes); } finally { fs.closeSync(fd); }
  fs.renameSync(temp, leaf);
} catch (error) {
  fs.unlinkSync(temp);
  throw error;
}
`;

function publish(output: WorkspaceOutput, bytes: Buffer, signal?: AbortSignal) {
  return new Promise<void>((resolve, reject) => {
    const { parent, dev, ino, file } = output;
    // Once spawned, let the commit complete and report its actual outcome.
    signal?.throwIfAborted();
    const child = execFile(process.execPath, ["--input-type=commonjs", "-e", PUBLISH, "--", parent, String(dev), String(ino), path.basename(file)],
      { cwd: parent }, (error) => {
        if (!error) resolve();
        else if ([2, "ENOENT", "ENOTDIR"].includes(error.code ?? "")) reject(invalidPath());
        else reject(new Error("Could not publish macOS capture", { cause: error }));
      });
    // A rejected destination can close stdin before the whole capture is sent.
    child.stdin!.on("error", () => undefined).end(bytes);
  });
}

async function readVerifiedFile(filePath: string, signal?: AbortSignal): Promise<Buffer | undefined> {
  signal?.throwIfAborted();
  // Opening a FIFO must not block before we can reject it via fstat.
  const fd = await open(filePath, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
    .catch((error: NodeJS.ErrnoException) => {
      if (error.code !== "ENOENT" && error.code !== "ELOOP") throw error;
    });
  let bytes: Buffer | undefined;
  if (fd) {
    try {
      const info = await fd.stat();
      if (info.isFile() && info.size > 0) bytes = await fd.readFile({ signal });
    } finally {
      await fd.close();
    }
  }
  signal?.throwIfAborted();
  return bytes?.length ? bytes : undefined;
}

class CaptureUnavailableError extends Error {}

export async function captureBytes<T>(
  capture: (file: string) => Promise<T>,
  signal: AbortSignal | undefined,
  output?: WorkspaceOutput,
  extension = ".png",
) {
  signal?.throwIfAborted();
  const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-macos-shot-"));
  try {
    const file = path.join(dir, "capture" + extension);
    const observation = await capture(file);
    const bytes = await readVerifiedFile(file, signal);
    if (!bytes) throw new CaptureUnavailableError("Capture did not produce a non-empty regular file");
    if (output) await publish(output, bytes, signal);
    return { observation, bytes };
  } finally {
    await rm(dir, { recursive: true, force: true }).catch(() => undefined);
  }
}
