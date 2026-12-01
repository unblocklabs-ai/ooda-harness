import { readFile, realpath, stat } from "node:fs/promises";
import { isAbsolute, relative, resolve, sep } from "node:path";
import type { OodaConfig, Principal } from "../types.ts";

async function existing<T>(read: Promise<T>): Promise<T | undefined> {
  try {
    return await read;
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code !== "ENOENT" && code !== "ENOTDIR") throw err;
  }
}

export async function buildSystemPrompt(cfg: OodaConfig, principal: Principal, override?: string): Promise<string> {
  const { workspace, bootstrapFiles, systemPrompt } = cfg.agent;
  const base = override ?? systemPrompt;
  const shared = principal.chatType === "channel" || principal.chatType === "group";
  const files = bootstrapFiles.filter((file) => !shared || !file.privateOnly);
  if (!files.length) return base;
  const root = await existing(realpath(workspace));
  if (!root) return base;

  const sections = await Promise.all(files.map(async ({ path: file }) => {
    if (isAbsolute(file)) return;
    const target = await existing(realpath(resolve(root, file)));
    if (!target) return;
    const rel = relative(root, target);
    if (!rel || rel === ".." || rel.startsWith(".." + sep) || isAbsolute(rel)) return;
    if (!(await existing(stat(target)))?.isFile()) return;
    const text = (await existing(readFile(target, "utf8")))?.trim();
    if (text) return "## " + file + "\n\n" + text;
  }));
  return [base, ...sections].filter(Boolean).join("\n\n");
}
