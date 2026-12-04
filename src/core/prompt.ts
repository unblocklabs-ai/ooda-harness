import { readFile, realpath, stat } from "node:fs/promises";
import { isAbsolute, relative, resolve, sep } from "node:path";
import type { TurnLane } from "@unblocklabs/ooda-sdk";
import { defaultBootstrapLanes } from "../config.ts";
import type { OodaConfig, Principal } from "../types.ts";

async function existing<T>(read: Promise<T>): Promise<T | undefined> {
  try {
    return await read;
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code !== "ENOENT" && code !== "ENOTDIR") throw err;
  }
}

const fleetCache = new WeakMap<OodaConfig, { url: string; text: string; expires: number; pending?: Promise<string> }>();

function fleetPrompt(cfg: OodaConfig): Promise<string> | string {
  const url = cfg.agent.fleetPromptUrl;
  if (!url) return "";
  let cache = fleetCache.get(cfg);
  if (cache?.url !== url) {
    cache = { url, text: "", expires: 0 };
    fleetCache.set(cfg, cache);
  }
  if (cache.expires > Date.now()) return cache.text;
  const entry = cache;
  return entry.pending ??= (async () => {
    try {
      const response = await fetch(url, { signal: AbortSignal.timeout(5_000) });
      if (!response.ok) {
        await response.body?.cancel();
        throw new Error(`Fleet prompt returned HTTP ${response.status}`);
      }
      entry.text = await response.text();
      entry.expires = Date.now() + 300_000;
    } catch {
      entry.expires = Date.now() + 30_000;
    } finally {
      entry.pending = undefined;
    }
    return entry.text;
  })();
}

export async function buildSystemPrompt(cfg: OodaConfig, principal: Principal, override?: string, lane: TurnLane = "user"): Promise<string> {
  const { workspace, bootstrapFiles, systemPrompt } = cfg.agent;
  const base = override ?? systemPrompt;
  const shared = principal.chatType === "channel" || principal.chatType === "group";
  const files = bootstrapFiles.filter((file) => (file.lanes ?? defaultBootstrapLanes).includes(lane) && (!shared || !file.privateOnly));
  const fleet = fleetPrompt(cfg);
  const root = files.length ? await existing(realpath(workspace)) : undefined;

  const sections = root ? await Promise.all(files.map(async ({ path: file }) => {
    if (isAbsolute(file)) return;
    const target = await existing(realpath(resolve(root, file)));
    if (!target) return;
    const rel = relative(root, target);
    if (!rel || rel === ".." || rel.startsWith(".." + sep) || isAbsolute(rel)) return;
    if (!(await existing(stat(target)))?.isFile()) return;
    const text = (await existing(readFile(target, "utf8")))?.trim();
    if (text) return "## " + file + "\n\n" + text;
  })) : [];
  return [base, ...sections, await fleet].filter(Boolean).join("\n\n");
}
