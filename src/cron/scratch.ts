import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { join } from "node:path";
import type { StateDb } from "../store/db.ts";
import type { CronJob } from "../types.ts";

/** Missing / cleared scratch is different from a deliberately empty checklist. */
export function emptyChecklist(content: unknown): boolean {
  if (typeof content !== "string") return false;
  let comment = false;
  for (const raw of content.split("\n")) {
    let line = raw.trim();
    while (comment || line.startsWith("<!--")) {
      const end = line.indexOf("-->", comment ? 0 : 4);
      comment = end < 0;
      if (comment) { line = ""; break; }
      line = line.slice(end + 3).trimStart();
    }
    if (line && !/^#+(?:\s|$)|^[-+*]\s*(?:\[[ xX]?\])?$|^```[\w-]*$/.test(line)) return false;
  }
  // Unterminated markup could be a partial write. Prefer an extra turn.
  return !comment;
}

export function scratchPath(stateDir: string, jobId: string): string {
  const key = createHash("sha256").update(jobId).digest("hex");
  return join(stateDir, "cron-scratch", `${key}.json`);
}

// A live producer publishes one atomic snapshot of BOTH work and notice state.
// Never infer 'idle' from a missing source, a historical import or a quiet last run.
export async function shouldSkipScratch(stateDir: string, job: CronJob, db: StateDb): Promise<boolean> {
  if (!job.skipIfScratchEmpty || job.payloadKind !== "agentTurn" || job.scheduleKind === "at" || job.triggerScript != null) return false;
  try {
    const file = await open(scratchPath(stateDir, job.id), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
      const stat = await file.stat();
      if (!stat.isFile() || stat.size > 512 * 1024 || (stat.mode & 0o077) !== 0 || stat.uid !== process.getuid?.()) return false;
      const bytes = Buffer.alloc(stat.size + 1);
      const { bytesRead } = await file.read(bytes);
      if (bytesRead !== stat.size) return false;
      const state = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes.subarray(0, bytesRead)));
      const now = Date.now();
      if (state?.jobId !== job.id || state.createdAt !== job.createdAt || state.pendingNotices !== false ||
          !Number.isSafeInteger(state.observedAt) || state.observedAt < job.createdAt || state.observedAt > now ||
          now - state.observedAt > 60_000 || !emptyChecklist(state.content)) return false;
      return !db.hasPendingWakeSignal(now) && db.listObjectives({ statuses: ["open", "blocked"] }).length === 0 &&
        db.listOrchestratorLedger({ unresolvedOnly: true, limit: 1 }).length === 0;
    } finally { await file.close(); }
  } catch {
    return false;
  }
}
