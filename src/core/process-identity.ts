import fs from "node:fs";

// Also embedded verbatim in the standalone service launcher.
export function linuxProcessStartId(pid: number, requireClosingParen = true): string | null {
  const bootId = fs.readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim();
  const stat = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
  const end = stat.lastIndexOf(")");
  if (end < 0 && requireClosingParen) return null;
  // comm can contain spaces and ')'. The first field after it is field 3.
  const ticks = stat.slice(end + 1).trim().split(/\s+/)[19];
  return bootId && ticks && /^\d+$/.test(ticks) ? `${bootId}:${ticks}` : null;
}
