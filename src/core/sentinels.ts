export function isSilentSentinel(text: string, sentinel: "NO_REPLY" | "HEARTBEAT_OK"): boolean {
  return text.trim() === sentinel;
}
