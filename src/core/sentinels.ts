import { isSilentReply, SILENT_SENTINELS } from "@unblocklabs/ooda-sdk";

export { isSilentReply, SILENT_SENTINELS };

export function isSilentSentinel(text: string, sentinel: "NO_REPLY" | "HEARTBEAT_OK"): boolean {
  // Compatibility for StateDb's single-sentinel check.
  return sentinel === SILENT_SENTINELS.NO_REPLY
    ? isSilentReply(text)
    : isSilentReply(text, "heartbeat") && !isSilentReply(text);
}
