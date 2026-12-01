import { matchesPrincipalList } from "../../config.ts";
import type { Principal, SlackConfig } from "../../types.ts";

export interface SlackFile {
  name?: string;
  mimetype?: string;
  url_private?: string;
  url_private_download?: string;
}

export interface SlackInboundEvent {
  type: string;
  channel: string;
  ts: string;
  user?: string;
  text?: string;
  thread_ts?: string;
  channel_type?: string;
  bot_id?: string;
  subtype?: string;
  files?: SlackFile[];
}

export function classifySlackEvent(event: SlackInboundEvent, cfg: SlackConfig, botUserId: string) {
  if (event.type !== "message" && event.type !== "app_mention") return null;
  if (!event.channel || !event.ts || !event.user || event.user === botUserId || event.bot_id !== undefined) {
    return null;
  }
  if (event.subtype !== undefined && event.subtype !== "file_share") return null;

  // app_mention events don't include channel_type.
  const channelType = event.channel_type ?? event.channel[0];
  const direct = channelType === "im" || channelType === "D";
  const group = channelType === "group" || channelType === "mpim" || channelType === "G";
  const rule = Object.hasOwn(cfg.channels, event.channel) ? cfg.channels[event.channel] : undefined;
  const defaults = cfg.channels["*"];
  const threadTs = event.thread_ts ?? (!direct && (rule?.replyInThreads ?? defaults?.replyInThreads ?? cfg.replyInThreads)
    ? event.ts : undefined);
  const principal: Principal = {
    channel: "slack",
    channelId: event.channel,
    userId: event.user,
    threadTs,
    chatType: direct ? "direct" : group ? "group" : "channel",
  };

  const policy = direct ? cfg.dmPolicy : cfg.groupPolicy;
  if (policy === "disabled" || (rule?.enabled ?? defaults?.enabled) === false) return null;
  // Group allowlists name the permitted rooms; room rules can narrow senders further.
  if (policy === "allowlist" && !direct && !rule) return null;
  const allowFrom = rule?.allowFrom ?? defaults?.allowFrom ?? (policy === "allowlist" ? cfg.allowFrom : undefined);
  if (allowFrom && !matchesPrincipalList(allowFrom, principal)) return null;

  const mention = `<@${botUserId}>`;
  const text = event.text ?? "";
  if ((rule?.requireMention ?? defaults?.requireMention) && event.type !== "app_mention" && !text.includes(mention)) {
    return null;
  }
  const prompt = botUserId
    ? text.replaceAll(` ${mention} `, " ").replaceAll(mention, "").trim()
    : text.trim();
  if (!prompt && !event.files?.length) return null;

  const key = `slack:${direct ? "dm" : "channel"}:${event.channel}`;
  return { conversationKey: threadTs ? `${key}:thread:${threadTs}` : key, principal, prompt };
}
