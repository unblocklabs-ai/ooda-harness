import { setTimeout as delay } from "node:timers/promises";
import { parseRetryAfterMs } from "../core/failover.ts";
import { isDuration, MAX_TIMER_MS, startTimer } from "../core/timer.ts";
import type { ChatType } from "@unblocklabs/ooda-sdk";
import { obj, str } from "./openclaw-config.ts";
import type { TranscriptWindow } from "./openclaw-transcripts.ts";

type SlackType = Exclude<ChatType, "internal">;
export type SlackResolver = (channelId: string) => Promise<SlackType | undefined>;

export type SlackOptions = { token?: string; fetch?: typeof fetch; totalTimeoutMs?: number; requestTimeoutMs?: number };

function timeout(value: string | undefined, fallback: number) {
  const ms = Number(value);
  return value?.trim() && isDuration(ms) ? ms : fallback;
}

function slackResolver(options: SlackOptions, signal: AbortSignal): SlackResolver | undefined {
  const token = options.token ?? process.env.SLACK_BOT_TOKEN;
  if (!token) return;
  const request = options.fetch ?? fetch;
  const requestMs = options.requestTimeoutMs ?? timeout(process.env.OODA_MIGRATE_SLACK_REQUEST_TIMEOUT_MS, 30_000);
  return async channelId => {
    while (!signal.aborted) {
      const attempt = new AbortController();
      const cancel = requestMs ? startTimer(requestMs, () => attempt.abort()) : undefined;
      let retryMs: number | undefined;
      try {
        const response = await request(`https://slack.com/api/conversations.info?channel=${encodeURIComponent(channelId)}`, {
          headers: { Authorization: `Bearer ${token}` }, redirect: "error", signal: AbortSignal.any([signal, attempt.signal]),
        });
        if (response.ok) {
          const data = obj(await response.json());
          const channel = obj(data.channel);
          if (data.ok !== true || channel.id !== channelId) return;
          if (channel.is_im) return "direct";
          if (channel.is_mpim || channel.is_private || channel.is_group) return "group";
          if (channel.is_private === false) return "channel";
          return;
        }
        await response.body?.cancel();
        if (response.status !== 429) return;
        retryMs = parseRetryAfterMs(response.headers.get("retry-after"));
        if (!isDuration(retryMs)) return;
      } finally { cancel?.(); }
      // Slack rate limits the method across channels. Only the overall budget runs during the wait.
      do {
        await delay(Math.min(retryMs, MAX_TIMER_MS), undefined, { signal });
        retryMs -= MAX_TIMER_MS;
      } while (retryMs > 0);
    }
  };
}

/** Resolve once per channel, outside the database lock. Never propagate Slack errors or credentials. */
export async function resolveSlackChannels(ids: Set<string>, options: SlackResolver | SlackOptions = {}) {
  const types = new Map<string, SlackType>();
  const pass = new AbortController();
  const resolve = typeof options === "function" ? options : slackResolver(options, pass.signal);
  if (!resolve || !ids.size) return types;
  const totalMs = typeof options === "function" ? 0 : options.totalTimeoutMs ?? timeout(process.env.OODA_MIGRATE_SLACK_TOTAL_TIMEOUT_MS, 300_000);
  const cancel = totalMs ? startTimer(totalMs, () => pass.abort()) : undefined;
  try {
    for (const id of ids) {
      if (pass.signal.aborted) break;
      try {
        const type = await resolve(id);
        if (type) types.set(id, type);
      } catch { /* Network, timeout or token failure. Keep the offline classification. */ }
    }
    return types;
  } finally { cancel?.(); }
}

export function audience({ key, conversation: c, window: w, messages }: TranscriptWindow, types?: ReadonlyMap<string, SlackType>) {
  const route = key.replace(/^(?:session:)?agent:[^:]+:/i, "");
  const lane = /^(?:cron|heartbeat|subagent)(?:$|:)/i.test(route) ? "cron" : /^cli(?:$|:)/i.test(route) ? "cli" : "user";
  const match = /^([^:]+):(?:([^:]+):)?(direct|dm|channel|group):(.+?)(?::thread:(.+))?$/i.exec(route);
  const medium = (str(w.channel) ?? str(c.channel) ?? match?.[1] ?? (lane === "user" ? "openclaw" : lane)).toLowerCase();
  const slack = medium === "slack";
  const accountId = str(w.account_id) ?? str(c.account_id) ?? match?.[2] ?? (slack ? "default" : null);
  const label = str(c.label) ?? str(w.display_name) ?? null;
  const threadId = str(c.thread_id) ?? match?.[5] ?? null;
  const kind = str(c.kind) ?? str(w.chat_type) ?? match?.[3].toLowerCase();
  let chatType: ChatType = kind === "dm" || kind === "direct" ? "direct" : kind === "group" || kind === "channel" ? kind : "internal";
  const peer = str(c.native_direct_user_id) ?? str(c.native_peer_id) ?? str(c.peer_id);
  let nativeChannelId = str(c.native_channel_id) ?? (chatType !== "direct" ? peer ?? match?.[4] : null) ?? null;
  let nativePeerId = peer ?? (chatType === "direct" ? match?.[4] : null) ?? null;
  if (slack) {
    const ids = [str(c.native_channel_id), peer, match?.[4], str(c.delivery_target)]
      .map(id => id?.replace(/^(?:slack:)?(?:channel:|user:)?/i, "").toUpperCase());
    nativeChannelId = ids.find(id => id && /^[CGD][A-Z0-9]*\d[A-Z0-9]*$/.test(id)) ?? null;
    if (nativeChannelId?.startsWith("D")) chatType = "direct";
    // Slack uses C IDs for private channels too. Only a verified lookup can establish public visibility.
    else if (chatType !== "direct" && chatType !== "internal") chatType = (nativeChannelId ? types?.get(nativeChannelId) : undefined) ?? "group";
    else if (nativeChannelId) chatType = types?.get(nativeChannelId) ?? "group";
    nativePeerId = chatType === "direct"
      ? ids.find(id => id && /^[UW][A-Z0-9]*\d[A-Z0-9]*$/.test(id)) ?? messages.find(m => m.role === "user" && !m.isBot && m.senderId)?.senderId?.toUpperCase() ?? null
      : null;
  }
  return { lane, medium, accountId, chatType, nativeChannelId, nativePeerId, label, threadId };
}
