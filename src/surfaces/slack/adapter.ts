import { SocketModeClient } from "@slack/socket-mode";
import { WebClient } from "@slack/web-api";
import type { OodaEngine } from "../../core/engine.ts";
import type { HarnessEventBus, HarnessEventMap } from "../../core/events.ts";
import { KeyedQueue } from "../../core/queue.ts";
import type { StateDb } from "../../store/db.ts";
import type { ChildRunRecord, InboundImage, OodaConfig, Principal, SlackConfig, TurnEvent } from "../../types.ts";
import { classifySlackEvent, type SlackInboundEvent } from "./classify.ts";
import { markdownToSlack } from "./mrkdwn.ts";
import { boundedText, downloadSlackFile, observeSlackToolDeliveries, plainSection, type SlackBlocks, type SlackToolClient } from "./tools.ts";

const SLACK_CHUNK = 3900;
const PRESENCE_NUDGE = "[System: Still working — post a brief progress update for the user in Slack if helpful.]";

function splitSlackText(text: string): string[] {
  const chunks: string[] = [];
  while (text.length > SLACK_CHUNK) {
    const window = text.slice(0, SLACK_CHUNK);
    const floor = Math.floor(SLACK_CHUNK * 0.75);
    const newline = window.lastIndexOf("\n") + 1;
    const space = window.lastIndexOf(" ") + 1;
    let end = newline >= floor ? newline : space >= floor ? space : SLACK_CHUNK;
    if (/[\uD800-\uDBFF]/.test(window[end - 1])) end--;
    chunks.push(text.slice(0, end));
    text = text.slice(end);
  }
  if (text) chunks.push(text);
  return chunks;
}

type SocketEventName = "message" | "app_mention";
interface SocketEnvelope {
  ack: () => Promise<void>;
  event: SlackInboundEvent;
}

interface SlackSocket {
  on(name: SocketEventName, handler: (args: SocketEnvelope) => void): unknown;
  off(name: SocketEventName, handler: (args: SocketEnvelope) => void): unknown;
  start(): Promise<unknown>;
  disconnect(): Promise<void>;
}

interface SlackWebClient extends SlackToolClient {
  auth: Pick<WebClient["auth"], "test">;
  reactions: SlackToolClient["reactions"] & Pick<WebClient["reactions"], "remove">;
}

interface SlackAdapterOptions {
  webClient?: SlackWebClient;
  socketClient?: SlackSocket;
}

interface ReplyDelivery {
  post(text: string): Promise<string>;
  update(ts: string, text: string): Promise<void>;
  delete(ts: string): Promise<void>;
}

type ToolCounts = Map<string, { done: number; failed: number }>;

function countTool(tools: ToolCounts, name: string, isError?: boolean): void {
  const count = tools.get(name) ?? { done: 0, failed: 0 };
  count.done++;
  if (isError) count.failed++;
  tools.set(name, count);
}

function toolCounts(tools: ToolCounts): string {
  return Array.from(tools, ([name, { done, failed }]) => `${name} ×${done}${failed ? ` (${failed} failed)` : ""}`).join(" · ");
}

/** Owns one reply's posted segments, with at most one write in flight. */
class SlackReply {
  private readonly posted: { ts: string; text: string }[] = [];
  private readonly active = new Map<string, string>();
  private readonly completed: ToolCounts = new Map();
  private buffer = "";
  private timer?: NodeJS.Timeout;
  private inFlight?: Promise<void>;
  private dirty = false;
  private finished = false;
  private nextFlushAt = 0;
  private readonly cfg: SlackConfig;
  private readonly delivery: ReplyDelivery;

  constructor(cfg: SlackConfig, delivery: ReplyDelivery) {
    this.cfg = cfg;
    this.delivery = delivery;
  }

  onEvent(event: TurnEvent): void {
    if (this.finished) return;
    if (event.type === "delta" && this.cfg.streamEdits) {
      this.buffer += event.text;
    } else if (event.type === "tool_start" && this.cfg.progressCards) {
      this.active.set(event.toolCallId, event.toolName);
    } else if (event.type === "tool_end" && this.cfg.progressCards) {
      this.active.delete(event.toolCallId);
      countTool(this.completed, event.toolName, event.isError);
    } else {
      return;
    }
    this.dirty = true;
    this.schedule();
  }

  private progress(): string {
    const active = this.active.size ? `Running: ${[...new Set(this.active.values())].join(", ")}` : "";
    const completed = this.completed.size ? `Completed: ${toolCounts(this.completed)}` : "";
    return boundedText([active, completed].filter(Boolean).join(" | "), 500);
  }

  private schedule(): void {
    if (this.finished || !this.dirty || this.timer || this.inFlight) return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.dirty = false;
      const text = [this.buffer, this.progress()].filter((part) => part.trim()).join("\n\n");
      this.inFlight = this.render(text)
        .catch((err: unknown) => console.error("[slack] live reply failed:", err))
        .finally(() => {
          this.nextFlushAt = Date.now() + this.cfg.streamThrottleMs;
          this.inFlight = undefined;
          this.schedule();
        });
    }, Math.max(0, this.nextFlushAt - Date.now()));
    this.timer.unref();
  }

  async finish(text: string): Promise<void> {
    this.finished = true;
    clearTimeout(this.timer);
    await this.inFlight;
    this.active.clear();
    await this.render(text.trim() ? text : this.progress());
  }

  private async render(text: string): Promise<void> {
    const chunks = splitSlackText(this.cfg.formatMrkdwn ? markdownToSlack(text) : text);
    for (const [i, chunk] of chunks.entries()) {
      const posted = this.posted[i];
      if (posted) {
        if (chunk === posted.text) continue;
        await this.delivery.update(posted.ts, chunk);
        posted.text = chunk;
      } else {
        this.posted.push({ ts: await this.delivery.post(chunk), text: chunk });
      }
    }
    while (this.posted.length > chunks.length) {
      await this.delivery.delete(this.posted[this.posted.length - 1].ts);
      this.posted.pop();
    }
  }
}

interface ChildCard {
  child: ChildRunRecord;
  tools: ToolCounts;
  note?: string;
  ended?: boolean;
}

export class SlackAdapter {
  readonly webClient: SlackWebClient;
  private socket?: SlackSocket;
  private readonly config: OodaConfig;
  private readonly db: StateDb;
  private readonly engine: OodaEngine;
  private readonly bus: HarnessEventBus;
  private readonly senderNames = new Map<string, Promise<string>>();
  private readonly subscriptions: (() => void)[] = [];
  private readonly pending = new Set<Promise<void>>();
  // Keep attachment and sender resolution ordered without blocking live steering on reply delivery.
  private readonly ingress = new KeyedQueue();
  private readonly turns = new KeyedQueue();
  private readonly childQueue = new KeyedQueue();
  private readonly childCards = new Map<string, ChildCard>();
  private botUserId?: string;
  private botId?: string;

  constructor(cfg: OodaConfig, db: StateDb, engine: OodaEngine, bus: HarnessEventBus, options: SlackAdapterOptions = {}) {
    this.config = cfg;
    this.db = db;
    this.engine = engine;
    this.bus = bus;
    this.webClient = options.webClient ?? new WebClient(this.cfg.botToken);
    this.socket = options.socketClient;
  }

  private get cfg(): SlackConfig {
    return this.config.slack;
  }

  async start(): Promise<void> {
    if (!this.cfg.enabled || this.botUserId) return;
    const socket = (this.socket ??= new SocketModeClient({ appToken: this.cfg.appToken }));
    const auth = await this.webClient.auth.test();
    if (!auth.user_id) throw new Error("Slack auth.test did not return a bot user ID");
    this.botUserId = auth.user_id;
    this.botId = auth.bot_id;
    socket.on("message", this.onSocketEvent);
    socket.on("app_mention", this.onSocketEvent);
    this.subscriptions.push(observeSlackToolDeliveries(this.webClient, (channel, threadTs, messageTs) => {
      this.sent(channel, threadTs, messageTs);
    }));
    this.subscriptions.push(
      this.bus.on("child.spawned", ({ child }) => {
        if (this.cfg.subagentCards) this.spawnChildCard(child);
      }),
      this.bus.on("child.progress", (event) => {
        if (this.cfg.subagentCards) this.progressChildCard(event);
      }),
      this.bus.on("child.ended", ({ child }) => {
        if (this.cfg.subagentCards || this.childCards.has(child.runId)) this.endChildCard(child);
      }),
    );
    try {
      await socket.start();
    } catch (err) {
      await this.stop();
      throw err;
    }
  }

  async stop(): Promise<void> {
    if (!this.botUserId || !this.socket) return;
    this.botUserId = undefined;
    this.botId = undefined;
    this.socket.off("message", this.onSocketEvent);
    this.socket.off("app_mention", this.onSocketEvent);
    try {
      await this.socket.disconnect();
    } finally {
      while (this.pending.size) await Promise.all(this.pending);
      for (const unsubscribe of this.subscriptions.splice(0)) unsubscribe();
      this.childCards.clear();
    }
  }

  async postMessage(channel: string, text: string, threadTs?: string): Promise<void> {
    if (!text.trim()) return;
    for (const chunk of splitSlackText(this.cfg.formatMrkdwn ? markdownToSlack(text) : text)) {
      await this.post(channel, chunk, threadTs);
    }
  }

  private sent(channelId: string, threadTs?: string, messageTs?: string, conversationKey?: string): void {
    this.bus.emit("channel.message_sent", { channel: "slack", channelId, threadTs, messageTs, conversationKey });
  }

  private async post(channel: string, text: string, threadTs?: string, blocks?: SlackBlocks, conversationKey?: string): Promise<string> {
    const result = await this.webClient.chat.postMessage({ channel, text, thread_ts: threadTs, blocks });
    if (!result.ok || !result.ts) throw new Error("Slack postMessage did not return a message timestamp");
    this.sent(channel, threadTs, result.ts, conversationKey);
    return result.ts;
  }

  private async update(channel: string, ts: string, text: string, threadTs?: string, blocks?: SlackBlocks, conversationKey?: string): Promise<void> {
    const result = await this.webClient.chat.update({ channel, ts, text, blocks });
    if (!result.ok) throw new Error("Slack update failed");
    this.sent(channel, threadTs, ts, conversationKey);
  }

  private track(promise: Promise<void>, description: string): void {
    const task = promise.catch((err: unknown) => console.error(`[slack] ${description}:`, err));
    this.pending.add(task);
    void task.then(() => this.pending.delete(task));
  }

  private readonly onSocketEvent = ({ ack, event }: SocketEnvelope): void => {
    this.track(this.receive(ack, event), "event handling failed");
  };

  private async receive(ack: () => Promise<void>, event: SlackInboundEvent): Promise<void> {
    const { botUserId, botId } = this;
    await ack();
    if (!botUserId) return;
    const cfg = this.cfg;
    const inbound = classifySlackEvent(event, cfg, botUserId, botId);
    if (!inbound || !this.db.claimIngressEvent(`slack:${event.channel}:${event.ts}`)) return;
    const { conversationKey, principal } = inbound;
    await this.ingress.enqueue(conversationKey, async () => {
      const { sessionId } = this.engine.getOrCreateSession({ conversationKey, principal });
      const attachments: string[] = [];
      const images: InboundImage[] = [];
      for (const file of event.files ?? []) {
        try {
          const { localPath, name, mimeType, data } = await downloadSlackFile(cfg, file, sessionId);
          attachments.push(`[Attached file: ${localPath} (${name}, ${mimeType})]`);
          if (mimeType.startsWith("image/")) images.push({ data: data.toString("base64"), mimeType });
        } catch {
          attachments.push(`[Slack attachment unavailable: ${file.name ?? "unnamed file"}]`);
        }
      }
      const text = [inbound.prompt, ...attachments].filter(Boolean).join("\n");
      let prompt = text;
      if (cfg.labelSenders && principal.userId) {
        principal.userName = await this.senderName(principal.userId);
        prompt = `From: ${principal.userName} (${principal.userId})\n${text}`;
      }
      this.bus.emit("channel.message_received", { principal, conversationKey, text, messageTs: event.ts });

      if (cfg.queueMode === "steer" && this.engine.isRunning(sessionId) && await this.engine.steer(sessionId, prompt)) return;
      this.track(this.turns.enqueue(conversationKey, () => this.runReply(
        cfg, event, { conversationKey, principal, prompt, images: images.length ? images : undefined }, sessionId,
      )), "turn failed");
    });
  }

  private async runReply(
    cfg: SlackConfig, event: SlackInboundEvent, request: Parameters<OodaEngine["runTurn"]>[0], sessionId: string,
  ): Promise<void> {
    const { conversationKey, principal } = request;
    const reaction = cfg.ackReaction?.trim().replace(/^:|:$/g, "");
    const added = reaction ? this.react("add", event, reaction) : undefined;
    try {
      const reply = new SlackReply(cfg, {
        post: (body) => this.post(event.channel, body, principal.threadTs, undefined, conversationKey),
        update: (ts, body) => this.update(event.channel, ts, body, principal.threadTs, undefined, conversationKey),
        delete: async (ts) => {
          const result = await this.webClient.chat.delete({ channel: event.channel, ts });
          if (!result.ok) throw new Error("Slack delete failed");
        },
      });
      const stopPresence = this.turnPresence(cfg, sessionId, principal);
      let finalText: string;
      try {
        const result = await this.engine.runTurn({
          ...request,
          onEvent: (turnEvent) => reply.onEvent(turnEvent),
        });
        finalText = result.text || (result.aborted ? "Turn cancelled." : "");
      } catch (err) {
        await reply.finish("Could not complete this turn.");
        throw err;
      } finally {
        stopPresence();
      }
      await reply.finish(finalText);
    } finally {
      if (reaction) {
        await added;
        await this.react("remove", event, reaction);
      }
    }
  }

  private async react(action: "add" | "remove", event: SlackInboundEvent, name: string): Promise<void> {
    try {
      const response = await this.webClient.reactions[action]({ channel: event.channel, timestamp: event.ts, name });
      if (!response.ok) this.logReactionError(action, response.error);
    } catch (err) {
      const failure = err as { data?: { error?: string }; message?: string } | null | undefined;
      this.logReactionError(action, failure?.data?.error ?? failure?.message);
    }
  }

  private logReactionError(action: "add" | "remove", error?: string): void {
    if (error === "already_reacted" || error === "no_reaction" || error === "missing_scope") return;
    console.error(`[slack] reactions.${action} failed:`, error);
  }

  private senderName(userId: string): Promise<string> {
    const cached = this.senderNames.get(userId);
    if (cached) return cached;
    const name = this.webClient.users.info({ user: userId }).then(({ ok, user }) => {
      if (!ok) throw new Error("Slack users.info failed");
      return [user?.profile?.display_name, user?.real_name, user?.profile?.real_name, user?.name]
        .find((value) => value?.trim())?.replace(/\s+/g, " ").trim() ?? userId;
    }).catch(() => {
      this.senderNames.delete(userId);
      return userId;
    });
    this.senderNames.set(userId, name);
    return name;
  }

  private turnPresence(cfg: SlackConfig, sessionId: string, principal: Principal): () => void {
    const interval = cfg.turnPresenceSec * 1000;
    if (!(interval > 0)) return () => {};
    let started = false;
    let timer: NodeJS.Timeout | undefined;
    const arm = () => {
      clearTimeout(timer);
      timer = setTimeout(() => {
        void this.engine.steer(sessionId, PRESENCE_NUDGE)
          .catch((err: unknown) => console.error("[slack] presence nudge failed:", err));
      }, interval);
      timer.unref();
    };
    const offStart = this.bus.on("turn.started", (event) => {
      // The engine carries this request's principal through its queue unchanged.
      if (event.sessionId === sessionId && event.principal === principal) {
        started = true;
        arm();
      }
    });
    const offSend = this.bus.on("channel.message_sent", (event) => {
      if (started && event.channel === "slack" && event.channelId === principal.channelId && event.threadTs === principal.threadTs) arm();
    });
    return () => {
      clearTimeout(timer);
      offStart();
      offSend();
    };
  }

  private spawnChildCard(child: ChildRunRecord): void {
    if (!child.slackChannel || this.childCards.has(child.runId)) return;
    const card: ChildCard = { child, tools: new Map() };
    this.childCards.set(child.runId, card);
    this.queueChildCard(card);
  }

  private progressChildCard(event: HarnessEventMap["child.progress"]): void {
    let card = this.childCards.get(event.runId);
    if (!card) {
      const child = this.db.getChildRun(event.runId);
      if (!child?.slackChannel || child.status !== "running") return;
      card = { child, tools: new Map() };
      this.childCards.set(event.runId, card);
    }
    if (card.ended || (!event.toolName && !event.statusText)) return;
    if (event.toolName) countTool(card.tools, event.toolName, event.isError);
    if (event.statusText) card.note = event.statusText;
    this.queueChildCard(card);
  }

  private endChildCard(child: ChildRunRecord): void {
    if (!child.slackChannel) return;
    const card: ChildCard = this.childCards.get(child.runId) ?? { child, tools: new Map() };
    if (card.ended) return;
    card.ended = true;
    card.child = { ...child, slackCardTs: child.slackCardTs ?? card.child.slackCardTs };
    this.childCards.set(child.runId, card);
    this.queueChildCard(card);
  }

  private queueChildCard(card: ChildCard): void {
    const { child, tools, note, ended } = card;
    const channel = child.slackChannel;
    if (!channel) return;
    const threadTs = child.slackThreadTs ?? undefined;
    const heading = `${boundedText(child.label, 180)} — ${child.status}`;
    const counts = tools.size ? `Tools: ${boundedText(toolCounts(tools), 650)}` : "";
    const summary = ended ? child.resultText || child.error : note;
    const body = [counts, summary ? boundedText(summary, 1400) : ""].filter(Boolean).join("\n");
    const blocks = [plainSection(heading), ...(body ? [plainSection(body)] : [])];
    const text = [heading, body].filter(Boolean).join("\n");
    const task = this.childQueue.enqueue(child.runId, async () => {
      try {
        const ts = card.child.slackCardTs ?? this.db.getChildRun(child.runId)?.slackCardTs;
        if (ts) {
          await this.update(channel, ts, text, threadTs, blocks);
        } else {
          const slackCardTs = await this.post(channel, text, threadTs, blocks);
          card.child.slackCardTs = slackCardTs;
          // The child may have completed while the Slack post was in flight.
          const current = this.db.getChildRun(child.runId) ?? card.child;
          this.db.upsertChildRun({ ...current, slackCardTs });
        }
      } finally {
        if (ended) this.childCards.delete(child.runId);
      }
    });
    this.track(task, "child card delivery failed");
  }
}
