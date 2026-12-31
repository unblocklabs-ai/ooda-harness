import fs from "node:fs";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { errorMessage } from "../core/errors.ts";
import { normalizeIdentityHandle } from "../identities.ts";
import { hostReach } from "../tool-policy.ts";
import type { Check } from "./checks.ts";

export type Raw = Record<string, unknown>;
export const configModes = ["fill", "replace", "off"] as const;
type ConfigMode = typeof configModes[number];
export const recallScopes = ["all", "audience", "thread"] as const;

export type ConfigPlan = {
  /** The authored ooda.json with every migrated setting applied; `${VAR}` expressions stay verbatim. */
  raw: Raw;
  /** Dotted path to the value written there. */
  changes: Record<string, unknown>;
  /** Paths where ooda.json already disagrees with OpenClaw and wins (`fill`). */
  kept: string[];
  warnings: string[];
  /** Mapped config for a plugin that ooda.json does not list yet. */
  unplaced: Record<string, Raw>;
};

type Options = {
  mode: ConfigMode; browserProfiles?: Raw; workspace?: string; sessionRecall?: string; coreTools: ReadonlySet<string>;
  mapModel: (ref: string, notes: string[]) => string; mapTool: (name: string) => string;
};

export const obj = (value: unknown): Raw => value && typeof value === "object" && !Array.isArray(value) ? value as Raw : {};
export const str = (value: unknown) => typeof value === "string" && value.trim() ? value : undefined;
const list = (value: unknown): string[] | undefined => Array.isArray(value) ? value.map((item) => String(item).trim()).filter(Boolean) : undefined;
const defined = (value: Raw): Raw => Object.fromEntries(Object.entries(value).filter(([, item]) => item !== undefined));
const pick = (value: Raw, keys: string[]): Raw => defined(Object.fromEntries(keys.map((key) => [key, value[key]])));
const isOpen = (value: unknown) => !Array.isArray(value) || value.includes("*");

export function readOpenClawConfig(openclawDir: string): { config?: Raw; check?: Check } {
  const file = path.join(openclawDir, "openclaw.json");
  try { return { config: obj(JSON.parse(fs.readFileSync(file, "utf8"))) }; }
  catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return {};
    // A SyntaxError can quote the file, which holds inline tokens.
    return { check: { id: "openclaw-config", status: "fail", detail: `${file}: ${err instanceof SyntaxError ? `invalid JSON (${err.name})` : errorMessage(err)}` } };
  }
}

/** `U…`, `slack:U…`, `user:U…`, `<@U…>` and `team:T…:user:U…` all name one Slack user. */
const slackUser = /^(?:slack:)?(?:team:([TE][A-Z0-9]+):)?(?:user:)?(?:<@)?([UW][A-Z0-9]+)>?$/;

/** The canonical handle for an owner entry; a Slack user stays a bare ID while the workspace is unknown. */
export function canonicalHandle(entry: string, workspace?: string): string | undefined {
  const text = entry.trim();
  const slack = slackUser.exec(text);
  if (slack) {
    const team = slack[1] ?? workspace;
    return team ? `slack:${team}:${slack[2]}` : slack[2];
  }
  try { return normalizeIdentityHandle(text.startsWith("+") ? `imessage:${text}` : text); }
  catch { return undefined; }
}

const canonicalList = (entries: unknown, workspace?: string): string[] =>
  [...new Set((list(entries) ?? []).map((entry) => canonicalHandle(entry, workspace)).filter((entry) => entry !== undefined))];

/** The one Slack workspace that the authored handles and OpenClaw's `team:T…:user:U…` references agree on. */
export function findSlackWorkspace(raw: Raw, openclaw: Raw | undefined): string | undefined {
  const handles = [...list(obj(raw.identities).owner) ?? [], ...list(obj(raw.permissions).admin) ?? []];
  const found = new Set([
    ...handles.map((handle) => /^slack:([TE][A-Z0-9]*):[UW]/i.exec(handle)?.[1].toUpperCase()).filter((id) => id !== undefined),
    ...[...JSON.stringify(openclaw ?? {}).matchAll(/\bteam:([TE][A-Z0-9]+):user:/g)].map((match) => match[1]),
  ]);
  return found.size === 1 ? [...found][0] : undefined;
}

/** `identities.owner` only loads canonical handles: expand bare Slack IDs, or move them to permissions.admin, which accepts them. */
function normalizeOwners(plan: ConfigPlan, workspace: string | undefined): void {
  const identities = obj(plan.raw.identities);
  const authored = list(identities.owner);
  if (!authored?.some((entry) => slackUser.test(entry))) return;
  const handles = authored.map((entry) => canonicalHandle(entry, workspace) ?? entry);
  const bare = handles.filter((handle) => slackUser.test(handle));
  const owner = handles.filter((handle) => !slackUser.test(handle));
  plan.raw.identities = { ...identities, owner };
  plan.changes["identities.owner"] = owner;
  if (!bare.length) return;
  const permissions = obj(plan.raw.permissions);
  plan.raw.permissions = { ...permissions, admin: [...new Set([...list(permissions.admin) ?? [], ...bare])] };
  plan.changes["permissions.admin"] = obj(plan.raw.permissions).admin;
  plan.warnings.push(`identities.owner needs slack:<workspace>:<user>; moved ${bare.join(", ")} to permissions.admin (pass --slack-workspace to keep them as owners)`);
}

function merge(plan: ConfigPlan, target: Raw, source: Raw, at: string, replace: boolean): void {
  for (const [key, value] of Object.entries(source)) {
    if (value === undefined || key === "__proto__") continue;
    const where = `${at}.${key}`;
    const current = Object.hasOwn(target, key) ? target[key] : undefined;
    if (isDeepStrictEqual(current, value)) continue;
    if (current && value && typeof current === "object" && typeof value === "object" && !Array.isArray(current) && !Array.isArray(value)) {
      merge(plan, current as Raw, value as Raw, where, replace);
    } else if (current === undefined || replace) target[key] = plan.changes[where] = value;
    else plan.kept.push(where);
  }
}

/** Command permission is not owner authority. Only explicit owners and configured admins get host access. */
function planAccess(plan: ConfigPlan, openclaw: Raw, { workspace, mode, coreTools, mapTool }: Options): void {
  const { raw, changes, warnings } = plan;
  if (raw.controlBundle) return void warnings.push("access rules come from the control bundle; none were generated");
  const set = (section: Raw, key: string, value: unknown, where: string) => {
    if (!isDeepStrictEqual(section[key], value)) section[key] = changes[where] = value;
  };
  const commands = obj(openclaw.commands);
  const slack = obj(obj(openclaw.channels).slack);
  const owners = canonicalList(commands.ownerAllowFrom, workspace);
  const permissions = raw.permissions = { ...obj(raw.permissions) };
  const authored = (list(permissions.admin) ?? []).map((entry) => canonicalHandle(entry, workspace) ?? entry);
  const extra = owners.length ? authored.filter((entry) => !owners.includes(entry)) : [];
  const admin = mode === "replace" && owners.length ? owners : [...new Set([...authored, ...owners])];
  if (admin.length) set(permissions, "admin", admin, "permissions.admin");
  if (extra.length) warnings.push(`permissions.admin ${mode === "replace" ? "dropped" : "keeps"} ${extra.join(", ")}: not an OpenClaw owner`);
  const configuredOwner = list(obj(raw.identities).owner) ?? [];
  if (admin.length === 1 && admin[0].includes(":") && !configuredOwner.length) {
    raw.identities = { ...obj(raw.identities), owner: admin };
    changes["identities.owner"] = admin;
  }

  const commandUsers = canonicalList(Object.entries(obj(commands.allowFrom)).flatMap(([medium, entries]) =>
    (list(entries) ?? []).map((entry) => medium === "imessage" && !entry.includes(":") ? `imessage:${entry}` : entry)), workspace);
  const trusted = [...new Set([...configuredOwner, ...admin])];
  if (!trusted.length) {
    warnings.push("no OpenClaw owner or configured admin found; set permissions.admin before importing jobs");
    if (!commandUsers.length) return;
  }
  const cron = permissions.cron = { ...obj(permissions.cron) };
  for (const key of ["allowFrom", "allowCommandPayload", "manageAll"]) {
    const who = key === "allowFrom" && !trusted.length ? commandUsers : trusted;
    if (isOpen(cron[key])) set(cron, key, who, `permissions.cron.${key}`);
  }

  const policies = raw.toolPolicies = { ...obj(raw.toolPolicies) };
  if (raw.toolAccess === undefined) {
    let member = "openclaw-member";
    for (let i = 2; Object.hasOwn(policies, member); i++) member = `openclaw-member-${i}`;
    set(policies, member, { allow: ["*"], deny: [...hostReach].sort() }, `toolPolicies.${member}`);
    // person:_owner covers owners outside permissions.admin; their bare handles would log a non-owner warning at every start.
    const who = configuredOwner.some((entry) => !admin.includes(entry)) ? [...admin, "person:_owner"] : trusted;
    raw.toolAccess = changes.toolAccess = [...who.length ? [{ who, policy: "full" }] : [], { who: ["*"], policy: member }];
    // These lanes had every tool; under toolAccess an unassigned lane gets none.
    const heartbeat = obj(obj(raw.cron).heartbeat);
    if (heartbeat.policyName === undefined) {
      raw.cron = { ...obj(raw.cron), heartbeat: { ...heartbeat, policyName: "full" } };
      changes["cron.heartbeat.policyName"] = "full";
    }
    const api = raw.api = { ...obj(raw.api) };
    if (api.policyName === undefined) set(api, "policyName", "full", "api.policyName");
  }
  // OpenClaw's per-channel tool lists cap everyone in that channel, as a surface ceiling does.
  const seenChannels = new Set<string>();
  const ceilings = Object.entries(obj(slack.channels)).flatMap(([channel, value]) => {
    const tools = obj(obj(value).tools);
    if (!tools.allow && !tools.deny) return [];
    const id = channel.toUpperCase();
    if (/^[cg][a-z]+$/.test(channel)) {
      warnings.push(`channels.slack.channels.${channel}.tools: ambiguous channel name or ID, applying ceiling to ${id}`);
    } else if (id !== "*" && (!/^[CG][A-Z0-9]+$/.test(id) || (channel !== id && !/\d/.test(id)))) {
      warnings.push(`channels.slack.channels.${channel}.tools: skipped ceiling, expected a Slack channel ID or *`);
      return [];
    }
    if (seenChannels.has(id)) return [];
    seenChannels.add(id);
    const names = (value: unknown) => (list(value) ?? []).map(mapTool);
    const valid = (name: string) => name === "*" || /^[A-Za-z0-9_-]{1,64}$/.test(name);
    const allow = tools.allow ? names(tools.allow) : ["*"];
    // An unknown exact deny stops the daemon at boot, so only core names are written.
    const deny = names(tools.deny).filter((name) => coreTools.has(name));
    const dropped = [...allow.filter((name) => !valid(name)), ...names(tools.deny).filter((name) => !deny.includes(name))];
    if (dropped.length) warnings.push(`channels.slack.channels.${channel}.tools: no OODA selector for ${dropped.join(", ")}`);
    const policy = `openclaw-${id === "*" ? "all-channels" : id}`;
    if (!Object.hasOwn(policies, policy)) set(policies, policy, { allow: allow.filter(valid), ...deny.length && { deny } }, `toolPolicies.${policy}`);
    return [{ where: [`slack:channel:${id}`], policy }];
  });
  if (ceilings.length && raw.surfaceCeilings === undefined) raw.surfaceCeilings = changes.surfaceCeilings = ceilings;
  if (!Object.keys(policies).length) delete raw.toolPolicies;
}

const slackIds = (value: unknown) => list(value)?.map((entry) => slackUser.exec(entry)?.[2] ?? entry);
const policy = (value: unknown, where: string, warnings: string[]) => {
  if (value === "pairing") warnings.push(`${where} "pairing" became "allowlist"; add already-paired users to allowFrom`);
  return value === "pairing" ? "allowlist" : value;
};
const unmapped = (source: Raw, handled: string[], where: string, warnings: string[]) => {
  const keys = Object.keys(source).filter((key) => !handled.includes(key));
  if (keys.length) warnings.push(`${where}: no ooda equivalent for ${keys.join(", ")}`);
};

function mapSlack(slack: Raw, models: Raw, { mapModel, mode }: Options, warnings: string[], authored: Raw): Raw {
  const at = "channels.slack";
  const wake = (source: Raw) => {
    const implicit = obj(source.implicitMentions).threadParticipation;
    // OODA's participating-thread wake is OpenClaw's implicit mention; either switch turns it off.
    if (source.requireMentionInBotThreads === true || implicit === false) return false;
    return source.requireMentionInBotThreads === false || implicit === true ? true : undefined;
  };
  const defaults = obj(obj(slack.channels)["*"]);
  const groupPolicy = slack.groupPolicy ?? "allowlist";
  const root = { requireMention: slack.requireMention ?? true, wake: wake(slack) ?? true };
  const bots = (value: unknown, where: string, id?: string, rule?: Raw) => {
    if (value === undefined || typeof value === "boolean") return value;
    // Only a concrete channel can guarantee mentions for everyone. DMs bypass mention checks.
    if (value === "mentions" && id && id !== "*" && rule) {
      const prior = mode === "fill" ? authored : {};
      const old = obj(obj(prior.channels)[id]);
      const wildcard = obj(obj(prior.channels)["*"]);
      const requires = old.requireMention ?? rule.requireMention ?? wildcard.requireMention ?? defaults.requireMention ?? prior.requireMention ?? root.requireMention;
      const wakes = old.wakeOnParticipatingThread ?? wake(rule) ?? wildcard.wakeOnParticipatingThread ?? wake(defaults) ?? prior.wakeOnParticipatingThread ?? root.wake;
      if (requires === true && wakes === false) return true;
    }
    warnings.push(`${where}.allowBots ${JSON.stringify(value)} became false because ooda-slack only accepts booleans`);
    return false;
  };
  const channels: Record<string, Raw> = {};
  for (const [id, value] of Object.entries(obj(slack.channels))) {
    const rule = obj(value);
    const where = `${at}.channels.${id}`;
    channels[id] = defined({
      ...pick(rule, ["enabled", "requireMention", "systemPrompt", "skills", "replyToMode"]),
      wakeOnParticipatingThread: wake(rule), allowBots: bots(rule.allowBots, where, id, rule),
      allowFrom: slackIds(rule.users ?? rule.allowFrom), ...(str(rule.model) && { model: mapModel(String(rule.model), warnings) }),
    });
    unmapped(rule, ["enabled", "requireMention", "systemPrompt", "skills", "replyToMode", "requireMentionInBotThreads", "implicitMentions",
      "allowBots", "users", "allowFrom", "model", "tools"], where, warnings);
  }
  for (const [id, model] of Object.entries(models)) {
    if (!str(model)) continue;
    // A new rule would admit a channel that an allowlist keeps out.
    if (!channels[id] && groupPolicy !== "open" && defaults.enabled !== true) warnings.push(`channels.modelByChannel.slack.${id}: the channel is not allowed, so its model was skipped`);
    else channels[id] = { ...channels[id], model: mapModel(String(model), warnings) };
  }
  unmapped(slack, ["enabled", "mode", "postAs", "webhookPath", "accounts", "appToken", "botToken", "userToken", "userTokenReadOnly", "streaming",
    "textChunkLimit", "configWrites", "commands", "dangerouslyAllowNameMatching", "channels", "dmPolicy", "groupPolicy", "allowFrom", "requireMention",
    "requireMentionInBotThreads", "implicitMentions", "allowBots", "replyToMode", "replyToModeByChatType", "ackReaction", "thread"], at, warnings);
  return defined({
    ...pick(slack, ["userTokenReadOnly", "replyToMode", "replyToModeByChatType"]),
    dmPolicy: policy(slack.dmPolicy, `${at}.dmPolicy`, warnings), groupPolicy, allowFrom: slackIds(slack.allowFrom),
    requireMention: root.requireMention, wakeOnParticipatingThread: root.wake, allowBots: bots(slack.allowBots, at),
    ackReaction: str(slack.ackReaction), initialHistoryLimit: obj(slack.thread).initialHistoryLimit,
    ...Object.keys(channels).length && { channels },
  });
}

/** OpenClaw patterns are case-insensitive regexes; ooda-imsg treats plain text as a case-insensitive substring. */
const mentionPattern = (text: string) => /[\\^$.*+?()[\]{}|]/.test(text) ? `/${text.replaceAll("/", "\\/")}/i` : text;

function mapIMessage(imessage: Raw, openclaw: Raw, warnings: string[]): Raw {
  const at = "channels.imessage";
  const { entries, list: agents } = obj(openclaw.agents);
  const agentList = Array.isArray(agents) ? agents.map(obj) : [];
  const agent = Object.keys(obj(obj(entries).main)).length ? obj(obj(entries).main) : agentList.find((item) => item.default === true) ?? agentList[0] ?? {};
  const configured = [obj(agent.groupChat), obj(obj(openclaw.messages).groupChat)].map((chat) => list(chat.mentionPatterns)).find((item) => item?.length);
  const name = str(obj(agent.identity).name) ?? str(agent.name);
  const names = name ? [...new Set([name.trim(), name.trim().split(/\s+/)[0]])] : undefined;
  const groups = Object.entries(obj(imessage.groups));
  const groupPolicy = policy(imessage.groupPolicy ?? "allowlist", `${at}.groupPolicy`, warnings);
  const requireMention = imessage.requireMention ?? obj(obj(imessage.groups)["*"]).requireMention ?? true;
  if (!configured && names && groupPolicy !== "disabled") {
    warnings.push(`${at}: no mentionPatterns in OpenClaw, which then answers every group message; using the agent name (${names.join(", ")})`);
  }
  unmapped(imessage, ["enabled", "cliPath", "dbPath", "service", "region", "dmPolicy", "groupPolicy", "allowFrom", "groupAllowFrom", "includeAttachments",
    "sendReadReceipts", "requireMention", "dmHistoryLimit", "historyLimit", "groups", "actions"], at, warnings);
  return defined({
    ...pick(imessage, ["cliPath", "dbPath", "service", "region", "allowFrom", "includeAttachments", "sendReadReceipts"]),
    dmPolicy: policy(imessage.dmPolicy, `${at}.dmPolicy`, warnings), groupPolicy, groupAllowFrom: imessage.groupAllowFrom ?? imessage.allowFrom,
    requireMention, mentionPatterns: configured?.map(mentionPattern) ?? names, initialHistoryLimit: imessage.dmHistoryLimit ?? imessage.historyLimit,
    ...groups.length && { chats: Object.fromEntries(groups.map(([id, value]) => [/^\d+$/.test(id) ? `chat_id:${id}` : id,
      pick(obj(value), ["enabled", "requireMention", "allowFrom"])])) },
  });
}

/** One person talking to the agent in private (a 1:1 assistant), as opposed to a node several people share. */
function isSolo(channels: Raw): boolean {
  const media = ["slack", "imessage"].map((id) => obj(channels[id])).filter((channel) => Object.keys(channel).length && channel.enabled !== false);
  return media.length === 1 && media.every((channel) => channel.groupPolicy === "disabled" && channel.dmPolicy !== "open"
    && (list(channel.allowFrom) ?? []).length === 1 && !isOpen(channel.allowFrom));
}

function mapMemory(memory: Raw): Raw {
  const { corpora, ...config } = structuredClone(memory);
  return { ...config, ...Array.isArray(corpora) && { corpora: corpora.map(obj).map((corpus) =>
    // Without chatTypes OpenClaw indexes channels and groups, but OODA would add DMs. Edit chatTypes to opt in.
    corpus.kind === "sessions" && corpus.chatTypes === undefined ? { ...corpus, chatTypes: ["channel", "group"] } : corpus) } };
}

/** Plans the ooda.json edits that carry OpenClaw's settings over. Pure: nothing is written, and `authored` is not modified. */
export function planOpenClawConfig(authored: Raw, openclaw: Raw | undefined, options: Options): ConfigPlan {
  const plan: ConfigPlan = { raw: structuredClone(authored), changes: {}, kept: [], warnings: [], unplaced: {} };
  const { raw, warnings, changes } = plan;
  normalizeOwners(plan, options.workspace);
  if (options.mode === "off") return plan;
  const replace = options.mode === "replace";
  if (openclaw) planAccess(plan, openclaw, options);

  const plugins = (Array.isArray(raw.plugins) ? raw.plugins : []).map(obj);
  const findPlugin = (id: string) => plugins.find((entry) => entry.id === id || String(entry.package).endsWith(`/${id}`));
  const place = (id: string, config: Raw): Raw | undefined => {
    const plugin = findPlugin(id);
    if (!plugin) {
      plan.unplaced[id] = config;
      return void warnings.push(`${id} is not in plugins; add it and rerun to apply its migrated config`);
    }
    const target = plugin.config = obj(plugin.config);
    // An empty pattern list is unset, not a choice: it silences every group that requires a mention.
    if (id === "ooda-imsg" && !list(target.mentionPatterns)?.length) delete target.mentionPatterns;
    merge(plan, target, config, `plugins.${id}.config`, replace);
    return target;
  };
  if (options.browserProfiles) place("ooda-browser", { profiles: options.browserProfiles });
  if (!openclaw) return plan;
  const channels = obj(openclaw.channels);
  const enabled = (id: string) => Object.keys(obj(channels[id])).length > 0 && obj(channels[id]).enabled !== false;
  if (enabled("slack")) {
    const slack = obj(channels.slack);
    const target = place("ooda-slack", mapSlack(slack, obj(obj(channels.modelByChannel).slack), options, warnings, obj(findPlugin("ooda-slack")?.config)));
    // Tokens are never copied: reuse OpenClaw's variable name, or the standard one.
    for (const [key, fallback] of [["appToken", "SLACK_APP_TOKEN"], ["botToken", "SLACK_BOT_TOKEN"]] as const) {
      if (!target || target[key] !== undefined) continue;
      const ref = obj(slack[key]);
      target[key] = changes[`plugins.ooda-slack.config.${key}`] = `\${${ref.source === "env" && /^\w+$/.test(String(ref.id)) ? ref.id : fallback}}`;
    }
  }
  if (enabled("imessage")) place("ooda-imsg", mapIMessage(obj(channels.imessage), openclaw, warnings));

  const memory = obj(obj(obj(openclaw.plugins).entries)["unblock-memory"]);
  if (Object.keys(memory).length && memory.enabled !== false) {
    const mapped = mapMemory(obj(memory.config));
    const placed = place("unblock-memory", mapped);
    const target = placed ?? plan.unplaced["unblock-memory"];
    const scope = options.sessionRecall ?? obj(mapped.sessionRecall).scope ?? "all";
    const current = target.sessionRecall;
    if (replace || obj(current).scope === undefined || options.sessionRecall) {
      const next = { ...obj(current), scope };
      if (!isDeepStrictEqual(current, next)) {
        target.sessionRecall = next;
        if (placed) changes["plugins.unblock-memory.config.sessionRecall"] = next;
      }
    }
    if (obj(target.sessionRecall).scope === "all" && !isSolo(channels)) {
      warnings.push('unblock-memory sessionRecall.scope "all" can surface one person\'s DMs for another on a shared node. Use --session-recall audience to isolate sensitive or executive conversations.');
    }
  }
  return plan;
}
