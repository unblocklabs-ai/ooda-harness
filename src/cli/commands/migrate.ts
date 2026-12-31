import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { isDeepStrictEqual, parseEnv } from "node:util";
import { expandHome, findOwnerDirectConversation, isVerifiedOwner, redactConfig, stateDbPath, thinkingLevels } from "../../config.ts";
import { errorMessage } from "../../core/errors.ts";
import { isPathInside } from "../../core/paths.ts";
import { PidLockBusyError, readLiveLockPid } from "../../core/pid-lock.ts";
import { isDuration } from "../../core/timer.ts";
import { readCronJobs } from "../../cron/read.ts";
import type { CronScheduler } from "../../cron/scheduler.ts";
import { validateTriggerScript } from "../../cron/trigger.ts";
import { normalizeIdentityHandle, principalFromHandle, type IdentitySnapshot } from "../../identities.ts";
import { inspectReadOnly, listVerifiedDirectConversations } from "../../store/records.ts";
import type { ToolAuthority } from "../../tool-policy.ts";
import type { CronJob, OodaConfig, Principal, ToolPolicyConfig } from "../../types.ts";
import { authoredObject, backupAuthored, loadCliAuthority, loadCliConfig, readAuthored, replaceAuthored, validateAuthored } from "../authored.ts";
import { fallbackRoutesCheck, imessageMentionCheck, ownerDeliveryCheck, runnerBinaries, wildcardAuthorityCheck, type Check } from "../checks.ts";
import { realpath } from "../config-file.ts";
import { cliChoice, parseArgs, printJson, usage, type CommandContext } from "../context.ts";
import { CliError, EXIT } from "../errors.ts";
import { copyBrowserProfile, planBrowserProfiles } from "../openclaw-browser.ts";
import { canonicalHandle, configModes, findSlackWorkspace, obj, planOpenClawConfig, readOpenClawConfig, recallScopes, str, type Raw } from "../openclaw-config.ts";
import { planSessions, type SessionChanges } from "../openclaw-sessions.ts";
import { inspectToolCatalog } from "../tool-catalog.ts";

type JobInput = Parameters<CronScheduler["upsertJob"]>[0];
/** A legacy reference: where it is (line is 1-based) and the matched command, variable or path, never the line around it. */
type Ref = { where: string; line: number; match: string };
type Owner = { verified: boolean; detail: string; principal?: Principal };
/** A session or delivery target that could not map 1:1, and what happens instead. */
type Unmapped = { field: string; value: unknown; result: string };
/** The Slack conversation an OpenClaw session key names. */
type SlackRoute = { channelId: string; threadId?: string };
type Audit = {
  id: string; name: string; source: "openclaw" | "ooda"; importable: boolean; exists: boolean;
  blocking: string[]; notes: string[]; unmapped: Unmapped[]; legacyRefs: Ref[]; creator: "missing" | "unverified" | "verified" | "will-stamp";
  input?: JobInput; route?: SlackRoute;
};

const USAGE = "Usage: ooda migrate openclaw [--from <dir>] [--apply] [--update-existing] " +
  "[--owner-medium <medium> --owner-channel <channelId>] [--owner-user <userId>] [--owner-account <accountId>] " +
  "[--config-mode fill|replace|off] [--slack-workspace <workspaceId>] [--session-recall all|audience|thread] " +
  "[--no-sessions] [--no-browser-profiles] [--offline]";
const scriptRef = /[^\s'"`;|&()<>=]+\.(?:sh|bash|zsh|mjs|cjs|js|ts|py)\b/g;
const shellQuote = (arg: string) => /^[\w@%+=:,./-]+$/.test(arg) ? arg : `'${arg.replaceAll("'", `'\\''`)}'`;
/** OpenClaw built-in tool names with an OODA equivalent; every other name is kept verbatim. */
const openclawTools = new Map([["exec", "process"], ["bash", "process"], ["read", "read_file"], ["write", "write_file"],
  ["edit", "edit_file"], ["view_image", "read_file"], ["automations", "cron"]]);
const toolSelector = /^(?:\*|[A-Za-z0-9_-]{1,64}|[A-Za-z0-9_-]+__\*)$/;

/**
 * OpenClaw 2026.12 keeps cron jobs in state/openclaw.sqlite (cron_jobs); older installs in cron/jobs.json, read only when
 * the database or its table is absent. Both are opened read-only and never created.
 */
function readOpenClawJobs(openclawDir: string): { jobs: Raw[]; check: Check } {
  const sqlite = path.join(openclawDir, "state", "openclaw.sqlite");
  const jobsFile = path.join(openclawDir, "cron", "jobs.json");
  if (fs.existsSync(sqlite)) {
    let rows: Raw[] | undefined;
    try {
      rows = inspectReadOnly(sqlite, (db) => db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'cron_jobs'").get()
        ? db.prepare("SELECT job_id, name, enabled, job_json FROM cron_jobs").all() as Raw[] : undefined);
    } catch (err) {
      return { jobs: [], check: { id: "openclaw-jobs", status: "fail", detail: `${sqlite}: unreadable (${errorMessage(err)})` } };
    }
    if (rows) {
      let invalid = 0;
      const jobs = rows.map((row) => {
        let json: Raw = {};
        try { json = obj(JSON.parse(String(row.job_json))); } catch { invalid++; }
        return { ...json, id: json.id ?? row.job_id, name: json.name ?? row.name, enabled: json.enabled ?? Number(row.enabled ?? 1) !== 0 };
      });
      const detail = `${jobs.length} job(s) in ${sqlite} (cron_jobs)${invalid ? `; ${invalid} with invalid job_json` : ""}` +
        `${fs.existsSync(jobsFile) ? `; ignored stale ${jobsFile}` : ""}`;
      return { jobs, check: { id: "openclaw-jobs", status: jobs.length && !invalid ? "pass" : "warn", detail } };
    }
  }
  try {
    const parsed: unknown = JSON.parse(fs.readFileSync(jobsFile, "utf8"));
    const jobs = (Array.isArray(parsed) ? parsed : obj(parsed).jobs as unknown[] ?? []).map(obj);
    return { jobs, check: { id: "openclaw-jobs", status: "pass", detail: `${jobs.length} job(s) in ${jobsFile}` } };
  } catch (err) {
    const missing = (err as NodeJS.ErrnoException).code === "ENOENT";
    // Node's JSON.parse SyntaxError can quote surrounding source text, which may contain inline tokens.
    const detail = missing ? `No ${sqlite} cron_jobs table or ${jobsFile}` : err instanceof SyntaxError ? `${jobsFile}: invalid JSON (${err.name})` : `${jobsFile}: ${errorMessage(err)}`;
    return { jobs: [], check: { id: "openclaw-jobs", status: missing ? "warn" : "fail", detail } };
  }
}

/**
 * OpenClaw refs carry an auth profile (`openai/m@openai:<account>`) and a vendor prefix that OODA routes through its own
 * providers: an unconfigured prefix moves onto the configured provider that lists the bare model. The account never
 * reaches the report.
 */
function mapModel(runtime: OodaConfig["runtime"], ref: string, notes: string[]): string {
  const profile = /^(.+?)@([A-Za-z0-9_.-]+):./.exec(ref);
  const model = profile?.[1] ?? ref;
  if (profile) notes.push(`stripped auth profile suffix from model (${model}@${profile[2]}:…)`);
  const providers = runtime.providers ?? {};
  const lists = (name: string, id: string) => Object.hasOwn(providers, name) && providers[name].models.some((entry) => entry.id === id);
  const slash = model.indexOf("/");
  const [prefix, bare] = [model.slice(0, slash), model.slice(slash + 1)];
  // A configured prefix, or a proxy's own vendor ID (OpenRouter's `anthropic/...`), stays whole.
  if (slash <= 0 || !bare || prefix === runtime.provider || Object.hasOwn(providers, prefix) || lists(runtime.provider, model)) return model;
  const home = lists(runtime.provider, bare) ? runtime.provider : Object.keys(providers).find((name) => lists(name, bare));
  if (!home) return notes.push(`model provider "${prefix}" is not in runtime.providers and none lists ${bare}; ${model} kept`), model;
  const next = home === runtime.provider ? bare : `${home}/${bare}`;
  notes.push(`model ${model} routed to configured provider ${home} (${next})`);
  return next;
}

/**
 * Calls to the `openclaw` CLI, OPENCLAW_* variables and paths into the OpenClaw state dir; follows referenced scripts.
 * Only the matched token is reported: the rest of a line can carry inline credentials.
 */
function legacyScanner(openclawDir: string, workspaces: string[]) {
  const home = os.homedir();
  const escaped = openclawDir.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const pathChars = "[^\\s'\"`;|&()<>=]*";
  const patterns = [/\bopenclaw\s+[a-z][\w-]*/g, /\bOPENCLAW_[A-Z0-9_]+/g,
    new RegExp(`(?:(?:~|\\$HOME|\\$\\{HOME\\})/\\.openclaw\\b|${escaped}(?![\\w.-]))${pathChars}`, "g")];
  const files = new Map<string, string | null>();
  const read = (file: string) => {
    if (!files.has(file)) {
      try { files.set(file, fs.statSync(file).isFile() ? fs.readFileSync(file, "utf8") : null); }
      catch { files.set(file, null); }
    }
    return files.get(file);
  };
  const resolve = (token: string) => {
    const expanded = token.replace(/^(?:~|\$HOME|\$\{HOME\})(?=\/)/, home);
    return path.isAbsolute(expanded) ? [expanded] : workspaces.map((dir) => path.resolve(dir, expanded));
  };
  const scan = (text: string, where: string, refs: Ref[], visited = new Set<string>()) => {
    text.split(/\r?\n/).forEach((line, index) => {
      for (const pattern of patterns) for (const [match] of line.matchAll(pattern)) refs.push({ where, line: index + 1, match: match.replace(/\s+/g, " ").replace(/[.,:;!?]+$/, "") });
    });
    for (const [token] of text.matchAll(scriptRef)) {
      for (const file of resolve(token)) {
        const content = visited.has(file) ? null : read(file);
        if (content == null) continue;
        visited.add(file);
        scan(content, file, refs, visited);
      }
    }
    return refs;
  };
  return scan;
}

/** OODA runs a trigger as `async (trigger, exec) => ({ fire, message?, state? })`; OpenClaw's code-mode helpers do not exist there. */
function triggerBlockers(script: string, checkOpenClawDialect = true): string[] {
  const issues: string[] = [];
  if (checkOpenClawDialect && /\btools\s*\.\s*[A-Za-z_$]/.test(script)) issues.push("trigger calls OpenClaw tools.* helpers (OODA triggers only get trigger and exec)");
  if (checkOpenClawDialect && /(?:^|[^\w$.])json\s*\(/.test(script)) issues.push("trigger calls OpenClaw's json(...) helper (return a plain object instead)");
  // The compiler's message can quote source text, so report only the error class.
  try { validateTriggerScript(script); } catch (err) { issues.push(`trigger does not compile (${err instanceof Error ? err.name : "error"})`); }
  if (!/\breturn\b/.test(script)) issues.push("trigger never returns; OODA needs return { fire, message?, state? }");
  return issues;
}

/** Accept only one literal exec, optionally returning its result. Never evaluate JavaScript or delegate it to a model. */
function scriptCommand(script: string): string | undefined {
  // A newline after return ends the statement. An assignment must return exactly the bound variable.
  const match = /^\s*(?:return[ \t]+|(?:const|let)\s+([a-zA-Z_]\w*)\s*=\s*)?await\s+tools\.exec\(\s*\{\s*command\s*:\s*("(?:[^"\\\r\n]|\\.)*"|'[^'\\\r\n]*'|`[^`\\$\r\n]*`)\s*,?\s*\}\s*\)(?:\s*;\s*return[ \t]+(\w+))?\s*;?\s*$/.exec(script);
  if (!match || match[1] !== match[3] || match[1] === "tools") return;
  const literal = match[2];
  if (!literal.startsWith('"')) return str(literal.slice(1, -1));
  try { return str(JSON.parse(literal)); }
  catch { return; } // JavaScript-only escapes require manual review.
}

/** `session:agent:main:slack:channel:c…[:thread:<ts>]`; OpenClaw lowercases the channel ID. */
function slackRoute(target: string): SlackRoute | undefined {
  const match = /^(?:session:)?agent:[^:]+:slack:(?:channel|group):([cg][a-z0-9]+)(?::thread:([\d.]+))?$/i.exec(target);
  return match ? { channelId: match[1].toUpperCase(), ...(match[2] && { threadId: match[2] }) } : undefined;
}

/**
 * OODA continues any session key. A Slack channel or thread maps to ooda-slack's own key and a named automation session to
 * a durable cron key. A DM key names a user, where OODA's names a conversation, so it cannot map.
 */
function mapSession(target: string, route: SlackRoute | undefined, ownerMedium: string | undefined, unmapped: Unmapped[]): string {
  if (target === "main" || target === "isolated") return target;
  // OpenClaw's agent main session keeps continuity; OODA's per-job main session is the closest equivalent.
  if (/^(?:session:)?agent:main:main$/.test(target)) return "main";
  // The turn runs as the owner speaking in that conversation, which only an owner known on Slack can do.
  if (route && ownerMedium === "slack") return `slack:channel:${route.channelId}${route.threadId ? `:thread:${route.threadId}` : ""}`;
  const name = /^session:(?:agent:main:)?(.+)$/.exec(target)?.[1];
  if (name && !/^(?:agent:[^:]+:)?[a-z][a-z0-9_-]*:(?:direct|dm|channel|group):/i.test(name)) return `cron:openclaw:${name}:main`;
  unmapped.push({ field: "sessionTarget", value: target, result: route ? "runs isolated: needs an owner on Slack" : "runs isolated, without that session's history" });
  return "isolated";
}

/**
 * OpenClaw `delivery.to` carries a route prefix (`channel:C…`, `slack:…`, `user:U…`) and may embed a `:thread:<ts>`;
 * OODA wants the bare medium, channel ID and thread. iMessage keeps its `chat_id:N` channel. An announcement without a
 * `to` goes to the Slack conversation its session is bound to, else to ownerDelivery.
 */
function mapDelivery(delivery: Raw, owner: OodaConfig["ownerDelivery"], slackEnabled: boolean, route: SlackRoute | undefined,
  notes: string[], unmapped: Unmapped[]): Partial<JobInput> {
  const off = (field: string, value: unknown, result: string): Partial<JobInput> => {
    notes.push(result);
    unmapped.push({ field, value, result });
    return { deliveryMode: "none" };
  };
  if (delivery.failureDestination) unmapped.push({ field: "delivery.failureDestination", value: true, result: "dropped; OODA uses its own failure notifications" });
  if (delivery.mode === "webhook") return off("delivery.mode", "webhook", "webhook delivery has no OODA equivalent; delivery is off");
  if (delivery.mode !== "announce") return { deliveryMode: "none" };
  let to = str(delivery.to);
  const threadId = delivery.threadId != null ? String(delivery.threadId) : undefined;
  const announce = (medium: string, channel: string, thread?: string): Partial<JobInput> =>
    ({ deliveryMode: "announce", deliveryMedium: medium, deliveryChannel: channel, ...(thread && { deliveryThreadTs: thread }) });
  if (!to && delivery.target !== "owner" && route) {
    notes.push(`announce delivery has no target; routed to its session's Slack conversation (${route.channelId})`);
    return announce("slack", route.channelId, threadId ?? route.threadId);
  }
  if (!to && owner) {
    notes.push(`${delivery.target === "owner" ? "owner delivery" : "announce delivery has no target;"} routed to ownerDelivery (${owner.medium} ${owner.channelId})`);
    return announce(owner.medium, owner.channelId, threadId ?? owner.threadId);
  }
  let prefixMedium: string | undefined;
  for (let prefix; to && (prefix = /^(channel|slack|imessage|user):/i.exec(to)?.[1]?.toLowerCase());) {
    if (prefix === "slack" || prefix === "imessage") prefixMedium ??= prefix;
    if (prefix === "user") notes.push(`delivery targets a user ID (${to}); confirm the medium accepts it as a channel`);
    to = str(to.slice(prefix.length + 1));
  }
  const thread = to ? /^(.+?):thread:([^:]+)$/.exec(to) : null;
  if (thread) to = thread[1];
  if (to?.startsWith("chat_id:")) prefixMedium ??= "imessage";
  const channel = str(delivery.channel);
  const medium = (channel !== "last" ? channel : undefined) ?? prefixMedium
    ?? (slackEnabled && to && /^[CDGU][A-Z0-9]+$/.test(to) ? "slack" : undefined) ?? owner?.medium;
  if (!to) return off("delivery.to", delivery.target ?? null, "announce delivery has no target and no verified owner to fall back to (pass --owner-medium/--owner-channel); delivery is off");
  if (!medium) return off("delivery.channel", channel ?? null, `delivery medium "${channel ?? "(none)"}" is not resolvable; pass --owner-medium or enable the Slack plugin (delivery is off)`);
  if (delivery.accountId !== undefined) notes.push("delivery.accountId dropped (OODA uses the creator's account on its own channel)");
  return announce(medium, to, threadId ?? thread?.[2]);
}

function mapOpenClawJob(job: Raw, config: OodaConfig, owner: OodaConfig["ownerDelivery"], ownerMedium: string | undefined, slackEnabled: boolean) {
  const blocking: string[] = [];
  const notes: string[] = [];
  const unmapped: Unmapped[] = [];
  const schedule = obj(job.schedule);
  const payload = obj(job.payload);
  // Every source-owned field is explicit (null clears) so --update-existing drops a removed trigger, thread or override.
  const input: Raw = { timezone: str(schedule.tz) ?? config.agent.timezone, model: null, provider: null, thinking: null, timeoutSec: null, noOutputTimeoutSec: null, outputMaxBytes: null, triggerScript: null,
    deliveryMedium: null, deliveryChannel: null, deliveryThreadTs: null };
  if (schedule.kind === "cron" && str(schedule.expr)) {
    Object.assign(input, { scheduleKind: "cron", scheduleExpr: schedule.expr });
    if (Number(schedule.staggerMs) > 0) notes.push("schedule.staggerMs dropped");
  } else if (schedule.kind === "every" && Number(schedule.everyMs) > 0) {
    Object.assign(input, { scheduleKind: "every", scheduleExpr: String(Math.ceil(Number(schedule.everyMs) / 1000)) });
    if (schedule.anchorMs !== undefined) notes.push("schedule.anchorMs dropped");
  } else if (schedule.kind === "at" && str(schedule.at)) Object.assign(input, { scheduleKind: "at", scheduleExpr: schedule.at });
  else blocking.push(schedule.kind === "on-exit" ? "on-exit schedules have no OODA equivalent" : `unsupported schedule ${JSON.stringify(schedule.kind ?? null)}`);

  const pastDue = input.scheduleKind === "at" && job.enabled !== false && Date.parse(String(schedule.at)) <= Date.now();
  if (pastDue) notes.push("past-due one-shot at schedule imported disabled to prevent immediate misfire");

  const source = str(job.sessionTarget) ?? "isolated";
  const slack = slackRoute(source);
  let sessionTarget = mapSession(source, slack, ownerMedium, unmapped);
  if (payload.kind === "agentTurn" && str(payload.message)) {
    Object.assign(input, { payloadKind: "agentTurn", payloadText: payload.message,
      ...(str(payload.model) && { model: mapModel(config.runtime, String(payload.model), notes) }) });
    if (payload.thinking !== undefined) {
      if ((thinkingLevels as readonly unknown[]).includes(payload.thinking)) input.thinking = payload.thinking;
      else notes.push(`thinking ${JSON.stringify(payload.thinking)} dropped`);
    }
    if (payload.fallbacks !== undefined) notes.push("payload.fallbacks dropped (OODA fallbacks are runner routes; set them with ooda cron update --fallbacks)");
  } else if (payload.kind === "systemEvent" && str(payload.text)) {
    Object.assign(input, { payloadKind: "agentTurn", payloadText: payload.text });
    sessionTarget = "main";
    notes.push("systemEvent became an agent turn in the main session");
  } else if (payload.kind === "command" && Array.isArray(payload.argv) && payload.argv.length && payload.argv.every((arg) => typeof arg === "string")) {
    const command = payload.argv.map(shellQuote).join(" ");
    Object.assign(input, { payloadKind: "command", payloadText: str(payload.cwd) ? `cd ${shellQuote(String(payload.cwd))} && ${command}` : command });
    if (payload.env !== undefined) notes.push(`payload.env dropped (${Object.keys(obj(payload.env)).join(", ")}); set these in the OODA .env`);
    if (payload.input !== undefined) notes.push("payload.input (stdin) dropped");
  } else if (payload.kind === "script" && str(payload.script)) {
    const command = scriptCommand(String(payload.script));
    if (!command || command.includes("\0")) blocking.push("script payload needs manual review: expected a single literal tools.exec command");
    else {
      Object.assign(input, { payloadKind: "command", payloadText: command });
      notes.push("script payload runs one literal command; imported as a command job");
    }
    if (payload.toolBudget !== undefined) notes.push(`payload.toolBudget dropped (${JSON.stringify(payload.toolBudget)}); OODA has no per-job tool-call cap`);
  } else blocking.push(`unsupported payload ${JSON.stringify(payload.kind ?? null)} or empty text/argv`);
  for (const [key, field] of [["noOutputTimeoutSeconds", "noOutputTimeoutSec"], ["outputMaxBytes", "outputMaxBytes"]] as const) {
    const value = payload[key];
    if (value == null || (payload.kind === "script" && input.payloadKind !== "command")) continue;
    if (input.payloadKind !== "command") blocking.push(`payload.${key} requires a command payload`);
    else if (field === "noOutputTimeoutSec" && !isDuration(value, 1000)) {
      blocking.push(`payload.${key} must be a non-negative number within range`);
    } else if (field === "outputMaxBytes" && (!isDuration(value) || !Number.isInteger(value))) {
      blocking.push(`payload.${key} must be a non-negative integer within range`);
    } else input[field] = value;
  }
  if (typeof payload.timeoutSeconds === "number" && payload.timeoutSeconds >= 0) input.timeoutSec = payload.timeoutSeconds;
  // An explicit allowlist narrows the job (`[]` denies every tool); the caller pins it with an OODA tool policy.
  let toolsAllow: string[] | undefined;
  if (Array.isArray(payload.toolsAllow) && payload.toolsAllowIsDefault !== true) {
    const names = payload.toolsAllow.map((name) => typeof name === "string" ? openclawTools.get(name.trim()) ?? name.trim() : name);
    const dropped = names.filter((name) => typeof name !== "string" || !toolSelector.test(name));
    if (dropped.length) notes.push(`payload.toolsAllow entries dropped (not OODA tool selectors): ${dropped.map((name) => JSON.stringify(name)).join(", ")}`);
    toolsAllow = [...new Set(names.filter((name): name is string => !dropped.includes(name)))].sort();
  }

  if (sessionTarget !== source) notes.push(`sessionTarget ${JSON.stringify(source)} became ${sessionTarget}`);
  const trigger = obj(job.trigger);
  if (str(trigger.script)) {
    input.triggerScript = trigger.script;
    blocking.push(...triggerBlockers(String(trigger.script)));
    if (trigger.once) notes.push("trigger.once dropped");
    const state = obj(job.state).triggerState;
    if (state && typeof state === "object" && !Array.isArray(state)) input.triggerState = state;
  } else input.triggerState = null;
  // Opt-in idle gate: kept only where OODA honors it. It never skips without a live scratch producer (README).
  if (typeof payload.skipIfScratchEmpty === "boolean") {
    if (input.payloadKind === "agentTurn" && input.scheduleKind !== "at" && input.triggerScript == null) {
      input.skipIfScratchEmpty = payload.skipIfScratchEmpty;
      if (payload.skipIfScratchEmpty) notes.push("skipIfScratchEmpty kept; idle slots skip only while a live producer publishes cron-scratch snapshots");
    } else if (payload.skipIfScratchEmpty) notes.push("payload.skipIfScratchEmpty dropped (only a recurring agent turn without a trigger can skip)");
  }
  if (job.failureAlert) notes.push("failureAlert dropped (OODA uses its own failure notifications)");
  if (job.deleteAfterRun) notes.push("deleteAfterRun dropped (OODA keeps spent one-shot jobs)");
  const route = sessionTarget.startsWith("slack:") ? slack : undefined;
  Object.assign(input, mapDelivery(obj(job.delivery), owner, slackEnabled, slackEnabled ? route : undefined, notes, unmapped),
    { id: str(job.id), name: str(job.name) ?? str(job.displayName) ?? str(job.id), enabled: job.enabled !== false && !pastDue, sessionTarget });
  if (!input.id) blocking.push("job has no id");
  return { input: input as JobInput, blocking, notes, unmapped, toolsAllow, route };
}

/** Pick the owner among configured owners/admins; flags only select, and a principal counts only if isVerifiedOwner accepts it. */
function resolveOwner(config: OodaConfig, identities: IdentitySnapshot, target: OodaConfig["ownerDelivery"], slackEnabled: boolean, user?: string, workspace?: string): Owner {
  const handle = (value: string) => { try { return normalizeIdentityHandle(value); } catch { return undefined; } };
  const medium = target?.medium;
  const configured = [...identities.people._owner?.handles ?? [], ...config.permissions.admin.map(handle)].filter((value): value is string => !!value);
  // permissions.admin matches a bare Slack user ID on any workspace, but a creator needs one: borrow the only configured
  // Slack workspace. isVerifiedOwner still decides.
  const bare = medium === "slack" || (!medium && slackEnabled) ? config.permissions.admin.map((value) => value.trim()).filter((value) => /^U[A-Z0-9]+$/.test(value)) : [];
  const workspaces = workspace ? [workspace] : [...new Set(configured.filter((value) => value.startsWith("slack:")).map((value) => value.split(":")[1]))];
  const expanded = workspaces.length === 1 ? bare.map((id) => `slack:${workspaces[0]}:${id}`) : [];
  const known = [...new Set([...configured, ...expanded])].filter((value) => !medium || value.startsWith(`${medium}:`));
  let handles = known;
  if (user) {
    const exact = handle(medium && !user.startsWith(`${medium}:`) ? `${medium}:${user}` : user);
    const matched = known.filter((value) => value === exact || value.toLowerCase().endsWith(`:${user.toLowerCase()}`));
    handles = matched.length ? matched : exact ? [exact] : [];
  }
  const where = medium ? `on ${medium}` : "on any medium";
  if (handles.length !== 1) {
    return { verified: false, detail: handles.length ? `Several owner identities ${where} (${handles.join(", ")}); pass --owner-user`
      : `No owner identity ${user ? `matching --owner-user ${user}` : where} in identities.owner, the _owner person or permissions.admin` +
        (bare.length && !expanded.length ? `; permissions.admin lists bare Slack user ID(s) ${bare.join(", ")} without a single configured ` +
          "Slack workspace: pass --owner-user slack:<workspaceId>:<userId> or --slack-workspace <workspaceId>" : "") };
  }
  const principal: Principal = { ...principalFromHandle(handles[0]),
    ...target && { channelId: target.channelId, ...target.accountId && { accountId: target.accountId } } };
  return isVerifiedOwner(config, identities, principal)
    ? { verified: true, principal, detail: `Verified owner ${handles[0]}${target ? ` (${target.medium} ${target.channelId})` : ""}` }
    : { verified: false, detail: `${handles[0]} is not a configured owner (identities.owner, the _owner person or permissions.admin)` };
}

function placeholders(value: unknown, at: string, out: Map<string, string[]>): Map<string, string[]> {
  if (typeof value === "string") {
    for (const [, name] of value.matchAll(/\$\{([A-Za-z0-9_]+)\}/g)) out.set(name, [...out.get(name) ?? [], at]);
  } else if (Array.isArray(value)) value.forEach((item, index) => placeholders(item, `${at}[${index}]`, out));
  else if (value && typeof value === "object") for (const [key, item] of Object.entries(value)) placeholders(item, at ? `${at}.${key}` : key, out);
  return out;
}

const listCheck = (id: string, lines: string[], bad: Check["status"], ok: string, fix?: string): Check =>
  lines.length ? { id, status: bad, detail: lines.join("\n"), ...(fix && { fix }) } : { id, status: "pass", detail: ok };

export async function migrate([sub, ...args]: string[], { configPath }: CommandContext): Promise<number> {
  if (sub !== "openclaw") throw usage(USAGE);
  const string = { type: "string" } as const;
  const flag = { type: "boolean" } as const;
  const { values } = parseArgs({ args, options: { from: string, apply: flag, "update-existing": flag,
    "no-sessions": flag, "no-browser-profiles": flag, offline: flag,
    "owner-medium": string, "owner-channel": string, "owner-user": string, "owner-account": string,
    "config-mode": string, "slack-workspace": string, "session-recall": string } });
  const [flagMedium, flagChannel, flagAccount] = [values["owner-medium"], values["owner-channel"], values["owner-account"]];
  if (!flagMedium !== !flagChannel || (flagAccount && !flagMedium)) {
    throw usage("--owner-medium and --owner-channel go together (and --owner-account needs both)");
  }
  const apply = values.apply === true;
  const updateExisting = values["update-existing"] === true;
  const openclawDir = path.resolve(expandHome(values.from ?? "~/.openclaw"));
  const mode = cliChoice("config-mode", values["config-mode"], configModes) ?? "fill";
  const sessionRecall = cliChoice("session-recall", values["session-recall"], recallScopes);
  const flagWorkspace = values["slack-workspace"] ?? /^slack:([^:]+):[^:]+$/.exec(values["owner-user"] ?? "")?.[1];
  if (flagWorkspace !== undefined && !/^[TE][A-Z0-9]+$/.test(flagWorkspace)) throw usage(`Not a Slack workspace ID: ${flagWorkspace}`);

  // OpenClaw's own settings become edits to the authored ooda.json; everything below audits the config they produce.
  const authoredText = readAuthored(configPath);
  const authoredBefore = authoredObject(configPath, authoredText);
  const { config: openclawConfig, check: openclawConfigCheck } = readOpenClawConfig(openclawDir);
  const { jobs: openclawJobs, check: jobsCheck } = readOpenClawJobs(openclawDir);
  const workspace = flagWorkspace ?? findSlackWorkspace(authoredBefore, openclawConfig);
  const planWith = (planMode: typeof mode, runtime?: OodaConfig["runtime"], coreTools: ReadonlySet<string> = new Set(), browserProfiles?: Raw) =>
    planOpenClawConfig(authoredBefore, openclawConfig, { mode: planMode, workspace, sessionRecall, coreTools, browserProfiles,
      mapModel: (ref, notes) => runtime ? mapModel(runtime, ref, notes) : ref, mapTool: (name) => openclawTools.get(name) ?? name });
  const load = (raw: Raw) => loadCliConfig(configPath, { authored: JSON.stringify(raw) }).config;
  // Owner handles alone first: a bare Slack ID in identities.owner would not load.
  const base = load(planWith("off").raw);
  const coreTools = openclawConfig && mode !== "off" ? (await inspectToolCatalog(base, true)).tools : [];
  const browser = values["no-browser-profiles"] ? undefined : planBrowserProfiles(openclawDir, openclawConfig, base.plugins);
  const planSettings = (profiles?: Raw) => planWith(mode, base.runtime, new Set(coreTools.map(({ name }) => name)), profiles);
  let plan = planSettings(browser?.settings);
  const authored = plan.raw;
  const local = load(authored);
  const { config, identities } = loadCliAuthority(local, configPath);
  const enabledPlugins = config.plugins.filter((plugin) => plugin.enabled !== false);
  const slackEnabled = enabledPlugins.some(({ id, package: pkg }) => /slack/i.test(`${id} ${pkg}`));
  const flagTarget = flagMedium && flagChannel ? { medium: flagMedium, channelId: flagChannel, ...flagAccount && { accountId: flagAccount } } : undefined;
  // With no destination configured, the verified owner's own handle is one: ooda-slack and ooda-imsg open the DM from it.
  const user = values["owner-user"];
  const ownerUser = user ? canonicalHandle(user, workspace) ?? user : undefined;
  const findOwner = (delivery: OodaConfig["ownerDelivery"]) => resolveOwner(config, identities, delivery, slackEnabled, ownerUser, workspace);
  const direct = flagTarget || config.ownerDelivery ? undefined : findOwner(undefined).principal;
  const derived = direct?.userId && ["slack", "imessage"].includes(direct.medium) ? { medium: direct.medium, channelId: direct.userId } : undefined;
  const target = flagTarget ?? config.ownerDelivery ?? derived;
  const owner = findOwner(target);
  const checks: Check[] = openclawConfigCheck ? [openclawConfigCheck] : [];
  // OpenClaw jobs (read-only) and existing OODA jobs (read-only; a missing database is never created).
  checks.push(jobsCheck);
  const dbPath = stateDbPath(config);
  let oodaJobs: CronJob[] = [];
  try { oodaJobs = readCronJobs(dbPath, { inspect: true }); }
  catch (err) { checks.push({ id: "ooda-cron", status: "fail", detail: `${dbPath}: ${errorMessage(err)}` }); }
  const slack = config.plugins.find(p => p.id === "ooda-slack" || p.package.endsWith("/ooda-slack"));
  const sessions = values["no-sessions"] ? undefined : await planSessions(openclawDir, openclawConfig, dbPath, {
    offline: values.offline, resolveSlack: { token: str(slack?.config?.botToken) },
  });
  if (sessions) checks.push(sessions.check);
  if (browser) checks.push(browser.check);
  const oodaById = new Map(oodaJobs.map((job) => [job.id, job]));

  // A toolsAllow reuses a configured policy with exactly that allowlist, else a name derived from it, so jobs share one.
  const generatedToolPolicies: Record<string, ToolPolicyConfig> = {};
  const policyFor = (allow: string[], blocking: string[]) => {
    const same = (policy: ToolPolicyConfig) => !policy.deny?.length && !policy.guard?.length && policy.allowUnenforcedRunners !== true
      && isDeepStrictEqual([...new Set(policy.allow)].sort(), allow);
    const existing = Object.entries(config.toolPolicies ?? {}).find(([, policy]) => same(policy))?.[0];
    if (existing) return { name: existing, generated: false };
    const name = `openclaw-cron-${createHash("sha256").update(JSON.stringify(allow)).digest("hex").slice(0, 8)}`;
    if (config.toolPolicies && Object.hasOwn(config.toolPolicies, name)) blocking.push(`tool policy ${name} exists with different rules; reconcile it with payload.toolsAllow`);
    else if (Object.hasOwn(generatedToolPolicies, name) && !isDeepStrictEqual(generatedToolPolicies[name].allow, allow)) {
      blocking.push(`generated tool policy ${name} already holds a different allowlist; give this job a policy by hand`);
    } else if (config.toolPolicies !== local.toolPolicies) blocking.push(`payload.toolsAllow needs tool policy ${name} ${JSON.stringify({ allow })}, but toolPolicies come from the control bundle; add it there`);
    return { name, generated: true };
  };
  const scan = legacyScanner(openclawDir, [config.agent.workspace, path.join(openclawDir, "workspace")]);
  const cronAudit: Audit[] = [
    ...openclawJobs.map((job): Audit => {
      const { input, blocking, notes, unmapped, toolsAllow, route } = mapOpenClawJob(job, config, target, owner.principal?.medium, slackEnabled);
      if (toolsAllow) {
        const policy = policyFor(toolsAllow, blocking);
        input.policyName = policy.name;
        notes.push(`payload.toolsAllow became tool policy ${policy.name}${policy.generated ? " (generated)" : ""}`);
        if (policy.generated && !blocking.length) generatedToolPolicies[policy.name] = { allow: toolsAllow };
      }
      const legacyRefs: Ref[] = [];
      for (const [where, text] of [["payload", obj(job.payload).message ?? obj(job.payload).text ?? obj(job.payload).script], ["payload", (obj(job.payload).argv as unknown[] | undefined)?.join(" ")],
        ["schedule", obj(job.schedule).command], ["trigger", obj(job.trigger).script]] as const) {
        if (typeof text === "string") scan(text, where, legacyRefs);
      }
      const id = String(job.id ?? "(no id)");
      return { id, name: String(input.name ?? id), source: "openclaw", importable: !blocking.length, exists: oodaById.has(id),
        blocking, notes, unmapped, legacyRefs, creator: owner.verified ? "will-stamp" : "missing", input, route };
    }),
    ...oodaJobs.map((job): Audit => {
      const legacyRefs = scan(job.payloadText, "payload", []);
      if (job.triggerScript) scan(job.triggerScript, "trigger", legacyRefs);
      const creator = job.creatorPrincipal;
      return { id: job.id, name: job.name, source: "ooda", importable: true, exists: true, notes: [], unmapped: [], legacyRefs,
        blocking: job.triggerScript ? triggerBlockers(job.triggerScript, false) : [],
        creator: !creator ? "missing" : (creator.lane === "cli" && creator.principal.medium === "cli") || creator.principal.senderVerified === true
          ? "verified" : "unverified" };
    }),
  ];
  const label = (audit: Audit) => `${audit.source} job ${audit.id} (${audit.name})`;

  // On reruns without updates, the stored job determines whether the heartbeat runs.
  const storedHeartbeat = (job?: CronJob) => job?.name === "heartbeat-main" && job.enabled;
  const heartbeat = obj(obj(authored.cron).heartbeat);
  const disableHeartbeat = mode !== "off" && heartbeat.enabled === undefined;
  let planned = Object.keys(plan.changes).length > 0;
  if (!apply && disableHeartbeat && cronAudit.some((job) => job.source === "openclaw" && job.name === "heartbeat-main"
    && job.importable && (job.exists && !updateExisting ? storedHeartbeat(oodaById.get(job.id)) : job.input?.enabled))) {
    plan.changes["cron.heartbeat.enabled"] = false;
    plan.warnings.push("cron.heartbeat will turn off if heartbeat-main is enabled after migration");
  }

  // (a) legacy OpenClaw CLI / env / path references, including authored ooda.json placeholders.
  const env = placeholders(authored, "", new Map());
  checks.push(listCheck("legacy-openclaw-refs", [
    ...cronAudit.flatMap((audit) => audit.legacyRefs.map(({ where, line, match }) => `${label(audit)}: ${where}:${line}: ${match}`)),
    ...[...env].filter(([name]) => name.startsWith("OPENCLAW_")).map(([name, paths]) => `ooda.json ${paths.join(", ")}: \${${name}}`),
  ], "warn", "No openclaw CLI, OPENCLAW_* or ~/.openclaw references",
  "Replace openclaw CLI calls with ooda equivalents (e.g. ooda message send) and copy referenced scripts out of the OpenClaw dir"));
  // (b) OpenClaw-dialect triggers block import; other unmappable jobs too.
  const dialect = (issue: string) => issue.startsWith("trigger");
  checks.push(listCheck("trigger-dialect", cronAudit.flatMap((audit) => audit.blocking.filter(dialect).map((issue) => `${label(audit)}: ${issue}`)),
    "fail", "All trigger scripts match the OODA trigger contract",
    "Rewrite as an async body using trigger.state and await exec({ command }) that returns { fire, message?, state? }"));
  const unmapped = cronAudit.flatMap((audit) => audit.blocking.filter((issue) => !dialect(issue)).map((issue) => `${label(audit)}: ${issue}`));
  const notes = cronAudit.flatMap((audit) => audit.notes.map((note) => `${label(audit)}: ${note}`));
  checks.push(listCheck("job-mapping", [...unmapped, ...notes], unmapped.length ? "fail" : "warn", "Every OpenClaw job maps cleanly"));
  checks.push(listCheck("cron-targets", cronAudit.flatMap((audit) => audit.unmapped.map(({ field, value, result }) =>
    `${label(audit)}: ${field} ${JSON.stringify(value)}: ${result}`)), "warn", "Every session and delivery target maps 1:1"));
  if ((openclawConfig && mode !== "off") || plan.warnings.length) {
    checks.push(listCheck("config-mapping", [...plan.warnings,
      ...plan.kept.map((where) => `${where} differs from OpenClaw; ooda.json kept (--config-mode replace takes OpenClaw's value)`)],
    "warn", `${Object.keys(plan.changes).length} setting(s) carried over`));
    for (const check of [wildcardAuthorityCheck(config), imessageMentionCheck(config)]) if (check) checks.push(check);
  }
  // toolAccess leaves a job without a captured tool cap with no tools at all.
  const uncapped = (job: CronJob) => job.toolCap === undefined && job.policyName === undefined;
  const adopt = config.toolAccess !== undefined ? oodaJobs.filter(uncapped) : [];
  if (adopt.length) checks.push({ id: "legacy-cron-tools", status: "warn",
    detail: `toolAccess leaves ${adopt.length} existing OODA job(s) without tools: ${adopt.map(({ id, name }) => `${id} (${name})`).join(", ")}`,
    fix: "Review each job before assigning tools with ooda cron update <id> --policy <name>" });
  // (c) authored ${VAR}s (names only, never values) and dead fallback routes.
  let openclawEnv: Set<string>;
  try { openclawEnv = new Set(Object.keys(parseEnv(fs.readFileSync(path.join(openclawDir, ".env"), "utf8")))); }
  catch { openclawEnv = new Set(); }
  const envAudit = [...env].map(([name, paths]) => ({ name, paths, set: !!process.env[name], inOpenclawEnv: openclawEnv.has(name) }));
  checks.push(listCheck("env-placeholders", envAudit.filter(({ set }) => !set).map(({ name, paths, inOpenclawEnv }) =>
    `\${${name}} is unset or empty (${paths.join(", ")})${inOpenclawEnv ? `; found in ${openclawDir}/.env` : ""}`),
  "warn", `${envAudit.length} placeholder(s) set`, `Copy the listed variables into ${path.join(path.dirname(configPath), ".env")}`));
  const fallback = await fallbackRoutesCheck(config, enabledPlugins, runnerBinaries(config, enabledPlugins));
  if (fallback) checks.push(fallback);
  // (d) owner delivery, a verified owner principal and cron creators.
  let ownerDm: string | null | undefined;
  if (fs.existsSync(dbPath)) {
    try {
      ownerDm = inspectReadOnly(dbPath, (db) => findOwnerDirectConversation(listVerifiedDirectConversations(db),
        (principal) => isVerifiedOwner(config, identities, principal), () => true)?.medium) ?? null;
    } catch { /* Unknown; reported as unreadable. */ }
  }
  checks.push(ownerDeliveryCheck(target, ownerDm, undefined));
  // Every --apply mutation (ownerDelivery, imports, backfills) needs a verified owner. Importable jobs count even when they
  // already exist: the authoritative existence check happens under the lock.
  const needOwner = derived !== undefined || flagTarget !== undefined || updateExisting || planned
    || !!sessions?.report?.importable || !!browser?.profiles.some(profile => !profile.skip) || cronAudit.some((audit) => audit.source === "openclaw" && audit.importable);
  checks.push({ id: "owner-principal", status: owner.verified ? "pass" : needOwner ? "fail" : "warn", detail: owner.detail,
    ...!owner.verified && { fix: "Add the owner handle to identities.owner, then pass --owner-medium/--owner-channel (and --owner-user to choose)" } });
  checks.push(listCheck("cron-creator", cronAudit.filter((audit) => audit.creator === "missing" || audit.creator === "unverified")
    .map((audit) => `${label(audit)}: creatorPrincipal ${audit.creator}${audit.source === "ooda" && audit.creator === "missing" ? " (backfill with --apply --update-existing)" : ""}`),
  "warn", "Every cron job has a verified creator"));

  const report = (applied?: unknown) => {
    const ok = !checks.some(({ status }) => status === "fail");
    printJson({ ok, mode: apply ? "apply" : "dry-run", openclawDir, configPath, checks,
      sessionMigration: sessions?.report, browserProfiles: browser?.profiles,
      cronAudit: cronAudit.map(({ input: _input, route: _route, ...audit }) => audit),
      configMigration: redactConfig({ mode, changes: plan.changes, kept: plan.kept, unplaced: plan.unplaced }), generatedToolPolicies, envAudit, ...(applied !== undefined && { applied }) });
    return ok ? EXIT.OK : EXIT.ATTENTION;
  };
  if (!apply) return report();
  if (needOwner && !owner.verified) {
    throw new CliError("OWNER_UNVERIFIED", `No verified owner for --apply: ${owner.detail}`, EXIT.ATTENTION);
  }
  // An unreadable database must not look like an empty one: that would bypass duplicate protection.
  const unreadable = checks.find(({ id }) => id === "ooda-cron");
  if (unreadable) throw new CliError("OODA_DB_UNREADABLE", unreadable.detail, EXIT.ATTENTION);

  const dirsToCreate = [config.agent.workspace, ...config.agent.skillsDirs].filter(dir => !fs.existsSync(dir));
  if ([configPath, dbPath, ...dirsToCreate].some(file => isPathInside(realpath(openclawDir), realpath(file)))) {
    throw new CliError("SOURCE_OVERLAP", "OODA config and state must be outside the OpenClaw directory", EXIT.ATTENTION);
  }
  // Construction opens (and can create) ooda.db. Still acquire the authoritative lock below.
  const busy = (lockPath: string, pid: number) => new CliError("DAEMON_RUNNING",
    `A live daemon (pid ${pid}) holds ${lockPath}; run ooda stop before --apply`, EXIT.BUSY, { pid, lockPath });
  const daemonLock = path.join(config.agent.stateDir, "ooda.lock");
  const livePid = readLiveLockPid(daemonLock, { reclaimTorn: true });
  if (livePid !== null) throw busy(daemonLock, livePid);
  const { OodaDaemon } = await import("../../daemon.ts");
  // Generated policies are live in memory before any import; they reach ooda.json under the lock, ahead of the first upsert.
  const daemon = new OodaDaemon(Object.keys(generatedToolPolicies).length
    ? { ...config, toolPolicies: { ...config.toolPolicies, ...generatedToolPolicies } } : config, { configPath, localOnly: true });
  const strict = config.toolAccess !== undefined || config.cron.policyName !== undefined;
  const openclaw = cronAudit.filter(({ source }) => source === "openclaw");
  let release: (() => void) | undefined;
  try {
    // The lock comes first: nothing (config or database) changes while a live daemon owns the state.
    try {
      // A job policy or cap is captured against the full tool catalog, so plugins load as under a strict config.
      const capped = (id: string) => oodaJobs.some((job) => job.id === id && (job.policyName !== undefined || job.toolCap !== undefined));
      if (strict || openclaw.some(({ id, importable, input }) => importable && (input?.policyName || (updateExisting && capped(id))))) await daemon.start();
      else { release = daemon.db.acquireDaemonLock(); daemon.db.migrate(); }
    } catch (err) {
      if (!(err instanceof PidLockBusyError)) throw err;
      throw busy(err.lockPath, err.pid);
    }
    const applied = { ownerDelivery: "unchanged" as "unchanged" | "stamped", config: [] as string[], toolPolicies: [] as string[], configBackup: null as string | null,
      sessions: undefined as SessionChanges | undefined,
      browserProfiles: [] as { name: string; copied: boolean; reason?: string }[],
      imported: [] as string[], updated: [] as string[], backfilled: [] as string[],
      skipped: [] as { id: string; reason: string }[], failed: [] as { id: string; reason: string }[] };
    // Only policies an upsert below will use; the existence check re-reads under the lock.
    const policies = Object.entries(generatedToolPolicies).filter(([name]) => openclaw.some(({ id, importable, input }) =>
      importable && input?.policyName === name && (updateExisting || daemon.cron.getJob(id) === null)));
    const destination = flagTarget ?? derived;
    const stamp = destination !== undefined && !isDeepStrictEqual(authored.ownerDelivery, destination);
    let expectedConfig = authoredText;
    // Only publish settings for installed profiles. Replan from the authored config to preserve any existing overrides.
    const settings = { ...browser?.settings };
    if (browser && browser.check.status !== "fail") for (const profile of browser.profiles) {
      try {
        const reason = copyBrowserProfile(openclawDir, profile);
        applied.browserProfiles.push({ name: profile.name, copied: !reason, reason });
      } catch (err) {
        delete settings[profile.targetName];
        applied.failed.push({ id: `browser:${profile.name}`, reason: errorMessage(err) });
      }
    }
    if (applied.failed.length) {
      plan = planSettings(Object.keys(settings).length ? settings : undefined);
      planned = Object.keys(plan.changes).length > 0;
    }
    const raw = planned ? plan.raw : authoredBefore;
    const persistConfig = async () => {
      const { Releases } = await import("../releases.ts");
      const releases = new Releases(configPath);
      await releases.locked(async () => {
        const { pendingTransaction, pendingStop } = releases.state();
        if (pendingTransaction || pendingStop) throw new CliError("UPDATE_RECOVERY_REQUIRED", "An update is mid-flight; run ooda update status first", EXIT.ATTENTION);
        // Edit the authored JSON, not the loaded config, so every ${VAR} expression is written back verbatim.
        const before = readAuthored(configPath);
        if (before !== expectedConfig) throw new CliError("CONFIG_CHANGED", `${configPath} changed during migration; rerun`, EXIT.BUSY);
        const next = JSON.stringify(raw, null, 2) + "\n";
        validateAuthored(configPath, next);
        applied.configBackup ??= backupAuthored(configPath, before, (file) => releases.recordBackup(file));
        replaceAuthored(configPath, before, next);
        expectedConfig = next;
      });
    };
    if (stamp || policies.length || planned) {
      if (stamp) raw.ownerDelivery = destination;
      const current = obj(raw.toolPolicies);
      const changed = policies.filter(([name, policy]) => Object.hasOwn(current, name) && !isDeepStrictEqual(current[name], policy)).map(([name]) => name);
      if (changed.length) throw new CliError("TOOL_POLICY_CONFLICT", `${configPath} changed tool policy ${changed.join(", ")} during migration; rerun`, EXIT.ATTENTION);
      if (policies.length) raw.toolPolicies = { ...current, ...Object.fromEntries(policies) };
      await persistConfig();
      if (stamp) applied.ownerDelivery = "stamped";
      applied.config = Object.keys(plan.changes);
      applied.toolPolicies = policies.map(([name]) => name);
    }
    let heartbeatImported = false;
    const ownerCreator: ToolAuthority | undefined = owner.principal && { principal: owner.principal, lane: "user" };
    const slackAccount = str(enabledPlugins.find(({ id }) => id === "ooda-slack")?.config?.accountId) ?? "default";
    for (const audit of openclaw) {
      // A job bound to a Slack thread acts as the owner in that thread, so its turns never load the owner's private DM context there.
      const creator = ownerCreator && audit.route ? { ...ownerCreator, principal: { ...ownerCreator.principal, ...audit.route,
        accountId: ownerCreator.principal.accountId ?? slackAccount, chatType: "channel" as const } } : ownerCreator;
      if (!audit.importable) { applied.skipped.push({ id: audit.id, reason: audit.blocking.join("; ") }); continue; }
      // Re-read under the lock: the pre-lock snapshot is advisory.
      const previous = daemon.cron.getJob(audit.id);
      const exists = previous !== null;
      if (exists && !updateExisting) {
        if (audit.name === "heartbeat-main" && storedHeartbeat(previous)) heartbeatImported = true;
        applied.skipped.push({ id: audit.id, reason: "exists" });
        continue;
      }
      // Updates cannot change a stored creator. Never bind a private creator to a shared Slack session.
      const origin = previous?.creatorPrincipal?.principal;
      if (origin && audit.route && (origin.medium !== "slack" || origin.chatType !== "channel"
        || origin.channelId !== audit.route.channelId || origin.threadId !== audit.route.threadId)) {
        applied.skipped.push({ id: audit.id, reason: "Slack session differs from the stored creator context; manual review required" });
        continue;
      }
      if (previous && config.toolAccess && uncapped(previous) && audit.input?.policyName) {
        applied.skipped.push({ id: audit.id, reason: "assign a policy explicitly before importing toolsAllow onto a legacy job" });
        continue;
      }
      try {
        // Under a tool policy, capture the owner's authority (under the job's own policy, else the default cron policy, as a
        // CLI add --policy would) so the scheduler's operator capture cannot replace it.
        const policyName = audit.input!.policyName ?? config.cron.policyName;
        const security = (strict || audit.input!.policyName) && creator && !exists ? daemon.cron.captureAuthority(null, creator,
          daemon.engine.resolveToolPolicy(creator.principal, creator.lane, { jobId: audit.id }), policyName) : undefined;
        // Preserve live OODA triggerState when updating a job that still has a trigger; only clear it when removed.
        const patch = exists && audit.input!.triggerScript ? { ...audit.input!, triggerState: undefined } : audit.input!;
        daemon.cron.upsertJob({ ...patch, createdBy: "openclaw-migrate", creatorPrincipal: creator, ...security });
        (exists ? applied.updated : applied.imported).push(audit.id);
        if (audit.name === "heartbeat-main" && patch.enabled) heartbeatImported = true;
      } catch (err) { applied.failed.push({ id: audit.id, reason: errorMessage(err) }); }
    }
    if (disableHeartbeat && heartbeatImported) {
      raw.cron = { ...obj(raw.cron), heartbeat: { ...heartbeat, enabled: false } };
      await persistConfig();
      plan.changes["cron.heartbeat.enabled"] = false;
      applied.config.push("cron.heartbeat.enabled");
    }
    if (updateExisting) {
      for (const job of daemon.cron.listJobs().filter(({ creatorPrincipal }) => !creatorPrincipal)) {
        // upsertCronJob COALESCEs creator_principal_json, so an existing creator is never overwritten.
        try { daemon.cron.upsertJob({ id: job.id, creatorPrincipal: ownerCreator }); applied.backfilled.push(job.id); }
        catch (err) { applied.failed.push({ id: job.id, reason: errorMessage(err) }); }
      }
    }
    if (sessions?.report?.importable && sessions.apply) {
      try {
        applied.sessions = sessions.apply(updateExisting);
        const skipped = applied.sessions.skipped;
        if (skipped) checks.push({ id: "skipped-sessions", status: "warn", detail: skipped.map(item => item.reason).join("\n") });
      } catch (err) { applied.failed.push({ id: "openclaw-sessions", reason: errorMessage(err) }); }
    }
    if (applied.failed.length) {
      checks.push({ id: "apply-errors", status: "fail", detail: applied.failed.map(({ id, reason }) => `${id}: ${reason}`).join("\n") });
    }
    return report(applied);
  } finally {
    release?.();
    await daemon.stop();
  }
}
