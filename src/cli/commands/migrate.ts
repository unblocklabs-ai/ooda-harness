import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { isDeepStrictEqual, parseEnv } from "node:util";
import { expandHome, findOwnerDirectConversation, isVerifiedOwner, stateDbPath, thinkingLevels } from "../../config.ts";
import { errorMessage } from "../../core/errors.ts";
import { PidLockBusyError } from "../../core/pid-lock.ts";
import { readCronJobs } from "../../cron/read.ts";
import type { CronScheduler } from "../../cron/scheduler.ts";
import { validateTriggerScript } from "../../cron/trigger.ts";
import { normalizeIdentityHandle, principalFromHandle, type IdentitySnapshot } from "../../identities.ts";
import { inspectReadOnly, listVerifiedDirectConversations } from "../../store/records.ts";
import type { ToolAuthority } from "../../tool-policy.ts";
import type { CronJob, OodaConfig, Principal } from "../../types.ts";
import { authoredObject, backupAuthored, loadCliAuthority, loadCliConfig, readAuthored, replaceAuthored, validateAuthored } from "../authored.ts";
import { fallbackRoutesCheck, ownerDeliveryCheck, runnerBinaries, type Check } from "../checks.ts";
import { parseArgs, printJson, usage, type CommandContext } from "../context.ts";
import { CliError, EXIT } from "../errors.ts";

type Raw = Record<string, unknown>;
type JobInput = Parameters<CronScheduler["upsertJob"]>[0];
/** A legacy reference: where it is (line is 1-based) and the matched command, variable or path, never the line around it. */
type Ref = { where: string; line: number; match: string };
type Owner = { verified: boolean; detail: string; principal?: Principal };
type Audit = {
  id: string; name: string; source: "openclaw" | "ooda"; importable: boolean; exists: boolean;
  blocking: string[]; notes: string[]; legacyRefs: Ref[]; creator: "missing" | "unverified" | "verified" | "will-stamp";
  input?: JobInput;
};

const USAGE = "Usage: ooda migrate openclaw [--from <dir>] [--apply] [--update-existing] " +
  "[--owner-medium <medium> --owner-channel <channelId>] [--owner-user <userId>] [--owner-account <accountId>]";
const obj = (value: unknown): Raw => value && typeof value === "object" && !Array.isArray(value) ? value as Raw : {};
const str = (value: unknown) => typeof value === "string" && value.trim() ? value : undefined;
const scriptRef = /[^\s'"`;|&()<>=]+\.(?:sh|bash|zsh|mjs|cjs|js|ts|py)\b/g;
const shellQuote = (arg: string) => /^[\w@%+=:,./-]+$/.test(arg) ? arg : `'${arg.replaceAll("'", `'\\''`)}'`;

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

/** OpenClaw `delivery.to` carries a route prefix (`channel:C…`, `slack:…`, `user:U…`); OODA wants the bare medium and channel ID. */
function mapDelivery(delivery: Raw, ownerMedium: string | undefined, slackEnabled: boolean, notes: string[]): Partial<JobInput> {
  if (delivery.mode === "webhook") return notes.push("webhook delivery has no OODA equivalent; delivery is off"), { deliveryMode: "none" };
  if (delivery.mode !== "announce") return { deliveryMode: "none" };
  let to = str(delivery.to);
  let prefixMedium: string | undefined;
  for (let prefix; to && (prefix = /^(channel|slack|imessage|user):/i.exec(to)?.[1]?.toLowerCase());) {
    if (prefix === "slack" || prefix === "imessage") prefixMedium ??= prefix;
    if (prefix === "user") notes.push(`delivery targets a user ID (${to}); confirm the medium accepts it as a channel`);
    to = str(to.slice(prefix.length + 1));
  }
  const channel = str(delivery.channel);
  const medium = (channel !== "last" ? channel : undefined) ?? prefixMedium ?? ownerMedium
    ?? (slackEnabled && to && /^[CDGU][A-Z0-9]+$/.test(to) ? "slack" : undefined);
  if (!to || !medium) {
    notes.push(!to ? "announce delivery has no target; delivery is off"
      : `delivery medium "${channel ?? "(none)"}" is not resolvable; pass --owner-medium or enable the Slack plugin (delivery is off)`);
    return { deliveryMode: "none" };
  }
  if (delivery.accountId !== undefined) notes.push("delivery.accountId dropped (OODA uses the creator's account on its own channel)");
  return { deliveryMode: "announce", deliveryMedium: medium, deliveryChannel: to,
    ...(delivery.threadId != null && { deliveryThreadTs: String(delivery.threadId) }) };
}

function mapOpenClawJob(job: Raw, ownerMedium: string | undefined, slackEnabled: boolean, timezone: string) {
  const blocking: string[] = [];
  const notes: string[] = [];
  const schedule = obj(job.schedule);
  const payload = obj(job.payload);
  // Every source-owned field is explicit (null clears) so --update-existing drops a removed trigger, thread or override.
  const input: Raw = { timezone: str(schedule.tz) ?? timezone, model: null, thinking: null, timeoutSec: null, triggerScript: null,
    deliveryMedium: null, deliveryChannel: null, deliveryThreadTs: null };
  if (schedule.kind === "cron" && str(schedule.expr)) {
    Object.assign(input, { scheduleKind: "cron", scheduleExpr: schedule.expr });
    if (Number(schedule.staggerMs) > 0) notes.push("schedule.staggerMs dropped");
  } else if (schedule.kind === "every" && Number(schedule.everyMs) > 0) {
    Object.assign(input, { scheduleKind: "every", scheduleExpr: String(Math.ceil(Number(schedule.everyMs) / 1000)) });
    if (schedule.anchorMs !== undefined) notes.push("schedule.anchorMs dropped");
  } else if (schedule.kind === "at" && str(schedule.at)) Object.assign(input, { scheduleKind: "at", scheduleExpr: schedule.at });
  else blocking.push(schedule.kind === "on-exit" ? "on-exit schedules have no OODA equivalent" : `unsupported schedule ${JSON.stringify(schedule.kind ?? null)}`);

  let sessionTarget = str(job.sessionTarget) ?? "isolated";
  if (payload.kind === "agentTurn" && str(payload.message)) {
    Object.assign(input, { payloadKind: "agentTurn", payloadText: payload.message, ...(str(payload.model) && { model: payload.model }) });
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
  } else blocking.push(`unsupported payload ${JSON.stringify(payload.kind ?? null)} or empty text/argv`);
  if (typeof payload.timeoutSeconds === "number" && payload.timeoutSeconds >= 0) input.timeoutSec = payload.timeoutSeconds;
  // An explicit allowlist narrows the job; importing without it would widen its tools, so it needs a hand-made OODA policy.
  if (Array.isArray(payload.toolsAllow) && payload.toolsAllowIsDefault !== true) {
    blocking.push("payload.toolsAllow restricts this job's tools; create a matching tools policy and add it with ooda cron add --policy");
  }

  if (sessionTarget !== "main" && sessionTarget !== "isolated") {
    notes.push(`sessionTarget ${JSON.stringify(sessionTarget)} became isolated`);
    sessionTarget = "isolated";
  }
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
  if (job.failureAlert) notes.push("failureAlert dropped (OODA reports failures through objectives and owner delivery)");
  if (job.deleteAfterRun) notes.push("deleteAfterRun dropped (OODA keeps spent one-shot jobs)");
  Object.assign(input, mapDelivery(obj(job.delivery), ownerMedium, slackEnabled, notes),
    { id: str(job.id), name: str(job.name) ?? str(job.displayName) ?? str(job.id), enabled: job.enabled !== false, sessionTarget });
  if (!input.id) blocking.push("job has no id");
  return { input: input as JobInput, blocking, notes };
}

/** Pick the owner among configured owners/admins; flags only select, and a principal counts only if isVerifiedOwner accepts it. */
function resolveOwner(config: OodaConfig, identities: IdentitySnapshot, target: OodaConfig["ownerDelivery"], user?: string): Owner {
  const handle = (value: string) => { try { return normalizeIdentityHandle(value); } catch { return undefined; } };
  const medium = target?.medium;
  const known = [...new Set([...identities.people._owner?.handles ?? [], ...config.permissions.admin.map(handle)])]
    .filter((value): value is string => !!value && (!medium || value.startsWith(`${medium}:`)));
  let handles = known;
  if (user) {
    const exact = handle(medium && !user.startsWith(`${medium}:`) ? `${medium}:${user}` : user);
    const matched = known.filter((value) => value === exact || value.toLowerCase().endsWith(`:${user.toLowerCase()}`));
    handles = matched.length ? matched : exact ? [exact] : [];
  }
  const where = medium ? `on ${medium}` : "on any medium";
  if (handles.length !== 1) {
    return { verified: false, detail: handles.length ? `Several owner identities ${where} (${handles.join(", ")}); pass --owner-user`
      : `No owner identity ${user ? `matching --owner-user ${user}` : where} in identities.owner, the _owner person or permissions.admin` };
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
  const { values } = parseArgs({ args, options: { from: string, apply: { type: "boolean" }, "update-existing": { type: "boolean" },
    "owner-medium": string, "owner-channel": string, "owner-user": string, "owner-account": string } });
  const [flagMedium, flagChannel, flagAccount] = [values["owner-medium"], values["owner-channel"], values["owner-account"]];
  if (!flagMedium !== !flagChannel || (flagAccount && !flagMedium)) {
    throw usage("--owner-medium and --owner-channel go together (and --owner-account needs both)");
  }
  const apply = values.apply === true;
  const updateExisting = values["update-existing"] === true;
  const openclawDir = path.resolve(expandHome(values.from ?? "~/.openclaw"));
  const authority = loadCliAuthority(loadCliConfig(configPath).config, configPath);
  const { config, identities } = authority;
  const enabledPlugins = config.plugins.filter((plugin) => plugin.enabled !== false);
  const slackEnabled = enabledPlugins.some(({ id, package: pkg }) => /slack/i.test(`${id} ${pkg}`));
  const flagTarget = flagMedium && flagChannel ? { medium: flagMedium, channelId: flagChannel, ...flagAccount && { accountId: flagAccount } } : undefined;
  const target = flagTarget ?? config.ownerDelivery;
  const checks: Check[] = [];

  // OpenClaw jobs (read-only) and existing OODA jobs (read-only; a missing database is never created).
  const jobsFile = path.join(openclawDir, "cron", "jobs.json");
  let openclawJobs: Raw[] = [];
  try {
    const parsed: unknown = JSON.parse(fs.readFileSync(jobsFile, "utf8"));
    openclawJobs = (Array.isArray(parsed) ? parsed : obj(parsed).jobs as unknown[] ?? []).map(obj);
    checks.push({ id: "openclaw-jobs", status: "pass", detail: `${openclawJobs.length} job(s) in ${jobsFile}` });
  } catch (err) {
    const missing = (err as NodeJS.ErrnoException).code === "ENOENT";
    // Node's JSON.parse SyntaxError can quote surrounding source text, which may contain inline tokens.
    const detail = missing ? `No ${jobsFile}` : err instanceof SyntaxError ? `${jobsFile}: invalid JSON (${err.name})` : `${jobsFile}: ${errorMessage(err)}`;
    checks.push({ id: "openclaw-jobs", status: missing ? "warn" : "fail", detail });
  }
  const dbPath = stateDbPath(config);
  let oodaJobs: CronJob[] = [];
  try { oodaJobs = readCronJobs(dbPath, { inspect: true }); }
  catch (err) { checks.push({ id: "ooda-cron", status: "fail", detail: `${dbPath}: ${errorMessage(err)}` }); }
  const oodaIds = new Set(oodaJobs.map(({ id }) => id));

  const owner = resolveOwner(config, identities, target, values["owner-user"]);
  const scan = legacyScanner(openclawDir, [config.agent.workspace, path.join(openclawDir, "workspace")]);
  const cronAudit: Audit[] = [
    ...openclawJobs.map((job): Audit => {
      const { input, blocking, notes } = mapOpenClawJob(job, target?.medium, slackEnabled, config.agent.timezone);
      const legacyRefs: Ref[] = [];
      for (const [where, text] of [["payload", obj(job.payload).message ?? obj(job.payload).text], ["payload", (obj(job.payload).argv as unknown[] | undefined)?.join(" ")],
        ["schedule", obj(job.schedule).command], ["trigger", obj(job.trigger).script]] as const) {
        if (typeof text === "string") scan(text, where, legacyRefs);
      }
      const id = String(job.id ?? "(no id)");
      return { id, name: String(input.name ?? id), source: "openclaw", importable: !blocking.length, exists: oodaIds.has(id),
        blocking, notes, legacyRefs, creator: owner.verified ? "will-stamp" : "missing", input };
    }),
    ...oodaJobs.map((job): Audit => {
      const legacyRefs = scan(job.payloadText, "payload", []);
      if (job.triggerScript) scan(job.triggerScript, "trigger", legacyRefs);
      const creator = job.creatorPrincipal;
      return { id: job.id, name: job.name, source: "ooda", importable: true, exists: true, notes: [], legacyRefs,
        blocking: job.triggerScript ? triggerBlockers(job.triggerScript, false) : [],
        creator: !creator ? "missing" : (creator.lane === "cli" && creator.principal.medium === "cli") || creator.principal.senderVerified === true
          ? "verified" : "unverified" };
    }),
  ];
  const label = (audit: Audit) => `${audit.source} job ${audit.id} (${audit.name})`;

  // (a) legacy OpenClaw CLI / env / path references, including authored ooda.json placeholders.
  const authoredText = readAuthored(configPath);
  const authored = authoredObject(configPath, authoredText);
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
  const needOwner = flagTarget !== undefined || updateExisting || cronAudit.some((audit) => audit.source === "openclaw" && audit.importable);
  checks.push({ id: "owner-principal", status: owner.verified ? "pass" : needOwner ? "fail" : "warn", detail: owner.detail,
    ...!owner.verified && { fix: "Add the owner handle to identities.owner, then pass --owner-medium/--owner-channel (and --owner-user to choose)" } });
  checks.push(listCheck("cron-creator", cronAudit.filter((audit) => audit.creator === "missing" || audit.creator === "unverified")
    .map((audit) => `${label(audit)}: creatorPrincipal ${audit.creator}${audit.source === "ooda" && audit.creator === "missing" ? " (backfill with --apply --update-existing)" : ""}`),
  "warn", "Every cron job has a verified creator"));

  const report = (applied?: unknown) => {
    const ok = !checks.some(({ status }) => status === "fail");
    printJson({ ok, mode: apply ? "apply" : "dry-run", openclawDir, configPath, checks,
      cronAudit: cronAudit.map(({ input: _input, ...audit }) => audit), envAudit, ...(applied !== undefined && { applied }) });
    return ok ? EXIT.OK : EXIT.ATTENTION;
  };
  if (!apply) return report();
  if (needOwner && !owner.verified) {
    throw new CliError("OWNER_UNVERIFIED", `No verified owner for --apply: ${owner.detail}`, EXIT.ATTENTION);
  }
  // An unreadable database must not look like an empty one: that would bypass duplicate protection.
  const unreadable = checks.find(({ id }) => id === "ooda-cron");
  if (unreadable) throw new CliError("OODA_DB_UNREADABLE", unreadable.detail, EXIT.ATTENTION);

  const { OodaDaemon } = await import("../../daemon.ts");
  const daemon = new OodaDaemon(config, { configPath, localOnly: true });
  const strict = config.toolAccess !== undefined || config.cron.policyName !== undefined;
  let release: (() => void) | undefined;
  try {
    // The lock comes first: nothing (config or database) changes while a live daemon owns the state.
    try {
      if (strict) await daemon.start();
      else { release = daemon.db.acquireDaemonLock(); daemon.db.migrate(); }
    } catch (err) {
      if (!(err instanceof PidLockBusyError)) throw err;
      throw new CliError("DAEMON_RUNNING", `A live daemon (pid ${err.pid}) holds ${err.lockPath}; run ooda stop before --apply`, EXIT.BUSY,
        { pid: err.pid, lockPath: err.lockPath });
    }
    const applied = { ownerDelivery: "unchanged" as "unchanged" | "stamped", configBackup: null as string | null,
      imported: [] as string[], updated: [] as string[], backfilled: [] as string[],
      skipped: [] as { id: string; reason: string }[], failed: [] as { id: string; reason: string }[] };
    if (flagTarget && !isDeepStrictEqual(authored.ownerDelivery, flagTarget)) {
      const { Releases } = await import("../releases.ts");
      const releases = new Releases(configPath);
      await releases.locked(async () => {
        const { pendingTransaction, pendingStop } = releases.state();
        if (pendingTransaction || pendingStop) throw new CliError("UPDATE_RECOVERY_REQUIRED", "An update is mid-flight; run ooda update status first", EXIT.ATTENTION);
        // Edit the authored JSON, not the loaded config, so every ${VAR} expression is written back verbatim.
        const before = readAuthored(configPath);
        const raw = authoredObject(configPath, before);
        raw.ownerDelivery = flagTarget;
        const next = JSON.stringify(raw, null, 2) + "\n";
        validateAuthored(configPath, next);
        applied.configBackup = backupAuthored(configPath, before, (file) => releases.recordBackup(file));
        replaceAuthored(configPath, before, next);
        applied.ownerDelivery = "stamped";
      });
    }
    const creator: ToolAuthority | undefined = owner.principal && { principal: owner.principal, lane: "user" };
    for (const audit of cronAudit.filter(({ source }) => source === "openclaw")) {
      if (!audit.importable) { applied.skipped.push({ id: audit.id, reason: audit.blocking.join("; ") }); continue; }
      // Re-read under the lock: the pre-lock snapshot is advisory.
      const exists = daemon.cron.getJob(audit.id) !== null;
      if (exists && !updateExisting) { applied.skipped.push({ id: audit.id, reason: "exists" }); continue; }
      try {
        // Under a tool policy, capture the owner's authority (under the default cron policy, as a CLI add would) so the
        // scheduler's operator capture cannot replace it.
        const security = strict && creator && !exists ? daemon.cron.captureAuthority(null, creator,
          daemon.engine.resolveToolPolicy(creator.principal, creator.lane, { jobId: audit.id }), config.cron.policyName) : undefined;
        // Preserve live OODA triggerState when updating a job that still has a trigger; only clear it when removed.
        const patch = exists && audit.input!.triggerScript ? { ...audit.input!, triggerState: undefined } : audit.input!;
        daemon.cron.upsertJob({ ...patch, createdBy: "openclaw-migrate", creatorPrincipal: creator, ...security });
        (exists ? applied.updated : applied.imported).push(audit.id);
      } catch (err) { applied.failed.push({ id: audit.id, reason: errorMessage(err) }); }
    }
    if (updateExisting) {
      for (const job of daemon.cron.listJobs().filter(({ creatorPrincipal }) => !creatorPrincipal)) {
        // upsertCronJob COALESCEs creator_principal_json, so an existing creator is never overwritten.
        try { daemon.cron.upsertJob({ id: job.id, creatorPrincipal: creator }); applied.backfilled.push(job.id); }
        catch (err) { applied.failed.push({ id: job.id, reason: errorMessage(err) }); }
      }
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
