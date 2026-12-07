import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { domainToASCII } from "node:url";
import type { OodaConfig, Principal } from "./types.ts";

export const internalIdentityMedia: ReadonlySet<string> = new Set(["cli", "internal", "cron", "heartbeat", "subagent", "api"]);
export const identityIdPattern = /^[A-Za-z0-9_.-]+$/;
const slackId = /^[A-Za-z0-9_-]+$/;

function normalizeDomain(value: string): string | undefined {
  if (/[\s@:/?#\\%]/.test(value)) return;
  const domain = domainToASCII(value.toLowerCase());
  if (domain && domain.split(".").every((label) => /^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$/.test(label))) return domain;
}

function normalizeAddress(value: string): string | undefined {
  const [mailbox, domain, ...extra] = value.split("@");
  if (!mailbox || !domain || extra.length || /[\s:<>]/.test(mailbox)) return;
  const normalized = normalizeDomain(domain);
  if (normalized) return `${mailbox.toLowerCase()}@${normalized}`;
}

/** Canonical provider handle. Domain and workspace handles describe group membership, not people. */
export function normalizeIdentityHandle(value: string, group = false): string {
  const handle = value.trim();
  const invalid = () => new Error(`Invalid ${group ? "group" : "person"} handle: ${JSON.stringify(value)}`);
  const [provider, ...parts] = handle.split(":");
  const medium = provider.toLowerCase();
  if (!/^[a-z][a-z0-9_-]*$/.test(medium) || internalIdentityMedia.has(medium) || /[\x00-\x1f\x7f]/.test(handle)) throw invalid();
  if (medium === "slack") {
    const [first, second] = parts;
    if (parts.length !== 2 || !slackId.test(second) || !slackId.test(first)) throw invalid();
    if (first.toLowerCase() === "workspace") {
      if (!group) throw invalid();
      return `slack:workspace:${second.toUpperCase()}`;
    }
    if (first.toLowerCase() === "user" || first.toLowerCase() === "channel" || first.toLowerCase() === "dm") throw invalid();
    return `slack:${first.toUpperCase()}:${second.toUpperCase()}`;
  }
  if (medium === "email") {
    if (group && parts.length === 2 && parts[0].toLowerCase() === "domain") {
      const domain = normalizeDomain(parts[1]);
      if (domain) return `email:domain:${domain}`;
    }
    const address = parts.length === 1 && normalizeAddress(parts[0]);
    if (address) return `email:${address}`;
    throw invalid();
  }
  if (parts.length !== 1 || !parts[0] || parts[0].includes("*")) throw invalid();
  const id = parts[0];
  if (medium === "imessage" && /^\+[0-9 ().-]+$/.test(id) && /[0-9]/.test(id)) return `imessage:+${id.replace(/\D/g, "")}`;
  if (/\s/.test(id)) throw invalid();
  return `${medium}:${medium === "imessage" && id.includes("@") ? normalizeAddress(id) ?? id : id}`;
}

/** Durable attested facts; never persist core-resolved identity or trust tier. */
export function rawPrincipal(principal: Principal): Principal {
  const { medium, accountId, userId, userName, channelId, threadId, messageId, chatType,
    isBot, workspaceId, isGuest, senderVerified } = principal;
  return { medium, accountId, userId, userName, channelId, threadId, messageId, chatType,
    isBot, workspaceId, isGuest, senderVerified };
}

function rawHandle(principal: Principal): string | undefined {
  if (!principal.userId || internalIdentityMedia.has(principal.medium)) return;
  if (principal.medium === "slack" && !principal.workspaceId) return;
  const parts = principal.medium === "slack"
    ? [principal.medium, principal.workspaceId, principal.userId] : [principal.medium, principal.userId];
  try { return normalizeIdentityHandle(parts.join(":")); }
  catch { return; }
}

export function verifiedHandle(principal: Principal): string | undefined {
  return principal.senderVerified === true ? rawHandle(principal) : undefined;
}

function verifiedIdentityHandles(principal: Principal): string[] {
  if (principal.senderVerified !== true) return [];
  const handle = verifiedHandle(principal);
  const handles = handle ? [handle] : [];
  if (principal.medium === "slack" && principal.isBot === false && principal.isGuest === false &&
      principal.workspaceId && slackId.test(principal.workspaceId)) {
    handles.push(`slack:workspace:${principal.workspaceId.toUpperCase()}`);
  }
  if (principal.medium === "email" && handle) handles.push(`email:domain:${handle.split("@")[1]}`);
  return handles;
}

export function matchesPrincipalHandle(rule: string, principal: Principal, deny: boolean): boolean {
  if (!rule.includes(":")) return false;
  let handle: string;
  try { handle = normalizeIdentityHandle(rule, true); }
  catch { return false; }
  return principal.senderVerified === true ? verifiedIdentityHandles(principal).includes(handle)
    : deny && rawHandle(principal) === handle;
}

export function principalFromHandle(value: string, verified = true): Principal {
  if (value === "cli") return { medium: "cli", chatType: "direct" };
  const [medium, id, sender] = normalizeIdentityHandle(value).split(":");
  return { medium, userId: sender ?? id, chatType: "direct", senderVerified: verified, isBot: false, isGuest: false,
    ...(medium === "slack" && { workspaceId: id }) };
}

type PersonEntry = { name?: string; groups: string[]; handles: string[]; sources: string[] };
type GroupEntry = { handles: string[]; sources: string[] };
type IdentityResolution = { personId?: string; groups: string[] };

export interface IdentitySnapshot {
  identityFingerprint: string;
  identityFiles: string[];
  watchPaths: string[];
  people: Readonly<Record<string, PersonEntry>>;
  groups: Readonly<Record<string, GroupEntry>>;
  warnings: string[];
  resolvePrincipalIdentity(principal: Principal): IdentityResolution;
  enrichPrincipal(principal: Principal): Principal;
}

function object(value: unknown, context: string, keys?: readonly string[]): Record<string, unknown> {
  if (value === null || typeof value !== "object" || Array.isArray(value) ||
    (keys && Object.keys(value).some((key) => !keys.includes(key)))) throw new Error(`${context}: invalid identity schema`);
  return value as Record<string, unknown>;
}

function strings(value: unknown, context: string): string[] {
  if (value === undefined) return [];
  if (!Array.isArray(value) || value.some((item) => typeof item !== "string" || !item.trim())) {
    throw new Error(`${context}: expected an array of non-empty strings`);
  }
  return value;
}

function validId(id: string, context: string): string {
  if (!identityIdPattern.test(id)) throw new Error(`${context}: invalid identity id ${JSON.stringify(id)}`);
  return id;
}

function readLayer(file: string, optional: boolean, warnings: string[]): unknown {
  let fd: number;
  try { fd = fs.openSync(file, fs.constants.O_RDONLY | fs.constants.O_NONBLOCK); }
  catch (err) {
    if (optional && (err as NodeJS.ErrnoException).code === "ENOENT") return;
    throw new Error(`Cannot open identity file: ${file}`, { cause: err });
  }
  try {
    const stat = fs.fstatSync(fd);
    if (!stat.isFile() || (process.getuid && stat.uid !== process.getuid()) || (stat.mode & 0o022) !== 0) {
      throw new Error(`Insecure identity file: ${file}; must be a regular file owned by the daemon user and not group/world-writable`);
    }
    if ((stat.mode & 0o777) !== 0o600) warnings.push(`Identity file ${file}: recommend chmod 0600`);
    const data = fs.readFileSync(fd, "utf8");
    try { return JSON.parse(data) as unknown; }
    catch { throw new Error(`Invalid JSON in identity file: ${file}`); }
  } finally { fs.closeSync(fd); }
}

function union(...lists: readonly string[][]): string[] {
  return [...new Set(lists.flat())].sort();
}

export function loadIdentities(cfg: OodaConfig, configPath?: string): IdentitySnapshot {
  const configured = cfg.identities?.files;
  const base = configPath ? path.dirname(configPath) : process.cwd();
  const watchPaths = (configured ?? [path.join(os.homedir(), ".ooda", "identities.json")]).map((file) =>
    path.resolve(base, file.startsWith("~/") ? path.join(os.homedir(), file.slice(2)) : file));
  const people: Record<string, PersonEntry> = Object.create(null);
  const groups: Record<string, GroupEntry> = Object.create(null);
  const personByHandle = new Map<string, string>();
  const groupByHandle = new Map<string, string[]>();
  const warnings: string[] = [];
  const identityFiles: string[] = [];

  function mergePerson(id: string, person: Record<string, unknown>, source: string) {
    validId(id, source);
    if (person.name !== undefined && (typeof person.name !== "string" || !person.name.trim())) {
      throw new Error(`${source}: people.${id}.name must be a non-empty string`);
    }
    const personGroups = strings(person.groups, source).map((group) => validId(group, source));
    const handles = strings(person.handles, source).map((handle) => normalizeIdentityHandle(handle));
    for (const handle of handles) {
      const prior = personByHandle.get(handle);
      if (prior !== undefined && prior !== id) throw new Error(`Identity handle collision: ${handle} belongs to ${prior} and ${id} (${source})`);
      personByHandle.set(handle, id);
    }
    const existing = people[id];
    const name = person.name ?? existing?.name;
    people[id] = { ...(name !== undefined && { name }), groups: union(existing?.groups ?? [], personGroups),
      handles: union(existing?.handles ?? [], handles), sources: union(existing?.sources ?? [], [source]) };
    for (const group of personGroups) mergeGroup(group, {}, source);
  }

  function mergeGroup(id: string, entry: Record<string, unknown>, source: string) {
    validId(id, source);
    const handles = strings(entry.handles, source).map((handle) => normalizeIdentityHandle(handle, true));
    for (const handle of handles) groupByHandle.set(handle, union(groupByHandle.get(handle) ?? [], [id]));
    groups[id] = { handles: union(groups[id]?.handles ?? [], handles), sources: union(groups[id]?.sources ?? [], [source]) };
  }

  for (const file of watchPaths) {
    const layer = readLayer(file, configured === undefined, warnings);
    if (layer === undefined) continue;
    const data = object(layer, file, ["version", "people", "groups"]);
    if (data.version !== 1) throw new Error(`${file}: identity version must be 1`);
    for (const [id, entry] of Object.entries(object(data.people === undefined ? {} : data.people, file))) {
      mergePerson(id, object(entry, `${file}: people.${id}`, ["name", "handles", "groups"]), file);
    }
    for (const [id, entry] of Object.entries(object(data.groups === undefined ? {} : data.groups, file))) {
      mergeGroup(id, object(entry, `${file}: groups.${id}`, ["handles"]), file);
    }
    identityFiles.push(file);
  }
  if (cfg.identities?.owner?.length) mergePerson("_owner", { groups: ["owner"], handles: cfg.identities.owner }, "ooda.json:identities.owner");

  function resolvePrincipalIdentity(principal: Principal): IdentityResolution {
    const handles = verifiedIdentityHandles(principal);
    const personId = personByHandle.get(handles[0] ?? "");
    return { ...(personId !== undefined && { personId }), groups: union(personId ? people[personId].groups : [],
      ...handles.map((handle) => groupByHandle.get(handle) ?? [])) };
  }
  const ordered = <T>(entries: Record<string, T>) => Object.fromEntries(Object.keys(entries).sort().map((id) => [id, entries[id]]));
  const snapshot = { identityFiles, people: ordered(people), groups: ordered(groups) };
  const identityFingerprint = createHash("sha256").update(JSON.stringify(snapshot)).digest("hex");
  return { ...snapshot, identityFingerprint, watchPaths, warnings, resolvePrincipalIdentity,
    enrichPrincipal: (principal) => ({ ...rawPrincipal(principal), ...resolvePrincipalIdentity(principal) }) };
}
