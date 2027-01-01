import type { ConversationRecord, Principal, SignalAudience, TurnLane } from "@unblocklabs/ooda-sdk";
import { classifyPrincipal, isAdminPrincipal, isSharedAudience, matchesPrincipalList } from "../config.ts";
import { internalIdentityMedia, rawPrincipal, verifiedHandle, type IdentitySnapshot } from "../identities.ts";
import type { StateDb } from "../store/db.ts";
import type { AudienceIsolationMode, ObjectiveRecord, OodaConfig } from "../types.ts";

// Single centrally resolved visibility policy for a turn, tool call, or objective.
// Separates WHO is acting (verified identity), WHAT they may do (tool grant), and WHO will see the result (readers).

export interface ConversationRoute {
  readonly medium: string;
  readonly accountId?: string;
  readonly channelId?: string;
  readonly threadId?: string;
}

export type Audience =
  | { readonly kind: "node"; readonly conversationId?: string }
  | { readonly kind: "person"; readonly keys: readonly string[]; readonly conversationId?: string; readonly route?: ConversationRoute }
  | { readonly kind: "conversation"; readonly id: string; readonly route?: ConversationRoute; readonly shared: boolean }
  | { readonly kind: "route"; readonly route: ConversationRoute; readonly shared: boolean }
  | { readonly kind: "unknown" };

export interface LivePrincipalIdentity {
  /** Raw attested facts plus live-resolved personId/groups. */
  principal: Principal;
  denied: boolean;
  /** Present only when the medium verified the sender. */
  personId?: string;
  /** Normalized verified provider handle, e.g. `slack:T123:U456`. Internal media (cli, api, cron) never have one. */
  verifiedHandle?: string;
  /** Sorted keys used for same-principal matching. Empty means "never the same principal as anyone". */
  keys: string[];
}

export interface ResourceOrigin {
  readonly conversationId?: string | null;
  readonly chatType?: string | null;
  readonly medium?: string | null;
  readonly accountId?: string | null;
  readonly channelId?: string | null;
  readonly threadId?: string | null;
  readonly principal?: Principal | null;
}

export interface TurnView {
  readonly mode: AudienceIsolationMode;
  readonly actor: LivePrincipalIdentity;
  readonly owner: boolean;
  readonly localOperator: boolean;
  readonly readers: readonly [Audience, ...Audience[]];
  /** Whether `privateOnly: true` bootstrap files may load for this turn. */
  readonly allowsPrivateBootstrap: boolean;
  /** Whether every reader in this turn may see a signal/state with `audience`. */
  canSee(audience: SignalAudience | null | undefined): boolean;
  /** Whether every reader in this turn may see a resource (objective, note, run, session) from `origin`. */
  canSeeOrigin(origin: ResourceOrigin, opts?: { linked?: boolean }): boolean;
}

export type VisibilityDb = Pick<StateDb, "getConversation" | "findConversationByRoute">;

/**
 * Re-resolves a durable raw principal against today's identities and denies. Only a medium-verified sender
 * yields a personId or handle, so a CLI `--user` (or any unverified userId) never proves a Slack identity.
 */
export function resolveLivePrincipalIdentity(
  cfg: OodaConfig, identities: IdentitySnapshot, raw: Principal,
): LivePrincipalIdentity {
  const base = rawPrincipal(raw);
  const principal = identities.enrichPrincipal(base);
  const denied = classifyPrincipal(cfg, principal) === "denied";
  if (denied || base.senderVerified !== true) return { principal, denied, keys: [] };
  const handle = verifiedHandle(base);
  const personId = principal.personId;
  const keys = [personId && `person:${personId}`, handle && `handle:${handle}`].filter((key): key is string => !!key).sort();
  return { principal, denied, ...(personId && { personId }), ...(handle && { verifiedHandle: handle }), keys };
}

/** A medium-verified owner (`identities.owner`, else a permissions admin), or the local CLI operator. */
export function isOwnerPrincipal(cfg: OodaConfig, identities: IdentitySnapshot, principal: Principal | null | undefined): boolean {
  if (!principal) return false;
  if (principal.medium === "cli") return true;
  const live = resolveLivePrincipalIdentity(cfg, identities, principal);
  if (live.denied || principal.senderVerified !== true) return false;
  return cfg.identities?.owner?.length
    ? live.personId === "_owner" || matchesPrincipalList(cfg.identities.owner, live.principal)
    : isAdminPrincipal(cfg, live.principal);
}

/** Verified identity keys for a principal (including local CLI operator key). */
export function principalIdentityKeys(
  cfg: OodaConfig, identities: IdentitySnapshot, principal: Principal | null | undefined,
): { keys: string[]; denied: boolean } {
  if (!principal) return { keys: [], denied: false };
  if (principal.medium === "cli") return { keys: ["local:cli"], denied: false };
  const live = resolveLivePrincipalIdentity(cfg, identities, principal);
  return { keys: live.keys, denied: live.denied };
}

export function audienceMode(cfg: Pick<OodaConfig, "permissions">): AudienceIsolationMode {
  return cfg.permissions.audienceIsolation === "strict" ? "strict" : "off";
}

function conversationRoute(conv: ConversationRecord): ConversationRoute {
  return {
    medium: conv.medium,
    ...(conv.accountId ? { accountId: conv.accountId } : {}),
    ...(conv.nativeChannelId ? { channelId: conv.nativeChannelId } : {}),
    ...(conv.threadId ? { threadId: conv.threadId } : {}),
  };
}

function principalRoute(principal: Principal): ConversationRoute | undefined {
  if (!principal.channelId) return undefined;
  return {
    medium: principal.medium,
    ...(principal.accountId ? { accountId: principal.accountId } : {}),
    channelId: principal.channelId,
    ...(principal.threadId ? { threadId: principal.threadId } : {}),
  };
}

function routeMatches(route: ConversationRoute | undefined, target: Pick<SignalAudience, "medium" | "accountId" | "channelId" | "threadId">): boolean {
  if (!route || !target.medium || !target.channelId) return false;
  if (route.medium !== target.medium || route.channelId !== target.channelId) return false;
  if (target.accountId && route.accountId !== target.accountId) return false;
  return !target.threadId || route.threadId === target.threadId;
}

function matchesPrincipalId(keys: readonly string[], principalId: string | undefined): boolean {
  if (!principalId || !keys.length) return false;
  return keys.includes(principalId) || keys.includes(`person:${principalId}`) || keys.includes(`handle:${principalId}`);
}

function sharesKey(a: readonly string[], b: readonly string[]): boolean {
  return a.length > 0 && b.some((key) => a.includes(key));
}

function audienceConversationId(audience: Audience): string | undefined {
  return audience.kind === "conversation" ? audience.id : audience.kind === "person" || audience.kind === "node" ? audience.conversationId : undefined;
}

/** Build a ResourceOrigin from a stored ConversationRecord, preserving verified peer identity for direct conversations. */
export function originFromConversationRecord(conv: ConversationRecord): ResourceOrigin {
  const peerPrincipal: Principal | undefined = conv.chatType === "direct" && conv.nativePeerId
    ? {
      medium: conv.medium,
      ...(conv.accountId ? { accountId: conv.accountId } : {}),
      userId: conv.nativePeerId,
      chatType: "direct",
      senderVerified: true,
    }
    : undefined;
  return {
    conversationId: conv.conversationId,
    chatType: conv.chatType,
    medium: conv.medium,
    accountId: conv.accountId,
    channelId: conv.nativeChannelId,
    threadId: conv.threadId,
    ...(peerPrincipal && { principal: peerPrincipal }),
  };
}

function audienceRoute(audience: Audience): ConversationRoute | undefined {
  return audience.kind === "conversation" || audience.kind === "person" || audience.kind === "route" ? audience.route : undefined;
}

/** Build the canonical reader audience for a stored conversation (or a fallback principal when unstored). */
export function audienceFromConversation(
  cfg: OodaConfig, identities: IdentitySnapshot, conv: ConversationRecord | null, fallbackPrincipal?: Principal,
): Audience {
  if (conv) {
    const route = conversationRoute(conv);
    if ((conv.chatType === "internal" || conv.medium === "cli") && conv.medium !== "subagent") {
      return { kind: "node", conversationId: conv.conversationId };
    }
    if (conv.chatType === "direct") {
      const keySet = new Set<string>();
      if (conv.nativePeerId) {
        const peerPrincipal: Principal = {
          medium: conv.medium,
          ...(conv.accountId ? { accountId: conv.accountId } : {}),
          userId: conv.nativePeerId,
          chatType: "direct",
          senderVerified: true,
        };
        for (const key of resolveLivePrincipalIdentity(cfg, identities, peerPrincipal).keys) keySet.add(key);
      }
      if (!keySet.size && fallbackPrincipal && fallbackPrincipal.medium === conv.medium && fallbackPrincipal.senderVerified === true
        && ((fallbackPrincipal.channelId && fallbackPrincipal.channelId === conv.nativeChannelId)
          || (conv.nativePeerId && fallbackPrincipal.userId === conv.nativePeerId))) {
        for (const key of resolveLivePrincipalIdentity(cfg, identities, fallbackPrincipal).keys) keySet.add(key);
      }
      if (keySet.size) return { kind: "person", keys: [...keySet].sort(), conversationId: conv.conversationId, route };
      return { kind: "conversation", id: conv.conversationId, route, shared: false };
    }
    if (isSharedAudience(conv.chatType)) return { kind: "conversation", id: conv.conversationId, route, shared: true };
    return { kind: "conversation", id: conv.conversationId, route, shared: conv.medium === "subagent" };
  }
  if (!fallbackPrincipal) return { kind: "unknown" };
  if (fallbackPrincipal.medium === "cli" || (fallbackPrincipal.chatType === "internal" && fallbackPrincipal.medium !== "subagent")) {
    return { kind: "node" };
  }
  const route = principalRoute(fallbackPrincipal);
  if (fallbackPrincipal.chatType === "direct") {
    const { keys } = resolveLivePrincipalIdentity(cfg, identities, fallbackPrincipal);
    return keys.length ? { kind: "person", keys, ...(route && { route }) } : { kind: "unknown" };
  }
  if (isSharedAudience(fallbackPrincipal.chatType)) {
    return route ? { kind: "route", route, shared: true } : { kind: "unknown" };
  }
  return { kind: "unknown" };
}

/** Resolve an explicit delivery destination (e.g. cron announcement target or Director reply route) into a reader Audience. */
export function audienceForDestination(
  cfg: OodaConfig, identities: IdentitySnapshot, db: VisibilityDb,
  dest: { medium: string; accountId?: string | null; channelId?: string | null; threadId?: string | null },
): Audience {
  if (internalIdentityMedia.has(dest.medium)) return { kind: "node" };
  if (!dest.channelId) return { kind: "unknown" };
  const exact = db.findConversationByRoute(dest.medium, dest.accountId ?? null, dest.channelId, dest.threadId ?? null);
  const conv = exact ?? (dest.threadId ? db.findConversationByRoute(dest.medium, dest.accountId ?? null, dest.channelId, null) : null);
  if (conv) return audienceFromConversation(cfg, identities, conv);
  // Unresolved external destination: never treated as private in strict mode.
  return {
    kind: "route",
    route: {
      medium: dest.medium,
      ...(dest.accountId ? { accountId: dest.accountId } : {}),
      channelId: dest.channelId,
      ...(dest.threadId ? { threadId: dest.threadId } : {}),
    },
    shared: true,
  };
}

/** Whether a reader audience is restricted to a private person, stored DM, or internal node (no shared room, no unknown recipient). */
export function isPrivateAudience(audience: Audience): boolean {
  return audience.kind === "node" || audience.kind === "person" || (audience.kind === "conversation" && !audience.shared);
}

/** Canonical publication audience for a watch-attached sensor owned by `objective`. */
export function audienceForObjective(cfg: OodaConfig, identities: IdentitySnapshot, objective: ObjectiveRecord): SignalAudience {
  const owner = isOwnerPrincipal(cfg, identities, objective.originPrincipal);
  const shared = isSharedAudience(objective.originChatType as Principal["chatType"]);
  if (owner && (!shared || audienceMode(cfg) === "off")) return { scope: "owner" };
  if (shared) {
    return {
      scope: "conversation",
      conversationId: objective.originConversationId,
      ...(objective.originMedium ? { medium: objective.originMedium } : {}),
      ...(objective.originAccountId ? { accountId: objective.originAccountId } : {}),
      ...(objective.originChannelId ? { channelId: objective.originChannelId } : {}),
      ...(objective.originThreadId ? { threadId: objective.originThreadId } : {}),
    };
  }
  const { keys } = principalIdentityKeys(cfg, identities, objective.originPrincipal);
  if (keys.length) return { scope: "principal", principalId: keys[0] };
  return { scope: "conversation", conversationId: objective.originConversationId };
}

/** Build the TurnView for an objective itself (used by watches and Attention Gate). */
export function turnViewForObjective(cfg: OodaConfig, identities: IdentitySnapshot, objective: ObjectiveRecord): TurnView {
  const route: ConversationRoute | undefined = objective.originMedium ? {
    medium: objective.originMedium,
    ...(objective.originAccountId ? { accountId: objective.originAccountId } : {}),
    ...(objective.originChannelId ? { channelId: objective.originChannelId } : {}),
    ...(objective.originThreadId ? { threadId: objective.originThreadId } : {}),
  } : undefined;
  const { keys, denied } = principalIdentityKeys(cfg, identities, objective.originPrincipal);
  const shared = isSharedAudience(objective.originChatType as Principal["chatType"]);
  const reader: Audience = shared
    ? { kind: "conversation", id: objective.originConversationId, ...(route && { route }), shared: true }
    : objective.originChatType === "internal" && objective.originMedium !== "subagent"
      ? { kind: "node", conversationId: objective.originConversationId }
      : keys.length
        ? { kind: "person", keys, conversationId: objective.originConversationId, ...(route && { route }) }
        : { kind: "conversation", id: objective.originConversationId, ...(route && { route }), shared: false };
  const actor: LivePrincipalIdentity = objective.originPrincipal.medium === "cli"
    ? { principal: objective.originPrincipal, denied: false, keys: ["local:cli"] }
    : resolveLivePrincipalIdentity(cfg, identities, objective.originPrincipal);
  return buildTurnView({
    cfg,
    identities,
    actor: denied ? { ...actor, denied: true, keys: [] } : actor,
    owner: !denied && isOwnerPrincipal(cfg, identities, objective.originPrincipal),
    localOperator: objective.originPrincipal.medium === "cli",
    readers: [reader],
  });
}

export interface ResolveTurnViewInput {
  cfg: OodaConfig;
  identities: IdentitySnapshot;
  db: Pick<StateDb, "getConversation">;
  principal: Principal;
  lane: TurnLane;
  conversationId?: string | null;
  conversation?: ConversationRecord | null;
  /** Inherited readers from a spawning parent (for subagents/workers). */
  inheritedReaders?: readonly Audience[];
  /** Additional readers beyond the execution conversation (e.g. cron announcement or reply destination). */
  extraReaders?: readonly Audience[];
  /** Attested local operator (CLI / private Unix socket). */
  operator?: boolean;
  /** Effective tool grant's owner bit when available (never widens owner beyond verified identity). */
  grantIsOwner?: boolean;
}

function dedupeReaders(readers: readonly Audience[]): [Audience, ...Audience[]] {
  const seen = new Map<string, Audience>();
  for (const reader of readers) {
    const key = JSON.stringify(readersFingerprint([reader])[0]);
    if (!seen.has(key)) seen.set(key, reader);
  }
  const ordered = [...seen.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([, r]) => r);
  return [ordered[0]!, ...ordered.slice(1)];
}

export function resolveTurnView(input: ResolveTurnViewInput): TurnView {
  const { cfg, identities, db, principal, lane } = input;
  const actor = resolveLivePrincipalIdentity(cfg, identities, principal);
  const localOperator = input.operator === true || (lane === "cli" && principal.medium === "cli" && input.grantIsOwner !== false);
  const owner = !actor.denied && (localOperator || isOwnerPrincipal(cfg, identities, principal));
  const conv = input.conversation !== undefined ? input.conversation
    : input.conversationId ? db.getConversation(input.conversationId) : null;
  const baseReaders: Audience[] = input.inheritedReaders?.length
    ? [...input.inheritedReaders]
    : [audienceFromConversation(cfg, identities, conv, principal)];
  const allReaders = dedupeReaders([...baseReaders, ...(input.extraReaders ?? [])]);
  return buildTurnView({ cfg, identities, actor, owner, localOperator, readers: allReaders });
}

function buildTurnView(params: {
  cfg: OodaConfig;
  identities: IdentitySnapshot;
  actor: LivePrincipalIdentity;
  owner: boolean;
  localOperator: boolean;
  readers: readonly [Audience, ...Audience[]];
}): TurnView {
  const { cfg, identities, actor, owner, localOperator, readers } = params;
  const mode = audienceMode(cfg);
  const actorKeys = localOperator
    ? [...new Set([...actor.keys, "local:cli", ...(cfg.identities?.owner?.length ? ["person:_owner"] : [])])]
    : actor.keys;

  const isOwnerPrivateReader = (r: Audience): boolean =>
    r.kind === "node" || (r.kind === "person" && owner && (localOperator || sharesKey(r.keys, actorKeys)));

  const allowsPrivateBootstrap = !actor.denied && (mode === "off" || readers.every(isPrivateAudience));

  const canSee = (audience: SignalAudience | null | undefined): boolean => {
    if (actor.denied) return false;
    const target = audience ?? { scope: "owner" };
    if (target.scope === "public") return true;
    if (mode === "off") {
      switch (target.scope) {
        case "owner": return owner;
        case "principal": return owner || matchesPrincipalId(actorKeys, target.principalId);
        case "conversation":
          return owner || (!!target.conversationId && readers.some((r) => audienceConversationId(r) === target.conversationId));
        case "channel":
          return owner || readers.some((r) => routeMatches(audienceRoute(r), target));
        default: return false;
      }
    }
    switch (target.scope) {
      case "owner":
        return owner && readers.every(isOwnerPrivateReader);
      case "principal":
        return !!target.principalId
          && (owner || matchesPrincipalId(actorKeys, target.principalId))
          && readers.every((r) => (r.kind === "node" && (owner || matchesPrincipalId(actorKeys, target.principalId)))
            || (r.kind === "person" && matchesPrincipalId(r.keys, target.principalId))
            || isOwnerPrivateReader(r));
      case "conversation":
        return !!target.conversationId && readers.every((r) =>
          audienceConversationId(r) === target.conversationId || (owner && isOwnerPrivateReader(r)));
      case "channel":
        return readers.every((r) =>
          routeMatches(audienceRoute(r), target) || (owner && isOwnerPrivateReader(r)));
      default:
        return false;
    }
  };

  const canSeeOrigin = (origin: ResourceOrigin, opts?: { linked?: boolean }): boolean => {
    if (actor.denied) return false;
    if (mode === "off") return true;
    if (origin.conversationId && readers.every((r) => r.kind === "node" || audienceConversationId(r) === origin.conversationId)) {
      return true;
    }
    if (origin.chatType === "direct") {
      const originKeys = principalIdentityKeys(cfg, identities, origin.principal).keys;
      const actorOwnsDirect = owner || localOperator || sharesKey(actorKeys, originKeys);
      return readers.every((r) => {
        if (r.kind === "node") return actorOwnsDirect;
        if (origin.conversationId && audienceConversationId(r) === origin.conversationId) return true;
        return r.kind === "person" && sharesKey(r.keys, originKeys);
      });
    }
    if (origin.chatType === "internal") {
      // A worker's internal conversation can carry a private DM's request: never widen it to shared channels.
      if (origin.medium === "subagent") {
        return readers.every((r) => r.kind === "node" || (!!origin.conversationId && audienceConversationId(r) === origin.conversationId));
      }
      return readers.every((r) => r.kind === "node"
        || (!!origin.conversationId && audienceConversationId(r) === origin.conversationId)
        || isOwnerPrivateReader(r));
    }
    if (isSharedAudience(origin.chatType as Principal["chatType"])) {
      const originRoute: SignalAudience | undefined = origin.medium && origin.channelId ? {
        scope: "channel",
        medium: origin.medium,
        ...(origin.accountId ? { accountId: origin.accountId } : {}),
        channelId: origin.channelId,
        ...(origin.threadId ? { threadId: origin.threadId } : {}),
      } : undefined;
      return readers.every((r) =>
        r.kind === "node"
        || r.kind === "person"
        || (!!origin.conversationId && audienceConversationId(r) === origin.conversationId)
        || (opts?.linked === true && r.kind === "conversation")
        || (originRoute !== undefined && routeMatches(audienceRoute(r), originRoute)));
    }
    // Unknown origin chatType in strict mode: require node or exact same conversation.
    return readers.every((r) => r.kind === "node" || (!!origin.conversationId && audienceConversationId(r) === origin.conversationId));
  };

  return Object.freeze({ mode, actor, owner, localOperator, readers, allowsPrivateBootstrap, canSee, canSeeOrigin });
}

/** Stable fingerprint of readers for wake-replay scoping. */
export function readersFingerprint(readers: readonly Audience[]): unknown[] {
  return readers.map((r) => {
    switch (r.kind) {
      case "node": return ["node", r.conversationId ?? null];
      case "unknown": return ["unknown"];
      case "person": return ["person", r.keys, r.conversationId ?? null];
      case "conversation": return ["conversation", r.id, r.shared];
      case "route": return ["route", r.route.medium, r.route.accountId ?? null, r.route.channelId ?? null, r.route.threadId ?? null, r.shared];
    }
  });
}

/** Check whether an existing external conversation is incompatible with an announcement reader in strict mode. */
export function isIncompatibleStrictSession(
  cfg: OodaConfig, identities: IdentitySnapshot, executionConv: ConversationRecord | null, deliveryReader: Audience,
): boolean {
  if (audienceMode(cfg) !== "strict" || !executionConv) return false;
  if (executionConv.chatType === "internal" || internalIdentityMedia.has(executionConv.medium)) return false;
  if (deliveryReader.kind === "node") return false;
  if (audienceConversationId(deliveryReader) === executionConv.conversationId) return false;
  const execAudience = audienceFromConversation(cfg, identities, executionConv);
  if (executionConv.chatType === "direct") {
    return !(deliveryReader.kind === "person" && execAudience.kind === "person" && sharesKey(deliveryReader.keys, execAudience.keys));
  }
  const execRoute = audienceRoute(execAudience);
  const destRoute = audienceRoute(deliveryReader);
  return !(execRoute && destRoute && routeMatches(execRoute, destRoute));
}
