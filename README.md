# OODA Core

`@unblocklabs/ooda-core` runs the daemon, turn engine, cron and heartbeat scheduler,
subagents, and SQLite event log. Pi 1.7 is built in. Browser, Codex CLI, Claude CLI,
MCP, and OTel are compiled workspace plugins. Slack and memory ship separately.

```sh
npm ci
npm run build && npm run typecheck && npm test
npm run cli -- init-config
npm run cli -- doctor --permissions
npm start
```

Use Node 22.19+ or 24. Put credentials in `.env` next to `ooda.json` or in the
service environment. The CLI and daemon both accept `--config <path>`.
Set `OODA_API_TOKEN` for authenticated HTTP control.

## CLI

- **Operate:** `ooda service install|uninstall|status|print` manages a user
  launchd or systemd unit. Use `ooda start`, `stop`, `restart`, `reload`, and
  `logs -n 50 -f`. Lifecycle health checks require a Unix socket.
- **Inspect:** `ooda status [--offline]`, `ooda doctor [--preflight|--permissions]`,
  and `ooda --version`. Add `--json` for machine-readable output and errors.
- **Upgrade:** `ooda update --dry-run` previews an update. Select a core/workspace
  release with `--version` or `--tag`. External plugins stay pinned unless
  `--all` updates registry versions to latest, leaving file, Git, and npm alias
  specs alone. Use `update status` to see releases and `update --rollback` to
  restore the previous compatible release and its paired config. Rollback
  refuses later config edits unless you pass `--force`.
  `--no-restart` stages a release for the next `ooda restart`; use
  `ooda update --discard-staged` to clear it without changing the active release.
- **Extend:** `ooda plugin list|add|remove|enable|disable|update`. Add an npm
  spec or local path; pass `--enable` to load it and `--set key=value` to
  configure it. Removing a plugin leaves its data in place. A staged npm plugin
  edit is published with its release on restart.
- **Configure:** `ooda config path|validate|get|set|unset`. Reads show authored
  values by default. `config get <path> --effective` shows resolved, redacted values.
  Writes back up the original and request a live reload when possible.
- **Work:** `ooda chat` (also `ask` or `agent`), `ooda cron`,
  and `ooda sessions list|show|tail|abort`. Session reads can use `--offline`;
  abort needs a live daemon.
- **Recover:** `ooda backup [dest]` snapshots live SQLite. Stop OODA before
  `ooda restore <file>` (SQLite or, with `zstd` installed, a zstd snapshot);
  the existing DB and sidecars are kept beside it.
  Updates also keep a pre-cutover backup (zstd-compressed when installed) and never restore it automatically.
  Snapshots use SQLite incremental vacuum, so backing up and restoring an older `ooda.db` lets retention
  sweeps (`storage.incrementalVacuumPages`) return freed pages to disk; new databases start that way.

Restarts and updates refuse busy daemons by default. Use `--wait[=sec]` to
wait for idle (omitted seconds or `0` waits indefinitely), or `--force`
to proceed despite active work. Set `update.healthTimeoutSec` to `0` for no
health deadline and `update.keepReleases` to `0` to keep all releases. `update.keepDbBackups`
(default `1`, or all when `keepReleases` is `0`) bounds pre-update database backups separately; `0` keeps all backups.

For the first upgrade from `0.0.2`, inspect the existing launchd plist or
systemd user unit. Confirm its label, config path, and process belong to
this OODA instance. Let active work finish and stop the old service
before replacing it:

```sh
npx --package=@unblocklabs/ooda-core@0.0.3 -- ooda service install --replace --no-start
npx --package=@unblocklabs/ooda-core@0.0.3 -- ooda update --version 0.0.3
```

Pass the same `--config <path>` to both commands if using a non-default config.
If the old unit used a different working directory, make `agent.stateDir`
absolute and point it at the existing database directory. The update backs up
that database before starting `0.0.3` and migrating it.

## Configuration

- `ooda init-config --preset <name>` accepts `autonomous-ops`, `solo-ea`, and
  `team-channel`. Presets use the separately installed Unblock Memory plugin;
  `solo-ea` and `team-channel` also use OODA Slack with `SLACK_APP_TOKEN` and
  `SLACK_BOT_TOKEN`. Configure Slack's allowlists before admitting team traffic.
- SDK 1.15 media opt into durable replies with `dispatchTurn({ ..., reply: { owner: "host" } })`.
  A medium that finishes its own draft uses `owner: "medium"` and calls `settleReply` with
  the returned operation ID. Omitting `reply` preserves plugin-managed sends.
- `runtime.mediumStart` retries failed starts independently of the API and cron.
  Backoff starts at `baseDelaySec` (1) and doubles up to `maxDelaySec` (60, 0 for unlimited).
  Both medium and delivery retries require a positive `baseDelaySec`.
  Offline media consume no delivery attempts. See `mediumStates` in authenticated status.
- `runtime.deliveryRetry` uses the same backoff settings (2 and 300 seconds).
  `maxAttempts` (0) and `maxAgeSec` (86400) each accept 0 for unlimited.
  Age limits apply even while a medium is offline or unregistered.
  Inspect uncertain and failed sends with `ooda deliveries list --state unknown --state failed`.
- `runtime.interruptedTurns.enabled` defaults to true. On restart, clean human turns return
  to the medium queue up to `maxInterruptClaims` times (3, 0 for unlimited).
  `resumeEffectfulPi` defaults to true and asks the model to verify prior tool effects.
  Opaque submissions, turns with unknown effect history and turns with omitted inline
  images get an interruption notice.
  Claimed one-shot jobs never rerun automatically after a crash.
- `runtime.contextStrategy` is `append`. Try `situated` per lane via
  `contextStrategyByLane`; `recentEventLimit` sets the recent-event window
  (`0` means no limit). `runtime.responder` is reserved and must be `null`.
- `runtime.streamFirstTokenTimeoutSec` bounds the wait from the start of a Pi model request to its first content
  (`0` is unlimited), so a long silent think is not mistaken for a stall. Unset, it is `360`, or
  `streamIdleTimeoutSec` when that is longer or `0`; any value you set is used as is. Override with
  `OODA_STREAM_FIRST_TOKEN_TIMEOUT_SEC`. `runtime.streamIdleTimeoutSec` bounds inactivity after that (default `180`;
  `0` disables it). Override with `OODA_STREAM_IDLE_TIMEOUT_SEC`. Setting only that
  one to `0` turns stall detection off. Provider keepalives such as `response.in_progress`
  reset neither. Every stall retry also logs a `[pi] stream stall retry` warning to stderr.
  After a stall, Pi drops the partial reply and continues on a fresh session from
  the last completed tool result, up to `runtime.streamStallMaxRetries` times in a
  row (default `3`; `0` disables it). Retry `n` waits
  `runtime.streamStallRetryDelayMs * n` (default `2000`; `0` retries immediately).
  Override with `OODA_STREAM_STALL_MAX_RETRIES` and `OODA_STREAM_STALL_RETRY_DELAY_MS`.
  `runtime.streamMaxResponseChars` caps streamed non-thinking output (`text_delta` + `toolcall_delta`)
  per assistant message (default `256000`; `0` disables it; override with `OODA_STREAM_MAX_RESPONSE_CHARS`).
  Exceeding it aborts the runaway response and retries via `streamStallMaxRetries` with a self-healing hint.
- Pi image eviction is cache-safe and sticky: once an image is omitted it stays omitted for the session, and new
  evictions run in one batch down to `runtime.maxRetainedImages` (default `8`; `0` never evicts). A batch runs only
  when the prompt cache is already cold (`runtime.toolResultPruning.cacheTtlSec`) or, while warm, once more than
  `runtime.maxWarmImages` images are live (default `40`; `0` never evicts while warm). Consecutive duplicate
  screenshots are still projected once. Original images stay in SQLite. Override with `OODA_MAX_RETAINED_IMAGES`
  and `OODA_MAX_WARM_IMAGES`.
- `runtime.codemode.mode` enables Pi QuickJS: `off` (default), `on` (alongside direct tools), or
  `only` (codemode and the tools in `runtime.codemode.directTools` are declared).
  Call `subagents` waits directly; they do not use a QuickJS worker.
  Override with `OODA_CODEMODE_MODE`, `OODA_CODEMODE_INLINE_BUDGET`, `OODA_CODEMODE_MAX_WORKERS`,
  `OODA_CODEMODE_MAX_OUTPUT_TOKENS`, `OODA_CODEMODE_MODELS`, and `OODA_CODEMODE_DIRECT_TOOLS`.
  `OODA_CODEMODE_DIRECT_TOOLS` accepts comma-separated tool names or an empty value to clear the list.
  `runtime.codemode.extraDirectTools` (or `OODA_CODEMODE_EXTRA_DIRECT_TOOLS`) adds node-specific direct
  tools without replacing the defaults.
  Zero means unlimited for the inline and output budgets; zero runtime workers uses Pi's default.
  `runtime.codemode.maxOutputTokens` defaults to `0` (no blind Pi truncation; the output shield compresses
  large results). `runtime.codemode.maxResultChars` defaults to `0` (disabled). Set a positive integer
  (or `OODA_CODEMODE_MAX_RESULT_CHARS`) to compact script text above that character threshold to a
  head + tail preview and point to the original under `agent.stateDir`.
  `runtime.codemode.spillRetentionSec` (or `OODA_CODEMODE_SPILL_RETENTION_SEC`) prunes session-owned
  spills after 86,400 seconds by default; `0` disables pruning.
  An explicit `PI_CODEMODE_MAX_WORKERS` takes precedence for the process-wide pool.
- User and CLI turns can work inline with the full tool loadout and workspace prompts.
  When subagents are enabled, orchestrator tools are always direct, even in codemode-only mode.
  The lifecycle has three tools: `objectives` (start, continue, inspect, steer, wait, finish, cancel), `subagents`
  (spawn, list, status, wait, steer, kill), and `report` (a child's progress and result). The older `*_orchestrator`,
  `sessions_spawn`, `report_progress`, and `report_outcome` names still work from codemode, but Pi no longer
  declares them where the new tool is granted. Orchestrators start fresh by default; pass `fork: true` to continue
  from the current Pi conversation.
  With `objectives.enabled`, the main session directs its goals through a durable inbox.
  `checkInEvery` ("45m") and `checkInAt` on `objectives` start, continue, amend, or `check_in` wake it to supervise work
  that is still running; the goal stays open, and pending check-ins end with the work. `objectives.director.minCheckInSec`
  (default 10; 0 = no floor) bounds how soon. An orchestrator can ask for a look itself with
  `report({ kind: "checkpoint", summary, question, options })` and keeps running. `cancel` with a `runId` stops one run and
  leaves the goal open and does not wake the main session again for it.
  A wake offers choices and may end without one: act on the goal, post an update, or reply `NO_REPLY`. `joinMode` on
  parallel assignments is `all` (default: one wake when every one has ended), `any` (each), or `all_or_error` (also as soon
  as one is blocked or fails). `finish` works before `continueUntil` and returns the minutes left; `continue` reopens a
  finished or cancelled goal. Child runs may only `list`, `get`, or `inspect` goals.
  Off by default (0), opt in with a positive value under `objectives.director`: `maxDecisionReminders` (reminders in a turn
  that leaves a goal open with nothing running), `stallBackoffSec` (ask again later, doubling each time), and
  `maxWaitSec` (the longest `wait`; 0 also allows a wait without a time).
  `mustKeep` and `nonGoals` record a goal's charter for every wake, child, and compaction. When a request shorter than
  `objectives.director.charterShortRequestChars` (default 120; 0 = any length) starts a goal, up to
  `charterContextTurns` (default 5; 0 = off) earlier messages from the same sender are kept with it.
  Each run keeps its last `subagents.maxMilestonesPerRun` progress reports (default 200; 0 = unlimited): `inspect` shows
  all of them, lists and wakes the last `subagents.recentMilestones` (default 5; 0 = all).
  On restart, Director recovers unresolved orchestrator results, and with `stallBackoffSec` set also open goals without
  running work or a wait. `objectives.director.thinkingLevel` is accepted but no longer used.
  Legacy `objectives.director.enabled`, `objectives.steward`, `objectives.judge`, and `subagents.ledger` settings
  are ignored with a deprecation warning.
  With objectives disabled, `subagents.notifyOnRestartInterrupt` (default `true`) controls direct notices for
  orchestrators interrupted at boot.
  CLI turns skip that hop and work directly (with `subagents`) unless
  `subagents.cliOrchestration` is `true`; then `ooda chat` (in-process or against a running daemon)
  waits for the orchestrator and prints its completion replies.
- Chat turns get no built-in reply style: voice comes from `SOUL.md` or `prompt.style`. Headless turns (the `cli` medium,
  `subagent` and `cron` lanes) get a two-sentence note to finish and verify the work, which `prompt.style` replaces
  (`""` turns it off). `OODA_PROMPT_STYLE`, even when empty, overrides the file. A forked run keeps its parent's style, so
  its cached prefix stays identical. Role, wake, and headless prompts all live in `src/core/roles.ts`.
- `prompt.modelStyles` adds opt-in instructions per model, on every lane.
  Each `{ "match": "regex", "text": "instruction" }` uses a case-insensitive regex on the model ID
  after the last `/`. All matches append in order.
  Both settings hot-reload and apply after profile and wake instructions.
- `prompt.capabilities` (default `true`) lists what the loaded plugins and MCP servers let the agent do, in a `<capabilities>`
  section of the static system prompt. See [Plugins](#plugins).
- `completionGate` (opt-in: `enabled: true`) checks a work turn once when it wants to end, through the `ooda.turnCompletionGate.v1`
  capability (registered by `ooda-decisions`). One d1 call weighs the outcome, an external blocker, giving up early,
  and unverified claims. If the work is unfinished and nothing external blocks it, the same Pi session continues with
  one short tail message (the cached prefix is untouched). Otherwise the turn is released.
  Defaults: `enabled: false`, `lanes: ["cli", "subagent", "cron"]`, `minToolCalls: 1` (`0` checks even
  tool-less turns), `minConfidence: 0.65`, `maxBounces: 2` (`0` = unlimited), `timeoutMs: 15000` (`0` = unlimited).
  Plain chat, a delegation acknowledgement, and a bounce that ran no new tool calls are released with no d1 call.
  Any gate failure releases. A child's verdict contributes flags to its TrustedReceipt.
  Independent of this gate, a child run that wants to end while its own children still run is always asked to wait for or
  kill them, once per round of new tool calls and at most `maxBounces` times per turn (2 when that is 0).
  A failed cron job can notify the creator's conversation through the inbox. Set `objectiveMode` to `off`
  for jobs that should stay silent on failure. When the creator has no chat conversation, Director uses the
  job's announcement target. Repeated failures share one notice until a clean run. A pending notice still
  covers the next failure if it arrives before Mouth handles the notice.
  Hot-reloads.
- `subagents.profiles` can select a runner, provider, model, tool loadout, and codemode settings.
  A positive profile `codemode.maxWorkers` limits that profile within the shared Pi pool; zero adds no profile cap.
  `maxDepth` defaults to 2 (0 is unlimited). `defaultWaitCheckInSec` defaults to 0 (no timer).
  Workers are leaves: a non-orchestrator child never gets `subagents` (and cannot spawn
  through the manager) unless `subagents.allowWorkerSpawns` is `true` (default `false`) or its profile lists
  `subagents` in `toolsAllow`. `main -> orchestrator -> worker` is unaffected.
  `subagents({ action: "spawn", fork: true })` continues a Pi worker from the parent conversation: it replays the parent's exact
  system prompt, `tools[]` (including codemode's menu), history, route, and `prompt_cache_key`, so the shared prefix
  stays cached. Tools the worker is not granted stay declared for parity but are refused at execution. Explicit
  `fork: true` fails loudly when the parent cannot be forked. `subagents.workerForkDefault` (default `false`) sets the
  default when `fork` is omitted (non-forkable spawns then start fresh).
  `sessions_history` returns compact `{ seq, role, ts, toolName?, isError?, text }` entries (one deduplicated text per
  event; `includeRaw: true` returns full canonical rows) and clips long text head + tail so each entry stays near
  `subagents.historyMaxEntryChars` (default 4000; 0 = unlimited); pass `maxEntryChars: 0` for full entries.
  `completionDebounceMs` (default 2000; 0 = same event-loop burst) batches sibling completions into one parent wake.
  Wait once with `subagents({action:"wait", runIds:[...]})`; it parks until news arrives, or pass `checkInSec` for a timer.
  `subagents({action:"steer"})` delivers after the child's current step and its tools finish; `interrupt: true` cuts off
  its in-flight response (and skips a not-yet-started mutating call) so it resumes with the correction right away.
  While a Pi parent works, each model request ends with an ephemeral, never-persisted status block for its running
  and finished-but-uncollected children. `list` previews clip at `subagents.statusPreviewChars` (default 2000; 0 = full).
  Each finished child carries a harness-counted `TrustedReceipt` (turns, tool ok/error counts, last `process` exit code,
  files read, files edited) shown above its own prose in `wait`, `list`, completion wakes, and the live status block.
  The block also flags `CONFLICT: <path>` when the parent and a live child (or two children) edit the same file, and
  badges running children with `[STALL: pollStreak=N]` / `[ERROR_LOOP: consecErr=N — …]` at
  `subagents.monitor.pollStreakThreshold` / `consecErrThreshold` (default 3 each; 0 = off). Badges only show on status and dashboards unless
  `subagents.monitor.alertParent` is `true` (default `false`), which also interrupts or wakes the parent.
  Checks for a hung or failing worker are therefore opt-in: `alertParent`, a `subagents.defaultWaitCheckInSec` timer, and
  `joinMode: "all_or_error"` on parallel assignments.
  `subagents.evidence` limits the shell commands recorded per turn (`maxShellCommands`, default 20),
  characters per command (`shellCommandChars`, default 200), and characters classified per result
  (`maxClassifiedChars`, default 20000). Set any limit to zero for unlimited evidence.
  `sessions_send` refuses finished subagents, and a prompt still queued when its subagent target finishes is dropped.
  Tools can declare `isAvailable(ctx)`: when it returns false (e.g. `objectives`/`report_outcome` with objectives off,
  `sessions_send` on a leaf worker with no live sibling) the tool is withheld from declarations, codemode, and hints.
- `process` `run`/`log` show the model raw output (with one compact `[exit 1]`-style status line when the run failed,
  timed out, or was truncated); codemode scripts still get the structured result. `run`/`wait` always return all
  retained output (so d1 Shield sees it) and ignore a legacy `tailChars`; `log` keeps `tools.processLogTailChars`.
  `raw: true` on a direct `process` or `web_fetch` call skips the Shield for that call.
  Output past `tools.processRetentionChars` streams in full to a spill file named in the status line. Child shells drop the
  env vars in `tools.childEnvStrip` (default: the harness's `CODEX_LB_API_KEY` / d1 keys; `[]` keeps them, e.g. for a
  shelled-out `codex` CLI that authenticates with `CODEX_LB_API_KEY`). In codemode, a printed `read_file` or `process` result renders the
  same raw way, and `Error` values serialize as `{ name, message }`.
- Inline `data:<mime>;base64,` payloads of at least `tools.inlineBase64MaxChars` characters (default 2048; 0 = unlimited)
  in tool or script text are replaced by a pointer to a spill of the full output under `agent.stateDir`; image parts are kept.
- `permissions.deny` takes precedence over autonomous turn and tool access.
  Cron creation, command payloads, and managing others' jobs have separate grants.
  `autoApproveRunnerPrompts` controls supported Codex approval RPCs.
- Workspace bootstrap files and the fleet prompt are read on a session's first turn and snapshotted for that
  session, so a mid-session edit or fleet refetch never rewrites a live conversation's cached prompt prefix. New
  sessions read the current files; a config reload, compaction, archive, or ephemeral session end refreshes the
  snapshot. `permissions.audienceIsolation` defaults to `"off"` (trusted internal node — authorized actors keep
  `privateOnly` bootstrap files, objectives, notes, and signals across DMs and internal channels); set `"strict"`
  on external or multi-tenant nodes to isolate `privateOnly` files, DMs, notes, signals, and session history across audiences.
- `ooda.json` can reload by file watch, `SIGHUP`, or authenticated
  `POST /v1/reload`. Changes to plugin packages, plugin enablement, storage,
  scheduler settings, or listeners require a restart. Plugin options reload only
  when the plugin provides a reload handler.

## Identity and tool access

Tool access is opt-in. With `toolAccess` absent, turns keep their legacy tool access unless assigned an explicit cap or surface ceiling. With it present, the first matching `who`/`where` rule wins; unmatched external turns get no tools. The local Unix-socket CLI is the operator. API, child, heartbeat and cron turns use their own assignments or inherited caps, not the external catch-all.

Set `api.policyName` to assign tools to API turns. It defaults to `full` without `toolAccess` and `none` with it. Runner and model overrides require Unix-socket operator access.

```json
{
  "identities": { "owner": ["slack:T_TEAM:U_OWNER"] },
  "toolPolicies": { "external": { "allow": ["events_search", "write_file"], "guard": ["write_file"] } },
  "toolAccess": [{ "who": ["group:owner"], "policy": "full" }, { "who": ["*"], "policy": "external" }]
}
```

`identities.files` lists version-1 JSON layers relative to `ooda.json` or by absolute path. Explicit layers must exist, belong to the daemon UID, and not be writable by group or other users (`0600` recommended). Only verified sender handles resolve to people or groups. Reload rejects invalid revisions; active and durable child/cron caps can narrow without gaining tools.

Use `ooda identity list`, `ooda identity resolve <handle> [--unverified]`, `ooda tools --handle <handle>` and `ooda doctor` to check access. Guards call registered pre-tool hooks, such as the optional OODA Decisions plugin. Granting `process`, `write_file`, or `edit_file` may confer daemon-level host access even when guarded. Restrictions on tools do not limit automatic memory recall or narrow the data visible through allowed read tools.

The `video_read` tool-policy selector controls hosted MP4 reading on eligible Pi turns. Set `videoRead` to `"server"` on the provider and include `video_read` in any explicit allowlist. Denying or guarding it prevents hosted video uploads.

Health alerts, owner notices and owner-routed objective replies go to the owner's newest verified DM. Set `ownerDelivery` to name the destination explicitly (for example on a freshly migrated node that nobody has DMed yet); it wins over DM discovery, including for objective replies that began in the owner's DM, and reloads live. If its medium is not registered, the daemon warns and uses the verified DM. `ooda doctor` warns when neither exists or when a running daemon has not registered the medium.

```json
{ "ownerDelivery": { "medium": "slack", "channelId": "D_OWNER", "accountId": "T_TEAM" } }
```

### Synced control bundle

Set `controlBundle` in `ooda.json` to use a synced authority file:

```json
{ "controlBundle": { "file": "~/.ooda/loggie-control-bundle.json", "publicKeyPem": "control-public.pem", "requireSignature": true, "required": true } }
```

The bundle has `schemaVersion: 1`, a positive integer `bundleVersion`, `workspaceId`, `profileId`, and `issuedAt`. Its optional `identities` is a version-1 identity layer merged with the local layers; a handle assigned to different people is an error. Present `permissions.admin`, `permissions.deny`, `toolPolicies`, `toolAccess`, and `surfaceCeilings` replace their local counterparts. Omitted fields keep local values; empty arrays and maps replace them. `surfaceCeilings` uses the same array of `{where, policy}` rules as `ooda.json`.

The daemon must own the file, which must be a regular file (not a symlink) and not writable by group or other users (`0600` recommended). Publish updates by atomic rename. An absent file may use local settings before first sync unless `required` is true. An invalid file prevents startup; invalid updates or disappearance after a successful load leave the running revision unchanged. Use `required: true` to prevent missing-file fallback across restarts.

`publicKeyPem` accepts an inline Ed25519 SPKI PEM or a path relative to `ooda.json`. With a key set, any signature must verify; `requireSignature` also rejects unsigned bundles and requires a key. Sign the UTF-8 JSON payload without `signature`, with object keys sorted recursively by UTF-16 code units, array order preserved, and no whitespace between tokens. Encode the signature as `ed25519:<standard-base64>`. If supplied, `digest` must be `sha256:<hex>` of the canonical payload without `digest` or `signature`; include `digest` when signing. `ooda doctor` checks the on-disk candidate; `ooda status --json` reports the live `controlBundleVersion` and `controlBundleFingerprint` (the unprefixed digest).

## Cron

`ooda cron test <id> [--persist-state] [--sample-text <text>]` runs the trigger only
and previews announcement routing and suppression. Trigger scripts still run as
written, including their `exec` calls. The payload never runs, no announcement is
sent, and trigger state is written only with `--persist-state`. Use a running
daemon for plugin destination resolution. `--thinking <level|null>` on `cron add`
or `cron update` overrides the runtime reasoning level for that job; `null` inherits it.
Command jobs also take `--no-output-timeout <seconds|null>`, which stops a command that goes silent, and `--output-max-bytes <n|null>`, which keeps the end of its output and overrides `cron.commandMaxOutputChars`. `0` means no limit for both.
An `announce` summary is skipped when the job's own turn already committed a post to the same medium, channel, thread and account (after alias resolution); posts elsewhere still get the summary.
Use `--policy <name>` to assign a named tool policy as the local operator. Explicitly assign a policy to legacy jobs you intend to adopt; metadata-only edits do not adopt authority.

### Migrating from OpenClaw

`ooda migrate openclaw [--from <dir>]` is a read-only preflight. `--from` defaults to `~/.openclaw`, and that directory is never modified, even with `--apply`. The command prints a JSON report (`ok`, `checks`, `cronAudit`, `configMigration`, `envAudit`, `sessionMigration`, `browserProfiles`) and exits 4 when any check fails. It reports:

- **Legacy calls.** Cron jobs, and scripts they reference, that still call the `openclaw` CLI, read `OPENCLAW_*` or point into `~/.openclaw`.
- **Settings.** Planned changes, retained values and settings with no OODA equivalent.
- **Sessions.** Window, importable session, visible message, cold archive, skipped and existing counts for the default agent. A missing agent database is optional. Use `--no-sessions` to skip this step.
- **Browser profiles.** Source and target directories, cookie database presence and skip reasons. Use `--no-browser-profiles` to skip copying and profile configuration.
- **Unmapped targets.** The `cron-targets` check names each session or delivery target that needs a fallback.
- **Incompatible triggers.** Trigger scripts written in OpenClaw's dialect (`tools.*`, `json(...)`, no `return { fire }`). These block that job's import.
- **Environment variables.** Authored `${VAR}`s that are unset, noting which ones exist in the OpenClaw `.env`. Only names are printed, never values. It also flags dead `runtime.fallbacks` routes.
- **Owner and creators.** Whether `ownerDelivery` is set and a verified owner principal exists, and any cron job without a verified `creatorPrincipal`.

`--apply` first refuses (exit 5) while a daemon holds the lock. It backs up the authored config before writing settings and preserves every `${VAR}` expression.

- With `--owner-medium` and `--owner-channel`, it writes `ownerDelivery` into `ooda.json`.
- It imports `state/openclaw.sqlite` cron jobs (falling back to `cron/jobs.json`), stamping the verified owner as each job's creator. Job IDs that already exist are skipped unless you pass `--update-existing`.
- With `--update-existing`, it also backfills a creator on existing OODA jobs that have none.
- It imports visible user and assistant messages from `agents/<agentId>/agent/openclaw-agent.sqlite` and cold archives as idle, searchable `openclaw:` sessions. Live routing and ephemeral retention ignore these imports. Reruns skip existing imports. `--update-existing` appends turns only to idle imports with matching history. The report identifies damaged, changed or archived sessions by ID and the migration continues with the rest.
- It copies local Chrome user data, including cookie databases, without following symlinks or copying Chromium singleton locks. Close Chrome first for a consistent copy. The report warns if a profile contains `SingletonLock`. Profile settings are saved only after the copy succeeds or the destination already exists. Existing destinations are always skipped. The OpenClaw default maps to the OODA default, normally `~/.ooda/chrome-profile`. Other profiles use `~/.ooda/chrome-profiles/<name>`. Authored `ooda-browser` profile `userDataDir` values take precedence. Named profiles and available CDP ports follow `--config-mode`. Chrome may require signing in again if the OS account or keychain changes.

If OpenClaw is writing to the session database, migration retries the snapshot after a short delay. Set `OODA_MIGRATE_SNAPSHOT_ATTEMPTS` to control the total attempts (default 3, 0 for unlimited).

Both preflight and apply use the resolved `ooda-slack` bot token, falling back to `SLACK_BOT_TOKEN`, to check channel privacy with Slack `conversations.info`. Use `--offline` to skip these lookups. Unverified C and G channels default to private groups with a warning. A verified rerun with `--update-existing` can correct their classification. The importer honors Slack’s `Retry-After`. Set `OODA_MIGRATE_SLACK_REQUEST_TIMEOUT_MS` (default 30000) and `OODA_MIGRATE_SLACK_TOTAL_TIMEOUT_MS` (default 300000) to tune the request and overall timeouts. Zero disables the corresponding timeout.

`--owner-user` (and the `--owner-*` flags generally) only chooses among owners already configured in `identities.owner`, the `_owner` person or `permissions.admin`. If no owner verifies, `--apply` stops with `OWNER_UNVERIFIED` and changes nothing.

#### Settings from `openclaw.json`

`--config-mode fill` (default) keeps authored values and lists conflicts under `kept`. `replace` uses OpenClaw values. `off` skips settings except bare owner normalization. Pass `--slack-workspace T…` when no single workspace can be inferred. Without a workspace, bare Slack owners move to `permissions.admin`.

- Explicit OpenClaw owners join the admins. Missing and wildcard cron grants narrow to owners and admins even in fill mode. Restricted command users alone can manage their own jobs without shell access or global management.
- Without authored tool access, owners and admins get full access. Members lose shell and file tools. Channel tool lists become surface ceilings. Review legacy jobs and assign a policy explicitly before enabling their tools.
- Slack and iMessage settings include allowlists, mention rules and channel models. Missing Slack tokens become environment references. Mention-only bot rules become false with a warning unless the channel already requires everyone to mention the agent. iMessage falls back to the agent name for mentions.
- Memory session corpora default to channels and groups. Recall defaults to `all`. Fill mode preserves an authored scope in `ooda.json`. Use `--session-recall all|audience|thread` to override it. On shared nodes, use `--session-recall audience` to isolate sensitive or executive conversations.

#### Cron jobs

- **Delivery.** Targets such as `channel:C…` and `slack:…` are reduced to bare IDs. For a `last` channel, Slack-style IDs go to Slack when a Slack plugin is enabled. Other unprefixed IDs use the owner’s medium. An owner target goes to `ownerDelivery`. A job with no target announces in its own Slack conversation, else to `ownerDelivery`. If that is unset, the verified owner's own Slack or iMessage handle is used and written as `ownerDelivery`.
- **Sessions.** Slack channel and thread sessions keep their conversation when the owner is on Slack. Named sessions become durable cron sessions. DM sessions run isolated.
- **Scripts.** A `script` payload that runs one literal command becomes a command job. Other scripts are skipped for manual review and make the report exit with code 4.
- **Heartbeat.** An enabled `heartbeat-main` import disables the built-in heartbeat unless explicitly configured or settings migration is off.
- **Past-due one-shots** are imported disabled, so they never fire on cutover.

## Plugins

Add entries to `plugins` in `ooda.json`:

```json
{ "id": "ooda-mcp", "package": "@unblocklabs/ooda-mcp", "enabled": true, "config": { "servers": {} } }
```

Each MCP server can set `toolFilter.include` and/or `toolFilter.exclude` using
raw tool names. An empty include list allows all names; exclusions always win.

Plugins describe what the agent can do with them, through `capability` in `ooda.plugin.json` or
`api.registerAgentCapability()`; each connected MCP server gets its own entry. A caller sees an entry only if it may use one
of the tools behind it. To override, set `capability` next to a plugin's `package`: `false` hides all of its entries, and a
string replaces the summary of its default entry (the one whose ID is the plugin ID). MCP entries are per server, so set
`capability` (`false` or a string) on the server instead; for `ooda-mcp` itself only `false` has an effect. All of these
hot-reload.

The loader accepts npm names and local paths relative to `ooda.json`. Ship a
compiled JS entry and an `ooda.plugin.json` manifest or default SDK definition.
The manifest ID must match the config ID, and the SDK API version must match
the daemon. Plugins run in-process with the daemon's permissions.

| Runner | Native resume | Live steer | Fresh context |
| --- | --- | --- | --- |
| Pi | SQLite entry rows | Yes | In-memory Pi frame |
| Codex CLI | App-server thread | Yes | New thread |
| Claude CLI | CLI session | No | New session |
| Antigravity CLI (`agy`) | CLI conversation | No | New conversation |

`agy-cli` works with Antigravity's native workspace tools and does not bridge OODA host tools (`objectives`, `subagents`,
`report`, plugin tools). Use it for coding, research, and review orchestrators and for leaf workers; keep Mouth on `pi`,
`claude-cli`, or `codex-cli`.

The browser plugin uses a dedicated Chrome profile and gives each session its
own tabs. For Linux launcher setup, call the browser package's
`installLinuxDesktopLauncher(config)` from the agent account.

## State

The WAL database `ooda.db` is the source of truth for messages, selected
branches, backend resume handles, and runtime state. Pi writes no live JSONL.
Keep `blobs/images/` alongside `ooda.db` in the state directory. Use `ooda backup`
for a portable copy with images included. Backup warns about missing or damaged
files and records their absence. Replay substitutes a text placeholder for each
unavailable image. Restore checks the SHA-256 of every included image.

Use `events_list`, `events_search`, `events_read`, and `events_query` for
transcript inspection; plugins receive a read-only branch and cursor API.

### Logging and retention in `ooda.json`

- `service.logLevel` sets the minimum severity (`debug`, `info`, `warn`, `error`).
  The default is `info`. Use `debug` for routine wake and completion checks.
- `signals.skippedCronJobIds` lists jobs that emit `cron.run` on skipped ticks.
  It defaults to an empty list. Other run outcomes are unaffected.
- `storage.cronRunsRetentionDays` defaults to 30 days. Skipped runs use
  `storage.skippedCronRunsRetentionDays` (default 3, or 0 to inherit).
  Setting general retention to 0 keeps all runs forever unless you explicitly
  set a positive retention period for skipped runs.
- `storage.downloadsRetentionDays` expires `web_fetch` downloads after 14 days
  by default (0 disables expiry). `storage.downloadsMaxBytes` limits their
  combined size (0 means unlimited). The sweep evicts the oldest files first.
  `storage.downloadsMinAgeSec` shields recent files from size eviction for
  3600 seconds by default (0 disables protection).

**Pilot upgrade:** Keep the old database and JSONL files. v2 rejects the
pilot schema; use a fresh state directory (the example uses `state-v2`).
This repo does not migrate pilot history. The L2 tools are for a trusted
single-agent deployment; audience filtering is not enabled.
