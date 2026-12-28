# OODA Loggie

Loggie meeting ingestion is on by default. Control bundles, tool catalog uploads, action logs, and human approvals are opt-in.

The plugin uses `loggie init` credentials from `~/.loggie/config.json`. Set `profile` to select a saved profile. Credential precedence: `token` → `credentialEnv` → `LOGGIE_API_KEY` → `LOGGIE_AGENT_TOKEN` → saved key. URL precedence: `baseUrl` → `LOGGIE_BASE_URL` → `LOGGIE_SERVER_URL` → the server paired with the saved key → `https://app.loggie.ai`. Non-loopback HTTP requires `allowInsecureHttp: true`. Set `authHeader: "x-api-key"` only for servers that need it.

| Config | Settings |
| --- | --- |
| Events | `cursorFile`, `accountId`, `profileId`, `initialCursor` (default `"latest"`), `importOpenClawCursorFile`, `handshakeTimeoutMs`, `heartbeatIntervalMs`, `heartbeatTimeoutMs`, `reconnectMinMs`, `reconnectMaxMs`, `reconnectWarnEveryAttempts` (repeat outage warnings every 10 attempts by default, 0 disables repeats), `maxPendingMessages`, `maxSocketPayloadBytes` |
| `meetings` | `enabled`, `lane`, `contextStrategy`, `timeoutMs`, `maxDetailBytes`, `senderVerified` (default `false`) |
| `controlBundle` | `enabled`, `cacheFile`, `pollIntervalMs`, `timeoutMs`, `publicKeyPem` (inline Ed25519 public key), `requireSignature` |
| `toolCatalog` | `enabled`, `timeoutMs` |
| `actionLogs` | `enabled`, `verbosity`, `queueFile`, `batchSize`, `concurrency`, `flushIntervalMs`, `maxQueueEntries`, `retryMinMs`, `retryMaxMs`, `timeoutMs` |
| `approvals` | `enabled`, `pollIntervalMs`, `timeoutMs` (total wait), `requestTimeoutMs`, `maxConcurrent`, `maxPreviewBytes` |
| `tools` | `enabled`, `timeoutMs`, `maxResponseBytes`, `approvalPollIntervalMs`, `approvalTimeoutMs` |
| `linear` | `enabled`, `concurrency`, `lane` (default `"subagent"`; `"user"` is not allowed), `contextStrategy`, `senderVerified`, `pollIntervalMs`, `leaseMs` (default 60000), `heartbeatMs` (must be below `leaseMs`; default `min(15000, leaseMs / 4)`), `retryMs`, `requestTimeoutMs`, `maxContextBytes`, `maxResponseChars`, `discoveryWindowMs`, `discoveryRequestLimit`, `discoveryRetryMs`, `blockedClaimRetryMs`, `approvalPollIntervalMs`, `approvalTimeoutMs` |

Root `requestTimeoutMs` sets the HTTP default; `maxResponseBytes` caps JSON replies at 16 MiB by default. Use `0` for unlimited byte or entry limits and approval concurrency; `pollIntervalMs: 0` disables polling. Event commits remain ordered. For migration, set `accountId` and `profileId` to match the OpenClaw cursor entry and set `importOpenClawCursorFile` to its file. The plugin imports the last committed cursor, never an in-flight cursor.

To enforce synced policies, point OODA's top-level `controlBundle.file` at the plugin's `controlBundle.cacheFile` (default `~/.ooda/loggie-control-bundle.json`). The plugin requires signatures by default when `publicKeyPem` is set. Configure the same signature requirements on the host. If host reload rejects a candidate, the plugin restores the previous cache (or removes the first candidate).

The `loggie_discover` and `loggie_call` agent tools call Loggie connections through your agent profile's permissions, policies and approvals. They default on whenever another feature is enabled; opt out with `tools: { enabled: false }`. A call that returns an Agent Pass approval waits for the decision and ends when the turn, config reload or service stop cancels it. Linear (`linear.enabled`) claims Loggie Linear agent deliveries, runs each as an OODA turn under a renewed lease, and posts the reply back to Linear; inside a Linear run, `loggie_call` to the Linear connection uses the active claim.

Enabling approvals makes guarded calls wait for a human decision. Loggie never executes the action; OODA applies its local policy and controls execution. `actionLogs.verbosity: "guarded_and_external"` depends on the guard and identity metadata supplied by OODA; use `"all"` if the host cannot identify the actions you need.
