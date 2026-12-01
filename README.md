# ooda-harness

Minimalist, fleet-ready agent harness built on **`@earendil-works/pi-coding-agent` (`1.6.0`)** — engineered to replace OpenClaw across UnblockLabs Mac Minis and Blastoise Ubuntu VMs without OpenClaw's platform bloat or binary owner-only cron gates.

## Core Capabilities

- **3 First-Class Turn Backends (shared tool registry):**
  - `pi` — Native `@earendil-works/pi-coding-agent` `AgentSession` + persistent `SessionManager` JSONL transcripts + custom OpenAI Responses API (`codex-lb` / `gpt-6.2-sol`), Anthropic, Gemini, and local `llama-cpp`.
  - `claude-cli` — Warm `claude --print --input-format stream-json --output-format stream-json` runner with session resume and loopback MCP tool bridge.
  - `codex-cli` — `codex app-server --listen stdio://` JSON-RPC runner with persistent `thread/resume`, live `turn/steer`, and `dynamicTools`.
- **Slack Socket Mode Transport (`src/surfaces/slack/`):**
  - Threaded + DM routing (configurable `dmPolicy`/`groupPolicy` — zero hardcoded DM exclusions), event dedupe, baked-in sender labeling (`From: Name (ID)`), inbound file downloads, throttled reply streaming, live progress cards, subagent Block Kit cards, turn-silence steering nudges, and full `message` + `progress_card` tools.
- **Cron & Heartbeat Scheduler (`src/cron/`):**
  - Supports `cron` (with timezone), `every`, and one-shot `at`; runs isolated `agentTurn` OR zero-model `command` shell payloads; skips empty `HEARTBEAT.md`.
  - **Capability-scoped ACLs in `ooda.json`** (`permissions.cron` separate from `permissions.admin`) — team members can schedule crons in Slack without being host admins.
- **Subagents & Cross-Session Registry (`src/subagents/`):**
  - `sessions_spawn`, `subagents` (`list`/`status`/`wait`/`steer`/`kill`), `sessions_list`, `sessions_history`, `sessions_send`, `sessions_search`, `session_status`.
- **Device-Owner Browser Automation (`src/browser/`):**
  - Playwright/CDP browser tool with persistent Chrome profile defaulting to `~/.ooda/chrome-profile` (bypasses Chrome 136+'s block on `~/.config/google-chrome` while acting as the host's single unified profile for Chrome account login, Sync, and saved passwords).
  - Run `ooda browser install-desktop` on Linux or launch Chrome on `:99` via VNC (`ssh -L 5900:127.0.0.1:5900 worker-ooda-pilot` + `x11vnc -display :99 -localhost`) to sign into Chrome once and share that signed-in profile with the agent.
- **Memory (`src/memory/`), MCP Client (`src/mcp/`), OTel (`src/otel/`), & Local API (`src/api/`):**
  - SQLite FTS5 workspace + Pi session transcript indexer (`memory_search`, `memory_get`, `before_agent_start` auto-recall) with clean `TranscriptAdapter` seam for full `@unblocklabs/unblock-memory` integration.
  - Standard `@modelcontextprotocol/sdk` client (`stdio` & Streamable HTTP) for Loggie, Figma, etc.
  - Lightweight OTLP HTTP/JSON trace exporter to Charizard (`http://192.168.1.27:4318`).

## Quick Start

```bash
npm install
npm run typecheck
npm test

# Inspect runtime readiness
node src/cli.ts doctor

# Run a local turn on Pi / Claude CLI / Codex CLI
node src/cli.ts chat "Hello from ooda-harness"
node src/cli.ts chat --backend claude-cli "Hello from Claude CLI"
node src/cli.ts chat --backend codex-cli "Hello from Codex CLI"

# Start daemon
npm start
```

## Live configuration

- Slack threads top-level messages by default, including DMs. Set `slack.replyToMode` to
  `off` for flat replies; existing threads stay threaded. `first` also starts a thread.
  Overrides resolve by channel ID, then `channels["*"]`, then `replyToModeByChatType`, then the global mode.
- Slack adds and clears `:eyes:` while a turn runs. Set `ackReaction` to `null` or `""` to disable it.
  Set `formatMrkdwn` to `false` to pass reply text through unchanged. `queueMode: "steer"`
  steers active Pi and Codex turns and queues a follow-up if steering is unavailable; `"followup"` always queues.
  External bots are opt-in via `allowBots` globally or in channel rules.
- `agent.bootstrapFiles` is read from the workspace on each turn. Use `[]` to disable it.
  Entries with `privateOnly: true` are skipped in channels and group chats.
- With `config.hotReload` enabled, edits to `ooda.json` reload automatically.
  `SIGHUP` and authenticated `POST /v1/reload` work even when file watching is disabled.
  Runtime, permissions, memory, prompt settings, and Slack reply policies reload without reconnecting Slack.
  Slack credentials and enablement, workspace/state locations, and listener settings need a restart.
