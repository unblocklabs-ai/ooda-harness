# OODA Decisions

```json
{
  "id": "ooda-decisions",
  "package": "@unblocklabs/ooda-decisions",
  "enabled": true,
  "config": { "apiKey": "${CODEX_LB_API_KEY}" }
}
```

`decide` accepts `noul`, `choice`, and `score`; `criteria` takes precedence over `options` if both are present. Decision images are base64 image items appended to `state`. `extract` defaults scalar `null_threshold` to `0.5`, defaults list `items` to `text`, and accepts assets only with estimate-only fields. Both tools return the same JSON as text and as Codemode structured output.

The default endpoint is `https://codex.unblocklabs.ai/v1/decisions` with `liquid/d1.2-ultra`. An extraction endpoint override must be same-origin. `apiKeyFile` accepts an absolute or `~/` path and is used when no nonempty `apiKey` is set. `timeoutMs` defaults to 15 seconds; `0` selects the SDK's 60-second maximum. Both tools default to two retries and honor `Retry-After` for confirmed pre-dispatch 503s within that deadline. Set `maxRetries: 0` to disable retries. Additional `preDispatchRetryAfterOrigins` must guarantee their 503 responses were never dispatched.

## Pre-tool guard

On hosts with `registerToolGuard`, the plugin grades calls selected by a tool policy's `guard` list. It works with `exposeTools: false`. Unguarded calls and, by default, owner calls make no decision requests. Guarded calls send a redacted argument and user request preview, tool name and surface metadata to the configured decision endpoint. Redaction is best-effort; choose an endpoint authorized to receive those previews.

| `toolGuard` setting | Default |
| --- | --- |
| `enabled` | `true` |
| `bypassOwners` | `true` |
| `threshold` | `0.7` minimum confidence the action is legitimate |
| `timeoutMs` | `1500`; `0` disables the guard deadline |
| `onError` | `"deny"`; set `"allow"` to proceed on endpoint failure |
| `maxPreviewChars` | `8000` per preview; `0` is unlimited |
| `redactKeys` | Credential, environment, and binary-data field names; override to tune |

## Output shield

The plugin registers a result transform on hosts that support it. By default it does **not** send tool output over the network. It saves exact text locally and shows verbatim head/tail excerpts and, for process logs, the first failure blocks that fit. If saving fails, the original result is returned.

| `shield` setting | Default | Behavior |
| --- | --- | --- |
| `enabled` | `true` | Turn the shield on or off. |
| `thresholdChars` | `12000` | Consider eligible output above this size; `0` disables shielding. |
| `targetChars` | `6000` | Preview budget including line labels, excluding spill notice and tool envelope; `0` removes the budget. |
| `maxPassthroughChars` | `200000` | Above this size, eligible structured text (e.g. JSON/CSV), code, and art spill with a local head/tail preview rather than passing through. `0` removes this ceiling. |
| `boxDrawingLineRatio`, `structuredLineRatio` | `0.3`, `0.5` | Density required for box drawing or line-based code/art detection; `0` disables the respective heuristic. |
| `envelopeKeys` | `["output", "text"]` | Top-level string fields shielded in `structuredContent` and `details`. Matching JSON fields and embedded bodies in text blocks get the same preview, in place. |
| `eligibleTools` | process, web_fetch, browser_snapshot, browser | Use `["*"]` for all tools not listed in `bypassTools`. |
| `bypassTools` | read, edit, write, decide, extract, memory_search, memory_get, cron | Excluded regardless of size. |
| `bypassInsideCodemode` | `true` | Preserve complete results for nested Codemode calls. |
| `spillDir` | `<stateDir>/spills` | Spill root. A relative path resolves under `stateDir`; absolute and `~/` paths also work. Each session gets a subdirectory; raw files have mode `0600`. |
| `spillRetentionSec` | `86400` | Prune expired spills on startup and periodically; `0` keeps spills indefinitely except when an ephemeral session ends. |

When the host signals that an ephemeral session ended, the plugin removes that session's spills. Retention cleanup only removes recognized spill files and their now-empty directories.

Set `shield.remoteScoring: true` to send candidate excerpts and a focus or hint to the configured `/v1/decisions` endpoint. With `deterministicFirst: true` (default), process logs with useful failure excerpts skip ranking. Tool queries, commands, or URLs supply a hint; explicit `focus` takes precedence only when ranking runs. `maxChunks` (16), `maxSelectedChunks` (8), and `maxConcurrency` (6) accept `0` for unlimited. `minD1Score` defaults to `0.25`. Failed ranking falls back to the local preview.

### Host-managed integration

```ts
import { createOutputShield } from "@unblocklabs/ooda-decisions";

const shield = createOutputShield(pluginConfig);
const preview = await shield({ toolName, text, stateDir, sessionId, focus, isCodemodeNested, signal });
```

Pass the plain log or page text, not a serialized envelope. The standalone helper returns a preview and spill path; the host owns result mirroring and spill cleanup when using it without plugin registration.

## Workspace installation

`@unblocklabs/decisions@0.1.3` comes from the public npm registry; npm links `@unblocklabs/ooda-sdk@0.1.0` inside this workspace. No sibling checkout is needed. When adding this workspace to a checkout, refresh the root lockfile (`npm install --package-lock-only`) before using `npm ci`, then build the SDK and plugin from the root:

```sh
npm run build -w @unblocklabs/ooda-sdk -w @unblocklabs/ooda-decisions
npm test -w @unblocklabs/ooda-decisions
```
