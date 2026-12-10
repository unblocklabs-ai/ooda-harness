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

The default endpoint is `https://codex.unblocklabs.ai/v1/decisions`. `model` (default: the decisions SDK's `DEFAULT_DECISIONS_MODEL`) applies to every call; `decisionModel` overrides it for `/v1/decisions` (decide, guard, attention gate, objective judge, tool whisperer) and `extractionModel` for `/v1/extractions` (extract, objective-judge blocker details). `toolWhisperer.model` overrides the scorer alone. An extraction endpoint override must be same-origin. `apiKeyFile` accepts an absolute or `~/` path and is used when no nonempty `apiKey` is set. `timeoutMs` defaults to 15 seconds; `0` selects the SDK's 60-second maximum. Both tools default to two retries and honor `Retry-After` for confirmed pre-dispatch 503s within that deadline. Set `maxRetries: 0` to disable retries. Additional `preDispatchRetryAfterOrigins` must guarantee their 503 responses were never dispatched.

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

On hosts with `registerToolResultTransform` and configured credentials, the plugin shields large tool results with two calls:

1. **Extract** (`/v1/extractions`): a list field returns verbatim spans relevant to the call's `focus`, or its `query`/`command`/`url`/`code` (first 500 chars). Each span expands to whole lines ± `contextLines`; overlaps merge and render as `[lines X-Y]` slices of the original text.
2. **Adequacy** (`/v1/decisions`, one `noul`): the full output plus the excerpt; the excerpt is used only at or above `minAdequacy`.

Only when both pass is the raw output saved locally and replaced by the excerpt plus a spill pointer. Any error, timeout, missing credential, empty or invalid span set, low adequacy, insufficient size reduction, or failed spill returns the original result unchanged. Eligible output is sent to the configured endpoint; choose one authorized to receive it.

| `shield` setting | Default | Behavior |
| --- | --- | --- |
| `enabled` | `true` | Turn the shield on or off. |
| `thresholdChars` | `12000` | Shield eligible output above this size; `0` disables shielding. |
| `minAdequacy` | `0.7` | Minimum adequacy probability to replace the output. |
| `contextLines` | `3` | Lines kept around each span; `0` keeps only matched lines. |
| `maxExtractedRatio` | `0.85` | Pass through when the excerpt is at least this fraction of the original; `0` disables the check. |
| `timeoutMs` | `0` | Deadline for both calls; `0` uses the plugin `timeoutMs` (itself `0` = unlimited). |
| `model`, `extractionModel`, `decisionModel` | plugin models | Shield-only overrides; `extractionModel`/`decisionModel` take precedence over `model`. |
| `envelopeKeys` | `["output", "text"]` | Top-level string fields shielded in `structuredContent` and `details`. Matching JSON fields and embedded bodies in text blocks get the same preview, in place. |
| `eligibleTools` | `["*"]` | Tools to consider; `*` means all not in `bypassTools`. |
| `bypassTools` | read, read_file, edit, edit_file, write, write_file, decide, extract, memory_search, memory_get, cron | Excluded regardless of size. |
| `bypassInsideCodemode` | `true` | Preserve complete results for nested Codemode calls. |
| `spillDir` | `<stateDir>/spills` | Spill root. A relative path resolves under `stateDir`; absolute and `~/` paths also work. Each session gets a subdirectory; raw files have mode `0600`. |
| `spillRetentionSec` | `86400` | Prune expired spills on startup and periodically; `0` keeps spills indefinitely except when an ephemeral session ends. |

Unknown legacy keys from the earlier heuristic shield are ignored. When the host signals that an ephemeral session ended, the plugin removes that session's spills. Retention cleanup only removes recognized spill files and their now-empty directories.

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
