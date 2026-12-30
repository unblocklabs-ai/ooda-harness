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

The default endpoint is `https://codex.unblocklabs.ai/v1/decisions`. `model` (default: the decisions SDK's `DEFAULT_DECISIONS_MODEL`, `liquid/d1.3-ultra`; `liquid/d1.2-ultra` and `liquid/d1.2` still work when configured) applies to every call; `decisionModel` overrides it for `/v1/decisions` (decide, guard, attention gate, completion gate, tool whisperer) and `extractionModel` for `/v1/extractions` (extract, shield, guard risky-span previews). `toolWhisperer.model` overrides the scorer alone. An extraction endpoint override must be same-origin. `apiKeyFile` accepts an absolute or `~/` path and is used when no nonempty `apiKey` is set. `timeoutMs` defaults to 15 seconds; `0` selects the SDK's 60-second maximum. Both tools default to two retries and honor `Retry-After` for confirmed pre-dispatch 503s within that deadline. Set `maxRetries: 0` to disable retries. Additional `preDispatchRetryAfterOrigins` must guarantee their 503 responses were never dispatched.

## Completion gate

The plugin masks secrets before dispatch. Legacy worker audit, health monitor, and objective judge settings
are ignored with a deprecation warning.

- `completionGate` (`enabled: true`, `minConfidence: 0.65`, `maxResultChars: 4000`; `0` = unlimited): registers `ooda.turnCompletionGate.v1`, which ooda-core calls only when its own `completionGate.enabled` is `true` (default `false`): one batched call per work turn over `(objective, final reply, harness facts)`. It asks four questions: outcome (`achieved` / `blocked` / `incomplete`), `external_blocker`, `gave_up_early`, and `unverified_claim`. It bounces when `1 - P(achieved)` or either audit flag reaches the threshold and `external_blocker` does not. It never gates on the 3-way choice's own confidence, which collapses when `blocked` and `incomplete` split the probability. ooda-core passes its own `completionGate.minConfidence`, which overrides this default. It fails open to `null`.

## Pre-tool guard

On hosts with `registerToolGuard`, the plugin grades calls selected by a tool policy's `guard` list. It works with `exposeTools: false`. Unguarded calls and, by default, owner calls make no decision requests. Guarded calls send a redacted argument and user request preview, tool name and surface metadata to the configured decision endpoint. Redaction is best-effort; choose an endpoint authorized to receive those previews.

| `toolGuard` setting | Default |
| --- | --- |
| `enabled` | `true` |
| `bypassOwners` | `true` |
| `threshold` | `0.7` minimum confidence the action is legitimate |
| `timeoutMs` | `1500`; `0` disables the guard deadline |
| `onError` | `"deny"`; set `"allow"` to proceed on endpoint failure |
| `maxPreviewChars` | `8000` head + tail per preview; `0` is unlimited |
| `extractLargeArguments` | `true`: arguments over `maxPreviewChars` also get d1-extracted risky spans (secrets, URLs, destructive commands, config/auth paths, shell flags), up to another `maxPreviewChars`; extraction failure falls back to head + tail, while a failed decision still follows `onError` |
| `extractTimeoutMs` | `750` extraction deadline inside `timeoutMs`; `0` shares the guard deadline |
| `extractContextChars` | `200` characters kept around each extracted span |
| `redactKeys` | Credential, environment, and binary-data field names; override to tune |

## Output shield

On hosts with `registerToolResultTransform` and configured credentials, the plugin shields large tool results with two calls:

1. **Extract** (`/v1/extractions`): a list field returns verbatim spans the agent needs, given the call's explicit `focus`, or the turn's `ctx.objective` combined with its `query`/`command`/`url`/`code` (`Task goal: ...\nCommand: ...`), or its call text alone. The spans are joined by every line matching `anchorPattern` and the last `anchorTailLines`. Each one expands to whole lines ± `contextLines`, and overlaps merge and render as `[lines X-Y]` slices of the output.
2. **Adequacy** (`/v1/decisions`, one `noul`): the full output plus the excerpt; the excerpt is used only at or above `minAdequacy`.

The anchors, the tail, and their context lines are in every excerpt, so when they alone reach `maxExtractedRatio` or no longer fit `d1MaxInputChars`, neither call is made and the output is handled as that rejection (`max-ratio` or `d1-input-limit`).

Before either call, the shield takes these steps:
- It cuts shell and Codemode lines longer than `maxLineChars` to their head and tail around a pointer to the full output, whatever the output's size and even in a `cat`. Codemode JSON is judged by the lines its strings decode to, and stays valid JSON. If the cut would leave a piece of a secret that masking no longer recognizes, that piece is omitted too. `read_file` results, including scripts that only call `read_file`, are never cut. If this alone brings the output under its threshold, no call is made.
- It passes deliberate reads through (`skipReadIntents`): `cat` (not `cat >`/`cat <<`), `sed -n`, `nl -ba`, `head` of a non-`.log` file, `jq` dumps, `json.tool`, `git show`/`git diff` (not `--check`), and Codemode scripts whose calls are all `read_file`/`web_fetch`/`sessions_history` or such commands. A script that runs `eval` or `new Function`, or that only prints `load(...)` values, is not taken for a read unless the host reports that the calls it made were reads. A test/build runner at command position in the same call (`runnerPattern`) vetoes the skip, and so does an explicit `focus`.
- It unwraps Codemode lines that pack JSON-escaped multi-line `unwrapFields`, so they can be counted and quoted as real lines.
- It masks secrets with same-length `*` (PEM keys, `sk-`/`xox`/GitHub tokens, credential-shaped `Bearer`/`Basic` tokens, `password:`-style assignments, URL userinfo, and the configured API key), so offsets stay exact and secrets never leave the host. The returned preview is rendered from the local text.

For Codemode, intent is judged from the script and from the `process` commands it actually ran, so a helper that wraps `tools.process` hides nothing.

When the calls reject an output of at least `searchListingMinChars` that is purely a `path:line:` listing from `grep`, `rg`, or `git grep`, the shield saves it and returns the matches grouped by file, without the reader LLM. Leading `date` and `pwd` lines are kept above the matches. Any other command in the call that prints output, a test/build runner, an explicit `focus`, a searched `.log` file, or a single line that is anything else (an error, a diagnostic, a diff, a stack frame) leaves it to normal handling.

Each escalation attempt records an `escalationOutcome` (`ok`, `timeout`, `aborted`, `http_error`, `rejected`, or `error`) and, unless `ok`, an `escalationError` in the shield result and log line. Its deadline is the plugin's `escalation.timeoutMs`, and `escalation.maxOutputTokens` bounds its answer. When it times out on an output of at least `fallbackSpillChars`, the shield saves the output and returns its head and tail.

The result and log line also record `extractDurationMs`, `adequacyDurationMs`, `returnedSpans` (from extraction), `reconciledSpans` (located in the output), `mandatoryChars` (anchors, tail, and context), and `preflightSkipped` when d1 was skipped because it could not have passed. None of them carries output text.

Only when both calls pass is the raw output saved locally and replaced by the excerpt plus a spill pointer. Any error, timeout, missing credential, empty or invalid span set, low adequacy, insufficient size reduction, or failed spill returns the original result unchanged. Eligible output is sent to the configured endpoint; choose one authorized to receive it. A direct `process` or `web_fetch` call with `raw: true` skips the shield entirely.

| `shield` setting | Default | Behavior |
| --- | --- | --- |
| `enabled` | `true` | Turn the shield on or off. |
| `thresholdChars` | `12000` | Shield eligible output above this size; `0` disables shielding. |
| `logIntentThresholdChars` | `6000` | Lower threshold for log-like calls: a test/build runner, `process` with an action in `processLogActions` (also via Codemode `tools.process`), or `process` without a command. `0` turns it off. |
| `maxLineChars` | `4000` | Longest line kept whole in shell and Codemode output; `0` is unlimited. |
| `processLogActions` | `["log", "poll"]` | `process` actions treated as log polls. |
| `maxRemoteChars` | `180000` | Larger output is spilled to disk and only its head + tail (this many chars, at most) is sent off-host; if extraction fails, the model gets a bounded head + tail excerpt plus the spill path. `0` is unlimited. The legacy `maxChars` key is read as this. |
| `d1MaxInputChars` | `90000` | Longest d1 request, counting the text, the excerpt the adequacy call sends with it, and the call text. Longer input skips d1 and goes straight to escalation (governed by `error` in `escalateOn`); `0` is unlimited. |
| `escalateMinChars` | `16000` | Only outputs above this size reach the escalation model; `0` is no floor. |
| `directEscalateTools` | `[]` | Tools (e.g. `["codemode"]`) whose output goes straight to the escalation model, when one is configured, without the two d1 calls. Reads, code-search listings, and local excerpts are still handled first, and a failed escalation falls back as after a d1 rejection. Unlike `bypassTools`, this never turns the shield off. |
| `directEscalateMinChars` | `escalateMinChars` | From this size `directEscalateTools` applies; smaller output takes the normal d1 path. `0` is any shielded output. |
| `searchListingMinChars` | `thresholdChars` | Smallest rejected code-search listing that gets the local per-file preview; `0` is no floor. |
| `fallbackSpillChars` | `48000` | From this size, output that d1 rejects or cannot fit, or whose escalation times out, is saved and replaced by its head + tail; `0` turns it off. |
| `maxGoalChars` | `400` | Bound (head + tail) on the turn-level task goal (`ctx.objective`) included in auto-intent requests; `0` is unlimited. |
| `maxQueryChars` | `4000` | Bound (head + tail) on the call text quoted in both requests; `0` is unlimited. |
| `maxSpans` | `32` | Verbatim passages extraction may return (`1`..`64`). `0` sends no `max`, i.e. Liquid's default of 16, which silently truncates large logs. |
| `minAdequacy` | `0.5` | Minimum adequacy probability to replace the output (calibrated for the bundled rubric). |
| `contextLines` | `3` | Lines kept around each span; `0` keeps only matched lines. |
| `anchorPattern` | errors, failures, tracebacks, warnings, `E   `, non-zero exits | Case-insensitive per-line pattern always kept in the excerpt; `""` turns it off. |
| `anchorTailLines` | `30` | Final lines always kept; `0` turns it off. |
| `skipReadIntents` | `true` | Pass deliberate reads through without model calls. |
| `readIntentPattern`, `runnerPattern` | audited v0.0.28 patterns | Read-intent and runner-veto patterns; `""` turns one off. |
| `unwrapCodemodeJson`, `unwrapFields` | `true`, `["output", "content", "text", "stdout", "stderr"]` | Unwrap packed Codemode JSON lines before counting lines and extracting. |
| `maxExtractedRatio` | `0.85` | Pass through when the excerpt is at least this fraction of the original; `0` disables the check. |
| `timeoutMs` | `0` | Deadline for both calls; `0` uses the plugin `timeoutMs` (itself `0` = unlimited). |
| `model`, `extractionModel`, `decisionModel` | plugin models | Shield-only overrides; `extractionModel`/`decisionModel` take precedence over `model`. |
| `envelopeKeys` | `["output", "text"]` | Top-level string fields shielded in `structuredContent` and `details`. Matching JSON fields and embedded bodies in text blocks get the same preview, in place. |
| `eligibleTools` | `["*"]` | Tools to consider; `*` means all not in `bypassTools`. |
| `bypassTools` | read, read_file, edit, edit_file, write, write_file, decide, extract, memory_search, memory_get, cron | Excluded regardless of size. |
| `bypassInsideCodemode` | `true` | Preserve complete results for nested Codemode calls. |
| `spillDir` | `<stateDir>/spills` | Spill root. A relative path resolves under `stateDir`; absolute and `~/` paths also work. Each session gets a subdirectory; raw files have mode `0600`. |
| `spillRetentionSec` | `86400` | Prune expired spills on startup and periodically; `0` keeps spills indefinitely. |

Unknown legacy keys from the earlier heuristic shield are ignored. When a child session ends, its spill paths remain readable until they expire. Retention cleanup only removes recognized spill files and their now-empty directories.

### Host-managed integration

```ts
import { createOutputShield } from "@unblocklabs/ooda-decisions";

const shield = createOutputShield(pluginConfig);
const preview = await shield({ toolName, text, stateDir, sessionId, focus, hint, params, isCodemodeNested, signal });
```

Pass the plain log or page text, not a serialized envelope. The standalone helper returns a preview and spill path; the host owns result mirroring and spill cleanup when using it without plugin registration.

## Workspace installation

`@unblocklabs/decisions@0.1.3` comes from the public npm registry; npm links `@unblocklabs/ooda-sdk@0.1.0` inside this workspace. No sibling checkout is needed. When adding this workspace to a checkout, refresh the root lockfile (`npm install --package-lock-only`) before using `npm ci`, then build the SDK and plugin from the root:

```sh
npm run build -w @unblocklabs/ooda-sdk -w @unblocklabs/ooda-decisions
npm test -w @unblocklabs/ooda-decisions
```
