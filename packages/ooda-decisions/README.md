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

The default endpoint is `https://codex.unblocklabs.ai/v1/decisions` with `liquid/d1.2-ultra`. An extraction endpoint override must be same-origin. `apiKeyFile` accepts an absolute or `~/` path and is used when no nonempty `apiKey` is set. `timeoutMs` defaults to 15 seconds; `0` selects the SDK's 60-second maximum. Decision retries default to two and honor `Retry-After` within that deadline. Additional `preDispatchRetryAfterOrigins` must guarantee their 503 responses were never dispatched.

## Direct-output integration

```ts
import { createOutputShield } from "@unblocklabs/ooda-decisions";

const shield = createOutputShield(pluginConfig);
const preview = await shield({ toolName, text, stateDir, sessionId, focus, isCodemodeNested, signal });
```

Call this from the host's direct-output path. Pass the plain log or page text, not its serialized JSON envelope; leave structured results and other content items intact. For deterministic-only use, import `shieldToolOutput` from `@unblocklabs/ooda-decisions/shield` and omit the scorer. The plugin's tool registration does not install an output hook.

Only eligible text over `thresholdChars` is considered. A preview requires a successful `0600` spill. Stage 2 sends raw excerpts and the focus to the configured decision endpoint. `targetChars` budgets the preview, excluding the required spill pointer. Zero disables the threshold or removes a preview, chunk, selection, or concurrency limit. The host owns spill retention and access.

## Workspace installation

`@unblocklabs/decisions@0.1.3` comes from the public npm registry; npm links `@unblocklabs/ooda-sdk@0.1.0` inside this workspace. No sibling checkout is needed. When adding this workspace to a checkout, refresh the root lockfile (`npm install --package-lock-only`) before using `npm ci`, then build the SDK and plugin from the root:

```sh
npm run build -w @unblocklabs/ooda-sdk -w @unblocklabs/ooda-decisions
npm test -w @unblocklabs/ooda-decisions
```
