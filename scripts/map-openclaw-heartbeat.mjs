import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

// Final step for an importer that already maps schedule, routing and prompt.
// Input: the matched source/target pair, NOT an exported scratchpad. No daemon writes.
export function mapHeartbeat({ source, target }) {
  if (!source?.payload || !target) throw new Error('Expected source and target job definitions');
  const flag = source.payload.skipIfScratchEmpty;
  if (flag === undefined || flag === false) return target;
  if (flag !== true || source.name !== 'heartbeat-main' || source.name !== target.name ||
      source.payload.kind !== 'agentTurn' || target.payloadKind !== 'agentTurn' ||
      !target.payloadText?.trim() || source.payload.message !== target.payloadText ||
      typeof source.enabled !== 'boolean' || source.enabled !== target.enabled) {
    throw new Error('Review job identity, payload and enabled state before importing the scratch gate');
  }
  // Same grammar as OODA's interval parser: bare seconds (what `ooda migrate openclaw` emits) or an s/m/h suffix.
  const every = /^(\d+(?:\.\d+)?)([smh])?$/i.exec(String(target.scheduleExpr ?? '').trim());
  const unit = { s: 1000, m: 60000, h: 3600000 }[every?.[2]?.toLowerCase() ?? 's'];
  if (source.schedule?.kind !== 'every' || target.scheduleKind !== 'every' || !every ||
      !Number.isSafeInteger(source.schedule.everyMs) || source.schedule.everyMs <= 0 ||
      source.schedule.everyMs !== Math.round(Number(every[1]) * unit)) {
    throw new Error('Review heartbeat schedule before importing the scratch gate');
  }
  if (target.triggerScript != null || target.trigger != null || target.triggerState != null ||
      (target.skipIfScratchEmpty !== undefined && target.skipIfScratchEmpty !== true)) {
    throw new Error('Review existing gate or explicit opt-out; refusing to replace it');
  }
  return { ...target, skipIfScratchEmpty: true };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const pair = JSON.parse(readFileSync(0, 'utf8'));
    const job = mapHeartbeat(pair);
    if (job.skipIfScratchEmpty) console.error('Requires native flag support and a live checklist + notice producer; never seed idle state from an export.');
    process.stdout.write(JSON.stringify(job) + '\n');
  } catch (err) {
    console.error(err instanceof SyntaxError ? 'Invalid source/target JSON' : err.message);
    process.exitCode = 1;
  }
}
