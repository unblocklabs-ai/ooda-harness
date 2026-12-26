import type { CronJobInstance } from "../cron/read.ts";

/** Only scheduler-dispatched work carries this host-side claim; a jobId alone attests nothing. */
const claims = new Map<string, { job: CronJobInstance; sessionKey: string }>();

export function bindCronWakeClaim(runId: string, job: CronJobInstance, sessionKey: string): () => void {
  claims.set(runId, { job, sessionKey });
  return () => { claims.delete(runId); };
}

/** The job whose scheduled turn this run is, or undefined when the scheduler did not dispatch it in this session. */
export function claimedCronJob(runId: string | undefined, sessionKey: string | undefined): CronJobInstance | undefined {
  const claim = runId === undefined ? undefined : claims.get(runId);
  return claim && claim.sessionKey === sessionKey ? claim.job : undefined;
}
