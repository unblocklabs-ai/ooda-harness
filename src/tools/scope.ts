export function matchesJobScope({ scopedJobId }: { scopedJobId?: string }, jobId?: string): boolean {
  return !scopedJobId || scopedJobId === jobId;
}
