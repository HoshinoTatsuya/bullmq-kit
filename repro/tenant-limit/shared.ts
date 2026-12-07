// Settings and Redis keys shared by the scenario (bullmq-tenant-limit.ts) and its worker processes.

/** At most this many jobs of one tenant may run at once, across every worker process. */
export const LIMIT = 3;
/** Jobs of one tenant per round. */
export const JOBS = 24;
/** Separate worker processes (one of them is killed mid-job), each with this BullMQ concurrency. */
export const WORKERS = 3;
export const CONCURRENCY = 4;
/** How long one attempt works. */
export const WORK_MS = 300;
/** Every job whose index gives this remainder fails its first attempt and is retried. */
export const FAIL_EVERY = 4;
export const FAIL_REMAINDER = 1;
/** The worker process running this job is killed with SIGKILL while the job works. */
export const VICTIM_JOB = 'job-2';
/** BullMQ lock and stalled check: short, so stalled recovery comes within seconds. */
export const LOCK_DURATION_MS = 2_000;
export const STALLED_INTERVAL_MS = 1_000;
/** GroupConcurrency: how long a slot of a crashed holder lives (longer than WORK_MS). */
export const SLOT_TTL_MS = 3_000;
export const TENANT = 'tenant-1';

export const MODE = { before: 'before', after: 'after' } as const;
export type Mode = (typeof MODE)[keyof typeof MODE];

export type JobData = { readonly tenant: string; readonly failAttempts: number };

export type ToParent =
  | { readonly type: 'ready' }
  | { readonly type: 'started'; readonly jobId: string; readonly attemptsMade: number };
export type ToChild = { readonly type: 'stop' };

export function keysOf(run: string) {
  return {
    /** Members `<pid>:<jobId>:<start>` of attempts that are running right now (the measurement). */
    running: `repro:${run}:running`,
    /** The largest number of running attempts seen at any moment. */
    peak: `repro:${run}:peak`,
    /** Pids of killed processes: their attempts no longer run, whatever is left in `running`. */
    dead: `repro:${run}:dead`,
    /** Counts of events and of DECR calls by source. */
    events: `repro:${run}:events`,
    /** BEFORE: the INCR/DECR counter of a tenant. */
    counter: (tenant: string) => `repro:${run}:counter:${tenant}`,
    /** AFTER: the GroupConcurrency prefix. */
    slots: `repro:${run}:slots`,
  };
}
export type Keys = ReturnType<typeof keysOf>;
