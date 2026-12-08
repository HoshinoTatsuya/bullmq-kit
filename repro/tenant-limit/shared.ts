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
/**
 * Every job whose index gives this remainder fails its first attempt and is retried. REPRO_FAILING=0
 * turns the failures off (the control run: no attempt fails, only the killed process stalls).
 */
export const FAIL_EVERY = 4;
export const FAIL_REMAINDER = 1;
/**
 * The worker process running this job is killed with SIGKILL as soon as the job starts its work.
 * `job-2` starts in the first fetch burst, while its process still holds jobs it fetched and has not
 * admitted yet (they are at the limit, on their way to `delayed`); a later job (REPRO_VICTIM=job-10)
 * starts when a process holds few or none. That moment decides how many stalled jobs had no slot.
 */
export const DEFAULT_VICTIM_JOB = 'job-2';

export function parseVictim(value: string | undefined): string {
  if (value === undefined || value === '') {
    return DEFAULT_VICTIM_JOB;
  }
  const index = /^job-(\d+)$/.exec(value)?.[1];
  if (index === undefined || Number(index) >= JOBS) {
    throw new Error(`REPRO_VICTIM must be job-0 to job-${JOBS - 1}, got "${value}"`);
  }
  return value;
}
/** BullMQ lock and stalled check: short, so stalled recovery comes within seconds. */
export const LOCK_DURATION_MS = 2_000;
export const STALLED_INTERVAL_MS = 1_000;
/** GroupConcurrency: how long a slot of a crashed holder lives (longer than WORK_MS). */
export const SLOT_TTL_MS = 3_000;
export const TENANT = 'tenant-1';

/** BEFORE: the INCR/DECR counter. AFTER: GroupConcurrency with acquireOrDelay. PARK: GroupConcurrency with acquireOrPark. */
export const MODE = { before: 'before', after: 'after', park: 'park' } as const;
export type Mode = (typeof MODE)[keyof typeof MODE];

/**
 * BEFORE: the places where a job gives its slot back with DECR. `finally` covers success and an
 * ordinary failure, `stalled` a crashed process, `failed` "the attempt failed", `retry` "a previous
 * attempt may have died holding the slot".
 */
export const RELEASE_SOURCES = ['finally', 'failed', 'stalled', 'retry'] as const;
export type ReleaseSource = (typeof RELEASE_SOURCES)[number];

/**
 * The BEFORE variants a run measures (REPRO_RELEASES overrides them: variants separated by `;`, the
 * sources of one variant by `,`). The first is what a careful engineer writes: `finally`, plus the
 * `stalled` handler for a crash. The second adds the two other places that look reasonable.
 */
export const DEFAULT_BEFORE_VARIANTS: readonly (readonly ReleaseSource[])[] = [
  ['finally', 'stalled'],
  ['finally', 'failed', 'stalled', 'retry'],
];

export function parseReleases(value: string): ReleaseSource[] {
  const sources = value.split(',').map((source) => source.trim());
  for (const source of sources) {
    if (!(RELEASE_SOURCES as readonly string[]).includes(source)) {
      throw new Error(
        `unknown release source "${source}" in REPRO_RELEASES; known: ${RELEASE_SOURCES.join(', ')}`,
      );
    }
  }
  return sources as ReleaseSource[];
}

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
    /**
     * Counts of events, and of INCR and DECR calls by source. Every counter call is counted in the same
     * script as the call (tenant-limit/counter/*.lua), so the counts add up to the counter's final value.
     */
    events: `repro:${run}:events`,
    /** BEFORE: `<pid>:<jobId>` of attempts that took a slot and have not reached `finally` (measurement only). */
    holding: `repro:${run}:holding`,
    /** BEFORE: `<pid>:<jobId>` of attempts whose INCR went over the limit and is not undone yet (measurement only). */
    over: `repro:${run}:over`,
    /** BEFORE: the INCR/DECR counter of a tenant. */
    counter: (tenant: string) => `repro:${run}:counter:${tenant}`,
    /** AFTER: the GroupConcurrency prefix. */
    slots: `repro:${run}:slots`,
  };
}
export type Keys = ReturnType<typeof keysOf>;
