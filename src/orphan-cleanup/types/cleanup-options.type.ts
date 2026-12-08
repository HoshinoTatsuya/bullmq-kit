import type { CleanupLogger } from './cleanup-logger.type';
import type { CleanupScanner } from './cleanup-redis.type';

export interface OrphanedJobsCleanupOptions {
  /** Queue prefixes of the form `bull:<queue name>`, without a trailing colon. */
  readonly queuePrefixes: readonly string[];
  /** Cap on checked job hashes per run (shared by all queues). */
  readonly maxJobsPerRun?: number;
  /** Cap on keys returned by SCAN per run, including job tails. */
  readonly maxScannedKeysPerRun?: number;
  /** Cap on run duration, ms (checked between SCAN and delete batches). */
  readonly maxRunMs?: number;
  readonly scanCount?: number;
  readonly batchSize?: number;
  readonly snapshotPage?: number;
  /** A sorted set larger than this is not read into the snapshot; its jobs are checked one by one. */
  readonly maxSnapshotZsetSize?: number;
  /**
   * Cap on the elements of an index list that LPOS looks through per candidate
   * (an integer > 0 or Infinity; by default `CLEANUP_DEFAULTS.MAX_LIST_SCAN` —
   * a million, since 0.9.0; "no cap" only with an explicit Infinity). A list
   * longer than the cap, in whose head the id is not found, means "could not check": the hash
   * stays (`kept.unverifiable`). Bounds how long Redis is blocked by a walk of a
   * huge `wait`, at the price that the orphans of such a queue wait until the list
   * shrinks.
   */
  readonly maxListScan?: number;
  /**
   * Cap on the length of a status list (wait/active/paused) that is read into the
   * snapshot (an integer > 0 or Infinity). If a list is
   * longer, the queue is NOT cleaned in this run (`unsnapshottedIndexes`):
   * without a snapshot its jobs would become candidates, and deleting without cross-checking is not allowed.
   * A nightly batch of millions of jobs in `wait` would otherwise take hundreds of MB of memory.
   * By default `CLEANUP_DEFAULTS.MAX_SNAPSHOT_LIST_SIZE` (a million); `Infinity` —
   * no cap.
   */
  readonly maxSnapshotListSize?: number;
  /**
   * Cap on LPOS passes per delete pipeline: the candidate batch shrinks
   * to `cap / length of status lists` (no less than one). By default
   * `CLEANUP_DEFAULTS.MAX_LIST_WORK_PER_BATCH`.
   */
  readonly maxListWorkPerBatch?: number;
  readonly highOrphanShare?: number;
  /** A younger hash (by the `timestamp` field, against the Redis server time) is not deleted. */
  readonly graceMs?: number;
  /**
   * Delete hashes without `timestamp` (on the second observation, no earlier than the grace). By
   * default — no: both a late write into a deleted job and an internal hash of a
   * BullMQ version the cleanup does not know look like this; BullMQ itself almost never
   * allows the former (late writes check `EXISTS`), the latter breaks the
   * queue. They are counted in `kept.untimestamped` in any case.
   */
  readonly deleteUntimestamped?: boolean;
  /** Delete nothing: a report of what would be deleted (`orphans`, `orphanKeys`). */
  readonly dryRun?: boolean;
  /** How many orphan keys to return in the report (`orphanKeys`). */
  readonly reportKeysLimit?: number;
  /** Log: a line per orphan (debug), the summary (log), truncations and check refusals (warn). */
  readonly logger?: CleanupLogger;
  /**
   * Clients for SCAN. The main client by default. In Redis Cluster SCAN
   * walks ONE node: a cluster client would send it to a random node and would not find
   * the queue keys on the others. Pass the masters: as a function
   * (`() => cluster.nodes('master')`) — it is called at the start of every run, and
   * after a failover the walk goes over the new masters; as a list — the nodes for the whole
   * lifetime of the cleanup. Checking and deletion go through the main client. An empty list is
   * refused (in the constructor or in the run).
   */
  readonly scanClients?:
    | readonly CleanupScanner[]
    | (() => readonly CleanupScanner[] | Promise<readonly CleanupScanner[]>);
  /**
   * Run lock key (`SET NX PX`). Otherwise several replicas with one schedule
   * start the cleanup at the same time — the same work N times and N-fold load on
   * Redis. If it is held, the run is not done (`lockedOut: true`). The TTL is `maxRunMs` plus
   * a margin; only our own lock is released. With the lock, the walk state (cursors, carried-over
   * candidates, sightings of hashes without `timestamp`) is kept in Redis at `<runLockKey>:state`
   * (or `{<runLockKey>}:state` for a key without a hash tag, so that both share a slot) for
   * `CLEANUP_DEFAULTS.RUN_STATE_TTL_MS`: whichever replica wins the next run continues the walk.
   * Keep the key outside the queue key spaces.
   */
  readonly runLockKey?: string;
  /**
   * Redis Cluster: every queue prefix must carry a hash tag `{…}` (refused in the constructor
   * otherwise). By default taken from the client (`isCluster` on an ioredis Cluster).
   */
  readonly cluster?: boolean;
  /**
   * The clock for durations, ms (the run cap, the grace of hashes without `timestamp`); a monotonic
   * one by default (`performance.now()`), so that a step of the system clock changes neither. For tests.
   */
  readonly now?: () => number;
}
