import { deepFreeze } from '../../deep-freeze';

/** Cleanup defaults, verified in production. */
export const CLEANUP_DEFAULTS = {
  /** Cap on checked hashes per run: protection against a long scan of a bloated Redis. */
  MAX_JOBS_PER_RUN: 5_000,
  SCAN_COUNT: 500,
  /** Check batch: Redis is single-threaded, a batch lets it "breathe" between exec calls. */
  BATCH_SIZE: 100,
  /** Page of the list and index snapshot. */
  SNAPSHOT_PAGE: 10_000,
  /** Share of deleted among checked above which the cause of the desync is worth looking for. */
  HIGH_ORPHAN_SHARE: 0.1,
  /**
   * Cap on keys returned by SCAN per run (job hashes AND their tails
   * `:logs`, `:lock`...). The hash cap does not bound a walk where tails outnumber
   * jobs many times over.
   */
  MAX_SCANNED_KEYS_PER_RUN: 200_000,
  /**
   * Cap on run duration. SCAN with MATCH over a Redis with tens of millions of
   * keys walks ALL keys and returns few matches: the hash cap is never
   * reached, and the run lasts minutes. Checked between batches.
   */
  MAX_RUN_MS: 60_000,
  /**
   * Cap on hashes without `timestamp` waiting for a repeated observation (process
   * memory). Above the cap new ones are not remembered — their deletion is postponed,
   * that is, an error on the safe side.
   */
  MAX_UNTIMESTAMPED_TRACKED: 100_000,
  /**
   * Cap on the size of a sorted set that is read into the snapshot whole. A larger
   * index (`completed` without removeOnComplete — millions of ids) is not loaded into memory:
   * its jobs are checked one by one by ZSCORE in the delete script (O(1) per id).
   * Lists (wait/active/paused) are always read: the per-job check of a list is
   * LPOS, O(N) per id, and without a snapshot every job of a huge list would become a
   * candidate at the price of O(N) — O(N) memory is cheaper than O(N²) CPU of a single-threaded Redis.
   * Jobs of a huge sorted set do not pay for LPOS: in the script sorted sets
   * are checked before lists.
   */
  MAX_SNAPSHOT_ZSET_SIZE: 100_000,
  /**
   * Cap on the elements of an index list (wait/active/paused) that LPOS
   * looks through per candidate (finite since 0.9.0; Infinity before).
   * An orphan in a queue with a list longer than the cap stays (`kept.unverifiable`)
   * until the list shrinks.
   *
   * A million comes from the `bench/orphan-cleanup.cjs` measurement (Redis 7.4, the limits section of README.ru.md):
   * the delete pipeline is bounded by `MAX_LIST_WORK_PER_BATCH` anyway, and with `wait` up to
   * a million the neighbour PING p99 is the same with and without the cap (8–14 ms in three repeats), and all
   * orphans are deleted. Only ONE script is not split by anything: on a `wait` of 3 M (snapshot
   * allowed explicitly) without the cap PING p50/p99/max is 27.6/31.2/51.4 ms, with a cap of
   * a million — 7.7/9.5/16.0 ms. A lower cap (100 k) brought p99 with a `wait` of
   * a million down only to ~5 ms, but left ALL orphans of a queue with a backlog
   * above 100 k uncleaned — the price is not worth the gain.
   */
  MAX_LIST_SCAN: 1_000_000,
  /**
   * Grace by the hash `timestamp` field: a younger hash is NOT deleted under any
   * conditions. Covers producers that create the hash and the index not in one
   * script (non-BullMQ implementations, manual inserts).
   */
  GRACE_MS: 60_000,
  /**
   * Cap on the length of a status list (wait/active/paused) that is read into the
   * snapshot. If longer, the queue is not cleaned in this run
   * (`unsnapshottedIndexes`). A million ids is tens of MB of process memory; without
   * the cap a nightly batch of ten million jobs would take hundreds.
   */
  MAX_SNAPSHOT_LIST_SIZE: 1_000_000,
  /**
   * Cap on LPOS passes per delete pipeline: the candidate batch
   * shrinks so that "candidates × list length" does not exceed it.
   * Redis executes a pipeline sequentially without attending to other clients: 100
   * candidates with a `wait` of a million take 1.5 s during which Redis answers nobody
   * (LPOS measurement: 15 ms per million elements). A million is ~15 ms per pipeline.
   */
  MAX_LIST_WORK_PER_BATCH: 1_000_000,
  /** How many orphan keys are returned in the report (a sample, not the whole list). */
  REPORT_KEYS_LIMIT: 100,
  /** Run lock TTL margin above `maxRunMs`: the last batch finishes after the time check. */
  RUN_LOCK_MARGIN_MS: 30_000,
  /**
   * With `runLockKey` the walk state (SCAN cursors per node and queue, finished nodes, carried-over
   * candidates, the queue to resume with, hashes without `timestamp` waiting for their second
   * sighting) is kept in Redis next to the lock, so that the replica that wins the next run (or a
   * restarted process) continues the walk instead of starting at zero. It expires this long after
   * the last run: a cleanup scheduled less often than weekly starts its walk over each time.
   */
  RUN_STATE_TTL_MS: 604_800_000,
  /** Cap on the carried-over candidates kept in the shared run state (the rest are found by the next cycle). */
  MAX_SHARED_PENDING: 10_000,
  /** Cap on hashes without `timestamp` tracked in the shared run state (above it their deletion is postponed). */
  MAX_SHARED_UNTIMESTAMPED: 10_000,
  /**
   * Candidates checked against the sorted sets outside the snapshot in one script before the
   * check-and-delete batches: a job found there is alive, and it does not shrink the batches that
   * the list walk sizes.
   */
  ZSET_PREFILTER_BATCH: 500,
} as const;

deepFreeze(CLEANUP_DEFAULTS);
