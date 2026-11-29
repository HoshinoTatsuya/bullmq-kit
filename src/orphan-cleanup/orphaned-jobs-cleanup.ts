import { randomUUID } from 'node:crypto';
import { errorText } from '../error-text';
import { clientKeyPrefix } from '../group-concurrency/client-key-prefix';
import { BULLMQ_KEYS } from './constants/bullmq-keys.constant';
import { BULLMQ_SUPPORTED_VERSIONS } from './constants/bullmq-supported-versions.constant';
import { CLEANUP_DEFAULTS } from './constants/cleanup-defaults.constant';
import {
  CLEANUP_SCRIPTS,
  DRY_RUN_ARG,
  LIST_SCAN_ARG,
  UNTIMESTAMPED_ARG,
} from './constants/cleanup-scripts.constant';
import { KEPT_BY_VERDICT } from './constants/kept-by-verdict.constant';
import { NESTED_MARKER } from './constants/nested-marker.constant';
import { CLEANUP_STOP_REASON, ORPHAN_VERDICT } from './constants/orphan-verdict.constant';
import { ScriptRunner } from './script-runner';
import type { OrphanedJobsCleanupOptions } from './types/cleanup-options.type';
import type { CleanupRedis, CleanupScanner } from './types/cleanup-redis.type';
import type { CleanupKept, CleanupReport, UnsupportedQueue } from './types/cleanup-report.type';
import type { CursorState } from './types/cursor-state.type';
import { unsupportedBullmqVersion } from './unsupported-bullmq-version';

const SCAN_CURSOR_START = '0';
/** Lock script reply "taken". */
const LOCK_TAKEN = 1;

type StopReason = (typeof CLEANUP_STOP_REASON)[keyof typeof CLEANUP_STOP_REASON];

interface RunState {
  scanned: number;
  keys: number;
  deleted: number;
  orphans: number;
  readonly orphanKeys: string[];
  readonly kept: Record<keyof CleanupKept, number>;
  readonly keptKeys: Record<keyof CleanupKept, string[]>;
  /** Hashes without `timestamp` seen in this run; the rest are forgotten. */
  readonly untimestampedSeen: Set<string>;
  truncatedBy: StopReason | null;
  readonly unsnapshotted: string[];
  readonly unsupported: UnsupportedQueue[];
}

/**
 * Yield the event loop: `setImmediate`, not `await Promise.resolve()` — the
 * latter resolves in the same microtask phase and lets neither timers nor
 * I/O through. Redis replies already sitting in the buffer resolve promises
 * without returning to the loop, and a walk over thousands of keys would hold the whole process.
 */
const yieldToEventLoop = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

/** Glob metacharacters in the prefix are literal: otherwise `queue[1]` would match `queue1`, not itself. */
const escapeGlob = (text: string): string => text.replace(/[*?[\]\\]/g, (char) => `\\${char}`);

/** Internal queue suffixes as a set for lookup; the source is the frozen `BULLMQ_KEYS.INTERNAL`. */
const INTERNAL_SUFFIXES: ReadonlySet<string> = new Set(BULLMQ_KEYS.INTERNAL);

/**
 * Cleanup of "orphaned" BullMQ job hashes: a hash that no status index
 * references (desync when the connection breaks in the middle of a transition).
 *
 * Properties:
 *  - walks several queues with a shared budget;
 *  - `waiting-children`, per-job suffixes by regex (a jobId with `:`
 *    is allowed);
 *  - there is NO safety TTL on LIVE hashes: a job that sat in the queue longer
 *    than the TTL (a nightly batch) would lose its body and reach the worker empty. Memory
 *    is bounded by removeOnComplete/removeOnFail and by this cleanup.
 *
 * Two steps. A snapshot of the indexes (without huge sorted sets) rules out live jobs
 * without a command per job: a queue may hold a million jobs, and orphans are a handful.
 * Candidates are checked and deleted by ONE script per hash: type, nested
 * queue, lock, all indexes, shape and age by `timestamp`, a deferred deduplication
 * job — and deletion in the same script. Between the check and the deletion
 * the job cannot appear in an index. A check error means "alive": it is safer not to
 * delete an orphan than to delete a live job.
 *
 * Scheduling is the caller's (`@Cron`, setInterval): the library does not depend on
 * Nest. Concurrent `run()` calls on one instance are one run (the second call
 * gets the same report); across replicas — `runLockKey`.
 */
export class OrphanedJobsCleanup {
  private readonly _max: number;
  private readonly _maxKeys: number;
  private readonly _maxRunMs: number;
  private readonly _scanCount: number;
  private readonly _batch: number;
  private readonly _page: number;
  private readonly _maxSnapshotZset: number;
  private readonly _maxListScan: number;
  private readonly _maxListWork: number;
  private readonly _highShare: number;
  private readonly _graceMs: number;
  private readonly _reportKeysLimit: number;
  private readonly _now: () => number;
  private readonly _scripts: ScriptRunner;

  /**
   * Hash without `timestamp` → when it was first seen as an orphan (only with
   * `deleteUntimestamped`). Process memory, not Redis: our own keys in the
   * queue's key space would themselves become candidates. A restart only postpones
   * the deletion.
   */
  private readonly _untimestampedSince = new Map<string, number>();

  /**
   * The SCAN position at which a run stopped on a cap, per node and queue.
   * The next run continues from it instead of from zero: otherwise every run
   * would look at the same first keys, and orphans further along the cursor would
   * never be cleaned up. The node is the client object itself: a node that dropped out of
   * `scanClients` after a failover takes its cursors with it, and one node's cursor is not
   * applied to another.
   */
  private readonly _cursors = new WeakMap<CleanupScanner, Map<string, CursorState>>();

  /**
   * Queues the node has already walked to the end in the CURRENT walk cycle. A run
   * cut off by a cap on the second node started the next one from the first node at zero
   * (its cursor was removed as finished), hit the same cap again — and never reached
   * the last nodes of the cluster. A finished node is skipped
   * until all nodes in the list complete the cycle.
   */
  private readonly _finished = new WeakMap<CleanupScanner, Set<string>>();

  /**
   * Candidates collected by a run and not checked before the time cap, per
   * queue. The SCAN cursor has already stepped past them: without carrying them over they would wait for
   * the next full walk cycle. No more than one run's candidates;
   * the next run checks them first — with the same script that checks all
   * indexes and the lock at the moment of deletion, so a job that came alive in the meantime
   * stays.
   */
  private readonly _pending = new Map<string, string[]>();

  /** Which queue the next run starts with: the one where the previous run stopped. */
  private _resumeQueue = 0;

  private readonly _maxSnapshotList: number;
  private readonly _deleteUntimestamped: boolean;
  private _inFlight: Promise<CleanupReport> | null = null;

  public constructor(
    private readonly _redis: CleanupRedis,
    private readonly _options: OrphanedJobsCleanupOptions,
  ) {
    // An empty queue list is a refusal, not "clean everything": the pattern `:*` from
    // an empty prefix would walk all of Redis.
    if (
      _options.queuePrefixes.length === 0 ||
      _options.queuePrefixes.some((prefix) => prefix.trim() === '')
    ) {
      throw new Error('OrphanedJobsCleanup: the queue prefix list is empty or contains an empty prefix');
    }
    // An ioredis client keyPrefix is not applied to keys the script builds itself
    // (de:, dn:, <P>:meta): the cleanup would read and delete the wrong keys. BullMQ itself
    // does not support keyPrefix — the key space is set by the queue prefix.
    if (clientKeyPrefix(_redis) !== '') {
      throw new Error(
        `OrphanedJobsCleanup: the client has keyPrefix "${clientKeyPrefix(_redis)}" — keys built in the script do not get it; set the queue prefix in queuePrefixes`,
      );
    }
    // Zero as a page or batch step is an endless loop, not "do not read": checked before the first run.
    this._max = positive('maxJobsPerRun', _options.maxJobsPerRun ?? CLEANUP_DEFAULTS.MAX_JOBS_PER_RUN);
    this._maxKeys = positive(
      'maxScannedKeysPerRun',
      _options.maxScannedKeysPerRun ?? CLEANUP_DEFAULTS.MAX_SCANNED_KEYS_PER_RUN,
    );
    this._maxRunMs = positive('maxRunMs', _options.maxRunMs ?? CLEANUP_DEFAULTS.MAX_RUN_MS);
    this._scanCount = positive('scanCount', _options.scanCount ?? CLEANUP_DEFAULTS.SCAN_COUNT);
    this._batch = positive('batchSize', _options.batchSize ?? CLEANUP_DEFAULTS.BATCH_SIZE);
    this._page = positive('snapshotPage', _options.snapshotPage ?? CLEANUP_DEFAULTS.SNAPSHOT_PAGE);
    this._maxSnapshotZset = nonNegative(
      'maxSnapshotZsetSize',
      _options.maxSnapshotZsetSize ?? CLEANUP_DEFAULTS.MAX_SNAPSHOT_ZSET_SIZE,
    );
    // Zero here is a refusal, not "no cap": Redis reads `LPOS … MAXLEN 0`
    // as a walk of the whole list, and the setting "0" would silently mean the opposite.
    this._maxListScan = positive('maxListScan', _options.maxListScan ?? CLEANUP_DEFAULTS.MAX_LIST_SCAN);
    this._maxListWork = positive(
      'maxListWorkPerBatch',
      _options.maxListWorkPerBatch ?? CLEANUP_DEFAULTS.MAX_LIST_WORK_PER_BATCH,
    );
    this._graceMs = nonNegative('graceMs', _options.graceMs ?? CLEANUP_DEFAULTS.GRACE_MS);
    this._reportKeysLimit = nonNegative(
      'reportKeysLimit',
      _options.reportKeysLimit ?? CLEANUP_DEFAULTS.REPORT_KEYS_LIMIT,
    );
    this._highShare = _options.highOrphanShare ?? CLEANUP_DEFAULTS.HIGH_ORPHAN_SHARE;
    this._deleteUntimestamped = _options.deleteUntimestamped === true;
    this._now = _options.now ?? Date.now;
    this._scripts = new ScriptRunner(_redis);
    // An empty node list is a refusal, like an empty queue list: a walk over "nothing"
    // would answer "no orphans", indistinguishable from correct operation.
    if (Array.isArray(_options.scanClients) && _options.scanClients.length === 0) {
      throw new Error('OrphanedJobsCleanup: scanClients is empty — nothing to walk');
    }
    if (_options.scanClients === undefined && (_redis as { isCluster?: unknown }).isCluster === true) {
      // A cluster client sends a keyless SCAN to a random node: "no orphans"
      // would mean "walked one node out of N".
      throw new Error(
        'OrphanedJobsCleanup: a Redis Cluster client without scanClients — the walk would cover one node',
      );
    }
    this._maxSnapshotList = positive(
      'maxSnapshotListSize',
      _options.maxSnapshotListSize ?? CLEANUP_DEFAULTS.MAX_SNAPSHOT_LIST_SIZE,
    );
    if (this._maxSnapshotList !== Number.POSITIVE_INFINITY && typeof _redis.llen !== 'function') {
      throw new Error(
        'OrphanedJobsCleanup: the list snapshot cap (maxSnapshotListSize, finite by default) requires llen on the client',
      );
    }
    if (_options.runLockKey !== undefined && _options.runLockKey.trim() === '') {
      throw new Error('OrphanedJobsCleanup: runLockKey is empty');
    }
    if (_options.runLockKey !== undefined && !Number.isFinite(this._maxRunMs)) {
      throw new Error(
        'OrphanedJobsCleanup: the run lock requires a finite maxRunMs — the lock duration is derived from it',
      );
    }
  }

  /** A cleanup run. A call during a run in progress on the same instance gets that run's report. */
  public run(): Promise<CleanupReport> {
    if (this._inFlight === null) {
      this._inFlight = this._run().finally(() => {
        this._inFlight = null;
      });
    }
    return this._inFlight;
  }

  /** A job hash of the queue? Internal keys, per-job tails and nested key spaces are not. */
  public static isJobKeySuffix(suffix: string): boolean {
    return (
      suffix !== '' &&
      !suffix.startsWith(BULLMQ_KEYS.EMPTY_SEGMENT_PREFIX) &&
      !INTERNAL_SUFFIXES.has(suffix) &&
      !BULLMQ_KEYS.PER_JOB_AUX_SUFFIX.test(suffix) &&
      !BULLMQ_KEYS.NESTED_INTERNAL_PREFIX.test(suffix)
    );
  }

  private async _run(): Promise<CleanupReport> {
    const startedAt = this._now();
    const categories = [...Object.values(KEPT_BY_VERDICT), 'errors' as const];
    const state: RunState = {
      scanned: 0,
      keys: 0,
      deleted: 0,
      orphans: 0,
      orphanKeys: [],
      kept: Object.fromEntries(categories.map((name) => [name, 0])) as Record<keyof CleanupKept, number>,
      keptKeys: Object.fromEntries(categories.map((name) => [name, [] as string[]])) as Record<
        keyof CleanupKept,
        string[]
      >,
      truncatedBy: null,
      unsnapshotted: [],
      unsupported: [],
      untimestampedSeen: new Set(),
    };
    const lock = await this._takeLock();
    if (lock === false) {
      this._options.logger?.log('[OrphanCleanup] the run lock is held by another run — skipping');
      return this._report(state, startedAt, true);
    }
    try {
      const scanners = await this._resolveScanners();
      const prefixes = this._options.queuePrefixes;
      const first = this._resumeQueue % prefixes.length;
      for (let step = 0; step < prefixes.length; step += 1) {
        const index = (first + step) % prefixes.length;
        const prefix = prefixes[index] as string;
        await this._cleanupQueue(prefix, scanners, state, startedAt);
        if (state.truncatedBy !== null) {
          // The next run starts with this queue and its saved cursor.
          this._resumeQueue = index;
          break;
        }
      }
      if (state.truncatedBy === null) {
        this._resumeQueue = 0;
        // A full walk: a hash without timestamp that was not seen as an orphan has disappeared or come alive —
        // its observation is forgotten, and memory does not grow.
        for (const key of this._untimestampedSince.keys()) {
          if (!state.untimestampedSeen.has(key)) {
            this._untimestampedSince.delete(key);
          }
        }
      }
    } finally {
      if (lock !== null) {
        await this._releaseLock(lock);
      }
    }
    const report = this._report(state, startedAt, false);
    this._logReport(report);
    return report;
  }

  private async _resolveScanners(): Promise<readonly CleanupScanner[]> {
    const configured = this._options.scanClients;
    if (configured === undefined) {
      return [this._redis];
    }
    const scanners = typeof configured === 'function' ? await configured() : configured;
    if (scanners.length === 0) {
      throw new Error('OrphanedJobsCleanup: scanClients returned an empty list — nothing to walk');
    }
    return scanners;
  }

  private _finishedOf(scanner: CleanupScanner): Set<string> {
    let finished = this._finished.get(scanner);
    if (finished === undefined) {
      finished = new Set();
      this._finished.set(scanner, finished);
    }
    return finished;
  }

  private _cursorsOf(scanner: CleanupScanner): Map<string, CursorState> {
    let cursors = this._cursors.get(scanner);
    if (cursors === undefined) {
      cursors = new Map();
      this._cursors.set(scanner, cursors);
    }
    return cursors;
  }

  private async _cleanupQueue(
    prefix: string,
    scanners: readonly CleanupScanner[],
    state: RunState,
    startedAt: number,
  ): Promise<void> {
    // The BullMQ version comes before everything else: the cleanup does not touch an unfamiliar key layout
    // at all (neither snapshot nor SCAN). No version is a refusal too.
    let raw: unknown;
    try {
      raw = await this._scripts.eval(
        CLEANUP_SCRIPTS.readQueueVersion,
        1,
        `${prefix}:${BULLMQ_SUPPORTED_VERSIONS.META_SUFFIX}`,
        BULLMQ_SUPPORTED_VERSIONS.META_FIELD,
      );
    } catch (error) {
      // `meta` is not a hash (WRONGTYPE) or Redis refused: this queue is not cleaned,
      // the others are. An exception would fail the whole run, and the queues after
      // this one would never be cleaned.
      state.unsupported.push({
        prefix,
        version: null,
        reason: `queue meta is unreadable: ${errorText(error)}`,
      });
      return;
    }
    const reason = unsupportedBullmqVersion(raw);
    if (reason !== null) {
      state.unsupported.push({ prefix, version: typeof raw === 'string' ? raw : null, reason });
      return;
    }
    // The index snapshot comes BEFORE the hash walk: a hash and its index entry are created
    // atomically by one BullMQ Lua script, so a job whose hash SCAN found
    // was already in some index at the moment of the snapshot.
    let snapshot: Awaited<ReturnType<OrphanedJobsCleanup['_snapshot']>>;
    try {
      snapshot = await this._snapshot(prefix, state, startedAt);
    } catch (error) {
      // An index of the wrong type (WRONGTYPE) or a Redis refusal: without a snapshot candidates
      // cannot be told from live jobs — the queue is not cleaned, the others are.
      state.unsupported.push({
        prefix,
        version: typeof raw === 'string' ? raw : null,
        reason: `queue indexes are unreadable: ${errorText(error)}`,
      });
      return;
    }
    if (snapshot === null) {
      // The snapshot was not collected (time ran out, a list is above the cap): without it
      // candidates cannot be told from live jobs — the queue is not touched in this run.
      return;
    }
    // SCAN may return a key again (cluster nodes do not share keys), but a duplicate from
    // one node would be counted twice and checked twice.
    const seen = new Set<string>();
    const candidates: string[] = [];
    for (const jobId of this._pending.get(prefix) ?? []) {
      seen.add(jobId);
      if (!snapshot.ids.has(jobId)) {
        candidates.push(jobId);
      }
    }
    this._pending.delete(prefix);
    // Prefixes of possible nested queues: keys `<prefix>:<P>:meta` and `<prefix>:<P>:id`.
    const nestedSuspects = new Set<string>();
    const pattern = `${escapeGlob(prefix)}:*`;
    if (scanners.every((scanner) => this._finished.get(scanner)?.has(prefix) === true)) {
      // All nodes in the list finished the cycle — the next one starts from zero on each.
      for (const scanner of scanners) {
        this._finished.get(scanner)?.delete(prefix);
      }
    }
    scanning: for (const scanner of scanners) {
      const finished = this._finishedOf(scanner);
      if (finished.has(prefix)) {
        continue;
      }
      const cursors = this._cursorsOf(scanner);
      const saved = cursors.get(prefix);
      let cursor = saved?.cursor ?? SCAN_CURSOR_START;
      // Keys of the page where the previous run stopped that were already looked at.
      let done: ReadonlySet<string> = new Set(saved?.done ?? []);
      do {
        if (this._timeIsUp(startedAt)) {
          state.truncatedBy = CLEANUP_STOP_REASON.time;
          cursors.set(prefix, { cursor, done: [...done] });
          break scanning;
        }
        const current = cursor;
        const [next, keys] = await scanner.scan(cursor, 'MATCH', pattern, 'COUNT', this._scanCount);
        cursor = next;
        const handled: string[] = [];
        for (const key of keys) {
          if (done.has(key)) {
            handled.push(key);
            continue;
          }
          if (state.scanned >= this._max || state.keys >= this._maxKeys) {
            state.truncatedBy =
              state.scanned >= this._max ? CLEANUP_STOP_REASON.jobs : CLEANUP_STOP_REASON.keys;
            // From this page, without its already-seen keys: what was seen is not repeated, what was not is not lost.
            cursors.set(prefix, { cursor: current, done: handled });
            break scanning;
          }
          handled.push(key);
          state.keys++;
          const jobId = key.slice(prefix.length + 1);
          const marker = NESTED_MARKER.exec(jobId);
          if (marker !== null) {
            nestedSuspects.add(`${prefix}:${marker[1]}`);
          }
          if (!OrphanedJobsCleanup.isJobKeySuffix(jobId) || seen.has(jobId)) {
            continue;
          }
          seen.add(jobId);
          state.scanned++;
          if (!snapshot.ids.has(jobId)) {
            candidates.push(jobId);
          }
        }
        done = new Set();
        await yieldToEventLoop();
      } while (cursor !== SCAN_CURSOR_START);
      // The node is walked to the end: it is not walked again in this cycle, in the next one it starts from zero.
      cursors.delete(prefix);
      finished.add(prefix);
    }
    const nested = await this._nestedQueues(nestedSuspects);
    if (nested.length > 0) {
      // Jobs of a nested queue cannot be told from orphans by this queue's indexes: until
      // it is moved out of the key space, this queue is not cleaned at all.
      state.unsupported.push({
        prefix,
        version: raw as string,
        reason: `the queue key space contains other BullMQ queues (nested prefix): ${nested.join(', ')}`,
      });
      return;
    }
    await this._verifyAndDelete(prefix, candidates, snapshot.listLength, state, startedAt);
  }

  /** Which of the suspected prefixes are BullMQ queues (markers — `BULLMQ_KEYS.NESTED_QUEUE_*`). */
  private async _nestedQueues(suspects: ReadonlySet<string>): Promise<string[]> {
    const found: string[] = [];
    for (const suspect of suspects) {
      const reply = await this._scripts.eval(
        CLEANUP_SCRIPTS.nestedQueue,
        1,
        `${suspect}:${BULLMQ_KEYS.NESTED_QUEUE_META_SUFFIX}`,
        suspect,
      );
      if (Number(reply) === 1) {
        found.push(suspect);
      }
    }
    return found.sort();
  }

  /**
   * jobIds from the queue indexes: page by page, each index is read once.
   * A sorted set larger than `maxSnapshotZsetSize` is not read — its jobs become
   * candidates and are checked by ZSCORE in the delete script. `listLength` is how many
   * ids were read from lists: the delete batch is derived from it.
   */
  private async _snapshot(
    prefix: string,
    state: RunState,
    startedAt: number,
  ): Promise<{ ids: Set<string>; listLength: number } | null> {
    const ids = new Set<string>();
    let timedOut = false;
    let read = 0;
    const readAll = async (
      key: string,
      range: (key: string, start: number, stop: number) => Promise<string[]>,
    ) => {
      for (let start = 0; ; start += this._page) {
        if (this._timeIsUp(startedAt)) {
          // The duration cap applies to the snapshot as well: a huge index would otherwise
          // be read for longer than the run lock, and a parallel run would start.
          timedOut = true;
          return;
        }
        const page = await range(key, start, start + this._page - 1);
        read += page.length;
        for (const id of page) {
          ids.add(id);
        }
        if (page.length < this._page) {
          return;
        }
        await yieldToEventLoop();
      }
    };
    for (const status of BULLMQ_KEYS.LIST_STATUSES) {
      const key = `${prefix}:${status}`;
      if (
        this._maxSnapshotList !== Number.POSITIVE_INFINITY &&
        ((await this._redis.llen?.(key)) ?? 0) > this._maxSnapshotList
      ) {
        state.unsnapshotted.push(key);
        return null;
      }
      await readAll(key, (indexKey, start, stop) => this._redis.lrange(indexKey, start, stop));
      if (timedOut) {
        state.truncatedBy = CLEANUP_STOP_REASON.time;
        return null;
      }
    }
    const listLength = read;
    for (const status of BULLMQ_KEYS.ZSET_STATUSES) {
      const key = `${prefix}:${status}`;
      if ((await this._redis.zcard(key)) > this._maxSnapshotZset) {
        state.unsnapshotted.push(key);
        continue;
      }
      await readAll(key, (indexKey, start, stop) => this._redis.zrange(indexKey, start, String(stop)));
      if (timedOut) {
        state.truncatedBy = CLEANUP_STOP_REASON.time;
        return null;
      }
    }
    return { ids, listLength };
  }

  /**
   * Checking and deleting candidates: one script per hash, the batch's scripts in one
   * pipeline by SHA. A batch is no larger than `batchSize` and such that "candidates ×
   * list length" does not exceed `maxListWorkPerBatch`: Redis executes a pipeline
   * sequentially, and orphans with a long `wait` would otherwise hold it for seconds.
   */
  private async _verifyAndDelete(
    prefix: string,
    jobIds: readonly string[],
    listLength: number,
    state: RunState,
    startedAt: number,
  ): Promise<void> {
    // Lists go last: LPOS of a missing id walks the whole list, and a
    // job found by ZSCORE/SISMEMBER never reaches the lists.
    const indexKeys = [
      ...BULLMQ_KEYS.ZSET_STATUSES,
      ...BULLMQ_KEYS.SET_STATUSES,
      ...BULLMQ_KEYS.LIST_STATUSES,
    ].map((status) => `${prefix}:${status}`);
    const dryRun = this._options.dryRun === true;
    const listScan =
      this._maxListScan === Number.POSITIVE_INFINITY ? LIST_SCAN_ARG.unbounded : this._maxListScan;
    const perCandidate = Math.max(
      1,
      Math.min(listLength, this._maxListScan * BULLMQ_KEYS.LIST_STATUSES.length),
    );
    const batchSize = Math.max(1, Math.min(this._batch, Math.floor(this._maxListWork / perCandidate)));
    for (let start = 0; start < jobIds.length; start += batchSize) {
      if (this._timeIsUp(startedAt)) {
        state.truncatedBy = CLEANUP_STOP_REASON.time;
        // The cursor has already stepped past them — the next run checks them.
        this._pending.set(prefix, jobIds.slice(start));
        return;
      }
      const batch = jobIds.slice(start, start + batchSize);
      const now = this._now();
      const calls = batch.map((jobId): readonly [number, ...(string | number)[]] => {
        const jobKey = `${prefix}:${jobId}`;
        const since = this._untimestampedSince.get(jobKey);
        const confirmed =
          this._deleteUntimestamped && since !== undefined && now - since >= this._graceMs && now > since;
        const auxKeys = BULLMQ_KEYS.AUX_SUFFIXES_DELETED_WITH_JOB.map((suffix) => `${jobKey}:${suffix}`);
        return [
          1 + indexKeys.length + auxKeys.length,
          jobKey,
          ...indexKeys,
          ...auxKeys,
          jobId,
          indexKeys.length,
          this._graceMs,
          dryRun ? DRY_RUN_ARG.on : DRY_RUN_ARG.off,
          `${prefix}:`,
          listScan,
          confirmed ? UNTIMESTAMPED_ARG.confirmed : UNTIMESTAMPED_ARG.firstSight,
        ];
      });
      const replies = await this._scripts.pipeline(CLEANUP_SCRIPTS.checkAndDelete, calls);
      for (const [index, jobId] of batch.entries()) {
        const reply = replies[index] as [Error | null, unknown];
        if (reply[0] !== null) {
          // A command error means "could not check": not deleted and not "alive".
          this._keep(state, 'errors', `${prefix}:${jobId}`);
          continue;
        }
        this._account(state, `${prefix}:${jobId}`, Number(reply[1]), now);
      }
      await yieldToEventLoop();
    }
  }

  private _account(state: RunState, key: string, verdict: number, now: number): void {
    if (verdict === ORPHAN_VERDICT.untimestamped) {
      state.untimestampedSeen.add(key);
      if (
        this._deleteUntimestamped &&
        !this._untimestampedSince.has(key) &&
        this._untimestampedSince.size < CLEANUP_DEFAULTS.MAX_UNTIMESTAMPED_TRACKED
      ) {
        this._untimestampedSince.set(key, now);
      }
      this._keep(state, 'untimestamped', key);
      return;
    }
    // Any other reply means the hash is no longer an "orphan without timestamp" (deleted, came alive,
    // disappeared): the earlier observation must not allow deleting its successor.
    this._untimestampedSince.delete(key);
    if (verdict === ORPHAN_VERDICT.deleted || verdict === ORPHAN_VERDICT.wouldDelete) {
      state.orphans++;
      if (verdict === ORPHAN_VERDICT.deleted) {
        state.deleted++;
      }
      if (state.orphanKeys.length < this._reportKeysLimit) {
        state.orphanKeys.push(key);
      }
      this._options.logger?.debug?.(
        `[OrphanCleanup] ${verdict === ORPHAN_VERDICT.deleted ? 'deleted' : 'dryRun: would delete'} ${key}`,
      );
      return;
    }
    // An unfamiliar reply means "could not determine", that is, not deleted and not "alive".
    this._keep(state, KEPT_BY_VERDICT[verdict] ?? 'errors', key);
  }

  private _keep(state: RunState, category: keyof CleanupKept, key: string): void {
    state.kept[category]++;
    const sample = state.keptKeys[category];
    if (sample.length < this._reportKeysLimit) {
      sample.push(key);
    }
  }

  /** `null` — no lock configured, `false` — held by another run, a string — the token of our own lock. */
  private async _takeLock(): Promise<string | null | false> {
    const key = this._options.runLockKey;
    if (key === undefined) {
      return null;
    }
    const token = randomUUID();
    const reply = await this._scripts.eval(
      CLEANUP_SCRIPTS.acquireRunLock,
      1,
      key,
      token,
      this._maxRunMs + CLEANUP_DEFAULTS.RUN_LOCK_MARGIN_MS,
    );
    return Number(reply) === LOCK_TAKEN ? token : false;
  }

  private async _releaseLock(token: string): Promise<void> {
    try {
      await this._scripts.eval(CLEANUP_SCRIPTS.releaseRunLock, 1, this._options.runLockKey as string, token);
    } catch (error) {
      // A lock that was not released expires by its TTL; a release failure must not hide the run report.
      this._options.logger?.warn(
        `[OrphanCleanup] the run lock was not released (it will expire): ${errorText(error)}`,
      );
    }
  }

  private _timeIsUp(startedAt: number): boolean {
    return this._now() - startedAt >= this._maxRunMs;
  }

  private _report(state: RunState, startedAt: number, lockedOut: boolean): CleanupReport {
    return {
      scanned: state.scanned,
      scannedKeys: state.keys,
      deleted: state.deleted,
      durationMs: this._now() - startedAt,
      highOrphanShare: state.scanned > 0 && state.orphans / state.scanned > this._highShare,
      orphans: state.orphans,
      orphanKeys: state.orphanKeys,
      keptKeys: state.keptKeys,
      dryRun: this._options.dryRun === true,
      kept: { ...state.kept },
      truncatedBy: state.truncatedBy,
      unsnapshottedIndexes: state.unsnapshotted,
      unsupportedQueues: state.unsupported,
      lockedOut,
    };
  }

  private _logReport(report: CleanupReport): void {
    const logger = this._options.logger;
    if (logger === undefined) {
      return;
    }
    const { kept } = report;
    logger.log(
      `[OrphanCleanup] scanned=${report.scanned} orphans=${report.orphans} deleted=${report.deleted}` +
        ` dryRun=${report.dryRun} kept(alive=${kept.alive} locked=${kept.locked} young=${kept.young}` +
        ` notHash=${kept.notHash} untimestamped=${kept.untimestamped} notJob=${kept.notJob} nested=${kept.nested})` +
        ` ms=${report.durationMs}`,
    );
    if (report.truncatedBy !== null) {
      logger.warn(
        `[OrphanCleanup] the walk was cut off by the cap "${report.truncatedBy}": not everything was looked at`,
      );
    }
    if (kept.errors + kept.unverifiable + kept.unknownAge > 0) {
      logger.warn(
        `[OrphanCleanup] not checked and kept: errors=${kept.errors} unverifiable=${kept.unverifiable}` +
          ` unknownAge=${kept.unknownAge}`,
      );
    }
    for (const queue of report.unsupportedQueues) {
      logger.warn(`[OrphanCleanup] queue ${queue.prefix} was not cleaned: ${queue.reason}`);
    }
    if (report.unsnapshottedIndexes.length > 0) {
      logger.warn(
        `[OrphanCleanup] indexes above the snapshot cap: ${report.unsnapshottedIndexes.join(', ')}` +
          ' (sorted set — jobs checked one by one, list — the queue was not cleaned)',
      );
    }
  }
}

function positive(name: string, value: number): number {
  if (!(value === Number.POSITIVE_INFINITY || (Number.isInteger(value) && value > 0))) {
    throw new Error(
      `OrphanedJobsCleanup: ${name} must be an integer greater than zero or Infinity, got ${value}`,
    );
  }
  return value;
}

function nonNegative(name: string, value: number): number {
  if (!(value === Number.POSITIVE_INFINITY || (Number.isInteger(value) && value >= 0))) {
    throw new Error(`OrphanedJobsCleanup: ${name} must be an integer ≥ 0 or Infinity, got ${value}`);
  }
  return value;
}
