import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { errorText } from '../error-text';
import { clientKeyPrefix } from '../group-concurrency/client-key-prefix';
import { redisHashTag } from '../group-concurrency/redis-hash-tag';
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
  droppedNext: number;
  readonly droppedNextKeys: string[];
}

/** Process-wide: an unsupported BullMQ version is announced once per queue and version. */
const ANNOUNCED_UNSUPPORTED = new Set<string>();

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
 * gets the same report); across replicas — `runLockKey`. With `runLockKey` the walk state is
 * kept in Redis next to the lock (`CLEANUP_DEFAULTS.RUN_STATE_TTL_MS`): the replica that wins
 * the next run continues where the last one stopped.
 *
 * Durations (the run cap, the grace of hashes without `timestamp`) are measured with a
 * monotonic clock: a step of the system clock neither deletes early nor holds a run past its
 * lock. Observations shared through Redis are in Redis server time.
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
  /** `<runLockKey>:state` in the lock's hash slot; `undefined` — no lock, the state is process memory. */
  private readonly _stateKey: string | undefined;
  /**
   * Added to `_now()` for observations kept across runs: 0 in process memory; with the shared
   * state, Redis server time minus `_now()` at the moment the state was loaded.
   */
  private _clockOffset = 0;

  /**
   * Hash without `timestamp` → when it was first seen as an orphan (only with
   * `deleteUntimestamped`), by `_now() + _clockOffset`. Process memory, or with `runLockKey`
   * the shared run state (outside the queue key space). Without the lock a restart postpones
   * the deletion.
   */
  private _untimestampedSince = new Map<string, number>();

  /**
   * The SCAN position at which a run stopped on a cap, per node and queue.
   * The next run continues from it instead of from zero: otherwise every run
   * would look at the same first keys, and orphans further along the cursor would
   * never be cleaned up. The node is its `host:port` (or its place in the list for a client
   * without them): the id survives a restart and is the same for every replica. A node that
   * dropped out of `scanClients` after a failover loses its cursors at the end of the run.
   */
  private _cursors = new Map<string, Map<string, CursorState>>();

  /**
   * Queues the node has already walked to the end in the CURRENT walk cycle. A run
   * cut off by a cap on the second node started the next one from the first node at zero
   * (its cursor was removed as finished), hit the same cap again — and never reached
   * the last nodes of the cluster. A finished node is skipped
   * until all nodes in the list complete the cycle.
   */
  private _finished = new Map<string, Set<string>>();

  /**
   * Candidates collected by a run and not checked before the time cap, per
   * queue. The SCAN cursor has already stepped past them: without carrying them over they would wait for
   * the next full walk cycle. No more than one run's candidates;
   * the next run checks them first — with the same script that checks all
   * indexes and the lock at the moment of deletion, so a job that came alive in the meantime
   * stays.
   */
  private _pending = new Map<string, string[]>();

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
    this._now = _options.now ?? (() => performance.now());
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
    const cluster = _options.cluster ?? (_redis as { isCluster?: unknown }).isCluster === true;
    const untagged = _options.queuePrefixes.filter((prefix) => redisHashTag(prefix) === null);
    if (cluster && untagged.length > 0) {
      // The check script reads a queue's indexes, meta and deduplication keys together: without a
      // tag they are in different slots, and every queue would be "unsupported" or CROSSSLOT.
      throw new Error(
        `OrphanedJobsCleanup: in Redis Cluster a queue prefix needs a hash tag {…} (BullMQ's own scripts need it too): ${untagged.join(', ')}`,
      );
    }
    const lockKey = _options.runLockKey;
    if (lockKey !== undefined) {
      if (redisHashTag(lockKey) === null && /[{}]/.test(lockKey)) {
        throw new Error(
          `OrphanedJobsCleanup: runLockKey "${lockKey}" has braces but no hash tag: give it one ({…}), its run state must share its slot`,
        );
      }
      this._stateKey = redisHashTag(lockKey) === null ? `{${lockKey}}:state` : `${lockKey}:state`;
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
      droppedNext: 0,
      droppedNextKeys: [],
    };
    const lock = await this._takeLock();
    if (lock === false) {
      this._options.logger?.log('[OrphanCleanup] the run lock is held by another run — skipping');
      return this._report(state, startedAt, true);
    }
    try {
      if (lock !== null) {
        await this._loadState();
      }
      const scanners = await this._resolveScanners();
      const nodes = scanners.map((scanner, index) => nodeId(scanner, index));
      const prefixes = this._options.queuePrefixes;
      const first = this._resumeQueue % prefixes.length;
      for (let step = 0; step < prefixes.length; step += 1) {
        const index = (first + step) % prefixes.length;
        const prefix = prefixes[index] as string;
        await this._cleanupQueue(prefix, scanners, nodes, state, startedAt);
        if (state.truncatedBy !== null) {
          // The next run starts with this queue and its saved cursor.
          this._resumeQueue = index;
          break;
        }
      }
      if (state.truncatedBy === null) {
        this._resumeQueue = 0;
        // A full walk: a hash without timestamp of THESE queues that was not seen as an orphan has disappeared
        // or come alive — its observation is forgotten, and memory does not grow. The shared state of a
        // `runLockKey` may also hold observations of other queues (a cleanup configured with other prefixes
        // under the same lock): this walk did not look at those, and forgetting them would reset their first
        // sighting on every run of this cleanup, so that the other never deleted them.
        const own = prefixes.map((prefix) => `${prefix}:`);
        for (const key of this._untimestampedSince.keys()) {
          if (!state.untimestampedSeen.has(key) && own.some((start) => key.startsWith(start))) {
            this._untimestampedSince.delete(key);
          }
        }
      }
      // A node that left the list (failover) takes its cursors with it.
      for (const node of [...this._cursors.keys(), ...this._finished.keys()]) {
        if (!nodes.includes(node)) {
          this._cursors.delete(node);
          this._finished.delete(node);
        }
      }
      if (lock !== null) {
        await this._saveState(lock);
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

  private _finishedOf(node: string): Set<string> {
    let finished = this._finished.get(node);
    if (finished === undefined) {
      finished = new Set();
      this._finished.set(node, finished);
    }
    return finished;
  }

  private _cursorsOf(node: string): Map<string, CursorState> {
    let cursors = this._cursors.get(node);
    if (cursors === undefined) {
      cursors = new Map();
      this._cursors.set(node, cursors);
    }
    return cursors;
  }

  /** The time observations kept across runs are compared in (see `_clockOffset`). */
  private _observedAt(): number {
    return this._now() + this._clockOffset;
  }

  /**
   * Replaces the walk state with the one in Redis (another replica may have advanced it). A failure is
   * not the run's failure: the walk goes on from this process's own state, which only repeats keys.
   */
  private async _loadState(): Promise<void> {
    let reply: unknown;
    try {
      reply = await this._scripts.eval(CLEANUP_SCRIPTS.loadRunState, 1, this._stateKey as string);
    } catch (error) {
      this._options.logger?.warn(
        `[OrphanCleanup] the shared run state was not read (continuing from this process): ${errorText(error)}`,
      );
      return;
    }
    const values = Array.isArray(reply) ? reply.map(String) : [];
    const serverMs = Number(values[0]) * 1_000 + Math.floor(Number(values[1]) / 1_000);
    this._clockOffset = Number.isFinite(serverMs) ? serverMs - this._now() : 0;
    const cursors = new Map<string, Map<string, CursorState>>();
    const finished = new Map<string, Set<string>>();
    const pending = new Map<string, string[]>();
    const untimestamped = new Map<string, number>();
    let resume = 0;
    for (let index = 2; index + 1 < values.length; index += 2) {
      let field: unknown;
      let value: unknown;
      try {
        field = JSON.parse(values[index] as string);
        value = JSON.parse(values[index + 1] as string);
      } catch {
        continue;
      }
      if (!Array.isArray(field) || !field.every((part) => typeof part === 'string')) {
        continue;
      }
      const [kind, first, second] = field as string[];
      if (kind === 'c' && first !== undefined && second !== undefined && isCursorState(value)) {
        const node = cursors.get(first) ?? new Map<string, CursorState>();
        node.set(second, value);
        cursors.set(first, node);
      } else if (kind === 'f' && first !== undefined && second !== undefined) {
        const node = finished.get(first) ?? new Set<string>();
        node.add(second);
        finished.set(first, node);
      } else if (kind === 'p' && first !== undefined && Array.isArray(value)) {
        pending.set(first, value.map(String));
      } else if (kind === 'u' && first !== undefined && typeof value === 'number') {
        untimestamped.set(first, value);
      } else if (kind === 'r' && typeof value === 'string') {
        resume = Math.max(0, this._options.queuePrefixes.indexOf(value));
      }
    }
    this._cursors = cursors;
    this._finished = finished;
    this._pending = pending;
    this._untimestampedSince = untimestamped;
    this._resumeQueue = resume;
  }

  /** Writes the walk state next to the lock while it is still ours. A failure is a warning. */
  private async _saveState(token: string): Promise<void> {
    const pairs: string[] = [];
    const put = (field: readonly string[], value: unknown) => {
      pairs.push(JSON.stringify(field), JSON.stringify(value));
    };
    put(['r'], this._options.queuePrefixes[this._resumeQueue % this._options.queuePrefixes.length]);
    for (const [node, byQueue] of this._cursors) {
      for (const [prefix, cursor] of byQueue) {
        put(['c', node, prefix], cursor);
      }
    }
    for (const [node, prefixes] of this._finished) {
      for (const prefix of prefixes) {
        put(['f', node, prefix], 1);
      }
    }
    let pendingLeft: number = CLEANUP_DEFAULTS.MAX_SHARED_PENDING;
    // This cleanup's own queues first: carried-over candidates of other queues (another configuration under
    // the same lock, or a queue no longer configured anywhere) must not take the whole cap.
    const configured = new Set(this._options.queuePrefixes);
    const pending = [...this._pending].sort(
      ([a], [b]) => Number(configured.has(b)) - Number(configured.has(a)),
    );
    for (const [prefix, ids] of pending) {
      const kept = ids.slice(0, pendingLeft);
      pendingLeft -= kept.length;
      if (kept.length > 0) {
        put(['p', prefix], kept);
      }
    }
    for (const [key, since] of [...this._untimestampedSince].slice(
      0,
      CLEANUP_DEFAULTS.MAX_SHARED_UNTIMESTAMPED,
    )) {
      put(['u', key], since);
    }
    try {
      await this._scripts.eval(
        CLEANUP_SCRIPTS.saveRunState,
        2,
        this._options.runLockKey as string,
        this._stateKey as string,
        token,
        CLEANUP_DEFAULTS.RUN_STATE_TTL_MS,
        ...pairs,
      );
    } catch (error) {
      this._options.logger?.warn(
        `[OrphanCleanup] the shared run state was not written (the next run repeats part of the walk): ${errorText(error)}`,
      );
    }
  }

  private async _cleanupQueue(
    prefix: string,
    scanners: readonly CleanupScanner[],
    nodes: readonly string[],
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
      const reason = `queue meta is unreadable: ${errorText(error)}`;
      state.unsupported.push({ prefix, version: null, reason });
      this._announceUnsupported(prefix, 'meta unreadable', reason);
      return;
    }
    const reason = unsupportedBullmqVersion(raw);
    if (reason !== null) {
      const version = typeof raw === 'string' ? raw : null;
      state.unsupported.push({ prefix, version, reason });
      this._announceUnsupported(prefix, version, reason);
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
    if (nodes.every((node) => this._finished.get(node)?.has(prefix) === true)) {
      // All nodes in the list finished the cycle — the next one starts from zero on each.
      for (const node of nodes) {
        this._finished.get(node)?.delete(prefix);
      }
    }
    scanning: for (const [position, scanner] of scanners.entries()) {
      const node = nodes[position] as string;
      const finished = this._finishedOf(node);
      if (finished.has(prefix)) {
        continue;
      }
      const cursors = this._cursorsOf(node);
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
      const reason = `the queue key space contains other BullMQ queues (nested prefix): ${nested.join(', ')}`;
      state.unsupported.push({ prefix, version: raw as string, reason });
      this._announceUnsupported(prefix, 'nested', reason);
      return;
    }
    const unsnapshottedSets = state.unsnapshotted.filter((key) =>
      BULLMQ_KEYS.ZSET_STATUSES.some((status) => key === `${prefix}:${status}`),
    );
    const remaining = await this._dropAliveInSortedSets(prefix, candidates, unsnapshottedSets, state);
    await this._verifyAndDelete(prefix, remaining, snapshot.listLength, state, startedAt);
  }

  /**
   * Candidates that are in a sorted set outside the snapshot (a huge `completed`) are alive: found in
   * one script per `ZSET_PREFILTER_BATCH` ids, they never reach the check-and-delete batches, whose
   * size is cut for a walk of the lists such a job never needs. Without the pre-pass thousands of
   * live `completed` jobs went one script per pipeline: a round trip each.
   */
  private async _dropAliveInSortedSets(
    prefix: string,
    candidates: readonly string[],
    sortedSets: readonly string[],
    state: RunState,
  ): Promise<readonly string[]> {
    if (sortedSets.length === 0 || candidates.length === 0) {
      return candidates;
    }
    const remaining: string[] = [];
    for (let start = 0; start < candidates.length; start += CLEANUP_DEFAULTS.ZSET_PREFILTER_BATCH) {
      const batch = candidates.slice(start, start + CLEANUP_DEFAULTS.ZSET_PREFILTER_BATCH);
      let flags: unknown;
      try {
        flags = await this._scripts.eval(
          CLEANUP_SCRIPTS.inSortedSets,
          sortedSets.length,
          ...sortedSets,
          ...batch,
        );
      } catch {
        // Not "alive" and not "gone": the check-and-delete script looks at them one by one.
        remaining.push(...batch);
        continue;
      }
      for (const [index, jobId] of batch.entries()) {
        if (Array.isArray(flags) && Number(flags[index]) === 1) {
          this._untimestampedSince.delete(`${prefix}:${jobId}`);
          this._keep(state, 'alive', `${prefix}:${jobId}`);
        } else {
          remaining.push(jobId);
        }
      }
      await yieldToEventLoop();
    }
    return remaining;
  }

  /**
   * A queue left out of the cleanup (an unsupported BullMQ version, unreadable meta, a nested queue)
   * stays out until something changes: it is in the report and, with a logger, in its warnings.
   * Without a logger it is a process warning (`BULLMQ_KIT_UNSUPPORTED_VERSION`, printed to stderr by
   * Node's default handler), once per queue and cause (the version): a routine BullMQ minor bump must
   * not read as "no orphans".
   */
  private _announceUnsupported(prefix: string, cause: string | null, reason: string): void {
    if (this._options.logger !== undefined) {
      return;
    }
    const id = `${prefix}\0${cause ?? ''}`;
    if (ANNOUNCED_UNSUPPORTED.has(id)) {
      return;
    }
    ANNOUNCED_UNSUPPORTED.add(id);
    process.emitWarning(`OrphanedJobsCleanup: queue ${prefix} is not cleaned: ${reason}`, {
      code: 'BULLMQ_KIT_UNSUPPORTED_VERSION',
    });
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
      const now = this._observedAt();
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
        const value = reply[1];
        const verdict = Number(Array.isArray(value) ? value[0] : value);
        const droppedNext = Array.isArray(value) ? String(value[1] ?? '') : '';
        if (
          droppedNext !== '' &&
          (verdict === ORPHAN_VERDICT.deleted || verdict === ORPHAN_VERDICT.wouldDelete)
        ) {
          state.droppedNext++;
          if (state.droppedNextKeys.length < this._reportKeysLimit) {
            state.droppedNextKeys.push(droppedNext);
          }
        }
        this._account(state, `${prefix}:${jobId}`, verdict, now);
      }
      await yieldToEventLoop();
    }
  }

  private _account(state: RunState, key: string, verdict: number, now: number): void {
    if (verdict === ORPHAN_VERDICT.untimestamped) {
      state.untimestampedSeen.add(key);
      const cap =
        this._stateKey === undefined
          ? CLEANUP_DEFAULTS.MAX_UNTIMESTAMPED_TRACKED
          : CLEANUP_DEFAULTS.MAX_SHARED_UNTIMESTAMPED;
      if (
        this._deleteUntimestamped &&
        !this._untimestampedSince.has(key) &&
        this._untimestampedSince.size < cap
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
      droppedDeduplicationNext: state.droppedNext,
      droppedDeduplicationNextKeys: state.droppedNextKeys,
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
    if (report.droppedDeduplicationNext > 0) {
      logger.warn(
        `[OrphanCleanup] ${report.droppedDeduplicationNext} deferred deduplication job(s) dropped with their orphan` +
          ` (${report.dryRun ? 'would be dropped' : 'dropped'}, as BullMQ does on removal): ${report.droppedDeduplicationNextKeys.join(', ')}`,
      );
    }
    if (report.unsnapshottedIndexes.length > 0) {
      logger.warn(
        `[OrphanCleanup] indexes above the snapshot cap: ${report.unsnapshottedIndexes.join(', ')}` +
          ' (sorted set — jobs checked one by one, list — the queue was not cleaned)',
      );
    }
  }
}

/** A node's id in the walk state: `host:port` of an ioredis client, otherwise its place in the list. */
function nodeId(scanner: CleanupScanner, index: number): string {
  const options = (scanner as { options?: { host?: unknown; port?: unknown } }).options;
  return typeof options?.host === 'string' && options.port !== undefined
    ? `${options.host}:${String(options.port)}`
    : `#${index}`;
}

function isCursorState(value: unknown): value is CursorState {
  const candidate = value as { cursor?: unknown; done?: unknown } | null;
  return (
    typeof candidate?.cursor === 'string' &&
    Array.isArray(candidate.done) &&
    candidate.done.every((key) => typeof key === 'string')
  );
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
