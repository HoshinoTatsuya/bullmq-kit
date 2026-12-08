import { errorText } from '../error-text';
import { clientKeyPrefix } from '../group-concurrency/client-key-prefix';
import { redisHashTag } from '../group-concurrency/redis-hash-tag';
import { LuaScript } from '../lua-script';
import { OrphanedJobsCleanup } from '../orphan-cleanup/orphaned-jobs-cleanup';
import type { OrphanedJobsCleanupOptions } from '../orphan-cleanup/types/cleanup-options.type';
import type { CleanupRedis } from '../orphan-cleanup/types/cleanup-redis.type';
import { inBatches } from './in-batches';
import { INSPECT_SCRIPTS } from './inspect-scripts.constant';
import { INSPECT_STATUS_TYPES } from './inspect-status-types.constant';
import { INSPECT_STATUSES } from './inspect-statuses.constant';
import type { QueueHealth } from './queue-health.type';
import type { QueueInspection } from './queue-inspection.type';
import type { QueueInspectorOptions } from './queue-inspector-options.type';

/**
 * BullMQ queue inspector: stuck active jobs (lock expired), the age of waiting ones,
 * the overdue of delayed ones, failed growth, orphans — as a report and metrics instead of
 * eyeballing Redis. Read-only (orphans via the cleanup in dryRun).
 *
 * A queue snapshot is one script: the values are consistent with each other and with the Redis
 * server time. The failed increase is between snapshots of THIS instance (process
 * memory): in metrics take BullMQ's own failure counter (`failedTotal`, with Worker metrics on),
 * while `failedIncrease` is for the log and an "on this tick" alert.
 *
 * Queues are inspected `concurrency` at a time (4 by default) and orphans counted
 * `orphansConcurrency` at a time (1): one round trip per queue in a row was `queues × RTT`.
 */
export class QueueInspector {
  /** `:wait`, `:active`, `:paused` after the queue prefix: a list above the snapshot cap means "not counted". */
  private static readonly _LIST_STATUS_KEY = /^:(wait|active|paused)$/;

  private readonly _previousFailed = new Map<
    string,
    { readonly count: number; readonly total: number | null }
  >();
  private readonly _maxActive: number;
  private readonly _maxWait: number;
  private readonly _concurrency: number;
  private readonly _orphansConcurrency: number;
  private readonly _cleanups = new Map<string, OrphanedJobsCleanup>();

  public constructor(
    private readonly _redis: CleanupRedis,
    private readonly _options: QueueInspectorOptions,
  ) {
    if (
      _options.queuePrefixes.length === 0 ||
      _options.queuePrefixes.some((prefix) => prefix.trim() === '')
    ) {
      throw new Error('QueueInspector: the queue prefix list is empty or contains an empty prefix');
    }
    if (clientKeyPrefix(_redis) !== '') {
      // The script builds job hashes and locks itself — keyPrefix is not applied to them.
      throw new Error('QueueInspector: the client has keyPrefix — keys built in the script do not get it');
    }
    this._maxActive = QueueInspector._positiveInteger('maxActiveScan', _options.maxActiveScan ?? 1_000);
    this._maxWait = QueueInspector._positiveInteger('maxWaitScan', _options.maxWaitScan ?? 100);
    this._concurrency = QueueInspector._positiveInteger('concurrency', _options.concurrency ?? 4);
    this._orphansConcurrency = QueueInspector._positiveInteger(
      'orphansConcurrency',
      _options.orphansConcurrency ?? 1,
    );
    const cluster = _options.cluster ?? (_redis as { isCluster?: unknown }).isCluster === true;
    const untagged = _options.queuePrefixes.filter((prefix) => redisHashTag(prefix) === null);
    if (cluster && untagged.length > 0) {
      // The snapshot script reads the queue's indexes, meta and job hashes together: without a tag
      // they are in different slots, and the first inspect() would fail with CROSSSLOT.
      throw new Error(
        `QueueInspector: in Redis Cluster a queue prefix needs a hash tag {…} (BullMQ's own scripts need it too): ${untagged.join(', ')}`,
      );
    }
    if (_options.orphans !== undefined && _options.orphans !== false) {
      const extra: Omit<OrphanedJobsCleanupOptions, 'queuePrefixes' | 'dryRun'> =
        _options.orphans === true ? {} : _options.orphans;
      for (const prefix of _options.queuePrefixes) {
        this._cleanups.set(
          prefix,
          new OrphanedJobsCleanup(_redis, {
            ...extra,
            ...(_options.cluster === undefined ? {} : { cluster: _options.cluster }),
            queuePrefixes: [prefix],
            dryRun: true,
          }),
        );
      }
    }
  }

  /**
   * Health of every queue, in `queuePrefixes` order. The first failing queue rejects the call (a snapshot
   * or an orphan count): use `inspectSettled` to keep the other queues' health.
   */
  public async inspect(): Promise<QueueHealth[]> {
    const prefixes = this._options.queuePrefixes;
    const snapshots = await inBatches(prefixes, this._concurrency, (prefix) => this._inspectQueue(prefix));
    const orphans = await inBatches(prefixes, this._orphansConcurrency, (prefix) =>
      this._countOrphans(prefix),
    );
    return snapshots.map((snapshot, index) => ({
      ...snapshot,
      ...(orphans[index] as Pick<QueueHealth, 'orphans' | 'orphansNote'>),
    }));
  }

  /**
   * Every queue's result on its own, in `queuePrefixes` order: a queue whose snapshot fails (its Redis does
   * not answer, a script error) gives `{ status: 'rejected', error }`, and the others still give their
   * health. A failed orphan count keeps the queue's health, with `orphans: null` and the reason in
   * `orphansNote`; the orphans of a queue whose snapshot failed are not counted. Never rejects for a queue.
   */
  public async inspectSettled(): Promise<QueueInspection[]> {
    const prefixes = this._options.queuePrefixes;
    const indexes = prefixes.map((_, index) => index);
    const snapshots = await inBatches(indexes, this._concurrency, (index) =>
      this._inspectQueue(prefixes[index] as string).then(
        (snapshot) => ({ snapshot, error: undefined }),
        (error: unknown) => ({ snapshot: undefined, error }),
      ),
    );
    const orphans = await inBatches(indexes, this._orphansConcurrency, async (index) =>
      snapshots[index]?.snapshot === undefined
        ? null
        : await this._countOrphans(prefixes[index] as string).catch((error: unknown) => ({
            orphans: null,
            orphansNote: `not counted: ${errorText(error)}`,
          })),
    );
    return prefixes.map((prefix, index): QueueInspection => {
      const { snapshot, error } = snapshots[index] as (typeof snapshots)[number];
      return snapshot === undefined
        ? { prefix, status: 'rejected', error }
        : {
            prefix,
            status: 'fulfilled',
            health: { ...snapshot, ...(orphans[index] as Pick<QueueHealth, 'orphans' | 'orphansNote'>) },
          };
    });
  }

  /** The dry-run cleanup's count, `null` with the reason when it could not be taken. */
  private async _countOrphans(prefix: string): Promise<Pick<QueueHealth, 'orphans' | 'orphansNote'>> {
    const cleanup = this._cleanups.get(prefix);
    if (cleanup === undefined) {
      return { orphans: null, orphansNote: null };
    }
    const report = await cleanup.run();
    const unsupported = report.unsupportedQueues.find((queue) => queue.prefix === prefix);
    if (unsupported !== undefined) {
      return { orphans: null, orphansNote: `not counted: ${unsupported.reason}` };
    }
    if (report.lockedOut) {
      return { orphans: null, orphansNote: 'not counted: the run lock is held by another run' };
    }
    if (
      report.unsnapshottedIndexes.some((key) =>
        QueueInspector._LIST_STATUS_KEY.test(key.slice(prefix.length)),
      )
    ) {
      return {
        orphans: null,
        orphansNote: `not counted: a status list is above the snapshot cap (${report.unsnapshottedIndexes.join(', ')})`,
      };
    }
    if (report.truncatedBy !== null) {
      return {
        orphans: report.orphans,
        orphansNote: `partial: the dry run stopped at the "${report.truncatedBy}" cap and continues on the next inspection`,
      };
    }
    return { orphans: report.orphans, orphansNote: null };
  }

  private async _inspectQueue(
    prefix: string,
  ): Promise<Omit<QueueHealth, keyof Pick<QueueHealth, 'orphans' | 'orphansNote'>>> {
    const reply = await LuaScript.run(
      this._redis,
      INSPECT_SCRIPTS.queueHealth,
      INSPECT_STATUSES.length,
      ...INSPECT_STATUSES.map((status) => `${prefix}:${status}`),
      `${prefix}:`,
      this._maxActive,
      ...INSPECT_STATUSES.map((status) => INSPECT_STATUS_TYPES[status]),
      this._maxWait,
    );
    const values = Array.isArray(reply) ? reply : [];
    const fixed = 1 + INSPECT_STATUSES.length + 7;
    const unexpectedCount = Number(values[fixed - 1]);
    if (
      values.length < fixed ||
      !Number.isInteger(unexpectedCount) ||
      values.length < fixed + unexpectedCount
    ) {
      throw new Error(`QueueInspector: unexpected reply from the snapshot script: ${String(reply)}`);
    }
    const now = Number(values[0]);
    const counts = Object.fromEntries(
      INSPECT_STATUSES.map((status, index) => [status, Number(values[1 + index])]),
    ) as QueueHealth['counts'];
    const oldest = Number(values[1 + INSPECT_STATUSES.length]);
    const wakeAt = Number(values[2 + INSPECT_STATUSES.length]);
    const paused = Number(values[3 + INSPECT_STATUSES.length]) === 1;
    const totalReply = Number(values[4 + INSPECT_STATUSES.length]);
    const failedTotal = totalReply < 0 ? null : totalReply;
    const known = Number(values[5 + INSPECT_STATUSES.length]) === 1;
    const scanned = Number(values[6 + INSPECT_STATUSES.length]);
    const unexpectedTypes = values.slice(fixed, fixed + unexpectedCount).map(String);
    const stuck = values.slice(fixed + unexpectedCount).map(String);
    const previous = this._previousFailed.get(prefix);
    this._previousFailed.set(prefix, { count: counts.failed, total: failedTotal });
    const failedNetChange = previous === undefined ? null : counts.failed - previous.count;
    // The counter, when both snapshots have it and it did not go back (metrics were reset): exact.
    const counted =
      previous?.total !== null &&
      previous?.total !== undefined &&
      failedTotal !== null &&
      failedTotal >= previous.total
        ? failedTotal - previous.total
        : null;
    return {
      prefix,
      known,
      counts,
      paused,
      unexpectedTypes,
      stuckActive: { count: stuck.length, scanned, sample: stuck },
      oldestWaitAgeMs: oldest < 0 ? null : Math.max(0, now - oldest),
      delayedOverdueMs: wakeAt < 0 ? null : Math.max(0, now - wakeAt),
      failedIncrease: failedNetChange === null ? null : (counted ?? Math.max(0, failedNetChange)),
      failedNetChange,
      failedTotal,
    };
  }

  private static _positiveInteger(name: string, value: number): number {
    if (!Number.isInteger(value) || value <= 0) {
      throw new Error(`QueueInspector: ${name} must be an integer greater than zero, got ${value}`);
    }
    return value;
  }
}
