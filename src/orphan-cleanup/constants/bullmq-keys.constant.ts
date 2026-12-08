import { deepFreeze } from '../../deep-freeze';

/**
 * The BullMQ 5 queue key layout: `<prefix>:<queue>:<suffix>`.
 *
 * `waiting-children` is the index of flow job parents. Without it in the list the hash of a
 * parent waiting for its children would be considered an orphan and deleted.
 */
export const BULLMQ_KEYS = {
  ZSET_STATUSES: ['prioritized', 'delayed', 'failed', 'completed', 'waiting-children'],
  LIST_STATUSES: ['wait', 'active', 'paused'],
  /**
   * Set indexes: `stalled` — active jobs suspected of being stuck.
   * It is not part of the snapshot (a job in it is in active anyway), but the per-job check
   * before deletion looks at it too: the check is cheap (SISMEMBER), and an extra
   * barrier here is in favour of "alive".
   */
  SET_STATUSES: ['stalled'],
  /**
   * Per-job keys deleted TOGETHER with the orphan hash — exactly what
   * BullMQ itself deletes when removing a job (removeJobKeys.lua). `:lock` is
   * NOT here and must not be: a lock means a worker may still hold the job,
   * and a deleted lock would hand it to a second worker. The lock expires by itself.
   */
  AUX_SUFFIXES_DELETED_WITH_JOB: ['logs', 'dependencies', 'processed', 'failed', 'unsuccessful'],
  /** The job hash field with the creation time (ms); storeJob.lua writes it in the same HMSET that creates the hash. */
  JOB_TIMESTAMP_FIELD: 'timestamp',
  /**
   * Fields storeJob.lua writes in the same HMSET that creates the job hash
   * (together with `timestamp`). Positive shape: a hash with `timestamp` but without
   * them is not a job hash (a foreign key, an internal hash of a future version), and the cleanup
   * does not touch it. A negative shape ("not an internal suffix") is not enough: it
   * lets through everything that is not in the list.
   */
  JOB_SHAPE_FIELDS: ['name', 'opts'],
  /**
   * Every field BullMQ 5.72 to 6.7 writes into a job hash: storeJob.lua (`name`, `data`, `opts`,
   * `timestamp`, `delay`, `priority` and the optional `parentKey`, `parent`, `rjk`, `deid`, `pb`)
   * and the later writes of the job scripts and `Job` (progress, the finish fields, the attempt
   * counters `ats`/`atm`/`stc`, `defa`, `nrjid`, the telemetry `tm`). A hash WITHOUT `timestamp` is
   * deleted (with `deleteUntimestamped`) only if every one of its fields is here: that is what a
   * late write into a deleted job leaves. A foreign hash (`{owner, counter}`) in the queue key space
   * is `notJob`. A spec drives real BullMQ through its job life cycle and checks that every field it
   * writes is in the list, for every BullMQ the suite runs against.
   */
  JOB_HASH_FIELDS: [
    'name',
    'data',
    'opts',
    'timestamp',
    'delay',
    'priority',
    'parentKey',
    'parent',
    'rjk',
    'deid',
    'pb',
    'progress',
    'processedOn',
    'finishedOn',
    'returnvalue',
    'failedReason',
    'stacktrace',
    'attemptsMade',
    'ats',
    'atm',
    'stc',
    'defa',
    'nrjid',
    'tm',
  ],
  /** `<jobKey>:lock` — the lock of the worker holding the job; a live lock means the job is alive. */
  JOB_LOCK_SUFFIX: 'lock',
  /**
   * Markers of a BullMQ queue by its prefix `P`: a hash `P:meta` with one of the fields
   * (`version` is written by `new Queue`, `opts.maxLenEvents` by every job add
   * script) or a counter string `P:id` (INCR in every add script).
   * A BullMQ prefix may contain `:`, a queue name may not, so a queue
   * `x` with prefix `bull:jobs` lives inside the key space of the queue `bull:jobs`.
   */
  NESTED_QUEUE_META_SUFFIX: 'meta',
  /** The `meta` field that `Queue.pause()` sets and `resume()` removes (BullMQ 5 and 6). */
  QUEUE_PAUSED_FIELD: 'paused',
  NESTED_QUEUE_META_FIELDS: ['version', 'opts.maxLenEvents'],
  NESTED_QUEUE_ID_SUFFIX: 'id',
  /** The job hash field with the deduplication id. */
  JOB_DEDUPLICATION_ID_FIELD: 'deid',
  /** `<prefix>:de:<id>` — a string with the id of the CURRENT deduplication job. */
  DEDUPLICATION_KEY_PREFIX: 'de:',
  /** `<prefix>:dn:<id>` — the hash of the deferred "next" job; field `jid` is the id it will get. */
  DEDUPLICATION_NEXT_KEY_PREFIX: 'dn:',
  DEDUPLICATION_NEXT_JOB_ID_FIELD: 'jid',
  /** Internal queue keys, not job hashes. An array, not a Set: a frozen Set would still accept `add`. */
  INTERNAL: [
    'events',
    'id',
    'meta',
    'repeat',
    'stalled',
    'stalled-check',
    'marker',
    'pc',
    'limiter',
    'de',
    'metrics',
    'prioritized',
    'delayed',
    'failed',
    'completed',
    'waiting-children',
    'wait',
    'active',
    'paused',
  ],
  /**
   * Per-job internal keys `<jobId>:lock`, `<jobId>:logs` and kin.
   * The most dangerous is `:lock` — it holds an ACTIVE job: deleting it hands
   * the job to a second worker. The sign "the suffix contains a colon" will not do: a jobId
   * like `<uuid>::<projectId>` contains colons, and the cleanup would silently switch off.
   * `unprocessed`, `dependencies-count`, `processed-count` are not created by BullMQ 5 and 6
   * (checked against their Lua) — they are here only so that such a key
   * is not taken for a job hash; there is no reason to delete them together with an orphan (see the spec
   * against removeJobKeys.lua).
   */
  PER_JOB_AUX_SUFFIX:
    /:(lock|logs|dependencies|processed|unprocessed|unsuccessful|failed|dependencies-count|processed-count|de)$/,
  /**
   * Prefixes of nested internal key spaces: `repeat:*`, `metrics:*`, `de:*`,
   * `dn:*`. `dn:<deduplicationId>` is the HASH of the deferred "last" deduplication
   * job (`keepLastIfActive`, storeDeduplicatedNextJob.lua): it is not in the status
   * indexes until the active one finishes, and without the prefix here the cleanup
   * deleted it as an orphan — the job silently never ran (probe of 13.11.2026 on
   * BullMQ 5.81.3).
   */
  NESTED_INTERNAL_PREFIX: /^(repeat|metrics|de|dn|limiter):/,
  /**
   * An empty segment right after the queue prefix (`<P>::…`) is neither a job nor a queue
   * key. That is how BullMQ 6 separates relay: `<prefix>::relay:{<ns>}:…`, among them
   * node hashes and held messages without `timestamp`. With a relay prefix
   * equal to the queue prefix (`bull:orders`) they lie INSIDE its key space,
   * and `deleteUntimestamped` deleted them on the second observation (probe on BullMQ
   * 6.7.7: `:node`, `:layout`, `:<topic>:ret`). BullMQ formally allows a job id with a leading `:`
   * (`:a:b`), but such a job is merely not cleaned up — an error on the
   * safe side.
   */
  EMPTY_SEGMENT_PREFIX: ':',
} as const;

deepFreeze(BULLMQ_KEYS);
