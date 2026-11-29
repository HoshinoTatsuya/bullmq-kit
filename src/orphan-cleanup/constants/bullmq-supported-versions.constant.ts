import { deepFreeze } from '../../deep-freeze';

/**
 * BullMQ versions whose key layout the cleanup knows — a range per
 * tested major. A queue of another version is not cleaned: the cleanup deletes keys,
 * and an unfamiliar layout (a new internal key, a different status index)
 * would turn "could not check" into "deleted".
 *
 * All bounds are tested, not declared: the whole cleanup suite runs against
 * each of them (`pnpm test`: `test:oldest` — 5.72.0, `test:bullmq5` — the latest 5,
 * `test:bullmq6-oldest` — 6.0.0, `test:latest` — the latest 6; aliases in
 * devDependencies). Below 5.72.0 there is no `keepLastIfActive` (the `dn:` key), and on
 * 5.71.1 the suite is red.
 *
 * BullMQ 6 was compared with 5 by source (the Lua of installed 5.81 and 6.0/6.7) and by
 * running the suite: the names and types of queue keys are the same (`QueueKeys` matches),
 * the job hash and `dn:`/`de:` are written with the same fields. Differences the cleanup
 * accounts for: pause no longer moves `wait` to `paused` (jobs stay in
 * `wait`, and the `paused` list is a legacy of queues paused by
 * BullMQ 5; it is still checked), relay keys live in
 * `<prefix>::relay:…` — outside the queue key space `<prefix>:<name>:…`.
 *
 * The upper bound of a major is the last tested MINOR (patches within it
 * are accepted): BullMQ introduces new internal keys in minors (`dn:` — 5.72,
 * `repeat:` job schedulers — 5.16, relay — 6.x), and "the whole major" would let
 * them through before they are checked. A test keeps each bound equal to the version of the alias
 * the suite runs against: bumping a devDependency without running the suite and raising the
 * bound is red.
 */
export const BULLMQ_SUPPORTED_VERSIONS = {
  /** A range per major: `MIN` — the tested lower bound `[major, minor, patch]`, `MAX_MINOR` — the last tested `[major, minor]`. */
  RANGES: [
    { MIN: [5, 72, 0], MAX_MINOR: [5, 81] },
    { MIN: [6, 0, 0], MAX_MINOR: [6, 7] },
  ],
  /** `<queue>:meta`, field `version` = `bullmq:X.Y.Z` — written by every `new Queue` (probed on 5.81.3 and 6.7.7). */
  META_SUFFIX: 'meta',
  META_FIELD: 'version',
  META_PREFIX: 'bullmq:',
} as const;

deepFreeze(BULLMQ_SUPPORTED_VERSIONS);
