import { deepFreeze } from '../deep-freeze';

/**
 * Defaults and bounds of parking (`GroupConcurrencyOptions.line`, `acquireOrPark`, `LineSweeper`).
 *
 * The safety delay is long on purpose: a parked job wakes by itself only after it, and every such wake
 * is a fetch, a refused claim, a move back to `delayed` and a re-park (about four scripts). 10 000 parked
 * jobs with 10 minutes cost about 67 scripts per second; with the 60 s ceiling of `acquireOrDelay` the
 * same backlog costs about ten times more. Lost hand-offs are healed by `promoteRetryMs` and the sweeper,
 * not by the safety delay; it heals only a crash between `moveToDelayed` and the park script.
 */
export const LINE_DEFAULTS = {
  /** BullMQ delay of a parked job: it wakes by itself after this if nothing woke it. */
  SAFETY_DELAY_MS: 600_000,
  /**
   * A woken entry that has not taken its slot is woken again after this long; once a wake has moved the
   * job, it is checked after this long, then at doubling intervals up to `claimWindowMs / 2`. Also the
   * deadline of one wake: a waker that has not answered by then is reported as failed.
   */
  PROMOTE_RETRY_MS: 5_000,
  /**
   * Time a woken entry has to take its slot while nothing confirms its job is on its way. Every check
   * that finds the job waiting, prioritized or active renews it; a job that is gone, or delayed by
   * something other than its line, is not renewed.
   */
  CLAIM_WINDOW_MS: 300_000,
  /** `LineSweeper`: one pass (a whole cycle over the index) this often. */
  SWEEP_EVERY_MS: 5_000,
  /** `LineSweeper`: each delay is `everyMs × (1 ± jitter)`, so replicas started together spread their passes. */
  SWEEP_JITTER: 0.2,
  /** `sweepLines`: groups read from the index per call (`ZSCAN … COUNT`); a sweeper pass makes as many calls as a cycle needs. */
  SWEEP_MAX_GROUPS: 100,
  /** `LineSweeper`: calls per pass at most, a bound against an index that grows faster than a pass reads it. */
  SWEEP_MAX_CALLS_PER_PASS: 10_000,
  /** Groups per sweep script: 4 keys each, so one script declares at most 4 × 25 + 4 keys. */
  SWEEP_GROUPS_PER_SCRIPT: 25,
  /** `lineSummary`: groups read per call. */
  SUMMARY_MAX_GROUPS: 1_000,
  /**
   * `lineSummary`: rounds of the exact oldest head at most (each reads the `SWEEP_GROUPS_PER_SCRIPT` oldest
   * stored heads and re-reads their lines). A further round is needed only when the oldest stored heads
   * turned out expired: after this many the oldest live head found is returned.
   */
  HEAD_ROUNDS: 4,
  /**
   * Expired entries removed per script call. A burst of entries that expire together (a dead fleet) is
   * removed over several calls instead of one long script: a call that removed a full batch is followed
   * at once by sweeps of that group until the rest is removed, and an expired entry is never woken.
   */
  PRUNE_BATCH: 500,
  /** `LineSweeper`/the follow-up of a full prune batch: sweeps of one group in a row at most. */
  PRUNE_FOLLOW_UPS: 100,
  /**
   * Index members and ticket records whose deadline passed, removed by every line script (amortized
   * cleanup that does not depend on a sweeper running).
   */
  PREFIX_PRUNE_BATCH: 100,
  /**
   * An emptied line keeps its sequence floor this long past the server time it encodes: a line that
   * refills within it continues the sequence instead of reusing one.
   */
  SEQ_FLOOR_MS: 1_000,
  /** Entries one script may wake at once (a limit raised to `Infinity` under a long line). */
  WAKE_BATCH: 1_000,
  /**
   * Wakes and look-ahead checks one `GroupConcurrency` runs at once (`line.wakeConcurrency`); the others
   * wait their turn. A sweep over 25 groups of 1 000 woken entries would otherwise start 25 000 at once.
   */
  WAKE_CONCURRENCY: 64,
  /**
   * Rounds of gone entries a waiting call (`wakeAll`: a sweep) waits for; the rest continues in the
   * background. Each round removes what it found gone in one script per `PRUNE_BATCH` entries.
   */
  GONE_ROUNDS: 32,
  /**
   * The largest priority of a line entry. BullMQ's convention, also for the number: an integer, `0` — no
   * priority, handed off before every prioritized entry; among prioritized entries a lower number goes
   * first. BullMQ 5.72 accepts up to 2²¹, later versions up to 2²¹ − 1; the line accepts 2²¹, so a job's
   * own `opts.priority` always fits.
   */
  MAX_PRIORITY: 2_097_152,
  /**
   * Pauses whose end has passed, removed (and reported as ended) per script; `pausedGroups`, `lineSummary`
   * and `sweepLines` repeat the script until fewer than this many were removed, so no ended pause is
   * counted or listed as live.
   */
  PAUSE_PRUNE_BATCH: 1_000,
  /**
   * How long a line's priority order (`~lp:`) outlives the line's own keys. The order holds only the
   * entries of a priority above 0; a line whose entries all have priority 0 has none. An instance of 0.12
   * extends the line's keys and does not know the order key: in a rolling update, the order would otherwise
   * expire under a line that only 0.12 instances keep alive, and every entry of the line would be handed off
   * as one of priority 0. Any 0.13 script on the group (a `LineSweeper` pass, every 5 s by default) moves the
   * order's expiry this far past the line's again. An order whose line is gone (expired by itself, or
   * emptied by a 0.12 instance) is deleted by the next 0.13 script on the group, or expires this much later
   * (about 70 bytes per prioritized entry); a line that empties in a 0.13 script is deleted with its order
   * at once.
   */
  ORDER_TTL_MARGIN_MS: 3_600_000,
  /**
   * Members of the priority order whose entry a 0.12 instance removed (a rolling update), dropped by one
   * script at most: from the head of the order before it counts places, and on the hand-off's walk of the
   * order. Two or three commands each, only while such members exist; a line without them pays nothing.
   */
  ORDER_LEFTOVERS_PER_SCRIPT: 256,
} as const;

deepFreeze(LINE_DEFAULTS);
