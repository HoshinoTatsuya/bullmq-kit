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
  /** A woken entry that has not taken its slot is woken again after this long. */
  PROMOTE_RETRY_MS: 5_000,
  /** Time a woken entry has to take its slot before it loses its place in the line. */
  CLAIM_WINDOW_MS: 300_000,
  /** `LineSweeper`: one pass this often. */
  SWEEP_EVERY_MS: 5_000,
  /** `LineSweeper` / `sweepLines`: groups read from the index per pass (`ZSCAN … COUNT`). */
  SWEEP_MAX_GROUPS: 100,
  /** Groups per sweep script: 4 keys each, so one script declares at most 4 × 25 + 1 keys. */
  SWEEP_GROUPS_PER_SCRIPT: 25,
  /** `lineSummary`: groups read per call. */
  SUMMARY_MAX_GROUPS: 1_000,
  /**
   * Expired entries removed per script call. A burst of entries that expire together (a dead fleet) is
   * removed over several calls instead of one long script; an expired entry that is still in the line
   * meanwhile can be woken once, and its wake finds the job in transit or gone.
   */
  PRUNE_BATCH: 500,
  /** Entries one script may wake at once (a limit raised to `Infinity` under a long line). */
  WAKE_BATCH: 1_000,
} as const;

deepFreeze(LINE_DEFAULTS);
