import { WITH_SLOT } from '../group-concurrency/with-slot.constant';

/**
 * A duration for a Node timer: a number from 0 to 2^31 − 1. Node silently replaces a larger
 * value with 1 ms (TimeoutOverflowWarning), and NaN too: "a deadline in a month"
 * would abort jobs right away, and a job postponed "into the past" would go back
 * to this same Worker in a loop.
 */
export function assertTimerMs(name: string, value: number): void {
  if (!Number.isFinite(value) || value < 0 || value > WITH_SLOT.MAX_TTL_MS) {
    throw new Error(
      `${name} must be a number from 0 to ${WITH_SLOT.MAX_TTL_MS} ms (the Node timer limit), got ${value}`,
    );
  }
}
