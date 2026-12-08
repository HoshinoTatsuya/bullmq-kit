/**
 * At most `limit` tasks at a time; the rest wait in arrival order. A task's own timers (the wake deadline)
 * start when it starts, not while it waits. A task that throws frees its place like one that returns.
 */
export class ConcurrencyLimit {
  private _running = 0;
  private readonly _queue: Array<() => void> = [];

  public constructor(private readonly _limit: number) {}

  public async run<T>(task: () => Promise<T>): Promise<T> {
    if (this._running >= this._limit) {
      await new Promise<void>((resolve) => {
        this._queue.push(resolve);
      });
    } else {
      this._running += 1;
    }
    try {
      return await task();
    } finally {
      const next = this._queue.shift();
      if (next === undefined) {
        this._running -= 1;
      } else {
        // The place passes straight to the next task: `_running` stays the same.
        next();
      }
    }
  }
}
