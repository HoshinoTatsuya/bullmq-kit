/**
 * At most `limit` places taken at a time; the rest wait in arrival order. A task's own timers (the wake deadline)
 * start when it gets its place, not while it waits. `acquire` hands out a place and a function that gives it
 * back (once; a second call does nothing), so a caller can keep the place past its own result: an abandoned
 * wake call keeps it until the call settles.
 */
export class ConcurrencyLimit {
  private _taken = 0;
  private readonly _queue: Array<() => void> = [];

  public constructor(private readonly _limit: number) {}

  /** Places taken now (each held until its release). */
  public get taken(): number {
    return this._taken;
  }

  public async acquire(): Promise<() => void> {
    if (this._taken >= this._limit) {
      await new Promise<void>((resolve) => {
        this._queue.push(resolve);
      });
    } else {
      this._taken += 1;
    }
    let released = false;
    return () => {
      if (released) {
        return;
      }
      released = true;
      const next = this._queue.shift();
      if (next === undefined) {
        this._taken -= 1;
      } else {
        // The place passes straight to the next waiter: `_taken` stays the same.
        next();
      }
    };
  }

  /** Run `task` in a place; a task that throws frees its place like one that returns. */
  public async run<T>(task: () => Promise<T>): Promise<T> {
    const release = await this.acquire();
    try {
      return await task();
    } finally {
      release();
    }
  }
}
