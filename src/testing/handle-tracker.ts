import { type AsyncHook, createHook } from 'node:async_hooks';

/**
 * Tracking of event loop resources (timers, sockets, servers) created between
 * `start()` and `stop()`, with the creation site. Liveness is a property of the object itself, not of the
 * destroy event: a timer is alive until it fired, was cleared, and while `hasRef()`; a handle —
 * while `hasRef()` (it is `false` for a closed one). A resource with `unref()` does not hold the process
 * and does not count.
 */
export class HandleTracker {
  private readonly _tracked = new Map<
    number,
    { type: string; resource: { hasRef?: () => boolean; _destroyed?: boolean }; stack: string }
  >();
  private readonly _hook: AsyncHook;

  public constructor() {
    this._hook = createHook({
      init: (asyncId, type, _trigger, resource) => {
        if (type === 'PROMISE') {
          return;
        }
        const holder = { stack: '' };
        const limit = Error.stackTraceLimit;
        Error.stackTraceLimit = 40;
        Error.captureStackTrace(holder);
        Error.stackTraceLimit = limit;
        this._tracked.set(asyncId, { type, resource: resource as never, stack: holder.stack });
      },
    });
  }

  public start(): void {
    this._tracked.clear();
    this._hook.enable();
  }

  public stop(): void {
    this._hook.disable();
  }

  /** Live resources holding the process: type and creation site. */
  public alive(): { type: string; stack: string }[] {
    return [...this._tracked.values()]
      .filter(({ resource }) => resource._destroyed !== true && resource.hasRef?.() === true)
      .map(({ type, stack }) => ({ type, stack }));
  }
}
