/** A waker that did not answer within `promoteRetryMs`; reported as `wake-failed`, the entry is woken again. */
export class WakeTimeoutError extends Error {
  public constructor(ms: number) {
    super(`the waker did not answer within ${ms} ms (promoteRetryMs); the entry will be woken again`);
    this.name = 'WakeTimeoutError';
  }
}
