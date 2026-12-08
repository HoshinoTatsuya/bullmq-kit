/**
 * Call a metrics hook so that it cannot hurt the caller: an exception is swallowed, and so is the
 * rejection of an async hook (a rejected promise without a handler would crash the process with
 * `unhandledRejection`). A hook runs after Redis has answered: its failure must not turn a slot already
 * taken in Redis into an exception for a caller that would then not know it holds the slot.
 */
export function invokeHook(call: () => unknown): void {
  try {
    const result = call();
    if (
      typeof result === 'object' &&
      result !== null &&
      'then' in result &&
      typeof result.then === 'function'
    ) {
      (result as PromiseLike<unknown>).then(undefined, () => undefined);
    }
  } catch {
    // Swallowed on purpose: see the comment above.
  }
}
