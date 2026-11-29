/**
 * Wait for a promise, but no longer than `ms`: the outcome after the deadline is not needed. A rejection and a
 * timeout are not exceptions: this is how things that expire by themselves (a slot by TTL) are released,
 * and an unavailable Redis must not hold the caller. The timer does not hold the process.
 */
export async function settleWithin(promise: Promise<unknown>, ms: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<void>((resolve) => {
    timer = setTimeout(resolve, ms);
    timer.unref();
  });
  try {
    await Promise.race([promise.then(undefined, () => undefined), timeout]);
  } finally {
    clearTimeout(timer);
  }
}
