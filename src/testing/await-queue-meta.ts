import type Redis from 'ioredis';

/**
 * Wait until a BullMQ queue writes `meta.version`.
 *
 * The `Queue` constructor writes meta ASYNCHRONOUSLY after `waitUntilReady()` and offers no way
 * to wait for it: a test that read meta right after readiness raced with the
 * write and failed on `null` (a flake on the publish run of 15.11). The wait is
 * a bounded number of Redis calls, without clocks; if the write did not appear —
 * a refusal with a reason.
 */
export async function awaitQueueMeta(redis: Redis, queuePrefix: string): Promise<string> {
  for (let attempt = 0; attempt < 200; attempt += 1) {
    const version = await redis.hget(`${queuePrefix}:meta`, 'version');
    if (version !== null) {
      return version;
    }
  }
  throw new Error(`queue ${queuePrefix} did not write meta.version within 200 Redis calls`);
}
