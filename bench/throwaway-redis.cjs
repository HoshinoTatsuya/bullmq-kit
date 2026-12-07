'use strict';
/**
 * Every benchmark here starts with FLUSHALL, which wipes every database of the server it is
 * pointed at. `scripts/with-redis.sh` starts a throwaway Redis, but it keeps an address that is
 * already set in REDIS_TEST_URL (a CI service), so a variable left in the shell would point a
 * benchmark at a Redis that holds real data. A benchmark therefore runs only against an EMPTY
 * Redis: any key in any database is a refusal, before the first FLUSHALL.
 */

/** The address of the Redis to run against; without REDIS_TEST_URL there is nothing to run on. */
function benchRedisUrl() {
  const url = process.env.REDIS_TEST_URL;
  if (!url) {
    throw new Error('REDIS_TEST_URL is not set: run via scripts/with-redis.sh, which starts a throwaway Redis');
  }
  return url;
}

/** Number of keys in all databases, from `INFO keyspace` (`db0:keys=3,expires=0,...`). */
function keysInKeyspace(info) {
  let keys = 0;
  for (const match of String(info).matchAll(/^db\d+:keys=(\d+)/gm)) {
    keys += Number(match[1]);
  }
  return keys;
}

/** Rejects unless the server holds no keys at all: the benchmark is about to run FLUSHALL. */
async function assertThrowawayRedis(redis) {
  const keys = keysInKeyspace(await redis.info('keyspace'));
  if (keys > 0) {
    throw new Error(
      `this Redis holds ${keys} keys, and the benchmark starts with FLUSHALL: point REDIS_TEST_URL at an empty ` +
        'Redis, or unset it so that scripts/with-redis.sh starts a throwaway one',
    );
  }
}

module.exports = { assertThrowawayRedis, benchRedisUrl, keysInKeyspace };
