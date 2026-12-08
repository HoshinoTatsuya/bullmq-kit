#!/usr/bin/env node
/*
 * Prints which server a test run got, from `INFO server` of the address the tests will use:
 * REDIS_TEST_URL, or the first node of REDIS_CLUSTER_TEST_NODES (`host:port,...`). Called by
 * scripts/with-redis.sh and scripts/with-redis-cluster.sh before the command, so the log of a run
 * names the server, not only the image that was asked for.
 *
 * Valkey reports `server_name:valkey` and `valkey_version`, and keeps `redis_version` at 7.2.4 for
 * client compatibility, so `redis_version` alone does not tell Valkey from Redis 7.2. Redis has no
 * `server_name`. The line goes to stderr, so the stdout of a benchmark stays its own.
 *
 * REDIS_TEST_EXPECT_SERVER (`redis` or `valkey`): exit non-zero when the server is another one. An
 * address already set in the shell is kept by with-redis.sh, so without this check a run meant
 * for Valkey would pass against whatever that address points at.
 * REDIS_TEST_IMAGE_USED: the image the harness started, printed next to the server ("none" when an
 * address was already set).
 */
'use strict';
const { Redis } = require('ioredis');

function address() {
  if (process.env.REDIS_TEST_URL) {
    return process.env.REDIS_TEST_URL;
  }
  const first = (process.env.REDIS_CLUSTER_TEST_NODES || '').split(',')[0];
  if (first) {
    return `redis://${first}`;
  }
  return '';
}

function field(info, name) {
  const match = new RegExp(`^${name}:(.*)$`, 'm').exec(info);
  return match ? match[1].trim() : '';
}

async function main() {
  const url = address();
  if (!url) {
    console.error('[redis-test] neither REDIS_TEST_URL nor REDIS_CLUSTER_TEST_NODES is set');
    return 1;
  }
  const client = new Redis(url, { lazyConnect: true, maxRetriesPerRequest: 1, connectTimeout: 5000, retryStrategy: () => null });
  try {
    await client.connect();
    const info = await client.info('server');
    const name = field(info, 'server_name') || 'redis';
    const redisVersion = field(info, 'redis_version');
    const ownVersion = field(info, `${name}_version`) || redisVersion;
    const reported = ownVersion === redisVersion ? '' : ` (reports redis_version ${redisVersion})`;
    const image = process.env.REDIS_TEST_IMAGE_USED || 'unknown';
    console.error(`[redis-test] server: ${name} ${ownVersion}${reported}; image: ${image}`);
    const expected = process.env.REDIS_TEST_EXPECT_SERVER;
    if (expected && expected !== name) {
      console.error(`[redis-test] expected server "${expected}", got "${name}": refusing to run`);
      return 1;
    }
    return 0;
  } catch (error) {
    console.error(`[redis-test] could not read INFO server: ${error instanceof Error ? error.message : error}`);
    return 1;
  } finally {
    client.disconnect();
  }
}

main().then((code) => {
  process.exitCode = code;
});
