'use strict';
/**
 * Probe: what BullMQ writes to `<prefix>:meta` and when. Run:
 * `scripts/with-redis.sh node bench/meta-probe.cjs`. Answers the question of the cleanup
 * version gate: which field tells the BullMQ version that created the queue, and
 * whether a queue that only had jobs added to it has that field.
 */
const Redis = require('ioredis');
const { Queue, Worker } = require('bullmq');
const { assertThrowawayRedis, benchRedisUrl } = require('./throwaway-redis.cjs');

async function main() {
  setTimeout(() => {
    console.error('the probe did not finish within 60 s');
    process.exit(2);
  }, 60_000).unref();
  const url = benchRedisUrl();
  const connection = new Redis(url, { maxRetriesPerRequest: null });
  await assertThrowawayRedis(connection);
  await connection.flushall();
  const queue = new Queue('probe', { connection });
  await queue.waitUntilReady();
  console.log('after new Queue:', await connection.hgetall('bull:probe:meta'));
  await queue.add('job', { a: 1 });
  console.log('after add:', await connection.hgetall('bull:probe:meta'));
  const workerConnection = new Redis(url, { maxRetriesPerRequest: null });
  const worker = new Worker('probe', async () => 'ok', {
    connection: workerConnection,
    autorun: false,
  });
  const done = new Promise((resolve) => worker.on('completed', resolve));
  void worker.run();
  await done;
  console.log('after processing:', await connection.hgetall('bull:probe:meta'));
  await worker.close();
  await queue.close();
  const pkg = require('bullmq/package.json');
  console.log('package version:', pkg.version);
  await workerConnection.quit();
  await connection.quit();
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
