'use strict';
/**
 * Cleanup measurement. Run: `pnpm build && scripts/with-redis.sh node bench/orphan-cleanup.cjs`.
 *
 * The queue is synthetic (job hashes with `timestamp` in the past, a `completed` index),
 * next to it are foreign keys that SCAN with MATCH walks in vain. Measured:
 * the run speed (SCAN keys and job hashes per second) and how much the
 * run occupies Redis — the PING latency from another connection during the run.
 * The second scenario has a long `wait` list: the orphan check does an LPOS over
 * the whole list.
 *
 * `node bench/orphan-cleanup.cjs list-scan` — a matrix for the default of
 * `maxListScan`: `wait` length 10 k / 100 k / 1 M × LPOS cap
 * (no cap and several finite ones). The orphans are absent from `wait`, so
 * each one's LPOS walks the list up to the cap — the worst case.
 * `list-scan-beyond` — the same with a `wait` of 3 M and the snapshot cap lifted.
 */
const { performance } = require('node:perf_hooks');
const Redis = require('ioredis');
const { OrphanedJobsCleanup } = require('../dist/orphan-cleanup/index.js');
const { assertThrowawayRedis, benchRedisUrl } = require('./throwaway-redis.cjs');

const PREFIX = 'bull:bench';
const pct = (values, p) => {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))];
};

async function fill(redis, { jobs, orphans, foreign, waitLength }) {
  await redis.flushall();
  // The BullMQ version in meta, as for a queue created by new Queue: without it the cleanup does not touch the queue.
  await redis.hset(`${PREFIX}:meta`, 'version', `bullmq:${require('bullmq/package.json').version}`);
  const old = String(Date.now() - 3_600_000);
  for (let start = 0; start < jobs; start += 5_000) {
    const pipeline = redis.pipeline();
    for (let i = start; i < Math.min(jobs, start + 5_000); i++) {
      // Job shape fields (`BULLMQ_KEYS.JOB_SHAPE_FIELDS`): without `opts` the hash is "not a job" and is not deleted.
      pipeline.hset(`${PREFIX}:${i}`, 'name', 'job', 'opts', '{}', 'data', '{}', 'timestamp', old);
      if (i >= orphans) {
        pipeline.zadd(`${PREFIX}:completed`, i, String(i));
      }
    }
    await pipeline.exec();
  }
  for (let start = 0; start < foreign; start += 10_000) {
    const pipeline = redis.pipeline();
    for (let i = start; i < Math.min(foreign, start + 10_000); i++) {
      pipeline.set(`app:cache:${i}`, '1');
    }
    await pipeline.exec();
  }
  for (let start = 0; start < waitLength; start += 10_000) {
    const ids = [];
    for (let i = start; i < Math.min(waitLength, start + 10_000); i++) {
      ids.push(`w${i}`);
    }
    await redis.rpush(`${PREFIX}:wait`, ...ids);
  }
}

async function scenario(url, label, shape, extra = {}) {
  const redis = new Redis(url);
  const probe = new Redis(url);
  await fill(redis, shape);
  const cleanup = new OrphanedJobsCleanup(redis, {
    queuePrefixes: [PREFIX],
    maxJobsPerRun: 1_000_000,
    maxScannedKeysPerRun: 10_000_000,
    maxRunMs: 600_000,
    maxSnapshotZsetSize: 10_000_000,
    graceMs: 1_000,
    ...extra,
  });
  const pings = [];
  let running = true;
  const pinger = (async () => {
    while (running) {
      const t0 = performance.now();
      await probe.ping();
      pings.push(performance.now() - t0);
      await new Promise((resolve) => setTimeout(resolve, 2));
    }
  })();
  const started = performance.now();
  const report = await cleanup.run();
  const seconds = (performance.now() - started) / 1000;
  running = false;
  await pinger;
  console.log(
    `${label}: ${seconds.toFixed(1)} s; SCAN keys ${report.scannedKeys} (${Math.round(report.scannedKeys / seconds)}/s), ` +
      `hashes ${report.scanned} (${Math.round(report.scanned / seconds)}/s), deleted ${report.deleted}, ` +
      `unverified ${report.kept.unverifiable}, not a job ${report.kept.notJob}; ` +
      `neighbour PING (${pings.length}): p50 ${pct(pings, 50).toFixed(2)} ms, p99 ${pct(pings, 99).toFixed(2)} ms, max ${Math.max(...pings).toFixed(1)} ms`,
  );
  await redis.quit();
  await probe.quit();
}

async function main() {
  const url = benchRedisUrl();
  const check = new Redis(url);
  await assertThrowawayRedis(check);
  await check.quit();
  if (process.argv[2] === 'list-scan-beyond') {
    // A list longer than the snapshot default (1 M): the snapshot is allowed explicitly, and the LPOS cost
    // of one candidate is no longer split by anything — the pipeline is not shorter than one script.
    for (const maxListScan of [Number.POSITIVE_INFINITY, 1_000_000]) {
      await scenario(
        url,
        `wait 3000000, maxSnapshotListSize Infinity, maxListScan ${maxListScan}`,
        { jobs: 2_000, orphans: 300, foreign: 0, waitLength: 3_000_000 },
        { maxListScan, maxSnapshotListSize: Number.POSITIVE_INFINITY },
      );
    }
    return;
  }
  if (process.argv[2] === 'list-scan') {
    // Three repeats per point: a short run has few PINGs, and the p99 of one run is almost the max.
    for (const waitLength of [10_000, 100_000, 1_000_000]) {
      for (const maxListScan of [Number.POSITIVE_INFINITY, 1_000_000, 100_000, 10_000]) {
        for (let rep = 1; rep <= 3; rep++) {
          await scenario(
            url,
            `wait ${waitLength}, maxListScan ${maxListScan}, repeat ${rep}`,
            { jobs: 20_000, orphans: 2_000, foreign: 0, waitLength },
            { maxListScan },
          );
        }
      }
    }
    return;
  }
  await scenario(url, '100 k jobs, 10 k orphans, 1 M foreign keys', {
    jobs: 100_000,
    orphans: 10_000,
    foreign: 1_000_000,
    waitLength: 0,
  });
  await scenario(url, 'the same + wait of 100 k', {
    jobs: 100_000,
    orphans: 10_000,
    foreign: 1_000_000,
    waitLength: 100_000,
  });
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
