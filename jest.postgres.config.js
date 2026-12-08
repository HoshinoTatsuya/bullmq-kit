/**
 * The `/bullmq` helpers on BullMQ 6's PostgreSQL backend (`*.postgres.spec.ts`): a queue whose jobs
 * live in PostgreSQL, next to a Redis for the limits. Needs `PG_TEST_URL` and `REDIS_TEST_URL`
 * (`scripts/with-postgres.sh` inside `scripts/with-redis.sh`), and a BullMQ 6 (5 has no such backend).
 * Run with `pnpm run test:postgres`.
 */
const base = require('./jest.config.js');

/** @type {import('jest').Config} */
module.exports = {
  ...base,
  testMatch: ['**/*.postgres.spec.ts'],
  testPathIgnorePatterns: ['/node_modules/'],
};
