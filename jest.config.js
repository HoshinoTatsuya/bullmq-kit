/**
 * The full suite is run ONLY via `pnpm test` (jest-groups: groups of
 * ≤300 tests, ≤2 workers, sequentially). Plain `jest` is for one or two
 * files, and also with --maxWorkers=2.
 */
/**
 * `BULLMQ_UNDER_TEST=<alias>` — the same suite against another supported
 * BullMQ (aliases in devDependencies: `bullmq-5`, `bullmq-oldest`,
 * `bullmq-6-oldest`): the cleanup knows the key layout, and a common package
 * version number must not hide which BullMQ the latest change broke.
 * `IOREDIS_UNDER_TEST=ioredis-5` — the same for the client: the substitution applies to
 * the whole module graph, including ioredis inside BullMQ 6 itself (it is a peer there).
 */
const bullmqUnderTest = process.env.BULLMQ_UNDER_TEST;
const ioredisUnderTest = process.env.IOREDIS_UNDER_TEST;

/** @type {import('jest').Config} */
module.exports = {
  moduleNameMapper: {
    ...(bullmqUnderTest ? { '^bullmq$': bullmqUnderTest } : {}),
    ...(ioredisUnderTest
      ? { '^ioredis$': ioredisUnderTest, '^ioredis/(.*)$': `${ioredisUnderTest}/$1` }
      : {}),
  },
  testEnvironment: 'node',
  // Every test must clean up its timers and connections (see the file).
  setupFilesAfterEnv: ['<rootDir>/src/testing/no-lingering-handles.setup.ts'],
  roots: ['<rootDir>/src'],
  testMatch: ['**/*.spec.ts'],
  // Redis Cluster specs are a separate run (`test:cluster`, jest.cluster.config.js):
  // they need a cluster, not a single Redis. So are the PostgreSQL backend specs (`test:postgres`).
  testPathIgnorePatterns: ['/node_modules/', '\\.cluster\\.spec\\.ts$', '\\.postgres\\.spec\\.ts$'],
  transform: { '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }] },
  maxWorkers: 2,
  clearMocks: true,
  restoreMocks: true,
};
