/**
 * Specs on a real Redis Cluster (`scripts/with-redis-cluster.sh`): hash tags,
 * scripts with several keys, walking the masters, publishes between nodes.
 * Run with `pnpm run test:cluster` (through jest-groups, like the main suite).
 */
const base = require('./jest.config.js');

/** @type {import('jest').Config} */
module.exports = {
  ...base,
  testMatch: ['**/*.cluster.spec.ts'],
  testPathIgnorePatterns: ['/node_modules/'],
};
