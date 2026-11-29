import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

import { QueueKeys } from 'bullmq';

import { BULLMQ_KEYS } from './constants/bullmq-keys.constant';

/**
 * The cleanup key vocabulary against `QueueKeys` of the INSTALLED BullMQ: in the
 * `test:oldest` run `bullmq` is replaced by the lower bound, in `test:latest` it is the latest.
 * BullMQ's own `Queue.removeOrphanedJobs` (5.72+) is built on `QueueKeys` too:
 * a key missing from the vocabulary would be taken by the cleanup for a job hash.
 */
describe('BULLMQ_KEYS against QueueKeys of the installed BullMQ', () => {
  const keys = Object.keys(new QueueKeys('bull').getKeys('q')).filter((key) => key !== '');

  it('the sample did not degenerate', () => {
    expect(keys.length).toBeGreaterThanOrEqual(15);
  });

  it('every BullMQ queue key is internal in the vocabulary', () => {
    expect(keys.filter((key) => !BULLMQ_KEYS.INTERNAL.includes(key as never))).toEqual([]);
  });

  it('internal vocabulary entries beyond QueueKeys are only the metrics:* key space (QueueKeys does not have it)', () => {
    expect(BULLMQ_KEYS.INTERNAL.filter((key) => !keys.includes(key))).toEqual(['metrics']);
  });

  it('every status index of the vocabulary is a BullMQ key', () => {
    const statuses = [
      ...BULLMQ_KEYS.ZSET_STATUSES,
      ...BULLMQ_KEYS.LIST_STATUSES,
      ...BULLMQ_KEYS.SET_STATUSES,
    ];
    expect(statuses.filter((status) => !keys.includes(status))).toEqual([]);
  });
});

/**
 * Per-job keys the cleanup deletes together with an orphan hash are exactly
 * the set of `removeJobKeys.lua` of the INSTALLED BullMQ (its own job
 * deletion). A key beyond it — we would delete what BullMQ does not delete; a key
 * missing from the vocabulary — it would stay as a tail of a deleted orphan.
 */
describe('AUX_SUFFIXES_DELETED_WITH_JOB against removeJobKeys.lua of the installed BullMQ', () => {
  const pkg = process.env.BULLMQ_UNDER_TEST ?? 'bullmq';
  const lua = readFileSync(
    join(dirname(require.resolve(`${pkg}/package.json`)), 'dist/cjs/commands/includes/removeJobKeys.lua'),
    'utf8',
  );
  const suffixes = [...lua.matchAll(/jobKey \.\. ':([a-z-]+)'/g)].map((match) => match[1]);

  it('the sample did not degenerate', () => {
    expect(suffixes.length).toBeGreaterThanOrEqual(5);
  });

  it('the suffix sets match', () => {
    expect([...BULLMQ_KEYS.AUX_SUFFIXES_DELETED_WITH_JOB].sort()).toEqual([...suffixes].sort());
  });
});
