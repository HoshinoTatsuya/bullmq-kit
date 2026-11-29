import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import { BULLMQ_SUPPORTED_VERSIONS } from './constants/bullmq-supported-versions.constant';
import { unsupportedBullmqVersion } from './unsupported-bullmq-version';

describe('unsupportedBullmqVersion', () => {
  it.each([
    ['bullmq:5.72.0', null],
    ['bullmq:5.72.1', null],
    ['bullmq:5.80.0-beta.1', null],
    ['bullmq:5.81.0', null],
    ['bullmq:5.81.99', null],
    ['bullmq:5.81.3+build.7', null],
    ['bullmq:5.72.0-beta.1', 'is older than the tested'],
    ['bullmq:5.71.9', 'is older than the tested'],
    ['bullmq:5.9.99', 'is older than the tested'],
    ['bullmq:5.82.0', 'is newer than the last tested minor'],
    ['bullmq:5.82.0-beta.1', 'is newer than the last tested minor'],
    ['bullmq:5.100.0', 'is newer than the last tested minor'],
    ['bullmq:6.0.0', null],
    ['bullmq:6.3.4', null],
    ['bullmq:6.7.7', null],
    ['bullmq:6.7.99', null],
    ['bullmq:6.0.0-beta.1', 'is older than the tested'],
    ['bullmq:6.8.0', 'is newer than the last tested minor'],
    ['bullmq:6.8.0-beta.1', 'is newer than the last tested minor'],
    ['bullmq:4.99.0', 'major'],
    ['bullmq:7.0.0', 'major'],
    ['bullmq:7.0.0-beta.1', 'major'],
    ['bullmq:5.x', 'cannot be parsed'],
    ['bullmq:5.81.3-', 'cannot be parsed'],
    ['5.81.3', 'is not BullMQ'],
    ['', 'no BullMQ version'],
    [null, 'no BullMQ version'],
  ] as const)('%p → %p', (raw, reason) => {
    const verdict = unsupportedBullmqVersion(raw);
    if (reason === null) {
      expect(verdict).toBeNull();
    } else {
      expect(verdict).toContain(reason);
    }
  });

  const installed = (alias: string): number[] => {
    const { version } = JSON.parse(
      readFileSync(join(__dirname, '..', '..', 'node_modules', alias, 'package.json'), 'utf8'),
    ) as { version: string };
    return version.split('.').map(Number);
  };
  const rangeOf = (major: number) => {
    const range = BULLMQ_SUPPORTED_VERSIONS.RANGES.find((candidate) => candidate.MIN[0] === major);
    if (range === undefined) {
      throw new Error(`no range for major ${major}`);
    }
    return range;
  };

  /**
   * Each bound of each major is a version the suite really runs
   * against (devDependency aliases and the `test:*` runs): the lower one in full,
   * the upper one by minor (patches within it are accepted). A devDependency was bumped
   * (a new minor may have brought an internal key) — red until the bound is
   * raised after a green run of the suite.
   */
  it.each([
    ['bullmq-oldest', 5, 'MIN'],
    ['bullmq-5', 5, 'MAX_MINOR'],
    ['bullmq-6-oldest', 6, 'MIN'],
    ['bullmq', 6, 'MAX_MINOR'],
  ] as const)('%s — bound %s.%s', (alias, major, bound) => {
    const version = installed(alias);
    expect(version[0]).toBe(major);
    const range = rangeOf(major);
    if (bound === 'MIN') {
      expect([...range.MIN]).toEqual(version);
    } else {
      expect([...range.MAX_MINOR]).toEqual(version.slice(0, 2));
    }
  });

  it('there are exactly as many ranges as majors the suite tests (a new major only with runs on it)', () => {
    expect(BULLMQ_SUPPORTED_VERSIONS.RANGES.map((range) => range.MIN[0])).toEqual([5, 6]);
    for (const range of BULLMQ_SUPPORTED_VERSIONS.RANGES) {
      expect(range.MAX_MINOR[0]).toBe(range.MIN[0]);
    }
  });
});
