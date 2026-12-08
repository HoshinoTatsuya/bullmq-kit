import { compareVersionParts as compare } from './compare-version-parts';
import { BULLMQ_SUPPORTED_VERSIONS as SUPPORTED } from './constants/bullmq-supported-versions.constant';
import { SEMVER_PATTERN as VERSION } from './constants/semver-pattern.constant';

/**
 * Why a queue with this `meta.version` value must not be cleaned; `null` —
 * the version is supported. No field or an unparsable one is a refusal too: "could not
 * determine" does not mean "familiar layout".
 *
 * A prerelease is lower than its release (semver): `5.72.0-beta.1` is before 5.72.0, that is,
 * outside the tested range. Inside the range a prerelease is accepted.
 */
export function unsupportedBullmqVersion(raw: unknown): string | null {
  if (typeof raw !== 'string' || raw === '') {
    return 'the queue meta has no BullMQ version (the queue was not created by new Queue, meta was deleted, the prefix is mistyped, or the queue is not kept in Redis, as on the PostgreSQL backend of BullMQ 6)';
  }
  if (!raw.startsWith(SUPPORTED.META_PREFIX)) {
    return `meta.version "${raw}" is not BullMQ`;
  }
  const match = VERSION.exec(raw.slice(SUPPORTED.META_PREFIX.length));
  if (match === null) {
    return `meta.version "${raw}" cannot be parsed`;
  }
  const version = [Number(match[1]), Number(match[2]), Number(match[3])];
  const shown = raw.slice(SUPPORTED.META_PREFIX.length);
  const range = SUPPORTED.RANGES.find((candidate) => candidate.MIN[0] === version[0]);
  if (range === undefined) {
    const majors = SUPPORTED.RANGES.map((candidate) => candidate.MIN[0]).join(', ');
    return `BullMQ ${shown}: major ${version[0]} is not tested (tested: ${majors})`;
  }
  const toMin = compare(version, range.MIN);
  if (toMin < 0 || (toMin === 0 && match[4] !== undefined)) {
    return `BullMQ ${shown} is older than the tested ${range.MIN.join('.')}`;
  }
  if (compare(version.slice(0, 2), range.MAX_MINOR) > 0) {
    return `BullMQ ${shown} is newer than the last tested minor ${range.MAX_MINOR.join('.')}: the cleanup does not know its key layout`;
  }
  return null;
}
