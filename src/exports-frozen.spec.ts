import * as entry1 from './bullmq/index';
import { deepFreeze } from './deep-freeze';
import * as entry0 from './index';
import * as entry3 from './inspect/index';
import * as entry2 from './orphan-cleanup/index';

/**
 * Every exported object value is deeply frozen: otherwise any
 * dependency of the consumer could rewrite the package vocabulary for the whole process.
 * Set and Map are always a violation (`Object.freeze` does not prevent `add`).
 */
const ENTRIES: ReadonlyArray<readonly [string, Record<string, unknown>]> = [
  ['.', entry0 as Record<string, unknown>],
  ['./bullmq', entry1 as Record<string, unknown>],
  ['./orphan-cleanup', entry2 as Record<string, unknown>],
  ['./inspect', entry3 as Record<string, unknown>],
];

const unfrozen = (value: unknown, path: string, seen: Set<unknown>): string[] => {
  if (typeof value !== 'object' || value === null || seen.has(value)) {
    return [];
  }
  seen.add(value);
  const own = Object.isFrozen(value) && !(value instanceof Set) && !(value instanceof Map) ? [] : [path];
  return own.concat(...Object.entries(value).map(([key, inner]) => unfrozen(inner, `${path}.${key}`, seen)));
};

describe('exported values are frozen', () => {
  it.each(ENTRIES)('entry point %s: vocabularies and arrays are frozen deeply', (_entry, api) => {
    const values = Object.entries(api).filter(([, value]) => typeof value === 'object' && value !== null);
    expect(values.flatMap(([name, value]) => unfrozen(value, name, new Set()))).toEqual([]);
  });

  it('the sample did not degenerate: there are objects in at least one entry point', () => {
    const objects = ENTRIES.flatMap(([, api]) =>
      Object.values(api).filter((value) => typeof value === 'object' && value !== null),
    );
    expect(objects.length).toBeGreaterThanOrEqual(5);
  });

  it('deepFreeze: nested objects and arrays; a regex with g, Set and Map are refused', () => {
    const value = { list: ['a', { deep: [1] }], nested: { flag: true } };
    deepFreeze(value);
    expect([value, value.list, value.list[1], value.nested].every((item) => Object.isFrozen(item))).toBe(
      true,
    );
    expect(() => deepFreeze({ pattern: /x/g })).toThrow('flag g');
    expect(() => deepFreeze({ names: new Set(['a']) })).toThrow('Set');
    expect(() => deepFreeze({ byName: new Map() })).toThrow('Map');
    expect(() => deepFreeze({ pattern: /x/i })).not.toThrow();
  });

  it('deepFreeze: a cycle in a vocabulary does not lead to infinite recursion, and everything in it is frozen', () => {
    const cyclic: { name: string; self?: unknown; nested: { back?: unknown } } = { name: 'a', nested: {} };
    cyclic.self = cyclic;
    cyclic.nested.back = cyclic;
    expect(() => deepFreeze(cyclic)).not.toThrow();
    expect(Object.isFrozen(cyclic) && Object.isFrozen(cyclic.nested)).toBe(true);
  });
});
