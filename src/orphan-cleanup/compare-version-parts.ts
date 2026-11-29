/** Compare numeric version parts over the length of `right`: < 0 — `left` is older, 0 — equal, > 0 — newer. */
export function compareVersionParts(left: readonly number[], right: readonly number[]): number {
  for (let i = 0; i < right.length; i += 1) {
    const difference = (left[i] as number) - (right[i] as number);
    if (difference !== 0) {
      return difference;
    }
  }
  return 0;
}
