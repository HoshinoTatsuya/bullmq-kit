/**
 * The ioredis client `keyPrefix` (both `Redis` and `Cluster` keep it in
 * `options.keyPrefix`): ioredis prepends it to command keys and to script
 * `KEYS`, but not to keys the script builds itself. An empty string means none.
 */
export function clientKeyPrefix(client: unknown): string {
  const prefix = (client as { options?: { keyPrefix?: unknown } } | null)?.options?.keyPrefix;
  return typeof prefix === 'string' ? prefix : '';
}
