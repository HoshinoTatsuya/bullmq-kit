/** The subset of the ioredis client that the group cap needs. */
export interface GroupConcurrencyRedis {
  eval(script: string, numKeys: number, ...args: (string | number)[]): Promise<unknown>;
}
