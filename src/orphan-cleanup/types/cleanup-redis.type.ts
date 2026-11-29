/** The part of an ioredis pipeline the cleanup needs. `evalsha` — if present, scripts go by SHA. */
export interface CleanupPipeline {
  eval(script: string, numKeys: number, ...args: (string | number)[]): CleanupPipeline;
  evalsha?(sha: string, numKeys: number, ...args: (string | number)[]): CleanupPipeline;
  exec(): Promise<Array<[Error | null, unknown]> | null>;
}

/** The client used to walk the key space (in a cluster — a node). */
export interface CleanupScanner {
  scan(
    cursor: string,
    match: 'MATCH',
    pattern: string,
    count: 'COUNT',
    n: number,
  ): Promise<[string, string[]]>;
}

export interface CleanupRedis extends CleanupScanner {
  lrange(key: string, start: number, stop: number): Promise<string[]>;
  /**
   * `stop` is a string: in ioredis 6 `zrange` does not accept a number for it (`string | Buffer`),
   * in ioredis 5 it accepts both a string and a number. A numeric `stop` in the port gave
   * TS2345 to every consumer on ioredis 6 while the runtime worked.
   */
  zrange(key: string, start: number, stop: string): Promise<string[]>;
  zcard(key: string): Promise<number>;
  /** Status list length — for the snapshot cap `maxSnapshotListSize` (finite by default). */
  llen?(key: string): Promise<number>;
  eval(script: string, numKeys: number, ...args: (string | number)[]): Promise<unknown>;
  /** If present, scripts go by SHA (the script text is not sent on every call); NOSCRIPT means a retry via eval. */
  evalsha?(sha: string, numKeys: number, ...args: (string | number)[]): Promise<unknown>;
  pipeline(): CleanupPipeline;
}
