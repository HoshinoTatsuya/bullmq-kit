/** Group rate options. */
export interface GroupRateLimitOptions {
  /**
   * Bucket key prefix: `<prefix>:<group>`. Each system has its own. In Redis
   * Cluster one call uses one key, a hash tag is not required.
   */
  readonly prefix: string;
}
