/** Options of the shared pool with a fair share. */
export interface FairShareOptions {
  /** Key prefix: `<prefix>:<pool>` and the internal `<prefix>~w:<pool>`, `<prefix>~x:<pool>`. */
  readonly prefix: string;
  /** Redis Cluster: the prefix must carry a hash tag (three keys of one script). By default taken from the client. */
  readonly cluster?: boolean;
}
