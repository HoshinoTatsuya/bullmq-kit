/** The original queue for a retry from the dead-letter queue. */
export interface RetryTargetQueue {
  readonly name: string;
  getJob(id: string): Promise<
    | {
        readonly finishedOn?: number | string | null | undefined;
        getState(): Promise<string>;
        retry(state?: 'failed'): Promise<void>;
      }
    | undefined
  >;
  add(name: string, data: unknown, opts: Record<string, unknown>): Promise<unknown>;
}
