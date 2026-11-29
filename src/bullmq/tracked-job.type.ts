/**
 * A job — what shutdown tracking needs: the id and (if present) a return to the queue via
 * `moveToDelayed`, with which a job taken after the shutdown began
 * is handed back untouched.
 */
export type TrackedJob = {
  readonly id?: string | undefined;
  moveToDelayed?(timestamp: number, token?: string): Promise<void>;
};
