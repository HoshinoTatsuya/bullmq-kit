/** The signal reason of a job aborted by the Worker shutdown deadline. */
export class ShutdownDeadlineError extends Error {
  public constructor(deadlineMs: number) {
    super(`Worker shutdown: the job did not finish within ${deadlineMs} ms — aborted`);
    this.name = ShutdownDeadlineError.name;
  }
}
