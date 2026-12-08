/**
 * The wake ticket of a parked BullMQ job: `<queue qualified name>\n<job id>`. A newline cannot occur in
 * a queue's qualified name (`<prefix>:<name>`) that BullMQ users write by hand, and the job id comes
 * last, so `decodeParkTicket` splits at the FIRST newline and an id may contain anything.
 */
export function encodeParkTicket(queueQualifiedName: string, jobId: string): string {
  if (queueQualifiedName === '' || queueQualifiedName.includes('\n')) {
    throw new Error(
      `the queue's qualified name cannot be used in a park ticket: ${JSON.stringify(queueQualifiedName)}`,
    );
  }
  if (jobId === '') {
    throw new Error('the job has no id — a parked job could not be woken');
  }
  return `${queueQualifiedName}\n${jobId}`;
}
