import { copyToDeadLetter } from './copy-to-dead-letter';
import type { FailedJob } from './failed-job.type';

/** Which failures count as final, without Redis: the state and the Worker's in-memory finishedOn. */
const job = (state: string, finishedOn: number | undefined): FailedJob => ({
  id: 'j1',
  name: 'n',
  data: {},
  opts: {},
  queueName: 'q',
  attemptsMade: 1,
  finishedOn,
  getState: async () => state,
});

describe('copyToDeadLetter: finality', () => {
  it.each([
    ['failed', 5, 1],
    ['failed', undefined, 1],
    ['unknown', 5, 1],
    ['unknown', undefined, 0],
    ['waiting', undefined, 0],
    ['delayed', undefined, 0],
    ['prioritized', undefined, 0],
  ] as const)('state %s, finishedOn %s: %i copies', async (state, finishedOn, copies) => {
    const added: unknown[] = [];
    await copyToDeadLetter(job(state, finishedOn), new Error('x'), {
      add: async (_name, data) => {
        added.push(data);
      },
    });
    expect(added).toHaveLength(copies);
  });
});
