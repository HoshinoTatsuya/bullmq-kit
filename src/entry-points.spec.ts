/**
 * Package entry points. `bullmq` is an OPTIONAL peer: a project that only needs
 * `GroupConcurrency` installs only ioredis, and the root entry point must load without
 * bullmq. That is why `acquireOrDelay` lives in the entry point `@hoshinotatsuya/bullmq-kit/bullmq`
 * and is not re-exported from the root. Without Redis: the `bullmq` module itself is replaced —
 * loading it throws, and it is visible which entry point pulls it in.
 */
describe('package entry points', () => {
  const forbidBullmq = () => {
    jest.doMock('bullmq', () => {
      throw new Error('bullmq loaded');
    });
  };

  it('the root entry point loads without bullmq and does not expose acquireOrDelay', () => {
    jest.isolateModules(() => {
      forbidBullmq();
      const root = require('./index') as Record<string, unknown>;
      expect(typeof root.GroupConcurrency).toBe('function');
      expect(root).not.toHaveProperty('acquireOrDelay');
    });
  });

  // Control of the substitution: the /bullmq entry point really loads bullmq, that is,
  // the green test above is not a consequence of the substitution not working.
  it('the /bullmq entry point loads bullmq', () => {
    jest.isolateModules(() => {
      forbidBullmq();
      expect(() => require('./bullmq')).toThrow('bullmq loaded');
    });
  });
});
