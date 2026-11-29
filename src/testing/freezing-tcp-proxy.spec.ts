import { connect, createServer, type Server, type Socket } from 'node:net';

import { FreezingTcpProxy } from './freezing-tcp-proxy';

/**
 * A frozen proxy lets no bytes through even if the target cleared its buffer
 * in the meantime: `pipe()` on the target's `drain` event resumed the
 * paused source by itself, and the "frozen" network kept transmitting.
 */
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const TOTAL = 32 * 1024 * 1024;

describe('FreezingTcpProxy', () => {
  let upstream: Server;
  let accepted: Socket | undefined;
  let received = 0;

  beforeEach(async () => {
    received = 0;
    upstream = createServer((socket) => {
      accepted = socket;
      // The target does not read at first: the proxy's buffer to it fills up, pipe waits for drain.
      socket.pause();
      socket.on('data', (chunk) => {
        received += chunk.length;
      });
    });
    await new Promise<void>((resolve) => upstream.listen(0, '127.0.0.1', resolve));
  });
  afterEach(async () => {
    accepted?.destroy();
    await new Promise<void>((resolve) => upstream.close(() => resolve()));
  });

  const settled = async () => {
    // Wait until the byte flow stops (or 5 s).
    let last = -1;
    for (let i = 0; i < 50 && last !== received; i += 1) {
      last = received;
      await sleep(100);
    }
  };

  it('after freeze a target that cleared its buffer gets no new bytes; after thaw it gets everything', async () => {
    const address = upstream.address();
    if (address === null || typeof address === 'string') {
      throw new Error('no port');
    }
    const proxy = await FreezingTcpProxy.start('127.0.0.1', address.port);
    const client = connect(proxy.port, '127.0.0.1');
    client.on('error', () => undefined);
    try {
      await new Promise<void>((resolve) => client.once('connect', () => resolve()));
      client.write(Buffer.alloc(TOTAL, 1));
      await sleep(300);
      proxy.freeze();
      accepted?.resume();
      await settled();
      const duringFreeze = received;
      // No more got through than was already in the buffers before the freeze.
      expect(duringFreeze).toBeLessThan(TOTAL / 2);

      proxy.thaw();
      for (let i = 0; i < 100 && received < TOTAL; i += 1) {
        await sleep(50);
      }
      expect(received).toBe(TOTAL);
    } finally {
      client.destroy();
      await proxy.close();
    }
  }, 20_000);
});
