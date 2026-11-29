import { connect, createServer, type Server, type Socket } from 'node:net';

/**
 * A TCP proxy that can FREEZE: bytes stop flowing, sockets stay open.
 * This is not a disconnect (the Redis client answers a disconnect with an error and a reconnect) but
 * what a process sees with a hung node, lost packets, a half-open
 * connection: commands go into the socket and never come back, and neither
 * `maxRetriesPerRequest: null` nor the ioredis defaults produce a refusal.
 *
 * `freeze()` pauses reading on both ends: data accumulates in the kernel
 * buffers, as with a real loss of connectivity, and goes out at once after `thaw()`.
 */
export class FreezingTcpProxy {
  private readonly _server: Server;
  private readonly _sockets = new Set<Socket>();
  private _frozen = false;

  private constructor(
    private readonly _upstreamHost: string,
    private readonly _upstreamPort: number,
  ) {
    this._server = createServer((client) => this._pipe(client));
  }

  /** A proxy on a free 127.0.0.1 port to `host:port`. */
  public static async start(host: string, port: number): Promise<FreezingTcpProxy> {
    const proxy = new FreezingTcpProxy(host, port);
    await new Promise<void>((resolve) => proxy._server.listen(0, '127.0.0.1', resolve));
    return proxy;
  }

  public get port(): number {
    const address = this._server.address();
    if (address === null || typeof address === 'string') {
      throw new Error('the proxy is not listening on a TCP port');
    }
    return address.port;
  }

  public freeze(): void {
    this._frozen = true;
    for (const socket of this._sockets) {
      socket.pause();
    }
  }

  public thaw(): void {
    this._frozen = false;
    for (const socket of this._sockets) {
      socket.resume();
    }
  }

  public async close(): Promise<void> {
    for (const socket of this._sockets) {
      socket.destroy();
    }
    await new Promise<void>((resolve) => this._server.close(() => resolve()));
  }

  /**
   * Moving bytes with backpressure — without `pipe()`: on the target's `drain` it
   * resumes the source by itself, including a frozen one, and the "frozen" network
   * would keep transmitting as soon as the target cleared its buffer.
   */
  private _forward(from: Socket, to: Socket): void {
    from.on('data', (chunk) => {
      if (!to.write(chunk)) {
        from.pause();
        to.once('drain', () => {
          if (!this._frozen) {
            from.resume();
          }
        });
      }
    });
    from.on('end', () => to.end());
  }

  private _pipe(client: Socket): void {
    const upstream = connect(this._upstreamPort, this._upstreamHost);
    for (const socket of [client, upstream]) {
      this._sockets.add(socket);
      socket.on('error', () => undefined);
      socket.on('close', () => this._sockets.delete(socket));
      if (this._frozen) {
        socket.pause();
      }
    }
    this._forward(client, upstream);
    this._forward(upstream, client);
    client.on('close', () => upstream.destroy());
    upstream.on('close', () => client.destroy());
  }
}
