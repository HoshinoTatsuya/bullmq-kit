/**
 * A subscriber connection for waiting for a slot (`acquireWaiting`): a SEPARATE
 * ioredis connection (`redis.duplicate()`) — in subscribe mode a connection
 * accepts no other commands. The ioredis client itself fits.
 */
export interface SlotSubscriber {
  subscribe(...channels: string[]): Promise<unknown>;
  unsubscribe(...channels: string[]): Promise<unknown>;
  on(event: 'message', listener: (channel: string, message: string) => void): unknown;
}
