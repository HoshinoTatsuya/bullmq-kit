import type { SlotSubscriber } from './slot-subscriber.type';

/**
 * Subscriptions of slot waiters: one channel per group, one subscription per channel per
 * process, no matter how many waiters it has. The subscription comes BEFORE the first acquire
 * attempt: otherwise a publish between the refusal and the subscription would be lost.
 */
export class SlotWaiters {
  private readonly _listeners = new Map<string, Set<(message: string) => void>>();
  private readonly _subscribed = new Map<string, Promise<unknown>>();

  public constructor(private readonly _subscriber: SlotSubscriber) {
    _subscriber.on('message', (channel, message) => {
      for (const listener of this._listeners.get(channel) ?? []) {
        listener(message);
      }
    });
  }

  /** Listen to the channel; the answer is an unsubscribe function (the last one to leave removes the channel subscription). */
  public async listen(channel: string, listener: (message: string) => void): Promise<() => Promise<void>> {
    let listeners = this._listeners.get(channel);
    if (listeners === undefined) {
      listeners = new Set();
      this._listeners.set(channel, listeners);
      this._subscribed.set(channel, this._subscriber.subscribe(channel));
    }
    listeners.add(listener);
    const own = listeners;
    try {
      await this._subscribed.get(channel);
    } catch (error) {
      // A subscription failure is not cached: the next listener of the channel
      // subscribes anew instead of getting the same failure forever.
      own.delete(listener);
      if (own.size === 0 && this._listeners.get(channel) === own) {
        this._listeners.delete(channel);
        this._subscribed.delete(channel);
      }
      throw error;
    }
    return async () => {
      own.delete(listener);
      if (own.size === 0 && this._listeners.get(channel) === own) {
        this._listeners.delete(channel);
        this._subscribed.delete(channel);
        await this._subscriber.unsubscribe(channel).catch(() => undefined);
      }
    };
  }
}
