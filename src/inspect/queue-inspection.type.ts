import type { QueueHealth } from './queue-health.type';

/**
 * One queue's result of `QueueInspector.inspectSettled`: its health, or the error its snapshot failed with
 * (the other queues are not affected). A failed orphan count does not reject the queue: its health comes
 * with `orphans: null` and the reason in `orphansNote`.
 */
export type QueueInspection =
  | { readonly prefix: string; readonly status: 'fulfilled'; readonly health: QueueHealth }
  | { readonly prefix: string; readonly status: 'rejected'; readonly error: unknown };
