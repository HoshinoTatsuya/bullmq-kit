import { INSPECT_STATUSES } from './inspect-statuses.constant';
import type { QueueHealth } from './queue-health.type';

/**
 * An inspector snapshot as Prometheus exposition text (without depending on a
 * metrics client): serve it from `/metrics` as is or move it into your own registry.
 * Unknown (`null`) values are not emitted: "zero" and "not measured" are different answers.
 */
export function toPrometheus(health: readonly QueueHealth[], metricPrefix = 'bullmq_queue'): string {
  // A label value in the exposition format: `\`, `"` and newline are escaped.
  const label = (value: string): string =>
    value.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
  const lines: string[] = [];
  const metric = (name: string, help: string, type: 'gauge' | 'counter', rows: Array<[string, number]>) => {
    if (rows.length === 0) {
      return;
    }
    lines.push(`# HELP ${metricPrefix}_${name} ${help}`, `# TYPE ${metricPrefix}_${name} ${type}`);
    for (const [labels, value] of rows) {
      lines.push(`${metricPrefix}_${name}{${labels}} ${value}`);
    }
  };
  const queue = (item: QueueHealth) => `queue="${label(item.prefix)}"`;
  metric(
    'jobs',
    'Jobs in the status index.',
    'gauge',
    health.flatMap((item) =>
      INSPECT_STATUSES.map((status): [string, number] => [
        `${queue(item)},state="${status}"`,
        item.counts[status],
      ]),
    ),
  );
  metric(
    'paused',
    'The queue is paused (1) or not (0).',
    'gauge',
    health.map((item) => [queue(item), item.paused ? 1 : 0]),
  );
  metric(
    'unexpected_type_keys',
    'Status indexes of the wrong type (not read; their count does not mean "empty").',
    'gauge',
    health.map((item) => [queue(item), item.unexpectedTypes.length]),
  );
  metric(
    'stuck_active',
    'Active jobs without a lock (the lock expired).',
    'gauge',
    health.map((item) => [queue(item), item.stuckActive.count]),
  );
  metric(
    'oldest_wait_age_seconds',
    'Age of the oldest waiting job.',
    'gauge',
    health.flatMap((item) =>
      item.oldestWaitAgeMs === null ? [] : [[queue(item), item.oldestWaitAgeMs / 1000]],
    ),
  );
  metric(
    'delayed_overdue_seconds',
    'How late the earliest delayed job is in waking up.',
    'gauge',
    health.flatMap((item) =>
      item.delayedOverdueMs === null ? [] : [[queue(item), item.delayedOverdueMs / 1000]],
    ),
  );
  metric(
    'orphans',
    'Orphans (cleanup in dryRun).',
    'gauge',
    health.flatMap((item) => (item.orphans === null ? [] : [[queue(item), item.orphans]])),
  );
  return lines.length === 0 ? '' : `${lines.join('\n')}\n`;
}
