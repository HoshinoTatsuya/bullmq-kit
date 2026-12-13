import type { LineSummary } from '../group-concurrency/line-summary.type';

/**
 * Line totals (`GroupConcurrency.lineSummary`) as Prometheus exposition text, separate from
 * `toPrometheus` so that its input type stays as it is. Gauges `<prefix>_groups`, `_parked`,
 * `_in_transit`, `_oldest_age_seconds` (omitted when no line has an entry: "no age" is not "age 0"),
 * `_longest`, `_sampled_groups` (less than `_groups` when `maxGroups` capped the read), `_paused_groups`
 * and `_oldest_pause_age_seconds` (omitted when no group is paused). No per-group
 * labels: group names are external input. `labels` (e.g. `{ prefix: 'myapp:slots' }`) are added to every
 * line and escaped.
 */
export function lineToPrometheus(
  summary: LineSummary,
  metricPrefix = 'bullmq_kit_line',
  labels: Readonly<Record<string, string>> = {},
): string {
  const labelValue = (value: string): string =>
    value.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
  const rendered = Object.entries(labels)
    .map(([name, value]) => `${name}="${labelValue(value)}"`)
    .join(',');
  const suffix = rendered === '' ? '' : `{${rendered}}`;
  const rows: Array<[string, string, number | null]> = [
    ['groups', 'Groups that have a line.', summary.groups],
    ['sampled_groups', 'Groups read for the totals.', summary.sampled],
    ['parked', 'Entries in the lines read (parked and woken).', summary.parked],
    ['in_transit', 'Woken entries whose job has not taken its slot yet.', summary.inTransit],
    [
      'oldest_age_seconds',
      'How long the oldest head has been in its line.',
      summary.oldestAgeMs === null ? null : summary.oldestAgeMs / 1000,
    ],
    ['longest', 'The longest line read.', summary.longest],
    ['paused_groups', 'Groups of the prefix paused now.', summary.pausedGroups],
    [
      'oldest_pause_age_seconds',
      'How long the oldest live pause of the prefix has lasted (a forgotten pause keeps growing).',
      summary.oldestPauseAgeMs === null ? null : summary.oldestPauseAgeMs / 1000,
    ],
  ];
  const lines = rows.flatMap(([name, help, value]) =>
    value === null
      ? []
      : [
          `# HELP ${metricPrefix}_${name} ${help}`,
          `# TYPE ${metricPrefix}_${name} gauge`,
          `${metricPrefix}_${name}${suffix} ${value}`,
        ],
  );
  return `${lines.join('\n')}\n`;
}
