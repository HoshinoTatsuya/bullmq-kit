import { lineToPrometheus } from './line-to-prometheus';

describe('lineToPrometheus', () => {
  const summary = { groups: 3, sampled: 2, parked: 7, inTransit: 1, oldestAgeMs: 2_500, longest: 5 };

  it('renders every total as a gauge, with escaped labels', () => {
    const text = lineToPrometheus(summary, 'bullmq_kit_line', { prefix: 'my"app\\slots' });
    expect(text).toContain('# TYPE bullmq_kit_line_parked gauge');
    expect(text).toContain('bullmq_kit_line_groups{prefix="my\\"app\\\\slots"} 3');
    expect(text).toContain('bullmq_kit_line_sampled_groups{prefix="my\\"app\\\\slots"} 2');
    expect(text).toContain('bullmq_kit_line_in_transit{prefix="my\\"app\\\\slots"} 1');
    expect(text).toContain('bullmq_kit_line_oldest_age_seconds{prefix="my\\"app\\\\slots"} 2.5');
    expect(text).toContain('bullmq_kit_line_longest{prefix="my\\"app\\\\slots"} 5');
    expect(text.split('\n').filter((line) => line.startsWith('bullmq_kit_line_'))).toHaveLength(6);
  });

  it('an unknown age is omitted, not rendered as 0; no labels — no braces', () => {
    const text = lineToPrometheus({ ...summary, oldestAgeMs: null });
    expect(text).not.toContain('oldest_age_seconds');
    expect(text).toContain('bullmq_kit_line_parked 7\n');
  });
});
