import { describe, expect, it } from 'vitest';
import { hopBreakdown, latencyReport, percentile, stepTimes, summarize } from './latency.ts';
import type { Attempt, Change } from './timeline.ts';

const T0 = Date.parse('2026-12-05T10:00:00.000Z'); // a generator commit time
const range = (from: number, to: number) => Array.from({ length: to - from + 1 }, (_, i) => from + i);

/** One delivery, `at` ms after T0: received, then written at +2 and committed at +3. */
function attempt(at: number, { result = 'applied', commit = true }: { result?: 'applied' | 'stale'; commit?: boolean } = {}): Attempt {
  return {
    partition: 0, offset: '47', receivedAt: T0 + at, result, appliedAt: T0 + at + 2,
    ...(commit && { committedAt: T0 + at + 3, committed: '48' }),
  };
}

/** `start: null` builds a change without a generator commit (a default would replace undefined). */
const change = (attempts: Attempt[], start: number | null = T0): Change =>
  ({ table: 'orders', op: 'u', txId: '900', generatorCommitAt: start ?? undefined, attempts });

describe('percentile (nearest rank)', () => {
  it('returns observed values: rank ceil(p/100 * n)', () => {
    expect(percentile(range(1, 10), 50)).toBe(5);   // rank 5
    expect(percentile(range(1, 10), 95)).toBe(10);  // rank ceil(9.5) = 10
    expect(percentile(range(1, 20), 95)).toBe(19);  // rank 19: the first n where p95 isn't the max
    expect(percentile(range(1, 200), 95)).toBe(190);
  });

  it('gives the maximum as p95 below 20 values', () => {
    expect(percentile(range(1, 19), 95)).toBe(19);
    expect(percentile([42], 50)).toBe(42);
  });

  it('refuses an empty list', () => {
    expect(() => percentile([], 50)).toThrow('no values');
  });
});

describe('summarize', () => {
  it('sorts a copy, leaving the input as it was', () => {
    const values = [300, 100, 200];
    expect(summarize(values)).toEqual({ count: 3, min: 100, p50: 200, p95: 300, max: 300 });
    expect(values).toEqual([300, 100, 200]);
  });

  it('is null for no values', () => {
    expect(summarize([])).toBeNull();
  });
});

describe('latencyReport', () => {
  it('measures visible to the write and done to the offset commit, both from the generator commit', () => {
    const report = latencyReport([change([attempt(500)]), change([attempt(700)])]);

    expect(report).toMatchObject({ measured: 2, noStart: 0, notVisible: 0, notDone: 0, retried: 0 });
    expect(report.visible).toEqual({ count: 2, min: 502, p50: 502, p95: 702, max: 702 });
    expect(report.done).toEqual({ count: 2, min: 503, p50: 503, p95: 703, max: 703 });
  });

  it('takes visible from the first attempt and done from the redelivery after a crash before the commit', () => {
    const crashed = change([attempt(500, { commit: false }), attempt(60_000, { result: 'stale' })]);

    const report = latencyReport([crashed]);

    expect(report.visible?.max).toBe(502);    // the row changed on the first attempt
    expect(report.done?.max).toBe(60_003);    // but it was only done after the redelivery
    expect(report.retried).toBe(1);
  });

  it('ignores a later replay that applied again, e.g. after the destination was rebuilt', () => {
    const replayed = change([attempt(500), attempt(3_600_000)]);

    const report = latencyReport([replayed]);

    expect(report.visible?.max).toBe(502);
    expect(report.done?.max).toBe(503);
    expect(report.retried).toBe(1);
  });

  it('counts, without a latency, changes with no start, no applied write or no commit', () => {
    const report = latencyReport([
      change([attempt(500)], null),               // snapshot read or a change made by hand
      change([attempt(500, { result: 'stale' })]), // a newer change got there first
      change([attempt(500, { commit: false })]),  // written, offset not committed
      change([]),                                 // not received
    ]);

    expect(report).toMatchObject({ measured: 3, noStart: 1, notVisible: 2, notDone: 2, retried: 0 });
    expect(report.visible?.count).toBe(1);
    expect(report.done?.count).toBe(1);
  });

  it('has no summaries when nothing was measured', () => {
    expect(latencyReport([])).toEqual({
      measured: 0, noStart: 0, visible: null, notVisible: 0, done: null, notDone: 0, retried: 0,
    });
  });
});

describe('hopBreakdown', () => {
  /** A change whose WAL commit is at T0 - 5 and whose first delivery has Debezium's times. */
  const traced = (attempts: Attempt[], debeziumAt = 300, kafkaAt = 450): Change => ({
    ...change(attempts.map((a) => ({ ...a, debeziumTsMs: T0 + debeziumAt, kafkaTimestampMs: T0 + kafkaAt }))),
    sourceTsMs: T0 - 5,
  });
  const byStep = (changes: Change[]) =>
    Object.fromEntries(hopBreakdown(changes).map((h) => [`${h.from} → ${h.to}`, h.summary && [h.summary.count, h.summary.p50, h.summary.max]]));

  it('splits each change into steps, labelled with the clocks they compare', () => {
    const spans = hopBreakdown([traced([attempt(500)])]);

    expect(spans.map((h) => [h.from, h.to, h.clocks, h.summary?.p50])).toEqual([
      ['WAL commit', 'Debezium', 'VM', 305],
      ['Debezium', 'Kafka record', 'VM', 150],
      ['Kafka record', 'consumer received', 'VM → host', 50],
      ['consumer received', 'written', 'host', 2],
      ['written', 'offset committed', 'host', 1],
    ]);
  });

  it('keeps a negative span, which can only come from offsets between clocks', () => {
    expect(byStep([traced([attempt(500)], 300, 600)])['Kafka record → consumer received']).toEqual([1, -100, -100]);
  });

  it('uses the first delivery only, and skips changes without a start or a delivery', () => {
    const crashed = traced([attempt(500, { commit: false }), attempt(60_000, { result: 'stale' })]);
    const steps = byStep([crashed, { ...traced([attempt(500)]), generatorCommitAt: undefined }, change([])]);

    expect(steps['Kafka record → consumer received']).toEqual([1, 50, 50]);
    expect(steps['written → offset committed']).toBeNull(); // the first delivery never committed
  });
});

// The per-change durations behind hopBreakdown, which the dashboard shows for each change.
describe('stepTimes', () => {
  it('gives one change its duration per step, undefined where a timestamp is missing', () => {
    const c: Change = { ...change([{ ...attempt(500, { commit: false }), kafkaTimestampMs: T0 + 450 }], null), sourceTsMs: T0 - 5 };
    // No Debezium time: both steps around it are unknown. A snapshot read (no start) still has steps.
    expect(stepTimes(c)).toEqual([undefined, undefined, 50, 2, undefined]);
  });

  it('has no steps for a change that was not delivered', () => {
    expect(stepTimes(change([]))).toEqual([]);
  });
});
