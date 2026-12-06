// End-to-end latency from per-change timelines (timeline.ts). Pure, so it is unit-tested
// with hand-built changes (latency.test.ts).
//
// Both metrics start at the generator's source.commit entry: the host clock just after
// COMMIT returned. They end on the same host clock, so no clock skew between containers
// and the host enters them:
// - visible: the first write that changed the destination row (dest.applied, "applied").
//   From then on a reader of the replica sees the change.
// - done: the first offset commit (consumer.committed). From then on the change is not
//   redelivered.
// They differ by the offset commit's duration, and by more when a change was retried.
import type { Change } from './timeline.ts';

export interface Summary {
  count: number;
  min: number;
  p50: number;
  p95: number;
  max: number;
}

export interface LatencyReport {
  /** Changes with a generator commit, i.e. a known start time. */
  measured: number;
  /** Changes without one (snapshot reads, changes made outside the generator). */
  noStart: number;
  visible: Summary | null;
  /** Measured changes with no applied write: skipped as stale, or not written (yet). */
  notVisible: number;
  done: Summary | null;
  /** Measured changes whose offset wasn't committed (yet). */
  notDone: number;
  /** Measured changes delivered to the consumer more than once. */
  retried: number;
}

/**
 * Nearest-rank percentile: the value at rank ceil(p/100 * n) of the sorted values, so the
 * result is always an observed value. With fewer than 20 values, p95 is the maximum.
 */
export function percentile(sorted: readonly number[], p: number): number {
  if (sorted.length === 0) throw new Error('percentile of no values');
  const rank = Math.max(1, Math.ceil((p / 100) * sorted.length));
  return sorted[rank - 1]!;
}

export function summarize(values: readonly number[]): Summary | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return {
    count: sorted.length,
    min: sorted[0]!,
    p50: percentile(sorted, 50),
    p95: percentile(sorted, 95),
    max: sorted[sorted.length - 1]!,
  };
}

export function latencyReport(changes: readonly Change[]): LatencyReport {
  const visible: number[] = [];
  const done: number[] = [];
  let measured = 0;
  let retried = 0;

  for (const change of changes) {
    const start = change.generatorCommitAt;
    if (start === undefined) continue;
    measured++;
    if (change.attempts.length > 1) retried++;

    // Attempts are in delivery order, so the first match is the earliest.
    const applied = change.attempts.find((a) => a.result === 'applied' && a.appliedAt !== undefined);
    if (applied) visible.push(applied.appliedAt! - start);
    const committed = change.attempts.find((a) => a.committedAt !== undefined);
    if (committed) done.push(committed.committedAt! - start);
  }

  return {
    measured,
    noStart: changes.length - measured,
    visible: summarize(visible),
    notVisible: measured - visible.length,
    done: summarize(done),
    notDone: measured - done.length,
    retried,
  };
}

/** One step of a change's path, timed on the first delivery's timestamps. */
export interface HopSpan {
  from: string;
  to: string;
  /**
   * The clocks of the two timestamps; different clocks add their offset to the span. "VM" is
   * Docker's VM: source-db and Connect share its clock, as all containers share their kernel's.
   */
  clocks: string;
  summary: Summary | null;
}

type Times = Partial<Record<'wal' | 'debezium' | 'kafka' | 'received' | 'applied' | 'committed', number>>;

const HOPS: { from: keyof Times; to: keyof Times; label: [string, string]; clocks: string }[] = [
  { from: 'wal', to: 'debezium', label: ['WAL commit', 'Debezium'], clocks: 'VM' },
  { from: 'debezium', to: 'kafka', label: ['Debezium', 'Kafka record'], clocks: 'VM' },
  { from: 'kafka', to: 'received', label: ['Kafka record', 'consumer received'], clocks: 'VM → host' },
  { from: 'received', to: 'applied', label: ['consumer received', 'written'], clocks: 'host' },
  { from: 'applied', to: 'committed', label: ['written', 'offset committed'], clocks: 'host' },
];

/**
 * Where the time goes, per step, for the changes latencyReport measures. Uses each change's
 * first delivery: a redelivery's steps would mix in the time it waited to be redelivered.
 */
export function hopBreakdown(changes: readonly Change[]): HopSpan[] {
  const spans = HOPS.map(() => [] as number[]);
  for (const change of changes) {
    const first = change.attempts[0];
    if (change.generatorCommitAt === undefined || !first) continue;
    const times: Times = {
      wal: change.sourceTsMs,
      debezium: first.debeziumTsMs,
      kafka: first.kafkaTimestampMs,
      received: first.receivedAt,
      applied: first.appliedAt,
      committed: first.committedAt,
    };
    HOPS.forEach(({ from, to }, i) => {
      const a = times[from];
      const b = times[to];
      if (a !== undefined && b !== undefined) spans[i]!.push(b - a);
    });
  }
  return HOPS.map(({ label, clocks }, i) => ({ from: label[0], to: label[1], clocks, summary: summarize(spans[i]!) }));
}
