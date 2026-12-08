// The pass/fail rules of npm run verify (checks.ts), with hand-written readings.
// The offsets and checksums mirror values read from the running pipeline.
import { describe, expect, it } from 'vitest';
import { checkChecksum, checkConnector, checkConsumerLag, checkSlot, consumerLag, type Reading } from './checks.ts';

const ok = <T>(value: T): Reading<T> => ({ ok: true, value });
const failed = (error: string): Reading<never> => ({ ok: false, error });

describe('checkConnector', () => {
  it('passes when the connector and every task are RUNNING', () => {
    const r = checkConnector(ok({ connector: { state: 'RUNNING' }, tasks: [{ id: 0, state: 'RUNNING' }] }));
    expect(r).toMatchObject({ ok: true, actual: 'connector RUNNING, task 0 RUNNING' });
  });

  it('fails when a task has FAILED even though the connector is RUNNING', () => {
    const r = checkConnector(ok({ connector: { state: 'RUNNING' }, tasks: [{ id: 0, state: 'FAILED' }] }));
    expect(r).toMatchObject({ ok: false, actual: 'connector RUNNING, task 0 FAILED' });
  });

  it('fails when the connector has no tasks', () => {
    const r = checkConnector(ok({ connector: { state: 'RUNNING' }, tasks: [] }));
    expect(r).toMatchObject({ ok: false, actual: 'connector RUNNING, no tasks' });
  });

  it('fails with the error when the status could not be read', () => {
    const r = checkConnector(failed('fetch failed'));
    expect(r).toMatchObject({ ok: false, actual: 'could not read: fetch failed' });
  });
});

describe('checkSlot', () => {
  it('passes when the slot is active, whatever its lag bytes', () => {
    const r = checkSlot(ok({ active: true, confirmedLagBytes: 300_192 }), 'debezium_orders');
    expect(r.ok).toBe(true);
    expect(r.detail).toContain('300192 B');
  });

  it('fails when no walsender is attached', () => {
    expect(checkSlot(ok({ active: false, confirmedLagBytes: 0 }), 'debezium_orders').ok).toBe(false);
  });

  it('fails when the slot does not exist', () => {
    const r = checkSlot(ok(null), 'debezium_orders');
    expect(r).toMatchObject({ ok: false, actual: 'slot debezium_orders does not exist' });
  });
});

describe('checkConsumerLag', () => {
  const ends = [{ partition: 0, high: '137' }];

  it('passes when the committed offset equals the log end offset', () => {
    const r = checkConsumerLag(ok({ ends: [{ partition: 0, high: '132' }], committed: [{ partition: 0, offset: '132' }] }), 'g');
    expect(r).toMatchObject({ ok: true, actual: 'lag 0' });
  });

  it('fails and reports the lag when the group is behind', () => {
    const r = checkConsumerLag(ok({ ends, committed: [{ partition: 0, offset: '132' }] }), 'g');
    expect(r).toMatchObject({ ok: false, actual: 'lag 5', detail: 'partition 0: end 137, committed 132, lag 5' });
  });

  // Observed: fetchOffsets for an unknown group returns an empty list, not an error.
  it('fails when the group has no committed offsets at all', () => {
    const r = checkConsumerLag(ok({ ends, committed: [] }), 'no-such-group');
    expect(r.ok).toBe(false);
    expect(r.actual).toContain('group no-such-group has no committed offset for partition 0');
  });

  it('fails when a partition reports offset -1 (no commit)', () => {
    const r = checkConsumerLag(ok({ ends, committed: [{ partition: 0, offset: '-1' }] }), 'g');
    // Not just ok: false. Taken as a commit, -1 would also fail, as "lag 138".
    expect(r).toMatchObject({ ok: false, detail: 'partition 0: end 137, no committed offset' });
  });

  it('checks every partition, not just the first', () => {
    const r = checkConsumerLag(
      ok({
        ends: [{ partition: 0, high: '10' }, { partition: 1, high: '7' }],
        committed: [{ partition: 0, offset: '10' }, { partition: 1, offset: '4' }],
      }),
      'g',
    );
    expect(r).toMatchObject({ ok: false, actual: 'lag 3' });
  });

  it('subtracts offsets beyond 2^53 exactly', () => {
    const r = checkConsumerLag(
      ok({ ends: [{ partition: 0, high: '9007199254740993' }], committed: [{ partition: 0, offset: '9007199254740992' }] }),
      'g',
    );
    expect(r.actual).toBe('lag 1');
  });

  // Observed during broker startup: fetchTopicOffsets returns -1 instead of failing.
  it('fails when the log end offset is unknown (-1), instead of reporting a negative lag', () => {
    const r = checkConsumerLag(ok({ ends: [{ partition: 0, high: '-1' }], committed: [{ partition: 0, offset: '137' }] }), 'g');
    expect(r).toMatchObject({ ok: false, actual: 'log end offset unknown for partition 0 (broker not ready?)' });
  });

  it('fails when the topic has no partitions', () => {
    expect(checkConsumerLag(ok({ ends: [], committed: [] }), 'g').ok).toBe(false);
  });
});

// The rule behind checkConsumerLag, as numbers: the dashboard shows it, verify formats it.
describe('consumerLag', () => {
  it('measures the lag per partition and in total', () => {
    const lag = consumerLag({
      ends: [{ partition: 0, high: '10' }, { partition: 1, high: '7' }],
      committed: [{ partition: 0, offset: '10' }, { partition: 1, offset: '4' }],
    });
    expect(lag).toEqual({
      kind: 'measured',
      total: 3n,
      partitions: [
        { partition: 0, end: 10n, committed: 10n, lag: 0n },
        { partition: 1, end: 7n, committed: 4n, lag: 3n },
      ],
    });
  });

  it('reports never-committed partitions instead of a lag of 0', () => {
    const lag = consumerLag({
      ends: [{ partition: 0, high: '10' }, { partition: 1, high: '7' }],
      committed: [{ partition: 0, offset: '8' }, { partition: 1, offset: '-1' }],
    });
    expect(lag).toEqual({
      kind: 'never-committed',
      missing: [1],
      partitions: [
        { partition: 0, end: 10n, committed: 8n, lag: 2n },
        { partition: 1, end: 7n, committed: null, lag: null },
      ],
    });
  });

  it('treats a group with no entries at all as never committed', () => {
    expect(consumerLag({ ends: [{ partition: 0, high: '5' }], committed: [] })).toMatchObject({ kind: 'never-committed', missing: [0] });
  });

  it('reports an unknown log end offset', () => {
    expect(consumerLag({ ends: [{ partition: 2, high: '-1' }], committed: [] })).toEqual({ kind: 'end-unknown', partition: 2 });
  });

  it('reports a topic without partitions', () => {
    expect(consumerLag({ ends: [], committed: [] })).toEqual({ kind: 'no-partitions' });
  });
});

describe('checkChecksum', () => {
  const same = '41 rows, md5 109cbf12a02c1f660b610532baa1a73f';

  it('passes when both sides match', () => {
    expect(checkChecksum(ok(same), ok(same))).toMatchObject({ ok: true, actual: `both ${same}` });
  });

  it('fails when they differ and shows both values', () => {
    const r = checkChecksum(ok('42 rows, md5 aaa'), ok(same));
    expect(r).toMatchObject({ ok: false, actual: 'differ' });
    expect(r.detail).toBe(`source 42 rows, md5 aaa; destination ${same}`);
  });

  it('says which side could not be read', () => {
    expect(checkChecksum(failed('connection refused'), ok(same)).actual).toBe('could not read: source: connection refused');
    expect(checkChecksum(ok(same), failed('connection refused')).actual).toBe('could not read: destination: connection refused');
  });
});
