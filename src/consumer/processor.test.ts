// The consumer's ordering rules (processor.ts), tested with fakes for the database and the
// Kafka commit. Each fake records into one shared `calls` list, so tests can assert the
// order of writes and commits, not only that both happened.
import { readFileSync } from 'node:fs';
import { describe, expect, it, vi } from 'vitest';
import { UnmappableEventError, type Statement } from './mapping.ts';
import {
  backoffMs,
  createProcessor,
  type Message,
  type ProcessorDeps,
  type RetryDeps,
  type TopicPartitionOffset,
} from './processor.ts';

const TOPIC = 'shop.public.orders';

/** A Kafka message carrying a fixture's value, as the client delivers it (bytes, string offset). */
function message(fixture: string, offset: string): Message {
  const { value } = JSON.parse(readFileSync(new URL(`../../fixtures/debezium/${fixture}`, import.meta.url), 'utf8'));
  return { offset, timestamp: '1764000000000', value: value === null ? null : Buffer.from(JSON.stringify(value)) };
}

type Call = { query: Statement } | { commit: TopicPartitionOffset[] };

/** A processor with recording fakes. `rowCount` and the overrides decide how the fakes behave. */
function setup(overrides: Partial<ProcessorDeps> & { rowCount?: number } = {}) {
  const calls: Call[] = [];
  const deps: ProcessorDeps = {
    topic: TOPIC,
    query: vi.fn(async (statement: Statement) => {
      calls.push({ query: statement });
      return { rowCount: overrides.rowCount ?? 1 };
    }),
    commitOffsets: vi.fn(async (offsets: TopicPartitionOffset[]) => {
      calls.push({ commit: offsets });
    }),
    trace: vi.fn(),
    log: () => {},
    onFailure: vi.fn(),
    ...overrides,
  };
  return { processor: createProcessor(deps), deps, calls };
}

const commits = (calls: Call[]) => calls.filter((c) => 'commit' in c);

/** An Error as pg throws one when dest-db's host doesn't resolve (the dest-db-down test). */
const unreachable = () => Object.assign(new Error('getaddrinfo ENOTFOUND dest-db'), { code: 'ENOTFOUND' });

/**
 * Retry deps on a fake clock: sleep records its wait and moves the clock on at once, so a
 * test runs minutes of backoff in milliseconds. ENOTFOUND is the only transient error.
 */
function fakeRetry(giveUpAfterMs = 240_000): RetryDeps & { sleeps: number[] } {
  let clock = 0;
  const sleeps: number[] = [];
  return {
    sleeps,
    isTransient: (err) => (err as { code?: string }).code === 'ENOTFOUND',
    giveUpAfterMs,
    now: () => clock,
    sleep: async (ms) => {
      sleeps.push(ms);
      clock += ms;
    },
  };
}

describe('processor', () => {
  it('writes, then commits offset + 1', async () => {
    const { processor, calls, deps } = setup();

    await processor.eachMessage({ partition: 0, message: message('create.json', '7') });

    expect(calls.map((c) => Object.keys(c)[0])).toEqual(['query', 'commit']);
    expect(calls[1]).toEqual({ commit: [{ topic: TOPIC, partition: 0, offset: '8' }] });
    expect(processor.counts).toEqual({ applied: 1, stale: 0, tombstones: 0 });
    expect(deps.onFailure).not.toHaveBeenCalled();
  });

  it('commits a stale write (0 rows), so a redelivered message is not retried forever', async () => {
    const { processor, calls } = setup({ rowCount: 0 });

    await processor.eachMessage({ partition: 0, message: message('update-amount.json', '7') });

    expect(commits(calls)).toEqual([{ commit: [{ topic: TOPIC, partition: 0, offset: '8' }] }]);
    expect(processor.counts).toEqual({ applied: 0, stale: 1, tombstones: 0 });
  });

  it('commits a tombstone without writing', async () => {
    const { processor, calls, deps } = setup();

    await processor.eachMessage({ partition: 0, message: message('tombstone.json', '7') });

    expect(deps.query).not.toHaveBeenCalled();
    expect(commits(calls)).toHaveLength(1);
    expect(processor.counts).toEqual({ applied: 0, stale: 0, tombstones: 1 });
  });

  it('computes the next offset exactly beyond 2^53 (int64 offsets)', async () => {
    const { processor, calls } = setup();

    // 2^53 + 1: as a JS number this would round to 2^53, and + 1 would give the same value.
    await processor.eachMessage({ partition: 0, message: message('create.json', '9007199254740993') });

    expect(calls[1]).toEqual({ commit: [{ topic: TOPIC, partition: 0, offset: '9007199254740994' }] });
  });

  it('does not commit when the write fails, reports it once, and does not throw', async () => {
    const error = new Error('connection refused');
    const { processor, deps } = setup({ query: vi.fn().mockRejectedValue(error) });

    // Resolves rather than rejects: a throw would make the client seek back (see processor.ts).
    await expect(processor.eachMessage({ partition: 0, message: message('create.json', '7') })).resolves.toBeUndefined();

    expect(deps.commitOffsets).not.toHaveBeenCalled();
    expect(deps.onFailure).toHaveBeenCalledExactlyOnceWith('7', error);
  });

  it('after a failure, neither writes nor commits later messages', async () => {
    const query = vi.fn().mockRejectedValueOnce(new Error('connection refused')).mockResolvedValue({ rowCount: 1 });
    const { processor, deps } = setup({ query });

    await processor.eachMessage({ partition: 0, message: message('create.json', '7') });
    await processor.eachMessage({ partition: 0, message: message('update-amount.json', '8') });

    expect(query).toHaveBeenCalledTimes(1); // only the failed attempt
    expect(deps.commitOffsets).not.toHaveBeenCalled();
    expect(deps.onFailure).toHaveBeenCalledTimes(1);
  });

  it('stops on an event it cannot map, without writing or committing', async () => {
    const { processor, deps } = setup();
    const truncate = message('create.json', '7');
    const value = JSON.parse(truncate.value!.toString());
    value.payload.op = 't';
    truncate.value = Buffer.from(JSON.stringify(value));

    await processor.eachMessage({ partition: 0, message: truncate });

    expect(deps.query).not.toHaveBeenCalled();
    expect(deps.commitOffsets).not.toHaveBeenCalled();
    expect(deps.onFailure).toHaveBeenCalledExactlyOnceWith('7', expect.any(UnmappableEventError));
  });

  it('reports a failed commit like a failed write (the next run redelivers; the guard makes it stale)', async () => {
    const { processor, deps } = setup({ commitOffsets: vi.fn().mockRejectedValue(new Error('coordinator not available')) });

    await expect(processor.eachMessage({ partition: 0, message: message('create.json', '7') })).resolves.toBeUndefined();

    expect(deps.query).toHaveBeenCalledTimes(1);
    expect(deps.onFailure).toHaveBeenCalledTimes(1);
  });

  it('calls afterWrite between the write and the commit (the crash test exits there)', async () => {
    const order: string[] = [];
    const { processor } = setup({
      query: async () => (order.push('query'), { rowCount: 1 }),
      commitOffsets: async () => void order.push('commit'),
      afterWrite: () => void order.push('afterWrite'),
    });

    await processor.eachMessage({ partition: 0, message: message('create.json', '7') });

    expect(order).toEqual(['query', 'afterWrite', 'commit']);
  });

  it('after stop(), neither writes nor commits new messages', async () => {
    const { processor, deps } = setup();

    await processor.stop();
    await processor.eachMessage({ partition: 0, message: message('create.json', '7') });

    expect(deps.query).not.toHaveBeenCalled();
    expect(deps.commitOffsets).not.toHaveBeenCalled();
  });

  it('stop() waits for the message in progress to be written and committed', async () => {
    // A write that only finishes when the test says so: the state when Ctrl+C arrives mid-write.
    let finishWrite!: () => void;
    const { processor, deps } = setup({
      query: () => new Promise((resolve) => (finishWrite = () => resolve({ rowCount: 1 }))),
    });

    const processing = processor.eachMessage({ partition: 0, message: message('create.json', '7') });
    let stopped = false;
    const stopping = processor.stop().then(() => (stopped = true));

    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(stopped).toBe(false); // still waiting for the write
    expect(deps.commitOffsets).not.toHaveBeenCalled();

    finishWrite();
    await stopping;
    await processing;
    expect(deps.commitOffsets).toHaveBeenCalledExactlyOnceWith([{ topic: TOPIC, partition: 0, offset: '8' }]);
  });

  it('stop() also waits through an async afterWrite (the --slow-write-ms pause)', async () => {
    let finishPause!: () => void;
    const { processor, deps } = setup({
      afterWrite: () => new Promise<void>((resolve) => (finishPause = resolve)),
    });

    const processing = processor.eachMessage({ partition: 0, message: message('create.json', '7') });
    await new Promise((resolve) => setTimeout(resolve, 10)); // let the write finish; now in the pause
    expect(deps.query).toHaveBeenCalledTimes(1);
    let stopped = false;
    const stopping = processor.stop().then(() => (stopped = true));

    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(stopped).toBe(false); // still in the pause
    expect(deps.commitOffsets).not.toHaveBeenCalled();

    finishPause();
    await stopping;
    await processing;
    expect(deps.commitOffsets).toHaveBeenCalledExactlyOnceWith([{ topic: TOPIC, partition: 0, offset: '8' }]);
  });

  it('logs each new set of source columns outside the contract once, not every event', async () => {
    const lines: string[] = [];
    const { processor } = setup({ log: (line) => lines.push(line) });

    for (const [fixture, offset] of [
      ['update-amount.json', '6'], // nothing outside the contract
      ['update-added-column.json', '156'], // notes
      ['update-added-column.json', '157'], // notes again: no new line
      ['update-added-default-column.json', '158'], // notes and priority: a new set
    ] as const) {
      await processor.eachMessage({ partition: 0, message: message(fixture, offset) });
    }

    expect(lines.filter((l) => l.includes('outside the contract'))).toEqual([
      'p0 offset 156: source columns outside the contract, not copied: notes',
      'p0 offset 158: source columns outside the contract, not copied: notes, priority',
    ]);
    expect(processor.counts.applied).toBe(4); // ignored columns don't stop or skip the write
  });

  it('exposes the in-flight offset while processing and clears it after', async () => {
    let finishWrite!: () => void;
    const { processor } = setup({
      query: () => new Promise((resolve) => (finishWrite = () => resolve({ rowCount: 1 }))),
    });

    expect(processor.inFlightOffset).toBeNull();
    const processing = processor.eachMessage({ partition: 0, message: message('create.json', '7') });
    expect(processor.inFlightOffset).toBe('7');
    finishWrite();
    await processing;
    expect(processor.inFlightOffset).toBeNull();
  });

  it('reports a failure with nothing in flight, since the failed message has finished', async () => {
    // index.ts's shutdown reads inFlightOffset from inside onFailure to say what it waits for.
    let seenInFlight: string | null | undefined;
    const { processor } = setup({
      query: async () => {
        throw new Error('dest-db down');
      },
      onFailure: () => {
        seenInFlight = processor.inFlightOffset;
      },
    });

    await processor.eachMessage({ partition: 0, message: message('create.json', '7') });

    expect(seenInFlight).toBeNull();
  });

  describe('retrying an unreachable dest-db', () => {
    it('retries a transient failure with backoff, then writes and commits once', async () => {
      const retry = fakeRetry();
      const lines: string[] = [];
      const query = vi.fn()
        .mockRejectedValueOnce(unreachable())
        .mockRejectedValueOnce(unreachable())
        .mockResolvedValue({ rowCount: 1 });
      const { processor, deps } = setup({ query, retry, log: (line) => lines.push(line) });

      await processor.eachMessage({ partition: 0, message: message('create.json', '7') });

      expect(query).toHaveBeenCalledTimes(3);
      expect(retry.sleeps).toEqual([500, 1000]);
      expect(deps.commitOffsets).toHaveBeenCalledExactlyOnceWith([{ topic: TOPIC, partition: 0, offset: '8' }]);
      expect(deps.onFailure).not.toHaveBeenCalled();
      expect(processor.counts.applied).toBe(1);
      expect(lines[0]).toBe('p0 offset 7: dest-db unreachable (getaddrinfo ENOTFOUND dest-db); retry 1 in 500 ms');
      expect(lines.at(-1)).toMatch(/applied \(after 2 retries\); committed 8$/);
    });

    it('commits a retry that finds the write already applied (an attempt committed before its connection broke)', async () => {
      const query = vi.fn().mockRejectedValueOnce(unreachable()).mockResolvedValue({ rowCount: 0 });
      const { processor, deps } = setup({ query, retry: fakeRetry() });

      await processor.eachMessage({ partition: 0, message: message('update-amount.json', '7') });

      expect(processor.counts).toEqual({ applied: 0, stale: 1, tombstones: 0 });
      expect(deps.commitOffsets).toHaveBeenCalledTimes(1);
    });

    it('does not retry an error that is not transient', async () => {
      const retry = fakeRetry();
      const error = Object.assign(new Error('permission denied for table orders'), { code: '42501' });
      const { processor, deps } = setup({ query: vi.fn().mockRejectedValue(error), retry });

      await processor.eachMessage({ partition: 0, message: message('create.json', '7') });

      expect(deps.query).toHaveBeenCalledTimes(1);
      expect(retry.sleeps).toEqual([]);
      expect(deps.onFailure).toHaveBeenCalledExactlyOnceWith('7', error);
    });

    it('gives up once giveUpAfterMs has passed, reporting a failure without committing', async () => {
      const retry = fakeRetry(3000);
      const { processor, deps } = setup({ query: vi.fn().mockRejectedValue(unreachable()), retry });

      await processor.eachMessage({ partition: 0, message: message('create.json', '7') });

      // Waits 500 + 1000 + 2000 = 3500 ms; the failure after that is past 3000 ms.
      expect(retry.sleeps).toEqual([500, 1000, 2000]);
      expect(deps.query).toHaveBeenCalledTimes(4);
      expect(deps.commitOffsets).not.toHaveBeenCalled();
      const [offset, err] = vi.mocked(deps.onFailure).mock.calls[0]!;
      expect(offset).toBe('7');
      expect((err as Error).message).toBe(
        'dest-db still unreachable after 4 attempts over 4 s, giving up: getaddrinfo ENOTFOUND dest-db',
      );
    });

    it('backs off 0.5 s, doubling, at most 5 s', () => {
      expect([1, 2, 3, 4, 5, 6, 20].map(backoffMs)).toEqual([500, 1000, 2000, 4000, 5000, 5000, 5000]);
    });

    it('stop() ends the wait between retries at once: not committed, not a failure', async () => {
      // A sleep that only ends when stop() aborts it, as a 5 s backoff would be cut short.
      const retry: RetryDeps = {
        ...fakeRetry(),
        sleep: (_ms, signal) => new Promise((resolve) => signal.addEventListener('abort', () => resolve())),
      };
      const lines: string[] = [];
      const { processor, deps } = setup({
        query: vi.fn().mockRejectedValue(unreachable()),
        retry,
        log: (line) => lines.push(line),
      });

      const processing = processor.eachMessage({ partition: 0, message: message('create.json', '7') });
      await new Promise((resolve) => setTimeout(resolve, 10)); // now waiting to retry
      await processor.stop();
      await processing;

      expect(deps.query).toHaveBeenCalledTimes(1);
      expect(deps.commitOffsets).not.toHaveBeenCalled();
      expect(deps.onFailure).not.toHaveBeenCalled();
      expect(lines.at(-1)).toBe('p0 offset 7: stopped while waiting to retry; not committed');
    });
  });

  it('traces received, applied and committed with the ids that link them to the source change', async () => {
    const { processor, deps } = setup();

    await processor.eachMessage({ partition: 0, message: message('create.json', '7') });

    const hops = vi.mocked(deps.trace).mock.calls.map(([event]) => event);
    expect(hops.map((e) => e.hop)).toEqual(['consumer.received', 'dest.applied', 'consumer.committed']);
    const [first] = hops;
    for (const e of hops) {
      expect(e).toMatchObject({ table: 'orders', txId: first!.txId, lsn: first!.lsn });
    }
  });
});
