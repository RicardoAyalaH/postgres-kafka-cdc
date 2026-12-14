// Per-message processing for the consumer: map, write, then commit. No Kafka client or
// database connection here; index.ts passes them in as functions, so the ordering rules
// below are unit-tested with fakes (processor.test.ts).
//
// The rules:
// - The offset is committed only after the write succeeded (at-least-once delivery).
// - A stale write (0 rows: the LSN guard refused it) and a tombstone are still committed.
// - Source columns outside the contract are not copied; each new set of them is logged
//   once, so a schema change on the source is visible without stopping the replica.
// - A write that fails with a transient error (dest-db unreachable) is retried in place,
//   with backoff, until it succeeds, `giveUpAfterMs` passes, or stop() is called. Safe
//   because of the LSN guard: an attempt that did commit makes the retry stale.
// - eachMessage never throws (see the comment on it). A failure calls onFailure once, and
//   from then on no message is written or committed, so the next run resumes from the last
//   committed offset.
import type { TraceWriter } from '../shared/trace.ts';
import { mapEvent, type Statement } from './mapping.ts';

/** The fields of a Kafka message this module reads (offset and timestamp are strings). */
export type Message = { offset: string; timestamp: string; value: Buffer | null };

export type TopicPartitionOffset = { topic: string; partition: number; offset: string };

export interface ProcessorDeps {
  topic: string;
  /** Runs one statement on dest-db. rowCount is 1 if applied, 0 if the LSN guard refused it. */
  query: (statement: Statement) => Promise<{ rowCount: number | null }>;
  commitOffsets: (offsets: TopicPartitionOffset[]) => Promise<void>;
  trace: TraceWriter;
  log: (line: string) => void;
  /**
   * Called once, for the first message that fails; the caller stops the process. It runs
   * inside eachMessage and must not wait for the consumer to disconnect: disconnect()
   * waits for eachMessage to return, which would deadlock.
   */
  onFailure: (offset: string, err: unknown) => void;
  /**
   * Called after a write and before its commit, and awaited. The crash test exits the
   * process here; --slow-write-ms pauses here so a Ctrl+C lands mid-message.
   */
  afterWrite?: (outcome: string) => Promise<void> | void;
  /** Retrying writes that fail with a transient error. Omitted: every failure is final. */
  retry?: RetryDeps;
}

export interface RetryDeps {
  isTransient: (err: unknown) => boolean;
  /** Once this long has passed since the message's first attempt, a failure is final. */
  giveUpAfterMs: number;
  /** Resolves after ms, or as soon as signal aborts (stop() aborts it). */
  sleep: (ms: number, signal: AbortSignal) => Promise<void>;
  now: () => number;
}

/** Wait before the next attempt: 0.5 s, doubling, at most 5 s. */
export function backoffMs(failedAttempts: number): number {
  return Math.min(500 * 2 ** (failedAttempts - 1), 5000);
}

/** stop() was called while a write was waiting to be retried: not a failure. */
class StoppedWhileRetrying extends Error {}

export interface Processor {
  eachMessage: (payload: { partition: number; message: Message }) => Promise<void>;
  /** Stops taking new messages and waits until the one in progress is committed or failed. */
  stop: () => Promise<void>;
  /** Offset of the message being processed, or null between messages. */
  readonly inFlightOffset: string | null;
  readonly counts: { applied: number; stale: number; tombstones: number };
}

/** Debezium's two timestamps, for tracing only (mapEvent validates what the write needs). */
function debeziumTimes(value: unknown): { sourceTsMs?: number; debeziumTsMs?: number } {
  const payload = (value as { payload?: { ts_ms?: number; source?: { ts_ms?: number } } } | null)?.payload;
  return {
    sourceTsMs: payload?.source?.ts_ms, // commit time in the source database (from the WAL)
    debeziumTsMs: payload?.ts_ms,       // when Debezium processed the change
  };
}

export function createProcessor(deps: ProcessorDeps): Processor {
  const { topic, query, commitOffsets, trace, log, onFailure, afterWrite, retry } = deps;
  const counts = { applied: 0, stale: 0, tombstones: 0 };
  let stopping = false;
  // Aborted by stop(), to cut short a wait between retries.
  const stopSignal = new AbortController();
  let inFlight: Promise<void> | null = null;
  let inFlightOffset: string | null = null;
  // The last set of ignored columns logged, so the log gets one line per schema change
  // rather than one per event.
  let reportedIgnored = '';

  /** Runs the write, retrying transient failures. Returns the result and how many retries it took. */
  async function write(statement: Statement, label: string): Promise<{ rowCount: number | null; retries: number }> {
    const started = retry?.now() ?? 0;
    for (let failed = 0; ; failed++) {
      try {
        return { ...(await query(statement)), retries: failed };
      } catch (err) {
        if (!retry || !retry.isTransient(err)) throw err;
        const elapsed = retry.now() - started;
        if (elapsed >= retry.giveUpAfterMs) {
          throw new Error(
            `dest-db still unreachable after ${failed + 1} attempts over ${Math.round(elapsed / 1000)} s, giving up: ` +
              (err as Error).message,
            { cause: err },
          );
        }
        if (stopping) throw new StoppedWhileRetrying();
        const delay = backoffMs(failed + 1);
        log(`${label}: dest-db unreachable (${(err as Error).message}); retry ${failed + 1} in ${delay} ms`);
        await retry.sleep(delay, stopSignal.signal);
        if (stopping) throw new StoppedWhileRetrying();
      }
    }
  }

  async function handle(partition: number, message: Message): Promise<void> {
    const value: unknown = message.value === null ? null : JSON.parse(message.value.toString('utf8'));
    const mapped = mapEvent(value);
    const where = { partition, offset: message.offset };

    // Fields that link this change's entries to the generator's source.commit entry.
    const ids = mapped.kind === 'apply'
      ? { table: 'orders', op: mapped.op, key: { id: String(mapped.id) }, txId: String(mapped.txId), lsn: String(mapped.lsn) }
      : {};
    trace({
      hop: 'consumer.received',
      ...ids,
      detail: {
        ...where,
        tombstone: mapped.kind === 'skip',
        kafkaTimestampMs: Number(message.timestamp), // record timestamp (CreateTime, set by the producer)
        ...debeziumTimes(value),
      },
    });

    if (mapped.kind === 'apply' && mapped.ignoredColumns.length > 0) {
      const columns = mapped.ignoredColumns.join(', ');
      if (columns !== reportedIgnored) {
        reportedIgnored = columns;
        log(`p${partition} offset ${message.offset}: source columns outside the contract, not copied: ${columns}`);
      }
    }

    let outcome: string;
    if (mapped.kind === 'skip') {
      counts.tombstones++;
      outcome = 'tombstone, nothing to write';
    } else {
      const { rowCount, retries } = await write(mapped.statement, `p${partition} offset ${message.offset}`);
      // 1 row: the change was newer than the row's source_lsn. 0 rows: the guard's WHERE was
      // false, so this change (or a newer one) had already been applied.
      const applied = rowCount === 1;
      counts[applied ? 'applied' : 'stale']++;
      trace({ hop: 'dest.applied', ...ids, detail: { ...where, result: applied ? 'applied' : 'stale' } });
      outcome = `${mapped.op} id=${mapped.id} lsn=${mapped.lsn} tx=${mapped.txId} → ` +
        (applied ? 'applied' : 'stale, skipped by LSN guard') +
        (retries > 0 ? ` (after ${retries} ${retries === 1 ? 'retry' : 'retries'})` : '');
      await afterWrite?.(`p${partition} offset ${message.offset}: ${outcome}`);
    }

    // The committed offset is the next one to read, so offset + 1. BigInt because Kafka
    // offsets are int64 and arrive as strings.
    const next = (BigInt(message.offset) + 1n).toString();
    await commitOffsets([{ topic, partition, offset: next }]);
    trace({ hop: 'consumer.committed', ...ids, detail: { ...where, committed: next } });
    log(`p${partition} offset ${message.offset}: ${outcome}; committed ${next}`);
  }

  return {
    counts,
    get inFlightOffset() {
      return inFlightOffset;
    },

    // Never throws. A throw makes the client queue a seek back to this message, and that
    // seek can run after disconnect() has started and crash the client ("Assignment can
    // only be called while connected"), as the dest-db-down test showed. We don't need the
    // seek: once stopping, nothing more is committed, so the next run resumes from the last
    // committed offset. (autoCommit is off, so the client never commits on its own.)
    async eachMessage({ partition, message }) {
      if (stopping) return; // not processed and not committed: redelivered next run
      inFlightOffset = message.offset;
      inFlight = handle(partition, message);
      try {
        await inFlight;
      } catch (err) {
        if (err instanceof StoppedWhileRetrying) {
          // A shutdown, not a failure: not committed, so the next run retries this message.
          log(`p${partition} offset ${message.offset}: stopped while waiting to retry; not committed`);
          return;
        }
        stopping = true;
        // The failed message has finished: clear it before reporting, so a shutdown started
        // from onFailure doesn't report it as still in flight.
        inFlight = null;
        inFlightOffset = null;
        onFailure(message.offset, err);
      } finally {
        inFlight = null;
        inFlightOffset = null;
      }
    },

    async stop() {
      stopping = true;
      stopSignal.abort(); // ends a wait between retries now, not after the backoff
      await inFlight?.catch(() => {}); // its failure, if any, was already reported
    },
  };
}
