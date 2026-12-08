// The trace file's format: one JSON object per line, appended to by every component of the
// pipeline, so a single change can be followed hop by hop. Types only, with no imports, so
// browser code (the dashboard) can use them; the writer is in trace.ts.

/** The hops a change passes through, in pipeline order. */
export type Hop =
  | 'source.commit'      // generator: change committed in the source database
  | 'debezium.captured'  // Debezium read it from the WAL (taken from the event's payload.ts_ms)
  | 'kafka.produced'     // record appended to a Kafka partition (record timestamp)
  | 'consumer.received'  // consumer pulled the record
  | 'dest.applied'       // change written to the destination database
  | 'consumer.committed' // consumer committed its Kafka offset
  | 'slot.status';       // periodic replication-slot snapshot, not tied to one change

/** Debezium's operation codes: c = create, u = update, d = delete, r = read (snapshot). */
export type Op = 'c' | 'u' | 'd' | 'r';

export interface TraceEvent {
  /** Wall-clock time the entry was recorded (ISO 8601, UTC). */
  ts: string;
  hop: Hop;
  /** Which process wrote the entry: "generator", "consumer", ... */
  emitter: string;
  table?: string;
  op?: Op;
  /**
   * Primary key of the changed row. Values are always strings: Postgres bigint can
   * exceed JavaScript's safe integer range, so `pg` returns it as a string anyway.
   */
  key?: Record<string, string>;
  /** Postgres transaction id. Shared by all hops of the same change. */
  txId?: string;
  /** Position of the change in the WAL. Known from the Debezium event onward. */
  lsn?: string;
  detail?: Record<string, unknown>;
}
