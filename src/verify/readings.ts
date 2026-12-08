// Readings of the pipeline's state: Kafka Connect's connector status, the replication slot,
// the consumer group's offsets and table checksums. Used by npm run verify (which applies
// the pass/fail rules in checks.ts) and by the dashboard server (which forwards the raw
// readings to the browser). Read-only.
//
// The caller must have imported '../consumer/check-node.ts' before this module: it has to
// run before the Kafka client loads its native binary.
import kafka from '@confluentinc/kafka-javascript';
import pg from 'pg';
import { ORDER_COLUMN_NAMES } from '../shared/orders-contract.ts';
import type { ConnectorStatus, OffsetsReading, Reading, SlotStatus } from './checks.ts';

const { Kafka, logLevel } = kafka.KafkaJS;

// Fixed by connect/source-orders.json (name, slot.name, topic.prefix + table).
export const CONNECTOR = 'source-orders';
export const SLOT = 'debezium_orders';
export const TOPIC = 'shop.public.orders';
export const READ_TIMEOUT_MS = 5000;

// TimeZone is pinned so timestamps render the same on both sides: the checksum hashes
// each row's text form, and timestamptz text depends on the session time zone.
export const pgCommon = { max: 1, connectionTimeoutMillis: READ_TIMEOUT_MS, query_timeout: READ_TIMEOUT_MS, options: '-c TimeZone=UTC' };

/** Runs one reading; any error becomes a failed reading instead of ending the run. */
export async function read<T>(fn: () => Promise<T>): Promise<Reading<T>> {
  try {
    return { ok: true, value: await fn() };
  } catch (err) {
    return { ok: false, error: describeError(err) };
  }
}

/** The message plus its cause: fetch reports "fetch failed" and puts the reason (e.g. ECONNREFUSED) in `cause`. */
export function describeError(err: unknown): string {
  if (!(err instanceof Error)) return String(err);
  const cause = err.cause as { code?: string; message?: string } | undefined;
  const reason = cause?.code ?? cause?.message;
  return reason ? `${err.message} (${reason})` : err.message || String(err);
}

/**
 * Readers for the source side and Kafka. `requireEnv` returns a variable's value or ends
 * the process with the caller's own message; variables are read here, in this order:
 * CONSUMER_GROUP_ID, MONITOR_POSTGRES_USER, MONITOR_POSTGRES_PASSWORD, SOURCE_POSTGRES_DB.
 */
export function createPipelineReadings(requireEnv: (name: string) => string) {
  const connectUrl = process.env.CONNECT_URL ?? 'http://localhost:8083';
  const groupId = requireEnv('CONSUMER_GROUP_ID');

  // Source as cdc_monitor: pg_monitor (slot view) plus SELECT on orders.
  const sourcePool = new pg.Pool({
    ...pgCommon,
    host: process.env.SOURCE_POSTGRES_HOST ?? 'localhost',
    port: Number(process.env.SOURCE_POSTGRES_PORT ?? 5433),
    user: requireEnv('MONITOR_POSTGRES_USER'),
    password: requireEnv('MONITOR_POSTGRES_PASSWORD'),
    database: requireEnv('SOURCE_POSTGRES_DB'),
  });
  // A database restart surfaces as an error on an idle connection; the next query reconnects.
  sourcePool.on('error', () => {});

  const admin = new Kafka({
    kafkaJS: { brokers: (process.env.KAFKA_BROKERS ?? 'localhost:29092').split(','), logLevel: logLevel.NOTHING },
  }).admin();
  let adminConnected = false;

  async function readConnector(): Promise<ConnectorStatus> {
    const res = await fetch(`${connectUrl}/connectors/${CONNECTOR}/status`, { signal: AbortSignal.timeout(READ_TIMEOUT_MS) });
    // Observed for a few seconds after Connect restarts: REST is up but the worker has not
    // yet read the connector configs back from its Kafka topic.
    if (res.status === 404) throw new Error(`connector ${CONNECTOR} not found (not registered, or Connect still loading its configs)`);
    if (!res.ok) throw new Error(`HTTP ${res.status} from Connect REST`);
    return (await res.json()) as ConnectorStatus;
  }

  async function readSlot(): Promise<SlotStatus> {
    const { rows } = await sourcePool.query<{ active: boolean; confirmed_lag_bytes: string | null }>(
      `SELECT active, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) AS confirmed_lag_bytes
       FROM pg_replication_slots WHERE slot_name = $1`,
      [SLOT],
    );
    const row = rows[0];
    if (!row) return null;
    return { active: row.active, confirmedLagBytes: row.confirmed_lag_bytes === null ? null : Number(row.confirmed_lag_bytes) };
  }

  async function readOffsets(): Promise<OffsetsReading> {
    if (!adminConnected) {
      await admin.connect();
      adminConnected = true;
    }
    const ends = await admin.fetchTopicOffsets(TOPIC, { timeout: READ_TIMEOUT_MS, isolationLevel: kafka.KafkaJS.IsolationLevel.READ_UNCOMMITTED });
    // Observed while the broker is starting (the port accepts, then hangs up): this call
    // returns offset -1 instead of failing. Calling fetchOffsets right after that crashed
    // the process with a segfault in the client's native code (5 of 5 runs; root cause not
    // identified), so stop here and let the next attempt retry.
    const unknown = ends.filter((e) => BigInt(e.high) < 0n);
    if (unknown.length > 0) {
      throw new Error(`log end offset unknown for partition ${unknown.map((e) => e.partition).join(', ')} (broker not ready?)`);
    }
    const groups = await admin.fetchOffsets({ groupId, topics: [TOPIC], timeout: READ_TIMEOUT_MS });
    return {
      ends: ends.map((e) => ({ partition: e.partition, high: e.high })),
      committed: (groups[0]?.partitions ?? []).map((p) => ({ partition: p.partition, offset: p.offset })),
    };
  }

  /** Best-effort cleanup. */
  async function close(): Promise<void> {
    await Promise.allSettled([sourcePool.end(), adminConnected ? admin.disconnect() : Promise.resolve()]);
  }

  return { groupId, sourcePool, readConnector, readSlot, readOffsets, close };
}

// The contract's columns on both sides (orders_live is the view without delete markers), so
// "converged" means the replica matches on the columns it promises to copy; source columns
// outside the contract aren't compared. The source's deleted rows are really gone, so they
// match the destination's hidden markers.
const checksumSql = (table: string) => `
  SELECT count(*) || ' rows, md5 ' || coalesce(md5(string_agg(t::text, '|' ORDER BY id)), 'of nothing')
  FROM (SELECT ${ORDER_COLUMN_NAMES.join(', ')} FROM ${table}) t`;

export async function readChecksum(pool: pg.Pool, table: string): Promise<string> {
  const { rows } = await pool.query<{ '?column?': string }>(checksumSql(table));
  return rows[0]!['?column?'];
}
