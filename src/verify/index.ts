// npm run verify: checks that the pipeline has converged, i.e. every change made on the
// source has reached the destination. Read-only; safe to run at any time.
//
// Polls until all checks pass or --timeout runs out, because changes in flight take a
// few seconds to arrive. The rules are in checks.ts (and why each check alone is not
// enough); this file fetches the readings and prints the result.
//
// Usage: npm run verify -- [--timeout-ms 30000] [--interval-ms 2000] [--json]
// Exit code: 0 converged, 1 not converged before the timeout, 2 bad arguments.
// No attempt starts after the timeout, but one already running finishes, and each reading
// may take up to READ_TIMEOUT_MS: a run can last up to about timeout + 5 s.
// With --json, stdout carries only the final result as one JSON object; progress goes to
// stderr. Call it with `node` or `npm run --silent` so npm's banner doesn't precede it.
import '../consumer/check-node.ts'; // first: must run before the Kafka client loads its native binary
import { parseArgs } from 'node:util';
import { setTimeout as sleep } from 'node:timers/promises';
import kafka from '@confluentinc/kafka-javascript';
import pg from 'pg';
import {
  checkChecksum,
  checkConnector,
  checkConsumerLag,
  checkSlot,
  type CheckResult,
  type ConnectorStatus,
  type OffsetsReading,
  type Reading,
  type SlotStatus,
} from './checks.ts';
import { ORDER_COLUMN_NAMES } from '../shared/orders-contract.ts';

const { Kafka, logLevel } = kafka.KafkaJS;

// Fixed by connect/source-orders.json (name, slot.name, topic.prefix + table).
const CONNECTOR = 'source-orders';
const SLOT = 'debezium_orders';
const TOPIC = 'shop.public.orders';
const READ_TIMEOUT_MS = 5000;

// ---------- CLI arguments ----------

function usageError(message: string): never {
  console.error(`verify: ${message}`);
  process.exit(2);
}

function toInt(value: string, name: string, min: number): number {
  const n = Number(value);
  if (!Number.isInteger(n) || n < min) usageError(`${name} must be an integer >= ${min}, got "${value}"`);
  return n;
}

let args;
try {
  ({ values: args } = parseArgs({
    options: {
      'timeout-ms': { type: 'string', default: '30000' },
      'interval-ms': { type: 'string', default: '2000' },
      json: { type: 'boolean', default: false },
    },
  }));
} catch (err) {
  usageError((err as Error).message);
}
const TIMEOUT_MS = toInt(args['timeout-ms'], '--timeout-ms', 0);
const INTERVAL_MS = toInt(args['interval-ms'], '--interval-ms', 100);
const JSON_OUTPUT = args.json;

function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) usageError(`missing environment variable ${name} (see .env.example)`);
  return value;
}

// ---------- Clients ----------

const CONNECT_URL = process.env.CONNECT_URL ?? 'http://localhost:8083';
const GROUP_ID = requireEnv('CONSUMER_GROUP_ID');

// TimeZone is pinned so timestamps render the same on both sides: the checksum hashes
// each row's text form, and timestamptz text depends on the session time zone.
const pgCommon = { max: 1, connectionTimeoutMillis: READ_TIMEOUT_MS, query_timeout: READ_TIMEOUT_MS, options: '-c TimeZone=UTC' };

// Source as cdc_monitor: pg_monitor (slot view) plus SELECT on orders.
const sourcePool = new pg.Pool({
  ...pgCommon,
  host: process.env.SOURCE_POSTGRES_HOST ?? 'localhost',
  port: Number(process.env.SOURCE_POSTGRES_PORT ?? 5433),
  user: requireEnv('MONITOR_POSTGRES_USER'),
  password: requireEnv('MONITOR_POSTGRES_PASSWORD'),
  database: requireEnv('SOURCE_POSTGRES_DB'),
});
// Destination as cdc_consumer, which has SELECT on orders_live.
const destPool = new pg.Pool({
  ...pgCommon,
  host: process.env.DEST_POSTGRES_HOST ?? 'localhost',
  port: Number(process.env.DEST_POSTGRES_PORT ?? 5434),
  user: requireEnv('CONSUMER_POSTGRES_USER'),
  password: requireEnv('CONSUMER_POSTGRES_PASSWORD'),
  database: requireEnv('DEST_POSTGRES_DB'),
});
// A database restart surfaces as an error on an idle connection; the next query reconnects.
for (const pool of [sourcePool, destPool]) pool.on('error', () => {});

const admin = new Kafka({
  kafkaJS: { brokers: (process.env.KAFKA_BROKERS ?? 'localhost:29092').split(','), logLevel: logLevel.NOTHING },
}).admin();
let adminConnected = false;

// ---------- Readings ----------

/** Runs one reading; any error becomes a failed reading instead of ending the run. */
async function read<T>(fn: () => Promise<T>): Promise<Reading<T>> {
  try {
    return { ok: true, value: await fn() };
  } catch (err) {
    return { ok: false, error: describeError(err) };
  }
}

/** The message plus its cause: fetch reports "fetch failed" and puts the reason (e.g. ECONNREFUSED) in `cause`. */
function describeError(err: unknown): string {
  if (!(err instanceof Error)) return String(err);
  const cause = err.cause as { code?: string; message?: string } | undefined;
  const reason = cause?.code ?? cause?.message;
  return reason ? `${err.message} (${reason})` : err.message || String(err);
}

async function readConnector(): Promise<ConnectorStatus> {
  const res = await fetch(`${CONNECT_URL}/connectors/${CONNECTOR}/status`, { signal: AbortSignal.timeout(READ_TIMEOUT_MS) });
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
  const groups = await admin.fetchOffsets({ groupId: GROUP_ID, topics: [TOPIC], timeout: READ_TIMEOUT_MS });
  return {
    ends: ends.map((e) => ({ partition: e.partition, high: e.high })),
    committed: (groups[0]?.partitions ?? []).map((p) => ({ partition: p.partition, offset: p.offset })),
  };
}

// The contract's columns on both sides (orders_live is the view without delete markers), so
// "converged" means the replica matches on the columns it promises to copy; source columns
// outside the contract aren't compared. The source's deleted rows are really gone, so they
// match the destination's hidden markers.
const checksumSql = (table: string) => `
  SELECT count(*) || ' rows, md5 ' || coalesce(md5(string_agg(t::text, '|' ORDER BY id)), 'of nothing')
  FROM (SELECT ${ORDER_COLUMN_NAMES.join(', ')} FROM ${table}) t`;

async function readChecksum(pool: pg.Pool, table: string): Promise<string> {
  const { rows } = await pool.query<{ '?column?': string }>(checksumSql(table));
  return rows[0]!['?column?'];
}

async function runChecks(): Promise<CheckResult[]> {
  const [connector, slot, offsets, source, dest] = await Promise.all([
    read(readConnector),
    read(readSlot),
    read(readOffsets),
    read(() => readChecksum(sourcePool, 'public.orders')),
    read(() => readChecksum(destPool, 'orders_live')),
  ]);
  return [checkConnector(connector), checkSlot(slot, SLOT), checkConsumerLag(offsets, GROUP_ID), checkChecksum(source, dest)];
}

// ---------- Poll loop ----------

const started = Date.now();
const deadline = started + TIMEOUT_MS;
let attempts = 0;
let checks: CheckResult[];

for (;;) {
  attempts++;
  checks = await runChecks();
  const elapsed = ((Date.now() - started) / 1000).toFixed(1);
  const summary = checks.map((c) => `${c.name} ${c.ok ? 'ok' : `FAIL (${c.actual})`}`).join(', ');
  console.error(`verify: attempt ${attempts} at ${elapsed} s: ${summary}`);
  if (checks.every((c) => c.ok) || Date.now() + INTERVAL_MS > deadline) break;
  await sleep(INTERVAL_MS);
}

const ok = checks.every((c) => c.ok);
const result = { ok, attempts, elapsedMs: Date.now() - started, timeoutMs: TIMEOUT_MS, checks };

if (JSON_OUTPUT) {
  console.log(JSON.stringify(result, null, 2));
} else {
  console.log(`\n${ok ? 'CONVERGED' : 'NOT CONVERGED'} after ${attempts} attempt(s), ${(result.elapsedMs / 1000).toFixed(1)} s\n`);
  for (const c of checks) {
    console.log(`  ${c.ok ? 'ok  ' : 'FAIL'}  ${c.name.padEnd(12)}  ${c.actual}`);
    if (!c.ok) console.log(`        ${''.padEnd(12)}  expected: ${c.expected}`);
    if (c.detail) console.log(`        ${''.padEnd(12)}  ${c.detail}`);
  }
}

// Best-effort cleanup; the exit code is what callers rely on.
await Promise.allSettled([sourcePool.end(), destPool.end(), adminConnected ? admin.disconnect() : Promise.resolve()]);
process.exit(ok ? 0 : 1);
