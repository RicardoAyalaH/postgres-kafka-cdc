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
import pg from 'pg';
import {
  checkChecksum,
  checkConnector,
  checkConsumerLag,
  checkSlot,
  type CheckResult,
} from './checks.ts';
import { SLOT, createPipelineReadings, pgCommon, read, readChecksum } from './readings.ts';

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

const pipeline = createPipelineReadings(requireEnv);
const GROUP_ID = pipeline.groupId;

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
destPool.on('error', () => {});

async function runChecks(): Promise<CheckResult[]> {
  const [connector, slot, offsets, source, dest] = await Promise.all([
    read(pipeline.readConnector),
    read(pipeline.readSlot),
    read(pipeline.readOffsets),
    read(() => readChecksum(pipeline.sourcePool, 'public.orders')),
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
await Promise.allSettled([pipeline.close(), destPool.end()]);
process.exit(ok ? 0 : 1);
