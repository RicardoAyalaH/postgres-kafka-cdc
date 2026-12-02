// Concurrent-transaction scenario: forces two interleavings on the source with two
// connections, so their effect on the change stream can be inspected and checked.
//
// Case 1, different rows: T1 starts first but commits last.
//   T1: BEGIN; UPDATE A          T2: BEGIN; UPDATE B; COMMIT          T1: UPDATE C; COMMIT
//   Logical decoding sends whole transactions in commit order, so T2's change reaches
//   Kafka before T1's, although T1's change to A was written to the WAL first (lower LSN).
//
// Case 2, same row: T4 waits for T3's row lock.
//   T3: BEGIN; UPDATE A status   T4: UPDATE A amount (blocks)   T3: COMMIT   T4: COMMIT
//   T4's change is written only after T3 commits, so its LSN is higher; in READ COMMITTED
//   the blocked UPDATE re-reads the row and applies on top of T3's version.
//
// Inserts its own three rows first. Run with the consumer stopped or running; afterwards,
// npm run verify should converge.
//
// Usage: npm run scenario:interleave
import { setTimeout as sleep } from 'node:timers/promises';
import pg from 'pg';

function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Missing environment variable ${name} (see .env.example)`);
  return value;
}

const config = {
  host: process.env.SOURCE_POSTGRES_HOST ?? 'localhost',
  port: Number(process.env.SOURCE_POSTGRES_PORT ?? 5433),
  user: requireEnv('SOURCE_POSTGRES_USER'),
  password: requireEnv('SOURCE_POSTGRES_PASSWORD'),
  database: requireEnv('SOURCE_POSTGRES_DB'),
};
const c1 = new pg.Client(config);
const c2 = new pg.Client(config);

/** The 32-bit xid of the current transaction, as Debezium reports it in source.txId. */
async function txId(client: pg.Client): Promise<string> {
  const { rows } = await client.query<{ tx: string }>('SELECT (pg_current_xact_id()::text::bigint % 4294967296)::text AS tx');
  return rows[0]!.tx;
}

const log = (step: string) => console.log(step);

/** Waits until the backend `pid` is blocked on a lock, so the interleaving is observed, not assumed. */
async function waitUntilBlocked(observer: pg.Client, pid: number): Promise<void> {
  for (let i = 0; i < 50; i++) {
    const { rows } = await observer.query<{ wait_event_type: string | null }>(
      'SELECT wait_event_type FROM pg_stat_activity WHERE pid = $1',
      [pid],
    );
    if (rows[0]?.wait_event_type === 'Lock') return;
    await sleep(100);
  }
  throw new Error(`backend ${pid} never blocked on a lock`);
}

async function main(): Promise<void> {
  await c1.connect();
  await c2.connect();

  // Three fresh rows, committed on their own.
  const { rows } = await c1.query<{ id: string }>(
    `INSERT INTO orders (customer_name, amount) VALUES ('Interleave A', 10.00), ('Interleave B', 20.00), ('Interleave C', 30.00)
     RETURNING id`,
  );
  const [a, b, c] = rows.map((r) => r.id) as [string, string, string];
  log(`setup: inserted A=${a} B=${b} C=${c}`);

  // ---------- Case 1: different rows, commit order differs from start order ----------
  await c1.query('BEGIN');
  const t1 = await txId(c1);
  await c1.query('UPDATE orders SET amount = 11.00 WHERE id = $1', [a]);
  log(`case 1: T1 (tx ${t1}) BEGIN; UPDATE A amount 10.00 → 11.00   (not committed)`);

  await c2.query('BEGIN');
  const t2 = await txId(c2);
  await c2.query('UPDATE orders SET amount = 21.00 WHERE id = $1', [b]);
  await c2.query('COMMIT');
  log(`case 1: T2 (tx ${t2}) BEGIN; UPDATE B amount 20.00 → 21.00; COMMIT`);

  await c1.query('UPDATE orders SET amount = 31.00 WHERE id = $1', [c]);
  await c1.query('COMMIT');
  log(`case 1: T1 (tx ${t1}) UPDATE C amount 30.00 → 31.00; COMMIT`);

  // ---------- Case 2: same row, T4 waits for T3's lock ----------
  const { rows: pidRows } = await c2.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
  const c2Pid = pidRows[0]!.pid;

  await c1.query('BEGIN');
  const t3 = await txId(c1);
  await c1.query(`UPDATE orders SET status = 'paid' WHERE id = $1`, [a]);
  log(`case 2: T3 (tx ${t3}) BEGIN; UPDATE A status pending → paid   (not committed)`);

  await c2.query('BEGIN');
  const t4 = await txId(c2);
  // Not awaited yet: this statement blocks on T3's row lock.
  const blocked = c2.query('UPDATE orders SET amount = 12.00 WHERE id = $1', [a]);
  await waitUntilBlocked(c1, c2Pid);
  log(`case 2: T4 (tx ${t4}) BEGIN; UPDATE A amount 11.00 → 12.00   (blocked: wait_event_type = Lock)`);

  await c1.query('COMMIT');
  log(`case 2: T3 (tx ${t3}) COMMIT`);
  await blocked;
  await c2.query('COMMIT');
  log(`case 2: T4 (tx ${t4}) unblocked; COMMIT`);

  const { rows: finalRows } = await c1.query<{ id: string; status: string; amount: string }>(
    'SELECT id, status, amount FROM orders WHERE id = ANY($1) ORDER BY id',
    [[a, b, c]],
  );
  log(`final source rows: ${finalRows.map((r) => `${r.id} ${r.status} ${r.amount}`).join('; ')}`);
}

try {
  await main();
} finally {
  await Promise.allSettled([c1.end(), c2.end()]);
}
