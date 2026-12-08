// The pass/fail rules of npm run verify. Pure: the readings are fetched elsewhere
// (index.ts), so every rule is unit-tested with hand-written readings (checks.test.ts).
//
// The four checks, and why each one alone is not enough:
// - connector: Kafka Connect's status. It stays RUNNING while Debezium retries a lost
//   source connection, so it only catches a failed connector or task, not a stuck one.
// - slot: the replication slot exists and a walsender (Debezium) is attached. Its lag
//   bytes are reported but not checked: they only move when Connect flushes its offsets
//   (every 60 s), so they stay nonzero long after every change has been delivered.
// - consumer-lag: every partition's committed offset equals its log end offset. Says
//   nothing about changes Debezium has not published yet, and counts messages, not rows
//   (a delete is followed by a tombstone).
// - checksum: source orders and destination orders_live hold the same rows. The only
//   end-to-end check, and the only one that catches a change that was silently skipped.

export type Reading<T> = { ok: true; value: T } | { ok: false; error: string };

export interface CheckResult {
  name: 'connector' | 'slot' | 'consumer-lag' | 'checksum';
  ok: boolean;
  expected: string;
  actual: string;
  detail?: string;
}

/** The parts of GET /connectors/<name>/status that the check reads. */
export interface ConnectorStatus {
  connector: { state: string };
  tasks: Array<{ id: number; state: string }>;
}

/** The pg_replication_slots row, or null if the slot does not exist. */
export type SlotStatus = { active: boolean; confirmedLagBytes: number | null } | null;

/** Log end offsets from fetchTopicOffsets and committed offsets from fetchOffsets. */
export interface OffsetsReading {
  ends: Array<{ partition: number; high: string }>;
  committed: Array<{ partition: number; offset: string }>;
}

function failedReading(name: CheckResult['name'], expected: string, error: string): CheckResult {
  return { name, ok: false, expected, actual: `could not read: ${error}` };
}

export function checkConnector(reading: Reading<ConnectorStatus>): CheckResult {
  const expected = 'connector and all tasks RUNNING';
  if (!reading.ok) return failedReading('connector', expected, reading.error);
  const { connector, tasks } = reading.value;
  const actual =
    `connector ${connector.state}, ` +
    (tasks.length === 0 ? 'no tasks' : tasks.map((t) => `task ${t.id} ${t.state}`).join(', '));
  const ok = connector.state === 'RUNNING' && tasks.length > 0 && tasks.every((t) => t.state === 'RUNNING');
  return { name: 'connector', ok, expected, actual };
}

export function checkSlot(reading: Reading<SlotStatus>, slotName: string): CheckResult {
  const expected = `slot ${slotName} exists and is active`;
  if (!reading.ok) return failedReading('slot', expected, reading.error);
  const slot = reading.value;
  if (slot === null) return { name: 'slot', ok: false, expected, actual: `slot ${slotName} does not exist` };
  return {
    name: 'slot',
    ok: slot.active,
    expected,
    actual: slot.active ? 'active' : 'inactive (no walsender attached)',
    detail: `confirmed lag ${slot.confirmedLagBytes ?? 'unknown'} B (not checked: updates on Connect's 60 s offset flush)`,
  };
}

export interface PartitionLag {
  partition: number;
  end: bigint;
  /** null: the group never committed an offset for this partition. */
  committed: bigint | null;
  lag: bigint | null;
}

/** Offsets are bigint: Kafka offsets are 64-bit, beyond JavaScript's safe integers. */
export type ConsumerLag =
  | { kind: 'no-partitions' }
  | { kind: 'end-unknown'; partition: number }
  | { kind: 'never-committed'; missing: number[]; partitions: PartitionLag[] }
  | { kind: 'measured'; total: bigint; partitions: PartitionLag[] };

/** The consumer group's lag: log end offset minus committed offset, per partition. */
export function consumerLag({ ends, committed }: OffsetsReading): ConsumerLag {
  if (ends.length === 0) return { kind: 'no-partitions' };

  let total = 0n;
  const missing: number[] = [];
  const partitions: PartitionLag[] = [];
  // Driven by the topic's partitions, not by the group's commits: a group that never
  // committed (or a mistyped group id) returns no entries at all, which must not read as lag 0.
  for (const e of ends) {
    const end = BigInt(e.high);
    // The client returns -1 when it has no broker metadata yet (observed during broker startup).
    if (end < 0n) return { kind: 'end-unknown', partition: e.partition };
    const commit = committed.find((c) => c.partition === e.partition);
    // An unknown group was observed to return no entries. A known group without a commit
    // for one partition returns offset -1 in KafkaJS (from memory, not observed here);
    // both mean "never committed".
    if (!commit || BigInt(commit.offset) < 0n) {
      missing.push(e.partition);
      partitions.push({ partition: e.partition, end, committed: null, lag: null });
      continue;
    }
    const lag = end - BigInt(commit.offset);
    total += lag;
    partitions.push({ partition: e.partition, end, committed: BigInt(commit.offset), lag });
  }
  return missing.length > 0 ? { kind: 'never-committed', missing, partitions } : { kind: 'measured', total, partitions };
}

export function checkConsumerLag(reading: Reading<OffsetsReading>, groupId: string): CheckResult {
  const expected = 'lag 0 on every partition';
  if (!reading.ok) return failedReading('consumer-lag', expected, reading.error);
  const lag = consumerLag(reading.value);
  const fail = (actual: string, detail?: string): CheckResult =>
    ({ name: 'consumer-lag', ok: false, expected, actual, ...(detail === undefined ? {} : { detail }) });

  switch (lag.kind) {
    case 'no-partitions':
      return fail('topic has no partitions');
    case 'end-unknown':
      return fail(`log end offset unknown for partition ${lag.partition} (broker not ready?)`);
    case 'never-committed':
      return fail(`group ${groupId} has no committed offset for partition ${lag.missing.join(', ')} (wrong group id, or never consumed?)`, describePartitions(lag.partitions));
    case 'measured':
      return { name: 'consumer-lag', ok: lag.total === 0n, expected, actual: `lag ${lag.total}`, detail: describePartitions(lag.partitions) };
  }
}

function describePartitions(partitions: PartitionLag[]): string {
  return partitions
    .map((p) => `partition ${p.partition}: end ${p.end}, ` + (p.committed === null ? 'no committed offset' : `committed ${p.committed}, lag ${p.lag}`))
    .join('; ');
}

export function checkChecksum(source: Reading<string>, dest: Reading<string>): CheckResult {
  const expected = 'orders_live matches source orders';
  if (!source.ok) return failedReading('checksum', expected, `source: ${source.error}`);
  if (!dest.ok) return failedReading('checksum', expected, `destination: ${dest.error}`);
  const ok = source.value === dest.value;
  return {
    name: 'checksum',
    ok,
    expected,
    actual: ok ? `both ${dest.value}` : `differ`,
    detail: `source ${source.value}; destination ${dest.value}`,
  };
}
