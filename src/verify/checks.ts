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

export function checkConsumerLag(reading: Reading<OffsetsReading>, groupId: string): CheckResult {
  const expected = 'lag 0 on every partition';
  if (!reading.ok) return failedReading('consumer-lag', expected, reading.error);
  const { ends, committed } = reading.value;
  if (ends.length === 0) return { name: 'consumer-lag', ok: false, expected, actual: 'topic has no partitions' };

  let total = 0n;
  const missing: number[] = [];
  const parts: string[] = [];
  // Driven by the topic's partitions, not by the group's commits: a group that never
  // committed (or a mistyped group id) returns no entries at all, which must not read as lag 0.
  for (const end of ends) {
    // The client returns -1 when it has no broker metadata yet (observed during broker startup).
    if (BigInt(end.high) < 0n) {
      return { name: 'consumer-lag', ok: false, expected, actual: `log end offset unknown for partition ${end.partition} (broker not ready?)` };
    }
    const commit = committed.find((c) => c.partition === end.partition);
    // An unknown group was observed to return no entries. A known group without a commit
    // for one partition returns offset -1 in KafkaJS (from memory, not observed here);
    // both mean "never committed".
    if (!commit || BigInt(commit.offset) < 0n) {
      missing.push(end.partition);
      parts.push(`partition ${end.partition}: end ${end.high}, no committed offset`);
      continue;
    }
    const lag = BigInt(end.high) - BigInt(commit.offset);
    total += lag;
    parts.push(`partition ${end.partition}: end ${end.high}, committed ${commit.offset}, lag ${lag}`);
  }

  const detail = parts.join('; ');
  if (missing.length > 0) {
    const actual = `group ${groupId} has no committed offset for partition ${missing.join(', ')} (wrong group id, or never consumed?)`;
    return { name: 'consumer-lag', ok: false, expected, actual, detail };
  }
  return { name: 'consumer-lag', ok: total === 0n, expected, actual: `lag ${total}`, detail };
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
