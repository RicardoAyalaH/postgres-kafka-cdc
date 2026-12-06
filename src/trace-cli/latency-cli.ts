// Prints end-to-end latency percentiles from the trace file (logs/trace.jsonl).
//
// Usage: npm run latency -- [--since 2026-12-06T10:00:00Z] [--until 2026-12-06T11:00:00Z]
//                           [--file logs/trace.jsonl]
//
// --since and --until (exclusive) keep the changes the generator committed in that window,
// so one load run can be measured without other runs (or runs with the consumer stopped).
// The metrics and their rules are in latency.ts.
import { parseArgs } from 'node:util';
import { DEFAULT_TRACE_FILE } from '../shared/trace.ts';
import { hopBreakdown, latencyReport, type Summary } from './latency.ts';
import { readTrace } from './read.ts';
import { buildTimelines } from './timeline.ts';

const { values: args } = parseArgs({
  options: {
    since: { type: 'string' },
    until: { type: 'string' },
    file: { type: 'string', default: process.env.TRACE_FILE ?? DEFAULT_TRACE_FILE },
  },
});
function time(flag: string, value: string | undefined): number | undefined {
  if (value === undefined) return undefined;
  const ms = Date.parse(value);
  if (Number.isNaN(ms)) throw new Error(`--${flag} must be a date and time, e.g. 2026-12-06T10:00:00Z; got "${value}"`);
  return ms;
}
const since = time('since', args.since) ?? -Infinity;
const until = time('until', args.until) ?? Infinity;

// ---------- Select ----------

const { events, unreadable } = readTrace(args.file);
const all = buildTimelines(events);
// Changes without a generator commit are kept by their WAL commit time; latencyReport
// counts them as noStart.
const selected = all.filter((c) => {
  const t = c.generatorCommitAt ?? c.sourceTsMs;
  return t !== undefined && t >= since && t < until;
});
const window = [
  Number.isFinite(since) && `since ${new Date(since).toISOString()}`,
  Number.isFinite(until) && `until ${new Date(until).toISOString()}`,
].filter(Boolean).join(' ');
const report = latencyReport(selected);

// ---------- Output ----------

// The leading space keeps cells apart when a value is wider than its column.
const cols = (cells: string[]) => cells.map((c, i) => (i === 0 ? c.padEnd(36) : ` ${c.padStart(8)}`)).join('');
const row = (name: string, s: Summary | null) =>
  cols([name, ...(s ? [s.count, s.min, s.p50, s.p95, s.max].map(String) : ['0', '-', '-', '-', '-'])]);

console.log(
  `${args.file}${window ? `, changes ${window}` : ''}: ` +
    `${selected.length} changes, ${report.measured} with a generator commit` +
    (report.noStart ? ` (${report.noStart} without, not measured)` : '') +
    (unreadable ? `; ${unreadable} unreadable lines skipped` : ''),
);
console.log(`Delivered more than once: ${report.retried}. Not visible: ${report.notVisible}. Not done: ${report.notDone}.\n`);

console.log('From the generator commit, host clock (ms):');
console.log(cols(['', 'n', 'min', 'p50', 'p95', 'max']));
console.log(row('visible (first applied write)', report.visible));
console.log(row('done (first offset commit)', report.done));

console.log('\nBy step, first delivery (ms; steps across two clocks include their offset):');
console.log(cols(['', 'n', 'min', 'p50', 'p95', 'max']) + '  clocks');
for (const hop of hopBreakdown(selected)) console.log(`${row(`${hop.from} → ${hop.to}`, hop.summary)}  ${hop.clocks}`);

console.log('\nPercentiles are nearest-rank (observed values). Below 20 values, p95 is the max.');
