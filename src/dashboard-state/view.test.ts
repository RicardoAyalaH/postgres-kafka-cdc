// What the dashboard shows (view.ts), from hand-built trace events shaped like the
// generator's and the consumer's.
import { describe, expect, it } from 'vitest';
import type { TraceEvent } from '../shared/trace-format.ts';
import { initialState, WINDOW_MS, type DashboardState, type StatusSnapshot } from './state.ts';
import { view } from './view.ts';

const T0 = Date.parse('2026-12-08T10:00:00.000Z');
const at = (ms: number) => new Date(T0 + ms).toISOString();

/** One change through the whole pipeline: committed `commitMs` after T0, visible `visibleAfter` later. */
function change(n: number, commitMs: number, visibleAfter: number): TraceEvent[] {
  const ids = { table: 'orders', op: 'c' as const, key: { id: String(n) }, txId: String(n) };
  const where = { partition: 0, offset: n };
  return [
    { ts: at(commitMs), hop: 'source.commit', emitter: 'generator', ...ids },
    { ts: at(commitMs + 20), hop: 'consumer.received', emitter: 'consumer', ...ids, lsn: `0/${n}`, detail: { ...where, sourceTsMs: T0 + commitMs - 1 } },
    { ts: at(commitMs + visibleAfter), hop: 'dest.applied', emitter: 'consumer', ...ids, detail: { ...where, result: 'applied' } },
    { ts: at(commitMs + visibleAfter + 5), hop: 'consumer.committed', emitter: 'consumer', ...ids, detail: { ...where, committed: String(n + 1) } },
  ];
}

const NOW = T0 + 200_000;
const withEvents = (events: TraceEvent[], status: StatusSnapshot | null = null): DashboardState => ({ ...initialState, events, status });
const state = withEvents([
  ...change(4, 200_000 - WINDOW_MS - 1000, 50), // D: older than the list's window
  ...change(1, 100_000, 500), // A: listed, older than the latency window
  ...change(2, 150_000, 100), // B
  ...change(3, 190_000, 300), // C
]);

describe('view', () => {
  it('lists the changes of the window, newest first', () => {
    expect(view(state, NOW).changes.map((c) => c.txId)).toEqual(['3', '2', '1']);
  });

  it('measures latency over the changes committed in the last minute only', () => {
    const { latency } = view(state, NOW);
    expect(latency.measured).toBe(2);
    expect(latency.visible).toMatchObject({ count: 2, p50: 100, p95: 300 });
  });

  it('times the steps over the same changes', () => {
    const steps = view(state, NOW).steps;
    const written = steps.find((s) => s.to === 'written');
    // received 20 ms after the commit, written 100 and 300 ms after it
    expect(written?.summary).toMatchObject({ count: 2, min: 80, max: 280 });
  });

  it('has no consumer lag before the first status reading', () => {
    expect(view(state, NOW).consumerLag).toBeNull();
  });

  it('says why the consumer lag is unknown when the offsets could not be read', () => {
    const s = withEvents([], { at: at(0), connector: { ok: false, error: 'a' }, slot: { ok: true, value: null }, offsets: { ok: false, error: 'Local: Timed out' } });
    expect(view(s, NOW).consumerLag).toEqual({ kind: 'unreadable', error: 'Local: Timed out' });
  });

  it('computes the consumer lag from the offsets reading', () => {
    const offsets = { ok: true as const, value: { ends: [{ partition: 0, high: '830' }], committed: [{ partition: 0, offset: '822' }] } };
    const s = withEvents([], { at: at(0), connector: { ok: false, error: 'a' }, slot: { ok: true, value: null }, offsets });
    expect(view(s, NOW).consumerLag).toMatchObject({ kind: 'measured', total: 8n });
  });
});
