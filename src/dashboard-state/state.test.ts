// The dashboard's reducer (state.ts), with hand-written SSE messages shaped like the
// dashboard server's: trace lines carry their end byte offset as id.
import { describe, expect, it } from 'vitest';
import { apply, initialState, RETENTION_MS, type Message } from './state.ts';

const T0 = Date.parse('2026-12-08T10:00:00.000Z');
const at = (ms: number) => new Date(T0 + ms).toISOString();

/** A trace line written `ms` after T0, ending at byte offset `id`. */
const line = (id: number, ms: number, hop = 'source.commit'): Message => ({
  type: 'line',
  id: String(id),
  data: JSON.stringify({ ts: at(ms), hop, emitter: 'generator', txId: String(id) }),
});
const hello = (start: 'window' | 'resume', lines: number): Message => ({
  type: 'hello',
  data: JSON.stringify({ start, from: 0, readUpTo: 0, lines }),
});
const ids = (s: { events: { txId?: string }[] }) => s.events.map((e) => e.txId);

describe('apply', () => {
  it('appends trace lines in order and counts down the catch-up', () => {
    const s1 = apply(initialState, [hello('window', 3), line(100, 0), line(200, 10)], T0);
    expect(ids(s1)).toEqual(['100', '200']);
    expect(s1).toMatchObject({ lastId: 200, catchUpRemaining: 1 });

    const s2 = apply(s1, [line(300, 20)], T0);
    expect(s2).toMatchObject({ lastId: 300, catchUpRemaining: 0 });
  });

  // EventSource sends Last-Event-ID only when it reconnects by itself. When the server
  // can't trust it, it sends its window again, which overlaps what the browser holds.
  it('replaces everything on a hello that starts from the window', () => {
    const s1 = apply(initialState, [hello('window', 2), line(100, 0), line(200, 10)], T0);
    const s2 = apply(s1, [hello('window', 2), line(100, 0), line(200, 10)], T0);
    expect(ids(s2)).toEqual(['100', '200']);
    expect(s2.duplicates).toBe(0);
  });

  it('keeps what it has on a hello that resumes', () => {
    const s1 = apply(initialState, [hello('window', 1), line(100, 0)], T0);
    const s2 = apply(s1, [hello('resume', 1), line(200, 10)], T0);
    expect(ids(s2)).toEqual(['100', '200']);
  });

  it('drops a line it already has (id not past the last one) and counts it', () => {
    const s = apply(initialState, [hello('window', 2), line(100, 0), line(200, 10), line(200, 10), line(150, 5)], T0);
    expect(ids(s)).toEqual(['100', '200']);
    expect(s.duplicates).toBe(2);
  });

  // The server sends reset with id 0 when the file shrank: offsets start over.
  it('clears the events on reset and accepts the new file from offset 0', () => {
    const s = apply(initialState, [hello('window', 1), line(500, 0), { type: 'reset' }, line(80, 10)], T0);
    expect(ids(s)).toEqual(['80']);
    expect(s.lastId).toBe(80);
  });

  // E.g. a line cut off by a crash mid-write. It still occupies its bytes in the file.
  it('skips a line that is not a trace event, but still moves past it', () => {
    const s = apply(initialState, [hello('window', 2), { type: 'line', id: '40', data: '{"ts":"2026-12' }, line(100, 0)], T0);
    expect(ids(s)).toEqual(['100']);
    expect(s).toMatchObject({ skipped: 1, lastId: 100, catchUpRemaining: 0 });
  });

  it('keeps the latest status reading, also across a new hello', () => {
    const status = (n: number): Message => ({
      type: 'status',
      data: JSON.stringify({ at: at(n), connector: { ok: false, error: 'x' }, slot: { ok: true, value: null }, offsets: { ok: false, error: 'y' } }),
    });
    const s = apply(initialState, [status(1), status(2), hello('window', 0)], T0);
    expect(s.status?.at).toBe(at(2));
  });

  it('drops events older than the retention, also when no message arrives', () => {
    const s1 = apply(initialState, [hello('window', 3), line(100, 0), line(200, 60_000), line(300, 120_000)], T0 + 120_000);
    expect(ids(s1)).toEqual(['100', '200', '300']);

    const s2 = apply(s1, [], T0 + RETENTION_MS + 60_000); // a tick: cutoff lands exactly on line 200
    expect(ids(s2)).toEqual(['200', '300']);
  });

  it('returns the same object when nothing changed, so React can skip the render', () => {
    const s1 = apply(initialState, [hello('window', 1), line(100, 0)], T0);
    expect(apply(s1, [], T0 + 1000)).toBe(s1);
    expect(apply(initialState, [], T0)).toBe(initialState);
  });

  it('does not change the state it was given', () => {
    const s1 = apply(initialState, [hello('window', 1), line(100, 0)], T0);
    const before = structuredClone(s1);
    apply(s1, [line(200, 10), { type: 'reset' }], T0);
    expect(s1).toEqual(before);
  });
});
