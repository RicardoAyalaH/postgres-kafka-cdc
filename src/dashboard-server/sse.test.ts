import { describe, expect, it } from 'vitest';
import { formatEvent, resumeOffset, windowStart } from './sse.ts';
import type { Line } from './tail.ts';

describe('formatEvent', () => {
  it('writes id, event and data fields, ending with a blank line', () => {
    expect(formatEvent({ id: '16', event: 'reset', data: '{}' })).toBe('id: 16\nevent: reset\ndata: {}\n\n');
  });

  it('leaves out the fields it is not given', () => {
    expect(formatEvent({ data: 'x' })).toBe('data: x\n\n');
  });

  it('splits multi-line data into one data field per line', () => {
    // A raw newline inside one data field would end the field early.
    expect(formatEvent({ data: 'a\nb' })).toBe('data: a\ndata: b\n\n');
  });
});

describe('resumeOffset', () => {
  const lineStarts = new Set([0, 8, 16]);
  const isLineStart = (o: number) => lineStarts.has(o);

  it('accepts an offset at a line start, up to what has been read', () => {
    expect(resumeOffset('8', 16, isLineStart)).toBe(8);
    expect(resumeOffset('16', 16, isLineStart)).toBe(16);
    expect(resumeOffset('0', 16, isLineStart)).toBe(0);
  });

  it('rejects a missing or non-numeric header', () => {
    expect(resumeOffset(undefined, 16, isLineStart)).toBeUndefined();
    expect(resumeOffset('', 16, isLineStart)).toBeUndefined();
    expect(resumeOffset('abc', 16, isLineStart)).toBeUndefined();
    expect(resumeOffset('8.5', 16, isLineStart)).toBeUndefined();
    expect(resumeOffset('-8', 16, isLineStart)).toBeUndefined();
  });

  it('rejects an offset past what has been read (e.g. from before the file was replaced)', () => {
    expect(resumeOffset('24', 16, () => true)).toBeUndefined();
  });

  it('rejects an offset in the middle of a line', () => {
    expect(resumeOffset('5', 16, isLineStart)).toBeUndefined();
  });
});

describe('windowStart', () => {
  const line = (ts: string, end: number): Line => ({ text: JSON.stringify({ ts, hop: 'source.commit' }), end });
  const lines = [
    line('2026-12-07T10:00:00.000Z', 100),
    line('2026-12-07T10:10:00.000Z', 200),
    line('2026-12-07T10:20:00.000Z', 300),
  ];
  const at = (iso: string) => Date.parse(iso);

  it('returns the start of the first line at or after the cutoff', () => {
    expect(windowStart(lines, at('2026-12-07T10:05:00.000Z'), 300)).toBe(100);
    expect(windowStart(lines, at('2026-12-07T10:10:00.000Z'), 300)).toBe(100);
  });

  it('starts at the first line when everything is inside the window', () => {
    expect(windowStart(lines, at('2026-12-07T09:00:00.000Z'), 300)).toBe(0);
  });

  it('starts at the end when everything is older than the window', () => {
    expect(windowStart(lines, at('2026-12-07T11:00:00.000Z'), 300)).toBe(300);
    expect(windowStart([], 0, 0)).toBe(0);
  });

  it('skips lines it cannot read instead of stopping on them', () => {
    const withBad = [{ text: '{"ts":"2026-', end: 50 }, ...lines.map((l) => ({ ...l, end: l.end + 50 }))];
    expect(windowStart(withBad, at('2026-12-07T10:05:00.000Z'), 350)).toBe(150);
  });
});
