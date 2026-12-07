import { describe, expect, it } from 'vitest';
import { emptyTail, nextReadPosition, splitLines, wasTruncated } from './tail.ts';

const bytes = (s: string) => Buffer.from(s, 'utf8');

describe('splitLines', () => {
  it('returns complete lines with the byte offset just past each newline', () => {
    const { lines, state } = splitLines(emptyTail(0), bytes('{"a":1}\n{"b":2}\n'));
    expect(lines).toEqual([
      { text: '{"a":1}', end: 8 },
      { text: '{"b":2}', end: 16 },
    ]);
    expect(state).toEqual({ offset: 16, carry: Buffer.alloc(0) });
  });

  it('counts offsets from where the tail started', () => {
    const { lines } = splitLines(emptyTail(1000), bytes('x\n'));
    expect(lines).toEqual([{ text: 'x', end: 1002 }]);
  });

  it('holds back a line without its newline until the rest arrives', () => {
    const first = splitLines(emptyTail(0), bytes('{"a":1}\n{"b"'));
    expect(first.lines).toEqual([{ text: '{"a":1}', end: 8 }]);
    expect(first.state.offset).toBe(8);
    expect(nextReadPosition(first.state)).toBe(12); // 8 consumed + 4 held back

    const second = splitLines(first.state, bytes(':2}\n'));
    expect(second.lines).toEqual([{ text: '{"b":2}', end: 16 }]);
    expect(second.state).toEqual({ offset: 16, carry: Buffer.alloc(0) });
  });

  it('measures offsets in bytes, not characters', () => {
    // "é" is two bytes in UTF-8, so the line ends at byte 4, not 3.
    const { lines } = splitLines(emptyTail(0), bytes('ré\nx\n'));
    expect(lines).toEqual([
      { text: 'ré', end: 4 },
      { text: 'x', end: 6 },
    ]);
  });

  it('rebuilds a character split across two reads', () => {
    const all = bytes('ré\n'); // 72 C3 A9 0A
    const first = splitLines(emptyTail(0), all.subarray(0, 2)); // ends inside "é"
    expect(first.lines).toEqual([]);
    const second = splitLines(first.state, all.subarray(2));
    expect(second.lines).toEqual([{ text: 'ré', end: 4 }]);
  });

  it('skips blank lines but still moves past them', () => {
    const { lines, state } = splitLines(emptyTail(0), bytes('\n\nx\n'));
    expect(lines).toEqual([{ text: 'x', end: 4 }]);
    expect(state.offset).toBe(4);
  });

  it('drops a carriage return before the newline', () => {
    const { lines } = splitLines(emptyTail(0), bytes('x\r\n'));
    expect(lines).toEqual([{ text: 'x', end: 3 }]);
  });

  it('returns nothing for an empty read', () => {
    const { lines, state } = splitLines(emptyTail(5), Buffer.alloc(0));
    expect(lines).toEqual([]);
    expect(state).toEqual(emptyTail(5));
  });
});

describe('wasTruncated', () => {
  it('is false while the file is at least as long as what was read', () => {
    const { state } = splitLines(emptyTail(0), bytes('x\ny')); // offset 2, 1 byte held back
    expect(wasTruncated(state, 3)).toBe(false);
    expect(wasTruncated(state, 50)).toBe(false);
  });

  it('is true once the file is shorter than what was read, held-back bytes included', () => {
    const { state } = splitLines(emptyTail(0), bytes('x\ny'));
    expect(wasTruncated(state, 2)).toBe(true);
    expect(wasTruncated(state, 0)).toBe(true);
  });
});
