// Follows a growing file line by line, like `tail -f`. Pure: the caller reads the bytes and
// passes them in, so the edge cases are unit-tested without a file (tail.test.ts).
//
// - Offsets are bytes, because that is what fs.read takes as a position. Each line carries
//   the offset just past its newline; the dashboard server sends it as the SSE event id, so a
//   reconnecting browser can resume exactly after the last line it received.
// - A read can end in the middle of a line (the writer hasn't finished it, or we read between
//   two appends). Those bytes are held back as `carry` until the newline arrives.
// - Lines are split as bytes and decoded only when complete. Decoding each read separately
//   would corrupt a multi-byte UTF-8 character cut in two by a read. Splitting on byte 0x0A
//   is safe: UTF-8 never uses that byte inside a multi-byte character.

export interface TailState {
  /** Bytes of the file consumed as complete lines: the position after the last newline. */
  offset: number;
  /** Bytes read after `offset` that don't end in a newline yet. */
  carry: Buffer;
}

export interface Line {
  /** The line's text, without its newline (or a carriage return before it). */
  text: string;
  /** Byte offset just past the line's newline. */
  end: number;
}

/** A tail that starts at `offset` (which should be at the start of a line). */
export function emptyTail(offset: number): TailState {
  return { offset, carry: Buffer.alloc(0) };
}

/** Where the next read starts: after the complete lines and the held-back bytes. */
export function nextReadPosition(state: TailState): number {
  return state.offset + state.carry.length;
}

/** Splits newly read bytes (read from nextReadPosition) into complete lines. */
export function splitLines(state: TailState, data: Buffer): { lines: Line[]; state: TailState } {
  const buf = state.carry.length === 0 ? data : Buffer.concat([state.carry, data]);
  const lines: Line[] = [];
  let start = 0;
  for (let nl = buf.indexOf(0x0a); nl !== -1; nl = buf.indexOf(0x0a, start)) {
    const contentEnd = nl > start && buf[nl - 1] === 0x0d ? nl - 1 : nl;
    const text = buf.toString('utf8', start, contentEnd);
    start = nl + 1;
    if (text.trim() !== '') lines.push({ text, end: state.offset + start });
  }
  return {
    lines,
    // Copy the remainder so the caller's read buffer can be reused.
    state: { offset: state.offset + start, carry: Buffer.from(buf.subarray(start)) },
  };
}

/**
 * True if the file is now shorter than what was already read from it: it was truncated or
 * replaced, so reading should start again from 0. A replacement that is already longer than
 * what was read can't be told apart from growth by size alone.
 */
export function wasTruncated(state: TailState, fileSize: number): boolean {
  return fileSize < nextReadPosition(state);
}
