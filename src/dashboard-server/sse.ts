// Server-Sent Events helpers for the dashboard server. Pure, unit-tested in sse.test.ts.
//
// An SSE response is a text/event-stream of events separated by blank lines. Each event is
// made of `field: value` lines: `id` (the browser sends the last one back in a
// Last-Event-ID header when it reconnects), `event` (the type; "message" if absent) and
// `data` (one field per line of the payload).
import type { Line } from './tail.ts';

export interface SseEvent {
  id?: string;
  event?: string;
  data: string;
}

export function formatEvent({ id, event, data }: SseEvent): string {
  let out = '';
  if (id !== undefined) out += `id: ${id}\n`;
  if (event !== undefined) out += `event: ${event}\n`;
  for (const line of data.split('\n')) out += `data: ${line}\n`;
  return out + '\n';
}

/**
 * The byte offset to resume from, given a reconnecting browser's Last-Event-ID, or undefined
 * if the header is absent or can't be trusted. Ids are byte offsets just past a line, so a
 * valid one is a line start no further than `readUpTo` (what the server has read so far).
 */
export function resumeOffset(
  lastEventId: string | undefined,
  readUpTo: number,
  isLineStart: (offset: number) => boolean,
): number | undefined {
  if (lastEventId === undefined || !/^\d+$/.test(lastEventId)) return undefined;
  const offset = Number(lastEventId);
  if (offset > readUpTo || !isLineStart(offset)) return undefined;
  return offset;
}

/**
 * Where a new connection starts: the start of the first line written at or after `cutoffMs`.
 * Assumes the file is in roughly time order (it is appended to as things happen).
 * @param lines Complete lines from offset 0 up to `readUpTo`, in file order.
 */
export function windowStart(lines: readonly Line[], cutoffMs: number, readUpTo: number): number {
  let start = 0; // where the current line starts: the previous line's end
  for (const line of lines) {
    let ts: unknown;
    try {
      ts = JSON.parse(line.text).ts;
    } catch {
      ts = undefined; // e.g. a line cut off by a crash mid-write
    }
    if (typeof ts === 'string' && Date.parse(ts) >= cutoffMs) return start;
    start = line.end;
  }
  return readUpTo;
}
