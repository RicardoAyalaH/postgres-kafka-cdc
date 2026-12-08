// The dashboard's state, built from the dashboard server's Server-Sent Events. Pure and
// browser-safe (type imports only), so the root test suite covers what the browser runs.
//
// apply() takes a batch of messages: the browser buffers events and applies them once per
// frame. Catch-up after connecting is hundreds of lines in one burst; applied one at a time,
// each would copy the event list and render the page again.
//
// Messages, as the server sends them:
// - hello: starts a connection. "window" means the server sent its recent window, which
//   overlaps what a reconnecting browser already holds, so everything is replaced. "resume"
//   means it continues after the browser's Last-Event-ID, so everything is kept.
// - line: one trace line; its id is the byte offset just past it in the trace file, so ids
//   only grow within one file. A line whose id isn't past the last one is a duplicate.
// - reset: the file shrank. Offsets start over at 0.
// - status: the latest connector, slot and offset readings.
import type { TraceEvent } from '../shared/trace-format.ts';
import type { ConnectorStatus, OffsetsReading, Reading, SlotStatus } from '../verify/checks.ts';
import { MATCH_TOLERANCE_MS } from '../trace-cli/timeline.ts';

/** How long changes are listed for. */
export const WINDOW_MS = 15 * 60_000;
/**
 * How long raw events are kept: longer than the list, by the most a change's source.commit
 * line may be from its listed time, so no listed change loses its start.
 */
export const RETENTION_MS = WINDOW_MS + MATCH_TOLERANCE_MS;

export type Message =
  | { type: 'hello'; data: string }
  | { type: 'line'; id: string; data: string }
  | { type: 'reset' }
  | { type: 'status'; data: string };

export interface StatusSnapshot {
  at: string;
  connector: Reading<ConnectorStatus>;
  slot: Reading<SlotStatus>;
  offsets: Reading<OffsetsReading>;
}

export interface DashboardState {
  /** Trace events in file order, at most RETENTION_MS old. */
  events: TraceEvent[];
  /** Byte offset just past the last line applied; null before the first one. */
  lastId: number | null;
  /** Lines the latest hello announced that haven't arrived yet: 0 once caught up. */
  catchUpRemaining: number;
  /** Messages that could not be parsed. */
  skipped: number;
  /** Lines dropped because they were already applied. */
  duplicates: number;
  status: StatusSnapshot | null;
}

export const initialState: DashboardState = {
  events: [],
  lastId: null,
  catchUpRemaining: 0,
  skipped: 0,
  duplicates: 0,
  status: null,
};

function parse(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

function asTraceEvent(value: unknown): TraceEvent | undefined {
  if (typeof value !== 'object' || value === null) return undefined;
  const { ts, hop } = value as { ts?: unknown; hop?: unknown };
  if (typeof ts !== 'string' || Number.isNaN(Date.parse(ts)) || typeof hop !== 'string') return undefined;
  return value as TraceEvent;
}

/** Applies messages in order, then drops events older than RETENTION_MS. `apply(state, [], now)` only drops. */
export function apply(state: DashboardState, messages: readonly Message[], now: number): DashboardState {
  let { lastId, catchUpRemaining, skipped, duplicates, status } = state;
  let events = state.events;
  let ownEvents = false; // copy the caller's array once, on the first change
  const append = (e: TraceEvent) => {
    if (!ownEvents) [events, ownEvents] = [[...events], true];
    events.push(e);
  };

  for (const m of messages) {
    switch (m.type) {
      case 'hello': {
        const hello = parse(m.data) as { start?: unknown; lines?: unknown } | undefined;
        // Anything but a valid "resume" replaces: a duplicate list is worse than a refill.
        if (hello?.start !== 'resume') [events, ownEvents, lastId] = [[], true, null];
        catchUpRemaining = typeof hello?.lines === 'number' ? hello.lines : 0;
        break;
      }
      case 'reset':
        [events, ownEvents, lastId] = [[], true, 0];
        break;
      case 'status': {
        const s = parse(m.data) as StatusSnapshot | undefined;
        if (s && typeof s.at === 'string') status = s;
        else skipped++;
        break;
      }
      case 'line': {
        catchUpRemaining = Math.max(0, catchUpRemaining - 1);
        const id = Number(m.id);
        if (lastId !== null && id <= lastId) {
          duplicates++;
          break;
        }
        lastId = id;
        const event = asTraceEvent(parse(m.data));
        if (event) append(event);
        else skipped++;
        break;
      }
    }
  }

  // The file is appended to as things happen, so it is in (roughly) time order: drop the
  // old events at the front, like the server's window does.
  const cutoff = now - RETENTION_MS;
  const keepFrom = events.findIndex((e) => Date.parse(e.ts) >= cutoff);
  if (keepFrom === -1 && events.length > 0) events = [];
  else if (keepFrom > 0) events = events.slice(keepFrom);

  // Unchanged: return the same object, so React skips the render (ticks come every second).
  const next = { events, lastId, catchUpRemaining, skipped, duplicates, status };
  const same = (Object.keys(next) as (keyof DashboardState)[]).every((k) => next[k] === state[k]);
  return same ? state : next;
}
