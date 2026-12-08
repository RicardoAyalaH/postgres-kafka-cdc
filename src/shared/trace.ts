// Writes the shared trace file. Every component of the pipeline appends one JSON object per
// line to the same file, so a single change can be followed hop by hop. The format's types
// are in trace-format.ts (importable from the browser) and re-exported here.

import { appendFileSync, mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import type { TraceEvent } from './trace-format.ts';

export type { Hop, Op, TraceEvent } from './trace-format.ts';

export type TraceWriter = (event: Omit<TraceEvent, 'ts' | 'emitter'>) => void;

export const DEFAULT_TRACE_FILE = resolve('logs', 'trace.jsonl');

/**
 * Returns a function that appends trace events to the trace file.
 * Writes are synchronous so an entry is on disk before the caller moves on;
 * at the event rates of this project that cost is negligible.
 */
export function createTraceWriter(
  emitter: string,
  file: string = process.env.TRACE_FILE ?? DEFAULT_TRACE_FILE,
): TraceWriter {
  mkdirSync(dirname(file), { recursive: true });
  return (event) => {
    const entry: TraceEvent = { ts: new Date().toISOString(), emitter, ...event };
    appendFileSync(file, JSON.stringify(entry) + '\n');
  };
}
