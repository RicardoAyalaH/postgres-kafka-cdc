// Reads the trace file (one JSON object per line) for the CLIs in this folder.
import { readFileSync } from 'node:fs';
import type { TraceEvent } from '../shared/trace.ts';

export function readTrace(file: string): { events: TraceEvent[]; unreadable: number } {
  const events: TraceEvent[] = [];
  let unreadable = 0;
  for (const line of readFileSync(file, 'utf8').split('\n')) {
    if (line.trim() === '') continue;
    try {
      events.push(JSON.parse(line));
    } catch {
      unreadable++; // e.g. a line cut off by a crash mid-write
    }
  }
  return { events, unreadable };
}
