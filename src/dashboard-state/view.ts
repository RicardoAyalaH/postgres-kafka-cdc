// What the dashboard shows, worked out from its state (state.ts). Pure and browser-safe.
// Called once per rendered frame, not once per message.
//
// Two windows, on purpose:
// - The change list covers WINDOW_MS, by each change's own time (changeTime: its WAL commit
//   time when known).
// - Latency covers the last LATENCY_WINDOW_MS, by generator commit time: the start of the
//   measurement, on the host clock, which is also the browser's clock (same machine). A
//   short window shows a change in latency quickly; with fewer than 20 changes in it, the
//   nearest-rank p95 is the maximum, so the count is shown next to the percentiles.
import { consumerLag, type ConsumerLag } from '../verify/checks.ts';
import { hopBreakdown, latencyReport, type HopSpan, type LatencyReport } from '../trace-cli/latency.ts';
import { buildTimelines, changeTime, type Change } from '../trace-cli/timeline.ts';
import { WINDOW_MS, type DashboardState } from './state.ts';

export const LATENCY_WINDOW_MS = 60_000;

export interface DashboardView {
  /** Changes of the last WINDOW_MS, newest first. */
  changes: Change[];
  /** Over the changes committed by the generator in the last LATENCY_WINDOW_MS. */
  latency: LatencyReport;
  steps: HopSpan[];
  /** null until the first status reading. */
  consumerLag: ConsumerLag | { kind: 'unreadable'; error: string } | null;
}

export function view(state: DashboardState, now: number): DashboardView {
  const all = buildTimelines(state.events);
  const changes = all.filter((c) => changeTime(c) >= now - WINDOW_MS).reverse();
  const recent = all.filter((c) => c.generatorCommitAt !== undefined && c.generatorCommitAt >= now - LATENCY_WINDOW_MS);

  const offsets = state.status?.offsets;
  return {
    changes,
    latency: latencyReport(recent),
    steps: hopBreakdown(recent),
    consumerLag: !offsets ? null : offsets.ok ? consumerLag(offsets.value) : { kind: 'unreadable', error: offsets.error },
  };
}
