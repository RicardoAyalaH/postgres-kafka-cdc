// The dashboard: pipeline health from the server's status readings, rolling latency over
// the last minute, and the latest changes with the time each step took.
import type { ReactNode } from 'react';
import { STEPS, stepTimes } from '../../src/trace-cli/latency.ts';
import { changeTime, status, type Change } from '../../src/trace-cli/timeline.ts';
import { checkConnector, checkSlot } from '../../src/verify/checks.ts';
import type { StatusSnapshot } from '../../src/dashboard-state/state.ts';
import { LATENCY_WINDOW_MS, type DashboardView } from '../../src/dashboard-state/view.ts';
import { useDashboard, type Connection } from './useDashboard.ts';

// Fixed by connect/source-orders.json (slot.name); used only in messages.
const SLOT = 'debezium_orders';
const ROWS_SHOWN = 100;
/** Status readings come every 2 s while connected; one can take up to 5 s to time out. */
const STALE_STATUS_MS = 10_000;

type Level = 'good' | 'warning' | 'critical' | 'unknown';
const ICON: Record<Level, string> = { good: '✓', warning: '!', critical: '✕', unknown: '?' };

/** A status is never shown by color alone: icon, then label. */
function Status({ level, children }: { level: Level; children: ReactNode }) {
  return (
    <span className={`status status-${level}`}>
      <span className="status-icon" aria-hidden="true">{ICON[level]}</span>
      {children}
    </span>
  );
}

function Tile({ label, children, note }: { label: string; children: ReactNode; note?: ReactNode }) {
  return (
    <div className="tile">
      <div className="tile-label">{label}</div>
      <div className="tile-value">{children}</div>
      {note && <div className="tile-note">{note}</div>}
    </div>
  );
}

const ms = (n: number | undefined) => (n === undefined ? '–' : `${Math.round(n)} ms`);
const clockTime = (t: number) =>
  new Date(t).toLocaleTimeString(undefined, { hour12: false }) + '.' + String(new Date(t).getMilliseconds()).padStart(3, '0');
const OP: Record<string, string> = { c: 'insert', u: 'update', d: 'delete', r: 'snapshot' };

function ConnectionBadge({ connection, catchUp }: { connection: Connection; catchUp: number }) {
  const [level, label]: [Level, string] =
    connection === 'open' ? (catchUp > 0 ? ['warning', `catching up (${catchUp} lines)`] : ['good', 'live'])
    : connection === 'connecting' ? ['unknown', 'connecting']
    : connection === 'reconnecting' ? ['warning', 'reconnecting']
    : ['critical', 'disconnected'];
  return <Status level={level}>{label}</Status>;
}

function Health({ status: s, view, now }: { status: StatusSnapshot | null; view: DashboardView; now: number }) {
  if (!s) return <p className="muted">Waiting for the first status reading…</p>;
  const connector = checkConnector(s.connector);
  const slot = checkSlot(s.slot, SLOT);
  const lag = view.consumerLag;
  const age = now - Date.parse(s.at);

  let lagCell: ReactNode;
  if (lag === null) lagCell = <Status level="unknown">no reading</Status>;
  else if (lag.kind === 'measured')
    lagCell = <Status level={lag.total === 0n ? 'good' : 'warning'}>{lag.total.toString()} behind</Status>;
  else if (lag.kind === 'unreadable') lagCell = <Status level="critical">unreadable: {lag.error}</Status>;
  else if (lag.kind === 'never-committed') lagCell = <Status level="critical">never committed (partition {lag.missing.join(', ')})</Status>;
  else if (lag.kind === 'end-unknown') lagCell = <Status level="critical">log end unknown (broker not ready?)</Status>;
  else lagCell = <Status level="critical">topic has no partitions</Status>;

  const slotLag = s.slot.ok && s.slot.value ? s.slot.value.confirmedLagBytes : null;
  return (
    <div className="tiles">
      <Tile label="Connector">
        <Status level={connector.ok ? 'good' : 'critical'}>{connector.actual}</Status>
      </Tile>
      <Tile label="Replication slot" note={slotLag === null ? undefined : `confirmed lag ${slotLag.toLocaleString()} B; moves when Connect flushes its offsets`}>
        <Status level={slot.ok ? 'good' : 'critical'}>{slot.actual}</Status>
      </Tile>
      <Tile label="Consumer lag" note="Kafka messages; each delete adds a tombstone">
        {lagCell}
      </Tile>
      <Tile label="Status reading">
        <Status level={age > STALE_STATUS_MS ? 'warning' : 'good'}>{Math.max(0, Math.round(age / 1000))} s ago</Status>
      </Tile>
    </div>
  );
}

function Latency({ view }: { view: DashboardView }) {
  const { latency, steps } = view;
  const v = latency.visible;
  return (
    <>
      <div className="tiles">
        <Tile label="Visible, p50">{v ? ms(v.p50) : '–'}</Tile>
        <Tile label="Visible, p95" note={v && v.count < 20 ? 'below 20 changes, p95 is the maximum' : undefined}>{v ? ms(v.p95) : '–'}</Tile>
        <Tile label="Changes measured" note={`${latency.notVisible} not visible yet · ${latency.retried} delivered more than once`}>
          {latency.measured}
        </Tile>
      </div>
      <table>
        <caption>Where the time goes (first delivery)</caption>
        <thead>
          <tr><th scope="col">Step</th><th scope="col">Clocks</th><th scope="col" className="num">n</th><th scope="col" className="num">p50</th><th scope="col" className="num">p95</th><th scope="col" className="num">max</th></tr>
        </thead>
        <tbody>
          {steps.map((s) => (
            <tr key={s.from + s.to}>
              <td>{s.from} → {s.to}</td>
              <td className="muted">{s.clocks}</td>
              <td className="num">{s.summary?.count ?? 0}</td>
              <td className="num">{ms(s.summary?.p50)}</td>
              <td className="num">{ms(s.summary?.p95)}</td>
              <td className="num">{ms(s.summary?.max)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </>
  );
}

/** Generator commit → first write that changed the destination row, as latencyReport measures it. */
function visibleAfter(change: Change): number | undefined {
  const applied = change.attempts.find((a) => a.result === 'applied' && a.appliedAt !== undefined);
  return change.generatorCommitAt !== undefined && applied ? applied.appliedAt! - change.generatorCommitAt : undefined;
}

function ChangeRow({ change }: { change: Change }) {
  const st = status(change);
  const level: Level = st === 'committed' ? 'good' : st === 'not committed' ? 'warning' : 'unknown';
  const stale = change.attempts.some((a) => a.result === 'stale') && !change.attempts.some((a) => a.result === 'applied');
  const times = stepTimes(change);
  return (
    <tr>
      <td className="num">{clockTime(changeTime(change))}</td>
      <td>{OP[change.op ?? ''] ?? change.op ?? '–'}</td>
      <td className="num">{change.key?.id ?? '–'}</td>
      <td>
        <Status level={level}>{st}</Status>
        {change.attempts.length > 1 && <span className="muted"> · delivered {change.attempts.length}×</span>}
        {stale && <span className="muted"> · stale, skipped</span>}
      </td>
      <td className="num strong">{ms(visibleAfter(change))}</td>
      {STEPS.map((s, i) => <td key={s.from + s.to} className="num">{ms(times[i])}</td>)}
    </tr>
  );
}

function Changes({ changes }: { changes: Change[] }) {
  if (changes.length === 0) return <p className="muted">No changes in the last 15 minutes. Run <code>npm run generate</code> to make some.</p>;
  return (
    <div className="scroll">
      <table>
        <caption>
          Latest changes{changes.length > ROWS_SHOWN ? `: newest ${ROWS_SHOWN} of ${changes.length}` : ` (${changes.length})`}
        </caption>
        <thead>
          <tr>
            <th scope="col" title="WAL commit time (Docker VM clock) when known">Time</th>
            <th scope="col">Op</th>
            <th scope="col" className="num">Row</th>
            <th scope="col">Status</th>
            <th scope="col" className="num" title="Generator commit → first applied write, host clock">Visible after</th>
            {STEPS.map((s) => (
              <th key={s.from + s.to} scope="col" className="num" title={`clocks: ${s.clocks}`}>
                {s.from} → {s.to}
                <div className="muted clock">{s.clocks}</div>
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {/* Keyed by the change, not the index: new changes are added at the top. */}
          {changes.slice(0, ROWS_SHOWN).map((c) => <ChangeRow key={`${c.txId}|${c.lsn}|${c.key?.id}|${c.op}|${changeTime(c)}`} change={c} />)}
        </tbody>
      </table>
    </div>
  );
}

export function App() {
  const { connection, state, view, now } = useDashboard();
  return (
    <main>
      <header>
        <h1>CDC pipeline</h1>
        <ConnectionBadge connection={connection} catchUp={state.catchUpRemaining} />
        {(state.skipped > 0 || state.duplicates > 0) && (
          <span className="muted">{state.skipped} unreadable lines · {state.duplicates} duplicates dropped</span>
        )}
      </header>

      <section>
        <h2>Health</h2>
        <Health status={state.status} view={view} now={now} />
      </section>

      <section>
        <h2>Latency, changes committed in the last {LATENCY_WINDOW_MS / 1000} s</h2>
        <Latency view={view} />
      </section>

      <section>
        <h2>Changes</h2>
        <Changes changes={view.changes} />
      </section>
    </main>
  );
}
