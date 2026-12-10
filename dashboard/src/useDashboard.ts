// Connects to the dashboard server's /events stream and keeps the dashboard's state.
//
// Events are buffered in a plain array and applied once per animation frame: catch-up after
// connecting is hundreds of lines in one burst, and one render per line would stall the page.
// A 1 s tick also applies the buffer (browsers pause animation frames in background tabs) and
// moves the clock, so old changes age out and "read N s ago" counts up when nothing arrives.
import { useEffect, useMemo, useReducer, useState } from 'react';
import { apply, initialState, type DashboardState, type Message } from '../../src/dashboard-state/state.ts';
import { view } from '../../src/dashboard-state/view.ts';

export type Connection = 'connecting' | 'open' | 'reconnecting' | 'closed';

const TICK_MS = 1000;

type Batch = { messages: Message[]; now: number };
const reducer = (state: DashboardState, { messages, now }: Batch) => apply(state, messages, now);

export function useDashboard() {
  const [state, dispatch] = useReducer(reducer, initialState);
  const [connection, setConnection] = useState<Connection>('connecting');
  const [now, setNow] = useState(() => Date.now());

  useEffect(() => {
    const source = new EventSource('/events');
    let buffer: Message[] = [];
    let frame: number | undefined;

    const flush = () => {
      if (frame !== undefined) cancelAnimationFrame(frame);
      frame = undefined;
      const messages = buffer;
      buffer = [];
      const t = Date.now();
      setNow(t);
      dispatch({ messages, now: t });
    };
    const push = (m: Message) => {
      buffer.push(m);
      frame ??= requestAnimationFrame(flush);
    };

    source.onopen = () => setConnection('open');
    // EventSource reconnects on its own after an error (readyState CONNECTING), sending the
    // last event id it saw; it only gives up (CLOSED) on a response that isn't an event stream.
    source.onerror = () => setConnection(source.readyState === EventSource.CLOSED ? 'closed' : 'reconnecting');
    // Unnamed events are trace lines; the id the server sent is on the event.
    source.onmessage = (e: MessageEvent<string>) => push({ type: 'line', id: e.lastEventId, data: e.data });
    source.addEventListener('hello', (e: MessageEvent<string>) => push({ type: 'hello', data: e.data }));
    source.addEventListener('reset', () => push({ type: 'reset' }));
    source.addEventListener('status', (e: MessageEvent<string>) => push({ type: 'status', data: e.data }));

    const tick = setInterval(flush, TICK_MS);
    return () => {
      source.close();
      clearInterval(tick);
      if (frame !== undefined) cancelAnimationFrame(frame);
    };
  }, []);

  const shown = useMemo(() => view(state, now), [state, now]);
  return { connection, state, view: shown, now };
}
