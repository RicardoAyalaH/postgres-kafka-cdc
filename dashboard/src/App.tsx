// First version: proves the connection end to end (browser → Vite proxy → dashboard server).
// It counts trace lines and shows the last event id and the latest status time.
import { useEffect, useState } from 'react';

type Connection = 'connecting' | 'open' | 'reconnecting' | 'closed';

export function App() {
  const [connection, setConnection] = useState<Connection>('connecting');
  const [lines, setLines] = useState(0);
  const [lastId, setLastId] = useState<string>();
  const [statusAt, setStatusAt] = useState<string>();

  useEffect(() => {
    const source = new EventSource('/events');
    source.onopen = () => setConnection('open');
    // EventSource reconnects on its own after an error (readyState CONNECTING); it only
    // gives up (CLOSED) on a response that isn't a valid event stream, e.g. HTTP 404.
    source.onerror = () => setConnection(source.readyState === EventSource.CLOSED ? 'closed' : 'reconnecting');
    // Unnamed events are trace lines. The id the server sent is on the event, not on `source`.
    source.onmessage = (e: MessageEvent<string>) => {
      setLines((n) => n + 1);
      setLastId(e.lastEventId);
    };
    source.addEventListener('reset', () => setLines(0));
    source.addEventListener('status', (e: MessageEvent<string>) => setStatusAt(JSON.parse(e.data).at));
    return () => source.close();
  }, []);

  return (
    <main>
      <h1>CDC pipeline</h1>
      <p>Connection: {connection}</p>
      <p>Trace lines received: {lines}</p>
      <p>Last event id: {lastId ?? '–'}</p>
      <p>Latest status reading: {statusAt ?? '–'}</p>
    </main>
  );
}
