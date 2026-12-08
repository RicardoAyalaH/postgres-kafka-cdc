// Dashboard server: streams logs/trace.jsonl to browsers as Server-Sent Events (GET /events).
//
// One follower polls the file and broadcasts each new line to every connected browser, with
// the byte offset just past the line as the event id. A browser that connects first gets the
// lines it is missing: those after its Last-Event-ID when it reconnects, otherwise the last
// WINDOW_MS of the file.
//
// File access is synchronous on purpose. Catch-up reads up to exactly the follower's offset and
// the browser joins the broadcast in the same turn of the event loop, so the follower can't
// append a line in between: no line is lost or sent twice. With async reads it could.
//
// Limitation: a browser that reads slower than lines arrive makes Node buffer the difference
// (res.write's return value is ignored). At this project's event rates that is a few KB.
import { closeSync, openSync, readSync, statSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { DEFAULT_TRACE_FILE } from '../shared/trace.ts';
import { formatEvent, resumeOffset, windowStart } from './sse.ts';
import { emptyTail, nextReadPosition, splitLines, wasTruncated, type Line } from './tail.ts';

const FILE = process.env.TRACE_FILE ?? DEFAULT_TRACE_FILE;
const HOST = '127.0.0.1'; // local only: the trace has row keys and timings, and there's no auth
const PORT = Number(process.env.DASHBOARD_PORT ?? 8787);
const POLL_MS = 100;
const HEARTBEAT_MS = 15_000;
const WINDOW_MS = 15 * 60_000;
const RETRY_MS = 2_000;

function fileSize(): number {
  try {
    return statSync(FILE).size;
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === 'ENOENT') return 0; // no trace written yet
    throw err;
  }
}

/** Bytes [start, end) of the file; fewer if it shrank meanwhile. */
function readRange(start: number, end: number): Buffer {
  if (end <= start) return Buffer.alloc(0);
  const buf = Buffer.alloc(end - start);
  const fd = openSync(FILE, 'r');
  try {
    let n = 0;
    while (n < buf.length) {
      const read = readSync(fd, buf, n, buf.length - n, start + n);
      if (read === 0) break;
      n += read;
    }
    return buf.subarray(0, n);
  } finally {
    closeSync(fd);
  }
}

const log = (message: string) => console.log(`${new Date().toISOString()} ${message}`);
const clients = new Set<ServerResponse>();
const broadcast = (chunk: string) => { for (const res of clients) res.write(chunk); };

// The follower starts after the last complete line already in the file.
let tail = splitLines(emptyTail(0), readRange(0, fileSize())).state;
log(`following ${FILE} from byte ${tail.offset}`);

function poll(): void {
  const size = fileSize();
  if (wasTruncated(tail, size)) {
    log(`file shrank to ${size} bytes: starting again from 0`);
    tail = emptyTail(0);
    // id 0, so a browser that reconnects later resumes from the start of the new file.
    broadcast(formatEvent({ id: '0', event: 'reset', data: '{}' }));
  }
  const from = nextReadPosition(tail);
  if (size <= from) return;
  const { lines, state } = splitLines(tail, readRange(from, size));
  tail = state;
  for (const line of lines) broadcast(formatEvent({ id: String(line.end), data: line.text }));
}

function handleEvents(req: IncomingMessage, res: ServerResponse): void {
  const started = performance.now();
  const readUpTo = tail.offset;
  const header = req.headers['last-event-id'];
  const isLineStart = (offset: number) => offset === 0 || readRange(offset - 1, offset)[0] === 0x0a;
  const resumeAt = resumeOffset(typeof header === 'string' ? header : undefined, readUpTo, isLineStart);

  let lines: Line[];
  let from: number;
  if (resumeAt !== undefined) {
    from = resumeAt;
    lines = splitLines(emptyTail(from), readRange(from, readUpTo)).lines;
  } else {
    const all = splitLines(emptyTail(0), readRange(0, readUpTo)).lines;
    from = windowStart(all, Date.now() - WINDOW_MS, readUpTo);
    lines = all.filter((l) => l.end > from);
  }

  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache',
    Connection: 'keep-alive',
  });
  res.write(`retry: ${RETRY_MS}\n\n`);
  const how = resumeAt !== undefined ? 'resume' : 'window';
  // No id: an event without one leaves the browser's last event id as it was.
  res.write(formatEvent({ event: 'hello', data: JSON.stringify({ start: how, from, readUpTo, lines: lines.length }) }));
  for (const line of lines) res.write(formatEvent({ id: String(line.end), data: line.text }));
  clients.add(res);

  const ms = (performance.now() - started).toFixed(1);
  log(`client connected (${how} from byte ${from}, ${lines.length} lines, ${ms} ms); ${clients.size} connected`);
  req.on('close', () => {
    clients.delete(res);
    log(`client disconnected; ${clients.size} connected`);
  });
}

const server = createServer((req, res) => {
  if (req.method === 'GET' && req.url === '/events') return handleEvents(req, res);
  res.writeHead(404, { 'Content-Type': 'text/plain' }).end('not found\n');
});

const pollTimer = setInterval(poll, POLL_MS);
// A comment line: browsers ignore it, but it keeps idle connections from being timed out.
const heartbeatTimer = setInterval(() => broadcast(': ping\n\n'), HEARTBEAT_MS);

server.listen(PORT, HOST, () => log(`listening on http://${HOST}:${PORT}/events`));

function shutdown(): void {
  clearInterval(pollTimer);
  clearInterval(heartbeatTimer);
  for (const res of clients) res.end(); // server.close() waits for open responses
  server.close(() => process.exit(0));
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
