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
// While at least one browser is connected, it also sends `status` events every STATUS_MS:
// the raw connector, slot and consumer-offset readings that npm run verify uses (no
// checksum: it hashes both tables). They have no id, so a browser's last event id stays a
// byte offset in the file.
//
// Every other GET serves the built dashboard from dashboard/dist (npm run build there), so
// the page and /events share one origin. During development Vite serves the page instead and
// proxies /events here.
//
// Limitation: a browser that reads slower than lines arrive makes Node buffer the difference
// (res.write's return value is ignored). At this project's event rates that is a few KB.
import '../consumer/check-node.ts'; // first: must run before the Kafka client loads its native binary
import { closeSync, openSync, readSync, statSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { resolve } from 'node:path';
import { DEFAULT_TRACE_FILE } from '../shared/trace.ts';
import { createPipelineReadings, read } from '../verify/readings.ts';
import { formatEvent, resumeOffset, windowStart } from './sse.ts';
import { staticTarget } from './static.ts';
import { emptyTail, nextReadPosition, splitLines, wasTruncated, type Line } from './tail.ts';

const FILE = process.env.TRACE_FILE ?? DEFAULT_TRACE_FILE;
const HOST = '127.0.0.1'; // local only: the trace has row keys and timings, and there's no auth
const PORT = Number(process.env.DASHBOARD_PORT ?? 8787);
const POLL_MS = 100;
const HEARTBEAT_MS = 15_000;
const WINDOW_MS = 15 * 60_000;
const RETRY_MS = 2_000;
const STATUS_MS = 2_000;
const DIST = resolve(import.meta.dirname, '../../dashboard/dist');

const pipeline = createPipelineReadings((name) => {
  const value = process.env[name];
  if (value) return value;
  console.error(`dashboard-server: missing environment variable ${name} (see .env.example)`);
  process.exit(2);
});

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

// Status polling runs only while someone is watching. A setTimeout chain rather than
// setInterval: a reading can take up to READ_TIMEOUT_MS, and polls must not overlap.
let statusActive = false; // a poll is running or scheduled
let statusTimer: NodeJS.Timeout | undefined;
let latestStatus: string | undefined;

async function pollStatus(): Promise<void> {
  // read() turns every failure into a failed reading, so this never rejects.
  const [connector, slot, offsets] = await Promise.all([
    read(pipeline.readConnector),
    read(pipeline.readSlot),
    read(pipeline.readOffsets),
  ]);
  latestStatus = formatEvent({ event: 'status', data: JSON.stringify({ at: new Date().toISOString(), connector, slot, offsets }) });
  broadcast(latestStatus);
  if (clients.size > 0) {
    statusTimer = setTimeout(pollStatus, STATUS_MS);
  } else {
    statusActive = false;
    log('no clients: status polling paused');
  }
}

function startStatus(): void {
  if (statusActive) return;
  statusActive = true;
  log('status polling started');
  void pollStatus();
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
  // While polling, the latest reading is at most STATUS_MS old; otherwise the poll that
  // startStatus begins now sends a fresh one.
  if (statusActive && latestStatus) res.write(latestStatus);
  clients.add(res);

  const ms = (performance.now() - started).toFixed(1);
  log(`client connected (${how} from byte ${from}, ${lines.length} lines, ${ms} ms); ${clients.size} connected`);
  startStatus();
  req.on('close', () => {
    clients.delete(res);
    log(`client disconnected; ${clients.size} connected`);
  });
}

// Async, unlike the trace reads above: nothing here has to happen in one event-loop turn.
async function handleStatic(req: IncomingMessage, res: ServerResponse): Promise<void> {
  const target = staticTarget(req.url ?? '/', DIST);
  if (target.kind === 'bad-request') return void res.writeHead(400, { 'Content-Type': 'text/plain' }).end('bad request\n');
  if (target.kind === 'not-found') return void res.writeHead(404, { 'Content-Type': 'text/plain' }).end('not found\n');
  let body: Buffer;
  try {
    body = await readFile(target.path);
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code !== 'ENOENT' && code !== 'EISDIR') {
      log(`reading ${target.path} failed: ${String(err)}`);
      return void res.writeHead(500, { 'Content-Type': 'text/plain' }).end('internal error\n');
    }
    const hint = target.path === resolve(DIST, 'index.html') ? ' (dashboard not built: run npm run build in dashboard/)' : '';
    return void res.writeHead(404, { 'Content-Type': 'text/plain' }).end(`not found${hint}\n`);
  }
  res.writeHead(200, {
    'Content-Type': target.contentType,
    'Content-Length': body.length,
    'Cache-Control': target.cacheControl,
    'X-Content-Type-Options': 'nosniff', // never guess a type from the content
  });
  res.end(req.method === 'HEAD' ? undefined : body);
}

const server = createServer((req, res) => {
  if (req.method === 'GET' && req.url === '/events') return handleEvents(req, res);
  if (req.method === 'GET' || req.method === 'HEAD') return void handleStatic(req, res);
  res.writeHead(405, { 'Content-Type': 'text/plain', Allow: 'GET, HEAD' }).end('method not allowed\n');
});

const pollTimer = setInterval(poll, POLL_MS);
// A comment line: browsers ignore it, but it keeps idle connections from being timed out.
const heartbeatTimer = setInterval(() => broadcast(': ping\n\n'), HEARTBEAT_MS);

server.listen(PORT, HOST, () => log(`listening on http://${HOST}:${PORT}/ (dashboard from ${DIST})`));

function shutdown(): void {
  clearInterval(pollTimer);
  clearInterval(heartbeatTimer);
  clearTimeout(statusTimer);
  for (const res of clients) res.end(); // server.close() waits for open responses
  server.close(() => void pipeline.close().then(() => process.exit(0)));
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
