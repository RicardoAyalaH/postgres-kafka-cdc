// Which dest-db errors are worth retrying: those that mean "can't reach the database right
// now" (it is restarting, its host doesn't resolve, the connection dropped). Retrying a
// write is safe because every statement is guarded by the row's source LSN: if an attempt
// did commit before its connection broke, the retry matches 0 rows and counts as stale.
//
// Anything else (an event that doesn't map, a constraint violation, a query timeout) is
// not retried: retrying wouldn't change the outcome, or would hide a problem.

/** Node's network error codes for a host that can't be resolved or reached. */
const NETWORK_CODES = new Set([
  'ECONNREFUSED', // nothing listening: the server is down
  'ECONNRESET',
  'ENOTFOUND',    // the name doesn't resolve: a stopped Compose container
  'EAI_AGAIN',    // DNS temporarily failed
  'ETIMEDOUT',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'EPIPE',
]);

/** Postgres SQLSTATE codes for a server that is shutting down or starting up. */
const SERVER_STATE_CODES = new Set([
  '57P01', // admin_shutdown
  '57P02', // crash_shutdown
  '57P03', // cannot_connect_now: "the database system is starting up"
]);

/**
 * Messages pg and pg-pool throw without a code (checked in pg 8.23.1, pg-pool 3.14.0).
 * Matching text is brittle: if a pg upgrade rewords one, that error stops being retried
 * (the consumer exits as before), which is the safe direction.
 */
const PG_MESSAGES = [
  'Connection terminated due to connection timeout', // pg-pool: connectionTimeoutMillis
  'Connection terminated unexpectedly',               // pg: the socket closed mid-session
  'timeout exceeded when trying to connect',          // pg-pool: waiting for a pooled client
];

export function isTransientDbError(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  const code = (err as { code?: unknown }).code;
  if (typeof code === 'string') {
    if (NETWORK_CODES.has(code) || SERVER_STATE_CODES.has(code)) return true;
    if (/^08[0-9A-Z]{3}$/.test(code)) return true; // SQLSTATE class 08: connection exception
  }
  return PG_MESSAGES.includes(err.message);
}
