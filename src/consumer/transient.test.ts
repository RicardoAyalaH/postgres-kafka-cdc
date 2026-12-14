import { describe, expect, it } from 'vitest';
import { isTransientDbError } from './transient.ts';

/** An Error with a `code`, as Node's network errors and pg's DatabaseError carry one. */
function withCode(code: string, message = 'boom'): Error {
  return Object.assign(new Error(message), { code });
}

describe('isTransientDbError', () => {
  it.each([
    ['dest-db container stopped (name does not resolve)', withCode('ENOTFOUND', 'getaddrinfo ENOTFOUND dest-db')],
    ['nothing listening on the port', withCode('ECONNREFUSED')],
    ['connection reset', withCode('ECONNRESET')],
    ['database starting up (57P03)', withCode('57P03', 'the database system is starting up')],
    ['admin shutdown (57P01)', withCode('57P01', 'terminating connection due to administrator command')],
    ['SQLSTATE class 08', withCode('08006', 'connection failure')],
    ['pg-pool connect timeout', new Error('Connection terminated due to connection timeout')],
    ['socket closed mid-session', new Error('Connection terminated unexpectedly')],
  ])('retries: %s', (_label, err) => {
    expect(isTransientDbError(err)).toBe(true);
  });

  it.each([
    ['unique violation (23505)', withCode('23505', 'duplicate key value violates unique constraint')],
    ['permission denied (42501)', withCode('42501', 'permission denied for table orders')],
    ['query timeout: may be a lock, not an outage', new Error('Query read timeout')],
    ['a message that only contains a transient one', new Error('wrapped: Connection terminated unexpectedly')],
    ['an error-like object that is not an Error', { code: 'ECONNREFUSED', message: 'x' }],
    ['a string', 'ECONNREFUSED'],
  ])('does not retry: %s', (_label, err) => {
    expect(isTransientDbError(err)).toBe(false);
  });
});
