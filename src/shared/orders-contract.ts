// The replica's contract: the source `orders` columns that the destination copies.
//
// The destination is a declared projection of the source table, not a full copy. Columns
// added to the source later are ignored until they are added here (and to the destination
// schema in db/dest/init); a contract column that disappears from an event stops the
// consumer. The consumer's statements and verify's checksum are both built from this list,
// so they can't disagree about what "the replica matches" means.
//
// Order matters: it is the order of the statement's parameters and of the checksum's row
// text. The names are interpolated into SQL, which is safe only because they are constants
// in this file, never input.

export type ContractColumn = {
  name: string;
  /** The JSON type Debezium sends: numeric(10,2) and timestamps arrive as strings. */
  json: 'integer' | 'string';
};

export const ORDER_COLUMNS = [
  { name: 'id', json: 'integer' },
  { name: 'customer_name', json: 'string' },
  { name: 'status', json: 'string' },
  { name: 'amount', json: 'string' },
  { name: 'created_at', json: 'string' },
  { name: 'updated_at', json: 'string' },
] as const satisfies readonly ContractColumn[];

export const ORDER_COLUMN_NAMES: readonly string[] = ORDER_COLUMNS.map((c) => c.name);
