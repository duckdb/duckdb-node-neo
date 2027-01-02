import duckdb from '@duckdb/node-bindings';
import { expect, test } from 'vitest';
import {
  ANY,
  ARRAY,
  BIGINT,
  DECIMAL,
  DuckDBConnection,
  DuckDBDataChunk,
  ENUM,
  INTEGER,
  LIST,
  STRUCT,
  VARCHAR,
} from '../src';

// `duckdb_create_data_chunk` returns null for a column type it will not
// accept, rather than reporting the refusal. Wrapped and handed to JS, that
// null looks like an empty chunk — `duckdb_data_chunk_get_column_count` reads
// it as zero columns — so every set* is a silent no-op and appending it
// crashes the process. ANY is such a type.
test('a data chunk cannot be created with a type DuckDB will not accept', () => {
  expect(() => DuckDBDataChunk.create([INTEGER, ANY])).toThrowError(
    'Cannot create a data chunk with these column types: INTEGER, ANY'
  );
  expect(() => DuckDBDataChunk.create([ANY])).toThrowError(
    'Cannot create a data chunk with these column types: ANY'
  );
  expect(() => DuckDBDataChunk.create([LIST(ANY)])).toThrowError(
    'Cannot create a data chunk with these column types: ANY[]'
  );
  expect(() =>
    DuckDBDataChunk.create([STRUCT({ a: INTEGER, v: ANY })])
  ).toThrowError('Cannot create a data chunk with these column types');
});

test('the refusal from the binding is preserved as the cause', () => {
  try {
    DuckDBDataChunk.create([ANY]);
    expect.unreachable();
  } catch (error) {
    expect((error as Error).cause).toBeInstanceOf(Error);
    expect(((error as Error).cause as Error).message).toContain(
      'One or more column types are not supported'
    );
  }
});

// DuckDB returns null for these types too. Using that null crashed the process.
test('a data chunk cannot be created with a type DuckDB refuses to create', () => {
  for (const [type, cause] of [
    [ARRAY(BIGINT, 100000), 'Failed to create ARRAY type of size 100000'],
    [DECIMAL(39, 0), 'Failed to create DECIMAL(39,0) type'],
    [
      ENUM(['a', 'a']),
      'Failed to create ENUM type. Its values may not be unique.',
    ],
  ] as const) {
    expect(() => DuckDBDataChunk.create([type], 1)).toThrowError(
      expect.objectContaining({
        message: `Cannot create a data chunk with these column types: ${type}`,
        cause: expect.objectContaining({ message: cause }),
      })
    );
  }
  expect(DuckDBDataChunk.create([ARRAY(BIGINT, 99999)], 1).columnCount).toBe(1);
});

test('accepted types, including none, still create a chunk', () => {
  expect(DuckDBDataChunk.create([INTEGER, VARCHAR]).columnCount).toBe(2);
  expect(DuckDBDataChunk.create([LIST(INTEGER)]).columnCount).toBe(1);
  // Zero columns is a legitimate chunk, not a refusal.
  expect(DuckDBDataChunk.create([]).columnCount).toBe(0);
});

test('reset gives the chunk new column vectors', () => {
  const longString = 'a string longer than twelve bytes';
  const chunk = DuckDBDataChunk.create([VARCHAR], 2);
  chunk.setColumnValues(0, [longString, 'short']);
  const before = chunk.getColumnVector(0);
  chunk.reset();
  expect(chunk.rowCount).toBe(0);
  const after = chunk.getColumnVector(0);
  expect(after).not.toBe(before);
  expect(after.itemCount).toBe(0);
  chunk.rowCount = 2;
  chunk.setColumnValues(0, ['short', longString]);
  expect(new DuckDBDataChunk(chunk.chunk).getColumnValues(0)).toEqual([
    'short',
    longString,
  ]);
});

test('a reset chunk from a materialized result refills past the rows it had', async () => {
  const connection = await DuckDBConnection.create();
  const sql = 'select range::INTEGER as i from range(5)';
  for (const chunk of [
    await (await connection.run(sql)).fetchChunk(),
    (await connection.run(sql)).getChunk(0),
  ]) {
    if (!chunk) throw new Error('no chunk');
    chunk.reset();
    chunk.rowCount = 10;
    chunk.setColumnValues(0, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    expect(chunk.getColumnValues(0)).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    const values = Array.from({ length: duckdb.vector_size() }, (_, i) => i);
    chunk.rowCount = values.length;
    chunk.setColumnValues(0, values);
    expect(chunk.getColumnValues(0)).toEqual(values);
  }
  connection.disconnectSync();
});

test('a reset chunk from a streaming result refills only the rows it had', async () => {
  const connection = await DuckDBConnection.create();
  const chunk = await (
    await connection.stream('select range::INTEGER as i from range(5)')
  ).fetchChunk();
  if (!chunk) throw new Error('no chunk');
  chunk.reset();
  chunk.rowCount = 5;
  chunk.setColumnValues(0, [5, 6, 7, 8, 9]);
  expect(chunk.getColumnValues(0)).toEqual([5, 6, 7, 8, 9]);
  chunk.reset();
  expect(() => {
    chunk.rowCount = 10;
  }).toThrowError('Data chunk size 10 is more than the chunk can hold');
  expect(chunk.rowCount).toBe(0);
  connection.disconnectSync();
});
