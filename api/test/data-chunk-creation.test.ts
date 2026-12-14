import { expect, test } from 'vitest';
import {
  ANY,
  DuckDBDataChunk,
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
