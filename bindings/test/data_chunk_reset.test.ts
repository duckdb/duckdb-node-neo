import duckdb from '@duckdb/node-bindings';
import { expect, suite, test } from 'vitest';
import { withConnection } from './utils/withConnection';

const vectorSize = duckdb.vector_size();

async function materializedChunk(connection: duckdb.Connection, sql: string) {
  const chunk = await duckdb.fetch_chunk(await duckdb.query(connection, sql));
  if (!chunk) throw new Error('no chunk');
  return chunk;
}

async function resultGetChunk(connection: duckdb.Connection, sql: string) {
  return duckdb.result_get_chunk(await duckdb.query(connection, sql), 0);
}

async function streamedChunk(connection: duckdb.Connection, sql: string) {
  const prepared = await duckdb.prepare(connection, sql);
  const result = await duckdb.execute_pending(duckdb.pending_prepared_streaming(prepared));
  expect(duckdb.result_is_streaming(result)).toBe(true);
  const chunk = await duckdb.fetch_chunk(result);
  if (!chunk) throw new Error('no chunk');
  return chunk;
}

// Writes i * 3 to rows [0, count), and checks that they read back.
function writeIntegers(vector: duckdb.Vector, count: number) {
  const values = new Int32Array(count);
  for (let i = 0; i < count; i++) {
    values[i] = i * 3;
  }
  duckdb.copy_data_to_vector(vector, 0, values.buffer, 0, count * 4);
  expect(new Uint8Array(duckdb.vector_get_data(vector, count * 4))).toEqual(new Uint8Array(values.buffer));
}

suite('data_chunk_reset', () => {
  const materializedSources = [
    ['fetch_chunk from a materialized result', materializedChunk],
    ['result_get_chunk', resultGetChunk],
  ] as const;

  for (const [name, getChunk] of materializedSources) {
    suite(name, () => {
      test('refills past the rows it had', async () => {
        await withConnection(async (connection) => {
          const chunk = await getChunk(connection, 'select range::INTEGER as i from range(5)');
          duckdb.data_chunk_reset(chunk);
          duckdb.data_chunk_set_size(chunk, 10);
          expect(duckdb.data_chunk_get_size(chunk)).toBe(10);
          writeIntegers(duckdb.data_chunk_get_vector(chunk, 0), 10);
        });
      });
      test('refills to duckdb_vector_size() rows, and no further', async () => {
        await withConnection(async (connection) => {
          const chunk = await getChunk(
            connection,
            `select range::INTEGER as i, range::VARCHAR as s, [range::VARCHAR]::VARCHAR[1] as a,
              {'n': range::INTEGER} as st from range(5)`,
          );
          duckdb.data_chunk_reset(chunk);
          duckdb.data_chunk_set_size(chunk, vectorSize);
          expect(duckdb.data_chunk_get_size(chunk)).toBe(vectorSize);
          const ints = duckdb.data_chunk_get_vector(chunk, 0);
          writeIntegers(ints, vectorSize);
          expect(() => duckdb.vector_get_data(ints, vectorSize * 4 + 1)).toThrowError(
            'Vector data range out of bounds',
          );
          expect(() =>
            duckdb.copy_data_to_vector(ints, vectorSize * 4, new ArrayBuffer(4), 0, 4),
          ).toThrowError('Vector data range out of bounds');
          duckdb.vector_get_validity(ints, vectorSize / 8);
          expect(() => duckdb.vector_get_validity(ints, vectorSize / 8 + 8)).toThrowError(
            'Vector validity range out of bounds',
          );
          // The string data is zeroed up to the new bound.
          const strings = duckdb.data_chunk_get_vector(chunk, 1);
          expect(duckdb.vector_get_string_data(strings, vectorSize - 1)?.length).toBe(0);
          expect(() => duckdb.vector_get_string_data(strings, vectorSize)).toThrowError(
            `Vector row index ${vectorSize} is out of range (capacity: ${vectorSize})`,
          );
          const arrayChild = duckdb.array_vector_get_child(duckdb.data_chunk_get_vector(chunk, 2));
          expect(duckdb.vector_get_string_data(arrayChild, vectorSize - 1)?.length).toBe(0);
          expect(() => duckdb.vector_get_string_data(arrayChild, vectorSize)).toThrowError('out of range');
          const structChild = duckdb.struct_vector_get_child(duckdb.data_chunk_get_vector(chunk, 3), 0);
          writeIntegers(structChild, vectorSize);
          expect(() => duckdb.vector_get_data(structChild, vectorSize * 4 + 1)).toThrowError(
            'Vector data range out of bounds',
          );
        });
      });
    });
  }

  test('refilled rows read back through SQL', async () => {
    await withConnection(async (connection) => {
      await duckdb.query(connection, 'create table t (i INTEGER)');
      const chunk = await materializedChunk(connection, 'select range::INTEGER as i from range(5)');
      duckdb.data_chunk_reset(chunk);
      duckdb.data_chunk_set_size(chunk, vectorSize);
      writeIntegers(duckdb.data_chunk_get_vector(chunk, 0), vectorSize);
      const appender = duckdb.appender_create(connection, null, 't');
      duckdb.append_data_chunk(appender, chunk);
      duckdb.appender_close_sync(appender);
      const sums = await materializedChunk(connection, 'select count(*)::INTEGER, sum(i)::INTEGER from t');
      const read = (column: number) =>
        new Int32Array(duckdb.vector_get_data(duckdb.data_chunk_get_vector(sums, column), 4).buffer)[0];
      expect(read(0)).toBe(vectorSize);
      expect(read(1)).toBe((3 * vectorSize * (vectorSize - 1)) / 2);
    });
  });

  test('a streamed chunk keeps its rows as its bound', async () => {
    await withConnection(async (connection) => {
      const chunk = await streamedChunk(connection, 'select range::INTEGER as i, range::VARCHAR as s from range(5)');
      duckdb.data_chunk_reset(chunk);
      // DuckDB allocated only the chunk's rows, so refuses more.
      expect(() => duckdb.data_chunk_set_size(chunk, 6)).toThrowError(
        'Data chunk size 6 is more than the chunk can hold',
      );
      expect(duckdb.data_chunk_get_size(chunk)).toBe(0);
      duckdb.data_chunk_set_size(chunk, 5);
      expect(duckdb.data_chunk_get_size(chunk)).toBe(5);
      const ints = duckdb.data_chunk_get_vector(chunk, 0);
      writeIntegers(ints, 5);
      expect(() => duckdb.vector_get_data(ints, 21)).toThrowError('Vector data range out of bounds');
      const strings = duckdb.data_chunk_get_vector(chunk, 1);
      expect(duckdb.vector_get_string_data(strings, 4)?.length).toBe(0);
      expect(() => duckdb.vector_get_string_data(strings, 5)).toThrowError(
        'Vector row index 5 is out of range (capacity: 5)',
      );
    });
  });

  test('a full streamed chunk refills to duckdb_vector_size() rows', async () => {
    await withConnection(async (connection) => {
      const chunk = await streamedChunk(connection, `select range::INTEGER as i from range(${vectorSize * 2})`);
      expect(duckdb.data_chunk_get_size(chunk)).toBe(vectorSize);
      duckdb.data_chunk_reset(chunk);
      duckdb.data_chunk_set_size(chunk, vectorSize);
      writeIntegers(duckdb.data_chunk_get_vector(chunk, 0), vectorSize);
    });
  });

  test('vectors taken before the reset keep their bound', async () => {
    await withConnection(async (connection) => {
      const chunk = await materializedChunk(connection, 'select range::INTEGER as i from range(5)');
      const before = duckdb.data_chunk_get_vector(chunk, 0);
      duckdb.data_chunk_reset(chunk);
      duckdb.data_chunk_set_size(chunk, 10);
      expect(() => duckdb.vector_get_data(before, 40)).toThrowError('Vector data range out of bounds');
      duckdb.vector_get_data(before, 20);
      duckdb.vector_get_data(duckdb.data_chunk_get_vector(chunk, 0), 40);
    });
  });
});
