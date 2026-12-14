import duckdb from '@duckdb/node-bindings';
import { execFile } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';
import { withConnection } from './utils/withConnection';

// Without the string data zeroed, or input resets refused, the fixture's
// scenarios read uninitialized or freed memory and can crash the process, so
// they run in a child process, which checks each result itself.

const fixturePath = fileURLToPath(new URL('./fixtures/stringData.cjs', import.meta.url));
const bindingsRoot = fileURLToPath(new URL('..', import.meta.url));

// Each scenario takes well under a second. This must stay below the per-test
// timeout, so that execFile, not vitest, kills a hung child.
const exitTimeoutMs = 15000;
const testTimeoutMs = 30000;

async function expectSurvives(scenario: string) {
  const result = await new Promise<{ stdout: string; stderr: string; code: number | null; signal: NodeJS.Signals | null }>(
    (resolve) => {
      const child = execFile(
        process.execPath,
        [fixturePath, scenario],
        { cwd: bindingsRoot, timeout: exitTimeoutMs },
        (_error, stdout, stderr) => {
          resolve({ stdout, stderr, code: child.exitCode, signal: child.signalCode });
        },
      );
    },
  );
  expect(
    { code: result.code, signal: result.signal, stderr: result.stderr },
    `scenario "${scenario}"`,
  ).toEqual({ code: 0, signal: null, stderr: '' });
  expect(result.stdout.trim()).toBe('done');
}

const longString = (i: number) => `a string longer than twelve bytes ${i}`;

const varcharType = () => duckdb.create_logical_type(duckdb.Type.VARCHAR);

function readString(vector: duckdb.Vector, row: number): string | null {
  const bytes = duckdb.vector_get_string_data(vector, row);
  return bytes ? Buffer.from(bytes).toString('utf8') : null;
}

function rangeMessage(row: number, capacity: number) {
  return `Vector row index ${row} is out of range (capacity: ${capacity})`;
}

async function fetchFirstChunk(connection: duckdb.Connection, sql: string) {
  const result = await duckdb.query(connection, sql);
  return (await duckdb.fetch_chunk(result))!;
}

suite('vector_get_string_data', () => {
  test('reads inlined and non-inlined strings, and null for a NULL row', async () => {
    await withConnection(async (connection) => {
      const chunk = await fetchFirstChunk(
        connection,
        `select * from (values ('short'), (''), ('exactly12byt'), ('thirteen byte'), (null), ('${longString(5)}'))`,
      );
      const vector = duckdb.data_chunk_get_vector(chunk, 0);
      expect([0, 1, 2, 3, 4, 5].map((row) => readString(vector, row))).toEqual([
        'short',
        '',
        'exactly12byt',
        'thirteen byte',
        null,
        longString(5),
      ]);
    });
  });
  test('reads every string type as bytes', async () => {
    await withConnection(async (connection) => {
      const chunk = await fetchFirstChunk(
        connection,
        `select 'a blob longer than twelve bytes'::BLOB, '010110'::BIT, '1606938044258990275541962092341162602522202993782792835301376'::BIGNUM, 'POINT(1 2)'::GEOMETRY`,
      );
      const read = (column: number) =>
        Buffer.from(duckdb.vector_get_string_data(duckdb.data_chunk_get_vector(chunk, column), 0)!);
      expect(read(0).toString('utf8')).toBe('a blob longer than twelve bytes');
      expect(read(1).length).toBe(2); // a padding byte, then the bits
      expect(read(2).length).toBe(3 + 26); // a 3-byte header, then 2^200's 26 bytes
      expect(read(3).length).toBeGreaterThan(12);
    });
  });
  test('refuses a row past the rows the vector holds', async () => {
    await withConnection(async (connection) => {
      const chunk = await fetchFirstChunk(connection, `select '${longString(0)}' from range(3)`);
      const vector = duckdb.data_chunk_get_vector(chunk, 0);
      expect(readString(vector, 2)).toBe(longString(0));
      expect(() => duckdb.vector_get_string_data(vector, 3)).toThrowError(rangeMessage(3, 3));
      expect(() => duckdb.vector_get_string_data(vector, 2 ** 32 - 1)).toThrowError(
        rangeMessage(2 ** 32 - 1, 3),
      );
    });
  });
  test('refuses a vector that does not hold strings', () => {
    const vector = duckdb.create_vector(duckdb.create_logical_type(duckdb.Type.INTEGER), 4);
    expect(() => duckdb.vector_get_string_data(vector, 0)).toThrowError('Vector does not hold strings');
  });
  test('reads strings assigned to a vector from create_vector', () => {
    const vector = duckdb.create_vector(varcharType(), 4);
    duckdb.vector_assign_string_element(vector, 0, 'short');
    duckdb.vector_assign_string_element(vector, 3, longString(3));
    expect(readString(vector, 0)).toBe('short');
    expect(readString(vector, 3)).toBe(longString(3));
    expect(() => duckdb.vector_get_string_data(vector, 4)).toThrowError(rangeMessage(4, 4));
  });
  test('reads list, struct and array children within their rows', async () => {
    await withConnection(async (connection) => {
      const chunk = await fetchFirstChunk(
        connection,
        `select ['a', '${longString(1)}', 'c'], {'s': '${longString(2)}'}, ['x', '${longString(3)}']::VARCHAR[2]`,
      );
      const listChild = duckdb.list_vector_get_child(duckdb.data_chunk_get_vector(chunk, 0));
      expect([0, 1, 2].map((row) => readString(listChild, row))).toEqual(['a', longString(1), 'c']);
      expect(() => duckdb.vector_get_string_data(listChild, 3)).toThrowError(rangeMessage(3, 3));

      const structChild = duckdb.struct_vector_get_child(duckdb.data_chunk_get_vector(chunk, 1), 0);
      expect(readString(structChild, 0)).toBe(longString(2));
      expect(() => duckdb.vector_get_string_data(structChild, 1)).toThrowError(rangeMessage(1, 1));

      const arrayChild = duckdb.array_vector_get_child(duckdb.data_chunk_get_vector(chunk, 2));
      expect([0, 1].map((row) => readString(arrayChild, row))).toEqual(['x', longString(3)]);
      expect(() => duckdb.vector_get_string_data(arrayChild, 2)).toThrowError(rangeMessage(2, 2));
    });
  });
  test('a list child of a vector from create_vector holds the list size', () => {
    const list = duckdb.create_vector(duckdb.create_list_type(varcharType()), 4);
    duckdb.list_vector_reserve(list, 2);
    duckdb.list_vector_set_size(list, 2);
    const child = duckdb.list_vector_get_child(list);
    duckdb.vector_assign_string_element(child, 1, longString(1));
    expect(readString(child, 1)).toBe(longString(1));
    expect(() => duckdb.vector_get_string_data(child, 2)).toThrowError(rangeMessage(2, 2));
  });

  test('vectors taken before data_chunk_reset keep reading and writing strings', () => {
    const chunk = duckdb.create_data_chunk([varcharType()]);
    const vector = duckdb.data_chunk_get_vector(chunk, 0);
    duckdb.vector_assign_string_element(vector, 0, longString(0));
    duckdb.data_chunk_reset(chunk);
    expect(readString(vector, 0)).toBe('');
    duckdb.vector_assign_string_element(vector, 0, longString(1));
    expect(readString(vector, 0)).toBe(longString(1));
    expect(readString(duckdb.data_chunk_get_vector(chunk, 0), 0)).toBe(longString(1));
  });

  suite('unwritten rows read as empty strings', { timeout: testTimeoutMs }, () => {
    test('in a chunk from create_data_chunk, including struct and array children', async () => {
      await expectSurvives('created_chunk');
    });
    test('in a vector from create_vector', async () => {
      await expectSurvives('created_vector');
    });
    test('in the rows a list child gains from list_vector_set_size', async () => {
      await expectSurvives('grown_list');
    });
    test('in vectors taken before or after data_chunk_reset', async () => {
      await expectSurvives('vectors_across_reset');
    });
    test('in table function output chunks and scalar function output vectors', async () => {
      await expectSurvives('callback_outputs');
    });
  });

  suite('callback chunks', () => {
    test('a scalar function\'s input chunk refuses data_chunk_reset', { timeout: testTimeoutMs }, async () => {
      await expectSurvives('reset_callback_inputs');
    });
    test('a copy function\'s input chunk refuses data_chunk_reset', async () => {
      await withConnection(async (connection) => {
        const outcomes: unknown[] = [];
        const copy_function = duckdb.create_copy_function();
        duckdb.copy_function_set_name(copy_function, 'reset_format');
        duckdb.copy_function_set_sink(copy_function, (_info, input) => {
          try {
            duckdb.data_chunk_reset(input);
            outcomes.push('no error');
          } catch (e) {
            outcomes.push((e as Error).message);
          }
          outcomes.push(readString(duckdb.data_chunk_get_vector(input, 0), 0));
        });
        duckdb.register_copy_function(connection, copy_function);
        duckdb.destroy_copy_function_sync(copy_function);
        const dir = mkdtempSync(path.join(os.tmpdir(), 'duckdb-string-data-'));
        try {
          await duckdb.query(
            connection,
            `COPY (select '${longString(0)}') TO '${path.join(dir, 'out')}' (FORMAT reset_format)`,
          );
        } finally {
          rmSync(dir, { recursive: true, force: true });
        }
        expect(outcomes).toEqual(["Cannot reset a callback's input data chunk", longString(0)]);
      });
    });
    test('reads a scalar function\'s input strings during the callback', async () => {
      await withConnection(async (connection) => {
        const seen: (string | null)[] = [];
        let input: duckdb.Vector | undefined;
        const scalar_function = duckdb.create_scalar_function();
        duckdb.scalar_function_set_name(scalar_function, 'read_strings');
        duckdb.scalar_function_add_parameter(scalar_function, varcharType());
        duckdb.scalar_function_set_return_type(scalar_function, varcharType());
        duckdb.scalar_function_set_function(scalar_function, (_info, chunk, output) => {
          const rows = duckdb.data_chunk_get_size(chunk);
          input = duckdb.data_chunk_get_vector(chunk, 0);
          for (let row = 0; row < rows; row++) {
            seen.push(readString(input, row));
            duckdb.vector_assign_string_element(output, row, 'ok');
          }
          try {
            duckdb.vector_get_string_data(input, rows);
            seen.push('no error');
          } catch (e) {
            seen.push((e as Error).message);
          }
        });
        duckdb.register_scalar_function(connection, scalar_function);
        await duckdb.query(
          connection,
          `select read_strings(s) from (values ('short'), ('${longString(1)}'), (null)) t(s)`,
        );
        expect(seen).toEqual(['short', longString(1), null, rangeMessage(3, 3)]);
        expect(() => duckdb.vector_get_string_data(input!, 0)).toThrowError(
          'Vector used after its callback returned',
        );
      });
    });
    test('a table function\'s output chunk can be reset during the call', async () => {
      await withConnection(async (connection) => {
        const outcomes: unknown[] = [];
        const table_function = duckdb.create_table_function();
        duckdb.table_function_set_name(table_function, 'reset_output');
        duckdb.table_function_set_bind(table_function, (info) => {
          duckdb.bind_add_result_column(info, 's', varcharType());
        });
        duckdb.table_function_set_init(table_function, () => {});
        let done = false;
        duckdb.table_function_set_function(table_function, (_info, output) => {
          if (done) {
            duckdb.data_chunk_set_size(output, 0);
            return;
          }
          done = true;
          const before = duckdb.data_chunk_get_vector(output, 0);
          duckdb.vector_assign_string_element(before, 0, longString(0));
          outcomes.push(readString(before, 0));
          duckdb.data_chunk_reset(output);
          outcomes.push(readString(before, 0));
          duckdb.vector_assign_string_element(before, 0, longString(1));
          outcomes.push(readString(duckdb.data_chunk_get_vector(output, 0), 0));
          duckdb.data_chunk_set_size(output, 1);
        });
        duckdb.register_table_function(connection, table_function);
        const chunk = await fetchFirstChunk(connection, 'select * from reset_output()');
        expect(outcomes).toEqual([longString(0), '', longString(1)]);
        expect(readString(duckdb.data_chunk_get_vector(chunk, 0), 0)).toBe(longString(1));
      });
    });
  });
});
