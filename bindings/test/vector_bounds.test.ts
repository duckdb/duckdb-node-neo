import duckdb from '@duckdb/node-bindings';
import { execFile } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';
import { withConnection } from './utils/withConnection';

// Without the checks these scenarios crash the process, so they run in a child
// process, which checks each result itself.

const fixturePath = fileURLToPath(
  new URL('./fixtures/vectorBounds.cjs', import.meta.url),
);
const bindingsRoot = fileURLToPath(new URL('..', import.meta.url));

// Each scenario takes well under a second. This must stay below the per-test
// timeout, so that execFile, not vitest, kills a hung child.
const exitTimeoutMs = 15000;
const testTimeoutMs = 30000;

interface FixtureResult {
  stdout: string;
  stderr: string;
  code: number | null;
  signal: NodeJS.Signals | null;
}

function runFixture(scenario: string): Promise<FixtureResult> {
  return new Promise((resolve) => {
    const child = execFile(
      process.execPath,
      ['--expose-gc', fixturePath, scenario],
      { cwd: bindingsRoot, timeout: exitTimeoutMs },
      (_error, stdout, stderr) => {
        resolve({ stdout, stderr, code: child.exitCode, signal: child.signalCode });
      },
    );
  });
}

async function expectSurvives(scenario: string) {
  const result = await runFixture(scenario);
  expect(
    { code: result.code, signal: result.signal, stderr: result.stderr },
    `scenario "${scenario}"`,
  ).toEqual({ code: 0, signal: null, stderr: '' });
  expect(result.stdout.trim()).toBe('done');
}

const integerType = () => duckdb.create_logical_type(duckdb.Type.INTEGER);

function integerChunkVector() {
  const chunk = duckdb.create_data_chunk([integerType()]);
  return { chunk, vector: duckdb.data_chunk_get_vector(chunk, 0) };
}

function int32s(values: number[]): ArrayBuffer {
  return new Int32Array(values).buffer;
}

function readInt32s(vector: duckdb.Vector, count: number): number[] {
  const data = duckdb.vector_get_data(vector, count * 4);
  return Array.from(new Int32Array(data.buffer, data.byteOffset, count));
}

suite('vector bounds', { timeout: testTimeoutMs }, () => {
  suite('crashes become errors', () => {
    test('copying to a validity mask that is not writable', async () => {
      await expectSurvives('null_validity_write');
    });
    test("looking up an entry through another instance's client context after the catalog's instance closes", async () => {
      await expectSurvives('catalog_other_instance_closed');
    });
    test('reading past a chunk vector', async () => {
      await expectSurvives('chunk_vector_over_read');
    });
    test('writing past a chunk vector', async () => {
      await expectSurvives('chunk_vector_over_write');
    });
    test('reading and writing past a vector after vector_reference_value', async () => {
      await expectSurvives('reference_value_shrinks');
    });
    test('vector_reference_value on a chunk vector', async () => {
      await expectSurvives('reference_value_on_chunk_vector');
    });
    test('vector_reference_value with a value of another type', async () => {
      await expectSurvives('reference_value_of_another_type');
    });
    test('a child taken before vector_reference_value', async () => {
      await expectSurvives('child_after_reference_value');
    });
    test('a child used after its create_vector parent is collected', async () => {
      await expectSurvives('child_outlives_parent');
    });
    test('assigning a string past a vector', async () => {
      await expectSurvives('string_row_out_of_range');
    });
    test('assigning a string to a vector that does not hold strings', async () => {
      await expectSurvives('string_into_integer_vector');
    });
    test.each([
      ['list_vector_get_child', 'list_get_child_of_another_kind'],
      ['list_vector_get_size', 'list_get_size_of_another_kind'],
      ['list_vector_set_size', 'list_set_size_of_another_kind'],
      ['list_vector_reserve', 'list_reserve_of_another_kind'],
      ['array_vector_get_child', 'array_get_child_of_another_kind'],
    ])('%s on a vector of another kind', async (_name, scenario) => {
      await expectSurvives(scenario);
    });
    test('reading and writing past a flattened constant array argument', async () => {
      await expectSurvives('flattened_constant_array');
    });
    test('create_vector with a size that overflows', async () => {
      await expectSurvives('create_vector_size_overflow');
    });
    test('create_data_chunk with a size that overflows', async () => {
      await expectSurvives('create_data_chunk_size_overflow');
    });
    test('a table function output chunk whose size overflows', async () => {
      await expectSurvives('table_function_output_size_overflow');
    });
    test('a scalar function output vector whose size overflows', async () => {
      await expectSurvives('scalar_function_output_size_overflow');
    });
    test('a result chunk vector whose size overflows', async () => {
      await expectSurvives('result_chunk_size_overflow');
    });
    test('a scalar function input vector whose size overflows', async () => {
      await expectSurvives('scalar_function_input_size_overflow');
    });
    test('a copy sink input vector whose size overflows', async () => {
      await expectSurvives('copy_input_size_overflow');
    });
  });

  suite('large vector sizes', () => {
    const arrayType = (type: duckdb.LogicalType, sizes: number[]) =>
      sizes.reduce((child, size) => duckdb.create_array_type(child, size), type);

    // The check assumes 16 bytes an element, so 2^60 - 1 is the limit.
    const largestSizes = [65536, 65536, 65536, 4095];
    const sizeMessage = /^Vector size overflows 64 bits/;

    test('the largest size that does not overflow reaches DuckDB', () => {
      // Empty structs take no memory, so DuckDB can create this one.
      const empty = duckdb.create_struct_type([], []);
      const vector = duckdb.create_vector(arrayType(empty, largestSizes), 1);
      expect(vector).toBeTruthy();
      expect(() => duckdb.create_vector(arrayType(empty, [65536, 65536, 65536, 4096]), 1)).toThrowError(sizeMessage);
      // DuckDB refuses to allocate this much, and reports it.
      const varchar = duckdb.create_logical_type(duckdb.Type.VARCHAR);
      expect(() => duckdb.create_vector(arrayType(varchar, largestSizes), 1)).toThrowError('Failed to create vector');
      expect(() => duckdb.create_data_chunk([arrayType(varchar, [65536, 65536, 65536, 1])])).toThrowError(
        'Failed to create data chunk',
      );
    });
    test("a list's child has as many rows as the list only in a chunk", () => {
      // Thirteen levels of ARRAY[16] of LIST: 2048 * 16^13 rows at the innermost
      // level of a chunk, but 2048 * 16 at each level of a created vector.
      let type = integerType();
      for (let i = 0; i < 13; i++) {
        type = duckdb.create_array_type(duckdb.create_list_type(type), 16);
      }
      expect(() => duckdb.create_data_chunk([type])).toThrowError(sizeMessage);
      let vector = duckdb.create_vector(type, 1);
      for (let i = 0; i < 13; i++) {
        const list = duckdb.array_vector_get_child(vector);
        duckdb.list_vector_set_size(list, 1);
        vector = duckdb.list_vector_get_child(list);
      }
      duckdb.copy_data_to_vector(vector, 0, int32s([42]), 0, 4);
      expect(readInt32s(vector, 1)).toEqual([42]);
    });
  });

  suite('source ranges', () => {
    const sourceMessage = 'Source data range out of bounds';
    test('copy_data_to_vector refuses a range past the source', () => {
      const { vector } = integerChunkVector();
      // This used to copy JS heap memory into the vector.
      expect(() =>
        duckdb.copy_data_to_vector(vector, 0, new ArrayBuffer(8), 0, 8192),
      ).toThrowError(sourceMessage);
      expect(() =>
        duckdb.copy_data_to_vector(vector, 0, new ArrayBuffer(8), 4, 8),
      ).toThrowError(sourceMessage);
      expect(() =>
        duckdb.copy_data_to_vector(vector, 0, new ArrayBuffer(8), 9, 0),
      ).toThrowError(sourceMessage);
    });
    test('copy_data_to_vector_validity refuses a range past the source', () => {
      const { vector } = integerChunkVector();
      duckdb.vector_ensure_validity_writable(vector);
      expect(() =>
        duckdb.copy_data_to_vector_validity(vector, 0, new ArrayBuffer(8), 0, 16),
      ).toThrowError(sourceMessage);
    });
    test('the offset and count do not overflow', () => {
      const { vector } = integerChunkVector();
      duckdb.vector_ensure_validity_writable(vector);
      const max = 0xffffffff;
      expect(() =>
        duckdb.copy_data_to_vector(vector, 0, new ArrayBuffer(8), max, max),
      ).toThrowError(sourceMessage);
      expect(() =>
        duckdb.copy_data_to_vector_validity(vector, 0, new ArrayBuffer(8), max, 2),
      ).toThrowError(sourceMessage);
    });
    test('a range ending at the end of the source copies', () => {
      const { vector } = integerChunkVector();
      duckdb.copy_data_to_vector(vector, 0, int32s([0, 7, 8, 9]), 4, 12);
      expect(readInt32s(vector, 3)).toEqual([7, 8, 9]);
    });
  });

  suite('validity', () => {
    test('copies to a writable validity mask', () => {
      const { vector } = integerChunkVector();
      expect(duckdb.vector_get_validity(vector, 8)).toBeNull();
      duckdb.vector_ensure_validity_writable(vector);
      const mask = new BigUint64Array([0b101n]);
      duckdb.copy_data_to_vector_validity(vector, 0, mask.buffer, 0, 8);
      const validity = duckdb.vector_get_validity(vector, 8);
      expect(validity).not.toBeNull();
      expect(duckdb.validity_row_is_valid(validity, 0)).toBe(true);
      expect(duckdb.validity_row_is_valid(validity, 1)).toBe(false);
      expect(duckdb.validity_row_is_valid(validity, 2)).toBe(true);
    });
  });

  suite('vector data ranges', () => {
    const dataMessage = 'Vector data range out of bounds';
    const validityMessage = 'Vector validity range out of bounds';
    const vectorSize = duckdb.vector_size();

    function expectDataBound(vector: duckdb.Vector, bytes: number) {
      expect(duckdb.vector_get_data(vector, bytes).length).toBe(bytes);
      expect(() => duckdb.vector_get_data(vector, bytes + 1)).toThrowError(dataMessage);
      duckdb.copy_data_to_vector(vector, 0, new ArrayBuffer(bytes), 0, bytes);
      if (bytes > 0) {
        duckdb.copy_data_to_vector(vector, bytes - 1, new ArrayBuffer(1), 0, 1);
      }
      expect(() =>
        duckdb.copy_data_to_vector(vector, bytes, new ArrayBuffer(1), 0, 1),
      ).toThrowError(dataMessage);
    }

    function expectValidityBound(vector: duckdb.Vector, rows: number) {
      const bytes = Math.ceil(rows / 64) * 8;
      duckdb.vector_ensure_validity_writable(vector);
      expect(duckdb.vector_get_validity(vector, bytes)!.length).toBe(bytes);
      expect(() => duckdb.vector_get_validity(vector, bytes + 1)).toThrowError(validityMessage);
      duckdb.copy_data_to_vector_validity(vector, 0, new ArrayBuffer(bytes), 0, bytes);
      expect(() =>
        duckdb.copy_data_to_vector_validity(vector, bytes, new ArrayBuffer(1), 0, 1),
      ).toThrowError(validityMessage);
    }

    test('a chunk vector holds vector_size() rows', () => {
      const { vector } = integerChunkVector();
      expectDataBound(vector, vectorSize * 4);
      expectValidityBound(vector, vectorSize);
    });
    test('a vector from create_vector holds its capacity', () => {
      const vector = duckdb.create_vector(integerType(), 100);
      expectDataBound(vector, 400);
      expectValidityBound(vector, 100);
    });
    test('the target offset and count do not overflow', () => {
      const { vector } = integerChunkVector();
      expect(() =>
        duckdb.copy_data_to_vector(vector, 0xffffffff, new ArrayBuffer(8), 0, 8),
      ).toThrowError(dataMessage);
    });
    test.each([
      ['BOOLEAN', 1],
      ['TINYINT', 1],
      ['UTINYINT', 1],
      ['SMALLINT', 2],
      ['USMALLINT', 2],
      ['INTEGER', 4],
      ['UINTEGER', 4],
      ['FLOAT', 4],
      ['DATE', 4],
      ['SQLNULL', 4],
      ['BIGINT', 8],
      ['UBIGINT', 8],
      ['DOUBLE', 8],
      ['TIMESTAMP', 8],
      ['TIMESTAMP_S', 8],
      ['TIMESTAMP_MS', 8],
      ['TIMESTAMP_NS', 8],
      ['TIMESTAMP_TZ', 8],
      ['TIMESTAMP_TZ_NS', 8],
      ['TIME', 8],
      ['TIME_NS', 8],
      ['TIME_TZ', 8],
      ['INTERVAL', 16],
      ['HUGEINT', 16],
      ['UHUGEINT', 16],
      ['UUID', 16],
      ['VARCHAR', 16],
      ['BLOB', 16],
      ['BIT', 16],
      ['BIGNUM', 16],
      ['GEOMETRY', 16],
    ] as const)('%s has %i-byte rows', (typeName, width) => {
      const vector = duckdb.create_vector(duckdb.create_logical_type(duckdb.Type[typeName]), 10);
      expect(duckdb.vector_get_data(vector, 10 * width).length).toBe(10 * width);
      expect(() => duckdb.vector_get_data(vector, 10 * width + 1)).toThrowError(dataMessage);
    });
    test.each([
      [4, 2],
      [9, 4],
      [18, 8],
      [38, 16],
    ])('DECIMAL(%i) has %i-byte rows', (precision, width) => {
      const vector = duckdb.create_vector(duckdb.create_decimal_type(precision, 0), 10);
      expect(duckdb.vector_get_data(vector, 10 * width).length).toBe(10 * width);
      expect(() => duckdb.vector_get_data(vector, 10 * width + 1)).toThrowError(dataMessage);
    });
    test.each([
      [2, 1],
      [300, 2],
      [70000, 4],
    ])('an ENUM of %i values has %i-byte rows', (count, width) => {
      const names = Array.from({ length: count }, (_, i) => `v${i}`);
      const vector = duckdb.create_vector(duckdb.create_enum_type(names), 10);
      expect(duckdb.vector_get_data(vector, 10 * width).length).toBe(10 * width);
      expect(() => duckdb.vector_get_data(vector, 10 * width + 1)).toThrowError(dataMessage);
    });
    test('LIST and MAP rows are 16-byte entries', () => {
      for (const type of [
        duckdb.create_list_type(integerType()),
        duckdb.create_map_type(integerType(), integerType()),
      ]) {
        const vector = duckdb.create_vector(type, 10);
        expect(duckdb.vector_get_data(vector, 160).length).toBe(160);
        expect(() => duckdb.vector_get_data(vector, 161)).toThrowError(dataMessage);
      }
    });
    test('STRUCT and ARRAY vectors have no data of their own, only validity', () => {
      for (const type of [
        duckdb.create_struct_type([integerType()], ['a']),
        duckdb.create_array_type(integerType(), 3),
      ]) {
        const vector = duckdb.create_vector(type, 10);
        expect(duckdb.vector_get_data(vector, 0).length).toBe(0);
        expect(() => duckdb.vector_get_data(vector, 1)).toThrowError(dataMessage);
        expectValidityBound(vector, 10);
      }
    });
    test('a struct child holds its parent\'s rows', () => {
      const vector = duckdb.create_vector(duckdb.create_struct_type([integerType()], ['a']), 10);
      expectDataBound(duckdb.struct_vector_get_child(vector, 0), 40);
      expectValidityBound(duckdb.struct_vector_get_child(vector, 0), 10);
    });
    test('struct entry indexes are checked', () => {
      const structVector = duckdb.create_vector(
        duckdb.create_struct_type([integerType(), integerType()], ['a', 'b']),
        10,
      );
      expectDataBound(duckdb.struct_vector_get_child(structVector, 1), 40);
      expect(() => duckdb.struct_vector_get_child(structVector, 2)).toThrowError(
        'struct entry index 2 is out of range (count: 2)',
      );
      // A union's entries are its tag, then one per member.
      const unionVector = duckdb.create_vector(
        duckdb.create_union_type([integerType(), integerType()], ['a', 'b']),
        10,
      );
      expectDataBound(duckdb.struct_vector_get_child(unionVector, 0), 10);
      expectDataBound(duckdb.struct_vector_get_child(unionVector, 2), 40);
      expect(() => duckdb.struct_vector_get_child(unionVector, 3)).toThrowError(
        'struct entry index 3 is out of range (count: 3)',
      );
      expect(() =>
        duckdb.struct_vector_get_child(duckdb.create_vector(integerType(), 10), 0),
      ).toThrowError('struct entry index 0 is out of range (count: 0)');
    });
    test('an array child holds its parent\'s rows times the array size', () => {
      const vector = duckdb.create_vector(duckdb.create_array_type(integerType(), 3), 10);
      expectDataBound(duckdb.array_vector_get_child(vector), 120);
      expectValidityBound(duckdb.array_vector_get_child(vector), 30);
      const chunk = duckdb.create_data_chunk([duckdb.create_array_type(integerType(), 3)]);
      const child = duckdb.array_vector_get_child(duckdb.data_chunk_get_vector(chunk, 0));
      expectDataBound(child, vectorSize * 3 * 4);
    });
    test('an array of size zero has a child with no rows', () => {
      const vector = duckdb.create_vector(duckdb.create_array_type(integerType(), 0), 10);
      expectDataBound(duckdb.array_vector_get_child(vector), 0);
    });
    test('the list functions accept a MAP, whose child holds its entries', () => {
      const map = duckdb.create_vector(duckdb.create_map_type(integerType(), integerType()), 10);
      expect(duckdb.list_vector_get_size(map)).toBe(0);
      duckdb.list_vector_reserve(map, 5);
      duckdb.list_vector_set_size(map, 5);
      expect(duckdb.list_vector_get_size(map)).toBe(5);
      const entries = duckdb.list_vector_get_child(map);
      expectDataBound(duckdb.struct_vector_get_child(entries, 0), 20);
      expectDataBound(duckdb.struct_vector_get_child(entries, 1), 20);
    });
    test('the list functions accept the lists inside a VARIANT', () => {
      const variant = duckdb.create_vector(duckdb.create_logical_type(duckdb.Type.VARIANT), 10);
      const keys = duckdb.struct_vector_get_child(variant, 0);
      duckdb.list_vector_set_size(keys, 5);
      expect(duckdb.list_vector_get_size(keys)).toBe(5);
      expectDataBound(duckdb.list_vector_get_child(keys), 80);
    });
    test('a list child holds the list\'s size, across reserve and set_size', () => {
      const list = duckdb.create_vector(duckdb.create_list_type(integerType()), 10);
      const child = duckdb.list_vector_get_child(list);
      expectDataBound(child, 0);
      // Reserving alone doesn't change the size.
      duckdb.list_vector_reserve(list, 100);
      expectDataBound(child, 0);
      duckdb.list_vector_set_size(list, 100);
      expectDataBound(child, 400);
      expectValidityBound(child, 100);
      // set_size reserves what it needs.
      duckdb.list_vector_set_size(list, 5000);
      expectDataBound(child, 20000);
      const data = new Int32Array(5000).map((_, i) => i);
      duckdb.copy_data_to_vector(child, 0, data.buffer, 0, data.byteLength);
      expect(readInt32s(child, 5000)[4999]).toBe(4999);
      duckdb.list_vector_set_size(list, 3);
      expectDataBound(child, 12);
    });
    test('a list of arrays: the array child holds the list size times the array size', () => {
      const list = duckdb.create_vector(
        duckdb.create_list_type(duckdb.create_array_type(integerType(), 2)),
        10,
      );
      duckdb.list_vector_set_size(list, 7);
      const arrays = duckdb.list_vector_get_child(list);
      expectValidityBound(arrays, 7);
      expectDataBound(duckdb.array_vector_get_child(arrays), 7 * 2 * 4);
    });
    test('a list of lists: each child holds its own list\'s size', () => {
      const outer = duckdb.create_vector(
        duckdb.create_list_type(duckdb.create_list_type(integerType())),
        10,
      );
      duckdb.list_vector_set_size(outer, 4);
      const inner = duckdb.list_vector_get_child(outer);
      expectDataBound(inner, 4 * 16);
      duckdb.list_vector_set_size(inner, 9);
      expectDataBound(duckdb.list_vector_get_child(inner), 9 * 4);
    });
    test('vector_reference_value leaves one row', () => {
      const vector = duckdb.create_vector(integerType(), 100);
      duckdb.vector_reference_value(vector, duckdb.create_int32(7));
      expect(readInt32s(vector, 1)).toEqual([7]);
      expect(() => duckdb.vector_get_data(vector, 8)).toThrowError(dataMessage);
      duckdb.vector_reference_value(vector, duckdb.create_int32(8));
      expect(readInt32s(vector, 1)).toEqual([8]);
    });
    test('children taken after vector_reference_value work', () => {
      const structType = duckdb.create_struct_type([integerType()], ['a']);
      const vector = duckdb.create_vector(structType, 100);
      duckdb.vector_reference_value(
        vector,
        duckdb.create_struct_value(structType, [duckdb.create_int32(7)]),
      );
      const child = duckdb.struct_vector_get_child(vector, 0);
      expect(readInt32s(child, 1)).toEqual([7]);
      expect(() => duckdb.vector_get_data(child, 8)).toThrowError(dataMessage);
    });
    test('vector_reference_value needs a value with the vector\'s layout', () => {
      const typeMessage = "vector_reference_value needs a value of the vector's type";
      const bigint = duckdb.create_vector(duckdb.create_logical_type(duckdb.Type.BIGINT), 1);
      expect(() => duckdb.vector_reference_value(bigint, duckdb.create_int32(7))).toThrowError(
        typeMessage,
      );
      const decimal = duckdb.create_vector(duckdb.create_decimal_type(18, 2), 1);
      expect(() =>
        duckdb.vector_reference_value(decimal, duckdb.create_decimal({ width: 4, scale: 2, value: 1n })),
      ).toThrowError(typeMessage);
      const list = duckdb.create_vector(duckdb.create_list_type(integerType()), 1);
      expect(() =>
        duckdb.vector_reference_value(
          list,
          duckdb.create_list_value(duckdb.create_logical_type(duckdb.Type.BIGINT), [
            duckdb.create_int64(1n),
          ]),
        ),
      ).toThrowError(typeMessage);
      // Field names don't change the layout.
      const structVector = duckdb.create_vector(
        duckdb.create_struct_type([integerType()], ['a']),
        1,
      );
      duckdb.vector_reference_value(
        structVector,
        duckdb.create_struct_value(duckdb.create_struct_type([integerType()], ['b']), [
          duckdb.create_int32(7),
        ]),
      );
      expect(readInt32s(duckdb.struct_vector_get_child(structVector, 0), 1)).toEqual([7]);
      const matchingList = duckdb.create_vector(duckdb.create_list_type(integerType()), 1);
      duckdb.vector_reference_value(
        matchingList,
        duckdb.create_list_value(integerType(), [duckdb.create_int32(5), duckdb.create_int32(6)]),
      );
      expect(duckdb.list_vector_get_size(matchingList)).toBe(2);
      expect(readInt32s(duckdb.list_vector_get_child(matchingList), 2)).toEqual([5, 6]);
    });
    test('vector_reference_value refuses child vectors', () => {
      const structType = duckdb.create_struct_type([integerType()], ['a']);
      const vector = duckdb.create_vector(structType, 100);
      expect(() =>
        duckdb.vector_reference_value(
          duckdb.struct_vector_get_child(vector, 0),
          duckdb.create_int32(7),
        ),
      ).toThrowError('vector_reference_value accepts only a vector from create_vector');
    });
    test('assigning strings up to the last row', () => {
      const vector = duckdb.create_vector(duckdb.create_logical_type(duckdb.Type.VARCHAR), 4);
      duckdb.vector_assign_string_element(vector, 3, 'last');
      duckdb.vector_assign_string_element_len(vector, 3, new TextEncoder().encode('last'));
      expect(() => duckdb.vector_assign_string_element(vector, 4, 'x')).toThrowError(
        'Vector row index 4 is out of range (capacity: 4)',
      );
      const list = duckdb.create_vector(
        duckdb.create_list_type(duckdb.create_logical_type(duckdb.Type.VARCHAR)),
        4,
      );
      duckdb.list_vector_set_size(list, 2);
      const child = duckdb.list_vector_get_child(list);
      duckdb.vector_assign_string_element(child, 1, 'in the list');
      expect(() => duckdb.vector_assign_string_element(child, 2, 'x')).toThrowError(
        'Vector row index 2 is out of range (capacity: 2)',
      );
    });
    test('a fetched chunk holds its rows', async () => {
      await withConnection(async (connection) => {
        const result = await duckdb.query(
          connection,
          'select range::INTEGER as i, [range::INTEGER, 1] as l from range(5)',
        );
        const chunk = (await duckdb.fetch_chunk(result))!;
        expect(duckdb.data_chunk_get_size(chunk)).toBe(5);
        const vector = duckdb.data_chunk_get_vector(chunk, 0);
        expect(readInt32s(vector, 5)).toEqual([0, 1, 2, 3, 4]);
        expect(() => duckdb.vector_get_data(vector, 24)).toThrowError(dataMessage);
        const list = duckdb.data_chunk_get_vector(chunk, 1);
        expect(duckdb.vector_get_data(list, 80).length).toBe(80);
        expect(readInt32s(duckdb.list_vector_get_child(list), 10)[8]).toBe(4);
      });
    });
    test('scalar function input and output hold the input\'s rows', async () => {
      await withConnection(async (connection) => {
        const outcomes: unknown[] = [];
        const scalar_function = duckdb.create_scalar_function();
        duckdb.scalar_function_set_name(scalar_function, 'plus_one');
        duckdb.scalar_function_add_parameter(scalar_function, integerType());
        duckdb.scalar_function_set_return_type(scalar_function, integerType());
        duckdb.scalar_function_set_function(scalar_function, (_info, input, output) => {
          const rows = duckdb.data_chunk_get_size(input);
          const values = readInt32s(duckdb.data_chunk_get_vector(input, 0), rows);
          const result = new Int32Array(values.map((v) => v + 1));
          duckdb.copy_data_to_vector(output, 0, result.buffer, 0, result.byteLength);
          for (const fn of [
            () => duckdb.vector_get_data(duckdb.data_chunk_get_vector(input, 0), rows * 4 + 1),
            () => duckdb.copy_data_to_vector(output, rows * 4, new ArrayBuffer(1), 0, 1),
          ]) {
            try {
              fn();
              outcomes.push('no error');
            } catch (e) {
              outcomes.push((e as Error).message);
            }
          }
        });
        duckdb.register_scalar_function(connection, scalar_function);
        const result = await duckdb.query(connection, 'select plus_one(range::INTEGER) from range(3)');
        const chunk = (await duckdb.fetch_chunk(result))!;
        expect(readInt32s(duckdb.data_chunk_get_vector(chunk, 0), 3)).toEqual([1, 2, 3]);
        expect(outcomes).toEqual([dataMessage, dataMessage]);
      });
    });
    test('copy sink input holds its rows', async () => {
      await withConnection(async (connection) => {
        const outcomes: unknown[] = [];
        const copy_function = duckdb.create_copy_function();
        duckdb.copy_function_set_name(copy_function, 'bounds_format');
        duckdb.copy_function_set_sink(copy_function, (_info, input) => {
          const rows = duckdb.data_chunk_get_size(input);
          const vector = duckdb.data_chunk_get_vector(input, 0);
          outcomes.push(readInt32s(vector, rows));
          try {
            duckdb.vector_get_data(vector, rows * 4 + 1);
            outcomes.push('no error');
          } catch (e) {
            outcomes.push((e as Error).message);
          }
        });
        duckdb.register_copy_function(connection, copy_function);
        duckdb.destroy_copy_function_sync(copy_function);
        const dir = mkdtempSync(path.join(os.tmpdir(), 'duckdb-vector-bounds-'));
        try {
          await duckdb.query(
            connection,
            `COPY (select range::INTEGER from range(5)) TO '${path.join(dir, 'out')}' (FORMAT bounds_format)`,
          );
        } finally {
          rmSync(dir, { recursive: true, force: true });
        }
        expect(outcomes).toEqual([[0, 1, 2, 3, 4], dataMessage]);
      });
    });
    test('a table function output chunk holds vector_size() rows', async () => {
      await withConnection(async (connection) => {
        const table_function = duckdb.create_table_function();
        duckdb.table_function_set_name(table_function, 'full_chunk');
        duckdb.table_function_set_bind(table_function, (info) => {
          duckdb.bind_add_result_column(info, 'i', integerType());
        });
        let done = false;
        duckdb.table_function_set_init(table_function, () => {});
        duckdb.table_function_set_function(table_function, (_info, output) => {
          if (done) {
            duckdb.data_chunk_set_size(output, 0);
            return;
          }
          done = true;
          const vector = duckdb.data_chunk_get_vector(output, 0);
          const data = new Int32Array(vectorSize).fill(5);
          duckdb.copy_data_to_vector(vector, 0, data.buffer, 0, data.byteLength);
          duckdb.data_chunk_set_size(output, vectorSize);
        });
        duckdb.register_table_function(connection, table_function);
        const result = await duckdb.query(connection, 'select sum(i)::INTEGER from full_chunk()');
        const chunk = (await duckdb.fetch_chunk(result))!;
        expect(readInt32s(duckdb.data_chunk_get_vector(chunk, 0), 1)).toEqual([5 * vectorSize]);
      });
    });
  });
});
