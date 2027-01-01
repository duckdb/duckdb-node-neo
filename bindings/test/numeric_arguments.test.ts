import duckdb from '@duckdb/node-bindings';
import { expect, suite, test } from 'vitest';
import { withConnection } from './utils/withConnection';

/**
 * Indexes, sizes, offsets and other numeric arguments used to be read with
 * N-API's Uint32Value, which wraps modulo 2^32 and truncates fractions, so a bad
 * argument could address a valid row or size. Now it throws a RangeError. See
 * duckdb/duckdb-node-neo#589. For the integer value entry points, see
 * number_ranges.test.ts.
 */

type Call = (input: number) => unknown;

const nonIntegers = [0.9, -0.5, 1.5, NaN, Infinity, -Infinity];

function expectRangeError(call: Call, input: number, message: string) {
  let error: unknown;
  try {
    call(input);
  } catch (e) {
    error = e;
  }
  expect(error, `${input}`).toBeInstanceOf(RangeError);
  expect((error as RangeError).message, `${input}`).toBe(message);
}

function expectNonIntegersRefused(name: string, call: Call) {
  for (const input of nonIntegers) {
    expectRangeError(call, input, `${name} is not an integer`);
  }
}

/** For an argument that is refused outside 0 to Number.MAX_SAFE_INTEGER. */
function expectPosition(name: string, call: Call) {
  expectNonIntegersRefused(name, call);
  for (const input of [-1, -(2 ** 32), -(2 ** 32) + 1, 2 ** 53, 2 ** 64]) {
    expectRangeError(call, input, `${name} out of non-negative safe integer range`);
  }
}

/**
 * For a position that must also be within some bound. An integer too large for
 * the bound, but not for a number, gets the bound's own error.
 */
function expectBoundedPosition(name: string, call: Call, boundMessage: string | RegExp) {
  expectPosition(name, call);
  for (const input of [2 ** 32, 2 ** 32 + 1, Number.MAX_SAFE_INTEGER]) {
    expect(() => call(input), `${input}`).toThrowError(boundMessage);
  }
}

/** For an argument that is refused outside the range of the given C type. */
function expectUnsigned(name: string, bits: 8 | 32, call: Call) {
  expectNonIntegersRefused(name, call);
  for (const input of [-1, -(2 ** 32), 2 ** bits, 2 ** 32, 2 ** 32 + 1, 2 ** 53]) {
    expectRangeError(call, input, `${name} out of uint${bits} range`);
  }
}

const createType = (type: duckdb.Type) => duckdb.create_logical_type(type);

suite('numeric arguments', () => {
  suite('vector rows', () => {
    const createStrings = () => {
      const vector = duckdb.create_vector(createType(duckdb.Type.VARCHAR), 4);
      duckdb.vector_assign_string_element(vector, 0, 'row zero');
      duckdb.vector_assign_string_element(vector, 1, 'row one');
      return vector;
    };
    const read = (vector: duckdb.Vector, row: number) =>
      Buffer.from(duckdb.vector_get_string_data(vector, row)!).toString();

    test('vector_get_string_data', () => {
      const vector = createStrings();
      expectBoundedPosition(
        'row_index',
        (row) => duckdb.vector_get_string_data(vector, row),
        /^Vector row index \d+ is out of range \(capacity: 4\)$/,
      );
      // The message has the index the caller passed.
      expectRangeError(
        (row) => duckdb.vector_get_string_data(vector, row),
        2 ** 32,
        'Vector row index 4294967296 is out of range (capacity: 4)',
      );
      expect(read(vector, 0)).toBe('row zero');
      expect(read(vector, -0)).toBe('row zero');
    });

    test('vector_assign_string_element and _len', () => {
      const vector = createStrings();
      const outOfRange = /^Vector row index \d+ is out of range \(capacity: 4\)$/;
      expectBoundedPosition(
        'index', (row) => duckdb.vector_assign_string_element(vector, row, 'x'), outOfRange,
      );
      expectBoundedPosition(
        'index',
        (row) => duckdb.vector_assign_string_element_len(vector, row, new Uint8Array([120])),
        outOfRange,
      );
      // Nothing was written.
      expect([0, 1, 2, 3].map((row) => read(vector, row))).toStrictEqual(['row zero', 'row one', '', '']);
    });

    test('validity rows', () => {
      const mask = new Uint8Array(8).fill(0xff);
      const outOfRange = 'is out of range for a validity mask of 8 bytes (64 rows)';
      expectBoundedPosition('row_index', (row) => duckdb.validity_row_is_valid(mask, row), outOfRange);
      expectBoundedPosition('row_index', (row) => duckdb.validity_set_row_validity(mask, row, false), outOfRange);
      expectBoundedPosition('row_index', (row) => duckdb.validity_set_row_invalid(mask, row), outOfRange);
      expect(mask).toStrictEqual(new Uint8Array(8).fill(0xff));
      mask.fill(0);
      expectBoundedPosition('row_index', (row) => duckdb.validity_set_row_valid(mask, row), outOfRange);
      expect(mask).toStrictEqual(new Uint8Array(8));
      // Every row of a null mask is valid, but the index must still be one.
      expectPosition('row_index', (row) => duckdb.validity_row_is_valid(null, row));
      expect(duckdb.validity_row_is_valid(null, 2 ** 32)).toBe(true);
    });
  });

  suite('byte counts and offsets', () => {
    const createInts = () => duckdb.create_vector(createType(duckdb.Type.INTEGER), 4);
    const dataMessage = 'Vector data range out of bounds';
    const validityMessage = 'Vector validity range out of bounds';
    const sourceMessage = 'Source data range out of bounds';

    test('vector_get_data and vector_get_validity', () => {
      const vector = createInts();
      expectBoundedPosition('byte_count', (count) => duckdb.vector_get_data(vector, count), dataMessage);
      expect(() => duckdb.vector_get_data(vector, 2 ** 32 + 16)).toThrowError(dataMessage);
      expect(duckdb.vector_get_data(vector, 16).length).toBe(16);
      duckdb.vector_ensure_validity_writable(vector);
      expectBoundedPosition('byte_count', (count) => duckdb.vector_get_validity(vector, count), validityMessage);
    });

    test.each([
      ['copy_data_to_vector', duckdb.copy_data_to_vector, dataMessage],
      ['copy_data_to_vector_validity', duckdb.copy_data_to_vector_validity, validityMessage],
    ] as const)('%s', (_name, copy, targetMessage) => {
      const vector = createInts();
      duckdb.vector_ensure_validity_writable(vector);
      const source = new ArrayBuffer(8);
      expectBoundedPosition('target_byte_offset', (n) => copy(vector, n, source, 0, 8), targetMessage);
      expectBoundedPosition('source_byte_offset', (n) => copy(vector, 0, source, n, 8), sourceMessage);
      expectBoundedPosition('source_byte_count', (n) => copy(vector, 0, source, 0, n), sourceMessage);
      // Offset plus count can't overflow.
      const max = Number.MAX_SAFE_INTEGER;
      expect(() => copy(vector, 0, source, max, max)).toThrowError(sourceMessage);
      expect(() => copy(vector, max, source, 0, 8)).toThrowError(targetMessage);
      expect(() => copy(vector, 0, source, 0, 8)).not.toThrow();
    });
  });

  test('sizes and capacities', () => {
    const intType = createType(duckdb.Type.INTEGER);
    expectUnsigned('capacity', 32, (n) => duckdb.create_vector(intType, n));

    const list = duckdb.create_vector(duckdb.create_list_type(intType), 4);
    duckdb.list_vector_set_size(list, 3);
    expectUnsigned('size', 32, (n) => duckdb.list_vector_set_size(list, n));
    expect(duckdb.list_vector_get_size(list)).toBe(3);
    expectUnsigned('required_capacity', 32, (n) => duckdb.list_vector_reserve(list, n));

    const chunk = duckdb.create_data_chunk([intType]);
    duckdb.data_chunk_set_size(chunk, 3);
    expectUnsigned('size', 32, (n) => duckdb.data_chunk_set_size(chunk, n));
    expect(() => duckdb.data_chunk_set_size(chunk, 2 ** 32 - 1)).toThrowError(
      'Data chunk size 4294967295 is more than the chunk can hold',
    );
    expect(duckdb.data_chunk_get_size(chunk)).toBe(3);

    expectUnsigned('array_size', 32, (n) => duckdb.create_array_type(intType, n));
  });

  test('columns, children and members', () => {
    const intType = createType(duckdb.Type.INTEGER);
    const structType = duckdb.create_struct_type([intType], ['a']);
    const unionType = duckdb.create_union_type([intType], ['a']);
    const enumType = duckdb.create_enum_type(['a']);
    const chunk = duckdb.create_data_chunk([structType]);
    const struct = duckdb.data_chunk_get_vector(chunk, 0);
    const outOfRange = 'is out of range (count: 1)';
    expectBoundedPosition('column_index', (i) => duckdb.data_chunk_get_vector(chunk, i), outOfRange);
    expectBoundedPosition('index', (i) => duckdb.struct_vector_get_child(struct, i), outOfRange);
    expectBoundedPosition('index', (i) => duckdb.struct_type_child_name(structType, i), outOfRange);
    expectBoundedPosition('index', (i) => duckdb.struct_type_child_type(structType, i), outOfRange);
    expectBoundedPosition('index', (i) => duckdb.union_type_member_name(unionType, i), outOfRange);
    expectBoundedPosition('index', (i) => duckdb.union_type_member_type(unionType, i), outOfRange);
    expectBoundedPosition('index', (i) => duckdb.enum_dictionary_value(enumType, i), outOfRange);
  });

  test('children of values', () => {
    const intType = createType(duckdb.Type.INTEGER);
    const one = duckdb.create_int32(1);
    const list = duckdb.create_list_value(intType, [one]);
    const struct = duckdb.create_struct_value(duckdb.create_struct_type([intType], ['a']), [one]);
    const map = duckdb.create_map_value(duckdb.create_map_type(intType, intType), [one], [one]);
    const unionType = duckdb.create_union_type([intType], ['a']);
    expectBoundedPosition('index', (i) => duckdb.get_list_child(list, i), 'Failed to get list child');
    expectBoundedPosition('index', (i) => duckdb.get_struct_child(struct, i), 'Failed to get struct child');
    expectBoundedPosition('index', (i) => duckdb.get_map_key(map, i), 'Failed to get map key');
    expectBoundedPosition('index', (i) => duckdb.get_map_value(map, i), 'Failed to get map value');
    expectBoundedPosition(
      'tag_index', (i) => duckdb.create_union_value(unionType, i, one), 'Failed to create union value',
    );
  });

  test('config flags', () => {
    expectBoundedPosition('index', (i) => duckdb.get_config_flag(i), 'Config option not found');
  });

  test('result and appender columns, and result chunks', async () => {
    await withConnection(async (connection) => {
      const outOfRange = 'is out of range (count: 1)';
      const result = await duckdb.query(connection, 'select 1 as a');
      expectBoundedPosition('column_index', (i) => duckdb.column_name(result, i), outOfRange);
      expectBoundedPosition('column_index', (i) => duckdb.column_type(result, i), outOfRange);
      expectBoundedPosition('column_index', (i) => duckdb.column_logical_type(result, i), outOfRange);
      expectBoundedPosition('chunk_index', (i) => duckdb.result_get_chunk(result, i), 'Failed to get data chunk');

      await duckdb.query(connection, 'create table t(a integer)');
      const appender = duckdb.appender_create_ext(connection, 'memory', 'main', 't');
      expectBoundedPosition('column_index', (i) => duckdb.appender_column_type(appender, i), outOfRange);
    });
  });

  test('prepared statement parameters and columns', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select ?::integer as a');
      const outOfRange = 'is out of range (count: 1)';
      expectBoundedPosition('index', (i) => duckdb.parameter_name(prepared, i), outOfRange);
      expectBoundedPosition('index', (i) => duckdb.param_type(prepared, i), outOfRange);
      expectBoundedPosition(
        'index', (i) => duckdb.param_logical_type(prepared, i), 'Failed to get param logical type',
      );
      expectBoundedPosition(
        'index',
        (i) => duckdb.prepared_statement_column_name(prepared, i),
        'Failed to get prepared statement column name',
      );
      expectBoundedPosition('index', (i) => duckdb.prepared_statement_column_type(prepared, i), outOfRange);
      expectBoundedPosition(
        'index',
        (i) => duckdb.prepared_statement_column_logical_type(prepared, i),
        'Failed to get prepared statement column logical type',
      );
    });
  });

  test('every bind function', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select ?');
      const binds: Record<string, Call> = {
        value: (i) => duckdb.bind_value(prepared, i, duckdb.create_int32(1)),
        boolean: (i) => duckdb.bind_boolean(prepared, i, true),
        int8: (i) => duckdb.bind_int8(prepared, i, 1),
        int16: (i) => duckdb.bind_int16(prepared, i, 1),
        int32: (i) => duckdb.bind_int32(prepared, i, 1),
        int64: (i) => duckdb.bind_int64(prepared, i, 1n),
        hugeint: (i) => duckdb.bind_hugeint(prepared, i, 1n),
        uhugeint: (i) => duckdb.bind_uhugeint(prepared, i, 1n),
        decimal: (i) => duckdb.bind_decimal(prepared, i, { width: 4, scale: 1, value: 1n }),
        uint8: (i) => duckdb.bind_uint8(prepared, i, 1),
        uint16: (i) => duckdb.bind_uint16(prepared, i, 1),
        uint32: (i) => duckdb.bind_uint32(prepared, i, 1),
        uint64: (i) => duckdb.bind_uint64(prepared, i, 1n),
        float: (i) => duckdb.bind_float(prepared, i, 1),
        double: (i) => duckdb.bind_double(prepared, i, 1),
        date: (i) => duckdb.bind_date(prepared, i, { days: 1 }),
        time: (i) => duckdb.bind_time(prepared, i, { micros: 1n }),
        timestamp: (i) => duckdb.bind_timestamp(prepared, i, { micros: 1n }),
        timestamp_tz: (i) => duckdb.bind_timestamp_tz(prepared, i, { micros: 1n }),
        interval: (i) => duckdb.bind_interval(prepared, i, { months: 1, days: 1, micros: 1n }),
        varchar: (i) => duckdb.bind_varchar(prepared, i, 'x'),
        blob: (i) => duckdb.bind_blob(prepared, i, new Uint8Array(1)),
        null: (i) => duckdb.bind_null(prepared, i),
      };
      for (const [name, bind] of Object.entries(binds)) {
        expectBoundedPosition('index', bind, new RegExp(`^Failed to bind ${name}: .*Can not bind to parameter number`));
      }
    });
  });

  test('prepare_extracted_statement', async () => {
    await withConnection(async (connection) => {
      const { extracted_statements } = await duckdb.extract_statements(connection, 'select 1; select 2');
      expectPosition('index', (i) => duckdb.prepare_extracted_statement(connection, extracted_statements, i));
      await expect(
        duckdb.prepare_extracted_statement(connection, extracted_statements, 2 ** 32),
      ).rejects.toThrowError('Failed to prepare extracted statement');
    });
  });

  test('table function bind and init', async () => {
    await withConnection(async (connection) => {
      const seen: string[] = [];
      const table_function = duckdb.create_table_function();
      duckdb.table_function_set_name(table_function, 'my_func');
      duckdb.table_function_add_parameter(table_function, createType(duckdb.Type.INTEGER));
      duckdb.table_function_set_bind(table_function, (info) => {
        duckdb.bind_add_result_column(info, 'a', createType(duckdb.Type.INTEGER));
        expectBoundedPosition('index', (i) => duckdb.bind_get_parameter(info, i), 'Failed to get parameter');
        expectBoundedPosition(
          'column_index',
          (i) => duckdb.table_function_bind_get_result_column_name(info, i),
          'Failed to get result column name',
        );
        expectBoundedPosition(
          'column_index',
          (i) => duckdb.table_function_bind_get_result_column_type(info, i),
          'Failed to get result column type',
        );
        expectPosition('cardinality', (n) => duckdb.bind_set_cardinality(info, n, false));
        // An estimate can be larger than 32 bits.
        duckdb.bind_set_cardinality(info, Number.MAX_SAFE_INTEGER, false);
        seen.push('bind');
      });
      duckdb.table_function_set_init(table_function, (info) => {
        expectBoundedPosition(
          'column_index',
          (i) => duckdb.init_get_column_index(info, i),
          /^column index \d+ is out of range \(count: 1\)$/,
        );
        expectUnsigned('max_threads', 32, (n) => duckdb.init_set_max_threads(info, n));
        duckdb.init_set_max_threads(info, 2 ** 32 - 1);
        seen.push('init');
      });
      duckdb.table_function_set_function(table_function, (_info, output) => {
        duckdb.data_chunk_set_size(output, 0);
      });
      duckdb.register_table_function(connection, table_function);
      await duckdb.query(connection, 'select * from my_func(1)');
      expect(seen).toStrictEqual(['bind', 'init']);
    });
  });

  test('copy function bind', async () => {
    await withConnection(async (connection) => {
      let bound = false;
      const copy_function = duckdb.create_copy_function();
      duckdb.copy_function_set_name(copy_function, 'my_format');
      duckdb.copy_function_set_bind(copy_function, (info) => {
        expectBoundedPosition(
          'column_index', (i) => duckdb.copy_function_bind_get_column_type(info, i), 'Failed to get column type',
        );
        bound = true;
        duckdb.copy_function_bind_set_error(info, 'stop here');
      });
      duckdb.copy_function_set_global_init(copy_function, () => {});
      duckdb.copy_function_set_sink(copy_function, () => {});
      duckdb.copy_function_set_finalize(copy_function, () => {});
      duckdb.register_copy_function(connection, copy_function);
      await expect(
        duckdb.query(connection, `copy (select 1 as a) to 'unused' (format my_format)`),
      ).rejects.toThrowError('stop here');
      expect(bound).toBe(true);
    });
  });

  test('enums', () => {
    expectUnsigned('type', 32, (n) => duckdb.create_logical_type(n));
    expectUnsigned('pending_state', 32, (n) => duckdb.pending_execution_is_finished(n));
  });

  test('decimal width and scale', () => {
    expectUnsigned('width', 8, (n) => duckdb.create_decimal_type(n, 0));
    expectUnsigned('scale', 8, (n) => duckdb.create_decimal_type(4, n));
    expectUnsigned('width', 8, (n) => duckdb.double_to_decimal(1, n, 0));
    expectUnsigned('scale', 8, (n) => duckdb.double_to_decimal(1, 4, n));
    // In range for the argument, though not for a DECIMAL.
    expect(() => duckdb.double_to_decimal(1, 255, 255)).not.toThrow();
  });

  test('create_time_tz', () => {
    const micros: Call = (n) => duckdb.create_time_tz(n, 0);
    expectNonIntegersRefused('micros', micros);
    for (const input of [-1, 86400000001, 2 ** 40 + 5, 2 ** 53, 2 ** 64]) {
      expectRangeError(micros, input, 'micros out of TIME WITH TIME ZONE range');
    }
    const offset: Call = (n) => duckdb.create_time_tz(0, n);
    expectNonIntegersRefused('offset', offset);
    for (const input of [57600, -57600, 2 ** 25 + 3600, 2 ** 32, 2 ** 32 + 1]) {
      expectRangeError(offset, input, 'offset out of TIME WITH TIME ZONE range');
    }
    // The ends of both ranges survive the round trip.
    for (const [m, o, hour] of [[0, -57599, 0], [0, 57599, 0], [86400000000, -57599, 24], [86400000000, 57599, 24]]) {
      expect(duckdb.from_time_tz(duckdb.create_time_tz(m, o))).toStrictEqual({
        time: { hour, min: 0, sec: 0, micros: 0 },
        offset: o,
      });
    }
  });
});
