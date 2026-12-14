// Strings read from rows that were never written, or not rewritten since a
// reset. Without the string data zeroed these read uninitialized or freed
// memory, which can crash the process.
//
// Run as: node stringData.cjs <scenario>, with the bindings package
// resolvable from the working directory.

const duckdb = require('@duckdb/node-bindings');

const scenario = process.argv[2];

const varcharType = () => duckdb.create_logical_type(duckdb.Type.VARCHAR);

const longString = (i) => `a string longer than twelve bytes ${i}`;

function readString(vector, row) {
  return Buffer.from(duckdb.vector_get_string_data(vector, row)).toString('utf8');
}

function expectEmpty(label, vector, rows) {
  for (const row of rows) {
    const s = readString(vector, row);
    if (s !== '') {
      throw new Error(`${label}: row ${row} is ${JSON.stringify(s)}`);
    }
  }
}

// Leaves long strings in freed memory, so a fresh buffer may hold string_t
// entries that point at it.
function dirtyMemory() {
  const chunk = duckdb.create_data_chunk([varcharType()]);
  const vector = duckdb.data_chunk_get_vector(chunk, 0);
  for (let i = 0; i < duckdb.vector_size(); i++) {
    duckdb.vector_assign_string_element(vector, i, longString(i));
  }
}

const lastRow = duckdb.vector_size() - 1;
const iterations = 200;

const scenarios = {
  async created_chunk() {
    for (let i = 0; i < iterations; i++) {
      dirtyMemory();
      const chunk = duckdb.create_data_chunk([
        varcharType(),
        duckdb.create_struct_type([varcharType()], ['s']),
        duckdb.create_array_type(varcharType(), 3),
      ]);
      expectEmpty('column', duckdb.data_chunk_get_vector(chunk, 0), [0, lastRow]);
      const struct = duckdb.data_chunk_get_vector(chunk, 1);
      expectEmpty('struct child', duckdb.struct_vector_get_child(struct, 0), [0, lastRow]);
      const array = duckdb.data_chunk_get_vector(chunk, 2);
      expectEmpty('array child', duckdb.array_vector_get_child(array), [0, lastRow * 3 + 2]);
    }
  },

  async created_vector() {
    for (let i = 0; i < iterations; i++) {
      dirtyMemory();
      expectEmpty('vector', duckdb.create_vector(varcharType(), 3000), [0, 2999]);
    }
  },

  async grown_list() {
    for (let i = 0; i < iterations; i++) {
      dirtyMemory();
      const list = duckdb.create_vector(duckdb.create_list_type(varcharType()), 4);
      duckdb.list_vector_set_size(list, 2);
      const child = duckdb.list_vector_get_child(list);
      duckdb.vector_assign_string_element(child, 1, 'kept');
      duckdb.list_vector_reserve(list, 5000);
      duckdb.list_vector_set_size(list, 5000);
      if (readString(child, 1) !== 'kept') {
        throw new Error('growing the list lost a row');
      }
      expectEmpty('list child', child, [2, 4999]);
    }
  },

  // The reset freed the strings that the rows not written since point at.
  async vectors_across_reset() {
    const db = await duckdb.open();
    const connection = await duckdb.connect(db);
    const result = await duckdb.query(
      connection,
      `select '${longString(0)}' || i, {'s': '${longString(1)}'}, ['${longString(2)}', 'x']::VARCHAR[2] from range(2048) t(i)`,
    );
    const chunk = await duckdb.fetch_chunk(result);
    const take = () => ({
      column: duckdb.data_chunk_get_vector(chunk, 0),
      structChild: duckdb.struct_vector_get_child(duckdb.data_chunk_get_vector(chunk, 1), 0),
      arrayChild: duckdb.array_vector_get_child(duckdb.data_chunk_get_vector(chunk, 2)),
    });
    const before = take();
    duckdb.data_chunk_reset(chunk);
    dirtyMemory();
    for (const [when, vectors] of [['before', before], ['after', take()]]) {
      expectEmpty(`column taken ${when}`, vectors.column, [0, 2047]);
      expectEmpty(`struct child taken ${when}`, vectors.structChild, [0, 2047]);
      expectEmpty(`array child taken ${when}`, vectors.arrayChild, [0, 4095]);
    }
    duckdb.disconnect_sync(connection);
    duckdb.close_sync(db);
  },

  // DuckDB reuses a table function's output chunk, and a scalar function's
  // output vector, from one call to the next.
  async callback_outputs() {
    const db = await duckdb.open();
    const connection = await duckdb.connect(db);
    const failures = [];
    const check = (label, fn) => {
      try {
        fn();
      } catch (e) {
        failures.push(`${label}: ${e.message}`);
      }
    };

    const table_function = duckdb.create_table_function();
    duckdb.table_function_set_name(table_function, 'strings_twice');
    duckdb.table_function_set_bind(table_function, (info) => {
      duckdb.bind_add_result_column(info, 's', varcharType());
    });
    duckdb.table_function_set_init(table_function, () => {});
    let calls = 0;
    duckdb.table_function_set_function(table_function, (_info, output) => {
      const vector = duckdb.data_chunk_get_vector(output, 0);
      check(`table output call ${calls}`, () => expectEmpty('table output', vector, [0, lastRow]));
      if (calls++ >= 4) {
        duckdb.data_chunk_set_size(output, 0);
        return;
      }
      for (let i = 0; i < duckdb.vector_size(); i++) {
        duckdb.vector_assign_string_element(vector, i, longString(i));
      }
      duckdb.data_chunk_set_size(output, duckdb.vector_size());
    });
    duckdb.register_table_function(connection, table_function);

    const scalar_function = duckdb.create_scalar_function();
    duckdb.scalar_function_set_name(scalar_function, 'long_strings');
    duckdb.scalar_function_add_parameter(scalar_function, varcharType());
    duckdb.scalar_function_set_return_type(scalar_function, varcharType());
    duckdb.scalar_function_set_function(scalar_function, (_info, input, output) => {
      const rows = duckdb.data_chunk_get_size(input);
      check('scalar output', () => expectEmpty('scalar output', output, [0, rows - 1]));
      for (let i = 0; i < rows; i++) {
        duckdb.vector_assign_string_element(output, i, longString(i));
      }
    });
    duckdb.register_scalar_function(connection, scalar_function);

    const result = await duckdb.query(connection, 'select long_strings(s) from strings_twice()');
    while (duckdb.data_chunk_get_size(await duckdb.fetch_chunk(result)) > 0) {
      // drain
    }
    if (failures.length > 0) {
      throw new Error(failures.join('\n'));
    }
    duckdb.disconnect_sync(connection);
    duckdb.close_sync(db);
  },

  // DuckDB's reset drops the buffers of input columns that reference other
  // data, so the vectors' next read crashed.
  async reset_callback_inputs() {
    const db = await duckdb.open();
    const connection = await duckdb.connect(db);
    const outcomes = [];
    const integerType = () => duckdb.create_logical_type(duckdb.Type.INTEGER);
    const scalar_function = duckdb.create_scalar_function();
    duckdb.scalar_function_set_name(scalar_function, 'reset_input');
    duckdb.scalar_function_add_parameter(scalar_function, integerType());
    duckdb.scalar_function_set_return_type(scalar_function, integerType());
    duckdb.scalar_function_set_function(scalar_function, (_info, input, output) => {
      const vector = duckdb.data_chunk_get_vector(input, 0);
      try {
        duckdb.data_chunk_reset(input);
        outcomes.push('no error');
      } catch (e) {
        outcomes.push(e.message);
      }
      const rows = duckdb.data_chunk_get_size(input);
      const data = duckdb.vector_get_data(vector, rows * 4);
      duckdb.copy_data_to_vector(output, 0, data.buffer, data.byteOffset, rows * 4);
    });
    duckdb.register_scalar_function(connection, scalar_function);
    await duckdb.query(connection, 'create table t as select range::INTEGER as i from range(10)');
    const result = await duckdb.query(connection, 'select sum(reset_input(i))::INTEGER from t');
    const chunk = await duckdb.fetch_chunk(result);
    const sum = new Int32Array(duckdb.vector_get_data(duckdb.data_chunk_get_vector(chunk, 0), 4).buffer)[0];
    const expected = "Cannot reset a callback's input data chunk";
    if (sum !== 45 || outcomes.length === 0 || outcomes.some((o) => o !== expected)) {
      throw new Error(`sum ${sum}, outcomes ${JSON.stringify(outcomes)}`);
    }
    duckdb.disconnect_sync(connection);
    duckdb.close_sync(db);
  },
};

const run = scenarios[scenario];
if (!run) {
  console.error(`unknown scenario: ${scenario}`);
  process.exit(2);
}
run()
  .then(() => {
    console.log('done');
  })
  .catch((e) => {
    console.error(e && e.stack ? e.stack : String(e));
    process.exit(1);
  });
