// Reads and writes outside a vector's memory, or pairs a catalog with another
// instance's client context. Without the checks these crash the process.
//
// Run as: node --expose-gc vectorBounds.cjs <scenario>, with the bindings
// package resolvable from the working directory.

const duckdb = require('@duckdb/node-bindings');

const scenario = process.argv[2];

const tick = () => new Promise((resolve) => setImmediate(resolve));

async function collect() {
  for (let i = 0; i < 4; i++) {
    gc();
    await tick();
  }
  // Reuse freed memory, so a use after free reads something other than the
  // old contents.
  const junk = [];
  for (let i = 0; i < 2000; i++) {
    junk.push(Buffer.alloc(256, 0x41));
  }
}

const dataMessage = 'Vector data range out of bounds';

function expectThrows(label, fn, message) {
  try {
    fn();
  } catch (e) {
    if (e.message === message) {
      return;
    }
    throw new Error(`${label}: threw "${e.message}", expected "${message}"`);
  }
  throw new Error(`${label}: did not throw, expected "${message}"`);
}

function integerChunkVector() {
  const chunk = duckdb.create_data_chunk([duckdb.create_logical_type(duckdb.Type.INTEGER)]);
  return { chunk, vector: duckdb.data_chunk_get_vector(chunk, 0) };
}

// Vectors of each type name, from create_vector, from a chunk, and as a child.
function vectorsOfTypes(typeNames) {
  const integer = duckdb.create_logical_type(duckdb.Type.INTEGER);
  const types = {
    INTEGER: integer,
    DECIMAL: duckdb.create_decimal_type(10, 2),
    HUGEINT: duckdb.create_logical_type(duckdb.Type.HUGEINT),
    VARCHAR: duckdb.create_logical_type(duckdb.Type.VARCHAR),
    LIST: duckdb.create_list_type(integer),
    MAP: duckdb.create_map_type(integer, integer),
    ARRAY: duckdb.create_array_type(integer, 3),
    'empty ARRAY': duckdb.create_array_type(integer, 0),
    STRUCT: duckdb.create_struct_type([integer], ['a']),
    UNION: duckdb.create_union_type([integer], ['a']),
    VARIANT: duckdb.create_logical_type(duckdb.Type.VARIANT),
  };
  return typeNames.flatMap((name) => {
    const chunk = duckdb.create_data_chunk([types[name]]);
    const parent = duckdb.create_vector(duckdb.create_struct_type([types[name]], ['a']), 10);
    return [
      [`${name} vector`, duckdb.create_vector(types[name], 10)],
      [`${name} chunk vector`, duckdb.data_chunk_get_vector(chunk, 0)],
      [`${name} child vector`, duckdb.struct_vector_get_child(parent, 0)],
    ];
  });
}

function expectListFunctionThrows(fn) {
  const typeNames = ['INTEGER', 'DECIMAL', 'HUGEINT', 'VARCHAR', 'ARRAY', 'empty ARRAY', 'STRUCT', 'UNION', 'VARIANT'];
  for (const [label, vector] of vectorsOfTypes(typeNames)) {
    expectThrows(label, () => fn(vector), 'Vector is not a LIST or MAP');
  }
}

const sizeMessage = "Vector size overflows 64 bits: the type's ARRAY sizes are too large";

async function expectRejects(label, promise, message) {
  try {
    await promise;
  } catch (e) {
    if (e.message.includes(message)) {
      return;
    }
    throw new Error(`${label}: rejected with "${e.message}", expected "${message}"`);
  }
  throw new Error(`${label}: did not reject, expected "${message}"`);
}

async function withConnection(fn) {
  const db = await duckdb.open(':memory:');
  const connection = await duckdb.connect(db);
  await fn(connection);
  duckdb.disconnect_sync(connection);
  duckdb.close_sync(db);
}

// Wraps the type (an id or a logical type) in an ARRAY of each size.
function arrayType(type, sizes) {
  let result = typeof type === 'number' ? duckdb.create_logical_type(type) : type;
  for (const size of sizes) {
    result = duckdb.create_array_type(result, size);
  }
  return result;
}

// Types whose vectors overflow even with one row.
function overflowingTypes() {
  const integer = duckdb.create_logical_type(duckdb.Type.INTEGER);
  const bigints = arrayType(duckdb.Type.BIGINT, [65536, 65536, 65536, 8192]);
  return [
    ['ARRAY of BIGINT', bigints],
    ['ARRAY of VARCHAR', arrayType(duckdb.Type.VARCHAR, [65536, 65536, 65536, 4096])],
    ['ARRAY of VARIANT', arrayType(duckdb.Type.VARIANT, [65536, 65536, 65536, 4096])],
    ['ARRAY of empty STRUCT', arrayType(duckdb.create_struct_type([], []), [65536, 65536, 65536, 65536])],
    ['STRUCT', duckdb.create_struct_type([integer, bigints], ['a', 'b'])],
    ['UNION', duckdb.create_union_type([integer, bigints], ['a', 'b'])],
    ['LIST', duckdb.create_list_type(bigints)],
    ['MAP', duckdb.create_map_type(integer, bigints)],
  ];
}

// Overflows too, but its INTEGERs don't. Only for calls that check the type
// before DuckDB allocates anything: in a chunk they'd take 4 TiB.
function partlyOverflowingType() {
  const integer = duckdb.create_logical_type(duckdb.Type.INTEGER);
  const bigints = arrayType(duckdb.Type.BIGINT, [65536, 65536]);
  return ['ARRAY of STRUCT of ARRAY', arrayType(
    duckdb.create_struct_type([integer, bigints], ['a', 'b']),
    [65536, 8192],
  )];
}

// In a chunk, 2048 rows of this column take 2^64 bytes.
const createOverflowingTable = 'create table t(a BIGINT[65536][65536][65536][4])';

const scenarios = {
  async null_validity_write() {
    const { vector } = integerChunkVector();
    expectThrows(
      'copy to validity',
      () => duckdb.copy_data_to_vector_validity(vector, 0, new ArrayBuffer(8), 0, 8),
      'Vector validity is not writable; call vector_ensure_validity_writable first',
    );
  },

  async catalog_other_instance_closed() {
    const dbA = await duckdb.open(':memory:');
    const connA = await duckdb.connect(dbA);
    const dbB = await duckdb.open(':memory:');
    const connB = await duckdb.connect(dbB);
    await duckdb.query(connA, 'begin');
    const catalogA = duckdb.client_context_get_catalog(duckdb.connection_get_client_context(connA), 'memory');
    duckdb.disconnect_sync(connA);
    duckdb.close_sync(dbA);
    const contextB = duckdb.connection_get_client_context(connB);
    expectThrows(
      'lookup through another instance',
      () => duckdb.catalog_get_entry(catalogA, contextB, duckdb.CatalogEntryType.TABLE, 'main', 't'),
      'Catalog belongs to a different instance than the client context',
    );
    duckdb.disconnect_sync(connB);
    duckdb.close_sync(dbB);
  },

  // The issue's repros: an INTEGER chunk column holds 8,192 bytes.
  async chunk_vector_over_read() {
    const { vector } = integerChunkVector();
    expectThrows('read', () => duckdb.vector_get_data(vector, 200_000_000), dataMessage);
    expectThrows('validity read', () => duckdb.vector_get_validity(vector, 200_000_000),
      'Vector validity range out of bounds');
  },

  async chunk_vector_over_write() {
    const { vector } = integerChunkVector();
    expectThrows(
      'write',
      () => duckdb.copy_data_to_vector(vector, 0, new ArrayBuffer(4_000_000), 0, 4_000_000),
      dataMessage,
    );
    duckdb.vector_ensure_validity_writable(vector);
    expectThrows(
      'validity write',
      () => duckdb.copy_data_to_vector_validity(vector, 0, new ArrayBuffer(4_000_000), 0, 4_000_000),
      'Vector validity range out of bounds',
    );
  },

  // vector_reference_value replaces the vector's memory with one row.
  async reference_value_shrinks() {
    const vector = duckdb.create_vector(duckdb.create_logical_type(duckdb.Type.INTEGER), 1_000_000);
    duckdb.vector_reference_value(vector, duckdb.create_int32(7));
    expectThrows('read', () => duckdb.vector_get_data(vector, 4_000_000), dataMessage);
    expectThrows(
      'write',
      () => duckdb.copy_data_to_vector(vector, 0, new ArrayBuffer(4_000_000), 0, 4_000_000),
      dataMessage,
    );
  },

  async reference_value_on_chunk_vector() {
    const { vector } = integerChunkVector();
    expectThrows(
      'reference',
      () => duckdb.vector_reference_value(vector, duckdb.create_int32(7)),
      'vector_reference_value accepts only a vector from create_vector',
    );
  },

  // Referencing an INTEGER value left a STRUCT vector without struct memory.
  async reference_value_of_another_type() {
    const int = duckdb.create_logical_type(duckdb.Type.INTEGER);
    const vector = duckdb.create_vector(duckdb.create_struct_type([int], ['a']), 1);
    expectThrows(
      'reference',
      () => duckdb.vector_reference_value(vector, duckdb.create_int32(7)),
      "vector_reference_value needs a value of the vector's type",
    );
    duckdb.vector_get_data(duckdb.struct_vector_get_child(vector, 0), 4);
  },

  // vector_reference_value frees the vectors taken from the old memory.
  async child_after_reference_value() {
    const int = duckdb.create_logical_type(duckdb.Type.INTEGER);
    const structType = duckdb.create_struct_type([int], ['a']);
    const vector = duckdb.create_vector(structType, 1_000_000);
    const child = duckdb.struct_vector_get_child(vector, 0);
    const value = duckdb.create_struct_value(structType, [duckdb.create_int32(7)]);
    duckdb.vector_reference_value(vector, value);
    await collect();
    const message = "Vector used after vector_reference_value replaced its parent's data";
    expectThrows('read', () => duckdb.vector_get_data(child, 4_000_000), message);
    expectThrows(
      'write',
      () => duckdb.copy_data_to_vector(child, 0, new ArrayBuffer(4_000_000), 0, 4_000_000),
      message,
    );
    const newChild = duckdb.struct_vector_get_child(vector, 0);
    const data = duckdb.vector_get_data(newChild, 4);
    if (new Int32Array(data.buffer, data.byteOffset, 1)[0] !== 7) {
      throw new Error('new child does not read the referenced value');
    }
  },

  // A child keeps a vector from create_vector alive.
  async child_outlives_parent() {
    const int = duckdb.create_logical_type(duckdb.Type.INTEGER);
    let parent = duckdb.create_vector(duckdb.create_list_type(int), 4);
    duckdb.list_vector_reserve(parent, 1_000_000);
    duckdb.list_vector_set_size(parent, 1_000_000);
    const child = duckdb.list_vector_get_child(parent);
    parent = null;
    await collect();
    duckdb.copy_data_to_vector(child, 0, new Int32Array(1_000_000).fill(9).buffer, 0, 4_000_000);
    const data = duckdb.vector_get_data(child, 4_000_000);
    if (new Int32Array(data.buffer, data.byteOffset, 1_000_000)[999_999] !== 9) {
      throw new Error('child lost its data');
    }
  },

  async string_row_out_of_range() {
    const vector = duckdb.create_vector(duckdb.create_logical_type(duckdb.Type.VARCHAR), 4);
    const message = 'Vector row index 1000000 is out of range (capacity: 4)';
    expectThrows('assign', () => duckdb.vector_assign_string_element(vector, 1_000_000, 'x'), message);
    expectThrows(
      'assign len',
      () => duckdb.vector_assign_string_element_len(vector, 1_000_000, new Uint8Array([120])),
      message,
    );
  },

  // A string_t is 16 bytes, more than an INTEGER row.
  async string_into_integer_vector() {
    const vector = duckdb.create_vector(duckdb.create_logical_type(duckdb.Type.INTEGER), 1);
    expectThrows(
      'assign',
      () => duckdb.vector_assign_string_element(vector, 0, 'a string longer than twelve bytes'),
      'Vector does not hold strings',
    );
  },

  async list_get_child_of_another_kind() {
    expectListFunctionThrows((vector) => duckdb.list_vector_get_child(vector));
  },

  async list_get_size_of_another_kind() {
    expectListFunctionThrows((vector) => duckdb.list_vector_get_size(vector));
  },

  async list_set_size_of_another_kind() {
    expectListFunctionThrows((vector) => duckdb.list_vector_set_size(vector, 5000));
  },

  async list_reserve_of_another_kind() {
    expectListFunctionThrows((vector) => duckdb.list_vector_reserve(vector, 5000));
  },

  async array_get_child_of_another_kind() {
    const typeNames = ['INTEGER', 'DECIMAL', 'HUGEINT', 'VARCHAR', 'LIST', 'MAP', 'STRUCT', 'UNION', 'VARIANT'];
    for (const [label, vector] of vectorsOfTypes(typeNames)) {
      expectThrows(label, () => duckdb.array_vector_get_child(vector), 'Vector is not an ARRAY');
    }
  },

  // DuckDB flattens a constant ARRAY argument to hold only the input's rows.
  async flattened_constant_array() {
    const db = await duckdb.open();
    const connection = await duckdb.connect(db);
    const outcomes = [];
    const scalar_function = duckdb.create_scalar_function();
    duckdb.scalar_function_set_name(scalar_function, 'f');
    duckdb.scalar_function_add_parameter(
      scalar_function,
      duckdb.create_array_type(duckdb.create_logical_type(duckdb.Type.INTEGER), 1000),
    );
    duckdb.scalar_function_set_return_type(scalar_function, duckdb.create_logical_type(duckdb.Type.INTEGER));
    duckdb.scalar_function_set_function(scalar_function, (_info, input) => {
      const child = duckdb.array_vector_get_child(duckdb.data_chunk_get_vector(input, 0));
      const bytes = duckdb.data_chunk_get_size(input) * 1000 * 4;
      outcomes.push(duckdb.vector_get_data(child, bytes).length === bytes);
      for (const fn of [
        () => duckdb.vector_get_data(child, 2048 * 1000 * 4),
        () => duckdb.copy_data_to_vector(child, 0, new ArrayBuffer(2048 * 1000 * 4), 0, 2048 * 1000 * 4),
      ]) {
        try {
          fn();
          outcomes.push('no error');
        } catch (e) {
          outcomes.push(e.message);
        }
      }
    });
    duckdb.register_scalar_function(connection, scalar_function);
    await duckdb.query(connection, 'select f(range(1000)::INTEGER[1000]) from range(3)');
    duckdb.disconnect_sync(connection);
    duckdb.close_sync(db);
    const expected = JSON.stringify([true, dataMessage, dataMessage]);
    if (JSON.stringify(outcomes) !== expected) {
      throw new Error(`outcomes ${JSON.stringify(outcomes)}, expected ${expected}`);
    }
  },

  // The issue's first repro is arrayType(BIGINT, [65536, 65536, 65536, 8192]).
  async create_vector_size_overflow() {
    for (const [label, type] of [...overflowingTypes(), partlyOverflowingType()]) {
      expectThrows(label, () => duckdb.create_vector(type, 1), sizeMessage);
    }
    // vector_reference_value would give this one a row.
    expectThrows('no capacity', () => duckdb.create_vector(overflowingTypes()[0][1], 0), sizeMessage);
    // 2^59 elements fit, but not twice.
    const half = arrayType(duckdb.Type.BIGINT, [65536, 65536, 65536, 2048]);
    expectThrows('two rows', () => duckdb.create_vector(half, 2), sizeMessage);
  },

  async create_data_chunk_size_overflow() {
    const integer = duckdb.create_logical_type(duckdb.Type.INTEGER);
    for (const [label, type] of [...overflowingTypes(), partlyOverflowingType()]) {
      expectThrows(label, () => duckdb.create_data_chunk([type]), sizeMessage);
      expectThrows(`${label}, second column`, () => duckdb.create_data_chunk([integer, type]), sizeMessage);
    }
    // 2048 rows make 2^61 elements, so only the byte count overflows.
    const bytes = arrayType(duckdb.Type.BIGINT, [65536, 65536, 65536, 4]);
    expectThrows('bytes', () => duckdb.create_data_chunk([bytes]), sizeMessage);
  },

  async table_function_output_size_overflow() {
    await withConnection(async (connection) => {
      for (const [i, [label, type]] of overflowingTypes().entries()) {
        const table_function = duckdb.create_table_function();
        duckdb.table_function_set_name(table_function, `f${i}`);
        duckdb.table_function_set_bind(table_function, (info) => {
          duckdb.bind_add_result_column(info, 'a', type);
        });
        duckdb.table_function_set_init(table_function, () => {});
        duckdb.table_function_set_function(table_function, () => {
          throw new Error('called');
        });
        duckdb.register_table_function(connection, table_function);
        await expectRejects(label, duckdb.query(connection, `from f${i}()`), sizeMessage);
      }
    });
  },

  async scalar_function_output_size_overflow() {
    await withConnection(async (connection) => {
      for (const [i, [label, type]] of overflowingTypes().entries()) {
        const scalar_function = duckdb.create_scalar_function();
        duckdb.scalar_function_set_name(scalar_function, `f${i}`);
        duckdb.scalar_function_add_parameter(scalar_function, duckdb.create_logical_type(duckdb.Type.BIGINT));
        duckdb.scalar_function_set_return_type(scalar_function, type);
        duckdb.scalar_function_set_function(scalar_function, () => {
          throw new Error('called');
        });
        duckdb.register_scalar_function(connection, scalar_function);
        await expectRejects(label, duckdb.query(connection, `select f${i}(i) from range(3) t(i)`), sizeMessage);
      }
    });
  },

  // DuckDB creates these chunks. The list is NULL, so DuckDB doesn't touch its
  // child, whose memory has the wrapped size.
  async result_chunk_size_overflow() {
    await withConnection(async (connection) => {
      await duckdb.query(connection, createOverflowingTable);
      const result = await duckdb.query(connection, 'select 42, list(a) from t');
      const chunk = await duckdb.fetch_chunk(result);
      duckdb.data_chunk_get_vector(chunk, 0);
      expectThrows('result', () => duckdb.data_chunk_get_vector(chunk, 1), sizeMessage);
      expectThrows('reset', () => duckdb.data_chunk_reset(chunk), sizeMessage);
    });
  },

  async scalar_function_input_size_overflow() {
    await withConnection(async (connection) => {
      await duckdb.query(connection, createOverflowingTable);
      const scalar_function = duckdb.create_scalar_function();
      duckdb.scalar_function_set_name(scalar_function, 'f');
      duckdb.scalar_function_add_parameter(
        scalar_function,
        duckdb.create_list_type(arrayType(duckdb.Type.BIGINT, [65536, 65536, 65536, 4])),
      );
      duckdb.scalar_function_set_return_type(scalar_function, duckdb.create_logical_type(duckdb.Type.BIGINT));
      // Passes NULLs to the function.
      duckdb.scalar_function_set_special_handling(scalar_function);
      duckdb.scalar_function_set_function(scalar_function, (_info, input) => {
        duckdb.data_chunk_get_vector(input, 0);
      });
      duckdb.register_scalar_function(connection, scalar_function);
      await expectRejects(
        'input',
        duckdb.query(connection, 'select f(l) from (select list(a) as l from t)'),
        sizeMessage,
      );
    });
  },

  async copy_input_size_overflow() {
    await withConnection(async (connection) => {
      await duckdb.query(connection, createOverflowingTable);
      const copy_function = duckdb.create_copy_function();
      duckdb.copy_function_set_name(copy_function, 'f');
      duckdb.copy_function_set_sink(copy_function, (_info, input) => {
        duckdb.data_chunk_get_vector(input, 0);
      });
      duckdb.register_copy_function(connection, copy_function);
      await expectRejects(
        'input',
        duckdb.query(connection, "copy (select list(a) from t) to 'unused' (format f)"),
        sizeMessage,
      );
    });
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
