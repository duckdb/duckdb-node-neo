// Types from get_value_type used after their values are collected. If a type
// still points into its value, these crash the process or read freed memory.
//
// Run as: node --expose-gc valueTypeLifetime.cjs <scenario>, with the bindings
// package resolvable from the working directory.

const duckdb = require('@duckdb/node-bindings');

const scenario = process.argv[2];

const typeCount = 100;

const tick = () => new Promise((resolve) => setImmediate(resolve));

async function collect() {
  for (let i = 0; i < 4; i++) {
    gc();
    await tick();
  }
  // Reuse the freed values' memory, so a use after free reads something other
  // than the old contents.
  const junk = [];
  for (let i = 0; i < 2000; i++) {
    junk.push(duckdb.create_int64(BigInt(i)));
  }
  return junk;
}

// The types of values that nothing references once this returns.
function typesOfTemporaryValues(createValue) {
  const types = [];
  for (let i = 0; i < typeCount; i++) {
    types.push(duckdb.get_value_type(createValue(i)));
  }
  return types;
}

function checkTypeId(label, type, expected) {
  const typeId = duckdb.get_type_id(type);
  if (typeId !== expected) {
    throw new Error(`${label}: type id is ${typeId}, expected ${expected}`);
  }
}

// A STRUCT(a INTEGER[]) value.
function createNestedValue(i) {
  const integerType = duckdb.create_logical_type(duckdb.Type.INTEGER);
  const structType = duckdb.create_struct_type(
    [duckdb.create_list_type(integerType)],
    ['a'],
  );
  return duckdb.create_struct_value(structType, [
    duckdb.create_list_value(integerType, [duckdb.create_int32(i)]),
  ]);
}

const scenarios = {
  async type_id() {
    const types = typesOfTemporaryValues((i) => duckdb.create_varchar(`value ${i}`));
    const junk = await collect();
    for (const type of types) {
      checkTypeId('type', type, duckdb.Type.VARCHAR);
    }
    return junk;
  },

  async create_vector() {
    const types = typesOfTemporaryValues((i) => duckdb.create_varchar(`value ${i}`));
    const junk = await collect();
    for (const type of types) {
      const vector = duckdb.create_vector(type, 1);
      checkTypeId('vector type', duckdb.vector_get_column_type(vector), duckdb.Type.VARCHAR);
      duckdb.vector_assign_string_element(vector, 0, 'a string longer than twelve bytes');
    }
    return junk;
  },

  // The child types are taken after the values are collected, and used after
  // the types they came from are collected too.
  async nested_child() {
    let structTypes = typesOfTemporaryValues(createNestedValue);
    const junk = await collect();
    let listTypes = structTypes.map((type) => {
      checkTypeId('type', type, duckdb.Type.STRUCT);
      const name = duckdb.struct_type_child_name(type, 0);
      if (name !== 'a') {
        throw new Error(`child name is ${JSON.stringify(name)}`);
      }
      return duckdb.struct_type_child_type(type, 0);
    });
    structTypes = null;
    junk.push(...(await collect()));
    const integerTypes = listTypes.map((type) => {
      checkTypeId('struct child', type, duckdb.Type.LIST);
      return duckdb.list_type_child_type(type);
    });
    listTypes = null;
    junk.push(...(await collect()));
    for (const type of integerTypes) {
      checkTypeId('list child', type, duckdb.Type.INTEGER);
    }
    return junk;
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
