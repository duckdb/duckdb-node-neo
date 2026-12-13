// Vectors used after their owned data chunk is collected, or after the chunk is
// reset. Without the chunk kept alive these crash the process or read freed
// memory.
//
// Run as: node --expose-gc chunkVectorLifetime.cjs <scenario>, with the
// bindings package resolvable from the working directory.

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

const rowCount = 2048;

function int32s(count, value) {
  return new Int32Array(count).fill(value).buffer;
}

function readInt32s(vector, count) {
  const data = duckdb.vector_get_data(vector, count * 4);
  return new Int32Array(data.buffer, data.byteOffset, count);
}

// Writes count rows of value and reads them back.
function writeAndCheck(label, vector, count, value) {
  duckdb.copy_data_to_vector(vector, 0, int32s(count, value), 0, count * 4);
  const items = readInt32s(vector, count);
  for (let i = 0; i < count; i++) {
    if (items[i] !== value) {
      throw new Error(`${label}: row ${i} is ${items[i]}, expected ${value}`);
    }
  }
}

function readString(vector, row) {
  const data = duckdb.vector_get_data(vector, (row + 1) * 16);
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
  const offset = row * 16;
  const length = view.getUint32(offset, true);
  const bytes =
    length <= 12
      ? new Uint8Array(data.buffer, data.byteOffset + offset + 4, length)
      : duckdb.get_data_from_pointer(data.buffer, data.byteOffset + offset + 8, length);
  return Buffer.from(bytes).toString('utf8');
}

const integerType = () => duckdb.create_logical_type(duckdb.Type.INTEGER);

// A chunk with a STRUCT(a INTEGER), an INTEGER[4] and an INTEGER[] column,
// and a child of each.
function nestedChunk() {
  const chunk = duckdb.create_data_chunk([
    duckdb.create_struct_type([integerType()], ['a']),
    duckdb.create_array_type(integerType(), 4),
    duckdb.create_list_type(integerType()),
  ]);
  const struct = duckdb.data_chunk_get_vector(chunk, 0);
  const array = duckdb.data_chunk_get_vector(chunk, 1);
  const list = duckdb.data_chunk_get_vector(chunk, 2);
  duckdb.list_vector_reserve(list, rowCount);
  duckdb.list_vector_set_size(list, rowCount);
  return {
    chunk,
    structChild: duckdb.struct_vector_get_child(struct, 0),
    arrayChild: duckdb.array_vector_get_child(array),
    listChild: duckdb.list_vector_get_child(list),
  };
}

function checkChildren(children, value) {
  writeAndCheck('struct child', children.structChild, rowCount, value);
  writeAndCheck('array child', children.arrayChild, rowCount * 4, value);
  writeAndCheck('list child', children.listChild, rowCount, value);
}

const longString = (i) => `a string longer than twelve bytes ${i}`;

async function filledChunkVectors(getChunk) {
  const db = await duckdb.open();
  const connection = await duckdb.connect(db);
  const result = await duckdb.query(
    connection,
    `select i::INTEGER as n, 'a string longer than twelve bytes ' || i as s from range(${rowCount}) t(i)`,
  );
  let chunk = await getChunk(result);
  const size = duckdb.data_chunk_get_size(chunk);
  const integers = duckdb.data_chunk_get_vector(chunk, 0);
  const strings = duckdb.data_chunk_get_vector(chunk, 1);
  chunk = null;
  await collect();
  const items = readInt32s(integers, size);
  for (let i = 0; i < size; i++) {
    if (items[i] !== i) {
      throw new Error(`integer row ${i} is ${items[i]}`);
    }
    const s = readString(strings, i);
    if (s !== longString(i)) {
      throw new Error(`string row ${i} is ${JSON.stringify(s)}`);
    }
  }
  duckdb.disconnect_sync(connection);
  duckdb.close_sync(db);
}

const scenarios = {
  async created_chunk_vector() {
    let chunk = duckdb.create_data_chunk([integerType()]);
    const vector = duckdb.data_chunk_get_vector(chunk, 0);
    chunk = null;
    await collect();
    writeAndCheck('vector', vector, rowCount, 7);
  },

  async fetched_chunk_vector() {
    await filledChunkVectors((result) => duckdb.fetch_chunk(result));
  },

  async result_chunk_vector() {
    await filledChunkVectors((result) => duckdb.result_get_chunk(result, 0));
  },

  // The list child's bound reads its parent's size, so the parent must live too.
  async chunk_vector_children() {
    const { structChild, arrayChild, listChild } = nestedChunk();
    await collect();
    checkChildren({ structChild, arrayChild, listChild }, 9);
  },

  // DuckDB 2.0.1 resets each vector to its cached buffer, so children taken
  // before the reset stay valid.
  async children_after_reset() {
    const children = nestedChunk();
    checkChildren(children, 3);
    duckdb.data_chunk_reset(children.chunk);
    const list = duckdb.data_chunk_get_vector(children.chunk, 2);
    duckdb.list_vector_reserve(list, rowCount);
    duckdb.list_vector_set_size(list, rowCount);
    checkChildren(children, 5);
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
