// Column vectors used after their data chunk is collected, after it is reset,
// or before they are written. Without the chunk kept alive or the strings
// zeroed, these crash the process or read freed memory.
//
// Run as: node --expose-gc chunkVectorLifetime.cjs <scenario>. Loads the built
// package, so build the API first.

const {
  DuckDBDataChunk,
  DuckDBInstance,
  INTEGER,
  STRUCT,
  VARCHAR,
} = require('../../pkgs/@duckdb/node-api');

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

const longString = (i) => `a string longer than twelve bytes ${i}`;

const scenarios = {
  async flush_created_chunk_column() {
    let chunk = DuckDBDataChunk.create([INTEGER], rowCount);
    const vector = chunk.getColumnVector(0);
    chunk = null;
    await collect();
    for (let i = 0; i < rowCount; i++) {
      vector.setItem(i, i);
    }
    vector.flush();
  },

  async flush_created_chunk_struct_column() {
    let chunk = DuckDBDataChunk.create([STRUCT({ a: INTEGER, b: VARCHAR })], rowCount);
    const vector = chunk.getColumnVector(0);
    chunk = null;
    await collect();
    for (let i = 0; i < rowCount; i++) {
      vector.setItem(i, null);
    }
    vector.flush();
  },

  async read_fetched_chunk_column() {
    const instance = await DuckDBInstance.create();
    const connection = await instance.connect();
    const result = await connection.run(
      `select 'a string longer than twelve bytes ' || i as s from range(${rowCount}) t(i)`,
    );
    let chunk = await result.fetchChunk();
    const vector = chunk.getColumnVector(0);
    chunk = null;
    await collect();
    for (let i = 0; i < vector.itemCount; i++) {
      const item = vector.getItem(i);
      if (item !== longString(i)) {
        throw new Error(`row ${i} is ${JSON.stringify(item)}`);
      }
    }
    connection.closeSync();
    instance.closeSync();
  },

  // A new chunk's strings were never written. Unzeroed, they can point
  // anywhere, and reading them crashed.
  async read_unwritten_columns() {
    for (let k = 0; k < 200; k++) {
      const used = DuckDBDataChunk.create([VARCHAR], rowCount);
      used.setColumnValues(0, Array.from({ length: rowCount }, (_, i) => longString(i)));
      const chunk = DuckDBDataChunk.create([VARCHAR, STRUCT({ s: VARCHAR })], rowCount);
      const strings = chunk.getColumnValues(0);
      const structs = chunk.getColumnValues(1);
      for (let i = 0; i < rowCount; i++) {
        if (strings[i] !== '' || structs[i].entries.s !== '') {
          throw new Error(`row ${i} is ${JSON.stringify(String(strings[i]))}`);
        }
      }
    }
  },

  // A reset frees the strings that columns got before it point at.
  async read_held_columns_after_reset() {
    const instance = await DuckDBInstance.create();
    const connection = await instance.connect();
    const result = await connection.run(
      `select 'a string longer than twelve bytes ' || i as s, s::BLOB as b from range(${rowCount}) t(i)`,
    );
    const chunk = await result.fetchChunk();
    const strings = chunk.getColumnVector(0);
    const blobs = chunk.getColumnVector(1);
    chunk.reset();
    await collect();
    for (let i = 0; i < rowCount; i++) {
      const string = strings.getItem(i);
      const blob = blobs.getItem(i);
      if (string !== '' || blob.bytes.length !== 0) {
        throw new Error(`row ${i} is ${JSON.stringify(String(string))}, ${JSON.stringify(String(blob))}`);
      }
    }
    connection.closeSync();
    instance.closeSync();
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
