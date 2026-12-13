// Reads and writes outside a vector's memory, or pairs a catalog with another
// instance's client context. Without the checks these crash the process.
//
// Run as: node --expose-gc vectorBounds.cjs <scenario>, with the bindings
// package resolvable from the working directory.

const duckdb = require('@duckdb/node-bindings');

const scenario = process.argv[2];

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
      'Instance closed',
    );
    duckdb.disconnect_sync(connB);
    duckdb.close_sync(dbB);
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
