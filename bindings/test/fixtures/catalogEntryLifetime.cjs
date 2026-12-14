// Reads a catalog entry after its instance is gone, which without the checks
// reads freed memory.
//
// Run as: node --expose-gc catalogEntryLifetime.cjs <scenario>, with the
// bindings package resolvable from the working directory.

const duckdb = require('@duckdb/node-bindings');

const scenario = process.argv[2];

const tick = () => new Promise((resolve) => setImmediate(resolve));

const tableName = 'a_table_name_long_enough_for_the_heap';

function expectThrows(label, fn, message) {
  let result;
  try {
    result = fn();
  } catch (e) {
    if (e.message === message) {
      return;
    }
    throw new Error(`${label}: threw "${e.message}", expected "${message}"`);
  }
  throw new Error(`${label}: returned ${JSON.stringify(result)}, expected to throw "${message}"`);
}

function expectEqual(label, actual, expected) {
  if (actual !== expected) {
    throw new Error(`${label}: ${JSON.stringify(actual)}, expected ${JSON.stringify(expected)}`);
  }
}

async function lookUpTableEntry() {
  const db = await duckdb.open(':memory:');
  const connection = await duckdb.connect(db);
  await duckdb.query(connection, `create table ${tableName} (i integer)`);
  await duckdb.query(connection, 'begin');
  const context = duckdb.connection_get_client_context(connection);
  const entry = duckdb.catalog_get_entry(
    duckdb.client_context_get_catalog(context, 'memory'),
    context,
    duckdb.CatalogEntryType.TABLE,
    'main',
    tableName,
  );
  return { db, connection, entry };
}

async function reuseFreedMemory() {
  const db = await duckdb.open(':memory:');
  const connection = await duckdb.connect(db);
  for (let i = 0; i < 300; i++) {
    await duckdb.query(connection, `create table reused_${i}_${'x'.repeat(40)} (i integer, j varchar)`);
  }
  return { db, connection };
}

const scenarios = {
  // The repro from issue #580.
  async closed_then_reused() {
    const { db, connection, entry } = await lookUpTableEntry();
    duckdb.disconnect_sync(connection);
    duckdb.close_sync(db);
    const reused = await reuseFreedMemory();
    expectThrows('name', () => duckdb.catalog_entry_get_name(entry), 'Connection disconnected');
    expectThrows('type', () => duckdb.catalog_entry_get_type(entry), 'Connection disconnected');
    duckdb.disconnect_sync(reused.connection);
    duckdb.close_sync(reused.db);
  },

  // The entry keeps its connection and instance alive.
  async instance_handles_collected() {
    const { entry } = await lookUpTableEntry();
    for (let i = 0; i < 4; i++) {
      gc();
      await tick();
    }
    const reused = await reuseFreedMemory();
    expectEqual('name', duckdb.catalog_entry_get_name(entry), tableName);
    expectEqual('type', duckdb.catalog_entry_get_type(entry), duckdb.CatalogEntryType.TABLE);
    duckdb.disconnect_sync(reused.connection);
    duckdb.close_sync(reused.db);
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
