// Reads a catalog entry after DuckDB frees the object it was looked up from,
// which reads freed memory unless the entry is a snapshot.
//
// Run as: node --expose-gc catalogEntryLifetime.cjs <scenario>, with the
// bindings package resolvable from the working directory.

const duckdb = require('@duckdb/node-bindings');

const scenario = process.argv[2];

const tick = () => new Promise((resolve) => setImmediate(resolve));

const tableName = 'a_table_name_long_enough_for_the_heap';

function expectEqual(label, actual, expected) {
  if (actual !== expected) {
    throw new Error(`${label}: ${JSON.stringify(actual)}, expected ${JSON.stringify(expected)}`);
  }
}

function expectSnapshot(entry) {
  expectEqual('name', duckdb.catalog_entry_get_name(entry), tableName);
  expectEqual('type', duckdb.catalog_entry_get_type(entry), duckdb.CatalogEntryType.TABLE);
}

// Looks up the table in a transaction through the connection's client context.
async function lookUpTableEntry(connection, catalogName) {
  await duckdb.query(connection, 'begin');
  const context = duckdb.connection_get_client_context(connection);
  return duckdb.catalog_get_entry(
    duckdb.client_context_get_catalog(context, catalogName),
    context,
    duckdb.CatalogEntryType.TABLE,
    'main',
    tableName,
  );
}

async function openWithTable() {
  const db = await duckdb.open(':memory:');
  const connection = await duckdb.connect(db);
  await duckdb.query(connection, `create table ${tableName} (i integer)`);
  return { db, connection };
}

async function reuseFreedMemory() {
  const db = await duckdb.open(':memory:');
  const connection = await duckdb.connect(db);
  for (let i = 0; i < 300; i++) {
    await duckdb.query(connection, `create table reused_${i}_${'x'.repeat(40)} (i integer, j varchar)`);
  }
  return { db, connection };
}

async function readAfterReuse(entry) {
  const reused = await reuseFreedMemory();
  expectSnapshot(entry);
  duckdb.disconnect_sync(reused.connection);
  duckdb.close_sync(reused.db);
}

// The repro from issue #596: look up, commit, then remove the table from
// another connection.
async function removedAfterCommit(catalogName, removeSql) {
  const db = await duckdb.open(':memory:');
  const connection = await duckdb.connect(db);
  const other = await duckdb.connect(db);
  if (catalogName !== 'memory') {
    await duckdb.query(other, `attach ':memory:' as ${catalogName}`);
  }
  await duckdb.query(other, `create table ${catalogName}.main.${tableName} (i integer)`);
  const entry = await lookUpTableEntry(connection, catalogName);
  expectSnapshot(entry);
  await duckdb.query(connection, 'commit');
  await duckdb.query(other, removeSql);
  await readAfterReuse(entry);
  duckdb.disconnect_sync(other);
  duckdb.disconnect_sync(connection);
  duckdb.close_sync(db);
}

const scenarios = {
  async dropped() {
    await removedAfterCommit('memory', `drop table ${tableName}`);
  },

  async renamed() {
    await removedAfterCommit('memory', `alter table ${tableName} rename to renamed`);
  },

  async detached() {
    await removedAfterCommit('attached', 'detach attached');
  },

  // The repro from issue #580.
  async closed_then_reused() {
    const { db, connection } = await openWithTable();
    const entry = await lookUpTableEntry(connection, 'memory');
    duckdb.disconnect_sync(connection);
    duckdb.close_sync(db);
    await readAfterReuse(entry);
  },

  async instance_handles_collected() {
    const entry = await (async () => {
      const { connection } = await openWithTable();
      return lookUpTableEntry(connection, 'memory');
    })();
    for (let i = 0; i < 4; i++) {
      gc();
      await tick();
    }
    await readAfterReuse(entry);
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
