// Looks up an entry through a catalog after its database is detached, which
// without the lookup by name reads freed memory.
//
// Run as: node catalogLifetime.cjs <scenario>, with the bindings package
// resolvable from the working directory.

const duckdb = require('@duckdb/node-bindings');

const scenario = process.argv[2];

const notFound =
  'Catalog "other" not found; it may have been detached, or no transaction is active';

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

function lookUp(catalog, context) {
  return duckdb.catalog_get_entry(catalog, context, duckdb.CatalogEntryType.TABLE, 'main', 't');
}

// Attaches a database as "other", and gets its catalog in a transaction.
async function attachAndGetCatalog(connection) {
  await duckdb.query(connection, "attach ':memory:' as other");
  await duckdb.query(connection, 'create table other.main.t (i integer)');
  await duckdb.query(connection, 'begin');
  const context = duckdb.connection_get_client_context(connection);
  const catalog = duckdb.client_context_get_catalog(context, 'other');
  if (!lookUp(catalog, context)) {
    throw new Error('lookup before detach: returned null');
  }
  await duckdb.query(connection, 'commit');
  return { context, catalog };
}

async function reuseFreedMemory(connection) {
  for (let i = 0; i < 20; i++) {
    await duckdb.query(connection, `attach ':memory:' as reused_${i}`);
    for (let j = 0; j < 10; j++) {
      await duckdb.query(connection, `create table reused_${i}.main.t_${j}_${'x'.repeat(40)} (i integer)`);
    }
  }
}

const scenarios = {
  // The bindings repro from issue #593.
  async detached_then_reused() {
    const db = await duckdb.open(':memory:');
    const connection = await duckdb.connect(db);
    const { context, catalog } = await attachAndGetCatalog(connection);
    await duckdb.query(connection, 'detach other');
    await reuseFreedMemory(connection);
    await duckdb.query(connection, 'begin');
    expectThrows('lookup', () => lookUp(catalog, context), notFound);
    await duckdb.query(connection, 'rollback');
    duckdb.disconnect_sync(connection);
    duckdb.close_sync(db);
  },

  // Through another connection's client context on the same instance.
  async detached_then_reused_other_context() {
    const db = await duckdb.open(':memory:');
    const connection = await duckdb.connect(db);
    const other = await duckdb.connect(db);
    const { catalog } = await attachAndGetCatalog(connection);
    await duckdb.query(connection, 'detach other');
    await reuseFreedMemory(connection);
    await duckdb.query(other, 'begin');
    expectThrows('lookup', () => lookUp(catalog, duckdb.connection_get_client_context(other)), notFound);
    await duckdb.query(other, 'rollback');
    duckdb.disconnect_sync(other);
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
