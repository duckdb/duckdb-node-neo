// Looks up an entry through a catalog after its database is detached, which
// without the lookup by name reads freed memory.
//
// Run as: node catalogLifetime.cjs <scenario>. Loads the built package, so
// build the API first.

const { CatalogEntryType, DuckDBInstance } = require('../../pkgs/@duckdb/node-api');

const scenario = process.argv[2];

const scenarios = {
  // The API repro from issue #593.
  async detached_then_reused() {
    const instance = await DuckDBInstance.create(':memory:');
    const connection = await instance.connect();
    await connection.run("attach ':memory:' as other");
    await connection.run('create table other.main.t (i integer)');
    await connection.run('begin');
    const catalog = connection.clientContext.getCatalog('other');
    if (!catalog.getEntry(CatalogEntryType.TABLE, 'main', 't')) {
      throw new Error('lookup before detach: returned null');
    }
    await connection.run('commit');
    await connection.run('detach other');
    for (let i = 0; i < 20; i++) {
      await connection.run(`attach ':memory:' as reused_${i}`);
      for (let j = 0; j < 10; j++) {
        await connection.run(`create table reused_${i}.main.t_${j}_${'x'.repeat(40)} (i integer)`);
      }
    }
    await connection.run('begin');
    const message =
      'Catalog "other" not found; it may have been detached, or no transaction is active';
    let result;
    try {
      result = catalog.getEntry(CatalogEntryType.TABLE, 'main', 't');
    } catch (e) {
      if (e.message !== message) {
        throw new Error(`lookup: threw "${e.message}", expected "${message}"`);
      }
      await connection.run('rollback');
      connection.disconnectSync();
      instance.closeSync();
      return;
    }
    throw new Error(`lookup: returned ${JSON.stringify(result)}, expected to throw "${message}"`);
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
