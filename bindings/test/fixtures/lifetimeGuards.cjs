// Races connect against close. Without the guard this can crash the process.
//
// Run as: node --expose-gc lifetimeGuards.cjs <scenario>, with the bindings
// package resolvable from the working directory.

const duckdb = require('@duckdb/node-bindings');
const scenario = process.argv[2];

const scenarios = {
  async connect_during_close() {
    for (let i = 0; i < 200; i++) {
      const db = await duckdb.open();
      const connecting = duckdb.connect(db);
      duckdb.close_sync(db);
      try {
        await connecting;
      } catch (e) {
        if (e.message === 'Failed to connect: instance closed') {
          continue;
        }
        throw e;
      }
      throw new Error('connected to a closed database');
    }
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
