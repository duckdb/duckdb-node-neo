// Disconnects a connection while workers are still using it on the thread pool.
// Without deferring the disconnect, these crash the process or fail the workers.
//
// Run as: node disconnectInFlight.cjs <scenario>, with the bindings package
// resolvable from the working directory.

const duckdb = require('@duckdb/node-bindings');

const scenario = process.argv[2];

// Enough to crash every run without the fix, and quick with it.
const iterations = 50;

const slowQuery = 'select sum(range) from range(1000000)';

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

async function expectRejects(label, promise, message) {
  try {
    await promise;
  } catch (e) {
    if (e.message.includes(message)) {
      return;
    }
    throw new Error(`${label}: rejected with "${e.message}", expected "${message}"`);
  }
  throw new Error(`${label}: resolved, expected "${message}"`);
}

// Every operation started before the disconnect completes normally.
// Takes the operations already settled, so that one rejecting early is not an
// unhandled rejection.
async function expectAllResolve(label, settled) {
  const results = await settled;
  for (const result of results) {
    if (result.status === 'rejected') {
      throw new Error(`${label}: rejected with "${result.reason.message}"`);
    }
  }
  return results.map((result) => result.value);
}

const scenarios = {
  async query_and_prepare() {
    const db = await duckdb.open();
    for (let i = 0; i < iterations; i++) {
      const connection = await duckdb.connect(db);
      const ops = [duckdb.prepare(connection, 'select $1::int'), duckdb.query(connection, slowQuery)];
      const settled = Promise.allSettled(ops);
      duckdb.disconnect_sync(connection);
      // New calls fail at once, even while the disconnect is deferred.
      await expectRejects('query after disconnect', duckdb.query(connection, 'select 1'),
        'Failed to query: connection disconnected');
      expectThrows('client context after disconnect', () => duckdb.connection_get_client_context(connection),
        'Failed to get client context: connection disconnected');
      const [prepared] = await expectAllResolve('query and prepare', settled);
      // The deferred disconnect has happened once the workers are done.
      await expectRejects('execute after disconnect', duckdb.execute_prepared(prepared),
        'after its connection was closed');
    }
    duckdb.close_sync(db);
  },
  async extract_statements() {
    const db = await duckdb.open();
    for (let i = 0; i < iterations; i++) {
      const connection = await duckdb.connect(db);
      const ops = [duckdb.extract_statements(connection, 'select 1; select 2'), duckdb.query(connection, slowQuery)];
      duckdb.disconnect_sync(connection);
      const [extracted] = await expectAllResolve('extract statements', Promise.allSettled(ops));
      if (extracted.statement_count !== 2) {
        throw new Error(`extracted ${extracted.statement_count} statements, expected 2`);
      }
    }
    duckdb.close_sync(db);
  },
  async prepare_extracted_statement() {
    const db = await duckdb.open();
    for (let i = 0; i < iterations; i++) {
      const connection = await duckdb.connect(db);
      const { extracted_statements } = await duckdb.extract_statements(connection, `${slowQuery}; select 2`);
      const ops = [
        duckdb.prepare_extracted_statement(connection, extracted_statements, 0),
        duckdb.prepare_extracted_statement(connection, extracted_statements, 1),
      ];
      duckdb.disconnect_sync(connection);
      await expectAllResolve('prepare extracted statement', Promise.allSettled(ops));
    }
    duckdb.close_sync(db);
  },
  async close_during_deferred_disconnect() {
    for (let i = 0; i < iterations; i++) {
      const db = await duckdb.open();
      const connection = await duckdb.connect(db);
      const ops = [duckdb.query(connection, slowQuery)];
      duckdb.disconnect_sync(connection);
      duckdb.close_sync(db);
      const [result] = await expectAllResolve('query', Promise.allSettled(ops));
      const chunk = await duckdb.fetch_chunk(result);
      if (duckdb.data_chunk_get_size(chunk) !== 1) {
        throw new Error('expected one row');
      }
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
