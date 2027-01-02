// Disconnects a connection, or destroys a prepared statement, while workers are
// still using it on the thread pool. Without deferring the disconnect or the
// destroy, these crash the process or fail the workers.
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

// Every operation started before the disconnect or destroy completes normally.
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
  // The query's callbacks run after disconnect_sync returns, while the
  // disconnect is deferred.
  async callback_context_during_deferred_disconnect() {
    const db = await duckdb.open();
    const bigint = duckdb.create_logical_type(duckdb.Type.BIGINT);
    for (let i = 0; i < iterations; i++) {
      const connection = await duckdb.connect(db);
      const messages = [];
      const scalar_function = duckdb.create_scalar_function();
      duckdb.scalar_function_set_name(scalar_function, 'context_scalar');
      duckdb.scalar_function_set_return_type(scalar_function, bigint);
      duckdb.scalar_function_set_bind(scalar_function, (info) => {
        const client_context = duckdb.scalar_function_get_client_context(info);
        try {
          duckdb.client_context_get_connection_id(client_context);
          messages.push('no error');
        } catch (e) {
          messages.push(e.message);
        }
      });
      duckdb.scalar_function_set_function(scalar_function, (_info, input, output) => {
        const n = duckdb.data_chunk_get_size(input);
        const data = duckdb.vector_get_data(output, 8 * n);
        new BigInt64Array(data.buffer, data.byteOffset, n).fill(1n);
      });
      duckdb.register_scalar_function(connection, scalar_function);
      duckdb.destroy_scalar_function_sync(scalar_function);
      const ops = [duckdb.query(connection, 'select context_scalar()')];
      duckdb.disconnect_sync(connection);
      await expectAllResolve('query', Promise.allSettled(ops));
      if (messages.join() !== 'Connection disconnected') {
        throw new Error(`callback context: got "${messages.join()}", expected "Connection disconnected"`);
      }
    }
    duckdb.close_sync(db);
  },

  async execute_prepared_and_pending() {
    const db = await duckdb.open();
    for (let i = 0; i < iterations; i++) {
      const connection = await duckdb.connect(db);
      const prepared = await duckdb.prepare(connection, slowQuery);
      const op =
        i % 3 === 0
          ? duckdb.execute_prepared(prepared)
          : i % 3 === 1
            ? duckdb.execute_prepared_streaming(prepared)
            : duckdb.execute_pending(duckdb.pending_prepared(prepared));
      const settled = Promise.allSettled([op]);
      duckdb.disconnect_sync(connection);
      const [result] = await expectAllResolve('execute', settled);
      // An open streaming result would keep the connection open.
      duckdb.destroy_result_sync(result);
      // The disconnect isn't deferred any longer.
      await expectRejects('execute after disconnect', duckdb.execute_prepared(prepared),
        'after its connection was closed');
    }
    duckdb.close_sync(db);
  },

  async execute_prepared_destroyed() {
    const db = await duckdb.open();
    const connection = await duckdb.connect(db);
    for (let i = 0; i < iterations; i++) {
      const prepared = await duckdb.prepare(connection, 'select $1::int as a, $2::varchar as b');
      duckdb.bind_int32(prepared, 1, 7);
      duckdb.bind_varchar(prepared, 2, 'hello');
      // A streaming result stays open on the connection, so run one at a time.
      const op = i % 2 === 0 ? duckdb.execute_prepared(prepared) : duckdb.execute_prepared_streaming(prepared);
      duckdb.destroy_prepare_sync(prepared);
      // The statement reads as destroyed at once, even while the destroy is
      // deferred.
      expectThrows('pending after destroy', () => duckdb.pending_prepared(prepared),
        'Prepared statement destroyed');
      const [result] = await expectAllResolve('execute prepared', Promise.allSettled([op]));
      const chunk = await duckdb.fetch_chunk(result);
      if (duckdb.data_chunk_get_size(chunk) !== 1) {
        throw new Error('expected one row');
      }
      duckdb.destroy_result_sync(result);
    }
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
