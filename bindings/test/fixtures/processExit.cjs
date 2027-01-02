// Ends this process, or a Worker, while queries that call JS functions are
// running. A call that waits for the JS thread then hangs it.
//
// Run as: node processExit.cjs <scenario> [argument...], with the bindings package
// resolvable from the working directory. The scenarios are the keys of scenarios
// below. Unless noted there, each ends with exit code 7 and prints nothing. One
// that fails to exit at all is left to the caller's timeout.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Worker, isMainThread, parentPort, workerData } = require('node:worker_threads');

const duckdb = require('@duckdb/node-bindings');

const { BIGINT } = duckdb.Type;

const exitCode = 7;
const exitingError = /JS function can't be called from another thread while its process or Worker is exiting/;
// Another thread of the same query can notice that it was interrupted first.
const exitingQueryError = new RegExp(`${exitingError.source}|Interrupted!`);
const argumentError = /after its callback returned/;

// Ways to end the process from a JS function. All but call and to_string let the
// function return first, so that it is likely to be called again meanwhile.
const exits = {
  call: () => process.exit(exitCode),
  timer: () => setTimeout(() => process.exit(exitCode), 0),
  // These exit with code 1, and print the error.
  uncaught: () =>
    setTimeout(() => {
      throw new Error('uncaught');
    }, 0),
  rejection: () => {
    Promise.reject(new Error('uncaught'));
  },
  to_string: () => {
    throw {
      toString() {
        process.exit(exitCode);
      },
    };
  },
};

const outPath = path.join(os.tmpdir(), `duckdb-process-exit-${process.pid}`);

// For each kind of function, its callbacks, and a query that never finishes.
// Registering takes an object with a function for any of the callbacks.
const families = {
  scalar: {
    stages: ['bind', 'init', 'main'],
    query: 'select sum(js_func(range)) from range(1000000000000)',
    register(connection, { bind, init, main }) {
      const bigint = duckdb.create_logical_type(BIGINT);
      const scalar_function = duckdb.create_scalar_function();
      duckdb.scalar_function_set_name(scalar_function, 'js_func');
      duckdb.scalar_function_add_parameter(scalar_function, bigint);
      duckdb.scalar_function_set_return_type(scalar_function, bigint);
      duckdb.scalar_function_set_bind(scalar_function, bind ?? noop);
      duckdb.scalar_function_set_init(scalar_function, init ?? noop);
      duckdb.scalar_function_set_function(scalar_function, main ?? noop);
      duckdb.register_scalar_function(connection, scalar_function);
      duckdb.destroy_scalar_function_sync(scalar_function);
    },
  },
  table: {
    stages: ['bind', 'init', 'local_init', 'main'],
    query: 'select count(*) from js_func()',
    register(connection, { bind, init, local_init, main }) {
      const table_function = duckdb.create_table_function();
      duckdb.table_function_set_name(table_function, 'js_func');
      duckdb.table_function_set_bind(table_function, (info) => {
        duckdb.bind_add_result_column(info, 'i', duckdb.create_logical_type(BIGINT));
        bind?.(info);
      });
      duckdb.table_function_set_init(table_function, (info) => {
        duckdb.init_set_max_threads(info, 4);
        init?.(info);
      });
      duckdb.table_function_set_local_init(table_function, local_init ?? noop);
      duckdb.table_function_set_function(table_function, (info, output) => {
        duckdb.data_chunk_set_size(output, 1);
        main?.(info, output);
      });
      duckdb.register_table_function(connection, table_function);
      duckdb.destroy_table_function_sync(table_function);
    },
  },
  copy: {
    stages: ['bind', 'global_init', 'main', 'finalize'],
    query: `copy (select range from range(1000000000000)) to '${outPath}' (format js_func)`,
    // Reaches finalize.
    shortQuery: `copy (select range from range(1)) to '${outPath}' (format js_func)`,
    register(connection, { bind, global_init, main, finalize }) {
      const copy_function = duckdb.create_copy_function();
      duckdb.copy_function_set_name(copy_function, 'js_func');
      duckdb.copy_function_set_bind(copy_function, bind ?? noop);
      duckdb.copy_function_set_global_init(copy_function, global_init ?? noop);
      duckdb.copy_function_set_sink(copy_function, main ?? noop);
      duckdb.copy_function_set_finalize(copy_function, finalize ?? noop);
      duckdb.register_copy_function(connection, copy_function);
    },
  },
};

function noop() {}

async function connect(threads, db) {
  const connection = await duckdb.connect(db ?? (await duckdb.open()));
  await duckdb.query(connection, `set threads = ${threads}`);
  return connection;
}

// A function that calls func on its nth call.
function onCall(n, func) {
  let calls = 0;
  return (...args) => {
    if (++calls === n) {
      func(...args);
    }
  };
}

// Blocks the JS thread.
function sleep(ms) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

// Writes synchronously, so that it works in an exit listener.
function print(text) {
  fs.writeSync(1, `${text}\n`);
}

// Creates a table whose check constraint calls js_func, and an appender to it
// with this many rows. js_func also calls onCheck.
async function appendToCheckedTable(connection, rows, onCheck) {
  families.scalar.register(connection, {
    main: (_info, input, output) => {
      onCheck();
      const byteCount = duckdb.data_chunk_get_size(input) * 8;
      duckdb.copy_data_to_vector(output, 0, new BigInt64Array(byteCount / 8).fill(1n).buffer, 0, byteCount);
    },
  });
  await duckdb.query(connection, 'create table t(i bigint check (js_func(i) > 0))');
  const appender = duckdb.appender_create(connection, null, 't');
  for (let i = 0; i < rows; i++) {
    duckdb.append_int64(appender, 1n);
    duckdb.appender_end_row(appender);
  }
  return appender;
}

// Prepares a statement, and keeps it. Garbage collecting it while its connection
// runs a query that calls a JS function would hang.
async function prepareAndKeep(connection, sql) {
  const prepared = await duckdb.prepare(connection, sql);
  globalThis.keptPrepared = prepared;
  return prepared;
}

// For each way to run a statement, a function that does so. Takes a connection and
// the statement.
const statementRunners = {
  query: (connection, sql) => duckdb.query(connection, sql),
  prepared: async (connection, sql) =>
    duckdb.execute_prepared(await prepareAndKeep(connection, sql)),
  prepared_streaming: async (connection, sql) =>
    duckdb.execute_prepared_streaming(await prepareAndKeep(connection, sql)),
  pending: async (connection, sql) =>
    duckdb.execute_pending(duckdb.pending_prepared(await prepareAndKeep(connection, sql))),
  // Binds the statement again, on the JS thread.
  pending_rebound: async (connection, sql) => {
    const prepared = await prepareAndKeep(connection, sql);
    await duckdb.query(connection, 'create or replace table t(i bigint)');
    return duckdb.execute_pending(duckdb.pending_prepared(prepared));
  },
  prepared_disconnected: async (connection, sql) => {
    const executed = duckdb.execute_prepared(await prepareAndKeep(connection, sql));
    duckdb.disconnect_sync(connection);
    return executed;
  },
  pending_disconnected: async (connection, sql) => {
    const prepared = await prepareAndKeep(connection, sql);
    const executed = duckdb.execute_pending(duckdb.pending_prepared(prepared));
    duckdb.disconnect_sync(connection);
    return executed;
  },
};

const scenarios = {
  // Exits in one of the ways above, after some calls.
  async during_query(family, how, threads) {
    const connection = await connect(threads);
    families[family].register(connection, { main: onCall(20, exits[how]) });
    await duckdb.query(connection, families[family].query);
  },

  // Exits while TRY turns the error of each stopped call into NULL. Without the
  // interrupt, the query goes on forever.
  async during_try(how, threads) {
    const connection = await connect(threads);
    families.scalar.register(connection, { main: onCall(20, exits[how]) });
    await duckdb.query(connection, 'select count(try(js_func(range))) from range(1000000000000)');
  },

  // Exits while a statement writes what TRY gives to table t of a database file.
  async try_write(runner, argument, file) {
    const connection = await connect(4, await duckdb.open(file));
    // A constant argument makes DuckDB call the function while it plans.
    const exitingCall = argument === 'range' ? 3 : 1;
    families.scalar.register(connection, { main: onCall(exitingCall, exits.call) });
    await duckdb.query(connection, 'create table t(i bigint)');
    await statementRunners[runner](
      connection,
      `insert into t select try(js_func(${argument})) from range(100000)`,
    );
  },

  // The same in a Worker.
  async worker_try_write(...args) {
    const worker = new Worker(__filename, { workerData: ['try_write', ...args] });
    worker.on('exit', (code) => {
      process.exitCode = code;
    });
  },

  // Exits in any one of a function's callbacks.
  async in_callback(family, stage) {
    const connection = await connect(4);
    const { register, query, shortQuery } = families[family];
    register(connection, { [stage]: exits.call });
    await duckdb.query(connection, stage === 'finalize' ? shortQuery : query);
  },

  // Exits at different points of a call. Takes how long to wait, in microseconds.
  async spin(us) {
    const connection = await connect(4);
    families.scalar.register(connection, {
      main: onCall(20, () => {
        setImmediate(() => {
          const end = performance.now() + us / 1000;
          while (performance.now() < end);
          process.exit(exitCode);
        });
      }),
    });
    await duckdb.query(connection, families.scalar.query);
  },

  // Exits with more queries than there are threads in the pool, so that some are
  // still queued. One that calls no JS function still runs to the end: it writes a
  // file named queued to a new directory. Prints the directory.
  async several_queries(how) {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'duckdb-process-exit-'));
    const file = path.join(dir, 'queued');
    const main = onCall(20, exits[how]);
    const sharedDb = await duckdb.open();
    const connections = [];
    for (let i = 0; i < 12; i++) {
      const shared = i % 2 === 0;
      const connection = await connect(4, shared ? sharedDb : undefined);
      // Functions belong to the database, not the connection.
      if (!shared || i === 0) {
        Object.values(families).forEach(({ register }) => register(connection, { main }));
      }
      connections.push(connection);
    }
    const other = await connect(4);
    // Before the addon's own listener, which frees the pool's threads. Until then,
    // the queued query can't have started.
    process.prependListener('exit', () => {
      assert(!fs.existsSync(file));
    });
    const infinite = Object.values(families).map(({ query }) => query);
    const queries = connections.map((connection, i) => duckdb.query(connection, infinite[i % 3]));
    queries.push(duckdb.query(other, `copy (select 42 as i) to '${file}' (format csv, header false)`));
    print(dir);
    await Promise.all(queries);
  },

  // DuckDB's own threads are calling the function. No pool thread is involved.
  async background(how) {
    const connection = await connect(4);
    const called = new Promise((resolve) => {
      families.scalar.register(connection, { main: onCall(20, resolve) });
    });
    const prepared = await duckdb.prepare(connection, families.scalar.query);
    const pending = duckdb.pending_prepared(prepared);
    const interval = setInterval(() => {}, 1000);
    await called;
    if (how === 'end') {
      // Nothing is left to keep the process running.
      process.exitCode = exitCode;
      clearInterval(interval);
    } else {
      exits[how]();
    }
    globalThis.kept = pending;
  },

  // An exit listener runs work on the JS thread that calls a JS function there.
  async listener_calls_directly() {
    const connection = await connect(1);
    const appender = await appendToCheckedTable(connection, 10, noop);
    process.on('exit', () => {
      duckdb.appender_close_sync(appender);
      print('closed');
    });
    process.exit(exitCode);
  },

  // An exit listener waits for another thread that calls a JS function. It was
  // added before the function was.
  async listener_waits() {
    let appender;
    process.on('exit', () => {
      assert.throws(() => duckdb.appender_flush_sync(appender), exitingError);
      print('failed');
    });
    const connection = await connect(4);
    // Called on the JS thread. Waits there, so that another thread calls it too.
    const onCheck = () => sleep(50);
    appender = await appendToCheckedTable(connection, 200000, onCheck);
    process.exit(exitCode);
  },

  // An exit listener uses what the function that exits was passed.
  async listener_uses_arguments() {
    const connection = await connect(4);
    let args;
    process.on('exit', () => {
      assertArgumentsThrow(...args);
      print('threw');
    });
    families.scalar.register(connection, {
      main: (...mainArgs) => {
        args = mainArgs;
        duckdb.data_chunk_get_size(args[1]);
        process.exit(exitCode);
      },
    });
    await duckdb.query(connection, families.scalar.query);
  },

  // An exit listener throws, so process.exit() does too, and the function that
  // called it carries on. By then its query has failed.
  async listener_throws() {
    const connection = await connect(4);
    process.once('exit', () => {
      throw new Error('boom');
    });
    let calls = 0;
    families.scalar.register(connection, {
      main: (...args) => {
        calls++;
        assert.throws(() => process.exit(), { message: 'boom' });
        // Time for DuckDB to free the arguments.
        sleep(100);
        assertArgumentsThrow(...args);
        throw new Error('not reported');
      },
    });
    const query = duckdb.query(connection, families.scalar.query);
    await assert.rejects(query, exitingQueryError);
    assert.equal(calls, 1);
    await assert.rejects(duckdb.query(connection, families.scalar.query), exitingQueryError);
    await duckdb.query(connection, 'select 42');
    assert.equal(calls, 1);
    print('failed');
    process.exit(exitCode);
  },

  // Registering many functions adds one listener and prints no warning, even if there
  // are as many as Node allows without one.
  async listener_count() {
    for (let i = 0; i < process.getMaxListeners(); i++) {
      process.on('exit', () => {});
    }
    const before = process.listenerCount('exit');
    for (let i = 0; i < 20; i++) {
      for (const { register } of Object.values(families)) {
        register(await connect(1), {});
      }
    }
    assert.equal(process.listenerCount('exit'), before + 1);
    // Ends on its own, with the code set here.
    process.exitCode = exitCode;
  },

  // Registering a function adds the listener again.
  async listener_removed() {
    const connection = await connect(4);
    families.table.register(connection, {});
    process.removeAllListeners('exit');
    families.scalar.register(connection, { main: onCall(20, exits.timer) });
    await duckdb.query(connection, families.scalar.query);
  },

  // The global process is replaced by an object without an EventEmitter's methods.
  async listener_process_replaced() {
    globalThis.process = { ...process };
    const connection = await connect(4);
    families.scalar.register(connection, { main: onCall(20, exits.timer) });
    await duckdb.query(connection, families.scalar.query);
  },

  // A listener for 'newListener' destroys the function that is being registered.
  async listener_destroys_function() {
    const connection = await connect(1);
    const scalar_function = duckdb.create_scalar_function();
    duckdb.scalar_function_set_function(scalar_function, noop);
    process.on('newListener', () => duckdb.destroy_scalar_function_sync(scalar_function));
    assert.throws(() => duckdb.register_scalar_function(connection, scalar_function), {
      message: 'Scalar function has been destroyed',
    });
    process.exitCode = exitCode;
  },

  // A Worker exits in one of the ways above. This process then runs a query that
  // calls a JS function.
  async worker(how, threads) {
    const code = await new Promise((resolve, reject) => {
      const worker = new Worker(__filename, { workerData: ['during_query', 'scalar', how, threads] });
      worker.on('error', (error) => (error.message === 'uncaught' ? undefined : reject(error)));
      worker.on('exit', resolve);
    });
    assert.equal(code, how === 'uncaught' ? 1 : exitCode);
    const connection = await connect(4);
    let calls = 0;
    families.scalar.register(connection, { main: () => calls++ });
    await duckdb.query(connection, 'select js_func(1)');
    assert(calls > 0);
    process.exitCode = exitCode;
  },

  // This process exits while it and a Worker both run such a query.
  async with_worker() {
    const worker = new Worker(__filename, { workerData: ['endless'] });
    worker.on('message', exits.call);
    const connection = await connect(4);
    families.scalar.register(connection, {});
    await duckdb.query(connection, families.scalar.query);
  },

  // For a Worker. Sends a message once its query runs, which never finishes.
  async endless() {
    const connection = await connect(4);
    families.scalar.register(connection, { main: onCall(20, () => parentPort.postMessage('called')) });
    await duckdb.query(connection, families.scalar.query);
  },
};

function assertArgumentsThrow(info, input, output) {
  assert.throws(() => duckdb.scalar_function_get_extra_info(info), argumentError);
  assert.throws(() => duckdb.data_chunk_get_size(input), argumentError);
  assert.throws(() => duckdb.vector_get_data(output, 8), argumentError);
}

const [scenario, ...args] = isMainThread ? process.argv.slice(2) : workerData;
scenarios[scenario](...args);
