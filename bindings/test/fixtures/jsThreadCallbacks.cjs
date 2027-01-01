// Runs DuckDB work that calls a JS function on the JS thread. A call that waits
// for the JS thread instead hangs this process.
//
// Run as: node --expose-gc jsThreadCallbacks.cjs <scenario>, with the bindings
// package resolvable from the working directory. Prints done, or an error and
// exits with code 1. The scenarios are the keys of scenarios below.
//
// Most use threads = 1, or another thread could make the call.

const assert = require('node:assert/strict');
const { Worker, isMainThread, parentPort, workerData } = require('node:worker_threads');

const duckdb = require('@duckdb/node-bindings');

const { BIGINT } = duckdb.Type;

async function connect(db) {
  const connection = await duckdb.connect(db ?? (await duckdb.open()));
  await duckdb.query(connection, 'set threads = 1');
  return connection;
}

// Creates js_func, which takes and returns a BIGINT.
function createScalarFunction(main, bind) {
  const bigint = duckdb.create_logical_type(BIGINT);
  const scalar_function = duckdb.create_scalar_function();
  duckdb.scalar_function_set_name(scalar_function, 'js_func');
  duckdb.scalar_function_add_parameter(scalar_function, bigint);
  duckdb.scalar_function_set_return_type(scalar_function, bigint);
  if (bind) {
    duckdb.scalar_function_set_bind(scalar_function, bind);
  }
  duckdb.scalar_function_set_function(scalar_function, main);
  return scalar_function;
}

function registerScalarFunction(connection, main, bind) {
  const scalar_function = createScalarFunction(main, bind);
  duckdb.register_scalar_function(connection, scalar_function);
  duckdb.destroy_scalar_function_sync(scalar_function);
}

function addOne(_info, input, output) {
  const byteCount = duckdb.data_chunk_get_size(input) * 8;
  const bytes = duckdb.vector_get_data(duckdb.data_chunk_get_vector(input, 0), byteCount);
  const view = new DataView(new ArrayBuffer(byteCount));
  for (let i = 0; i < byteCount; i += 8) {
    view.setBigInt64(i, bytes.readBigInt64LE(i) + 1n, true);
  }
  duckdb.copy_data_to_vector(output, 0, view.buffer, 0, byteCount);
}

async function queryValue(connection, sql) {
  return readValue(await duckdb.query(connection, sql));
}

async function readValue(result) {
  const chunk = await duckdb.fetch_chunk(result);
  return duckdb.vector_get_data(duckdb.data_chunk_get_vector(chunk, 0), 8).readBigInt64LE(0);
}

// Runs every task on the JS thread. Throws if the query fails.
function runTasks(pending) {
  for (;;) {
    const state = duckdb.pending_execute_task(pending);
    if (state === duckdb.PendingState.ERROR) {
      throw new Error(duckdb.pending_error(pending));
    }
    if (state === duckdb.PendingState.RESULT_READY) {
      return;
    }
  }
}

// Checks that an appender flushes to this table by calling js_func.
const createCheckedTable = 'create table t(i bigint check (js_func(i) > 0))';

function appendRow(appender, value) {
  duckdb.append_int64(appender, value);
  duckdb.appender_end_row(appender);
}

function throwBoom() {
  throw new Error('boom');
}

const scenarios = {
  async execute_task() {
    const connection = await connect();
    let calls = 0;
    registerScalarFunction(connection, (...args) => {
      calls++;
      addOne(...args);
    });
    const prepared = await duckdb.prepare(connection, 'select sum(js_func(i))::bigint from range(10000) t(i)');
    for (let i = 0; i < 3; i++) {
      const pending = duckdb.pending_prepared(prepared);
      calls = 0;
      runTasks(pending);
      assert(calls > 1);
      assert.equal(await readValue(await duckdb.execute_pending(pending)), 50005000n);
    }
  },

  async execute_task_throws() {
    const connection = await connect();
    registerScalarFunction(connection, throwBoom);
    const prepared = await duckdb.prepare(connection, 'select js_func(i) from range(10) t(i)');
    for (let i = 0; i < 3; i++) {
      const pending = duckdb.pending_prepared(prepared);
      assert.throws(() => runTasks(pending), { message: 'Invalid Input Error: boom' });
      duckdb.destroy_pending_sync(pending);
    }
    assert.equal(await queryValue(connection, 'select 42::bigint'), 42n);
  },

  // Creating an appender evaluates the column defaults.
  async appender_create() {
    const connection = await connect();
    registerScalarFunction(connection, addOne);
    await duckdb.query(connection, 'create table t(i bigint default js_func(1))');
    const appender = duckdb.appender_create_ext(connection, null, null, 't');
    duckdb.append_default(appender);
    duckdb.appender_end_row(appender);
    duckdb.appender_close_sync(appender);
    assert.equal(await queryValue(connection, 'select i from t'), 2n);
  },

  // DuckDB then treats the column as having no usable default.
  async appender_create_throws() {
    const connection = await connect();
    registerScalarFunction(connection, throwBoom);
    await duckdb.query(connection, 'create table t(i bigint default js_func(1))');
    const appender = duckdb.appender_create_ext(connection, null, null, 't');
    assert.throws(() => duckdb.append_default(appender), /AppendDefault is not supported/);
    appendRow(appender, 1n);
    duckdb.appender_close_sync(appender);
    assert.equal(await queryValue(connection, 'select i from t'), 1n);
  },

  async appender_flush() {
    const connection = await connect();
    registerScalarFunction(connection, addOne);
    await duckdb.query(connection, createCheckedTable);
    const appender = duckdb.appender_create(connection, null, 't');
    appendRow(appender, 1n);
    duckdb.appender_flush_sync(appender);
    appendRow(appender, 2n);
    duckdb.appender_close_sync(appender);
    assert.equal(await queryValue(connection, 'select count(*) from t'), 2n);
  },

  async appender_flush_throws() {
    const connection = await connect();
    registerScalarFunction(connection, throwBoom);
    await duckdb.query(connection, createCheckedTable);
    const appender = duckdb.appender_create(connection, null, 't');
    appendRow(appender, 1n);
    assert.throws(() => duckdb.appender_flush_sync(appender), /boom/);
    duckdb.appender_clear(appender);
    assert.equal(await queryValue(connection, 'select count(*) from t'), 0n);
  },

  // Changing a table makes DuckDB bind the statement again.
  async rebind() {
    const connection = await connect();
    let binds = 0;
    registerScalarFunction(connection, addOne, () => {
      binds++;
    });
    await duckdb.query(connection, 'create table t as select 1::bigint as i');
    const prepared = await duckdb.prepare(connection, 'select js_func(i) from t');
    await duckdb.query(connection, 'alter table t add column j integer');
    binds = 0;
    const pending = duckdb.pending_prepared(prepared);
    assert(binds > 0);
    runTasks(pending);
    assert.equal(await readValue(await duckdb.execute_pending(pending)), 2n);
  },

  async rebind_throws() {
    const connection = await connect();
    let fail = false;
    registerScalarFunction(connection, addOne, () => {
      if (fail) {
        throwBoom();
      }
    });
    await duckdb.query(connection, 'create table t as select 1::bigint as i');
    const prepared = await duckdb.prepare(connection, 'select js_func(i) from t');
    await duckdb.query(connection, 'alter table t add column j integer');
    fail = true;
    assert.throws(() => duckdb.pending_prepared(prepared), { message: 'Binder Error: boom' });
    fail = false;
    runTasks(duckdb.pending_prepared(prepared));
  },

  // As after a call from another thread, what the function was passed throws.
  async arguments_after_call() {
    const connection = await connect();
    let bindInfo;
    let mainArguments;
    registerScalarFunction(
      connection,
      (...args) => {
        mainArguments = args;
        addOne(...args);
      },
      (info) => {
        bindInfo = info;
      },
    );
    await duckdb.query(connection, 'create table t as select 1::bigint as i');
    const prepared = await duckdb.prepare(connection, 'select js_func(i) from t');
    await duckdb.query(connection, 'alter table t add column j integer');
    bindInfo = undefined;
    const pending = duckdb.pending_prepared(prepared);
    assert.throws(() => duckdb.scalar_function_bind_get_extra_info(bindInfo), /after its callback returned/);
    runTasks(pending);
    const [info, input, output] = mainArguments;
    assert.throws(() => duckdb.scalar_function_get_extra_info(info), /after its callback returned/);
    assert.throws(() => duckdb.data_chunk_get_size(input), /after its callback returned/);
    assert.throws(() => duckdb.vector_get_data(output, 8), /after its callback returned/);
  },

  // The function runs a query that calls it again, on another connection, and
  // starts an async one on its own.
  async nested() {
    const db = await duckdb.open();
    const connection = await connect(db);
    const otherConnection = await connect(db);
    let calls = 0;
    let otherPrepared;
    let query;
    registerScalarFunction(connection, (...args) => {
      calls++;
      if (calls === 1) {
        runTasks(duckdb.pending_prepared(otherPrepared));
        query = queryValue(connection, 'select 42::bigint');
      }
      addOne(...args);
    });
    await duckdb.query(connection, createCheckedTable);
    otherPrepared = await duckdb.prepare(otherConnection, 'select js_func(i) from range(10) r(i)');
    const appender = duckdb.appender_create(connection, null, 't');
    appendRow(appender, 1n);
    calls = 0;
    duckdb.appender_flush_sync(appender);
    assert(calls > 1);
    assert.equal(await query, 42n);
    assert.equal(await queryValue(connection, 'select count(*) from t'), 1n);
  },

  // A finalizer can't call JS, so the flush fails.
  async finalizer() {
    const connection = await connect();
    let calls = 0;
    registerScalarFunction(connection, (...args) => {
      calls++;
      addOne(...args);
    });
    await duckdb.query(connection, createCheckedTable);
    await duckdb.query(connection, 'create table unchecked(i bigint)');
    (() => {
      appendRow(duckdb.appender_create(connection, null, 't'), 1n);
      appendRow(duckdb.appender_create(connection, null, 'unchecked'), 1n);
    })();
    // Collecting the second appender adds its row.
    for (let i = 0; i < 100 && (await queryValue(connection, 'select count(*) from unchecked')) === 0n; i++) {
      global.gc();
      await new Promise((resolve) => setImmediate(resolve));
    }
    assert.equal(await queryValue(connection, 'select count(*) from unchecked'), 1n);
    assert.equal(await queryValue(connection, 'select count(*) from t'), 0n);
    assert.equal(calls, 0);
    await duckdb.query(connection, 'insert into t values (1)');
    assert.equal(await queryValue(connection, 'select count(*) from t'), 1n);
  },

  // The functions are released when replaced, and with what holds them.
  async released() {
    const db = await duckdb.open();
    const connection = await connect(db);
    const refs = {};
    (() => {
      const replaced = (...args) => addOne(...args);
      const unregistered = (...args) => addOne(...args);
      const registered = (...args) => addOne(...args);
      refs.replaced = new WeakRef(replaced);
      refs.unregistered = new WeakRef(unregistered);
      refs.registered = new WeakRef(registered);
      const scalar_function = createScalarFunction(replaced);
      duckdb.scalar_function_set_function(scalar_function, unregistered);
      duckdb.destroy_scalar_function_sync(scalar_function);
      registerScalarFunction(connection, registered);
    })();
    await collected(refs.replaced, 'replaced');
    await collected(refs.unregistered, 'unregistered');
    runTasks(duckdb.pending_prepared(await duckdb.prepare(connection, 'select js_func(1)')));
    assert(refs.registered.deref());
    duckdb.disconnect_sync(connection);
    duckdb.close_sync(db);
    await collected(refs.registered, 'registered');
  },

  // This process exits with rows left to flush.
  async exit_unflushed() {
    await leaveRowsUnflushed();
  },

  async worker_unflushed() {
    assert.equal(await runWorker('unflushed'), 0);
  },

  // The Worker stops while the function runs.
  async worker_exits_in_call() {
    assert.equal(await runWorker('exit'), 3);
  },

  async worker_terminated_in_call() {
    assert.equal(await runWorker('spin'), 1);
  },

  // Exits with code 5.
  async exit_in_call() {
    await runTaskCalling(() => process.exit(5));
  },
};

async function collected(ref, name) {
  for (let i = 0; i < 100; i++) {
    global.gc();
    if (!ref.deref()) {
      return;
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.fail(`the ${name} function was not released`);
}

// Leaves enough rows for several threads to flush, so that js_func is called on
// the JS thread and on others.
let unflushed;
async function leaveRowsUnflushed() {
  const connection = await connect();
  await duckdb.query(connection, 'set threads = 4');
  registerScalarFunction(connection, addOne);
  await duckdb.query(connection, createCheckedTable);
  unflushed = duckdb.appender_create(connection, null, 't');
  for (let i = 0; i < 200000; i++) {
    appendRow(unflushed, 1n);
  }
}

async function runTaskCalling(func) {
  const connection = await connect();
  registerScalarFunction(connection, func);
  runTasks(duckdb.pending_prepared(await duckdb.prepare(connection, 'select js_func(i) from range(10) t(i)')));
}

const workerScenarios = {
  unflushed: leaveRowsUnflushed,
  exit: () => runTaskCalling(() => process.exit(3)),
  spin: () =>
    runTaskCalling(() => {
      parentPort.postMessage('called');
      for (;;); // Until terminated.
    }),
};

// Resolves with the exit code of the Worker, which is terminated if it sends a
// message.
function runWorker(scenario) {
  return new Promise((resolve, reject) => {
    const worker = new Worker(__filename, { workerData: scenario });
    worker.on('message', () => worker.terminate());
    worker.on('error', reject);
    worker.on('exit', resolve);
  });
}

if (isMainThread) {
  scenarios[process.argv[2]]().then(
    () => console.log('done'),
    (error) => {
      console.error(error);
      process.exit(1);
    },
  );
} else {
  workerScenarios[workerData]();
}
