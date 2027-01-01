// Fails queries by throwing various values from one callback of a JS function,
// and prints the message of each failure.
//
// Run as: node thrownValues.cjs <family> <stage> [direct], for example scalar main,
// with the bindings package resolvable from the working directory. With direct,
// the query and its callback run on the JS thread; this works for every stage but
// bind. Prints a JSON object from each key of thrownValues to the message. A
// thrown value that isn't handled hangs its query, or leaves an exception pending,
// which Node reports on stderr.

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const duckdb = require('@duckdb/node-bindings');

const thrownValues = {
  error: () => new Error('boom'),
  object_with_message: () => ({ message: 'boom' }),
  string: () => 'boom',
  number: () => 42,
  undefined: () => undefined,
  null: () => null,
  object: () => ({ code: 1 }),
  error_empty_message: () => new Error(''),
  type_error_empty_message: () => new TypeError(''),
  error_non_string_message: () => Object.assign(new Error(), { message: 42 }),
  empty_string: () => '',
  string_leading_nul: () => '\0boom',
  error_leading_nul: () => new TypeError('\0boom'),
  symbol: () => Symbol('boom'),
  null_prototype: () => Object.create(null),
  to_string_throws: () => ({
    toString() {
      throw new Error('toString');
    },
  }),
  to_string_throws_null: () => ({
    toString() {
      throw null;
    },
  }),
  message_getter_throws: () =>
    Object.defineProperty(new Error(), 'message', {
      get() {
        throw new Error('getter');
      },
    }),
  proxy_traps_throw: () =>
    new Proxy(
      {},
      {
        has() {
          throw new Error('has');
        },
        get() {
          throw new Error('get');
        },
      },
    ),
};

function createScalarFunction(stage, fail) {
  const integer = duckdb.create_logical_type(duckdb.Type.INTEGER);
  const scalar_function = duckdb.create_scalar_function();
  duckdb.scalar_function_set_name(scalar_function, 'my_func');
  duckdb.scalar_function_add_parameter(scalar_function, integer);
  duckdb.scalar_function_set_return_type(scalar_function, integer);
  duckdb.scalar_function_set_bind(scalar_function, stage === 'bind' ? fail : () => {});
  duckdb.scalar_function_set_init(scalar_function, stage === 'init' ? fail : () => {});
  duckdb.scalar_function_set_function(scalar_function, stage === 'main' ? fail : () => {});
  return scalar_function;
}

function createTableFunction(stage, fail) {
  const table_function = duckdb.create_table_function();
  duckdb.table_function_set_name(table_function, 'my_func');
  duckdb.table_function_set_bind(table_function, (info) => {
    duckdb.bind_add_result_column(info, 'i', duckdb.create_logical_type(duckdb.Type.INTEGER));
    if (stage === 'bind') {
      fail();
    }
  });
  duckdb.table_function_set_init(table_function, stage === 'init' ? fail : () => {});
  duckdb.table_function_set_local_init(table_function, stage === 'local_init' ? fail : () => {});
  duckdb.table_function_set_function(table_function, (_info, output) => {
    if (stage === 'main') {
      fail();
    }
    duckdb.data_chunk_set_size(output, 0);
  });
  return table_function;
}

function createCopyFunction(stage, fail) {
  const copy_function = duckdb.create_copy_function();
  duckdb.copy_function_set_name(copy_function, 'my_format');
  duckdb.copy_function_set_bind(copy_function, stage === 'bind' ? fail : () => {});
  duckdb.copy_function_set_global_init(copy_function, stage === 'global_init' ? fail : () => {});
  duckdb.copy_function_set_sink(copy_function, stage === 'sink' ? fail : () => {});
  duckdb.copy_function_set_finalize(copy_function, stage === 'finalize' ? fail : () => {});
  return copy_function;
}

const families = {
  scalar: {
    register: (connection, stage, fail) =>
      duckdb.register_scalar_function(connection, createScalarFunction(stage, fail)),
    query: () => 'SELECT my_func(1)',
  },
  table: {
    register: (connection, stage, fail) =>
      duckdb.register_table_function(connection, createTableFunction(stage, fail)),
    query: () => 'SELECT * FROM my_func()',
  },
  copy: {
    register: (connection, stage, fail) =>
      duckdb.register_copy_function(connection, createCopyFunction(stage, fail)),
    query: (dir) => `COPY (SELECT 1::INTEGER AS i) TO '${path.join(dir, 'out')}' (FORMAT my_format)`,
  },
};

// Runs the query on the JS thread. Without the settings made in main, another
// thread could run parts of it.
let onJSThread = false;
async function queryDirectly(connection, sql) {
  const prepared = await duckdb.prepare(connection, sql);
  let pending;
  onJSThread = true;
  try {
    pending = duckdb.pending_prepared(prepared);
    for (;;) {
      const state = duckdb.pending_execute_task(pending);
      if (state === duckdb.PendingState.ERROR) {
        throw new Error(duckdb.pending_error(pending));
      }
      if (state === duckdb.PendingState.RESULT_READY) {
        return;
      }
    }
  } finally {
    onJSThread = false;
    if (pending) {
      duckdb.destroy_pending_sync(pending);
    }
    duckdb.destroy_prepare_sync(prepared);
  }
}

async function main() {
  const [family, stage, mode] = process.argv.slice(2);
  const direct = mode === 'direct';
  const { register, query } = families[family];
  const db = await duckdb.open();
  const connection = await duckdb.connect(db);
  if (direct) {
    await duckdb.query(connection, 'SET threads = 1');
    // DuckDB opens and finalizes COPY files on these.
    await duckdb.query(connection, 'SET async_threads = 0');
  }
  const runQuery = direct ? queryDirectly : duckdb.query;
  let createValue;
  register(connection, stage, () => {
    if (onJSThread !== direct) {
      throw new Error(`called ${onJSThread ? 'directly' : 'from another thread'}`);
    }
    throw createValue();
  });
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'duckdb-thrown-values-'));
  const messages = {};
  try {
    for (const [name, create] of Object.entries(thrownValues)) {
      createValue = create;
      messages[name] = await runQuery(connection, query(dir)).then(
        () => 'no error',
        (error) => error.message,
      );
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
  duckdb.disconnect_sync(connection);
  duckdb.close_sync(db);
  console.log(JSON.stringify(messages));
}

main();
