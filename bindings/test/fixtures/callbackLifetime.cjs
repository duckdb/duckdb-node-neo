// Keeps the info objects passed to function callbacks past the callback, then
// uses them. Without the guards these read freed memory, which can crash the
// process.
//
// Run as: node --expose-gc callbackLifetime.cjs <scenario>, with the bindings
// package resolvable from the working directory.

const duckdb = require('@duckdb/node-bindings');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const scenario = process.argv[2];

const tick = () => new Promise((resolve) => setImmediate(resolve));

async function collect() {
  for (let i = 0; i < 2; i++) {
    gc();
    await tick();
  }
  // Reuse freed memory, so a use after free reads something other than the
  // old contents.
  const junk = [];
  for (let i = 0; i < 2000; i++) {
    junk.push(Buffer.alloc(256, 0x41));
  }
}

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

function expectEqual(label, actual, expected) {
  if (actual !== expected) {
    throw new Error(`${label}: got ${actual}, expected ${expected}`);
  }
}

const infoEnded = 'Callback info used after its callback returned';

// Each kept entry has a label and the calls to try on its object once the
// callback has returned.
function expectAllThrow(kept, message) {
  for (const { label, calls } of kept) {
    for (const [name, call] of Object.entries(calls)) {
      expectThrows(`${label} ${name}`, call, message);
    }
  }
}

function expectLabels(kept, labels) {
  expectEqual('kept', [...new Set(kept.map(({ label }) => label))].join(), labels);
}

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'duckdb-callback-lifetime-'));

const bigint = duckdb.create_logical_type(duckdb.Type.BIGINT);

function fillOutput(input, output) {
  const n = duckdb.data_chunk_get_size(input);
  duckdb.copy_data_to_vector(output, 0, new BigInt64Array(n).fill(1n).buffer, 0, 8 * n);
}

function registerScalar(connection, name, callbacks) {
  const scalar_function = duckdb.create_scalar_function();
  duckdb.scalar_function_set_name(scalar_function, name);
  duckdb.scalar_function_add_parameter(scalar_function, bigint);
  duckdb.scalar_function_set_return_type(scalar_function, bigint);
  if (callbacks.bind) {
    duckdb.scalar_function_set_bind(scalar_function, callbacks.bind);
  }
  if (callbacks.init) {
    duckdb.scalar_function_set_init(scalar_function, callbacks.init);
  }
  duckdb.scalar_function_set_function(scalar_function, callbacks.main);
  duckdb.register_scalar_function(connection, scalar_function);
  duckdb.destroy_scalar_function_sync(scalar_function);
}

function registerTable(connection, name, callbacks) {
  const table_function = duckdb.create_table_function();
  duckdb.table_function_set_name(table_function, name);
  duckdb.table_function_set_bind(table_function, callbacks.bind);
  duckdb.table_function_set_init(table_function, callbacks.init ?? (() => {}));
  if (callbacks.local_init) {
    duckdb.table_function_set_local_init(table_function, callbacks.local_init);
  }
  duckdb.table_function_set_function(table_function, callbacks.main);
  duckdb.register_table_function(connection, table_function);
  duckdb.destroy_table_function_sync(table_function);
}

function registerCopy(connection, name, callbacks) {
  const copy_function = duckdb.create_copy_function();
  duckdb.copy_function_set_name(copy_function, name);
  if (callbacks.bind) {
    duckdb.copy_function_set_bind(copy_function, callbacks.bind);
  }
  if (callbacks.global_init) {
    duckdb.copy_function_set_global_init(copy_function, callbacks.global_init);
  }
  duckdb.copy_function_set_sink(copy_function, callbacks.sink);
  if (callbacks.finalize) {
    duckdb.copy_function_set_finalize(copy_function, callbacks.finalize);
  }
  duckdb.register_copy_function(connection, copy_function);
  duckdb.destroy_copy_function_sync(copy_function);
}

async function withConnection(fn) {
  const db = await duckdb.open();
  const connection = await duckdb.connect(db);
  await fn(connection);
  duckdb.disconnect_sync(connection);
  duckdb.close_sync(db);
}

async function expectQueryFails(connection, sql, message) {
  try {
    await duckdb.query(connection, sql);
  } catch (e) {
    if (e.message.includes(message)) {
      return;
    }
    throw new Error(`query failed with "${e.message}", expected "${message}"`);
  }
  throw new Error(`query succeeded, expected "${message}"`);
}

const scenarios = {
  async scalar_infos() {
    const kept = [];
    await withConnection(async (connection) => {
      registerScalar(connection, 'keep_infos', {
        bind: (info) => {
          duckdb.scalar_function_bind_get_extra_info(info);
          kept.push({ label: 'scalar bind', calls: {
            extra_info: () => duckdb.scalar_function_bind_get_extra_info(info),
            client_context: () => duckdb.scalar_function_get_client_context(info),
            set_bind_data: () => duckdb.scalar_function_set_bind_data(info, {}),
            set_error: () => duckdb.scalar_function_bind_set_error(info, 'late'),
          } });
        },
        init: (info) => {
          duckdb.scalar_function_init_get_extra_info(info);
          kept.push({ label: 'scalar init', calls: {
            extra_info: () => duckdb.scalar_function_init_get_extra_info(info),
            bind_data: () => duckdb.scalar_function_init_get_bind_data(info),
            client_context: () => duckdb.scalar_function_init_get_client_context(info),
            set_error: () => duckdb.scalar_function_init_set_error(info, 'late'),
          } });
        },
        main: (info, input, output) => {
          duckdb.scalar_function_get_extra_info(info);
          kept.push({ label: 'scalar function', calls: {
            extra_info: () => duckdb.scalar_function_get_extra_info(info),
            bind_data: () => duckdb.scalar_function_get_bind_data(info),
            state: () => duckdb.scalar_function_get_state(info),
            set_error: () => duckdb.scalar_function_set_error(info, 'late'),
          } });
          fillOutput(input, output);
        },
      });
      await duckdb.query(connection, 'select keep_infos(1)');
    });
    expectLabels(kept, 'scalar bind,scalar init,scalar function');
    await collect();
    expectAllThrow(kept, infoEnded);
  },

  async table_infos() {
    const kept = [];
    await withConnection(async (connection) => {
      registerTable(connection, 'keep_infos', {
        bind: (info) => {
          duckdb.bind_add_result_column(info, 'a', bigint);
          kept.push({ label: 'table bind', calls: {
            extra_info: () => duckdb.bind_get_extra_info(info),
            parameter_count: () => duckdb.bind_get_parameter_count(info),
            client_context: () => duckdb.table_function_get_client_context(info),
            add_result_column: () => duckdb.bind_add_result_column(info, 'b', bigint),
            set_error: () => duckdb.bind_set_error(info, 'late'),
          } });
        },
        init: (info) => {
          duckdb.init_get_column_count(info);
          kept.push({ label: 'table init', calls: {
            column_count: () => duckdb.init_get_column_count(info),
            bind_data: () => duckdb.init_get_bind_data(info),
            set_error: () => duckdb.init_set_error(info, 'late'),
          } });
        },
        local_init: (info) => {
          duckdb.init_get_column_count(info);
          kept.push({ label: 'table local init', calls: {
            column_count: () => duckdb.init_get_column_count(info),
            extra_info: () => duckdb.init_get_extra_info(info),
          } });
        },
        main: (info, output) => {
          duckdb.function_get_bind_data(info);
          kept.push({ label: 'table function', calls: {
            bind_data: () => duckdb.function_get_bind_data(info),
            init_data: () => duckdb.function_get_init_data(info),
            local_init_data: () => duckdb.function_get_local_init_data(info),
            set_error: () => duckdb.function_set_error(info, 'late'),
          } });
          duckdb.data_chunk_set_size(output, 0);
        },
      });
      await duckdb.query(connection, 'select * from keep_infos()');
    });
    expectLabels(kept, 'table bind,table init,table local init,table function');
    await collect();
    expectAllThrow(kept, infoEnded);
  },

  async copy_infos() {
    const kept = [];
    await withConnection(async (connection) => {
      registerCopy(connection, 'keep_infos', {
        bind: (info) => {
          duckdb.copy_function_bind_get_column_count(info);
          kept.push({ label: 'copy bind', calls: {
            column_count: () => duckdb.copy_function_bind_get_column_count(info),
            column_type: () => duckdb.copy_function_bind_get_column_type(info, 0),
            options: () => duckdb.copy_function_bind_get_options(info),
            client_context: () => duckdb.copy_function_bind_get_client_context(info),
            set_error: () => duckdb.copy_function_bind_set_error(info, 'late'),
          } });
        },
        global_init: (info) => {
          duckdb.copy_function_global_init_get_file_path(info);
          kept.push({ label: 'copy global init', calls: {
            file_path: () => duckdb.copy_function_global_init_get_file_path(info),
            bind_data: () => duckdb.copy_function_global_init_get_bind_data(info),
            set_error: () => duckdb.copy_function_global_init_set_error(info, 'late'),
          } });
        },
        sink: (info) => {
          duckdb.copy_function_sink_get_global_state(info);
          kept.push({ label: 'copy sink', calls: {
            global_state: () => duckdb.copy_function_sink_get_global_state(info),
            client_context: () => duckdb.copy_function_sink_get_client_context(info),
            set_error: () => duckdb.copy_function_sink_set_error(info, 'late'),
          } });
        },
        finalize: (info) => {
          duckdb.copy_function_finalize_get_global_state(info);
          kept.push({ label: 'copy finalize', calls: {
            global_state: () => duckdb.copy_function_finalize_get_global_state(info),
            extra_info: () => duckdb.copy_function_finalize_get_extra_info(info),
            set_error: () => duckdb.copy_function_finalize_set_error(info, 'late'),
          } });
        },
      });
      const target = path.join(dir, 'copied.keep_infos');
      await duckdb.query(connection, `copy (select 1::integer as i) to '${target}' (format keep_infos)`);
    });
    expectLabels(kept, 'copy bind,copy global init,copy sink,copy finalize');
    await collect();
    expectAllThrow(kept, infoEnded);
  },

  // The scope also ends when the callback throws.
  async thrown_callback_infos() {
    const kept = [];
    await withConnection(async (connection) => {
      registerTable(connection, 'throw_in_bind', {
        bind: (info) => {
          kept.push({ label: 'table bind', calls: {
            parameter_count: () => duckdb.bind_get_parameter_count(info),
          } });
          throw new Error('bind threw');
        },
        main: () => {},
      });
      registerScalar(connection, 'throw_in_function', {
        main: (info) => {
          kept.push({ label: 'scalar function', calls: {
            extra_info: () => duckdb.scalar_function_get_extra_info(info),
          } });
          throw new Error('function threw');
        },
      });
      await expectQueryFails(connection, 'select * from throw_in_bind()', 'bind threw');
      await expectQueryFails(connection, 'select throw_in_function(1)', 'function threw');
    });
    expectLabels(kept, 'table bind,scalar function');
    await collect();
    expectAllThrow(kept, infoEnded);
  },
};

const run = scenarios[scenario];
if (!run) {
  console.error(`unknown scenario: ${scenario}`);
  process.exit(2);
}
run()
  .then(() => {
    fs.rmSync(dir, { recursive: true, force: true });
    console.log('done');
  })
  .catch((e) => {
    console.error(e && e.stack ? e.stack : String(e));
    process.exit(1);
  });
