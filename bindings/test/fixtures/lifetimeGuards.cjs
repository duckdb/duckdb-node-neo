// Keeps client contexts, file systems and file handles past a disconnect or a
// close, or races connect against close. Without the guards these can crash the
// process.
//
// Run as: node --expose-gc lifetimeGuards.cjs <scenario>, with the bindings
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

function connectionId(connection) {
  return duckdb.client_context_get_connection_id(
    duckdb.connection_get_client_context(connection),
  );
}

function readOptions() {
  const options = duckdb.create_file_open_options();
  duckdb.file_open_options_set_flag(options, duckdb.FileFlag.READ, true);
  return options;
}

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'duckdb-lifetime-guards-'));
const filePath = path.join(dir, 'file.txt');
fs.writeFileSync(filePath, 'contents');

// Every client context call, and opening a file, must throw this.
function expectContextThrows(label, client_context, file_system, catalog, message) {
  expectThrows(`${label} connection id`, () => duckdb.client_context_get_connection_id(client_context), message);
  expectThrows(`${label} file system`, () => duckdb.client_context_get_file_system(client_context), message);
  expectThrows(`${label} catalog`, () => duckdb.client_context_get_catalog(client_context, 'memory'), message);
  expectThrows(`${label} config option`, () => duckdb.client_context_get_config_option(client_context, 'threads'), message);
  if (catalog) {
    expectThrows(
      `${label} catalog entry`,
      () => duckdb.catalog_get_entry(catalog, client_context, duckdb.CatalogEntryType.TABLE, 'main', 'missing'),
      message,
    );
  }
  expectThrows(`${label} open`, () => duckdb.file_system_open_sync(file_system, filePath, readOptions()), message);
}

// Returns a function that keeps a callback's client context in `kept`, and opens
// `filePath` through it into `handles` when `open` is set.
function keeper(kept, handles, open) {
  return (label, client_context) => {
    kept.push({ label, client_context, file_system: duckdb.client_context_get_file_system(client_context) });
    if (open) {
      handles.push(duckdb.file_system_open_sync(kept[kept.length - 1].file_system, filePath, readOptions()));
    }
  };
}

// Registers, through `connection`, a scalar function and a table function whose
// callbacks keep their client contexts.
function registerKeepingFunctions(connection, kept, handles, open) {
  const keep = keeper(kept, handles, open);
  const bigint = duckdb.create_logical_type(duckdb.Type.BIGINT);

  const scalar_function = duckdb.create_scalar_function();
  duckdb.scalar_function_set_name(scalar_function, 'keep_scalar');
  duckdb.scalar_function_set_return_type(scalar_function, bigint);
  duckdb.scalar_function_set_bind(scalar_function, (info) => {
    keep('scalar bind', duckdb.scalar_function_get_client_context(info));
  });
  duckdb.scalar_function_set_init(scalar_function, (info) => {
    keep('scalar init', duckdb.scalar_function_init_get_client_context(info));
  });
  duckdb.scalar_function_set_function(scalar_function, (_info, input, output) => {
    const n = duckdb.data_chunk_get_size(input);
    const data = duckdb.vector_get_data(output, 8 * n);
    new BigInt64Array(data.buffer, data.byteOffset, n).fill(1n);
  });
  duckdb.register_scalar_function(connection, scalar_function);
  duckdb.destroy_scalar_function_sync(scalar_function);

  const table_function = duckdb.create_table_function();
  duckdb.table_function_set_name(table_function, 'keep_table');
  duckdb.table_function_set_bind(table_function, (info) => {
    keep('table bind', duckdb.table_function_get_client_context(info));
    duckdb.bind_add_result_column(info, 'a', bigint);
  });
  duckdb.table_function_set_init(table_function, () => {});
  duckdb.table_function_set_function(table_function, (_info, output) => {
    duckdb.data_chunk_set_size(output, 0);
  });
  duckdb.register_table_function(connection, table_function);
  duckdb.destroy_table_function_sync(table_function);
}

const keepingQuery = 'select keep_scalar(), (select count(*) from keep_table())';

// Registers, through `connection`, a copy function whose COPY TO callbacks, and
// whose COPY FROM table function's bind, keep their client contexts.
function registerKeepingCopyFunction(connection, kept, handles, open) {
  const keep = keeper(kept, handles, open);
  const reader = duckdb.create_table_function();
  duckdb.table_function_set_name(reader, 'keep_format_reader');
  duckdb.table_function_add_parameter(reader, duckdb.create_logical_type(duckdb.Type.VARCHAR));
  duckdb.table_function_set_bind(reader, (info) => {
    keep('copy from bind', duckdb.table_function_get_client_context(info));
  });
  duckdb.table_function_set_init(reader, () => {});
  duckdb.table_function_set_function(reader, (_info, output) => {
    duckdb.data_chunk_set_size(output, 0);
  });

  const copy_function = duckdb.create_copy_function();
  duckdb.copy_function_set_name(copy_function, 'keep_format');
  duckdb.copy_function_set_bind(copy_function, (info) => {
    keep('copy bind', duckdb.copy_function_bind_get_client_context(info));
  });
  duckdb.copy_function_set_global_init(copy_function, (info) => {
    keep('copy global init', duckdb.copy_function_global_init_get_client_context(info));
  });
  duckdb.copy_function_set_sink(copy_function, (info) => {
    keep('copy sink', duckdb.copy_function_sink_get_client_context(info));
  });
  duckdb.copy_function_set_finalize(copy_function, (info) => {
    keep('copy finalize', duckdb.copy_function_finalize_get_client_context(info));
  });
  duckdb.copy_function_set_copy_from_function(copy_function, reader);
  duckdb.register_copy_function(connection, copy_function);
  duckdb.destroy_table_function_sync(reader);
  duckdb.destroy_copy_function_sync(copy_function);
}

// Runs COPY TO, which calls each COPY TO callback once, then COPY FROM.
async function runKeepingCopies(connection) {
  const target = path.join(dir, 'copied.keep_format');
  await duckdb.query(connection, `copy (select 1::integer as i) to '${target}' (format keep_format)`);
  await duckdb.query(connection, 'create or replace table copy_target (i integer)');
  await duckdb.query(connection, `copy copy_target from '${target}' (format keep_format)`);
}

const scenarios = {
  async connection_context_disconnected() {
    const db = await duckdb.open();
    const connection = await duckdb.connect(db);
    const client_context = duckdb.connection_get_client_context(connection);
    const file_system = duckdb.client_context_get_file_system(client_context);
    await duckdb.query(connection, 'begin transaction');
    const catalog = duckdb.client_context_get_catalog(client_context, 'memory');
    if (!catalog) {
      throw new Error('no catalog');
    }
    duckdb.disconnect_sync(connection);
    await collect();
    expectContextThrows('disconnected', client_context, file_system, catalog, 'Connection disconnected');
    duckdb.close_sync(db);
    await collect();
    expectContextThrows('disconnected and closed', client_context, file_system, catalog, 'Connection disconnected');
  },

  async file_system_closed_then_disconnected() {
    const db = await duckdb.open();
    const connection = await duckdb.connect(db);
    const file_system = duckdb.client_context_get_file_system(
      duckdb.connection_get_client_context(connection),
    );
    duckdb.close_sync(db);
    expectThrows('closed', () => duckdb.file_system_open_sync(file_system, filePath, readOptions()), 'Instance closed');
    duckdb.disconnect_sync(connection);
    await collect();
    expectThrows(
      'closed and disconnected',
      () => duckdb.file_system_open_sync(file_system, filePath, readOptions()),
      'Connection disconnected',
    );
  },

  // Registered on one connection and run on another.
  async callback_contexts_disconnected() {
    const db = await duckdb.open();
    const registering = await duckdb.connect(db);
    const running = await duckdb.connect(db);
    const kept = [];
    registerKeepingFunctions(registering, kept, [], false);

    await duckdb.query(running, keepingQuery);
    expectEqual('kept contexts', kept.length, 3);
    const running_id = connectionId(running);
    for (const { label, client_context } of kept) {
      expectEqual(label, duckdb.client_context_get_connection_id(client_context), running_id);
    }

    duckdb.disconnect_sync(registering);
    await collect();
    for (const { label, client_context } of kept) {
      expectEqual(`${label} after the other disconnects`, duckdb.client_context_get_connection_id(client_context), running_id);
    }

    duckdb.disconnect_sync(running);
    await collect();
    for (const { label, client_context, file_system } of kept) {
      expectContextThrows(label, client_context, file_system, null, 'Connection disconnected');
    }
    duckdb.close_sync(db);
    await collect();
    for (const { label, client_context, file_system } of kept) {
      expectContextThrows(`${label} closed`, client_context, file_system, null, 'Connection disconnected');
    }
  },

  // Registered on one connection and run on another.
  async copy_contexts_disconnected() {
    const db = await duckdb.open();
    const registering = await duckdb.connect(db);
    const running = await duckdb.connect(db);
    const kept = [];
    registerKeepingCopyFunction(registering, kept, [], false);

    await runKeepingCopies(running);
    expectEqual(
      'kept contexts',
      kept.map(({ label }) => label).join(),
      'copy bind,copy global init,copy sink,copy finalize,copy from bind',
    );
    const running_id = connectionId(running);
    for (const { label, client_context } of kept) {
      expectEqual(label, duckdb.client_context_get_connection_id(client_context), running_id);
    }

    duckdb.disconnect_sync(registering);
    await collect();
    for (const { label, client_context } of kept) {
      expectEqual(`${label} after the other disconnects`, duckdb.client_context_get_connection_id(client_context), running_id);
    }

    duckdb.disconnect_sync(running);
    await collect();
    for (const { label, client_context, file_system } of kept) {
      expectContextThrows(label, client_context, file_system, null, 'Connection disconnected');
    }
    duckdb.close_sync(db);
  },

  async callback_file_system_closed() {
    const db = await duckdb.open();
    const connection = await duckdb.connect(db);
    const kept = [];
    registerKeepingFunctions(connection, kept, [], false);
    await duckdb.query(connection, keepingQuery);
    duckdb.close_sync(db);
    for (const { label, file_system } of kept) {
      expectThrows(label, () => duckdb.file_system_open_sync(file_system, filePath, readOptions()), 'Instance closed');
    }
    duckdb.disconnect_sync(connection);
  },

  async callback_file_handles_closed() {
    const db = await duckdb.open();
    const connection = await duckdb.connect(db);
    const kept = [];
    const handles = [];
    registerKeepingFunctions(connection, kept, handles, true);
    await duckdb.query(connection, keepingQuery);
    expectEqual('handles', handles.length, 3);
    duckdb.disconnect_sync(connection);
    duckdb.close_sync(db);
    kept.length = 0;
    await collect();
    for (const handle of handles) {
      expectThrows('read', () => duckdb.file_handle_read_sync(handle, new Uint8Array(8)), 'File handle closed');
    }
  },

  async copy_file_handles_closed() {
    const db = await duckdb.open();
    const connection = await duckdb.connect(db);
    const kept = [];
    const handles = [];
    registerKeepingCopyFunction(connection, kept, handles, true);
    await runKeepingCopies(connection);
    expectEqual('handles', handles.length, 5);
    duckdb.disconnect_sync(connection);
    duckdb.close_sync(db);
    kept.length = 0;
    await collect();
    for (const handle of handles) {
      expectThrows('read', () => duckdb.file_handle_read_sync(handle, new Uint8Array(8)), 'File handle closed');
    }
  },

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
    fs.rmSync(dir, { recursive: true, force: true });
    console.log('done');
  })
  .catch((e) => {
    console.error(e && e.stack ? e.stack : String(e));
    process.exit(1);
  });
