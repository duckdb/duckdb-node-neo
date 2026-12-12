// Keeps client contexts and file systems past a disconnect or a close, or races
// connect against close. Without the guards these can crash the process.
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
