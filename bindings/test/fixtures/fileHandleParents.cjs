// Opens a file handle, lets its parents (file system, client context,
// connection and database) become unreachable or be closed explicitly, then
// uses the handle, so the parent test can check the process survives. Without
// the handle keeping its parents alive, or being closed with its database, the
// database is freed first and using the handle crashes the process.
//
// Run as: node --expose-gc fileHandleParents.cjs <scenario>, with the bindings
// package resolvable from the working directory.

const duckdb = require('@duckdb/node-bindings');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Worker } = require('node:worker_threads');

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

// Returns the database and connection only for scenarios that close them
// explicitly; otherwise everything but the handle is unreachable on return.
async function openHandle(file_path, keep_parents) {
  const db = await duckdb.open();
  const connection = await duckdb.connect(db);
  const client_context = duckdb.connection_get_client_context(connection);
  const file_system = duckdb.client_context_get_file_system(client_context);
  const options = duckdb.create_file_open_options();
  for (const flag of [duckdb.FileFlag.READ, duckdb.FileFlag.WRITE, duckdb.FileFlag.CREATE]) {
    duckdb.file_open_options_set_flag(options, flag, true);
  }
  const handle = duckdb.file_system_open_sync(file_system, file_path, options);
  duckdb.file_handle_write_sync(handle, new TextEncoder().encode('hello'));
  return keep_parents ? { handle, db, connection } : { handle };
}

function useHandle(handle) {
  duckdb.file_handle_seek(handle, 0);
  const bytes_read = duckdb.file_handle_read_sync(handle, new Uint8Array(16));
  if (bytes_read !== 5) {
    throw new Error(`read ${bytes_read} bytes, expected 5`);
  }
  duckdb.file_handle_close_sync(handle);
}

async function closeDatabase(file_path, disconnect) {
  const opened = await openHandle(file_path, true);
  if (disconnect) {
    duckdb.disconnect_sync(opened.connection);
  }
  duckdb.close_sync(opened.db);
  const { handle } = opened;
  delete opened.db;
  delete opened.connection;
  await collect();
  try {
    duckdb.file_handle_read_sync(handle, new Uint8Array(16));
  } catch (e) {
    if (e.message === 'File handle closed') {
      return;
    }
    throw e;
  }
  throw new Error('read from a handle closed with its database');
}

const scenarios = {
  // The handle outlives everything else being collected.
  async parents_collected(file_path) {
    const { handle } = await openHandle(file_path, false);
    await collect();
    useHandle(handle);
  },
  // An explicit disconnect leaves the database to the handle.
  async connection_disconnected(file_path) {
    const opened = await openHandle(file_path, true);
    duckdb.disconnect_sync(opened.connection);
    const { handle } = opened;
    delete opened.db;
    delete opened.connection;
    await collect();
    useHandle(handle);
  },
  // An explicit close closes the handle, whether or not the connection is
  // disconnected too, and the handle is then safe to use (it throws) and to
  // collect after its parents.
  async database_closed(file_path) {
    await closeDatabase(file_path, false);
  },
  async connection_disconnected_and_database_closed(file_path) {
    await closeDatabase(file_path, true);
  },
  // Everything, the handle included, is collected together, leaving the order
  // of the finalizers to the garbage collector.
  async all_collected(file_path) {
    await openHandle(file_path, false);
    await collect();
  },
  // A worker exits with everything left open, so its env teardown runs every
  // finalizer, in whatever order it chooses.
  async left_open_in_worker(file_path) {
    const worker = new Worker(
      `
        const duckdb = require(${JSON.stringify(require.resolve('@duckdb/node-bindings'))});
        (async () => {
          const db = await duckdb.open();
          const connection = await duckdb.connect(db);
          const client_context = duckdb.connection_get_client_context(connection);
          const file_system = duckdb.client_context_get_file_system(client_context);
          const options = duckdb.create_file_open_options();
          duckdb.file_open_options_set_flag(options, duckdb.FileFlag.WRITE, true);
          duckdb.file_open_options_set_flag(options, duckdb.FileFlag.CREATE, true);
          globalThis.kept = duckdb.file_system_open_sync(file_system, ${JSON.stringify(file_path)}, options);
        })();
      `,
      { eval: true },
    );
    const code = await new Promise((resolve, reject) => {
      worker.on('error', reject);
      worker.on('exit', resolve);
    });
    if (code !== 0) {
      throw new Error(`worker exited with code ${code}`);
    }
  },
};

async function main() {
  const run = scenarios[scenario];
  if (!run) {
    throw new Error(`unknown scenario: ${scenario}`);
  }
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'duckdb-node-file-handle-parents-'));
  try {
    // Repeat, since a use after free does not always crash on the first try.
    for (let i = 0; i < 5; i++) {
      await run(path.join(dir, `file_${i}.txt`));
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

main().then(
  () => process.stdout.write('done\n'),
  (e) => {
    process.stderr.write(`${(e && e.message) || e}\n`);
    process.exitCode = 1;
  },
);
